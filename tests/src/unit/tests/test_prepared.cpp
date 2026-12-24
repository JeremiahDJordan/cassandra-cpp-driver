/*
  Copyright (c) DataStax, Inc.
  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at
  http://www.apache.org/licenses/LICENSE-2.0
  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

#include "loop_test.hpp"

#include "execute_request.hpp"
#include "md5.hpp"
#include "prepared.hpp"
#include "query_request.hpp"
#include "session.hpp"
#include "set.hpp"
#include "uuids.hpp"

using namespace mockssandra;
using datastax::internal::ScopedMutex;
using datastax::internal::Set;
using datastax::internal::core::Config;
using datastax::internal::core::DefaultHostListener;
using datastax::internal::core::ExecuteRequest;
using datastax::internal::core::ExecutionProfile;
using datastax::internal::core::Future;
using datastax::internal::core::Prepared;
using datastax::internal::core::QueryRequest;
using datastax::internal::core::ResponseFuture;
using datastax::internal::core::ResultResponse;
using datastax::internal::core::RoundRobinPolicy;
using datastax::internal::core::Session;

#define PREPARED_QUERY "SELECT * FROM test"

class PreparedUnitTest : public LoopTest {
public:
  /**
   * A thread-safe class for tracking prepared statements. IDs are the MD5 of the query
   * (non-normalized, so spacing matters).
   *
   * Key: "127.0.0.1_<id>"
   */
  class PrepareStatements {
  public:
    PrepareStatements() { uv_mutex_init(&mutex_); }
    ~PrepareStatements() { uv_mutex_destroy(&mutex_); }

    String put_query(const Address& address, const String& query) {
      ScopedMutex l(&mutex_);
      String id = generate_id(query);
      statements_.insert(to_key(address, id));
      return id;
    }

    bool contains_id(const Address& address, const String& id) const {
      ScopedMutex l(&mutex_);
      return statements_.count(to_key(address, id)) > 0;
    }

    bool contains_query(const Address& address, const String& query) const {
      return contains_id(address, generate_id(query));
    }

  private:
    String to_key(const Address& address, const String& id) const {
      return address.to_string() + "_" + id;
    }

    String generate_id(const String& query) const {
      datastax::internal::Md5 m;
      m.update(reinterpret_cast<const uint8_t*>(query.data()), query.length());
      uint8_t hash[16];
      m.final(hash);
      return String(reinterpret_cast<const char*>(hash), 16);
    }

  private:
    mutable uv_mutex_t mutex_;
    Set<String> statements_;
  };

  /**
   * Action that handles PREPARE requests. It records prepared statements in an instance of
   * `PrepareStatements`.
   */
  class PrepareQuery : public Action {
  public:
    PrepareQuery(PrepareStatements* statements, const String& keyspace = "")
        : statements_(statements)
        , keyspace_(keyspace) {}

    void on_run(Request* request) const {
      String query;
      PrepareParameters params;
      if (!request->decode_prepare(&query, &params)) {
        request->error(ERROR_PROTOCOL_ERROR, "Invalid prepare message");
      } else if (request->client()->keyspace() != keyspace_) {
        request->error(ERROR_INVALID_QUERY, "Invalid keyspace");
      } else {
        String id = statements_->put_query(request->address(), query);
        String body;
        encode_int32(RESULT_PREPARED, &body);
        encode_string(id, &body); // Prepared ID
        // Metadata
        bool global_table_spec = !keyspace_.empty();
        encode_int32(global_table_spec ? RESULT_FLAG_GLOBAL_TABLESPEC : 0, &body); // Flags
        encode_int32(0, &body);                                                    // Column count
        encode_int32(0, &body); // Primary key count
        if (global_table_spec) {
          encode_string(keyspace_, &body);
          encode_string("", &body); // Empty table doesn't matter for these tests
        }
        // Result metadata
        encode_int32(0, &body); // Flags
        encode_int32(0, &body); // Column count
        encode_int32(0, &body); // Primary key count
        request->write(OPCODE_RESULT, body);
      }
    }

  private:
    PrepareStatements* statements_;
    const String keyspace_;
  };

  /**
   * Action that handles EXECUTE requests. It checks a `PrepareStatements` instance and returns an
   * UNPREPARED error response if not prepared on the current node.
   */
  class ExecuteQuery : public Action {
  public:
    ExecuteQuery(PrepareStatements* statements, const String& keyspace = "")
        : statements_(statements)
        , keyspace_(keyspace) {}

    void on_run(Request* request) const {
      String id;
      String query;
      QueryParameters params;
      if (!request->decode_execute(&id, &params)) {
        request->error(ERROR_PROTOCOL_ERROR, "Invalid execute message");
      } else if (request->client()->keyspace() != keyspace_) {
        request->error(ERROR_INVALID_QUERY, "Invalid keyspace");
      } else if (!statements_->contains_id(request->address(), id)) {
        String body;
        encode_int32(ERROR_UNPREPARED, &body);         // Error code
        encode_string("Prepared ID not found", &body); // Error message
        encode_string(id, &body);                      // Prepared ID
        request->write(OPCODE_ERROR, body);
      } else {
        String body;
        encode_int32(RESULT_ROWS, &body); // Result kind
        encode_int32(0, &body);           // Flags
        encode_int32(0, &body);           // Column count
        encode_int32(0, &body);           // Row count
        request->write(OPCODE_RESULT, body);
      }
    }

  private:
    PrepareStatements* statements_;
    const String keyspace_;
  };

  /**
   * Action that counts requests and doesn't answer them.
   */
  class CountRequests : public Action {
  public:
    CountRequests(Atomic<int>* count)
        : count_(count) {}

    void on_run(Request* request) const { count_->fetch_add(1); }

  private:
    Atomic<int>* count_;
  };

  /**
   * Action that counts the requests of a host and doesn't answer them while it's enabled.
   */
  class HoldRequests : public Action {
  public:
    HoldRequests(const Address& address, const Atomic<bool>* is_enabled, Atomic<int>* count)
        : address_(address)
        , is_enabled_(is_enabled)
        , count_(count) {}

    void on_run(Request* request) const {
      if (is_enabled_->load() && request->address() == address_) {
        count_->fetch_add(1);
      } else {
        run_next(request);
      }
    }

  private:
    const Address address_;
    const Atomic<bool>* is_enabled_;
    Atomic<int>* count_;
  };

  /**
   * Counts the notifications for a single host.
   */
  class HostNotifications : public DefaultHostListener {
  public:
    typedef SharedRefPtr<HostNotifications> Ptr;
    typedef datastax::internal::core::Host Host;

    HostNotifications(const Address& address)
        : added(0)
        , removed(0)
        , up(0)
        , down(0)
        , address_(address) {}

    virtual void on_host_added(const Host::Ptr& host) { increment(host, &added); }
    virtual void on_host_removed(const Host::Ptr& host) { increment(host, &removed); }
    virtual void on_host_up(const Host::Ptr& host) { increment(host, &up); }
    virtual void on_host_down(const Host::Ptr& host) { increment(host, &down); }

    Atomic<int> added;
    Atomic<int> removed;
    Atomic<int> up;
    Atomic<int> down;

  private:
    void increment(const Host::Ptr& host, Atomic<int>* count) {
      if (host->address() == address_) count->fetch_add(1);
    }

  private:
    const Address address_;
  };

  static bool wait_for_count(const Atomic<int>& count, int expected) {
    for (int i = 0; i < 1000 && count.load() < expected; ++i) {
      test::Utils::msleep(10);
    }
    return count.load() == expected;
  }

  /**
   * Wait for a message that was added as a logging criteria.
   */
  bool wait_for_log() {
    for (int i = 0; i < 1000 && logging_criteria_count() == 0; ++i) {
      test::Utils::msleep(10);
    }
    return logging_criteria_count() > 0;
  }

  /**
   * Execute a prepared statement until a host is used by the load balancing policy.
   */
  static bool wait_until_used(Session* session, const Prepared::ConstPtr& prepared,
                              const Address& address) {
    for (int i = 0; i < 1000; ++i) {
      ExecuteRequest::Ptr request(new ExecuteRequest(prepared.get()));
      ResponseFuture::Ptr future(session->execute(ExecuteRequest::ConstPtr(request)));
      EXPECT_TRUE(future->wait_for(WAIT_FOR_TIME)) << "Timed out waiting to execute prepared query";
      EXPECT_FALSE(future->error());
      if (future->address() == address) return true;
      test::Utils::msleep(10);
    }
    return false;
  }

  /**
   * Add a second node to a session that has a prepared statement, and verify that it's used.
   *
   * @param on_prepare The action of the added node for PREPARE requests.
   */
  void add_host(PrepareStatements* statements, Action* on_prepare) {
    const Address address("127.0.0.2", 9042);

    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(OPCODE_PREPARE)
        .is_address(address)
        .then(on_prepare)
        .execute(new PrepareQuery(statements));
    builder.on(OPCODE_EXECUTE).void_result();

    mockssandra::SimpleCluster cluster(builder.build(), 2);
    ASSERT_EQ(cluster.start_all(), 0);
    cluster.remove(2);

    HostNotifications::Ptr notifications(new HostNotifications(address));

    Config config;
    config.set_constant_reconnect(100);
    config.contact_points().push_back(Address("127.0.0.1", 9042));
    config.set_host_listener(notifications);

    Session session;
    connect(config, &session);

    Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
    ASSERT_TRUE(prepared);

    ASSERT_EQ(cluster.add(2), 0);
    EXPECT_TRUE(wait_for_count(notifications->added, 1));

    EXPECT_TRUE(wait_until_used(&session, prepared, address));

    close(&session);
    EXPECT_EQ(1, notifications->added.load());
  }

  /**
   * Close and destroy a session while statements are prepared on a host that was added.
   *
   * @param opcode The type of the requests that the added host doesn't answer.
   */
  void close_while_preparing_host(uint8_t opcode) {
    const Address address("127.0.0.2", 9042);
    PrepareStatements statements;
    Atomic<int> requests(0);

    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(OPCODE_PREPARE).execute(new PrepareQuery(&statements));
    if (opcode == OPCODE_STARTUP) {
      builder.on(opcode)
          .is_address(address)
          .then(new CountRequests(&requests))
          .validate_startup()
          .ready();
    } else {
      builder.on(opcode)
          .is_address(address)
          .then(new CountRequests(&requests))
          .execute(new PrepareQuery(&statements));
    }

    mockssandra::SimpleCluster cluster(builder.build(), 2);
    ASSERT_EQ(cluster.start_all(), 0);
    cluster.remove(2);

    HostNotifications::Ptr notifications(new HostNotifications(address));

    Config config;
    config.contact_points().push_back(Address("127.0.0.1", 9042));
    config.set_host_listener(notifications);

    {
      Session session;
      connect(config, &session);
      ASSERT_TRUE(prepare(&session, PREPARED_QUERY));

      ASSERT_EQ(cluster.add(2), 0);
      EXPECT_TRUE(wait_for_count(requests, 1));
      close(&session);

      // The destructor waits for the connection that's used to prepare statements
      cluster.stop_async(2);
    }

    EXPECT_EQ(0, notifications->added.load());
  }

  /**
   * Remove a host while statements are prepared on it, and verify that it's only added when it's
   * back.
   *
   * @param add_again Whether the host is back before the first attempt to prepare statements ends.
   */
  void remove_host_while_preparing(bool add_again) {
    const Address address("127.0.0.2", 9042);
    PrepareStatements statements;
    Atomic<bool> hold_prepares(true);
    Atomic<int> prepares(0);

    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(OPCODE_PREPARE)
        .execute(new HoldRequests(address, &hold_prepares, &prepares))
        .execute(new PrepareQuery(&statements));
    builder.on(OPCODE_EXECUTE).void_result();

    mockssandra::SimpleCluster cluster(builder.build(), 2);
    ASSERT_EQ(cluster.start_all(), 0);
    cluster.remove(2);

    HostNotifications::Ptr notifications(new HostNotifications(address));

    Config config;
    config.set_constant_reconnect(100);
    config.contact_points().push_back(Address("127.0.0.1", 9042));
    config.set_host_listener(notifications);

    Session session;
    connect(config, &session);

    Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
    ASSERT_TRUE(prepared);

    ASSERT_EQ(cluster.add(2), 0);
    EXPECT_TRUE(wait_for_count(prepares, 1));

    // The connection that's used to prepare statements stays open
    cluster.event(TopologyChangeEvent::removed_node(address));
    EXPECT_TRUE(wait_for_count(notifications->removed, 1));

    if (add_again) {
      cluster.event(TopologyChangeEvent::new_node(address));
      EXPECT_TRUE(wait_for_count(prepares, 2));
    }

    add_logging_critera("Prepare request timed out on host 127.0.0.2");
    cluster.stop(2);
    EXPECT_TRUE(wait_for_log());

    hold_prepares.store(false);
    ASSERT_EQ(cluster.start(2), 0);
    if (!add_again) {
      EXPECT_EQ(0, notifications->added.load());
      cluster.event(TopologyChangeEvent::new_node(address));
    }
    EXPECT_TRUE(wait_until_used(&session, prepared, address));

    close(&session);
    EXPECT_EQ(1, notifications->added.load());
  }

  static void connect(const Config& config, Session* session, const String& keyspace = "",
                      uint64_t wait_for_time_us = WAIT_FOR_TIME) {
    Future::Ptr connect_future(session->connect(config, keyspace));
    ASSERT_TRUE(connect_future->wait_for(wait_for_time_us))
        << "Timed out waiting for session to connect";
    ASSERT_FALSE(connect_future->error()) << cass_error_desc(connect_future->error()->code) << ": "
                                          << connect_future->error()->message;
  }

  static void close(Session* session, uint64_t wait_for_time_us = WAIT_FOR_TIME) {
    Future::Ptr close_future(session->close());
    ASSERT_TRUE(close_future->wait_for(wait_for_time_us))
        << "Timed out waiting for session to close";
    ASSERT_FALSE(close_future->error())
        << cass_error_desc(close_future->error()->code) << ": " << close_future->error()->message;
  }

  static Prepared::ConstPtr prepare(Session* session, const String& query) {
    ResponseFuture::Ptr future = session->prepare(query.c_str(), query.length());

    EXPECT_TRUE(future->wait_for(WAIT_FOR_TIME)) << "Timed out waiting to prepare query";
    EXPECT_FALSE(future->error()) << cass_error_desc(future->error()->code) << ": "
                                  << future->error()->message;

    ResultResponse::Ptr result(future->response());

    if (!result || result->kind() != CASS_RESULT_KIND_PREPARED) {
      return Prepared::ConstPtr();
    }

    return Prepared::ConstPtr(
        new Prepared(result, future->prepare_request, *future->schema_metadata));
  }
};

/**
 * Verify that statement is re-prepared on a node that doesn't have the prepared statement.
 */
TEST_F(PreparedUnitTest, ReprepareOnUnpreparedNode) {
  PrepareStatements statements;

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQuery(&statements));
  builder.on(OPCODE_EXECUTE).execute(new ExecuteQuery(&statements));

  mockssandra::SimpleCluster cluster(builder.build(), 2); // Requires at least 2 nodes
  ASSERT_EQ(cluster.start_all(), 0);

  Config config;
  config.set_prepare_on_all_hosts(false); // Force re-prepare when executing on a new node
  config.contact_points().push_back(Address("127.0.0.1", 9042));

  Session session;
  connect(config, &session);

  Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
  ASSERT_TRUE(prepared);

  {
    Future::Ptr future =
        session.execute(ExecuteRequest::ConstPtr(new ExecuteRequest(prepared.get())));
    EXPECT_TRUE(future->wait_for(WAIT_FOR_TIME)) << "Timed out waiting to execute prepared query ";
    EXPECT_FALSE(future->error()) << cass_error_desc(future->error()->code) << ": "
                                  << future->error()->message;
  }

  EXPECT_TRUE(statements.contains_query(Address("127.0.0.1", 9042), PREPARED_QUERY));
  EXPECT_TRUE(statements.contains_query(Address("127.0.0.2", 9042), PREPARED_QUERY));

  close(&session);
}

/**
 * Verify that preparing a host on "UP" properly switches case-sensitive keyspaces before preparing
 * statements.
 */
TEST_F(PreparedUnitTest, PreparedOnUpWithCaseSensitiveKeyspace) {
  PrepareStatements statements;

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQuery(&statements, "CaseSensitive"));
  builder.on(OPCODE_EXECUTE).execute(new ExecuteQuery(&statements, "CaseSensitive"));
  builder.on(OPCODE_QUERY)
      .system_local()
      .system_peers()
      .use_keyspace("CaseSensitive") // Not quoted
      .empty_rows_result(1);

  mockssandra::SimpleCluster cluster(builder.build(), 2); // Requires at least 2 nodes
  ASSERT_EQ(cluster.start(1), 0);

  Config config;
  config.set_prepare_on_all_hosts(true); // Add prepared statements to node2 when it comes up
  config.contact_points().push_back(Address("127.0.0.1", 9042));

  Session session;
  connect(config, &session, "\"CaseSensitive\"");

  Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
  ASSERT_TRUE(prepared);

  EXPECT_TRUE(statements.contains_query(Address("127.0.0.1", 9042), PREPARED_QUERY));

  ASSERT_EQ(cluster.start(2), 0);
  cluster.event(StatusChangeEvent::up(Address("127.0.0.2", 9042)));

  bool contains_query = false;
  for (int i = 0; i < 600 && !contains_query; ++i) {
    if (statements.contains_query(Address("127.0.0.2", 9042), PREPARED_QUERY)) {
      contains_query = true;
    }
    test::Utils::msleep(100);
  }
  ASSERT_TRUE(contains_query);

  {
    ExecuteRequest::Ptr request(new ExecuteRequest(prepared.get()));
    request->set_host(Address("127.0.0.2", 9042));
    Future::Ptr future = session.execute(ExecuteRequest::ConstPtr(request));
    EXPECT_TRUE(future->wait_for(WAIT_FOR_TIME)) << "Timed out waiting to execute prepared query ";
    EXPECT_FALSE(future->error()) << cass_error_desc(future->error()->code) << ": "
                                  << future->error()->message;
  }

  close(&session);
}

/**
 * Verify that a host that's added is used after the statements are prepared on it.
 */
TEST_F(PreparedUnitTest, UseAddedHost) {
  PrepareStatements statements;
  add_host(&statements, new PrepareQuery(&statements));
  EXPECT_TRUE(statements.contains_query(Address("127.0.0.2", 9042), PREPARED_QUERY));
}

/**
 * Verify that a host that's added is used if a statement can't be prepared on it.
 */
TEST_F(PreparedUnitTest, UseAddedHostAfterPrepareError) {
  PrepareStatements statements;
  add_host(&statements, new SendError(ERROR_INVALID_QUERY, "Invalid query"));
}

/**
 * Verify that a host that's added is used if it closes the connection while statements are
 * prepared on it.
 */
TEST_F(PreparedUnitTest, UseAddedHostAfterConnectionClose) {
  PrepareStatements statements;
  add_host(&statements, new Close());
}

/**
 * Verify that a host that's back is used after the statements are prepared on it.
 */
TEST_F(PreparedUnitTest, UseReturnedHost) {
  const Address address("127.0.0.2", 9042);
  PrepareStatements statements;

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQuery(&statements));
  builder.on(OPCODE_EXECUTE).void_result();

  mockssandra::SimpleCluster cluster(builder.build(), 2);
  ASSERT_EQ(cluster.start_all(), 0);

  HostNotifications::Ptr notifications(new HostNotifications(address));

  Config config;
  config.set_constant_reconnect(100);
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_host_listener(notifications);

  Session session;
  connect(config, &session);

  Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
  ASSERT_TRUE(prepared);
  EXPECT_TRUE(wait_until_used(&session, prepared, address));
  EXPECT_TRUE(wait_for_count(notifications->up, 1));

  cluster.stop(2);
  EXPECT_TRUE(wait_for_count(notifications->down, 1));

  ASSERT_EQ(cluster.start(2), 0);
  EXPECT_TRUE(wait_for_count(notifications->up, 2));
  EXPECT_TRUE(wait_until_used(&session, prepared, address));

  close(&session);
  EXPECT_EQ(2, notifications->up.load());
}

/**
 * Verify that a session can be closed and destroyed while a host that was added prepares a
 * statement.
 */
TEST_F(PreparedUnitTest, CloseWhilePreparingHost) { close_while_preparing_host(OPCODE_PREPARE); }

/**
 * Verify that a session can be closed and destroyed while it connects to a host to prepare
 * statements.
 */
TEST_F(PreparedUnitTest, CloseWhileConnectingToPrepareHost) {
  close_while_preparing_host(OPCODE_STARTUP);
}

/**
 * Verify that a host that's removed while statements are prepared on it isn't added afterwards.
 */
TEST_F(PreparedUnitTest, RemoveHostWhilePreparing) { remove_host_while_preparing(false); }

/**
 * Verify that a host is added once if it's removed and added again while statements are prepared on
 * it.
 */
TEST_F(PreparedUnitTest, AddHostAgainWhilePreparing) { remove_host_while_preparing(true); }

/**
 * Verify that a host that's down again while statements are prepared on it isn't up afterwards.
 */
TEST_F(PreparedUnitTest, HostDownWhilePreparing) {
  const Address address("127.0.0.2", 9042);
  const String close_query("CLOSE");
  PrepareStatements statements;
  Atomic<bool> hold_prepares(false);
  Atomic<bool> hold_startups(false);
  Atomic<int> prepares(0);
  Atomic<int> startups(0);

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_STARTUP)
      .execute(new HoldRequests(address, &hold_startups, &startups))
      .validate_startup()
      .ready();
  builder.on(OPCODE_QUERY)
      .system_local()
      .system_peers()
      .is_query(close_query)
      .then(new Close())
      .empty_rows_result(1);
  builder.on(OPCODE_PREPARE)
      .execute(new HoldRequests(address, &hold_prepares, &prepares))
      .execute(new PrepareQuery(&statements));
  builder.on(OPCODE_EXECUTE).void_result();

  mockssandra::SimpleCluster cluster(builder.build(), 2);
  ASSERT_EQ(cluster.start_all(), 0);

  HostNotifications::Ptr notifications(new HostNotifications(address));

  Config config;
  config.set_constant_reconnect(100);
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_host_listener(notifications);

  Session session;
  connect(config, &session);

  Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
  ASSERT_TRUE(prepared);

  QueryRequest::Ptr close_request(new QueryRequest(close_query));
  close_request->set_host(address);

  // The host reconnects, but the statement isn't prepared
  hold_prepares.store(true);
  EXPECT_TRUE(session.execute(QueryRequest::ConstPtr(close_request))->wait_for(WAIT_FOR_TIME));
  EXPECT_TRUE(wait_for_count(prepares, 1));

  // The host is down again and can't reconnect
  hold_startups.store(true);
  EXPECT_TRUE(session.execute(QueryRequest::ConstPtr(close_request))->wait_for(WAIT_FOR_TIME));
  EXPECT_TRUE(wait_for_count(notifications->down, 2));
  EXPECT_TRUE(wait_for_count(startups, 1));

  // This closes the connection that's used to prepare statements. Wait until it's handled, because
  // the host would otherwise be up again.
  add_logging_critera("Prepare request timed out on host 127.0.0.2");
  cluster.stop(2);
  EXPECT_TRUE(wait_for_log());

  hold_prepares.store(false);
  hold_startups.store(false);
  ASSERT_EQ(cluster.start(2), 0);
  EXPECT_TRUE(wait_until_used(&session, prepared, address));

  close(&session);
  EXPECT_EQ(2, notifications->up.load());
}

/**
 * Verify that the host listener is notified if a host is only used by an execution profile.
 */
TEST_F(PreparedUnitTest, NotifyHostOfExecutionProfile) {
  const Address address("127.0.0.2", 9042);
  PrepareStatements statements;

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQuery(&statements));

  mockssandra::SimpleCluster cluster(builder.build(), 2);
  ASSERT_EQ(cluster.start_all(), 0);

  HostNotifications::Ptr notifications(new HostNotifications(address));

  Config config;
  config.set_constant_reconnect(100);
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_host_listener(notifications);
  config.default_profile().whitelist().push_back("127.0.0.1");

  ExecutionProfile profile;
  profile.set_load_balancing_policy(new RoundRobinPolicy());
  config.set_execution_profile("profile", &profile);

  Session session;
  connect(config, &session);
  ASSERT_TRUE(prepare(&session, PREPARED_QUERY));
  EXPECT_TRUE(wait_for_count(notifications->up, 1));

  cluster.stop(2);
  EXPECT_TRUE(wait_for_count(notifications->down, 1));

  ASSERT_EQ(cluster.start(2), 0);
  EXPECT_TRUE(wait_for_count(notifications->up, 2));

  cluster.remove(2);
  EXPECT_TRUE(wait_for_count(notifications->removed, 1));

  close(&session);
  EXPECT_EQ(2, notifications->up.load());
  EXPECT_EQ(2, notifications->down.load());
}
