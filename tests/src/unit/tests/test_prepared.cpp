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

#include "batch_request.hpp"
#include "execute_request.hpp"
#include "md5.hpp"
#include "prepared.hpp"
#include "query_request.hpp"
#include "result_iterator.hpp"
#include "session.hpp"
#include "set.hpp"
#include "uuids.hpp"

using namespace mockssandra;
using datastax::internal::ScopedMutex;
using datastax::internal::Set;
using datastax::internal::core::BatchRequest;
using datastax::internal::core::Config;
using datastax::internal::core::ExecuteRequest;
using datastax::internal::core::Future;
using datastax::internal::core::Prepared;
using datastax::internal::core::ProtocolVersion;
using datastax::internal::core::QueryRequest;
using datastax::internal::core::ResponseFuture;
using datastax::internal::core::ResultResponse;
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

    void clear() {
      ScopedMutex l(&mutex_);
      statements_.clear();
    }

    bool contains_id(const Address& address, const String& id) const {
      ScopedMutex l(&mutex_);
      return statements_.count(to_key(address, id)) > 0;
    }

    bool contains_query(const Address& address, const String& query) const {
      return contains_id(address, generate_id(query));
    }

    static String generate_id(const String& query) {
      datastax::internal::Md5 m;
      m.update(reinterpret_cast<const uint8_t*>(query.data()), query.length());
      uint8_t hash[16];
      m.final(hash);
      return String(reinterpret_cast<const char*>(hash), 16);
    }

  private:
    String to_key(const Address& address, const String& id) const {
      return address.to_string() + "_" + id;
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
    PrepareQuery(PrepareStatements* statements, const String& keyspace = "",
                 const String& table_keyspace = "")
        : statements_(statements)
        , keyspace_(keyspace)
        , table_keyspace_(table_keyspace.empty() ? keyspace : table_keyspace) {}

    void on_run(Request* request) const {
      String query;
      PrepareParameters params;
      if (!request->decode_prepare(&query, &params)) {
        request->error(ERROR_PROTOCOL_ERROR, "Invalid prepare message");
      } else if ((params.keyspace.empty() ? request->client()->keyspace() : params.keyspace) !=
                 keyspace_) {
        request->error(ERROR_INVALID_QUERY, "Invalid keyspace");
      } else {
        String id = statements_->put_query(request->address(), query);
        String body;
        encode_int32(RESULT_PREPARED, &body);
        encode_string(id, &body); // Prepared ID
        if (request->version() >= 5) {
          encode_string("result_metadata_id", &body);
        }
        // Metadata
        bool global_table_spec = !table_keyspace_.empty();
        encode_int32(global_table_spec ? RESULT_FLAG_GLOBAL_TABLESPEC : 0, &body); // Flags
        encode_int32(0, &body);                                                    // Column count
        encode_int32(0, &body); // Primary key count
        if (global_table_spec) {
          encode_string(table_keyspace_, &body);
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
    const String table_keyspace_;
  };

  /**
   * Action that handles PREPARE requests of protocol v5. The ID also depends on the keyspace, which
   * is the one of the request or of the connection. The response to an INSERT without parameters
   * doesn't have the keyspace.
   */
  class PrepareQueryInKeyspace : public Action {
  public:
    PrepareQueryInKeyspace(PrepareStatements* statements)
        : statements_(statements) {}

    void on_run(Request* request) const {
      String query;
      PrepareParameters params;
      if (!request->decode_prepare(&query, &params)) {
        request->error(ERROR_PROTOCOL_ERROR, "Invalid prepare message");
        return;
      }
      const String keyspace(params.keyspace.empty() ? request->client()->keyspace()
                                                    : params.keyspace);
      String body;
      encode_int32(RESULT_PREPARED, &body);
      encode_string(statements_->put_query(request->address(), keyspace + "." + query), &body);
      encode_string("metadata", &body); // Result metadata ID
      const bool has_keyspace = query.find("INSERT") != 0;
      encode_int32(has_keyspace ? static_cast<int32_t>(RESULT_FLAG_GLOBAL_TABLESPEC) : 0, &body);
      encode_int32(0, &body); // Column count
      encode_int32(0, &body); // Primary key count
      if (has_keyspace) {
        encode_string(keyspace, &body);
        encode_string("table", &body);
      }
      encode_int32(0, &body); // Flags of the result metadata
      encode_int32(0, &body); // Column count
      request->write(OPCODE_RESULT, body);
    }

  private:
    PrepareStatements* statements_;
  };

  /**
   * Action that handles PREPARE requests of protocol v5 for a query with a qualified table. It
   * refuses requests that have a keyspace.
   */
  class PrepareQualifiedQuery : public Action {
  public:
    PrepareQualifiedQuery(PrepareStatements* statements)
        : statements_(statements) {}

    void on_run(Request* request) const {
      String query;
      PrepareParameters params;
      if (!request->decode_prepare(&query, &params)) {
        request->error(ERROR_PROTOCOL_ERROR, "Invalid prepare message");
      } else if (!params.keyspace.empty()) {
        request->error(ERROR_INVALID_QUERY, "Keyspace doesn't exist");
      } else {
        String body;
        encode_int32(RESULT_PREPARED, &body);
        encode_string(statements_->put_query(request->address(), query), &body);
        encode_string("metadata", &body); // Result metadata ID
        encode_int32(0, &body);           // Flags
        encode_int32(0, &body);           // Column count
        encode_int32(0, &body);           // Primary key count
        encode_int32(0, &body);           // Flags of the result metadata
        encode_int32(0, &body);           // Column count
        request->write(OPCODE_RESULT, body);
      }
    }

  private:
    PrepareStatements* statements_;
  };

  /**
   * Action that handles BATCH requests that have a single statement.
   */
  class ExecuteBatch : public Action {
  public:
    ExecuteBatch(PrepareStatements* statements, const String& query)
        : statements_(statements)
        , query_(query) {}

    void on_run(Request* request) const {
      String body;
      if (statements_->contains_query(request->address(), query_)) {
        encode_int32(RESULT_VOID, &body);
        request->write(OPCODE_RESULT, body);
      } else {
        encode_int32(ERROR_UNPREPARED, &body);
        encode_string("Prepared ID not found", &body);
        encode_string(PrepareStatements::generate_id(query_), &body);
        request->write(OPCODE_ERROR, body);
      }
    }

  private:
    PrepareStatements* statements_;
    const String query_;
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

  static Future::Ptr execute_batch(Session* session, const Prepared::ConstPtr& prepared) {
    BatchRequest::Ptr batch(new BatchRequest(CASS_BATCH_TYPE_LOGGED));
    batch->add_statement(new ExecuteRequest(prepared.get()));
    return session->execute(BatchRequest::ConstPtr(batch));
  }

  static void use_keyspace(Session* session, const String& keyspace) {
    Future::Ptr future(
        session->execute(QueryRequest::ConstPtr(new QueryRequest("USE " + keyspace))));
    ASSERT_TRUE(future->wait_for(WAIT_FOR_TIME));
    ASSERT_FALSE(future->error()) << future->error()->message;
  }

  static void reprepare(const String& session_keyspace, const String& table_keyspace) {
    const Address address("127.0.0.2", 9042);
    PrepareStatements statements;

    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(OPCODE_PREPARE)
        .execute(new PrepareQuery(&statements, session_keyspace, table_keyspace));
    builder.on(OPCODE_EXECUTE).execute(new ExecuteQuery(&statements, session_keyspace));
    builder.on(OPCODE_QUERY)
        .system_local_dse()
        .system_peers_dse()
        .use_keyspace(session_keyspace)
        .empty_rows_result(1);

    mockssandra::SimpleCluster cluster(builder.build(), 2); // Requires at least 2 nodes
    ASSERT_EQ(cluster.start(1), 0);

    Config config;
    config.set_protocol_version(ProtocolVersion(CASS_PROTOCOL_VERSION_V5));
    config.contact_points().push_back(Address("127.0.0.1", 9042));

    Session session;
    connect(config, &session, session_keyspace.empty() ? "" : "\"" + session_keyspace + "\"");

    Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
    ASSERT_TRUE(prepared);

    ASSERT_EQ(cluster.start(2), 0);
    cluster.event(StatusChangeEvent::up(address));

    for (int i = 0; i < 1000 && !statements.contains_query(address, PREPARED_QUERY); ++i) {
      test::Utils::msleep(10);
    }
    EXPECT_TRUE(statements.contains_query(address, PREPARED_QUERY));

    statements.clear(); // Force re-prepare
    ExecuteRequest::Ptr request(new ExecuteRequest(prepared.get()));
    request->set_host(address);
    Future::Ptr future = session.execute(ExecuteRequest::ConstPtr(request));
    EXPECT_TRUE(future->wait_for(WAIT_FOR_TIME)) << "Timed out waiting to execute prepared query ";
    EXPECT_FALSE(future->error()) << cass_error_desc(future->error()->code) << ": "
                                  << future->error()->message;
    EXPECT_TRUE(statements.contains_query(address, PREPARED_QUERY));

    close(&session);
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
 * Prepares a statement with the result columns "a" and "b".
 */
class PrepareTwoColumns : public Action {
public:
  void on_run(Request* request) const {
    String body;
    encode_int32(RESULT_PREPARED, &body);
    encode_string("id", &body);
    encode_int32(0, &body); // Flags
    encode_int32(0, &body); // Column count
    encode_int32(0, &body); // Primary key count
    encode_int32(RESULT_FLAG_GLOBAL_TABLESPEC, &body);
    encode_int32(2, &body);
    encode_string("ks", &body);
    encode_string("test", &body);
    encode_string("a", &body);
    encode_int16(TYPE_INT, &body);
    encode_string("b", &body);
    encode_int16(TYPE_INT, &body);
    request->write(OPCODE_RESULT, body);
  }
};

/**
 * Returns a row with one column and without metadata.
 */
class ExecuteOneColumn : public Action {
public:
  void on_run(Request* request) const {
    String body;
    encode_int32(RESULT_ROWS, &body);
    encode_int32(RESULT_FLAG_NO_METADATA, &body);
    encode_int32(1, &body); // Column count
    encode_int32(1, &body); // Row count
    encode_int32(4, &body);
    encode_int32(7, &body);
    request->write(OPCODE_RESULT, body);
  }
};

/**
 * Verify that only the execution fails if the statement was prepared before a column was dropped.
 */
TEST_F(PreparedUnitTest, ExecuteAfterColumnDropped) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_QUERY).system_local().system_peers().wait(500).empty_rows_result(1);
  builder.on(OPCODE_PREPARE).execute(new PrepareTwoColumns());
  builder.on(OPCODE_EXECUTE).execute(new ExecuteOneColumn());

  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Config config;
  config.contact_points().push_back(Address("127.0.0.1", 9042));

  Session session;
  connect(config, &session);

  Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
  ASSERT_TRUE(prepared);

  // Waits for its response on the same connection
  Future::Ptr query_future(session.execute(QueryRequest::ConstPtr(new QueryRequest("query"))));

  Future::Ptr future(
      session.execute(ExecuteRequest::ConstPtr(new ExecuteRequest(prepared.get()))));
  bool is_finished = future->wait_for(WAIT_FOR_TIME);
  bool is_query_finished = query_future->wait_for(WAIT_FOR_TIME);
  close(&session);

  ASSERT_TRUE(is_finished);
  ASSERT_TRUE(future->error());
  EXPECT_EQ(CASS_ERROR_LIB_UNEXPECTED_RESPONSE, future->error()->code);

  ASSERT_TRUE(is_query_finished);
  EXPECT_FALSE(query_future->error()) << query_future->error()->message;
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
 * Verify that statements are re-prepared in their original keyspace with protocol v5, both on
 * "UP" and after an "UNPREPARED" error.
 */
TEST_F(PreparedUnitTest, ReprepareInSessionKeyspace) {
  reprepare("CaseSensitive", "other");
}

TEST_F(PreparedUnitTest, ReprepareWithoutSessionKeyspace) { reprepare("", "CaseSensitive"); }

/**
 * Verify that statements are prepared in their keyspace with protocol v5, both on "UP" and after an
 * UNPREPARED error.
 */
TEST_F(PreparedUnitTest, PrepareInKeyspacesWithProtocolV5) {
  const Address address("127.0.0.2", 9042);
  PrepareStatements statements;

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQueryInKeyspace(&statements));
  builder.on(OPCODE_EXECUTE).execute(new ExecuteQuery(&statements, "CaseSensitive"));
  builder.on(OPCODE_QUERY)
      .system_local_dse()
      .system_peers_dse()
      .use_keyspace("CaseSensitive")
      .empty_rows_result(1);

  mockssandra::SimpleCluster cluster(builder.build(), 2);
  ASSERT_EQ(cluster.start(1), 0);

  Config config;
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_protocol_version(ProtocolVersion(CASS_PROTOCOL_VERSION_V5));

  Session session;
  connect(config, &session, "\"CaseSensitive\"");

  // Two statements in the keyspace of the session and one in its own keyspace
  Vector<Prepared::ConstPtr> prepared;
  prepared.push_back(prepare(&session, PREPARED_QUERY));
  prepared.push_back(prepare(&session, "INSERT INTO test (k) VALUES (1)"));
  QueryRequest query(PREPARED_QUERY);
  query.set_keyspace("other");
  ResponseFuture::Ptr future(session.prepare(&query));
  ASSERT_TRUE(future->wait_for(WAIT_FOR_TIME));
  ASSERT_FALSE(future->error());
  prepared.push_back(Prepared::ConstPtr(new Prepared(
      ResultResponse::Ptr(future->response()), future->prepare_request, *future->schema_metadata)));

  ASSERT_EQ(cluster.start(2), 0);
  cluster.event(StatusChangeEvent::up(address));
  const char* queries[] = { "CaseSensitive." PREPARED_QUERY,
                            "CaseSensitive.INSERT INTO test (k) VALUES (1)",
                            "other." PREPARED_QUERY };
  for (int i = 0; i < 3; ++i) {
    for (int j = 0; j < 1000 && !statements.contains_query(address, queries[i]); ++j) {
      test::Utils::msleep(10);
    }
    EXPECT_TRUE(statements.contains_query(address, queries[i])) << queries[i];
  }

  statements.clear();
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(prepared[i]);
    ExecuteRequest::Ptr request(new ExecuteRequest(prepared[i].get()));
    request->set_host(address);
    Future::Ptr execute_future(session.execute(ExecuteRequest::ConstPtr(request)));
    ASSERT_TRUE(execute_future->wait_for(WAIT_FOR_TIME));
    EXPECT_FALSE(execute_future->error()) << execute_future->error()->message;
  }

  close(&session);
}

/**
 * Verify that the statement of a batch is prepared again in the keyspace that the session had when
 * the statement was prepared.
 */
TEST_F(PreparedUnitTest, ReprepareBatchInPreviousSessionKeyspace) {
  PrepareStatements statements;

  Vector<String> keyspaces;
  keyspaces.push_back("first");
  keyspaces.push_back("second");

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQueryInKeyspace(&statements));
  builder.on(OPCODE_BATCH)
      .execute(new ExecuteBatch(&statements, "first.INSERT INTO test (k) VALUES (1)"));
  builder.on(OPCODE_QUERY)
      .system_local_dse()
      .system_peers_dse()
      .use_keyspace(keyspaces)
      .empty_rows_result(1);

  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Config config;
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_protocol_version(ProtocolVersion(CASS_PROTOCOL_VERSION_V5));

  Session session;
  connect(config, &session, "first");

  Prepared::ConstPtr prepared(prepare(&session, "INSERT INTO test (k) VALUES (1)"));
  ASSERT_TRUE(prepared);

  use_keyspace(&session, "second");
  statements.clear();

  Future::Ptr future(execute_batch(&session, prepared));
  ASSERT_TRUE(future->wait_for(WAIT_FOR_TIME));
  EXPECT_FALSE(future->error()) << future->error()->message;

  close(&session);
}

/**
 * Verify that a statement is prepared again in its original keyspace after the session was closed
 * and connected again.
 */
TEST_F(PreparedUnitTest, ReprepareAfterReconnect) {
  PrepareStatements statements;

  Vector<String> keyspaces;
  keyspaces.push_back("first");
  keyspaces.push_back("second");

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQueryInKeyspace(&statements));
  builder.on(OPCODE_EXECUTE).execute(new ExecuteQuery(&statements, "second"));
  builder.on(OPCODE_BATCH).execute(new ExecuteBatch(&statements, "first." PREPARED_QUERY));
  builder.on(OPCODE_QUERY)
      .system_local_dse()
      .system_peers_dse()
      .use_keyspace(keyspaces)
      .empty_rows_result(1);

  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Config config;
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_protocol_version(ProtocolVersion(CASS_PROTOCOL_VERSION_V5));

  Session session;
  connect(config, &session, "first");

  Prepared::ConstPtr prepared(prepare(&session, PREPARED_QUERY));
  ASSERT_TRUE(prepared);

  for (int i = 0; i < 2; ++i) {
    const bool is_batch = i == 1;
    close(&session);
    connect(config, &session, "first");
    use_keyspace(&session, "second");
    statements.clear();

    Future::Ptr future(is_batch ? execute_batch(&session, prepared)
                                : session.execute(ExecuteRequest::ConstPtr(
                                      new ExecuteRequest(prepared.get()))));
    ASSERT_TRUE(future->wait_for(WAIT_FOR_TIME));
    EXPECT_FALSE(future->error()) << (is_batch ? "batch: " : "execute: ")
                                  << future->error()->message;
  }

  close(&session);
}

/**
 * Verify that a statement that was prepared without a keyspace doesn't get the keyspace of the
 * session when it's prepared again.
 */
TEST_F(PreparedUnitTest, ReprepareQualifiedQueryWithoutKeyspace) {
  const String query("INSERT INTO ks.test (k) VALUES (1)");
  PrepareStatements statements;

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQualifiedQuery(&statements));
  builder.on(OPCODE_EXECUTE).execute(new ExecuteQuery(&statements, "second"));
  builder.on(OPCODE_BATCH).execute(new ExecuteBatch(&statements, query));
  builder.on(OPCODE_QUERY)
      .system_local_dse()
      .system_peers_dse()
      .use_keyspace("second")
      .empty_rows_result(1);

  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Config config;
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_protocol_version(ProtocolVersion(CASS_PROTOCOL_VERSION_V5));

  Session session;
  connect(config, &session);

  Prepared::ConstPtr prepared(prepare(&session, query));
  ASSERT_TRUE(prepared);

  use_keyspace(&session, "second");

  // The second execution uses the keyspace that was stored by the first one
  for (int i = 0; i < 2; ++i) {
    statements.clear();
    Future::Ptr future(execute_batch(&session, prepared));
    ASSERT_TRUE(future->wait_for(WAIT_FOR_TIME));
    EXPECT_FALSE(future->error()) << "batch " << i << ": " << future->error()->message;
  }

  statements.clear();
  Future::Ptr future(
      session.execute(ExecuteRequest::ConstPtr(new ExecuteRequest(prepared.get()))));
  ASSERT_TRUE(future->wait_for(WAIT_FOR_TIME));
  EXPECT_FALSE(future->error()) << future->error()->message;

  close(&session);
}

/**
 * A table with a column that was added after the statement was prepared. It uses protocol v5.
 */
class ChangedColumns {
public:
  struct Execution {
    bool skip_metadata;
    String result_metadata_id;
  };

  static void encode_columns(bool is_changed, String* body) {
    encode_string("ks", body);
    encode_string("test", body);
    encode_column("a", body);
    if (is_changed) encode_column("new", body);
    encode_column("z", body);
  }

  class Prepare : public Action {
  public:
    void on_run(Request* request) const {
      String body;
      encode_int32(RESULT_PREPARED, &body);
      encode_string("id", &body);
      encode_string("old", &body); // Result metadata ID
      encode_int32(0, &body);      // Flags
      encode_int32(0, &body);      // Column count
      encode_int32(0, &body);      // Primary key count
      encode_int32(RESULT_FLAG_GLOBAL_TABLESPEC, &body);
      encode_int32(2, &body);
      encode_columns(false, &body);
      request->write(OPCODE_RESULT, body);
    }
  };

  class Execute : public Action {
  public:
    Execute(bool has_more_pages, Vector<Execution>* executions)
        : has_more_pages_(has_more_pages)
        , executions_(executions) {}

    void on_run(Request* request) const {
      String id;
      QueryParameters params;
      if (!request->decode_execute(&id, &params)) {
        request->error(ERROR_PROTOCOL_ERROR, "Invalid execute message");
        return;
      }

      Execution execution;
      execution.skip_metadata = (params.flags & CASS_QUERY_FLAG_SKIP_METADATA) != 0;
      execution.result_metadata_id = params.result_metadata_id;
      executions_->push_back(execution);

      const bool is_changed = params.result_metadata_id != "new";
      const bool no_metadata = !is_changed && execution.skip_metadata;
      int32_t flags = no_metadata ? RESULT_FLAG_NO_METADATA : RESULT_FLAG_GLOBAL_TABLESPEC;
      if (is_changed) flags |= RESULT_FLAG_METADATA_CHANGED;
      if (has_more_pages_) flags |= RESULT_FLAG_HAS_MORE_PAGES;

      String body;
      encode_int32(RESULT_ROWS, &body);
      encode_int32(flags, &body);
      encode_int32(3, &body); // Column count
      if (has_more_pages_) {
        encode_int32(4, &body);
        body.append("page");
      }
      if (is_changed) encode_string("new", &body);
      if (!no_metadata) encode_columns(true, &body);
      encode_int32(2, &body); // Row count
      for (int i = 1; i <= 6; ++i) {
        encode_int32(4, &body);
        encode_int32(i, &body);
      }
      request->write(OPCODE_RESULT, body);
    }

  private:
    const bool has_more_pages_;
    Vector<Execution>* executions_;
  };

private:
  static void encode_column(const String& name, String* body) {
    encode_string(name, body);
    body->push_back(0);
    body->push_back(TYPE_INT);
  }
};

/**
 * Verify that new result metadata is decoded, and that its ID is used for the next executions.
 */
class PreparedNewMetadataUnitTest : public PreparedUnitTest {
public:
  static void execute(bool has_more_pages);
};

void PreparedNewMetadataUnitTest::execute(bool has_more_pages) {
  Vector<ChangedColumns::Execution> executions;

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new ChangedColumns::Prepare());
  builder.on(OPCODE_EXECUTE).execute(new ChangedColumns::Execute(has_more_pages, &executions));
  // Protocol v5 needs a release version of at least 4.0.
  builder.on(OPCODE_QUERY).system_local_dse().system_peers_dse().empty_rows_result(1);

  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Config config;
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_protocol_version(ProtocolVersion(CASS_PROTOCOL_VERSION_V5));

  Session session;
  connect(config, &session);

  Vector<ResponseFuture::Ptr> futures;
  Prepared::ConstPtr prepared = prepare(&session, PREPARED_QUERY);
  for (int i = 0; prepared && i < 3; ++i) {
    futures.push_back(ResponseFuture::Ptr(
        session.execute(ExecuteRequest::ConstPtr(new ExecuteRequest(prepared.get())))));
    EXPECT_TRUE(futures.back()->wait_for(WAIT_FOR_TIME));
  }

  close(&session);
  // Waits for the connections to close, so that no more executions are added. The destructor of the
  // cluster joins the thread.
  cluster.stop_all();

  ASSERT_EQ(3u, futures.size());
  for (size_t i = 0; i < futures.size(); ++i) {
    ASSERT_FALSE(futures[i]->error()) << futures[i]->error()->message;

    ResultResponse::Ptr result(futures[i]->response());
    ASSERT_EQ(3, result->column_count());
    EXPECT_EQ(has_more_pages, result->has_more_pages());
    if (has_more_pages) {
      EXPECT_EQ("page", result->paging_state().to_string());
    }
    datastax::internal::core::ResultIterator iterator(result.get());
    for (int row = 0; row < 2; ++row) {
      ASSERT_TRUE(iterator.next());
      EXPECT_EQ(row * 3 + 1, iterator.row()->get_by_name("a")->as_int32());
      EXPECT_EQ(row * 3 + 2, iterator.row()->get_by_name("new")->as_int32());
      EXPECT_EQ(row * 3 + 3, iterator.row()->get_by_name("z")->as_int32());
    }
    futures[i].reset(); // The next results can't depend on this response
  }

  ASSERT_EQ(3u, executions.size());
  EXPECT_EQ("old", executions[0].result_metadata_id);
  EXPECT_EQ("new", executions[1].result_metadata_id);
  EXPECT_EQ("new", executions[2].result_metadata_id);
  for (size_t i = 0; i < executions.size(); ++i) {
    EXPECT_TRUE(executions[i].skip_metadata);
  }
}

/**
 * Verify that new result metadata is stored with the original keyspace of the statement if the
 * session was closed and connected again.
 */
TEST_F(PreparedNewMetadataUnitTest, KeyspaceAfterReconnect) {
  PrepareStatements statements;
  Vector<ChangedColumns::Execution> executions;

  Vector<String> keyspaces;
  keyspaces.push_back("first");
  keyspaces.push_back("second");

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(OPCODE_PREPARE).execute(new PrepareQueryInKeyspace(&statements));
  builder.on(OPCODE_EXECUTE).execute(new ChangedColumns::Execute(false, &executions));
  builder.on(OPCODE_BATCH).execute(new ExecuteBatch(&statements, "first." PREPARED_QUERY));
  builder.on(OPCODE_QUERY)
      .system_local_dse()
      .system_peers_dse()
      .use_keyspace(keyspaces)
      .empty_rows_result(1);

  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Config config;
  config.contact_points().push_back(Address("127.0.0.1", 9042));
  config.set_protocol_version(ProtocolVersion(CASS_PROTOCOL_VERSION_V5));

  Session session;
  connect(config, &session, "first");

  Prepared::ConstPtr prepared(prepare(&session, PREPARED_QUERY));
  ASSERT_TRUE(prepared);

  close(&session);
  connect(config, &session, "first");
  use_keyspace(&session, "second");

  Future::Ptr future(
      session.execute(ExecuteRequest::ConstPtr(new ExecuteRequest(prepared.get()))));
  ASSERT_TRUE(future->wait_for(WAIT_FOR_TIME));
  EXPECT_FALSE(future->error()) << future->error()->message;

  statements.clear();
  Future::Ptr batch_future(execute_batch(&session, prepared));
  ASSERT_TRUE(batch_future->wait_for(WAIT_FOR_TIME));
  EXPECT_FALSE(batch_future->error()) << batch_future->error()->message;

  close(&session);
}

TEST_F(PreparedNewMetadataUnitTest, OnePage) { execute(false); }

TEST_F(PreparedNewMetadataUnitTest, SeveralPages) { execute(true); }
