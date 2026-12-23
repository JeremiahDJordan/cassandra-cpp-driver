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
#include "result_iterator.hpp"
#include "session.hpp"
#include "set.hpp"
#include "uuids.hpp"

using namespace mockssandra;
using datastax::internal::ScopedMutex;
using datastax::internal::Set;
using datastax::internal::core::Config;
using datastax::internal::core::ConstantSpeculativeExecutionPolicy;
using datastax::internal::core::ExecuteRequest;
using datastax::internal::core::Future;
using datastax::internal::core::Prepared;
using datastax::internal::core::ProtocolVersion;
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
 * Mock table with columns "a", "b", and "z"; altering inserts "new" before "z".
 */
struct AlteredTable {
  AlteredTable()
      : is_altered(false)
      , is_prepared(true)
      , execute_count(0)
      , skip_metadata_count(0) {}

  void encode_columns(String* body) const {
    encode_string("ks", body);
    encode_string("test", body);
    encode_column("a", body);
    encode_column("b", body);
    if (is_altered.load()) encode_column("new", body);
    encode_column("z", body);
  }

  int column_count() const { return is_altered.load() ? 4 : 3; }

  static void encode_column(const String& name, String* body) {
    encode_string(name, body);
    body->push_back(0);
    body->push_back(CASS_VALUE_TYPE_INT);
  }

  datastax::internal::Atomic<bool> is_altered;
  datastax::internal::Atomic<bool> is_prepared;
  datastax::internal::Atomic<int> execute_count;
  datastax::internal::Atomic<int> skip_metadata_count;
};

class PrepareAlteredTable : public Action {
public:
  PrepareAlteredTable(AlteredTable* table)
      : table_(table) {}

  void on_run(Request* request) const {
    table_->is_prepared.store(true);
    String body;
    encode_int32(RESULT_PREPARED, &body);
    encode_string("id", &body);
    encode_int32(0, &body); // Flags
    encode_int32(0, &body); // Column count
    if (request->version() >= 4) {
      encode_int32(0, &body); // Primary key count
    }
    encode_int32(RESULT_FLAG_GLOBAL_TABLESPEC, &body);
    encode_int32(table_->column_count(), &body);
    table_->encode_columns(&body);
    request->write(OPCODE_RESULT, body);
  }

private:
  AlteredTable* table_;
};

class ExecuteAlteredTable : public Action {
public:
  ExecuteAlteredTable(AlteredTable* table)
      : table_(table) {}

  void on_run(Request* request) const {
    String id;
    QueryParameters params;
    String body;
    if (!request->decode_execute(&id, &params)) {
      request->error(ERROR_PROTOCOL_ERROR, "Invalid execute message");
    } else if (!table_->is_prepared.load()) {
      encode_int32(ERROR_UNPREPARED, &body);
      encode_string("Prepared ID not found", &body);
      encode_string(id, &body);
      request->write(OPCODE_ERROR, body);
    } else {
      bool skip_metadata = (params.flags & CASS_QUERY_FLAG_SKIP_METADATA) != 0;
      table_->execute_count.fetch_add(1);
      if (skip_metadata) table_->skip_metadata_count.fetch_add(1);
      encode_int32(RESULT_ROWS, &body);
      encode_int32(skip_metadata ? RESULT_FLAG_NO_METADATA : RESULT_FLAG_GLOBAL_TABLESPEC, &body);
      encode_int32(table_->column_count(), &body);
      if (!skip_metadata) table_->encode_columns(&body);
      encode_int32(2, &body); // Row count
      for (int row = 1; row <= 2; ++row) {
        for (int column = 0; column < table_->column_count(); ++column) {
          encode_int32(4, &body);
          encode_int32(row * 10 + column, &body);
        }
      }
      request->write(OPCODE_RESULT, body);
    }
  }

private:
  AlteredTable* table_;
};

class PreparedAlterUnitTest : public PreparedUnitTest {
public:
  struct Execution {
    ResponseFuture::Ptr future;
    bool is_finished;
    int column_count; // Table column count
    int execute_count;
    int skip_metadata_count;
  };

  /**
   * Prepares a query, alters the table, and executes it three times.
   */
  static Vector<Execution> execute(const String& query, bool is_prepared, int protocol_version,
                                   bool is_speculative) {
    AlteredTable table;

    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(OPCODE_PREPARE).execute(new PrepareAlteredTable(&table));
    builder.on(OPCODE_EXECUTE).execute(new ExecuteAlteredTable(&table));

    mockssandra::SimpleCluster cluster(builder.build());
    EXPECT_EQ(cluster.start_all(), 0);

    Config config;
    config.contact_points().push_back(Address("127.0.0.1", 9042));
    config.set_protocol_version(ProtocolVersion(protocol_version));
    if (is_speculative) {
      config.set_speculative_execution_policy(new ConstantSpeculativeExecutionPolicy(0, 1));
    }

    Session session;
    connect(config, &session);

    Vector<Execution> executions;
    Prepared::ConstPtr prepared = prepare(&session, query);
    if (prepared) {
      table.is_altered.store(true);
      table.is_prepared.store(is_prepared); // When true, simulates re-prepare by another client

      for (int i = 0; i < 3; ++i) {
        table.execute_count.store(0);
        table.skip_metadata_count.store(0);
        ExecuteRequest::Ptr request(new ExecuteRequest(prepared.get()));
        request->set_is_idempotent(is_speculative);
        Execution execution;
        execution.future =
            ResponseFuture::Ptr(session.execute(ExecuteRequest::ConstPtr(request)));
        execution.is_finished = execution.future->wait_for(WAIT_FOR_TIME);
        execution.column_count = table.column_count();
        execution.execute_count = table.execute_count.load();
        execution.skip_metadata_count = table.skip_metadata_count.load();
        executions.push_back(execution);
      }
    }

    close(&session);
    return executions;
  }

  static void check_rows(const Execution& execution) {
    ASSERT_TRUE(execution.is_finished);
    ASSERT_FALSE(execution.future->error()) << execution.future->error()->message;

    ResultResponse::Ptr result(execution.future->response());
    ASSERT_EQ(execution.column_count, result->column_count());

    datastax::internal::core::ResultIterator iterator(result.get());
    for (int row = 1; row <= 2; ++row) {
      ASSERT_TRUE(iterator.next());
      EXPECT_EQ(row * 10, iterator.row()->get_by_name("a")->as_int32());
      EXPECT_EQ(row * 10 + 2, iterator.row()->get_by_name("new")->as_int32());
      EXPECT_EQ(row * 10 + 3, iterator.row()->get_by_name("z")->as_int32());
    }
  }
};

/**
 * Verify that rows of a prepared "SELECT *" are decoded correctly after adding a column.
 */
TEST_F(PreparedAlterUnitTest, Select) {
  for (int version = 3; version <= 4; ++version) {
    for (int i = 0; i < 4; ++i) {
      bool is_prepared = (i & 1) != 0;
      bool is_speculative = (i & 2) != 0;
      Vector<Execution> executions(execute(PREPARED_QUERY, is_prepared, version, is_speculative));
      ASSERT_EQ(3u, executions.size());

      for (size_t j = 0; j < executions.size(); ++j) {
        check_rows(executions[j]);
        // Only the first execution requests metadata
        EXPECT_EQ(j == 0 && is_prepared ? 2 : 1, executions[j].execute_count);
        EXPECT_EQ(j == 0 && !is_prepared ? 0 : 1, executions[j].skip_metadata_count);
      }
    }
  }
}

/**
 * Verify that non-SELECT statements request metadata and are never re-executed.
 */
TEST_F(PreparedAlterUnitTest, Transaction) {
  const char* queries[] = { "BEGIN TRANSACTION SELECT * FROM test; UPDATE test SET a = 1; "
                            "COMMIT TRANSACTION",
                            "/* SELECT */ UPDATE test SET a = 1" };

  for (int i = 0; i < 2; ++i) {
    Vector<Execution> executions(execute(queries[i], true, 4, false));
    ASSERT_EQ(3u, executions.size());

    for (size_t j = 0; j < executions.size(); ++j) {
      check_rows(executions[j]);
      EXPECT_EQ(1, executions[j].execute_count);
      EXPECT_EQ(0, executions[j].skip_metadata_count);
    }
  }
}
