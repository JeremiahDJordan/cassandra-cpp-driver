/*
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

#include "loop_test.hpp"

#include "auth.hpp"
#include "connector.hpp"
#include "constants.hpp"
#include "delayed_connector.hpp"
#include "driver_config.hpp"
#include "event_loop.hpp"
#include "request_callback.hpp"
#include "result_response.hpp"
#include "segment.hpp"
#include "ssl.hpp"

#ifdef WIN32
#undef STATUS_TIMEOUT
#endif

using namespace datastax::internal;
using namespace datastax::internal::core;

class ConnectionUnitTest : public LoopTest {
public:
  enum Status {
    STATUS_NEW,
    STATUS_CONNECTED,
    STATUS_ERROR,
    STATUS_ERROR_RESPONSE,
    STATUS_TIMEOUT,
    STATUS_SUCCESS
  };

  struct State {
    State()
        : status(STATUS_NEW) {}

    Connection::Ptr connection;
    Status status;
  };

  class RequestCallback : public SimpleRequestCallback {
  public:
    RequestCallback(Connection* connection, ConnectionUnitTest::State* state)
        : SimpleRequestCallback("SELECT * FROM blah")
        , state_(state)
        , connection_(connection) {}

    virtual void on_internal_set(ResponseMessage* response) {
      connection_->close();
      if (response->response_body()->opcode() == CQL_OPCODE_RESULT) {
        state_->status = ConnectionUnitTest::STATUS_SUCCESS;
      } else {
        state_->status = ConnectionUnitTest::STATUS_ERROR_RESPONSE;
      }
    }

    virtual void on_internal_error(CassError code, const String& message) {
      connection_->close();
      state_->status = ConnectionUnitTest::STATUS_ERROR;
    }

    virtual void on_internal_timeout() {
      state_->status = ConnectionUnitTest::STATUS_TIMEOUT;
      connection_->close();
    }

  private:
    ConnectionUnitTest::State* state_;
    Connection* connection_;
  };

  static void on_connection_connected(Connector* connector, State* state) {
    ASSERT_TRUE(connector->is_ok());
    state->status = STATUS_CONNECTED;
    state->connection = connector->release_connection();
    state->connection->start_heartbeats();
    state->connection->write_and_flush(
        RequestCallback::Ptr(new RequestCallback(state->connection.get(), state)));
  }

  // Responds with a text value whose length is parsed from the query string.
  class SendResult : public mockssandra::Action {
  public:
    virtual void on_run(mockssandra::Request* request) const {
      String query;
      mockssandra::QueryParameters params;
      if (!request->decode_query(&query, &params)) {
        request->error(mockssandra::ERROR_PROTOCOL_ERROR, "Invalid query message");
        return;
      }
      mockssandra::ResultSet result =
          mockssandra::ResultSet::Builder("ks", "table")
              .column("value", mockssandra::Type::text())
              .row(mockssandra::Row::Builder().text(value(atoi(query.c_str()))).build())
              .build();
      request->write(mockssandra::OPCODE_RESULT, result.encode(request->version()));
    }

    static String value(size_t size) {
      String result(size, 0);
      for (size_t i = 0; i < size; ++i) {
        result[i] = 'a' + (i / 1000) % 26;
      }
      return result;
    }
  };

  class CheckCompression : public mockssandra::Action {
  public:
    CheckCompression(bool is_compressed)
        : is_compressed_(is_compressed) {}

    virtual void on_run(mockssandra::Request* request) const {
      EXPECT_EQ(request->client()->uses_lz4(), is_compressed_);
      if (request->version() < 5) {
        EXPECT_EQ((request->flags() & CASS_FLAG_COMPRESSION) != 0, is_compressed_);
      }
      run_next(request);
    }

  private:
    const bool is_compressed_;
  };

  void check_lz4(ProtocolVersion version, bool is_supported, bool is_compressed,
                 bool is_ssl = false) {
    mockssandra::SimpleRequestHandlerBuilder builder;
    if (is_supported) builder.on(mockssandra::OPCODE_OPTIONS).supported_lz4();
    builder.on(mockssandra::OPCODE_QUERY)
        .execute(new CheckCompression(is_compressed))
        .execute(new SendResult());
    mockssandra::SimpleCluster cluster(builder.build());
    ConnectionSettings settings;
    if (is_ssl) settings = use_ssl(&cluster);
    ASSERT_EQ(cluster.start_all(), 0);

    int remaining = -1;
    settings.compression = CASS_COMPRESSION_LZ4;
    Connector::Ptr connector(
        new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))), version,
                      bind_callback(on_connected_request_results, &remaining)));
    connector->with_settings(settings)->connect(loop());

    uv_run(loop(), UV_RUN_DEFAULT);

    EXPECT_EQ(remaining, 0);
  }

  // Sends a partial response body and closes the connection.
  class SendPartOfResult : public mockssandra::Action {
  public:
    virtual void on_run(mockssandra::Request* request) const {
      String data("\x84\0", 2); // Version and flags
      data.push_back(static_cast<char>(request->stream() >> 8));
      data.push_back(static_cast<char>(request->stream()));
      data.push_back(static_cast<char>(CQL_OPCODE_RESULT));
      data.append("\0\x10\0\0", 4); // Length
      data.append(200 * 1024, 0);
      request->client()->write(data);
      request->close();
    }
  };

  // Responds with segments that Cassandra doesn't send, most of them invalid (protocol v5).
  class SendSegments : public mockssandra::Action {
  public:
    enum Type {
      INVALID_HEADER_CHECKSUM,
      INVALID_PAYLOAD_CHECKSUM,
      INCOMPLETE_MESSAGE,
      SELF_CONTAINED_WITHIN_SPLIT_MESSAGE,
      MORE_THAN_THE_SPLIT_MESSAGE,
      INVALID_CHECKSUM_WITHIN_SPLIT_MESSAGE,
      INVALID_LENGTH_AFTER_A_MESSAGE,
      INVALID_VERSION,
      INVALID_VERSION_OF_SPLIT_MESSAGE,
      LAST_INVALID = INVALID_VERSION_OF_SPLIT_MESSAGE,
      SPLIT_HEADER
    };

    SendSegments(Type type)
        : type_(type) {}

    virtual void on_run(mockssandra::Request* request) const {
      String header("\x85\0", 2); // Version and flags
      header.push_back(static_cast<char>(request->stream() >> 8));
      header.push_back(static_cast<char>(request->stream()));
      header.push_back(static_cast<char>(CQL_OPCODE_RESULT));
      const String small(header + String("\0\0\0\4\0\0\0\1", 8)); // Void
      const String large(header + String("\0\4\0\0\0\0\0\1", 8)); // 256 KB
      const String part(CASS_SEGMENT_MAX_PAYLOAD_SIZE, 0);
      const String first(large + part.substr(large.size()));

      String data;
      switch (type_) {
        case INVALID_HEADER_CHECKSUM:
          data = segment(small, true);
          data[4] ^= 1;
          break;
        case INVALID_PAYLOAD_CHECKSUM:
          data = segment(small, true);
          data[data.size() - 1] ^= 1;
          break;
        case INCOMPLETE_MESSAGE:
          data = segment(small.substr(0, small.size() - 1), true);
          break;
        case SELF_CONTAINED_WITHIN_SPLIT_MESSAGE:
          data = segment(first, false) + segment(small, true);
          break;
        case MORE_THAN_THE_SPLIT_MESSAGE:
          data = segment(first, false) + segment(part, false) + segment(part, false);
          break;
        case INVALID_CHECKSUM_WITHIN_SPLIT_MESSAGE:
          data = segment(first, false) + segment(part, false);
          data[data.size() - 1] ^= 1;
          break;
        case INVALID_LENGTH_AFTER_A_MESSAGE:
          data = segment(small + large, true);
          break;
        case INVALID_VERSION:
          data = segment("\x84" + small.substr(1), true);
          break;
        case INVALID_VERSION_OF_SPLIT_MESSAGE:
          data = segment("\x84" + first.substr(1), false) + segment(part, false) +
                 segment(part.substr(0, large.size() + 256 * 1024 - 4 - 2 * part.size()), false);
          break;
        case SPLIT_HEADER:
          data = segment(small.substr(0, 5), false) + segment(small.substr(5), false);
          break;
      }
      request->client()->write(data);
    }

  private:
    static String segment(const String& payload, bool is_self_contained) {
      String result;
      append(payload.size() | (is_self_contained ? 1 << 17 : 0), 3, &result);
      append(segment_crc24(result.data(), 3), 3, &result);
      result.append(payload);
      append(segment_crc32(payload.data(), payload.size()), 4, &result);
      return result;
    }

    static void append(uint32_t value, int size, String* output) {
      for (int i = 0; i < size; ++i) {
        output->push_back(static_cast<char>(value >> (8 * i)));
      }
    }

  private:
    const Type type_;
  };

  class ResultCallback : public SimpleRequestCallback {
  public:
    ResultCallback(Connection* connection, const String& size, int* remaining)
        : SimpleRequestCallback(size)
        , connection_(connection)
        , size_(atoi(size.c_str()))
        , remaining_(remaining) {}

    virtual void on_internal_set(ResponseMessage* response) {
      if (--*remaining_ == 0) connection_->close();
      ASSERT_EQ(response->opcode(), CQL_OPCODE_RESULT);
      ResultResponse* result = static_cast<ResultResponse*>(response->response_body().get());
      ASSERT_EQ(result->row_count(), 1);
      EXPECT_TRUE(result->first_row().values[0].to_string() == SendResult::value(size_));
    }

    virtual void on_internal_error(CassError code, const String& message) {
      ADD_FAILURE() << message;
      connection_->close();
    }

    virtual void on_internal_timeout() {
      ADD_FAILURE() << "Request timed out";
      connection_->close();
    }

  private:
    Connection* connection_;
    size_t size_;
    int* remaining_;
  };

  static void on_connected_request_results(Connector* connector, int* remaining) {
    ASSERT_TRUE(connector->is_ok());
    const char* sizes[] = { "3000000", "10", "65536", "70000", "0", "140000", "500000", "20" };
    *remaining = sizeof(sizes) / sizeof(sizes[0]);
    Connection::Ptr connection(connector->release_connection());
    for (int i = 0; i < *remaining; ++i) {
      const String query(sizes[i] + String(100, ' ')); // Gets smaller with compression
      connection->write(
          ResultCallback::Ptr(new ResultCallback(connection.get(), query, remaining)));
    }
    connection->flush();
  }

  void check_shared_read_buffer(bool is_ssl) {
    mockssandra::SimpleCluster cluster(simple());
    ConnectionSettings settings;
    if (is_ssl) settings = use_ssl(&cluster);
    ASSERT_EQ(cluster.start_all(), 0);

    EventLoop event_loop;
    loop()->data = &event_loop;

    State states[10];
    Vector<Connector::Ptr> connectors;
    for (size_t i = 0; i < 10; ++i) {
      connectors.push_back(Connector::Ptr(
          new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))), PROTOCOL_VERSION,
                        bind_callback(on_connection_connected, &states[i]))));
      connectors[i]->with_settings(settings)->connect(loop());
    }

    uv_run(loop(), UV_RUN_DEFAULT);
    loop()->data = NULL;

    for (size_t i = 0; i < 10; ++i) {
      EXPECT_EQ(states[i].status, STATUS_SUCCESS);
    }
    EXPECT_EQ(event_loop.read_buffers()->size(), 1u);
  }

  // Sends a response and an event at once, so that the last TLS record has the end of the response
  // and the event.
  class SendResultAndEvent : public mockssandra::Action {
  public:
    virtual void on_run(mockssandra::Request* request) const {
      const String result(String("\0\0\0\1", 4) + String(40000, 0)); // Void
      const String event(mockssandra::StatusChangeEvent::encode(mockssandra::StatusChangeEvent::UP,
                                                                Address("127.0.0.1", PORT)));
      request->client()->write(message(request->stream(), CQL_OPCODE_RESULT, result) +
                               message(-1, CQL_OPCODE_EVENT, event));
    }

  private:
    static String message(int16_t stream, int8_t opcode, const String& body) {
      String result("\x84\0", 2); // Version and flags
      result.push_back(static_cast<char>(stream >> 8));
      result.push_back(static_cast<char>(stream));
      result.push_back(opcode);
      const size_t size = body.size();
      for (int shift = 24; shift >= 0; shift -= 8) {
        result.push_back(static_cast<char>(size >> shift));
      }
      return result + body;
    }
  };

  class EventListener : public ConnectionListener {
  public:
    EventListener()
        : event_count(0) {}

    virtual void on_event(const EventResponse::Ptr& response) {
      EXPECT_EQ(response->status_change(), EventResponse::UP);
      ++event_count;
    }

    State state;
    int event_count;
  };

  // Sends another request after the response.
  class FirstRequestCallback : public SimpleRequestCallback {
  public:
    FirstRequestCallback(Connection* connection, ConnectionUnitTest::State* state)
        : SimpleRequestCallback("result and event")
        , state_(state)
        , connection_(connection) {}

    virtual void on_internal_set(ResponseMessage* response) {
      EXPECT_EQ(response->opcode(), CQL_OPCODE_RESULT);
      connection_->write_and_flush(ConnectionUnitTest::RequestCallback::Ptr(
          new ConnectionUnitTest::RequestCallback(connection_, state_)));
    }

    virtual void on_internal_error(CassError code, const String& message) {
      ADD_FAILURE() << message;
      connection_->close();
    }

    virtual void on_internal_timeout() {
      ADD_FAILURE() << "Request timed out";
      connection_->close();
    }

  private:
    ConnectionUnitTest::State* state_;
    Connection* connection_;
  };

  static void on_connected_result_and_event(Connector* connector, EventListener* listener) {
    ASSERT_TRUE(connector->is_ok());
    State* state = &listener->state;
    state->connection = connector->release_connection();
    state->connection->set_listener(listener);
    state->connection->write_and_flush(
        FirstRequestCallback::Ptr(new FirstRequestCallback(state->connection.get(), state)));
  }

  void check_close_during_large_response(bool is_ssl) {
    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(mockssandra::OPCODE_QUERY).execute(new SendPartOfResult());
    mockssandra::SimpleCluster cluster(builder.build());
    ConnectionSettings settings;
    if (is_ssl) settings = use_ssl(&cluster);
    ASSERT_EQ(cluster.start_all(), 0);

    State state;
    Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                           PROTOCOL_VERSION,
                                           bind_callback(on_connection_connected, &state)));
    connector->with_settings(settings)->connect(loop());

    uv_run(loop(), UV_RUN_DEFAULT);

    EXPECT_EQ(state.status, STATUS_ERROR);
  }

  static void on_connection_error_code(Connector* connector,
                                       Connector::ConnectionError* error_code) {
    if (!connector->is_ok()) {
      *error_code = connector->error_code();
    }
  }

  static void on_connection_close(Connector* connector, bool* is_closed) {
    if (connector->error_code() == Connector::CONNECTION_ERROR_CLOSE) {
      *is_closed = true;
    }
  }

  static void on_delayed_connected(DelayedConnector* connector, State* state) {
    ASSERT_TRUE(connector->is_ok());
    state->status = STATUS_CONNECTED;
    state->connection = connector->release_connection();
    state->connection->start_heartbeats();
    state->connection->write_and_flush(
        RequestCallback::Ptr(new RequestCallback(state->connection.get(), state)));
  }

  static void on_delayed_error_code(DelayedConnector* connector,
                                    Connector::ConnectionError* error_code) {
    if (!connector->is_ok()) {
      *error_code = connector->error_code();
    }
  }
};

TEST_F(ConnectionUnitTest, Simple) {
  mockssandra::SimpleCluster cluster(simple());
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_connected, &state)));

  connector->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);
}

TEST_F(ConnectionUnitTest, Keyspace) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY).use_keyspace("foo").validate_query().void_result();
  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_connected, &state)));

  connector->with_keyspace("foo")->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);
  ASSERT_TRUE(static_cast<bool>(state.connection));
  EXPECT_EQ(state.connection->keyspace(), "foo");
}

TEST_F(ConnectionUnitTest, Auth) {
  mockssandra::SimpleCluster cluster(auth());
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_connected, &state)));

  ConnectionSettings settings;
  settings.auth_provider.reset(new PlainTextAuthProvider("cassandra", "cassandra"));

  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);
}

TEST_F(ConnectionUnitTest, Ssl) {
  mockssandra::SimpleCluster cluster(simple());
  ConnectionSettings settings(use_ssl(&cluster));
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_connected, &state)));
  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);
}

TEST_F(ConnectionUnitTest, LargeResponses) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY).execute(new SendResult());
  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  int remaining = -1;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connected_request_results, &remaining)));
  connector->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(remaining, 0);
}

TEST_F(ConnectionUnitTest, LargeResponsesV5) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY).execute(new SendResult());
  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  int remaining = -1;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         CASS_PROTOCOL_VERSION_V5,
                                         bind_callback(on_connected_request_results, &remaining)));
  connector->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(remaining, 0);
}

TEST_F(ConnectionUnitTest, SslLargeResponsesV5) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY).execute(new SendResult());
  mockssandra::SimpleCluster cluster(builder.build());
  ConnectionSettings settings(use_ssl(&cluster));
  ASSERT_EQ(cluster.start_all(), 0);

  int remaining = -1;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         CASS_PROTOCOL_VERSION_V5,
                                         bind_callback(on_connected_request_results, &remaining)));
  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(remaining, 0);
}

#if defined(HAVE_LZ4)
TEST_F(ConnectionUnitTest, Lz4) { check_lz4(CASS_PROTOCOL_VERSION_V5, true, true); }

TEST_F(ConnectionUnitTest, SslLz4) { check_lz4(CASS_PROTOCOL_VERSION_V5, true, true, true); }

TEST_F(ConnectionUnitTest, Lz4NotSupported) { check_lz4(CASS_PROTOCOL_VERSION_V5, false, false); }

TEST_F(ConnectionUnitTest, Lz4WithProtocolV3) { check_lz4(CASS_PROTOCOL_VERSION_V3, true, true); }

TEST_F(ConnectionUnitTest, Lz4WithProtocolV4) { check_lz4(CASS_PROTOCOL_VERSION_V4, true, true); }

TEST_F(ConnectionUnitTest, SslLz4WithProtocolV4) {
  check_lz4(CASS_PROTOCOL_VERSION_V4, true, true, true);
}

TEST_F(ConnectionUnitTest, Lz4SomeHostsWithProtocolV4) {
  const Address with_lz4("127.0.0.1", PORT);
  const Address without_lz4("127.0.0.2", PORT);

  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_OPTIONS)
      .is_address(with_lz4)
      .then(mockssandra::Action::Builder().supported_lz4())
      .supported();
  builder.on(mockssandra::OPCODE_QUERY)
      .is_address(with_lz4)
      .then(mockssandra::Action::Builder()
                .execute(new CheckCompression(true))
                .execute(new SendResult()))
      .execute(new CheckCompression(false))
      .execute(new SendResult());
  mockssandra::SimpleCluster cluster(builder.build(), 2);
  ASSERT_EQ(cluster.start_all(), 0);

  int remaining[] = { -1, -1 };
  ConnectionSettings settings;
  settings.compression = CASS_COMPRESSION_LZ4;
  Connector::Ptr connectors[] = {
    Connector::Ptr(new Connector(Host::Ptr(new Host(with_lz4)), CASS_PROTOCOL_VERSION_V4,
                                 bind_callback(on_connected_request_results, &remaining[0]))),
    Connector::Ptr(new Connector(Host::Ptr(new Host(without_lz4)), CASS_PROTOCOL_VERSION_V4,
                                 bind_callback(on_connected_request_results, &remaining[1])))
  };
  connectors[0]->with_settings(settings)->connect(loop());
  connectors[1]->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(remaining[0], 0);
  EXPECT_EQ(remaining[1], 0);
}
#endif

TEST_F(ConnectionUnitTest, AuthV5) {
  mockssandra::SimpleCluster cluster(auth());
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         CASS_PROTOCOL_VERSION_V5,
                                         bind_callback(on_connection_connected, &state)));

  ConnectionSettings settings;
  settings.auth_provider.reset(new PlainTextAuthProvider("cassandra", "cassandra"));
  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);
}

TEST_F(ConnectionUnitTest, InvalidSegments) {
  for (int type = SendSegments::INVALID_HEADER_CHECKSUM; type <= SendSegments::LAST_INVALID;
       ++type) {
    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(mockssandra::OPCODE_QUERY)
        .execute(new SendSegments(static_cast<SendSegments::Type>(type)));
    mockssandra::SimpleCluster cluster(builder.build());
    ASSERT_EQ(cluster.start_all(), 0);

    State state;
    Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                           CASS_PROTOCOL_VERSION_V5,
                                           bind_callback(on_connection_connected, &state)));
    connector->connect(loop());

    uv_run(loop(), UV_RUN_DEFAULT);

    EXPECT_EQ(state.status, STATUS_ERROR) << "Type " << type;
    EXPECT_TRUE(state.connection->is_defunct()) << "Type " << type;
  }
}

TEST_F(ConnectionUnitTest, SplitHeader) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY).execute(new SendSegments(SendSegments::SPLIT_HEADER));
  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         CASS_PROTOCOL_VERSION_V5,
                                         bind_callback(on_connection_connected, &state)));
  connector->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);
}

TEST_F(ConnectionUnitTest, SslLargeResponses) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY).execute(new SendResult());
  mockssandra::SimpleCluster cluster(builder.build());
  ConnectionSettings settings(use_ssl(&cluster));
  ASSERT_EQ(cluster.start_all(), 0);

  int remaining = -1;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connected_request_results, &remaining)));
  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(remaining, 0);
}

TEST_F(ConnectionUnitTest, SslResultAndEvent) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY)
      .is_query("result and event")
      .then(new SendResultAndEvent())
      .void_result();
  mockssandra::SimpleCluster cluster(builder.build());
  ConnectionSettings settings(use_ssl(&cluster));
  ASSERT_EQ(cluster.start_all(), 0);

  EventListener listener;
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connected_result_and_event, &listener)));
  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(listener.state.status, STATUS_SUCCESS);
  EXPECT_EQ(listener.event_count, 1);
}

TEST_F(ConnectionUnitTest, CloseDuringLargeResponse) { check_close_during_large_response(false); }

TEST_F(ConnectionUnitTest, SslCloseDuringLargeResponse) { check_close_during_large_response(true); }

TEST_F(ConnectionUnitTest, SharedReadBuffer) { check_shared_read_buffer(false); }

TEST_F(ConnectionUnitTest, SslSharedReadBuffer) { check_shared_read_buffer(true); }

TEST_F(ConnectionUnitTest, Refused) {
  // Don't start cluster

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_error_code, &error_code)));
  connector->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_CONNECT, error_code);
}

TEST_F(ConnectionUnitTest, Close) {
  mockssandra::SimpleCluster cluster(simple());
  cluster.use_close_immediately();
  ASSERT_EQ(cluster.start_all(), 0);

  Vector<Connector::Ptr> connectors;

  bool is_closed(false);
  for (size_t i = 0; i < 10; ++i) {
    Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                           PROTOCOL_VERSION,
                                           bind_callback(on_connection_close, &is_closed)));
    connector->connect(loop());
    connectors.push_back(connector);
  }

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_TRUE(is_closed);
}

TEST_F(ConnectionUnitTest, SslClose) {
  mockssandra::SimpleCluster cluster(simple());
  ConnectionSettings settings(use_ssl(&cluster));
  cluster.use_close_immediately();
  ASSERT_EQ(cluster.start_all(), 0);

  Vector<Connector::Ptr> connectors;

  bool is_closed(false);
  for (size_t i = 0; i < 10; ++i) {
    Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                           PROTOCOL_VERSION,
                                           bind_callback(on_connection_close, &is_closed)));
    connector->with_settings(settings)->connect(loop());
    connectors.push_back(connector);
  }

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_TRUE(is_closed);
}

TEST_F(ConnectionUnitTest, Cancel) {
  mockssandra::SimpleCluster cluster(simple());
  ASSERT_EQ(cluster.start_all(), 0);

  Vector<Connector::Ptr> connectors;

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  for (size_t i = 0; i < 10; ++i) {
    Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                           PROTOCOL_VERSION,
                                           bind_callback(on_connection_error_code, &error_code)));
    connector->connect(loop());
    connectors.push_back(connector);
  }

  Vector<Connector::Ptr>::iterator it = connectors.begin();
  while (it != connectors.end()) {
    (*it)->cancel();
    uv_run(loop(), UV_RUN_NOWAIT);
    it++;
  }

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_CANCELED, error_code);
}

TEST_F(ConnectionUnitTest, SslCancel) {
  mockssandra::SimpleCluster cluster(simple());
  ConnectionSettings settings(use_ssl(&cluster));
  ASSERT_EQ(cluster.start_all(), 0);

  Vector<Connector::Ptr> connectors;

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  for (size_t i = 0; i < 10; ++i) {
    Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                           PROTOCOL_VERSION,
                                           bind_callback(on_connection_error_code, &error_code)));
    connector->with_settings(settings)->connect(loop());
    connectors.push_back(connector);
  }

  Vector<Connector::Ptr>::iterator it = connectors.begin();
  while (it != connectors.end()) {
    (*it)->cancel();
    uv_run(loop(), UV_RUN_NOWAIT);
    it++;
  }

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_CANCELED, error_code);
}

TEST_F(ConnectionUnitTest, Timeout) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_STARTUP).no_result(); // Don't return a response
  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_error_code, &error_code)));

  ConnectionSettings settings;
  settings.connect_timeout_ms = 200;

  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_TIMEOUT, error_code);
}

TEST_F(ConnectionUnitTest, InvalidKeyspace) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY).use_keyspace("foo").validate_query().void_result();
  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_error_code, &error_code)));
  connector->with_keyspace("invalid")->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_KEYSPACE, error_code);
}

TEST_F(ConnectionUnitTest, InvalidProtocol) {
  mockssandra::SimpleCluster cluster(simple());
  ASSERT_EQ(cluster.start_all(), 0);

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         0x7F, // Invalid protocol version
                                         bind_callback(on_connection_error_code, &error_code)));
  connector->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_INVALID_PROTOCOL, error_code);
}

TEST_F(ConnectionUnitTest, DeprecatedProtocol) {
  mockssandra::SimpleCluster cluster(
      mockssandra::SimpleRequestHandlerBuilder().with_supported_protocol_versions(1, 2).build());
  cluster.start_all();

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_error_code, &error_code)));
  connector->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_INVALID_PROTOCOL, error_code);
}

TEST_F(ConnectionUnitTest, InvalidAuth) {
  mockssandra::SimpleCluster cluster(auth());
  ASSERT_EQ(cluster.start_all(), 0);

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_error_code, &error_code)));

  ConnectionSettings settings;
  settings.auth_provider.reset(new PlainTextAuthProvider("invalid", "invalid"));

  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_AUTH, error_code);
}

TEST_F(ConnectionUnitTest, InvalidNoSsl) {
  mockssandra::SimpleCluster cluster(simple());
  ASSERT_EQ(cluster.start_all(), 0); // Start without ssl

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_error_code, &error_code)));

  SslContext::Ptr ssl_context(SslContextFactory::create());

  ConnectionSettings settings;
  settings.socket_settings.ssl_context = ssl_context;
  settings.socket_settings.hostname_resolution_enabled = true;

  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_SSL_HANDSHAKE, error_code);
}

TEST_F(ConnectionUnitTest, InvalidSsl) {
  mockssandra::SimpleCluster cluster(simple());
  use_ssl(&cluster);
  ASSERT_EQ(cluster.start_all(), 0);

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  Connector::Ptr connector(new Connector(Host::Ptr(new Host(Address("127.0.0.1", PORT))),
                                         PROTOCOL_VERSION,
                                         bind_callback(on_connection_error_code, &error_code)));

  SslContext::Ptr ssl_context(SslContextFactory::create()); // No trusted cert

  ConnectionSettings settings;
  settings.socket_settings.ssl_context = ssl_context;
  settings.socket_settings.hostname_resolution_enabled = true;

  connector->with_settings(settings)->connect(loop());

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_ERROR_SSL_VERIFY, error_code);
}

TEST_F(ConnectionUnitTest, Delayed) {
  mockssandra::SimpleCluster cluster(simple());
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  DelayedConnector::Ptr connector(
      new DelayedConnector(Host::Ptr(new Host(Address("127.0.0.1", PORT))), PROTOCOL_VERSION,
                           bind_callback(on_delayed_connected, &state)));

  connector->delayed_connect(loop(), 500);

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);
}

TEST_F(ConnectionUnitTest, DelayedCancel) {
  mockssandra::SimpleCluster cluster(simple());
  ASSERT_EQ(cluster.start_all(), 0);

  State state;
  DelayedConnector::Ptr connector(
      new DelayedConnector(Host::Ptr(new Host(Address("127.0.0.1", PORT))), PROTOCOL_VERSION,
                           bind_callback(on_delayed_connected, &state)));

  connector->delayed_connect(loop(), 500);

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(state.status, STATUS_SUCCESS);

  ASSERT_EQ(cluster.start_all(), 0);

  Vector<DelayedConnector::Ptr> connectors;

  Connector::ConnectionError error_code(Connector::CONNECTION_OK);
  for (size_t i = 0; i < 10; ++i) {
    DelayedConnector::Ptr connector(
        new DelayedConnector(Host::Ptr(new Host(Address("127.0.0.1", PORT))), PROTOCOL_VERSION,
                             bind_callback(on_delayed_error_code, &error_code)));
    connector->delayed_connect(loop(), 500);
    connectors.push_back(connector);
  }

  Vector<DelayedConnector::Ptr>::iterator it = connectors.begin();
  while (it != connectors.end()) {
    (*it)->cancel();
    uv_run(loop(), UV_RUN_NOWAIT);
    it++;
  }

  uv_run(loop(), UV_RUN_DEFAULT);

  EXPECT_EQ(Connector::CONNECTION_CANCELED, error_code);
}
