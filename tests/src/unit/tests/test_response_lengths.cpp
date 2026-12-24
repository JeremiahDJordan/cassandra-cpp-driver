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

#include <gtest/gtest.h>

#include "error_response.hpp"
#include "metadata.hpp"
#include "protocol.hpp"
#include "response.hpp"
#include "result_iterator.hpp"
#include "result_response.hpp"

using namespace datastax;
using namespace datastax::internal;
using namespace datastax::internal::core;

/**
 * Decodes responses with lengths and counts that don't match their body.
 */
class ResponseLengthsUnitTest : public testing::Test {
public:
  static String int32(int32_t value) {
    String s(sizeof(int32_t), 0);
    encode_int32(&s[0], value);
    return s;
  }

  static String uint16(uint16_t value) {
    String s(sizeof(uint16_t), 0);
    encode_uint16(&s[0], value);
    return s;
  }

  static String string(const String& value) { return uint16(value.size()) + value; }

  static String bytes(const String& value) { return int32(value.size()) + value; }

  /**
   * The start of a rows result with one column, without the number of rows.
   */
  static String rows(const String& type) {
    return int32(CASS_RESULT_KIND_ROWS) + int32(CASS_RESULT_FLAG_GLOBAL_TABLESPEC) + int32(1) +
           string("keyspace") + string("table") + string("column") + type;
  }

  static String frame(uint8_t opcode, const String& body, int32_t length,
                      uint8_t version = CASS_PROTOCOL_VERSION_V4) {
    String s;
    s.push_back(static_cast<char>(0x80 | version));
    s.push_back(0);
    s.append(uint16(0));
    s.push_back(static_cast<char>(opcode));
    return s + int32(length) + body;
  }

  static Response::Ptr decode(const String& frame) {
    ResponseMessage message;
    if (message.decode(frame.data(), frame.size()) <= 0 || !message.is_body_ready()) {
      return Response::Ptr();
    }
    return message.response_body();
  }

  static ResultResponse::Ptr decode_result(const String& body) {
    return ResultResponse::Ptr(decode(frame(CQL_OPCODE_RESULT, body, body.size())));
  }
};

TEST_F(ResponseLengthsUnitTest, FrameLength) {
  const String body(int32(CASS_RESULT_KIND_VOID));
  EXPECT_TRUE(decode(frame(CQL_OPCODE_RESULT, body, body.size())));
  EXPECT_FALSE(decode(frame(CQL_OPCODE_RESULT, body, -1)));
  EXPECT_FALSE(decode(frame(CQL_OPCODE_RESULT, body, CASS_INT32_MIN)));

  // Only a part of a large response
  ResponseMessage message;
  String large(frame(CQL_OPCODE_RESULT, body, 300 * 1024 * 1024));
  EXPECT_EQ(static_cast<ssize_t>(large.size()), message.decode(large.data(), large.size()));
}

static void* limited_malloc(size_t size) { return size > 1024 * 1024 ? NULL : malloc(size); }

TEST_F(ResponseLengthsUnitTest, FrameAllocation) {
  String large(frame(CQL_OPCODE_RESULT, int32(CASS_RESULT_KIND_VOID), CASS_INT32_MAX));
  ScopedPtr<ResponseMessage> message(new ResponseMessage());
  cass_alloc_set_functions(limited_malloc, realloc, free);
  ssize_t result = message->decode(large.data(), large.size());
  cass_alloc_set_functions(NULL, NULL, NULL);
  EXPECT_EQ(-1, result);
}

TEST_F(ResponseLengthsUnitTest, Value) {
  const String varchar(uint16(CASS_VALUE_TYPE_VARCHAR));
  EXPECT_TRUE(decode_result(rows(varchar) + int32(1) + bytes("abc")));
  EXPECT_FALSE(decode_result(rows(varchar) + int32(1) + int32(4) + "abc"));
  EXPECT_FALSE(decode_result(rows(varchar) + int32(1) + int32(CASS_INT32_MAX) + "abc"));

  // The iterator stops at a value that's too long
  ResultResponse::Ptr result(
      decode_result(rows(varchar) + int32(3) + bytes("abc") + int32(100) + "def" + bytes("ghi")));
  ASSERT_TRUE(result);
  ResultIterator iterator(result.get());
  EXPECT_TRUE(iterator.next());
  EXPECT_FALSE(iterator.next());
}

TEST_F(ResponseLengthsUnitTest, Counts) {
  const String type(uint16(CASS_VALUE_TYPE_INT));
  EXPECT_TRUE(decode_result(rows(type) + int32(2) + bytes(int32(1)) + int32(-1)));
  EXPECT_FALSE(decode_result(rows(type) + int32(-1)));
  EXPECT_FALSE(decode_result(rows(type) + int32(4) + bytes(int32(1)) + int32(-1)));

  const String metadata(int32(CASS_RESULT_KIND_ROWS) + int32(CASS_RESULT_FLAG_GLOBAL_TABLESPEC));
  const String table(string("keyspace") + string("table"));
  EXPECT_FALSE(decode_result(metadata + int32(-1) + table + int32(0)));
  EXPECT_FALSE(decode_result(metadata + int32(CASS_INT32_MAX) + table + int32(0)));

  // Rows without columns
  EXPECT_TRUE(decode_result(metadata + int32(0) + table + int32(0)));
  EXPECT_FALSE(decode_result(metadata + int32(0) + table + int32(CASS_INT32_MAX)));
}

TEST_F(ResponseLengthsUnitTest, Collections) {
  const String type(uint16(CASS_VALUE_TYPE_INT));
  const String list(rows(uint16(CASS_VALUE_TYPE_LIST) + type) + int32(1));
  EXPECT_TRUE(decode_result(list + bytes(int32(1) + bytes(int32(1)))));
  EXPECT_FALSE(decode_result(list + bytes(int32(2) + int32(0))));
  EXPECT_FALSE(decode_result(list + bytes(int32(-1) + bytes(int32(1)))));

  const String map(rows(uint16(CASS_VALUE_TYPE_MAP) + type + type) + int32(1));
  EXPECT_TRUE(decode_result(map + bytes(int32(1) + int32(0) + int32(0))));
  EXPECT_FALSE(decode_result(map + bytes(int32(2) + int32(0) + int32(0))));
  EXPECT_FALSE(decode_result(map + bytes(int32(0x40000001) + int32(0) + int32(0))));
}

TEST_F(ResponseLengthsUnitTest, Inet) {
  char buffer[260];
  memset(buffer, 0, sizeof(buffer));
  CassInet inet;
  EXPECT_TRUE(Decoder(buffer, 4, CASS_PROTOCOL_VERSION_V4).as_inet(4, &inet));
  EXPECT_TRUE(Decoder(buffer, 16, CASS_PROTOCOL_VERSION_V4).as_inet(16, &inet));
  EXPECT_TRUE(Decoder(buffer, 0, CASS_PROTOCOL_VERSION_V4).as_inet(0, &inet));
  EXPECT_EQ(0, inet.address_length);
  EXPECT_FALSE(Decoder(buffer, 5, CASS_PROTOCOL_VERSION_V4).as_inet(5, &inet));
  EXPECT_FALSE(Decoder(buffer, 260, CASS_PROTOCOL_VERSION_V4).as_inet(260, &inet));
}

TEST_F(ResponseLengthsUnitTest, DataTypes) {
  String nested;
  for (int i = 0; i < 63; ++i)
    nested.append(uint16(CASS_VALUE_TYPE_TUPLE) + uint16(1));
  const String type(uint16(CASS_VALUE_TYPE_INT));
  EXPECT_TRUE(decode_result(rows(nested + type) + int32(0)));
  EXPECT_FALSE(
      decode_result(rows(uint16(CASS_VALUE_TYPE_TUPLE) + uint16(1) + nested + type) + int32(0)));

  nested.clear();
  for (int i = 0; i < 100000; ++i)
    nested.append(uint16(CASS_VALUE_TYPE_LIST));
  EXPECT_FALSE(decode_result(rows(nested + type) + int32(0)));

  // Elements of an unknown type
  const String unknown(uint16(0x7FFF));
  EXPECT_FALSE(decode_result(rows(uint16(CASS_VALUE_TYPE_LIST) + unknown) + int32(0)));
  EXPECT_FALSE(decode_result(rows(uint16(CASS_VALUE_TYPE_TUPLE) + uint16(1) + unknown) + int32(0)));
}

TEST_F(ResponseLengthsUnitTest, Failures) {
  const String error(int32(CQL_ERROR_READ_FAILURE) + string("message") + uint16(1) + int32(1) +
                     int32(1));
  const String endpoint(String(1, 4) + "abcd" + uint16(1));
  const String data_present(1, 1);

  String body(error + int32(1) + endpoint + data_present);
  EXPECT_TRUE(decode(frame(CQL_OPCODE_ERROR, body, body.size(), CASS_PROTOCOL_VERSION_V5)));
  body = error + int32(-1) + endpoint + data_present;
  EXPECT_FALSE(decode(frame(CQL_OPCODE_ERROR, body, body.size(), CASS_PROTOCOL_VERSION_V5)));
  body = error + int32(CASS_INT32_MAX) + endpoint + data_present;
  EXPECT_FALSE(decode(frame(CQL_OPCODE_ERROR, body, body.size(), CASS_PROTOCOL_VERSION_V5)));
  body = error + int32(1) + String(1, 5) + "abcde" + uint16(1) + data_present;
  EXPECT_FALSE(decode(frame(CQL_OPCODE_ERROR, body, body.size(), CASS_PROTOCOL_VERSION_V5)));

  // Protocol V4 only has the number
  body = error + int32(2) + data_present;
  EXPECT_TRUE(decode(frame(CQL_OPCODE_ERROR, body, body.size())));
  body = error + int32(-1) + data_present;
  EXPECT_FALSE(decode(frame(CQL_OPCODE_ERROR, body, body.size())));
}

TEST_F(ResponseLengthsUnitTest, FunctionFailure) {
  const String body(int32(CQL_ERROR_FUNCTION_FAILURE) + string("message") + string("keyspace") +
                    string("function") + uint16(1) + string("int"));
  Response::Ptr response(decode(frame(CQL_OPCODE_ERROR, body, body.size())));
  ASSERT_TRUE(response);
  const CassErrorResult* error =
      CassErrorResult::to(static_cast<const ErrorResponse*>(response.get()));
  EXPECT_EQ(1u, cass_error_num_arg_types(error));
  const char* arg_type;
  size_t arg_type_length;
  ASSERT_EQ(CASS_OK, cass_error_result_arg_type(error, 0, &arg_type, &arg_type_length));
  EXPECT_EQ("int", String(arg_type, arg_type_length));
  EXPECT_EQ(CASS_ERROR_LIB_INDEX_OUT_OF_BOUNDS,
            cass_error_result_arg_type(error, 1, &arg_type, &arg_type_length));
}

TEST_F(ResponseLengthsUnitTest, Prepared) {
  const String prepared(int32(CASS_RESULT_KIND_PREPARED) + string("id"));
  const String global(int32(CASS_RESULT_FLAG_GLOBAL_TABLESPEC) + int32(1));
  const String column(string("keyspace") + string("table") + string("column") +
                      uint16(CASS_VALUE_TYPE_INT));
  const String no_metadata(int32(CASS_RESULT_FLAG_NO_METADATA) + int32(0));

  ResultResponse::Ptr result(
      decode_result(prepared + global + int32(1) + uint16(0) + column + no_metadata));
  ASSERT_TRUE(result);
  ASSERT_EQ(1u, result->pk_indices().size());

  // Index of a column that doesn't exist
  EXPECT_FALSE(decode_result(prepared + global + int32(1) + uint16(1) + column + no_metadata));
  EXPECT_FALSE(decode_result(prepared + global + int32(-1) + column + no_metadata));

  // Without an ID
  EXPECT_FALSE(decode_result(int32(CASS_RESULT_KIND_PREPARED) + string("") + global + int32(0) +
                             column + no_metadata));

  // No metadata for the parameters
  EXPECT_FALSE(decode_result(prepared + no_metadata + int32(0) + no_metadata));
}

TEST_F(ResponseLengthsUnitTest, ColumnNameOfVoidResult) {
  ResultResponse::Ptr result(decode_result(int32(CASS_RESULT_KIND_VOID)));
  ASSERT_TRUE(result);
  const char* name;
  size_t name_length;
  EXPECT_EQ(CASS_ERROR_LIB_BAD_PARAMS,
            cass_result_column_name(CassResult::to(result.get()), 0, &name, &name_length));
}

TEST_F(ResponseLengthsUnitTest, NoMetadata) {
  ResultResponse::Ptr result(decode_result(int32(CASS_RESULT_KIND_ROWS) +
                                           int32(CASS_RESULT_FLAG_NO_METADATA) + int32(1) +
                                           int32(1) + bytes(int32(1))));
  ASSERT_TRUE(result);
  EXPECT_FALSE(decode_result(int32(CASS_RESULT_KIND_ROWS) + int32(CASS_RESULT_FLAG_NO_METADATA) +
                             int32(1) + int32(2) + bytes(String()))); // Second row is missing
  EXPECT_TRUE(result->first_row().get_by_name("column") == NULL);

  // More columns than in the row
  ResultMetadata::Ptr metadata(new ResultMetadata(2, RefBuffer::Ptr()));
  for (int i = 0; i < 2; ++i) {
    ColumnDefinition def;
    def.index = i;
    def.name = i == 0 ? "column1" : "column2";
    def.data_type = DataType::ConstPtr(new DataType(CASS_VALUE_TYPE_INT));
    metadata->add(def);
  }
  EXPECT_FALSE(result->set_metadata(metadata));
  EXPECT_TRUE(result->first_row().get_by_name("column2") == NULL);

  // Fewer columns than in the row
  result = decode_result(int32(CASS_RESULT_KIND_ROWS) + int32(CASS_RESULT_FLAG_NO_METADATA) +
                         int32(3) + int32(1) + bytes(int32(1)) + bytes(int32(2)) + bytes(int32(3)));
  ASSERT_TRUE(result);
  EXPECT_TRUE(result->set_metadata(metadata));
  ASSERT_TRUE(result->first_row().get_by_name("column2") != NULL);
  EXPECT_EQ(2, result->first_row().get_by_name("column2")->as_int32());
}

/**
 * Updates the metadata with rows of schema tables that contain invalid values.
 */
class SchemaRowsUnitTest : public ResponseLengthsUnitTest {
public:
  SchemaRowsUnitTest()
      : count_(0) {}

  void SetUp() { set_version(VersionNumber(3, 11, 0)); }

  void set_version(const VersionNumber& version) {
    metadata.clear_and_update_back(version);
    add("keyspace_name", "ks");
    metadata.update_keyspaces(row().get(), false);
  }

  SchemaRowsUnitTest& add(const String& name, const String& value,
                          const String& type = uint16(CASS_VALUE_TYPE_VARCHAR)) {
    return add_encoded(name, bytes(value), type);
  }

  SchemaRowsUnitTest& add_null(const String& name,
                               const String& type = uint16(CASS_VALUE_TYPE_VARCHAR)) {
    return add_encoded(name, int32(-1), type);
  }

  // A row of the columns that were added
  ResultResponse::Ptr row(int row_count = 1) {
    String body(int32(CASS_RESULT_KIND_ROWS) + int32(CASS_RESULT_FLAG_GLOBAL_TABLESPEC) +
                int32(count_) + string("system_schema") + string("table") + columns_ +
                int32(row_count));
    for (int i = 0; i < row_count; ++i)
      body.append(values_);
    count_ = 0;
    columns_.clear();
    values_.clear();
    return decode_result(body);
  }

  void add_table() {
    add("keyspace_name", "ks").add("table_name", "t").add("columnfamily_name", "t");
    metadata.update_tables(row().get());
  }

  Metadata::SchemaSnapshot snapshot() {
    metadata.swap_to_back_and_update_front();
    return metadata.schema_snapshot();
  }

  Metadata metadata;

private:
  SchemaRowsUnitTest& add_encoded(const String& name, const String& value, const String& type) {
    ++count_;
    columns_.append(string(name) + type);
    values_.append(value);
    return *this;
  }

  int count_;
  String columns_;
  String values_;
};

TEST_F(SchemaRowsUnitTest, ColumnTypes) {
  add_table();
  add("keyspace_name", "ks").add("table_name", "t").add("column_name", "a");
  metadata.update_columns(add("kind", "regular").add("type", "list<list<>>").row().get());

  Metadata::SchemaSnapshot schema(snapshot());
  const ColumnMetadata* column = schema.get_keyspace("ks")->get_table("t")->get_column("a");
  ASSERT_TRUE(column != NULL);
  ASSERT_TRUE(column->data_type()->is_custom());
  EXPECT_EQ("list<list<>>", static_cast<const CustomType&>(*column->data_type()).class_name());
}

TEST_F(SchemaRowsUnitTest, KeyPositions) {
  add_table();
  // Two columns with the same position
  String body(int32(CASS_RESULT_KIND_ROWS) + int32(CASS_RESULT_FLAG_GLOBAL_TABLESPEC) + int32(5) +
              string("system_schema") + string("columns"));
  const char* names[] = { "keyspace_name", "table_name", "column_name", "kind", "type" };
  for (int i = 0; i < 5; ++i)
    body.append(string(names[i]) + uint16(CASS_VALUE_TYPE_VARCHAR));
  body.append(int32(2));
  for (int i = 0; i < 2; ++i) {
    body.append(bytes("ks") + bytes("t") + bytes(i == 0 ? "a" : "b") + bytes("partition_key") +
                bytes("int"));
  }
  metadata.update_columns(decode_result(body).get());

  Metadata::SchemaSnapshot schema(snapshot());
  const TableMetadata* table = schema.get_keyspace("ks")->get_table("t");
  ASSERT_EQ(1u, table->columns().size());
  EXPECT_EQ("b", table->columns()[0]->name());
}

TEST_F(SchemaRowsUnitTest, Indexes) {
  const String map(uint16(CASS_VALUE_TYPE_MAP) + uint16(CASS_VALUE_TYPE_VARCHAR) +
                   uint16(CASS_VALUE_TYPE_VARCHAR));
  add_table();
  add("keyspace_name", "ks").add("table_name", "t").add("index_name", "i").add("kind", "KEYS");
  metadata.update_indexes(add_null("options", map).row().get());

  // Two indexes of a table that doesn't exist
  add("keyspace_name", "ks").add("table_name", "unknown").add("index_name", "i");
  metadata.update_indexes(add("options", int32(0), map).row(2).get());

  Metadata::SchemaSnapshot schema(snapshot());
  const IndexMetadata* index = schema.get_keyspace("ks")->get_table("t")->get_index("i");
  ASSERT_TRUE(index != NULL);
  EXPECT_FALSE(index->options()->is_valid());
}

TEST_F(SchemaRowsUnitTest, UserTypes) {
  const String list(uint16(CASS_VALUE_TYPE_LIST) + uint16(CASS_VALUE_TYPE_VARCHAR));
  const String names(int32(2) + bytes("a") + bytes("b"));
  const String types[] = {
    int32(2) + bytes("int") + bytes("int"),
    int32(1) + bytes("int"),
    int32(3) + bytes("int") + bytes("int") + bytes("int"),
    int32(2) + bytes("int") + int32(-1),
    int32(2) + bytes("int") + bytes("list<list<>>"),
    int32(2) + bytes("int") + int32(100) + "int" // Longer than the list
  };
  for (int i = 0; i < 6; ++i) {
    add("keyspace_name", "ks").add("type_name", String(1, 'a' + i)).add("field_names", names, list);
    metadata.update_user_types(add("field_types", types[i], list).row().get());
  }

  // Only the first type is valid
  Metadata::SchemaSnapshot schema(snapshot());
  const KeyspaceMetadata* keyspace = schema.get_keyspace("ks");
  ASSERT_TRUE(keyspace->get_user_type("a") != NULL);
  EXPECT_EQ(2u, keyspace->get_user_type("a")->fields().size());
  for (int i = 1; i < 6; ++i) {
    EXPECT_TRUE(keyspace->get_user_type(String(1, 'a' + i)) == NULL) << i;
  }
}

TEST_F(SchemaRowsUnitTest, Aggregates) {
  const String list(uint16(CASS_VALUE_TYPE_LIST) + uint16(CASS_VALUE_TYPE_VARCHAR));
  add("keyspace_name", "ks").add("aggregate_name", "a").add("argument_types", int32(0), list);
  add_null("state_type").add("state_func", "f").add("final_func", "g");
  metadata.update_aggregates(row().get());

  Metadata::SchemaSnapshot schema(snapshot());
  const AggregateMetadata* aggregate = schema.get_keyspace("ks")->get_aggregate("a()");
  ASSERT_TRUE(aggregate != NULL);
  EXPECT_FALSE(aggregate->state_type());
  EXPECT_FALSE(aggregate->state_func());
}

TEST_F(SchemaRowsUnitTest, AggregateInitialCondition) {
  set_version(VersionNumber(2, 2, 0));
  const String signature(uint16(CASS_VALUE_TYPE_LIST) + uint16(CASS_VALUE_TYPE_VARCHAR));
  const String values[] = { int32(1) + bytes(int32(7)), int32(100) + bytes(int32(7)) };
  for (int i = 0; i < 2; ++i) {
    add("keyspace_name", "ks").add("aggregate_name", i == 0 ? "a" : "invalid");
    add("signature", int32(0), signature);
    add("state_type", "org.apache.cassandra.db.marshal.ListType("
                      "org.apache.cassandra.db.marshal.Int32Type)");
    add("initcond", values[i], uint16(CASS_VALUE_TYPE_BLOB));
    metadata.update_aggregates(row().get());
  }

  Metadata::SchemaSnapshot schema(snapshot());
  const KeyspaceMetadata* keyspace = schema.get_keyspace("ks");
  ASSERT_TRUE(keyspace->get_aggregate("a()") != NULL);
  EXPECT_EQ(1, keyspace->get_aggregate("a()")->init_cond().count());
  ASSERT_TRUE(keyspace->get_aggregate("invalid()") != NULL);
  EXPECT_FALSE(keyspace->get_aggregate("invalid()")->init_cond().is_valid());
}

TEST_F(SchemaRowsUnitTest, AggregateWithoutSignature) {
  const String list(uint16(CASS_VALUE_TYPE_LIST) + uint16(CASS_VALUE_TYPE_VARCHAR));
  add("keyspace_name", "ks").add("aggregate_name", "a").add_null("argument_types", list);
  metadata.update_aggregates(row().get());
  add("keyspace_name", "ks").add("aggregate_name", "a").add("argument_types", "text");
  metadata.update_aggregates(row().get());

  Metadata::SchemaSnapshot schema(snapshot());
  EXPECT_TRUE(schema.get_keyspace("ks")->get_aggregate("a()") == NULL);
}

TEST_F(SchemaRowsUnitTest, ComparatorWithoutTypes) {
  set_version(VersionNumber(1, 2, 0));
  add("keyspace_name", "ks").add("columnfamily_name", "t");
  add("key_validator", "org.apache.cassandra.db.marshal.UTF8Type");
  add("comparator", "org.apache.cassandra.db.marshal.CompositeType("
                    "org.apache.cassandra.db.marshal.ColumnToCollectionType(6d:"
                    "org.apache.cassandra.db.marshal.ListType("
                    "org.apache.cassandra.db.marshal.UTF8Type)))");
  metadata.update_tables(row().get());

  add("keyspace_name", "ks").add("columnfamily_name", "t").add("column_name", "c");
  metadata.update_columns(add("validator", "org.apache.cassandra.db.marshal.UTF8Type").row().get());

  Metadata::SchemaSnapshot schema(snapshot());
  const TableMetadata* table = schema.get_keyspace("ks")->get_table("t");
  ASSERT_TRUE(table != NULL);
  EXPECT_EQ(1u, table->partition_key().size());
  EXPECT_EQ(0u, table->clustering_key().size());
}

TEST_F(SchemaRowsUnitTest, EmptyKeyspaceName) {
  add("keyspace_name", "").add("table_name", "t");
  metadata.update_tables(row().get());

  Metadata::SchemaSnapshot schema(snapshot());
  ASSERT_TRUE(schema.get_keyspace("") != NULL);
  EXPECT_TRUE(schema.get_keyspace("")->get_table("t") != NULL);
}

TEST_F(SchemaRowsUnitTest, Json) {
  set_version(VersionNumber(2, 1, 0));
  add("keyspace_name", "ks").add("columnfamily_name", "t");
  add("key_aliases", "[1, 2]").add("compression_parameters", "{\"a\": 1}");
  add("column_aliases", String(100000, '['));
  metadata.update_tables(row().get());

  Metadata::SchemaSnapshot schema(snapshot());
  const TableMetadata* table = schema.get_keyspace("ks")->get_table("t");
  ASSERT_TRUE(table != NULL);
  EXPECT_FALSE(table->get_field("key_aliases")->is_valid());
  EXPECT_FALSE(table->get_field("compression_parameters")->is_valid());
}
