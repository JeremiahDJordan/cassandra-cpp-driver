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
