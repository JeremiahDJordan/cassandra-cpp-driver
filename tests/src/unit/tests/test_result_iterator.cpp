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

#include "cassandra.h"
#include "constants.hpp"
#include "result_response.hpp"

using namespace datastax;
using namespace datastax::internal;
using namespace datastax::internal::core;

class ResultIteratorUnitTest : public testing::Test {
public:
  enum { NUM_COLUMNS = 6 };

  // Three rows of (int, text, list<int>, tuple<int, text>, map<int, text>, udt<int, text>), the
  // second one only has nulls.
  ResultIteratorUnitTest() {
    int32(CASS_RESULT_KIND_ROWS);
    int32(CASS_RESULT_FLAG_GLOBAL_TABLESPEC);
    int32(NUM_COLUMNS);
    string("ks");
    string("table");
    string("i");
    int16(CASS_VALUE_TYPE_INT);
    string("t");
    int16(CASS_VALUE_TYPE_VARCHAR);
    string("l");
    int16(CASS_VALUE_TYPE_LIST);
    int16(CASS_VALUE_TYPE_INT);
    string("tu");
    int16(CASS_VALUE_TYPE_TUPLE);
    int16(2);
    int16(CASS_VALUE_TYPE_INT);
    int16(CASS_VALUE_TYPE_VARCHAR);
    string("m");
    int16(CASS_VALUE_TYPE_MAP);
    int16(CASS_VALUE_TYPE_INT);
    int16(CASS_VALUE_TYPE_VARCHAR);
    string("u");
    int16(CASS_VALUE_TYPE_UDT);
    string("ks");
    string("udt");
    int16(2);
    string("a");
    int16(CASS_VALUE_TYPE_INT);
    string("b");
    int16(CASS_VALUE_TYPE_VARCHAR);
    int32(3);
    rows_start_ = body_.size();

    row(1, "first", 2);
    null_row_start_ = body_.size();
    for (int i = 0; i < NUM_COLUMNS; ++i) {
      int32(-1);
    }
    row(3, "", 0);
  }

  bool decode(size_t size) {
    result_.reset(new ResultResponse());
    result_->set_buffer(size);
    memcpy(result_->data(), body_.data(), size);
    Decoder decoder(result_->data(), size, ProtocolVersion(CASS_PROTOCOL_VERSION_V4));
    return result_->decode(decoder);
  }

  const CassResult* result() const { return CassResult::to(result_.get()); }

  void check_row(const CassRow* row, int32_t expected, const String& text, size_t list_size) {
    int32_t i = 0;
    EXPECT_EQ(cass_value_get_int32(cass_row_get_column(row, 0), &i), CASS_OK);
    EXPECT_EQ(i, expected);

    const char* t = NULL;
    size_t t_size = 0;
    EXPECT_EQ(cass_value_get_string(cass_row_get_column(row, 1), &t, &t_size), CASS_OK);
    EXPECT_EQ(String(t, t_size), text);

    const CassValue* list = cass_row_get_column(row, 2);
    EXPECT_FALSE(cass_value_is_null(list));
    EXPECT_EQ(cass_value_item_count(list), list_size);
    CassIterator* iterator = cass_iterator_from_collection(list);
    for (size_t n = 0; n < list_size; ++n) {
      ASSERT_TRUE(cass_iterator_next(iterator));
      EXPECT_EQ(cass_value_get_int32(cass_iterator_get_value(iterator), &i), CASS_OK);
      EXPECT_EQ(i, static_cast<int32_t>(expected * 10 + n));
    }
    EXPECT_FALSE(cass_iterator_next(iterator));
    cass_iterator_free(iterator);

    const CassValue* tuple = cass_row_get_column(row, 3);
    EXPECT_FALSE(cass_value_is_null(tuple));
    EXPECT_EQ(cass_value_item_count(tuple), 2u);
    iterator = cass_iterator_from_tuple(tuple);
    ASSERT_TRUE(cass_iterator_next(iterator));
    EXPECT_EQ(cass_value_get_int32(cass_iterator_get_value(iterator), &i), CASS_OK);
    EXPECT_EQ(i, expected);
    ASSERT_TRUE(cass_iterator_next(iterator));
    EXPECT_TRUE(cass_value_is_null(cass_iterator_get_value(iterator)));
    cass_iterator_free(iterator);

    const CassValue* map = cass_row_get_column(row, 4);
    EXPECT_FALSE(cass_value_is_null(map));
    EXPECT_EQ(cass_value_item_count(map), 1u);
    iterator = cass_iterator_from_map(map);
    ASSERT_TRUE(cass_iterator_next(iterator));
    EXPECT_EQ(cass_value_get_int32(cass_iterator_get_map_key(iterator), &i), CASS_OK);
    EXPECT_EQ(i, expected);
    EXPECT_EQ(cass_value_get_string(cass_iterator_get_map_value(iterator), &t, &t_size), CASS_OK);
    EXPECT_EQ(String(t, t_size), text);
    EXPECT_FALSE(cass_iterator_next(iterator));
    cass_iterator_free(iterator);

    const CassValue* user_type = cass_row_get_column(row, 5);
    EXPECT_FALSE(cass_value_is_null(user_type));
    EXPECT_EQ(cass_value_item_count(user_type), 2u);
    iterator = cass_iterator_fields_from_user_type(user_type);
    ASSERT_TRUE(cass_iterator_next(iterator));
    EXPECT_EQ(cass_value_get_int32(cass_iterator_get_user_type_field_value(iterator), &i), CASS_OK);
    EXPECT_EQ(i, expected);
    ASSERT_TRUE(cass_iterator_next(iterator));
    EXPECT_EQ(cass_value_get_string(cass_iterator_get_user_type_field_value(iterator), &t, &t_size),
              CASS_OK);
    EXPECT_EQ(String(t, t_size), text);
    EXPECT_FALSE(cass_iterator_next(iterator));
    cass_iterator_free(iterator);
  }

  // Checks that the next item is damaged, and that the iterator doesn't continue after it.
  void check_damaged(CassIterator* iterator) {
    EXPECT_FALSE(cass_iterator_next(iterator));
    EXPECT_EQ(cass_iterator_error_code(iterator), CASS_ERROR_LIB_NOT_ENOUGH_DATA);
    EXPECT_FALSE(cass_iterator_next(iterator));
    cass_iterator_free(iterator);
  }

protected:
  String body_;
  size_t rows_start_;
  size_t null_row_start_;
  size_t list_count_start_; // Of the last row
  ResultResponse::Ptr result_;

private:
  void int16(int value) {
    body_.push_back(static_cast<char>(value >> 8));
    body_.push_back(static_cast<char>(value));
  }

  void int32(int32_t value) {
    int16(value >> 16);
    int16(value);
  }

  void string(const String& value) {
    int16(value.size());
    body_.append(value);
  }

  void row(int32_t value, const String& text, int32_t list_size) {
    int32(4);
    int32(value);
    int32(text.size());
    body_.append(text);
    int32(4 + 8 * list_size);
    list_count_start_ = body_.size();
    int32(list_size);
    for (int32_t i = 0; i < list_size; ++i) {
      int32(4);
      int32(value * 10 + i);
    }
    int32(12); // Tuple
    int32(4);
    int32(value);
    int32(-1);
    int32(4 + 8 + 4 + text.size()); // Map
    int32(1);
    int32(4);
    int32(value);
    int32(text.size());
    body_.append(text);
    int32(4 + 4 + 4 + text.size()); // User type
    int32(4);
    int32(value);
    int32(text.size());
    body_.append(text);
  }
};

TEST_F(ResultIteratorUnitTest, NullsAndNestedTypes) {
  ASSERT_TRUE(decode(body_.size()));

  CassIterator* iterator = cass_iterator_from_result(result());

  ASSERT_TRUE(cass_iterator_next(iterator));
  check_row(cass_iterator_get_row(iterator), 1, "first", 2);
  const char* text = NULL;
  size_t text_size = 0;
  ASSERT_EQ(cass_value_get_string(cass_row_get_column(cass_iterator_get_row(iterator), 1), &text,
                                  &text_size),
            CASS_OK);

  ASSERT_TRUE(cass_iterator_next(iterator));
  for (size_t i = 0; i < NUM_COLUMNS; ++i) {
    const CassValue* value = cass_row_get_column(cass_iterator_get_row(iterator), i);
    EXPECT_TRUE(cass_value_is_null(value));
    EXPECT_EQ(cass_value_item_count(value), 0u);
  }

  ASSERT_TRUE(cass_iterator_next(iterator));
  check_row(cass_iterator_get_row(iterator), 3, "", 0);
  EXPECT_FALSE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  cass_iterator_free(iterator);

  // The iterator doesn't change the first row, and its text is valid as long as the result.
  check_row(cass_result_first_row(result()), 1, "first", 2);
  EXPECT_EQ(String(text, text_size), "first");
}

TEST_F(ResultIteratorUnitTest, NullsInFirstRow) {
  // Move the row with nulls to the start.
  const size_t null_row_size = NUM_COLUMNS * sizeof(int32_t);
  const String null_row(body_.substr(null_row_start_, null_row_size));
  body_.erase(null_row_start_, null_row_size);
  body_.insert(rows_start_, null_row);
  ASSERT_TRUE(decode(body_.size()));

  CassIterator* iterator = cass_iterator_from_result(result());
  ASSERT_TRUE(cass_iterator_next(iterator));
  for (size_t i = 0; i < NUM_COLUMNS; ++i) {
    EXPECT_TRUE(cass_value_is_null(cass_row_get_column(cass_iterator_get_row(iterator), i)));
  }
  ASSERT_TRUE(cass_iterator_next(iterator));
  check_row(cass_iterator_get_row(iterator), 1, "first", 2);
  ASSERT_TRUE(cass_iterator_next(iterator));
  check_row(cass_iterator_get_row(iterator), 3, "", 0);
  EXPECT_FALSE(cass_iterator_next(iterator));
  cass_iterator_free(iterator);
}

TEST_F(ResultIteratorUnitTest, InvalidCountInLastRow) {
  body_[list_count_start_ + sizeof(int32_t) - 1] = 100;
  ASSERT_TRUE(decode(body_.size()));

  CassIterator* iterator = cass_iterator_from_result(result());
  EXPECT_TRUE(cass_iterator_next(iterator));
  EXPECT_TRUE(cass_iterator_next(iterator));
  EXPECT_FALSE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_ERROR_LIB_NOT_ENOUGH_DATA);
  cass_iterator_free(iterator);
}

TEST_F(ResultIteratorUnitTest, TruncatedRows) {
  int max_rows = 0;
  for (size_t size = rows_start_; size < body_.size(); ++size) {
    if (!decode(size)) {
      EXPECT_EQ(max_rows, 0);
      continue;
    }
    CassIterator* iterator = cass_iterator_from_result(result());
    int rows = 0;
    while (cass_iterator_next(iterator)) {
      ++rows;
    }
    EXPECT_EQ(cass_iterator_error_code(iterator), CASS_ERROR_LIB_NOT_ENOUGH_DATA);
    EXPECT_FALSE(cass_iterator_next(iterator));
    cass_iterator_free(iterator);
    EXPECT_GE(rows, max_rows);
    max_rows = rows;
  }
  EXPECT_EQ(max_rows, 2);
}

TEST_F(ResultIteratorUnitTest, NestedItemsAndNulls) {
  // [[1], null, [2, 3]]
  const char list_data[] = "\0\0\0\x0C\0\0\0\1\0\0\0\4\0\0\0\1"
                           "\xff\xff\xff\xff"
                           "\0\0\0\x14\0\0\0\2\0\0\0\4\0\0\0\2\0\0\0\4\0\0\0\3";
  const DataType::ConstPtr int_type(new DataType(CASS_VALUE_TYPE_INT));
  const DataType::ConstPtr item_type(
      new CollectionType(CASS_VALUE_TYPE_LIST, DataType::Vec(1, int_type), true));
  const DataType::ConstPtr list_type(
      new CollectionType(CASS_VALUE_TYPE_LIST, DataType::Vec(1, item_type), false));
  Value list(list_type, 3, Decoder(list_data, sizeof(list_data) - 1));

  int32_t expected = 0;
  const size_t counts[] = { 1, 0, 2 };
  CassIterator* iterator = cass_iterator_from_collection(CassValue::to(&list));
  for (size_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(cass_iterator_next(iterator));
    const CassValue* item = cass_iterator_get_value(iterator);
    EXPECT_EQ(cass_value_is_null(item), counts[i] == 0 ? cass_true : cass_false);
    EXPECT_EQ(cass_value_item_count(item), counts[i]);
    if (counts[i] == 0) continue;
    CassIterator* items = cass_iterator_from_collection(item);
    while (cass_iterator_next(items)) {
      int32_t value = 0;
      EXPECT_EQ(cass_value_get_int32(cass_iterator_get_value(items), &value), CASS_OK);
      EXPECT_EQ(value, ++expected);
    }
    cass_iterator_free(items);
  }
  EXPECT_EQ(expected, 3);
  EXPECT_FALSE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  cass_iterator_free(iterator);

  // {1: null, 2: 3}
  const char map_data[] = "\0\0\0\4\0\0\0\1\xff\xff\xff\xff"
                          "\0\0\0\4\0\0\0\2\0\0\0\4\0\0\0\3";
  const DataType::ConstPtr map_type(
      new CollectionType(CASS_VALUE_TYPE_MAP, DataType::Vec(2, int_type), false));
  Value map(map_type, 2, Decoder(map_data, sizeof(map_data) - 1));

  int32_t key = 0;
  int32_t value = 0;
  iterator = cass_iterator_from_map(CassValue::to(&map));
  ASSERT_TRUE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_value_get_int32(cass_iterator_get_map_key(iterator), &key), CASS_OK);
  EXPECT_EQ(key, 1);
  EXPECT_TRUE(cass_value_is_null(cass_iterator_get_map_value(iterator)));
  ASSERT_TRUE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_value_get_int32(cass_iterator_get_map_key(iterator), &key), CASS_OK);
  EXPECT_EQ(cass_value_get_int32(cass_iterator_get_map_value(iterator), &value), CASS_OK);
  EXPECT_EQ(key, 2);
  EXPECT_EQ(value, 3);
  EXPECT_FALSE(cass_iterator_next(iterator));
  cass_iterator_free(iterator);
}

TEST_F(ResultIteratorUnitTest, DamagedRow) {
  // The last value of the second row is longer than the response, the third row is intact.
  body_[null_row_start_ + (NUM_COLUMNS - 1) * sizeof(int32_t)] = 0x7f;
  ASSERT_TRUE(decode(body_.size()));

  CassIterator* iterator = cass_iterator_from_result(result());
  EXPECT_TRUE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  check_damaged(iterator);
}

TEST_F(ResultIteratorUnitTest, DamagedCollections) {
  // The second item is longer than the value. The bytes after its length are a null.
  const char list_data[] = "\0\0\0\4\0\0\0\1\0\0\0\5\xff\xff\xff\xff";
  DataType::Vec types(1, DataType::ConstPtr(new DataType(CASS_VALUE_TYPE_INT)));
  DataType::ConstPtr list_type(new CollectionType(CASS_VALUE_TYPE_LIST, types, false));
  Value list(list_type, 3, Decoder(list_data, sizeof(list_data) - 1));

  CassIterator* iterator = cass_iterator_from_collection(CassValue::to(&list));
  EXPECT_TRUE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  check_damaged(iterator);

  // The first value is longer than the map. The bytes after its length are two nulls.
  const char map_data[] = "\0\0\0\4\0\0\0\1\0\0\0\x09\xff\xff\xff\xff\xff\xff\xff\xff";
  types.push_back(types[0]);
  DataType::ConstPtr map_type(new CollectionType(CASS_VALUE_TYPE_MAP, types, false));
  Value map(map_type, 2, Decoder(map_data, sizeof(map_data) - 1));
  check_damaged(cass_iterator_from_map(CassValue::to(&map)));
}

TEST_F(ResultIteratorUnitTest, DamagedTuple) {
  // The second value is longer than the tuple. The bytes after its length are a null.
  const char data[] = "\0\0\0\4\0\0\0\1\0\0\0\5\xff\xff\xff\xff";
  DataType::Vec types(3, DataType::ConstPtr(new DataType(CASS_VALUE_TYPE_INT)));
  Value tuple(DataType::ConstPtr(new TupleType(types, false)), Decoder(data, sizeof(data) - 1));

  CassIterator* iterator = cass_iterator_from_tuple(CassValue::to(&tuple));
  EXPECT_TRUE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  check_damaged(iterator);
}

TEST_F(ResultIteratorUnitTest, DamagedUserType) {
  // The second field is longer than the value. The bytes after its length are a null.
  const char data[] = "\0\0\0\4\0\0\0\1\0\0\0\5\xff\xff\xff\xff";
  const DataType::ConstPtr int_type(new DataType(CASS_VALUE_TYPE_INT));
  UserType::FieldVec fields;
  fields.push_back(UserType::Field("a", int_type));
  fields.push_back(UserType::Field("b", int_type));
  fields.push_back(UserType::Field("c", int_type));
  const DataType::ConstPtr user_type(new UserType("ks", "udt", fields, false));

  Value damaged(user_type, Decoder(data, sizeof(data) - 1));
  CassIterator* iterator = cass_iterator_fields_from_user_type(CassValue::to(&damaged));
  EXPECT_TRUE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  check_damaged(iterator);

  // Missing fields aren't an error
  Value short_value(user_type, Decoder(data, 8));
  iterator = cass_iterator_fields_from_user_type(CassValue::to(&short_value));
  while (cass_iterator_next(iterator)) {
  }
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  cass_iterator_free(iterator);
}

TEST_F(ResultIteratorUnitTest, TupleWithFewerValues) {
  const char data[] = "\0\0\0\4\0\0\0\1";
  DataType::Vec types(2, DataType::ConstPtr(new DataType(CASS_VALUE_TYPE_INT)));
  Value tuple(DataType::ConstPtr(new TupleType(types, false)), Decoder(data, sizeof(data) - 1));

  CassIterator* iterator = cass_iterator_from_tuple(CassValue::to(&tuple));
  EXPECT_TRUE(cass_iterator_next(iterator));
  EXPECT_FALSE(cass_iterator_next(iterator));
  EXPECT_EQ(cass_iterator_error_code(iterator), CASS_OK);
  cass_iterator_free(iterator);
}
