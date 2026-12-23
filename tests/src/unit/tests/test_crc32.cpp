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

#include "crc32.hpp"
#include "string.hpp"

using datastax::String;
using datastax::internal::update_crc32;

TEST(Crc32UnitTest, KnownValue) { EXPECT_EQ(update_crc32(0, "123456789", 9), 0xCBF43926); }

TEST(Crc32UnitTest, AllSizesAndAlignments) {
  const size_t max_size = 512;
  String data;
  for (size_t i = 0; i < 16 + max_size; ++i) {
    data.push_back(static_cast<char>(i * i >> 3));
  }

  for (size_t offset = 0; offset < 16; ++offset) {
    const uint32_t initial = 0x12345678;
    uint32_t expected = initial;
    for (size_t size = 0; size <= max_size; ++size) {
      ASSERT_EQ(update_crc32(initial, data.data() + offset, size), expected)
          << "Offset " << offset << " and size " << size;

      expected = ~expected ^ static_cast<uint8_t>(data[offset + size]);
      for (int bit = 0; bit < 8; ++bit) {
        expected = (expected & 1) ? (expected >> 1) ^ 0xEDB88320 : expected >> 1;
      }
      expected = ~expected;
    }
  }
}
