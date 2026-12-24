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

#include "constants.hpp"
#include "response.hpp"
#include "result_response.hpp"

#include <algorithm>

using namespace datastax;
using namespace datastax::internal::core;

static String set_keyspace_message(int16_t stream, const String& keyspace) {
  String body("\0\0\0\3", 4); // Set keyspace
  body.push_back(static_cast<char>(keyspace.size() >> 8));
  body.push_back(static_cast<char>(keyspace.size()));
  body.append(keyspace);

  String message("\x84\0", 2); // Version and flags
  message.push_back(static_cast<char>(stream >> 8));
  message.push_back(static_cast<char>(stream));
  message.push_back(static_cast<char>(CQL_OPCODE_RESULT));
  message.append(2, 0);
  message.push_back(static_cast<char>(body.size() >> 8));
  message.push_back(static_cast<char>(body.size()));
  return message + body;
}

static String keyspace(ResponseMessage* message) {
  return static_cast<ResultResponse*>(message->response_body().get())->keyspace().to_string();
}

TEST(ResponseUnitTest, ReadIntoBody) {
  const String expected(30000, 'k');
  const String input(set_keyspace_message(1, expected));

  // First read ends within the header, at the header boundary, or inside the body.
  const size_t first_sizes[] = { 1, 8, 9, 10, 20000, input.size() - 1 };
  const size_t read_sizes[] = { 1, 1000, input.size() };

  for (size_t i = 0; i < sizeof(first_sizes) / sizeof(size_t); ++i) {
    for (size_t j = 0; j < sizeof(read_sizes) / sizeof(size_t); ++j) {
      ResponseMessage message;
      char* pos = NULL;
      EXPECT_EQ(message.remaining_body(&pos), 0u);

      size_t received = first_sizes[i];
      ASSERT_EQ(message.decode(input.data(), received), static_cast<ssize_t>(received));

      if (received < CASS_HEADER_SIZE_V3) {
        EXPECT_EQ(message.remaining_body(&pos), 0u);
        size_t size = CASS_HEADER_SIZE_V3 - received;
        ASSERT_EQ(message.decode(input.data() + received, size), static_cast<ssize_t>(size));
        received += size;
      }

      while (received < input.size()) {
        ASSERT_FALSE(message.is_body_ready());
        ASSERT_EQ(message.remaining_body(&pos), input.size() - received);
        size_t size = std::min(read_sizes[j], input.size() - received);
        memcpy(pos, input.data() + received, size);
        ASSERT_EQ(message.decode(pos, size), static_cast<ssize_t>(size));
        received += size;
      }

      ASSERT_TRUE(message.is_body_ready());
      EXPECT_EQ(message.remaining_body(&pos), 0u);
      EXPECT_EQ(message.stream(), 1);
      EXPECT_EQ(keyspace(&message), expected);
    }
  }
}

TEST(ResponseUnitTest, ReadIntoBodyThenFromOtherBuffer) {
  const String first(1000, 'a');
  const String second(1000, 'b');
  const String input(set_keyspace_message(1, first) + set_keyspace_message(2, second));
  const size_t message_size = input.size() / 2;

  ResponseMessage message;
  ASSERT_EQ(message.decode(input.data(), 100), 100);

  char* pos = NULL;
  ASSERT_EQ(message.remaining_body(&pos), message_size - 100);
  memcpy(pos, input.data() + 100, 400);
  ASSERT_EQ(message.decode(pos, 400), 400);

  // This read includes the next message, which must remain unconsumed.
  ASSERT_EQ(message.decode(input.data() + 500, input.size() - 500),
            static_cast<ssize_t>(message_size - 500));
  ASSERT_TRUE(message.is_body_ready());
  EXPECT_EQ(keyspace(&message), first);

  ResponseMessage next;
  ASSERT_EQ(next.decode(input.data() + message_size, message_size),
            static_cast<ssize_t>(message_size));
  EXPECT_EQ(next.stream(), 2);
  EXPECT_EQ(keyspace(&next), second);
}
