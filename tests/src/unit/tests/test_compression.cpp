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

#include <string.h>

#include "compression.hpp"
#include "constants.hpp"
#include "driver_config.hpp"
#include "error_response.hpp"
#include "response.hpp"
#include "unit.hpp"

using namespace datastax;
using namespace datastax::internal;
using namespace datastax::internal::core;

class CompressionUnitTest : public Unit {};

static String int32(int32_t value) {
  String result;
  for (int shift = 24; shift >= 0; shift -= 8) {
    result.push_back(static_cast<char>(value >> shift));
  }
  return result;
}

static String header(uint8_t opcode, int32_t size, char version = '\x84', char flags = 1) {
  String result;
  result.push_back(version);
  result.push_back(flags);
  result.append(2, 0); // Stream
  result.push_back(static_cast<char>(opcode));
  return result + int32(size);
}

// An error message that Cassandra 4.1.12 compressed (Compressor.LZ4Compressor)
static const String error_block("\x9F\x00\x00\x20\x00\x00\x64\x61\x62\x63"
                                "\x03\x00\x49\x50\x63\x61\x62\x63\x61",
                                19);
static const int32_t error_size = 106;

TEST_F(CompressionUnitTest, NotNegotiated) {
  // The first body isn't compressed, although the messages have the flag.
  const String bodies[] = { int32(CQL_ERROR_SYNTAX_ERROR) + String("\0\1m", 3),
                            int32(error_size) + error_block };

  const String v5(header(CQL_OPCODE_ERROR, bodies[0].size(), '\x85') + bodies[0]);
  ResponseMessage message_v5; // The flag is ignored
  EXPECT_EQ(message_v5.decode(v5.data(), v5.size()), static_cast<ssize_t>(v5.size()));
  EXPECT_TRUE(message_v5.is_body_ready());

  for (size_t i = 0; i < 2; ++i) {
    const String v4(header(CQL_OPCODE_ERROR, bodies[i].size()) + bodies[i]);
    ResponseMessage message_v4;
    EXPECT_EQ(message_v4.decode(v4.data(), v4.size()), -1);
    EXPECT_FALSE(message_v4.is_body_ready());
  }

  const char versions[] = { '\x83', '\x84', '\xC1', '\xC2' }; // v3, v4, DSEv1 and DSEv2
  for (size_t i = 0; i < sizeof(versions); ++i) {
    const String head(header(CQL_OPCODE_ERROR, 100, versions[i]));
    ResponseMessage message;
    EXPECT_EQ(message.decode(head.data(), head.size()), -1); // Refused without the body
  }
}

#if defined(HAVE_LZ4)

static String repeated(size_t size) {
  String result(size, 0);
  for (size_t i = 0; i < size; ++i) {
    result[i] = 'a' + i % 3;
  }
  return result;
}

TEST_F(CompressionUnitTest, ReferenceValues) {
  const String body(int32(error_size) + error_block);
  const String next("next");
  const String input(header(CQL_OPCODE_ERROR, body.size()) + body + next);

  for (size_t first = 1; first < input.size() - next.size(); ++first) {
    ResponseMessage message(false, true);
    ASSERT_EQ(message.decode(input.data(), first), static_cast<ssize_t>(first));
    ASSERT_FALSE(message.is_body_ready());
    const size_t remaining = input.size() - first;
    ASSERT_EQ(message.decode(input.data() + first, remaining),
              static_cast<ssize_t>(remaining - next.size()));
    ASSERT_TRUE(message.is_body_ready());
    ErrorResponse* error = static_cast<ErrorResponse*>(message.response_body().get());
    EXPECT_EQ(error->code(), CQL_ERROR_SYNTAX_ERROR);
    EXPECT_EQ(error->message().to_string(), repeated(100));
  }

  // Empty bodies are compressed too.
  const String ready(header(CQL_OPCODE_READY, 5) + String(5, 0));
  ResponseMessage message(false, true);
  EXPECT_EQ(message.decode(ready.data(), ready.size()), static_cast<ssize_t>(ready.size()));
  EXPECT_TRUE(message.is_body_ready());
}

TEST_F(CompressionUnitTest, ReadIntoBody) {
  const String body(int32(error_size) + error_block);
  const String head(header(CQL_OPCODE_ERROR, body.size()));
  ResponseMessage message(false, true);
  ASSERT_EQ(message.decode(head.data(), head.size()), static_cast<ssize_t>(head.size()));

  char* pos = NULL;
  ASSERT_EQ(message.remaining_body(&pos), body.size());
  memcpy(pos, body.data(), body.size());
  ASSERT_EQ(message.decode(pos, body.size()), static_cast<ssize_t>(body.size()));
  ASSERT_TRUE(message.is_body_ready());
  EXPECT_EQ(static_cast<ErrorResponse*>(message.response_body().get())->message().to_string(),
            repeated(100));
  EXPECT_EQ(String(pos, body.size()), body); // The input is still valid
  EXPECT_EQ(message.remaining_body(&pos), 0u);
}

TEST_F(CompressionUnitTest, InvalidBodies) {
  const String bodies[] = {
    String(),
    String(4, 0),
    int32(-1) + error_block,
    int32(0x7FFFFFFF) + error_block,
    int32(error_block.size() * 255 + 1) + error_block,
    int32(error_block.size() * 255) + error_block,
    int32(error_size - 1) + error_block,
    int32(error_size + 1) + error_block,
    int32(error_size) + error_block.substr(1),
    int32(error_size) + error_block.substr(0, error_block.size() - 1),
    int32(error_size) + String(20, '\xFF'),
    int32(0) + error_block,
  };
  add_logging_critera("Invalid length of a compressed response body");
  for (size_t i = 0; i < sizeof(bodies) / sizeof(bodies[0]); ++i) {
    const String input(header(CQL_OPCODE_ERROR, bodies[i].size()) + bodies[i]);
    ResponseMessage message(false, true);
    EXPECT_EQ(message.decode(input.data(), input.size()), -1) << i;
    EXPECT_FALSE(message.is_body_ready()) << i;
  }
  // The first five sizes are refused before memory is allocated for them.
  EXPECT_EQ(logging_criteria_count(), 5);
}

TEST_F(CompressionUnitTest, CompressMessage) {
  const String other("other");
  const String first(int32(CQL_ERROR_SYNTAX_ERROR) + String("\x03\xE8", 2)); // 1000
  const String text(repeated(1000));
  const String head(header(CQL_OPCODE_ERROR, first.size() + text.size(), '\x84', 0));

  BufferVec bufs;
  bufs.push_back(Buffer(other.data(), other.size()));
  bufs.push_back(Buffer(head.data(), head.size()));
  bufs.push_back(Buffer(first.data(), first.size()));
  bufs.push_back(Buffer(text.data(), text.size()));
  const int32_t size = compress_message(1, head.size() + first.size() + text.size(), &bufs);

  EXPECT_LT(size, 100);
  ASSERT_EQ(bufs.size(), 3u);
  EXPECT_EQ(String(bufs[0].data(), bufs[0].size()), other);
  const String output(String(bufs[1].data(), bufs[1].size()) +
                      String(bufs[2].data(), bufs[2].size()));
  ASSERT_EQ(output.size(), static_cast<size_t>(size));

  ResponseMessage message(false, true);
  ASSERT_EQ(message.decode(output.data(), output.size()), size);
  EXPECT_NE(message.flags() & CASS_FLAG_COMPRESSION, 0);
  EXPECT_EQ(static_cast<ErrorResponse*>(message.response_body().get())->message().to_string(),
            text);
}

TEST_F(CompressionUnitTest, MessageThatDoesNotGetSmaller) {
  for (size_t body_size = 0; body_size <= 14; ++body_size) {
    const String head(header(CQL_OPCODE_QUERY, body_size, '\x04', 0));
    const String body(body_size, 'a'); // 14 bytes are compressed to 10 and the size
    BufferVec bufs;
    bufs.push_back(Buffer(head.data(), head.size()));
    if (body_size > 0) bufs.push_back(Buffer(body.data(), body.size()));
    const size_t count = bufs.size();
    const int32_t size = static_cast<int32_t>(head.size() + body_size);
    EXPECT_EQ(compress_message(0, size, &bufs), size);
    ASSERT_EQ(bufs.size(), count);
    EXPECT_EQ(String(bufs[0].data(), bufs[0].size()), head);
    if (body_size > 0) {
      EXPECT_EQ(String(bufs[1].data(), bufs[1].size()), body);
    }
  }
}

#endif
