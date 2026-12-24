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

#include "ring_buffer.hpp"
#include "string.hpp"

using datastax::String;
using datastax::internal::rb::RingBuffer;

static String read(RingBuffer* buffer, size_t size) {
  char output[16];
  return String(output, buffer->read(output, size));
}

TEST(RingBufferUnitTest, AttachedData) {
  RingBuffer buffer;
  buffer.write("abc", 3);
  buffer.attach("defgh", 5);
  EXPECT_EQ(buffer.length(), 8u);
  EXPECT_EQ(read(&buffer, 2), "ab");
  EXPECT_EQ(read(&buffer, 4), "cdef");
  EXPECT_EQ(read(&buffer, 10), "gh");
  EXPECT_EQ(read(&buffer, 10), "");

  // Data that wasn't read is kept.
  char data[] = "ijk";
  buffer.attach(data, 3);
  EXPECT_EQ(read(&buffer, 1), "i");
  buffer.detach();
  data[1] = 'x';
  buffer.attach("lm", 2);
  EXPECT_EQ(buffer.length(), 4u);
  EXPECT_EQ(read(&buffer, 10), "jklm");

  buffer.write("no", 2);
  buffer.attach("p", 1);
  buffer.reset();
  EXPECT_EQ(buffer.length(), 0u);
  EXPECT_EQ(read(&buffer, 10), "");
}
