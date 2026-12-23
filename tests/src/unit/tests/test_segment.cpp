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

#include "driver_config.hpp"
#include "segment.hpp"
#include "string.hpp"

#include <algorithm>

using namespace datastax;
using namespace datastax::internal;
using namespace datastax::internal::core;

static String payload(size_t size) {
  String result(size, 0);
  for (size_t i = 0; i < size; ++i) {
    result[i] = static_cast<char>(i * 31 >> 3);
  }
  return result;
}

static String encode(const Vector<String>& messages, bool use_lz4 = false) {
  BufferVec bufs;
  Vector<size_t> sizes;
  for (Vector<String>::const_iterator it = messages.begin(), end = messages.end(); it != end;
       ++it) {
    // Several buffers for each message, as in a request
    size_t first = std::min<size_t>(it->size(), 9);
    bufs.push_back(Buffer(it->data(), first));
    if (it->size() > first) bufs.push_back(Buffer(it->data() + first, it->size() - first));
    sizes.push_back(it->size());
  }
  BufferVec segments;
  encode_segments(bufs, sizes, use_lz4, &segments);
  EXPECT_EQ(segments.size(), 1u);
  return String(segments[0].data(), segments[0].size());
}

static void append(String* output, uint64_t value, size_t size) { // Little-endian
  for (size_t i = 0; i < size; ++i) {
    output->push_back(static_cast<char>(value >> (8 * i)));
  }
}

static String encode(const String& message) { return encode(Vector<String>(1, message)); }

/**
 * Collects payloads. All split segments are parts of one message.
 */
class TestSegmentHandler : public SegmentHandler {
public:
  TestSegmentHandler(size_t split_size)
      : split_buffer_(split_size + CASS_SEGMENT_EXTRA_SIZE)
      , split_size_(0)
      , count_(0) {}

  virtual char* split_payload(size_t size, bool* is_last) {
    if (split_size_ == 0) return NULL;
    const size_t end = split_size_ + size + CASS_SEGMENT_EXTRA_SIZE;
    EXPECT_LE(end, split_buffer_.size());
    *is_last = end == split_buffer_.size();
    return &split_buffer_[split_size_];
  }

  virtual bool on_payload(const char* payload, size_t size, bool is_self_contained) {
    ++count_;
    if (is_self_contained) {
      messages_.append(payload, size);
    } else {
      if (payload != &split_buffer_[split_size_]) {
        memcpy(&split_buffer_[split_size_], payload, size);
      }
      split_size_ += size;
    }
    return true;
  }

  const String& messages() const { return messages_; }
  String split_message() const { return String(&split_buffer_[0], split_size_); }
  int count() const { return count_; }

private:
  String messages_;
  Vector<char> split_buffer_;
  size_t split_size_;
  int count_;
};

// Reads like a connection: either from a separate buffer or directly into the segment's buffer.
static bool read(SegmentReader* reader, const String& input, size_t read_size, bool is_direct) {
  size_t offset = 0;
  while (offset < input.size()) {
    size_t size = std::min(read_size, input.size() - offset);
    char* pos = NULL;
    size_t remaining = is_direct ? reader->remaining(&pos) : 0;
    bool result;
    if (remaining > 0) {
      size = std::min(size, remaining);
      memcpy(pos, input.data() + offset, size);
      result = reader->read(pos, size);
    } else {
      Vector<char> buffer(input.begin() + offset, input.begin() + offset + size);
      result = reader->read(&buffer[0], size);
    }
    if (!result) return false;
    offset += size;
  }
  return true;
}

TEST(SegmentUnitTest, ReferenceValues) {
  // Made by FrameEncoderCrc of Apache Cassandra 4.1.12
  struct {
    bool is_self_contained;
    size_t size;
    const char* header;
    const char* trailer;
  } segments[] = {
    { true, 0, "\x00\x00\x02\x6A\x36\xC4", "\xD3\x7E\x77\x44" },
    { true, 1, "\x01\x00\x02\x72\x56\xAC", "\x9D\x1B\x9C\xCD" },
    { true, 13, "\x0D\x00\x02\xCF\x07\xF7", "\xBC\x83\x3B\xB1" },
    { false, 100, "\x64\x00\x00\xE9\x74\x28", "\x98\x51\x95\x8C" },
    { true, 131071, "\xFF\xFF\x03\x25\x40\x47", "\x16\x0E\xAF\xE6" },
    { false, 131071, "\xFF\xFF\x01\x38\x91\xFE", "\x16\x0E\xAF\xE6" },
  };

  for (size_t i = 0; i < sizeof(segments) / sizeof(segments[0]); ++i) {
    const String data(payload(segments[i].size));
    const String header(segments[i].header, CASS_SEGMENT_HEADER_SIZE);
    const String trailer(segments[i].trailer, CASS_SEGMENT_TRAILER_SIZE);

    TestSegmentHandler handler(data.size());
    ReadBufferCache buffers;
    SegmentReader reader(&handler, &buffers);
    EXPECT_TRUE(read(&reader, header + data + trailer, 1000, false));
    EXPECT_EQ(handler.count(), 1);

    if (segments[i].is_self_contained) {
      EXPECT_TRUE(handler.messages() == data);
      if (data.size() > 0) {
        EXPECT_TRUE(encode(data) == header + data + trailer);
      }
    } else {
      EXPECT_TRUE(handler.split_message() == data);
    }
  }

  // The first segment of a split message
  const String split(encode(payload(131071 + 100)));
  EXPECT_EQ(split.size(), 131071u + 100u + 2 * 10u);
  EXPECT_EQ(split.substr(0, 6), String("\xFF\xFF\x01\x38\x91\xFE", 6));
  EXPECT_EQ(split.substr(6 + 131071, 4), String("\x16\x0E\xAF\xE6", 4));
  EXPECT_EQ(split.substr(10 + 131071, 6), String("\x64\x00\x00\xE9\x74\x28", 6));
}

static uint32_t update_crc32(uint32_t crc, char value) {
  crc ^= static_cast<uint8_t>(value);
  for (int bit = 0; bit < 8; ++bit) {
    crc = (crc & 1) ? (crc >> 1) ^ 0xEDB88320 : crc >> 1;
  }
  return crc;
}

TEST(SegmentUnitTest, Crc32OfAnySize) {
  const char initial_bytes[] = "\xFA\x2D\x55\xCA";
  uint32_t initial = ~0u;
  for (int i = 0; i < 4; ++i) {
    initial = update_crc32(initial, initial_bytes[i]);
  }

  const size_t max_size = 5000;
  const size_t max_offset = 15;
  const String data(payload(max_size + max_offset));
  for (size_t offset = 0; offset <= max_offset; ++offset) {
    uint32_t crc = initial;
    for (size_t size = 0; size <= max_size; ++size) {
      if (size > 0) crc = update_crc32(crc, data[offset + size - 1]);
      ASSERT_EQ(segment_crc32(data.data() + offset, size), ~crc) << offset << " " << size;
    }
  }
}

TEST(SegmentUnitTest, MessagesShareSegments) {
  Vector<String> messages;
  messages.push_back(payload(100));
  messages.push_back(payload(130971)); // Fills the first segment
  messages.push_back(payload(1));
  messages.push_back(payload(300000)); // Split into three segments
  messages.push_back(payload(20));
  messages.push_back(payload(30));

  const String input(encode(messages));
  TestSegmentHandler handler(300000);
  ReadBufferCache buffers;
  SegmentReader reader(&handler, &buffers);
  ASSERT_TRUE(read(&reader, input, input.size(), false));
  EXPECT_EQ(handler.count(), 1 + 1 + 3 + 1);
  EXPECT_TRUE(handler.split_message() == messages[3]);
  EXPECT_TRUE(handler.messages() ==
              messages[0] + messages[1] + messages[2] + messages[4] + messages[5]);
}

TEST(SegmentUnitTest, ReadsOfAnySize) {
  const String small(payload(50));
  const String large(payload(300000));
  Vector<String> messages;
  messages.push_back(small);
  messages.push_back(large);
  messages.push_back(small);
  const String input(encode(messages));

  const size_t read_sizes[] = { 1, 3, 7, 11, 1000, 65536, 131071, 131081, 140000 };
  for (size_t i = 0; i < sizeof(read_sizes) / sizeof(read_sizes[0]); ++i) {
    for (int is_direct = 0; is_direct < 2; ++is_direct) {
      TestSegmentHandler handler(large.size());
      ReadBufferCache buffers;
      SegmentReader reader(&handler, &buffers);
      ASSERT_TRUE(read(&reader, input, read_sizes[i], is_direct == 1));
      EXPECT_TRUE(handler.messages() == small + small);
      EXPECT_TRUE(handler.split_message() == large);
      char* pos = NULL;
      EXPECT_EQ(reader.remaining(&pos), 0u);
    }
  }

  // Two reads that are split at every position
  const String two(encode(small) + encode(payload(60)));
  for (size_t size = 1; size < two.size(); ++size) {
    TestSegmentHandler handler(0);
    ReadBufferCache buffers;
    SegmentReader reader(&handler, &buffers);
    ASSERT_TRUE(reader.read(two.data(), size));
    ASSERT_TRUE(reader.read(two.data() + size, two.size() - size));
    EXPECT_TRUE(handler.messages() == small + payload(60));
  }
}

TEST(SegmentUnitTest, SplitMessageWithSmallSegments) {
  const String message(payload(200000));
  const size_t payload_sizes[] = { 100, 5, 6, 1, 50000, 13, 100000 };
  String input;
  size_t offset = 0;
  for (size_t i = 0; offset < message.size(); ++i) {
    const size_t count = sizeof(payload_sizes) / sizeof(payload_sizes[0]);
    const size_t size = std::min(payload_sizes[i % count], message.size() - offset);
    const String part(message.substr(offset, size));
    append(&input, size, 3);
    append(&input, segment_crc24(input.data() + input.size() - 3, 3), 3);
    input.append(part);
    append(&input, segment_crc32(part.data(), size), CASS_SEGMENT_TRAILER_SIZE);
    offset += size;
  }

  const size_t read_sizes[] = { 1, 3, 11, 1000, 65536, 140000, 300000 };
  for (size_t i = 0; i < sizeof(read_sizes) / sizeof(read_sizes[0]); ++i) {
    for (int is_direct = 0; is_direct < 2; ++is_direct) {
      TestSegmentHandler handler(message.size());
      ReadBufferCache buffers;
      SegmentReader reader(&handler, &buffers);
      ASSERT_TRUE(read(&reader, input, read_sizes[i], is_direct == 1));
      EXPECT_TRUE(handler.split_message() == message);
    }
  }
}

static void check_damaged_segments(const String& valid, bool use_lz4) {
  for (size_t i = 0; i < valid.size() * 8; ++i) {
    String damaged(valid);
    damaged[i / 8] ^= 1 << (i % 8);
    for (size_t read_size = 1; read_size <= valid.size(); read_size += valid.size() - 1) {
      TestSegmentHandler handler(0);
      ReadBufferCache buffers;
      SegmentReader reader(&handler, &buffers, use_lz4);
      EXPECT_FALSE(read(&reader, damaged, read_size, false)) << "Bit " << i;
      EXPECT_EQ(handler.count(), 0);
    }
  }
}

TEST(SegmentUnitTest, DamagedSegments) { check_damaged_segments(encode(payload(30)), false); }

#if defined(HAVE_LZ4)
static String lz4_segment(const String& payload, uint64_t uncompressed_size,
                          bool is_self_contained) {
  String result;
  append(&result, payload.size() | uncompressed_size << 17 | uint64_t(is_self_contained) << 34, 5);
  append(&result, segment_crc24(result.data(), 5), 3);
  result.append(payload);
  append(&result, segment_crc32(payload.data(), payload.size()), CASS_SEGMENT_TRAILER_SIZE);
  return result;
}

static String repeated_payload(size_t size) {
  String result(size, 0);
  for (size_t i = 0; i < size; ++i) {
    result[i] = 'a' + i % 3;
  }
  return result;
}

TEST(SegmentUnitTest, Lz4ReferenceValues) {
  // Made by FrameEncoderLZ4 of Apache Cassandra 4.1.12
  const String small("\x0D\x00\x00\x00\x04\x20\xB6\x9C"
                     "\x00\x03\x07\x0B\x0F\x13\x17\x1B\x1F\x22\x26\x2A\x2E\xBC\x83\x3B\xB1",
                     25);
  const String compressed("\x0D\x00\xC8\x00\x04\x1C\x91\x37"
                          "\x3F\x61\x62\x63\x03\x00\x49\x50\x63\x61\x62\x63\x61\x1A\xED\x55\xB1",
                          25);
  const String split("\x0E\x00\x58\x02\x00\x34\xF0\x93"
                     "\x3F\x61\x62\x63\x03\x00\xFF\x12\x50\x62\x63\x61\x62\x63\x93\x27\x3C\x6D",
                     26);
  EXPECT_TRUE(encode(Vector<String>(1, payload(13)), true) == small);

  const String input(small + compressed + split + split);
  for (size_t read_size = 1; read_size <= input.size(); ++read_size) {
    TestSegmentHandler handler(600);
    ReadBufferCache buffers;
    SegmentReader reader(&handler, &buffers, true);
    ASSERT_TRUE(read(&reader, input, read_size, true));
    EXPECT_TRUE(handler.messages() == payload(13) + repeated_payload(100));
    EXPECT_TRUE(handler.split_message() == repeated_payload(300) + repeated_payload(300));
  }
}

TEST(SegmentUnitTest, Lz4DamagedSegments) {
  check_damaged_segments(encode(Vector<String>(1, repeated_payload(100)), true), true);
}

TEST(SegmentUnitTest, Lz4ReadsOfAnySize) {
  String random(300000, 0); // It can't be compressed
  uint32_t value = 1;
  for (size_t i = 0; i < random.size(); ++i) {
    value = value * 1664525 + 1013904223;
    random[i] = static_cast<char>(value >> 24);
  }

  const String large[] = { repeated_payload(300000), random,
                           repeated_payload(150000) + random.substr(0, 150000) };
  for (size_t i = 0; i < sizeof(large) / sizeof(large[0]); ++i) {
    Vector<String> messages;
    messages.push_back(repeated_payload(50));
    messages.push_back(large[i]);
    messages.push_back(payload(50));
    const String input(encode(messages, true));
    EXPECT_LE(input.size(), 300000u + 2 * 50u + 5 * 12u);
    if (i == 0) {
      EXPECT_LT(input.size(), 5000u);
    }

    const size_t read_sizes[] = { 1, 7, 13, 1000, 65536, 131071, 131083, 400000 };
    for (size_t j = 0; j < sizeof(read_sizes) / sizeof(read_sizes[0]); ++j) {
      for (int is_direct = 0; is_direct < 2; ++is_direct) {
        TestSegmentHandler handler(large[i].size());
        ReadBufferCache buffers;
        SegmentReader reader(&handler, &buffers, true);
        ASSERT_TRUE(read(&reader, input, read_sizes[j], is_direct == 1));
        EXPECT_TRUE(handler.messages() == messages[0] + messages[2]);
        EXPECT_TRUE(handler.split_message() == large[i]);
      }
    }
  }
}

TEST(SegmentUnitTest, Lz4InvalidPayloads) {
  const String block("\x3F\x61\x62\x63\x03\x00\x49\x50\x63\x61\x62\x63\x61", 13);
  struct {
    String block;
    size_t size;
    bool is_valid;
  } payloads[] = {
    { block, 100, true },
    { block, 99, false },
    { block, 101, false },
    { block, 131071, false },
    { block.substr(0, 12), 100, false },
    { String(), 100, false },
    { String(20, '\xFF'), 100, false },
    { String("\x3F\x61\x62\x63\xFF\xFF\x49\x50\x63\x61\x62\x63\x61", 13), 100, false }, // Offset
  };

  for (size_t i = 0; i < sizeof(payloads) / sizeof(payloads[0]); ++i) {
    for (int is_self_contained = 0; is_self_contained < 2; ++is_self_contained) {
      TestSegmentHandler handler(1000);
      ReadBufferCache buffers;
      SegmentReader reader(&handler, &buffers, true);
      const String input(
          lz4_segment(payloads[i].block, payloads[i].size, is_self_contained == 1));
      EXPECT_EQ(read(&reader, input, input.size(), false), payloads[i].is_valid) << i;
      EXPECT_EQ(handler.count(), payloads[i].is_valid ? 1 : 0) << i;
    }
  }
}
#endif
