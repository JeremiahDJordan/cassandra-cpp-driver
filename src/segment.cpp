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

#include "segment.hpp"

#include "crc32.hpp"
#include "driver_config.hpp"
#include "logger.hpp"

#include <algorithm>
#include <limits>
#include <string.h>

#if defined(HAVE_LZ4)
#include <lz4.h>
#endif

#define CRC24_SIZE 3
#define SIZE_BITS 17

using namespace datastax;
using namespace datastax::internal;
using namespace datastax::internal::core;

namespace {

struct Crc24Table {
  Crc24Table() {
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t crc = i << 16;
      for (int bit = 0; bit < 8; ++bit) {
        crc <<= 1;
        if (crc & 0x1000000) crc ^= 0x1974F0B;
      }
      values[i] = crc;
    }
  }
  uint32_t values[256];
};

const Crc24Table crc24_table__;

uint64_t decode_little_endian(const char* data, size_t size) {
  uint64_t value = 0;
  for (size_t i = size; i > 0; --i) {
    value = (value << 8) | static_cast<uint8_t>(data[i - 1]);
  }
  return value;
}

char* encode_little_endian(char* output, uint64_t value, size_t size) {
  for (size_t i = 0; i < size; ++i) {
    *output++ = static_cast<char>(value >> (8 * i));
  }
  return output;
}

// Copies consecutive parts of a list of buffers.
class BufferReader {
public:
  BufferReader(const BufferVec& bufs)
      : it_(bufs.begin())
      , offset_(0) {}

  void read(char* output, size_t size) {
    while (size > 0) {
      size_t to_copy = std::min(size, it_->size() - offset_);
      memcpy(output, it_->data() + offset_, to_copy);
      output += to_copy;
      size -= to_copy;
      offset_ += to_copy;
      if (offset_ == it_->size()) {
        ++it_;
        offset_ = 0;
      }
    }
  }

private:
  BufferVec::const_iterator it_;
  size_t offset_;
};

struct Segment {
  Segment(size_t payload_size, bool is_self_contained)
      : payload_size(payload_size)
      , is_self_contained(is_self_contained) {}
  size_t max_size() const {
    return CASS_SEGMENT_LZ4_HEADER_SIZE + payload_size + CASS_SEGMENT_TRAILER_SIZE;
  }
  size_t payload_size;
  bool is_self_contained;
};

char* encode_header(char* output, uint64_t header, size_t header_size) {
  char* pos = encode_little_endian(output, header, header_size - CRC24_SIZE);
  return encode_little_endian(pos, segment_crc24(output, header_size - CRC24_SIZE), CRC24_SIZE);
}

char* encode_segment(const Segment& segment, BufferReader* reader, char* output) {
  const uint64_t flag = segment.is_self_contained ? 1 : 0;
  char* payload =
      encode_header(output, segment.payload_size | flag << SIZE_BITS, CASS_SEGMENT_HEADER_SIZE);
  reader->read(payload, segment.payload_size);
  const uint32_t crc = segment_crc32(payload, segment.payload_size);
  return encode_little_endian(payload + segment.payload_size, crc, CASS_SEGMENT_TRAILER_SIZE);
}

#if defined(HAVE_LZ4)
char* encode_lz4_segment(const Segment& segment, BufferReader* reader, Vector<char>* uncompressed,
                         char* output) {
  uncompressed->resize(segment.payload_size);
  reader->read(uncompressed->data(), segment.payload_size);

  char* payload = output + CASS_SEGMENT_LZ4_HEADER_SIZE;
  const int size = static_cast<int>(segment.payload_size);
  const int compressed_size = LZ4_compress_default(uncompressed->data(), payload, size, size - 1);
  uint64_t payload_size = segment.payload_size;
  uint64_t uncompressed_size = 0;
  if (compressed_size > 0) {
    payload_size = compressed_size;
    uncompressed_size = segment.payload_size;
  } else { // It doesn't get smaller
    memcpy(payload, uncompressed->data(), segment.payload_size);
  }

  const uint64_t flag = segment.is_self_contained ? 1 : 0;
  encode_header(output, payload_size | uncompressed_size << SIZE_BITS | flag << (2 * SIZE_BITS),
                CASS_SEGMENT_LZ4_HEADER_SIZE);
  const uint32_t crc = segment_crc32(payload, payload_size);
  return encode_little_endian(payload + payload_size, crc, CASS_SEGMENT_TRAILER_SIZE);
}
#endif

void encode_buffer(Vector<Segment>::const_iterator it, Vector<Segment>::const_iterator end,
                   size_t max_size, bool use_lz4, BufferReader* reader, BufferVec* output) {
#if defined(HAVE_LZ4)
  if (use_lz4) {
    Vector<char> uncompressed;
    Vector<char> data(max_size);
    char* pos = data.data();
    for (; it != end; ++it) {
      pos = encode_lz4_segment(*it, reader, &uncompressed, pos);
    }
    output->push_back(Buffer(data.data(), pos - data.data()));
    return;
  }
#endif
  Buffer buffer(max_size - (CASS_SEGMENT_LZ4_HEADER_SIZE - CASS_SEGMENT_HEADER_SIZE) * (end - it));
  char* pos = buffer.data();
  for (; it != end; ++it) {
    pos = encode_segment(*it, reader, pos);
  }
  output->push_back(buffer);
}

} // namespace

uint32_t datastax::internal::core::segment_crc24(const char* data, size_t size) {
  uint32_t crc = 0x875060;
  for (size_t i = 0; i < size; ++i) {
    crc = (crc << 8) ^ crc24_table__.values[((crc >> 16) ^ static_cast<uint8_t>(data[i])) & 0xFF];
  }
  return crc & 0xFFFFFF;
}

uint32_t datastax::internal::core::segment_crc32(const char* data, size_t size) {
  // The checksum of the initial bytes FA 2D 55 CA
  return update_crc32(0x44777ED3u, data, size);
}

void datastax::internal::core::encode_segments(const BufferVec& bufs, const Vector<size_t>& sizes,
                                               bool use_lz4, BufferVec* output) {
  Vector<Segment> segments;
  size_t pending = 0; // Small messages that share a segment

  for (Vector<size_t>::const_iterator it = sizes.begin(), end = sizes.end(); it != end; ++it) {
    size_t remaining = *it;
    if (pending > 0 && pending + remaining > CASS_SEGMENT_MAX_PAYLOAD_SIZE) {
      segments.push_back(Segment(pending, true));
      pending = 0;
    }
    if (remaining <= CASS_SEGMENT_MAX_PAYLOAD_SIZE) {
      pending += remaining;
      continue;
    }
    for (; remaining > 0; remaining -= segments.back().payload_size) {
      segments.push_back(
          Segment(std::min<size_t>(remaining, CASS_SEGMENT_MAX_PAYLOAD_SIZE), false));
    }
  }
  if (pending > 0) segments.push_back(Segment(pending, true));

  BufferReader reader(bufs);
  Vector<Segment>::const_iterator it = segments.begin(), end = segments.end();
  while (it != end) {
    // uv_buf_t uses an unsigned int for the size.
    size_t max_size = 0;
    Vector<Segment>::const_iterator buffer_end = it;
    while (buffer_end != end &&
           buffer_end->max_size() <= std::numeric_limits<unsigned int>::max() - max_size) {
      max_size += buffer_end->max_size();
      ++buffer_end;
    }
    encode_buffer(it, buffer_end, max_size, use_lz4, &reader, output);
    it = buffer_end;
  }
}

size_t SegmentReader::remaining(char** pos) const {
  if (data_ == NULL) return 0;
  *pos = data_ + received_;
  return payload_size_ + CASS_SEGMENT_TRAILER_SIZE + extra_size_ - received_;
}

bool SegmentReader::read(const char* input, size_t size) {
  while (true) {
    if (!is_header_decoded_) {
      read_header(&input, &size);
      if (header_size_ < full_header_size_) return true;
      if (!decode_header()) return false;
    }

    const size_t segment_size = payload_size_ + CASS_SEGMENT_TRAILER_SIZE;
    if (data_ == NULL) {
      if (size >= segment_size) { // It doesn't have to be copied
        if (!decode_payload(input)) return false;
        input += segment_size;
        size -= segment_size;
        continue;
      }
      const size_t size_in_message = uncompressed_size_ > 0 ? uncompressed_size_ : payload_size_;
      bool is_last = is_self_contained_;
      if (!is_self_contained_) data_ = handler_->split_payload(size_in_message, &is_last);
      if (uncompressed_size_ > 0) data_ = NULL;
      if (data_ == NULL) {
        if (size == 0) return true;
        buffers_->alloc_buffer(segment_size + full_header_size_, &buffer_);
        data_ = buffer_.base;
        if (data_ == NULL) {
          LOG_ERROR("Unable to allocate a buffer for a segment");
          return false;
        }
      }
      extra_size_ = is_last ? 0 : full_header_size_;
    }

    size_t needed = std::min(size, segment_size - received_);
    if (input != data_ + received_) memcpy(data_ + received_, input, needed);
    received_ += needed;
    input += needed;
    size -= needed;
    if (received_ < segment_size) return true;

    if (!decode_payload(data_)) return false;
    read_header(&input, &size); // It can be in the buffer that's freed
    free_buffer();
  }
}

void SegmentReader::read_header(const char** input, size_t* size) {
  size_t needed = std::min<size_t>(*size, full_header_size_ - header_size_);
  if (needed == 0) return;
  memcpy(header_ + header_size_, *input, needed);
  header_size_ += needed;
  *input += needed;
  *size -= needed;
}

void SegmentReader::free_buffer() {
  if (buffer_.base != NULL) {
    buffers_->free_buffer(&buffer_);
    buffer_.base = NULL;
  }
  data_ = NULL;
  extra_size_ = 0;
}

bool SegmentReader::decode_header() {
  const size_t size = full_header_size_ - CRC24_SIZE;
  if (segment_crc24(header_, size) != decode_little_endian(header_ + size, CRC24_SIZE)) {
    LOG_ERROR("Invalid checksum of a segment header");
    return false;
  }
  uint64_t header = decode_little_endian(header_, size);
  payload_size_ = header & CASS_SEGMENT_MAX_PAYLOAD_SIZE;
  header >>= SIZE_BITS;
  if (full_header_size_ == CASS_SEGMENT_LZ4_HEADER_SIZE) {
    uncompressed_size_ = header & CASS_SEGMENT_MAX_PAYLOAD_SIZE;
    header >>= SIZE_BITS;
  }
  is_self_contained_ = (header & 1) != 0;
  received_ = 0;
  is_header_decoded_ = true;
  return true;
}

bool SegmentReader::decode_payload(const char* data) {
  if (segment_crc32(data, payload_size_) !=
      decode_little_endian(data + payload_size_, CASS_SEGMENT_TRAILER_SIZE)) {
    LOG_ERROR("Invalid checksum of a segment payload");
    return false;
  }
  header_size_ = 0;
  is_header_decoded_ = false;
  if (uncompressed_size_ > 0) return decompress_payload(data);
  return handler_->on_payload(data, payload_size_, is_self_contained_);
}

bool SegmentReader::decompress_payload(const char* data) {
#if defined(HAVE_LZ4)
  bool is_last = false;
  char* output = NULL;
  if (!is_self_contained_) output = handler_->split_payload(uncompressed_size_, &is_last);

  uv_buf_t buffer = uv_buf_init(NULL, 0);
  if (output == NULL) {
    buffers_->alloc_buffer(uncompressed_size_, &buffer);
    output = buffer.base;
    if (output == NULL) {
      LOG_ERROR("Unable to allocate a buffer for a segment");
      return false;
    }
  }

  const int size = static_cast<int>(uncompressed_size_);
  bool result = false;
  if (LZ4_decompress_safe(data, output, static_cast<int>(payload_size_), size) == size) {
    result = handler_->on_payload(output, uncompressed_size_, is_self_contained_);
  } else {
    LOG_ERROR("Unable to decompress a segment payload");
  }

  if (buffer.base != NULL) buffers_->free_buffer(&buffer);
  return result;
#else
  return false;
#endif
}
