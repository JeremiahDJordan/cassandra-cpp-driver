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

#include "driver_config.hpp"
#include "logger.hpp"

#include <algorithm>
#include <limits>
#include <string.h>

#if defined(HAVE_ZLIB)
#include <zlib.h>
#endif

#define SELF_CONTAINED_FLAG (1 << 17)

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

// CRC-32 (IEEE 802.3)
#if defined(HAVE_ZLIB)
uint32_t update_crc32(uint32_t crc, const char* data, size_t size) {
  return crc32(crc, reinterpret_cast<const Bytef*>(data), size);
}
#else
struct Crc32Table {
  Crc32Table() {
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t crc = i;
      for (int bit = 0; bit < 8; ++bit) {
        crc = (crc & 1) ? (crc >> 1) ^ 0xEDB88320 : crc >> 1;
      }
      values[0][i] = crc;
    }
    for (uint32_t i = 0; i < 256; ++i) {
      for (int n = 1; n < 8; ++n) {
        values[n][i] = values[0][values[n - 1][i] & 0xFF] ^ (values[n - 1][i] >> 8);
      }
    }
  }
  uint32_t values[8][256];
};

const Crc32Table crc32_table__;

uint32_t update_crc32(uint32_t crc, const char* data, size_t size) {
  const uint32_t(*t)[256] = crc32_table__.values;
  const uint8_t* pos = reinterpret_cast<const uint8_t*>(data);
  crc = ~crc;
  for (; size >= 8; size -= 8, pos += 8) {
    crc ^= pos[0] | pos[1] << 8 | pos[2] << 16 | static_cast<uint32_t>(pos[3]) << 24;
    crc = t[7][crc & 0xFF] ^ t[6][(crc >> 8) & 0xFF] ^ t[5][(crc >> 16) & 0xFF] ^ t[4][crc >> 24] ^
          t[3][pos[4]] ^ t[2][pos[5]] ^ t[1][pos[6]] ^ t[0][pos[7]];
  }
  for (; size > 0; --size) {
    crc = t[0][(crc ^ *pos++) & 0xFF] ^ (crc >> 8);
  }
  return ~crc;
}
#endif

uint32_t decode_little_endian(const char* data, size_t size) {
  uint32_t value = 0;
  for (size_t i = size; i > 0; --i) {
    value = (value << 8) | static_cast<uint8_t>(data[i - 1]);
  }
  return value;
}

char* encode_little_endian(char* output, uint32_t value, size_t size) {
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
  size_t size() const {
    return CASS_SEGMENT_HEADER_SIZE + payload_size + CASS_SEGMENT_TRAILER_SIZE;
  }
  size_t payload_size;
  bool is_self_contained;
};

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
                                               BufferVec* output) {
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
    size_t size = 0;
    Vector<Segment>::const_iterator buffer_end = it;
    while (buffer_end != end &&
           buffer_end->size() <= std::numeric_limits<unsigned int>::max() - size) {
      size += buffer_end->size();
      ++buffer_end;
    }

    Buffer buffer(size);
    char* pos = buffer.data();
    for (; it != buffer_end; ++it) {
      const char* header = pos;
      pos = encode_little_endian(
          pos, it->payload_size | (it->is_self_contained ? SELF_CONTAINED_FLAG : 0), 3);
      pos = encode_little_endian(pos, segment_crc24(header, 3), 3);
      reader.read(pos, it->payload_size);
      uint32_t crc = segment_crc32(pos, it->payload_size);
      pos = encode_little_endian(pos + it->payload_size, crc, CASS_SEGMENT_TRAILER_SIZE);
    }
    output->push_back(buffer);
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
      if (header_size_ < CASS_SEGMENT_HEADER_SIZE) return true;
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
      bool is_last = is_self_contained_;
      if (!is_self_contained_) data_ = handler_->split_payload(payload_size_, &is_last);
      if (data_ == NULL) {
        if (size == 0) return true;
        buffers_->alloc_buffer(segment_size + CASS_SEGMENT_HEADER_SIZE, &buffer_);
        data_ = buffer_.base;
        if (data_ == NULL) {
          LOG_ERROR("Unable to allocate a buffer for a segment");
          return false;
        }
      }
      extra_size_ = is_last ? 0 : CASS_SEGMENT_HEADER_SIZE;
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
  size_t needed = std::min<size_t>(*size, CASS_SEGMENT_HEADER_SIZE - header_size_);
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
  uint32_t header = decode_little_endian(header_, 3);
  if (segment_crc24(header_, 3) != decode_little_endian(header_ + 3, 3)) {
    LOG_ERROR("Invalid checksum of a segment header");
    return false;
  }
  payload_size_ = header & CASS_SEGMENT_MAX_PAYLOAD_SIZE;
  is_self_contained_ = (header & SELF_CONTAINED_FLAG) != 0;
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
  return handler_->on_payload(data, payload_size_, is_self_contained_);
}
