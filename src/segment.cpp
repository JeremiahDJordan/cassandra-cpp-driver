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

#if defined(__GNUC__) && defined(__AARCH64EL__) && (defined(__linux__) || defined(__APPLE__))
#define HAVE_ARM_CRC32
#if defined(__linux__)
#include <asm/hwcap.h>
#include <sys/auxv.h>
#else
#include <sys/sysctl.h>
#endif
#if (defined(__clang__) ? __clang_major__ >= 16 : __GNUC__ >= 8) && \
    (defined(__APPLE__) || defined(HWCAP_SHA3))
#define HAVE_ARM_FOLD_CRC32
#include <arm_neon.h>
#endif
#elif defined(__x86_64__) && (defined(__clang__) || __GNUC__ >= 5)
#define HAVE_X86_CRC32
#include <cpuid.h>
#include <wmmintrin.h>
#endif

#if defined(HAVE_ZLIB)
#include <zlib.h>
#endif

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

// CRC-32 (IEEE 802.3)
#if defined(HAVE_ZLIB)
uint32_t update_crc32_generic(uint32_t crc, const char* data, size_t size) {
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

uint32_t update_crc32_generic(uint32_t crc, const char* data, size_t size) {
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

#if defined(HAVE_ARM_CRC32)
#if defined(__APPLE__)
bool has_arm_feature(const char* name) {
  int value = 0;
  size_t size = sizeof(value);
  return sysctlbyname(name, &value, &size, NULL, 0) == 0 && value != 0;
}
#endif

bool has_arm_crc32() {
#if defined(__linux__)
  return (getauxval(AT_HWCAP) & HWCAP_CRC32) != 0;
#else
  return has_arm_feature("hw.optional.arm.FEAT_CRC32") ||
         has_arm_feature("hw.optional.armv8_crc32"); // Before macOS 12
#endif
}

inline uint32_t arm_crc32(uint32_t crc, uint8_t value) {
  __asm__(".arch_extension crc\n\tcrc32b %w0, %w0, %w1" : "+r"(crc) : "r"(value));
  return crc;
}

inline uint32_t arm_crc32(uint32_t crc, const char* data) {
  uint64_t value;
  memcpy(&value, data, sizeof(value));
  __asm__(".arch_extension crc\n\tcrc32x %w0, %w0, %x1" : "+r"(crc) : "r"(value));
  return crc;
}

#if defined(HAVE_ARM_FOLD_CRC32)
bool has_arm_fold_crc32() {
#if defined(__linux__)
  const unsigned long needed = HWCAP_PMULL | HWCAP_SHA3;
  return (getauxval(AT_HWCAP) & needed) == needed;
#else
  return has_arm_feature("hw.optional.arm.FEAT_PMULL") &&
         has_arm_feature("hw.optional.arm.FEAT_SHA3");
#endif
}

#define ARM_FOLD_TARGET __attribute__((target("arch=armv8.2-a+crypto+sha3")))

ARM_FOLD_TARGET inline uint8x16_t load(const char* data) {
  return vld1q_u8(reinterpret_cast<const uint8_t*>(data));
}

ARM_FOLD_TARGET inline uint8x16_t fold(uint8x16_t value, poly64x2_t constants, uint8x16_t data) {
  poly64x2_t v = vreinterpretq_p64_u8(value);
  poly128_t low = vmull_p64(vgetq_lane_p64(v, 0), vgetq_lane_p64(constants, 0));
  poly128_t high = vmull_high_p64(v, constants);
  return veor3q_u8(vreinterpretq_u8_p128(low), vreinterpretq_u8_p128(high), data);
}

// Reduces blocks of 128 bytes to 16 bytes and returns their checksum. It's the same method as for
// x86-64. The values aren't an array, because GCC wouldn't keep it in registers.
ARM_FOLD_TARGET uint32_t fold_crc32(uint32_t crc, const char* data, size_t size) {
  const poly64x2_t fold_128_bytes =
      vcombine_p64(vcreate_p64(0x1e88ef372ULL), vcreate_p64(0x14a7fe880ULL));
  const poly64x2_t fold_16_bytes =
      vcombine_p64(vcreate_p64(0x1751997d0ULL), vcreate_p64(0x0ccaa009eULL));
  const char* end = data + size;

  uint8x16_t v0 =
      veorq_u8(load(data), vreinterpretq_u8_u32(vsetq_lane_u32(crc, vdupq_n_u32(0), 0)));
  uint8x16_t v1 = load(data + 16);
  uint8x16_t v2 = load(data + 32);
  uint8x16_t v3 = load(data + 48);
  uint8x16_t v4 = load(data + 64);
  uint8x16_t v5 = load(data + 80);
  uint8x16_t v6 = load(data + 96);
  uint8x16_t v7 = load(data + 112);
  for (data += 128; data != end; data += 128) {
    v0 = fold(v0, fold_128_bytes, load(data));
    v1 = fold(v1, fold_128_bytes, load(data + 16));
    v2 = fold(v2, fold_128_bytes, load(data + 32));
    v3 = fold(v3, fold_128_bytes, load(data + 48));
    v4 = fold(v4, fold_128_bytes, load(data + 64));
    v5 = fold(v5, fold_128_bytes, load(data + 80));
    v6 = fold(v6, fold_128_bytes, load(data + 96));
    v7 = fold(v7, fold_128_bytes, load(data + 112));
  }
  v1 = fold(v0, fold_16_bytes, v1);
  v2 = fold(v1, fold_16_bytes, v2);
  v3 = fold(v2, fold_16_bytes, v3);
  v4 = fold(v3, fold_16_bytes, v4);
  v5 = fold(v4, fold_16_bytes, v5);
  v6 = fold(v5, fold_16_bytes, v6);
  v7 = fold(v6, fold_16_bytes, v7);

  char result[16];
  vst1q_u8(reinterpret_cast<uint8_t*>(result), v7);
  return arm_crc32(arm_crc32(0, result), result + 8);
}
#endif

uint32_t update_crc32(uint32_t crc, const char* data, size_t size) {
  static const bool is_supported = has_arm_crc32();
  if (!is_supported) return update_crc32_generic(crc, data, size);

#if defined(HAVE_ARM_FOLD_CRC32)
  static const bool is_fold_supported = has_arm_fold_crc32();
  if (is_fold_supported && size >= 128) {
    const size_t folded_size = size / 128 * 128;
    crc = ~fold_crc32(~crc, data, folded_size);
    data += folded_size;
    size -= folded_size;
  }
#endif

#if defined(HAVE_ZLIB)
  // The CPU can process several independent checksums at the same time.
  if (size >= 4096) {
    const size_t part = size / 24 * 8;
    uint32_t crc1 = ~crc, crc2 = ~0u, crc3 = ~0u;
    for (const char* end = data + part; data != end; data += 8) {
      crc1 = arm_crc32(crc1, data);
      crc2 = arm_crc32(crc2, data + part);
      crc3 = arm_crc32(crc3, data + 2 * part);
    }
    crc = crc32_combine(crc32_combine(~crc1, ~crc2, part), ~crc3, part);
    data += 2 * part;
    size -= 3 * part;
  }
#endif

  crc = ~crc;
  for (; size >= 8; size -= 8, data += 8) {
    crc = arm_crc32(crc, data);
  }
  for (; size > 0; --size) {
    crc = arm_crc32(crc, static_cast<uint8_t>(*data++));
  }
  return ~crc;
}
#elif defined(HAVE_X86_CRC32)
bool has_x86_crc32() {
  unsigned int eax, ebx, ecx = 0, edx;
  return __get_cpuid(1, &eax, &ebx, &ecx, &edx) && (ecx & (1 << 1)) != 0; // PCLMULQDQ
}

__attribute__((target("pclmul,sse2"))) inline __m128i fold(__m128i value, __m128i constants,
                                                           __m128i data) {
  return _mm_xor_si128(_mm_xor_si128(_mm_clmulepi64_si128(value, constants, 0x00),
                                     _mm_clmulepi64_si128(value, constants, 0x11)),
                       data);
}

// Reduces blocks of 64 bytes to 16 bytes that have the same checksum. The constants are from "Fast
// CRC Computation for Generic Polynomials Using PCLMULQDQ Instruction" (Intel, 2009).
__attribute__((target("pclmul,sse2"))) void fold_crc32(uint32_t crc, const char* data, size_t size,
                                                       char* result) {
  const __m128i fold_64_bytes = _mm_set_epi64x(0x1c6e41596ULL, 0x154442bd4ULL);
  const __m128i fold_16_bytes = _mm_set_epi64x(0x0ccaa009eULL, 0x1751997d0ULL);
  const __m128i* pos = reinterpret_cast<const __m128i*>(data);
  const __m128i* end = reinterpret_cast<const __m128i*>(data + size);

  __m128i values[4];
  for (int i = 0; i < 4; ++i) {
    values[i] = _mm_loadu_si128(pos++);
  }
  values[0] = _mm_xor_si128(values[0], _mm_cvtsi32_si128(crc));
  while (pos != end) {
    for (int i = 0; i < 4; ++i) {
      values[i] = fold(values[i], fold_64_bytes, _mm_loadu_si128(pos++));
    }
  }
  for (int i = 1; i < 4; ++i) {
    values[0] = fold(values[0], fold_16_bytes, values[i]);
  }
  _mm_storeu_si128(reinterpret_cast<__m128i*>(result), values[0]);
}

uint32_t update_crc32(uint32_t crc, const char* data, size_t size) {
  static const bool is_supported = has_x86_crc32();
  if (is_supported && size >= 64) {
    const size_t folded_size = size / 64 * 64;
    char result[16];
    fold_crc32(~crc, data, folded_size, result);
    crc = update_crc32_generic(~0u, result, sizeof(result));
    data += folded_size;
    size -= folded_size;
  }
  return update_crc32_generic(crc, data, size);
}
#else
uint32_t update_crc32(uint32_t crc, const char* data, size_t size) {
  return update_crc32_generic(crc, data, size);
}
#endif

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
  encode_header(output,
                payload_size | uncompressed_size << SIZE_BITS | flag << (2 * SIZE_BITS),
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
