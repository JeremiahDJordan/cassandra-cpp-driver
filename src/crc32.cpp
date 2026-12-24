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

#include "crc32.hpp"

#include "driver_config.hpp"

#include <string.h>

#if defined(HAVE_ZLIB)
#include <zlib.h>
#endif

// Carry-less multiplications are used if the CPU supports them
#if defined(__x86_64__) && (defined(__clang__) || __GNUC__ >= 5)
#define HAVE_CRC32_FOLD
#define CRC32_FOLD_TARGET __attribute__((target("pclmul")))
#include <cpuid.h>
#include <wmmintrin.h>
#elif defined(__AARCH64EL__) && (defined(__clang__) ? __clang_major__ >= 16 : __GNUC__ >= 8)
#if defined(__linux__)
#include <sys/auxv.h>
#endif
#if defined(__APPLE__) || (defined(HWCAP_PMULL) && defined(HWCAP_CRC32))
#define HAVE_CRC32_FOLD
#define CRC32_FOLD_TARGET __attribute__((target("+crypto+crc")))
#include <arm_acle.h>
#include <arm_neon.h>
#endif
#endif

static uint32_t update_crc32_generic(uint32_t crc, const char* data, size_t size) {
#if defined(HAVE_ZLIB)
  return static_cast<uint32_t>(
      crc32(crc, reinterpret_cast<const Bytef*>(data), static_cast<uInt>(size)));
#else
  // The checksums of all 4-bit values
  static const uint32_t table[] = { 0x00000000, 0x1DB71064, 0x3B6E20C8, 0x26D930AC,
                                    0x76DC4190, 0x6B6B51F4, 0x4DB26158, 0x5005713C,
                                    0xEDB88320, 0xF00F9344, 0xD6D6A3E8, 0xCB61B38C,
                                    0x9B64C2B0, 0x86D3D2D4, 0xA00AE278, 0xBDBDF21C };
  crc = ~crc;
  for (size_t i = 0; i < size; ++i) {
    crc ^= static_cast<uint8_t>(data[i]);
    crc = (crc >> 4) ^ table[crc & 0x0F];
    crc = (crc >> 4) ^ table[crc & 0x0F];
  }
  return ~crc;
#endif
}

#if defined(HAVE_CRC32_FOLD)
#if defined(__x86_64__)
typedef __m128i Block;

static bool supports_fold() {
  unsigned int eax, ebx, ecx, edx;
  return __get_cpuid(1, &eax, &ebx, &ecx, &edx) && (ecx & (1 << 1)) != 0; // PCLMULQDQ
}

// Multiply the low and the high halves and combine both products
CRC32_FOLD_TARGET static inline Block multiply(Block a, Block b) {
  return _mm_clmulepi64_si128(a, b, 0x00) ^ _mm_clmulepi64_si128(a, b, 0x11);
}

static uint32_t update_crc32_small(uint32_t crc, const char* data, size_t size) {
  return update_crc32_generic(crc, data, size);
}
#else
typedef uint64x2_t Block;

static bool supports_fold() {
#if defined(__APPLE__)
  return true;
#else
  const unsigned long needed = HWCAP_PMULL | HWCAP_CRC32;
  return (getauxval(AT_HWCAP) & needed) == needed;
#endif
}

// Multiply the low and the high halves and combine both products
CRC32_FOLD_TARGET static inline Block multiply(Block a, Block b) {
  const poly64x2_t x = vreinterpretq_p64_u64(a);
  const poly64x2_t y = vreinterpretq_p64_u64(b);
  return vreinterpretq_u64_p128(vmull_p64(vgetq_lane_p64(x, 0), vgetq_lane_p64(y, 0))) ^
         vreinterpretq_u64_p128(vmull_high_p64(x, y));
}

CRC32_FOLD_TARGET static uint32_t update_crc32_small(uint32_t crc, const char* data, size_t size) {
  crc = ~crc;
  for (; size >= sizeof(uint64_t); size -= sizeof(uint64_t), data += sizeof(uint64_t)) {
    uint64_t value;
    memcpy(&value, data, sizeof(value));
    crc = __crc32d(crc, value);
  }
  for (; size > 0; --size) {
    crc = __crc32b(crc, static_cast<uint8_t>(*data++));
  }
  return ~crc;
}
#endif

static inline Block load_block(const char* data) {
  Block block;
  memcpy(&block, data, sizeof(block));
  return block;
}

// This is the folding from "Fast CRC Computation for Generic Polynomials Using PCLMULQDQ
// Instruction" (Intel, 2009). It reduces the data, a multiple of 128 bytes, to a single block with
// the same checksum. The constants are for the bit-reflected polynomial. The blocks aren't an array
// because GCC wouldn't keep it in registers.
CRC32_FOLD_TARGET static uint32_t update_crc32_fold(uint32_t crc, const char* data, size_t size) {
  const Block fold_128_bytes = { 0x1E88EF372ULL, 0x14A7FE880ULL };
  const Block fold_16_bytes = { 0x1751997D0ULL, 0x0CCAA009EULL };
  const Block initial = { static_cast<uint32_t>(~crc), 0 };

  Block block0 = load_block(data) ^ initial;
  Block block1 = load_block(data + 16);
  Block block2 = load_block(data + 32);
  Block block3 = load_block(data + 48);
  Block block4 = load_block(data + 64);
  Block block5 = load_block(data + 80);
  Block block6 = load_block(data + 96);
  Block block7 = load_block(data + 112);
  const char* end = data + size;
  for (data += 128; data != end; data += 128) {
    block0 = multiply(block0, fold_128_bytes) ^ load_block(data);
    block1 = multiply(block1, fold_128_bytes) ^ load_block(data + 16);
    block2 = multiply(block2, fold_128_bytes) ^ load_block(data + 32);
    block3 = multiply(block3, fold_128_bytes) ^ load_block(data + 48);
    block4 = multiply(block4, fold_128_bytes) ^ load_block(data + 64);
    block5 = multiply(block5, fold_128_bytes) ^ load_block(data + 80);
    block6 = multiply(block6, fold_128_bytes) ^ load_block(data + 96);
    block7 = multiply(block7, fold_128_bytes) ^ load_block(data + 112);
  }
  block1 ^= multiply(block0, fold_16_bytes);
  block2 ^= multiply(block1, fold_16_bytes);
  block3 ^= multiply(block2, fold_16_bytes);
  block4 ^= multiply(block3, fold_16_bytes);
  block5 ^= multiply(block4, fold_16_bytes);
  block6 ^= multiply(block5, fold_16_bytes);
  block7 ^= multiply(block6, fold_16_bytes);
  return update_crc32_small(~0u, reinterpret_cast<const char*>(&block7), sizeof(block7));
}
#endif

uint32_t datastax::internal::update_crc32(uint32_t crc, const char* data, size_t size) {
#if defined(HAVE_CRC32_FOLD)
  static const bool is_fold_supported = supports_fold();
  if (is_fold_supported) {
    if (size >= 256) { // It's not faster for less data
      const size_t folded_size = size - size % 128;
      crc = update_crc32_fold(crc, data, folded_size);
      data += folded_size;
      size -= folded_size;
    }
    return update_crc32_small(crc, data, size);
  }
#endif
  return update_crc32_generic(crc, data, size);
}
