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

#include "compression.hpp"

#include "constants.hpp"
#include "driver_config.hpp"
#include "logger.hpp"
#include "serialization.hpp"
#include "vector.hpp"

#if defined(HAVE_LZ4)
#include <lz4.h>
#endif

// LZ4 can't compress better than this.
#define MAX_COMPRESSION_RATIO 255

using namespace datastax::internal;
using namespace datastax::internal::core;

// The format of a compressed body is:
// <size><block>
// where:
// <size> is an [int] with the size of the body before it was compressed
// <block> is the compressed body

int32_t datastax::internal::core::compress_message(size_t index, int32_t size, BufferVec* bufs) {
#if defined(HAVE_LZ4)
  const int body_size = size - CASS_HEADER_SIZE_V3;
  const int max_block_size = body_size - static_cast<int>(sizeof(int32_t)) - 1;
  if (max_block_size <= 0) return size;

  Vector<char> body;
  body.reserve(body_size);
  for (size_t i = index + 1; i < bufs->size(); ++i) {
    const Buffer& buf = (*bufs)[i];
    body.insert(body.end(), buf.data(), buf.data() + buf.size());
  }

  Vector<char> output(sizeof(int32_t) + max_block_size);
  char* block = encode_int32(output.data(), body_size);
  const int block_size = LZ4_compress_default(body.data(), block, body_size, max_block_size);
  if (block_size <= 0) return size; // It doesn't get smaller

  const int32_t compressed_size = sizeof(int32_t) + block_size;
  Buffer& header = (*bufs)[index];
  header.encode_byte(1, static_cast<uint8_t>(header.data()[1]) | CASS_FLAG_COMPRESSION);
  header.encode_int32(CASS_HEADER_SIZE_V3 - sizeof(int32_t), compressed_size);
  bufs->resize(index + 1);
  bufs->push_back(Buffer(output.data(), compressed_size));
  return CASS_HEADER_SIZE_V3 + compressed_size;
#else
  return size;
#endif
}

bool datastax::internal::core::decompress_body(const char* input, int32_t size, Response* response,
                                               int32_t* body_size) {
#if defined(HAVE_LZ4)
  const int block_size = size - static_cast<int>(sizeof(int32_t));
  *body_size = -1;
  if (block_size > 0) input = decode_int32(input, *body_size);
  if (*body_size < 0 || *body_size > static_cast<int64_t>(block_size) * MAX_COMPRESSION_RATIO) {
    LOG_ERROR("Invalid length of a compressed response body");
    return false;
  }

  response->set_buffer(*body_size);
  if (!response->buffer()) {
    LOG_ERROR("Unable to allocate %d bytes for a response body", *body_size);
    return false;
  }
  if (LZ4_decompress_safe(input, response->data(), block_size, *body_size) != *body_size) {
    LOG_ERROR("Unable to decompress a response body");
    return false;
  }
  return true;
#else
  return false;
#endif
}
