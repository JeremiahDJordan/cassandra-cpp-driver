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

#ifndef DATASTAX_INTERNAL_COMPRESSION_HPP
#define DATASTAX_INTERNAL_COMPRESSION_HPP

#include "buffer.hpp"
#include "response.hpp"

#include <stddef.h>
#include <stdint.h>

namespace datastax { namespace internal { namespace core {

/**
 * Compress the body of a message with LZ4 if it gets smaller (protocol v4 and earlier).
 *
 * @param index The index of the message's header. The buffers after it have the body.
 * @param size The size of the message.
 * @param bufs The buffers of the messages. The ones of the body are replaced if it's compressed.
 * @return The new size of the message.
 */
int32_t compress_message(size_t index, int32_t size, BufferVec* bufs);

/**
 * Decompress the body of a response (protocol v4 and earlier).
 *
 * @param input The compressed body.
 * @param size The size of the compressed body.
 * @param response The response whose buffer is set to the decompressed body.
 * @param body_size Set to the size of the decompressed body.
 * @return false if the body is invalid.
 */
bool decompress_body(const char* input, int32_t size, Response* response, int32_t* body_size);

}}} // namespace datastax::internal::core

#endif
