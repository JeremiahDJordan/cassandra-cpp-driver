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

#include "read_buffer_cache.hpp"

#include "memory.hpp"

#define MAX_BUFFER_REUSE_NO 8
#define BUFFER_REUSE_SIZE 64 * 1024

using namespace datastax::internal;
using namespace datastax::internal::core;

ReadBufferCache::~ReadBufferCache() {
  for (Vector<uv_buf_t>::iterator it = buffers_.begin(), end = buffers_.end(); it != end; ++it) {
    Memory::free(it->base);
  }
}

void ReadBufferCache::alloc_buffer(size_t suggested_size, uv_buf_t* buf) {
  if (suggested_size <= BUFFER_REUSE_SIZE) {
    if (!buffers_.empty()) {
      *buf = buffers_.back();
      buffers_.pop_back();
    } else {
      *buf = uv_buf_init(reinterpret_cast<char*>(Memory::malloc(BUFFER_REUSE_SIZE)),
                         BUFFER_REUSE_SIZE);
    }
  } else {
    *buf = uv_buf_init(reinterpret_cast<char*>(Memory::malloc(suggested_size)), suggested_size);
  }
}

void ReadBufferCache::free_buffer(const uv_buf_t* buf) {
  if (buf->base != NULL && buf->len == BUFFER_REUSE_SIZE &&
      buffers_.size() < MAX_BUFFER_REUSE_NO) {
    buffers_.push_back(*buf);
    return;
  }
  Memory::free(buf->base);
}
