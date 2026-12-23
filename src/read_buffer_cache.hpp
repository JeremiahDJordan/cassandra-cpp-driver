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

#ifndef DATASTAX_INTERNAL_READ_BUFFER_CACHE_HPP
#define DATASTAX_INTERNAL_READ_BUFFER_CACHE_HPP

#include "allocated.hpp"
#include "macros.hpp"
#include "vector.hpp"

#include <uv.h>

namespace datastax { namespace internal { namespace core {

/**
 * A cache of socket read buffers shared across sockets on a single event loop.
 * Not thread-safe.
 */
class ReadBufferCache : public Allocated {
public:
  /**
   * Constructor
   *
   * @param buffer_size The size of the cached buffers.
   */
  explicit ReadBufferCache(size_t buffer_size = 64 * 1024)
      : buffer_size_(buffer_size) {}
  ~ReadBufferCache();

  /**
   * Allocate a read buffer, reusing a cached buffer when available.
   *
   * @param suggested_size The suggested size for the buffer.
   * @param buf The allocated buffer.
   */
  void alloc_buffer(size_t suggested_size, uv_buf_t* buf);

  /**
   * Return a buffer to the cache or free it.
   *
   * @param buf A buffer previously returned by alloc_buffer().
   */
  void free_buffer(const uv_buf_t* buf);

  /**
   * Get the number of cached buffers.
   */
  size_t size() const { return buffers_.size(); }

private:
  const size_t buffer_size_;
  Vector<uv_buf_t> buffers_;

private:
  DISALLOW_COPY_AND_ASSIGN(ReadBufferCache);
};

}}} // namespace datastax::internal::core

#endif
