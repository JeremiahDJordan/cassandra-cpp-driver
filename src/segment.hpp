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

#ifndef DATASTAX_INTERNAL_SEGMENT_HPP
#define DATASTAX_INTERNAL_SEGMENT_HPP

#include "allocated.hpp"
#include "buffer.hpp"
#include "macros.hpp"
#include "read_buffer_cache.hpp"
#include "vector.hpp"

#include <stddef.h>
#include <stdint.h>

// The format of a segment is:
// <header><header crc24><payload><payload crc32>
// where:
// <header> is a [3 byte little-endian integer] with the length of the payload (17 bits) and a flag
// that's set if the payload only has complete messages (1 bit)
//
// If the connection uses LZ4 the format is:
// <header><header crc24><payload><payload crc32>
// where:
// <header> is a [5 byte little-endian integer] with the length of the payload (17 bits), its length
// before it was compressed (17 bits, 0 if it isn't compressed) and the flag (1 bit)
#define CASS_SEGMENT_HEADER_SIZE 6
#define CASS_SEGMENT_LZ4_HEADER_SIZE 8
#define CASS_SEGMENT_TRAILER_SIZE 4
#define CASS_SEGMENT_MAX_PAYLOAD_SIZE 131071

// The bytes that can be read behind a payload in the body of a split message
#define CASS_SEGMENT_EXTRA_SIZE (CASS_SEGMENT_TRAILER_SIZE + CASS_SEGMENT_LZ4_HEADER_SIZE)

// Enough for a whole segment with the headers before and after it
#define CASS_SEGMENT_BUFFER_SIZE \
  (CASS_SEGMENT_LZ4_HEADER_SIZE + CASS_SEGMENT_MAX_PAYLOAD_SIZE + CASS_SEGMENT_EXTRA_SIZE)

namespace datastax { namespace internal { namespace core {

uint32_t segment_crc24(const char* data, size_t size);
uint32_t segment_crc32(const char* data, size_t size);

/**
 * Encode messages into segments. Small messages share a segment and messages that are larger than
 * a segment are split.
 *
 * @param bufs The buffers of the messages.
 * @param sizes The size of each message.
 * @param use_lz4 true to use the format with LZ4. A payload that doesn't get smaller isn't
 * compressed.
 * @param output The segments are added to it, in a single buffer if a socket can write its size.
 */
void encode_segments(const BufferVec& bufs, const Vector<size_t>& sizes, bool use_lz4,
                     BufferVec* output);

/**
 * Handles the payloads of segments after their checksums have been verified.
 */
class SegmentHandler {
public:
  virtual ~SegmentHandler() {}

  /**
   * Get the position for the next payload of a split message.
   *
   * @param size The size of the payload.
   * @param is_last Set to true if the message is complete after the payload, otherwise to false.
   * @return A buffer that also has room for the segment's trailer and the next header, or NULL if
   * the start of the message hasn't been received.
   */
  virtual char* split_payload(size_t size, bool* is_last) = 0;

  /**
   * Handle a payload.
   *
   * @param payload The payload. It's at the position returned by split_payload() if that wasn't
   * NULL and the payload was compressed or wasn't received with a single read.
   * @param size The size of the payload.
   * @param is_self_contained true if the payload only has complete messages.
   * @return false if the payload is invalid or the connection is closing.
   */
  virtual bool on_payload(const char* payload, size_t size, bool is_self_contained) = 0;
};

/**
 * Reads segments. Payloads are only passed on after their checksum has been verified.
 */
class SegmentReader : public Allocated {
public:
  SegmentReader(SegmentHandler* handler, ReadBufferCache* buffers, bool use_lz4 = false)
      : handler_(handler)
      , buffers_(buffers)
      , full_header_size_(use_lz4 ? CASS_SEGMENT_LZ4_HEADER_SIZE : CASS_SEGMENT_HEADER_SIZE)
      , header_size_(0)
      , is_header_decoded_(false)
      , payload_size_(0)
      , uncompressed_size_(0)
      , is_self_contained_(false)
      , received_(0)
      , extra_size_(0)
      , data_(NULL) {
    buffer_.base = NULL;
  }

  ~SegmentReader() { free_buffer(); }

  /**
   * Get the part of the current segment that hasn't been received yet. It includes the header of
   * the next segment if that has another part of the same message.
   *
   * @param pos The position where the next byte belongs. It can be passed to read() after data has
   * been read into it.
   * @return The number of missing bytes. It's 0 if there's no buffer for the payload yet.
   */
  size_t remaining(char** pos) const;

  /**
   * Read segments.
   *
   * @return false if a segment is invalid or the handler returned false.
   */
  bool read(const char* input, size_t size);

  /**
   * Return the buffer of an incomplete segment to the cache.
   */
  void free_buffer();

private:
  void read_header(const char** input, size_t* size);
  bool decode_header();
  bool decode_payload(const char* data);
  bool decompress_payload(const char* data);

private:
  SegmentHandler* const handler_;
  ReadBufferCache* const buffers_;
  const size_t full_header_size_;

  char header_[CASS_SEGMENT_LZ4_HEADER_SIZE];
  size_t header_size_;
  bool is_header_decoded_;
  size_t payload_size_;
  size_t uncompressed_size_; // It's 0 if the payload isn't compressed
  bool is_self_contained_;

  size_t received_;   // Bytes of the payload and the trailer
  size_t extra_size_; // The next header if it can be read together with the payload
  char* data_;        // Either "buffer_" or the body of a split message
  uv_buf_t buffer_;

private:
  DISALLOW_COPY_AND_ASSIGN(SegmentReader);
};

}}} // namespace datastax::internal::core

#endif
