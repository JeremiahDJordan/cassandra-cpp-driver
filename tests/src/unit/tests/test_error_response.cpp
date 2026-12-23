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

#include "constants.hpp"
#include "error_response.hpp"
#include "protocol.hpp"

using namespace datastax;
using namespace datastax::internal::core;

static bool decode(int version, const char* body, size_t size, ErrorResponse* response) {
  Decoder decoder(body, size, ProtocolVersion(version));
  return response->decode(decoder);
}

TEST(ErrorResponseUnitTest, WriteTimeoutWithContentions) {
  // <code><message><consistency><received><required><write type><contentions>
  const char body[] = "\0\0\x11\0\0\1m\0\4\0\0\0\1\0\0\0\2\0\3CAS\0\5";

  ErrorResponse response;
  ASSERT_TRUE(decode(CASS_PROTOCOL_VERSION_V5, body, sizeof(body) - 1, &response));
  EXPECT_EQ(response.required(), 2);
  EXPECT_EQ(response.write_type(), CASS_WRITE_TYPE_CAS);
}

TEST(ErrorResponseUnitTest, CasWriteUnknown) {
  // <code><message><consistency><received><required>
  const char body[] = "\0\0\x17\0\0\1m\0\4\0\0\0\1\0\0\0\2";

  ErrorResponse response;
  ASSERT_TRUE(decode(CASS_PROTOCOL_VERSION_V5, body, sizeof(body) - 1, &response));
  EXPECT_EQ(CASS_ERROR(CASS_ERROR_SOURCE_SERVER, response.code()),
            CASS_ERROR_SERVER_CAS_WRITE_UNKNOWN);
  EXPECT_EQ(response.consistency(), CASS_CONSISTENCY_QUORUM);
  EXPECT_EQ(response.received(), 1);
  EXPECT_EQ(response.required(), 2);
}
