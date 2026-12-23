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

#include "error_response.hpp"

using datastax::internal::core::Decoder;
using datastax::internal::core::ErrorResponse;
using datastax::internal::core::ProtocolVersion;

TEST(ErrorResponseUnitTest, CasWriteUnknown) {
  // <code><message><consistency><received><required>
  const char body[] = "\x00\x00\x17\x00"
                      "\x00\x05"
                      "error"
                      "\x00\x04"
                      "\x00\x00\x00\x01"
                      "\x00\x00\x00\x02";
  Decoder decoder(body, sizeof(body) - 1, ProtocolVersion(CASS_PROTOCOL_VERSION_V5));

  ErrorResponse response;
  ASSERT_TRUE(response.decode(decoder));

  const CassErrorResult* result = CassErrorResult::to(&response);
  EXPECT_EQ(cass_error_result_code(result), CASS_ERROR_SERVER_CAS_WRITE_UNKNOWN);
  EXPECT_EQ(cass_error_result_consistency(result), CASS_CONSISTENCY_QUORUM);
  EXPECT_EQ(cass_error_result_responses_received(result), 1);
  EXPECT_EQ(cass_error_result_responses_required(result), 2);
}
