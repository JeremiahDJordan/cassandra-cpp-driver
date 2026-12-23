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

#include "dse.h"
#include "dse_serialization.hpp"
#include "dse_validate.hpp"
#include "value.hpp"

using namespace datastax::internal::core;
using namespace datastax::internal::enterprise;

class DateRangeUnitTest : public testing::Test {
public:
  CassError decode(const Bytes& bytes) {
    Value value(DataType::ConstPtr(new CustomType(DSE_DATE_RANGE_TYPE)),
                Decoder(reinterpret_cast<const char*>(bytes.data()), bytes.size(), 0));
    return cass_value_get_dse_date_range(CassValue::to(&value), &range);
  }

  // A type and the lower bound 1 ms with the precision of a day
  static Bytes bound(cass_uint8_t type) {
    Bytes bytes(10, 0);
    bytes[0] = type;
    bytes[8] = 1;
    bytes[9] = DSE_DATE_RANGE_PRECISION_DAY;
    return bytes;
  }

  DseDateRange range;
};

TEST_F(DateRangeUnitTest, AdditionalBytes) {
  Bytes bytes(bound(DATE_RANGE_BOUND_TYPE_SINGLE_DATE));
  ASSERT_EQ(CASS_OK, decode(bytes));
  EXPECT_EQ(1, range.lower_bound.time_ms);

  bytes.push_back(0);
  ASSERT_EQ(CASS_OK, decode(bytes));
  EXPECT_EQ(cass_true, range.is_single_date);
  EXPECT_EQ(1, range.lower_bound.time_ms);
  EXPECT_EQ(DSE_DATE_RANGE_PRECISION_DAY, range.lower_bound.precision);
  EXPECT_EQ(DSE_DATE_RANGE_PRECISION_UNBOUNDED, range.upper_bound.precision);

  bytes.assign(2, 0);
  bytes[0] = DATE_RANGE_BOUND_TYPE_BOTH_OPEN_RANGE;
  ASSERT_EQ(CASS_OK, decode(bytes));
  EXPECT_EQ(DSE_DATE_RANGE_PRECISION_UNBOUNDED, range.lower_bound.precision);
}

TEST_F(DateRangeUnitTest, Invalid) {
  EXPECT_EQ(CASS_ERROR_LIB_NOT_ENOUGH_DATA, decode(bound(DATE_RANGE_BOUND_TYPE_CLOSED_RANGE)));
  EXPECT_EQ(CASS_ERROR_LIB_INVALID_DATA, decode(bound(99)));

  Bytes bytes(bound(DATE_RANGE_BOUND_TYPE_SINGLE_DATE));
  bytes[9] = DSE_DATE_RANGE_PRECISION_MILLISECOND + 1;
  EXPECT_EQ(CASS_ERROR_LIB_INVALID_DATA, decode(bytes));
}
