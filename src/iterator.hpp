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

#ifndef DATASTAX_INTERNAL_ITERATOR_HPP
#define DATASTAX_INTERNAL_ITERATOR_HPP

#include "allocated.hpp"
#include "cassandra.h"
#include "external.hpp"

namespace datastax { namespace internal { namespace core {

class Iterator : public Allocated {
public:
  Iterator(CassIteratorType type)
      : type_(type)
      , error_code_(CASS_OK) {}

  virtual ~Iterator() {}

  CassIteratorType type() const { return type_; }

  virtual bool next() = 0;

  CassError error_code() const { return error_code_; }

protected:
  // Ends the iteration because the data is damaged.
  bool set_damaged() {
    error_code_ = CASS_ERROR_LIB_NOT_ENOUGH_DATA;
    return false;
  }

private:
  const CassIteratorType type_;
  CassError error_code_;
};

}}} // namespace datastax::internal::core

EXTERNAL_TYPE(datastax::internal::core::Iterator, CassIterator)

#endif
