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

// The FNV1a hash code is based on work found here:
// http://www.isthe.com/chongo/tech/comp/fnv/index.html
// and is therefore public domain.

#include "result_metadata.hpp"

#include "utils.hpp"

#include <iterator>

using namespace datastax;
using namespace datastax::internal;
using namespace datastax::internal::core;

ResultMetadata::ResultMetadata(size_t column_count, const RefBuffer::Ptr& buffer)
    : defs_(column_count)
    , buffer_(buffer) {}

size_t ResultMetadata::get_indices(StringRef name, IndexVec* result) const {
  return defs_.get_indices(name, result);
}

void ResultMetadata::add(const ColumnDefinition& def) { defs_.add(def); }

static StringRef append(StringRef value, char** pos) {
  if (value.empty()) return StringRef();
  StringRef copy(*pos, value.size());
  *pos = std::copy(value.data(), value.data() + value.size(), *pos);
  return copy;
}

ResultMetadata::Ptr ResultMetadata::copy() const {
  size_t size = 0;
  for (size_t i = 0; i < column_count(); ++i) {
    const ColumnDefinition& def(defs_[i]);
    size += def.name.size() + def.keyspace.size() + def.table.size();
  }

  RefBuffer::Ptr buffer(RefBuffer::create(size));
  if (!buffer) return Ptr();
  char* pos = buffer->data();
  Ptr metadata(new ResultMetadata(column_count(), buffer));
  for (size_t i = 0; i < column_count(); ++i) {
    ColumnDefinition def;
    def.name = append(defs_[i].name, &pos);
    def.keyspace = append(defs_[i].keyspace, &pos);
    def.table = append(defs_[i].table, &pos);
    def.data_type = defs_[i].data_type;
    metadata->add(def);
  }
  return metadata;
}
