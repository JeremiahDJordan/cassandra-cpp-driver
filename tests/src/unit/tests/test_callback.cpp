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

#include "callback.hpp"
#include "ref_counted.hpp"

using namespace datastax::internal;

class CallbackTarget : public RefCounted<CallbackTarget> {
public:
  typedef SharedRefPtr<CallbackTarget> Ptr;
  typedef datastax::internal::Callback<void, int> Callback;

  CallbackTarget()
      : sum(0) {}

  void add(int value) { sum += value; }

  int sum;
};

TEST(CallbackUnitTest, ReleaseReference) {
  CallbackTarget::Ptr target(new CallbackTarget());
  {
    CallbackTarget::Callback callback(bind_callback(&CallbackTarget::add, target));
    CallbackTarget::Callback copy(callback);
    copy(1);
    EXPECT_EQ(3, target->ref_count());
  }
  EXPECT_EQ(1, target->sum);
  EXPECT_EQ(1, target->ref_count());
}

TEST(CallbackUnitTest, ReleaseReferenceOnAssignment) {
  CallbackTarget::Ptr first(new CallbackTarget());
  CallbackTarget::Ptr second(new CallbackTarget());

  CallbackTarget::Callback callback(bind_callback(&CallbackTarget::add, first));
  callback = bind_callback(&CallbackTarget::add, second);
  EXPECT_EQ(1, first->ref_count());

  const CallbackTarget::Callback& same = callback;
  callback = same;
  callback(1);
  EXPECT_EQ(1, second->sum);
  EXPECT_EQ(2, second->ref_count());

  callback = CallbackTarget::Callback();
  EXPECT_FALSE(callback);
  EXPECT_EQ(1, second->ref_count());
}

class CallbackOwner : public RefCounted<CallbackOwner> {
public:
  typedef SharedRefPtr<CallbackOwner> Ptr;

  void add(int value) {}

  CallbackTarget::Callback callback;
};

TEST(CallbackUnitTest, AssignFromCallbackOfReleasedObject) {
  CallbackTarget::Ptr target(new CallbackTarget());
  CallbackTarget::Callback callback;
  CallbackOwner* owner = new CallbackOwner();
  owner->callback = bind_callback(&CallbackTarget::add, target);
  callback = bind_callback(&CallbackOwner::add, CallbackOwner::Ptr(owner));

  callback = owner->callback;
  callback(1);
  EXPECT_EQ(1, target->sum);
  EXPECT_EQ(2, target->ref_count());
}
