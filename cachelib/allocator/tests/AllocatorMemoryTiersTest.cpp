/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "cachelib/allocator/tests/AllocatorMemoryTiersTest.h"

namespace facebook {
namespace cachelib {
namespace tests {

using LruAllocatorMemoryTiersTest = AllocatorMemoryTiersTest<LruAllocator>;
//using LruTestAllocatorMemoryTiersTest = AllocatorMemoryTiersTest<LruTestAllocator>;
// TODO(MEMORY_TIER): add more tests with different eviction policies
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersInvalid) { this->testMultiTiersInvalid(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersValid) { this->testMultiTiersValid(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersValidStats) { this->testMultiTiersValidStats(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersValidMixed) { this->testMultiTiersValidMixed(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersRemoveDuringEviction) { this->testMultiTiersRemoveDuringEviction(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersReplaceDuringEviction) { this->testMultiTiersReplaceDuringEviction(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersReplaceDuringEvictionWithReader) { this->testMultiTiersReplaceDuringEvictionWithReader(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersReaderDuringSuccessfulEviction) { this->testMultiTiersReaderDuringSuccessfulEviction(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersWarmRestart) { this->testMultiTiersWarmRestart(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersHugePages) { this->testMultiTiersHugePages(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersExpiredItemNotMoved) { this->testMultiTiersExpiredItemNotMoved(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersChainedItemNotMoved) { this->testMultiTiersChainedItemNotMoved(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersEvictionPredicate) { this->testMultiTiersEvictionPredicate(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersInsertToFirstFreeTier) { this->testMultiTiersInsertToFirstFreeTier(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersBackgroundEviction) { this->testMultiTiersBackgroundEviction(); }
TEST_F(LruAllocatorMemoryTiersTest, InclusiveSecondTier) { this->testInclusiveSecondTier(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersBackgroundEvictionLastTier) { this->testMultiTiersBackgroundEvictionLastTier(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersBackgroundMoverPerClass) { this->testMultiTiersBackgroundMoverPerClass(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersBackgroundMoverRebalance) { this->testMultiTiersBackgroundMoverRebalance(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersBackgroundMoverSkipLastTier) { this->testMultiTiersBackgroundMoverSkipLastTier(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersHeapAllocator) { this->testMultiTiersHeapAllocator(); }
TEST_F(LruAllocatorMemoryTiersTest, MultiTiersStatsAggregation) { this->testMultiTiersStatsAggregation(); }

} // end of namespace tests
} // end of namespace cachelib
} // end of namespace facebook
