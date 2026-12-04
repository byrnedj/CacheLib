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

#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/logging/xlog.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/common/Time.h"
#include "cachelib/interface/BackgroundTransferWorker.h"
#include "cachelib/interface/DsaConnector.h"
#include "cachelib/interface/InFlightTransfers.h"
#include "cachelib/interface/MemcpyConnector.h"
#include "cachelib/interface/components/RAMCacheComponent.h"
#include "cachelib/interface/components/tests/CacheComponentFactory.h"

using namespace facebook::cachelib;
using namespace facebook::cachelib::interface;

namespace {

// Like DsaConnectorTest, these tests avoid the coroutine test macros, which
// GCC cannot compile: each test drives its coroutines with blockingWait.

constexpr uint32_t kTtlSecs{3600};
// One allocation class, so a cache's capacity in items is known exactly.
constexpr uint32_t kAllocSize{16 * 1024};
constexpr uint32_t kValueSize{12000};
constexpr size_t kSlabs{2};
constexpr size_t kCapacity{kSlabs * (Slab::kSize / kAllocSize)}; // 512
constexpr double kFreeTarget{0.02};
// ceil(kFreeTarget * kCapacity): what a full cache offers to reach the target.
constexpr size_t kOffered{11};

std::unique_ptr<RAMCacheComponent> makeCache(
    const std::string& name,
    uint32_t allocSize = kAllocSize,
    EvictionCallback evictionCallback = {},
    uint32_t lruShards = 1) {
  LruAllocatorConfig config;
  config.setCacheName(name);
  config.setCacheSize((kSlabs + 4) * Slab::kSize);
  config.defaultPoolRebalanceStrategy = nullptr;
  if (lruShards > 1) {
    config.setMMContainerShards(lruShards);
  }
  RAMCacheComponent::PoolConfig pool{
      .name_ = "pool",
      .size_ = kSlabs * Slab::kSize,
      .allocSizes_ = {allocSize},
      .mmConfig_ = MMLru::Config{},
  };
  auto created = RAMCacheComponent::create(
      std::move(config), std::move(pool),
      RAMCacheComponent::PersistenceConfig::noPersistenceOrRecovery(),
      {.find_ = 100, .findToWrite_ = 100}, std::move(evictionCallback));
  XCHECK(created.hasValue()) << created.error();
  return std::make_unique<RAMCacheComponent>(std::move(created).value());
}

// Two allocation classes with one slab each: `smallClass` bytes and
// kAllocSize.
RAMCacheComponent makeTwoClassCache(const std::string& name,
                                    uint32_t smallClass) {
  LruAllocatorConfig config;
  config.setCacheName(name);
  config.setCacheSize((kSlabs + 4) * Slab::kSize);
  config.defaultPoolRebalanceStrategy = nullptr;
  RAMCacheComponent::PoolConfig pool{
      .name_ = "pool",
      .size_ = kSlabs * Slab::kSize,
      .allocSizes_ = {smallClass, kAllocSize},
      .mmConfig_ = MMLru::Config{},
  };
  auto created = RAMCacheComponent::create(std::move(config), std::move(pool));
  XCHECK(created.hasValue()) << created.error();
  return std::move(created).value();
}

std::string keyOf(size_t id) {
  char buf[16];
  std::snprintf(buf, sizeof(buf), "k%05zu", id);
  return buf;
}

std::string valueOf(size_t id) {
  std::string value(kValueSize, '\0');
  for (size_t i = 0; i < value.size(); ++i) {
    value[i] = static_cast<char>('a' + (id * 7 + i) % 26);
  }
  return value;
}

folly::coro::Task<void> put(CacheComponent& cache,
                            std::string key,
                            std::string value,
                            uint32_t creationTime,
                            uint32_t ttlSecs) {
  auto allocated =
      co_await cache.allocate(key, value.size(), creationTime, ttlSecs);
  XCHECK(allocated.hasValue()) << allocated.error();
  std::memcpy(allocated->mutableData(), value.data(), value.size());
  auto inserted = co_await cache.insert(std::move(allocated).value().release());
  XCHECK(inserted.hasValue()) << inserted.error();
}

// Inserts items [first, last), oldest first, so the LRU's cold end is `first`.
void fill(CacheComponent& cache, size_t first, size_t last) {
  const uint32_t now = util::getCurrentTimeSec();
  for (size_t id = first; id < last; ++id) {
    folly::coro::blockingWait(put(cache, keyOf(id), valueOf(id), now, kTtlSecs));
  }
}

// The value stored under @key, or nullopt when it is absent.
folly::coro::Task<std::optional<std::string>> readTask(CacheComponent& cache,
                                                       std::string key) {
  auto found = co_await cache.find(key);
  XCHECK(found.hasValue()) << found.error();
  if (!found->has_value()) {
    co_return std::nullopt;
  }
  const auto& descriptor = found->value();
  co_return std::string(static_cast<const char*>(descriptor.data()),
                        descriptor.size());
}

std::optional<std::string> read(CacheComponent& cache, size_t id) {
  return folly::coro::blockingWait(readTask(cache, keyOf(id)));
}

std::vector<std::string> keyRange(size_t first, size_t last) {
  std::vector<std::string> keys;
  for (size_t id = first; id < last; ++id) {
    keys.push_back(keyOf(id));
  }
  return keys;
}

// What a cache offered, handed back to it when the test is done with it (a
// candidate that is neither removed nor returned would never be evicted).
struct Offer {
  CacheComponent& cache;
  std::vector<ReadDescriptor> items;
  size_t backlog{0};

  ~Offer() { giveBack(); }

  void giveBack() {
    std::vector<ReadHandle> handles;
    for (auto& item : items) {
      if (item && item.isHandleBacked()) {
        handles.push_back(std::move(item).release());
      }
    }
    items.clear();
    cache.returnEvictionCandidates(std::move(handles));
  }

  size_t size() const { return items.size(); }
  bool empty() const { return items.empty(); }
};

Offer candidates(CacheComponent& cache,
                 size_t maxItems,
                 double freeTarget = kFreeTarget,
                 size_t minItems = 1,
                 size_t held = 0) {
  auto offered = folly::coro::blockingWait(
      cache.evictionCandidates(EvictionCandidateRequest{.maxItems = maxItems,
                                                        .minItems = minItems,
                                                        .freeTarget = freeTarget,
                                                        .held = held}));
  XCHECK(offered.hasValue()) << offered.error();
  return Offer{cache, std::move(offered->items), offered->backlog};
}

std::vector<std::string> keysOf(const std::vector<ReadDescriptor>& items) {
  std::vector<std::string> keys;
  for (const auto& item : items) {
    keys.push_back(item.key().str());
  }
  return keys;
}

// Every item of the cache in eviction order, coldest first. Claims them all
// and gives them back, which leaves the order as it was.
std::vector<std::string> evictionOrder(CacheComponent& cache) {
  return keysOf(candidates(cache, 100 * kCapacity, /* freeTarget */ 1.0).items);
}

std::vector<std::string> operator+(std::vector<std::string> left,
                                   const std::vector<std::string>& right) {
  left.insert(left.end(), right.begin(), right.end());
  return left;
}

bool contains(const std::vector<std::string>& keys, const std::string& key) {
  return std::find(keys.begin(), keys.end(), key) != keys.end();
}

folly::coro::Task<std::vector<ReadDescriptor>> holdTask(
    CacheComponent& cache, std::vector<std::string> keys) {
  std::vector<ReadDescriptor> held;
  auto items = cache.iterator();
  while (auto item = co_await items.next()) {
    if (contains(keys, item->key().str())) {
      held.push_back(std::move(*item));
    }
  }
  co_return held;
}

// Handles on items [first, last), as a reader would hold them, taken without
// a find(): the first find() of an item moves it to the hot end of the LRU,
// and these tests want held items at the cold end.
std::vector<ReadDescriptor> hold(CacheComponent& cache,
                                 size_t first,
                                 size_t last) {
  auto held = folly::coro::blockingWait(holdTask(cache, keyRange(first, last)));
  XCHECK_EQ(held.size(), last - first);
  return held;
}

bool waitFor(const std::function<bool()>& done,
             std::chrono::seconds limit = std::chrono::seconds(20)) {
  const auto deadline = std::chrono::steady_clock::now() + limit;
  while (!done()) {
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  return true;
}

// ------------------------- evictionCandidates() ------------------------- //

class EvictionCandidatesTest : public ::testing::Test {
 protected:
  void SetUp() override { cache_ = makeCache("candidates-test"); }
  void TearDown() override { EXPECT_TRUE(cache_->shutdown().hasValue()); }

  std::unique_ptr<RAMCacheComponent> cache_;
};

TEST_F(EvictionCandidatesTest, OffersNothingWhileThePoolCanGrow) {
  fill(*cache_, 0, 10);
  const auto offered = candidates(*cache_, 8);
  EXPECT_TRUE(offered.empty());
  EXPECT_EQ(offered.backlog, 0u);
}

TEST_F(EvictionCandidatesTest, OffersTheColdestItemsAndKeepsThemReadable) {
  fill(*cache_, 0, kCapacity);
  auto offered = candidates(*cache_, 8);
  EXPECT_EQ(keysOf(offered.items), keyRange(0, 8));
  // 11 have to go; 8 of them were offered.
  EXPECT_EQ(offered.backlog, kOffered - 8);
  for (size_t id = 0; id < offered.size(); ++id) {
    EXPECT_TRUE(offered.items[id].isHandleBacked());
    ASSERT_EQ(offered.items[id].size(), kValueSize);
    EXPECT_EQ(std::string(static_cast<const char*>(offered.items[id].data()),
                          offered.items[id].size()),
              valueOf(id));
  }
  // Still in the cache: a claim takes an item out of the eviction order, not
  // out of the cache.
  const auto read0 = read(*cache_, 0);
  ASSERT_TRUE(read0.has_value());
  EXPECT_EQ(*read0, valueOf(0));
}

TEST_F(EvictionCandidatesTest, OffersOnlyWhatReachesTheTarget) {
  fill(*cache_, 0, kCapacity);
  {
    const auto offered = candidates(*cache_, 100);
    EXPECT_EQ(offered.size(), kOffered);
    EXPECT_EQ(offered.backlog, 0u);
  }
  EXPECT_EQ(candidates(*cache_, 1000, /* freeTarget */ 0.25).size(),
            kCapacity / 4);
}

TEST_F(EvictionCandidatesTest, DoesNotOfferAClaimedItemAgain) {
  fill(*cache_, 0, kCapacity);
  auto first = candidates(*cache_, 4);
  auto second = candidates(*cache_, 4);
  EXPECT_EQ(keysOf(first.items), keyRange(0, 4));
  EXPECT_EQ(keysOf(second.items), keyRange(4, 8));
}

TEST_F(EvictionCandidatesTest, ReturnedCandidatesGoBackAsTheHottestItems) {
  fill(*cache_, 0, kCapacity);
  candidates(*cache_, 4).giveBack();
  // Items 0-3 were claimed and returned: they are evictable again, last.
  auto expected = keyRange(4, kCapacity);
  const auto returned = keyRange(0, 4);
  expected.insert(expected.end(), returned.begin(), returned.end());
  EXPECT_EQ(evictionOrder(*cache_), expected);
  // And reading the order left it as it was.
  EXPECT_EQ(evictionOrder(*cache_), expected);
}

TEST_F(EvictionCandidatesTest, CountsWhatTheCallerHoldsAsGone) {
  fill(*cache_, 0, kCapacity);
  // 11 have to go. A caller that already holds 5 of them is offered 6.
  {
    const auto offered = candidates(*cache_, 100, kFreeTarget, 1, /* held */ 5);
    EXPECT_EQ(offered.size(), kOffered - 5);
    EXPECT_EQ(offered.backlog, 0u);
  }
  {
    const auto offered = candidates(*cache_, 4, kFreeTarget, 1, /* held */ 5);
    EXPECT_EQ(offered.size(), 4u);
    EXPECT_EQ(offered.backlog, kOffered - 5 - 4);
  }
  EXPECT_TRUE(candidates(*cache_, 100, kFreeTarget, 1, /* held */ kOffered)
                  .empty());
  EXPECT_TRUE(candidates(*cache_, 100, kFreeTarget, 1, /* held */ 1000)
                  .empty());
}

TEST_F(EvictionCandidatesTest, StepsOverAnItemAReaderHolds) {
  fill(*cache_, 0, kCapacity);
  auto reader = hold(*cache_, 1, 2);
  const std::vector<std::string> offered{keyOf(0), keyOf(2), keyOf(3)};
  EXPECT_EQ(keysOf(candidates(*cache_, 3).items), offered);
  // The candidates went back as the hottest items. The held one kept its
  // place, which is the coldest now.
  reader.clear();
  EXPECT_EQ(evictionOrder(*cache_),
            keyRange(1, 2) + keyRange(4, kCapacity) + offered);
}

TEST(EvictionCandidatesHoldsTest, ClaimsTheSameItemsHoweverTheHoldsAreCut) {
  const std::vector<std::string> expected{
      keyOf(2), keyOf(3), keyOf(4), keyOf(6), keyOf(7), keyOf(8),
      keyOf(9), keyOf(10), keyOf(11), keyOf(12), keyOf(13)};
  for (const size_t perHold : {1, 2, 3, 4, 8, 64, 0}) {
    auto cache = makeCache("candidates-holds-test");
    cache->setEvictionCandidatesPerLockHold(perHold);
    fill(*cache, 0, kCapacity);
    {
      // Readers hold the two coldest items and one further up.
      const auto readers01 = hold(*cache, 0, 2);
      const auto reader5 = hold(*cache, 5, 6);
      EXPECT_EQ(keysOf(candidates(*cache, 100).items), expected)
          << "per hold: " << perHold;
    }
    EXPECT_TRUE(cache->shutdown().hasValue());
  }
}

TEST_F(EvictionCandidatesTest, GivesUpOnATailThatIsHeldThroughout) {
  fill(*cache_, 0, kCapacity);
  // Readers hold more of the tail than a hold of the lock looks through.
  auto readers = hold(*cache_, 0, 200);
  {
    const auto offered = candidates(*cache_, 4);
    EXPECT_TRUE(offered.empty());
    EXPECT_EQ(offered.backlog, kOffered);
  }
  // Once the readers are gone the same items are offered.
  readers.clear();
  EXPECT_EQ(keysOf(candidates(*cache_, 4).items), keyRange(0, 4));
}

TEST_F(EvictionCandidatesTest, AnInsertEvictsPastTheClaimedCandidates) {
  fill(*cache_, 0, kCapacity);
  auto offered = candidates(*cache_, 4);
  ASSERT_EQ(keysOf(offered.items), keyRange(0, 4));
  // The cache is full: this insert evicts the coldest item nobody claimed.
  fill(*cache_, kCapacity, kCapacity + 1);
  for (size_t id = 0; id < 4; ++id) {
    EXPECT_TRUE(read(*cache_, id).has_value()) << keyOf(id);
  }
  EXPECT_FALSE(read(*cache_, 4).has_value());
  EXPECT_TRUE(read(*cache_, 5).has_value());
}

TEST_F(EvictionCandidatesTest, ACandidateRemovedByKeyDoesNotComeBack) {
  fill(*cache_, 0, kCapacity);
  auto offered = candidates(*cache_, 4);
  ASSERT_EQ(keysOf(offered.items), keyRange(0, 4));
  auto removed = folly::coro::blockingWait(cache_->remove(keyOf(1)));
  ASSERT_TRUE(removed.hasValue());
  EXPECT_TRUE(*removed);
  offered.giveBack();

  EXPECT_FALSE(read(*cache_, 1).has_value());
  const auto order = evictionOrder(*cache_);
  EXPECT_EQ(order.size(), kCapacity - 1);
  EXPECT_FALSE(contains(order, keyOf(1)));
  EXPECT_TRUE(contains(order, keyOf(0)));
  // Its memory is free again: one insert fits without an eviction.
  fill(*cache_, kCapacity, kCapacity + 1);
  EXPECT_EQ(evictionOrder(*cache_).size(), kCapacity);
}

TEST_F(EvictionCandidatesTest, ACandidateReplacedByKeyDoesNotComeBack) {
  fill(*cache_, 0, kCapacity);
  auto offered = candidates(*cache_, 4);
  ASSERT_EQ(keysOf(offered.items), keyRange(0, 4));
  // A writer replaces item 2 while it is claimed. Take one item out first so
  // that the new allocation does not evict.
  ASSERT_TRUE(folly::coro::blockingWait(cache_->remove(keyOf(100))).hasValue());
  const std::string newValue(kValueSize, 'z');
  {
    auto allocated = folly::coro::blockingWait(cache_->allocate(
        keyOf(2), kValueSize, util::getCurrentTimeSec(), kTtlSecs));
    ASSERT_TRUE(allocated.hasValue()) << allocated.error();
    std::memcpy(allocated->mutableData(), newValue.data(), newValue.size());
    auto replaced = folly::coro::blockingWait(
        cache_->insertOrReplace(std::move(allocated).value().release()));
    ASSERT_TRUE(replaced.hasValue()) << replaced.error();
  }
  offered.giveBack();

  const auto read2 = read(*cache_, 2);
  ASSERT_TRUE(read2.has_value());
  EXPECT_EQ(*read2, newValue);
  // The new item is in the eviction order once; the old one is gone.
  const auto order = evictionOrder(*cache_);
  EXPECT_EQ(order.size(), kCapacity - 1);
  EXPECT_EQ(std::count(order.begin(), order.end(), keyOf(2)), 1);
}

TEST_F(EvictionCandidatesTest, OffersNothingOnceTheTargetIsMet) {
  fill(*cache_, 0, kCapacity);
  {
    auto offered = candidates(*cache_, 100);
    ASSERT_EQ(offered.size(), kOffered);
    for (auto& item : offered.items) {
      auto removed =
          folly::coro::blockingWait(cache_->remove(std::move(item).release()));
      ASSERT_TRUE(removed.hasValue()) << removed.error();
    }
  }
  EXPECT_TRUE(candidates(*cache_, 100).empty());
  // One insert takes the cache below the target again, by one item.
  fill(*cache_, kCapacity, kCapacity + 1);
  EXPECT_EQ(keysOf(candidates(*cache_, 100).items),
            keyRange(kOffered, kOffered + 1));
}

TEST_F(EvictionCandidatesTest, WaitsUntilAWholeBatchHasToGo) {
  fill(*cache_, 0, kCapacity);
  // Bring the cache to its target, then take it 3 and then 8 items below.
  {
    auto offered = candidates(*cache_, 100);
    for (auto& item : offered.items) {
      ASSERT_TRUE(
          folly::coro::blockingWait(cache_->remove(std::move(item).release()))
              .hasValue());
    }
  }
  fill(*cache_, kCapacity, kCapacity + 3);
  {
    const auto offered = candidates(*cache_, 8, kFreeTarget, /* minItems */ 8);
    EXPECT_TRUE(offered.empty());
    EXPECT_EQ(offered.backlog, 3u);
  }
  // Without a minimum the three are offered (and go back as the hottest).
  EXPECT_EQ(keysOf(candidates(*cache_, 8).items),
            keyRange(kOffered, kOffered + 3));
  fill(*cache_, kCapacity + 3, kCapacity + 8);
  EXPECT_EQ(keysOf(candidates(*cache_, 8, kFreeTarget, /* minItems */ 8).items),
            keyRange(kOffered + 3, kOffered + 11));
}

TEST_F(EvictionCandidatesTest, AFullCacheOffersEvenBelowTheMinimum) {
  fill(*cache_, 0, kCapacity);
  // The whole free target is 11 items: a minimum of 100 can never be met.
  EXPECT_EQ(candidates(*cache_, 200, kFreeTarget, /* minItems */ 100).size(),
            kOffered);
}

TEST_F(EvictionCandidatesTest, ZeroItemsAsksForNothing) {
  fill(*cache_, 0, kCapacity);
  EXPECT_TRUE(candidates(*cache_, 0).empty());
}

TEST_F(EvictionCandidatesTest, RemoveBatchRemovesAndFreesTheWholeBatch) {
  fill(*cache_, 0, kCapacity);
  std::vector<ReadHandle> handles;
  {
    auto offered = candidates(*cache_, 100);
    ASSERT_EQ(offered.size(), kOffered);
    for (auto& item : offered.items) {
      handles.push_back(std::move(item).release());
    }
    offered.items.clear();
  }
  const auto removed = folly::coro::blockingWait(cache_->removeBatch(handles));
  ASSERT_EQ(removed.size(), kOffered);
  for (size_t id = 0; id < kOffered; ++id) {
    EXPECT_TRUE(removed[id].hasValue()) << keyOf(id);
    EXPECT_FALSE(handles[id]) << keyOf(id);
    EXPECT_FALSE(read(*cache_, id).has_value()) << keyOf(id);
  }
  // The memory of every one of them is free: as many inserts fit without an
  // eviction.
  EXPECT_TRUE(candidates(*cache_, 100).empty());
  fill(*cache_, kCapacity, kCapacity + kOffered);
  EXPECT_EQ(evictionOrder(*cache_),
            keyRange(kOffered, kCapacity + kOffered));
}

TEST_F(EvictionCandidatesTest, RemoveBatchAnswersForEachHandle) {
  fill(*cache_, 0, 10);
  auto first = hold(*cache_, 0, 1);
  auto second = hold(*cache_, 1, 2);
  auto third = hold(*cache_, 2, 3);
  // Somebody else is reading item 1.
  const auto reader = hold(*cache_, 1, 2);

  std::vector<ReadHandle> handles;
  handles.reserve(3);
  handles.push_back(std::move(first[0]).release());
  handles.push_back(std::move(third[0]).release());
  handles.push_back(std::move(second[0]).release());
  // An empty handle in the middle of the batch.
  const ReadHandle taken(std::move(handles[1]));

  const auto removed = folly::coro::blockingWait(cache_->removeBatch(handles));
  ASSERT_EQ(removed.size(), 3u);
  EXPECT_TRUE(removed[0].hasValue());
  ASSERT_TRUE(removed[1].hasError());
  EXPECT_EQ(removed[1].error().code_, Error::Code::INVALID_ARGUMENTS);
  EXPECT_TRUE(removed[2].hasValue());
  EXPECT_FALSE(read(*cache_, 0).has_value());
  EXPECT_FALSE(read(*cache_, 1).has_value());
  EXPECT_TRUE(read(*cache_, 2).has_value());
  // The reader's item is out of the cache but stays whole while it is held.
  ASSERT_EQ(reader[0].size(), kValueSize);
  EXPECT_EQ(std::string(static_cast<const char*>(reader[0].data()),
                        reader[0].size()),
            valueOf(1));
}

TEST(RemoveBatchDefaultTest, RemovesItemByItemInAComponentWithoutABatch) {
  test::FlashCacheFactory factory;
  auto flash = factory.create();
  ASSERT_NE(flash, nullptr);
  const uint32_t now = util::getCurrentTimeSec();
  for (size_t id = 0; id < 3; ++id) {
    folly::coro::blockingWait(
        put(*flash, keyOf(id), std::string(100, 'a'), now, kTtlSecs));
  }
  {
    std::vector<ReadHandle> handles;
    for (size_t id = 0; id < 3; ++id) {
      auto found = folly::coro::blockingWait(flash->find(keyOf(id)));
      ASSERT_TRUE(found.hasValue() && found->has_value());
      handles.push_back(std::move(found->value()).release());
    }
    const auto removed =
        folly::coro::blockingWait(flash->removeBatch(handles));
    ASSERT_EQ(removed.size(), 3u);
    for (const auto& result : removed) {
      EXPECT_TRUE(result.hasValue());
    }
  }
  for (size_t id = 0; id < 3; ++id) {
    EXPECT_FALSE(read(*flash, id).has_value()) << keyOf(id);
  }
  EXPECT_TRUE(flash->shutdown().hasValue());
  factory.onShutdown(*flash);
}

// --------------- allocateBatch() and insertOrReplaceBatch() -------------- //

// Room for one item per key, asked for in one call. The keys must outlive it.
std::vector<Result<AllocatedDescriptor>> allocateBatch(
    CacheComponent& cache,
    const std::vector<std::string>& keys,
    uint32_t size = kValueSize) {
  std::vector<AllocateRequest> requests;
  const uint32_t now = util::getCurrentTimeSec();
  for (const auto& key : keys) {
    requests.push_back(AllocateRequest{
        .key = key, .size = size, .creationTime = now, .ttlSecs = kTtlSecs});
  }
  return folly::coro::blockingWait(cache.allocateBatch(std::move(requests)));
}

// Writes the value of item ids[i] into allocation i and releases the handles
// for an insert.
std::vector<AllocatedHandle> fillAllocations(
    std::vector<Result<AllocatedDescriptor>>& allocated,
    const std::vector<size_t>& ids) {
  XCHECK_EQ(allocated.size(), ids.size());
  std::vector<AllocatedHandle> handles;
  handles.reserve(ids.size());
  for (size_t i = 0; i < ids.size(); ++i) {
    XCHECK(allocated[i].hasValue()) << allocated[i].error();
    const auto value = valueOf(ids[i]);
    XCHECK_EQ(allocated[i]->capacity(), value.size());
    std::memcpy(allocated[i]->mutableData(), value.data(), value.size());
    handles.push_back(std::move(allocated[i]).value().release());
  }
  return handles;
}

std::vector<size_t> idRange(size_t first, size_t last) {
  std::vector<size_t> ids;
  for (size_t id = first; id < last; ++id) {
    ids.push_back(id);
  }
  return ids;
}

// Items [first, last) through one allocateBatch() and one
// insertOrReplaceBatch(): what fill() does one call per item.
void fillInBatch(CacheComponent& cache, size_t first, size_t last) {
  const auto keys = keyRange(first, last);
  auto allocated = allocateBatch(cache, keys);
  auto handles = fillAllocations(allocated, idRange(first, last));
  const auto inserted =
      folly::coro::blockingWait(cache.insertOrReplaceBatch(handles));
  ASSERT_EQ(inserted.size(), keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    ASSERT_TRUE(inserted[i].hasValue()) << keys[i] << inserted[i].error();
    EXPECT_FALSE(inserted[i]->has_value()) << keys[i];
    EXPECT_FALSE(handles[i]) << keys[i];
  }
}

std::string valueIn(const AllocatedHandle& handle) {
  return std::string(static_cast<const char*>(handle->getMemory()),
                     handle->getMemorySize());
}

class BatchCallsTest : public ::testing::Test {
 protected:
  void SetUp() override { cache_ = makeRecording("batch-calls-test"); }
  void TearDown() override { EXPECT_TRUE(cache_->shutdown().hasValue()); }

  // A cache that writes down the keys it evicts, in the order it does.
  std::unique_ptr<RAMCacheComponent> makeRecording(const std::string& name,
                                                   uint32_t lruShards = 1) {
    return makeCache(
        name, kAllocSize,
        [this](const interface::CacheItem& item) noexcept {
          std::lock_guard lock(mutex_);
          evicted_.push_back(item.getKey().str());
        },
        lruShards);
  }

  std::vector<std::string> evicted() {
    std::lock_guard lock(mutex_);
    return evicted_;
  }

  std::mutex mutex_;
  std::vector<std::string> evicted_;
  std::unique_ptr<RAMCacheComponent> cache_;
};

TEST_F(BatchCallsTest, ABatchLeavesTheCacheAsItemsOneByOneDo) {
  // A whole cache's worth, across its two slabs.
  fillInBatch(*cache_, 0, kCapacity);
  // Linked in the order given: the first of the batch is the coldest.
  EXPECT_EQ(evictionOrder(*cache_), keyRange(0, kCapacity));
  for (size_t id = 0; id < kCapacity; ++id) {
    const auto value = read(*cache_, id);
    ASSERT_TRUE(value.has_value()) << keyOf(id);
    EXPECT_EQ(*value, valueOf(id)) << keyOf(id);
  }
  EXPECT_TRUE(evicted().empty());
}

TEST_F(BatchCallsTest, ABatchKeepsTheTimesItWasGiven) {
  const uint32_t created = util::getCurrentTimeSec() - 100;
  const std::string key = keyOf(1);
  std::vector<AllocateRequest> requests{AllocateRequest{
      .key = key, .size = 100, .creationTime = created, .ttlSecs = kTtlSecs}};
  auto allocated =
      folly::coro::blockingWait(cache_->allocateBatch(std::move(requests)));
  ASSERT_EQ(allocated.size(), 1u);
  ASSERT_TRUE(allocated[0].hasValue()) << allocated[0].error();
  std::vector<AllocatedHandle> handles;
  handles.push_back(std::move(allocated[0]).value().release());
  EXPECT_EQ(handles[0]->getCreationTime(), created);
  EXPECT_EQ(handles[0]->getExpiryTime(), created + kTtlSecs);
  EXPECT_EQ(handles[0]->getMemorySize(), 100u);
}

TEST_F(BatchCallsTest, AllocateBatchMakesRoomByEvictingTheColdest) {
  fill(*cache_, 0, kCapacity);
  const auto keys = keyRange(kCapacity, kCapacity + 21);
  auto allocated = allocateBatch(*cache_, keys);
  ASSERT_EQ(allocated.size(), 21u);
  for (const auto& result : allocated) {
    ASSERT_TRUE(result.hasValue()) << result.error();
  }
  // One eviction per allocation, coldest first, each told to the callback.
  EXPECT_EQ(evicted(), keyRange(0, 21));
  EXPECT_EQ(evictionOrder(*cache_), keyRange(21, kCapacity));

  auto handles =
      fillAllocations(allocated, idRange(kCapacity, kCapacity + 21));
  const auto inserted =
      folly::coro::blockingWait(cache_->insertOrReplaceBatch(handles));
  ASSERT_EQ(inserted.size(), 21u);
  EXPECT_EQ(evictionOrder(*cache_), keyRange(21, kCapacity + 21));
  EXPECT_FALSE(read(*cache_, 20).has_value());
  EXPECT_TRUE(read(*cache_, 21).has_value());
  EXPECT_EQ(read(*cache_, kCapacity + 20), valueOf(kCapacity + 20));
  EXPECT_EQ(evicted().size(), 21u);
}

TEST_F(BatchCallsTest, AllocateBatchStepsOverAnItemAReaderHolds) {
  fill(*cache_, 0, kCapacity);
  const auto held = hold(*cache_, 0, 3);
  const auto keys = keyRange(kCapacity, kCapacity + 5);
  const auto allocated = allocateBatch(*cache_, keys);
  ASSERT_EQ(allocated.size(), 5u);
  for (const auto& result : allocated) {
    ASSERT_TRUE(result.hasValue()) << result.error();
  }
  EXPECT_EQ(evicted(), keyRange(3, 8));
  // The held items are whole (hold() returns them in no particular order).
  for (const auto& item : held) {
    const size_t id = std::stoul(item.key().str().substr(1));
    EXPECT_LT(id, 3u);
    EXPECT_TRUE(std::string(static_cast<const char*>(item.data()),
                            item.size()) == valueOf(id))
        << keyOf(id);
  }
}

TEST_F(BatchCallsTest, EvictsAndLinksTheSameItemsHoweverTheHoldsAreCut) {
  size_t round = 0;
  for (const size_t perHold : {1u, 2u, 3u, 4u, 8u, 64u, 0u}) {
    auto cache = makeRecording("batch-calls-holds-test");
    cache->setBatchItemsPerLockHold(perHold);
    fill(*cache, 0, kCapacity);
    fillInBatch(*cache, kCapacity, kCapacity + 21);
    ++round;
    const auto all = evicted();
    ASSERT_EQ(all.size(), round * 21) << perHold;
    EXPECT_EQ(std::vector<std::string>(all.end() - 21, all.end()),
              keyRange(0, 21))
        << perHold;
    EXPECT_EQ(evictionOrder(*cache), keyRange(21, kCapacity + 21)) << perHold;
    EXPECT_TRUE(cache->shutdown().hasValue());
  }
}

TEST_F(BatchCallsTest, DoesTheSameWithoutPrefetching) {
  auto cache = makeRecording("batch-calls-no-prefetch-test");
  cache->setBatchPrefetch(false);
  fill(*cache, 0, kCapacity);
  fillInBatch(*cache, kCapacity, kCapacity + 21);
  EXPECT_EQ(evicted(), keyRange(0, 21));
  EXPECT_EQ(evictionOrder(*cache), keyRange(21, kCapacity + 21));
  EXPECT_EQ(read(*cache, kCapacity + 20), valueOf(kCapacity + 20));
  EXPECT_TRUE(cache->shutdown().hasValue());
}

TEST_F(BatchCallsTest, AllocateBatchAnswersForEachRequest) {
  const std::string first = keyOf(1);
  const std::string tooLarge = keyOf(2);
  const std::string last = keyOf(3);
  std::vector<AllocateRequest> requests{
      AllocateRequest{.key = first, .size = kValueSize},
      // No key.
      AllocateRequest{.key = Key{}, .size = kValueSize},
      // No allocation class of this cache holds it.
      AllocateRequest{.key = tooLarge, .size = 4 * kAllocSize},
      AllocateRequest{.key = last, .size = 10},
  };
  auto allocated =
      folly::coro::blockingWait(cache_->allocateBatch(std::move(requests)));
  ASSERT_EQ(allocated.size(), 4u);
  ASSERT_TRUE(allocated[0].hasValue()) << allocated[0].error();
  EXPECT_EQ(allocated[0]->key().str(), first);
  EXPECT_EQ(allocated[0]->capacity(), kValueSize);
  ASSERT_TRUE(allocated[1].hasError());
  EXPECT_EQ(allocated[1].error().code_, Error::Code::INVALID_ARGUMENTS);
  ASSERT_TRUE(allocated[2].hasError());
  EXPECT_EQ(allocated[2].error().code_, Error::Code::INVALID_ARGUMENTS);
  ASSERT_TRUE(allocated[3].hasValue()) << allocated[3].error();
  EXPECT_EQ(allocated[3]->key().str(), last);
  EXPECT_EQ(allocated[3]->capacity(), 10u);
}

TEST_F(BatchCallsTest, AnAllocationThatIsDroppedIsFreed) {
  {
    const auto keys = keyRange(0, 30);
    const auto dropped = allocateBatch(*cache_, keys);
    ASSERT_EQ(dropped.size(), 30u);
  }
  // All of the cache is still there to fill, without an eviction.
  fill(*cache_, 0, kCapacity);
  EXPECT_TRUE(evicted().empty());
  EXPECT_EQ(evictionOrder(*cache_), keyRange(0, kCapacity));
}

TEST_F(BatchCallsTest, InsertOrReplaceBatchHandsBackWhatItReplaced) {
  fill(*cache_, 0, kCapacity);
  // Items 10 and 20 again with other values, and a new one between them.
  // The room for the three comes from evicting items 0 to 2.
  const std::vector<size_t> ids{10, 2000, 20};
  const std::vector<size_t> values{1010, 3000, 1020};
  std::vector<std::string> keys;
  for (const auto id : ids) {
    keys.push_back(keyOf(id));
  }
  auto allocated = allocateBatch(*cache_, keys);
  auto handles = fillAllocations(allocated, values);
  auto inserted =
      folly::coro::blockingWait(cache_->insertOrReplaceBatch(handles));
  ASSERT_EQ(inserted.size(), 3u);
  for (const auto& result : inserted) {
    ASSERT_TRUE(result.hasValue()) << result.error();
  }
  ASSERT_TRUE(inserted[0]->has_value());
  EXPECT_EQ(valueIn(inserted[0]->value()), valueOf(10));
  EXPECT_FALSE(inserted[1]->has_value());
  ASSERT_TRUE(inserted[2]->has_value());
  EXPECT_EQ(valueIn(inserted[2]->value()), valueOf(20));

  // Each key once in the eviction order, the replaced items out of it.
  EXPECT_EQ(evicted(), keyRange(0, 3));
  EXPECT_EQ(evictionOrder(*cache_),
            keyRange(3, 10) + keyRange(11, 20) + keyRange(21, kCapacity) +
                keys);
  EXPECT_EQ(read(*cache_, 10), valueOf(1010));
  EXPECT_EQ(read(*cache_, 2000), valueOf(3000));
  EXPECT_EQ(read(*cache_, 20), valueOf(1020));
}

TEST_F(BatchCallsTest, InsertOrReplaceBatchAnswersForEachHandle) {
  const auto keys = keyRange(0, 3);
  auto allocated = allocateBatch(*cache_, keys);
  auto handles = fillAllocations(allocated, idRange(0, 3));
  // An empty handle in the middle of the batch.
  const AllocatedHandle taken(std::move(handles[1]));

  const auto inserted =
      folly::coro::blockingWait(cache_->insertOrReplaceBatch(handles));
  ASSERT_EQ(inserted.size(), 3u);
  EXPECT_TRUE(inserted[0].hasValue());
  ASSERT_TRUE(inserted[1].hasError());
  EXPECT_EQ(inserted[1].error().code_, Error::Code::INVALID_ARGUMENTS);
  EXPECT_TRUE(inserted[2].hasValue());
  EXPECT_EQ(read(*cache_, 0), valueOf(0));
  EXPECT_FALSE(read(*cache_, 1).has_value());
  EXPECT_EQ(read(*cache_, 2), valueOf(2));
}

TEST_F(BatchCallsTest, OfTwoItemsWithOneKeyInABatchTheLaterStays) {
  // Full, so that the eviction order can be read afterwards. The room for
  // the two comes from evicting items 1000 and 1001.
  fill(*cache_, 1000, 1000 + kCapacity);
  const std::vector<std::string> keys{keyOf(5), keyOf(5)};
  auto allocated = allocateBatch(*cache_, keys);
  auto handles = fillAllocations(allocated, {5, 1005});
  auto inserted =
      folly::coro::blockingWait(cache_->insertOrReplaceBatch(handles));
  ASSERT_EQ(inserted.size(), 2u);
  ASSERT_TRUE(inserted[0].hasValue() && inserted[1].hasValue());
  EXPECT_FALSE(inserted[0]->has_value());
  ASSERT_TRUE(inserted[1]->has_value());
  EXPECT_EQ(valueIn(inserted[1]->value()), valueOf(5));
  EXPECT_EQ(evictionOrder(*cache_),
            keyRange(1002, 1000 + kCapacity) +
                std::vector<std::string>{keyOf(5)});
  EXPECT_EQ(read(*cache_, 5), valueOf(1005));
}

TEST_F(BatchCallsTest, WorksOnASplitLru) {
  constexpr uint32_t kShards{4};
  auto cache = makeRecording("batch-calls-shards-test", kShards);
  fill(*cache, 0, kCapacity);
  fillInBatch(*cache, kCapacity, kCapacity + 40);
  // An eviction per allocation, from whichever shards; the new items are
  // linked into the shards they belong to.
  auto gone = evicted();
  ASSERT_EQ(gone.size(), 40u);
  std::sort(gone.begin(), gone.end());
  EXPECT_EQ(std::unique(gone.begin(), gone.end()), gone.end());
  auto left = evictionOrder(*cache);
  EXPECT_EQ(left.size(), kCapacity);
  for (size_t id = kCapacity; id < kCapacity + 40; ++id) {
    EXPECT_TRUE(contains(left, keyOf(id))) << keyOf(id);
    EXPECT_EQ(read(*cache, id), valueOf(id)) << keyOf(id);
  }
  for (const auto& key : gone) {
    EXPECT_FALSE(contains(left, key)) << key;
  }
  EXPECT_TRUE(cache->shutdown().hasValue());
}

TEST(BatchCallsClassesTest, ABatchSpansAllocationClasses) {
  constexpr uint32_t kSmallClass{4 * 1024};
  constexpr size_t kSmallItems{Slab::kSize / kSmallClass};
  auto cache = makeTwoClassCache("batch-calls-classes-test", kSmallClass);
  const uint32_t now = util::getCurrentTimeSec();
  // One large item first, which gives the large class the pool's second
  // slab. Then the small class full, so its share of the batch evicts.
  folly::coro::blockingWait(
      put(cache, "l" + keyOf(0), valueOf(0), now, kTtlSecs));
  for (size_t id = 0; id < kSmallItems; ++id) {
    folly::coro::blockingWait(
        put(cache, "s" + keyOf(id), std::string(3000, 's'), now, kTtlSecs));
  }

  // Small and large requests in turn.
  std::vector<std::string> keys;
  std::vector<AllocateRequest> requests;
  for (size_t i = 0; i < 12; ++i) {
    keys.push_back((i % 2 == 0 ? "S" : "L") + keyOf(i));
  }
  for (size_t i = 0; i < 12; ++i) {
    requests.push_back(
        AllocateRequest{.key = keys[i],
                        .size = i % 2 == 0 ? 3000 : kValueSize,
                        .creationTime = now,
                        .ttlSecs = kTtlSecs});
  }
  auto allocated =
      folly::coro::blockingWait(cache.allocateBatch(std::move(requests)));
  ASSERT_EQ(allocated.size(), 12u);
  std::vector<AllocatedHandle> handles;
  for (size_t i = 0; i < 12; ++i) {
    ASSERT_TRUE(allocated[i].hasValue()) << allocated[i].error();
    // Each answer is for the request in its place.
    EXPECT_EQ(allocated[i]->key().str(), keys[i]);
    EXPECT_EQ(allocated[i]->capacity(), i % 2 == 0 ? 3000u : kValueSize);
    std::memset(allocated[i]->mutableData(), 'a' + static_cast<char>(i),
                allocated[i]->capacity());
    handles.push_back(std::move(allocated[i]).value().release());
  }
  const auto inserted =
      folly::coro::blockingWait(cache.insertOrReplaceBatch(handles));
  ASSERT_EQ(inserted.size(), 12u);
  for (size_t i = 0; i < 12; ++i) {
    ASSERT_TRUE(inserted[i].hasValue()) << inserted[i].error();
    const auto value = folly::coro::blockingWait(readTask(cache, keys[i]));
    ASSERT_TRUE(value.has_value()) << keys[i];
    EXPECT_EQ(*value, std::string(i % 2 == 0 ? 3000 : kValueSize,
                                  'a' + static_cast<char>(i)))
        << keys[i];
  }
  // The six coldest small items made room for the six small requests.
  for (size_t id = 0; id < 7; ++id) {
    const auto old =
        folly::coro::blockingWait(readTask(cache, "s" + keyOf(id)));
    EXPECT_EQ(old.has_value(), id >= 6) << id;
  }
  EXPECT_TRUE(cache.shutdown().hasValue());
}

TEST(BatchCallsDefaultTest, AComponentWithoutBatchCallsGoesItemByItem) {
  test::FlashCacheFactory factory;
  auto flash = factory.create();
  ASSERT_NE(flash, nullptr);
  const auto keys = keyRange(0, 3);
  auto allocated = allocateBatch(*flash, keys, /* size */ 100);
  ASSERT_EQ(allocated.size(), 3u);
  std::vector<AllocatedHandle> handles;
  for (size_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(allocated[i].hasValue()) << allocated[i].error();
    std::memset(allocated[i]->mutableData(), 'a' + static_cast<char>(i), 100);
    handles.push_back(std::move(allocated[i]).value().release());
  }
  const auto inserted =
      folly::coro::blockingWait(flash->insertOrReplaceBatch(handles));
  ASSERT_EQ(inserted.size(), 3u);
  for (size_t i = 0; i < 3; ++i) {
    EXPECT_TRUE(inserted[i].hasValue());
    EXPECT_EQ(read(*flash, i), std::string(100, 'a' + static_cast<char>(i)));
  }
  EXPECT_TRUE(flash->shutdown().hasValue());
  factory.onShutdown(*flash);
}

TEST(EvictionCandidatesShardsTest, ClaimsFromEveryShardOfASplitLru) {
  constexpr uint32_t kShards{4};
  auto cache = makeCache("candidates-shards-test", kAllocSize, {}, kShards);
  fill(*cache, 0, kCapacity);
  {
    // Everything, a few items per lock hold: each shard is visited until it
    // is empty.
    auto all = candidates(*cache, 100 * kCapacity, /* freeTarget */ 1.0);
    auto keys = keysOf(all.items);
    std::sort(keys.begin(), keys.end());
    EXPECT_EQ(keys, keyRange(0, kCapacity));
    EXPECT_EQ(all.backlog, 0u);
    // Nothing is left to claim while these are held.
    EXPECT_TRUE(candidates(*cache, 100, /* freeTarget */ 1.0).empty());
  }
  // Back in their shards, and removable from them.
  {
    auto offered = candidates(*cache, 100);
    ASSERT_EQ(offered.size(), kOffered);
    for (auto& item : offered.items) {
      ASSERT_TRUE(
          folly::coro::blockingWait(cache->remove(std::move(item).release()))
              .hasValue());
    }
  }
  EXPECT_TRUE(candidates(*cache, 100).empty());
  EXPECT_EQ(evictionOrder(*cache).size(), kCapacity - kOffered);
  EXPECT_TRUE(cache->shutdown().hasValue());
}

TEST(EvictionCandidatesClassesTest, SharesARequestBetweenTheClassesInNeed) {
  // Two allocation classes with one slab each, both full: 1024 small items
  // (free target 21) and 256 large ones (free target 6).
  constexpr uint32_t kSmallClass{4 * 1024};
  constexpr size_t kSmallItems{Slab::kSize / kSmallClass};
  constexpr size_t kLargeItems{Slab::kSize / kAllocSize};
  auto cache = makeTwoClassCache("candidates-classes-test", kSmallClass);
  const uint32_t now = util::getCurrentTimeSec();
  for (size_t id = 0; id < kSmallItems; ++id) {
    folly::coro::blockingWait(
        put(cache, "s" + keyOf(id), std::string(3000, 's'), now, kTtlSecs));
  }
  for (size_t id = 0; id < kLargeItems; ++id) {
    folly::coro::blockingWait(
        put(cache, "l" + keyOf(id), valueOf(id), now, kTtlSecs));
  }

  const auto count = [](const std::vector<ReadDescriptor>& items, char prefix) {
    return std::count_if(items.begin(), items.end(), [prefix](const auto& item) {
      return item.key().front() == prefix;
    });
  };
  // Room for 10 of the 27: shared in proportion to the need, coldest first
  // within a class.
  {
    const auto offered = candidates(cache, 10);
    EXPECT_EQ(keysOf(offered.items),
              (std::vector<std::string>{
                  "s" + keyOf(0), "s" + keyOf(1), "s" + keyOf(2),
                  "s" + keyOf(3), "s" + keyOf(4), "s" + keyOf(5),
                  "s" + keyOf(6), "l" + keyOf(0), "l" + keyOf(1)}));
    EXPECT_EQ(offered.backlog, 27u - 9u);
  }
  // Room for everything: each class offers what takes it to its target.
  {
    const auto offered = candidates(cache, 100);
    EXPECT_EQ(count(offered.items, 's'), 21);
    EXPECT_EQ(count(offered.items, 'l'), 6);
    EXPECT_EQ(offered.backlog, 0u);
  }
  EXPECT_TRUE(cache.shutdown().hasValue());
}

TEST(EvictionCandidatesDefaultTest, AComponentThatCannotClaimOffersNone) {
  test::FlashCacheFactory factory;
  auto flash = factory.create();
  ASSERT_NE(flash, nullptr);
  auto offered = folly::coro::blockingWait(
      flash->evictionCandidates(EvictionCandidateRequest{}));
  ASSERT_TRUE(offered.hasError());
  EXPECT_EQ(offered.error().code_, Error::Code::UNIMPLEMENTED);
  // Nothing to give back, and giving nothing back is fine.
  flash->returnEvictionCandidates({});
  EXPECT_TRUE(flash->shutdown().hasValue());
  factory.onShutdown(*flash);
}

// ----------------------- BackgroundTransferWorker ------------------------ //

// Runs a hook before handing the batch to MemcpyConnector, so a test can act
// between the worker taking its tokens and the copies being published.
class HookedConnector final : public Connector {
 public:
  explicit HookedConnector(std::function<void()> beforeCopy)
      : beforeCopy_(std::move(beforeCopy)) {}

  folly::coro::Task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) override {
    co_return co_await memcpy_.transfer(std::move(source),
                                        std::move(destination));
  }

  folly::coro::Task<BatchResult> transferBatch(
      std::vector<ReadDescriptor> sources,
      std::vector<AllocatedDescriptor> destinations) override {
    ++batches_;
    size_t largest = largestBatch_.load();
    while (largest < sources.size() &&
           !largestBatch_.compare_exchange_weak(largest, sources.size())) {
    }
    if (beforeCopy_) {
      beforeCopy_();
    }
    co_return co_await memcpy_.transferBatch(std::move(sources),
                                             std::move(destinations));
  }

  // Atomic: a worker with several threads calls in from each of them.
  std::atomic<size_t> batches_{0};
  std::atomic<size_t> largestBatch_{0};

 private:
  std::function<void()> beforeCopy_;
  MemcpyConnector memcpy_;
};

class BackgroundTransferWorkerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    source_ = makeCache("worker-test-source", kAllocSize,
                        [this](const interface::CacheItem&) noexcept {
                          evictions_.fetch_add(1);
                        });
    destination_ = makeCache("worker-test-destination", kAllocSize,
                             [this](const interface::CacheItem&) noexcept {
                               destinationEvictions_.fetch_add(1);
                             });
  }

  void TearDown() override {
    EXPECT_TRUE(source_->shutdown().hasValue());
    EXPECT_TRUE(destination_->shutdown().hasValue());
  }

  static BackgroundTransferWorker::Config config(size_t batchSize = 32) {
    BackgroundTransferWorker::Config config;
    config.batchSize = batchSize;
    config.freeTarget = kFreeTarget;
    return config;
  }

  // Items [first, last) left the source and read back intact from the
  // destination.
  void expectMoved(size_t first, size_t last) {
    for (size_t id = first; id < last; ++id) {
      EXPECT_FALSE(read(*source_, id).has_value()) << keyOf(id);
      const auto moved = read(*destination_, id);
      ASSERT_TRUE(moved.has_value()) << keyOf(id);
      EXPECT_EQ(*moved, valueOf(id)) << keyOf(id);
    }
  }

  // Item `id` is where it was and nowhere else.
  void expectLeftInSource(size_t id) {
    const auto kept = read(*source_, id);
    ASSERT_TRUE(kept.has_value()) << keyOf(id);
    EXPECT_EQ(*kept, valueOf(id)) << keyOf(id);
    EXPECT_FALSE(read(*destination_, id).has_value()) << keyOf(id);
  }

  std::atomic<uint64_t> evictions_{0};
  std::atomic<uint64_t> destinationEvictions_{0};
  std::unique_ptr<RAMCacheComponent> source_;
  std::unique_ptr<RAMCacheComponent> destination_;
  MemcpyConnector memcpy_;
};

TEST_F(BackgroundTransferWorkerTest, RoundMovesTheColdItemsAsOneBatch) {
  fill(*source_, 0, kCapacity);
  HookedConnector connector({});
  BackgroundTransferWorker worker(*source_, *destination_, connector, nullptr,
                                  config());

  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered);
  // What is left in the source is all evictable, the coldest of it first.
  EXPECT_EQ(evictionOrder(*source_), keyRange(kOffered, kCapacity));
  expectMoved(0, kOffered);
  expectLeftInSource(kOffered);
  EXPECT_EQ(connector.batches_.load(), 1u);
  EXPECT_EQ(connector.largestBatch_.load(), kOffered);

  // The source is at its target now.
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 0u);
  const auto stats = worker.getStats();
  EXPECT_EQ(stats.rounds, 1u);
  EXPECT_EQ(stats.idleRounds, 1u);
  EXPECT_EQ(stats.candidates, kOffered);
  EXPECT_EQ(stats.moved, kOffered);
  EXPECT_EQ(stats.movedBytes, kOffered * kValueSize);
  EXPECT_EQ(stats.returned, 0u);
  EXPECT_EQ(evictions_.load(), 0u);
}

TEST_F(BackgroundTransferWorkerTest, MovedItemKeepsItsTimes) {
  const uint32_t created = util::getCurrentTimeSec() - 50;
  folly::coro::blockingWait(
      put(*source_, keyOf(0), valueOf(0), created, /* ttl */ 500));
  fill(*source_, 1, kCapacity);
  BackgroundTransferWorker worker(*source_, *destination_, memcpy_);
  ASSERT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered);

  auto found = folly::coro::blockingWait(destination_->find(keyOf(0)));
  ASSERT_TRUE(found.hasValue() && found->has_value());
  EXPECT_EQ(found->value().creationTime(), created);
  EXPECT_EQ(found->value().expiryTime(), created + 500);
}

TEST_F(BackgroundTransferWorkerTest, RoundsStopAtTheFreeTarget) {
  fill(*source_, 0, kCapacity);
  auto workerConfig = config(/* batchSize */ 16);
  workerConfig.freeTarget = 0.10;
  HookedConnector connector({});
  BackgroundTransferWorker worker(*source_, *destination_, connector, nullptr,
                                  workerConfig);
  size_t rounds = 0;
  while (folly::coro::blockingWait(worker.runRound()) != 0) {
    ASSERT_LT(++rounds, 100u);
  }
  // ceil(0.10 * 512)
  constexpr size_t kExpected = 52;
  EXPECT_EQ(worker.getStats().moved, kExpected);
  EXPECT_EQ(connector.largestBatch_.load(), 16u);
  expectMoved(0, kExpected);
  expectLeftInSource(kExpected);
}

TEST_F(BackgroundTransferWorkerTest, RemovesExpiredItemsWithoutCopyingThem) {
  // The three coldest items expired long ago.
  const uint32_t now = util::getCurrentTimeSec();
  for (size_t id = 0; id < 3; ++id) {
    folly::coro::blockingWait(
        put(*source_, keyOf(id), valueOf(id), now - 100, /* ttl */ 10));
  }
  fill(*source_, 3, kCapacity);
  BackgroundTransferWorker worker(*source_, *destination_, memcpy_);
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered);

  const auto stats = worker.getStats();
  EXPECT_EQ(stats.expired, 3u);
  EXPECT_EQ(stats.moved, kOffered - 3);
  for (size_t id = 0; id < 3; ++id) {
    EXPECT_FALSE(read(*destination_, id).has_value());
  }
  expectMoved(3, kOffered);
  // The removals count toward the free space: nothing more to do.
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 0u);
}

TEST_F(BackgroundTransferWorkerTest, LeavesAKeyWithARegisteredOperationAlone) {
  fill(*source_, 0, kCapacity);
  InFlightTransfers inFlight;
  auto other = inFlight.tryAcquireTransferToken(keyOf(3));
  ASSERT_TRUE(other.has_value());

  BackgroundTransferWorker worker(*source_, *destination_, memcpy_, &inFlight,
                                  config());
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered - 1);
  const auto stats = worker.getStats();
  EXPECT_EQ(stats.candidates, kOffered);
  EXPECT_EQ(stats.busy, 1u);
  EXPECT_EQ(stats.moved, kOffered - 1);
  EXPECT_EQ(stats.returned, 1u);
  expectLeftInSource(3);
  expectMoved(0, 3);
  expectMoved(4, kOffered);
  // The item the worker could not move can be evicted again.
  EXPECT_TRUE(contains(evictionOrder(*source_), keyOf(3)));

  // The worker released its own registrations when the round ended.
  EXPECT_TRUE(inFlight.tryAcquireTransferToken(keyOf(0)).has_value());
  EXPECT_FALSE(inFlight.tryAcquireTransferToken(keyOf(3)).has_value());
}

TEST_F(BackgroundTransferWorkerTest, DropsTheCopyOfACancelledTransfer) {
  fill(*source_, 0, kCapacity);
  InFlightTransfers inFlight;
  // What a mutation of the key does while the worker copies.
  HookedConnector connector([&inFlight] { inFlight.cancel(keyOf(2)); });
  BackgroundTransferWorker worker(*source_, *destination_, connector,
                                  &inFlight, config());
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered - 1);
  const auto stats = worker.getStats();
  EXPECT_EQ(stats.cancelled, 1u);
  EXPECT_EQ(stats.moved, kOffered - 1);
  EXPECT_EQ(stats.returned, 1u);
  expectLeftInSource(2);
  expectMoved(0, 2);
  expectMoved(3, kOffered);
  EXPECT_TRUE(contains(evictionOrder(*source_), keyOf(2)));
}

// Fails every copy.
class FailingConnector final : public Connector {
 public:
  folly::coro::Task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor /* source */,
      AllocatedDescriptor /* destination */) override {
    co_return makeError(Error::Code::WRITE_BACK_FAILED, "no copy today");
  }
};

TEST_F(BackgroundTransferWorkerTest, ReturnsWhatTheConnectorCouldNotCopy) {
  fill(*source_, 0, kCapacity);
  FailingConnector connector;
  BackgroundTransferWorker worker(*source_, *destination_, connector);
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 0u);
  const auto stats = worker.getStats();
  EXPECT_EQ(stats.transferFailed, kOffered);
  EXPECT_EQ(stats.returned, kOffered);
  for (size_t id = 0; id < kOffered; ++id) {
    expectLeftInSource(id);
  }
  // All of the source is still evictable: nothing was left claimed.
  EXPECT_EQ(evictionOrder(*source_).size(), kCapacity);
}

TEST_F(BackgroundTransferWorkerTest, LeavesItemsTheDestinationCannotTake) {
  fill(*source_, 0, kCapacity);
  // No allocation class of this cache fits a value.
  auto tooSmall = makeCache("worker-test-too-small", /* allocSize */ 1024);
  BackgroundTransferWorker worker(*source_, *tooSmall, memcpy_);
  // Nothing taken out: the thread would sleep before trying again.
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 0u);
  const auto stats = worker.getStats();
  EXPECT_EQ(stats.candidates, kOffered);
  EXPECT_EQ(stats.allocateFailed, kOffered);
  EXPECT_EQ(stats.moved, 0u);
  EXPECT_EQ(stats.returned, kOffered);
  for (size_t id = 0; id < kOffered; ++id) {
    EXPECT_TRUE(read(*source_, id).has_value()) << keyOf(id);
  }
  EXPECT_EQ(evictionOrder(*source_).size(), kCapacity);
  EXPECT_TRUE(tooSmall->shutdown().hasValue());
}

TEST_F(BackgroundTransferWorkerTest, MovesIntoAFullDestination) {
  fill(*source_, 0, kCapacity);
  fill(*destination_, 1000, 1000 + kCapacity);
  BackgroundTransferWorker worker(*source_, *destination_, memcpy_);
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered);
  expectMoved(0, kOffered);
  // The destination made the room by evicting its own coldest items, one
  // for each item that came in.
  EXPECT_EQ(destinationEvictions_.load(), kOffered);
  EXPECT_FALSE(read(*destination_, 1000 + kOffered - 1).has_value());
  EXPECT_TRUE(read(*destination_, 1000 + kOffered).has_value());
  EXPECT_EQ(worker.getStats().allocateFailed, 0u);
}

// A destination seen through a wrapper: every call goes on to the wrapped
// component, except the two batch calls, which do what the mode says.
class WrappedDestination final : public CacheComponent {
 public:
  enum class Mode {
    // CacheComponent's defaults: one allocate() or insertOrReplace() per item
    kItemByItem,
    // one answer fewer than requests
    kShortAllocations,
    // no answers, and nothing inserted
    kShortInserts,
  };

  WrappedDestination(CacheComponent& inner, Mode mode)
      : CacheComponent(EvictionCallback{}), inner_(inner), mode_(mode) {}

  const std::string& getName() const noexcept override {
    return inner_.getName();
  }
  folly::coro::Task<Result<AllocatedDescriptor>> allocate(
      Key key, uint32_t size, uint32_t creationTime, uint32_t ttlSecs) override {
    ++allocations_;
    return inner_.allocate(key, size, creationTime, ttlSecs);
  }
  folly::coro::Task<std::vector<Result<AllocatedDescriptor>>> allocateBatch(
      std::vector<AllocateRequest> requests) override {
    ++allocateBatches_;
    if (mode_ == Mode::kShortAllocations) {
      requests.pop_back();
    }
    co_return co_await CacheComponent::allocateBatch(std::move(requests));
  }
  folly::coro::Task<UnitResult> insert(AllocatedHandle&& handle) override {
    return inner_.insert(std::move(handle));
  }
  folly::coro::Task<Result<std::optional<AllocatedHandle>>> insertOrReplace(
      AllocatedHandle&& handle) override {
    ++inserts_;
    return inner_.insertOrReplace(std::move(handle));
  }
  folly::coro::Task<std::vector<Result<std::optional<AllocatedHandle>>>>
  insertOrReplaceBatch(std::vector<AllocatedHandle>& handles) override {
    ++insertBatches_;
    if (mode_ == Mode::kShortInserts) {
      co_return std::vector<Result<std::optional<AllocatedHandle>>>{};
    }
    co_return co_await CacheComponent::insertOrReplaceBatch(handles);
  }
  folly::coro::Task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override {
    return inner_.find(key);
  }
  folly::coro::Task<Result<std::optional<WriteDescriptor>>> findToWrite(
      Key key) override {
    return inner_.findToWrite(key);
  }
  folly::coro::AsyncGenerator<ReadDescriptor> iterator() override {
    return inner_.iterator();
  }
  folly::coro::Task<Result<bool>> remove(Key key) override {
    return inner_.remove(key);
  }
  folly::coro::Task<UnitResult> remove(ReadHandle&& handle) override {
    return inner_.remove(std::move(handle));
  }
  UnitResult shutdown() override { return inner_.shutdown(); }
  CacheComponentStats getStats() const noexcept override {
    return inner_.getStats();
  }

  size_t allocateBatches_{0};
  size_t allocations_{0};
  size_t insertBatches_{0};
  size_t inserts_{0};

 private:
  // Handles belong to the wrapped component, which they call directly.
  UnitResult writeBack(interface::CacheItem& /* item */) override {
    return makeError(Error::Code::UNIMPLEMENTED, "not the item's component");
  }
  void release(interface::CacheItem& /* item */, bool /* inserted */) override {
    XLOG(DFATAL) << "no handle refers to the wrapper";
  }

  CacheComponent& inner_;
  const Mode mode_;
};

TEST_F(BackgroundTransferWorkerTest, MovesIntoADestinationWithoutBatchCalls) {
  fill(*source_, 0, kCapacity);
  WrappedDestination wrapped(*destination_,
                             WrappedDestination::Mode::kItemByItem);
  BackgroundTransferWorker worker(*source_, wrapped, memcpy_);
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered);
  expectMoved(0, kOffered);
  // One call of each kind for the round, which the defaults turned into one
  // per item.
  EXPECT_EQ(wrapped.allocateBatches_, 1u);
  EXPECT_EQ(wrapped.allocations_, kOffered);
  EXPECT_EQ(wrapped.insertBatches_, 1u);
  EXPECT_EQ(wrapped.inserts_, kOffered);
}

TEST_F(BackgroundTransferWorkerTest, MovesNothingWhenAllocateBatchAnswersShort) {
  fill(*source_, 0, kCapacity);
  WrappedDestination wrapped(*destination_,
                             WrappedDestination::Mode::kShortAllocations);
  BackgroundTransferWorker worker(*source_, wrapped, memcpy_);
  // No answer can be matched to its request, so nothing is copied.
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 0u);
  const auto stats = worker.getStats();
  EXPECT_EQ(stats.allocateFailed, kOffered);
  EXPECT_EQ(stats.moved, 0u);
  EXPECT_EQ(stats.returned, kOffered);
  EXPECT_EQ(wrapped.insertBatches_, 0u);
  for (size_t id = 0; id < kOffered; ++id) {
    expectLeftInSource(id);
  }
  EXPECT_EQ(evictionOrder(*source_).size(), kCapacity);
}

TEST_F(BackgroundTransferWorkerTest, MovesNothingWhenInsertBatchAnswersShort) {
  fill(*source_, 0, kCapacity);
  WrappedDestination wrapped(*destination_,
                             WrappedDestination::Mode::kShortInserts);
  BackgroundTransferWorker worker(*source_, wrapped, memcpy_);
  // The copies were made, but nothing says which of them were inserted: the
  // source keeps every item.
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 0u);
  const auto stats = worker.getStats();
  EXPECT_EQ(stats.insertFailed, kOffered);
  EXPECT_EQ(stats.moved, 0u);
  EXPECT_EQ(stats.returned, kOffered);
  for (size_t id = 0; id < kOffered; ++id) {
    expectLeftInSource(id);
  }
  EXPECT_EQ(evictionOrder(*source_).size(), kCapacity);
}

TEST_F(BackgroundTransferWorkerTest, MovesABatchThroughTheDsaConnector) {
  fill(*source_, 0, kCapacity);
  DsaConnector connector;
  BackgroundTransferWorker worker(*source_, *destination_, connector);
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), kOffered);
  expectMoved(0, kOffered);
  const auto stats = connector.getStats();
  EXPECT_EQ(stats.deviceCopies + stats.cpuCopies, kOffered);
}

TEST_F(BackgroundTransferWorkerTest, ThreadKeepsUpWithInserts) {
  fill(*source_, 0, kCapacity);
  BackgroundTransferWorker worker(*source_, *destination_, memcpy_);
  worker.start();
  worker.start(); // no effect
  ASSERT_TRUE(waitFor([&] { return worker.getStats().moved >= kOffered; }));

  // Each insert uses one free allocation and the worker frees one in return,
  // so none of these inserts has to evict.
  constexpr size_t kInserts = 60;
  const uint32_t now = util::getCurrentTimeSec();
  for (size_t i = 0; i < kInserts; ++i) {
    const size_t id = kCapacity + i;
    folly::coro::blockingWait(
        put(*source_, keyOf(id), valueOf(id), now, kTtlSecs));
    ASSERT_TRUE(
        waitFor([&] { return worker.getStats().moved >= kOffered + i + 1; }));
  }
  worker.stop();
  worker.stop(); // no effect

  EXPECT_EQ(evictions_.load(), 0u);
  EXPECT_EQ(worker.getStats().moved, kOffered + kInserts);
  expectMoved(0, kOffered + kInserts);
  for (size_t id = kOffered + kInserts; id < kCapacity + kInserts; ++id) {
    ASSERT_TRUE(read(*source_, id).has_value()) << keyOf(id);
  }
}

TEST_F(BackgroundTransferWorkerTest, ThreadRunsTwoRoundsAtATime) {
  fill(*source_, 0, kCapacity);
  DsaConnector connector(DsaConnector::Config{.yieldWhilePending = true});
  auto workerConfig = config(/* batchSize */ 4);
  workerConfig.concurrentRounds = 2;
  BackgroundTransferWorker worker(*source_, *destination_, connector, nullptr,
                                  workerConfig);
  worker.start();
  ASSERT_TRUE(waitFor([&] { return worker.getStats().moved >= kOffered; }));
  worker.stop();

  // Each round tells the source what the other one holds, so together they
  // take exactly what reaches the target.
  const auto moved = worker.getStats().moved;
  EXPECT_EQ(moved, kOffered);
  expectMoved(0, moved);
  expectLeftInSource(moved);
}

TEST_F(BackgroundTransferWorkerTest, ThreadsJoinForABacklogAndParkAfterIt) {
  fill(*source_, 0, kCapacity);
  // A quarter of the source has to go, four items a round, each round slow
  // enough that the backlog lasts. (All of it fits the destination's first
  // slab: threads that allocate while a pool's last slab is being assigned
  // to the class can make the allocator evict.)
  constexpr size_t kToMove = kCapacity / 4;
  HookedConnector connector(
      [] { std::this_thread::sleep_for(std::chrono::microseconds(300)); });
  auto workerConfig = config(/* batchSize */ 4);
  workerConfig.freeTarget = 0.25;
  workerConfig.threads = 1;
  workerConfig.maxThreads = 3;
  workerConfig.scaleUpAfter = std::chrono::microseconds(500);
  workerConfig.scaleDownWindow = std::chrono::milliseconds(5);
  BackgroundTransferWorker worker(*source_, *destination_, connector, nullptr,
                                  workerConfig);
  EXPECT_EQ(worker.getStats().activeThreads, 0u);
  worker.start();
  ASSERT_TRUE(waitFor([&] { return worker.getStats().moved >= kToMove; }));
  // With the backlog gone the threads that joined park again.
  ASSERT_TRUE(waitFor([&] {
    const auto stats = worker.getStats();
    return stats.activeThreads == 1 && stats.threadParks == stats.threadStarts;
  }));
  const auto stats = worker.getStats();
  worker.stop();

  EXPECT_EQ(stats.threadStarts, 2u);
  EXPECT_GT(stats.backloggedRounds, 0u);
  EXPECT_GT(stats.activeThreadNs, 0u);
  EXPECT_EQ(worker.getStats().activeThreads, 0u);
  // A thread can ask for candidates before another has counted its own as
  // held, so together they may take a batch per extra thread too many.
  EXPECT_GE(stats.moved, kToMove);
  EXPECT_LE(stats.moved, kToMove + 2 * 4);
  EXPECT_EQ(stats.returned, 0u);
  EXPECT_EQ(destinationEvictions_.load(), 0u);
  expectMoved(0, stats.moved);
  expectLeftInSource(stats.moved);
  EXPECT_EQ(evictionOrder(*source_).size(), kCapacity - stats.moved);
}

TEST_F(BackgroundTransferWorkerTest, AFixedNumberOfThreadsStaysFixed) {
  fill(*source_, 0, kCapacity);
  HookedConnector connector(
      [] { std::this_thread::sleep_for(std::chrono::microseconds(100)); });
  auto workerConfig = config(/* batchSize */ 4);
  workerConfig.freeTarget = 0.25;
  workerConfig.threads = 2;
  workerConfig.scaleUpAfter = std::chrono::microseconds(200);
  workerConfig.scaleDownWindow = std::chrono::milliseconds(1);
  BackgroundTransferWorker worker(*source_, *destination_, connector, nullptr,
                                  workerConfig);
  worker.start();
  EXPECT_EQ(worker.getStats().activeThreads, 2u);
  ASSERT_TRUE(
      waitFor([&] { return worker.getStats().moved >= kCapacity / 4; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  const auto stats = worker.getStats();
  worker.stop();

  EXPECT_EQ(stats.activeThreads, 2u);
  EXPECT_EQ(stats.threadStarts, 0u);
  EXPECT_EQ(stats.threadParks, 0u);
  // The backlog lasted and there was nobody to call in.
  EXPECT_GT(stats.saturatedRounds, 0u);
  EXPECT_LT(stats.saturatedRounds, stats.backloggedRounds);
  expectMoved(0, stats.moved);
}

TEST_F(BackgroundTransferWorkerTest, MinimumBatchHoldsRoundsBack) {
  fill(*source_, 0, kCapacity);
  auto workerConfig = config(/* batchSize */ 8);
  workerConfig.minBatchSize = 8;
  HookedConnector connector({});
  BackgroundTransferWorker worker(*source_, *destination_, connector, nullptr,
                                  workerConfig);
  // 11 to go: one round of 8, and the 3 left are not worth a round yet.
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 8u);
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 0u);
  fill(*source_, kCapacity, kCapacity + 5);
  EXPECT_EQ(folly::coro::blockingWait(worker.runRound()), 8u);
  EXPECT_EQ(connector.batches_.load(), 2u);
  EXPECT_EQ(worker.getStats().moved, 16u);
  expectMoved(0, 16);
}

TEST_F(BackgroundTransferWorkerTest, RestartsAfterAStop) {
  fill(*source_, 0, kCapacity);
  BackgroundTransferWorker worker(*source_, *destination_, memcpy_);
  worker.start();
  ASSERT_TRUE(waitFor([&] { return worker.getStats().moved >= kOffered; }));
  worker.stop();

  fill(*source_, kCapacity, kCapacity + 1);
  worker.start();
  ASSERT_TRUE(waitFor([&] { return worker.getStats().moved >= kOffered + 1; }));
  worker.stop();
  expectMoved(0, kOffered + 1);
}

TEST(BackgroundTransferWorkerConfigTest, RejectsAConfigItCannotRun) {
  auto source = makeCache("worker-config-source");
  auto destination = makeCache("worker-config-destination");
  MemcpyConnector connector;
  const auto make = [&](BackgroundTransferWorker::Config config) {
    BackgroundTransferWorker worker(*source, *destination, connector, nullptr,
                                    std::move(config));
  };
  BackgroundTransferWorker::Config config;
  EXPECT_NO_THROW(make(config));
  config.batchSize = 0;
  EXPECT_THROW(make(config), std::invalid_argument);
  config = {};
  config.minBatchSize = 0;
  EXPECT_THROW(make(config), std::invalid_argument);
  config.minBatchSize = config.batchSize + 1;
  EXPECT_THROW(make(config), std::invalid_argument);
  config = {};
  config.concurrentRounds = 0;
  EXPECT_THROW(make(config), std::invalid_argument);
  config = {};
  config.freeTarget = 0;
  EXPECT_THROW(make(config), std::invalid_argument);
  config.freeTarget = 1.5;
  EXPECT_THROW(make(config), std::invalid_argument);
  config = {};
  config.threads = 0;
  EXPECT_THROW(make(config), std::invalid_argument);
  config = {};
  config.parkBelow = 0;
  EXPECT_THROW(make(config), std::invalid_argument);
  config.parkBelow = 1.5;
  EXPECT_THROW(make(config), std::invalid_argument);
  // Fewer than `threads` means a fixed number, not an error.
  config = {};
  config.threads = 3;
  config.maxThreads = 1;
  EXPECT_NO_THROW(make(config));
  EXPECT_TRUE(source->shutdown().hasValue());
  EXPECT_TRUE(destination->shutdown().hasValue());
}

} // namespace
