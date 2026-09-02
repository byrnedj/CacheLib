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

#pragma once

#include <folly/synchronization/Baton.h>
#include <folly/synchronization/Latch.h>

#include <atomic>
#include <cstring>
#include <thread>

#include "cachelib/allocator/CacheAllocatorConfig.h"
#include "cachelib/allocator/MemoryTierCacheConfig.h"
#include "cachelib/allocator/tests/TestBase.h"
#include "cachelib/shm/HugePageTestUtils.h"

namespace facebook {
namespace cachelib {
namespace tests {

template <typename AllocatorT>
class AllocatorMemoryTiersTest : public AllocatorTest<AllocatorT> {
 private:
  template <typename MvCallback>
  void testMultiTiersAsyncOpDuringMove(std::unique_ptr<AllocatorT>& alloc,
                                       PoolId& pool,
                                       bool& quit,
                                       MvCallback&& moveCb) {
    typename AllocatorT::Config config;
    config.setCacheSize(4 * Slab::kSize);
    config.enableCachePersistence("/tmp");
    config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))});

    config.enableMovingOnSlabRelease(moveCb, {} /* ChainedItemsMoveSync */);

    alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    ASSERT_NE(alloc, nullptr);
    pool = alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);

    int i = 0;
    while (!quit) {
      auto handle = alloc->allocate(pool, std::to_string(++i),
                                    std::string("value").size());
      ASSERT_NE(handle, nullptr);
      ASSERT_NO_THROW(alloc->insertOrReplace(handle));
    }
  }

 public:
  void testMultiTiersInvalid() {
    typename AllocatorT::Config config;
    config.setCacheSize(100 * Slab::kSize);
    ASSERT_NO_THROW(config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))}));
  }

  void testMultiTiersValid() {
    typename AllocatorT::Config config;
    config.setCacheSize(100 * Slab::kSize);
    config.enableCachePersistence("/tmp");
    ASSERT_NO_THROW(config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))}));

    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    ASSERT_NE(alloc, nullptr);

    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    auto handle = alloc->allocate(pool, "key", std::string("value").size());
    ASSERT_NE(handle, nullptr);
    ASSERT_NO_THROW(alloc->insertOrReplace(handle));
  }

  void testMultiTiersValidStats() {
    typename AllocatorT::Config config;
    size_t nSlabs = 20;
    config.setCacheSize(nSlabs * Slab::kSize);
    config.enableCachePersistence("/tmp");
    auto moveCb = [&](typename AllocatorT::Item& oldItem,
                      typename AllocatorT::Item& newItem,
                      typename AllocatorT::Item* /* parentPtr */) {
      std::memcpy(newItem.getMemory(), oldItem.getMemory(), oldItem.getSize());
    };

    config.enableMovingOnSlabRelease(moveCb, {});
    ASSERT_NO_THROW(config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(2).setMemBind(
             std::string("0"))}));

    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    ASSERT_NE(alloc, nullptr);
    size_t keyLen = 8;
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    std::vector<uint32_t> valsize = {1000};
    std::vector<uint32_t> itemCount;
    std::vector<uint32_t> evictCount;
    for (uint32_t tid = 0; tid < 2; tid++) {
      this->fillUpPoolUntilEvictions(*alloc, tid, pool, valsize, keyLen);
      auto stats = alloc->getPoolStats(tid, pool);
      const auto& classIds = stats.mpStats.classIds;
      uint32_t prev = 0;
      ClassId cid = 0;
      for (const ClassId c : classIds) {
        uint32_t currSize = stats.cacheStats[c].allocSize;
        if (prev <= valsize[0] && valsize[0] <= currSize) {
          cid = c;
          break;
        }
        prev = currSize;
      }

      std::cout << "Tid: " << tid << " cid: " << static_cast<uint32_t>(cid)
                << " items: " << stats.cacheStats[cid].numItems()
                << " evicts: " << stats.cacheStats[cid].numEvictions()
                << std::endl;
      ASSERT_GE(stats.cacheStats[cid].numItems(), 1);
      ASSERT_EQ(stats.cacheStats[cid].numEvictions(), 1);
      itemCount.push_back(stats.cacheStats[cid].numItems());
      evictCount.push_back(stats.cacheStats[cid].numEvictions());
      // first tier should have some writebacks to second tier
      // second tier should not have any writebacks since it
      // is last memory tier
      if (tid == 0) {
        ASSERT_EQ(stats.cacheStats[cid].numWritebacks, 1);
      } else {
        ASSERT_EQ(0, stats.cacheStats[cid].numWritebacks);
      }
    }
    for (uint32_t tid = 1; tid < 2; tid++) {
      ASSERT_NE(itemCount[tid], itemCount[tid - 1]);
      ASSERT_EQ(evictCount[tid], evictCount[tid - 1]);
    }
  }

  void testMultiTiersValidMixed() {
    typename AllocatorT::Config config;
    config.setCacheSize(100 * Slab::kSize);
    config.enableCachePersistence("/tmp");
    ASSERT_NO_THROW(config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))}));

    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    ASSERT_NE(alloc, nullptr);

    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    auto handle = alloc->allocate(pool, "key", std::string("value").size());
    ASSERT_NE(handle, nullptr);
    ASSERT_NO_THROW(alloc->insertOrReplace(handle));
  }

  void testMultiTiersRemoveDuringEviction() {
    std::unique_ptr<AllocatorT> alloc;
    PoolId pool;
    std::unique_ptr<std::thread> t;
    folly::Latch latch(1);
    bool quit = false;

    auto moveCb = [&](typename AllocatorT::Item& oldItem,
                      typename AllocatorT::Item& newItem,
                      typename AllocatorT::Item* /* parentPtr */) {
      auto key = oldItem.getKey();
      t = std::make_unique<std::thread>([&]() {
        // remove() function is blocked by wait context
        // till item is moved to next tier. So that, we should
        // notify latch before calling remove()
        latch.count_down();
        alloc->remove(key);
      });
      // wait till async thread is running
      latch.wait();
      memcpy(newItem.getMemory(), oldItem.getMemory(), oldItem.getSize());
      quit = true;
    };

    testMultiTiersAsyncOpDuringMove(alloc, pool, quit, moveCb);

    t->join();
  }

  void testMultiTiersReplaceDuringEviction() {
    std::unique_ptr<AllocatorT> alloc;
    PoolId pool;
    std::unique_ptr<std::thread> t;
    folly::Latch latch(1);
    bool quit = false;

    auto moveCb = [&](typename AllocatorT::Item& oldItem,
                      typename AllocatorT::Item& newItem,
                      typename AllocatorT::Item* /* parentPtr */) {
      auto key = oldItem.getKey();
      if (!quit) {
        // we need to replace only once because subsequent allocate calls
        // will cause evictions recursevly
        quit = true;
        t = std::make_unique<std::thread>([&]() {
          auto handle =
              alloc->allocate(pool, key, std::string("new value").size());
          // insertOrReplace() function is blocked by wait context
          // till item is moved to next tier. So that, we should
          // notify latch before calling insertOrReplace()
          latch.count_down();
          ASSERT_NO_THROW(alloc->insertOrReplace(handle));
        });
        // wait till async thread is running
        latch.wait();
      }
      memcpy(newItem.getMemory(), oldItem.getMemory(), oldItem.getSize());
    };

    testMultiTiersAsyncOpDuringMove(alloc, pool, quit, moveCb);

    t->join();
  }

  // Exercises a reader and a replacement racing with the eviction of an item
  // from tier 0 to tier 1. The evicting thread is paused inside the move
  // callback (item marked moving, tier 1 copy allocated, replacement in the
  // access container not yet attempted). While it is paused:
  //   1. a reader calls find() on the key and parks on the moving item's wait
  //      context,
  //   2. another thread insertOrReplace()s a new item for the same key. The
  //      hash table swaps the buckets immediately (the old item stops being
  //      accessible) and the caller then blocks on the old item's wait context
  //      as well.
  // Once the evictor resumes, replaceIfAccessible() must fail, the old item
  // is evicted (not moved), and all waiters are woken up with an empty
  // handle. The key must resolve to the replacement afterwards.
  void testMultiTiersReplaceDuringEvictionWithReader() {
    const std::string key = "victim";
    const uint32_t valSize = 100;

    folly::Baton<> moveStarted;
    folly::Baton<> resumeMove;
    std::atomic<bool> synced{false};

    typename AllocatorT::Config config;
    config.setCacheSize(4 * Slab::kSize);
    config.enableCachePersistence("/tmp");
    auto moveCb = [&](typename AllocatorT::Item& oldItem,
                      typename AllocatorT::Item& newItem,
                      typename AllocatorT::Item* /* parentPtr */) {
      if (oldItem.getKey() == key && !synced.exchange(true)) {
        // the evicting thread pauses here, with oldItem marked moving
        moveStarted.post();
        resumeMove.wait();
      }
      std::memcpy(newItem.getMemory(), oldItem.getMemory(), oldItem.getSize());
    };
    config.enableMovingOnSlabRelease(moveCb, {});
    // Disable slab rebalancing
    config.enablePoolRebalancing(nullptr, std::chrono::seconds{0});
    config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))});

    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    ASSERT_NE(alloc, nullptr);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);

    // the victim is the first (i.e. the coldest) item in tier 0
    typename AllocatorT::Item* victim = nullptr;
    {
      auto handle = alloc->allocate(pool, key, valSize);
      ASSERT_NE(handle, nullptr);
      std::memset(handle->getMemory(), 'v', valSize);
      ASSERT_NO_THROW(alloc->insertOrReplace(handle));
      victim = handle.get();
    }
    // the replacement for the same key, allocated up front so that inserting
    // it later does not trigger another eviction
    auto replacement = alloc->allocate(pool, key, valSize);
    ASSERT_NE(replacement, nullptr);
    std::memset(replacement->getMemory(), 'r', valSize);
    auto* replacementPtr = replacement.get();

    // fill tier 0 until the victim gets evicted to tier 1
    std::atomic<bool> quit{false};
    std::thread filler([&]() {
      for (int i = 0; !quit; i++) {
        auto handle =
            alloc->allocate(pool, "filler" + std::to_string(i), valSize);
        EXPECT_NE(handle, nullptr);
        if (handle) {
          EXPECT_NO_THROW(alloc->insertOrReplace(handle));
        }
      }
    });

    moveStarted.wait();
    ASSERT_TRUE(victim->isMoving());
    ASSERT_TRUE(victim->isAccessible());

    // reader: find() registers a wait context on the moving item and blocks
    // until the move is resolved. numHandleWaitBlocks is bumped right before
    // the reader goes to sleep, so use it to know that the reader is parked.
    const auto waitBlocksBefore =
        alloc->getGlobalCacheStats().numHandleWaitBlocks;
    std::thread reader([&]() {
      auto readerHandle = alloc->find(key);
      EXPECT_EQ(readerHandle, nullptr);
    });
    while (alloc->getGlobalCacheStats().numHandleWaitBlocks ==
           waitBlocksBefore) {
      std::this_thread::yield();
    }
    ASSERT_TRUE(victim->isMoving());

    // replacer: swaps the hash table bucket right away and then blocks on
    // the old (moving) item's wait context
    std::thread replacer([&]() {
      EXPECT_NO_THROW(alloc->insertOrReplace(replacement));
    });
    while (victim->isAccessible()) {
      std::this_thread::yield();
    }
    ASSERT_TRUE(victim->isMoving());
    ASSERT_TRUE(replacementPtr->isAccessible());

    // let the evictor go: replaceIfAccessible() must fail and the victim must
    // be evicted rather than moved to tier 1
    resumeMove.post();
    reader.join();
    replacer.join();
    quit = true;
    filler.join();
    // victim may have been recycled by now, don't touch it anymore

    auto handle = alloc->find(key);
    ASSERT_NE(handle, nullptr);
    ASSERT_EQ(handle.get(), replacementPtr);
    ASSERT_EQ(std::memcmp(handle->getMemory(), std::string(valSize, 'r').data(),
                          valSize),
              0);
    ASSERT_TRUE(synced);
  }

  // A reader that parks on an item while it is being moved from tier 0 to
  // tier 1 must be woken up with a handle to the tier 1 copy, with the data
  // intact, once the move succeeds.
  void testMultiTiersReaderDuringSuccessfulEviction() {
    const std::string key = "victim";
    const uint32_t valSize = 100;

    folly::Baton<> moveStarted;
    folly::Baton<> resumeMove;
    std::atomic<bool> synced{false};

    typename AllocatorT::Config config;
    config.setCacheSize(4 * Slab::kSize);
    config.enableCachePersistence("/tmp");
    auto moveCb = [&](typename AllocatorT::Item& oldItem,
                      typename AllocatorT::Item& newItem,
                      typename AllocatorT::Item* /* parentPtr */) {
      if (oldItem.getKey() == key && !synced.exchange(true)) {
        moveStarted.post();
        resumeMove.wait();
      }
      std::memcpy(newItem.getMemory(), oldItem.getMemory(), oldItem.getSize());
    };
    config.enableMovingOnSlabRelease(moveCb, {});
    config.enablePoolRebalancing(nullptr, std::chrono::seconds{0});
    config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))});

    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    ASSERT_NE(alloc, nullptr);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);

    typename AllocatorT::Item* victim = nullptr;
    {
      auto handle = alloc->allocate(pool, key, valSize);
      ASSERT_NE(handle, nullptr);
      std::memset(handle->getMemory(), 'v', valSize);
      ASSERT_NO_THROW(alloc->insertOrReplace(handle));
      victim = handle.get();
    }

    std::atomic<bool> quit{false};
    std::thread filler([&]() {
      for (int i = 0; !quit; i++) {
        auto handle =
            alloc->allocate(pool, "filler" + std::to_string(i), valSize);
        EXPECT_NE(handle, nullptr);
        if (handle) {
          EXPECT_NO_THROW(alloc->insertOrReplace(handle));
        }
      }
    });

    moveStarted.wait();
    ASSERT_TRUE(victim->isMoving());

    const auto waitBlocksBefore =
        alloc->getGlobalCacheStats().numHandleWaitBlocks;
    const typename AllocatorT::Item* movedTo = nullptr;
    std::thread reader([&]() {
      auto readerHandle = alloc->find(key);
      ASSERT_NE(readerHandle, nullptr);
      // the reader gets the tier 1 copy, not the item that was moved out
      EXPECT_NE(readerHandle.get(), victim);
      EXPECT_EQ(std::memcmp(readerHandle->getMemory(),
                            std::string(valSize, 'v').data(), valSize),
                0);
      movedTo = readerHandle.get();
    });
    while (alloc->getGlobalCacheStats().numHandleWaitBlocks ==
           waitBlocksBefore) {
      std::this_thread::yield();
    }
    ASSERT_TRUE(victim->isMoving());

    resumeMove.post();
    reader.join();
    quit = true;
    filler.join();

    ASSERT_NE(movedTo, nullptr);
    auto handle = alloc->find(key);
    ASSERT_NE(handle, nullptr);
    ASSERT_EQ(handle.get(), movedTo);
    ASSERT_TRUE(synced);
  }

 private:
  using Item = typename AllocatorT::Item;

  // two equally sized tiers, both bound to numa node 0, no slab rebalancing
  typename AllocatorT::Config makeTieredConfig(
      size_t cacheSize = 4 * Slab::kSize, const std::string& dir = "/tmp") {
    typename AllocatorT::Config config;
    config.setCacheSize(cacheSize);
    config.enableCachePersistence(dir);
    config.enablePoolRebalancing(nullptr, std::chrono::seconds{0});
    config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))});
    return config;
  }

  // inserts filler items until pred() holds. Fails the test if it does not
  // hold after a large number of insertions.
  template <typename Pred>
  void fillUntil(AllocatorT& alloc,
                 PoolId pool,
                 uint32_t valSize,
                 Pred&& pred,
                 const std::string& prefix = "filler") {
    for (int i = 0; i < 1000000; i++) {
      // polling the stats is expensive, do it every few insertions
      if (i % 64 == 0 && pred()) {
        return;
      }
      auto handle = alloc.allocate(pool, prefix + std::to_string(i), valSize);
      ASSERT_NE(handle, nullptr);
      ASSERT_NO_THROW(alloc.insertOrReplace(handle));
    }
    FAIL() << "fill condition never reached";
  }

  static uint64_t tier0Evictions(AllocatorT& alloc) {
    return alloc.getGlobalCacheStats().numEvictions.at(0);
  }
  static uint64_t tier1Evictions(AllocatorT& alloc) {
    return alloc.getGlobalCacheStats().numEvictions.at(1);
  }

 public:
  // Items moved to tier 1 (and the per tier mm containers / allocators) must
  // survive a shutdown + SharedMemAttach.
  void testMultiTiersWarmRestart() {
    const std::string dir = "/tmp/tiers-restart-" + std::to_string(::getpid());
    const uint32_t valSize = 1000;
    auto config = makeTieredConfig(4 * Slab::kSize, dir);

    std::vector<std::string> keys;
    uint64_t tier0Items = 0, tier1Items = 0;
    {
      auto alloc =
          std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
      auto pool = alloc->addPool("default",
                                 alloc->getCacheMemoryStats().ramCacheSize);
      // fill both tiers, but stop before anything gets evicted from tier 1
      // so that every inserted key is still in the cache
      for (int i = 0; tier1Evictions(*alloc) == 0 &&
                      alloc->getPoolStats(1, pool).numItems() < 200;
           i++) {
        auto key = "key" + std::to_string(i);
        auto handle = alloc->allocate(pool, key, valSize);
        ASSERT_NE(handle, nullptr);
        std::memset(handle->getMemory(), static_cast<char>(i % 128), valSize);
        ASSERT_NO_THROW(alloc->insertOrReplace(handle));
        keys.push_back(key);
      }
      tier0Items = alloc->getPoolStats(0, pool).numItems();
      tier1Items = alloc->getPoolStats(1, pool).numItems();
      ASSERT_GT(tier0Items, 0);
      ASSERT_GT(tier1Items, 0);
      ASSERT_EQ(tier0Items + tier1Items, keys.size());
      ASSERT_EQ(alloc->shutDown(), AllocatorT::ShutDownStatus::kSuccess);
    }
    {
      auto alloc =
          std::make_unique<AllocatorT>(AllocatorT::SharedMemAttach, config);
      auto pool = alloc->getPoolId("default");
      ASSERT_NE(pool, Slab::kInvalidPoolId);
      ASSERT_EQ(alloc->getPoolStats(0, pool).numItems(), tier0Items);
      ASSERT_EQ(alloc->getPoolStats(1, pool).numItems(), tier1Items);
      for (size_t i = 0; i < keys.size(); i++) {
        auto handle = alloc->find(keys[i]);
        ASSERT_NE(handle, nullptr) << keys[i];
        ASSERT_EQ(handle->getSize(), valSize);
        const std::string expected(valSize, static_cast<char>(i % 128));
        ASSERT_EQ(std::memcmp(handle->getMemory(), expected.data(), valSize),
                  0)
            << keys[i];
      }
      alloc->shutDown();
    }
    util::removePath(dir);
  }

  // Each tier's shm segment is backed by huge pages when enableHugePages()
  // is combined with memory tiers. Skipped where 2MB huge pages / a hugetlbfs
  // mount are not available.
  void testMultiTiersHugePages() {
    const PageSize huge{PageSize::kHugePageSize2MB};
    const size_t cacheSize = 8 * Slab::kSize;
    if (!hugePagesUsable(huge, true /* posix */) ||
        !canReserveHugePages(cacheSize, huge)) {
      GTEST_SKIP() << "2MB HugeTLB pool / hugetlbfs mount not available";
    }
    const std::string dir = "/tmp/tiers-huge-" + std::to_string(::getpid());
    auto config = makeTieredConfig(cacheSize, dir);
    config.usePosixForShm();
    config.enableHugePages(huge, detail::hugetlbfsMountFromEnv());

    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    const uint32_t valSize = 1000;
    fillUntil(*alloc, pool, valSize,
              [&] { return alloc->getPoolStats(1, pool).numItems() > 100; });
    ASSERT_GT(alloc->getPoolStats(0, pool).numItems(), 0);
    ASSERT_GT(alloc->getPoolStats(1, pool).numItems(), 0);
    // items moved to tier 1 are still readable
    ASSERT_NE(alloc->find("filler0"), nullptr);
    alloc->shutDown();
    util::removePath(dir);
  }

  // An expired item that is picked for eviction from tier 0 is evicted, not
  // moved to tier 1 (and the move callback is never invoked for it).
  void testMultiTiersExpiredItemNotMoved() {
    const std::string key = "victim";
    const uint32_t valSize = 1000;
    std::atomic<bool> victimMoved{false};
    auto config = makeTieredConfig();
    config.enableMovingOnSlabRelease(
        [&](Item& oldItem, Item& newItem, Item*) {
          if (oldItem.getKey() == key) {
            victimMoved = true;
          }
          std::memcpy(newItem.getMemory(), oldItem.getMemory(),
                      oldItem.getSize());
        },
        {});
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    {
      auto handle = alloc->allocate(pool, key, valSize, 1 /* ttlSecs */);
      ASSERT_NE(handle, nullptr);
      ASSERT_NO_THROW(alloc->insertOrReplace(handle));
    }
    // let the victim expire; it is the coldest item, so it is the first one
    // to be picked for eviction from tier 0
    std::this_thread::sleep_for(std::chrono::seconds(2));
    fillUntil(*alloc, pool, valSize, [&] { return tier0Evictions(*alloc) >= 1; });
    const auto stats = alloc->getGlobalCacheStats();
    ASSERT_GE(stats.numEvictions.at(0), 1);
    ASSERT_FALSE(victimMoved);
    ASSERT_EQ(alloc->find(key), nullptr);
    // the expired victim (the first item to be evicted) was not written back
    // to tier 1; the filler items that followed it may have been
    ASSERT_LT(stats.numWritebacks.at(0), stats.numEvictions.at(0));
  }

  // A parent with chained items is evicted from tier 0 rather than moved,
  // since moving chained items across tiers is not supported.
  void testMultiTiersChainedItemNotMoved() {
    const std::string key = "parent";
    const uint32_t valSize = 1000;
    std::atomic<bool> parentMoved{false};
    auto config = makeTieredConfig();
    config.enableMovingOnSlabRelease(
        [&](Item& oldItem, Item& newItem, Item*) {
          if (oldItem.getKey() == key) {
            parentMoved = true;
          }
          std::memcpy(newItem.getMemory(), oldItem.getMemory(),
                      oldItem.getSize());
        },
        {});
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    {
      auto parent = alloc->allocate(pool, key, valSize);
      ASSERT_NE(parent, nullptr);
      for (int i = 0; i < 3; i++) {
        auto chained = alloc->allocateChainedItem(parent, valSize);
        ASSERT_NE(chained, nullptr);
        alloc->addChainedItem(parent, std::move(chained));
      }
      ASSERT_NO_THROW(alloc->insertOrReplace(parent));
      ASSERT_TRUE(parent->hasChainedItem());
    }
    fillUntil(*alloc, pool, valSize, [&] { return tier0Evictions(*alloc) >= 1; });
    const auto stats = alloc->getGlobalCacheStats();
    ASSERT_GE(stats.numEvictions.at(0), 1);
    ASSERT_FALSE(parentMoved);
    ASSERT_EQ(alloc->find(key), nullptr);
    // the parent (the first item to be evicted) was not written back to
    // tier 1; the filler items that followed it may have been
    ASSERT_LT(stats.numWritebacks.at(0), stats.numEvictions.at(0));
  }

  // The eviction predicate is honored in every tier: a protected item is
  // never evicted from tier 0 nor from tier 1, and filtered candidates are
  // accounted for.
  void testMultiTiersEvictionPredicate() {
    const std::string key = "protected";
    const uint32_t valSize = 1000;
    auto config = makeTieredConfig();
    config.setEvictionPredicate(
        [&](const Item& item) { return item.getKey() != key; });
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    {
      auto handle = alloc->allocate(pool, key, valSize);
      ASSERT_NE(handle, nullptr);
      std::memset(handle->getMemory(), 'p', valSize);
      ASSERT_NO_THROW(alloc->insertOrReplace(handle));
    }
    // make both tiers evict a lot; the protected item stays at the LRU tail
    // of whichever tier it is in and is skipped over every time
    fillUntil(*alloc, pool, valSize,
              [&] { return tier1Evictions(*alloc) >= 1000; });
    const auto stats = alloc->getGlobalCacheStats();
    ASSERT_GT(stats.numEvictions.at(0), 0);
    ASSERT_GT(stats.numEvictions.at(1), 0);
    ASSERT_GT(stats.numEvictionsFiltered, 0);
    auto handle = alloc->find(key);
    ASSERT_NE(handle, nullptr);
    ASSERT_EQ(std::memcmp(handle->getMemory(), std::string(valSize, 'p').data(),
                          valSize),
              0);
  }

  // With insertToFirstFreeTier, new items go to the first tier with free
  // memory: tier 0 never evicts, evictions only ever happen in the last tier.
  void testMultiTiersInsertToFirstFreeTier() {
    const uint32_t valSize = 1000;
    auto config = makeTieredConfig();
    config.enableInsertToFirstFreeTier();
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    fillUntil(*alloc, pool, valSize, [&] { return tier1Evictions(*alloc) >= 100; });
    const auto stats = alloc->getGlobalCacheStats();
    ASSERT_EQ(stats.numEvictions.at(0), 0);
    ASSERT_EQ(stats.numWritebacks.at(0), 0);
    ASSERT_GE(stats.numEvictions.at(1), 100);
    ASSERT_GT(alloc->getPoolStats(0, pool).numItems(), 0);
    ASSERT_GT(alloc->getPoolStats(1, pool).numItems(), 0);
    // the very first item was never evicted from tier 0
    ASSERT_NE(alloc->find("filler0"), nullptr);
  }

  // The background mover keeps targetFree of tier 0 free by moving items to
  // tier 1 (promotion is currently disabled in BackgroundMover::checkAndRun).
  // Inclusive second tier: inserts leave a shadow copy in tier 1, clean
  // demotions publish the shadow instead of copying, replaces and writes
  // invalidate it.
  void testInclusiveSecondTier() {
    auto config = makeTieredConfig(8 * Slab::kSize);
    config.enableInclusiveSecondTier();
    config.enableBackgroundMover(std::chrono::milliseconds{100},
                                 20 /* evictionBatch */,
                                 0 /* promotionBatch */, 0.05,
                                 1 /* thread per tier */);
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    const uint32_t valSize = 500;
    std::vector<std::string> keys;
    // fill tier 0 past its capacity so the movers demote
    for (int i = 0; alloc->getGlobalCacheStats().numEvictions.at(0) < 500 &&
                    i < 200000;
         i++) {
      auto key = "ikey" + std::to_string(i);
      auto h = alloc->allocate(pool, key, valSize);
      ASSERT_NE(h, nullptr);
      std::memset(h->getMemory(), 'a' + i % 26, valSize);
      alloc->insertOrReplace(h);
      keys.push_back(key);
    }
    {
      const auto stats = alloc->getGlobalCacheStats();
      ASSERT_GT(stats.numShadowInserts, 0);
      // demotions of clean items published shadows: no copy was made
      ASSERT_GT(stats.numShadowDemotions, 0);
    }
    // moved and resident items are intact
    size_t found = 0;
    for (size_t i = 0; i < keys.size(); i++) {
      auto h = alloc->find(keys[i]);
      if (!h) {
        continue;
      }
      found++;
      ASSERT_EQ(static_cast<const char*>(h->getMemory())[0], 'a' + i % 26)
          << keys[i];
    }
    ASSERT_GT(found, 0);
    // a replace invalidates the shadow of the old item
    const auto before = alloc->getGlobalCacheStats().numShadowInvalidates;
    for (int i = 0; i < 100; i++) {
      auto h = alloc->allocate(pool, keys[keys.size() - 1 - i], valSize);
      ASSERT_NE(h, nullptr);
      std::memset(h->getMemory(), 'Z', valSize);
      alloc->insertOrReplace(h);
    }
    ASSERT_GT(alloc->getGlobalCacheStats().numShadowInvalidates, before);
    // a write handle marks the item dirty
    {
      auto h = alloc->findToWrite(keys[0].size() ? keys[0] : keys[1]);
      if (h) {
        ASSERT_FALSE(h->isNvmClean());
      }
    }
    // removes drop the shadow as well
    const auto beforeRm = alloc->getGlobalCacheStats().numShadowInvalidates;
    size_t removed = 0;
    for (int i = 0; removed < 50 && i < 5000; i++) {
      if (alloc->remove(keys[i]) == AllocatorT::RemoveRes::kSuccess) {
        removed++;
      }
    }
    ASSERT_GT(removed, 0);
    ASSERT_GE(alloc->getGlobalCacheStats().numShadowInvalidates, beforeRm);
  }

  void testMultiTiersBackgroundEviction() {
    const double targetFree = 0.05;
    auto config = makeTieredConfig(8 * Slab::kSize);
    config.enableBackgroundMover(std::chrono::milliseconds{100},
                                 20 /* evictionBatch */,
                                 0 /* promotionBatch */, targetFree,
                                 1 /* thread per tier */);
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    const std::vector<uint32_t> sizes{500};
    this->fillUpPoolUntilEvictions(*alloc, 0 /* tid */, pool, sizes, 20);

    const auto& tier0Pool = alloc->getPoolByTid(pool, 0);
    const auto cid = tier0Pool.getAllocationClassId(sizes[0]);
    double usage = tier0Pool.getApproxUsage(cid).second;
    for (int i = 0; i < 100 && usage > (1 - targetFree); i++) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      usage = tier0Pool.getApproxUsage(cid).second;
    }
    ASSERT_LE(usage, 1 - targetFree + 0.01);
    const auto stats = alloc->getGlobalCacheStats();
    ASSERT_FALSE(stats.moverStats.empty());
    uint64_t bgEvicted = 0;
    for (const auto& ms : stats.moverStats) {
      bgEvicted += ms.numEvictedItems;
    }
    ASSERT_GT(bgEvicted, 0);
    // items evicted from tier 0 in the background end up in tier 1
    ASSERT_GT(alloc->getPoolStats(1, pool).numItems(), 0);
    ASSERT_EQ(stats.numEvictions.at(1), 0);
  }

  // Background eviction from the last tier (no next tier to move to) must
  // actually free the memory so that the tier stays at targetFree.
  void testMultiTiersBackgroundEvictionLastTier() {
    const double targetFree = 0.05;
    const uint32_t valSize = 1000;
    auto config = makeTieredConfig(8 * Slab::kSize);
    config.enableBackgroundMover(std::chrono::milliseconds{100},
                                 50 /* evictionBatch */,
                                 0 /* promotionBatch */, targetFree);
    // one thread for tier 0, one per allocation class for tier 1
    config.setBackgroundMoverThreadsPerTier({1, 0});
    config.setBackgroundMoverSkipLastTier(false);
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    // fill both tiers through the foreground path
    fillUntil(*alloc, pool, valSize, [&] { return tier1Evictions(*alloc) >= 100; });

    const auto& tier1Pool = alloc->getPoolByTid(pool, 1);
    const auto cid = tier1Pool.getAllocationClassId(valSize);
    auto usage = tier1Pool.getApproxUsage(cid).second;
    for (int i = 0; i < 100 && usage > (1 - targetFree); i++) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      usage = tier1Pool.getApproxUsage(cid).second;
    }
    // getApproxUsage counts allocations that were not freed, so memory that
    // the mover evicted but leaked would keep it at 1.0
    ASSERT_LE(usage, 1 - targetFree + 0.01);
    uint64_t bgEvicted = 0;
    for (const auto& ms : alloc->getGlobalCacheStats().moverStats) {
      bgEvicted += ms.numEvictedItems;
    }
    ASSERT_GT(bgEvicted, 0);
    // and the freed memory is reusable: new items land in tier 1 without
    // any foreground eviction there
    const auto tier1EvictionsBefore = tier1Evictions(*alloc);
    for (int i = 0; i < 20; i++) {
      auto handle = alloc->allocate(pool, "late" + std::to_string(i), valSize);
      ASSERT_NE(handle, nullptr);
      ASSERT_NO_THROW(alloc->insertOrReplace(handle));
    }
    ASSERT_EQ(tier1Evictions(*alloc), tier1EvictionsBefore);
  }

  // With the default of one mover thread per allocation class, only the
  // movers owning classes with eviction activity do any work; the foreground
  // wakes them up on demand, so a long interval keeps the others asleep.
  void testMultiTiersBackgroundMoverPerClass() {
    const double targetFree = 0.05;
    const uint32_t valSize = 1000;
    auto config = makeTieredConfig(8 * Slab::kSize);
    // idle movers run periodically but never traverse anything; the hot
    // class is served through the on demand wake ups
    config.enableBackgroundMover(std::chrono::milliseconds{200},
                                 50 /* evictionBatch */,
                                 0 /* promotionBatch */, targetFree);
    config.setBackgroundMoverSkipLastTier(false);
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    const auto numClasses = alloc->getPool(pool).getStats().classIds.size();
    ASSERT_GT(numClasses, 1);
    // one mover per class and tier
    ASSERT_EQ(alloc->getGlobalCacheStats().moverStats.size(), 2 * numClasses);

    // only one class sees traffic
    fillUntil(*alloc, pool, valSize, [&] { return tier1Evictions(*alloc) >= 100; });
    const auto& tier1Pool = alloc->getPoolByTid(pool, 1);
    const auto cid = tier1Pool.getAllocationClassId(valSize);
    auto usage = tier1Pool.getApproxUsage(cid).second;
    for (int i = 0; i < 100 && usage > (1 - targetFree); i++) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      usage = tier1Pool.getApproxUsage(cid).second;
    }
    ASSERT_LE(usage, 1 - targetFree + 0.01);

    // exactly the movers owning that class did work (one per tier), every
    // other mover never traversed anything
    size_t active = 0;
    for (const auto& ms : alloc->getGlobalCacheStats().moverStats) {
      if (ms.numTraversals > 0 || ms.numEvictedItems > 0) {
        active++;
      }
    }
    ASSERT_EQ(active, 2);
    const auto classStats = alloc->getBackgroundMoverClassStats();
    for (const auto& [md, counts] : classStats) {
      if (counts.first > 0) {
        ASSERT_EQ(md.cid_, cid);
      }
    }
  }

  // The background mover manager gives the class with all the eviction
  // traffic several movers and packs the idle classes onto the rest.
  void testMultiTiersBackgroundMoverRebalance() {
    const double targetFree = 0.05;
    const uint32_t valSize = 1000;
    const size_t threads = 4;
    auto config = makeTieredConfig(8 * Slab::kSize);
    config.enableBackgroundMover(std::chrono::milliseconds{200},
                                 50 /* evictionBatch */,
                                 0 /* promotionBatch */, targetFree);
    config.setBackgroundMoverThreadsPerTier({threads, threads});
    config.setBackgroundMoverSkipLastTier(false);
    config.setBackgroundMoverRebalanceInterval(std::chrono::milliseconds{100});
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    const auto numClasses = alloc->getPool(pool).getStats().classIds.size();
    ASSERT_GT(numClasses, threads);
    ASSERT_EQ(alloc->getGlobalCacheStats().moverStats.size(), 2 * threads);

    // static layout first: every mover of a tier owns some classes
    for (const auto& assignments : alloc->getBackgroundMoverAssignments()) {
      ASSERT_FALSE(assignments.empty());
    }

    // all eviction traffic in one class
    fillUntil(*alloc, pool, valSize, [&] { return tier1Evictions(*alloc) >= 500; });
    const auto cid = alloc->getPoolByTid(pool, 0).getAllocationClassId(valSize);
    const MemoryDescriptorType hot(0, pool, cid);

    // wait for a rebalance that spreads the hot class over several movers
    auto moversOfHot = [&] {
      size_t n = 0;
      uint32_t share = 0;
      const auto plan = alloc->getBackgroundMoverAssignments();
      for (size_t i = 0; i < threads; i++) {
        for (const auto& a : plan[i]) {
          if (a.md == hot) {
            n++;
            share = a.share;
          }
        }
      }
      return std::make_pair(n, share);
    };
    for (int i = 0; i < 100 && moversOfHot().first < 2; i++) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      // keep evicting so that the manager sees the traffic
      fillUntil(*alloc, pool, valSize, [&] { return true; });
      auto handle = alloc->allocate(pool, "more" + std::to_string(i), valSize);
      ASSERT_NE(handle, nullptr);
      alloc->insertOrReplace(handle);
    }
    const auto [n, share] = moversOfHot();
    ASSERT_GE(n, 2u);
    ASSERT_EQ(share, n);
    ASSERT_GT(alloc->getNumBackgroundMoverRebalances(), 0);

    // every class of tier 0 is still assigned to at least one mover and the
    // cold classes to exactly one
    const auto plan = alloc->getBackgroundMoverAssignments();
    std::map<MemoryDescriptorType, size_t> owners;
    for (size_t i = 0; i < threads; i++) {
      for (const auto& a : plan[i]) {
        owners[a.md]++;
      }
    }
    ASSERT_EQ(owners.size(), numClasses);
    for (const auto& [md, count] : owners) {
      if (!(md == hot)) {
        ASSERT_EQ(count, 1u);
      }
    }
    // the tier must still be kept at targetFree
    const auto& tier0Pool = alloc->getPoolByTid(pool, 0);
    auto usage = tier0Pool.getApproxUsage(cid).second;
    for (int i = 0; i < 100 && usage > (1 - targetFree); i++) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      usage = tier0Pool.getApproxUsage(cid).second;
    }
    ASSERT_LE(usage, 1 - targetFree + 0.01);
  }

  // By default a multi-tier cache runs no movers on the last tier: its
  // memory is recycled by the movers of the tier above (and the foreground)
  // evicting directly into the slots they need.
  void testMultiTiersBackgroundMoverSkipLastTier() {
    const double targetFree = 0.05;
    const uint32_t valSize = 1000;
    auto config = makeTieredConfig(8 * Slab::kSize);
    config.enableBackgroundMover(std::chrono::milliseconds{200},
                                 50 /* evictionBatch */,
                                 0 /* promotionBatch */, targetFree);
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    const auto numClasses = alloc->getPool(pool).getStats().classIds.size();
    // movers for tier 0 only
    ASSERT_EQ(alloc->getGlobalCacheStats().moverStats.size(), numClasses);
    for (const auto& assignments : alloc->getBackgroundMoverAssignments()) {
      for (const auto& a : assignments) {
        ASSERT_EQ(a.md.tid_, 0);
      }
    }
    fillUntil(*alloc, pool, valSize, [&] { return tier1Evictions(*alloc) >= 100; });
    // tier 1 is evicted by recycling and stays full, tier 0 gets its free
    // target from the movers
    const auto cid = alloc->getPoolByTid(pool, 0).getAllocationClassId(valSize);
    const auto& tier0Pool = alloc->getPoolByTid(pool, 0);
    auto usage = tier0Pool.getApproxUsage(cid).second;
    for (int i = 0; i < 100 && usage > (1 - targetFree); i++) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      usage = tier0Pool.getApproxUsage(cid).second;
    }
    ASSERT_LE(usage, 1 - targetFree + 0.01);
    ASSERT_GT(alloc->getGlobalCacheStats().numWritebacks.at(0), 0);
  }

  // A cache that is not on shared memory gets one heap allocator per tier
  // and moves items between them like the shm backed one does.
  void testMultiTiersHeapAllocator() {
    const uint32_t valSize = 1000;
    typename AllocatorT::Config config;
    config.setCacheSize(4 * Slab::kSize);
    config.enablePoolRebalancing(nullptr, std::chrono::seconds{0});
    config.configureMemoryTiers({MemoryTierCacheConfig::fromShm().setRatio(1),
                                 MemoryTierCacheConfig::fromShm().setRatio(1)});
    auto alloc = std::make_unique<AllocatorT>(config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    fillUntil(*alloc, pool, valSize, [&] { return tier1Evictions(*alloc) >= 10; });
    const auto stats = alloc->getGlobalCacheStats();
    ASSERT_GT(stats.numEvictions.at(0), 0);
    ASSERT_GT(stats.numWritebacks.at(0), 0);
    ASSERT_GT(alloc->getPoolStats(0, pool).numItems(), 0);
    ASSERT_GT(alloc->getPoolStats(1, pool).numItems(), 0);
    ASSERT_EQ(alloc->getPoolStats(0, pool).poolSize,
              alloc->getPoolStats(1, pool).poolSize);

    // memory monitoring on a non persistent cache uses a single temp shm
    // mapping and does not support multiple tiers
    typename AllocatorT::Config monitored = config;
    MemoryMonitor::Config monitorConfig;
    monitorConfig.mode = MemoryMonitor::ResidentMemory;
    monitorConfig.upperLimitGB = 1;
    monitored.enableMemoryMonitor(std::chrono::seconds{1}, monitorConfig);
    ASSERT_THROW(std::make_unique<AllocatorT>(monitored),
                 std::invalid_argument);
  }

  // Pool level stats are the sum of the per tier stats.
  void testMultiTiersStatsAggregation() {
    const uint32_t valSize = 1000;
    auto config = makeTieredConfig();
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    fillUntil(*alloc, pool, valSize, [&] { return tier1Evictions(*alloc) >= 10; });
    // generate some hits in both tiers
    for (int i = 0; i < 1000; i++) {
      alloc->find("filler" + std::to_string(i));
    }
    const auto aggregate = alloc->getPoolStats(pool);
    PoolStats sum = alloc->getPoolStats(0, pool);
    for (TierId tid = 1; tid < 2; tid++) {
      sum += alloc->getPoolStats(tid, pool);
    }
    ASSERT_GT(aggregate.numItems(), 0);
    ASSERT_GT(aggregate.numHits(), 0);
    ASSERT_GT(aggregate.numWritebacks(), 0);
    ASSERT_EQ(aggregate.numItems(), sum.numItems());
    ASSERT_EQ(aggregate.numEvictions(), sum.numEvictions());
    ASSERT_EQ(aggregate.numWritebacks(), sum.numWritebacks());
    ASSERT_EQ(aggregate.numHits(), sum.numHits());
    ASSERT_EQ(aggregate.numAllocFailures(), sum.numAllocFailures());
    // and the global per tier counters agree with the per tier pool stats
    const auto global = alloc->getGlobalCacheStats();
    for (TierId tid = 0; tid < 2; tid++) {
      ASSERT_EQ(global.numEvictions.at(tid),
                alloc->getPoolStats(tid, pool).numEvictions());
      ASSERT_EQ(global.numWritebacks.at(tid),
                alloc->getPoolStats(tid, pool).numWritebacks());
    }
  }
};
} // namespace tests
} // namespace cachelib
} // namespace facebook
