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

#include <gtest/gtest.h>

#include <cstring>
#include <thread>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/allocator/MemoryTierCacheConfig.h"
#include "cachelib/allocator/tests/TestBase.h"

namespace facebook::cachelib::tests {

template <typename AllocatorT>
class SlabFifoAllocatorTest : public AllocatorTest<AllocatorT> {
 public:
  using Item = typename AllocatorT::Item;

  static uintptr_t slabOf(const void* p) {
    return reinterpret_cast<uintptr_t>(p) &
           ~static_cast<uintptr_t>(Slab::kSize - 1);
  }

  // fills the pool with 1000 byte items until the first eviction
  static std::vector<std::string> fill(AllocatorT& alloc, PoolId pool) {
    std::vector<std::string> keys;
    for (int i = 0; alloc.getPoolStats(pool).numEvictions() == 0; i++) {
      auto key = "key" + std::to_string(i);
      auto handle = alloc.allocate(pool, key, 1000);
      EXPECT_NE(handle, nullptr);
      std::memset(handle->getMemory(), 'a' + (i % 26), 1000);
      alloc.insertOrReplace(handle);
      keys.push_back(key);
    }
    return keys;
  }

  // writers of an item in a slab that is being released get a copy of the
  // item in another slab, and the key resolves to the copy from then on
  void testCopyOnWrite() {
    typename AllocatorT::Config config;
    config.setCacheSize(6 * Slab::kSize);
    config.enablePoolRebalancing(nullptr, std::chrono::seconds{0});
    AllocatorT alloc(config);
    auto pool = alloc.addPool("default", alloc.getCacheMemoryStats().ramCacheSize);
    auto keys = fill(alloc, pool);

    // take the oldest slab for release, as the mover does
    auto first = alloc.find(keys.back());
    ASSERT_NE(first, nullptr);
    auto& container = alloc.getMMContainer(*first);
    void* slab = container.slabToRelease();
    ASSERT_NE(slab, nullptr);

    // an item that lives in that slab
    std::string movingKey;
    const Item* original = nullptr;
    for (const auto& key : keys) {
      auto h = alloc.find(key);
      if (h && slabOf(h.get()) == reinterpret_cast<uintptr_t>(slab)) {
        movingKey = key;
        original = h.get();
        break;
      }
    }
    ASSERT_NE(original, nullptr);
    ASSERT_TRUE(container.isSlabMoving(*original));
    const auto statsBefore = alloc.getGlobalCacheStats();

    auto w = alloc.findToWrite(movingKey);
    ASSERT_NE(w, nullptr);
    ASSERT_NE(w.get(), original);
    ASSERT_NE(slabOf(w.get()), reinterpret_cast<uintptr_t>(slab));
    ASSERT_EQ(w->getSize(), 1000u);
    ASSERT_EQ(std::memcmp(w->getMemory(), original->getMemory(), 1000), 0);
    ASSERT_FALSE(original->isAccessible());
    ASSERT_EQ(alloc.find(movingKey).get(), w.get());
    ASSERT_EQ(alloc.getGlobalCacheStats().numCopyOnWrites,
              statsBefore.numCopyOnWrites + 1);

    // once released, writers get the item itself again
    container.slabReleased(slab);
    auto w2 = alloc.findToWrite(movingKey);
    ASSERT_EQ(w2.get(), w.get());
    ASSERT_EQ(alloc.getGlobalCacheStats().numCopyOnWrites,
              statsBefore.numCopyOnWrites + 1);
  }

  // the background mover releases whole slabs of tier 0 and moves their
  // items to tier 1
  void testMoverReleasesSlabs(bool dsa = false) {
    typename AllocatorT::Config config;
    config.setBackgroundSlabMoveDsa(dsa);
    config.setCacheSize(12 * Slab::kSize);
    config.enableCachePersistence("/tmp");
    config.enablePoolRebalancing(nullptr, std::chrono::seconds{0});
    config.configureMemoryTiers(
        {MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0")),
         MemoryTierCacheConfig::fromShm().setRatio(1).setMemBind(
             std::string("0"))});
    config.enableBackgroundMover(std::chrono::milliseconds{100}, 64, 0,
                                 0.05 /* targetFree */);
    auto alloc = std::make_unique<AllocatorT>(AllocatorT::SharedMemNew, config);
    auto pool =
        alloc->addPool("default", alloc->getCacheMemoryStats().ramCacheSize);
    auto keys = fill(*alloc, pool);
    // keep the foreground busy so that the movers have work
    // every key encodes its payload so that moved items can be checked
    auto expectedByte = [](const std::string& key) -> char {
      if (key.rfind("key", 0) == 0) {
        return 'a' + std::stoul(key.substr(3)) % 26;
      }
      return 'A' + (std::stoul(key.substr(4)) % 1000) % 26;
    };
    auto verify = [&](const std::vector<std::string>& ks) {
      size_t found = 0;
      for (const auto& key : ks) {
        auto handle = alloc->find(key);
        if (!handle) {
          continue;
        }
        found++;
        const char* mem = static_cast<const char*>(handle->getMemory());
        EXPECT_EQ(handle->getKey(), key);
        EXPECT_EQ(mem[0], expectedByte(key)) << key;
        EXPECT_EQ(mem[999], expectedByte(key)) << key;
      }
      return found;
    };
    std::vector<std::string> more;
    auto churn = [&](uint64_t untilMoved) {
      for (int i = 0; i < 400 &&
                      alloc->getGlobalCacheStats().numSlabsMoved < untilMoved;
           i++) {
        for (int j = 0; j < 200; j++) {
          auto key = "more" + std::to_string(more.size());
          auto handle = alloc->allocate(pool, key, 1000);
          ASSERT_NE(handle, nullptr);
          std::memset(handle->getMemory(), expectedByte(key), 1000);
          alloc->insertOrReplace(handle);
          more.push_back(key);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
    };
    // phase 1: the first wholesale moves; the original keys are still there
    churn(2);
    {
      const auto stats = alloc->getGlobalCacheStats();
      ASSERT_GT(stats.numSlabsMoved, 0);
      ASSERT_GT(stats.numWritebacks.at(0), 0);
      ASSERT_GT(alloc->getPoolStats(1, pool).numItems(), 0);
      ASSERT_GT(verify(keys), 0);
    }
    // phase 2: tier 1 fills up, so moves have to evict tier 1 slabs first
    churn(20);
    ASSERT_GE(alloc->getGlobalCacheStats().numSlabsMoved, 20);
    ASSERT_GT(alloc->getGlobalCacheStats().numSlabsEvicted, 0);
    verify(keys);
    const auto found = verify(more);
    ASSERT_GT(found, 0);
    alloc->shutDown();
    alloc.reset();
    // a warm restart re-attaches with the moved items in place
    auto restored =
        std::make_unique<AllocatorT>(AllocatorT::SharedMemAttach, config);
    alloc = std::move(restored);
    ASSERT_EQ(verify(more), found);
  }
};

using SlabFifoAllocatorTestT = SlabFifoAllocatorTest<SlabFifoAllocator>;
TEST_F(SlabFifoAllocatorTestT, CopyOnWrite) { this->testCopyOnWrite(); }
TEST_F(SlabFifoAllocatorTestT, MoverReleasesSlabs) {
  this->testMoverReleasesSlabs();
}
// with a DTO build and enabled DSA work queues the copies go through the
// accelerator; otherwise the same path runs on the CPU
TEST_F(SlabFifoAllocatorTestT, MoverReleasesSlabsDsa) {
  this->testMoverReleasesSlabs(true);
}

} // namespace facebook::cachelib::tests
