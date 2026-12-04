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

#include <set>
#include <vector>

#include "cachelib/allocator/MMLru.h"
#include "cachelib/interface/CacheComponent.h"
#include "cachelib/interface/Descriptor.h"
#include "cachelib/interface/EvictionCallback.h"
#include "cachelib/interface/utils/Persistence.h"

namespace facebook::cachelib {
// Forward declare so we don't have to include headers
template <typename CacheTrait>
class CacheAllocator;
template <typename CacheAllocator>
class CacheAllocatorConfig;

struct LruCacheTrait;
using LruAllocator = CacheAllocator<LruCacheTrait>;
using LruAllocatorConfig = CacheAllocatorConfig<LruAllocator>;

namespace interface {

/**
 * A CacheComponent that uses Cachelib's LruAllocator RAM cache without the
 * flash/NVM cache.
 *
 * Although all APIs use coroutines (according to the CacheComponent interface),
 * they are synchronous under the hood.
 */
class RAMCacheComponent : public CacheComponentWithStats {
 public:
  using LatencySamplingConfig =
      CacheComponentStatsCollector::LatencySamplingConfig;

  /**
   * Configuration for cache persistence. If provided, the cache will use shared
   * memory so that state can be persisted across shutdown/recovery cycles.
   */
  class PersistenceConfig : public utils::PersistenceConfigBase {
   public:
    static PersistenceConfig noPersistenceOrRecovery();
    static PersistenceConfig persistenceAndRecovery(std::string cacheDir,
                                                    void* baseAddr = nullptr);
    static PersistenceConfig persistenceButNoRecovery(std::string cacheDir,
                                                      void* baseAddr = nullptr);

    FOLLY_ALWAYS_INLINE const std::string& cacheDir() const noexcept {
      return cacheDir_;
    }
    FOLLY_ALWAYS_INLINE void* baseAddr() const noexcept { return baseAddr_; }

   private:
    std::string cacheDir_;
    void* baseAddr_;

    PersistenceConfig(bool persist,
                      bool recover,
                      std::string&& cacheDir,
                      void* baseAddr)
        : PersistenceConfigBase(persist, recover),
          cacheDir_(std::move(cacheDir)),
          baseAddr_(baseAddr) {}
  };

  /**
   * Pool configuration. RAMCacheComponent includes only 1 pool - to add more
   * pools, create more RAMCacheComponents.
   */
  struct PoolConfig {
    folly::StringPiece name_{"default"};
    size_t size_;
    const std::set<uint32_t> allocSizes_;
    MMLru::Config mmConfig_;
    std::shared_ptr<RebalanceStrategy> rebalanceStrategy_{nullptr};
    std::shared_ptr<RebalanceStrategy> resizeStrategy_{nullptr};
    bool ensureProvisionable_{false};
  };

  /**
   * Factory method to create a new RAMCacheComponent. Validates the config
   * before actually creating the cache. Also creates a default pool used for
   * all caching in this component.
   *
   * Note: NVM caching or pool rebalancing *must not* be enabled in the config.
   * Returns an error if either are enabled in the config.
   *
   * @param allocConfig the LruAllocatorConfig to use for the cache
   * @param poolConfig the pool configuration for the cache's only pool
   * @param latencySamplingConfig the sampling config for latency cache counters
   * @param evictionCallback callback for live capacity evictions. The item is
   * borrowed and valid only for the duration of the callback. The callback may
   * run on allocator-internal threads, must be thread-safe, and must not throw.
   * Expired items are not reported. Any configured itemDestructor is preserved,
   * must not throw, and runs after the eviction callback. An eviction callback
   * cannot be combined with allocConfig.removeCb.
   * @return RAMCacheComponent if the config is valid, an error otherwise
   */
  static Result<RAMCacheComponent> create(
      LruAllocatorConfig&& allocConfig,
      PoolConfig&& poolConfig,
      const PersistenceConfig& persistenceConfig =
          PersistenceConfig::noPersistenceOrRecovery(),
      const LatencySamplingConfig& latencySamplingConfig =
          {.find_ = 100, .findToWrite_ = 100},
      EvictionCallback evictionCallback = {}) noexcept;

  /**
   * Escape hatch to allow users to get the underlying LruAllocator. Should be
   * avoided, use the generic APIs if possible.
   *
   * @return the underlying LruAllocator
   */
  LruAllocator& get() const noexcept;

  /**
   * The most items evictionCandidates() claims under one hold of an LRU lock;
   * a request for more takes the lock again for the next ones. An insert and
   * a lookup that refreshes the LRU wait on that lock for as long as a hold
   * lasts, and each claim reads an item that is cold in every CPU cache, so
   * the hold grows by a cache miss per item. 0 claims a whole request under
   * one hold.
   *
   * Not synchronized: set it before the component is used.
   *
   * @param items items per hold of the lock
   */
  void setEvictionCandidatesPerLockHold(size_t items) noexcept {
    candidatesPerLockHold_ = items;
  }

  /**
   * The most items allocateBatch() and insertOrReplaceBatch() handle under
   * one hold of a lock: allocations taken from an allocation class, items
   * evicted from the cold end of an LRU to make room, items linked into an
   * LRU. A larger batch takes the lock again for the next ones. Everything
   * else that uses the component waits on those locks for as long as a hold
   * lasts. 0 handles a whole batch under one hold.
   *
   * Not synchronized: set it before the component is used.
   *
   * @param items items per hold of a lock
   */
  void setBatchItemsPerLockHold(size_t items) noexcept {
    batchItemsPerLockHold_ = static_cast<uint32_t>(items);
  }

  /**
   * Whether allocateBatch() and insertOrReplaceBatch() ask for the hash table
   * bucket (and insertOrReplaceBatch() for the header) of every item of the
   * batch before they use the first one. On by default: each is a cache miss
   * in a cache much larger than the CPU's, and asked for together the misses
   * overlap. Off is for measuring what that is worth.
   *
   * Not synchronized: set it before the component is used.
   */
  void setBatchPrefetch(bool prefetch) noexcept { batchPrefetch_ = prefetch; }

  // ------------------------------ Interface ------------------------------ //

  const std::string& getName() const noexcept override;
  folly::coro::Task<Result<AllocatedDescriptor>> allocate(
      Key key, uint32_t size, uint32_t creationTime, uint32_t ttlSecs) override;
  // Takes the memory of the batch from each allocation class a few
  // allocations per hold of its lock. What the classes are short of it makes
  // room for by evicting, a few items per hold of the LRU lock, and reuses
  // their memory. A request that this does not serve goes through allocate().
  // The latency of these allocations is not tracked.
  folly::coro::Task<std::vector<Result<AllocatedDescriptor>>> allocateBatch(
      std::vector<AllocateRequest> requests) override;
  folly::coro::Task<UnitResult> insert(AllocatedHandle&& handle) override;
  folly::coro::Task<Result<std::optional<AllocatedHandle>>> insertOrReplace(
      AllocatedHandle&& handle) override;
  // Links the batch into each LRU a few items per hold of its lock, and
  // makes each of those items visible to lookups before it links the next
  // ones. The latency of these inserts is not sampled.
  folly::coro::Task<std::vector<Result<std::optional<AllocatedHandle>>>>
  insertOrReplaceBatch(std::vector<AllocatedHandle>& handles) override;
  folly::coro::Task<Result<std::optional<ReadDescriptor>>> find(
      Key key) override;
  folly::coro::Task<Result<std::optional<WriteDescriptor>>> findToWrite(
      Key key) override;
  folly::coro::AsyncGenerator<ReadDescriptor> iterator() override;
  // Candidates come from the tail of the LRU of each allocation class whose
  // free allocations are below request.freeTarget of the class's capacity
  // (by request.minItems or more), and only once the pool has no slab left
  // to hand to a class. A candidate is unlinked from its LRU when it is
  // claimed, so an eviction that runs meanwhile does not have to step over
  // it and remove(handle) does not take the LRU lock again. Items with
  // chained allocations are not offered.
  folly::coro::Task<Result<EvictionCandidates>> evictionCandidates(
      EvictionCandidateRequest request) override;
  // Links each candidate that is still in the hash table back into its LRU,
  // at the insertion point of a new item.
  void returnEvictionCandidates(
      std::vector<ReadHandle>&& candidates) noexcept override;
  folly::coro::Task<Result<bool>> remove(Key key) override;
  folly::coro::Task<UnitResult> remove(ReadHandle&& handle) override;
  // Returns the memory of the whole batch to the allocator in one call, which
  // takes the lock of each allocation class once for the batch instead of
  // once per item. A handle whose item could not be removed stays usable.
  // The latency of these removals is not sampled.
  folly::coro::Task<std::vector<UnitResult>> removeBatch(
      std::vector<ReadHandle>& handles) override;
  UnitResult shutdown() override;
  CacheComponentStats getStats() const noexcept override;

 private:
  // Under 1 us of lock hold on the machine this was measured on (about
  // 0.2 us per item). A waiter on the LRU's folly::DistributedMutex spins for
  // 40,000 TSC ticks (20 us there) and then sleeps for 500 us, so a hold
  // must stay far below that; within that, the 99th percentile of an
  // insert's wait grew with the hold from 2 items to 16.
  static constexpr size_t kDefaultCandidatesPerLockHold{4};


  std::unique_ptr<LruAllocator> cache_;
  PoolId defaultPool_;
  bool persist_;
  mutable std::chrono::steady_clock::time_point lastStatsCollectionTime_;
  size_t candidatesPerLockHold_{kDefaultCandidatesPerLockHold};
  // The same reasoning for the holds of allocateBatch() and
  // insertOrReplaceBatch().
  uint32_t batchItemsPerLockHold_{4};
  bool batchPrefetch_{true};

  RAMCacheComponent(LruAllocatorConfig&& config,
                    const PersistenceConfig& persistenceConfig,
                    const LatencySamplingConfig& latencySamplingConfig,
                    EvictionCallback evictionCallback);

  // ------------------------------ Interface ------------------------------ //

  UnitResult writeBack(CacheItem& item) override;
  void release(CacheItem& item, bool inserted) override;

  // Unlinks up to `count` of the coldest items of the allocation class that
  // nobody holds from their LRU and appends handles to them.
  void claimColdest(ClassId cid, size_t count, std::vector<ReadHandle>& out);
};

} // namespace interface
} // namespace facebook::cachelib
