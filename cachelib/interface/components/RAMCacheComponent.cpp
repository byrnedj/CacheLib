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

#include "cachelib/interface/components/RAMCacheComponent.h"

#include <folly/logging/xlog.h>

#include <algorithm>
#include <cmath>

#include "cachelib/allocator/CacheAllocator.h"

namespace facebook::cachelib::interface {

using LruCacheItem = cachelib::CacheItem<LruCacheTrait>;

/**
 * Wrapper around CacheItem<LruCacheTrait> (aka LruCacheItem) for use by
 * RAMCacheComponent. RAMCacheItem is embedded inside LruCacheItem so that it's
 * maintained automatically in cache. Note that LruCacheItem is oblivious to
 * RAMCacheItem, it's considered part of value memory. The item's layout is:
 *
 *   -------------------------------------------------
 *   | header |   key   || RAMCacheItem |   value   ||
 *   -------------------------------------------------
 *           ( double bars represent LruCacheItem's value memory)
 *
 * RAMCacheItem stores its offset from the containing LruCacheItem (offset is
 * variable because of the key). This makes it safe across slab moves (where
 * data is copied to a new allocation with the same layout) and warm rolls
 * (where shared memory may be mapped at a different address).  RAMCacheItem
 * accounts for itself in everything exposed to the user.
 *
 * TODO(rlyerly) remove this shim and have LruCacheItem directly implement
 * interface::CacheItem. This also lets us remove the adoptHandle() boilerplate.
 */
class RAMCacheItem final : public interface::CacheItem {
 public:
  /**
   * Initialize a RAMCacheItem embedded in an already-allocated LruCacheItem.
   * @param item the allocated LruCacheItem
   * @return pointer to the initialized RAMCacheItem
   */
  static RAMCacheItem* init(LruCacheItem* item) {
    auto* embeddedItem = item->getMemoryAs<RAMCacheItem>();
    new (embeddedItem) RAMCacheItem(item);
    return embeddedItem;
  }

  /**
   * Get the containing LruCacheItem.
   * @return the containing cache item
   */
  LruCacheItem* item() const noexcept {
    auto* base = reinterpret_cast<std::byte*>(const_cast<RAMCacheItem*>(this));
    return reinterpret_cast<LruCacheItem*>(base - offset_);
  }

  // ------------------------------ Interface ------------------------------ //

  uint32_t getCreationTime() const noexcept override {
    return item()->getCreationTime();
  }
  uint32_t getExpiryTime() const noexcept override {
    return item()->getExpiryTime();
  }
  UnitResult incrementRefCount(CacheComponent& cache) noexcept override {
    try {
      switch (item()->incRef()) {
      case RefcountWithFlags::IncResult::kIncOk:
        ++static_cast<RAMCacheComponent&>(cache).get().handleCount_.tlStats();
        return folly::unit;
      case RefcountWithFlags::IncResult::kIncFailedMoving:
        return makeError(Error::Code::INC_REF_FAILED, "item is being moved");
      case RefcountWithFlags::IncResult::kIncFailedEviction:
        return makeError(Error::Code::INC_REF_FAILED, "item is being evicted");
      default:
        XLOG(DFATAL) << "unhandled refcount increment result";
        return makeError(Error::Code::INC_REF_FAILED,
                         "unhandled refcount increment result");
      }
    } catch (const exception::RefcountOverflow& e) {
      return makeError(Error::Code::INC_REF_FAILED, e.what());
    }
  }
  bool decrementRefCount(CacheComponent& cache) noexcept override {
    --static_cast<RAMCacheComponent&>(cache).get().handleCount_.tlStats();
    return item()->decRef() == 0;
  }
  Key getKey() const noexcept override { return item()->getKey(); }
  void* getMemory() const noexcept override {
    return const_cast<RAMCacheItem*>(this) + 1;
  }
  uint32_t getMemorySize() const noexcept override {
    return item()->getSize() - sizeof(RAMCacheItem);
  }
  uint32_t getTotalSize() const noexcept override {
    return item()->getTotalSize();
  }

 private:
  ptrdiff_t offset_;

  explicit RAMCacheItem(LruCacheItem* item)
      : offset_(reinterpret_cast<std::byte*>(this) -
                reinterpret_cast<std::byte*>(item)) {
    XDCHECK_GT(reinterpret_cast<uintptr_t>(this),
               reinterpret_cast<uintptr_t>(item));
  }

  Result<CacheItem*> clone(CacheComponent& cache,
                           void* /* inlineBuf */) const noexcept override {
    return cloneRefCounted(cache);
  }

  void move(void* /* dest */) noexcept override {
    // We don't use the inline Handle buffer, move() should never be called
    XLOG(FATAL) << "Should not use RAMCacheItem::move()";
  }
};
// RAMCacheItem should only contain vtable pointer and offset
static_assert(sizeof(RAMCacheItem) == sizeof(void*) + sizeof(ptrdiff_t));

namespace {

template <typename HandleT>
LruCacheItem* getImplItemFromHandle(HandleT& handle) {
  return reinterpret_cast<const RAMCacheItem*>(handle.get())->item();
}

RAMCacheItem& getRAMCacheItem(LruCacheItem* implItem) {
  return *implItem->getMemoryAs<RAMCacheItem>();
}

void installEvictionCallback(LruAllocatorConfig& config,
                             EvictionCallback evictionCallback) {
  if (!evictionCallback) {
    return;
  }

  auto previousDestructor = std::move(config.itemDestructor);
  config.setItemDestructor([evictionCallback = std::move(evictionCallback),
                            previousDestructor = std::move(previousDestructor)](
                               const LruAllocator::DestructorData& data) {
    if (data.context == DestructorContext::kEvictedFromRAM) {
      evictionCallback(getRAMCacheItem(&data.item));
    }

    if (previousDestructor) {
      previousDestructor(data);
    }
  });
}

std::unique_ptr<LruAllocator> getCache(
    LruAllocatorConfig&& config,
    const RAMCacheComponent::PersistenceConfig& persistenceConfig,
    EvictionCallback evictionCallback) {
  installEvictionCallback(config, std::move(evictionCallback));
  if (persistenceConfig.recover()) {
    try {
      return std::make_unique<LruAllocator>(LruAllocator::SharedMemAttach,
                                            folly::copy(config));
    } catch (const std::exception& e) {
      XLOG(WARN) << "Failed to recover RAM cache from shared memory ("
                 << e.what() << "), creating a new empty cache";
      return std::make_unique<LruAllocator>(LruAllocator::SharedMemNew,
                                            std::move(config));
    }
  } else if (persistenceConfig.persist()) {
    return std::make_unique<LruAllocator>(LruAllocator::SharedMemNew,
                                          std::move(config));
  } else {
    return std::make_unique<LruAllocator>(std::move(config));
  }
}

// Adopt an existing refcount from the impl handle without inc/dec
template <typename HandleT, typename ImplHandleT>
HandleT toGenericHandle(RAMCacheComponent& cache, ImplHandleT implHandle) {
  return adoptHandle<HandleT>(cache, getRAMCacheItem(implHandle.release()));
}

} // namespace

/* static */ RAMCacheComponent::PersistenceConfig
RAMCacheComponent::PersistenceConfig::noPersistenceOrRecovery() {
  return PersistenceConfig(/* persist */ false, /* recover */ false,
                           /* cacheDir */ std::string(),
                           /* baseAddr */ nullptr);
}

/* static */ RAMCacheComponent::PersistenceConfig
RAMCacheComponent::PersistenceConfig::persistenceAndRecovery(
    std::string cacheDir, void* baseAddr) {
  return PersistenceConfig(/* persist */ true, /* recover */ true,
                           std::move(cacheDir), baseAddr);
}

/* static */ RAMCacheComponent::PersistenceConfig
RAMCacheComponent::PersistenceConfig::persistenceButNoRecovery(
    std::string cacheDir, void* baseAddr) {
  return PersistenceConfig(/* persist */ true, /* recover */ false,
                           std::move(cacheDir), baseAddr);
}

/* static */ Result<RAMCacheComponent> RAMCacheComponent::create(
    LruAllocatorConfig&& allocConfig,
    PoolConfig&& poolConfig,
    const PersistenceConfig& persistenceConfig,
    const LatencySamplingConfig& latencySamplingConfig,
    EvictionCallback evictionCallback) noexcept {
  if (allocConfig.nvmConfig) {
    return makeError(Error::Code::INVALID_CONFIG,
                     "RAMCacheComponent does not support NVM cache");
  } else if (evictionCallback && allocConfig.removeCb) {
    return makeError(
        Error::Code::INVALID_CONFIG,
        "eviction callback cannot be combined with an allocator remove "
        "callback");
  } else if (allocConfig.poolRebalancingEnabled()) {
    return makeError(Error::Code::INVALID_CONFIG,
                     "RAMCacheComponent does not support pool rebalancing");
  } else if (persistenceConfig.persist() || persistenceConfig.recover()) {
    if (persistenceConfig.cacheDir().empty()) {
      return makeError(Error::Code::INVALID_CONFIG,
                       "cacheDir must be set for persistence/recovery");
    }
    allocConfig.enableCachePersistence(persistenceConfig.cacheDir(),
                                       persistenceConfig.baseAddr());
  }
  try {
    auto cache =
        RAMCacheComponent(std::move(allocConfig), persistenceConfig,
                          latencySamplingConfig, std::move(evictionCallback));
    auto ids = cache.cache_->getPoolIds();
    if (!ids.empty()) {
      // Pool was restored from shared memory, just look up its ID
      XCHECK_EQ(ids.size(), 1UL);
      cache.defaultPool_ = *ids.begin();
    } else {
      // Add a default pool that will be used for all allocations
      cache.defaultPool_ = cache.cache_->addPool(
          poolConfig.name_, poolConfig.size_, poolConfig.allocSizes_,
          poolConfig.mmConfig_, poolConfig.rebalanceStrategy_,
          poolConfig.resizeStrategy_, poolConfig.ensureProvisionable_);
    }
    return cache;
  } catch (const std::exception& e) {
    return makeError(Error::Code::INVALID_CONFIG, e.what());
  }
}

LruAllocator& RAMCacheComponent::get() const noexcept { return *cache_; }

const std::string& RAMCacheComponent::getName() const noexcept {
  return cache_->config_.getCacheName();
}

folly::coro::Task<Result<AllocatedDescriptor>> RAMCacheComponent::allocate(
    Key key, uint32_t size, uint32_t creationTime, uint32_t ttlSecs) {
  stats_->allocate_.throughput_.calls_.inc();
  // Latency is not tracked here; CacheAllocator already tracks it via
  // stats_.allocateLatency_. See getStats().

  try {
    auto implHandle = cache_->allocate(
        defaultPool_, key, size + sizeof(RAMCacheItem), ttlSecs, creationTime);
    if (!implHandle) {
      stats_->allocate_.throughput_.errors_.inc();
      co_return makeError(
          Error::Code::NO_SPACE,
          fmt::format("could not find room in cache for {}", key));
    }
    auto handle = tryCreateHandle<AllocatedHandle>(
        *this, *RAMCacheItem::init(implHandle.get()));
    if (handle.hasError()) {
      stats_->allocate_.throughput_.errors_.inc();
      co_return folly::makeUnexpected(std::move(handle).error());
    }
    stats_->allocate_.throughput_.successes_.inc();
    co_return AllocatedDescriptor(std::move(handle).value());
  } catch (const exception::RefcountOverflow& ro) {
    XLOG(DFATAL) << "ERROR: refcount overflow in allocate which shouldn't be "
                    "possible (nobody else can access the item)";
    stats_->allocate_.throughput_.errors_.inc();
    co_return makeError(Error::Code::INC_REF_FAILED, ro.what());
  } catch (const std::exception& e) {
    stats_->allocate_.throughput_.errors_.inc();
    co_return makeError(Error::Code::INVALID_ARGUMENTS, e.what());
  }
}

folly::coro::Task<std::vector<Result<AllocatedDescriptor>>>
RAMCacheComponent::allocateBatch(std::vector<AllocateRequest> requests) {
  std::vector<Result<AllocatedDescriptor>> results;
  results.reserve(requests.size());

  std::vector<LruAllocator::AllocateBatchEntry> entries;
  entries.reserve(requests.size());
  for (const auto& request : requests) {
    entries.push_back({.key = request.key,
                       .size = static_cast<uint32_t>(request.size +
                                                     sizeof(RAMCacheItem)),
                       .ttlSecs = request.ttlSecs,
                       .creationTime = request.creationTime});
  }

  std::vector<LruAllocator::WriteHandle> implHandles;
  try {
    implHandles = cache_->allocateBatch(
        defaultPool_,
        folly::Range<const LruAllocator::AllocateBatchEntry*>(entries.data(),
                                                             entries.size()),
        LruAllocator::BatchOptions{.perLockHold = batchItemsPerLockHold_,
                                   .prefetch = batchPrefetch_});
  } catch (const std::exception& e) {
    // Whatever it had allocated is freed again. Every request goes the
    // single way, which reports what is wrong with the one that threw.
    XLOG_EVERY_MS(ERR, 10000) << "allocateBatch failed: " << e.what();
    implHandles.clear();
  }
  implHandles.resize(requests.size());

  for (size_t i = 0; i < requests.size(); ++i) {
    const auto& request = requests[i];
    if (!implHandles[i]) {
      // Not served by the batch: allocate() looks for room once more, or
      // says why there is none.
      results.push_back(co_await allocate(request.key, request.size,
                                          request.creationTime,
                                          request.ttlSecs));
      continue;
    }
    stats_->allocate_.throughput_.calls_.inc();
    auto handle = tryCreateHandle<AllocatedHandle>(
        *this, *RAMCacheItem::init(implHandles[i].get()));
    if (handle.hasError()) {
      stats_->allocate_.throughput_.errors_.inc();
      results.push_back(folly::makeUnexpected(std::move(handle).error()));
      continue;
    }
    stats_->allocate_.throughput_.successes_.inc();
    results.emplace_back(AllocatedDescriptor(std::move(handle).value()));
  }
  co_return results;
}

folly::coro::Task<UnitResult> RAMCacheComponent::insert(
    AllocatedHandle&& handle) {
  stats_->insert_.throughput_.calls_.inc();

  if (!handle) {
    stats_->insert_.throughput_.errors_.inc();
    co_return makeError(Error::Code::INVALID_ARGUMENTS,
                        "empty AllocatedHandle");
  }

  auto latencyGuard = stats_->insert_.latency_.start();
  try {
    auto* implItem = getImplItemFromHandle(handle);
    auto implHandle = cache_->acquire(implItem);
    if (!implHandle) {
      XLOG(DFATAL) << "Evicting item that hasn't been inserted";
      stats_->insert_.throughput_.errors_.inc();
      co_return makeError(Error::Code::INSERT_FAILED, "item is being evicted");
    }
    if (!cache_->insert(implHandle)) {
      stats_->insert_.throughput_.errors_.inc();
      co_return makeError(Error::Code::ALREADY_INSERTED,
                          "key already exists in cache");
    }
  } catch (const std::invalid_argument& ia) {
    // Should only happen when implHandle->isAccessible() == true
    XLOG(DFATAL) << "Double-insert from the same allocated handle - did we "
                    "forget to release the AllocatedHandle after inserting?";
    stats_->insert_.throughput_.errors_.inc();
    co_return makeError(Error::Code::ALREADY_INSERTED, ia.what());
  } catch (const std::exception& e) {
    stats_->insert_.throughput_.errors_.inc();
    co_return makeError(Error::Code::INSERT_FAILED, e.what());
  }

  stats_->insert_.throughput_.successes_.inc();
  auto _ = std::move(handle);
  co_return folly::unit;
}

folly::coro::Task<Result<std::optional<AllocatedHandle>>>
RAMCacheComponent::insertOrReplace(AllocatedHandle&& handle) {
  stats_->insertOrReplace_.throughput_.calls_.inc();

  if (!handle) {
    stats_->insertOrReplace_.throughput_.errors_.inc();
    co_return makeError(Error::Code::INVALID_ARGUMENTS,
                        "empty AllocatedHandle");
  }

  auto latencyGuard = stats_->insertOrReplace_.latency_.start();
  LruAllocator::WriteHandle replacedHandle;
  try {
    auto* implItem = getImplItemFromHandle(handle);
    auto implHandle = cache_->acquire(implItem);
    if (!implHandle) {
      XLOG(DFATAL) << "Evicting item that hasn't been inserted";
      stats_->insertOrReplace_.throughput_.errors_.inc();
      co_return makeError(Error::Code::INSERT_FAILED, "item is being evicted");
    }
    replacedHandle = cache_->insertOrReplace(implHandle);
  } catch (const std::invalid_argument& ia) {
    // Should only happen when implHandle->isAccessible() == true
    XLOG(DFATAL) << "Double-insert from the same allocated handle - did we "
                    "forget to release the AllocatedHandle after inserting?";
    stats_->insertOrReplace_.throughput_.errors_.inc();
    co_return makeError(Error::Code::ALREADY_INSERTED, ia.what());
  } catch (const std::exception& e) {
    stats_->insertOrReplace_.throughput_.errors_.inc();
    co_return makeError(Error::Code::INSERT_FAILED, e.what());
  }

  auto _ = std::move(handle);
  stats_->insertOrReplace_.throughput_.successes_.inc();
  if (replacedHandle) {
    co_return toGenericHandle<AllocatedHandle>(*this,
                                               std::move(replacedHandle));
  } else {
    co_return std::nullopt;
  }
}

folly::coro::Task<std::vector<Result<std::optional<AllocatedHandle>>>>
RAMCacheComponent::insertOrReplaceBatch(std::vector<AllocatedHandle>& handles) {
  // Every result starts as "inserted, nothing replaced".
  std::vector<Result<std::optional<AllocatedHandle>>> results;
  results.reserve(handles.size());
  for (size_t i = 0; i < handles.size(); ++i) {
    results.emplace_back(std::optional<AllocatedHandle>());
  }

  // The handles the allocator is asked to insert, and which entry of
  // `handles` each belongs to.
  std::vector<LruAllocator::WriteHandle> implHandles;
  std::vector<size_t> indexes;
  implHandles.reserve(handles.size());
  indexes.reserve(handles.size());
  if (batchPrefetch_) {
    // The items' headers: whoever filled the items may not have left them in
    // this CPU's cache (a device that copied the bytes did not).
    for (const auto& handle : handles) {
      if (handle) {
        const auto* item = reinterpret_cast<const char*>(handle.get());
        __builtin_prefetch(item);
        __builtin_prefetch(item - 64);
      }
    }
  }
  for (size_t i = 0; i < handles.size(); ++i) {
    stats_->insertOrReplace_.throughput_.calls_.inc();
    auto& handle = handles[i];
    if (!handle) {
      stats_->insertOrReplace_.throughput_.errors_.inc();
      results[i] =
          makeError(Error::Code::INVALID_ARGUMENTS, "empty AllocatedHandle");
      continue;
    }
    try {
      auto* implItem = getImplItemFromHandle(handle);
      auto implHandle = cache_->acquire(implItem);
      if (!implHandle) {
        XLOG(DFATAL) << "Evicting item that hasn't been inserted";
        stats_->insertOrReplace_.throughput_.errors_.inc();
        results[i] =
            makeError(Error::Code::INSERT_FAILED, "item is being evicted");
        continue;
      }
      if (implItem->isAccessible()) {
        XLOG(DFATAL) << "Double-insert from the same allocated handle - did "
                        "we forget to release the AllocatedHandle after "
                        "inserting?";
        stats_->insertOrReplace_.throughput_.errors_.inc();
        results[i] = makeError(Error::Code::ALREADY_INSERTED,
                               "Handle is already accessible");
        continue;
      }
      implHandles.push_back(std::move(implHandle));
      indexes.push_back(i);
    } catch (const std::exception& e) {
      stats_->insertOrReplace_.throughput_.errors_.inc();
      results[i] = makeError(Error::Code::INSERT_FAILED, e.what());
    }
  }

  std::vector<LruAllocator::InsertOrReplaceBatchResult> inserted;
  std::string failure;
  try {
    inserted = cache_->insertOrReplaceBatch(
        folly::Range<const LruAllocator::WriteHandle*>(implHandles.data(),
                                                       implHandles.size()),
        LruAllocator::BatchOptions{.perLockHold = batchItemsPerLockHold_,
                                   .prefetch = batchPrefetch_});
  } catch (const std::exception& e) {
    // It checks every handle before it inserts the first: none is in.
    failure = e.what();
    inserted.clear();
  }
  inserted.resize(implHandles.size());

  for (size_t k = 0; k < implHandles.size(); ++k) {
    const size_t i = indexes[k];
    if (!inserted[k].inserted) {
      stats_->insertOrReplace_.throughput_.errors_.inc();
      results[i] = makeError(Error::Code::INSERT_FAILED,
                             failure.empty() ? "insert failed" : failure);
      continue;
    }
    { auto _ = std::move(handles[i]); }
    stats_->insertOrReplace_.throughput_.successes_.inc();
    if (inserted[k].replaced) {
      results[i].emplace(std::in_place,
                         toGenericHandle<AllocatedHandle>(
                             *this, std::move(inserted[k].replaced)));
    }
  }
  co_return results;
}

folly::coro::Task<Result<std::optional<ReadDescriptor>>>
RAMCacheComponent::find(Key key) {
  stats_->find_.throughput_.calls_.inc();
  auto latencyGuard = stats_->find_.latency_.start();

  if (auto handle = cache_->find(key)) {
    stats_->find_.throughput_.hits_.inc();
    stats_->find_.throughput_.successes_.inc();
    co_return ReadDescriptor(
        toGenericHandle<ReadHandle>(*this, std::move(handle)));
  }
  stats_->find_.throughput_.misses_.inc();
  stats_->find_.throughput_.successes_.inc();
  co_return std::nullopt;
}

folly::coro::Task<Result<std::optional<WriteDescriptor>>>
RAMCacheComponent::findToWrite(Key key) {
  stats_->findToWrite_.throughput_.calls_.inc();
  auto latencyGuard = stats_->findToWrite_.latency_.start();

  if (auto handle = cache_->findToWrite(key)) {
    stats_->findToWrite_.throughput_.hits_.inc();
    stats_->findToWrite_.throughput_.successes_.inc();
    co_return WriteDescriptor(
        toGenericHandle<WriteHandle>(*this, std::move(handle)));
  }
  stats_->findToWrite_.throughput_.misses_.inc();
  stats_->findToWrite_.throughput_.successes_.inc();
  co_return std::nullopt;
}

folly::coro::AsyncGenerator<ReadDescriptor> RAMCacheComponent::iterator() {
  for (auto it = cache_->begin(); it != cache_->end(); ++it) {
    // Create a new handle (bump the refcount) rather than adopting the handle &
    // pulling it out from underneath the iterator
    auto result = tryCreateHandle<ReadHandle>(
        *this, getRAMCacheItem(const_cast<LruCacheItem*>(&*it)));
    if (result.hasValue()) {
      auto& handle = result.value();
      if (!util::isExpired(handle->getExpiryTime())) {
        co_yield ReadDescriptor(std::move(handle));
      }
    } else {
      XLOG_EVERY_MS(WARN, 250) << "Failed to get handle for RAM cache item "
                               << it->getKey() << ": " << result.error();
    }
  }
}

folly::coro::Task<Result<EvictionCandidates>>
RAMCacheComponent::evictionCandidates(EvictionCandidateRequest request) {
  EvictionCandidates offered;
  const auto& pool = cache_->allocator_->getPool(defaultPool_);
  // While the pool can still hand a slab to a class, an allocation that finds
  // its class full grows the class instead of evicting.
  if (request.maxItems == 0 || !(request.freeTarget > 0) ||
      !pool.allSlabsAllocated()) {
    co_return offered;
  }
  const double target = std::min(request.freeTarget, 1.0);

  // How far each class is below the target, in allocations.
  struct Need {
    ClassId cid;
    uint64_t items;  // short of the target
    uint64_t wanted; // the target itself
  };
  std::vector<Need> needs;
  uint64_t totalShort = 0;
  const unsigned int numClasses = pool.getNumClassId();
  for (unsigned int c = 0; c < numClasses; ++c) {
    const auto cid = static_cast<ClassId>(c);
    const auto stats = pool.getAllocationClass(cid).getStats();
    const uint64_t capacity = stats.totalSlabs() * stats.allocsPerSlab;
    if (capacity == 0) {
      continue;
    }
    const uint64_t free =
        capacity - std::min<uint64_t>(capacity, stats.activeAllocs);
    const auto wanted = static_cast<uint64_t>(
        std::ceil(target * static_cast<double>(capacity)));
    if (free < wanted) {
      needs.push_back({cid, wanted - free, wanted});
      totalShort += wanted - free;
    }
  }
  if (totalShort == 0) {
    co_return offered;
  }

  // What the caller holds from earlier calls is about to be freed. The
  // request does not say which class each of those is in, so every class's
  // need shrinks by the same proportion.
  const uint64_t held = std::min<uint64_t>(request.held, totalShort);
  uint64_t totalNeeded = 0;
  uint64_t totalDue = 0;
  for (auto& need : needs) {
    if (held != 0) {
      need.items -= std::min<uint64_t>(
          need.items,
          static_cast<uint64_t>(std::ceil(static_cast<double>(held) *
                                          static_cast<double>(need.items) /
                                          static_cast<double>(totalShort))));
    }
    totalNeeded += need.items;
    // A class is due once it is minItems short of its target, or as short
    // as it can get when the whole target is less than that.
    if (need.items != 0 &&
        need.items >= std::min<uint64_t>(request.minItems, need.wanted)) {
      totalDue += need.items;
    } else {
      need.items = 0;
    }
  }
  if (totalDue == 0) {
    offered.backlog = totalNeeded;
    co_return offered;
  }

  // When the classes together need more than was asked for, each gets a share
  // in proportion to its need, so one busy class does not starve the others.
  std::vector<ReadHandle> handles;
  handles.reserve(std::min<uint64_t>(request.maxItems, totalDue));
  for (const auto& need : needs) {
    if (handles.size() >= request.maxItems) {
      break;
    }
    if (need.items == 0) {
      continue;
    }
    const uint64_t share =
        totalDue <= request.maxItems
            ? need.items
            : std::max<uint64_t>(1, need.items * request.maxItems / totalDue);
    claimColdest(need.cid,
                 std::min<uint64_t>(share, request.maxItems - handles.size()),
                 handles);
  }

  offered.backlog = totalNeeded - std::min<uint64_t>(totalNeeded,
                                                     handles.size());
  offered.items.reserve(handles.size());
  for (auto& handle : handles) {
    offered.items.emplace_back(std::move(handle));
  }
  co_return offered;
}

void RAMCacheComponent::claimColdest(ClassId cid,
                                     size_t count,
                                     std::vector<ReadHandle>& out) {
  if (count == 0) {
    return;
  }
  // An insert adds to the head of the LRU under the same lock this walk of
  // its tail holds, so the walk is cut into holds of a few items each.
  const size_t perHold = candidatesPerLockHold_ == 0
                             ? count
                             : std::min(count, candidatesPerLockHold_);
  // Items somebody holds stay at the tail and every hold starts there again,
  // so a hold may look past this many of them before the class is given up
  // on for now. Close to the allocator's default eviction search limit.
  constexpr size_t kMaxStepOver = 48;
  const bool sharded = cache_->isMMContainerSharded();
  const uint32_t numShards = sharded ? cache_->config_.mmContainerShards : 1;
  const size_t maxHolds = count / perHold + numShards + 8;
  // The caller reserved room for the common case; keep the lock free of
  // allocations in the others too.
  out.reserve(out.size() + count);

  size_t remaining = count;
  // Held items the previous hold found in its way: the next one may look
  // that much further.
  size_t stepOver = 0;
  // Shards found to have nothing left to claim.
  uint64_t exhausted = 0;
  const uint64_t allShards =
      numShards >= 64 ? ~uint64_t{0} : (uint64_t{1} << numShards) - 1;
  for (size_t hold = 0; hold < maxHolds && remaining > 0; ++hold) {
    uint32_t shard = 0;
    if (sharded) {
      // As an eviction does: the older of two shards picked at random.
      shard = cache_->pickEvictionShard(defaultPool_, cid);
      while ((exhausted >> shard) & 1) {
        shard = (shard + 1) & (numShards - 1);
      }
    }
    auto& lru = cache_->getMMContainerShard(defaultPool_, cid, shard);
    const size_t want = std::min(remaining, perHold);
    const size_t look = want + stepOver;
    size_t taken = 0;
    size_t passed = 0;
    bool atEnd = false;
    uint32_t tailTime = 0;
    lru.withEvictionIterator([this, &lru, &out, &taken, &passed, &atEnd,
                              &tailTime, want, look](auto&& itr) {
      while (itr && taken < want && taken + passed < look) {
        auto* item = itr.get();
        if (item->isChainedItem() || item->hasChainedItem() ||
            item->getRefCount() != 0) {
          ++passed;
          ++itr;
          continue;
        }
        // Fails if an eviction or a slab release claimed the item first.
        auto handle =
            tryCreateHandle<ReadHandle>(*this, getRAMCacheItem(item));
        if (handle.hasError()) {
          ++passed;
          ++itr;
          continue;
        }
        // Moves the iterator on to the next item.
        lru.remove(itr);
        out.push_back(std::move(handle).value());
        ++taken;
      }
      atEnd = !itr;
      tailTime = itr ? itr->getLastAccessTime() : util::getCurrentTimeSec();
    });
    if (sharded) {
      LruAllocator::updateTailTimeHint(
          (*cache_->mmContainerShards_)[defaultPool_][cid].tailTimes[shard],
          tailTime);
    }
    remaining -= taken;
    if (taken == want) {
      stepOver = passed;
    } else if (atEnd) {
      exhausted |= uint64_t{1} << shard;
      if (exhausted == allShards) {
        break;
      }
    } else if (stepOver >= kMaxStepOver) {
      // The tail is held further than a hold may look.
      break;
    } else {
      stepOver = std::min(passed * 2 + perHold, kMaxStepOver);
    }
  }
}

void RAMCacheComponent::returnEvictionCandidates(
    std::vector<ReadHandle>&& candidates) noexcept {
  for (auto& handle : candidates) {
    if (!handle) {
      continue;
    }
    auto* item = getImplItemFromHandle(handle);
    // A claimed item is in the hash table and in no LRU. One that a remove
    // or a replace took out of the hash table since stays out of the LRU:
    // dropping the handle frees it.
    if (!item->isAccessible()) {
      continue;
    }
    auto& lru = cache_->getMMContainer(*item);
    // add() does nothing for an item that is in the LRU already (a handle
    // that was not a claim). A remove by key clears the accessible flag and
    // then takes the item out of the LRU if it finds it there; this sets the
    // LRU flag and then reads the accessible flag. Both flags live in the
    // item's one atomic word, so whichever of the two goes second sees what
    // the first did, and the item does not stay in the LRU after it has left
    // the hash table.
    if (lru.add(*item) && !item->isAccessible()) {
      lru.remove(*item);
    }
  }
  candidates.clear();
}

folly::coro::Task<Result<bool>> RAMCacheComponent::remove(Key key) {
  // calls_, hits_, and misses_ are not tracked here; CacheAllocator already
  // tracks them via stats_.numCacheRemoves and stats_.numCacheRemoveRamHits.
  // See getStats().
  auto latencyGuard = stats_->removeByKey_.latency_.start();

  bool removed = cache_->remove(key) == LruAllocator::RemoveRes::kSuccess;
  stats_->removeByKey_.throughput_.successes_.inc();
  co_return removed;
}

folly::coro::Task<UnitResult> RAMCacheComponent::remove(ReadHandle&& handle) {
  stats_->removeByHandle_.throughput_.calls_.inc();

  if (!handle) {
    stats_->removeByHandle_.throughput_.errors_.inc();
    co_return makeError(Error::Code::INVALID_ARGUMENTS,
                        "removing empty ReadHandle");
  }

  auto latencyGuard = stats_->removeByHandle_.latency_.start();
  try {
    auto* implItem = getImplItemFromHandle(handle);
    LruAllocator::ReadHandle implHandle = cache_->acquire(implItem);
    if (!implHandle) {
      XLOG(DFATAL) << "Evicting item that has an outstanding reference";
      stats_->removeByHandle_.throughput_.errors_.inc();
      co_return makeError(Error::Code::REMOVE_FAILED, "item is being evicted");
    }
    cache_->remove(implHandle);
  } catch (const std::exception& e) {
    stats_->removeByHandle_.throughput_.errors_.inc();
    co_return makeError(Error::Code::REMOVE_FAILED, e.what());
  }

  stats_->removeByHandle_.throughput_.successes_.inc();
  auto _ = std::move(handle);
  co_return folly::unit;
}

folly::coro::Task<std::vector<UnitResult>> RAMCacheComponent::removeBatch(
    std::vector<ReadHandle>& handles) {
  std::vector<UnitResult> results;
  results.reserve(handles.size());
  // Memory of the items whose last reference these handles were: handed
  // back to the allocator together, after the loop.
  std::vector<void*> memory;
  memory.reserve(handles.size());

  for (auto& handle : handles) {
    stats_->removeByHandle_.throughput_.calls_.inc();
    if (!handle) {
      stats_->removeByHandle_.throughput_.errors_.inc();
      results.push_back(makeError(Error::Code::INVALID_ARGUMENTS,
                                  "removing empty ReadHandle"));
      continue;
    }
    try {
      auto* implItem = getImplItemFromHandle(handle);
      {
        LruAllocator::ReadHandle implHandle = cache_->acquire(implItem);
        if (!implHandle) {
          XLOG(DFATAL) << "Evicting item that has an outstanding reference";
          stats_->removeByHandle_.throughput_.errors_.inc();
          results.push_back(
              makeError(Error::Code::REMOVE_FAILED, "item is being evicted"));
          continue;
        }
        cache_->remove(implHandle);
      }

      // What ~Handle does, with one difference: when this was the last
      // reference, the item is released without its memory being freed.
      // (Naming an item as the one to recycle makes the allocator do
      // everything else and leave the memory to the caller, as it does for
      // an eviction that reuses the memory.)
      auto& genericItem = getRAMCacheItem(implItem);
      const bool last = genericItem.decrementRefCount(*this);
      releaseHandle(std::move(handle));
      if (last) {
        stats_->release_.throughput_.calls_.inc();
        genericItem.~RAMCacheItem();
        cache_->releaseBackToAllocator(*implItem, RemoveContext::kNormal,
                                       /* nascent */ false,
                                       /* toRecycle */ implItem);
        memory.push_back(implItem);
        stats_->release_.throughput_.successes_.inc();
      }
      stats_->removeByHandle_.throughput_.successes_.inc();
      results.push_back(folly::unit);
    } catch (const std::exception& e) {
      stats_->removeByHandle_.throughput_.errors_.inc();
      results.push_back(makeError(Error::Code::REMOVE_FAILED, e.what()));
    }
  }

  if (!memory.empty()) {
    try {
      cache_->allocator_->freeBatch(
          folly::Range<void* const*>(memory.data(), memory.size()));
    } catch (const std::exception& e) {
      XLOG(DFATAL) << "Failed to free the memory of removed items: "
                   << e.what();
    }
  }
  co_return results;
}

RAMCacheComponent::RAMCacheComponent(
    LruAllocatorConfig&& config,
    const PersistenceConfig& persistenceConfig,
    const LatencySamplingConfig& latencySamplingConfig,
    EvictionCallback evictionCallback)
    : CacheComponentWithStats(std::move(evictionCallback),
                              latencySamplingConfig),
      cache_(getCache(
          std::move(config), persistenceConfig, makeOnEvictionCallback())),
      defaultPool_(Slab::kInvalidPoolId),
      persist_(persistenceConfig.persist()),
      lastStatsCollectionTime_(std::chrono::steady_clock::now()) {}

UnitResult RAMCacheComponent::writeBack(CacheItem& /* item */) {
  stats_->writeBack_.throughput_.calls_.inc();
  /* no-op, writing to the RAM buffer is equivalent to writing back */
  stats_->writeBack_.throughput_.successes_.inc();
  return folly::unit;
}

void RAMCacheComponent::release(interface::CacheItem& item, bool inserted) {
  stats_->release_.throughput_.calls_.inc();
  auto latencyGuard = stats_->release_.latency_.start();
  auto& genericItem = reinterpret_cast<RAMCacheItem&>(item);
  auto* implItem = genericItem.item();
  // call this destructor first since genericItem is embedded in implItem
  genericItem.~RAMCacheItem();
  cache_->releaseBackToAllocator(*implItem, RemoveContext::kNormal,
                                 /* nascent */ !inserted);
  stats_->release_.throughput_.successes_.inc();
}

UnitResult RAMCacheComponent::shutdown() {
  if (persist_) {
    switch (cache_->shutDown()) {
    case LruAllocator::ShutDownStatus::kSuccess: // fall-through
    case LruAllocator::ShutDownStatus::kSavedOnlyDRAM:
      break;
    case LruAllocator::ShutDownStatus::kSavedOnlyNvmCache: // fall-through
    case LruAllocator::ShutDownStatus::kFailed:            // fall-through
    default:
      return makeError(Error::Code::SHUTDOWN_FAILED,
                       "failed to persist RAM cache state");
    }
  } else {
    // shutDown() internally calls stopWorkers() but doesn't check the return
    // value so we won't either
    cache_->stopWorkers();
  }
  return folly::unit;
}

CacheComponentStats RAMCacheComponent::getStats() const noexcept {
  CacheComponentStats stats(*stats_);

  // Populate numItems from pool stats
  stats.numItems = cache_->getPoolStats(defaultPool_).numItems();

  // Populate removeByKey throughput from CacheAllocator's counters
  auto& allocatorStats = cache_->stats();
  stats.removeByKey_.throughput_.calls_ = allocatorStats.numCacheRemoves.get();
  stats.removeByKey_.throughput_.hits_ =
      allocatorStats.numCacheRemoveRamHits.get();
  stats.removeByKey_.throughput_.misses_ =
      stats.removeByKey_.throughput_.calls_ -
      stats.removeByKey_.throughput_.hits_;

  // Populate allocate latency from CacheAllocator's counter
  stats.allocate_.latency_ = allocatorStats.allocateLatency_.estimate();

  auto now = std::chrono::steady_clock::now();
  auto prev = std::exchange(lastStatsCollectionTime_, now);
  cache_->exportStats(
      /* statPrefix */ "",
      std::chrono::duration_cast<std::chrono::seconds>(now - prev),
      [&stats](folly::StringPiece name, uint64_t value) {
        stats.extraStats_.insertCount(name.toString(), value);
      });

  return stats;
}

} // namespace facebook::cachelib::interface
