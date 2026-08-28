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

#include <folly/Random.h>
#include <folly/lang/Aligned.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <limits>
#include <mutex>
#include <vector>

#include "cachelib/allocator/Cache.h"
#include "cachelib/allocator/CacheStats.h"
#include "cachelib/allocator/Util.h"
#include "cachelib/allocator/serialize/gen-cpp2/objects_types.h"
#include "cachelib/common/CompilerUtils.h"
#include "cachelib/common/Time.h"

namespace facebook::cachelib {

// MMSampledLru: an approximate LRU without any ordered structure.
//
// The container keeps no list. Every member has a last access time in its
// hook and is registered in a flat member table (chunked array of item
// pointers; the hook stores the slot index). Adding, removing and recording
// an access are lock free (a CAS on the slot and atomic flag/time updates),
// so nothing serializes readers, writers and the evictor.
//
// Eviction candidates are found by sampling: a few random points in the
// member table are chosen and from each point the next members are read
// sequentially (prefetched), the sample is sorted by last access time and
// handed to the caller oldest first. Sampling from a dense table with runs
// keeps the cost at a couple of cache miss rounds instead of one random miss
// per sample, at the price of some age correlation between neighbours (slots
// that were filled at the same time); the number of points is configurable.
//
// Slots are claimed at random positions and the table doubles when it gets
// 3/4 full, so the members (and the free slots) are spread uniformly and
// the ages of neighbouring slots are not correlated.
//
// Because there is no lock, a candidate handed out by the iterator may have
// been removed (and its memory freed or reused) by the time the caller marks
// it. Callers must confirm a candidate after marking it exclusive with
// confirmCandidate(), which checks that the slot still points at the item
// (remove() clears the slot before the memory can be released).
//
// Membership is not serialized: the member table is rebuilt from the
// isInMMContainer() bit of every item on warm restart (restoreMember()).
class MMSampledLru {
 public:
  static const int kId;

  using Time = uint32_t;
  using SerializationType = serialization::MMSampledLruObject;
  using SerializationConfigType = serialization::MMSampledLruConfig;
  using SerializationTypeContainer = serialization::MMSampledLruCollection;

  enum LruType { NumTypes };

  struct Config {
    explicit Config(SerializationConfigType configState)
        : Config(*configState.lruRefreshTime(),
                 *configState.updateOnWrite(),
                 *configState.updateOnRead(),
                 static_cast<uint32_t>(*configState.sampleSize()),
                 static_cast<uint32_t>(*configState.samplePoints())) {}

    Config() = default;

    Config(uint32_t time, bool updateOnW, bool updateOnR)
        : Config(time, updateOnW, updateOnR, 16, 4) {}

    // @param time          the LRU refresh time in seconds. An item's access
    //                      time is only refreshed once per refresh time.
    // @param updateOnW     whether to refresh the item on write
    // @param updateOnR     whether to refresh the item on read
    // @param sampleSize    number of members sampled per eviction
    // @param samplePoints  number of random points the sample is drawn from;
    //                      each point yields sampleSize / samplePoints
    //                      consecutive members. samplePoints == sampleSize
    //                      is a fully random sample.
    Config(uint32_t time,
           bool updateOnW,
           bool updateOnR,
           uint32_t sampleSize,
           uint32_t samplePoints)
        : lruRefreshTime(time),
          updateOnWrite(updateOnW),
          updateOnRead(updateOnR),
          sampleSize(std::max<uint32_t>(1, sampleSize)),
          samplePoints(std::clamp<uint32_t>(samplePoints, 1, this->sampleSize)) {
    }

    Config(const Config& rhs) = default;
    Config(Config&& rhs) = default;
    Config& operator=(const Config& rhs) = default;
    Config& operator=(Config&& rhs) = default;

    template <typename... Args>
    void addExtraConfig(Args...) {}

    uint32_t lruRefreshTime{60};
    bool updateOnWrite{false};
    bool updateOnRead{true};
    uint32_t sampleSize{16};
    uint32_t samplePoints{4};
  };

  // per item state: last access time and the slot in the member table
  template <typename T>
  struct CACHELIB_PACKED_ATTR Hook {
    using Time = uint32_t;
    static constexpr uint32_t kNoSlot = std::numeric_limits<uint32_t>::max();

    Time getUpdateTime() const noexcept {
      return __atomic_load_n(&updateTime_, __ATOMIC_RELAXED);
    }
    void setUpdateTime(Time time) noexcept {
      __atomic_store_n(&updateTime_, time, __ATOMIC_RELAXED);
    }
    uint32_t getSlot() const noexcept {
      return __atomic_load_n(&slot_, __ATOMIC_ACQUIRE);
    }
    void setSlot(uint32_t slot) noexcept {
      __atomic_store_n(&slot_, slot, __ATOMIC_RELEASE);
    }

   private:
    Time updateTime_{0};
    uint32_t slot_{kNoSlot};
  };

  template <typename T, Hook<T> T::* HookPtr>
  struct Container {
   private:
    using Time = typename Hook<T>::Time;
    using PtrCompressor = typename T::PtrCompressor;
    using RefFlags = typename T::Flags;
    using Slot = std::atomic<T*>;

    // chunk k holds kBaseChunkSize << k slots, so that the capacity doubles
    // on every growth and the table stays between 3/8 and 3/4 full
    static constexpr uint32_t kBaseChunkBits = 12;
    static constexpr uint32_t kBaseChunkSize = 1u << kBaseChunkBits;
    static constexpr uint32_t kMaxChunks = 20;
    static constexpr uint32_t kNoSlot = Hook<T>::kNoSlot;

   public:
    // the allocator must confirm candidates after marking them (see above)
    static constexpr bool kNeedsCandidateConfirmation = true;
    // the allocator must rebuild the membership on warm restart
    static constexpr bool kNeedsMembershipRestore = true;

    Container() = default;
    Container(Config c, PtrCompressor compressor)
        : compressor_(std::move(compressor)), config_(std::move(c)) {
      lruRefreshTime_ = config_.lruRefreshTime;
    }
    Container(serialization::MMSampledLruObject object,
              PtrCompressor compressor);
    Container(const Container&) = delete;
    Container& operator=(const Container&) = delete;
    ~Container() {
      for (uint32_t i = 0; i < numChunks_.load(); i++) {
        delete[] chunks_[i].load();
      }
    }

    // Iterator over a fixed set of members (a sample, or the whole
    // membership). Supports the subset of the DList iterator interface that
    // CacheAllocator and the tests use.
    class Iterator {
     public:
      Iterator() = default;
      explicit Iterator(std::vector<T*> nodes) : nodes_(std::move(nodes)) {}
      Iterator(const Iterator&) = default;
      Iterator& operator=(const Iterator&) = default;
      Iterator(Iterator&&) noexcept = default;
      Iterator& operator=(Iterator&&) noexcept = default;
      virtual ~Iterator() = default;

      Iterator& operator++() noexcept {
        if (pos_ < nodes_.size()) {
          ++pos_;
        }
        return *this;
      }
      T* operator->() const noexcept { return get(); }
      T& operator*() const noexcept { return *get(); }
      explicit operator bool() const noexcept { return pos_ < nodes_.size(); }
      T* get() const noexcept {
        return pos_ < nodes_.size() ? nodes_[pos_] : nullptr;
      }
      void reset() noexcept { pos_ = nodes_.size(); }
      void resetToBegin() noexcept { pos_ = 0; }

     private:
      std::vector<T*> nodes_;
      size_t pos_{0};
    };

    // Same as Iterator; kept for interface compatibility with the list
    // based containers (there is no lock to hold).
    class LockedIterator : public Iterator {
     public:
      using Iterator::Iterator;
      LockedIterator(const LockedIterator&) = delete;
      LockedIterator& operator=(const LockedIterator&) = delete;
      LockedIterator(LockedIterator&&) noexcept = default;
      void destroy() { Iterator::reset(); }
    };

    // records an access: refreshes the item's access time at most once per
    // lruRefreshTime. Lock free.
    bool recordAccess(T& node, AccessMode mode) noexcept;

    // adds the node to the container. Lock free.
    bool add(T& node) noexcept;

    template <typename It>
    uint32_t addBatch(It begin, It end) noexcept {
      uint32_t added = 0;
      for (auto itr = begin; itr != end; ++itr) {
        if (add(**itr)) {
          added++;
        }
      }
      return added;
    }

    // removes the node from the container. Returns false if the node was
    // not a member. Only one of concurrent removers succeeds.
    bool remove(T& node) noexcept;

    // removes the node the iterator points at and advances it
    void remove(Iterator& it) noexcept;

    // replaces oldNode by newNode in place, keeping its access time
    bool replace(T& oldNode, T& newNode) noexcept;

    // iterator over every member (in member table order, not by age). For
    // tests and tooling; eviction uses withEvictionIterator().
    LockedIterator getEvictionIterator() const noexcept;

    // runs fun with an iterator over a sample of members, oldest first
    template <typename F>
    void withEvictionIterator(F&& fun);

    // runs fun with an iterator over a sample of members, youngest first
    template <typename F>
    void withPromotionIterator(F&& fun);

    // there is no container lock; the callers that used the lock to check
    // membership before marking an item rely on the mark CAS requiring the
    // in-container bit
    template <typename F>
    void withContainerLock(F&& fun) {
      fun();
    }

    // true if the node is still registered in the member table. To be called
    // by evictors after marking a sampled candidate exclusive.
    bool confirmCandidate(const T& node) const noexcept {
      const auto slot = (node.*HookPtr).getSlot();
      return slot != kNoSlot && slot < capacity() &&
             slotAt(slot).load(std::memory_order_acquire) == &node;
    }

    // registers a node that is already marked as being in the container
    // (warm restart)
    void restoreMember(T& node) noexcept;

    Config getConfig() const { return config_; }
    void setConfig(const Config& newConfig) {
      config_ = newConfig;
      lruRefreshTime_ = config_.lruRefreshTime;
    }

    bool isEmpty() const noexcept { return size() == 0; }
    size_t size() const noexcept {
      size_t total = 0;
      const auto n = numChunks_.load(std::memory_order_acquire);
      for (uint32_t k = 0; k < n; k++) {
        total += chunkSize_[k]->load(std::memory_order_relaxed);
      }
      return total;
    }

    // sampling statistics, for tuning
    struct SampleStats {
      uint64_t capacity{0};
      uint64_t numSamples{0};
      uint64_t numFallbackScans{0};
      uint64_t slotsScanned{0};
      uint64_t membersFound{0};
    };
    SampleStats getSampleStats() const noexcept {
      return {capacity(), numSamples_->load(std::memory_order_relaxed),
              numFallbackScans_->load(std::memory_order_relaxed),
              slotsScanned_->load(std::memory_order_relaxed),
              membersFound_->load(std::memory_order_relaxed)};
    }

    // estimated from a sample
    EvictionAgeStat getEvictionAgeStat(uint64_t projectedLength) const noexcept;

    serialization::MMSampledLruObject saveState() const noexcept;

    MMContainerStat getStats() const noexcept;

    static LruType getLruType(const T& /* node */) noexcept {
      return LruType{};
    }

   private:
    static Time getUpdateTime(const T& node) noexcept {
      return (node.*HookPtr).getUpdateTime();
    }
    static void setUpdateTime(T& node, Time time) noexcept {
      (node.*HookPtr).setUpdateTime(time);
    }
    void markAccessed(T& node) noexcept {
      node.template setFlag<RefFlags::kMMFlag1>();
    }
    void unmarkAccessed(T& node) noexcept {
      node.template unSetFlag<RefFlags::kMMFlag1>();
    }
    bool isAccessed(const T& node) const noexcept {
      return node.template isFlagSet<RefFlags::kMMFlag1>();
    }

    static constexpr uint32_t capacityForChunks(uint32_t n) noexcept {
      return n == 0 ? 0 : (kBaseChunkSize << n) - kBaseChunkSize;
    }
    static uint32_t chunkOf(uint32_t idx) noexcept {
      return 31 - __builtin_clz((idx >> kBaseChunkBits) + 1);
    }
    uint32_t capacity() const noexcept {
      return capacityForChunks(numChunks_.load(std::memory_order_acquire));
    }
    Slot& slotAt(uint32_t idx) const noexcept {
      // chunk k covers [kBaseChunkSize * (2^k - 1), kBaseChunkSize * (2^(k+1) - 1))
      const uint32_t k = chunkOf(idx);
      const uint32_t offset = idx - capacityForChunks(k);
      return chunks_[k].load(std::memory_order_acquire)[offset];
    }
    // makes sure the table is at most 3/4 full after one more member
    void ensureCapacity();
    // claims a free slot for the node and returns its index
    uint32_t claimSlot(T& node);

    // draws up to config_.sampleSize distinct members; oldestFirst orders the
    // result by access time ascending, otherwise descending
    std::vector<T*> sample(uint32_t sampleSize,
                           uint32_t samplePoints,
                           bool oldestFirst) const;
    std::vector<T*> allMembers() const;

    const PtrCompressor compressor_{};
    Config config_{};
    std::atomic<uint32_t> lruRefreshTime_{60};

    // member table
    std::array<std::atomic<Slot*>, kMaxChunks> chunks_{};
    // members per chunk; the sample points are drawn in proportion to them
    // so that older, denser chunks are not under-sampled after a growth
    std::array<folly::cacheline_aligned<std::atomic<int64_t>>, kMaxChunks>
        chunkSize_{};
    std::atomic<uint32_t> numChunks_{0};
    std::mutex growMutex_;
    mutable folly::cacheline_aligned<std::atomic<uint64_t>> numSamples_{};
    mutable folly::cacheline_aligned<std::atomic<uint64_t>> numFallbackScans_{};
    mutable folly::cacheline_aligned<std::atomic<uint64_t>> slotsScanned_{};
    mutable folly::cacheline_aligned<std::atomic<uint64_t>> membersFound_{};
  };
};

/* Container Interface Implementation */
template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
MMSampledLru::Container<T, HookPtr>::Container(
    serialization::MMSampledLruObject object, PtrCompressor compressor)
    : compressor_(std::move(compressor)), config_(*object.config()) {
  lruRefreshTime_ = config_.lruRefreshTime;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
void MMSampledLru::Container<T, HookPtr>::ensureCapacity() {
  const auto needed = size() + 1;
  if (needed * 4 <= static_cast<size_t>(capacity()) * 3) {
    return;
  }
  std::lock_guard<std::mutex> l(growMutex_);
  while (needed * 4 > static_cast<size_t>(capacity()) * 3) {
    const auto n = numChunks_.load(std::memory_order_acquire);
    if (n >= kMaxChunks) {
      throw std::runtime_error("MMSampledLru: member table is full");
    }
    chunks_[n].store(new Slot[kBaseChunkSize << n](),
                     std::memory_order_release);
    numChunks_.store(n + 1, std::memory_order_release);
  }
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
uint32_t MMSampledLru::Container<T, HookPtr>::claimSlot(T& node) {
  while (true) {
    ensureCapacity();
    const auto cap = capacity();
    // random slots keep the free space (and the ages of neighbouring
    // members) spread uniformly over the table; at most 3/4 of the slots
    // are used so a few tries are enough
    for (uint32_t tries = 0; tries < 64; tries++) {
      const auto idx = folly::Random::rand32(cap);
      T* expected = nullptr;
      if (slotAt(idx).compare_exchange_strong(expected, &node,
                                              std::memory_order_acq_rel)) {
        return idx;
      }
    }
  }
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
bool MMSampledLru::Container<T, HookPtr>::add(T& node) noexcept {
  if (node.isInMMContainer()) {
    return false;
  }
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  const auto idx = claimSlot(node);
  (node.*HookPtr).setSlot(idx);
  setUpdateTime(node, currTime);
  unmarkAccessed(node);
  node.markInMMContainer();
  chunkSize_[chunkOf(idx)]->fetch_add(1, std::memory_order_relaxed);
  return true;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
void MMSampledLru::Container<T, HookPtr>::restoreMember(T& node) noexcept {
  XDCHECK(node.isInMMContainer());
  const auto idx = claimSlot(node);
  (node.*HookPtr).setSlot(idx);
  chunkSize_[chunkOf(idx)]->fetch_add(1, std::memory_order_relaxed);
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
bool MMSampledLru::Container<T, HookPtr>::remove(T& node) noexcept {
  const auto idx = (node.*HookPtr).getSlot();
  if (idx == kNoSlot || idx >= capacity()) {
    return false;
  }
  T* expected = &node;
  if (!slotAt(idx).compare_exchange_strong(expected, nullptr,
                                           std::memory_order_acq_rel)) {
    return false;
  }
  node.unmarkInMMContainer();
  (node.*HookPtr).setSlot(kNoSlot);
  chunkSize_[chunkOf(idx)]->fetch_sub(1, std::memory_order_relaxed);
  return true;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
void MMSampledLru::Container<T, HookPtr>::remove(Iterator& it) noexcept {
  T* node = it.get();
  ++it;
  if (node) {
    remove(*node);
  }
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
bool MMSampledLru::Container<T, HookPtr>::replace(T& oldNode,
                                                  T& newNode) noexcept {
  if (newNode.isInMMContainer()) {
    return false;
  }
  const auto idx = (oldNode.*HookPtr).getSlot();
  if (idx == kNoSlot || idx >= capacity()) {
    return false;
  }
  const auto updateTime = getUpdateTime(oldNode);
  const bool accessed = isAccessed(oldNode);
  (newNode.*HookPtr).setSlot(idx);
  setUpdateTime(newNode, updateTime);
  if (accessed) {
    markAccessed(newNode);
  } else {
    unmarkAccessed(newNode);
  }
  T* expected = &oldNode;
  if (!slotAt(idx).compare_exchange_strong(expected, &newNode,
                                           std::memory_order_acq_rel)) {
    (newNode.*HookPtr).setSlot(kNoSlot);
    return false;
  }
  newNode.markInMMContainer();
  oldNode.unmarkInMMContainer();
  (oldNode.*HookPtr).setSlot(kNoSlot);
  return true;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
bool MMSampledLru::Container<T, HookPtr>::recordAccess(
    T& node, AccessMode mode) noexcept {
  if ((mode == AccessMode::kWrite && !config_.updateOnWrite) ||
      (mode == AccessMode::kRead && !config_.updateOnRead)) {
    return false;
  }
  if (!node.isInMMContainer()) {
    return false;
  }
  const auto curr = static_cast<Time>(util::getCurrentTimeSec());
  if (!isAccessed(node) ||
      curr >= getUpdateTime(node) +
                  lruRefreshTime_.load(std::memory_order_relaxed)) {
    markAccessed(node);
    setUpdateTime(node, curr);
    return true;
  }
  return false;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
std::vector<T*> MMSampledLru::Container<T, HookPtr>::sample(
    uint32_t sampleSize, uint32_t samplePoints, bool oldestFirst) const {
  std::vector<T*> nodes;
  const auto cap = capacity();
  if (cap == 0 || size() == 0) {
    return nodes;
  }
  samplePoints = std::clamp<uint32_t>(samplePoints, 1, sampleSize);
  const uint32_t runLength = (sampleSize + samplePoints - 1) / samplePoints;
  const uint32_t range = cap;
  // the table is at least 3/8 full once it has grown; bound the scan for
  // the small, sparse tables
  const uint32_t maxScan = std::min<uint32_t>(range, std::max<uint32_t>(
                                                         runLength * 8, 256));
  // pick the point's chunk in proportion to its members: right after a
  // growth the new chunk covers half the slots but holds few (young) items
  const auto numChunks = numChunks_.load(std::memory_order_acquire);
  std::array<int64_t, kMaxChunks> cumulative{};
  int64_t members = 0;
  for (uint32_t k = 0; k < numChunks; k++) {
    members += std::max<int64_t>(0, chunkSize_[k]->load(std::memory_order_relaxed));
    cumulative[k] = members;
  }
  auto randomPoint = [&]() -> uint32_t {
    if (members <= 0) {
      return folly::Random::rand32(range);
    }
    const auto r = static_cast<int64_t>(folly::Random::rand64(members));
    uint32_t k = 0;
    while (k + 1 < numChunks && cumulative[k] <= r) {
      k++;
    }
    return capacityForChunks(k) + folly::Random::rand32(kBaseChunkSize << k);
  };
  nodes.reserve(sampleSize);
  uint64_t totalScanned = 0;
  auto scanFrom = [&](uint32_t idx, uint32_t limit, uint32_t want) {
    uint32_t found = 0;
    uint32_t scanned = 0;
    for (; scanned < limit && found < want;
         scanned++, idx = (idx + 1 == range ? 0 : idx + 1)) {
      T* node = slotAt(idx).load(std::memory_order_acquire);
      if (node == nullptr) {
        continue;
      }
      // the items are only touched after the whole sample was collected
      __builtin_prefetch(node, 0, 0);
      nodes.push_back(node);
      found++;
    }
    totalScanned += scanned;
  };
  for (uint32_t p = 0; p < samplePoints && nodes.size() < sampleSize; p++) {
    scanFrom(randomPoint(), maxScan, runLength);
  }
  if (nodes.empty() && size() > 0) {
    // very sparse table: scan it all from a random point
    numFallbackScans_->fetch_add(1, std::memory_order_relaxed);
    scanFrom(folly::Random::rand32(range), range, sampleSize);
  }
  numSamples_->fetch_add(1, std::memory_order_relaxed);
  slotsScanned_->fetch_add(totalScanned, std::memory_order_relaxed);
  membersFound_->fetch_add(nodes.size(), std::memory_order_relaxed);
  // the runs may overlap
  std::sort(nodes.begin(), nodes.end());
  nodes.erase(std::unique(nodes.begin(), nodes.end()), nodes.end());
  // a member may have been removed since its slot was read; the memory is
  // still mapped so reading the flag and time is safe, the value may be stale
  std::vector<std::pair<Time, T*>> aged;
  aged.reserve(nodes.size());
  for (T* node : nodes) {
    if (node->isInMMContainer()) {
      aged.emplace_back(getUpdateTime(*node), node);
    }
  }
  if (oldestFirst) {
    std::sort(aged.begin(), aged.end());
  } else {
    std::sort(aged.begin(), aged.end(), std::greater<>());
  }
  nodes.clear();
  for (const auto& [time, node] : aged) {
    nodes.push_back(node);
  }
  return nodes;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
std::vector<T*> MMSampledLru::Container<T, HookPtr>::allMembers() const {
  std::vector<T*> nodes;
  const auto cap = capacity();
  nodes.reserve(size());
  for (uint32_t idx = 0; idx < cap; idx++) {
    if (T* node = slotAt(idx).load(std::memory_order_acquire)) {
      nodes.push_back(node);
    }
  }
  return nodes;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
typename MMSampledLru::Container<T, HookPtr>::LockedIterator
MMSampledLru::Container<T, HookPtr>::getEvictionIterator() const noexcept {
  return LockedIterator{allMembers()};
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
template <typename F>
void MMSampledLru::Container<T, HookPtr>::withEvictionIterator(F&& fun) {
  Iterator it{sample(config_.sampleSize, config_.samplePoints, true)};
  fun(std::move(it));
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
template <typename F>
void MMSampledLru::Container<T, HookPtr>::withPromotionIterator(F&& fun) {
  Iterator it{sample(config_.sampleSize, config_.samplePoints, false)};
  fun(std::move(it));
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
EvictionAgeStat MMSampledLru::Container<T, HookPtr>::getEvictionAgeStat(
    uint64_t projectedLength) const noexcept {
  EvictionAgeStat stat{};
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  // a larger sample than for eviction, the estimate is used for rebalancing
  auto nodes = sample(64, 8, true);
  stat.warmQueueStat.size = size();
  if (nodes.empty()) {
    return stat;
  }
  stat.warmQueueStat.oldestElementAge = currTime - getUpdateTime(*nodes.front());
  // the projectedLength-th oldest member, scaled to the sample
  const auto n = size();
  size_t idx = n == 0 ? 0
                      : std::min<size_t>(nodes.size() - 1,
                                         projectedLength * nodes.size() / n);
  stat.warmQueueStat.projectedAge = currTime - getUpdateTime(*nodes[idx]);
  return stat;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
serialization::MMSampledLruObject
MMSampledLru::Container<T, HookPtr>::saveState() const noexcept {
  serialization::MMSampledLruConfig configObject;
  *configObject.lruRefreshTime() =
      lruRefreshTime_.load(std::memory_order_relaxed);
  *configObject.updateOnWrite() = config_.updateOnWrite;
  *configObject.updateOnRead() = config_.updateOnRead;
  *configObject.sampleSize() = config_.sampleSize;
  *configObject.samplePoints() = config_.samplePoints;
  serialization::MMSampledLruObject object;
  *object.config() = configObject;
  *object.size() = size();
  return object;
}

template <typename T, MMSampledLru::Hook<T> T::* HookPtr>
MMContainerStat MMSampledLru::Container<T, HookPtr>::getStats()
    const noexcept {
  auto nodes = sample(32, 4, true);
  return {size(),
          nodes.empty() ? 0 : getUpdateTime(*nodes.front()),
          lruRefreshTime_.load(std::memory_order_relaxed),
          0,
          0,
          0,
          0};
}

} // namespace facebook::cachelib
