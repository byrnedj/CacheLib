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

#include <folly/logging/xlog.h>
#include <folly/synchronization/Rcu.h>

#include <functional>

#include <atomic>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "cachelib/allocator/Cache.h"
#include "cachelib/allocator/CacheStats.h"
#include "cachelib/allocator/Util.h"
#include "cachelib/allocator/memory/Slab.h"
#include "cachelib/allocator/serialize/gen-cpp2/objects_types.h"
#include "cachelib/common/CompilerUtils.h"
#include "cachelib/common/Time.h"

namespace facebook::cachelib {

// MMSlabFifo: eviction at slab granularity.
//
// The container keeps no per item order. Every slab of the allocation class
// has a small state record (live items, accesses, birth sequence); items are
// tracked only by which slab they live in. The victim is the oldest slab
// (FIFO by the time it started filling), with a CLOCK style second chance:
// a slab whose items were accessed enough since it was filled is renewed
// once instead of being evicted.
//
// Two ways of evicting from the victim slab:
//  - the foreground iterates the live items of the victim slab through the
//    usual withEvictionIterator() interface and evicts them one at a time
//    (the freed memory is recycled by the allocation that needed it);
//  - the background mover takes the whole slab through the allocator's slab
//    release (slabToRelease() / slabReleased()): while the slab is being
//    released it is "moving", frees from it are diverted by the allocator
//    into the release map, the foreground victim is the next oldest slab,
//    and writers that reach an item of the moving slab through findToWrite()
//    get a copy of the item in another slab (copy on write) instead of a
//    reference the release would have to wait for.
//
// add(), remove() and recordAccess() are lock free (a counter on the slab
// state); the slab map is RCU protected and only changes when a slab is
// first used by the class. The item hook is 4 bytes (last access time).
//
// Membership is not serialized: it is rebuilt from the items' in-container
// bit on warm restart (restoreMember()).
class MMSlabFifo {
 public:
  static const int kId;

  using Time = uint32_t;
  using SerializationType = serialization::MMSlabFifoObject;
  using SerializationConfigType = serialization::MMSlabFifoConfig;
  using SerializationTypeContainer = serialization::MMSlabFifoCollection;

  enum LruType { NumTypes };

  struct Config {
    explicit Config(SerializationConfigType configState)
        : Config(*configState.lruRefreshTime(),
                 *configState.updateOnWrite(),
                 *configState.updateOnRead(),
                 *configState.secondChance(),
                 *configState.secondChanceFraction()) {}

    Config() = default;

    Config(uint32_t time, bool updateOnW, bool updateOnR)
        : Config(time, updateOnW, updateOnR, true, 0.5) {}

    // @param time            the LRU refresh time in seconds: an item's
    //                        access time is refreshed once per refresh time
    // @param updateOnW       whether writes count as accesses
    // @param updateOnR       whether reads count as accesses
    // @param secondChance    whether a slab that was accessed a lot since
    //                        it filled up is renewed once instead of being
    //                        evicted
    // @param fraction        accessed items / live items above which a
    //                        slab is renewed
    Config(uint32_t time,
           bool updateOnW,
           bool updateOnR,
           bool secondChance,
           double fraction)
        : lruRefreshTime(time),
          updateOnWrite(updateOnW),
          updateOnRead(updateOnR),
          secondChance(secondChance),
          secondChanceFraction(fraction) {}

    Config(const Config& rhs) = default;
    Config(Config&& rhs) = default;
    Config& operator=(const Config& rhs) = default;
    Config& operator=(Config&& rhs) = default;

    template <typename... Args>
    void addExtraConfig(Args...) {}

    uint32_t lruRefreshTime{60};
    bool updateOnWrite{false};
    bool updateOnRead{true};
    bool secondChance{true};
    double secondChanceFraction{0.5};

    // geometry of the allocation class, set by the allocator when the
    // container is created (tests set it explicitly)
    uint32_t allocSize{0};
    uint32_t allocsPerSlab{0};
  };

  template <typename T>
  struct CACHELIB_PACKED_ATTR Hook {
    using Time = uint32_t;
    Time getUpdateTime() const noexcept {
      return __atomic_load_n(&updateTime_, __ATOMIC_RELAXED);
    }
    void setUpdateTime(Time time) noexcept {
      __atomic_store_n(&updateTime_, time, __ATOMIC_RELAXED);
    }

   private:
    Time updateTime_{0};
  };

  template <typename T, Hook<T> T::* HookPtr>
  struct Container {
   private:
    using Time = typename Hook<T>::Time;
    using PtrCompressor = typename T::PtrCompressor;
    using RefFlags = typename T::Flags;

    struct SlabState {
      explicit SlabState(uintptr_t b, uint64_t s) : base(b), seq(s) {}
      const uintptr_t base;
      std::atomic<int64_t> live{0};
      std::atomic<int64_t> accessed{0};
      // birth order: the sequence number when the slab started filling
      std::atomic<uint64_t> seq;
      // being released by the allocator (see slabToRelease())
      std::atomic<bool> moving{false};
      // foreground evictors currently iterating the slab; such a slab is
      // not handed out for release
      std::atomic<int32_t> pinned{0};
      // got its second chance already
      std::atomic<bool> renewed{false};
    };
    using Map = std::unordered_map<uintptr_t, SlabState*>;

   public:
    static constexpr bool kNeedsCandidateConfirmation = true;
    static constexpr bool kNeedsMembershipRestore = true;
    // the allocator may evict whole slabs through slabToRelease()
    static constexpr bool kHasSlabEviction = true;

    Container() = default;
    Container(Config c, PtrCompressor compressor)
        : compressor_(std::move(compressor)),
          config_(std::move(c)),
          map_(new Map()) {
      lruRefreshTime_ = config_.lruRefreshTime;
    }
    Container(serialization::MMSlabFifoObject object, PtrCompressor compressor);
    Container(const Container&) = delete;
    Container& operator=(const Container&) = delete;
    ~Container() {
      const Map* m = map_.load();
      for (auto& [base, state] : *m) {
        delete state;
      }
      delete m;
    }

    // Iterates either the live items of one slab (slot by slot) or a fixed
    // list of items.
    class Iterator {
     public:
      Iterator() = default;
      explicit Iterator(std::vector<T*> nodes) : nodes_(std::move(nodes)) {}
      Iterator(uintptr_t base, uint32_t allocSize, uint32_t numSlots)
          : base_(base), allocSize_(allocSize), numSlots_(numSlots) {
        settle();
      }
      Iterator(const Iterator&) = default;
      Iterator& operator=(const Iterator&) = default;
      Iterator(Iterator&&) noexcept = default;
      Iterator& operator=(Iterator&&) noexcept = default;
      virtual ~Iterator() = default;

      Iterator& operator++() noexcept {
        if (*this) {
          ++pos_;
          settle();
        }
        return *this;
      }
      T* operator->() const noexcept { return get(); }
      T& operator*() const noexcept { return *get(); }
      explicit operator bool() const noexcept {
        return base_ != 0 ? pos_ < numSlots_ : pos_ < nodes_.size();
      }
      T* get() const noexcept {
        if (!*this) {
          return nullptr;
        }
        return base_ != 0 ? reinterpret_cast<T*>(base_ + pos_ * allocSize_)
                          : nodes_[pos_];
      }
      void reset() noexcept { pos_ = base_ != 0 ? numSlots_ : nodes_.size(); }
      void resetToBegin() noexcept {
        pos_ = 0;
        settle();
      }

     private:
      // skip the slots that hold no member
      void settle() noexcept {
        if (base_ == 0) {
          return;
        }
        while (pos_ < numSlots_ &&
               !reinterpret_cast<T*>(base_ + pos_ * allocSize_)
                    ->isInMMContainer()) {
          ++pos_;
        }
      }
      std::vector<T*> nodes_;
      uintptr_t base_{0};
      uint32_t allocSize_{0};
      size_t numSlots_{0};
      size_t pos_{0};
    };

    class LockedIterator : public Iterator {
     public:
      using Iterator::Iterator;
      LockedIterator(const LockedIterator&) = delete;
      LockedIterator& operator=(const LockedIterator&) = delete;
      LockedIterator(LockedIterator&&) noexcept = default;
      void destroy() { Iterator::reset(); }
    };

    bool recordAccess(T& node, AccessMode mode) noexcept;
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
    bool remove(T& node) noexcept;
    void remove(Iterator& it) noexcept;
    bool replace(T& oldNode, T& newNode) noexcept;

    // every member, slab by slab (tests and tooling)
    LockedIterator getEvictionIterator() const noexcept;

    // the live items of the victim slab (oldest slab that is not being
    // released)
    template <typename F>
    void withEvictionIterator(F&& fun);

    // the live items of the youngest slab
    template <typename F>
    void withPromotionIterator(F&& fun);

    template <typename F>
    void withContainerLock(F&& fun) {
      fun();
    }

    bool confirmCandidate(const T& node) const noexcept {
      return node.isInMMContainer() && lookup(slabOf(node)) != nullptr;
    }

    // whether the slab holding the node is being released
    bool isSlabMoving(const T& node) const noexcept {
      const auto* state = lookup(slabOf(node));
      return state != nullptr && state->moving.load(std::memory_order_acquire);
    }

    // picks the victim slab for a whole slab release, marks it moving and
    // returns its base address (nullptr if there is nothing to release).
    // The caller releases the slab and reports back with slabReleased().
    void* slabToRelease() noexcept;
    // members counted in the given slab (diagnostics)
    // Keep a slab out of victim selection while items are being moved
    // into it (the slab is being filled from another tier).
    void pinSlab(void* slab) {
      getOrCreate(reinterpret_cast<uintptr_t>(slab))
          ->pinned.fetch_add(1, std::memory_order_acq_rel);
    }
    void unpinSlab(void* slab) noexcept {
      if (auto* state = lookup(reinterpret_cast<uintptr_t>(slab))) {
        state->pinned.fetch_sub(1, std::memory_order_acq_rel);
      }
    }

    int64_t liveInSlab(void* slab) const noexcept {
      const auto* state = lookup(reinterpret_cast<uintptr_t>(slab));
      return state ? state->live.load(std::memory_order_acquire) : 0;
    }
    // @param completed  whether the slab was handed back to the pool (and
    //                   therefore holds none of our items anymore)
    void slabReleased(void* slab, bool completed = true) noexcept;

    // The allocator drained the slab (all allocations freed) and is about to
    // hand it back to the pool: nothing counted for it is valid anymore.
    void slabDrained(void* slab) noexcept;

    // Optional check, installed by the allocator, that a slab still belongs
    // to this allocation class. A slab that was released to the pool and
    // re-used by another class must not be walked with our alloc size.
    // returns an empty string if the slab belongs to this class, otherwise
    // a description of who owns it (for diagnostics)
    using SlabValidator = std::function<std::string(void* slab)>;
    void setSlabValidator(SlabValidator validator) {
      validator_ = std::move(validator);
    }

    void restoreMember(T& node) noexcept;

    Config getConfig() const { return config_; }
    void setConfig(const Config& newConfig) {
      config_ = newConfig;
      lruRefreshTime_ = config_.lruRefreshTime;
    }

    bool isEmpty() const noexcept { return size() == 0; }
    size_t size() const noexcept;
    size_t numSlabs() const noexcept;

    EvictionAgeStat getEvictionAgeStat(uint64_t projectedLength) const noexcept;
    serialization::MMSlabFifoObject saveState() const noexcept;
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
    static void markAccessed(T& node) noexcept {
      node.template setFlag<RefFlags::kMMFlag1>();
    }
    static void unmarkAccessed(T& node) noexcept {
      node.template unSetFlag<RefFlags::kMMFlag1>();
    }
    static bool isAccessed(const T& node) noexcept {
      return node.template isFlagSet<RefFlags::kMMFlag1>();
    }
    static uintptr_t slabOf(const T& node) noexcept {
      return reinterpret_cast<uintptr_t>(&node) &
             ~static_cast<uintptr_t>(Slab::kSize - 1);
    }

    SlabState* lookup(uintptr_t base) const noexcept {
      std::scoped_lock<folly::rcu_domain> guard(folly::rcu_default_domain());
      const Map* m = map_.load(std::memory_order_acquire);
      auto it = m->find(base);
      return it == m->end() ? nullptr : it->second;
    }
    SlabState* getOrCreate(uintptr_t base);
    // snapshot of the slab states
    std::vector<SlabState*> states() const;
    // the oldest slab with live items that is not being released, applying
    // the second chance; nullptr if there is none
    SlabState* pickVictim() noexcept;
    SlabState* currentVictim() noexcept;
    Iterator slabIterator(const SlabState* state) const noexcept {
      return Iterator(state->base, config_.allocSize, config_.allocsPerSlab);
    }
    // oldest access time among the live items of a slab (0 if none)
    Time oldestTime(const SlabState* state) const noexcept;

    const PtrCompressor compressor_{};
    Config config_{};
    std::atomic<uint32_t> lruRefreshTime_{60};
    std::atomic<const Map*> map_{nullptr};
    std::mutex mapMutex_;
    std::atomic<uint64_t> seq_{0};
    std::atomic<SlabState*> victim_{nullptr};
    SlabValidator validator_;
  };
};

/* Container Interface Implementation */
template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
MMSlabFifo::Container<T, HookPtr>::Container(
    serialization::MMSlabFifoObject object, PtrCompressor compressor)
    : compressor_(std::move(compressor)),
      config_(*object.config()),
      map_(new Map()) {
  lruRefreshTime_ = config_.lruRefreshTime;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
typename MMSlabFifo::Container<T, HookPtr>::SlabState*
MMSlabFifo::Container<T, HookPtr>::getOrCreate(uintptr_t base) {
  if (auto* state = lookup(base)) {
    return state;
  }
  std::lock_guard<std::mutex> l(mapMutex_);
  const Map* old = map_.load(std::memory_order_acquire);
  auto it = old->find(base);
  if (it != old->end()) {
    return it->second;
  }
  auto* state = new SlabState(base, ++seq_);
  auto* next = new Map(*old);
  next->emplace(base, state);
  map_.store(next, std::memory_order_release);
  folly::rcu_retire(old);
  return state;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
std::vector<typename MMSlabFifo::Container<T, HookPtr>::SlabState*>
MMSlabFifo::Container<T, HookPtr>::states() const {
  std::vector<SlabState*> out;
  std::scoped_lock<folly::rcu_domain> guard(folly::rcu_default_domain());
  const Map* m = map_.load(std::memory_order_acquire);
  out.reserve(m->size());
  for (const auto& [base, state] : *m) {
    out.push_back(state);
  }
  return out;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
bool MMSlabFifo::Container<T, HookPtr>::add(T& node) noexcept {
  if (node.isInMMContainer()) {
    return false;
  }
  auto* state = getOrCreate(slabOf(node));
  if (state->live.fetch_add(1, std::memory_order_acq_rel) == 0) {
    // the slab starts (re)filling: it is the youngest now
    state->seq.store(++seq_, std::memory_order_relaxed);
    state->renewed.store(false, std::memory_order_relaxed);
    state->accessed.store(0, std::memory_order_relaxed);
  }
  setUpdateTime(node, static_cast<Time>(util::getCurrentTimeSec()));
  unmarkAccessed(node);
  node.markInMMContainer();
  return true;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
void MMSlabFifo::Container<T, HookPtr>::restoreMember(T& node) noexcept {
  XDCHECK(node.isInMMContainer());
  auto* state = getOrCreate(slabOf(node));
  state->live.fetch_add(1, std::memory_order_acq_rel);
  if (isAccessed(node)) {
    state->accessed.fetch_add(1, std::memory_order_relaxed);
  }
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
bool MMSlabFifo::Container<T, HookPtr>::remove(T& node) noexcept {
  if (!node.isInMMContainer()) {
    return false;
  }
  node.unmarkInMMContainer();
  if (auto* state = lookup(slabOf(node))) {
    if (isAccessed(node)) {
      state->accessed.fetch_sub(1, std::memory_order_relaxed);
    }
    state->live.fetch_sub(1, std::memory_order_acq_rel);
  }
  return true;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
void MMSlabFifo::Container<T, HookPtr>::remove(Iterator& it) noexcept {
  T* node = it.get();
  ++it;
  if (node) {
    remove(*node);
  }
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
bool MMSlabFifo::Container<T, HookPtr>::replace(T& oldNode,
                                                T& newNode) noexcept {
  if (!oldNode.isInMMContainer() || newNode.isInMMContainer()) {
    return false;
  }
  const auto updateTime = getUpdateTime(oldNode);
  const bool accessed = isAccessed(oldNode);
  remove(oldNode);
  auto* state = getOrCreate(slabOf(newNode));
  if (state->live.fetch_add(1, std::memory_order_acq_rel) == 0) {
    state->seq.store(++seq_, std::memory_order_relaxed);
    state->renewed.store(false, std::memory_order_relaxed);
    state->accessed.store(0, std::memory_order_relaxed);
  }
  setUpdateTime(newNode, updateTime);
  if (accessed) {
    markAccessed(newNode);
    state->accessed.fetch_add(1, std::memory_order_relaxed);
  } else {
    unmarkAccessed(newNode);
  }
  newNode.markInMMContainer();
  return true;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
bool MMSlabFifo::Container<T, HookPtr>::recordAccess(T& node,
                                                     AccessMode mode) noexcept {
  if ((mode == AccessMode::kWrite && !config_.updateOnWrite) ||
      (mode == AccessMode::kRead && !config_.updateOnRead)) {
    return false;
  }
  if (!node.isInMMContainer()) {
    return false;
  }
  const auto curr = static_cast<Time>(util::getCurrentTimeSec());
  if (!isAccessed(node)) {
    markAccessed(node);
    setUpdateTime(node, curr);
    if (auto* state = lookup(slabOf(node))) {
      state->accessed.fetch_add(1, std::memory_order_relaxed);
    }
    return true;
  }
  if (curr >= getUpdateTime(node) +
                  lruRefreshTime_.load(std::memory_order_relaxed)) {
    setUpdateTime(node, curr);
    return true;
  }
  return false;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
typename MMSlabFifo::Container<T, HookPtr>::SlabState*
MMSlabFifo::Container<T, HookPtr>::pickVictim() noexcept {
  SlabState* best = nullptr;
  uint64_t bestSeq = std::numeric_limits<uint64_t>::max();
  for (auto* state : states()) {
    const auto live = state->live.load(std::memory_order_acquire);
    if (live <= 0 || state->moving.load(std::memory_order_acquire) ||
        state->pinned.load(std::memory_order_acquire) > 0) {
      continue;
    }
    if (config_.secondChance && !state->renewed.load(std::memory_order_relaxed) &&
        static_cast<double>(state->accessed.load(std::memory_order_relaxed)) >=
            config_.secondChanceFraction * static_cast<double>(live)) {
      // a slab that was used a lot since it filled up gets one more round
      state->renewed.store(true, std::memory_order_relaxed);
      state->accessed.store(0, std::memory_order_relaxed);
      state->seq.store(++seq_, std::memory_order_relaxed);
      continue;
    }
    const auto seq = state->seq.load(std::memory_order_relaxed);
    if (seq < bestSeq) {
      bestSeq = seq;
      best = state;
    }
  }
  return best;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
typename MMSlabFifo::Container<T, HookPtr>::SlabState*
MMSlabFifo::Container<T, HookPtr>::currentVictim() noexcept {
  auto* state = victim_.load(std::memory_order_acquire);
  std::string owner;
  auto valid = [&](SlabState* st) {
    if (st == nullptr || st->live.load(std::memory_order_acquire) <= 0 ||
        st->moving.load(std::memory_order_acquire)) {
      return false;
    }
    if (!validator_) {
      return true;
    }
    owner = validator_(reinterpret_cast<void*>(st->base));
    return owner.empty();
  };
  if (valid(state)) {
    return state;
  }
  for (int attempt = 0; attempt < 8; attempt++) {
    state = pickVictim();
    if (state == nullptr || valid(state)) {
      break;
    }
    // the slab is not ours (anymore), or a release just started on it
    state = nullptr;
  }
  victim_.store(state, std::memory_order_release);
  return state;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
void* MMSlabFifo::Container<T, HookPtr>::slabToRelease() noexcept {
  for (int attempt = 0; attempt < 4; attempt++) {
    auto* state = pickVictim();
    if (state == nullptr) {
      return nullptr;
    }
    bool expected = false;
    if (!state->moving.compare_exchange_strong(expected, true,
                                               std::memory_order_acq_rel)) {
      continue;
    }
    // the foreground picks another slab from now on; if it is iterating
    // this one right now, leave it alone and try the next
    if (victim_.load(std::memory_order_acquire) == state) {
      victim_.store(nullptr, std::memory_order_release);
    }
    if (state->pinned.load(std::memory_order_acquire) > 0) {
      state->moving.store(false, std::memory_order_release);
      continue;
    }
    return reinterpret_cast<void*>(state->base);
  }
  return nullptr;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
void MMSlabFifo::Container<T, HookPtr>::slabReleased(void* slab,
                                                     bool completed) noexcept {
  if (auto* state = lookup(reinterpret_cast<uintptr_t>(slab))) {
    // the count is not touched here: on a completed release the slab may
    // already have been re-acquired and refilled (see slabDrained())
    (void)completed;
    state->moving.store(false, std::memory_order_release);
  }
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
void MMSlabFifo::Container<T, HookPtr>::slabDrained(void* slab) noexcept {
  if (auto* state = lookup(reinterpret_cast<uintptr_t>(slab))) {
    state->live.store(0, std::memory_order_release);
    state->accessed.store(0, std::memory_order_relaxed);
    state->renewed.store(false, std::memory_order_relaxed);
  }
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
typename MMSlabFifo::Container<T, HookPtr>::LockedIterator
MMSlabFifo::Container<T, HookPtr>::getEvictionIterator() const noexcept {
  // oldest slab first, then the slots of each slab
  auto all = states();
  std::sort(all.begin(), all.end(), [](const SlabState* a, const SlabState* b) {
    return a->seq.load(std::memory_order_relaxed) <
           b->seq.load(std::memory_order_relaxed);
  });
  std::vector<T*> nodes;
  for (const auto* state : all) {
    for (auto it = slabIterator(state); it; ++it) {
      nodes.push_back(it.get());
    }
  }
  return LockedIterator{std::move(nodes)};
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
template <typename F>
void MMSlabFifo::Container<T, HookPtr>::withEvictionIterator(F&& fun) {
  SlabState* state = nullptr;
  if (config_.allocSize != 0) {
    for (int attempt = 0; attempt < 8; attempt++) {
      state = currentVictim();
      if (state == nullptr) {
        break;
      }
      // pin the slab so that the mover does not release it under us, and
      // make sure it was not taken in the meantime
      state->pinned.fetch_add(1, std::memory_order_acq_rel);
      if (!state->moving.load(std::memory_order_acquire)) {
        break;
      }
      state->pinned.fetch_sub(1, std::memory_order_acq_rel);
      victim_.store(nullptr, std::memory_order_release);
      state = nullptr;
    }
  }
  if (state == nullptr) {
    fun(Iterator{});
    return;
  }
  fun(slabIterator(state));
  state->pinned.fetch_sub(1, std::memory_order_acq_rel);
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
template <typename F>
void MMSlabFifo::Container<T, HookPtr>::withPromotionIterator(F&& fun) {
  SlabState* youngest = nullptr;
  uint64_t bestSeq = 0;
  for (auto* state : states()) {
    const auto seq = state->seq.load(std::memory_order_relaxed);
    if (state->live.load(std::memory_order_acquire) > 0 && seq >= bestSeq) {
      bestSeq = seq;
      youngest = state;
    }
  }
  if (youngest == nullptr || config_.allocSize == 0) {
    fun(Iterator{});
    return;
  }
  fun(slabIterator(youngest));
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
size_t MMSlabFifo::Container<T, HookPtr>::size() const noexcept {
  size_t total = 0;
  for (const auto* state : states()) {
    total += std::max<int64_t>(0, state->live.load(std::memory_order_relaxed));
  }
  return total;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
size_t MMSlabFifo::Container<T, HookPtr>::numSlabs() const noexcept {
  return states().size();
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
typename MMSlabFifo::Container<T, HookPtr>::Time
MMSlabFifo::Container<T, HookPtr>::oldestTime(
    const SlabState* state) const noexcept {
  Time oldest = 0;
  if (state == nullptr || config_.allocSize == 0) {
    return oldest;
  }
  for (auto it = slabIterator(state); it; ++it) {
    const auto t = getUpdateTime(*it);
    if (oldest == 0 || t < oldest) {
      oldest = t;
    }
  }
  return oldest;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
EvictionAgeStat MMSlabFifo::Container<T, HookPtr>::getEvictionAgeStat(
    uint64_t /* projectedLength */) const noexcept {
  EvictionAgeStat stat{};
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  stat.warmQueueStat.size = size();
  // the victim slab's oldest item; the projection is the next slab, which
  // we approximate by the same value
  auto* self = const_cast<Container*>(this);
  const auto t = oldestTime(self->currentVictim());
  stat.warmQueueStat.oldestElementAge = t == 0 ? 0 : currTime - t;
  stat.warmQueueStat.projectedAge = stat.warmQueueStat.oldestElementAge;
  return stat;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
serialization::MMSlabFifoObject MMSlabFifo::Container<T, HookPtr>::saveState()
    const noexcept {
  serialization::MMSlabFifoConfig configObject;
  *configObject.lruRefreshTime() =
      lruRefreshTime_.load(std::memory_order_relaxed);
  *configObject.updateOnWrite() = config_.updateOnWrite;
  *configObject.updateOnRead() = config_.updateOnRead;
  *configObject.secondChance() = config_.secondChance;
  *configObject.secondChanceFraction() = config_.secondChanceFraction;
  serialization::MMSlabFifoObject object;
  *object.config() = configObject;
  *object.size() = size();
  return object;
}

template <typename T, MMSlabFifo::Hook<T> T::* HookPtr>
MMContainerStat MMSlabFifo::Container<T, HookPtr>::getStats() const noexcept {
  auto* self = const_cast<Container*>(this);
  return {size(),
          oldestTime(self->currentVictim()),
          lruRefreshTime_.load(std::memory_order_relaxed),
          0,
          0,
          0,
          0};
}

} // namespace facebook::cachelib
