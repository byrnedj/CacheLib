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

#include <folly/lang/Aligned.h>
#include <folly/synchronization/DistributedMutex.h>

#include <folly/portability/Asm.h>

#include <atomic>
#include <limits>
#include <mutex>
#include <vector>

#include "cachelib/allocator/Cache.h"
#include "cachelib/allocator/CacheStats.h"
#include "cachelib/allocator/Util.h"
#include "cachelib/allocator/datastruct/DList.h"
#include "cachelib/allocator/serialize/gen-cpp2/objects_types.h"
#include "cachelib/common/CompilerUtils.h"
#include "cachelib/common/Time.h"

namespace facebook::cachelib {

// MMSplitLru: an LRU split into an insert region and an eviction region,
// each with its own lock, so that inserts and evictions do not contend.
//
// New items are linked at the head of the insert list under the insert
// lock. Eviction candidates are taken from the tail of the eviction list
// under the eviction lock. When the eviction list runs low, a batch of the
// oldest items is migrated from the tail of the insert list to the head of
// the eviction list; every item is migrated once in its lifetime, right
// before it is considered for eviction.
//
// An access never moves an item: recordAccess() only sets the accessed
// flag (lock free). Accessed items reaching the tail of the eviction list
// get a second chance: the evictor parks them on a promoted list (eviction
// lock) instead of handing them out, and the next migration links them at
// the head of the insert region (CLOCK style), so the resulting order
// approximates an LRU with a lock free hit path.
//
// The two locks are never nested on the hot paths: a migration takes the
// eviction lock (steal the promoted items), then the insert lock (re-insert
// them, cut the batch off the tail), then the eviction lock again (link the
// batch). Items in flight between the regions carry a transit flag
// (kMMFlag2); removals that hit one retry until it lands.
//
// Explicit removals (deletes, replacements, slab release) find the item's
// region through a flag in the item (kMMFlag0 = insert region) and only
// take the lock of that region.
class MMSplitLru {
 public:
  static const int kId;

  template <typename T>
  using Hook = DListHook<T>;
  using SerializationType = serialization::MMSplitLruObject;
  using SerializationConfigType = serialization::MMSplitLruConfig;
  using SerializationTypeContainer = serialization::MMSplitLruCollection;

  enum LruType { Insert = 0, Evict, Promoted, NumTypes };

  struct Config {
    explicit Config(SerializationConfigType configState)
        : Config(*configState.lruRefreshTime(),
                 *configState.updateOnWrite(),
                 *configState.updateOnRead(),
                 static_cast<uint32_t>(*configState.migrationBatch()),
                 *configState.secondChance()) {}

    Config() = default;

    Config(uint32_t time, bool updateOnW, bool updateOnR)
        : Config(time, updateOnW, updateOnR, 64, true) {}

    // @param time            the LRU refresh time in seconds. An access only
    //                        refreshes the item's access time once per
    //                        refresh time.
    // @param updateOnW       whether an item is considered accessed on write
    // @param updateOnR       whether an item is considered accessed on read
    // @param migrationBatch  number of items moved from the insert region to
    //                        the eviction region when the latter runs low
    // @param secondChance    whether accessed items at the eviction tail are
    //                        moved back to the insert region instead of
    //                        being evicted
    Config(uint32_t time,
           bool updateOnW,
           bool updateOnR,
           uint32_t migrationBatch,
           bool secondChance)
        : lruRefreshTime(time),
          updateOnWrite(updateOnW),
          updateOnRead(updateOnR),
          migrationBatch(std::max<uint32_t>(1, migrationBatch)),
          secondChance(secondChance) {}

    Config(const Config& rhs) = default;
    Config(Config&& rhs) = default;
    Config& operator=(const Config& rhs) = default;
    Config& operator=(Config&& rhs) = default;

    template <typename... Args>
    void addExtraConfig(Args...) {}

    uint32_t lruRefreshTime{60};
    bool updateOnWrite{false};
    bool updateOnRead{true};
    uint32_t migrationBatch{64};
    bool secondChance{true};
  };

  template <typename T, Hook<T> T::* HookPtr>
  struct Container {
   private:
    using List = DList<T, HookPtr>;
    using ListIterator = typename List::Iterator;
    using Mutex = folly::DistributedMutex;
    using LockHolder = std::unique_lock<Mutex>;
    using PtrCompressor = typename T::PtrCompressor;
    using Time = typename Hook<T>::Time;
    using RefFlags = typename T::Flags;

   public:
    Container() = default;
    Container(Config c, PtrCompressor compressor)
        : compressor_(std::move(compressor)),
          insertList_(compressor_),
          evictList_(compressor_),
          promotedList_(compressor_),
          config_(std::move(c)) {
      lruRefreshTime_ = config_.lruRefreshTime;
    }
    Container(serialization::MMSplitLruObject object, PtrCompressor compressor);
    Container(const Container&) = delete;
    Container& operator=(const Container&) = delete;

    // Iterates the eviction region from its tail and then, optionally, the
    // insert region from its tail. With second chance enabled, accessed
    // items in the eviction region are moved back to the insert region
    // instead of being returned (the caller must hold the eviction lock).
    class Iterator {
     public:
      Iterator() = default;
      Iterator(const Iterator&) = default;
      Iterator& operator=(const Iterator&) = default;
      Iterator(Iterator&&) noexcept = default;
      Iterator& operator=(Iterator&&) noexcept = default;
      virtual ~Iterator() = default;

      Iterator& operator++() noexcept {
        ++cur_;
        settle();
        return *this;
      }
      T* operator->() const noexcept { return cur_.get(); }
      T& operator*() const noexcept { return *cur_; }
      explicit operator bool() const noexcept { return static_cast<bool>(cur_); }
      T* get() const noexcept { return cur_.get(); }
      void reset() noexcept { cur_.reset(); }
      void resetToBegin() noexcept {
        phase_ = Phase::kEvict;
        cur_ = container_->evictList_.rbegin();
        settle();
      }

     private:
      enum class Phase { kEvict, kPromoted, kInsert, kDone };
      friend Container<T, HookPtr>;

      Iterator(Container* container,
               ListIterator cur,
               Phase phase,
               bool includeInsert,
               bool secondChance) noexcept
          : container_(container),
            cur_(std::move(cur)),
            phase_(phase),
            includeInsert_(includeInsert),
            secondChance_(secondChance) {
        settle();
      }

      // skips (and gives a second chance to) accessed items and, for the
      // full enumeration, crosses into the promoted and insert regions
      void settle() noexcept {
        while (true) {
          if (phase_ == Phase::kEvict) {
            while (cur_ && secondChance_ && container_->isAccessed(*cur_)) {
              T& node = *cur_;
              ++cur_;
              container_->giveSecondChanceLocked(node);
            }
            if (cur_) {
              return;
            }
            if (!includeInsert_) {
              phase_ = Phase::kDone;
              return;
            }
            phase_ = Phase::kPromoted;
            cur_ = container_->promotedList_.rbegin();
            continue;
          }
          if (phase_ == Phase::kPromoted) {
            if (cur_) {
              return;
            }
            phase_ = Phase::kInsert;
            cur_ = container_->insertList_.rbegin();
            continue;
          }
          return;
        }
      }

      Container* container_{nullptr};
      ListIterator cur_{nullptr, ListIterator::Direction::FROM_TAIL,
                        List{}};
      Phase phase_{Phase::kDone};
      bool includeInsert_{false};
      bool secondChance_{false};
    };

    // Iterator holding both region locks; enumerates every member
    class LockedIterator : public Iterator {
     public:
      LockedIterator(const LockedIterator&) = delete;
      LockedIterator& operator=(const LockedIterator&) = delete;
      LockedIterator(LockedIterator&&) noexcept = default;

      void destroy() {
        Iterator::reset();
        if (insertLock_.owns_lock()) {
          insertLock_.unlock();
        }
        if (evictLock_.owns_lock()) {
          evictLock_.unlock();
        }
      }

     private:
      friend Container<T, HookPtr>;
      LockedIterator(LockHolder evictLock,
                     LockHolder insertLock,
                     Iterator iter) noexcept
          : Iterator(std::move(iter)),
            evictLock_(std::move(evictLock)),
            insertLock_(std::move(insertLock)) {}
      LockHolder evictLock_;
      LockHolder insertLock_;
    };

    // marks the item accessed (and refreshes its access time once per
    // lruRefreshTime). Lock free: the item is not moved.
    bool recordAccess(T& node, AccessMode mode) noexcept;

    // links the node at the head of the insert region (insert lock)
    bool add(T& node) noexcept;

    template <typename It>
    uint32_t addBatch(It begin, It end) noexcept;

    // unlinks the node from its region (that region's lock)
    bool remove(T& node) noexcept;

    // unlinks the node the iterator points at and advances it (the caller
    // holds the eviction lock)
    void remove(Iterator& it) noexcept;

    // replaces oldNode by newNode in place (the lock of oldNode's region)
    bool replace(T& oldNode, T& newNode) noexcept;

    // iterator over every member, oldest first, holding both locks
    LockedIterator getEvictionIterator() const noexcept;

    // runs fun with an iterator over the eviction region (oldest first)
    // under the eviction lock; refills the region from the insert region
    // first if it runs low
    template <typename F>
    void withEvictionIterator(F&& fun);

    // moves a batch of the oldest insert region items to the eviction
    // region and re-inserts the items that got a second chance. Takes the
    // locks one after the other, never nested.
    void migrate() noexcept;

    // runs fun with an iterator over the insert region from its head
    // (youngest first) under the insert lock
    template <typename F>
    void withPromotionIterator(F&& fun);

    // runs fun holding both region locks
    template <typename F>
    void withContainerLock(F&& fun);

    Config getConfig() const;
    void setConfig(const Config& newConfig);

    bool isEmpty() const noexcept { return size() == 0; }
    size_t size() const noexcept;
    size_t insertRegionSize() const noexcept;
    size_t evictRegionSize() const noexcept;

    EvictionAgeStat getEvictionAgeStat(uint64_t projectedLength) const noexcept;

    serialization::MMSplitLruObject saveState() const noexcept;

    MMContainerStat getStats() const noexcept;

    static LruType getLruType(const T& node) noexcept {
      if (node.template isFlagSet<RefFlags::kMMFlag0>()) {
        return LruType::Insert;
      }
      return node.template isFlagSet<RefFlags::kMMFlag2>() ? LruType::Promoted
                                                           : LruType::Evict;
    }

   private:
    static Time getUpdateTime(const T& node) noexcept {
      return (node.*HookPtr).getUpdateTime();
    }
    static void setUpdateTime(T& node, Time time) noexcept {
      (node.*HookPtr).setUpdateTime(time);
    }
    static bool isInsertRegion(const T& node) noexcept {
      return node.template isFlagSet<RefFlags::kMMFlag0>();
    }
    static void markInsertRegion(T& node) noexcept {
      node.template setFlag<RefFlags::kMMFlag0>();
    }
    static void unmarkInsertRegion(T& node) noexcept {
      node.template unSetFlag<RefFlags::kMMFlag0>();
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
    // set while a node is between regions (promoted or being migrated)
    static bool isInTransit(const T& node) noexcept {
      return node.template isFlagSet<RefFlags::kMMFlag2>();
    }
    static void markInTransit(T& node) noexcept {
      node.template setFlag<RefFlags::kMMFlag2>();
    }
    static void unmarkInTransit(T& node) noexcept {
      node.template unSetFlag<RefFlags::kMMFlag2>();
    }

    // eviction lock held: whether a transit node is on the promoted list
    // (as opposed to being carried by a migration)
    bool isPromotedLocked(const T& node) const noexcept {
      // a node on the promoted list has neighbours or is its head/tail
      return promotedList_.getHead() == &node ||
             promotedList_.getTail() == &node ||
             (node.*HookPtr).getPrev(compressor_) != nullptr;
    }
    // insert lock held
    void addNodeLocked(T& node, Time currTime) noexcept;
    // eviction lock held: parks an accessed node on the promoted list; the
    // next migration re-inserts it at the head of the insert region
    void giveSecondChanceLocked(T& node) noexcept;
    // both locks held
    EvictionAgeStat getEvictionAgeStatLocked(uint64_t projectedLength) const
        noexcept;

    // lock order: evictMutex_ before insertMutex_
    mutable folly::cacheline_aligned<Mutex> evictMutex_;
    mutable folly::cacheline_aligned<Mutex> insertMutex_;
    const PtrCompressor compressor_{};
    List insertList_{};
    List evictList_{};
    // accessed items taken off the eviction tail, waiting to be re-inserted
    // (eviction lock)
    List promotedList_{};
    // set while a thread runs migrate()
    std::atomic_flag migrating_ = ATOMIC_FLAG_INIT;
    std::atomic<uint32_t> lruRefreshTime_{60};
    Config config_{};
  };
};

/* Container Interface Implementation */
template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
MMSplitLru::Container<T, HookPtr>::Container(
    serialization::MMSplitLruObject object, PtrCompressor compressor)
    : compressor_(std::move(compressor)),
      insertList_(*object.insertList(), compressor_),
      evictList_(*object.evictList(), compressor_),
      promotedList_(*object.promotedList(), compressor_),
      config_(*object.config()) {
  lruRefreshTime_ = config_.lruRefreshTime;
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
bool MMSplitLru::Container<T, HookPtr>::recordAccess(T& node,
                                                     AccessMode mode) noexcept {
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

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
void MMSplitLru::Container<T, HookPtr>::addNodeLocked(T& node,
                                                      Time currTime) noexcept {
  XDCHECK(!node.isInMMContainer());
  insertList_.linkAtHead(node);
  markInsertRegion(node);
  unmarkAccessed(node);
  setUpdateTime(node, currTime);
  node.markInMMContainer();
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
bool MMSplitLru::Container<T, HookPtr>::add(T& node) noexcept {
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  return insertMutex_->lock_combine([this, &node, currTime]() {
    if (node.isInMMContainer()) {
      return false;
    }
    addNodeLocked(node, currTime);
    return true;
  });
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
template <typename It>
uint32_t MMSplitLru::Container<T, HookPtr>::addBatch(It begin,
                                                     It end) noexcept {
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  return insertMutex_->lock_combine([this, begin, end, currTime]() {
    uint32_t added = 0;
    for (auto itr = begin; itr != end; ++itr) {
      T* node = *itr;
      if (node->isInMMContainer()) {
        continue;
      }
      addNodeLocked(*node, currTime);
      added++;
    }
    return added;
  });
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
bool MMSplitLru::Container<T, HookPtr>::remove(T& node) noexcept {
  while (true) {
    if (!node.isInMMContainer()) {
      return false;
    }
    if (isInTransit(node)) {
      // between regions (a few instructions of the migration, or parked
      // on the promoted list under the eviction lock): try the eviction
      // lock, where promoted nodes can be removed, and otherwise retry
      auto res = evictMutex_->lock_combine([this, &node]() -> int {
        if (!node.isInMMContainer()) {
          return 0;
        }
        if (!isInTransit(node) || isInsertRegion(node)) {
          return -1;
        }
        // a promoted node is on the promoted list; a node being migrated
        // is on nobody's list and has to be waited for
        if (!isPromotedLocked(node)) {
          return -1;
        }
        promotedList_.remove(node);
        unmarkInTransit(node);
        node.unmarkInMMContainer();
        return 1;
      });
      if (res >= 0) {
        return res == 1;
      }
      folly::asm_volatile_pause();
      continue;
    }
    if (isInsertRegion(node)) {
      // the region flag only changes under the insert lock, so once we hold
      // it the node is either still in the insert region or gone
      auto res = insertMutex_->lock_combine([this, &node]() -> int {
        if (!node.isInMMContainer()) {
          return 0;
        }
        if (!isInsertRegion(node) || isInTransit(node)) {
          return -1; // migrated in the meantime, retry
        }
        insertList_.remove(node);
        unmarkInsertRegion(node);
        node.unmarkInMMContainer();
        return 1;
      });
      if (res >= 0) {
        return res == 1;
      }
    } else {
      auto res = evictMutex_->lock_combine([this, &node]() -> int {
        if (!node.isInMMContainer()) {
          return 0;
        }
        if (isInsertRegion(node) || isInTransit(node)) {
          return -1; // moved in the meantime, retry
        }
        evictList_.remove(node);
        node.unmarkInMMContainer();
        return 1;
      });
      if (res >= 0) {
        return res == 1;
      }
    }
  }
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
void MMSplitLru::Container<T, HookPtr>::remove(Iterator& it) noexcept {
  T& node = *it;
  XDCHECK(node.isInMMContainer());
  ++it;
  if (isInsertRegion(node)) {
    // only reachable through a LockedIterator, which holds both locks
    insertList_.remove(node);
    unmarkInsertRegion(node);
  } else if (isInTransit(node)) {
    promotedList_.remove(node);
    unmarkInTransit(node);
  } else {
    evictList_.remove(node);
  }
  node.unmarkInMMContainer();
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
bool MMSplitLru::Container<T, HookPtr>::replace(T& oldNode,
                                                T& newNode) noexcept {
  // both locks: the replacement must not race with a migration or a second
  // chance of oldNode
  LockHolder evictLock(*evictMutex_);
  LockHolder insertLock(*insertMutex_);
  if (!oldNode.isInMMContainer() || newNode.isInMMContainer()) {
    return false;
  }
  const auto updateTime = getUpdateTime(oldNode);
  if (isInsertRegion(oldNode)) {
    insertList_.replace(oldNode, newNode);
    markInsertRegion(newNode);
    unmarkInsertRegion(oldNode);
  } else if (isInTransit(oldNode)) {
    if (!isPromotedLocked(oldNode)) {
      return false; // being migrated right now
    }
    promotedList_.replace(oldNode, newNode);
    markInTransit(newNode);
    unmarkInTransit(oldNode);
  } else {
    evictList_.replace(oldNode, newNode);
    unmarkInsertRegion(newNode);
  }
  if (isAccessed(oldNode)) {
    markAccessed(newNode);
  } else {
    unmarkAccessed(newNode);
  }
  setUpdateTime(newNode, updateTime);
  newNode.markInMMContainer();
  oldNode.unmarkInMMContainer();
  return true;
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
void MMSplitLru::Container<T, HookPtr>::migrate() noexcept {
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  // 1. take the promoted items off their list (eviction lock). They stay in
  //    transit until they are back in the insert region.
  std::vector<T*> promoted;
  evictMutex_->lock_combine([this, &promoted]() {
    promoted.reserve(promotedList_.size());
    while (T* node = promotedList_.getTail()) {
      promotedList_.remove(*node);
      promoted.push_back(node);
    }
  });
  // 2. re-insert them (oldest first, so the most recently promoted ends up
  //    at the head) and cut the batch off the tail (insert lock)
  std::vector<T*> batch;
  batch.reserve(config_.migrationBatch);
  insertMutex_->lock_combine([this, &promoted, &batch, currTime]() {
    for (T* node : promoted) {
      setUpdateTime(*node, currTime);
      insertList_.linkAtHead(*node);
      markInsertRegion(*node);
      unmarkInTransit(*node);
    }
    for (uint32_t i = 0; i < config_.migrationBatch; i++) {
      T* node = insertList_.getTail();
      if (node == nullptr) {
        break;
      }
      markInTransit(*node);
      insertList_.remove(*node);
      unmarkInsertRegion(*node);
      batch.push_back(node);
    }
  });
  if (batch.empty()) {
    return;
  }
  // 3. link the batch, oldest first, at the head of the eviction region
  //    (eviction lock); the nodes are warm now
  evictMutex_->lock_combine([this, &batch]() {
    for (T* node : batch) {
      evictList_.linkAtHead(*node);
      unmarkInTransit(*node);
    }
  });
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
void MMSplitLru::Container<T, HookPtr>::giveSecondChanceLocked(
    T& node) noexcept {
  evictList_.remove(node);
  unmarkAccessed(node);
  markInTransit(node);
  promotedList_.linkAtHead(node);
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
typename MMSplitLru::Container<T, HookPtr>::LockedIterator
MMSplitLru::Container<T, HookPtr>::getEvictionIterator() const noexcept {
  LockHolder evictLock(*evictMutex_);
  LockHolder insertLock(*insertMutex_);
  auto* self = const_cast<Container*>(this);
  Iterator it{self, evictList_.rbegin(), Iterator::Phase::kEvict,
              true /* includeInsert */, false /* secondChance */};
  return LockedIterator{std::move(evictLock), std::move(insertLock),
                        std::move(it)};
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
template <typename F>
void MMSplitLru::Container<T, HookPtr>::withEvictionIterator(F&& fun) {
  // refill the eviction list when it runs low, or re-insert the promoted
  // items once a batch of them has piled up. One migration at a time: the
  // others just go ahead with what the eviction list holds.
  const auto [evicting, promoted] = evictMutex_->lock_combine([this]() {
    return std::make_pair(evictList_.size(), promotedList_.size());
  });
  if ((evicting < config_.migrationBatch ||
       promoted >= config_.migrationBatch) &&
      !migrating_.test_and_set(std::memory_order_acquire)) {
    migrate();
    migrating_.clear(std::memory_order_release);
  }
  LockHolder evictLock(*evictMutex_);
  Iterator it{this, evictList_.rbegin(), Iterator::Phase::kEvict,
              false /* includeInsert */, config_.secondChance};
  fun(std::move(it));
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
template <typename F>
void MMSplitLru::Container<T, HookPtr>::withPromotionIterator(F&& fun) {
  LockHolder insertLock(*insertMutex_);
  Iterator it{this, insertList_.begin(), Iterator::Phase::kInsert,
              false /* includeInsert */, false /* secondChance */};
  fun(std::move(it));
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
template <typename F>
void MMSplitLru::Container<T, HookPtr>::withContainerLock(F&& fun) {
  LockHolder evictLock(*evictMutex_);
  LockHolder insertLock(*insertMutex_);
  fun();
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
typename MMSplitLru::Config MMSplitLru::Container<T, HookPtr>::getConfig()
    const {
  LockHolder evictLock(*evictMutex_);
  LockHolder insertLock(*insertMutex_);
  return config_;
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
void MMSplitLru::Container<T, HookPtr>::setConfig(const Config& newConfig) {
  LockHolder evictLock(*evictMutex_);
  LockHolder insertLock(*insertMutex_);
  config_ = newConfig;
  lruRefreshTime_ = config_.lruRefreshTime;
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
size_t MMSplitLru::Container<T, HookPtr>::size() const noexcept {
  return insertRegionSize() + evictRegionSize();
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
size_t MMSplitLru::Container<T, HookPtr>::insertRegionSize() const noexcept {
  return insertMutex_->lock_combine([this]() { return insertList_.size(); });
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
size_t MMSplitLru::Container<T, HookPtr>::evictRegionSize() const noexcept {
  return evictMutex_->lock_combine(
      [this]() { return evictList_.size() + promotedList_.size(); });
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
EvictionAgeStat MMSplitLru::Container<T, HookPtr>::getEvictionAgeStatLocked(
    uint64_t projectedLength) const noexcept {
  EvictionAgeStat stat{};
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  stat.warmQueueStat.size =
      insertList_.size() + evictList_.size() + promotedList_.size();
  const T* oldest = evictList_.getTail() ? evictList_.getTail()
                                         : insertList_.getTail();
  stat.warmQueueStat.oldestElementAge =
      oldest ? currTime - getUpdateTime(*oldest) : 0;
  // walk projectedLength items from the eviction tail into the insert tail
  auto it = evictList_.rbegin();
  bool inInsert = false;
  for (uint64_t i = 0; i < projectedLength; i++) {
    if (!it) {
      if (inInsert) {
        break;
      }
      it = insertList_.rbegin();
      inInsert = true;
      if (!it) {
        break;
      }
    }
    ++it;
  }
  if (!it && !inInsert) {
    it = insertList_.rbegin();
  }
  stat.warmQueueStat.projectedAge =
      it ? currTime - getUpdateTime(*it) : stat.warmQueueStat.oldestElementAge;
  return stat;
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
EvictionAgeStat MMSplitLru::Container<T, HookPtr>::getEvictionAgeStat(
    uint64_t projectedLength) const noexcept {
  LockHolder evictLock(*evictMutex_);
  LockHolder insertLock(*insertMutex_);
  return getEvictionAgeStatLocked(projectedLength);
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
serialization::MMSplitLruObject MMSplitLru::Container<T, HookPtr>::saveState()
    const noexcept {
  serialization::MMSplitLruConfig configObject;
  *configObject.lruRefreshTime() =
      lruRefreshTime_.load(std::memory_order_relaxed);
  *configObject.updateOnWrite() = config_.updateOnWrite;
  *configObject.updateOnRead() = config_.updateOnRead;
  *configObject.migrationBatch() = config_.migrationBatch;
  *configObject.secondChance() = config_.secondChance;
  serialization::MMSplitLruObject object;
  *object.config() = configObject;
  *object.insertList() = insertList_.saveState();
  *object.evictList() = evictList_.saveState();
  *object.promotedList() = promotedList_.saveState();
  return object;
}

template <typename T, MMSplitLru::Hook<T> T::* HookPtr>
MMContainerStat MMSplitLru::Container<T, HookPtr>::getStats() const noexcept {
  LockHolder evictLock(*evictMutex_);
  LockHolder insertLock(*insertMutex_);
  const T* oldest = evictList_.getTail() ? evictList_.getTail()
                                         : insertList_.getTail();
  return {insertList_.size() + evictList_.size() + promotedList_.size(),
          oldest ? getUpdateTime(*oldest) : 0,
          lruRefreshTime_.load(std::memory_order_relaxed),
          0,
          0,
          0,
          0};
}

} // namespace facebook::cachelib
