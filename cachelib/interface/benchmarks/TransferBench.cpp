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

/**
 * TransferBench: what it costs to move an item from one RAM component to
 * another through the transfer pieces of cachelib/interface, and where that
 * time goes.
 *
 * Two RAMCacheComponents stand for an upper and a lower memory tier (bind
 * them to NUMA nodes with --src_node / --dst_node). The source is filled, the
 * destination's memory is faulted in, and then one of five timed loops runs:
 *
 *   --mode=connector  The connector call alone: find and allocate are done
 *                     outside the timed part, the results are dropped.
 *   --mode=batch      A mover that pulls a batch: find N in the source (they
 *                     stay pinned in place), allocate N in the destination,
 *                     transferBatch(), insert N, remove N from the source.
 *                     --per_item calls transfer() N times instead.
 *   --mode=executor   The per-item path as the framework has it today: copy
 *                     the item to a DetachedItem, take a transfer token and
 *                     submit to a TransferExecutor, which allocates, calls
 *                     transfer() and inserts on its own threads.
 *   --mode=evict      The cost on the thread that causes an eviction: one
 *                     thread inserts into a full source, each insert evicts
 *                     an item, and the eviction callback does nothing
 *                     (--evict_action=none), copies it to a DetachedItem
 *                     (detach) or also submits it for transfer (submit).
 *   --mode=insert     What a foreground insert costs while the items it
 *                     displaces are demoted. --fg_threads threads insert new
 *                     items into a full source of --src_items, --rate per
 *                     second each. --demote=inline demotes from the eviction
 *                     callback (detach, token, executor submit: the framework
 *                     today). --demote=worker runs a BackgroundTransferWorker
 *                     that keeps --bg_free_target of the source free in
 *                     batches of --batch (starting a round once
 *                     --bg_min_batch items have to go), so that inserts
 *                     seldom evict (--bg_workers of them share the work); the
 *                     callback stays as the fallback for the evictions it did
 *                     not prevent. --demote=none drops evicted items. Prints
 *                     the distribution of the insert time, how many inserts
 *                     evicted, and the CPU time the background threads used.
 *
 * Every mode prints nanoseconds per item for the timed loop and for its
 * stages, and the DSA connector's counters when --connector=dsa.
 *
 * To profile only the timed loop, start perf with its events disabled and a
 * control fifo, and pass the fifos here:
 *
 *   mkfifo ctl ack
 *   perf stat -D -1 --control fifo:ctl,ack -- \
 *     interface-transfer-bench --perf_ctl=ctl --perf_ack=ack ...
 *
 * (perf record takes the same --control option.)
 */

#include <fcntl.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/coro/Task.h>
#include <folly/init/Init.h>
#include <folly/logging/xlog.h>
#include <gflags/gflags.h>
#include <numa.h>
#include <unistd.h>
#include <x86intrin.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cachelib/allocator/CacheAllocator.h"
#include "cachelib/common/Time.h"
#include "cachelib/interface/BackgroundTransferWorker.h"
#include "cachelib/interface/DetachedItem.h"
#include "cachelib/interface/DsaConnector.h"
#include "cachelib/interface/InFlightTransfers.h"
#include "cachelib/interface/MemcpyConnector.h"
#include "cachelib/interface/TransferExecutor.h"
#include "cachelib/interface/components/RAMCacheComponent.h"

DEFINE_string(mode, "batch", "connector | batch | executor | evict | insert");
DEFINE_string(connector, "memcpy", "memcpy | dsa");
DEFINE_uint32(value_size, 4096, "bytes per item value");
DEFINE_uint64(items, 200000, "items moved (or inserted) by the timed loop");
DEFINE_uint32(batch, 32, "items per batch (connector and batch modes)");
DEFINE_bool(per_item,
            false,
            "call transfer() once per item of a batch, not transferBatch()");
DEFINE_uint32(threads,
              1,
              "mover threads (connector, batch), or transfer executor "
              "threads (executor, evict, insert)");
DEFINE_uint32(coros,
              1,
              "mover coroutines per thread (connector, batch), or rounds the "
              "background worker keeps going at a time (insert); more than "
              "one only interleave with --dsa_yield");
DEFINE_int32(src_node, -1, "NUMA node of the source's memory, -1: unbound");
DEFINE_int32(dst_node, -1, "NUMA node of the destination's, -1: unbound");
DEFINE_bool(dst_full,
            false,
            "leave the destination full, so each allocation in it evicts");
DEFINE_string(evict_action, "submit", "none | detach | submit (evict mode)");
DEFINE_string(demote, "worker", "none | inline | worker (insert mode)");
DEFINE_uint64(src_items, 200000, "capacity of the source in items (insert)");
DEFINE_uint32(fg_threads, 1, "inserting threads (insert mode)");
DEFINE_uint64(rate,
              0,
              "inserts per second per inserting thread, 0: unpaced (insert)");
DEFINE_double(bg_free_target,
              0.02,
              "share of the source the background worker keeps free (insert)");
DEFINE_uint32(bg_workers,
              1,
              "threads of the background worker that always run (insert)");
DEFINE_uint32(bg_max_workers,
              0,
              "threads the background worker grows to while the source keeps "
              "a backlog, 0: --bg_workers, a fixed number (insert)");
DEFINE_uint32(bg_scale_up_us,
              2000,
              "BackgroundTransferWorker::Config::scaleUpAfter, in "
              "microseconds (insert)");
DEFINE_uint32(bg_scale_window_ms,
              50,
              "BackgroundTransferWorker::Config::scaleDownWindow (insert)");
DEFINE_double(bg_park_below,
              0.7,
              "BackgroundTransferWorker::Config::parkBelow (insert)");
DEFINE_int32(claim_per_hold,
             -1,
             "candidates the source claims per hold of an LRU lock, 0: a "
             "whole request; -1 keeps the component's default (insert)");
DEFINE_uint32(bg_min_batch,
              0,
              "items the source must be short of its target before the "
              "background worker starts a round, 0: --batch (insert)");
DEFINE_uint32(bg_idle_us,
              200,
              "microseconds the background worker sleeps when idle (insert)");
DEFINE_bool(bg_registry,
            true,
            "the background worker takes a transfer token per item (insert)");
DEFINE_bool(dst_batch,
            true,
            "the worker allocates and inserts in the destination a batch at a "
            "time; false: one call per item, as before those calls existed "
            "(insert mode)");
DEFINE_int32(dst_per_hold,
             -1,
             "items the destination's batch calls handle per hold of a lock; "
             "0: a whole batch; -1: the component's default (insert mode)");
DEFINE_bool(dst_prefetch,
            true,
            "the destination's batch calls prefetch the hash table buckets "
            "(and headers) of their items (insert mode)");
DEFINE_uint32(dst_readers,
              0,
              "threads that look keys up in the destination during the timed "
              "loop (insert mode)");
DEFINE_uint64(dst_read_rate,
              100000,
              "lookups per second of each of those threads; 0: unpaced");
DEFINE_uint32(lru_shards,
              1,
              "LRU shards per allocation class of both caches (a power of "
              "two): CacheAllocatorConfig::setMMContainerShards");
DEFINE_int32(latency_sample,
             -1,
             "sample the components' latency counters once per this many "
             "calls (0: never); -1 keeps the components' defaults");
DEFINE_uint32(dsa_max_batch, 128, "DsaConnector::Config::maxBatchOps");
DEFINE_uint32(dsa_min_bytes, 0, "DsaConnector::Config::minOffloadBytes");
DEFINE_bool(dsa_cc, false, "DsaConnector::Config::cacheControl");
DEFINE_bool(dsa_bof, false, "DsaConnector::Config::blockOnFault");
DEFINE_bool(dsa_yield, false, "DsaConnector::Config::yieldWhilePending");
DEFINE_string(perf_ctl, "", "perf --control fifo to enable/disable events");
DEFINE_string(perf_ack, "", "perf --control ack fifo");

using namespace facebook::cachelib;
using namespace facebook::cachelib::interface;

namespace {

// ------------------------------- timing --------------------------------- //

inline uint64_t ticks() { return __rdtsc(); }

double nsPerTick() {
  static const double value = [] {
    const auto wallStart = std::chrono::steady_clock::now();
    const uint64_t start = ticks();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    const uint64_t end = ticks();
    const auto wallEnd = std::chrono::steady_clock::now();
    return std::chrono::duration<double, std::nano>(wallEnd - wallStart)
               .count() /
           static_cast<double>(end - start);
  }();
  return value;
}

// Lets perf count only the timed loop (see the file comment).
class PerfControl {
 public:
  PerfControl() {
    if (!FLAGS_perf_ctl.empty()) {
      ctl_ = ::open(FLAGS_perf_ctl.c_str(), O_WRONLY);
      XCHECK_GE(ctl_, 0) << "cannot open " << FLAGS_perf_ctl;
    }
    if (!FLAGS_perf_ack.empty()) {
      ack_ = ::open(FLAGS_perf_ack.c_str(), O_RDONLY);
      XCHECK_GE(ack_, 0) << "cannot open " << FLAGS_perf_ack;
    }
  }
  void enable() { send("enable\n"); }
  void disable() { send("disable\n"); }

 private:
  void send(const char* command) {
    if (ctl_ < 0) {
      return;
    }
    XCHECK_EQ(::write(ctl_, command, std::strlen(command)),
              static_cast<ssize_t>(std::strlen(command)));
    if (ack_ >= 0) {
      char buf[8];
      XCHECK_GT(::read(ack_, buf, sizeof(buf)), 0);
    }
  }
  int ctl_{-1};
  int ack_{-1};
};

// ------------------------------- set-up --------------------------------- //

// Per-thread, so the fills below run on the calling thread.
void setMemoryNode(int node) {
  if (numa_available() < 0) {
    return;
  }
  if (node < 0) {
    numa_set_localalloc();
    return;
  }
  struct bitmask* mask = numa_allocate_nodemask();
  numa_bitmask_setbit(mask, static_cast<unsigned int>(node));
  numa_set_membind(mask);
  numa_free_nodemask(mask);
}

constexpr uint32_t kKeySize = 16;

std::string makeKey(char prefix, uint64_t id) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%c%015lu", prefix,
                static_cast<unsigned long>(id));
  return std::string(buf, kKeySize);
}

std::vector<std::string> makeKeys(char prefix, uint64_t count) {
  std::vector<std::string> keys;
  keys.reserve(count);
  for (uint64_t i = 0; i < count; ++i) {
    keys.push_back(makeKey(prefix, i));
  }
  return keys;
}

inline char patternOf(uint64_t id) {
  return static_cast<char>('A' + id % 23);
}

// One allocation class that fits a value, the key, the allocator's item
// header (32 bytes) and the RAM component's per-item shim (16 bytes).
uint32_t allocSizeForValue() {
  const uint32_t needed = FLAGS_value_size + kKeySize + 32 + 16 + 8;
  return std::max<uint32_t>(64, (needed + 7) / 8 * 8);
}

std::unique_ptr<RAMCacheComponent> makeCache(
    const std::string& name,
    uint64_t capacityItems,
    EvictionCallback evictionCallback = {},
    uint32_t evictionSearchLimit = 0) {
  const uint32_t allocSize = allocSizeForValue();
  const uint64_t perSlab = Slab::kSize / allocSize;
  XCHECK_GT(perSlab, 0u) << "value too large for a slab";
  const uint64_t slabs = (capacityItems + perSlab - 1) / perSlab;

  LruAllocatorConfig config;
  config.setCacheName(name);
  config.setCacheSize((slabs + 4) * Slab::kSize);
  config.setAccessConfig(std::max<uint64_t>(capacityItems * 2, 1024));
  config.defaultPoolRebalanceStrategy = nullptr;
  if (evictionSearchLimit != 0) {
    config.setEvictionSearchLimit(evictionSearchLimit);
  }
  if (FLAGS_lru_shards > 1) {
    config.setMMContainerShards(FLAGS_lru_shards);
  }

  RAMCacheComponent::PoolConfig pool{
      .name_ = "default",
      .size_ = slabs * Slab::kSize,
      .allocSizes_ = {allocSize},
      .mmConfig_ = MMLru::Config{},
  };

  RAMCacheComponent::LatencySamplingConfig sampling{.find_ = 100,
                                                    .findToWrite_ = 100};
  if (FLAGS_latency_sample >= 0) {
    const auto every = static_cast<size_t>(FLAGS_latency_sample);
    sampling = RAMCacheComponent::LatencySamplingConfig{
        .allocate_ = every,
        .insert_ = every,
        .insertOrReplace_ = every,
        .find_ = every,
        .findToWrite_ = every,
        .removeByKey_ = every,
        .removeByHandle_ = every,
        .writeBack_ = every,
        .release_ = every,
    };
  }

  auto created = RAMCacheComponent::create(
      std::move(config), std::move(pool),
      RAMCacheComponent::PersistenceConfig::noPersistenceOrRecovery(),
      sampling, std::move(evictionCallback));
  XCHECK(created.hasValue()) << created.error();
  return std::make_unique<RAMCacheComponent>(std::move(created).value());
}

// Keys the destination evicted that it had been given by a demotion (the
// keys it was prefilled with are not recorded).
struct EvictedBelow {
  std::mutex mutex;
  std::unordered_set<std::string> keys;
};

struct Env {
  std::unique_ptr<RAMCacheComponent> src;
  std::unique_ptr<RAMCacheComponent> dst;
  // What --dst_full filled the destination with.
  std::vector<std::string> dstKeys;
  EvictedBelow evictedBelow;
  std::unique_ptr<Connector> connector;
  DsaConnector* dsa{nullptr}; // the connector, when it is the DSA one
  std::unique_ptr<InFlightTransfers> inFlight;
  std::unique_ptr<TransferExecutor> executor;
  std::vector<std::string> keys;
  uint32_t nowSec{0};
};

// Inserts keys[first, first + count) with a per-item byte pattern.
folly::coro::Task<void> fill(CacheComponent& cache,
                             const std::vector<std::string>& keys,
                             uint64_t first,
                             uint64_t count,
                             uint32_t nowSec) {
  for (uint64_t id = first; id < first + count; ++id) {
    auto allocated =
        co_await cache.allocate(keys[id], FLAGS_value_size, nowSec, 0);
    XCHECK(allocated.hasValue()) << allocated.error();
    std::memset(allocated->mutableData(), patternOf(id), FLAGS_value_size);
    auto inserted = co_await cache.insertOrReplace(
        std::move(allocated).value().release());
    XCHECK(inserted.hasValue()) << inserted.error();
  }
}

// Touches the memory the destination will hand out, so the timed loop does
// not take first-touch page faults (which also stop a DSA copy partway).
// With --dst_full the items stay, so every later allocation evicts one.
folly::coro::Task<void> faultInDestination(CacheComponent& cache,
                                           uint64_t capacityItems,
                                           uint32_t nowSec,
                                           std::vector<std::string>& kept) {
  auto keys = makeKeys('d', capacityItems);
  if (FLAGS_dst_full) {
    co_await fill(cache, keys, 0, capacityItems, nowSec);
    kept = std::move(keys);
    co_return;
  }
  std::vector<AllocatedDescriptor> held;
  held.reserve(capacityItems);
  for (uint64_t id = 0; id < capacityItems; ++id) {
    auto allocated =
        co_await cache.allocate(keys[id], FLAGS_value_size, nowSec, 0);
    if (allocated.hasError()) {
      break; // the pool is exhausted: everything is touched
    }
    std::memset(allocated->mutableData(), 0, FLAGS_value_size);
    held.push_back(std::move(allocated).value());
  }
  // Dropping the descriptors frees the allocations again.
}

// ------------------------------ counters -------------------------------- //

struct Counters {
  // rdtsc ticks per stage, summed over the items of this mover
  uint64_t find{0};
  uint64_t allocate{0};
  uint64_t transfer{0};
  uint64_t insert{0};
  uint64_t remove{0};
  uint64_t token{0};
  uint64_t detach{0};
  uint64_t submit{0};

  uint64_t moved{0};
  uint64_t missing{0};
  uint64_t failed{0};

  void add(const Counters& other) {
    find += other.find;
    allocate += other.allocate;
    transfer += other.transfer;
    insert += other.insert;
    remove += other.remove;
    token += other.token;
    detach += other.detach;
    submit += other.submit;
    moved += other.moved;
    missing += other.missing;
    failed += other.failed;
  }
};

// ------------------------- connector and batch -------------------------- //

folly::coro::Task<void> moveRange(Env& env,
                                  bool connectorOnly,
                                  uint64_t first,
                                  uint64_t last,
                                  Counters& counters) {
  const uint32_t batch = std::max<uint32_t>(1, FLAGS_batch);
  uint64_t next = first;
  while (next < last) {
    const uint64_t t0 = ticks();
    std::vector<ReadDescriptor> sources;
    std::vector<uint64_t> ids;
    sources.reserve(batch);
    ids.reserve(batch);
    for (; next < last && sources.size() < batch; ++next) {
      auto found = co_await env.src->find(env.keys[next]);
      if (found.hasError() || !found->has_value()) {
        ++counters.missing;
        continue;
      }
      sources.push_back(std::move(found).value().value());
      ids.push_back(next);
    }

    const uint64_t t1 = ticks();
    std::vector<AllocatedDescriptor> destinations;
    destinations.reserve(ids.size());
    for (auto id : ids) {
      auto allocated = co_await env.dst->allocate(env.keys[id],
                                                  FLAGS_value_size,
                                                  env.nowSec, 0);
      XCHECK(allocated.hasValue()) << allocated.error();
      destinations.push_back(std::move(allocated).value());
    }

    const uint64_t t2 = ticks();
    Connector::BatchResult results;
    if (FLAGS_per_item) {
      results.reserve(ids.size());
      for (size_t i = 0; i < ids.size(); ++i) {
        auto moved = co_await env.connector->transfer(
            std::move(sources[i]), std::move(destinations[i]));
        results.push_back(std::move(moved));
      }
      sources.clear();
    } else {
      auto moved = co_await env.connector->transferBatch(
          std::move(sources), std::move(destinations));
      results = std::move(moved);
    }

    const uint64_t t3 = ticks();
    uint64_t t4 = t3;
    uint64_t t5 = t3;
    if (connectorOnly) {
      for (auto& result : results) {
        result.hasValue() ? ++counters.moved : ++counters.failed;
      }
      results.clear(); // not timed: frees the destination allocations
    } else {
      for (auto& result : results) {
        if (result.hasError()) {
          ++counters.failed;
          continue;
        }
        auto inserted = co_await env.dst->insertOrReplace(
            std::move(result).value().release());
        inserted.hasValue() ? ++counters.moved : ++counters.failed;
      }
      t4 = ticks();
      for (auto id : ids) {
        auto removed = co_await env.src->remove(env.keys[id]);
        if (removed.hasError()) {
          ++counters.failed;
        }
      }
      t5 = ticks();
    }

    counters.find += t1 - t0;
    counters.allocate += t2 - t1;
    counters.transfer += t3 - t2;
    counters.insert += t4 - t3;
    counters.remove += t5 - t4;
  }
}

// ------------------------------- executor ------------------------------- //

// What an eviction would do for each item today: detach, register, submit.
// The source item is then removed, as the eviction has removed it.
folly::coro::Task<void> produceRange(Env& env,
                                     uint64_t first,
                                     uint64_t last,
                                     Counters& counters) {
  for (uint64_t id = first; id < last; ++id) {
    const auto& key = env.keys[id];
    const uint64_t t0 = ticks();
    auto found = co_await env.src->find(key);
    if (found.hasError() || !found->has_value()) {
      ++counters.missing;
      continue;
    }
    auto handle = std::move(found).value().value().release();

    const uint64_t t1 = ticks();
    auto token = env.inFlight->tryAcquireTransferToken(key);
    if (!token.has_value()) {
      ++counters.failed;
      continue;
    }

    const uint64_t t2 = ticks();
    DetachedItem detached(*handle);

    const uint64_t t3 = ticks();
    auto submitted = env.executor->submit(std::move(detached), *env.dst,
                                          *env.connector, std::move(*token));
    submitted.hasValue() ? ++counters.moved : ++counters.failed;

    const uint64_t t4 = ticks();
    auto removed = co_await env.src->remove(std::move(handle));
    if (removed.hasError()) {
      ++counters.failed;
    }
    const uint64_t t5 = ticks();

    counters.find += t1 - t0;
    counters.token += t2 - t1;
    counters.detach += t3 - t2;
    counters.submit += t4 - t3;
    counters.remove += t5 - t4;
  }
}

// -------------------------------- evict --------------------------------- //

struct EvictState {
  std::atomic<bool> armed{false};
  // The callback runs on the inserting thread, one eviction at a time here.
  std::atomic<uint64_t> callbacks{0};
  std::atomic<uint64_t> callbackTicks{0};
  std::atomic<uint64_t> submitted{0};
  std::atomic<uint64_t> skipped{0};
};

// One thread inserting new items into a full cache.
folly::coro::Task<void> insertNew(CacheComponent& cache,
                                  const std::vector<std::string>& keys,
                                  uint32_t nowSec,
                                  Counters& counters) {
  const std::string value(FLAGS_value_size, 'n');
  for (const auto& key : keys) {
    const uint64_t t0 = ticks();
    auto allocated = co_await cache.allocate(key, FLAGS_value_size, nowSec, 0);
    if (allocated.hasError()) {
      ++counters.failed;
      continue;
    }
    const uint64_t t1 = ticks();
    std::memcpy(allocated->mutableData(), value.data(), value.size());
    auto inserted =
        co_await cache.insert(std::move(allocated).value().release());
    inserted.hasValue() ? ++counters.moved : ++counters.failed;
    const uint64_t t2 = ticks();
    counters.allocate += t1 - t0; // includes the eviction and its callback
    counters.insert += t2 - t1;
  }
}

// -------------------------------- insert -------------------------------- //

uint64_t cpuNs(clockid_t clock) {
  struct timespec ts;
  ::clock_gettime(clock, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ull +
         static_cast<uint64_t>(ts.tv_nsec);
}

inline uint32_t clampTicks(uint64_t value) {
  return static_cast<uint32_t>(std::min<uint64_t>(value, UINT32_MAX));
}

// What the kernel's scheduler did to the calling thread so far: nanoseconds
// it was runnable but waiting for a CPU, and how often it was switched in.
struct SchedStat {
  uint64_t waitNs{0};
  uint64_t slices{0};
};

SchedStat readSchedStat() {
  SchedStat stat;
  if (FILE* file = std::fopen("/proc/thread-self/schedstat", "r")) {
    unsigned long long ran = 0;
    unsigned long long waited = 0;
    unsigned long long slices = 0;
    if (std::fscanf(file, "%llu %llu %llu", &ran, &waited, &slices) == 3) {
      stat.waitNs = waited;
      stat.slices = slices;
    }
    std::fclose(file);
  }
  return stat;
}

struct InsertThread {
  // rdtsc ticks per insert: the call itself, and from the moment the insert
  // was due (which adds the time it waited behind a slow predecessor).
  std::vector<uint32_t> service;
  std::vector<uint32_t> response;
  // The two calls of an insert on their own: allocate() waits on the
  // allocation class (and evicts when the class is full), insert() on the
  // hash table and the LRU.
  std::vector<uint32_t> allocate;
  std::vector<uint32_t> insert;
  uint64_t inserted{0};
  uint64_t failed{0};
  uint64_t cpuNs{0};
  uint64_t runqueueWaitNs{0};
  uint64_t slices{0};
};

// Inserts keys[first, last) into a full cache, FLAGS_rate per second.
folly::coro::Task<void> insertPaced(CacheComponent& cache,
                                    const std::vector<std::string>& keys,
                                    uint64_t first,
                                    uint64_t last,
                                    uint32_t nowSec,
                                    InsertThread& out) {
  const double interval =
      FLAGS_rate == 0 ? 0 : 1e9 / static_cast<double>(FLAGS_rate) / nsPerTick();
  out.service.reserve(last - first);
  out.allocate.reserve(last - first);
  out.insert.reserve(last - first);
  if (interval > 0) {
    out.response.reserve(last - first);
  }
  const uint64_t start = ticks();
  for (uint64_t id = first; id < last; ++id) {
    uint64_t due = 0;
    if (interval > 0) {
      due = start + static_cast<uint64_t>(static_cast<double>(id - first) *
                                          interval);
      while (ticks() < due) {
        _mm_pause();
      }
    }
    const uint64_t t0 = ticks();
    auto allocated =
        co_await cache.allocate(keys[id], FLAGS_value_size, nowSec, 0);
    const uint64_t allocateDone = ticks();
    if (allocated.hasError()) {
      ++out.failed;
      continue;
    }
    std::memset(allocated->mutableData(), patternOf(id), FLAGS_value_size);
    const uint64_t insertStart = ticks();
    auto inserted =
        co_await cache.insert(std::move(allocated).value().release());
    const uint64_t t1 = ticks();
    inserted.hasValue() ? ++out.inserted : ++out.failed;
    out.service.push_back(clampTicks(t1 - t0));
    out.allocate.push_back(clampTicks(allocateDone - t0));
    out.insert.push_back(clampTicks(t1 - insertStart));
    if (interval > 0) {
      out.response.push_back(clampTicks(t1 - due));
    }
  }
}

// A component as the worker saw it before allocateBatch() and
// insertOrReplaceBatch() existed: every call goes to the wrapped component
// except those two, which stay at CacheComponent's defaults (one allocate()
// or insertOrReplace() per item).
class OneCallPerItem final : public CacheComponent {
 public:
  explicit OneCallPerItem(CacheComponent& inner)
      : CacheComponent(EvictionCallback{}), inner_(inner) {}

  const std::string& getName() const noexcept override {
    return inner_.getName();
  }
  folly::coro::Task<Result<AllocatedDescriptor>> allocate(
      Key key, uint32_t size, uint32_t creationTime, uint32_t ttlSecs) override {
    return inner_.allocate(key, size, creationTime, ttlSecs);
  }
  folly::coro::Task<UnitResult> insert(AllocatedHandle&& handle) override {
    return inner_.insert(std::move(handle));
  }
  folly::coro::Task<Result<std::optional<AllocatedHandle>>> insertOrReplace(
      AllocatedHandle&& handle) override {
    return inner_.insertOrReplace(std::move(handle));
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
  folly::coro::Task<Result<EvictionCandidates>> evictionCandidates(
      EvictionCandidateRequest request) override {
    return inner_.evictionCandidates(request);
  }
  void returnEvictionCandidates(
      std::vector<ReadHandle>&& candidates) noexcept override {
    inner_.returnEvictionCandidates(std::move(candidates));
  }
  folly::coro::Task<Result<bool>> remove(Key key) override {
    return inner_.remove(key);
  }
  folly::coro::Task<UnitResult> remove(ReadHandle&& handle) override {
    return inner_.remove(std::move(handle));
  }
  folly::coro::Task<std::vector<UnitResult>> removeBatch(
      std::vector<ReadHandle>& handles) override {
    return inner_.removeBatch(handles);
  }
  UnitResult shutdown() override { return inner_.shutdown(); }
  CacheComponentStats getStats() const noexcept override {
    return inner_.getStats();
  }

 private:
  // Handles belong to the wrapped component, which they call directly.
  UnitResult writeBack(interface::CacheItem& /* item */) override {
    XLOG(FATAL) << "no handle refers to the wrapper";
    return folly::unit;
  }
  void release(interface::CacheItem& /* item */,
               bool /* inserted */) override {
    XLOG(FATAL) << "no handle refers to the wrapper";
  }

  CacheComponent& inner_;
};

struct ReadThread {
  // rdtsc ticks per lookup, the release of what it found included.
  std::vector<uint32_t> latency;
  uint64_t hits{0};
};

// Looks up keys picked at random from keys[first, last) until told to stop,
// FLAGS_dst_read_rate per second.
folly::coro::Task<void> readPaced(CacheComponent& cache,
                                  const std::vector<std::string>& keys,
                                  uint64_t first,
                                  uint64_t last,
                                  uint64_t seed,
                                  const std::atomic<bool>& stop,
                                  ReadThread& out) {
  const double interval = FLAGS_dst_read_rate == 0
                              ? 0
                              : 1e9 / static_cast<double>(FLAGS_dst_read_rate) /
                                    nsPerTick();
  out.latency.reserve(FLAGS_dst_read_rate == 0 ? 8u << 20
                                               : FLAGS_dst_read_rate * 30);
  uint64_t rng = seed * 0x9E3779B97F4A7C15ull | 1;
  const uint64_t start = ticks();
  for (uint64_t n = 0; !stop.load(std::memory_order_relaxed); ++n) {
    if (interval > 0) {
      const uint64_t due =
          start + static_cast<uint64_t>(static_cast<double>(n) * interval);
      while (ticks() < due) {
        _mm_pause();
      }
    }
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    const auto& key = keys[first + rng % (last - first)];
    const uint64_t t0 = ticks();
    {
      auto found = co_await cache.find(key);
      out.hits += found.hasValue() && found->has_value() ? 1 : 0;
    }
    const uint64_t t1 = ticks();
    if (out.latency.size() < out.latency.capacity()) {
      out.latency.push_back(clampTicks(t1 - t0));
    }
  }
}

void printLatency(const char* name, std::vector<uint32_t>& samples) {
  if (samples.empty()) {
    return;
  }
  std::sort(samples.begin(), samples.end());
  const auto at = [&samples](double quantile) {
    const auto index = static_cast<size_t>(
        quantile * static_cast<double>(samples.size() - 1));
    return static_cast<double>(samples[index]) * nsPerTick();
  };
  double sum = 0;
  for (auto sample : samples) {
    sum += static_cast<double>(sample);
  }
  std::printf(
      "LATENCY %s_ns: mean=%.0f p50=%.0f p90=%.0f p99=%.0f p999=%.0f "
      "p9999=%.0f max=%.0f\n",
      name, sum * nsPerTick() / static_cast<double>(samples.size()), at(0.50),
      at(0.90), at(0.99), at(0.999), at(0.9999), at(1.0));
}

// How many samples (already sorted by printLatency) took longer than a limit.
void printOver(const char* name,
               const std::vector<uint32_t>& sorted,
               double limitNs) {
  if (sorted.empty()) {
    return;
  }
  const auto limit = static_cast<uint32_t>(limitNs / nsPerTick());
  const auto over = static_cast<uint64_t>(
      sorted.end() - std::upper_bound(sorted.begin(), sorted.end(), limit));
  std::printf("STALL %s_over_%.0fus=%lu share=%.6f\n", name, limitNs / 1e3,
              static_cast<unsigned long>(over),
              static_cast<double>(over) / static_cast<double>(sorted.size()));
}

// Where a sample of the keys ended up: an item still in the source, one found
// (intact) in the destination, or one that is in neither.
struct Whereabouts {
  // Keys of the sample that were not in the source to begin with.
  uint64_t notThere{0};
  uint64_t sampled{0};
  uint64_t inSource{0};
  uint64_t inDestination{0};
  // In neither tier because the destination evicted it after its demotion.
  uint64_t evictedBelow{0};
  uint64_t missing{0};
  uint64_t corrupt{0};
};

enum class Probe { kAbsent, kIntact, kCorrupt };

folly::coro::Task<Probe> probe(CacheComponent& cache,
                               const std::string& key,
                               uint64_t id) {
  auto found = co_await cache.find(key);
  if (found.hasError() || !found->has_value()) {
    co_return Probe::kAbsent;
  }
  const auto& descriptor = found->value();
  const auto* bytes = static_cast<const char*>(descriptor.data());
  const bool ok = descriptor.size() == FLAGS_value_size &&
                  (FLAGS_value_size == 0 ||
                   (bytes[0] == patternOf(id) &&
                    bytes[FLAGS_value_size / 2] == patternOf(id) &&
                    bytes[FLAGS_value_size - 1] == patternOf(id)));
  co_return ok ? Probe::kIntact : Probe::kCorrupt;
}

// The keys a cache holds, read through its iterator, which leaves the LRU as
// it is (a find() moves an item that is read for the first time).
folly::coro::Task<std::unordered_set<std::string>> keysIn(
    CacheComponent& cache) {
  std::unordered_set<std::string> keys;
  auto items = cache.iterator();
  while (auto item = co_await items.next()) {
    keys.insert(item->key().str());
  }
  co_return keys;
}

// @param present  when given, only the keys in it are expected to be
//                 somewhere; the others are counted as notThere
folly::coro::Task<void> locate(
    Env& env,
    const std::vector<std::string>& keys,
    uint64_t first,
    uint64_t last,
    Whereabouts& out,
    const std::unordered_set<std::string>* present = nullptr) {
  const uint64_t step = std::max<uint64_t>(1, (last - first) / 20000);
  for (uint64_t id = first; id < last; id += step) {
    if (present != nullptr && present->count(keys[id]) == 0) {
      ++out.notThere;
      continue;
    }
    ++out.sampled;
    bool inSource = true;
    auto where = co_await probe(*env.src, keys[id], id);
    if (where == Probe::kAbsent) {
      inSource = false;
      where = co_await probe(*env.dst, keys[id], id);
    }
    if (where == Probe::kAbsent) {
      std::lock_guard lock(env.evictedBelow.mutex);
      env.evictedBelow.keys.count(keys[id]) != 0 ? ++out.evictedBelow
                                                 : ++out.missing;
    } else if (where == Probe::kCorrupt) {
      ++out.corrupt;
    } else {
      inSource ? ++out.inSource : ++out.inDestination;
    }
  }
}

// ------------------------------- reporting ------------------------------ //

folly::coro::Task<uint64_t> verify(Env& env, uint64_t count) {
  uint64_t bad = 0;
  const uint64_t step = std::max<uint64_t>(1, count / 2000);
  const std::string expected(FLAGS_value_size, '\0');
  for (uint64_t id = 0; id < count; id += step) {
    auto found = co_await env.dst->find(env.keys[id]);
    if (found.hasError() || !found->has_value()) {
      ++bad;
      continue;
    }
    const auto& descriptor = found->value();
    const auto* bytes = static_cast<const char*>(descriptor.data());
    bool ok = descriptor.size() == FLAGS_value_size;
    for (uint32_t i = 0; ok && i < FLAGS_value_size; ++i) {
      ok = bytes[i] == patternOf(id);
    }
    bad += !ok;
  }
  co_return bad;
}

void printStage(const char* name, uint64_t stageTicks, uint64_t items) {
  if (stageTicks == 0 || items == 0) {
    return;
  }
  std::printf(" %s=%.0f", name,
              static_cast<double>(stageTicks) * nsPerTick() /
                  static_cast<double>(items));
}

void printDsa(const Env& env) {
  if (env.dsa == nullptr) {
    return;
  }
  const auto stats = env.dsa->getStats();
  std::printf(
      "DSA supported=%d batches=%lu submit_fallbacks=%lu device_copies=%lu "
      "cpu_copies=%lu device_MB=%.0f cpu_MB=%.0f\n",
      DsaConnector::isSupported() ? 1 : 0,
      static_cast<unsigned long>(stats.batches),
      static_cast<unsigned long>(stats.submitFallbacks),
      static_cast<unsigned long>(stats.deviceCopies),
      static_cast<unsigned long>(stats.cpuCopies),
      static_cast<double>(stats.deviceBytes) / 1e6,
      static_cast<double>(stats.cpuBytes) / 1e6);
}

void report(const Env& env,
            const Counters& total,
            double seconds,
            double drainSeconds,
            const EvictState* evict) {
  const double items = static_cast<double>(std::max<uint64_t>(1, total.moved));
  std::printf(
      "RESULT mode=%s connector=%s value=%u batch=%u per_item=%d threads=%u "
      "coros=%u dst_full=%d src_node=%d dst_node=%d items=%lu missing=%lu "
      "failed=%lu secs=%.3f items_per_s=%.0f MB_per_s=%.0f ns_per_item=%.0f",
      FLAGS_mode.c_str(), FLAGS_connector.c_str(), FLAGS_value_size,
      FLAGS_batch, FLAGS_per_item ? 1 : 0, FLAGS_threads, FLAGS_coros,
      FLAGS_dst_full ? 1 : 0, FLAGS_src_node, FLAGS_dst_node,
      static_cast<unsigned long>(total.moved),
      static_cast<unsigned long>(total.missing),
      static_cast<unsigned long>(total.failed), seconds, items / seconds,
      items * FLAGS_value_size / seconds / 1e6, seconds * 1e9 / items);
  if (drainSeconds > 0) {
    std::printf(" drain_secs=%.3f", drainSeconds);
  }
  std::printf("\nSTAGES ns_per_item:");
  printStage("find", total.find, total.moved);
  printStage("allocate", total.allocate, total.moved);
  printStage("token", total.token, total.moved);
  printStage("detach", total.detach, total.moved);
  printStage("submit", total.submit, total.moved);
  printStage("transfer", total.transfer, total.moved);
  printStage("insert", total.insert, total.moved);
  printStage("remove", total.remove, total.moved);
  std::printf("\n");
  if (evict != nullptr) {
    const auto callbacks = evict->callbacks.load();
    std::printf(
        "EVICT action=%s callbacks=%lu callback_ns=%.0f submitted=%lu "
        "skipped=%lu\n",
        FLAGS_evict_action.c_str(), static_cast<unsigned long>(callbacks),
        callbacks == 0 ? 0.0
                       : static_cast<double>(evict->callbackTicks.load()) *
                             nsPerTick() / static_cast<double>(callbacks),
        static_cast<unsigned long>(evict->submitted.load()),
        static_cast<unsigned long>(evict->skipped.load()));
  }
  printDsa(env);
  std::fflush(stdout);
}

std::unique_ptr<Connector> makeConnector(Env& env) {
  if (FLAGS_connector == "memcpy") {
    return std::make_unique<MemcpyConnector>();
  }
  XCHECK_EQ(FLAGS_connector, "dsa") << "unknown --connector";
  auto connector = std::make_unique<DsaConnector>(DsaConnector::Config{
      .minOffloadBytes = FLAGS_dsa_min_bytes,
      .maxBatchOps = FLAGS_dsa_max_batch,
      .cacheControl = FLAGS_dsa_cc,
      .blockOnFault = FLAGS_dsa_bof,
      .yieldWhilePending = FLAGS_dsa_yield,
  });
  env.dsa = connector.get();
  return connector;
}

// Runs fn(threadIndex) on FLAGS_threads threads, released together, and
// returns the seconds from the release to the last one finishing.
template <typename Fn>
double runTimed(PerfControl& perf, uint32_t threads, Fn&& fn) {
  std::atomic<bool> go{false};
  std::vector<std::thread> workers;
  for (uint32_t t = 0; t < threads; ++t) {
    workers.emplace_back([&, t] {
      while (!go.load(std::memory_order_acquire)) {
        _mm_pause();
      }
      fn(t);
    });
  }
  perf.enable();
  const auto start = std::chrono::steady_clock::now();
  go.store(true, std::memory_order_release);
  for (auto& worker : workers) {
    worker.join();
  }
  const auto end = std::chrono::steady_clock::now();
  perf.disable();
  return std::chrono::duration<double>(end - start).count();
}

int runMoveModes(Env& env, PerfControl& perf, bool connectorOnly) {
  const uint32_t movers = FLAGS_threads * std::max<uint32_t>(1, FLAGS_coros);
  std::vector<Counters> counters(movers);
  const uint64_t share = FLAGS_items / movers;

  const double seconds = runTimed(perf, FLAGS_threads, [&](uint32_t thread) {
    std::vector<folly::coro::Task<void>> tasks;
    for (uint32_t c = 0; c < std::max<uint32_t>(1, FLAGS_coros); ++c) {
      const uint32_t mover = thread * std::max<uint32_t>(1, FLAGS_coros) + c;
      tasks.push_back(moveRange(env, connectorOnly, mover * share,
                                (mover + 1) * share, counters[mover]));
    }
    folly::coro::blockingWait(folly::coro::collectAllRange(std::move(tasks)));
  });

  Counters total;
  for (const auto& c : counters) {
    total.add(c);
  }
  report(env, total, seconds, 0, nullptr);
  if (!connectorOnly && !FLAGS_dst_full) {
    const auto bad = folly::coro::blockingWait(verify(env, share * movers));
    std::printf("VERIFY sampled_bad=%lu\n", static_cast<unsigned long>(bad));
    return bad == 0 ? 0 : 1;
  }
  return 0;
}

int runExecutorMode(Env& env, PerfControl& perf) {
  env.inFlight = std::make_unique<InFlightTransfers>();
  env.executor = std::make_unique<TransferExecutor>(FLAGS_threads);
  Counters counters;

  // One producer thread, as one evicting thread would be; the timed part
  // ends when the executor has drained.
  perf.enable();
  const auto start = std::chrono::steady_clock::now();
  folly::coro::blockingWait(produceRange(env, 0, FLAGS_items, counters));
  const auto produced = std::chrono::steady_clock::now();
  env.executor->closeAndDrain();
  const auto end = std::chrono::steady_clock::now();
  perf.disable();

  const double seconds = std::chrono::duration<double>(end - start).count();
  const double drain = std::chrono::duration<double>(end - produced).count();
  report(env, counters, seconds, drain, nullptr);
  std::printf("PRODUCER ns_per_item=%.0f\n",
              (seconds - drain) * 1e9 /
                  static_cast<double>(std::max<uint64_t>(1, counters.moved)));
  if (!FLAGS_dst_full) {
    const auto bad = folly::coro::blockingWait(verify(env, FLAGS_items));
    std::printf("VERIFY sampled_bad=%lu\n", static_cast<unsigned long>(bad));
    return bad == 0 ? 0 : 1;
  }
  return 0;
}

int runInsertMode(Env& env, PerfControl& perf, EvictState& evict) {
  XCHECK(FLAGS_demote == "none" || FLAGS_demote == "inline" ||
         FLAGS_demote == "worker")
      << "unknown --demote";
  const bool useWorker = FLAGS_demote == "worker";
  const bool demote = FLAGS_demote != "none";
  const uint32_t fgThreads = std::max<uint32_t>(1, FLAGS_fg_threads);
  const uint32_t rounds = std::max<uint32_t>(1, FLAGS_coros);
  const uint64_t perThread = FLAGS_items / fgThreads;

  // The executor and the registry must exist before the source, whose
  // eviction callback uses them.
  setMemoryNode(-1);
  env.inFlight = std::make_unique<InFlightTransfers>();
  env.executor = std::make_unique<TransferExecutor>(FLAGS_threads);
  EvictionCallback callback =
      [&env, &evict, demote](const interface::CacheItem& item) noexcept {
        if (!evict.armed.load(std::memory_order_relaxed)) {
          return;
        }
        const uint64_t t0 = ticks();
        if (demote) {
          DetachedItem detached(item);
          auto token = env.inFlight->tryAcquireTransferToken(item.getKey());
          if (token.has_value() &&
              env.executor
                  ->submit(std::move(detached), *env.dst, *env.connector,
                           std::move(*token))
                  .hasValue()) {
            evict.submitted.fetch_add(1, std::memory_order_relaxed);
          } else {
            evict.skipped.fetch_add(1, std::memory_order_relaxed);
          }
        }
        evict.callbackTicks.fetch_add(ticks() - t0, std::memory_order_relaxed);
        evict.callbacks.fetch_add(1, std::memory_order_relaxed);
      };

  const uint32_t minThreads =
      useWorker ? std::max<uint32_t>(1, FLAGS_bg_workers) : 0;
  const uint32_t maxThreads = std::max(minThreads, FLAGS_bg_max_workers);
  setMemoryNode(FLAGS_src_node);
  env.src =
      makeCache("transfer-bench-src", FLAGS_src_items, std::move(callback));
  if (FLAGS_claim_per_hold >= 0) {
    env.src->setEvictionCandidatesPerLockHold(
        static_cast<size_t>(FLAGS_claim_per_hold));
  }
  // Overfill, so the cache is full and the next insert evicts. The callback
  // is not armed yet: what the fill evicts is dropped.
  const uint64_t perSlab = Slab::kSize / allocSizeForValue();
  const uint64_t capacity = (FLAGS_src_items + perSlab - 1) / perSlab * perSlab;
  env.keys = makeKeys('k', capacity + capacity / 10 + 1024);
  folly::coro::blockingWait(
      fill(*env.src, env.keys, 0, env.keys.size(), env.nowSec));
  const uint64_t firstSurvivor = env.keys.size() - capacity;
  // An LRU in one piece keeps exactly the last `capacity` keys. A sharded
  // one evicts from a shard picked at random, so a few of those keys are
  // gone and a few older ones are still here: what is checked afterwards is
  // what the source really held at this point.
  const auto heldBefore = folly::coro::blockingWait(keysIn(*env.src));
  const auto newKeys = makeKeys('n', perThread * fgThreads);
  setMemoryNode(-1);

  OneCallPerItem dstOneByOne(*env.dst);
  CacheComponent& workerDst =
      FLAGS_dst_batch ? static_cast<CacheComponent&>(*env.dst) : dstOneByOne;

  std::unique_ptr<BackgroundTransferWorker> worker;
  BackgroundTransferWorker::Stats before;
  if (useWorker) {
    BackgroundTransferWorker::Config config;
    config.batchSize = std::max<uint32_t>(1, FLAGS_batch);
    config.minBatchSize =
        FLAGS_bg_min_batch == 0
            ? config.batchSize
            : std::min<size_t>(FLAGS_bg_min_batch, config.batchSize);
    config.freeTarget = FLAGS_bg_free_target;
    config.concurrentRounds = rounds;
    config.idleSleep = std::chrono::microseconds(FLAGS_bg_idle_us);
    config.threads = minThreads;
    config.maxThreads = maxThreads;
    config.scaleUpAfter = std::chrono::microseconds(FLAGS_bg_scale_up_us);
    config.scaleDownWindow =
        std::chrono::milliseconds(FLAGS_bg_scale_window_ms);
    config.parkBelow = FLAGS_bg_park_below;
    worker = std::make_unique<BackgroundTransferWorker>(
        *env.src, workerDst, *env.connector,
        FLAGS_bg_registry ? env.inFlight.get() : nullptr, config);
    worker->start();
    // Not timed: the worker brings the full source down to its target, and
    // the threads that joined for that park again.
    for (;;) {
      const auto earlier = worker->getStats();
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      const auto later = worker->getStats();
      if (later.moved == earlier.moved &&
          later.idleRounds > earlier.idleRounds &&
          later.activeThreads == minThreads) {
        break;
      }
    }
    before = worker->getStats();
  }

  // Lookups in the destination while the worker fills it. A full destination
  // is read where it was prefilled; an empty one where the source's old
  // items arrive (a lookup misses until its item has been demoted). The
  // first lookup of an item takes the LRU lock to move it.
  const auto& readKeys = FLAGS_dst_full ? env.dstKeys : env.keys;
  const uint64_t readFirst = FLAGS_dst_full ? 0 : firstSurvivor;
  std::vector<ReadThread> readers(FLAGS_dst_readers);
  std::vector<std::thread> readerThreads;
  std::atomic<bool> stopReaders{false};
  for (uint32_t r = 0; r < FLAGS_dst_readers; ++r) {
    readerThreads.emplace_back([&, r] {
      folly::coro::blockingWait(readPaced(*env.dst, readKeys, readFirst,
                                          readKeys.size(), r + 1, stopReaders,
                                          readers[r]));
    });
  }
  const uint64_t dstEvictionsBefore =
      env.dst->get().getGlobalCacheStats().numEvictions;

  std::vector<InsertThread> threads(fgThreads);
  evict.armed.store(true);
  const uint64_t cpuBefore = cpuNs(CLOCK_PROCESS_CPUTIME_ID);
  const double seconds = runTimed(perf, fgThreads, [&](uint32_t thread) {
    const uint64_t cpuStart = cpuNs(CLOCK_THREAD_CPUTIME_ID);
    const SchedStat schedStart = readSchedStat();
    folly::coro::blockingWait(insertPaced(*env.src, newKeys,
                                          thread * perThread,
                                          (thread + 1) * perThread, env.nowSec,
                                          threads[thread]));
    const SchedStat schedEnd = readSchedStat();
    threads[thread].cpuNs = cpuNs(CLOCK_THREAD_CPUTIME_ID) - cpuStart;
    threads[thread].runqueueWaitNs = schedEnd.waitNs - schedStart.waitNs;
    threads[thread].slices = schedEnd.slices - schedStart.slices;
  });
  const uint64_t cpuAfter = cpuNs(CLOCK_PROCESS_CPUTIME_ID);
  BackgroundTransferWorker::Stats after;
  if (worker) {
    after = worker->getStats();
  }
  const uint64_t dstEvictions =
      env.dst->get().getGlobalCacheStats().numEvictions - dstEvictionsBefore;
  stopReaders.store(true);
  for (auto& thread : readerThreads) {
    thread.join();
  }
  if (worker) {
    worker->stop();
  }
  const auto drainStart = std::chrono::steady_clock::now();
  env.executor->closeAndDrain();
  const double drain = std::chrono::duration<double>(
                           std::chrono::steady_clock::now() - drainStart)
                           .count();
  evict.armed.store(false);

  uint64_t inserted = 0;
  uint64_t failed = 0;
  uint64_t fgCpuNs = 0;
  uint64_t fgWaitNs = 0;
  uint64_t fgSlices = 0;
  std::vector<uint32_t> service;
  std::vector<uint32_t> response;
  std::vector<uint32_t> allocateStage;
  std::vector<uint32_t> insertStage;
  for (const auto& thread : threads) {
    allocateStage.insert(allocateStage.end(), thread.allocate.begin(),
                         thread.allocate.end());
    insertStage.insert(insertStage.end(), thread.insert.begin(),
                       thread.insert.end());
    inserted += thread.inserted;
    failed += thread.failed;
    fgCpuNs += thread.cpuNs;
    fgWaitNs += thread.runqueueWaitNs;
    fgSlices += thread.slices;
    service.insert(service.end(), thread.service.begin(), thread.service.end());
    response.insert(response.end(), thread.response.begin(),
                    thread.response.end());
  }
  std::vector<uint32_t> dstFind;
  uint64_t dstHits = 0;
  for (const auto& reader : readers) {
    dstFind.insert(dstFind.end(), reader.latency.begin(), reader.latency.end());
    dstHits += reader.hits;
  }
  const double perInsert = static_cast<double>(std::max<uint64_t>(1, inserted));

  std::printf(
      "RESULT mode=insert demote=%s connector=%s value=%u src_items=%lu "
      "fg_threads=%u rate=%lu workers=%u batch=%u min_batch=%u coros=%u "
      "executor_threads=%u "
      "registry=%d lru_shards=%u src_node=%d dst_node=%d inserts=%lu "
      "failed=%lu secs=%.3f "
      "inserts_per_s=%.0f drain_secs=%.3f\n",
      FLAGS_demote.c_str(), FLAGS_connector.c_str(), FLAGS_value_size,
      static_cast<unsigned long>(capacity), fgThreads,
      static_cast<unsigned long>(FLAGS_rate), minThreads, FLAGS_batch,
      FLAGS_bg_min_batch == 0 ? FLAGS_batch : FLAGS_bg_min_batch, rounds,
      FLAGS_threads, FLAGS_bg_registry ? 1 : 0, FLAGS_lru_shards,
      FLAGS_src_node, FLAGS_dst_node,
      static_cast<unsigned long>(inserted), static_cast<unsigned long>(failed),
      seconds, perInsert / seconds, drain);
  printLatency("service", service);
  printLatency("response", response);
  printLatency("allocate", allocateStage);
  printLatency("insert", insertStage);
  // An insert that waited on a folly::DistributedMutex past its spin limit
  // slept for 500 us (plus timer slack) before it tried again.
  printOver("service", service, 400e3);
  printOver("allocate", allocateStage, 400e3);
  printOver("insert", insertStage, 400e3);
  // The destination: how it was driven, what it evicted during the timed
  // loop, and what a lookup in it cost meanwhile.
  std::printf(
      "DST full=%d batch=%d per_hold=%d prefetch=%d evictions=%lu readers=%u "
      "read_rate=%lu lookups=%lu hits=%lu\n",
      FLAGS_dst_full ? 1 : 0, FLAGS_dst_batch ? 1 : 0, FLAGS_dst_per_hold,
      FLAGS_dst_prefetch ? 1 : 0,
      static_cast<unsigned long>(dstEvictions), FLAGS_dst_readers,
      static_cast<unsigned long>(FLAGS_dst_read_rate),
      static_cast<unsigned long>(dstFind.size()),
      static_cast<unsigned long>(dstHits));
  printLatency("dst_find", dstFind);
  printOver("dst_find", dstFind, 400e3);

  const auto callbacks = evict.callbacks.load();
  std::printf(
      "EVICT inline_evictions=%lu share_of_inserts=%.4f callback_ns=%.0f "
      "submitted=%lu skipped=%lu\n",
      static_cast<unsigned long>(callbacks),
      static_cast<double>(callbacks) / perInsert,
      callbacks == 0 ? 0.0
                     : static_cast<double>(evict.callbackTicks.load()) *
                           nsPerTick() / static_cast<double>(callbacks),
      static_cast<unsigned long>(evict.submitted.load()),
      static_cast<unsigned long>(evict.skipped.load()));
  if (worker) {
    const uint64_t moved = after.moved - before.moved;
    const double perMoved = static_cast<double>(std::max<uint64_t>(1, moved));
    std::printf(
        "WORKER rounds=%lu idle_rounds=%lu candidates=%lu moved=%lu "
        "items_per_round=%.1f busy=%lu cancelled=%lu allocate_failed=%lu "
        "transfer_failed=%lu insert_failed=%lu remove_failed=%lu | "
        "ns_per_item: candidates=%.0f allocate=%.0f transfer=%.0f insert=%.0f "
        "remove=%.0f\n",
        static_cast<unsigned long>(after.rounds - before.rounds),
        static_cast<unsigned long>(after.idleRounds - before.idleRounds),
        static_cast<unsigned long>(after.candidates - before.candidates),
        static_cast<unsigned long>(moved),
        perMoved / static_cast<double>(
                       std::max<uint64_t>(1, after.rounds - before.rounds)),
        static_cast<unsigned long>(after.busy - before.busy),
        static_cast<unsigned long>(after.cancelled - before.cancelled),
        static_cast<unsigned long>(after.allocateFailed -
                                   before.allocateFailed),
        static_cast<unsigned long>(after.transferFailed -
                                   before.transferFailed),
        static_cast<unsigned long>(after.insertFailed - before.insertFailed),
        static_cast<unsigned long>(after.removeFailed - before.removeFailed),
        static_cast<double>(after.candidatesNs - before.candidatesNs) /
            perMoved,
        static_cast<double>(after.allocateNs - before.allocateNs) / perMoved,
        static_cast<double>(after.transferNs - before.transferNs) / perMoved,
        static_cast<double>(after.insertNs - before.insertNs) / perMoved,
        static_cast<double>(after.removeNs - before.removeNs) / perMoved);
    // How the worker's threads followed the load over the timed loop.
    // backlogged: full rounds with a batch or more still to go behind them;
    // saturated: those that ran with every thread already running.
    std::printf(
        "POOL threads=%u max_threads=%u avg_running=%.2f starts=%lu parks=%lu "
        "backlogged_rounds=%lu saturated_rounds=%lu returned=%lu "
        "per_hold=%d\n",
        minThreads, maxThreads,
        static_cast<double>(after.activeThreadNs - before.activeThreadNs) /
            (seconds * 1e9),
        static_cast<unsigned long>(after.threadStarts - before.threadStarts),
        static_cast<unsigned long>(after.threadParks - before.threadParks),
        static_cast<unsigned long>(after.backloggedRounds -
                                   before.backloggedRounds),
        static_cast<unsigned long>(after.saturatedRounds -
                                   before.saturatedRounds),
        static_cast<unsigned long>(after.returned - before.returned),
        FLAGS_claim_per_hold);
  }
  // Everything the process ran besides the inserting threads: the worker,
  // or the transfer executor's threads. The destination's readers are taken
  // out: each waits for its next lookup in a spin, a whole CPU for the time
  // of the loop.
  const uint64_t readerCpuNs =
      static_cast<uint64_t>(seconds * 1e9) * FLAGS_dst_readers;
  const uint64_t totalCpuNs = cpuAfter - cpuBefore;
  std::printf("BGCPU ns_per_insert=%.0f fg_ns_per_insert=%.0f\n",
              static_cast<double>(totalCpuNs -
                                  std::min(totalCpuNs, fgCpuNs + readerCpuNs)) /
                  perInsert,
              static_cast<double>(fgCpuNs) / perInsert);
  // How often the inserting threads left their CPU, and how long they then
  // waited to get one back. They never sleep on purpose, so many switches
  // with little waiting means they blocked (on a lock).
  std::printf("SCHED fg_runqueue_wait_ms=%.3f fg_switches=%lu\n",
              static_cast<double>(fgWaitNs) / 1e6,
              static_cast<unsigned long>(fgSlices));
  printDsa(env);

  Whereabouts oldItems;
  Whereabouts newItems;
  folly::coro::blockingWait(locate(env, env.keys, firstSurvivor,
                                   env.keys.size(), oldItems, &heldBefore));
  folly::coro::blockingWait(
      locate(env, newKeys, 0, newKeys.size(), newItems));
  // not_there: sampled keys of the last `capacity` filled that the fill
  // itself had evicted (only a sharded LRU does that); they are not part of
  // `sampled`.
  for (const auto& [name, where] :
       {std::pair<const char*, const Whereabouts&>{"old", oldItems},
        std::pair<const char*, const Whereabouts&>{"new", newItems}}) {
    std::printf(
        "VERIFY set=%s not_there=%lu sampled=%lu in_src=%lu in_dst=%lu "
        "evicted_below=%lu missing=%lu corrupt=%lu\n",
        name, static_cast<unsigned long>(where.notThere),
        static_cast<unsigned long>(where.sampled),
        static_cast<unsigned long>(where.inSource),
        static_cast<unsigned long>(where.inDestination),
        static_cast<unsigned long>(where.evictedBelow),
        static_cast<unsigned long>(where.missing),
        static_cast<unsigned long>(where.corrupt));
  }
  std::fflush(stdout);
  return oldItems.corrupt + newItems.corrupt == 0 ? 0 : 1;
}

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  nsPerTick();
  PerfControl perf;
  Env env;
  env.nowSec = util::getCurrentTimeSec();
  env.connector = makeConnector(env);

  const bool evictMode = FLAGS_mode == "evict";
  const bool insertMode = FLAGS_mode == "insert";
  const uint64_t headroom = FLAGS_items / 10 + 1024;
  // Insert mode also demotes what the worker frees before the timed part.
  const uint64_t dstItems =
      FLAGS_items + headroom + (insertMode ? FLAGS_src_items / 4 : 0);

  // The destination first, with its memory on its node and faulted in.
  setMemoryNode(FLAGS_dst_node);
  env.dst = makeCache("transfer-bench-dst", dstItems,
                      [&env](const interface::CacheItem& item) noexcept {
                        const auto key = item.getKey();
                        if (key.empty() || key[0] == 'd') {
                          return;
                        }
                        std::lock_guard lock(env.evictedBelow.mutex);
                        env.evictedBelow.keys.insert(key.str());
                      });
  if (FLAGS_dst_per_hold >= 0) {
    env.dst->setBatchItemsPerLockHold(static_cast<size_t>(FLAGS_dst_per_hold));
  }
  env.dst->setBatchPrefetch(FLAGS_dst_prefetch);
  folly::coro::blockingWait(
      faultInDestination(*env.dst, dstItems, env.nowSec, env.dstKeys));

  EvictState evict;
  if (insertMode) {
    return runInsertMode(env, perf, evict);
  }
  if (evictMode) {
    // The executor and the registry must exist before the source, whose
    // eviction callback uses them.
    setMemoryNode(-1);
    env.inFlight = std::make_unique<InFlightTransfers>();
    env.executor = std::make_unique<TransferExecutor>(FLAGS_threads);
    EvictionCallback callback;
    if (FLAGS_evict_action != "none") {
      XCHECK(FLAGS_evict_action == "detach" || FLAGS_evict_action == "submit")
          << "unknown --evict_action";
      const bool submit = FLAGS_evict_action == "submit";
      callback = [&env, &evict, submit](const interface::CacheItem& item) noexcept {
        if (!evict.armed.load(std::memory_order_relaxed)) {
          return;
        }
        const uint64_t t0 = ticks();
        DetachedItem detached(item);
        if (submit) {
          auto token = env.inFlight->tryAcquireTransferToken(item.getKey());
          if (token.has_value() &&
              env.executor
                  ->submit(std::move(detached), *env.dst, *env.connector,
                           std::move(*token))
                  .hasValue()) {
            evict.submitted.fetch_add(1, std::memory_order_relaxed);
          } else {
            evict.skipped.fetch_add(1, std::memory_order_relaxed);
          }
        }
        evict.callbackTicks.fetch_add(ticks() - t0, std::memory_order_relaxed);
        evict.callbacks.fetch_add(1, std::memory_order_relaxed);
      };
    }
    setMemoryNode(FLAGS_src_node);
    env.src = makeCache("transfer-bench-src", FLAGS_items, std::move(callback));
    // Overfill, so the cache is full and the next insert evicts.
    env.keys = makeKeys('k', FLAGS_items + headroom);
    folly::coro::blockingWait(
        fill(*env.src, env.keys, 0, env.keys.size(), env.nowSec));
    const auto newKeys = makeKeys('n', FLAGS_items);
    setMemoryNode(-1);

    Counters counters;
    evict.armed.store(true);
    perf.enable();
    const auto start = std::chrono::steady_clock::now();
    folly::coro::blockingWait(
        insertNew(*env.src, newKeys, env.nowSec, counters));
    const auto inserted = std::chrono::steady_clock::now();
    env.executor->closeAndDrain();
    const auto end = std::chrono::steady_clock::now();
    perf.disable();
    evict.armed.store(false);

    const double seconds =
        std::chrono::duration<double>(inserted - start).count();
    const double drain = std::chrono::duration<double>(end - inserted).count();
    report(env, counters, seconds, drain, &evict);
    return 0;
  }

  setMemoryNode(FLAGS_src_node);
  env.src = makeCache("transfer-bench-src", FLAGS_items + headroom);
  env.keys = makeKeys('k', FLAGS_items);
  folly::coro::blockingWait(
      fill(*env.src, env.keys, 0, FLAGS_items, env.nowSec));
  setMemoryNode(-1);

  if (FLAGS_mode == "connector") {
    return runMoveModes(env, perf, /* connectorOnly */ true);
  }
  if (FLAGS_mode == "batch") {
    return runMoveModes(env, perf, /* connectorOnly */ false);
  }
  XCHECK_EQ(FLAGS_mode, "executor") << "unknown --mode";
  return runExecutorMode(env, perf);
}
