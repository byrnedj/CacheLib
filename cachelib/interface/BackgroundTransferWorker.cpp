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

#include "cachelib/interface/BackgroundTransferWorker.h"

#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/logging/xlog.h>
#include <folly/system/ThreadName.h>

#include <fmt/format.h>

#include <algorithm>
#include <stdexcept>
#include <utility>
#include <vector>

#include "cachelib/common/Time.h"

namespace facebook::cachelib::interface {

namespace {

using Clock = std::chrono::steady_clock;

uint64_t nsBetween(Clock::time_point from, Clock::time_point to) {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(to - from).count());
}

void add(std::atomic<uint64_t>& counter, uint64_t value = 1) {
  counter.fetch_add(value, std::memory_order_relaxed);
}

BackgroundTransferWorker::Config validate(
    BackgroundTransferWorker::Config config) {
  if (config.batchSize == 0) {
    throw std::invalid_argument("batchSize must be > 0");
  }
  if (config.minBatchSize == 0 || config.minBatchSize > config.batchSize) {
    throw std::invalid_argument("minBatchSize must be in [1, batchSize]");
  }
  if (config.concurrentRounds == 0) {
    throw std::invalid_argument("concurrentRounds must be > 0");
  }
  if (!(config.freeTarget > 0) || config.freeTarget > 1) {
    throw std::invalid_argument("freeTarget must be in (0, 1]");
  }
  if (config.threads == 0) {
    throw std::invalid_argument("threads must be > 0");
  }
  if (!(config.parkBelow > 0) || config.parkBelow > 1) {
    throw std::invalid_argument("parkBelow must be in (0, 1]");
  }
  return config;
}

} // namespace

// Owns the handles of a round's candidates. Whatever is still here when the
// round ends, by any path, goes back into the source's eviction order: a
// claimed item that is merely dropped would never be evicted again.
class BackgroundTransferWorker::Claims {
 public:
  Claims(BackgroundTransferWorker& worker, std::vector<ReadDescriptor>&& items)
      : worker_(worker) {
    handles_.reserve(items.size());
    for (auto& item : items) {
      if (item && item.isHandleBacked()) {
        handles_.push_back(std::move(item).release());
      } else {
        // Nothing to remove from the source afterwards; not ours to move.
        add(worker_.counters_.transferFailed);
      }
    }
    held_ = handles_.size();
    worker_.held_.fetch_add(held_, std::memory_order_relaxed);
  }

  ~Claims() {
    for (auto* handles : {&handles_, &removing_}) {
      size_t left = 0;
      for (const auto& handle : *handles) {
        left += handle ? 1 : 0;
      }
      if (left != 0) {
        add(worker_.counters_.returned, left);
        worker_.source_.returnEvictionCandidates(std::move(*handles));
      }
    }
    worker_.held_.fetch_sub(held_, std::memory_order_relaxed);
  }

  Claims(const Claims&) = delete;
  Claims& operator=(const Claims&) = delete;

  size_t size() const noexcept { return handles_.size(); }
  ReadHandle& operator[](size_t index) noexcept { return handles_[index]; }

  // The handles to pass to the source's removeBatch(): addToRemoving() moves
  // one there. They stay owned here, so one the source did not remove goes
  // back like the others.
  void addToRemoving(size_t index) {
    removing_.push_back(std::move(handles_[index]));
  }
  std::vector<ReadHandle>& removing() noexcept { return removing_; }

 private:
  BackgroundTransferWorker& worker_;
  std::vector<ReadHandle> handles_;
  std::vector<ReadHandle> removing_;
  size_t held_{0};
};

BackgroundTransferWorker::BackgroundTransferWorker(CacheComponent& source,
                                                   CacheComponent& destination,
                                                   Connector& connector,
                                                   InFlightTransfers* inFlight,
                                                   Config config)
    : source_(source),
      destination_(destination),
      connector_(connector),
      inFlight_(inFlight),
      config_(validate(std::move(config))),
      maxThreads_(std::max(config_.threads, config_.maxThreads)) {}

BackgroundTransferWorker::~BackgroundTransferWorker() { stop(); }

void BackgroundTransferWorker::start() {
  if (!threads_.empty()) {
    return;
  }
  {
    std::lock_guard lock(scaleMutex_);
    stopRequested_.store(false, std::memory_order_relaxed);
    backloggedSince_.store(0, std::memory_order_relaxed);
    runningSince_ = Clock::now();
    running_.store(config_.threads, std::memory_order_relaxed);
  }
  // Every thread exists from the start; the ones beyond `threads` wait,
  // parked, for a backlog.
  threads_.reserve(maxThreads_);
  for (size_t i = 0; i < maxThreads_; ++i) {
    threads_.push_back(std::make_unique<Thread>());
  }
  for (size_t i = 0; i < maxThreads_; ++i) {
    threads_[i]->thread = std::thread([this, i] { run(i); });
  }
}

void BackgroundTransferWorker::stop() noexcept {
  if (threads_.empty()) {
    return;
  }
  {
    std::lock_guard lock(scaleMutex_);
    stopRequested_.store(true, std::memory_order_relaxed);
  }
  scaleCv_.notify_all();
  for (auto& thread : threads_) {
    thread->thread.join();
  }
  std::lock_guard lock(scaleMutex_);
  setRunningLocked(0);
  threads_.clear();
}

void BackgroundTransferWorker::setRunningLocked(size_t running) {
  const auto now = Clock::now();
  activeThreadNs_ += running_.load(std::memory_order_relaxed) *
                     nsBetween(runningSince_, now);
  runningSince_ = now;
  running_.store(running, std::memory_order_relaxed);
}

void BackgroundTransferWorker::run(size_t index) {
  folly::setThreadName(index == 0
                           ? config_.threadName
                           : fmt::format("{}-{}", config_.threadName, index));
  try {
    std::vector<folly::coro::Task<void>> loops;
    loops.reserve(config_.concurrentRounds);
    for (size_t i = 0; i < config_.concurrentRounds; ++i) {
      loops.push_back(loop(index));
    }
    folly::coro::blockingWait(folly::coro::collectAllRange(std::move(loops)));
  } catch (const std::exception& e) {
    XLOG(ERR) << "Background transfer thread " << index
              << " stopped by an exception: " << e.what();
  }
}

bool BackgroundTransferWorker::waitToRun(size_t index) {
  const auto parked = Clock::now();
  std::unique_lock lock(scaleMutex_);
  scaleCv_.wait(lock, [this, index] {
    return stopRequested_.load(std::memory_order_relaxed) ||
           index < running_.load(std::memory_order_relaxed);
  });
  threads_[index]->restedNs.fetch_add(nsBetween(parked, Clock::now()),
                                      std::memory_order_relaxed);
  return stopRequested_.load(std::memory_order_relaxed);
}

folly::coro::Task<void> BackgroundTransferWorker::loop(size_t index) {
  Thread& self = *threads_[index];
  // Only the loop that finds the thread with no round in progress parks or
  // sleeps; the thread's other loops are suspended in a round then or about
  // to find the same.
  auto windowStart = Clock::now();
  std::vector<uint64_t> restedAtWindowStart;
  while (!stopRequested_.load(std::memory_order_relaxed)) {
    if (index >= running_.load(std::memory_order_relaxed)) {
      if (self.roundsInProgress != 0) {
        // Another loop of this thread is waiting on its copies: parking the
        // thread now would leave that round's candidates claimed.
        co_await folly::coro::co_reschedule_on_current_executor;
        continue;
      }
      if (waitToRun(index)) {
        break;
      }
      windowStart = Clock::now();
      restedAtWindowStart.clear();
      continue;
    }

    if (self.roundsInProgress != 0 && Clock::now() < self.askAgainAt) {
      // The source had nothing more a moment ago. Keep the thread turning
      // for the loop that is waiting on its copies, without asking the
      // source (which costs it a lock per allocation class) on every turn.
      co_await folly::coro::co_reschedule_on_current_executor;
      continue;
    }

    ++self.roundsInProgress;
    const size_t taken = co_await runRound();
    --self.roundsInProgress;

    if (taken == 0) {
      if (self.roundsInProgress != 0) {
        // Let the loop that is waiting on its copies run instead of sleeping
        // on top of it.
        self.askAgainAt = Clock::now() + config_.idleSleep;
        co_await folly::coro::co_reschedule_on_current_executor;
      } else {
        const auto asleep = Clock::now();
        std::this_thread::sleep_for(config_.idleSleep);
        self.restedNs.fetch_add(nsBetween(asleep, Clock::now()),
                                std::memory_order_relaxed);
      }
    }

    if (index >= config_.threads &&
        index + 1 == running_.load(std::memory_order_relaxed) &&
        shouldPark(index, Clock::now(), windowStart, restedAtWindowStart)) {
      std::lock_guard lock(scaleMutex_);
      if (index + 1 == running_.load(std::memory_order_relaxed)) {
        setRunningLocked(index);
        add(counters_.threadParks);
      }
    }
  }
}

bool BackgroundTransferWorker::shouldPark(
    size_t index,
    Clock::time_point now,
    Clock::time_point& windowStart,
    std::vector<uint64_t>& restedAtWindowStart) {
  const auto snapshot = [this, index, &restedAtWindowStart] {
    restedAtWindowStart.resize(index + 1);
    for (size_t i = 0; i <= index; ++i) {
      restedAtWindowStart[i] =
          threads_[i]->restedNs.load(std::memory_order_relaxed);
    }
  };
  if (restedAtWindowStart.size() != index + 1) {
    // The first look since this thread joined: start a window.
    snapshot();
    windowStart = now;
    return false;
  }
  const uint64_t window = nsBetween(windowStart, now);
  if (now < windowStart + config_.scaleDownWindow) {
    return false;
  }
  // Time threads 0..index spent in rounds over the window: all of it but
  // their idle sleeps.
  uint64_t busy = 0;
  for (size_t i = 0; i <= index; ++i) {
    const uint64_t rested =
        threads_[i]->restedNs.load(std::memory_order_relaxed) -
        restedAtWindowStart[i];
    busy += window - std::min(window, rested);
  }
  snapshot();
  windowStart = now;
  // `index` threads would be left without this one.
  return static_cast<double>(busy) <
         config_.parkBelow * static_cast<double>(index) *
             static_cast<double>(window);
}

void BackgroundTransferWorker::noteRound(size_t offered,
                                         size_t backlog,
                                         Clock::time_point now) {
  if (offered < config_.batchSize || backlog < config_.batchSize) {
    if (backloggedSince_.load(std::memory_order_relaxed) != 0) {
      backloggedSince_.store(0, std::memory_order_relaxed);
    }
    return;
  }
  add(counters_.backloggedRounds);
  const size_t running = running_.load(std::memory_order_relaxed);
  if (running == 0) {
    // Rounds run by the caller: there are no threads to add.
    return;
  }
  const int64_t nowNs = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            now.time_since_epoch())
                            .count();
  int64_t since = backloggedSince_.load(std::memory_order_relaxed);
  if (since == 0) {
    backloggedSince_.compare_exchange_strong(since, nowNs,
                                             std::memory_order_relaxed);
    return;
  }
  if (nowNs - since <
      std::chrono::duration_cast<std::chrono::nanoseconds>(config_.scaleUpAfter)
          .count()) {
    return;
  }
  if (running >= maxThreads_) {
    add(counters_.saturatedRounds);
    return;
  }
  {
    std::lock_guard lock(scaleMutex_);
    if (stopRequested_.load(std::memory_order_relaxed) ||
        running_.load(std::memory_order_relaxed) != running) {
      return;
    }
    setRunningLocked(running + 1);
    // The new thread gets the same time to show that it is enough.
    backloggedSince_.store(nowNs, std::memory_order_relaxed);
    add(counters_.threadStarts);
  }
  scaleCv_.notify_all();
}

folly::coro::Task<size_t> BackgroundTransferWorker::runRound() {
  const auto roundStart = Clock::now();
  auto answer = co_await source_.evictionCandidates(EvictionCandidateRequest{
      .maxItems = config_.batchSize,
      .minItems = config_.minBatchSize,
      .freeTarget = config_.freeTarget,
      .held = held_.load(std::memory_order_relaxed)});
  if (answer.hasError()) {
    add(counters_.candidateErrors);
    XLOG_EVERY_MS(ERR, 10000)
        << source_.getName()
        << " cannot offer eviction candidates: " << answer.error();
    co_return 0;
  }
  auto offered = std::move(answer).value();
  const auto candidatesDone = Clock::now();
  add(counters_.candidatesNs, nsBetween(roundStart, candidatesDone));
  const size_t count = offered.items.size();
  noteRound(count, offered.backlog, candidatesDone);
  if (count == 0) {
    add(counters_.idleRounds);
    co_return 0;
  }
  add(counters_.rounds);
  add(counters_.candidates, count);

  // The tokens are declared first so that they are released last: a
  // registration outlives the handle of the item it covers. `wanted` are the
  // claims to allocate room for, with a token each; batch[j] is the claim
  // that entry j of the tokens and of the connector's arguments belongs to.
  std::vector<InFlightTransfers::TransferToken> wantedTokens;
  std::vector<InFlightTransfers::TransferToken> tokens;
  Claims claims(*this, std::move(offered.items));
  std::vector<size_t> wanted;
  std::vector<AllocateRequest> requests;
  wantedTokens.reserve(count);
  wanted.reserve(count);
  requests.reserve(count);

  size_t taken = 0;
  const uint32_t now = util::getCurrentTimeSec();
  for (size_t i = 0; i < claims.size(); ++i) {
    auto& handle = claims[i];
    const uint32_t creationTime = handle->getCreationTime();
    const uint32_t expiryTime = handle->getExpiryTime();
    if (expiryTime != 0 && (expiryTime <= now || expiryTime <= creationTime)) {
      auto removed = co_await source_.remove(std::move(handle));
      if (removed.hasValue()) {
        add(counters_.expired);
        ++taken;
      } else {
        add(counters_.removeFailed);
      }
      continue;
    }

    // The key is read from the source item, which the claim keeps alive.
    InFlightTransfers::TransferToken token;
    if (inFlight_ != nullptr) {
      auto acquired = inFlight_->tryAcquireTransferToken(handle->getKey());
      if (!acquired.has_value()) {
        add(counters_.busy);
        continue;
      }
      token = std::move(*acquired);
    }
    wantedTokens.push_back(std::move(token));
    wanted.push_back(i);
    requests.push_back(
        AllocateRequest{.key = handle->getKey(),
                        .size = handle->getMemorySize(),
                        .creationTime = creationTime,
                        .ttlSecs =
                            expiryTime == 0 ? 0 : expiryTime - creationTime});
  }
  if (wanted.empty()) {
    add(counters_.allocateNs, nsBetween(candidatesDone, Clock::now()));
    co_return taken;
  }

  // One call for the room of the whole round, so a destination that
  // allocates a batch for less than its items one by one gets to.
  auto allocated = co_await destination_.allocateBatch(std::move(requests));
  if (allocated.size() != wanted.size()) {
    // A destination that breaks the one-result-per-request contract: no
    // allocation can be matched to its item, so nothing is moved.
    add(counters_.allocateFailed, wanted.size());
    add(counters_.allocateNs, nsBetween(candidatesDone, Clock::now()));
    co_return taken;
  }

  std::vector<size_t> batch;
  std::vector<ReadDescriptor> sources;
  std::vector<AllocatedDescriptor> destinations;
  tokens.reserve(wanted.size());
  batch.reserve(wanted.size());
  sources.reserve(wanted.size());
  destinations.reserve(wanted.size());
  for (size_t k = 0; k < wanted.size(); ++k) {
    // Its registration ends here unless the item goes on to the connector.
    auto token = std::move(wantedTokens[k]);
    if (allocated[k].hasError()) {
      add(counters_.allocateFailed);
      continue;
    }

    // The connector consumes its source; the claim keeps the handle the item
    // is removed by.
    auto forConnector = claims[wanted[k]].clone();
    if (forConnector.hasError()) {
      add(counters_.transferFailed);
      continue;
    }
    tokens.push_back(std::move(token));
    batch.push_back(wanted[k]);
    sources.emplace_back(std::move(forConnector).value());
    destinations.push_back(std::move(allocated[k]).value());
  }
  const auto allocateDone = Clock::now();
  add(counters_.allocateNs, nsBetween(candidatesDone, allocateDone));
  if (batch.empty()) {
    co_return taken;
  }

  auto results = co_await connector_.transferBatch(std::move(sources),
                                                   std::move(destinations));
  const auto transferDone = Clock::now();
  add(counters_.transferNs, nsBetween(allocateDone, transferDone));
  if (results.size() != batch.size()) {
    // A connector that breaks the one-result-per-pair contract: nothing can
    // be matched to its source, so nothing is inserted.
    add(counters_.transferFailed, batch.size());
    co_return taken;
  }

  // Insert everything first and remove afterwards, so that each stage runs
  // over the batch (and shows up as one in the stage times). publishing[p]
  // is the copy of entry published[p] of the batch.
  std::vector<bool> inserted(batch.size(), false);
  std::vector<AllocatedHandle> publishing;
  std::vector<size_t> published;
  publishing.reserve(batch.size());
  published.reserve(batch.size());
  for (size_t j = 0; j < batch.size(); ++j) {
    if (results[j].hasError()) {
      add(counters_.transferFailed);
      continue;
    }
    if (inFlight_ != nullptr && !tokens[j].tryStartPublication()) {
      // A mutation of the key asked for the transfer to stop. Dropping the
      // result frees the destination allocation.
      add(counters_.cancelled);
      continue;
    }
    publishing.push_back(std::move(results[j]).value().release());
    published.push_back(j);
  }
  if (!publishing.empty()) {
    // One call again. What an insert replaced is dropped with its result.
    const auto outcomes = co_await destination_.insertOrReplaceBatch(publishing);
    if (outcomes.size() != publishing.size()) {
      add(counters_.insertFailed, publishing.size());
    } else {
      for (size_t p = 0; p < outcomes.size(); ++p) {
        if (outcomes[p].hasError()) {
          add(counters_.insertFailed);
        } else {
          inserted[published[p]] = true;
        }
      }
    }
  }
  const auto insertDone = Clock::now();
  add(counters_.insertNs, nsBetween(transferDone, insertDone));

  // One call for everything that was inserted, so a source that frees a
  // batch for less than its items one by one gets to.
  std::vector<uint32_t> sizes;
  sizes.reserve(batch.size());
  for (size_t j = 0; j < batch.size(); ++j) {
    if (inserted[j]) {
      sizes.push_back(claims[batch[j]]->getMemorySize());
      claims.addToRemoving(batch[j]);
    }
  }
  uint64_t moved = 0;
  uint64_t movedBytes = 0;
  if (!sizes.empty()) {
    const auto removed = co_await source_.removeBatch(claims.removing());
    for (size_t k = 0; k < sizes.size(); ++k) {
      if (k < removed.size() && removed[k].hasValue()) {
        ++moved;
        movedBytes += sizes[k];
      } else {
        add(counters_.removeFailed);
      }
    }
  }
  add(counters_.removeNs, nsBetween(insertDone, Clock::now()));
  add(counters_.moved, moved);
  add(counters_.movedBytes, movedBytes);
  co_return taken + moved;
}

BackgroundTransferWorker::Stats BackgroundTransferWorker::getStats()
    const noexcept {
  const auto get = [](const std::atomic<uint64_t>& counter) {
    return counter.load(std::memory_order_relaxed);
  };
  Stats stats;
  stats.rounds = get(counters_.rounds);
  stats.idleRounds = get(counters_.idleRounds);
  stats.candidates = get(counters_.candidates);
  stats.moved = get(counters_.moved);
  stats.movedBytes = get(counters_.movedBytes);
  stats.expired = get(counters_.expired);
  stats.busy = get(counters_.busy);
  stats.cancelled = get(counters_.cancelled);
  stats.allocateFailed = get(counters_.allocateFailed);
  stats.transferFailed = get(counters_.transferFailed);
  stats.insertFailed = get(counters_.insertFailed);
  stats.removeFailed = get(counters_.removeFailed);
  stats.candidateErrors = get(counters_.candidateErrors);
  stats.returned = get(counters_.returned);
  stats.backloggedRounds = get(counters_.backloggedRounds);
  stats.saturatedRounds = get(counters_.saturatedRounds);
  stats.threadStarts = get(counters_.threadStarts);
  stats.threadParks = get(counters_.threadParks);
  stats.candidatesNs = get(counters_.candidatesNs);
  stats.allocateNs = get(counters_.allocateNs);
  stats.transferNs = get(counters_.transferNs);
  stats.insertNs = get(counters_.insertNs);
  stats.removeNs = get(counters_.removeNs);
  {
    std::lock_guard lock(scaleMutex_);
    stats.activeThreads = running_.load(std::memory_order_relaxed);
    stats.activeThreadNs =
        activeThreadNs_ +
        stats.activeThreads * nsBetween(runningSince_, Clock::now());
  }
  return stats;
}

} // namespace facebook::cachelib::interface
