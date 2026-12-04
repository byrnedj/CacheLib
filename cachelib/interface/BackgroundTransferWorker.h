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

#include <folly/coro/Task.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "cachelib/interface/CacheComponent.h"
#include "cachelib/interface/Connector.h"
#include "cachelib/interface/InFlightTransfers.h"

namespace facebook::cachelib::interface {

/**
 * Keeps free space in one component by moving its coldest items to another
 * in the background, so that an insert seldom has to evict (and, with an
 * eviction callback that demotes, seldom has to pay for a demotion).
 *
 * The worker drives both components through the generic API only. One round:
 *
 *   1. source.evictionCandidates(): up to batchSize cold items, claimed for
 *      the worker. Nothing comes back while the source has freeTarget free.
 *   2. For each: take the key's transfer token (when a registry was given),
 *      and allocate room in the destination.
 *   3. connector.transferBatch(): one call for the whole round, so a connector
 *      that copies a batch for less than its items one by one gets to.
 *   4. For each: unless a mutation cancelled the transfer meanwhile,
 *      insertOrReplace() into the destination. Then one
 *      source.removeBatch() for everything that was inserted.
 *   5. source.returnEvictionCandidates() for the items that got stuck at any
 *      step: they stay in the source untouched and can be evicted again.
 *
 * Between the insert and the remove the item is in both components with the
 * same bytes. Expired candidates are removed from the source without being
 * copied.
 *
 * start() runs rounds on threads of the worker's own until stop(). A thread
 * sleeps for idleSleep after a round that took nothing out of the source.
 *
 * Threads follow the load. Config::threads of them always run. A round is
 * backlogged when it was full and the source reported that it is still a
 * whole batch or more short beyond everything the worker holds. Once every
 * round has been backlogged for scaleUpAfter, one more thread joins, up to
 * maxThreads, and the clock starts again. (A few backlogged rounds are
 * normal after every idle sleep; a backlog that lasts means the running
 * threads are slower than the inserts.) The thread that joined last parks
 * again when, over a scaleDownWindow, the running threads together were busy
 * for less than parkBelow of the time of the threads that would be left. A
 * worker whose backlog lasts with maxThreads running cannot keep the
 * source's free space; Stats::saturatedRounds counts those rounds.
 *
 * runRound() runs a single round on the caller's coroutine, for callers that
 * bring their own scheduling (and for tests).
 *
 * The components, the connector and the registry must outlive the worker.
 */
class BackgroundTransferWorker {
 public:
  struct Config {
    // Items asked of the source per round, and so the largest batch the
    // connector sees.
    size_t batchSize{32};
    // A round starts once the source is this many items short of its free
    // target: see EvictionCandidateRequest::minItems. 1 reacts to every
    // insert, with rounds as small as the inserts between two of them;
    // batchSize makes every round a full batch, at the price of the source
    // running up to a batch below its target.
    size_t minBatchSize{1};
    // Passed to the source: see EvictionCandidateRequest::freeTarget.
    double freeTarget{0.02};
    // Rounds kept going at a time on the worker's thread. More than one only
    // pays with a connector that suspends while it copies (DsaConnector with
    // yieldWhilePending): the thread then prepares the next round while the
    // device works on this one.
    size_t concurrentRounds{1};
    // How long a thread sleeps after a round that took nothing out of the
    // source: it offered nothing, or nothing it offered could be moved.
    std::chrono::microseconds idleSleep{200};
    // Threads that always run.
    size_t threads{1};
    // The most threads that run when the source keeps a backlog; 0 or less
    // than `threads` means `threads`, a fixed number.
    size_t maxThreads{0};
    // How long every round has to have been backlogged before another
    // thread joins. Several times idleSleep, or the rounds that catch up
    // after a sleep count as a backlog.
    std::chrono::microseconds scaleUpAfter{2000};
    // How often the thread that joined last looks at whether it is needed.
    std::chrono::milliseconds scaleDownWindow{50};
    // It parks when the running threads' busy time over the window would
    // have kept the others busy for less than this share of it.
    double parkBelow{0.7};
    // Thread i is named threadName, with -i appended from the second on.
    std::string threadName{"transfer-bg"};
  };

  struct Stats {
    uint64_t rounds{0};     // rounds that were offered at least one item
    uint64_t idleRounds{0}; // rounds that were offered none
    uint64_t candidates{0}; // items offered
    uint64_t moved{0};      // inserted in the destination, removed from source
    uint64_t movedBytes{0};
    uint64_t expired{0}; // removed from the source without a copy
    // Items left in the source, by reason:
    uint64_t busy{0};      // the key had a transfer or a mutation registered
    uint64_t cancelled{0}; // a mutation cancelled the transfer after the copy
    uint64_t allocateFailed{0};
    uint64_t transferFailed{0};
    uint64_t insertFailed{0};
    uint64_t removeFailed{0}; // copied and inserted, but still in the source
    uint64_t candidateErrors{0}; // evictionCandidates() returned an error
    // Candidates handed back to the source's eviction order (the reasons
    // above, counted once more).
    uint64_t returned{0};

    // Full rounds with a further batch or more of backlog behind them, and
    // those of them that came after scaleUpAfter of backlog with every
    // thread already running.
    uint64_t backloggedRounds{0};
    uint64_t saturatedRounds{0};
    uint64_t threadStarts{0}; // a thread joined because of the backlog
    uint64_t threadParks{0};  // a thread parked because it was not needed
    size_t activeThreads{0};  // running now; 0 when stopped
    // Nanoseconds of running threads summed up: over an interval, the
    // difference divided by its length is the average number running.
    uint64_t activeThreadNs{0};

    // Wall-clock nanoseconds spent in each stage, summed over the rounds.
    uint64_t candidatesNs{0};
    uint64_t allocateNs{0}; // includes taking the transfer tokens
    uint64_t transferNs{0};
    uint64_t insertNs{0};
    uint64_t removeNs{0};
  };

  // @param inFlight  the registry transfers and mutations of the cache
  //                  coordinate through; nullptr moves items without it
  // @throw std::invalid_argument for a config with a zero batch size, a
  //        minimum batch of zero or above the batch size, no round, no
  //        thread, a free target outside (0, 1], or a parkBelow outside
  //        (0, 1]
  BackgroundTransferWorker(CacheComponent& source,
                           CacheComponent& destination,
                           Connector& connector,
                           InFlightTransfers* inFlight,
                           Config config);
  BackgroundTransferWorker(CacheComponent& source,
                           CacheComponent& destination,
                           Connector& connector,
                           InFlightTransfers* inFlight = nullptr)
      : BackgroundTransferWorker(
            source, destination, connector, inFlight, Config{}) {}
  ~BackgroundTransferWorker();

  BackgroundTransferWorker(const BackgroundTransferWorker&) = delete;
  BackgroundTransferWorker& operator=(const BackgroundTransferWorker&) = delete;
  BackgroundTransferWorker(BackgroundTransferWorker&&) = delete;
  BackgroundTransferWorker& operator=(BackgroundTransferWorker&&) = delete;

  // Start the worker's threads. No effect if they are running.
  void start();

  // Stop the threads once the rounds in progress have finished, and wait for
  // them. No effect if they are not running. The worker can be started again.
  void stop() noexcept;

  // One round. Returns how many items it took out of the source (moved, or
  // removed because they had expired). 0 means another round right away would
  // do no better: the source is at its free target, cannot offer candidates,
  // or offered only items that could not be moved.
  folly::coro::Task<size_t> runRound();

  Stats getStats() const noexcept;

 private:
  struct Counters {
    std::atomic<uint64_t> rounds{0};
    std::atomic<uint64_t> idleRounds{0};
    std::atomic<uint64_t> candidates{0};
    std::atomic<uint64_t> moved{0};
    std::atomic<uint64_t> movedBytes{0};
    std::atomic<uint64_t> expired{0};
    std::atomic<uint64_t> busy{0};
    std::atomic<uint64_t> cancelled{0};
    std::atomic<uint64_t> allocateFailed{0};
    std::atomic<uint64_t> transferFailed{0};
    std::atomic<uint64_t> insertFailed{0};
    std::atomic<uint64_t> removeFailed{0};
    std::atomic<uint64_t> candidateErrors{0};
    std::atomic<uint64_t> returned{0};
    std::atomic<uint64_t> backloggedRounds{0};
    std::atomic<uint64_t> saturatedRounds{0};
    std::atomic<uint64_t> threadStarts{0};
    std::atomic<uint64_t> threadParks{0};
    std::atomic<uint64_t> candidatesNs{0};
    std::atomic<uint64_t> allocateNs{0};
    std::atomic<uint64_t> transferNs{0};
    std::atomic<uint64_t> insertNs{0};
    std::atomic<uint64_t> removeNs{0};
  };

  // One of the worker's threads. Thread i runs while i < running_.
  struct Thread {
    std::thread thread;
    // Loops of this thread that are inside a round; only it touches this.
    size_t roundsInProgress{0};
    // Set by a loop of this thread that found nothing to take while another
    // was inside a round: none of them asks the source again before this.
    std::chrono::steady_clock::time_point askAgainAt{};
    // Nanoseconds this thread has slept or been parked since start().
    std::atomic<uint64_t> restedNs{0};
  };

  // The candidates of one round, handed back to the source when the round
  // ends unless they were removed from it.
  class Claims;

  void run(size_t index);
  folly::coro::Task<void> loop(size_t index);
  // True once stop() was called. Returns when thread `index` may run.
  bool waitToRun(size_t index);
  void noteRound(size_t offered,
                 size_t backlog,
                 std::chrono::steady_clock::time_point now);
  // Called by the thread that joined last, once per scaleDownWindow.
  bool shouldPark(size_t index,
                  std::chrono::steady_clock::time_point now,
                  std::chrono::steady_clock::time_point& windowStart,
                  std::vector<uint64_t>& restedAtWindowStart);
  // Under scaleMutex_.
  void setRunningLocked(size_t running);

  CacheComponent& source_;
  CacheComponent& destination_;
  Connector& connector_;
  InFlightTransfers* const inFlight_;
  const Config config_;
  const size_t maxThreads_;

  std::vector<std::unique_ptr<Thread>> threads_;
  std::atomic<bool> stopRequested_{false};
  // Candidates claimed and not yet removed from the source or returned.
  std::atomic<size_t> held_{0};
  // When the first of the backlogged rounds in a row was seen, in
  // steady_clock nanoseconds; 0 after a round that was not backlogged.
  std::atomic<int64_t> backloggedSince_{0};

  // Threads that run: thread i does while i < running_. Changes, and the
  // time accounting that goes with them, happen under scaleMutex_; parked
  // threads wait on scaleCv_.
  std::atomic<size_t> running_{0};
  mutable std::mutex scaleMutex_;
  std::condition_variable scaleCv_;
  std::chrono::steady_clock::time_point runningSince_;
  uint64_t activeThreadNs_{0};

  Counters counters_;
};

} // namespace facebook::cachelib::interface
