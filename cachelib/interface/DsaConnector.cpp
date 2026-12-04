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

#include "cachelib/interface/DsaConnector.h"

#include <folly/coro/CurrentExecutor.h>
#include <folly/portability/Asm.h>
#include <folly/small_vector.h>

#include <algorithm>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <utility>

#ifdef CACHELIB_BUILD_WITH_DTO
#include <dto.h>
#endif

namespace facebook::cachelib::interface {

namespace {

#ifdef CACHELIB_BUILD_WITH_DTO
constexpr uint32_t kMaxBatchOps = DTO_BATCH_MAX;
#else
constexpr uint32_t kMaxBatchOps = 1024;
#endif

// MemcpyConnector's rules, so the two connectors are interchangeable.
std::optional<Error> checkPair(const ReadDescriptor& source,
                               const AllocatedDescriptor& destination) {
  if (!source || !destination) {
    return Error{Error::Code::INVALID_ARGUMENTS, "moved-from descriptor"};
  }
  if (destination.capacity() != source.size()) {
    return Error{Error::Code::INVALID_ARGUMENTS,
                 "destination size does not match source"};
  }
  return std::nullopt;
}

unsigned int makeSubmitFlags(const DsaConnector::Config& config) {
  unsigned int flags = 0;
#ifdef CACHELIB_BUILD_WITH_DTO
  if (config.cacheControl) {
    flags |= DTO_SUBMIT_CC;
  }
  if (config.blockOnFault) {
    flags |= DTO_SUBMIT_BOF;
  }
#else
  (void)config;
#endif
  return flags;
}

DsaConnector::Config validate(DsaConnector::Config config) {
  if (config.maxBatchOps == 0 || config.maxBatchOps > kMaxBatchOps) {
    throw std::invalid_argument("maxBatchOps must be between 1 and 1024");
  }
  return config;
}

} // namespace

DsaConnector::DsaConnector(Config config)
    : config_(validate(config)), submitFlags_(makeSubmitFlags(config_)) {}

DsaConnector::~DsaConnector() {
#ifdef CACHELIB_BUILD_WITH_DTO
  for (void* batch : pool_) {
    dto_batch_destroy(static_cast<dto_batch*>(batch));
  }
#endif
}

/* static */ bool DsaConnector::isSupported() noexcept {
#ifdef CACHELIB_BUILD_WITH_DTO
  return true;
#else
  return false;
#endif
}

void* DsaConnector::acquireBatch() {
#ifdef CACHELIB_BUILD_WITH_DTO
  {
    std::lock_guard lock{poolMutex_};
    if (!pool_.empty()) {
      void* batch = pool_.back();
      pool_.pop_back();
      return batch;
    }
  }
  return dto_batch_create(static_cast<int>(config_.maxBatchOps));
#else
  return nullptr;
#endif
}

void DsaConnector::releaseBatch(void* batch) noexcept {
  std::lock_guard lock{poolMutex_};
  pool_.push_back(batch);
}

void DsaConnector::copyOnCpu(void** dst,
                             void** src,
                             size_t* sizes,
                             size_t count) noexcept {
  uint64_t bytes = 0;
  for (size_t i = 0; i < count; ++i) {
    std::memcpy(dst[i], src[i], sizes[i]);
    bytes += sizes[i];
  }
  cpuCopies_.fetch_add(count, std::memory_order_relaxed);
  cpuBytes_.fetch_add(bytes, std::memory_order_relaxed);
}

folly::coro::Task<void> DsaConnector::copyRanges(void** dst,
                                                 void** src,
                                                 size_t* sizes,
                                                 size_t count) {
#ifdef CACHELIB_BUILD_WITH_DTO
  struct InFlight {
    dto_batch* batch;
    size_t first;
    size_t count;
  };
  folly::small_vector<InFlight, 4> inFlight;

  // Submit every part before waiting for any of them: the device works on
  // them together, and the wait below then covers all of them.
  for (size_t first = 0; first < count; first += config_.maxBatchOps) {
    const size_t n = std::min<size_t>(count - first, config_.maxBatchOps);
    auto* batch = static_cast<dto_batch*>(acquireBatch());
    if (batch != nullptr &&
        dto_submit_batch_copy(batch, dst + first, src + first, sizes + first,
                              static_cast<int>(n),
                              submitFlags_) == DTO_ASYNC_SUBMITTED) {
      batches_.fetch_add(1, std::memory_order_relaxed);
      inFlight.push_back(InFlight{batch, first, n});
      continue;
    }
    // Nothing was submitted, so the buffers are still ours to copy.
    if (batch != nullptr) {
      releaseBatch(batch);
    }
    submitFallbacks_.fetch_add(1, std::memory_order_relaxed);
    copyOnCpu(dst + first, src + first, sizes + first, n);
  }

  // The device owns the buffers of a submitted batch until the batch
  // completes, so this coroutine must be run to completion: there is no
  // timeout and no cancellation point that leaves a batch behind.
  for (const auto& part : inFlight) {
    int status = dto_batch_poll(part.batch);
    while (status == DTO_ASYNC_PENDING) {
      if (config_.yieldWhilePending) {
        co_await folly::coro::co_reschedule_on_current_executor;
      } else {
        folly::asm_volatile_pause();
      }
      status = dto_batch_poll(part.batch);
    }

    if (status == DTO_ASYNC_DONE) {
      // Every copy is in place: what the device did not finish (a page
      // fault, say) the library has redone on the CPU before reporting DONE.
      uint64_t deviceCopies = 0;
      uint64_t deviceBytes = 0;
      uint64_t cpuBytes = 0;
      for (size_t i = 0; i < part.count; ++i) {
        if (dto_batch_status(part.batch, static_cast<int>(i)) == 1) {
          ++deviceCopies;
          deviceBytes += sizes[part.first + i];
        } else {
          cpuBytes += sizes[part.first + i];
        }
      }
      deviceCopies_.fetch_add(deviceCopies, std::memory_order_relaxed);
      deviceBytes_.fetch_add(deviceBytes, std::memory_order_relaxed);
      cpuCopies_.fetch_add(part.count - deviceCopies,
                           std::memory_order_relaxed);
      cpuBytes_.fetch_add(cpuBytes, std::memory_order_relaxed);
    } else {
      // Only a batch that never reached the device polls as failed.
      copyOnCpu(dst + part.first, src + part.first, sizes + part.first,
                part.count);
    }
    releaseBatch(part.batch);
  }
#else
  copyOnCpu(dst, src, sizes, count);
#endif
  co_return;
}

folly::coro::Task<Result<AllocatedDescriptor>> DsaConnector::transfer(
    ReadDescriptor source, AllocatedDescriptor destination) {
  if (auto error = checkPair(source, destination)) {
    co_return folly::makeUnexpected(std::move(*error));
  }
  size_t size = source.size();
  if (size == 0) {
    co_return std::move(destination);
  }

  void* dst = destination.mutableData();
  void* src = const_cast<void*>(source.data());
  if (size < config_.minOffloadBytes) {
    copyOnCpu(&dst, &src, &size, 1);
  } else {
    co_await copyRanges(&dst, &src, &size, 1);
  }
  co_return std::move(destination);
}

folly::coro::Task<Connector::BatchResult> DsaConnector::transferBatch(
    std::vector<ReadDescriptor> sources,
    std::vector<AllocatedDescriptor> destinations) {
  if (sources.size() != destinations.size()) {
    co_return rejectMismatchedBatch(destinations.size());
  }
  const size_t count = sources.size();

  // The copies that go to the device, as the parallel arrays it takes.
  std::vector<void*> dst;
  std::vector<void*> src;
  std::vector<size_t> sizes;
  dst.reserve(count);
  src.reserve(count);
  sizes.reserve(count);
  // Rejected pairs, in index order. Rare, so not sized for the batch.
  std::vector<std::pair<size_t, Error>> rejected;

  for (size_t i = 0; i < count; ++i) {
    if (auto error = checkPair(sources[i], destinations[i])) {
      rejected.emplace_back(i, std::move(*error));
      continue;
    }
    size_t size = sources[i].size();
    if (size == 0) {
      continue;
    }
    void* to = destinations[i].mutableData();
    void* from = const_cast<void*>(sources[i].data());
    if (size < config_.minOffloadBytes) {
      copyOnCpu(&to, &from, &size, 1);
      continue;
    }
    dst.push_back(to);
    src.push_back(from);
    sizes.push_back(size);
  }

  if (!dst.empty()) {
    co_await copyRanges(dst.data(), src.data(), sizes.data(), dst.size());
  }
  // Unpin the sources before the caller sees the results, as transfer() has
  // released its source by the time it returns.
  sources.clear();

  BatchResult results;
  results.reserve(count);
  size_t nextRejected = 0;
  for (size_t i = 0; i < count; ++i) {
    if (nextRejected < rejected.size() && rejected[nextRejected].first == i) {
      results.emplace_back(
          folly::makeUnexpected(std::move(rejected[nextRejected].second)));
      ++nextRejected;
    } else {
      results.emplace_back(std::move(destinations[i]));
    }
  }
  co_return results;
}

DsaConnector::Stats DsaConnector::getStats() const noexcept {
  Stats stats;
  stats.batches = batches_.load(std::memory_order_relaxed);
  stats.submitFallbacks = submitFallbacks_.load(std::memory_order_relaxed);
  stats.deviceCopies = deviceCopies_.load(std::memory_order_relaxed);
  stats.deviceBytes = deviceBytes_.load(std::memory_order_relaxed);
  stats.cpuCopies = cpuCopies_.load(std::memory_order_relaxed);
  stats.cpuBytes = cpuBytes_.load(std::memory_order_relaxed);
  return stats;
}

} // namespace facebook::cachelib::interface
