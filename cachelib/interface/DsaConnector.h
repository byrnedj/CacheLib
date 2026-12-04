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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <vector>

#include "cachelib/interface/Connector.h"

namespace facebook::cachelib::interface {

/**
 * Copies bytes between in-memory components with the Intel Data Streaming
 * Accelerator (DSA), through the explicit API of the DTO library
 * (https://github.com/intel/DTO, version 1.2 or newer).
 *
 * transferBatch() is the reason to use it: the copies of a batch go to the
 * device as one batch descriptor, so the submission and the completion are
 * paid once for the batch, and the device copies while the calling coroutine
 * waits. transfer() sends a single copy and pays them for one item.
 *
 * A copy the device cannot take or does not finish runs on the CPU instead:
 * when no work queue is usable, when the submission is refused, or when the
 * device stops at a page fault. A transfer therefore never fails for lack of
 * a device, and in a build without DTO (CACHELIB_BUILD_WITH_DTO not defined)
 * the connector copies everything on the CPU. getStats() tells the two apart.
 *
 * The descriptor rules are MemcpyConnector's: the destination must be exactly
 * the size of the source, and a moved-from descriptor is rejected.
 *
 * Thread safe. The connector must outlive the tasks it returned.
 */
class DsaConnector final : public Connector {
 public:
  struct Config {
    // Copies smaller than this run on the CPU: below some size building and
    // submitting a descriptor costs more than the copy it replaces. 0 sends
    // everything to the device.
    uint32_t minOffloadBytes{0};

    // The most copies sent to the device as one batch descriptor; a larger
    // transferBatch() is split and its parts are in flight together. Must not
    // exceed the max_batch_size of the work queues in use, or every
    // submission is refused and copied on the CPU.
    uint32_t maxBatchOps{128};

    // Direct the copied bytes toward the CPU cache. For destinations that
    // are read again soon; leave off for items moved away from the CPU.
    bool cacheControl{false};

    // Ask the device to wait for the kernel on a page fault rather than stop
    // partway. Only honoured on work queues configured with block-on-fault.
    bool blockOnFault{false};

    // How the coroutine waits for the device. false: it stays on its thread
    // and polls. true: between polls it reschedules itself on the executor it
    // runs on, so other tasks on that executor run while the device copies.
    bool yieldWhilePending{false};
  };

  struct Stats {
    uint64_t batches{0};         // batch descriptors accepted by the device
    uint64_t submitFallbacks{0}; // submissions the device refused
    uint64_t deviceCopies{0};    // copies completed by the device
    uint64_t deviceBytes{0};
    uint64_t cpuCopies{0}; // copies done on the CPU, for any reason
    uint64_t cpuBytes{0};
  };

  DsaConnector() : DsaConnector(Config{}) {}
  explicit DsaConnector(Config config);
  ~DsaConnector() override;

  DsaConnector(const DsaConnector&) = delete;
  DsaConnector& operator=(const DsaConnector&) = delete;
  DsaConnector(DsaConnector&&) = delete;
  DsaConnector& operator=(DsaConnector&&) = delete;

  // Whether this build can reach a device at all. False means every copy
  // runs on the CPU.
  static bool isSupported() noexcept;

  folly::coro::Task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) override;

  folly::coro::Task<BatchResult> transferBatch(
      std::vector<ReadDescriptor> sources,
      std::vector<AllocatedDescriptor> destinations) override;

  Stats getStats() const noexcept;

 private:
  // Copy count ranges: dst[i] <- src[i], sizes[i] bytes, all of them non-zero
  // and at least minOffloadBytes. Returns once every byte is in place.
  folly::coro::Task<void> copyRanges(void** dst,
                                     void** src,
                                     size_t* sizes,
                                     size_t count);

  void copyOnCpu(void** dst, void** src, size_t* sizes, size_t count) noexcept;

  // Device batch objects are reused: creating one allocates its descriptor
  // and completion-record arrays.
  void* acquireBatch();
  void releaseBatch(void* batch) noexcept;

  const Config config_;
  const unsigned int submitFlags_;

  std::mutex poolMutex_;
  std::vector<void*> pool_;

  std::atomic<uint64_t> batches_{0};
  std::atomic<uint64_t> submitFallbacks_{0};
  std::atomic<uint64_t> deviceCopies_{0};
  std::atomic<uint64_t> deviceBytes_{0};
  std::atomic<uint64_t> cpuCopies_{0};
  std::atomic<uint64_t> cpuBytes_{0};
};

} // namespace facebook::cachelib::interface
