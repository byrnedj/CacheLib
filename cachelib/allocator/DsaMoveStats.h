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
#include <cstdint>

namespace facebook::cachelib::detail {

// Process-wide counters of the payload copies that background movers hand
// to the DSA (backgroundDsaBatchMove, backgroundSlabMoveDsa). They answer
// "did the device do the copies": a batch the device does not accept is
// copied on the CPU (batchFallbacks), and a copy the device accepted but
// did not finish (page fault without block-on-fault, for instance) is
// finished on the CPU by DTO (copiesRedone).
struct DsaMoveStats {
  std::atomic<uint64_t> demoteBatches{0};  // mover batches, demotion
  std::atomic<uint64_t> promoteBatches{0}; // mover batches, promotion
  std::atomic<uint64_t> slabBatches{0};    // slab mover batches
  std::atomic<uint64_t> batchSubmits{0};   // batch descriptors accepted
  std::atomic<uint64_t> batchFallbacks{0}; // batches not accepted: CPU copy
  std::atomic<uint64_t> copiesDevice{0};   // copies completed by the device
  std::atomic<uint64_t> bytesDevice{0};
  std::atomic<uint64_t> copiesRedone{0};   // accepted, finished on the CPU
  std::atomic<uint64_t> copiesCpu{0};      // copied on the CPU by the mover
  std::atomic<uint64_t> bytesCpu{0};
  std::atomic<uint64_t> timeouts{0};       // batches that never completed

  static void add(std::atomic<uint64_t>& c, uint64_t v) noexcept {
    if (v) {
      c.fetch_add(v, std::memory_order_relaxed);
    }
  }
};

inline DsaMoveStats& dsaMoveStats() noexcept {
  static DsaMoveStats stats;
  return stats;
}

} // namespace facebook::cachelib::detail
