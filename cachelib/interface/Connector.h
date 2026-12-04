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

#include <vector>

#include "cachelib/interface/Descriptor.h"
#include "cachelib/interface/Result.h"

namespace facebook::cachelib::interface {

/**
 * Moves a cache item's bytes from a source component to a destination
 * component.
 */
class Connector {
 public:
  // One result per source/destination pair, in the order they were passed.
  using BatchResult = std::vector<Result<AllocatedDescriptor>>;

  virtual ~Connector() = default;

  /**
   * Transfer a cache item from the source to the destination.
   *
   * @param source describes where to read the item's bytes from
   * @param destination describes where to write the item's bytes to
   * @return the destination on success, so the caller can insert it, or an
   *         error result otherwise
   */
  virtual folly::coro::Task<Result<AllocatedDescriptor>> transfer(
      ReadDescriptor source, AllocatedDescriptor destination) = 0;

  /**
   * Transfer several cache items in one call: sources[i] is copied to
   * destinations[i]. The pairs are independent of each other and may be
   * copied in any order or concurrently, so a connector that can move many
   * items for less than many times the cost of one (one device submission
   * for the whole batch, say) overrides this. The default transfers the pairs
   * one after the other with transfer().
   *
   * Every source is released by the time the returned task completes, as
   * transfer() releases its source.
   *
   * @param sources describe where to read each item's bytes from
   * @param destinations describe where to write each item's bytes to
   * @return one result per pair, in order: the destination on success, so the
   *         caller can insert it, or the error that pair failed with. A pair
   *         that fails does not affect the others. If the two vectors differ
   *         in length nothing is copied and every destination is answered
   *         with INVALID_ARGUMENTS.
   */
  virtual folly::coro::Task<BatchResult> transferBatch(
      std::vector<ReadDescriptor> sources,
      std::vector<AllocatedDescriptor> destinations);

 protected:
  // The answer to a batch whose vectors differ in length; shared by the
  // implementations so they reject it the same way.
  static BatchResult rejectMismatchedBatch(size_t numDestinations);
};

} // namespace facebook::cachelib::interface
