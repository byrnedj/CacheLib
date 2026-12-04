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

#include "cachelib/interface/Connector.h"

#include <utility>

namespace facebook::cachelib::interface {

/* static */ Connector::BatchResult Connector::rejectMismatchedBatch(
    size_t numDestinations) {
  BatchResult results;
  results.reserve(numDestinations);
  for (size_t i = 0; i < numDestinations; ++i) {
    results.emplace_back(
        makeError(Error::Code::INVALID_ARGUMENTS,
                  "batch has a different number of sources and destinations"));
  }
  return results;
}

folly::coro::Task<Connector::BatchResult> Connector::transferBatch(
    std::vector<ReadDescriptor> sources,
    std::vector<AllocatedDescriptor> destinations) {
  if (sources.size() != destinations.size()) {
    co_return rejectMismatchedBatch(destinations.size());
  }

  BatchResult results;
  results.reserve(sources.size());
  for (size_t i = 0; i < sources.size(); ++i) {
    auto result =
        co_await transfer(std::move(sources[i]), std::move(destinations[i]));
    results.push_back(std::move(result));
  }
  co_return results;
}

} // namespace facebook::cachelib::interface
