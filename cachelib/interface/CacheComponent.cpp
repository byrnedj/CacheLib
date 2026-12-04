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

#include "cachelib/interface/CacheComponent.h"

namespace facebook::cachelib::interface {

folly::coro::Task<std::vector<Result<AllocatedDescriptor>>>
CacheComponent::allocateBatch(std::vector<AllocateRequest> requests) {
  std::vector<Result<AllocatedDescriptor>> results;
  results.reserve(requests.size());
  for (const auto& request : requests) {
    results.push_back(co_await allocate(request.key, request.size,
                                        request.creationTime, request.ttlSecs));
  }
  co_return results;
}

folly::coro::Task<std::vector<Result<std::optional<AllocatedHandle>>>>
CacheComponent::insertOrReplaceBatch(std::vector<AllocatedHandle>& handles) {
  std::vector<Result<std::optional<AllocatedHandle>>> results;
  results.reserve(handles.size());
  for (auto& handle : handles) {
    results.push_back(co_await insertOrReplace(std::move(handle)));
  }
  co_return results;
}

folly::coro::Task<Result<EvictionCandidates>>
CacheComponent::evictionCandidates(EvictionCandidateRequest /* request */) {
  co_return makeError(Error::Code::UNIMPLEMENTED,
                      "this component cannot offer eviction candidates");
}

folly::coro::Task<std::vector<UnitResult>> CacheComponent::removeBatch(
    std::vector<ReadHandle>& handles) {
  std::vector<UnitResult> results;
  results.reserve(handles.size());
  for (auto& handle : handles) {
    results.push_back(co_await remove(std::move(handle)));
  }
  co_return results;
}

void CacheComponent::returnEvictionCandidates(
    std::vector<ReadHandle>&& candidates) noexcept {
  candidates.clear();
}

} // namespace facebook::cachelib::interface
