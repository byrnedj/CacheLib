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

#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/logging/xlog.h>
#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "cachelib/common/Time.h"
#include "cachelib/interface/DetachedItem.h"
#include "cachelib/interface/DsaConnector.h"
#include "cachelib/interface/MemcpyConnector.h"
#include "cachelib/interface/components/tests/CacheComponentFactory.h"
#include "cachelib/interface/tests/TransferTestUtils.h"

using namespace facebook::cachelib;
using namespace facebook::cachelib::interface;
using namespace facebook::cachelib::interface::test;

namespace {

constexpr uint32_t kTtlSecs{3600};

// These tests avoid the coroutine test macros (CO_TEST, CO_ASSERT_*), which
// GCC cannot compile, so they run in every build: each test drives its
// coroutines with blockingWait.
//
// They pass with and without a DSA device: a copy the device does not take is
// done on the CPU, and the assertions are about the bytes and the results, not
// about who copied them.
class DsaConnectorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    source_ = sourceFactory_.create();
    ASSERT_NE(source_, nullptr) << "Failed to create the source cache";
    destination_ = destinationFactory_.create();
    ASSERT_NE(destination_, nullptr) << "Failed to create the destination";
  }

  void TearDown() override {
    EXPECT_TRUE(source_->shutdown().hasValue());
    EXPECT_TRUE(destination_->shutdown().hasValue());
  }

  static std::string makeValue(size_t size, size_t seed) {
    std::string value(size, '\0');
    for (size_t i = 0; i < size; ++i) {
      value[i] = static_cast<char>('a' + (seed * 7 + i) % 26);
    }
    return value;
  }

  static folly::coro::Task<void> put(CacheComponent& cache,
                                     std::string key,
                                     std::string value) {
    auto allocated = co_await cache.allocate(
        key, value.size(), util::getCurrentTimeSec(), kTtlSecs);
    XCHECK(allocated.hasValue()) << allocated.error();
    if (!value.empty()) {
      std::memcpy(allocated->mutableData(), value.data(), value.size());
    }
    auto inserted =
        co_await cache.insert(std::move(allocated).value().release());
    XCHECK(inserted.hasValue()) << inserted.error();
  }

  static folly::coro::Task<ReadDescriptor> findOrDie(CacheComponent& cache,
                                                     std::string key) {
    auto found = co_await cache.find(key);
    XCHECK(found.hasValue()) << found.error();
    XCHECK(found->has_value()) << "missing " << key;
    co_return std::move(found).value().value();
  }

  static folly::coro::Task<AllocatedDescriptor> allocateOrDie(
      CacheComponent& cache, std::string key, uint32_t size) {
    auto allocated = co_await cache.allocate(
        key, size, util::getCurrentTimeSec(), kTtlSecs);
    XCHECK(allocated.hasValue()) << allocated.error();
    co_return std::move(allocated).value();
  }

  // The value stored under @key, or nullopt when it is absent.
  static folly::coro::Task<std::optional<std::string>> read(
      CacheComponent& cache, std::string key) {
    auto found = co_await cache.find(key);
    XCHECK(found.hasValue()) << found.error();
    if (!found->has_value()) {
      co_return std::nullopt;
    }
    const auto& descriptor = found->value();
    co_return std::string(static_cast<const char*>(descriptor.data()),
                          descriptor.size());
  }

  // Puts one item per size into the source, moves them to the destination
  // with one transferBatch() call, inserts what came back and checks that
  // every value reads back intact from the destination.
  folly::coro::Task<void> moveBatchAndVerify(Connector& connector,
                                             std::vector<size_t> valueSizes) {
    std::vector<std::string> keys;
    std::vector<std::string> values;
    for (size_t i = 0; i < valueSizes.size(); ++i) {
      keys.push_back("key" + std::to_string(i));
      values.push_back(makeValue(valueSizes[i], i));
      co_await put(*source_, keys[i], values[i]);
    }

    std::vector<ReadDescriptor> sources;
    std::vector<AllocatedDescriptor> destinations;
    for (size_t i = 0; i < keys.size(); ++i) {
      sources.push_back(co_await findOrDie(*source_, keys[i]));
      destinations.push_back(
          co_await allocateOrDie(*destination_, keys[i], values[i].size()));
    }

    auto results = co_await connector.transferBatch(std::move(sources),
                                                    std::move(destinations));
    EXPECT_EQ(results.size(), keys.size());
    for (auto& result : results) {
      EXPECT_TRUE(result.hasValue());
      if (result.hasValue()) {
        auto inserted =
            co_await destination_->insert(std::move(result).value().release());
        EXPECT_TRUE(inserted.hasValue());
      }
    }

    for (size_t i = 0; i < keys.size(); ++i) {
      auto stored = co_await read(*destination_, keys[i]);
      EXPECT_TRUE(stored.has_value()) << keys[i];
      if (stored.has_value()) {
        EXPECT_EQ(*stored, values[i]) << keys[i];
      }
    }
  }

  RAMCacheFactory sourceFactory_;
  RAMCacheFactory destinationFactory_;
  std::unique_ptr<CacheComponent> source_;
  std::unique_ptr<CacheComponent> destination_;
};

// Sizes that cover an empty value, values of a few bytes and values close to
// the largest the test caches hold.
std::vector<size_t> mixedSizes(size_t count) {
  std::vector<size_t> sizes;
  for (size_t i = 0; i < count; ++i) {
    sizes.push_back((i * 37) % 900);
  }
  return sizes;
}

} // namespace

TEST_F(DsaConnectorTest, TransfersOneItem) {
  DsaConnector connector;
  folly::coro::blockingWait([&]() -> folly::coro::Task<void> {
    const auto value = makeValue(900, 1);
    co_await put(*source_, "key", value);

    auto source = co_await findOrDie(*source_, "key");
    auto destination = co_await allocateOrDie(*destination_, "key", 900);
    auto moved =
        co_await connector.transfer(std::move(source), std::move(destination));
    EXPECT_TRUE(moved.hasValue());
    if (!moved.hasValue()) {
      co_return;
    }
    auto inserted =
        co_await destination_->insert(std::move(moved).value().release());
    EXPECT_TRUE(inserted.hasValue());

    auto stored = co_await read(*destination_, "key");
    EXPECT_TRUE(stored.has_value());
    if (stored.has_value()) {
      EXPECT_EQ(*stored, value);
    }
  }());

  const auto stats = connector.getStats();
  EXPECT_EQ(stats.deviceCopies + stats.cpuCopies, 1);
  EXPECT_EQ(stats.deviceBytes + stats.cpuBytes, 900);
}

TEST_F(DsaConnectorTest, TransfersBatchSplitAcrossSubmissions) {
  // 40 copies with at most 16 per submission: three submissions in flight.
  DsaConnector connector(DsaConnector::Config{.maxBatchOps = 16});
  const auto sizes = mixedSizes(40);
  folly::coro::blockingWait(moveBatchAndVerify(connector, sizes));

  size_t nonEmpty = 0;
  size_t bytes = 0;
  for (auto size : sizes) {
    nonEmpty += size != 0;
    bytes += size;
  }
  const auto stats = connector.getStats();
  EXPECT_EQ(stats.deviceCopies + stats.cpuCopies, nonEmpty);
  EXPECT_EQ(stats.deviceBytes + stats.cpuBytes, bytes);
}

TEST_F(DsaConnectorTest, TransfersBatchWhileYieldingToTheExecutor) {
  DsaConnector connector(DsaConnector::Config{.yieldWhilePending = true});
  folly::coro::blockingWait(moveBatchAndVerify(connector, mixedSizes(24)));
}

TEST_F(DsaConnectorTest, CopiesItemsBelowTheOffloadSizeOnTheCpu) {
  DsaConnector connector(DsaConnector::Config{.minOffloadBytes = 512});
  folly::coro::blockingWait(moveBatchAndVerify(connector, {100, 900, 511}));

  const auto stats = connector.getStats();
  EXPECT_EQ(stats.deviceCopies + stats.cpuCopies, 3);
  EXPECT_GE(stats.cpuCopies, 2);
  EXPECT_GE(stats.cpuBytes, 611);
  EXPECT_LE(stats.deviceBytes, 900);
}

TEST_F(DsaConnectorTest, DefaultBatchOfAnotherConnectorTransfersEveryPair) {
  // MemcpyConnector does not override transferBatch(), so this covers the
  // default in Connector.
  MemcpyConnector connector;
  folly::coro::blockingWait(moveBatchAndVerify(connector, mixedSizes(24)));
}

TEST_F(DsaConnectorTest, TransfersDetachedSource) {
  DsaConnector connector;
  folly::coro::blockingWait([&]() -> folly::coro::Task<void> {
    const auto value = makeValue(700, 3);
    std::vector<ReadDescriptor> sources;
    sources.emplace_back(makeDetachedItem("key", value));
    std::vector<AllocatedDescriptor> destinations;
    destinations.push_back(co_await allocateOrDie(*destination_, "key", 700));

    auto results = co_await connector.transferBatch(std::move(sources),
                                                    std::move(destinations));
    EXPECT_EQ(results.size(), 1);
    if (results.size() != 1 || !results[0].hasValue()) {
      ADD_FAILURE() << "detached transfer failed";
      co_return;
    }
    auto inserted =
        co_await destination_->insert(std::move(results[0]).value().release());
    EXPECT_TRUE(inserted.hasValue());
    auto stored = co_await read(*destination_, "key");
    EXPECT_TRUE(stored.has_value());
    if (stored.has_value()) {
      EXPECT_EQ(*stored, value);
    }
  }());
}

TEST_F(DsaConnectorTest, BatchAnswersEachPairSeparately) {
  DsaConnector connector;
  folly::coro::blockingWait([&]() -> folly::coro::Task<void> {
    const auto value = makeValue(600, 5);
    for (const auto* key : {"a", "b", "c", "d"}) {
      co_await put(*source_, key, value);
    }

    std::vector<ReadDescriptor> sources;
    std::vector<AllocatedDescriptor> destinations;
    // a: fine
    sources.push_back(co_await findOrDie(*source_, "a"));
    destinations.push_back(co_await allocateOrDie(*destination_, "a", 600));
    // b: the destination is one byte too large
    sources.push_back(co_await findOrDie(*source_, "b"));
    destinations.push_back(co_await allocateOrDie(*destination_, "b", 601));
    // c: the source has been moved from
    auto consumed = co_await findOrDie(*source_, "c");
    auto elsewhere = std::move(consumed);
    sources.push_back(std::move(consumed));
    destinations.push_back(co_await allocateOrDie(*destination_, "c", 600));
    // d: fine
    sources.push_back(co_await findOrDie(*source_, "d"));
    destinations.push_back(co_await allocateOrDie(*destination_, "d", 600));

    auto results = co_await connector.transferBatch(std::move(sources),
                                                    std::move(destinations));
    EXPECT_EQ(results.size(), 4);
    if (results.size() != 4) {
      co_return;
    }
    EXPECT_TRUE(results[0].hasValue());
    EXPECT_TRUE(results[1].hasError());
    EXPECT_TRUE(results[2].hasError());
    EXPECT_TRUE(results[3].hasValue());
    if (results[1].hasError()) {
      EXPECT_EQ(results[1].error().code_, Error::Code::INVALID_ARGUMENTS);
    }
    if (results[2].hasError()) {
      EXPECT_EQ(results[2].error().code_, Error::Code::INVALID_ARGUMENTS);
    }

    for (size_t i : {size_t{0}, size_t{3}}) {
      if (!results[i].hasValue()) {
        continue;
      }
      auto inserted = co_await destination_->insert(
          std::move(results[i]).value().release());
      EXPECT_TRUE(inserted.hasValue());
    }
    for (const auto* key : {"a", "d"}) {
      auto stored = co_await read(*destination_, key);
      EXPECT_TRUE(stored.has_value()) << key;
      if (stored.has_value()) {
        EXPECT_EQ(*stored, value) << key;
      }
    }
    // The rejected pairs were not inserted.
    for (const auto* key : {"b", "c"}) {
      auto stored = co_await read(*destination_, key);
      EXPECT_FALSE(stored.has_value()) << key;
    }
  }());

  // Only the two good pairs were copied.
  const auto stats = connector.getStats();
  EXPECT_EQ(stats.deviceCopies + stats.cpuCopies, 2);
}

TEST_F(DsaConnectorTest, RejectsBatchWithMismatchedLengths) {
  for (int useDsa : {0, 1}) {
    DsaConnector dsa;
    MemcpyConnector memcpyConnector;
    Connector& connector = useDsa ? static_cast<Connector&>(dsa)
                                  : static_cast<Connector&>(memcpyConnector);
    folly::coro::blockingWait([&]() -> folly::coro::Task<void> {
      const auto value = makeValue(300, 2);
      // The source keeps the items of the previous round.
      const auto x = "x" + std::to_string(useDsa);
      const auto y = "y" + std::to_string(useDsa);
      co_await put(*source_, x, value);
      co_await put(*source_, y, value);

      std::vector<ReadDescriptor> sources;
      sources.push_back(co_await findOrDie(*source_, x));
      sources.push_back(co_await findOrDie(*source_, y));
      std::vector<AllocatedDescriptor> destinations;
      destinations.push_back(co_await allocateOrDie(*destination_, x, 300));

      auto results = co_await connector.transferBatch(std::move(sources),
                                                      std::move(destinations));
      EXPECT_EQ(results.size(), 1);
      for (auto& result : results) {
        EXPECT_TRUE(result.hasError());
        if (result.hasError()) {
          EXPECT_EQ(result.error().code_, Error::Code::INVALID_ARGUMENTS);
        }
      }
    }());
    EXPECT_EQ(dsa.getStats().deviceCopies + dsa.getStats().cpuCopies, 0);
  }
}

TEST_F(DsaConnectorTest, EmptyBatchReturnsNoResults) {
  DsaConnector connector;
  auto results = folly::coro::blockingWait(connector.transferBatch({}, {}));
  EXPECT_TRUE(results.empty());
}

TEST(DsaConnectorConfigTest, RejectsBatchSizeOutOfRange) {
  EXPECT_THROW(DsaConnector(DsaConnector::Config{.maxBatchOps = 0}),
               std::invalid_argument);
  EXPECT_THROW(DsaConnector(DsaConnector::Config{.maxBatchOps = 1025}),
               std::invalid_argument);
  EXPECT_NO_THROW(DsaConnector(DsaConnector::Config{.maxBatchOps = 1024}));
}
