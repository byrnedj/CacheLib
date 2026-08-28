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

#include <folly/Random.h>
#include <gtest/gtest.h>

#include <atomic>
#include <set>
#include <thread>

#include "cachelib/allocator/MMSplitLru.h"
#include "cachelib/allocator/tests/MMTypeTest.h"

namespace facebook::cachelib {

using MMSplitLruTest = MMTypeTest<MMSplitLru>;
using Node = MMSplitLruTest::Node;
using Container = MMSplitLruTest::Container;

namespace {
std::vector<int> enumerate(Container& c) {
  std::vector<int> ids;
  for (auto itr = c.getEvictionIterator(); itr; ++itr) {
    ids.push_back(itr->getId());
  }
  return ids;
}
} // namespace

TEST_F(MMSplitLruTest, AddBasic) { testAddBasic(MMSplitLru::Config{}); }

TEST_F(MMSplitLruTest, RemoveBasic) { testRemoveBasic(MMSplitLru::Config{}); }

TEST_F(MMSplitLruTest, RecordAccessBasic) {
  testRecordAccessBasic(MMSplitLru::Config{});
}

TEST_F(MMSplitLruTest, Serialization) {
  testSerializationBasic(MMSplitLru::Config{});
}

// new items land in the insert region; the eviction region is filled from
// the insert region's tail in batches, oldest first
TEST_F(MMSplitLruTest, RegionsAndMigration) {
  MMSplitLru::Config config(60, false, true, 4 /* migrationBatch */, true);
  Container c(config, {});
  std::vector<std::unique_ptr<Node>> nodes;
  for (int i = 0; i < 10; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
    ASSERT_EQ(c.getLruType(*nodes.back()), MMSplitLru::LruType::Insert);
  }
  ASSERT_EQ(c.insertRegionSize(), 10);
  ASSERT_EQ(c.evictRegionSize(), 0);
  // enumeration is oldest first across both regions
  ASSERT_EQ(enumerate(c), (std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));

  // an eviction pass migrates a batch and hands out the oldest
  c.withEvictionIterator([&](auto&& itr) {
    ASSERT_TRUE(itr);
    ASSERT_EQ(itr->getId(), 0);
    ++itr;
    ASSERT_EQ(itr->getId(), 1);
  });
  ASSERT_EQ(c.evictRegionSize(), 4);
  ASSERT_EQ(c.insertRegionSize(), 6);
  for (int i = 0; i < 4; i++) {
    ASSERT_EQ(c.getLruType(*nodes[i]), MMSplitLru::LruType::Evict);
  }
  ASSERT_EQ(enumerate(c), (std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));

  // evict two through the iterator
  c.withEvictionIterator([&](auto&& itr) {
    c.remove(itr);
    c.remove(itr);
  });
  ASSERT_FALSE(nodes[0]->isInMMContainer());
  ASSERT_FALSE(nodes[1]->isInMMContainer());
  ASSERT_EQ(c.evictRegionSize(), 2);
  // the region is below the batch size: the next pass tops it up
  c.withEvictionIterator([&](auto&& itr) { ASSERT_EQ(itr->getId(), 2); });
  ASSERT_EQ(c.evictRegionSize(), 6);
  ASSERT_EQ(c.insertRegionSize(), 2);

  // explicit removals work in both regions
  ASSERT_TRUE(c.remove(*nodes[3])); // eviction region
  ASSERT_TRUE(c.remove(*nodes[9])); // insert region
  ASSERT_FALSE(c.remove(*nodes[3]));
  ASSERT_EQ(enumerate(c), (std::vector<int>{2, 4, 5, 6, 7, 8}));
  ASSERT_EQ(c.size(), 6);
}

// accessed items at the eviction tail go back to the insert region instead
// of being evicted
TEST_F(MMSplitLruTest, SecondChance) {
  MMSplitLru::Config config(60, false, true, 8, true);
  Container c(config, {});
  std::vector<std::unique_ptr<Node>> nodes;
  for (int i = 0; i < 8; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
  }
  // migrate everything into the eviction region
  c.withEvictionIterator([&](auto&& itr) { ASSERT_EQ(itr->getId(), 0); });
  ASSERT_EQ(c.evictRegionSize(), 8);
  // access the two oldest: they are skipped and moved back
  ASSERT_TRUE(c.recordAccess(*nodes[0], AccessMode::kRead));
  ASSERT_TRUE(c.recordAccess(*nodes[1], AccessMode::kRead));
  // a second access within the refresh time is a no-op
  ASSERT_FALSE(c.recordAccess(*nodes[1], AccessMode::kRead));
  c.withEvictionIterator([&](auto&& itr) {
    ASSERT_EQ(itr->getId(), 2);
    c.remove(itr);
    ASSERT_EQ(itr->getId(), 3);
  });
  // they are parked on the promoted list until the next migration
  ASSERT_EQ(c.getLruType(*nodes[0]), MMSplitLru::LruType::Promoted);
  ASSERT_EQ(c.getLruType(*nodes[1]), MMSplitLru::LruType::Promoted);
  ASSERT_TRUE(nodes[0]->isInMMContainer());
  ASSERT_EQ(c.insertRegionSize(), 0);
  ASSERT_EQ(c.evictRegionSize(), 7);
  // ...and are now the youngest: 0 was moved first, then 1
  ASSERT_EQ(enumerate(c), (std::vector<int>{3, 4, 5, 6, 7, 0, 1}));
  // a promoted node can be removed and replaced
  Node replacement{100};
  ASSERT_TRUE(c.replace(*nodes[1], replacement));
  ASSERT_EQ(c.getLruType(replacement), MMSplitLru::LruType::Promoted);
  ASSERT_TRUE(c.remove(replacement));
  ASSERT_EQ(enumerate(c), (std::vector<int>{3, 4, 5, 6, 7, 0}));
  // the migration re-inserts the promoted node at the head of the insert
  // region and refills the eviction region from there
  c.migrate();
  ASSERT_EQ(c.getLruType(*nodes[0]), MMSplitLru::LruType::Evict);
  ASSERT_EQ(enumerate(c), (std::vector<int>{3, 4, 5, 6, 7, 0}));

  // without second chance accessed items are evicted like any other
  MMSplitLru::Config fifo(60, false, true, 8, false);
  Container f(fifo, {});
  std::vector<std::unique_ptr<Node>> fnodes;
  for (int i = 0; i < 4; i++) {
    fnodes.emplace_back(new Node{i});
    ASSERT_TRUE(f.add(*fnodes.back()));
  }
  ASSERT_TRUE(f.recordAccess(*fnodes[0], AccessMode::kRead));
  f.withEvictionIterator([&](auto&& itr) { ASSERT_EQ(itr->getId(), 0); });
}

TEST_F(MMSplitLruTest, PromotionIteratorAndReplace) {
  Container c(MMSplitLru::Config{}, {});
  std::vector<std::unique_ptr<Node>> nodes;
  for (int i = 0; i < 5; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
  }
  // youngest first over the insert region
  c.withPromotionIterator([&](auto&& itr) {
    std::vector<int> ids;
    for (; itr; ++itr) {
      ids.push_back(itr->getId());
    }
    ASSERT_EQ(ids, (std::vector<int>{4, 3, 2, 1, 0}));
  });
  Node replacement{100};
  ASSERT_TRUE(c.replace(*nodes[2], replacement));
  ASSERT_FALSE(nodes[2]->isInMMContainer());
  ASSERT_TRUE(replacement.isInMMContainer());
  ASSERT_EQ(enumerate(c), (std::vector<int>{0, 1, 100, 3, 4}));
  ASSERT_FALSE(c.replace(*nodes[2], *nodes[3]));
  ASSERT_TRUE(c.remove(replacement));
}

TEST_F(MMSplitLruTest, EvictionAgeStat) {
  MMSplitLru::Config config(60, false, true, 2, true);
  Container c(config, {});
  std::vector<std::unique_ptr<Node>> nodes;
  const auto now = static_cast<uint32_t>(util::getCurrentTimeSec());
  for (int i = 0; i < 6; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
    nodes.back()->setUpdateTime(now - 100 + i * 10);
  }
  auto stat = c.getEvictionAgeStat(0);
  ASSERT_EQ(stat.warmQueueStat.size, 6);
  ASSERT_GE(stat.warmQueueStat.oldestElementAge, 100 - 1);
  ASSERT_LE(stat.warmQueueStat.oldestElementAge, 100 + 1);
  // after migrating two the projection crosses the regions
  c.withEvictionIterator([&](auto&& itr) { ASSERT_TRUE(itr); });
  stat = c.getEvictionAgeStat(3);
  ASSERT_GE(stat.warmQueueStat.projectedAge, 70 - 1);
  ASSERT_LE(stat.warmQueueStat.projectedAge, 70 + 1);
}

// concurrent inserts, explicit removes, accesses and evictions
TEST_F(MMSplitLruTest, ConcurrentOps) {
  MMSplitLru::Config config(60, false, true, 32, true);
  Container c(config, {});
  const int perThread = 20000;
  const int numThreads = 8;
  std::vector<std::vector<std::unique_ptr<Node>>> nodes(numThreads);
  for (int t = 0; t < numThreads; t++) {
    for (int i = 0; i < perThread; i++) {
      nodes[t].emplace_back(new Node{t * perThread + i});
    }
  }
  std::atomic<bool> stop{false};
  std::atomic<size_t> evicted{0};
  std::thread evictor([&] {
    while (!stop) {
      c.withEvictionIterator([&](auto&& itr) {
        if (itr) {
          c.remove(itr);
          evicted++;
        }
      });
    }
  });
  std::vector<std::thread> workers;
  for (int t = 0; t < numThreads; t++) {
    workers.emplace_back([&, t] {
      for (int round = 0; round < 3; round++) {
        for (auto& node : nodes[t]) {
          if (!node->isInMMContainer()) {
            c.add(*node);
          }
        }
        for (size_t i = 0; i < nodes[t].size(); i += 3) {
          c.recordAccess(*nodes[t][i], AccessMode::kRead);
        }
        for (size_t i = 0; i < nodes[t].size(); i += 2) {
          c.remove(*nodes[t][i]);
        }
      }
    });
  }
  for (auto& w : workers) {
    w.join();
  }
  stop = true;
  evictor.join();
  size_t members = 0;
  for (auto& v : nodes) {
    for (auto& node : v) {
      if (node->isInMMContainer()) {
        members++;
      }
    }
  }
  ASSERT_EQ(c.size(), members);
  ASSERT_EQ(enumerate(c).size(), members);
  ASSERT_GT(evicted, 0);
}

} // namespace facebook::cachelib
