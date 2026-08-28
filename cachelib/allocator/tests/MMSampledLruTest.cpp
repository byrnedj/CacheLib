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

#include "cachelib/allocator/MMSampledLru.h"
#include "cachelib/allocator/tests/MMTypeTest.h"

namespace facebook::cachelib {

using MMSampledLruTest = MMTypeTest<MMSampledLru>;
using Node = MMSampledLruTest::Node;
using Container = MMSampledLruTest::Container;

namespace {
std::set<int> enumerate(Container& c) {
  std::set<int> ids;
  for (auto itr = c.getEvictionIterator(); itr; ++itr) {
    ids.insert(itr->getId());
  }
  return ids;
}
} // namespace

TEST_F(MMSampledLruTest, AddRemoveBasic) {
  Container c(MMSampledLru::Config{}, {});
  std::vector<std::unique_ptr<Node>> nodes;
  for (int i = 0; i < 100; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
    ASSERT_TRUE(nodes.back()->isInMMContainer());
    // adding again is a no-op
    ASSERT_FALSE(c.add(*nodes.back()));
  }
  ASSERT_EQ(c.size(), 100);
  ASSERT_EQ(c.getStats().size, 100);
  ASSERT_EQ(enumerate(c).size(), 100);

  // remove a third
  std::set<int> removed;
  for (int i = 0; i < 33; i++) {
    auto& node = *nodes[folly::Random::rand32() % nodes.size()];
    if (removed.count(node.getId())) {
      ASSERT_FALSE(c.remove(node));
      continue;
    }
    ASSERT_TRUE(c.remove(node));
    ASSERT_FALSE(node.isInMMContainer());
    ASSERT_FALSE(c.remove(node));
    removed.insert(node.getId());
  }
  ASSERT_EQ(c.size(), 100 - removed.size());
  auto ids = enumerate(c);
  ASSERT_EQ(ids.size(), 100 - removed.size());
  for (int id : removed) {
    ASSERT_EQ(ids.count(id), 0);
  }

  // remove the rest through the iterator
  for (auto itr = c.getEvictionIterator(); itr;) {
    auto& node = *itr;
    ASSERT_TRUE(node.isInMMContainer());
    c.remove(itr);
    ASSERT_FALSE(node.isInMMContainer());
  }
  ASSERT_EQ(c.size(), 0);
  ASSERT_TRUE(c.isEmpty());
}

TEST_F(MMSampledLruTest, RecordAccess) {
  testRecordAccessBasic(MMSampledLru::Config{});
}

// The sample handed out for eviction is ordered oldest first and its
// oldest member is (with high probability) among the oldest of the
// population; young members are only evicted rarely.
TEST_F(MMSampledLruTest, EvictionSampleIsOldestFirst) {
  MMSampledLru::Config config(60, false, true, 16, 4);
  Container c(config, {});
  std::vector<std::unique_ptr<Node>> nodes;
  const int numNodes = 4000;
  for (int i = 0; i < numNodes; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
    // age is the id: node i was last used at time 1000 + i
    nodes.back()->setUpdateTime(1000 + i);
  }
  int youngPicks = 0;
  const int rounds = 500;
  for (int r = 0; r < rounds; r++) {
    c.withEvictionIterator([&](auto&& itr) {
      ASSERT_TRUE(itr);
      uint32_t prev = 0;
      int count = 0;
      for (; itr; ++itr) {
        ASSERT_GE(itr->getUpdateTime(), prev);
        prev = itr->getUpdateTime();
        count++;
      }
      ASSERT_LE(count, 16);
      ASSERT_GE(count, 1);
    });
    c.withEvictionIterator([&](auto&& itr) {
      if (itr->getId() > numNodes / 2) {
        youngPicks++;
      }
    });
  }
  // the ages here are assigned in slot order, the worst case for the
  // sequential runs: the 4 runs behave like 4 independent samples, so the
  // oldest is in the youngest half with probability ~2^-4
  ASSERT_LE(youngPicks, rounds / 5);

  // a fully random sample of 16 gets there with probability 2^-16
  c.setConfig(MMSampledLru::Config(60, false, true, 16, 16));
  youngPicks = 0;
  for (int r = 0; r < rounds; r++) {
    c.withEvictionIterator([&](auto&& itr) {
      if (itr->getId() > numNodes / 2) {
        youngPicks++;
      }
    });
  }
  ASSERT_LE(youngPicks, 2);

  // promotion samples are youngest first
  c.withPromotionIterator([&](auto&& itr) {
    uint32_t prev = std::numeric_limits<uint32_t>::max();
    for (; itr; ++itr) {
      ASSERT_LE(itr->getUpdateTime(), prev);
      prev = itr->getUpdateTime();
    }
  });
}

// a fully random sample (samplePoints == sampleSize) works too
TEST_F(MMSampledLruTest, RandomSample) {
  MMSampledLru::Config config(60, false, true, 8, 8);
  Container c(config, {});
  std::vector<std::unique_ptr<Node>> nodes;
  for (int i = 0; i < 1000; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
  }
  c.withEvictionIterator([&](auto&& itr) {
    int count = 0;
    for (; itr; ++itr) {
      count++;
    }
    ASSERT_GE(count, 1);
    ASSERT_LE(count, 8);
  });
}

TEST_F(MMSampledLruTest, ConfirmCandidateAndReplace) {
  Container c(MMSampledLru::Config{}, {});
  Node a{1}, b{2};
  ASSERT_TRUE(c.add(a));
  ASSERT_TRUE(c.confirmCandidate(a));
  ASSERT_FALSE(c.confirmCandidate(b));
  ASSERT_TRUE(c.replace(a, b));
  ASSERT_FALSE(a.isInMMContainer());
  ASSERT_TRUE(b.isInMMContainer());
  ASSERT_FALSE(c.confirmCandidate(a));
  ASSERT_TRUE(c.confirmCandidate(b));
  ASSERT_EQ(c.size(), 1);
  ASSERT_TRUE(c.remove(b));
  ASSERT_FALSE(c.confirmCandidate(b));
  ASSERT_EQ(c.size(), 0);
}

// membership is not serialized; it is restored from the items
TEST_F(MMSampledLruTest, SerializationRestoresMembers) {
  MMSampledLru::Config config(30, true, true, 12, 3);
  Container c1(config, {});
  std::vector<std::unique_ptr<Node>> nodes;
  for (int i = 0; i < 50; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c1.add(*nodes.back()));
  }
  auto state = c1.saveState();
  Container c2(state, {});
  ASSERT_EQ(c2.getConfig().lruRefreshTime, 30);
  ASSERT_EQ(c2.getConfig().sampleSize, 12);
  ASSERT_EQ(c2.getConfig().samplePoints, 3);
  ASSERT_EQ(c2.size(), 0);
  for (auto& node : nodes) {
    ASSERT_TRUE(node->isInMMContainer());
    c2.restoreMember(*node);
  }
  ASSERT_EQ(c2.size(), 50);
  ASSERT_EQ(enumerate(c2).size(), 50);
  for (auto& node : nodes) {
    ASSERT_TRUE(c2.confirmCandidate(*node));
  }
}

// the table grows while it is being sampled and shrinks back
TEST_F(MMSampledLruTest, GrowUnderLoad) {
  Container c(MMSampledLru::Config{}, {});
  std::vector<std::unique_ptr<Node>> nodes;
  const int n = 200000; // several chunks
  for (int i = 0; i < n; i++) {
    nodes.emplace_back(new Node{i});
    ASSERT_TRUE(c.add(*nodes.back()));
    if (i % 1000 == 0) {
      c.withEvictionIterator([&](auto&& itr) { ASSERT_TRUE(itr); });
    }
  }
  ASSERT_EQ(c.size(), n);
  for (auto& node : nodes) {
    ASSERT_TRUE(c.remove(*node));
  }
  ASSERT_EQ(c.size(), 0);
}

// concurrent adds, removes, accesses and evictions never corrupt the
// membership
TEST_F(MMSampledLruTest, ConcurrentOps) {
  Container c(MMSampledLru::Config{}, {});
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
        for (; itr; ++itr) {
          Node* node = itr.get();
          if (c.confirmCandidate(*node) && c.remove(*node)) {
            evicted++;
            break;
          }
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
        for (auto& node : nodes[t]) {
          c.recordAccess(*node, AccessMode::kRead);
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
  // the container's size matches the items that are still members
  size_t members = 0;
  for (auto& v : nodes) {
    for (auto& node : v) {
      if (node->isInMMContainer()) {
        members++;
        ASSERT_TRUE(c.confirmCandidate(*node));
      }
    }
  }
  ASSERT_EQ(c.size(), members);
  ASSERT_EQ(enumerate(c).size(), members);
  ASSERT_GT(evicted, 0);
}

} // namespace facebook::cachelib
