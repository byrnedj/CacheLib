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
#include <cstdlib>
#include <cstring>
#include <set>
#include <thread>

#include "cachelib/allocator/MMSlabFifo.h"
#include "cachelib/allocator/memory/Slab.h"
#include "cachelib/allocator/tests/MMTypeTest.h"

namespace facebook::cachelib {

using MMSlabFifoTest = MMTypeTest<MMSlabFifo>;
using Node = MMSlabFifoTest::Node;
using Container = MMSlabFifoTest::Container;

namespace {
constexpr uint32_t kAllocSize = 64;
static_assert(sizeof(Node) <= kAllocSize);
constexpr uint32_t kAllocsPerSlab = Slab::kSize / kAllocSize;

// A slab sized, slab aligned arena of node slots, like an allocation class
// slab: the container finds a node's slab by its address.
struct Arena {
  Arena() {
    mem = static_cast<uint8_t*>(std::aligned_alloc(Slab::kSize, Slab::kSize));
    std::memset(mem, 0, Slab::kSize);
  }
  ~Arena() {
    for (auto* n : nodes) {
      n->~Node();
    }
    std::free(mem);
  }
  Node* place(int id) {
    auto* n = new (mem + nodes.size() * kAllocSize) Node(id);
    nodes.push_back(n);
    return n;
  }
  uint8_t* mem{nullptr};
  std::vector<Node*> nodes;
};

MMSlabFifo::Config config(bool secondChance = true, double fraction = 0.5) {
  MMSlabFifo::Config c(60, false, true, secondChance, fraction);
  c.allocSize = kAllocSize;
  c.allocsPerSlab = kAllocsPerSlab;
  return c;
}

std::vector<int> enumerate(Container& c) {
  std::vector<int> ids;
  for (auto itr = c.getEvictionIterator(); itr; ++itr) {
    ids.push_back(itr->getId());
  }
  return ids;
}

std::vector<int> victims(Container& c) {
  std::vector<int> ids;
  c.withEvictionIterator([&](auto&& itr) {
    for (; itr; ++itr) {
      ids.push_back(itr->getId());
    }
  });
  return ids;
}
} // namespace

TEST_F(MMSlabFifoTest, AddRemoveBasic) {
  Container c(config(), {});
  Arena arena;
  for (int i = 0; i < 100; i++) {
    auto* n = arena.place(i);
    ASSERT_TRUE(c.add(*n));
    ASSERT_TRUE(n->isInMMContainer());
    ASSERT_FALSE(c.add(*n));
  }
  ASSERT_EQ(c.size(), 100);
  ASSERT_EQ(c.numSlabs(), 1);
  ASSERT_EQ(enumerate(c).size(), 100);
  for (int i = 0; i < 100; i += 2) {
    ASSERT_TRUE(c.remove(*arena.nodes[i]));
    ASSERT_FALSE(c.remove(*arena.nodes[i]));
  }
  ASSERT_EQ(c.size(), 50);
  ASSERT_EQ(victims(c).size(), 50);
  for (auto itr = c.getEvictionIterator(); itr;) {
    c.remove(itr);
  }
  ASSERT_EQ(c.size(), 0);
  ASSERT_TRUE(victims(c).empty());
}

TEST_F(MMSlabFifoTest, RecordAccessAndFlags) {
  Container c(config(), {});
  Arena arena;
  auto* n = arena.place(1);
  ASSERT_TRUE(c.add(*n));
  ASSERT_TRUE(c.recordAccess(*n, AccessMode::kRead));
  // a second access within the refresh time does not count
  ASSERT_FALSE(c.recordAccess(*n, AccessMode::kRead));
  ASSERT_FALSE(c.recordAccess(*n, AccessMode::kWrite)); // updateOnWrite off
  ASSERT_TRUE(c.confirmCandidate(*n));
  ASSERT_TRUE(c.remove(*n));
  ASSERT_FALSE(c.confirmCandidate(*n));
  ASSERT_FALSE(c.recordAccess(*n, AccessMode::kRead));
}

// the victim is the slab that started filling first; once it is empty the
// next oldest becomes the victim
TEST_F(MMSlabFifoTest, VictimIsOldestSlab) {
  Container c(config(), {});
  Arena a, b;
  for (int i = 0; i < 10; i++) {
    ASSERT_TRUE(c.add(*a.place(i)));
  }
  for (int i = 100; i < 110; i++) {
    ASSERT_TRUE(c.add(*b.place(i)));
  }
  ASSERT_EQ(c.numSlabs(), 2);
  ASSERT_EQ(victims(c), (std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
  ASSERT_EQ(enumerate(c).size(), 20);
  // evict through the iterator: all from slab a
  c.withEvictionIterator([&](auto&& itr) {
    while (itr) {
      c.remove(itr);
    }
  });
  ASSERT_EQ(c.size(), 10);
  ASSERT_EQ(victims(c), (std::vector<int>{100, 101, 102, 103, 104, 105, 106,
                                          107, 108, 109}));
  // refilling slab a makes it the youngest again
  ASSERT_TRUE(c.add(*a.nodes[0]));
  ASSERT_EQ(victims(c).front(), 100);
  c.withPromotionIterator([&](auto&& itr) { ASSERT_EQ(itr->getId(), 0); });
}

// a slab whose items were accessed enough is renewed once
TEST_F(MMSlabFifoTest, SecondChance) {
  Container c(config(true, 0.5), {});
  Arena a, b;
  for (int i = 0; i < 10; i++) {
    ASSERT_TRUE(c.add(*a.place(i)));
  }
  for (int i = 100; i < 110; i++) {
    ASSERT_TRUE(c.add(*b.place(i)));
  }
  for (int i = 0; i < 6; i++) {
    ASSERT_TRUE(c.recordAccess(*a.nodes[i], AccessMode::kRead));
  }
  // slab a is renewed, slab b is the victim
  ASSERT_EQ(victims(c).front(), 100);
  // ...but only once
  c.withEvictionIterator([&](auto&& itr) {
    while (itr) {
      c.remove(itr);
    }
  });
  ASSERT_EQ(victims(c).front(), 0);

  Container f(config(false, 0.5), {});
  Arena fa, fb;
  for (int i = 0; i < 4; i++) {
    ASSERT_TRUE(f.add(*fa.place(i)));
  }
  for (int i = 100; i < 104; i++) {
    ASSERT_TRUE(f.add(*fb.place(i)));
  }
  for (int i = 0; i < 4; i++) {
    ASSERT_TRUE(f.recordAccess(*fa.nodes[i], AccessMode::kRead));
  }
  ASSERT_EQ(victims(f).front(), 0);
}

// a slab handed to the allocator for release is skipped by the foreground
// victim selection until it is released
TEST_F(MMSlabFifoTest, MovingSlabIsSkipped) {
  Container c(config(), {});
  Arena a, b;
  for (int i = 0; i < 5; i++) {
    ASSERT_TRUE(c.add(*a.place(i)));
  }
  for (int i = 100; i < 105; i++) {
    ASSERT_TRUE(c.add(*b.place(i)));
  }
  void* slab = c.slabToRelease();
  ASSERT_EQ(slab, static_cast<void*>(a.mem));
  ASSERT_TRUE(c.isSlabMoving(*a.nodes[0]));
  ASSERT_FALSE(c.isSlabMoving(*b.nodes[0]));
  ASSERT_EQ(victims(c).front(), 100);
  // the other slab can be released too, then nothing is left to release
  void* slab2 = c.slabToRelease();
  ASSERT_EQ(slab2, static_cast<void*>(b.mem));
  ASSERT_EQ(c.slabToRelease(), nullptr);
  ASSERT_TRUE(victims(c).empty());
  // release: the items are removed (as the allocator does) and the slab
  // becomes available again
  for (auto* n : a.nodes) {
    ASSERT_TRUE(c.remove(*n));
  }
  c.slabReleased(slab, true /* completed: nothing of ours left in it */);
  c.slabReleased(slab2, false /* aborted: still holds our items */);
  ASSERT_FALSE(c.isSlabMoving(*b.nodes[0]));
  ASSERT_EQ(victims(c).front(), 100);
  ASSERT_EQ(c.size(), 5);
}

TEST_F(MMSlabFifoTest, Replace) {
  // no second chance: with one accessed item the only slab would be renewed
  Container c(config(false, 0.5), {});
  Arena a, b;
  auto* n = a.place(1);
  auto* m = b.place(2);
  ASSERT_TRUE(c.add(*n));
  ASSERT_TRUE(c.recordAccess(*n, AccessMode::kRead));
  ASSERT_TRUE(c.replace(*n, *m));
  ASSERT_FALSE(n->isInMMContainer());
  ASSERT_TRUE(m->isInMMContainer());
  ASSERT_EQ(c.size(), 1);
  ASSERT_EQ(victims(c), (std::vector<int>{2}));
  ASSERT_FALSE(c.replace(*n, *m));
}

TEST_F(MMSlabFifoTest, SerializationRestoresMembers) {
  Container c1(config(false, 0.25), {});
  Arena a;
  for (int i = 0; i < 20; i++) {
    ASSERT_TRUE(c1.add(*a.place(i)));
  }
  auto state = c1.saveState();
  Container c2(state, {});
  ASSERT_EQ(c2.getConfig().secondChance, false);
  ASSERT_EQ(c2.getConfig().secondChanceFraction, 0.25);
  ASSERT_EQ(c2.size(), 0);
  auto cfg = c2.getConfig();
  cfg.allocSize = kAllocSize;
  cfg.allocsPerSlab = kAllocsPerSlab;
  c2.setConfig(cfg);
  for (auto* n : a.nodes) {
    c2.restoreMember(*n);
  }
  ASSERT_EQ(c2.size(), 20);
  ASSERT_EQ(victims(c2).size(), 20);
}

TEST_F(MMSlabFifoTest, ConcurrentOps) {
  Container c(config(), {});
  const int numThreads = 8;
  std::vector<std::unique_ptr<Arena>> arenas;
  for (int t = 0; t < numThreads; t++) {
    arenas.emplace_back(new Arena());
    for (int i = 0; i < 20000; i++) {
      arenas.back()->place(t * 20000 + i);
    }
  }
  std::atomic<bool> stop{false};
  std::atomic<size_t> evicted{0};
  // removals need exclusive ownership of the node (the allocator marks an
  // item before removing it): the evictor takes odd ids, the workers even
  std::thread evictor([&] {
    while (!stop) {
      c.withEvictionIterator([&](auto&& itr) {
        for (; itr; ++itr) {
          Node* node = itr.get();
          if (node->getId() % 2 == 1 && c.confirmCandidate(*node) &&
              c.remove(*node)) {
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
        for (auto* n : arenas[t]->nodes) {
          if (!n->isInMMContainer()) {
            c.add(*n);
          }
        }
        for (size_t i = 0; i < arenas[t]->nodes.size(); i += 3) {
          c.recordAccess(*arenas[t]->nodes[i], AccessMode::kRead);
        }
        for (size_t i = 0; i < arenas[t]->nodes.size(); i += 2) {
          c.remove(*arenas[t]->nodes[i]);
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
  for (auto& a : arenas) {
    for (auto* n : a->nodes) {
      if (n->isInMMContainer()) {
        members++;
      }
    }
  }
  ASSERT_EQ(c.size(), members);
  ASSERT_EQ(enumerate(c).size(), members);
  ASSERT_GT(evicted, 0);
}

} // namespace facebook::cachelib
