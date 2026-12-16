// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <functional>
#include <list>
#include <optional>
#include <string>
#include <unordered_map>

#include "common/hobject.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/stages/stage_types.h"

namespace crimson::os::seastore::onode {

/**
 * onode_location_cache_t
 *
 * Shard-wide LRU of the leaf (laddr + slot) where an onode was last found.
 *
 * Entries are keyed by a 64-bit hash of (tree id, ghobject_t) rather than
 * the ghobject_t itself, which keeps an entry small. Each tree gets a new
 * id when it is created, so removing a tree only needs its id dropped:
 * its entries can no longer be matched and age out of the LRU.
 *
 * Every hit is verified against the key stored in the leaf, so a hash
 * collision costs a fallback lookup, never a wrong answer. The tree id is
 * stored as well, so a colliding entry from another tree is not used.
 */
class onode_location_cache_t {
public:
  struct hint_t {
    laddr_t leaf_laddr = L_ADDR_NULL;
    search_position_t pos = search_position_t::end();
    bool operator==(const hint_t &o) const noexcept {
      return leaf_laddr == o.leaf_laddr && pos == o.pos;
    }
  };

  explicit onode_location_cache_t(size_t capacity) : capacity(capacity) {}

  bool enabled() const {
    return capacity > 0;
  }

  size_t size() const {
    return lru.size();
  }

  static uint64_t make_key(uint64_t tree_id, const ghobject_t &oid) {
    uint64_t h = mix(tree_id);
    auto add = [&h](uint64_t v) { h = mix(h ^ v); };
    add(oid.hobj.get_hash());
    add(oid.hobj.snap.val);
    add(static_cast<uint64_t>(oid.hobj.pool));
    add(std::hash<std::string>{}(oid.hobj.oid.name));
    add(std::hash<std::string>{}(oid.hobj.nspace));
    add(std::hash<std::string>{}(oid.hobj.get_key()));
    add(oid.generation);
    add(static_cast<uint8_t>(oid.shard_id.id));
    return h;
  }

  /// Returns the hint and makes it the most recently used entry.
  std::optional<hint_t> find(uint64_t key, uint64_t tree_id) {
    auto it = index.find(key);
    if (it == index.end() || it->second->tree_id != tree_id) {
      return std::nullopt;
    }
    lru.splice(lru.begin(), lru, it->second);
    return it->second->hint;
  }

  /// Inserts or updates the hint. An existing entry keeps its LRU position,
  /// since callers remember right after find() moved it to the front.
  void remember(uint64_t key, uint64_t tree_id, const hint_t &hint) {
    if (auto it = index.find(key); it != index.end()) {
      it->second->tree_id = tree_id;
      it->second->hint = hint;
      return;
    }
    if (lru.size() >= capacity) {
      index.erase(lru.back().key);
      lru.pop_back();
    }
    lru.push_front({key, tree_id, hint});
    index.emplace(key, lru.begin());
  }

  void forget(uint64_t key) {
    if (auto it = index.find(key); it != index.end()) {
      lru.erase(it->second);
      index.erase(it);
    }
  }

private:
  // splitmix64 finalizer
  static uint64_t mix(uint64_t x) {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    x ^= x >> 31;
    return x;
  }

  struct entry_t {
    uint64_t key;
    uint64_t tree_id;
    hint_t hint;
  };

  size_t capacity;
  std::list<entry_t> lru;
  std::unordered_map<uint64_t, std::list<entry_t>::iterator> index;
};

}
