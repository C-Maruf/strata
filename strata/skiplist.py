"""A probabilistic skip list: the in-memory sorted structure behind the memtable.

Why a skip list and not a dict + sort?
  * Writes stay O(log n) expected, and the data is *always* sorted, so flushing
    to disk and range scans need no extra sort step.
  * It's the same choice LevelDB and RocksDB make for their memtables.

Each node has a "tower" of forward pointers. Level 0 is a plain sorted linked
list; each higher level skips over roughly 1/P of the nodes below it, so a
search drops down through the levels like a binary search.
"""

from __future__ import annotations

import random
from typing import Iterator, Optional

MAX_LEVEL = 16  # Plenty for millions of keys with P = 0.25 (4^16 ~ 4 billion).
P = 0.25        # Probability a node is promoted one level up.

# Values are bytes; a value of None is a *tombstone* (the key was deleted).
Value = Optional[bytes]


class _Node:
    __slots__ = ("key", "value", "forward")

    def __init__(self, key: bytes | None, value: Value, level: int) -> None:
        self.key = key
        self.value = value
        self.forward: list[_Node | None] = [None] * level


class SkipList:
    def __init__(self, seed: int | None = None) -> None:
        self._head = _Node(None, None, MAX_LEVEL)  # sentinel; never holds data
        self._level = 1                             # levels currently in use
        self._len = 0
        self._rng = random.Random(seed)

    def __len__(self) -> int:
        return self._len

    def _random_level(self) -> int:
        level = 1
        while level < MAX_LEVEL and self._rng.random() < P:
            level += 1
        return level

    def _find_predecessors(self, key: bytes) -> list[_Node]:
        """For every level, the last node whose key is < `key`."""
        update = [self._head] * MAX_LEVEL
        node = self._head
        for lvl in range(self._level - 1, -1, -1):
            nxt = node.forward[lvl]
            while nxt is not None and nxt.key < key:  # type: ignore[operator]
                node = nxt
                nxt = node.forward[lvl]
            update[lvl] = node
        return update

    def put(self, key: bytes, value: Value) -> bool:
        """Insert or overwrite. Returns True if the key was new."""
        update = self._find_predecessors(key)
        candidate = update[0].forward[0]
        if candidate is not None and candidate.key == key:
            candidate.value = value
            return False

        level = self._random_level()
        if level > self._level:
            # update[] already points at head for the new levels.
            self._level = level
        node = _Node(key, value, level)
        for lvl in range(level):
            node.forward[lvl] = update[lvl].forward[lvl]
            update[lvl].forward[lvl] = node
        self._len += 1
        return True

    def get(self, key: bytes) -> tuple[bool, Value]:
        """Returns (found, value). found=True with value=None means tombstone."""
        node = self._find_predecessors(key)[0].forward[0]
        if node is not None and node.key == key:
            return True, node.value
        return False, None

    def items(self, start: bytes | None = None) -> Iterator[tuple[bytes, Value]]:
        """Yield (key, value) in sorted order, starting at the first key >= start."""
        if start is None:
            node = self._head.forward[0]
        else:
            node = self._find_predecessors(start)[0].forward[0]
        while node is not None:
            yield node.key, node.value  # type: ignore[misc]
            node = node.forward[0]
