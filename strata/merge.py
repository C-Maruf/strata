"""K-way merge of sorted sources, newest version wins.

A key can exist in several places at once: the memtable, a few L0 files, and
L1. Each source is sorted, so we merge them with a min-heap (like the merge
step of merge sort, but for k inputs): O(total * log k).

Sources are passed newest-first; a source's position is its *rank*. Heap
entries are (key, rank, ...), so for equal keys the newest one pops first. We
emit it and discard the older versions of that key.
"""

from __future__ import annotations

import heapq
from typing import Iterable, Iterator, Optional

Entry = tuple[bytes, Optional[bytes]]


def merge_newest(sources: Iterable[Iterator[Entry]]) -> Iterator[Entry]:
    """Yield each distinct key once, with its newest value (tombstones included)."""
    heap: list[tuple[bytes, int, Optional[bytes], Iterator[Entry]]] = []
    for rank, it in enumerate(sources):
        for key, value in it:
            heap.append((key, rank, value, it))
            break
    heapq.heapify(heap)

    while heap:
        key, _rank, value, it = heap[0]
        yield key, value
        # Pop every entry carrying this key (older versions) and advance them.
        while heap and heap[0][0] == key:
            _, rank, _, src = heap[0]
            nxt = next(src, None)
            if nxt is None:
                heapq.heappop(heap)
            else:
                heapq.heapreplace(heap, (nxt[0], rank, nxt[1], src))
