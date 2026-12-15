"""SSTable ("Sorted String Table"): the immutable on-disk file format.

When the memtable fills up it is written out, already sorted, as one SSTable.
Files are never modified after they're written -- only created (by flush or
compaction) and deleted (once compaction replaces them). Immutability is what
makes concurrency easy: readers never see a file change under them.

File layout:

    +----------------+----------------+-----+-------+--------------+--------+
    | data block 0   | data block 1   | ... | index | bloom filter | footer |
    +----------------+----------------+-----+-------+--------------+--------+

  * Data block (~4 KiB): sorted entries
        flag u8 (1=value, 0=tombstone) | klen u32 | vlen u32 | key | value
  * Index: one entry per block -- first key, offset, size, crc32 -- plus the
    table's last key. It's small, so it stays in memory; a GET binary-searches
    it to find the *one* block that could hold the key.
  * Bloom filter: lets a GET for a missing key skip the file with no disk read.
  * Footer (fixed size, at the very end): where the index and filter live.

Files are written to a temp name, fsync'ed, then atomically renamed into place,
so a crash mid-write never leaves a half-written table under a real name.
"""

from __future__ import annotations

import bisect
import os
import struct
import threading
import zlib
from collections import OrderedDict
from typing import Iterable, Iterator, Optional

from .bloom import BloomFilter

_ENTRY = struct.Struct("<BII")
_U32 = struct.Struct("<I")
_INDEX_ENTRY = struct.Struct("<QII")  # offset, size, crc
_FOOTER = struct.Struct("<QIQIQQ")    # index_off, index_len, bloom_off, bloom_len, count, magic
MAGIC = 0x5354524154413031            # "STRATA01"

DEFAULT_BLOCK_SIZE = 4096

Entry = tuple[bytes, Optional[bytes]]  # value None = tombstone


class CorruptionError(Exception):
    pass


# --------------------------------------------------------------------------- #
# Writing
# --------------------------------------------------------------------------- #

def write_sstable(
    path: str,
    entries: Iterable[Entry],
    expected_entries: int,
    block_size: int = DEFAULT_BLOCK_SIZE,
    bloom_fp_rate: float = 0.01,
) -> int:
    """Write sorted, unique-key `entries` to `path`. Returns the number written."""
    bloom = BloomFilter.for_capacity(expected_entries, bloom_fp_rate)
    index: list[tuple[bytes, int, int, int]] = []  # (first_key, offset, size, crc)
    tmp_path = path + ".tmp"
    count = 0
    last_key = b""

    with open(tmp_path, "wb") as f:
        block = bytearray()
        block_first_key: bytes | None = None
        offset = 0

        def finish_block() -> None:
            nonlocal block, block_first_key, offset
            if not block:
                return
            data = bytes(block)
            f.write(data)
            index.append((block_first_key, offset, len(data), zlib.crc32(data)))  # type: ignore[arg-type]
            offset += len(data)
            block = bytearray()
            block_first_key = None

        prev: bytes | None = None
        for key, value in entries:
            if prev is not None and key <= prev:
                raise ValueError("SSTable entries must be strictly increasing")
            prev = key
            if block_first_key is None:
                block_first_key = key
            if value is None:
                block += _ENTRY.pack(0, len(key), 0) + key
            else:
                block += _ENTRY.pack(1, len(key), len(value)) + key + value
            bloom.add(key)
            last_key = key
            count += 1
            if len(block) >= block_size:
                finish_block()
        finish_block()

        index_buf = bytearray(_U32.pack(len(index)))
        for first_key, off, size, crc in index:
            index_buf += _U32.pack(len(first_key)) + first_key + _INDEX_ENTRY.pack(off, size, crc)
        index_buf += _U32.pack(len(last_key)) + last_key

        index_off = offset
        f.write(index_buf)
        bloom_bytes = bloom.to_bytes()
        bloom_off = index_off + len(index_buf)
        f.write(bloom_bytes)
        f.write(_FOOTER.pack(index_off, len(index_buf), bloom_off, len(bloom_bytes), count, MAGIC))
        f.flush()
        os.fsync(f.fileno())

    os.replace(tmp_path, path)  # atomic on POSIX
    return count


# --------------------------------------------------------------------------- #
# Block cache
# --------------------------------------------------------------------------- #

class BlockCache:
    """A small thread-safe LRU cache of *decoded* data blocks, shared by all tables."""

    def __init__(self, capacity_blocks: int = 1024) -> None:
        self.capacity = capacity_blocks
        self._data: OrderedDict = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, key):
        with self._lock:
            block = self._data.get(key)
            if block is None:
                self.misses += 1
                return None
            self._data.move_to_end(key)
            self.hits += 1
            return block

    def put(self, key, block) -> None:
        if self.capacity <= 0:
            return
        with self._lock:
            self._data[key] = block
            self._data.move_to_end(key)
            while len(self._data) > self.capacity:
                self._data.popitem(last=False)

    def evict_file(self, file_id: int) -> None:
        with self._lock:
            for k in [k for k in self._data if k[0] == file_id]:
                del self._data[k]


# --------------------------------------------------------------------------- #
# Reading
# --------------------------------------------------------------------------- #

def _decode_block(data: bytes) -> tuple[list[bytes], list[Optional[bytes]]]:
    keys: list[bytes] = []
    values: list[Optional[bytes]] = []
    pos = 0
    n = len(data)
    while pos < n:
        flag, klen, vlen = _ENTRY.unpack_from(data, pos)
        pos += _ENTRY.size
        keys.append(data[pos:pos + klen])
        pos += klen
        if flag:
            values.append(data[pos:pos + vlen])
            pos += vlen
        else:
            values.append(None)
    return keys, values


class SSTableReader:
    def __init__(self, path: str, file_id: int, cache: BlockCache | None = None) -> None:
        self.path = path
        self.file_id = file_id
        self.cache = cache
        self._fd = os.open(path, os.O_RDONLY)
        self._io_lock = threading.Lock()  # only used where os.pread is unavailable
        self.size = os.fstat(self._fd).st_size

        if self.size < _FOOTER.size:
            raise CorruptionError(f"{path}: too small to be an SSTable")
        index_off, index_len, bloom_off, bloom_len, count, magic = _FOOTER.unpack(
            self._pread(_FOOTER.size, self.size - _FOOTER.size)
        )
        if magic != MAGIC:
            raise CorruptionError(f"{path}: bad magic number")
        self.entry_count = count

        index_buf = self._pread(index_len, index_off)
        (nblocks,) = _U32.unpack_from(index_buf, 0)
        pos = _U32.size
        self._first_keys: list[bytes] = []
        self._blocks: list[tuple[int, int, int]] = []
        for _ in range(nblocks):
            (klen,) = _U32.unpack_from(index_buf, pos)
            pos += _U32.size
            self._first_keys.append(index_buf[pos:pos + klen])
            pos += klen
            self._blocks.append(_INDEX_ENTRY.unpack_from(index_buf, pos))
            pos += _INDEX_ENTRY.size
        (klen,) = _U32.unpack_from(index_buf, pos)
        pos += _U32.size
        self.last_key = index_buf[pos:pos + klen]
        self.first_key = self._first_keys[0] if self._first_keys else b""

        self.bloom = BloomFilter.from_bytes(self._pread(bloom_len, bloom_off))

        # Reference counting: compaction may decide this file is obsolete while
        # a scan is still reading it. We only delete it once nobody holds a ref.
        self._refs = 0
        self._obsolete = False
        self._ref_lock = threading.Lock()

    # -- low-level I/O ------------------------------------------------------

    def _pread(self, n: int, offset: int) -> bytes:
        if hasattr(os, "pread"):
            return os.pread(self._fd, n, offset)  # positional read: no shared seek pointer
        with self._io_lock:
            os.lseek(self._fd, offset, os.SEEK_SET)
            return os.read(self._fd, n)

    def _load_block(self, i: int):
        cache_key = (self.file_id, i)
        if self.cache is not None:
            block = self.cache.get(cache_key)
            if block is not None:
                return block
        offset, size, crc = self._blocks[i]
        data = self._pread(size, offset)
        if zlib.crc32(data) != crc:
            raise CorruptionError(f"{self.path}: checksum mismatch in block {i}")
        block = _decode_block(data)
        if self.cache is not None:
            self.cache.put(cache_key, block)
        return block

    # -- queries ------------------------------------------------------------

    def may_contain_range(self, lo: bytes, hi: bytes) -> bool:
        return bool(self._blocks) and not (hi < self.first_key or lo > self.last_key)

    def get(self, key: bytes) -> tuple[bool, Optional[bytes], bool]:
        """Returns (found, value, bloom_skipped). value None + found = tombstone."""
        if not self._blocks or key < self.first_key or key > self.last_key:
            return False, None, False
        if not self.bloom.might_contain(key):
            return False, None, True
        i = bisect.bisect_right(self._first_keys, key) - 1
        keys, values = self._load_block(i)
        j = bisect.bisect_left(keys, key)
        if j < len(keys) and keys[j] == key:
            return True, values[j], False
        return False, None, False

    def items(self, start: bytes | None = None) -> Iterator[Entry]:
        if not self._blocks:
            return
        if start is None or start <= self.first_key:
            i, j = 0, 0
        else:
            i = max(0, bisect.bisect_right(self._first_keys, start) - 1)
            j = bisect.bisect_left(self._load_block(i)[0], start)
        while i < len(self._blocks):
            keys, values = self._load_block(i)
            for k in range(j, len(keys)):
                yield keys[k], values[k]
            i += 1
            j = 0

    # -- lifecycle ----------------------------------------------------------

    def ref(self) -> None:
        with self._ref_lock:
            self._refs += 1

    def unref(self) -> None:
        with self._ref_lock:
            self._refs -= 1
            self._maybe_destroy()

    def mark_obsolete(self) -> None:
        with self._ref_lock:
            self._obsolete = True
            self._maybe_destroy()

    def _maybe_destroy(self) -> None:  # caller holds _ref_lock
        if self._obsolete and self._refs == 0 and self._fd >= 0:
            os.close(self._fd)
            self._fd = -1
            if self.cache is not None:
                self.cache.evict_file(self.file_id)
            try:
                os.remove(self.path)
            except FileNotFoundError:
                pass

    def close(self) -> None:
        with self._ref_lock:
            if self._fd >= 0:
                os.close(self._fd)
                self._fd = -1
