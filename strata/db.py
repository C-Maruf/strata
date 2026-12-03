"""The database: ties the memtable, WAL, SSTables and compaction together.

Write path
    put/delete/write_batch
      -> append batch to the WAL (durability)
      -> insert into the active memtable (a skip list in RAM)
      -> when the memtable is full, it becomes the *immutable* memtable, a new
         WAL is started, and the background thread flushes it to an L0 SSTable.
         Writers only stall if the previous flush still isn't done
         (backpressure).

Read path (newest data first; the first hit wins, tombstones included)
    active memtable -> immutable memtable -> L0 files (newest first) -> L1

Levels
    L0: freshly flushed files. Their key ranges overlap each other.
    L1: the result of compaction. Files are sorted and non-overlapping, so a
        key lives in at most one L1 file.
    When L0 reaches `l0_compaction_trigger` files, the background thread merges
    all of L0 + L1 into a new set of L1 files, keeping only the newest version
    of each key and dropping tombstones (L1 is the bottom, so nothing older can
    be hiding underneath).

Crash safety
    The MANIFEST (a small JSON file, replaced atomically) is the source of
    truth for which files are live. On startup we load it, delete any file it
    doesn't mention (leftovers from a crash mid-flush/compaction), and replay
    the WALs it lists into a fresh memtable.
"""

from __future__ import annotations

import itertools
import json
import os
import threading
import time
from dataclasses import dataclass
from typing import Iterator, Optional

from .merge import merge_newest
from .skiplist import SkipList
from .sstable import BlockCache, SSTableReader, write_sstable
from .wal import Batch, WALWriter, replay

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None  # type: ignore[assignment]

_ENTRY_OVERHEAD = 32  # rough per-entry bookkeeping cost in the memtable


@dataclass
class Options:
    memtable_bytes: int = 4 * 1024 * 1024
    l0_compaction_trigger: int = 4
    target_file_bytes: int = 2 * 1024 * 1024
    block_size: int = 4096
    bloom_fp_rate: float = 0.01
    block_cache_blocks: int = 2048
    sync_writes: bool = False  # fsync the WAL on every write


class DBClosedError(Exception):
    pass


def _fsync_dir(path: str) -> None:
    """After a rename, fsync the directory so the new name itself is durable."""
    if os.name != "posix":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class DB:
    def __init__(self, path: str, options: Options | None = None) -> None:
        self.path = path
        self.opts = options or Options()
        os.makedirs(path, exist_ok=True)
        self._acquire_dir_lock()

        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._cache = BlockCache(self.opts.block_cache_blocks)
        self._closed = False
        self._closing = False
        self._bg_error: BaseException | None = None
        self._bg_busy = False
        self.stats = {
            "puts": 0, "deletes": 0, "gets": 0, "bloom_skips": 0,
            "flushes": 0, "compactions": 0, "write_stalls": 0,
            "bytes_flushed": 0, "bytes_compacted": 0,
        }

        manifest = self._load_manifest()
        self._next_file: int = manifest["next_file"]
        self._l0: list[SSTableReader] = [self._open_table(i) for i in manifest["l0"]]  # oldest -> newest
        self._l1: list[SSTableReader] = [self._open_table(i) for i in manifest["l1"]]  # sorted by key
        for t in self._l0 + self._l1:
            t.ref()  # the "live version" holds one reference to every live file
        self._delete_orphans(manifest)

        # Rebuild the memtable from every WAL that wasn't flushed before shutdown.
        self._mem = SkipList()
        self._mem_bytes = 0
        for wal_id in manifest["wals"]:
            for batch in replay(self._wal_path(wal_id)):
                self._apply_to_memtable(batch)
        self._imm: SkipList | None = None
        self._imm_wals: list[int] = []

        # Recovered data stays in its old WAL(s) until the memtable is flushed;
        # new writes go to a fresh WAL.
        # If the old WALs held nothing, they can go.
        kept_wals = list(manifest["wals"]) if len(self._mem) else []
        new_wal = self._alloc_file_id()
        self._mem_wals: list[int] = kept_wals + [new_wal]
        self._wal = WALWriter(self._wal_path(new_wal), sync=self.opts.sync_writes)
        self._write_manifest()
        for wal_id in manifest["wals"]:
            if wal_id not in kept_wals:
                os.remove(self._wal_path(wal_id))

        self._bg = threading.Thread(target=self._background_loop, name="strata-bg", daemon=True)
        self._bg.start()

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #

    def put(self, key: bytes, value: bytes) -> None:
        self.write_batch([(key, value)])

    def delete(self, key: bytes) -> None:
        self.write_batch([(key, None)])

    def write_batch(self, batch: Batch) -> None:
        """Apply several puts/deletes atomically (one WAL record)."""
        for key, value in batch:
            if not isinstance(key, bytes) or not (value is None or isinstance(value, bytes)):
                raise TypeError("keys and values must be bytes")
            if not key:
                raise ValueError("empty keys are not allowed")
        if not batch:
            return
        with self._lock:
            self._check_open()
            self._make_room()
            self._wal.append(batch)
            self._apply_to_memtable(batch)
            for _, value in batch:
                self.stats["deletes" if value is None else "puts"] += 1

    def get(self, key: bytes) -> Optional[bytes]:
        with self._lock:
            self._check_open()
            self.stats["gets"] += 1
            for mem in (self._mem, self._imm):
                if mem is not None:
                    found, value = mem.get(key)
                    if found:
                        return value
            tables = list(reversed(self._l0)) + self._l1
            for t in tables:
                t.ref()
        # Disk reads happen *outside* the lock so they don't block writers.
        try:
            for t in tables:
                found, value, bloom_skip = t.get(key)
                if bloom_skip:
                    self.stats["bloom_skips"] += 1
                if found:
                    return value
            return None
        finally:
            for t in tables:
                t.unref()

    def scan(self, start: bytes | None = None, end: bytes | None = None,
             limit: int | None = None) -> list[tuple[bytes, bytes]]:
        """Live (key, value) pairs with start <= key < end, in key order."""
        with self._lock:
            self._check_open()
            mems = [
                list(self._take_until(m.items(start), end))
                for m in (self._mem, self._imm) if m is not None
            ]
            l0 = list(reversed(self._l0))
            l1 = [t for t in self._l1 if start is None or t.last_key >= start]
            for t in l0 + l1:
                t.ref()
        try:
            sources: list[Iterator] = [iter(m) for m in mems]
            sources += [t.items(start) for t in l0]
            # L1 files don't overlap, so chaining them yields one sorted stream.
            sources.append(itertools.chain.from_iterable(t.items(start) for t in l1))
            out: list[tuple[bytes, bytes]] = []
            for key, value in self._take_until(merge_newest(sources), end):
                if value is None:
                    continue  # tombstone: key is deleted
                out.append((key, value))
                if limit is not None and len(out) >= limit:
                    break
            return out
        finally:
            for t in l0 + l1:
                t.unref()

    def flush(self) -> None:
        """Force the memtable to disk and wait for it (mostly for tests/tools)."""
        with self._lock:
            self._check_open()
            while self._imm is not None:
                self._cv.wait()
            if len(self._mem):
                self._rotate_memtable()
            while self._imm is not None and self._bg_error is None:
                self._cv.wait()
            self._raise_bg_error()

    def compact(self) -> None:
        """Flush, then merge everything into L1 and wait for it."""
        self.flush()
        with self._lock:
            self._force_compaction = True
            self._cv.notify_all()
            while (self._force_compaction or self._bg_busy) and self._bg_error is None:
                self._cv.wait()
            self._raise_bg_error()

    def info(self) -> dict:
        with self._lock:
            return {
                **self.stats,
                "memtable_entries": len(self._mem),
                "memtable_bytes": self._mem_bytes,
                "l0_files": len(self._l0),
                "l1_files": len(self._l1),
                "disk_bytes": sum(t.size for t in self._l0 + self._l1),
                "block_cache_hits": self._cache.hits,
                "block_cache_misses": self._cache.misses,
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closing = True
            self._cv.notify_all()
        self._bg.join()
        with self._lock:
            self._wal.close()  # memtable contents are safe in the WAL
            for t in self._l0 + self._l1:
                t.close()
            self._closed = True
        self._release_dir_lock()

    def __enter__(self) -> "DB":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ------------------------------------------------------------------ #
    # Write path internals (all called with self._lock held)
    # ------------------------------------------------------------------ #

    _force_compaction = False

    def _apply_to_memtable(self, batch: Batch) -> None:
        for key, value in batch:
            self._mem.put(key, value)
            self._mem_bytes += len(key) + (len(value) if value else 0) + _ENTRY_OVERHEAD

    def _make_room(self) -> None:
        while self._mem_bytes >= self.opts.memtable_bytes:
            if self._imm is not None:
                # Previous memtable is still being flushed: apply backpressure.
                self.stats["write_stalls"] += 1
                self._cv.wait()
                self._check_open()
                continue
            self._rotate_memtable()

    def _rotate_memtable(self) -> None:
        self._imm, self._imm_wals = self._mem, self._mem_wals
        self._mem, self._mem_bytes = SkipList(), 0
        self._wal.close()
        new_wal = self._alloc_file_id()
        self._wal = WALWriter(self._wal_path(new_wal), sync=self.opts.sync_writes)
        self._mem_wals = [new_wal]
        self._write_manifest()  # must list the new WAL before anything is written to it
        self._cv.notify_all()   # wake the background thread

    def _check_open(self) -> None:
        if self._closed or self._closing:
            raise DBClosedError("database is closed")
        self._raise_bg_error()

    def _raise_bg_error(self) -> None:
        if self._bg_error is not None:
            raise RuntimeError("background flush/compaction failed") from self._bg_error

    # ------------------------------------------------------------------ #
    # Background thread: flushes and compactions
    # ------------------------------------------------------------------ #

    def _background_loop(self) -> None:
        while True:
            with self._lock:
                while not (self._closing or self._imm is not None or self._needs_compaction()):
                    self._cv.wait()
                if self._imm is None and (self._closing or not self._needs_compaction()):
                    if self._closing:
                        return
                    continue
                self._bg_busy = True
                imm = self._imm
            try:
                if imm is not None:
                    self._flush_immutable(imm)
                elif not self._closing:
                    self._compact()
            except BaseException as e:  # surface to writers instead of dying silently
                with self._lock:
                    self._bg_error = e
                    self._cv.notify_all()
                return
            finally:
                with self._lock:
                    self._bg_busy = False
                    self._cv.notify_all()

    def _needs_compaction(self) -> bool:
        return self._force_compaction or len(self._l0) >= self.opts.l0_compaction_trigger

    def _flush_immutable(self, imm: SkipList) -> None:
        with self._lock:
            file_id = self._alloc_file_id()
        path = self._sst_path(file_id)
        # No lock while writing: the immutable memtable never changes.
        write_sstable(path, imm.items(), len(imm), self.opts.block_size, self.opts.bloom_fp_rate)
        table = self._open_table(file_id)
        table.ref()
        with self._lock:
            self._l0.append(table)
            old_wals = self._imm_wals
            self._imm, self._imm_wals = None, []
            self._write_manifest()  # commit point: the data now lives in the SSTable
            self.stats["flushes"] += 1
            self.stats["bytes_flushed"] += table.size
            self._cv.notify_all()
        for wal_id in old_wals:
            os.remove(self._wal_path(wal_id))

    def _compact(self) -> None:
        with self._lock:
            inputs_l0 = list(self._l0)
            inputs_l1 = list(self._l1)
            self._force_compaction = False
        if not inputs_l0 and len(inputs_l1) <= 1:
            return

        sources = [t.items() for t in reversed(inputs_l0)]
        sources.append(itertools.chain.from_iterable(t.items() for t in inputs_l1))

        outputs: list[SSTableReader] = []
        buf: list[tuple[bytes, bytes]] = []
        buf_bytes = 0

        def emit() -> None:
            nonlocal buf, buf_bytes
            if not buf:
                return
            with self._lock:
                file_id = self._alloc_file_id()
            write_sstable(self._sst_path(file_id), iter(buf), len(buf),
                          self.opts.block_size, self.opts.bloom_fp_rate)
            outputs.append(self._open_table(file_id))
            buf, buf_bytes = [], 0

        for key, value in merge_newest(sources):
            if value is None:
                continue  # L1 is the bottom level: tombstones can be dropped
            buf.append((key, value))
            buf_bytes += len(key) + len(value)
            if buf_bytes >= self.opts.target_file_bytes:
                emit()
        emit()

        for t in outputs:
            t.ref()
        with self._lock:
            self._l0 = [t for t in self._l0 if t not in inputs_l0]
            self._l1 = outputs
            self._write_manifest()  # commit point: new files replace old ones
            self.stats["compactions"] += 1
            self.stats["bytes_compacted"] += sum(t.size for t in outputs)
        for t in inputs_l0 + inputs_l1:
            t.mark_obsolete()  # deleted once in-flight reads release them
            t.unref()

    # ------------------------------------------------------------------ #
    # Files, manifest and recovery
    # ------------------------------------------------------------------ #

    def _wal_path(self, file_id: int) -> str:
        return os.path.join(self.path, f"wal-{file_id:08d}.log")

    def _sst_path(self, file_id: int) -> str:
        return os.path.join(self.path, f"sst-{file_id:08d}.sst")

    def _alloc_file_id(self) -> int:
        file_id = self._next_file
        self._next_file += 1
        return file_id

    def _open_table(self, file_id: int) -> SSTableReader:
        return SSTableReader(self._sst_path(file_id), file_id, self._cache)

    def _load_manifest(self) -> dict:
        path = os.path.join(self.path, "MANIFEST")
        if not os.path.exists(path):
            return {"next_file": 1, "wals": [], "l0": [], "l1": []}
        with open(path) as f:
            return json.load(f)

    def _write_manifest(self) -> None:
        manifest = {
            "next_file": self._next_file,
            "wals": self._imm_wals + self._mem_wals,
            "l0": [t.file_id for t in self._l0],
            "l1": [t.file_id for t in self._l1],
            "updated": time.time(),
        }
        path = os.path.join(self.path, "MANIFEST")
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(manifest, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)  # atomic: readers see the old or new manifest, never half
        _fsync_dir(self.path)

    def _delete_orphans(self, manifest: dict) -> None:
        live = {os.path.basename(self._sst_path(i)) for i in manifest["l0"] + manifest["l1"]}
        live |= {os.path.basename(self._wal_path(i)) for i in manifest["wals"]}
        for name in os.listdir(self.path):
            if name.endswith(".tmp") or (
                (name.startswith("sst-") or name.startswith("wal-")) and name not in live
            ):
                os.remove(os.path.join(self.path, name))

    def _acquire_dir_lock(self) -> None:
        self._lock_file = open(os.path.join(self.path, "LOCK"), "w")
        if fcntl is not None:
            try:
                fcntl.flock(self._lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                self._lock_file.close()
                raise RuntimeError(f"{self.path} is already open in another process")

    def _release_dir_lock(self) -> None:
        if fcntl is not None:
            fcntl.flock(self._lock_file, fcntl.LOCK_UN)
        self._lock_file.close()

    @staticmethod
    def _take_until(it: Iterator, end: bytes | None) -> Iterator:
        for key, value in it:
            if end is not None and key >= end:
                return
            yield key, value
