"""Unit tests for the building blocks: skip list, Bloom filter, WAL, SSTable."""

import os
import random

import pytest

from strata.bloom import BloomFilter
from strata.merge import merge_newest
from strata.skiplist import SkipList
from strata.sstable import BlockCache, CorruptionError, SSTableReader, write_sstable
from strata.wal import WALWriter, replay


# --- skip list --------------------------------------------------------------

def test_skiplist_sorted_and_overwrites():
    sl = SkipList(seed=42)
    keys = [f"k{i:04d}".encode() for i in range(1000)]
    shuffled = keys[:]
    random.Random(0).shuffle(shuffled)
    for k in shuffled:
        assert sl.put(k, b"v1") is True
    assert sl.put(keys[10], b"v2") is False  # overwrite, not a new key
    assert len(sl) == 1000
    assert [k for k, _ in sl.items()] == keys
    assert sl.get(keys[10]) == (True, b"v2")
    assert sl.get(b"missing") == (False, None)


def test_skiplist_tombstone_and_seek():
    sl = SkipList(seed=1)
    for k in (b"a", b"c", b"e"):
        sl.put(k, k)
    sl.put(b"c", None)
    assert sl.get(b"c") == (True, None)  # found, but deleted
    assert list(sl.items(b"b")) == [(b"c", None), (b"e", b"e")]
    assert list(sl.items(b"z")) == []


# --- Bloom filter -------------------------------------------------------------

def test_bloom_no_false_negatives_and_low_fp_rate():
    bf = BloomFilter.for_capacity(10_000, fp_rate=0.01)
    for i in range(10_000):
        bf.add(b"in-%d" % i)
    assert all(bf.might_contain(b"in-%d" % i) for i in range(10_000))
    fps = sum(bf.might_contain(b"out-%d" % i) for i in range(20_000))
    assert fps / 20_000 < 0.02  # target 1%; allow slack


def test_bloom_roundtrip():
    bf = BloomFilter.for_capacity(100)
    bf.add(b"x")
    bf2 = BloomFilter.from_bytes(bf.to_bytes())
    assert bf2.might_contain(b"x") and bf2.num_hashes == bf.num_hashes


# --- WAL ----------------------------------------------------------------------

def test_wal_roundtrip(tmp_path):
    path = str(tmp_path / "w.log")
    w = WALWriter(path)
    w.append([(b"a", b"1"), (b"b", None)])
    w.append([(b"c", b"3")])
    w.close()
    assert list(replay(path)) == [[(b"a", b"1"), (b"b", None)], [(b"c", b"3")]]


def test_wal_torn_write_drops_only_last_record(tmp_path):
    path = str(tmp_path / "w.log")
    w = WALWriter(path)
    for i in range(10):
        w.append([(b"k%d" % i, b"v" * 100)])
    w.close()
    size = os.path.getsize(path)
    with open(path, "r+b") as f:
        f.truncate(size - 7)  # simulate a crash midway through the final write
    batches = list(replay(path))
    assert len(batches) == 9
    assert batches[-1] == [(b"k8", b"v" * 100)]


def test_wal_corruption_stops_replay(tmp_path):
    path = str(tmp_path / "w.log")
    w = WALWriter(path)
    for i in range(10):
        w.append([(b"k%d" % i, b"value")])
    w.close()
    with open(path, "r+b") as f:
        data = bytearray(f.read())
        data[len(data) // 2] ^= 0xFF  # flip bits in the middle
        f.seek(0)
        f.write(data)
    batches = list(replay(path))
    assert 0 < len(batches) < 10  # records before the damage survive


# --- SSTable ------------------------------------------------------------------

def _entries(n):
    return [(b"key%06d" % i, None if i % 7 == 0 else b"val%d" % i) for i in range(n)]


def test_sstable_get_and_scan(tmp_path):
    path = str(tmp_path / "t.sst")
    entries = _entries(5000)
    write_sstable(path, entries, len(entries), block_size=512)
    t = SSTableReader(path, 1, BlockCache(16))
    assert t.entry_count == 5000
    assert t.first_key == b"key000000" and t.last_key == b"key004999"
    for k, v in entries[::97]:
        found, value, _ = t.get(k)
        assert found and value == v
    assert t.get(b"key999999")[0] is False
    assert t.get(b"key001000x")[0] is False  # between two real keys
    assert list(t.items()) == entries
    assert list(t.items(b"key004990")) == entries[4990:]
    assert list(t.items(b"key0012345")) == entries[1235:]  # seek between keys
    t.close()


def test_sstable_rejects_unsorted_input(tmp_path):
    with pytest.raises(ValueError):
        write_sstable(str(tmp_path / "t.sst"), [(b"b", b"1"), (b"a", b"2")], 2)


def test_sstable_detects_block_corruption(tmp_path):
    path = str(tmp_path / "t.sst")
    write_sstable(path, _entries(100), 100)
    with open(path, "r+b") as f:
        f.seek(10)
        f.write(b"\xff\xff\xff")
    t = SSTableReader(path, 1)
    with pytest.raises(CorruptionError):
        list(t.items())
    t.close()


def test_sstable_deferred_delete(tmp_path):
    path = str(tmp_path / "t.sst")
    write_sstable(path, _entries(10), 10)
    t = SSTableReader(path, 1)
    t.ref()                 # a reader is using it
    t.mark_obsolete()       # compaction no longer needs it
    assert os.path.exists(path)
    t.unref()               # last reader done -> file goes away
    assert not os.path.exists(path)


# --- merge --------------------------------------------------------------------

def test_merge_newest_wins():
    newest = iter([(b"a", b"new"), (b"c", None)])
    older = iter([(b"a", b"old"), (b"b", b"b"), (b"c", b"c")])
    assert list(merge_newest([newest, older])) == [(b"a", b"new"), (b"b", b"b"), (b"c", None)]
