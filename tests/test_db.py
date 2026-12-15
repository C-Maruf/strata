"""Tests for the full database, including a randomized test against a dict."""

import os
import random
import threading

import pytest

from strata import DB, DBClosedError, Options

SMALL = Options(memtable_bytes=8_000, l0_compaction_trigger=3,
                target_file_bytes=10_000, block_size=256)


def test_basic_put_get_delete(tmp_path):
    with DB(str(tmp_path)) as db:
        db.put(b"a", b"1")
        assert db.get(b"a") == b"1"
        db.put(b"a", b"2")
        assert db.get(b"a") == b"2"
        db.delete(b"a")
        assert db.get(b"a") is None
        assert db.get(b"never") is None


def test_rejects_bad_input(tmp_path):
    with DB(str(tmp_path)) as db:
        with pytest.raises(TypeError):
            db.put("str-key", b"v")
        with pytest.raises(ValueError):
            db.put(b"", b"v")


def test_survives_reopen_without_flush(tmp_path):
    with DB(str(tmp_path)) as db:
        for i in range(100):
            db.put(b"k%d" % i, b"v%d" % i)
    with DB(str(tmp_path)) as db:  # recovered purely from the WAL
        assert db.get(b"k42") == b"v42"
        assert len(db.scan()) == 100


def test_delete_shadows_older_sstable_value(tmp_path):
    with DB(str(tmp_path), SMALL) as db:
        db.put(b"k", b"old")
        db.flush()                 # "old" now lives in an SSTable
        db.delete(b"k")            # tombstone only in the memtable
        assert db.get(b"k") is None
        db.flush()                 # tombstone in a newer SSTable
        assert db.get(b"k") is None
        assert db.scan() == []


def test_compaction_drops_tombstones_and_old_versions(tmp_path):
    with DB(str(tmp_path), SMALL) as db:
        for round_ in range(5):
            for i in range(200):
                db.put(b"k%03d" % i, b"round%d" % round_)
            db.flush()
        for i in range(0, 200, 2):
            db.delete(b"k%03d" % i)
        db.compact()
        info = db.info()
        assert info["l0_files"] == 0
        assert info["compactions"] >= 1
        rows = db.scan()
        assert len(rows) == 100
        assert all(v == b"round4" for _, v in rows)
    # Old files were deleted from disk.
    ssts = [n for n in os.listdir(tmp_path) if n.endswith(".sst")]
    assert len(ssts) == info["l1_files"]


def test_scan_bounds_and_limit(tmp_path):
    with DB(str(tmp_path), SMALL) as db:
        for i in range(500):
            db.put(b"k%03d" % i, b"v")
        db.flush()
        db.put(b"k250", b"newer")
        rows = db.scan(b"k248", b"k253")
        assert [k for k, _ in rows] == [b"k248", b"k249", b"k250", b"k251", b"k252"]
        assert dict(rows)[b"k250"] == b"newer"
        assert len(db.scan(limit=7)) == 7
        assert db.scan(b"zzz") == []


def test_write_batch_is_atomic_across_crash(tmp_path):
    with DB(str(tmp_path)) as db:
        db.write_batch([(b"x", b"1"), (b"y", b"2"), (b"z", None)])
    with DB(str(tmp_path)) as db:
        assert (db.get(b"x"), db.get(b"y")) == (b"1", b"2")


def test_orphan_files_are_cleaned_up(tmp_path):
    with DB(str(tmp_path)) as db:
        db.put(b"a", b"1")
    # Pretend a crash left a half-written table and a stray temp file behind.
    (tmp_path / "sst-99999999.sst").write_bytes(b"garbage")
    (tmp_path / "sst-00000005.sst.tmp").write_bytes(b"garbage")
    with DB(str(tmp_path)) as db:
        assert db.get(b"a") == b"1"
    assert not (tmp_path / "sst-99999999.sst").exists()
    assert not (tmp_path / "sst-00000005.sst.tmp").exists()


def test_directory_lock_prevents_double_open(tmp_path):
    with DB(str(tmp_path)):
        with pytest.raises(RuntimeError):
            DB(str(tmp_path))


def test_closed_db_raises(tmp_path):
    db = DB(str(tmp_path))
    db.close()
    with pytest.raises(DBClosedError):
        db.get(b"a")


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_randomized_against_dict_model(tmp_path, seed):
    """Random puts/deletes/reopens; the DB must always agree with a plain dict."""
    rng = random.Random(seed)
    model: dict[bytes, bytes] = {}
    db = DB(str(tmp_path), SMALL)
    total_flushes = 0  # stats are per-session, so add them up across reopens
    try:
        for step in range(6000):
            key = b"key%04d" % rng.randrange(800)
            r = rng.random()
            if r < 0.6:
                value = os.urandom(rng.randrange(1, 40))
                db.put(key, value)
                model[key] = value
            elif r < 0.8:
                db.delete(key)
                model.pop(key, None)
            elif r < 0.995:
                assert db.get(key) == model.get(key)
            else:
                total_flushes += db.info()["flushes"]
                db.close()
                db = DB(str(tmp_path), SMALL)
            if step % 1500 == 0:
                lo = b"key%04d" % rng.randrange(800)
                expected = sorted((k, v) for k, v in model.items() if k >= lo)
                assert db.scan(lo) == expected
        assert db.scan() == sorted(model.items())
        assert total_flushes + db.info()["flushes"] > 0
    finally:
        db.close()


def test_concurrent_readers_and_writers(tmp_path):
    db = DB(str(tmp_path), SMALL)
    errors = []

    def writer(tid):
        try:
            for i in range(1500):
                db.put(b"t%d-%05d" % (tid, i), b"%d" % i)
        except Exception as e:
            errors.append(e)

    def reader():
        try:
            for _ in range(200):
                db.scan(limit=50)
                db.get(b"t0-00010")
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=writer, args=(t,)) for t in range(4)]
    threads += [threading.Thread(target=reader) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    db.compact()
    assert len(db.scan()) == 6000
    assert db.get(b"t3-01499") == b"1499"
    db.close()
