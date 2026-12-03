"""Crash test: kill -9 a writer process at random moments, then check that
every write it *acknowledged* is still there after recovery.

The child process uses sync_writes=True (fsync per write) and prints each key
only after put() returns. Anything printed was promised durable, so it must
survive -- even if the kill lands mid-flush or mid-compaction.
"""

import os
import signal
import subprocess
import sys
import textwrap
import time

import pytest

from strata import DB, Options

CHILD = textwrap.dedent("""
    import sys
    from strata import DB, Options
    opts = Options(memtable_bytes=4000, l0_compaction_trigger=3,
                   target_file_bytes=6000, sync_writes=True)
    db = DB(sys.argv[1], opts)
    i = int(sys.argv[2])
    while True:
        # Lowercase = "about to try", uppercase = "acknowledged".
        print("p", i, flush=True)
        db.put(b"key%07d" % i, b"value-%d" % i)
        print("P", i, flush=True)
        if i % 5 == 0:
            print("d", i - 3, flush=True)
            db.delete(b"key%07d" % (i - 3))
            print("D", i - 3, flush=True)
        i += 1
""")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.mark.skipif(os.name != "posix", reason="uses SIGKILL")
def test_acknowledged_writes_survive_kill_9(tmp_path):
    data_dir = str(tmp_path / "db")
    env = {**os.environ, "PYTHONPATH": ROOT}
    expected: dict[bytes, bytes | None] = {}
    start = 10  # keys 0..9 untouched so delete(i-3) never goes negative

    for round_ in range(5):
        proc = subprocess.Popen(
            [sys.executable, "-c", CHILD, data_dir, str(start)],
            stdout=subprocess.PIPE, text=True, env=env,
        )
        time.sleep(0.4 + 0.15 * round_)
        proc.send_signal(signal.SIGKILL)  # no cleanup, no close(), no flush
        out, _ = proc.communicate()
        highest = start
        in_flight = None  # the one op that was started but never acknowledged
        for line in out.splitlines():
            parts = line.split()
            if len(parts) != 2:
                continue  # a line cut off mid-print by the kill
            op, n = parts[0], int(parts[1])
            key = b"key%07d" % n
            new = b"value-%d" % n if op.lower() == "p" else None
            if op.islower():
                in_flight = (key, expected.get(key), new)
            else:
                expected[key] = new
                in_flight = None
            highest = max(highest, n)
        start = highest + 1000  # next round writes fresh keys

        with DB(data_dir) as db:
            for key, value in expected.items():
                if in_flight and key == in_flight[0]:
                    continue
                assert db.get(key) == value, f"round {round_}: lost {key!r}"
            if in_flight:
                # An unacknowledged write may or may not have landed -- both are
                # correct -- but it must be one or the other, never garbage.
                key, old, new = in_flight
                actual = db.get(key)
                assert actual in (old, new)
                expected[key] = actual

    assert len(expected) > 100  # sanity: the child actually did work
