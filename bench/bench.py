"""Benchmark Strata's embedded API.

    python bench/bench.py --n 200000

Measures sequential and random writes, random reads of present and absent
keys (absent keys show off the Bloom filters), and a range scan. Prints a
Markdown table you can paste into the README.
"""

from __future__ import annotations

import argparse
import os
import random
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from strata import DB, Options  # noqa: E402


def timed(label, n, fn, rows):
    t0 = time.perf_counter()
    fn()
    dt = time.perf_counter() - t0
    rows.append((label, n, n / dt, dt / n * 1e6))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100_000)
    ap.add_argument("--value-size", type=int, default=100)
    ap.add_argument("--sync", action="store_true", help="fsync every write")
    args = ap.parse_args()

    n, vs = args.n, args.value_size
    rng = random.Random(0)
    value = os.urandom(vs)
    keys = [b"user:%010d" % i for i in range(n)]
    shuffled = keys[:]
    rng.shuffle(shuffled)
    reads = [rng.choice(keys) for _ in range(n)]
    # Absent keys sort *between* real keys, so the min/max-key check can't
    # reject them -- only the Bloom filter can.
    absent = [k + b"-missing" for k in reads]

    path = tempfile.mkdtemp(prefix="strata-bench-")
    rows: list = []
    try:
        opts = Options(sync_writes=args.sync)
        with DB(path, opts) as db:
            timed("random writes", n, lambda: [db.put(k, value) for k in shuffled], rows)
            db.compact()
            timed("random reads (hit)", n, lambda: [db.get(k) for k in reads], rows)
            timed("random reads (miss)", n, lambda: [db.get(k) for k in absent], rows)
            timed("full range scan", n, lambda: db.scan(), rows)
            info = db.info()
    finally:
        shutil.rmtree(path)

    print(f"\n{n:,} keys, {vs}-byte values, sync_writes={args.sync}, Python {sys.version.split()[0]}\n")
    print("| operation | ops | ops/sec | µs/op |")
    print("|---|---:|---:|---:|")
    for label, count, ops, us in rows:
        print(f"| {label} | {count:,} | {ops:,.0f} | {us:.1f} |")
    print(f"\nflushes={info['flushes']} compactions={info['compactions']} "
          f"bloom_skips={info['bloom_skips']:,} write_stalls={info['write_stalls']} "
          f"cache_hits={info['block_cache_hits']:,} disk={info['disk_bytes'] / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
