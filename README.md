# Strata

**A log-structured merge-tree (LSM) key-value database, built from scratch in Python, with a Redis-compatible network server.**

Strata uses the same storage architecture as LevelDB, RocksDB and Cassandra: writes go to an append-only log and an in-memory sorted table, get flushed to immutable sorted files on disk, and are merged in the background. It survives `kill -9` without losing an acknowledged write, and it speaks the Redis wire protocol, so `redis-cli` and `redis-benchmark` work against it unchanged.

No dependencies: only the Python standard library.

```
$ python -m strata --dir ./data          # start the server on :6380
$ redis-cli -p 6380 SET user:1 ada
OK
$ redis-cli -p 6380 GET user:1
"ada"
```

## Try it in your browser

**Live demo:** _add your Render link here_ (free hosting: the first load can take up to a minute while the server wakes up)

The demo is a web terminal that runs real commands against Strata, next to a live view of the LSM tree: watch the memtable fill up, flush to L0 files, and get compacted into L1. It is a thin HTTP layer (`strata/web.py`) over the same command handler the Redis server uses, because browsers can't open raw TCP connections. The demo uses a 64 KiB memtable so flushes and compactions happen after a few thousand writes.

Run it locally:

```
$ python -m strata.web --dir ./demo-data    # then open http://localhost:8000
```

Deploy it: the included `Dockerfile` runs the demo and reads the port from `$PORT`, so it works as-is on Render, Railway or Fly.io.

## Features

- **Write-ahead log** with CRC32 checksums. Recovery detects torn writes and corruption, and optional `fsync` on every write gives durability across power loss.
- **Skip-list memtable**, implemented by hand. Writes are O(log n) and the data is always sorted.
- **SSTable file format** that I designed myself: 4 KiB data blocks, a sparse index, a per-file Bloom filter, per-block checksums and atomic writes (temp file, fsync, rename).
- **Bloom filters** (double hashing, sized from a target false-positive rate). They make lookups of missing keys **2.8× faster**.
- **Leveled compaction** in a background thread. A k-way heap merge keeps the newest version of each key and removes deleted keys.
- **Crash-safe MANIFEST**, replaced atomically. On startup it decides which files are live, so files left half-written by a crash are cleaned up.
- **Concurrency**: reads never hold the lock during disk I/O; writers get backpressure when flushing falls behind; reference counting means compaction never deletes a file that a reader is still using.
- **Atomic batches** (`write_batch`, `MSET`). A batch is one WAL record, so after a crash it is either fully applied or not applied at all.
- **LRU block cache** for decoded data blocks, plus range scans with start/end bounds and a limit.
- **asyncio RESP2 server** with pipelining support. Blocking database calls run on worker threads.

## Architecture

```mermaid
flowchart LR
    C[Client / redis-cli] -->|RESP over TCP| S[asyncio server]
    S --> DB
    subgraph DB[Strata DB]
        direction TB
        W[(WAL)] 
        M[Active memtable<br/>skip list]
        I[Immutable memtable]
        subgraph Disk
            L0[L0 SSTables<br/>overlapping]
            L1[L1 SSTables<br/>sorted, non-overlapping]
        end
        MF[(MANIFEST)]
    end
    DB -- "1. append" --> W
    DB -- "2. insert" --> M
    M -- "full: rotate" --> I
    I -- "background flush" --> L0
    L0 -- "background compaction<br/>(k-way merge)" --> L1
    MF -. "which files are live" .- Disk
```

**Write path.** First `put(k, v)` appends to the WAL, then it inserts into the memtable. When the memtable reaches its size limit (4 MiB by default), it becomes the immutable memtable, a new WAL is started, and the background thread writes it out as an L0 SSTable. Writers only wait if the previous flush hasn't finished yet.

**Read path.** `get(k)` checks the active memtable, then the immutable memtable, then L0 files from newest to oldest, then L1, and stops at the first match. A deletion is stored as a *tombstone* that hides older values. Before reading a file, Strata checks the key against the file's min/max key range and its Bloom filter, so most files are skipped with no disk read.

**Compaction.** When L0 has 4 files, they are merged with all of L1 into a new set of L1 files that don't overlap. Only the newest version of each key is kept. Tombstones are removed here because L1 is the bottom level, so no older copy of the key can exist below it.

**Recovery.** On startup, Strata loads the MANIFEST and deletes any `.sst`, `.log` or `.tmp` file it doesn't list (leftovers from a crash). It then replays the listed WALs into a fresh memtable. Every state change commits by atomically replacing the MANIFEST, so a crash at any point leaves either the old state or the new one.

## Project layout

| File | What it does |
|---|---|
| `strata/skiplist.py` | Probabilistic skip list (the memtable) |
| `strata/bloom.py` | Bloom filter with double hashing |
| `strata/wal.py` | Write-ahead log: record format, checksums, replay |
| `strata/sstable.py` | SSTable writer/reader, block cache, reference-counted deletion |
| `strata/merge.py` | K-way merge in which the newest version wins |
| `strata/db.py` | The engine: write/read paths, flush, compaction, MANIFEST, recovery |
| `strata/server.py` | asyncio Redis-protocol server |
| `strata/web.py`, `strata/demo.html` | Browser demo: web terminal and live LSM-tree view |
| `tests/` | 34 tests, including a kill -9 crash test |
| `bench/bench.py` | Benchmarks |

## Testing

```
pip install pytest
python -m pytest -q
```

- **Randomized model test**: thousands of random puts, deletes, reads, scans and restarts, checked against a plain Python `dict`, with small memtables so flushes and compactions happen constantly.
- **Crash test**: a child process writes with `fsync` on, and the test kills it with `SIGKILL` at random moments, five times in a row. After recovery, every write the child *acknowledged* must still be there. An operation that was in progress but never acknowledged may land or not, but nothing else is allowed.
- **Corruption tests**: truncated WAL (torn write), bit-flipped WAL, damaged SSTable block.
- **Concurrency test**: 4 writer threads and 2 reader threads run at the same time as background flushes and compactions.
- **Server tests**: every command, pipelining with 10 clients, binary-safe values, and the real `redis-cli`.

## Benchmarks

Measured with `python bench/bench.py --n 200000` (embedded API, 100-byte values, Python 3.13, one thread, no fsync):

| operation | ops/sec | µs/op |
|---|---:|---:|
| random writes | 52,558 | 19.0 |
| random reads (key exists) | 43,561 | 23.0 |
| random reads (key missing) | 137,634 | 7.3 |
| full range scan | 882,915 | 1.1 |

With the Bloom filter effectively turned off, reads of missing keys drop to **48,587 ops/s**, so the filter makes them about 2.8× faster. Over the network, `redis-benchmark -c 20` measures about 8k SET/s and 11k GET/s; most of that time goes to moving each request onto a worker thread.

## Supported commands

`PING` `ECHO` `GET` `SET` `MSET` (atomic) `MGET` `DEL` `EXISTS` `KEYS pattern` `DBSIZE` `INFO` `QUIT`, plus two of my own:
`RANGE start end [LIMIT n]` (`-` and `+` mean unbounded) and `COMPACT`.

## Design decisions and trade-offs

- **Why an LSM tree instead of a B-tree?** It turns random writes into sequential appends, which disks handle well. The cost is *read amplification* (a read may check several files), which Bloom filters and the leveled layout reduce, and *write amplification* (compaction rewrites data).
- **Two levels, not seven.** L0 → L1 is enough to show the important ideas (overlapping and non-overlapping levels, removing tombstones at the bottom level) and keeps compaction easy to follow. Real engines add more levels so each compaction rewrites less data.
- **Durability is configurable.** `sync_writes=False` (the default) survives a process crash. `--sync` survives a machine crash, at the cost of about 1 ms per write for fsync. This mirrors Redis' `appendfsync`.
- **Single writer lock.** All writes are serialized, which keeps the WAL order equal to the memtable order. Disk reads happen outside the lock.
- **Scans return lists.** That keeps the reference-count lifetime simple. A lazy iterator would need to hold its references until the caller stops using it.

## Limitations / future work

- No MVCC snapshots or sequence numbers, so a scan running during writes isn't a point-in-time view.
- No compression of data blocks.
- Compaction always merges all of L0 into all of L1. Picking key-range-overlapping subsets would reduce write amplification.
- The single Python process is bound by the GIL. A real engine would be written in a systems language.
- `KEYS` and `DBSIZE` scan the whole database (as `KEYS` does in Redis).

## License

MIT
