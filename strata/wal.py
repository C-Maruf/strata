"""Write-ahead log (WAL): how acknowledged writes survive a crash.

Every write batch is appended here *before* it touches the memtable. If the
process dies, the memtable (RAM) is lost but the log isn't: on startup we
replay it to rebuild the memtable.

On-disk record format (little-endian):

    +-----------+------------+---------------------------+
    | crc32 u32 | length u32 | payload (length bytes)    |
    +-----------+------------+---------------------------+

    payload = count u32, then `count` ops of:
              op u8 (1=put, 0=delete) | klen u32 | vlen u32 | key | value

A crash can leave a half-written record at the end of the file (a "torn
write"). The CRC lets replay detect that: we stop at the first record whose
length runs past EOF or whose checksum doesn't match, and keep everything
before it. Because a whole batch is one record, a batch is applied entirely or
not at all -- that's what makes `write_batch` atomic.
"""

from __future__ import annotations

import os
import struct
import zlib
from typing import Iterator, Optional

_REC_HEADER = struct.Struct("<II")
_COUNT = struct.Struct("<I")
_OP = struct.Struct("<BII")

OP_DELETE = 0
OP_PUT = 1

# A batch is a list of (key, value) pairs; value None means delete.
Batch = list[tuple[bytes, Optional[bytes]]]


def encode_batch(batch: Batch) -> bytes:
    parts = [_COUNT.pack(len(batch))]
    for key, value in batch:
        if value is None:
            parts.append(_OP.pack(OP_DELETE, len(key), 0))
            parts.append(key)
        else:
            parts.append(_OP.pack(OP_PUT, len(key), len(value)))
            parts.append(key)
            parts.append(value)
    return b"".join(parts)


def decode_batch(payload: bytes) -> Batch:
    (count,) = _COUNT.unpack_from(payload, 0)
    pos = _COUNT.size
    batch: Batch = []
    for _ in range(count):
        op, klen, vlen = _OP.unpack_from(payload, pos)
        pos += _OP.size
        key = payload[pos:pos + klen]
        pos += klen
        if op == OP_PUT:
            batch.append((key, payload[pos:pos + vlen]))
            pos += vlen
        else:
            batch.append((key, None))
    return batch


class WALWriter:
    def __init__(self, path: str, sync: bool = False) -> None:
        self.path = path
        self.sync = sync
        self._f = open(path, "ab")

    def append(self, batch: Batch) -> None:
        payload = encode_batch(batch)
        header = _REC_HEADER.pack(zlib.crc32(payload), len(payload))
        self._f.write(header + payload)
        # flush() hands the bytes to the OS: survives a *process* crash.
        self._f.flush()
        # fsync() forces them to the disk: survives a *machine* crash too,
        # at a large latency cost. Configurable, like Redis' appendfsync.
        if self.sync:
            os.fsync(self._f.fileno())

    def close(self) -> None:
        if not self._f.closed:
            self._f.flush()
            os.fsync(self._f.fileno())
            self._f.close()


def replay(path: str) -> Iterator[Batch]:
    """Yield every intact batch in the log, stopping at the first torn/corrupt record."""
    with open(path, "rb") as f:
        data = f.read()
    pos = 0
    while pos + _REC_HEADER.size <= len(data):
        crc, length = _REC_HEADER.unpack_from(data, pos)
        start = pos + _REC_HEADER.size
        end = start + length
        if end > len(data):
            break  # torn write: header made it, payload didn't
        payload = data[start:end]
        if zlib.crc32(payload) != crc:
            break  # corruption: trust nothing after this point
        yield decode_batch(payload)
        pos = end
