"""Bloom filter: a compact, probabilistic "is this key possibly in the set?" test.

Every SSTable carries one. Before reading a data block from disk for a GET, we
ask the filter. "No" is always correct, so we skip the disk read entirely;
"maybe" is wrong at most ~fp_rate of the time. That turns most lookups for
missing keys into zero I/O.

Sizing (standard formulas for n items and false-positive rate p):
    bits   m = -n * ln(p) / (ln 2)^2
    hashes k = (m / n) * ln 2

We use *double hashing* (Kirsch & Mitzenmacher): derive k indexes as
h1 + i*h2 from a single 128-bit digest instead of computing k hashes.
"""

from __future__ import annotations

import hashlib
import math
import struct

_HEADER = struct.Struct("<IB")  # num_bits (u32), num_hashes (u8)


class BloomFilter:
    def __init__(self, num_bits: int, num_hashes: int, bits: bytearray | None = None) -> None:
        self.num_bits = max(8, num_bits)
        self.num_hashes = max(1, num_hashes)
        self.bits = bits if bits is not None else bytearray((self.num_bits + 7) // 8)

    @classmethod
    def for_capacity(cls, n: int, fp_rate: float = 0.01) -> "BloomFilter":
        n = max(1, n)
        m = math.ceil(-n * math.log(fp_rate) / (math.log(2) ** 2))
        k = max(1, round((m / n) * math.log(2)))
        return cls(m, k)

    def _indexes(self, key: bytes):
        digest = hashlib.blake2b(key, digest_size=16).digest()
        h1, h2 = struct.unpack("<QQ", digest)
        h2 |= 1  # odd step => visits distinct positions
        for i in range(self.num_hashes):
            yield (h1 + i * h2) % self.num_bits

    def add(self, key: bytes) -> None:
        for idx in self._indexes(key):
            self.bits[idx >> 3] |= 1 << (idx & 7)

    def might_contain(self, key: bytes) -> bool:
        return all(self.bits[idx >> 3] & (1 << (idx & 7)) for idx in self._indexes(key))

    # --- (de)serialization, so the filter can live inside an SSTable file ---

    def to_bytes(self) -> bytes:
        return _HEADER.pack(self.num_bits, self.num_hashes) + bytes(self.bits)

    @classmethod
    def from_bytes(cls, data: bytes) -> "BloomFilter":
        num_bits, num_hashes = _HEADER.unpack_from(data, 0)
        return cls(num_bits, num_hashes, bytearray(data[_HEADER.size:]))
