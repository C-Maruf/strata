"""End-to-end tests of the Redis-protocol server over a real TCP socket."""

import asyncio
import shutil
import subprocess

import pytest

from strata import DB
from strata.server import Server


class Client:
    """A tiny RESP client, so the tests don't depend on a redis library."""

    def __init__(self, reader, writer):
        self.r, self.w = reader, writer

    async def call(self, *args: bytes | str):
        parts = [b"*%d\r\n" % len(args)]
        for a in args:
            a = a.encode() if isinstance(a, str) else a
            parts.append(b"$%d\r\n%s\r\n" % (len(a), a))
        self.w.write(b"".join(parts))
        await self.w.drain()
        return await self._read()

    async def _read(self):
        line = (await self.r.readline())[:-2]
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise RuntimeError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            return None if n < 0 else (await self.r.readexactly(n + 2))[:-2]
        if kind == b"*":
            return [await self._read() for _ in range(int(rest))]
        raise AssertionError(f"bad reply {line!r}")


async def _with_server(tmp_path, fn):
    db = DB(str(tmp_path))
    srv = await asyncio.start_server(Server(db).handle, "127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    try:
        async with srv:
            await fn(port)
    finally:
        db.close()


def test_commands(tmp_path):
    async def body(port):
        c = Client(*await asyncio.open_connection("127.0.0.1", port))
        assert await c.call("PING") == "PONG"
        assert await c.call("SET", "user:1", "ada") == "OK"
        assert await c.call("GET", "user:1") == b"ada"
        assert await c.call("GET", "nope") is None
        assert await c.call("MSET", "user:2", "bob", "user:3", "cy", "z", "1") == "OK"
        assert await c.call("MGET", "user:1", "missing") == [b"ada", None]
        assert await c.call("EXISTS", "user:1", "user:2", "missing") == 2
        assert await c.call("KEYS", "user:*") == [b"user:1", b"user:2", b"user:3"]
        assert await c.call("RANGE", "user:2", "+") == [b"user:2", b"bob", b"user:3", b"cy", b"z", b"1"]
        assert await c.call("RANGE", "-", "+", "LIMIT", "1") == [b"user:1", b"ada"]
        assert await c.call("DEL", "user:1", "missing") == 1
        assert await c.call("DBSIZE") == 3
        assert await c.call("COMPACT") == "OK"
        assert b"l1_files:1" in await c.call("INFO")
        with pytest.raises(RuntimeError, match="unknown command"):
            await c.call("FLY")
        # Binary-safe values.
        blob = bytes(range(256)) * 10
        await c.call("SET", "bin", blob)
        assert await c.call("GET", "bin") == blob
    asyncio.run(_with_server(tmp_path, body))


def test_pipelining_and_many_clients(tmp_path):
    async def body(port):
        async def client(cid):
            r, w = await asyncio.open_connection("127.0.0.1", port)
            # Send 100 commands without waiting, then read 100 replies.
            w.write(b"".join(b"*3\r\n$3\r\nSET\r\n$5\r\nc%d-%02d\r\n$1\r\nx\r\n" % (cid, i)
                             for i in range(100)))
            await w.drain()
            for _ in range(100):
                assert await r.readline() == b"+OK\r\n"
            w.close()
        await asyncio.gather(*(client(i) for i in range(10)))
        c = Client(*await asyncio.open_connection("127.0.0.1", port))
        assert await c.call("DBSIZE") == 1000
    asyncio.run(_with_server(tmp_path, body))


@pytest.mark.skipif(shutil.which("redis-cli") is None, reason="redis-cli not installed")
def test_works_with_real_redis_cli(tmp_path):
    async def body(port):
        async def cli(*args):
            p = await asyncio.create_subprocess_exec(
                "redis-cli", "-p", str(port), *args, stdout=subprocess.PIPE)
            out, _ = await p.communicate()
            return out.decode().strip()
        assert await cli("SET", "greeting", "hello world") == "OK"
        assert await cli("GET", "greeting") == "hello world"
    asyncio.run(_with_server(tmp_path, body))
