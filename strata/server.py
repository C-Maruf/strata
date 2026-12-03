"""A network server that speaks the Redis protocol (RESP2).

Because the wire protocol matches Redis, existing tools work unchanged:

    $ python -m strata.server --dir ./data
    $ redis-cli -p 6380 SET hello world
    $ redis-cli -p 6380 GET hello

Concurrency model: one asyncio event loop handles every connection. Database
calls can block (disk reads, fsync), so each one runs on a worker thread via
asyncio.to_thread; the event loop keeps serving other clients meanwhile. The DB
itself is thread-safe.

RESP in one paragraph: a request is an array of bulk strings, e.g.
"*2\\r\\n$3\\r\\nGET\\r\\n$5\\r\\nhello\\r\\n". Replies are typed by their first
byte: + simple string, - error, : integer, $ bulk string ($-1 = nil),
* array.
"""

from __future__ import annotations

import argparse
import asyncio
import fnmatch
import logging
import signal

from .db import DB, Options

log = logging.getLogger("strata.server")

MAX_BULK = 512 * 1024 * 1024
MAX_ARGS = 1024 * 1024


class ProtocolError(Exception):
    pass


# --------------------------------------------------------------------------- #
# RESP encoding / decoding
# --------------------------------------------------------------------------- #

def simple(s: str) -> bytes:
    return b"+" + s.encode() + b"\r\n"


def error(s: str) -> bytes:
    return b"-" + s.encode() + b"\r\n"


def integer(n: int) -> bytes:
    return b":" + str(n).encode() + b"\r\n"


def bulk(b: bytes | None) -> bytes:
    if b is None:
        return b"$-1\r\n"
    return b"$" + str(len(b)).encode() + b"\r\n" + b + b"\r\n"


def array(items: list[bytes | None]) -> bytes:
    return b"*" + str(len(items)).encode() + b"\r\n" + b"".join(bulk(i) for i in items)


async def read_command(reader: asyncio.StreamReader) -> list[bytes] | None:
    """Parse one request. Returns None on clean EOF."""
    line = await reader.readline()
    if not line:
        return None
    if not line.endswith(b"\r\n"):
        raise ProtocolError("expected CRLF")
    line = line[:-2]
    if not line.startswith(b"*"):
        return line.split()  # "inline" command, e.g. typed via telnet/nc
    try:
        n = int(line[1:])
    except ValueError:
        raise ProtocolError("invalid multibulk length")
    if not 0 <= n <= MAX_ARGS:
        raise ProtocolError("invalid multibulk length")
    args: list[bytes] = []
    for _ in range(n):
        header = await reader.readline()
        if not header.startswith(b"$"):
            raise ProtocolError("expected '$'")
        try:
            size = int(header[1:-2])
        except ValueError:
            raise ProtocolError("invalid bulk length")
        if not 0 <= size <= MAX_BULK:
            raise ProtocolError("invalid bulk length")
        data = await reader.readexactly(size + 2)
        args.append(data[:-2])
    return args


# --------------------------------------------------------------------------- #
# Command handlers
# --------------------------------------------------------------------------- #

def _bound(arg: bytes, open_marker: bytes) -> bytes | None:
    return None if arg == open_marker else arg


class Server:
    def __init__(self, db: DB) -> None:
        self.db = db
        self.connections = 0

    async def execute(self, args: list[bytes]) -> bytes:
        if not args:
            return error("ERR empty command")
        cmd = args[0].upper().decode(errors="replace")
        argv = args[1:]
        run = asyncio.to_thread
        db = self.db

        def arity(lo: int, hi: int | None = None) -> bool:
            return lo <= len(argv) and (hi is None or len(argv) <= hi)

        if cmd == "PING":
            return simple("PONG") if not argv else bulk(argv[0])
        if cmd == "ECHO" and arity(1, 1):
            return bulk(argv[0])
        if cmd == "GET" and arity(1, 1):
            return bulk(await run(db.get, argv[0]))
        if cmd == "SET":
            if len(argv) != 2:
                return error("ERR SET takes exactly: key value (options like EX are not supported)")
            await run(db.put, argv[0], argv[1])
            return simple("OK")
        if cmd == "MSET":
            if not argv or len(argv) % 2:
                return error("ERR wrong number of arguments for 'mset' command")
            pairs = list(zip(argv[::2], argv[1::2]))
            await run(db.write_batch, pairs)  # atomic: all or nothing
            return simple("OK")
        if cmd == "MGET" and arity(1):
            return array([await run(db.get, k) for k in argv])
        if cmd in ("DEL", "UNLINK") and arity(1):
            def delete_existing() -> int:
                present = [k for k in argv if db.get(k) is not None]
                if present:
                    db.write_batch([(k, None) for k in present])
                return len(present)
            return integer(await run(delete_existing))
        if cmd == "EXISTS" and arity(1):
            return integer(sum([await run(db.get, k) is not None for k in argv]))
        if cmd == "RANGE" and arity(2, 4):
            # RANGE start end [LIMIT n]; "-" and "+" mean unbounded (like XRANGE).
            limit = None
            if len(argv) == 4:
                if argv[2].upper() != b"LIMIT":
                    return error("ERR syntax error")
                try:
                    limit = int(argv[3])
                except ValueError:
                    return error("ERR value is not an integer or out of range")
            rows = await run(db.scan, _bound(argv[0], b"-"), _bound(argv[1], b"+"), limit)
            return array([x for kv in rows for x in kv])
        if cmd == "KEYS" and arity(1, 1):
            pattern = argv[0].decode(errors="surrogateescape")
            rows = await run(db.scan)
            return array([k for k, _ in rows
                          if fnmatch.fnmatchcase(k.decode(errors="surrogateescape"), pattern)])
        if cmd == "DBSIZE" and arity(0, 0):
            return integer(len(await run(db.scan)))
        if cmd == "COMPACT" and arity(0, 0):
            await run(db.compact)
            return simple("OK")
        if cmd == "INFO":
            stats = await run(db.info)
            stats["connected_clients"] = self.connections
            text = "# Strata\r\n" + "".join(f"{k}:{v}\r\n" for k, v in stats.items())
            return bulk(text.encode())
        if cmd == "COMMAND":
            return b"*0\r\n"  # redis-cli asks for command docs on connect
        return error(f"ERR unknown command or wrong number of arguments for '{cmd.lower()}'")

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        peer = writer.get_extra_info("peername")
        try:
            while True:
                try:
                    args = await read_command(reader)
                except ProtocolError as e:
                    writer.write(error(f"ERR Protocol error: {e}"))
                    break
                except asyncio.IncompleteReadError:
                    break
                if args is None:
                    break
                if args and args[0].upper() == b"QUIT":
                    writer.write(simple("OK"))
                    break
                try:
                    reply = await self.execute(args)
                except Exception as e:  # never let one bad request kill the server
                    log.exception("error handling %r from %s", args[:1], peer)
                    reply = error(f"ERR {type(e).__name__}: {e}")
                writer.write(reply)
                # drain() returns immediately unless the send buffer is over its
                # high-water mark, so this only waits when a client reads slowly.
                await writer.drain()
            await writer.drain()
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            self.connections -= 1
            writer.close()


async def serve(db: DB, host: str, port: int, ready: asyncio.Event | None = None) -> None:
    server = Server(db)
    srv = await asyncio.start_server(server.handle, host, port)
    log.info("strata listening on %s:%d", host, port)
    if ready is not None:
        ready.set()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    async with srv:
        await stop.wait()
    log.info("shutting down")


def main() -> None:
    p = argparse.ArgumentParser(description="Strata server (Redis protocol)")
    p.add_argument("--dir", default="./strata-data", help="data directory")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6380)
    p.add_argument("--sync", action="store_true", help="fsync the WAL on every write")
    p.add_argument("--memtable-mb", type=float, default=4)
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    opts = Options(sync_writes=args.sync, memtable_bytes=int(args.memtable_mb * 1024 * 1024))
    with DB(args.dir, opts) as db:
        asyncio.run(serve(db, args.host, args.port))


if __name__ == "__main__":
    main()
