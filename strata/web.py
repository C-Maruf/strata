"""A browser demo for Strata: a web terminal plus a live view of the LSM tree.

The real interface to Strata is the Redis protocol over TCP (see server.py),
but browsers can't open raw TCP sockets, and most free hosts only expose HTTP.
This module puts a tiny HTTP layer in front of the same command handler, so
anyone can try the database from a web page:

    $ python -m strata.web --dir ./demo-data
    open http://localhost:8000

Every command goes through Server.execute, exactly like a redis-cli request,
and the RESP reply is formatted the way redis-cli prints it. Still standard
library only.

Because the demo is public, it adds a few guard rails: small request bodies,
a cap on how much data can be stored, and truncated output for huge replies.
The memtable is deliberately tiny (64 KiB) so flushes and compactions happen
after a few thousand writes and you can watch them in the side panel.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import shlex
import string
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from .db import DB, Options
from .server import Server

log = logging.getLogger("strata.web")

MAX_BODY = 8 * 1024             # bytes per HTTP request
MAX_DISK = 64 * 1024 * 1024     # refuse writes once SSTables reach this size
MAX_LINES = 200                 # array replies longer than this are truncated
FILL_COUNT = 2000               # keys written by the "fill" button
WRITE_COMMANDS = {"SET", "MSET", "DEL", "UNLINK"}

PAGE = (Path(__file__).parent / "demo.html").read_bytes()


# --------------------------------------------------------------------------- #
# Formatting RESP replies the way redis-cli shows them
# --------------------------------------------------------------------------- #

def _show(b: bytes) -> str:
    return json.dumps(b.decode("utf-8", errors="replace"), ensure_ascii=False)


def format_reply(raw: bytes) -> str:
    """Turn one RESP2 reply into redis-cli style text."""
    lines = raw.split(b"\r\n")
    head = lines[0]
    kind, rest = head[:1], head[1:]
    if kind == b"+":
        return rest.decode(errors="replace")
    if kind == b"-":
        return "(error) " + rest.decode(errors="replace")
    if kind == b":":
        return f"(integer) {int(rest)}"
    if kind == b"$":
        n = int(rest)
        if n < 0:
            return "(nil)"
        body = raw[len(head) + 2: len(head) + 2 + n]
        return _show(body)
    if kind == b"*":
        count = int(rest)
        if count <= 0:
            return "(empty array)"
        items: list[str] = []
        pos = len(head) + 2
        for _ in range(count):
            end = raw.index(b"\r\n", pos)
            size = int(raw[pos + 1: end])
            if size < 0:
                items.append("(nil)")
                pos = end + 2
            else:
                items.append(_show(raw[end + 2: end + 2 + size]))
                pos = end + 2 + size + 2
        width = len(str(min(count, MAX_LINES)))
        out = [f"{i + 1:>{width}}) {v}" for i, v in enumerate(items[:MAX_LINES])]
        if count > MAX_LINES:
            out.append(f"... ({count - MAX_LINES} more not shown)")
        return "\n".join(out)
    return raw.decode(errors="replace")


def parse_line(line: str) -> list[bytes]:
    """Split a command line like redis-cli does, honouring quotes."""
    return [part.encode() for part in shlex.split(line)]


# --------------------------------------------------------------------------- #
# The demo app (no HTTP in here, so it is easy to test)
# --------------------------------------------------------------------------- #

class Demo:
    def __init__(self, db: DB) -> None:
        self.db = db
        self.server = Server(db)

    def info(self) -> dict:
        return {
            **self.db.info(),
            "memtable_limit": self.db.opts.memtable_bytes,
            "l0_trigger": self.db.opts.l0_compaction_trigger,
        }

    def _over_quota(self) -> bool:
        return self.db.info()["disk_bytes"] >= MAX_DISK

    def run(self, line: str) -> str:
        line = line.strip()
        if not line:
            return ""
        try:
            args = parse_line(line)
        except ValueError as e:
            return f"(error) ERR could not parse command: {e}"
        if not args:
            return ""
        cmd = args[0].upper().decode(errors="replace")
        if cmd == "QUIT":
            return "(error) ERR QUIT does nothing in the web demo"
        if cmd in WRITE_COMMANDS and self._over_quota():
            return "(error) ERR demo storage is full; try DEL, or COMPACT to reclaim space"
        reply = asyncio.run(self.server.execute(args))
        return format_reply(reply)

    def fill(self, count: int = FILL_COUNT) -> str:
        """Write random keys in batches, so the memtable fills up and flushes."""
        if self._over_quota():
            return "(error) ERR demo storage is full; try COMPACT first"
        rnd = random.Random()
        alphabet = string.ascii_lowercase
        written = 0
        while written < count:
            batch = []
            for _ in range(min(100, count - written)):
                # Keys repeat sometimes, so compaction has old versions to drop.
                key = f"user:{rnd.randrange(20000):05d}".encode()
                value = "".join(rnd.choice(alphabet) for _ in range(rnd.randint(40, 120))).encode()
                batch.append((key, value))
            self.db.write_batch(batch)
            written += len(batch)
        return f"OK, wrote {count} random keys (user:00000 .. user:19999)"


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #

def make_handler(demo: Demo):
    class Handler(BaseHTTPRequestHandler):
        server_version = "StrataDemo/1.0"

        def log_message(self, fmt, *args):  # quieter than the default
            log.debug("%s " + fmt, self.address_string(), *args)

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, obj: dict, code: int = 200) -> None:
            self._send(code, json.dumps(obj).encode(), "application/json")

        def do_GET(self):
            if self.path in ("/", "/index.html"):
                self._send(200, PAGE, "text/html; charset=utf-8")
            elif self.path == "/api/info":
                self._json(demo.info())
            elif self.path == "/healthz":
                self._send(200, b"ok", "text/plain")
            else:
                self._send(404, b"not found", "text/plain")

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY:
                self._json({"error": "request too large"}, 413)
                return
            try:
                data = json.loads(self.rfile.read(length) or b"{}")
            except ValueError:
                self._json({"error": "invalid JSON"}, 400)
                return
            try:
                if self.path == "/api/command":
                    output = demo.run(str(data.get("command", "")))
                elif self.path == "/api/fill":
                    output = demo.fill()
                else:
                    self._send(404, b"not found", "text/plain")
                    return
            except Exception as e:  # keep the demo up whatever happens
                log.exception("demo request failed")
                output = f"(error) ERR {type(e).__name__}: {e}"
            self._json({"output": output, "info": demo.info()})

    return Handler


def main() -> None:
    p = argparse.ArgumentParser(description="Strata web demo")
    p.add_argument("--dir", default="./demo-data", help="data directory")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=int(os.environ.get("PORT", 8000)))
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    opts = Options(memtable_bytes=64 * 1024, target_file_bytes=256 * 1024)
    with DB(args.dir, opts) as db:
        demo = Demo(db)
        if db.info()["memtable_entries"] == 0 and db.info()["l0_files"] + db.info()["l1_files"] == 0:
            demo.run("MSET greeting hello user:00001 ada user:00002 grace user:00003 linus")
        httpd = ThreadingHTTPServer((args.host, args.port), make_handler(demo))
        log.info("strata web demo on http://%s:%d", args.host, args.port)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            httpd.server_close()


if __name__ == "__main__":
    main()
