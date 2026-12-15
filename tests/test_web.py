"""Tests for the browser demo: reply formatting and the command path."""

import pytest

from strata import DB, Options
from strata.server import array, bulk, error, integer, simple
from strata.web import Demo, format_reply


def test_format_reply_matches_redis_cli():
    assert format_reply(simple("OK")) == "OK"
    assert format_reply(error("ERR nope")) == "(error) ERR nope"
    assert format_reply(integer(3)) == "(integer) 3"
    assert format_reply(bulk(b"hi there")) == '"hi there"'
    assert format_reply(bulk(None)) == "(nil)"
    assert format_reply(array([])) == "(empty array)"
    assert format_reply(array([b"a", None, b"c\r\nd"])) == '1) "a"\n2) (nil)\n3) "c\\r\\nd"'


@pytest.fixture
def demo(tmp_path):
    with DB(str(tmp_path), Options(memtable_bytes=16 * 1024)) as db:
        yield Demo(db)


def test_commands_round_trip(demo):
    assert demo.run('SET "my key" "hello world"') == "OK"
    assert demo.run('GET "my key"') == '"hello world"'
    assert demo.run("GET missing") == "(nil)"
    assert demo.run("DEL \"my key\"") == "(integer) 1"
    assert demo.run("   ") == ""


def test_bad_input_returns_errors_not_exceptions(demo):
    assert demo.run('SET "unclosed').startswith("(error)")
    assert demo.run("NOSUCHCOMMAND").startswith("(error)")
    assert demo.run("QUIT").startswith("(error)")


def test_fill_writes_keys_and_flushes(demo):
    assert demo.fill(1000).startswith("OK")
    demo.db.flush()
    info = demo.info()
    assert info["puts"] == 1000
    assert info["flushes"] >= 1
    assert info["memtable_limit"] == 16 * 1024
