"""Regression tests: a dead connection or a timeout must only affect its own call.

The server used to keep one connection between calls. When it died, pymssql raised
_mssql.MSSQLDriverException, the cleanup code only caught pymssql.Error, and every
later call failed until the server was restarted.
"""
import asyncio
import socket
import threading
import time
from unittest.mock import Mock, patch

import pymssql
import pytest
from pymssql import _mssql

from mssql_mcp_server.server import (
    MAX_CONCURRENT_QUERIES,
    READ_TOOL,
    WRITE_TOOL,
    call_tool,
)

TIMEOUT_ERROR = pymssql.OperationalError(
    20047, "DB-Lib error message 20003, severity 6:\nTDS server connection timed out"
)


@pytest.fixture(autouse=True)
def db_env(monkeypatch):
    for name in ("MSSQL_PORT", "MSSQL_ENCRYPT", "MSSQL_WINDOWS_AUTH", "MSSQL_MAX_ROWS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MSSQL_SERVER", "localhost")
    monkeypatch.setenv("MSSQL_USER", "test")
    monkeypatch.setenv("MSSQL_PASSWORD", "s3cret-value")
    monkeypatch.setenv("MSSQL_DATABASE", "testdb")
    monkeypatch.setenv("MSSQL_QUERY_TIMEOUT", "30")


def healthy_connection():
    conn = Mock()
    conn.cursor.return_value = Mock(
        description=[("x",)], rowcount=1, fetchall=Mock(return_value=[(1,)])
    )
    return conn


def dead_connection(error):
    """A connection whose query fails, and whose cleanup fails with pymssql's raw error."""
    conn = healthy_connection()
    conn.cursor.return_value.execute.side_effect = error
    raw = _mssql.MSSQLDriverException("Not connected to any MS SQL server")
    conn.rollback.side_effect = raw
    conn.close.side_effect = raw
    return conn


def test_raw_driver_error_is_not_a_pymssql_error():
    """The reason the server catches Exception instead of pymssql.Error."""
    assert not issubclass(_mssql.MSSQLDriverException, pymssql.Error)


@pytest.mark.parametrize("tool", [READ_TOOL, WRITE_TOOL])
@pytest.mark.parametrize(
    "error",
    [
        TIMEOUT_ERROR,
        pymssql.InterfaceError("Not connected to any MS SQL server"),
        _mssql.MSSQLDriverException("Not connected to any MS SQL server"),
    ],
)
async def test_next_call_works_after_connection_dies(tool, error):
    with patch("pymssql.connect", side_effect=[dead_connection(error), healthy_connection()]):
        with pytest.raises(RuntimeError):
            await call_tool(tool, {"query": "SELECT 1"})
        result = await call_tool(tool, {"query": "SELECT 1"})
    assert result[0].text


async def test_next_call_works_after_server_was_unreachable():
    down = pymssql.OperationalError(20009, "Unable to connect")
    with patch("pymssql.connect", side_effect=[down, healthy_connection()]):
        with pytest.raises(RuntimeError, match="Could not connect to SQL Server"):
            await call_tool(READ_TOOL, {"query": "SELECT 1"})
        assert await call_tool(READ_TOOL, {"query": "SELECT 1"})


@pytest.mark.parametrize("tool, advice", [(READ_TOOL, "Narrow"), (WRITE_TOOL, "Check whether")])
async def test_timeout_is_reported_as_timeout_and_not_repeated(tool, advice):
    with (
        patch("pymssql.connect", return_value=dead_connection(TIMEOUT_ERROR)) as connect,
        pytest.raises(RuntimeError, match=f"timed out after 30 seconds. {advice}"),
    ):
        await call_tool(tool, {"query": "SELECT 1"})
    assert connect.call_count == 1


async def test_only_the_write_tool_commits_and_both_close():
    read, write = healthy_connection(), healthy_connection()
    with patch("pymssql.connect", side_effect=[read, write]):
        await call_tool(READ_TOOL, {"query": "SELECT 1"})
        await call_tool(WRITE_TOOL, {"query": "UPDATE t SET a = 1"})
    read.commit.assert_not_called()
    write.commit.assert_called_once()
    read.close.assert_called_once()
    write.close.assert_called_once()


async def test_password_is_removed_from_errors():
    error = pymssql.OperationalError("login s3cret-value failed, pwd=other;")
    with (
        patch("pymssql.connect", side_effect=error),
        pytest.raises(RuntimeError) as caught,
    ):
        await call_tool(READ_TOOL, {"query": "SELECT 1"})
    assert "s3cret-value" not in str(caught.value)
    assert "other" not in str(caught.value)


async def test_queries_run_in_parallel_up_to_the_limit():
    lock, running, peak = threading.Lock(), 0, 0

    def slow_execute(_query):
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
        time.sleep(0.05)
        with lock:
            running -= 1

    def connect(**_kwargs):
        conn = healthy_connection()
        conn.cursor.return_value.execute.side_effect = slow_execute
        return conn

    with patch("pymssql.connect", side_effect=connect):
        await asyncio.gather(
            *(call_tool(READ_TOOL, {"query": "SELECT 1"}) for _ in range(12))
        )
    assert 1 < peak <= MAX_CONCURRENT_QUERIES


async def test_event_loop_stays_responsive_while_the_real_driver_blocks(monkeypatch):
    """Uses the real driver against a socket that accepts and never answers."""
    with socket.create_server(("127.0.0.1", 0)) as silent:
        monkeypatch.setenv("MSSQL_SERVER", "127.0.0.1")
        monkeypatch.setenv("MSSQL_PORT", str(silent.getsockname()[1]))
        monkeypatch.setenv("MSSQL_LOGIN_TIMEOUT", "2")
        call = asyncio.create_task(call_tool(READ_TOOL, {"query": "SELECT 1"}))
        await asyncio.sleep(0.3)
        assert not call.done()

        longest_gap = 0.0
        while not call.done():
            before = time.monotonic()
            await asyncio.sleep(0.01)
            longest_gap = max(longest_gap, time.monotonic() - before)
        with pytest.raises(RuntimeError, match="Could not connect to SQL Server"):
            await call
    assert longest_gap < 1.0
