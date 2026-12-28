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
from mcp.client import Client
from pymssql import _mssql

from mssql_mcp_server import server
from mssql_mcp_server.server import MAX_CONCURRENT_QUERIES, READ_TOOL, WRITE_TOOL

TIMEOUT_ERROR = pymssql.OperationalError(
    20047, "DB-Lib error message 20003, severity 6:\nTDS server connection timed out"
)


@pytest.fixture(autouse=True)
def db_env(monkeypatch):
    monkeypatch.setenv("MSSQL_PASSWORD", "s3cret-value")
    monkeypatch.setenv("MSSQL_QUERY_TIMEOUT", "30")


async def run(client, tool=READ_TOOL):
    """Call a tool and return (is_error, text)."""
    result = await client.call_tool(tool, {"query": "SELECT 1"})
    return result.is_error, result.content[0].text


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
    connections = [dead_connection(error), healthy_connection()]
    with patch("pymssql.connect", side_effect=connections):
        async with Client(server.mcp) as client:
            assert (await run(client, tool))[0] is True
            assert (await run(client, tool))[0] is False


async def test_next_call_works_after_server_was_unreachable():
    down = pymssql.OperationalError(20009, "Unable to connect")
    with patch("pymssql.connect", side_effect=[down, healthy_connection()]):
        async with Client(server.mcp) as client:
            is_error, text = await run(client)
            assert is_error and "Could not connect to SQL Server" in text
            assert (await run(client))[0] is False


@pytest.mark.parametrize("tool, advice", [(READ_TOOL, "Narrow"), (WRITE_TOOL, "Check whether")])
async def test_timeout_is_reported_as_timeout_and_not_repeated(tool, advice):
    with patch("pymssql.connect", return_value=dead_connection(TIMEOUT_ERROR)) as connect:
        async with Client(server.mcp) as client:
            is_error, text = await run(client, tool)
    assert is_error
    assert f"timed out after 30 seconds. {advice}" in text
    assert connect.call_count == 1


async def test_password_is_removed_from_errors():
    error = pymssql.OperationalError("login s3cret-value failed, pwd=other;")
    with patch("pymssql.connect", side_effect=error):
        async with Client(server.mcp) as client:
            is_error, text = await run(client)
    assert is_error
    assert "s3cret-value" not in text
    assert "other" not in text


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
        async with Client(server.mcp) as client:
            await asyncio.gather(*(run(client) for _ in range(12)))
    assert 1 < peak <= MAX_CONCURRENT_QUERIES


async def test_other_requests_are_answered_while_the_real_driver_blocks(monkeypatch):
    """Uses the real driver against a socket that accepts and never answers."""
    with socket.create_server(("127.0.0.1", 0)) as silent:
        monkeypatch.setenv("MSSQL_PORT", str(silent.getsockname()[1]))
        async with Client(server.mcp) as client:
            call = asyncio.create_task(run(client))
            await asyncio.sleep(0.3)
            before = time.monotonic()
            await client.list_tools()
            assert time.monotonic() - before < 1.0
            assert not call.done()
            is_error, text = await call
    assert is_error and "Could not connect to SQL Server" in text
