"""The stateless Streamable HTTP transport.

Launches the server's ASGI app on a real loopback port and proves that two
*independent* clients (no shared ``Mcp-Session-Id``) can each initialize, list
tools and call a tool -- i.e. the server keeps no per-session state.
"""

import contextlib
import socket
import threading
import time
from unittest.mock import patch

import pytest
import uvicorn
from mcp.client import Client
from test_server import FakeConn, FakeCursor

from mssql_mcp_server import server


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@contextlib.contextmanager
def _running_server():
    app = server.mcp.streamable_http_app(stateless_http=True, json_response=True)
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    uv = uvicorn.Server(config)
    thread = threading.Thread(target=uv.run, daemon=True)
    thread.start()
    try:
        deadline = time.time() + 10
        while not uv.started and time.time() < deadline:
            time.sleep(0.05)
        if not uv.started:
            pytest.skip("uvicorn did not start in time")
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        uv.should_exit = True
        thread.join(timeout=10)


async def _one_call(url: str) -> object:
    async with Client(url) as client:
        tools = sorted(t.name for t in (await client.list_tools()).tools)
        assert tools == ["execute_sql_read", "execute_sql_write"]
        return await client.call_tool("execute_sql_read", {"query": "SELECT 1"})


async def test_two_independent_clients_no_shared_session():
    conn1 = FakeConn(FakeCursor(description=[("v",)], rows=[(1,)]))
    conn2 = FakeConn(FakeCursor(description=[("v",)], rows=[(1,)]))
    with _running_server() as url:
        with patch.object(server.pymssql, "connect", return_value=conn1):
            r1 = await _one_call(url)
        # brand-new Client, brand-new connection, no session id carried over
        with patch.object(server.pymssql, "connect", return_value=conn2):
            r2 = await _one_call(url)
    assert r1.is_error is False and "1" in r1.content[0].text
    assert r2.is_error is False and "1" in r2.content[0].text
    assert conn1.closed and conn2.closed  # per-request open/close


async def test_blank_query_over_http_is_error():
    with _running_server() as url:
        async with Client(url) as client:
            res = await client.call_tool("execute_sql_read", {"query": ""})
    assert res.is_error is True
