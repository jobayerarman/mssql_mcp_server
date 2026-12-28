"""Per-request DB helpers and the MCP tool / resource surface (mcp 2.x MCPServer)."""

from importlib.metadata import version
from unittest.mock import patch

import pymssql
import pytest
from mcp.client import Client
from mcp.shared.exceptions import MCPError

from mssql_mcp_server import server
from mssql_mcp_server.server import _blocking_read, _blocking_write, rows_to_csv

CFG = {"server": "x", "user": "u", "password": "p", "database": "d", "timeout": 30}


# --------------------------------------------------------------------------- #
# Fakes
# --------------------------------------------------------------------------- #
class FakeCursor:
    def __init__(self, *, description=None, rows=None, execute_error=None, rowcount=0):
        self.description = description
        self._rows = rows or []
        self._execute_error = execute_error
        self.rowcount = rowcount
        self.executed: list[str] = []
        self.closed = False

    def execute(self, query):
        self.executed.append(query)
        if self._execute_error is not None:
            raise self._execute_error

    def fetchall(self):
        return list(self._rows)

    def close(self):
        self.closed = True


class FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.committed = False
        self.closed = False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed = True

    def close(self):
        self.closed = True


def _patch_connect(conn):
    return patch.object(server.pymssql, "connect", return_value=conn)


# --------------------------------------------------------------------------- #
# rows_to_csv
# --------------------------------------------------------------------------- #
def test_rows_to_csv_quotes_and_nulls():
    out = rows_to_csv(["a", "b"], [("x,y", None), ('he "said"', "l1\nl2")])
    lines = out.split("\r\n") if "\r\n" in out else out.split("\n")
    assert lines[0] == "a,b"
    assert '"x,y",' == lines[1]
    assert '"he ""said"""' in out
    assert "None" not in out


# --------------------------------------------------------------------------- #
# _blocking_read
# --------------------------------------------------------------------------- #
def test_blocking_read_closes_and_never_commits():
    conn = FakeConn(FakeCursor(description=[("id",), ("name",)], rows=[(1, "a"), (2, "b")]))
    with _patch_connect(conn):
        text = _blocking_read(CFG, "SELECT * FROM t", max_rows=1000)
    assert "id,name" in text and "1,a" in text and "2,b" in text
    assert conn.closed is True  # closing discards the transaction
    assert conn.committed is False


def test_blocking_read_truncates_at_max_rows():
    rows = [(i,) for i in range(5)]
    conn = FakeConn(FakeCursor(description=[("n",)], rows=rows))
    with _patch_connect(conn):
        text = _blocking_read(CFG, "SELECT n FROM t", max_rows=2)
    assert "truncated: showing 2 of 5 rows" in text
    body = [ln for ln in text.splitlines() if ln and "truncated" not in ln]
    assert body == ["n", "0", "1"]


def test_blocking_read_rejects_statement_with_no_result_set():
    conn = FakeConn(FakeCursor(description=None))
    with _patch_connect(conn), pytest.raises(RuntimeError, match="execute_sql_write"):
        _blocking_read(CFG, "UPDATE t SET x=1", max_rows=10)
    assert conn.committed is False
    assert conn.closed is True


def test_blocking_read_closes_on_execute_error():
    conn = FakeConn(FakeCursor(execute_error=pymssql.OperationalError("boom")))
    with _patch_connect(conn), pytest.raises(RuntimeError, match="Database error"):
        _blocking_read(CFG, "SELECT bad", max_rows=10)
    assert conn.closed is True


# --------------------------------------------------------------------------- #
# _blocking_write
# --------------------------------------------------------------------------- #
def test_blocking_write_commits_and_closes():
    conn = FakeConn(FakeCursor(rowcount=3))
    with _patch_connect(conn):
        msg = _blocking_write(CFG, "UPDATE t SET x=1")
    assert "Rows affected: 3" in msg
    assert conn.committed is True
    assert conn.closed is True


def test_blocking_write_does_not_commit_on_error():
    conn = FakeConn(FakeCursor(execute_error=pymssql.OperationalError("deadlock")))
    with _patch_connect(conn), pytest.raises(RuntimeError, match="Database error"):
        _blocking_write(CFG, "UPDATE t SET x=1")
    assert conn.committed is False
    assert conn.closed is True


# --------------------------------------------------------------------------- #
# MCP surface via an in-memory client
# --------------------------------------------------------------------------- #
async def test_server_reports_its_package_version():
    async with Client(server.mcp) as client:
        assert client.server_info.version == version("microsoft_sql_server_mcp") != ""


async def test_list_tools_names_and_annotations():
    async with Client(server.mcp) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}
    assert set(tools) == {"execute_sql_read", "execute_sql_write"}
    assert tools["execute_sql_read"].annotations.read_only_hint is True
    assert tools["execute_sql_read"].annotations.destructive_hint is False
    assert tools["execute_sql_write"].annotations.read_only_hint is False
    assert tools["execute_sql_write"].annotations.destructive_hint is True
    assert "query" in tools["execute_sql_read"].input_schema["properties"]


async def test_resource_template_registered():
    async with Client(server.mcp) as client:
        templates = [t.uri_template for t in (await client.list_resource_templates()).resource_templates]
    assert "mssql://{table}/data" in templates


async def test_read_tool_success():
    conn = FakeConn(FakeCursor(description=[("v",)], rows=[(1,), (2,)]))
    with _patch_connect(conn):
        async with Client(server.mcp) as client:
            res = await client.call_tool("execute_sql_read", {"query": "SELECT v FROM t"})
    assert res.is_error is False
    assert "1" in res.content[0].text and "2" in res.content[0].text


async def test_read_tool_blank_query_is_error():
    async with Client(server.mcp) as client:
        res = await client.call_tool("execute_sql_read", {"query": "   "})
    assert res.is_error is True
    assert "required" in res.content[0].text.lower()


async def test_read_tool_surfaces_db_error_text():
    with patch.object(server.pymssql, "connect", side_effect=pymssql.OperationalError("login failed")):
        async with Client(server.mcp) as client:
            res = await client.call_tool("execute_sql_read", {"query": "SELECT 1"})
    assert res.is_error is True
    assert "login failed" in res.content[0].text


async def test_read_tool_rejects_write_statement():
    conn = FakeConn(FakeCursor(description=None))
    with _patch_connect(conn):
        async with Client(server.mcp) as client:
            res = await client.call_tool("execute_sql_read", {"query": "DELETE FROM t"})
    assert res.is_error is True
    assert "execute_sql_write" in res.content[0].text
    assert conn.committed is False


async def test_write_tool_success():
    conn = FakeConn(FakeCursor(rowcount=2))
    with _patch_connect(conn):
        async with Client(server.mcp) as client:
            res = await client.call_tool("execute_sql_write", {"query": "UPDATE t SET x=1"})
    assert res.is_error is False
    assert "Rows affected: 2" in res.content[0].text
    assert conn.committed is True


async def test_resource_read_uses_top_100_and_validates_name():
    conn = FakeConn(FakeCursor(description=[("id",)], rows=[(7,)]))
    with _patch_connect(conn):
        async with Client(server.mcp) as client:
            out = await client.read_resource("mssql://PGroup/data")
    assert "7" in out.contents[0].text
    assert conn._cursor.executed == ["SELECT TOP 100 * FROM [PGroup]"]


async def test_resource_read_rejects_injection_in_table_name():
    async with Client(server.mcp) as client:
        with pytest.raises(MCPError):
            await client.read_resource("mssql://users; DROP TABLE users/data")
