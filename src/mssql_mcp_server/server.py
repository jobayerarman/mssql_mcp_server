"""MS SQL Server MCP server.

Rewritten on the `mcp` 2.x high-level ``MCPServer`` API with a **stateless** design:
every tool call opens and closes its own ``pymssql`` connection, so the process holds
no cross-request state and any connection/process can be restarted with no recovery
logic. The blocking ``pymssql`` calls run on worker threads, a few at a time, so a
slow query does not hold up other requests.

Two entry points share this module (see ``__init__.py``):
  * ``mssql_mcp_server``        -- stdio transport (default; unchanged registration)
  * ``mssql_mcp_server-http``   -- stateless Streamable HTTP transport
"""

import contextlib
import csv
import io
import logging
import os
import re
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from importlib.metadata import version
from typing import NamedTuple, TypeVar

import anyio
import anyio.to_thread
import pymssql
from mcp.server.mcpserver import Context, MCPServer
from mcp.types import CallToolResult, TextContent, ToolAnnotations

# Configure logging (stderr -- must never write to stdout under the stdio transport)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("mssql_mcp_server")

READ_TOOL = "execute_sql_read"
WRITE_TOOL = "execute_sql_write"

# Queries running at the same time; further calls wait for a free slot.
MAX_CONCURRENT_QUERIES = 4

T = TypeVar("T")


def sanitize_error_message(message: str) -> str:
    """Remove credentials from a database error before it is logged or returned."""
    message = re.sub(
        r"""(?i)(\b(?:password|pwd)\b\s*(?:=|:)?\s*)(?:'[^']*'|"[^"]*"|[^\s,;]+)""",
        r"\1<redacted>",
        message,
    )
    password = os.getenv("MSSQL_PASSWORD")
    if password:
        message = message.replace(password, "<redacted>")
    return message


def _seconds_from_env(name: str, default: int) -> int:
    value = os.getenv(name)
    if not value:
        return default
    try:
        return int(value)
    except ValueError:
        logger.warning(f"Invalid {name} value: {value}. Using default ({default}s).")
        return default


def validate_table_name(table_name: str) -> str:
    """Validate and escape a table name to prevent SQL injection."""
    if not re.match(r"^[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+)?$", table_name):
        raise ValueError(f"Invalid table name: {table_name}")

    parts = table_name.split(".")
    if len(parts) == 2:
        return f"[{parts[0]}].[{parts[1]}]"
    return f"[{table_name}]"


def get_db_config() -> dict:
    """Build the ``pymssql.connect`` kwargs from environment variables.

    Raises ``ValueError`` if required configuration is missing -- called once at
    startup (in the lifespan) so a bad ``.env`` fails fast instead of on first query.
    """
    server = os.getenv("MSSQL_SERVER", "localhost")

    # LocalDB: (localdb)\instance -> .\instance
    if server.startswith("(localdb)\\"):
        instance_name = server.replace("(localdb)\\", "")
        server = f".\\{instance_name}"
        logger.debug(f"Detected LocalDB connection, converted to: {server}")

    config: dict = {
        "server": server,
        "user": os.getenv("MSSQL_USER"),
        "password": os.getenv("MSSQL_PASSWORD"),
        "database": os.getenv("MSSQL_DATABASE"),
    }

    # Port support (Issue #8); left out unless set, so pymssql uses its own default
    port = os.getenv("MSSQL_PORT")
    if port:
        try:
            config["port"] = int(port)
        except ValueError:
            logger.warning(f"Invalid MSSQL_PORT value: {port}. Using default port.")

    # Query timeout in seconds; 0 = unlimited, matching pymssql's own default semantics
    config["timeout"] = _seconds_from_env("MSSQL_QUERY_TIMEOUT", 30)
    # Every call logs in, so an unreachable server must fail well before pymssql's 60s
    config["login_timeout"] = _seconds_from_env("MSSQL_LOGIN_TIMEOUT", 15)

    # Encryption: on by default for Azure SQL (Issue #11), opt-in elsewhere. When it is
    # not requested the option is left out, so FreeTDS keeps its own default.
    is_azure = ".database.windows.net" in server
    if is_azure:
        config["tds_version"] = "7.4"  # Required for Azure SQL
    if os.getenv("MSSQL_ENCRYPT", "true" if is_azure else "false").lower() == "true":
        config["tds_version"] = "7.4"
        config["encryption"] = "require"

    # Windows Authentication (Issue #7)
    if os.getenv("MSSQL_WINDOWS_AUTH", "false").lower() == "true":
        if not config["database"]:
            logger.error("MSSQL_DATABASE is required")
            raise ValueError("Missing required database configuration")
        config.pop("user", None)
        config.pop("password", None)
        logger.debug("Using Windows Authentication")
    else:
        if not all([config["user"], config["password"], config["database"]]):
            logger.error(
                "Missing required database configuration. "
                "MSSQL_USER, MSSQL_PASSWORD, and MSSQL_DATABASE are required."
            )
            raise ValueError("Missing required database configuration")

    return config


def rows_to_csv(columns: list[str], rows: list[tuple]) -> str:
    """Format query results as CSV, quoting/escaping embedded commas, quotes and
    newlines. NULL becomes an empty field (not the literal text "None")."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(columns)
    for row in rows:
        writer.writerow("" if v is None else v for v in row)
    return buf.getvalue().rstrip("\n")


# --- Per-request DB access (stateless) ---------------------------------------
#
# Each call opens its own connection and closes it in `finally`, so there is
# nothing to go stale and concurrent requests never share a cursor. The connect
# cost (a TCP + login round trip per query) is the price of holding zero
# cross-request state.


class QueryResult(NamedTuple):
    columns: list[str] | None  # None when the statement returned no result set
    rows: list[tuple]
    affected_rows: int


def _run_sql(cfg: dict, query: str, *, commit: bool) -> QueryResult:
    """Run one query on its own connection. Blocks, so call it through _run_blocking().

    Without commit, closing the connection rolls the transaction back. Nothing is
    retried: a write whose connection dropped may already have reached the server.
    """
    try:
        conn = pymssql.connect(**cfg)
    except Exception as e:
        raise RuntimeError(
            f"Could not connect to SQL Server: {sanitize_error_message(str(e))}"
        ) from e

    # Exception, not pymssql.Error: on a dead connection pymssql raises
    # _mssql.MSSQLDriverException, which is not a subclass of pymssql.Error.
    try:
        cursor = conn.cursor()
        cursor.execute(query)
        if commit:
            conn.commit()
            return QueryResult(None, [], cursor.rowcount)
        if cursor.description is None:
            return QueryResult(None, [], cursor.rowcount)
        columns = [desc[0] for desc in cursor.description]
        return QueryResult(columns, cursor.fetchall(), cursor.rowcount)
    except Exception as e:
        message = sanitize_error_message(str(e))
        if "timed out" in message.lower():
            advice = (
                "Check whether the change was applied before running it again."
                if commit
                else "Narrow the query (date range, TOP) and try again."
            )
            raise RuntimeError(
                f"Query timed out after {cfg['timeout']} seconds. {advice}"
            ) from e
        raise RuntimeError(f"Database error: {message}") from e
    finally:
        with contextlib.suppress(Exception):
            conn.close()


def _blocking_read(cfg: dict, query: str, max_rows: int) -> str:
    """Run a query without committing and return its rows as CSV."""
    result = _run_sql(cfg, query, commit=False)
    if result.columns is None:
        raise RuntimeError(
            f"{READ_TOOL} is read-only and this statement returned no result set, "
            f"so it was rolled back. Use {WRITE_TOOL} for data changes."
        )
    text = rows_to_csv(result.columns, result.rows[:max_rows])
    if len(result.rows) > max_rows:
        text += (
            f"\n... [truncated: showing {max_rows} of {len(result.rows)} rows "
            f"-- narrow your query with TOP/WHERE to see more]"
        )
    return text


def _blocking_write(cfg: dict, query: str) -> str:
    """Run an INSERT/UPDATE/DELETE/DDL statement and commit it."""
    result = _run_sql(cfg, query, commit=True)
    return f"Query executed successfully. Rows affected: {result.affected_rows}"


_query_slots = anyio.CapacityLimiter(MAX_CONCURRENT_QUERIES)


async def _run_blocking(function: Callable[[], T]) -> T:
    """Run blocking database work on a worker thread, so the server keeps answering.

    A cancelled request keeps its slot until the thread finishes, because pymssql
    cannot be interrupted.
    """
    return await anyio.to_thread.run_sync(function, limiter=_query_slots)


# --- Server ----------------------------------------------------------------


@dataclass
class AppContext:
    cfg: dict


@asynccontextmanager
async def app_lifespan(server: MCPServer) -> AsyncIterator[AppContext]:
    """Build and validate the DB config once at startup. No connection is held."""
    cfg = get_db_config()
    safe = cfg["server"] + (f":{cfg['port']}" if "port" in cfg else "")
    logger.info(
        f"Database config: {safe}/{cfg['database']} "
        f"as {cfg.get('user', 'Windows Auth')}"
    )
    yield AppContext(cfg=cfg)


mcp = MCPServer(
    "mssql_mcp_server",
    version=version("microsoft_sql_server_mcp"),
    lifespan=app_lifespan,
)

_READ_ANNOTATIONS = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True
)
_WRITE_ANNOTATIONS = ToolAnnotations(
    read_only_hint=False, destructive_hint=True, idempotent_hint=False
)


@mcp.tool(
    name=READ_TOOL,
    annotations=_READ_ANNOTATIONS,
    description=(
        "Execute a read-only SQL query (SELECT, CTEs, etc.) on the SQL Server. "
        "Runs inside a transaction that is rolled back afterwards. Never send a write "
        f"or a COMMIT here -- use {WRITE_TOOL} for data changes."
    ),
)
async def execute_sql_read(query: str, ctx: Context[AppContext, None]) -> CallToolResult:
    if not query or not query.strip():
        return CallToolResult(
            content=[TextContent(type="text", text="Query is required")], is_error=True
        )
    cfg = ctx.request_context.lifespan_context.cfg
    max_rows = int(os.getenv("MSSQL_MAX_ROWS", "1000"))
    try:
        text = await _run_blocking(lambda: _blocking_read(cfg, query, max_rows))
        return CallToolResult(content=[TextContent(type="text", text=text)])
    except (RuntimeError, ValueError) as exc:
        logger.info(f"{READ_TOOL} failed: {exc}")
        return CallToolResult(content=[TextContent(type="text", text=str(exc))], is_error=True)


@mcp.tool(
    name=WRITE_TOOL,
    annotations=_WRITE_ANNOTATIONS,
    description=(
        "Execute an INSERT/UPDATE/DELETE/DDL statement on the SQL Server. "
        "Only use when explicitly asked to modify data."
    ),
)
async def execute_sql_write(query: str, ctx: Context[AppContext, None]) -> CallToolResult:
    if not query or not query.strip():
        return CallToolResult(
            content=[TextContent(type="text", text="Query is required")], is_error=True
        )
    cfg = ctx.request_context.lifespan_context.cfg
    try:
        text = await _run_blocking(lambda: _blocking_write(cfg, query))
        return CallToolResult(content=[TextContent(type="text", text=text)])
    except (RuntimeError, ValueError) as exc:
        logger.info(f"{WRITE_TOOL} failed: {exc}")
        return CallToolResult(content=[TextContent(type="text", text=str(exc))], is_error=True)


@mcp.resource(
    "mssql://{table}/data",
    name="Table data",
    description="First 100 rows of a base table (CSV). Example: mssql://PGroup/data",
    mime_type="text/plain",
)
async def table_data(table: str) -> str:
    """Read the first 100 rows of a table.

    The high-level API has no dynamic list-resources hook, so this is a URI
    template rather than a browsable per-table list -- an LLM can enumerate tables
    with `SELECT ... FROM INFORMATION_SCHEMA.TABLES` via `execute_sql_read`.

    Resource-template functions don't receive a request context in mcp 2.x, so
    the config is read directly here rather than from the lifespan context.
    """
    safe_table = validate_table_name(table)
    cfg = get_db_config()
    return await _run_blocking(
        lambda: _blocking_read(cfg, f"SELECT TOP 100 * FROM {safe_table}", 100)
    )


def run_stdio() -> None:
    logger.info("Starting MSSQL MCP server (stdio)...")
    mcp.run(transport="stdio")


def run_http() -> None:
    host = os.getenv("MSSQL_MCP_HTTP_HOST", "127.0.0.1")
    port = int(os.getenv("MSSQL_MCP_HTTP_PORT", "3333"))
    logger.info(f"Starting MSSQL MCP server (stateless Streamable HTTP) on {host}:{port}/mcp ...")
    mcp.run(
        transport="streamable-http",
        host=host,
        port=port,
        stateless_http=True,
        json_response=True,
    )


if __name__ == "__main__":
    run_stdio()
