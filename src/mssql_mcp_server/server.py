"""MS SQL Server MCP server.

Rewritten on the `mcp` 2.x high-level ``MCPServer`` API with a **stateless** design:
every tool call opens and closes its own ``pymssql`` connection, so the process holds
no cross-request state and any connection/process can be restarted with no recovery
logic. The blocking ``pymssql`` calls run on a worker thread so concurrent
Streamable-HTTP requests proceed in parallel.

Two entry points share this module (see ``__init__.py``):
  * ``mssql_mcp_server``        -- stdio transport (default; unchanged registration)
  * ``mssql_mcp_server-http``   -- stateless Streamable HTTP transport
"""

import csv
import io
import logging
import os
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import anyio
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
    logger.info(f"MSSQL_SERVER environment variable: {os.getenv('MSSQL_SERVER', 'NOT SET')}")
    logger.info(f"Using server: {server}")

    # LocalDB: (localdb)\instance -> .\instance
    if server.startswith("(localdb)\\"):
        instance_name = server.replace("(localdb)\\", "")
        server = f".\\{instance_name}"
        logger.info(f"Detected LocalDB connection, converted to: {server}")

    config: dict = {
        "server": server,
        "user": os.getenv("MSSQL_USER"),
        "password": os.getenv("MSSQL_PASSWORD"),
        "database": os.getenv("MSSQL_DATABASE"),
        "port": 1433,
    }

    # Port (Issue #8) -- reset to the default on an unparseable value (bug fix: the
    # old code left the invalid string in place).
    port = os.getenv("MSSQL_PORT")
    if port:
        try:
            config["port"] = int(port)
        except ValueError:
            logger.warning(f"Invalid MSSQL_PORT value: {port!r}. Using default port 1433.")
            config["port"] = 1433

    # Query timeout in seconds; 0 = unlimited (pymssql semantics).
    timeout_str = os.getenv("MSSQL_QUERY_TIMEOUT", "30")
    try:
        config["timeout"] = int(timeout_str)
    except ValueError:
        logger.warning(f"Invalid MSSQL_QUERY_TIMEOUT value: {timeout_str!r}. Using default (30s).")
        config["timeout"] = 30

    # Login timeout -- with per-request connects, an unreachable server would
    # otherwise hang ~60s (pymssql default) on *every* call.
    login_timeout_str = os.getenv("MSSQL_LOGIN_TIMEOUT", "15")
    try:
        config["login_timeout"] = int(login_timeout_str)
    except ValueError:
        logger.warning(
            f"Invalid MSSQL_LOGIN_TIMEOUT value: {login_timeout_str!r}. Using default (15s)."
        )
        config["login_timeout"] = 15

    # Encryption / Azure SQL (Issues #11, #28)
    if config["server"] and ".database.windows.net" in config["server"]:
        config["tds_version"] = "7.4"  # required for Azure SQL
        if os.getenv("MSSQL_ENCRYPT", "true").lower() == "true":
            config["server"] += ";Encrypt=yes;TrustServerCertificate=no"
    else:
        if os.getenv("MSSQL_ENCRYPT", "false").lower() == "true":
            config["tds_version"] = "7.4"
            config["server"] += ";Encrypt=yes;TrustServerCertificate=yes"

    # Windows Authentication (Issue #7)
    if os.getenv("MSSQL_WINDOWS_AUTH", "false").lower() == "true":
        if not config["database"]:
            logger.error("MSSQL_DATABASE is required")
            raise ValueError("Missing required database configuration")
        config.pop("user", None)
        config.pop("password", None)
        logger.info("Using Windows Authentication")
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
# Each call opens its own connection and closes it in `finally`. No module-level
# connection, no pool, no lock, no stale-connection retry: a fresh connect every
# time means there is nothing to go stale, and concurrent requests never share a
# cursor. The connect cost (a TCP + login round trip per query) is the price of
# holding zero cross-request state.


def _blocking_read(cfg: dict, query: str, max_rows: int) -> str:
    """Run a read-only query. Always rolled back -- a write/DDL statement sent
    here has no persisted effect."""
    conn = pymssql.connect(**cfg)
    try:
        cursor = conn.cursor()
        cursor.execute(query)
        if cursor.description is None:
            raise RuntimeError(
                f"{READ_TOOL} is read-only and this statement returned no result set "
                f"-- nothing was persisted. Use {WRITE_TOOL} for data changes."
            )
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        text = rows_to_csv(columns, rows[:max_rows])
        if len(rows) > max_rows:
            text += (
                f"\n... [truncated: showing {max_rows} of {len(rows)} rows "
                f"-- narrow your query with TOP/WHERE to see more]"
            )
        return text
    finally:
        try:
            conn.rollback()
        except pymssql.Error:
            pass
        conn.close()


def _blocking_write(cfg: dict, query: str) -> str:
    """Run an INSERT/UPDATE/DELETE/DDL statement and commit. Never auto-retried:
    a network blip after the statement reached the server could otherwise cause a
    double-execute."""
    conn = pymssql.connect(**cfg)
    try:
        cursor = conn.cursor()
        cursor.execute(query)
        conn.commit()
        return f"Query executed successfully. Rows affected: {cursor.rowcount}"
    except pymssql.Error:
        try:
            conn.rollback()
        except pymssql.Error:
            pass
        raise
    finally:
        conn.close()


# --- Server ----------------------------------------------------------------


@dataclass
class AppContext:
    cfg: dict


@asynccontextmanager
async def app_lifespan(server: MCPServer) -> AsyncIterator[AppContext]:
    """Build and validate the DB config once at startup. No connection is held."""
    cfg = get_db_config()
    safe = cfg["server"].split(";", 1)[0]
    logger.info(
        f"Database config: {safe}:{cfg['port']}/{cfg['database']} "
        f"as {cfg.get('user', 'Windows Auth')}"
    )
    yield AppContext(cfg=cfg)


mcp = MCPServer("mssql_mcp_server", lifespan=app_lifespan)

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
        "Runs inside a transaction that is always rolled back, so a write statement "
        f"sent here has no persisted effect -- use {WRITE_TOOL} for data changes."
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
        text = await anyio.to_thread.run_sync(_blocking_read, cfg, query, max_rows)
        return CallToolResult(content=[TextContent(type="text", text=text)])
    except (pymssql.Error, RuntimeError, ValueError) as exc:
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
        text = await anyio.to_thread.run_sync(_blocking_write, cfg, query)
        return CallToolResult(content=[TextContent(type="text", text=text)])
    except (pymssql.Error, ValueError) as exc:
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
    return await anyio.to_thread.run_sync(
        _blocking_read, cfg, f"SELECT TOP 100 * FROM {safe_table}", 100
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
