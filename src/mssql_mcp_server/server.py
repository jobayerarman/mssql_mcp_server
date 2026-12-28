import asyncio
import contextlib
import csv
import io
import logging
import os
import re
from collections.abc import Callable
from typing import NamedTuple, TypeVar

import anyio
import anyio.to_thread
import pymssql
from mcp.server import Server
from mcp.types import Resource, Tool, TextContent, ToolAnnotations
from pydantic import AnyUrl

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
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
    """Validate and escape table name to prevent SQL injection."""
    # Allow only alphanumeric, underscore, and dot (for schema.table)
    if not re.match(r'^[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+)?$', table_name):
        raise ValueError(f"Invalid table name: {table_name}")

    # Split schema and table if present
    parts = table_name.split('.')
    if len(parts) == 2:
        # Escape both schema and table name
        return f"[{parts[0]}].[{parts[1]}]"
    else:
        # Just table name
        return f"[{table_name}]"


def get_db_config():
    """Get database configuration from environment variables."""
    # Basic configuration
    server = os.getenv("MSSQL_SERVER", "localhost")

    # Handle LocalDB connections (Issue #6)
    # LocalDB format: (localdb)\instancename
    if server.startswith("(localdb)\\"):
        # For LocalDB, pymssql needs special formatting
        # Convert (localdb)\MSSQLLocalDB to localhost\MSSQLLocalDB with dynamic port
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

    # Windows Authentication support (Issue #7)
    use_windows_auth = os.getenv("MSSQL_WINDOWS_AUTH", "false").lower() == "true"

    if use_windows_auth:
        # For Windows authentication, user and password are not required
        if not config["database"]:
            logger.error("MSSQL_DATABASE is required")
            raise ValueError("Missing required database configuration")
        # Remove user and password for Windows auth
        config.pop("user", None)
        config.pop("password", None)
        logger.debug("Using Windows Authentication")
    else:
        # SQL Authentication - user and password are required
        if not all([config["user"], config["password"], config["database"]]):
            logger.error("Missing required database configuration. Please check environment variables:")
            logger.error("MSSQL_USER, MSSQL_PASSWORD, and MSSQL_DATABASE are required")
            raise ValueError("Missing required database configuration")

    return config


def rows_to_csv(columns: list[str], rows: list[tuple]) -> str:
    """Format query results as CSV, with proper quoting/escaping of embedded
    commas, quotes and newlines (NULL becomes an empty field, not the text "None")."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(columns)
    for row in rows:
        writer.writerow("" if v is None else v for v in row)
    return buf.getvalue().rstrip("\n")


# --- Database access ------------------------------------------------------
#
# Every call opens and closes its own connection. A connection kept between
# calls dies after a query timeout or a long idle period, and pymssql then
# raises exceptions outside its public pymssql.Error hierarchy, which left the
# server stuck on "Not connected to any MS SQL server" until it was restarted.
# A login per call is the price of having no connection that can go stale.


class QueryResult(NamedTuple):
    columns: list[str] | None  # None when the statement returned no result set
    rows: list[tuple]
    affected_rows: int


def run_sql(query: str, *, commit: bool) -> QueryResult:
    """Run one query on its own connection. Blocks, so call it through run_blocking().

    Without commit, closing the connection rolls the transaction back. Nothing is
    retried: a write whose connection dropped may already have reached the server.
    """
    config = get_db_config()
    try:
        conn = pymssql.connect(**config)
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
                f"Query timed out after {config['timeout']} seconds. {advice}"
            ) from e
        raise RuntimeError(f"Database error: {message}") from e
    finally:
        with contextlib.suppress(Exception):
            conn.close()


_query_slots = anyio.CapacityLimiter(MAX_CONCURRENT_QUERIES)


async def run_blocking(function: Callable[[], T]) -> T:
    """Run blocking database work on a worker thread, so the server keeps answering.

    A cancelled request keeps its slot until the thread finishes, because pymssql
    cannot be interrupted.
    """
    return await anyio.to_thread.run_sync(function, limiter=_query_slots)


# Initialize server
app = Server("mssql_mcp_server")


@app.list_resources()
async def list_resources() -> list[Resource]:
    """List SQL Server tables as resources."""
    try:
        result = await run_blocking(lambda: run_sql("""
            SELECT TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
        """, commit=False))
        logger.info(f"Found {len(result.rows)} tables")

        return [
            Resource(
                uri=AnyUrl(f"mssql://{table[0]}/data"),
                name=f"Table: {table[0]}",
                mimeType="text/plain",
                description=f"Data in table: {table[0]}"
            )
            for table in result.rows
        ]
    except Exception as e:
        logger.error(f"Failed to list resources: {str(e)}")
        return []


@app.read_resource()
async def read_resource(uri: AnyUrl) -> str:
    """Read table contents."""
    uri_str = str(uri)
    logger.info(f"Reading resource: {uri_str}")

    if not uri_str.startswith("mssql://"):
        raise ValueError(f"Invalid URI scheme: {uri_str}")

    table = uri_str[8:].split('/')[0]
    safe_table = validate_table_name(table)

    # Use TOP 100 for MSSQL (equivalent to LIMIT in MySQL)
    result = await run_blocking(
        lambda: run_sql(f"SELECT TOP 100 * FROM {safe_table}", commit=False)
    )
    return rows_to_csv(result.columns or [], result.rows)


@app.list_tools()
async def list_tools() -> list[Tool]:
    """List available SQL Server tools."""
    input_schema = {
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "description": "The SQL query to execute"
            }
        },
        "required": ["query"]
    }
    return [
        Tool(
            name=READ_TOOL,
            description=(
                "Execute a read-only SQL query (SELECT, CTEs, etc.) on the SQL Server. "
                "Runs inside a transaction that is rolled back afterwards. Never send a write "
                "or a COMMIT here -- use " + WRITE_TOOL + " for data changes."
            ),
            inputSchema=input_schema,
            annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True),
        ),
        Tool(
            name=WRITE_TOOL,
            description="Execute an INSERT/UPDATE/DELETE/DDL statement on the SQL Server. Only use when explicitly asked to modify data.",
            inputSchema=input_schema,
            annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False),
        ),
    ]


async def _execute_read(query: str) -> list[TextContent]:
    max_rows = int(os.getenv("MSSQL_MAX_ROWS", "1000"))
    result = await run_blocking(lambda: run_sql(query, commit=False))
    if result.columns is None:
        # No result set -- this was a write/DDL statement, not a read.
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
    return [TextContent(type="text", text=text)]


async def _execute_write(query: str) -> list[TextContent]:
    result = await run_blocking(lambda: run_sql(query, commit=True))
    return [
        TextContent(
            type="text",
            text=f"Query executed successfully. Rows affected: {result.affected_rows}",
        )
    ]


@app.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    """Execute SQL commands."""
    logger.info(f"Calling tool: {name} with arguments: {arguments}")

    if name not in (READ_TOOL, WRITE_TOOL):
        raise ValueError(f"Unknown tool: {name}")

    query = arguments.get("query")
    if not isinstance(query, str) or not query.strip():
        raise ValueError("Query is required")

    if name == READ_TOOL:
        return await _execute_read(query)
    return await _execute_write(query)


async def main():
    """Main entry point to run the MCP server."""
    from mcp.server.stdio import stdio_server

    logger.info("Starting MSSQL MCP server...")
    config = get_db_config()
    # Log connection info without exposing sensitive data
    server_info = config['server']
    if 'port' in config:
        server_info += f":{config['port']}"
    user_info = config.get('user', 'Windows Auth')
    logger.info(f"Database config: {server_info}/{config['database']} as {user_info}")

    async with stdio_server() as (read_stream, write_stream):
        try:
            await app.run(
                read_stream,
                write_stream,
                app.create_initialization_options()
            )
        except Exception as e:
            logger.error(f"Server error: {str(e)}", exc_info=True)
            raise

if __name__ == "__main__":
    asyncio.run(main())