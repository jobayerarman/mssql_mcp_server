import asyncio
import csv
import io
import logging
import os
import re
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
    logger.info(f"MSSQL_SERVER environment variable: {os.getenv('MSSQL_SERVER', 'NOT SET')}")
    logger.info(f"Using server: {server}")

    # Handle LocalDB connections (Issue #6)
    # LocalDB format: (localdb)\instancename
    if server.startswith("(localdb)\\"):
        # For LocalDB, pymssql needs special formatting
        # Convert (localdb)\MSSQLLocalDB to localhost\MSSQLLocalDB with dynamic port
        instance_name = server.replace("(localdb)\\", "")
        server = f".\\{instance_name}"
        logger.info(f"Detected LocalDB connection, converted to: {server}")

    config = {
        "server": server,
        "user": os.getenv("MSSQL_USER"),
        "password": os.getenv("MSSQL_PASSWORD"),
        "database": os.getenv("MSSQL_DATABASE"),
        "port": os.getenv("MSSQL_PORT", "1433"),  # Default MSSQL port
    }
    # Port support (Issue #8)
    port = os.getenv("MSSQL_PORT")
    if port:
        try:
            config["port"] = int(port)
        except ValueError:
            logger.warning(f"Invalid MSSQL_PORT value: {port}. Using default port.")

    # Query timeout in seconds; 0 = unlimited, matching pymssql's own default semantics
    timeout_str = os.getenv("MSSQL_QUERY_TIMEOUT", "30")
    try:
        config["timeout"] = int(timeout_str)
    except ValueError:
        logger.warning(f"Invalid MSSQL_QUERY_TIMEOUT value: {timeout_str}. Using default (30s).")
        config["timeout"] = 30

    # Encryption settings for Azure SQL (Issue #11)
    # Check if we're connecting to Azure SQL
    if config["server"] and ".database.windows.net" in config["server"]:
        config["tds_version"] = "7.4"  # Required for Azure SQL
        # Azure SQL requires encryption - use connection string format for pymssql 2.3+
        # This improves upon TDS-only approach by being more explicit
        if os.getenv("MSSQL_ENCRYPT", "true").lower() == "true":
            config["server"] += ";Encrypt=yes;TrustServerCertificate=no"
    else:
        # For non-Azure connections, respect the MSSQL_ENCRYPT setting
        # Use connection string format in addition to TDS version for better compatibility
        encrypt_str = os.getenv("MSSQL_ENCRYPT", "false")
        if encrypt_str.lower() == "true":
            config["tds_version"] = "7.4"  # Keep existing TDS approach
            config["server"] += ";Encrypt=yes;TrustServerCertificate=yes"  # Add explicit setting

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
        logger.info("Using Windows Authentication")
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


# --- Connection lifecycle -----------------------------------------------
#
# A stdio MCP server handles one request at a time, so a single lazily-created
# connection (reused across calls, reconnected on failure) is sufficient --
# no pooling needed. Reconnecting on every call was costing a full TCP+login
# round trip per query.

_connection: "pymssql.Connection | None" = None


def get_connection():
    global _connection
    if _connection is None:
        _connection = pymssql.connect(**get_db_config())
    return _connection


def reset_connection():
    global _connection
    _connection = pymssql.connect(**get_db_config())
    return _connection


def _safe_rollback(conn) -> None:
    try:
        conn.rollback()
    except pymssql.Error:
        pass


def run_query_with_retry(query: str):
    """Execute a read-only query against the shared connection, transparently
    reconnecting once if the cached connection has gone stale. Safe to retry
    automatically because reads have no side effects."""
    last_error: pymssql.Error | None = None
    for attempt in (1, 2):
        conn = get_connection()
        cursor = conn.cursor()
        try:
            cursor.execute(query)
            return conn, cursor
        except pymssql.Error as e:
            last_error = e
            _safe_rollback(conn)
            reset_connection()
    raise last_error


def run_write(query: str):
    """Execute a write statement against the shared connection. Deliberately
    NOT auto-retried: if execute() fails after the statement partially reached
    the server (e.g. a network blip), blindly retrying could double-execute
    the write. On failure the stale connection is dropped so the *next* call
    (a fresh, explicit invocation) gets a clean connection."""
    conn = get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(query)
        return conn, cursor
    except pymssql.Error:
        _safe_rollback(conn)
        reset_connection()
        raise


# Initialize server
app = Server("mssql_mcp_server")


@app.list_resources()
async def list_resources() -> list[Resource]:
    """List SQL Server tables as resources."""
    try:
        conn, cursor = run_query_with_retry("""
            SELECT TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
        """)
        tables = cursor.fetchall()
        logger.info(f"Found tables: {tables}")
        cursor.close()
        _safe_rollback(conn)

        return [
            Resource(
                uri=f"mssql://{table[0]}/data",
                name=f"Table: {table[0]}",
                mimeType="text/plain",
                description=f"Data in table: {table[0]}"
            )
            for table in tables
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

    try:
        # Use TOP 100 for MSSQL (equivalent to LIMIT in MySQL)
        conn, cursor = run_query_with_retry(f"SELECT TOP 100 * FROM {safe_table}")
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        cursor.close()
        _safe_rollback(conn)
        return rows_to_csv(columns, rows)
    except pymssql.Error as e:
        logger.error(f"Database error reading resource {uri}: {str(e)}")
        raise RuntimeError(f"Database error: {str(e)}") from e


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
                "Runs inside a transaction that is always rolled back, so a write statement "
                "sent here has no persisted effect -- use " + WRITE_TOOL + " for data changes."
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
    conn, cursor = run_query_with_retry(query)
    try:
        if cursor.description is None:
            # No result set -- this was a write/DDL statement, not a read.
            # The transaction is rolled back below, so nothing was persisted.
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
        return [TextContent(type="text", text=text)]
    finally:
        _safe_rollback(conn)
        cursor.close()


async def _execute_write(query: str) -> list[TextContent]:
    conn, cursor = run_write(query)
    try:
        conn.commit()
        affected_rows = cursor.rowcount
        return [TextContent(type="text", text=f"Query executed successfully. Rows affected: {affected_rows}")]
    except pymssql.Error:
        _safe_rollback(conn)
        raise
    finally:
        cursor.close()


@app.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    """Execute SQL commands."""
    logger.info(f"Calling tool: {name} with arguments: {arguments}")

    query = arguments.get("query")
    if not query:
        raise ValueError("Query is required")

    if name == READ_TOOL:
        return await _execute_read(query)
    elif name == WRITE_TOOL:
        return await _execute_write(query)
    else:
        raise ValueError(f"Unknown tool: {name}")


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