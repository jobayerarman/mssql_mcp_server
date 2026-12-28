# Microsoft SQL Server MCP Server

[![PyPI](https://img.shields.io/pypi/v/microsoft_sql_server_mcp)](https://pypi.org/project/microsoft_sql_server_mcp/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

> This is a personal fork of [RichardHan/mssql_mcp_server](https://github.com/RichardHan/mssql_mcp_server) with the following changes:
> - `mcp` pinned to `>=1.0.0,<2.0.0` (upstream was unpinned and would break on the next `mcp` 2.x release) and `pymssql` floor raised to `2.5.0` (2.3.13 hangs when the connection drops during a query).
> - The single `execute_sql` tool is split into **`execute_sql_read`** (read-only; runs in a transaction that is rolled back afterwards; a batch containing its own `COMMIT` is **not** blocked, so pair it with a least-privilege login) and **`execute_sql_write`** (INSERT/UPDATE/DELETE/DDL, commits normally). Both carry MCP tool annotations (`readOnlyHint`/`destructiveHint`) so clients can distinguish them.
> - Query result classification now uses `cursor.description` (the DB-API standard signal) instead of sniffing the first keyword of the query text, so CTEs (`WITH ... SELECT`) return their rows correctly instead of being misread as a write.
> - Uncaught query errors now propagate as real MCP tool errors (`isError=True`) instead of being returned as normal-looking text.
> - Results are capped at `MSSQL_MAX_ROWS` (default 1000) with a truncation note, and CSV output uses proper quoting/escaping (was a naive comma-join with no handling of embedded commas/NULL).
> - Added `MSSQL_QUERY_TIMEOUT` (default 30s) and `MSSQL_LOGIN_TIMEOUT` (default 15s); a timed-out query is reported as a timeout.
> - Every call opens and closes its own DB connection on a worker thread (up to 4 at once), so a timeout or a dropped connection affects only that call and a slow query does not block the server.

<a href="https://glama.ai/mcp/servers/29cpe19k30">
  <img width="380" height="200" src="https://glama.ai/mcp/servers/29cpe19k30/badge" alt="Microsoft SQL Server MCP server" />
</a>

A Model Context Protocol (MCP) server for secure SQL Server database access through Claude Desktop.

## Features

- 🔍 List database tables
- 📊 Execute SQL queries (SELECT, INSERT, UPDATE, DELETE)
- 🔐 Multiple authentication methods (SQL, Windows, Azure AD)
- 🏢 LocalDB and Azure SQL support
- 🔌 Custom port configuration

## Quick Start

### Install with Claude Desktop

Add to your `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "mssql": {
      "command": "uvx",
      "args": ["microsoft_sql_server_mcp"],
      "env": {
        "MSSQL_SERVER": "localhost",
        "MSSQL_DATABASE": "your_database",
        "MSSQL_USER": "your_username",
        "MSSQL_PASSWORD": "your_password"
      }
    }
  }
}
```

## Configuration

### Basic SQL Authentication
```bash
MSSQL_SERVER=localhost          # Required
MSSQL_DATABASE=your_database    # Required
MSSQL_USER=your_username        # Required for SQL auth
MSSQL_PASSWORD=your_password    # Required for SQL auth
```

### Windows Authentication
```bash
MSSQL_SERVER=localhost
MSSQL_DATABASE=your_database
MSSQL_WINDOWS_AUTH=true         # Use Windows credentials
```

### Azure SQL Database
```bash
MSSQL_SERVER=your-server.database.windows.net
MSSQL_DATABASE=your_database
MSSQL_USER=your_username
MSSQL_PASSWORD=your_password
# Encryption is automatic for Azure
```

### Optional Settings
```bash
MSSQL_PORT=1433                 # Custom port (default: 1433)
MSSQL_ENCRYPT=true              # Force encryption (pymssql `encryption=require`)
MSSQL_QUERY_TIMEOUT=30          # Seconds before a query is stopped; 0 = no limit (default: 30)
MSSQL_LOGIN_TIMEOUT=15          # Seconds to wait for a connection (default: 15)
MSSQL_MAX_ROWS=1000             # Rows returned per query (default: 1000)
```

## Alternative Installation Methods

### Using pip
```bash
pip install microsoft_sql_server_mcp
```

Then in `claude_desktop_config.json`:
```json
{
  "mcpServers": {
    "mssql": {
      "command": "python",
      "args": ["-m", "mssql_mcp_server"],
      "env": { ... }
    }
  }
}
```

### Development
```bash
git clone https://github.com/RichardHan/mssql_mcp_server.git
cd mssql_mcp_server
pip install -e .
```

## Security

- Create a dedicated SQL user with minimal permissions
- Never use admin/sa accounts
- Use Windows Authentication when possible
- Enable encryption for sensitive data

## License

MIT