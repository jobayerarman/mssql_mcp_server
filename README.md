# Microsoft SQL Server MCP Server

[![PyPI](https://img.shields.io/pypi/v/microsoft_sql_server_mcp)](https://pypi.org/project/microsoft_sql_server_mcp/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

> This is a personal fork of [RichardHan/mssql_mcp_server](https://github.com/RichardHan/mssql_mcp_server) with the following changes:
> - Built on the **`mcp` 2.x `MCPServer` API** (pinned `mcp>=2.1,<3`); `pymssql` floor `2.5.0` (2.3.13 hangs when the connection drops during a query).
> - **Dual transport:** the default `mssql_mcp_server` entry point speaks **stdio** (unchanged); a second entry point `mssql_mcp_server-http` (or `MSSQL_MCP_TRANSPORT=http`) serves the **stateless Streamable HTTP** transport. See [Transports](#transports).
> - **Stateless by design:** every tool call opens and closes its own DB connection, so the process holds no cross-request state and any connection/process can restart with no recovery logic. Queries run on worker threads (up to 4 at once), so a slow query does not block the server.
> - The single `execute_sql` tool is split into **`execute_sql_read`** (read-only; runs in a transaction that is rolled back afterwards; a batch containing its own `COMMIT` is **not** blocked, so pair it with a least-privilege login) and **`execute_sql_write`** (INSERT/UPDATE/DELETE/DDL, commits normally). Both carry MCP tool annotations (`read_only_hint`/`destructive_hint`).
> - Result-vs-write classification uses `cursor.description` (the DB-API standard signal), so CTEs (`WITH ... SELECT`) return their rows correctly.
> - DB errors are returned as MCP tool errors (`is_error=True`) carrying the real message, not normal-looking text.
> - Results are capped at `MSSQL_MAX_ROWS` (default 1000) with a truncation note; CSV output uses proper quoting/escaping.
> - Added `MSSQL_QUERY_TIMEOUT` (default 30s) and `MSSQL_LOGIN_TIMEOUT` (default 15s); a timed-out query is reported as a timeout.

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
MSSQL_QUERY_TIMEOUT=30          # Per-query timeout, seconds (0 = unlimited)
MSSQL_LOGIN_TIMEOUT=15          # Connect/login timeout, seconds
MSSQL_MAX_ROWS=1000             # Row cap for execute_sql_read results
```

## Transports

### stdio (default)

The `mssql_mcp_server` command (and `python -m mssql_mcp_server`) speaks stdio — the
config shown above under *Quick Start* is unchanged.

### Stateless Streamable HTTP

Run `mssql_mcp_server-http`, or set `MSSQL_MCP_TRANSPORT=http` on the default command.
The server listens on `http://127.0.0.1:3333/mcp` (stateless, JSON responses — no
session id, no SSE stream).

```bash
MSSQL_MCP_HTTP_HOST=127.0.0.1   # bind host (default 127.0.0.1)
MSSQL_MCP_HTTP_PORT=3333        # bind port (default 3333)
```

Register the running endpoint with an MCP client, e.g.:

```bash
claude mcp add --transport http mssql-http http://127.0.0.1:3333/mcp
```

Each request opens and closes its own SQL Server connection, so the HTTP process is
safe to restart or run behind a load balancer.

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