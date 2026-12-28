"""MS SQL Server MCP server package."""

import os

from . import server


def main() -> None:
    """Console-script entry point.

    Defaults to the stdio transport (unchanged Claude Code / uvx registration).
    Set ``MSSQL_MCP_TRANSPORT=http`` to run the stateless Streamable HTTP transport
    instead, or use the dedicated ``mssql_mcp_server-http`` script.
    """
    transport = os.getenv("MSSQL_MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        server.run_http()
    else:
        server.run_stdio()


def main_http() -> None:
    """Console-script entry point that always runs the stateless Streamable HTTP transport."""
    server.run_http()


__all__ = ["main", "main_http", "server"]
