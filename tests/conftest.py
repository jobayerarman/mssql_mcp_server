"""Shared test fixtures.

The suite is offline: no test needs a live SQL Server. Tests that exercise the
DB path either patch ``pymssql.connect`` or rely on a fast connect failure
(``MSSQL_LOGIN_TIMEOUT`` is forced low below).
"""


import pytest

_REQUIRED_ENV = {
    "MSSQL_SERVER": "127.0.0.1",
    "MSSQL_USER": "sa",
    "MSSQL_PASSWORD": "unused-in-offline-tests",
    "MSSQL_DATABASE": "tempdb",
    "MSSQL_LOGIN_TIMEOUT": "2",
    "MSSQL_QUERY_TIMEOUT": "2",
}


@pytest.fixture(autouse=True)
def _base_env(monkeypatch):
    """Provide the minimum config so ``get_db_config`` / the lifespan don't raise.

    Individual config tests override this with their own ``monkeypatch`` /
    ``patch.dict(clear=True)``.
    """
    for key, value in _REQUIRED_ENV.items():
        monkeypatch.setenv(key, value)
    # Never let a real ambient value leak in.
    for key in ("MSSQL_PORT", "MSSQL_ENCRYPT", "MSSQL_WINDOWS_AUTH", "MSSQL_MAX_ROWS"):
        monkeypatch.delenv(key, raising=False)
    yield
