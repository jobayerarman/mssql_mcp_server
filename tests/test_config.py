"""``get_db_config`` and ``validate_table_name``."""

import os
from unittest.mock import patch

import pytest

from mssql_mcp_server.server import get_db_config, validate_table_name


def _env(**overrides):
    base = {
        "MSSQL_USER": "testuser",
        "MSSQL_PASSWORD": "testpass",
        "MSSQL_DATABASE": "testdb",
    }
    base.update(overrides)
    return base


class TestGetDbConfig:
    def test_defaults(self):
        with patch.dict(os.environ, _env(), clear=True):
            cfg = get_db_config()
        assert cfg["server"] == "localhost"
        assert cfg["user"] == "testuser"
        assert cfg["password"] == "testpass"
        assert cfg["database"] == "testdb"
        assert cfg["port"] == 1433
        assert cfg["timeout"] == 30
        assert cfg["login_timeout"] == 15
        assert "encrypt" not in cfg  # never a bare kwarg; expressed via server string only

    def test_custom_server_and_port(self):
        with patch.dict(os.environ, _env(MSSQL_SERVER="db.example.com", MSSQL_PORT="14330"), clear=True):
            cfg = get_db_config()
        assert cfg["server"] == "db.example.com"
        assert cfg["port"] == 14330

    def test_invalid_port_falls_back_to_default(self):
        with patch.dict(os.environ, _env(MSSQL_PORT="not-a-number"), clear=True):
            cfg = get_db_config()
        assert cfg["port"] == 1433  # regression: old code left the bad string in place

    def test_invalid_timeouts_fall_back(self):
        with patch.dict(
            os.environ,
            _env(MSSQL_QUERY_TIMEOUT="x", MSSQL_LOGIN_TIMEOUT="y"),
            clear=True,
        ):
            cfg = get_db_config()
        assert cfg["timeout"] == 30
        assert cfg["login_timeout"] == 15

    def test_custom_login_timeout(self):
        with patch.dict(os.environ, _env(MSSQL_LOGIN_TIMEOUT="5"), clear=True):
            cfg = get_db_config()
        assert cfg["login_timeout"] == 5

    def test_azure_sql_sets_tds_and_encrypt_string(self):
        with patch.dict(
            os.environ, _env(MSSQL_SERVER="myserver.database.windows.net"), clear=True
        ):
            cfg = get_db_config()
        assert cfg["tds_version"] == "7.4"
        assert cfg["server"].endswith(";Encrypt=yes;TrustServerCertificate=no")

    def test_non_azure_encrypt_opt_in(self):
        with patch.dict(os.environ, _env(MSSQL_ENCRYPT="true"), clear=True):
            cfg = get_db_config()
        assert cfg["tds_version"] == "7.4"
        assert cfg["server"].endswith(";Encrypt=yes;TrustServerCertificate=yes")

    def test_non_azure_encrypt_default_off(self):
        with patch.dict(os.environ, _env(), clear=True):
            cfg = get_db_config()
        assert "tds_version" not in cfg
        assert ";Encrypt=" not in cfg["server"]

    def test_localdb_conversion(self):
        with patch.dict(
            os.environ,
            {
                "MSSQL_SERVER": "(localdb)\\MSSQLLocalDB",
                "MSSQL_DATABASE": "testdb",
                "MSSQL_WINDOWS_AUTH": "true",
            },
            clear=True,
        ):
            cfg = get_db_config()
        assert cfg["server"] == ".\\MSSQLLocalDB"

    def test_windows_auth_drops_credentials(self):
        with patch.dict(
            os.environ,
            {"MSSQL_DATABASE": "testdb", "MSSQL_WINDOWS_AUTH": "true"},
            clear=True,
        ):
            cfg = get_db_config()
        assert "user" not in cfg
        assert "password" not in cfg

    def test_missing_sql_auth_config_raises(self):
        with patch.dict(os.environ, {"MSSQL_SERVER": "localhost"}, clear=True), pytest.raises(
            ValueError, match="Missing required database configuration"
        ):
            get_db_config()

    def test_missing_database_windows_auth_raises(self):
        with patch.dict(os.environ, {"MSSQL_WINDOWS_AUTH": "true"}, clear=True), pytest.raises(
            ValueError, match="Missing required database configuration"
        ):
            get_db_config()


class TestValidateTableName:
    @pytest.mark.parametrize(
        "name,expected",
        [
            ("users", "[users]"),
            ("my_table_123", "[my_table_123]"),
            ("dbo.users", "[dbo].[users]"),
        ],
    )
    def test_valid(self, name, expected):
        assert validate_table_name(name) == expected

    @pytest.mark.parametrize(
        "name",
        [
            "users; DROP TABLE users",
            "users' OR '1'='1",
            "users--",
            "users/*x*/",
            'users"',
            "schema.name.table",
            "user@table",
            "",
            ".",
            "..",
        ],
    )
    def test_invalid(self, name):
        with pytest.raises(ValueError, match="Invalid table name"):
            validate_table_name(name)
