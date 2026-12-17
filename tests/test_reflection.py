from __future__ import annotations

import pytest
from sqlalchemy.dialects import registry

from linked_sqlserver_dialect.base import LinkedMSDialect
from linked_sqlserver_dialect.pyodbc import LinkedMSDialect_pyodbc


def test_registry_registers_linked_mssql_pyodbc():
    # our package registers it on import, but registering twice is harmless
    registry.register(
        "linked_mssql.pyodbc",
        "linked_sqlserver_dialect.pyodbc",
        "LinkedMSDialect_pyodbc",
    )
    cls = registry.load("linked_mssql.pyodbc")
    assert cls is LinkedMSDialect_pyodbc


def test_requires_linked_server_and_database():
    d = LinkedMSDialect()
    with pytest.raises(ValueError):
        d._require_cfg()  # noqa: SLF001


def test_get_table_names_uses_default_schema_when_none():
    from tests.conftest import FakeConnection

    d = LinkedMSDialect(linked_server="LS", database="DB", schema="dbo")
    sql = (
        "SELECT TABLE_NAME "
        "FROM [LS].[DB].[INFORMATION_SCHEMA].[TABLES] "
        "WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = :schema ORDER BY TABLE_NAME"
    )
    conn = FakeConnection(rows_by_sql={sql: [("t1",), ("t2",)]})

    assert d.get_table_names(conn) == ["t1", "t2"]
    assert conn.calls == [(sql, {"schema": "dbo"})]


def test_get_table_names_overrides_schema():
    from tests.conftest import FakeConnection

    d = LinkedMSDialect(linked_server="LS", database="DB", schema="dbo")
    sql = (
        "SELECT TABLE_NAME "
        "FROM [LS].[DB].[INFORMATION_SCHEMA].[TABLES] "
        "WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = :schema ORDER BY TABLE_NAME"
    )
    conn = FakeConnection(rows_by_sql={sql: [("t3",)]})

    assert d.get_table_names(conn, schema="sales") == ["t3"]
    assert conn.calls == [(sql, {"schema": "sales"})]


def test_get_columns_filters_schema_and_maps_types():
    from tests.conftest import FakeConnection
    from sqlalchemy.sql import sqltypes

    d = LinkedMSDialect(linked_server="LS", database="DB", schema="dbo")
    sql = (
        "SELECT "
        "COLUMN_NAME, DATA_TYPE, "
        "CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, "
        "DATETIME_PRECISION, "
        "IS_NULLABLE, COLUMN_DEFAULT "
        "FROM [LS].[DB].[INFORMATION_SCHEMA].[COLUMNS] "
        "WHERE TABLE_NAME = :table_name AND TABLE_SCHEMA = :schema ORDER BY ORDINAL_POSITION"
    )
    conn = FakeConnection(
        mappings_by_sql={
            sql: [
                {
                    "COLUMN_NAME": "id",
                    "DATA_TYPE": "int",
                    "CHARACTER_MAXIMUM_LENGTH": None,
                    "NUMERIC_PRECISION": None,
                    "NUMERIC_SCALE": None,
                    "DATETIME_PRECISION": None,
                    "IS_NULLABLE": "NO",
                    "COLUMN_DEFAULT": None,
                },
                {
                    "COLUMN_NAME": "name",
                    "DATA_TYPE": "nvarchar",
                    "CHARACTER_MAXIMUM_LENGTH": 50,
                    "NUMERIC_PRECISION": None,
                    "NUMERIC_SCALE": None,
                    "DATETIME_PRECISION": None,
                    "IS_NULLABLE": "YES",
                    "COLUMN_DEFAULT": None,
                },
            ]
        }
    )

    cols = d.get_columns(conn, "users")
    assert [c["name"] for c in cols] == ["id", "name"]
    assert cols[0]["nullable"] is False
    assert cols[1]["nullable"] is True
    assert isinstance(cols[0]["type"], sqltypes.Integer)
    assert getattr(cols[1]["type"], "length", None) == 50
    assert conn.calls == [(sql, {"table_name": "users", "schema": "dbo"})]


def test_get_view_names_filters_schema():
    from tests.conftest import FakeConnection

    d = LinkedMSDialect(linked_server="LS", database="DB", schema="dbo")
    sql = (
        "SELECT TABLE_NAME FROM [LS].[DB].[INFORMATION_SCHEMA].[VIEWS] "
        "WHERE 1=1 AND TABLE_SCHEMA = :schema ORDER BY TABLE_NAME"
    )
    conn = FakeConnection(rows_by_sql={sql: [("v1",), ("v2",)]})

    assert d.get_view_names(conn) == ["v1", "v2"]
    assert conn.calls == [(sql, {"schema": "dbo"})]


@pytest.mark.parametrize("rows, expected", [
    ([("CREATE VIEW v AS SELECT 1 AS id",)], "CREATE VIEW v AS SELECT 1 AS id"),
    ([(None,)], None),
    ([], None),
])
def test_get_view_definition(rows, expected):
    from tests.conftest import FakeConnection

    d = LinkedMSDialect(linked_server="LS", database="DB", schema="dbo")
    sql = (
        "SELECT VIEW_DEFINITION FROM [LS].[DB].[INFORMATION_SCHEMA].[VIEWS] "
        "WHERE TABLE_NAME = :view_name AND TABLE_SCHEMA = :schema"
    )
    conn = FakeConnection(rows_by_sql={sql: rows})
    assert d.get_view_definition(conn, "v") == expected
    assert conn.calls == [(sql, {"view_name": "v", "schema": "dbo"})]


def test_get_pk_constraint_from_information_schema():
    from tests.conftest import FakeConnection

    d = LinkedMSDialect(linked_server="LS", database="DB", schema="dbo")
    sql = (
        "SELECT kcu.COLUMN_NAME, tc.CONSTRAINT_NAME "
        "FROM [LS].[DB].[INFORMATION_SCHEMA].[TABLE_CONSTRAINTS] tc "
        "JOIN [LS].[DB].[INFORMATION_SCHEMA].[KEY_COLUMN_USAGE] kcu "
        "  ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME "
        " AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA "
        " AND tc.TABLE_NAME = kcu.TABLE_NAME "
        "WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' "
        "  AND tc.TABLE_NAME = :table_name AND tc.TABLE_SCHEMA = :schema ORDER BY kcu.ORDINAL_POSITION"
    )
    conn = FakeConnection(rows_by_sql={sql: [("id", "PK_users"), ("tenant_id", "PK_users")]})

    pk = d.get_pk_constraint(conn, "users")
    assert pk["constrained_columns"] == ["id", "tenant_id"]
    assert pk["name"] == "PK_users"
    assert conn.calls == [(sql, {"table_name": "users", "schema": "dbo"})]


def test_get_pk_constraint_override():
    from tests.conftest import FakeConnection

    d = LinkedMSDialect(
        linked_server="LS",
        database="DB",
        schema="dbo",
        pk_overrides="dbo.example_table=id",
    )
    conn = FakeConnection()
    pk = d.get_pk_constraint(conn, "example_table")
    assert pk["constrained_columns"] == ["id"]
    assert pk["name"] is None


def test_create_connect_args_pulls_custom_params():
    from sqlalchemy.engine import make_url

    d = LinkedMSDialect_pyodbc()
    url = make_url(
        "linked_mssql+pyodbc://user:pass@host/db?linked_server=LS&database=DB&schema=dbo&pk_overrides=dbo.users%3Did&driver=ODBC+Driver+17+for+SQL+Server"
    )
    args = d.create_connect_args(url)
    local_url = url.set(query={"driver": url.query["driver"]})
    assert args == LinkedMSDialect_pyodbc().create_connect_args(local_url)
    cfg = d._require_cfg()  # noqa: SLF001
    assert cfg.linked_server == "LS"
    assert cfg.database == "DB"
    assert cfg.default_schema == "dbo"
    assert d._pk_overrides.get(("dbo", "users")) == ["id"]


