"""Trace public reflection at the SQL boundary, without a live SQL Server."""
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from tests.conftest import FakeResult


class HostLookup(AssertionError):
    """Reflection reached host metadata for an object with a remote namesake."""


@pytest.fixture
def connection(monkeypatch):
    dialect = LinkedMSDialect_pyodbc(
        linked_server="LS",
        database="Remote",
        schema="dbo",
        pk_overrides={"dbo.overridden": ["virtual_id"]},
    )
    dialect.default_schema_name = "dbo"
    dialect.server_version_info = (16, 0)
    engine = Engine(StaticPool(creator=Mock), dialect, sa.URL.create("linked_mssql"))

    # A name collision makes host metadata plausible but incorrect.
    catalogs = {
        "host": {"widget": "host_id"},
        "remote": {"widget": "remote_id", "overridden": "virtual_id"},
    }

    def record(statement, params=None, **kw):
        sql = str(statement)
        print(sql)  # Captured by pytest unless run with -s.
        if "[LS].[Remote].[INFORMATION_SCHEMA]." not in sql:
            if any(source in sql for source in (
                "FROM sys.objects", 'FROM "INFORMATION_SCHEMA"."TABLES"',
                "INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS",
            )):
                raise HostLookup(f"Attempted to inspect {catalogs['host']}: {sql}")
            raise AssertionError(sql)
        if ".[TABLES]" in sql:
            return FakeResult(rows=[(name,) for name in catalogs["remote"]])
        if ".[COLUMNS]" in sql:
            name = params["table_name"]
            return FakeResult(mappings=[dict(
                COLUMN_NAME=catalogs["remote"][name], DATA_TYPE="int", CHARACTER_MAXIMUM_LENGTH=None,
                NUMERIC_PRECISION=10, NUMERIC_SCALE=0, DATETIME_PRECISION=None,
                IS_NULLABLE="NO", COLUMN_DEFAULT=None,
            )])
        if ".[TABLE_CONSTRAINTS]" in sql:
            assert params["table_name"] != "overridden"
            key = catalogs["remote"][params["table_name"]]
            return FakeResult(rows=[(key, "remote_pk")])
        raise AssertionError(sql)

    # Construct the Engine directly to exclude host initialization probes.
    with engine.connect() as conn:
        monkeypatch.setattr(conn, "execute", record)
        monkeypatch.setattr(conn, "exec_driver_sql", record)
        yield conn


HOST_READ = pytest.mark.xfail(
    raises=HostLookup, strict=True, reason="#7 inherited MSSQL host lookup"
)
MODES = [
    pytest.param(False, id="single"),
    pytest.param(
        True, id="bulk", marks=HOST_READ if sa.__version__.startswith("2.1.") else ()
    ),
]


@pytest.mark.parametrize("bulk", MODES)
def test_columns(connection, bulk):
    inspector = sa.inspect(connection)
    if bulk:
        result = inspector.get_multi_columns(schema="dbo", filter_names=["widget"])
        assert set(result) == {("dbo", "widget")}
        columns = result["dbo", "widget"]
    else:
        columns = inspector.get_columns("widget", schema="dbo")
    assert [col["name"] for col in columns] == ["remote_id"]


@pytest.mark.parametrize("bulk", MODES)
@pytest.mark.parametrize("name,expected", [("widget", "remote_id"), ("overridden", "virtual_id")])
def test_keys(connection, bulk, name, expected):
    inspector = sa.inspect(connection)
    if bulk:
        result = inspector.get_multi_pk_constraint(schema="dbo", filter_names=[name])
        assert set(result) == {("dbo", name)}
        key = result["dbo", name]
    else:
        key = inspector.get_pk_constraint(name, schema="dbo")
    assert key["constrained_columns"] == [expected]


@HOST_READ
def test_has_table(connection):
    assert sa.inspect(connection).has_table("widget", schema="dbo")


@HOST_READ
def test_autoload(connection):
    try:
        table = sa.Table("widget", sa.MetaData(), schema="dbo", autoload_with=connection)
    except HostLookup as exc:
        expected = (
            "INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS"
            if sa.__version__.startswith("2.0.")
            else "FROM sys.objects"
        )
        assert expected in str(exc)
        raise
    assert table.c.keys() == ["remote_id"]
