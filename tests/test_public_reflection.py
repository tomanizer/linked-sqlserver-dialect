"""Trace public reflection at the SQL boundary, without a live SQL Server."""
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.engine.reflection import ObjectKind, ObjectScope
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from tests.conftest import FakeResult


class HostLookup(AssertionError):
    """Reflection reached host metadata for an object with a remote namesake."""


@pytest.fixture
def connection(monkeypatch, request):
    dialect = LinkedMSDialect_pyodbc(
        linked_server="LS",
        database="Remote",
        schema=getattr(request, "param", "dbo"),
        pk_overrides={
            "dbo.overridden": ["virtual_id"],
            "overridden": ["generic_id"],
            "missing": ["ghost_id"],
        },
    )
    dialect.default_schema_name = "dbo"
    dialect.server_version_info = (16, 0)
    engine = Engine(StaticPool(creator=Mock), dialect, sa.URL.create("linked_mssql"))

    # A name collision makes host metadata plausible but incorrect.
    host = {"widget": "host_id", "missing": "host_only_id"}
    remote = {
        ("dbo", "widget"): ("BASE TABLE", ["tenant_id", "remote_id"]),
        ("archive", "widget"): ("BASE TABLE", ["archive_id"]),
        ("dbo", "overridden"): ("BASE TABLE", ["virtual_id"]),
        ("dbo", "no_columns"): ("BASE TABLE", []),
        ("archive", "owner's view"): ("VIEW", ["view_id"]),
    }
    calls = []

    def record(statement, params=None, **kw):
        sql = str(statement)
        print(sql)  # Captured by pytest unless run with -s.
        calls.append(sql)
        if "[LS].[Remote].[INFORMATION_SCHEMA]." not in sql:
            if any(source in sql for source in (
                "FROM sys.objects", 'FROM "INFORMATION_SCHEMA"."TABLES"',
                "INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS",
            )):
                raise HostLookup(f"Attempted to inspect {host}: {sql}")
            raise AssertionError(sql)
        if ".[TABLES]" in sql:
            for field, param in [
                ("TABLE_SCHEMA", "schema"), ("TABLE_NAME", "object_name"),
                ("TABLE_TYPE", "object_type"),
            ]:
                assert (f"{field} = :{param}" in sql) == (param in params)
            assert "owner's view" not in sql
            return FakeResult(rows=[
                (owner, name)
                for (owner, name), (kind, _) in remote.items()
                if owner == params.get("schema", owner)
                and name == params.get("object_name", name).lower()
                and kind == params.get("object_type", kind)
            ])
        name = params["table_name"].lower()
        kind, keys = remote[params["schema"], name]
        if ".[COLUMNS]" in sql:
            return FakeResult(mappings=[dict(
                COLUMN_NAME=key, DATA_TYPE="int", CHARACTER_MAXIMUM_LENGTH=None,
                NUMERIC_PRECISION=10, NUMERIC_SCALE=0, DATETIME_PRECISION=None,
                IS_NULLABLE="NO", COLUMN_DEFAULT=None,
            ) for key in keys])
        if ".[TABLE_CONSTRAINTS]" in sql:
            assert name != "overridden"
            assert "ORDER BY kcu.ORDINAL_POSITION" in sql
            if kind == "VIEW":
                return FakeResult()
            return FakeResult(rows=[(key, "remote_pk") for key in keys])
        raise AssertionError(sql)

    # Construct the Engine directly to exclude host initialization probes.
    with engine.connect() as conn:
        conn.info["calls"] = calls
        monkeypatch.setattr(conn, "execute", record)
        monkeypatch.setattr(conn, "exec_driver_sql", record)
        yield conn


BULK = ["get_multi_columns", "get_multi_pk_constraint"]


@pytest.mark.parametrize("bulk", [False, True], ids=["single", "bulk"])
def test_columns(connection, bulk):
    inspector = sa.inspect(connection)
    if bulk:
        result = inspector.get_multi_columns(schema="dbo", filter_names=["widget"])
        assert set(result) == {("dbo", "widget")}
        columns = result["dbo", "widget"]
    else:
        columns = inspector.get_columns("widget", schema="dbo")
    assert [col["name"] for col in columns] == ["tenant_id", "remote_id"]


@pytest.mark.parametrize("bulk", [False, True], ids=["single", "bulk"])
@pytest.mark.parametrize("name,expected", [
    ("widget", ["tenant_id", "remote_id"]), ("overridden", ["virtual_id"])
])
def test_keys(connection, bulk, name, expected):
    inspector = sa.inspect(connection)
    if bulk:
        result = inspector.get_multi_pk_constraint(schema="dbo", filter_names=[name])
        assert set(result) == {("dbo", name)}
        key = result["dbo", name]
    else:
        key = inspector.get_pk_constraint(name, schema="dbo")
    expected_name = None if name == "overridden" else "remote_pk"
    assert key == {"constrained_columns": expected, "name": expected_name}
    if name == "overridden":
        assert all(".[TABLE_CONSTRAINTS]" not in sql for sql in connection.info["calls"])


@pytest.mark.parametrize("method", BULK)
@pytest.mark.parametrize("schema,expected", [
    (None, ["tenant_id", "remote_id"]), ("archive", ["archive_id"])
])
def test_bulk_filters_and_schema_keys(connection, method, schema, expected):
    result = getattr(sa.inspect(connection), method)(
        schema=schema, filter_names=["Widget", "missing", "Widget"],
        kind=ObjectKind.ANY, scope=ObjectScope.ANY,
    )
    assert set(result) == {(schema, "Widget")}
    value = result[schema, "Widget"]
    if method == "get_multi_columns":
        assert [col["name"] for col in value] == expected
    else:
        assert value["constrained_columns"] == expected


@pytest.mark.parametrize("connection", [None], indirect=True)
@pytest.mark.parametrize("method", BULK + ["has_table"])
def test_ambiguous_name(connection, method):
    lookup = getattr(sa.inspect(connection), method)
    with pytest.raises(sa.exc.InvalidRequestError, match="schema"):
        if method == "has_table":
            lookup("widget")
        else:
            lookup(filter_names=["widget"])
    assert len(connection.info["calls"]) == 1


@pytest.mark.parametrize("connection", [None], indirect=True)
def test_unique_unqualified_objects(connection):
    inspector = sa.inspect(connection)
    assert inspector.has_table("owner's view")
    result = inspector.get_multi_columns(kind=ObjectKind.VIEW, filter_names=["owner's view"])
    assert [col["name"] for col in result[None, "owner's view"]] == ["view_id"]
    keys = inspector.get_multi_pk_constraint(filter_names=["overridden"])
    assert keys[None, "overridden"]["constrained_columns"] == ["virtual_id"]


@pytest.mark.parametrize("method", BULK)
def test_bulk_kind_and_scope(connection, method):
    lookup = getattr(sa.inspect(connection), method)
    assert set(lookup(schema="archive")) == {("archive", "widget")}
    assert set(lookup(schema="archive", filter_names=[])) == {("archive", "widget")}
    assert set(lookup(schema="archive", kind=ObjectKind.VIEW)) == {("archive", "owner's view")}
    assert set(lookup(schema="archive", kind=ObjectKind.ANY)) == {
        ("archive", "widget"), ("archive", "owner's view")
    }
    assert lookup(kind=ObjectKind.MATERIALIZED_VIEW) == {}
    assert lookup(scope=ObjectScope.TEMPORARY, filter_names=["#temp"]) == {}


def test_empty_columns_and_unkeyed_objects(connection):
    inspector = sa.inspect(connection)
    assert inspector.get_multi_columns(filter_names=["no_columns"]) == {}
    assert set(inspector.get_multi_columns(filter_names=["widget", "no_columns"])) == {
        (None, "widget")
    }
    result = inspector.get_multi_pk_constraint(schema="archive", kind=ObjectKind.VIEW)
    assert result == {("archive", "owner's view"): {"constrained_columns": [], "name": None}}


def test_has_table(connection):
    inspector = sa.inspect(connection)
    assert inspector.has_table("widget")
    assert inspector.has_table("widget", schema="archive")
    assert inspector.has_table("owner's view", schema="archive")
    assert not inspector.has_table("owner's view")
    assert not inspector.has_table("missing")


@pytest.mark.xfail(raises=HostLookup, strict=True, reason="#13 inherited foreign key lookup")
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
        calls = connection.info["calls"][:-1]
        assert any(".[COLUMNS]" in sql for sql in calls)
        assert any(".[TABLE_CONSTRAINTS]" in sql for sql in calls)
        raise
    assert table.c.keys() == ["tenant_id", "remote_id"]
