"""Trace public reflection at the SQL boundary, without a live SQL Server."""
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.engine.reflection import ObjectKind, ObjectScope
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from tests.conftest import FakeResult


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
        assert "[LS].[Remote].[INFORMATION_SCHEMA]." in sql, sql
        if sql.startswith("SELECT TABLE_NAME FROM "):
            kind = "VIEW" if ".[VIEWS]" in sql else "BASE TABLE"
            return FakeResult(rows=[
                (name,) for (owner, name), (object_kind, _) in remote.items()
                if owner == params.get("schema", owner) and object_kind == kind
            ])
        if "COUNT(*) OVER" in sql:  # Several filtered names. Those here never collide.
            assert "TABLE_NAME IN" in sql and not any(name in sql for name in params["names"])
            assert ("TABLE_SCHEMA = :schema" in sql) == ("schema" in params)
            return FakeResult(rows=[
                (owner, name, kind, 1)
                for (owner, name), (kind, _) in remote.items()
                if owner == params.get("schema", owner)
                and name in map(str.lower, params["names"])
            ])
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
        bulk = "table_name" not in params
        if bulk:
            assert "TABLE_NAME = :table_name" not in sql
            assert ("TABLE_SCHEMA = :schema" in sql) == ("schema" in params)
            assert "TABLE_SCHEMA" in sql.split(" FROM ")[0]
            assert "TABLE_NAME" in sql.split(" FROM ")[0]
        matches = [
            (owner, name, kind, keys)
            for (owner, name), (kind, keys) in remote.items()
            if owner == params.get("schema", owner)
            and name == params.get("table_name", name).lower()
            and name in params.get("names", [name])
        ]
        if ".[COLUMNS]" in sql:
            assert "ORDER BY ORDINAL_POSITION" in sql
            return FakeResult(mappings=[dict(
                TABLE_SCHEMA=owner, TABLE_NAME=name,
                COLUMN_NAME=key, DATA_TYPE="int", CHARACTER_MAXIMUM_LENGTH=None,
                NUMERIC_PRECISION=10, NUMERIC_SCALE=0, DATETIME_PRECISION=None,
                IS_NULLABLE="NO", COLUMN_DEFAULT=None,
            ) for owner, name, _, keys in matches for key in keys])
        if ".[TABLE_CONSTRAINTS]" in sql:
            assert bulk or params["table_name"] != "overridden"
            assert "ORDER BY kcu.ORDINAL_POSITION" in sql
            return FakeResult(rows=[
                (owner, name, key, "remote_pk") if bulk else (key, "remote_pk")
                for owner, name, kind, keys in matches if kind != "VIEW" for key in keys
            ])
        raise AssertionError(sql)

    # Construct the Engine directly to exclude host initialization probes.
    with engine.connect() as conn:
        conn.info["calls"] = calls
        conn.info["remote"] = remote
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


def assert_widget(table):
    assert table.c.keys() == ["tenant_id", "remote_id"]
    assert table.primary_key.columns.keys() == ["tenant_id", "remote_id"]
    assert table.primary_key.name == "remote_pk"
    assert table.constraints == {table.primary_key}
    assert not table.indexes
    assert table.comment is None


def test_autoload(connection):
    with pytest.warns(sa.exc.SAWarning, match="foreign keys.*indexes"):
        table = sa.Table("widget", sa.MetaData(), schema="dbo", autoload_with=connection)
    assert_widget(table)


def test_metadata_reflect(connection):
    metadata = sa.MetaData()
    with pytest.warns(sa.exc.SAWarning, match="foreign keys.*indexes"):
        metadata.reflect(connection, schema="dbo", only=["widget", "overridden"])
    assert_widget(metadata.tables["dbo.widget"])
    assert metadata.tables["dbo.overridden"].primary_key.columns.keys() == ["virtual_id"]


@pytest.mark.parametrize("connection", [None], indirect=True)
@pytest.mark.parametrize("only", [[], lambda name, metadata: False])
def test_metadata_empty_selection(connection, only):
    metadata = sa.MetaData()
    metadata.reflect(connection, only=only)
    assert not metadata.tables
    assert len(connection.info["calls"]) == 1  # Only the initial inventory.


@pytest.mark.parametrize("connection", [None], indirect=True)
@pytest.mark.parametrize("size", [1, 101])
def test_metadata_subset_excludes_ambiguous_objects(connection, size):
    names = [f"selected_{i}" for i in range(size)]
    remote = connection.info["remote"]
    for name in names:
        remote["dbo", name] = ("BASE TABLE", ["tenant_id", "id"])
    metadata = sa.MetaData()
    with pytest.warns(sa.exc.SAWarning, match="foreign keys.*indexes"):
        metadata.reflect(connection, only=names)
    assert set(metadata.tables) == set(names)
    for name in names:
        assert metadata.tables[name].primary_key.columns.keys() == ["tenant_id", "id"]
    if size == 101:
        # SQLAlchemy may drop a large filter. Keep the two batched lookups.
        assert len(connection.info["calls"]) == 5

    with pytest.raises(sa.exc.InvalidRequestError, match="Ambiguous linked object"):
        sa.MetaData().reflect(connection, only=[*names, "widget"])


def test_metadata_reflect_with_views(connection):
    metadata = sa.MetaData()
    with pytest.warns(sa.exc.SAWarning, match="foreign keys.*indexes"):
        metadata.reflect(connection, schema="archive", views=True)
    assert metadata.tables["archive.widget"].c.keys() == ["archive_id"]
    view = metadata.tables["archive.owner's view"]
    assert view.c.keys() == ["view_id"]
    assert not view.primary_key.columns


@pytest.mark.parametrize("feature", [
    "foreign_keys", "indexes", "unique_constraints", "check_constraints",
    "table_comment", "table_options",
])
@pytest.mark.parametrize("bulk", [False, True], ids=["single", "bulk"])
def test_unsupported_metadata(connection, feature, bulk):
    inspector = sa.inspect(connection)
    with pytest.raises(NotImplementedError, match="linked"):
        if bulk:
            getattr(inspector, f"get_multi_{feature}")(schema="dbo", filter_names=["widget"])
        else:
            getattr(inspector, f"get_{feature}")("widget", schema="dbo")
    assert not connection.info["calls"]


@pytest.mark.parametrize("method,args", [
    ("has_index", ("widget", "ix_widget")),
    ("get_schema_names", ()),
    ("has_schema", ("dbo",)),
    ("get_sequence_names", ()),
    ("has_sequence", ("seq",)),
    ("get_temp_table_names", ()),
    ("get_temp_view_names", ()),
    ("get_materialized_view_names", ()),
])
def test_unsupported_catalog_lookups(connection, method, args):
    with pytest.raises(NotImplementedError, match="linked"):
        getattr(sa.inspect(connection), method)(*args)
    assert not connection.info["calls"]


@pytest.mark.parametrize("connection", [None], indirect=True)
def test_autoload_ambiguous(connection):
    with pytest.raises(sa.exc.InvalidRequestError, match="Ambiguous linked object"):
        sa.Table("widget", sa.MetaData(), autoload_with=connection)


def test_autoload_missing(connection):
    with pytest.raises(sa.exc.NoSuchTableError):
        sa.Table("missing", sa.MetaData(), autoload_with=connection)


@pytest.mark.parametrize("method", BULK)
@pytest.mark.parametrize("filter_names", [None, []])
def test_unfiltered_statement_budget(connection, method, filter_names):
    result = getattr(sa.inspect(connection), method)(filter_names=filter_names)
    assert len(connection.info["calls"]) == 2
    if method == "get_multi_columns":
        assert set(result) == {(None, "widget"), (None, "overridden")}
        assert [col["name"] for col in result[None, "widget"]] == ["tenant_id", "remote_id"]
        assert [col["name"] for col in result[None, "overridden"]] == ["virtual_id"]
    else:
        assert set(result) == {(None, "widget"), (None, "overridden"), (None, "no_columns")}
        assert result[None, "widget"] == {"name": "remote_pk", "constrained_columns": ["tenant_id", "remote_id"]}
        assert result[None, "overridden"] == {"name": None, "constrained_columns": ["virtual_id"]}
        assert result[None, "no_columns"] == {"name": None, "constrained_columns": []}
