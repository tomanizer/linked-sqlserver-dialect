"""Opt in with LINKED_MSSQL_URL pointing to the fixture in docs/sandbox.md."""

import os
from contextlib import ExitStack

import pytest
from sqlalchemy import Inspector, MetaData, Table, create_engine, event, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.engine.reflection import ObjectKind
from sqlalchemy.exc import InvalidRequestError, ProgrammingError, SAWarning

import linked_sqlserver_dialect  # noqa: F401  Register the checkout's dialect.

TABLE = "reflection_probe"
VIEW = "reflection_probe_view"


EMPTY_KEY = {"name": None, "constrained_columns": []}


@pytest.fixture(scope="module")
def inspectors():
    if "LINKED_MSSQL_URL" not in os.environ:
        pytest.skip("Set LINKED_MSSQL_URL to run the sandbox checks")

    with ExitStack() as stack:
        def connect(url):
            engine = create_engine(url, connect_args={"timeout": 5})
            stack.callback(engine.dispose)
            return stack.enter_context(engine.connect())

        try:
            url = make_url(os.environ["LINKED_MSSQL_URL"])
            if (
                url.drivername != "linked_mssql+pyodbc"
                or url.database != "HostDb"
                or url.query.get("linked_server") != "LS_REMOTE"
                or url.query.get("database") != "RemoteDb"
            ):
                pytest.fail("LINKED_MSSQL_URL must target the fixture in docs/sandbox.md", pytrace=False)
            url = url.difference_update_query(["schema", "pk_overrides"])
            conn = connect(url)
            overridden = connect(url.update_query_dict({
                "schema": "dbo", "pk_overrides": f"dbo.{TABLE}=remote_marker"
            }))
            denied = connect(url.update_query_dict({"linked_server": "LS_DENIED"}))
        except Exception as error:
            # URL parsing and driver diagnostics may contain credentials.
            raise pytest.fail.Exception(
                f"Cannot connect using LINKED_MSSQL_URL ({type(error).__name__})",
                pytrace=False,
            ) from None

        # Ordinary execution must still see the colliding host table.
        assert list(conn.exec_driver_sql("SELECT TOP (0) * FROM dbo.reflection_probe").keys()) == [
            "id", "host_marker"
        ]
        yield inspect(conn), inspect(overridden), inspect(denied)


@pytest.mark.parametrize(
    "schema, columns, key",
    [
        ("dbo", ["id", "tenant_id", "remote_marker"], ["tenant_id", "id"]),
        ("archive", ["id", "archive_marker"], ["id"]),
    ],
)
def test_remote_table(inspectors, schema, columns, key):
    inspector, _, _ = inspectors
    assert TABLE in inspector.get_table_names(schema=schema)
    assert inspector.has_table(TABLE, schema=schema)
    assert [c["name"] for c in inspector.get_columns(TABLE, schema=schema)] == columns
    assert inspector.get_pk_constraint(TABLE, schema=schema)["constrained_columns"] == key

    bulk = inspector.get_multi_columns(schema=schema, filter_names=[TABLE])
    assert [c["name"] for c in bulk[schema, TABLE]] == columns
    keys = inspector.get_multi_pk_constraint(schema=schema, filter_names=[TABLE])
    assert keys[schema, TABLE]["constrained_columns"] == key


def test_remote_view(inspectors):
    inspector, _, _ = inspectors
    assert VIEW in inspector.get_view_names(schema="dbo")
    assert inspector.has_table(VIEW)
    assert not inspector.has_table(VIEW, schema="archive")
    assert [c["name"] for c in inspector.get_columns(VIEW)] == ["tenant_id", "id", "remote_marker"]

    # The fixture's read-only login may see the view but not its definition.
    expected = inspector.bind.execute(
        text(
            "SELECT VIEW_DEFINITION FROM [LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[VIEWS] "
            "WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :name"
        ),
        {"schema": "dbo", "name": VIEW},
    ).scalar_one()
    assert inspector.get_view_definition(VIEW) == expected


@pytest.fixture
def linked_statements(inspectors):
    inspector, _, _ = inspectors
    connection = inspector.bind
    statements = []

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(connection, "before_cursor_execute", record)
    try:
        yield statements
    finally:
        event.remove(connection, "before_cursor_execute", record)


def test_full_schema_table_and_view(inspectors, linked_statements):
    inspector, _, _ = inspectors
    columns = inspector.get_multi_columns(schema="dbo", kind=ObjectKind.ANY)
    assert len(linked_statements) == 2
    assert [col["name"] for col in columns["dbo", TABLE]] == ["id", "tenant_id", "remote_marker"]
    assert [col["name"] for col in columns["dbo", VIEW]] == ["tenant_id", "id", "remote_marker"]

    keys = inspector.get_multi_pk_constraint(schema="dbo", kind=ObjectKind.ANY)
    assert len(linked_statements) == 4
    assert all("[LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA]." in sql for sql in linked_statements)
    assert keys["dbo", TABLE]["constrained_columns"] == ["tenant_id", "id"]
    assert keys["dbo", VIEW] == {"name": None, "constrained_columns": []}


def test_linked_existence(inspectors, linked_statements):
    inspector, _, _ = inspectors
    assert inspector.has_table(TABLE, schema="archive")
    assert inspector.has_table(VIEW, schema="dbo")
    assert not inspector.has_table("missing", schema="dbo")
    if hasattr(Inspector, "has_multi_table"):
        assert inspector.has_multi_table([TABLE, VIEW], schema="archive") == {
            ("archive", TABLE): True, ("archive", VIEW): False
        }
        assert inspector.has_multi_table([VIEW, "missing"], schema="dbo") == {
            ("dbo", VIEW): True, ("dbo", "missing"): False
        }
        with pytest.raises(InvalidRequestError, match="Ambiguous linked object"):
            inspector.has_multi_table([TABLE])
    assert linked_statements
    source = "[LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[TABLES]"
    assert all(source in sql for sql in linked_statements)


def test_override_with_default_schema(inspectors):
    _, inspector, _ = inspectors
    expected = {"name": None, "constrained_columns": ["remote_marker"]}
    assert inspector.get_pk_constraint(TABLE) == expected
    assert inspector.get_multi_pk_constraint(filter_names=[TABLE]) == {(None, TABLE): expected}
    assert inspector.get_pk_constraint(TABLE, schema="archive")["constrained_columns"] == ["id"]


def test_empty_metadata_selection(inspectors, linked_statements):
    inspector, _, _ = inspectors
    metadata = MetaData()
    metadata.reflect(inspector.bind, only=[])
    assert not metadata.tables
    assert len(linked_statements) == 1
    assert "[LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[TABLES]" in linked_statements[0]


def test_ambiguous_table(inspectors):
    inspector, _, _ = inspectors
    for lookup in (inspector.get_columns, inspector.get_pk_constraint, inspector.has_table):
        with pytest.raises(InvalidRequestError, match="Ambiguous linked object"):
            lookup(TABLE)
    for lookup in (inspector.get_multi_columns, inspector.get_multi_pk_constraint):
        with pytest.raises(InvalidRequestError, match="Ambiguous linked object"):
            lookup(filter_names=[TABLE])


def test_denied_metadata(inspectors):
    # The fallback depends on real driver diagnostics, which offline tests only copy.
    _, _, inspector = inspectors
    for view in ("KEY_COLUMN_USAGE", "VIEWS"):
        with pytest.raises(ProgrammingError, match=r"\(229\)"):
            inspector.bind.exec_driver_sql(
                f"SELECT TOP (1) 1 FROM [LS_DENIED].[RemoteDb].[INFORMATION_SCHEMA].[{view}]"
            )
        inspector.bind.rollback()

    assert inspector.get_pk_constraint(TABLE, schema="dbo") == EMPTY_KEY
    assert inspector.get_view_definition(VIEW, schema="dbo") is None
    assert inspector.get_view_definition(VIEW) is None
    keys = inspector.get_multi_pk_constraint(schema="dbo")
    assert keys["dbo", TABLE] == EMPTY_KEY
    assert not any(key["constrained_columns"] for key in keys.values())

    # A denial never hides columns, and never looks like an empty listing.
    assert [col["name"] for col in inspector.get_columns(TABLE, schema="dbo")] == [
        "id", "tenant_id", "remote_marker"
    ]
    with pytest.raises(ProgrammingError, match=r"\(229\)"):
        inspector.get_view_names(schema="dbo")
    with pytest.warns(SAWarning, match="foreign keys.*indexes"):
        table = Table(TABLE, MetaData(), schema="dbo", autoload_with=inspector.bind)
    assert not table.primary_key.columns


@pytest.mark.parametrize("method", ["table", "metadata"])
def test_linked_only_autoload(inspectors, linked_statements, method):
    # Start tracing after host connection initialization and the host marker check.
    inspector, _, _ = inspectors
    connection = inspector.bind
    metadata = MetaData()
    with pytest.warns(SAWarning, match="foreign keys.*indexes"):
        if method == "table":
            table = Table(TABLE, metadata, schema="dbo", autoload_with=connection)
        else:
            metadata.reflect(connection, schema="dbo", only=[TABLE])
            table = metadata.tables[f"dbo.{TABLE}"]

    assert linked_statements
    assert all("[LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA]." in sql for sql in linked_statements)
    assert table.c.keys() == ["id", "tenant_id", "remote_marker"]
    assert table.primary_key.columns.keys() == ["tenant_id", "id"]
    assert table.constraints == {table.primary_key}
    assert not table.indexes
    assert table.comment is None
