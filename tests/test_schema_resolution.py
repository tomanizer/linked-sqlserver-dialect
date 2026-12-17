"""Exercise public single-object reflection against colliding remote names."""
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from tests.conftest import FakeResult


OBJECT = "item's name"
METHODS = ["get_columns", "get_view_definition", "get_pk_constraint"]
EMPTY_PK = {"name": None, "constrained_columns": []}


@pytest.fixture
def inspect_remote(monkeypatch, request):
    def setup(schemas, *, default=None, overrides=None, discovery_error=None):
        dialect = LinkedMSDialect_pyodbc(
            linked_server="LS", database="Remote", schema=default, pk_overrides=overrides
        )
        engine = Engine(StaticPool(creator=Mock), dialect, sa.URL.create("linked_mssql"))
        calls = []

        def execute(statement, params):
            sql = str(statement)
            calls.append((sql, params))
            matches = [s for s in schemas if s == params.get("schema", s)]
            if "SELECT TOP (2) TABLE_SCHEMA" in sql:
                if discovery_error is not None:
                    raise discovery_error
                return FakeResult(rows=[(s,) for s in matches])
            if ".[COLUMNS]" in sql:
                return FakeResult(mappings=[dict(
                    COLUMN_NAME=s, DATA_TYPE="int", CHARACTER_MAXIMUM_LENGTH=None,
                    NUMERIC_PRECISION=10, NUMERIC_SCALE=0, DATETIME_PRECISION=None,
                    IS_NULLABLE="NO", COLUMN_DEFAULT=None,
                ) for s in matches])
            if ".[VIEWS]" in sql:
                return FakeResult(rows=[(s,) for s in matches])
            if ".[TABLE_CONSTRAINTS]" in sql:
                # Only one of the duplicate objects exposes a primary key.
                return FakeResult(rows=[(s, "PK") for s in matches if s != "no_key"])
            raise AssertionError(sql)

        connection = engine.connect()
        request.addfinalizer(connection.close)
        monkeypatch.setattr(connection, "execute", execute)
        return sa.inspect(connection), calls

    return setup


@pytest.mark.parametrize("method", METHODS)
def test_ambiguous_name_requires_explicit_schema(inspect_remote, method):
    inspector, calls = inspect_remote(["dbo", "no_key"])
    with pytest.raises(sa.exc.InvalidRequestError, match="schema"):
        getattr(inspector, method)(OBJECT)
    assert len(calls) == 1


@pytest.mark.parametrize("method,expected", [
    ("get_columns", []), ("get_view_definition", None), ("get_pk_constraint", EMPTY_PK)
])
def test_missing_object(inspect_remote, method, expected):
    inspector, calls = inspect_remote([])
    assert getattr(inspector, method)(OBJECT) == expected
    assert len(calls) == 1


@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("explicit,default", [
    ("sale's", "dbo"), (None, "sale's"), (None, None),
])
def test_schema_precedence_and_bound_filters(inspect_remote, method, explicit, default):
    target = "sale's"
    schemas = [target, "dbo"] if default else [target]
    inspector, calls = inspect_remote(schemas, default=default)
    value = getattr(inspector, method)(OBJECT, schema=explicit)
    if method == "get_columns":
        assert [col["name"] for col in value] == [target]
    elif method == "get_pk_constraint":
        assert value["constrained_columns"] == [target]
    else:
        assert value == target

    if default is None:
        source = "VIEWS" if method == "get_view_definition" else "TABLES"
        assert calls.pop(0) == (
            f"SELECT TOP (2) TABLE_SCHEMA FROM [LS].[Remote].[INFORMATION_SCHEMA].[{source}] "
            "WHERE TABLE_NAME = :object_name",
            {"object_name": OBJECT},
        )
    [(sql, params)] = calls
    assert "TABLE_SCHEMA = :schema" in sql
    assert OBJECT not in sql and target not in sql
    name_key = "view_name" if method == "get_view_definition" else "table_name"
    assert params == {name_key: OBJECT, "schema": target}


def test_overrides_require_unambiguous_schema(inspect_remote):
    inspector, _ = inspect_remote(["dbo", "archive"], overrides={OBJECT: ["generic"]})
    with pytest.raises(sa.exc.InvalidRequestError, match="schema"):
        inspector.get_pk_constraint(OBJECT)


@pytest.mark.parametrize("schema,key", [("dbo", "qualified"), ("other", "generic")])
def test_resolved_schema_selects_override(inspect_remote, schema, key):
    inspector, calls = inspect_remote(
        [schema], overrides={OBJECT: ["generic"], f"dbo.{OBJECT}": ["qualified"]}
    )
    assert inspector.get_pk_constraint(OBJECT)["constrained_columns"] == [key]
    assert len(calls) == 1


def test_table_only_override_when_no_object_is_visible(inspect_remote):
    inspector, calls = inspect_remote([], overrides={OBJECT: ["generic"]})
    assert inspector.get_pk_constraint(OBJECT)["constrained_columns"] == ["generic"]
    assert len(calls) == 1


@pytest.mark.parametrize("explicit,default", [(None, None), ("dbo", None), (None, "dbo")])
def test_failed_schema_discovery_with_override(inspect_remote, explicit, default):
    inspector, calls = inspect_remote(
        [],
        default=default,
        overrides={OBJECT: ["generic"]},
        discovery_error=sa.exc.DBAPIError(None, None, Exception("metadata unavailable")),
    )
    if explicit or default:
        key = inspector.get_pk_constraint(OBJECT, schema=explicit)
        assert key["constrained_columns"] == ["generic"]
        assert not calls
    else:
        with pytest.raises(sa.exc.DBAPIError, match="metadata unavailable"):
            inspector.get_pk_constraint(OBJECT)
        assert len(calls) == 1
