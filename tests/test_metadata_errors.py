"""Missing and inaccessible linked metadata through SQLAlchemy Inspector."""
from unittest.mock import Mock

import pyodbc
import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from tests.conftest import FakeResult


EMPTY_PK = {"constrained_columns": [], "name": None}
PK = "get_pk_constraint"
VIEW = "get_view_definition"
DIAGNOSTIC = "[42000] [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]"
DENIED = DIAGNOSTIC + "The SELECT permission was denied on the object 'x'. (229) (SQLExecDirectW)"


def programming_error(message=DENIED, **kwargs):
    return sa.exc.ProgrammingError(None, None, pyodbc.ProgrammingError("42000", message), **kwargs)


@pytest.fixture
def inspect_remote(monkeypatch, request):
    def setup(*results, default=None, overrides=None):
        dialect = LinkedMSDialect_pyodbc(
            linked_server="LS", database="Remote", schema=default, pk_overrides=overrides
        )
        engine = Engine(StaticPool(creator=Mock), dialect, sa.URL.create("linked_mssql"))
        connection = engine.connect()
        request.addfinalizer(connection.close)
        execute = Mock(side_effect=results)
        monkeypatch.setattr(connection, "execute", execute)
        return sa.inspect(connection), execute

    return setup


@pytest.mark.parametrize("method,expected", [(VIEW, None), (PK, EMPTY_PK)])
@pytest.mark.parametrize("explicit,default", [(None, None), ("dbo", None), (None, "dbo")])
def test_permission_denied(inspect_remote, method, expected, explicit, default, caplog):
    inspector, execute = inspect_remote(programming_error(), default=default)
    assert getattr(inspector, method)("item", schema=explicit) == expected
    assert not caplog.records
    assert execute.call_count == 1
    sql = str(execute.call_args.args[0])
    assert "[LS].[Remote].[INFORMATION_SCHEMA]" in sql
    assert ("SELECT TOP (2)" in sql) == (explicit is None and default is None)


def test_denied_discovery_cannot_apply_unqualified_override(inspect_remote):
    inspector, _ = inspect_remote(programming_error(), overrides={"item": ["id"]})
    assert inspector.get_pk_constraint("item") == EMPTY_PK


@pytest.mark.parametrize("method", [VIEW, PK])
@pytest.mark.parametrize("schema", [None, "dbo"], ids=["discovery", "final"])
@pytest.mark.parametrize("error", [
    sa.exc.OperationalError(None, None, pyodbc.OperationalError("08S01", "link failure")),
    programming_error(DIAGNOSTIC + "Incorrect syntax near '(229)'. (102) (SQLExecDirectW)"),
    programming_error(DIAGNOSTIC + "Incorrect syntax. (102) (SQLExecDirectW); " + DENIED),
    programming_error("permission denied"),
    programming_error(connection_invalidated=True),
    sa.exc.DBAPIError(None, None, Exception("42000", DENIED)),
    RuntimeError("unexpected failure"),
], ids=["disconnect", "syntax", "chained", "no-native-code", "invalidated", "wrong-driver", "runtime"])
def test_unexpected_errors_propagate(inspect_remote, method, schema, error, caplog):
    inspector, _ = inspect_remote(error)
    with pytest.raises(type(error)) as caught:
        getattr(inspector, method)("item", schema=schema)
    assert caught.value is error
    assert not caplog.records


@pytest.mark.parametrize("method,rows,expected", [
    (VIEW, [], None),
    (VIEW, [(None,)], None),
    (PK, [], EMPTY_PK),
    (PK, [("a", "pk"), (None, "pk")], EMPTY_PK),
    (PK, [("a", None)], {"constrained_columns": ["a"], "name": None}),
])
def test_missing_and_null_metadata(inspect_remote, method, rows, expected):
    inspector, _ = inspect_remote(FakeResult(rows=rows))
    assert getattr(inspector, method)("item", schema="dbo") == expected


@pytest.mark.parametrize("method,rows", [
    (VIEW, [()]), (VIEW, [("a", "b")]), (PK, [("a", "pk"), ("b",)]),
])
def test_malformed_rows_raise(inspect_remote, method, rows):
    inspector, _ = inspect_remote(FakeResult(rows=rows))
    with pytest.raises(ValueError):
        getattr(inspector, method)("item", schema="dbo")


@pytest.mark.parametrize("method", [VIEW, PK])
def test_malformed_schema_result_raises(inspect_remote, method):
    inspector, _ = inspect_remote(FakeResult(rows=[("dbo", "unexpected")]))
    with pytest.raises(ValueError):
        getattr(inspector, method)("item")


def test_bulk_key_permission_denied(inspect_remote):
    inspector, _ = inspect_remote(programming_error())
    assert inspector.get_multi_pk_constraint() == {}
    inspector, _ = inspect_remote(FakeResult(rows=[("dbo", "item")]), programming_error())
    assert inspector.get_multi_pk_constraint() == {(None, "item"): EMPTY_PK}


def test_bulk_key_discovery_failure_propagates(inspect_remote):
    inspector, _ = inspect_remote(programming_error("syntax error"))
    with pytest.raises(sa.exc.ProgrammingError):
        inspector.get_multi_pk_constraint()


@pytest.mark.parametrize("method", ["get_columns", "has_table"])
def test_other_discovery_denials_propagate(inspect_remote, method):
    inspector, _ = inspect_remote(programming_error())
    with pytest.raises(sa.exc.ProgrammingError):
        getattr(inspector, method)("item")


def test_unfiltered_denial_preserves_other_keys_and_local_overrides(inspect_remote):
    inventory = FakeResult(rows=[("a", "allowed"), ("b", "denied"), ("c", "override")])
    inspector, execute = inspect_remote(
        inventory, programming_error(), FakeResult(rows=[("id", "pk")]), programming_error(),
        overrides={"c.override": ["local"]},
    )
    assert inspector.get_multi_pk_constraint() == {
        (None, "allowed"): {"constrained_columns": ["id"], "name": "pk"},
        (None, "denied"): EMPTY_PK,
        (None, "override"): {"constrained_columns": ["local"], "name": None},
    }
    assert execute.call_count == 4


def test_unfiltered_key_unexpected_error_propagates(inspect_remote):
    inspector, _ = inspect_remote(
        FakeResult(rows=[("dbo", "a"), ("dbo", "b")]), programming_error("unexpected")
    )
    with pytest.raises(sa.exc.ProgrammingError):
        inspector.get_multi_pk_constraint()


def test_unfiltered_keys_ignore_wrong_schema_and_partial_keys(inspect_remote):
    inspector, execute = inspect_remote(
        FakeResult(rows=[("a", "first"), ("b", "second")]),
        FakeResult(rows=[
            ("a", "first", "id", "pk"), ("a", "second", "wrong", "wrong_pk"),
            ("a", "first", None, "pk"), ("b", "second", "right", None),
        ]),
    )
    assert inspector.get_multi_pk_constraint() == {
        (None, "first"): EMPTY_PK,
        (None, "second"): {"constrained_columns": ["right"], "name": None},
    }
    assert execute.call_count == 2
