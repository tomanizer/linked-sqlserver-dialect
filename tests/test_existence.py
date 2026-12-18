"""Record Inspector and DDL decisions without connecting to SQL Server."""

from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool
from sqlalchemy.schema import CreateTable, DropTable

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from tests.conftest import FakeResult


@pytest.fixture
def connection(monkeypatch, request):
    dialect = LinkedMSDialect_pyodbc(
        linked_server="LS", database="Remote", schema=getattr(request, "param", "archive")
    )
    dialect.default_schema_name = "dbo"
    dialect.server_version_info = (16, 0)
    engine = Engine(StaticPool(creator=Mock), dialect, sa.URL.create("linked_mssql"))
    remote = {
        ("archive", "linked_only"), ("archive", "owner's view"),
        ("archive", "duplicate"), ("dbo", "duplicate"),
    }
    linked, host, ddl = [], [], []

    def record(statement, params=None):
        if isinstance(statement, (CreateTable, DropTable)):
            ddl.append((type(statement), statement.element.name))
            return
        sql = str(statement)
        print(sql)
        if "[LS].[Remote].[INFORMATION_SCHEMA].[TABLES]" in sql:
            assert "TABLE_NAME = :object_name" in sql
            assert "owner's view" not in sql
            assert "TABLE_TYPE" not in sql
            assert ("TABLE_SCHEMA = :schema" in sql) == ("schema" in params)
            linked.append(params.copy())
            return FakeResult(rows=[
                (schema, name) for schema, name in remote
                if name == params["object_name"].lower()
                and schema == params.get("schema", schema)
            ])
        if "sys.objects" in sql:  # SQLAlchemy 2.1 bulk check via scalars()
            assert params["schema"] == "dbo"
            names = params["filter_names"]
            host.extend(names)
            return FakeResult(rows=[name for name in names if name == "host_only"])
        # SQLAlchemy 2.0 checks individual tables via execute().
        assert "INFORMATION_SCHEMA" in sql and "TABLES" in sql
        params = statement.compile().params
        assert params["table_schema_1"] == "dbo"
        name = params["table_name_1"]
        host.append(name)
        return FakeResult(rows=[(name,)] if name == "host_only" else [])

    with engine.connect() as conn:
        conn.info.update(linked=linked, host=host, ddl=ddl)
        monkeypatch.setattr(conn, "execute", record)
        monkeypatch.setattr(conn, "scalars", record)
        yield conn


@pytest.mark.parametrize("operation, expected", [
    ("create_all", (CreateTable, "linked_only")),
    ("drop_all", (DropTable, "host_only")),
])
def test_checkfirst_uses_host_only(connection, operation, expected):
    metadata = sa.MetaData()
    for name in ("linked_only", "host_only"):
        sa.Table(name, metadata, sa.Column("id", sa.Integer))
    getattr(metadata, operation)(connection, checkfirst=True)
    assert connection.info["ddl"] == [expected]
    assert sorted(connection.info["host"]) == ["host_only", "linked_only"]
    assert not connection.info["linked"]


def test_inspector_uses_linked_catalog_only(connection):
    inspector = sa.inspect(connection)
    assert inspector.has_table("linked_only")
    assert not inspector.has_table("host_only")
    assert hasattr(inspector, "has_multi_table") == hasattr(sa.Inspector, "has_multi_table")
    assert not connection.info["host"]


@pytest.mark.skipif(not hasattr(sa.Inspector, "has_multi_table"), reason="SQLAlchemy 2.1+")
class TestMultiTable:
    @pytest.mark.parametrize("schema", [None, "archive", "dbo"])
    def test_existence(self, connection, schema):
        inspector = sa.inspect(connection)
        names = ["Linked_Only", "owner's view", "host_only", "missing", "Linked_Only"]
        assert inspector.has_multi_table(names, schema=schema) == {
            (schema, "Linked_Only"): schema != "dbo",
            (schema, "owner's view"): schema != "dbo",
            (schema, "host_only"): False,
            (schema, "missing"): False,
        }
        assert connection.info["linked"] == [
            {"schema": schema or "archive", "object_name": name}
            for name in dict.fromkeys(names)
        ]
        assert not connection.info["host"]

    def test_empty(self, connection):
        assert sa.inspect(connection).has_multi_table([]) == {}
        assert not connection.info["linked"]
        assert not connection.info["host"]

    @pytest.mark.parametrize("connection", [None], indirect=True)
    def test_unqualified(self, connection):
        inspector = sa.inspect(connection)
        assert inspector.has_multi_table(["linked_only"]) == {(None, "linked_only"): True}
        with pytest.raises(sa.exc.InvalidRequestError, match="schema"):
            inspector.has_multi_table(["duplicate"])
        assert not connection.info["host"]
