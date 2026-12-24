from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from scripts import benchmark_reflection as bench


URL = (
    "linked_mssql+pyodbc://test:secret@127.0.0.1:14331/HostDb"
    "?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
    "&linked_server=LS_REMOTE&database=RemoteDb"
)


def test_public_inspector_counts(monkeypatch):
    # Simulate the cursor only. Count real dialect statements via SQLAlchemy events.
    monkeypatch.setattr(bench, "SIZES", (4,))
    cursor = Mock()

    def execute(sql, params):
        assert params["schema"] == "bench_4"
        names = ["item_001", "item_002", "item_003", "item_004"]
        if ".[TABLES]" in sql:
            if "object_name" in params:
                names = [params["object_name"]]
            if sql.startswith("SELECT TABLE_NAME"):
                fields = ["TABLE_NAME"]
                rows = [(name,) for name in names]
            else:
                fields = ["TABLE_SCHEMA", "TABLE_NAME"]
                rows = [("bench_4", name) for name in names]
        elif ".[COLUMNS]" in sql:
            fields = ["COLUMN_NAME", "DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH",
                      "NUMERIC_PRECISION", "NUMERIC_SCALE", "DATETIME_PRECISION",
                      "IS_NULLABLE", "COLUMN_DEFAULT"]
            rows = [(col, "int", None, 10, 0, None, nullable, None) for col, nullable in
                    [("id", "NO"), ("tenant_id", "NO"), ("remote_marker", "YES")]]
            if "table_name" not in params:
                fields = ["TABLE_SCHEMA", "TABLE_NAME", *fields]
                rows = [("bench_4", name, *row) for row in rows for name in names]
        else:
            assert ".[TABLE_CONSTRAINTS]" in sql and ".[KEY_COLUMN_USAGE]" in sql
            fields = ["COLUMN_NAME", "CONSTRAINT_NAME"]
            cols = ["tenant_id", "id"]
            if "table_name" in params:
                rows = [(col, "PK_" + params["table_name"]) for col in cols]
            else:
                fields = ["TABLE_SCHEMA", "TABLE_NAME", *fields]
                rows = [("bench_4", name, col, "PK_" + name) for col in cols for name in names]
        cursor.description = [(name, None, None, None, None, None, None) for name in fields]
        cursor.fetchall.return_value = rows

    cursor.execute.side_effect = execute
    dbapi = Mock()
    dbapi.cursor.return_value = cursor
    dialect = LinkedMSDialect_pyodbc(linked_server="LS_REMOTE", database="RemoteDb")
    dialect.server_version_info = (16, 0)
    engine = Engine(StaticPool(creator=lambda: dbapi), dialect, sa.URL.create("linked_mssql"))
    with engine.connect() as connection:
        rows = bench.benchmark(connection, 2)
    assert [(tables, queries) for _, _, tables, queries, _ in rows] == [
        (4, 1), (4, 2), (2, 4), (4, 2), (2, 4)
    ]
    assert cursor.execute.call_count == (1 + 2 + 4 + 2 + 4) * 3


@pytest.mark.parametrize("sql", [
    "SELECT name FROM sys.tables",
    "SELECT * FROM [HostDb].[INFORMATION_SCHEMA].[COLUMNS]",
    f"SELECT * FROM {bench.REMOTE}[TABLES] t JOIN INFORMATION_SCHEMA.TABLES s ON 1=1",
    f"SELECT * FROM {bench.REMOTE}[TABLES] t, INFORMATION_SCHEMA.TABLES s",
    f"DELETE FROM {bench.REMOTE}[TABLES]",
])
def test_reject_unexpected_sql(sql):
    with pytest.raises(bench.BenchmarkError):
        bench.check_statement(sql)


@pytest.mark.parametrize("method,result", [
    ("get_table_names", ["other"]),
    ("get_multi_columns", {}),
    ("get_multi_columns", {("bench_10", "item_001"): []}),
    ("get_multi_pk_constraint", {("bench_10", "item_001"): {
        "name": "PK_item_001", "constrained_columns": ["id", "tenant_id"]
    }}),
])
def test_reject_bad_metadata(method, result):
    with pytest.raises(bench.BenchmarkError):
        bench.validate("bench_10", method, ["item_001"], result)


@pytest.mark.parametrize("url", [
    None, "secret", URL.replace("127.0.0.1", "example.org"), URL + "&odbc_connect=secret",
    URL.replace("RemoteDb", "HostDb"), URL,
])
def test_errors_redacted(monkeypatch, capsys, url):
    monkeypatch.setattr("sys.argv", ["benchmark"])
    if url is None:
        monkeypatch.delenv("LINKED_MSSQL_URL", raising=False)
    else:
        monkeypatch.setenv("LINKED_MSSQL_URL", url)
    create = Mock(side_effect=RuntimeError(URL))
    monkeypatch.setattr(sa, "create_engine", create)
    assert bench.main() == 1
    assert create.call_count == int(url == URL)
    out, err = capsys.readouterr()
    assert not out and err and "secret" not in err and "://" not in err
