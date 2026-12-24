import re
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


@pytest.fixture
def connection():
    # Simulate the cursor only. Count real dialect statements via SQLAlchemy events.
    # Names compare like a case-insensitive catalog that ignores Python's rules.
    cursor = Mock()
    tables = {("bench_4", f"item_{i:03}"): ["tenant_id", "id"] for i in range(1, 5)}
    tables |= {
        ("dbo", "reflection_probe"): ["tenant_id", "id"],
        ("archive", "reflection_probe"): ["id"],
        ("dbo", "example_table"): [],
    }

    def execute(sql, params):
        def bound(field):
            match = re.search(rf"{field} (?:= :(\w+)|IN \(([^)]*)\))", sql)
            if not match:
                return None
            keys = [match[1]] if match[1] else re.findall(r":(\w+)", match[2])
            return {params[key].lower() for key in keys}

        schemas, names = bound("TABLE_SCHEMA"), bound("TABLE_NAME")
        matches = [
            (owner, name, keys) for (owner, name), keys in tables.items()
            if (schemas is None or owner in schemas) and (names is None or name in names)
        ]
        fields = re.findall(r"(?:\w+\.)?(\w+)(?:,|$)", sql.split(" FROM ")[0].removeprefix("SELECT "))
        if ".[TABLES]" in sql:
            rows = [dict(TABLE_SCHEMA=owner, TABLE_NAME=name) for owner, name, _ in matches]
        elif ".[COLUMNS]" in sql:
            rows = [dict.fromkeys(fields) | dict(
                TABLE_SCHEMA=owner, TABLE_NAME=name, COLUMN_NAME=column, DATA_TYPE="int",
                IS_NULLABLE="YES" if column == "remote_marker" else "NO",
            ) for column in ("id", "tenant_id", "remote_marker") for owner, name, _ in matches]
        else:
            assert ".[TABLE_CONSTRAINTS]" in sql and ".[KEY_COLUMN_USAGE]" in sql
            rows = [dict(
                TABLE_SCHEMA=owner, TABLE_NAME=name, COLUMN_NAME=keys[i],
                CONSTRAINT_NAME=f"PK_{name}",
            ) for i in range(2) for owner, name, keys in matches if i < len(keys)]
        cursor.description = [(field, None, None, None, None, None, None) for field in fields]
        cursor.fetchall.return_value = [tuple(row[field] for field in fields) for row in rows]

    cursor.execute.side_effect = execute
    dbapi = Mock()
    dbapi.cursor.return_value = cursor
    dialect = LinkedMSDialect_pyodbc(
        linked_server="LS_REMOTE", database="RemoteDb", paramstyle="named"
    )
    dialect.server_version_info = (16, 0)
    engine = Engine(StaticPool(creator=lambda: dbapi), dialect, sa.URL.create("linked_mssql"))
    with engine.connect() as conn:
        yield conn


def test_public_inspector_counts(monkeypatch, connection):
    monkeypatch.setattr(bench, "SIZES", (4,))
    monkeypatch.setattr(bench, "FILTERS", (1, 4, 5))
    rows = bench.benchmark(connection, 2)
    bulk = [("all", 4, 2), ("filter", 1, 2), ("batched", 1, 2), ("filter", 4, 8), ("batched", 4, 2)]
    # MetaData lists names, then sends them to both bulk methods as a filter.
    assert [row[2:5] for row in rows] == [("all", 4, 1), *bulk, *bulk, ("only", 4, 1 + 8 + 8)]


def test_candidate_matching(connection):
    bench.check_matching(connection)


@pytest.mark.parametrize("names,statements", [
    (["item_001", "item_002"], 2),
    (["item_001", "missing"], 3),  # One targeted lookup confirms the missing name.
    (["ITEM_001"], 3),  # No exact match, so discovery, then the targeted pair.
])
def test_candidate_fallback_cost(connection, names, statements):
    seen = []
    sa.event.listen(connection, "before_cursor_execute", lambda *args: seen.append(args[2]))
    result = bench.batched(connection, "get_multi_columns", "bench_4", names)
    assert set(result) == {("bench_4", name) for name in names if name != "missing"}
    assert len(seen) == statements


def test_candidate_chunks(monkeypatch, connection):
    monkeypatch.setattr(bench, "CHUNK", 3)
    seen = []
    sa.event.listen(connection, "before_cursor_execute", lambda *args: seen.append(args[2]))
    names = [f"item_{i:03}" for i in range(1, 5)]
    result = bench.batched(connection, "get_multi_pk_constraint", "bench_4", names)
    bench.validate("bench_4", "get_multi_pk_constraint", names, result)
    assert len(seen) == 4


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
