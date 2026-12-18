"""Measure public Inspector calls on the disposable linked sandbox."""

import argparse
import os
import re
import statistics
import sys
from time import perf_counter

import sqlalchemy as sa
from sqlalchemy.engine import make_url

import linked_sqlserver_dialect  # noqa: F401  Register the checkout's dialect.


SIZES = (10, 100)
REMOTE = "[LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA]."
SOURCES = {REMOTE + f"[{view}]" for view in (
    "TABLES", "COLUMNS", "TABLE_CONSTRAINTS", "KEY_COLUMN_USAGE"
)}


class BenchmarkError(Exception):
    """A safe diagnostic with no driver, SQL or connection details."""


def sandbox_url():
    url = make_url(os.environ["LINKED_MSSQL_URL"])
    if (
        url.drivername != "linked_mssql+pyodbc"
        or url.host != "127.0.0.1"
        or url.port != 14331
        or url.database != "HostDb"
        or url.query.get("linked_server") != "LS_REMOTE"
        or url.query.get("database") != "RemoteDb"
        or url.query.get("driver") != "ODBC Driver 18 for SQL Server"
        or url.query.get("TrustServerCertificate") != "yes"
        or set(url.query) - {"driver", "TrustServerCertificate", "linked_server", "database"}
    ):
        raise BenchmarkError("Expected the sandbox LINKED_MSSQL_URL in docs/benchmarks.md")
    return url


def check_statement(sql):
    # The dialect emits simple SELECTs with one FROM and optionally a JOIN.
    sources = re.findall(r"\b(?:FROM|JOIN)\s+(\S+)", sql, re.I)
    if (
        not sql.startswith("SELECT ")
        or " FROM " not in sql
        or "," in sql.split(" FROM ", 1)[1]
        or not sources
        or any(source not in SOURCES for source in sources)
        or re.search(r";|--|/\*|\b(?:INTO|SYS|APPLY)\b", sql, re.I)
    ):
        raise BenchmarkError("Unexpected SQL during linked reflection")


def cases():
    for size in SIZES:
        schema = f"bench_{size}"
        names = [f"item_{i:03}" for i in range(1, size + 1)]
        yield schema, "get_table_names", {}, names
        for method in ("get_multi_columns", "get_multi_pk_constraint"):
            yield schema, method, {}, names
            subset = [names[0], names[-1]]
            yield schema, method, {"filter_names": subset}, subset


def validate(schema, method, names, result):
    if method == "get_table_names":
        if sorted(result) != names:
            raise BenchmarkError(f"Unexpected inventory in {schema}")
        return
    if result.keys() != {(schema, name) for name in names}:
        raise BenchmarkError(f"Unexpected {method} coverage in {schema}")
    for (_, name), metadata in result.items():
        if method == "get_multi_columns":
            columns = [(c["name"], c["nullable"]) for c in metadata]
            if columns != [("id", False), ("tenant_id", False), ("remote_marker", True)]:
                raise BenchmarkError(f"Unexpected columns in {schema}.{name}")
        elif (
            metadata["name"] != f"PK_{name}"
            or metadata["constrained_columns"] != ["tenant_id", "id"]
        ):
            raise BenchmarkError(f"Unexpected primary key in {schema}.{name}")


def benchmark(connection, repeats):
    count = 0

    def record(conn, cursor, statement, parameters, context, executemany):
        nonlocal count
        check_statement(statement)
        count += 1

    rows = []
    sa.event.listen(connection, "before_cursor_execute", record)
    try:
        # Check all cases on both schemas before collecting any timings.
        for schema, method, options, names in cases():
            result = getattr(sa.inspect(connection), method)(schema=schema, **options)
            validate(schema, method, names, result)

        for schema, method, options, names in cases():
            timings = []
            counts = set()
            for _ in range(repeats):
                lookup = getattr(sa.inspect(connection), method)
                count = 0
                start = perf_counter()
                result = lookup(schema=schema, **options)
                timings.append((perf_counter() - start) * 1000)
                counts.add(count)
                validate(schema, method, names, result)
            if 0 in counts or len(counts) != 1:
                raise BenchmarkError(f"Missing or inconsistent SQL count for {schema} {method}")
            rows.append((schema, method, len(names), count, statistics.median(timings)))
    finally:
        sa.event.remove(connection, "before_cursor_execute", record)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, choices=range(1, 11), default=3)
    args = parser.parse_args()
    try:
        engine = sa.create_engine(sandbox_url(), connect_args={"timeout": 5})
        try:
            with engine.connect() as connection:
                rows = benchmark(connection, args.repeats)
        finally:
            engine.dispose()
    except BenchmarkError as error:
        print(error, file=sys.stderr)
        return 1
    except Exception as error:
        # Driver diagnostics and URL parsing errors may contain credentials.
        print(f"Check LINKED_MSSQL_URL and the sandbox ({type(error).__name__})", file=sys.stderr)
        return 1

    print(f"SQLAlchemy {sa.__version__}, {args.repeats} repeats")
    print("schema method tables queries median_ms")
    for schema, method, tables, count, elapsed in rows:
        print(schema, method, tables, count, f"{elapsed:.2f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
