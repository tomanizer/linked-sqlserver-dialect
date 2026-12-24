"""Measure public Inspector calls on the disposable linked sandbox."""

import argparse
import os
import re
import statistics
import sys
import warnings
from collections import Counter
from time import perf_counter

import sqlalchemy as sa
from sqlalchemy.engine import make_url

import linked_sqlserver_dialect  # noqa: F401  Register the checkout's dialect.


SIZES = (10, 100)
FILTERS = (1, 2, 5, 10, 25, 100)
CHUNK = 100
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
    # The candidate adds lists of bound names. Drop them before the comma check.
    sql = re.sub(r" IN \((?:\?|:\w+)(?:, (?:\?|:\w+))*\)", " = ?", sql)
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


def batched(connection, method, schema, names):
    """Prototype for #35. Read exact name matches in chunks of bound names.

    Only the server knows its collation. A name keeps today's targeted lookup
    unless discovery finds that spelling and no other spelling of it. When the
    matches span schemas, every name does, because collisions must raise.
    """
    dialect = connection.dialect
    lookup = getattr(sa.inspect(connection), method)
    names = list(dict.fromkeys(names))
    if len(names) < 2:
        return lookup(schema=schema, filter_names=names)

    def read(sql, names, owner, order="", **params):
        if owner is not None:
            sql += " AND t.TABLE_SCHEMA = :schema"
            params["schema"] = owner
        stmt = sa.text(sql + order).bindparams(sa.bindparam("names", expanding=True))
        for i in range(0, len(names), CHUNK):
            chunk = names[i:i + CHUNK]
            yield from connection.execute(stmt, {"names": chunk, **params}).mappings().all()

    found = {(row["TABLE_SCHEMA"], row["TABLE_NAME"]) for row in read(
        f"SELECT t.TABLE_SCHEMA, t.TABLE_NAME FROM {REMOTE}[TABLES] t "
        "WHERE t.TABLE_NAME IN :names AND t.TABLE_TYPE = :kind",
        names, dialect._effective_schema(schema), kind="BASE TABLE")}
    owners = {owner for owner, _ in found}
    if len(owners) > 1:
        return lookup(schema=schema, filter_names=names)
    spellings = Counter(name.lower() for _, name in found)
    exact = {name for _, name in found if spellings[name.lower()] == 1} & set(names)
    grouped = {name: [] for name in names if name in exact}
    if exact:
        # Read one owner only. A view elsewhere can share a table's name.
        [owner] = owners
        if method == "get_multi_columns":
            rows = read(
                "SELECT t.TABLE_NAME, t.COLUMN_NAME, t.DATA_TYPE, t.CHARACTER_MAXIMUM_LENGTH, "
                "t.NUMERIC_PRECISION, t.NUMERIC_SCALE, t.DATETIME_PRECISION, t.IS_NULLABLE, "
                f"t.COLUMN_DEFAULT FROM {REMOTE}[COLUMNS] t WHERE t.TABLE_NAME IN :names",
                list(grouped), owner, " ORDER BY t.ORDINAL_POSITION")
        else:
            rows = read(
                "SELECT t.TABLE_NAME, k.COLUMN_NAME, t.CONSTRAINT_NAME "
                f"FROM {REMOTE}[TABLE_CONSTRAINTS] t JOIN {REMOTE}[KEY_COLUMN_USAGE] k "
                "ON t.CONSTRAINT_NAME = k.CONSTRAINT_NAME AND t.TABLE_SCHEMA = k.TABLE_SCHEMA "
                "AND t.TABLE_NAME = k.TABLE_NAME "
                "WHERE t.CONSTRAINT_TYPE = :kind AND t.TABLE_NAME IN :names",
                list(grouped), owner, " ORDER BY k.ORDINAL_POSITION", kind="PRIMARY KEY")
        for row in rows:
            if row["TABLE_NAME"] in grouped:
                grouped[row["TABLE_NAME"]].append(row)
    result = {}
    for name in names:
        if name not in grouped:
            result.update(lookup(schema=schema, filter_names=[name]))
        elif method == "get_multi_pk_constraint":
            result[schema, name] = dialect._pk_from_rows(
                [(row["COLUMN_NAME"], row["CONSTRAINT_NAME"]) for row in grouped[name]])
        elif grouped[name]:
            result[schema, name] = dialect._columns_from_rows(grouped[name], owner, name)
    return result


def cases():
    for size in SIZES:
        schema = f"bench_{size}"
        names = [f"item_{i:03}" for i in range(1, size + 1)]
        yield schema, "get_table_names", "all", names
        subsets = [names[::size // count][-count:] for count in FILTERS if count <= size]
        for method in ("get_multi_columns", "get_multi_pk_constraint"):
            yield schema, method, "all", names
            for subset in subsets:
                yield schema, method, "filter", subset
                yield schema, method, "batched", subset
        # MetaData passes its selection to both bulk methods as a filter.
        yield schema, "MetaData.reflect", "only", names[:25]


def call(connection, schema, method, mode, names):
    if method == "MetaData.reflect":
        metadata = sa.MetaData()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", sa.exc.SAWarning)  # Partial autoload.
            metadata.reflect(connection, schema=schema, only=names)
        return metadata.tables
    if mode == "batched":
        return batched(connection, method, schema, names)
    options = {"filter_names": names} if mode == "filter" else {}
    return getattr(sa.inspect(connection), method)(schema=schema, **options)


def check_matching(connection):
    """Require the candidate and Inspector to agree on the collision fixture."""
    probe = "reflection_probe"
    for schema, names in [
        ("dbo", [probe, probe.upper(), "missing", probe]),
        ("archive", [probe.title(), "missing"]),
        ("dbo", ["missing"]),
        (None, ["example_table", "Example_Table", "missing"]),
        (None, [probe]),
        (None, [probe, "example_table"]),
    ]:
        for method in ("get_multi_columns", "get_multi_pk_constraint"):
            results = []
            for mode in ("filter", "batched"):
                try:
                    results.append(repr(sorted(
                        call(connection, schema, method, mode, names).items(), key=repr)))
                except sa.exc.InvalidRequestError:
                    results.append("ambiguous")
            if results[0] != results[1] or (results[0] == "ambiguous") != (
                schema is None and probe in names
            ):
                raise BenchmarkError(f"Candidate and Inspector differ for {method} in {schema}")


def validate(schema, method, names, result):
    if method == "get_table_names":
        if sorted(result) != names:
            raise BenchmarkError(f"Unexpected inventory in {schema}")
        return
    if method == "MetaData.reflect":
        if set(result) != {f"{schema}.{name}" for name in names}:
            raise BenchmarkError(f"Unexpected MetaData selection in {schema}")
        for table in result.values():
            if (
                table.c.keys() != ["id", "tenant_id", "remote_marker"]
                or table.primary_key.columns.keys() != ["tenant_id", "id"]
            ):
                raise BenchmarkError(f"Unexpected table in {schema}")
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
        check_matching(connection)
        for schema, method, mode, names in cases():
            validate(schema, method, names, call(connection, schema, method, mode, names))

        # Run every case once per repeat, so that other load affects all of them.
        measured = [(case, [], set()) for case in cases()]
        for _ in range(repeats):
            for (schema, method, mode, names), timings, counts in measured:
                count = 0
                start = perf_counter()
                result = call(connection, schema, method, mode, names)
                timings.append((perf_counter() - start) * 1000)
                counts.add(count)
                validate(schema, method, names, result)
        for (schema, method, mode, names), timings, counts in measured:
            if 0 in counts or len(counts) != 1:
                raise BenchmarkError(f"Missing or inconsistent SQL count for {schema} {method}")
            rows.append((schema, method, mode, len(names), *counts, statistics.median(timings)))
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
    print("schema method mode tables queries median_ms")
    for schema, method, mode, tables, count, elapsed in rows:
        print(schema, method, mode, tables, count, f"{elapsed:.2f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
