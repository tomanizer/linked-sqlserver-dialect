"""Batched reads for filtered names must return what targeted lookups return."""
import random
import re
import sqlite3
import unicodedata
import warnings
from unittest.mock import Mock

import pyodbc
import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.engine.reflection import ObjectKind, ObjectScope
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc

COLUMNS = "get_multi_columns"
KEYS = "get_multi_pk_constraint"
BULK = [COLUMNS, KEYS]
T, V = "BASE TABLE", "VIEW"
DENIED = (
    "[42000] [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]"
    "The SELECT permission was denied on the object 'x'. (229) (SQLExecDirectW)"
)
VIEWS = {
    "TABLES": "TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE",
    "COLUMNS": "TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, "
    "NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION, IS_NULLABLE, COLUMN_DEFAULT, "
    "ORDINAL_POSITION",
    "TABLE_CONSTRAINTS": "TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, CONSTRAINT_TYPE",
    "KEY_COLUMN_USAGE": "TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, COLUMN_NAME, ORDINAL_POSITION",
}


def loose(name):
    """Compare like a server that ignores case, accents, width, kana and final spaces."""
    folded = unicodedata.normalize("NFKD", name).casefold().rstrip(" ")
    return "".join(
        chr(ord(c) + 96) if "\u3041" <= c <= "\u3096" else c
        for c in folded if not unicodedata.combining(c)
    )


class Catalog:
    """A linked catalog in SQLite, so that real SQL decides which names are equal."""

    def __init__(self, objects, *, compare=str, denied=()):
        """
        objects: (schema, name, kind, columns, key columns). A column named geo*
        has an unknown type. denied: (view, name) pairs whose rows deny a query.
        """
        self.statements = []
        self.db = db = sqlite3.connect(":memory:", check_same_thread=False)
        db.create_collation(
            "server", lambda a, b: (compare(a) > compare(b)) - (compare(a) < compare(b))
        )
        for view, fields in VIEWS.items():
            for field in ("TABLE_SCHEMA", "TABLE_NAME", "CONSTRAINT_NAME"):
                fields = re.sub(rf"\b{field}\b", f"{field} COLLATE server", fields)
            denial = "" if view == "KEY_COLUMN_USAGE" else ", DENIED"
            db.execute(f"CREATE TABLE {view} ({fields}{denial})")
        db.execute("CREATE VIEW VIEWS AS SELECT * FROM TABLES WHERE TABLE_TYPE = 'VIEW'")

        def add(view, owner, name, *values):
            row = [owner, name, *values]
            if view != "KEY_COLUMN_USAGE":
                row.append((view, name) in denied)
            db.execute(f"INSERT INTO {view} VALUES ({', '.join('?' * len(row))})", row)

        for owner, name, kind, columns, key in objects:
            add("TABLES", owner, name, kind)
            for i, column in enumerate(columns):
                type_ = "geography" if column.startswith("geo") else "int"
                add("COLUMNS", owner, name, column, type_, *[None] * 4, "NO", None, i)
            if key:
                add("TABLE_CONSTRAINTS", owner, name, "PK_" + name, "PRIMARY KEY")
            for i, column in enumerate(key):
                add("KEY_COLUMN_USAGE", owner, name, "PK_" + name, column, i)

    def execute(self, cursor, sql, params):
        self.statements.append((sql, dict(params)))
        source = "[LS].[Remote].[INFORMATION_SCHEMA]."
        assert sql.startswith("SELECT ") and source in sql
        sql = re.sub(re.escape(source) + r"\[(\w+)\]", r"\1", sql)
        limit = " LIMIT 2" if "TOP (2)" in sql else ""
        sql = sql.replace("TOP (2) ", "") + limit
        # A server that denies part of a query denies all of it.
        body = sql[sql.index(" FROM "):].split(" ORDER BY ")[0].removesuffix(limit)
        body += " AND DENIED" if " WHERE " in body else " WHERE DENIED"
        if self.db.execute("SELECT 1" + body, params).fetchone():
            raise pyodbc.ProgrammingError("42000", DENIED)
        rows = self.db.execute(sql, params)
        cursor.description = [(field[0], *[None] * 6) for field in rows.description]
        cursor.fetchall.return_value = rows.fetchall()

    def connect(self, **options):
        cursor = Mock()
        cursor.execute.side_effect = lambda sql, params: self.execute(cursor, sql, params)
        dbapi = Mock()
        dbapi.cursor.return_value = cursor
        dialect = LinkedMSDialect_pyodbc(
            linked_server="LS", database="Remote", paramstyle="named", dbapi=pyodbc, **options
        )
        dialect.server_version_info = (16, 0)
        return Engine(StaticPool(creator=lambda: dbapi), dialect, sa.URL.create("x")).connect()


def targeted(connection):
    """Turn batching off, which leaves the lookups that single names use."""
    connection.dialect._exact_matches = lambda *args: {}
    return connection


def outcome(call):
    """Capture results in order, or the error, and the warnings in order."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            result = call()
        except (sa.exc.SQLAlchemyError, UnicodeError) as error:
            result = (type(error).__name__, str(getattr(error, "orig", error)))
    return repr(result), [str(w.message) for w in caught]


def bulk(connection, method, names, schema="dbo", **kw):
    lookup = getattr(sa.inspect(connection), method)
    return outcome(lambda: list(lookup(schema=schema, filter_names=names, **kw).items()))


def reflect(connection, names, schema="dbo", views=False):
    def call():
        metadata = sa.MetaData()
        # reflect() passes the selection as a set, so sort what it returns.
        metadata.reflect(connection, schema=schema, only=names, views=views)
        return [
            (key, [(c.name, c.type) for c in table.columns], table.primary_key.columns.keys(),
             table.primary_key.name)
            for key, table in sorted(metadata.tables.items())
        ]

    result, caught = outcome(call)
    return result, sorted(caught)


def compare(catalog, call, **options):
    """Return today's outcome after checking that batching does not change it."""
    expected = call(targeted(catalog.connect(**options)))
    before = len(catalog.statements)
    assert call(catalog.connect(**options)) == expected
    return expected[0], before, len(catalog.statements) - before


def table(name, *columns, owner="dbo", kind=T, key=()):
    return owner, name, kind, list(columns or ["id", name + "_col"]), list(key)


FAMILIES = [
    ["item", "Item", "ITEM", "item ", "\uff49tem"],
    ["cafe", "caf\u00e9", "cafe\u0301", "CAF\u00c9"],
    ["strasse", "stra\u00dfe"],
    ["\u30ab", "\u304b", "\uff76"],
]
SINGLES = ["a", "b", "c", "owner's view", "geo"]


def random_case(rng):
    """Generate one catalog and request, with collisions far more often than in practice."""
    server = rng.choice([str, loose])
    # A catalog can be stricter than the comparison used to search it.
    unique = rng.choice([str, server])
    pool = rng.choice([SINGLES, SINGLES + rng.choice(FAMILIES), sum(FAMILIES, SINGLES)])
    objects, seen = [], set()
    for owner in rng.choice([["dbo"], ["dbo", "archive"], ["dbo", "DBO", "archive"]]):
        for name in pool:
            if rng.random() < 0.5 or (unique(owner), unique(name)) in seen:
                continue
            seen.add((unique(owner), unique(name)))
            kind = rng.choice([T, T, V])
            columns = rng.sample(["id", "code", "geo", "n_" + name], rng.randint(0, 4))
            key = [] if kind == V else rng.sample(columns + [None], rng.randint(0, len(columns)))
            objects.append((owner, name, kind, columns, key))
    names = [name for _, name, _, _, _ in objects] + ["missing"]
    denied = {
        (rng.choice(["TABLES", "COLUMNS", "TABLE_CONSTRAINTS"]), rng.choice(names))
        for _ in range(rng.choice([0, 0, 0, 1, 2]))
    }
    overrides = {
        rng.choice(["", "dbo.", "DBO.", "archive."]) + rng.choice(names).strip(): ["id"]
        for _ in range(rng.choice([0, 0, 1, 3]))
    }
    options = {"schema": rng.choice([None, None, "dbo"]), "pk_overrides": overrides}
    pick = rng.choice([names, pool + ["missing"]])
    return Catalog(objects, compare=server, denied=denied), options, {
        "names": rng.choices(pick, k=rng.randint(1, 8)),
        "schema": rng.choice([None, "dbo", "dbo", "DBO", "archive"]),
        "kind": rng.choice([ObjectKind.TABLE, ObjectKind.TABLE, ObjectKind.VIEW, ObjectKind.ANY]),
        "scope": rng.choice([ObjectScope.DEFAULT] * 5 + [ObjectScope.ANY, ObjectScope.TEMPORARY]),
        "chunk": rng.choice([1, 2, 3, 100]),
    }


@pytest.mark.parametrize("seed", range(150))
def test_random_catalogs(monkeypatch, seed):
    catalog, options, request = random_case(random.Random(seed))
    chunk = request.pop("chunk")
    monkeypatch.setattr("linked_sqlserver_dialect.base._BATCH_SIZE", chunk)
    chunks = -(-len(set(request["names"])) // chunk)
    for method in BULK:
        _, before, after = compare(
            catalog, lambda c, m=method: bulk(c, m, **request), **options
        )
        # Extra work is one discovery per chunk, plus reads that end in a denial.
        denied = catalog.db.execute(
            "SELECT 1 FROM COLUMNS WHERE DENIED "
            "UNION SELECT 1 FROM TABLE_CONSTRAINTS WHERE DENIED"
        ).fetchone()
        assert after <= before + chunks * (2 if denied else 1)
    # MetaData raises for a name that it did not list, so select names that it will.
    views = request["kind"] is ObjectKind.ANY
    schema = request["schema"] or options["schema"]
    listed = {name for name, in catalog.db.execute(
        "SELECT TABLE_NAME FROM TABLES WHERE (? OR TABLE_TYPE = 'BASE TABLE') "
        "AND TABLE_SCHEMA = coalesce(?, TABLE_SCHEMA)", (views, schema))}
    names = [name for name in request["names"] if name in listed]
    compare(catalog, lambda c: reflect(c, names, request["schema"], views), **options)


PAIRS = [
    ("item", "Item"), ("cafe", "caf\u00e9"), ("item", "item "), ("item", "\uff49tem"),
    ("\u30ab", "\u304b"), ("strasse", "stra\u00dfe"),
]


@pytest.mark.parametrize("method", BULK)
@pytest.mark.parametrize("pair", PAIRS)
@pytest.mark.parametrize("both", [True, False], ids=["both", "one"])
def test_spellings_that_the_server_treats_as_equal(method, pair, both):
    objects = [table(name, key=["id"]) for name in (*pair, "other")]
    names = ["other", *pair[:2 if both else 1]]
    # A looser comparison than the catalog's own must raise, as single names do.
    result, _, _ = compare(Catalog(objects, compare=loose), lambda c: bulk(c, method, names))
    assert "Ambiguous linked object" in result and repr(pair[0]) in result
    # A strict server tells them apart, so they batch.
    result, _, after = compare(Catalog(objects), lambda c: bulk(c, method, names))
    assert "Ambiguous" not in result
    assert after == 2


@pytest.mark.parametrize("method", BULK)
def test_a_view_elsewhere_adds_nothing(method):
    objects = [table("a", "id", key=["id"]), table("b", "id", key=["id"]),
               table("a", "view_col", owner="archive", kind=V)]
    catalog = Catalog(objects)
    result, _, after = compare(catalog, lambda c: bulk(c, method, ["a", "b"], schema=None))
    assert "view_col" not in result
    assert after == 2
    assert catalog.statements[-1][1]["schema"] == "dbo"  # Read the discovered schema only.


@pytest.mark.parametrize("method", BULK)
def test_a_similar_view_in_the_same_schema_gets_targeted_lookups(method):
    # Targeted column reads cannot tell the two apart, so batching must not try.
    objects = [table("a"), table("b"), table("A", kind=V)]
    _, before, after = compare(
        Catalog(objects, compare=loose), lambda c: bulk(c, method, ["a", "b"]))
    assert (before, after) == (4, 4)  # Only "b" is batched.


@pytest.mark.parametrize("method", BULK)
@pytest.mark.parametrize("names,schema,default,before,after", [
    (["a", "b"], None, None, 4, 5),  # The matches span schemas.
    (["a", "both"], None, None, 2, 3),  # Discovery stops at the ambiguous name.
    (["a", "x"], None, "dbo", 3, 3),
    (["a", "x"], "dbo", "archive", 3, 3),
    (["b", "y"], None, "dbo", 2, 3),  # Only in the other schema.
])
def test_schemas(method, names, schema, default, before, after):
    objects = [table("a"), table("both"), table("b", owner="archive"),
               table("both", owner="archive"), table("y", owner="archive")]
    assert compare(
        Catalog(objects), lambda c: bulk(c, method, names, schema), schema=default
    )[1:] == (before, after)


@pytest.mark.parametrize("method", BULK)
@pytest.mark.parametrize("names,before,after", [
    (["t0"], 2, 2),
    (["t0", "t0"], 2, 2),
    (["T0"], 2, 2),
    (["missing"], 1, 1),
    (["t0", "t1"], 4, 2),
    (["t1", "t0", "t1"], 4, 2),
    ([f"t{i}" for i in range(100)], 200, 2),
    ([f"t{i}" for i in range(101)], 202, 4),
    (["t0", "missing"], 3, 3),
    (["T0", "T1"], 4, 5),
    (["missing", "gone"], 2, 3),
    (["t0", "T0"], 4, 4),
])
def test_statement_counts(method, names, before, after):
    catalog = Catalog([table(f"t{i}", key=["id"]) for i in range(101)], compare=loose)
    assert compare(catalog, lambda c: bulk(c, method, names))[1:] == (before, after)
    for sql, params in catalog.statements:
        assert len(params) <= 102  # Names, a schema and a kind.
        assert not any(repr(name) in sql for name in names)


@pytest.mark.parametrize("method", BULK)
def test_one_name_sends_the_same_sql(method):
    catalog = Catalog([table("a"), table("b")])
    bulk(targeted(catalog.connect()), method, ["a"])
    expected = catalog.statements[:]
    del catalog.statements[:]
    bulk(catalog.connect(), method, ["a", "a"])
    assert catalog.statements == expected


@pytest.mark.parametrize("method", BULK)
@pytest.mark.parametrize("view", ["TABLES", "COLUMNS", "TABLE_CONSTRAINTS"])
def test_denials(method, view):
    objects = [table(name, key=["id"]) for name in ("a", "b", "c")]
    result, _, _ = compare(
        Catalog(objects, denied={(view, "b")}),
        lambda c: bulk(c, method, ["a", "b", "c"]),
        pk_overrides={"dbo.c": ["c_col"]},
    )
    if method == KEYS and view == "TABLES":
        assert result == "[]"
    elif method == KEYS:
        # One denied key hides neither its neighbour nor an override.
        assert "'constrained_columns': ['id'], 'name': 'PK_a'" in result
        assert "'constrained_columns': ['c_col'], 'name': None" in result
    else:
        assert ("229" in result) == (view != "TABLE_CONSTRAINTS")


def test_denied_columns_keep_earlier_warnings():
    catalog = Catalog([table("a", "geo"), table("b"), table("c", "geo")],
                      denied={("COLUMNS", "b")})
    compare(catalog, lambda c: bulk(c, COLUMNS, ["a", "b", "c"]))
    result, caught = bulk(catalog.connect(), COLUMNS, ["a", "b", "c"])
    assert "229" in result
    assert len(caught) == 1 and "dbo.a" in caught[0]


@pytest.mark.parametrize("method", BULK)
@pytest.mark.parametrize("failing", [1, 2])
def test_other_errors_propagate(method, failing):
    catalog = Catalog([table("a"), table("b")])
    run = catalog.execute
    error = pyodbc.ProgrammingError("42000", "syntax error")

    def execute(cursor, sql, params):
        run(cursor, sql, params)
        if len(catalog.statements) == failing:
            raise error

    catalog.execute = execute
    with pytest.raises(sa.exc.ProgrammingError) as caught:
        getattr(sa.inspect(catalog.connect()), method)(schema="dbo", filter_names=["a", "b"])
    assert caught.value.orig is error
    assert len(catalog.statements) == failing


def test_overrides_need_no_key_query():
    objects = [table(name, key=["id"]) for name in ("a", "b", "c")]
    overrides = {"dbo.a": ["one"], "a": ["two"], "B": ["three"]}
    catalog = Catalog(objects)
    call = lambda names: compare(  # noqa: E731
        catalog, lambda c: bulk(c, KEYS, names), pk_overrides=overrides)
    result, _, after = call(["a", "b"])
    assert "['one']" in result and "['three']" in result
    assert after == 1
    _, _, after = call(["a", "b", "c"])
    assert after == 2
    assert [p["names_1"] for sql, p in catalog.statements[-1:]] == ["c"]


@pytest.mark.parametrize("only,expected", [
    (["item", "Item"], ["id"]),  # MetaData knows that both exist.
    (["Item", "other"], ["code"]),  # It compares only the selected names.
])
def test_metadata_keeps_the_override_rules(only, expected):
    objects = [table(name, "id", "code", key=["id"]) for name in ("item", "Item", "other")]
    catalog = Catalog(objects)
    compare(catalog, lambda c: reflect(c, only), pk_overrides={"dbo.item": ["code"]})
    metadata = sa.MetaData()
    with pytest.warns(sa.exc.SAWarning, match="Linked autoload"):
        metadata.reflect(
            catalog.connect(pk_overrides={"dbo.item": ["code"]}), schema="dbo", only=only)
    keys = {t.name: t.primary_key.columns.keys() for t in metadata.tables.values()}
    assert keys["Item"] == expected


def test_direct_filters_keep_the_override_rules():
    # A direct caller can pass two spellings of one table, so both use the override.
    catalog = Catalog([table(name, key=["id"]) for name in ("item", "Item")])
    result, _, after = compare(
        catalog, lambda c: bulk(c, KEYS, ["item", "Item"]), pk_overrides={"dbo.item": ["code"]})
    assert result.count("['code']") == 2
    assert after == 1


def test_unknown_types_warn_once():
    objects = [table(name, "id", "geo") for name in ("a", "b")]
    connection = Catalog(objects).connect()
    _, caught = bulk(connection, COLUMNS, ["b", "a"])
    assert caught == [
        f"Did not recognize type 'geography' of column 'geo' in linked object 'dbo.{name}'"
        for name in ("b", "a")
    ]


@pytest.mark.parametrize("size,before,after", [(1, 5, 5), (25, 101, 5), (100, 401, 5)])
def test_metadata_reflect_counts(size, before, after):
    # Select at most half of a large schema, so that SQLAlchemy keeps its filter.
    catalog = Catalog([table(f"t{i}", key=["id"]) for i in range(200)])
    names = [f"t{i}" for i in range(size)]
    assert compare(catalog, lambda c: reflect(c, names))[1:] == (before, after)


@pytest.mark.skipif(not hasattr(sa.Inspector, "has_multi_table"), reason="SQLAlchemy 2.1+")
def test_existence_checks_stay_targeted():
    catalog = Catalog([table("a"), table("b")])
    found = sa.inspect(catalog.connect()).has_multi_table(["a", "b"], schema="dbo")
    assert found == {("dbo", "a"): True, ("dbo", "b"): True}
    assert len(catalog.statements) == 2
