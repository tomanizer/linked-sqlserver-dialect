"""Metadata that INFORMATION_SCHEMA cannot give is flagged, not lost silently."""
import re
import warnings
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SAWarning
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.pool import StaticPool
from sqlalchemy.schema import CreateIndex
from sqlalchemy.sql.expression import ClauseElement
from sqlalchemy.sql.sqltypes import NullType

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc

EMOJI = "\N{GRINNING FACE}"


class FakeCursor:
    """Answer INFORMATION_SCHEMA queries from ``remote`` and record the rest."""

    rowcount = 1
    description = None

    def __init__(self, remote, host_sql):
        self.remote, self.host_sql = remote, host_sql

    def execute(self, sql, *params):
        self.description, self.rows = None, []
        source = re.search(r"\[LS\]\.\[Remote\]\.\[INFORMATION_SCHEMA\]\.\[(\w+)\]", sql)
        if source is None:
            self.host_sql.append(sql)
            return
        params = params[0] if len(params) == 1 and isinstance(params[0], (tuple, list)) else params
        values = iter(params)
        wanted = {
            field: [next(values) for _ in marks.split(",")]
            for field, marks in re.findall(r"(\w+) (?:=|IN) (\?|\([?, ]+\))", sql)
        }
        assert next(values, None) is None
        fields = re.sub(
            r"TOP \(2\)|COUNT\(\*\) OVER \(.*\) AS|\w+\.", "",
            sql[len("SELECT "):sql.index(" FROM ")],
        )
        fields = [field.strip() for field in fields.split(",")]
        self.description = [(field, None, None, None, None, None, None) for field in fields]
        self.rows = [
            tuple({"SPELLINGS": 1, **row}.get(field) for field in fields)  # Names never collide.
            for row in self.remote.get(source[1], [])
            if all(row.get(field) in values for field, values in wanted.items())
        ]

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def setinputsizes(self, sizes):
        pass

    def close(self):
        pass


def table(name, *columns, key=(), schema="sales"):
    owner = {"TABLE_SCHEMA": schema, "TABLE_NAME": name}
    return {
        "TABLES": [{**owner, "TABLE_TYPE": "BASE TABLE"}],
        "COLUMNS": [
            {**owner, "COLUMN_NAME": column, "DATA_TYPE": kind, "IS_NULLABLE": "NO"}
            for column, kind in columns
        ],
        "TABLE_CONSTRAINTS": [
            {**owner, "COLUMN_NAME": column, "CONSTRAINT_NAME": "pk"} for column in key
        ],
    }


@pytest.fixture
def linked():
    remote, host_sql = {}, []

    def add(tables):
        for source, rows in tables.items():
            remote.setdefault(source, []).extend(rows)

    dialect = LinkedMSDialect_pyodbc(
        dbapi=Mock(paramstyle="qmark", version="5.0", Error=RuntimeError),
        linked_server="LS", database="Remote", schema="sales",
    )
    dialect.default_schema_name = "dbo"
    dialect.server_version_info = (16, 0)
    dbapi_connection = SimpleNamespace(
        cursor=lambda: FakeCursor(remote, host_sql),
        commit=lambda: None, rollback=lambda: None, close=lambda: None,
    )
    # Construct the Engine directly to exclude host initialization probes.
    engine = Engine(
        StaticPool(creator=lambda: dbapi_connection), dialect, sa.URL.create("linked_mssql")
    )
    return SimpleNamespace(engine=engine, add=add, host_sql=host_sql)


@pytest.fixture
def places(linked):
    linked.add(table("place", ("id", "int"), ("spot", "geography"), ("path", "hierarchyid")))
    linked.add(table("site", ("id", "int"), ("spot", "geography")))
    return linked


def single(engine):
    inspector = sa.inspect(engine)
    return {name: inspector.get_columns(name) for name in ("place", "site")}


def bulk(engine):
    return {key[1]: cols for key, cols in sa.inspect(engine).get_multi_columns().items()}


def filtered(engine):
    found = sa.inspect(engine).get_multi_columns(filter_names=["place", "site"])
    return {key[1]: cols for key, cols in found.items()}


def described(tables):
    return {t.name: [{"name": c.name, "type": c.type} for c in t.columns] for t in tables}


def autoload(engine):
    metadata = sa.MetaData()
    return described(sa.Table(n, metadata, autoload_with=engine) for n in ("place", "site"))


def reflect(engine):
    metadata = sa.MetaData()
    metadata.reflect(engine)
    return described(metadata.tables.values())


PLACE_WARNINGS = [
    "Did not recognize type 'geography' of column 'spot' in linked object 'sales.place'",
    "Did not recognize type 'hierarchyid' of column 'path' in linked object 'sales.place'",
    "Did not recognize type 'geography' of column 'spot' in linked object 'sales.site'",
]


def unknown(caught):
    return [w for w in caught if "Did not recognize" in str(w.message)]


@pytest.mark.parametrize("path", [single, bulk, filtered, autoload, reflect])
@pytest.mark.parametrize("action", ["always", "default"])
def test_unknown_types_warn_once_per_column(places, path, action):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter(action)
        found = path(places.engine)

    caught = unknown(caught)
    # The object name keeps the default filter from hiding the second "spot".
    assert sorted(str(w.message) for w in caught) == sorted(PLACE_WARNINGS)
    assert {w.category for w in caught} == {SAWarning}
    assert {w.filename for w in caught} == {__file__}
    kinds = {name: [type(c["type"]) for c in columns] for name, columns in found.items()}
    assert kinds["place"][1:] == [NullType, NullType]
    assert kinds["site"][1:] == [NullType]
    assert issubclass(kinds["place"][0], sa.Integer)


def test_each_reflection_warns_again_unless_filtered(places):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for _ in range(2):
            sa.inspect(places.engine).get_columns("site")
    assert len(unknown(caught)) == 2

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        for _ in range(2):
            sa.inspect(places.engine).get_columns("site")
        assert len(unknown(caught)) == 1  # Python hides a repeat from one line,
        sa.inspect(places.engine).get_columns("site")
        assert len(unknown(caught)) == 2  # but not from another.


@pytest.mark.parametrize("name", [
    "odd\r\nWARNING: forged", "100%s %(x)s", "\N{RIGHT-TO-LEFT OVERRIDE}abc", "it's", "a\x00\x1b[31m",
    None,
])
def test_unusual_type_and_column_names_stay_on_one_line(linked, name):
    linked.add(table("t", (name or "c", name)))
    with pytest.warns(SAWarning, match="^Did not recognize type") as caught:
        (column,) = sa.inspect(linked.engine).get_columns("t")
    (message,) = [str(w.message) for w in caught]
    assert message.isprintable()
    assert repr(name) in message
    assert column["name"] == (name or "c")
    assert isinstance(column["type"], NullType)


def test_columns_left_out_or_defined_by_the_user_still_warn(places):
    with pytest.warns(SAWarning) as caught:
        site = sa.Table(
            "site", sa.MetaData(), sa.Column("spot", sa.LargeBinary), autoload_with=places.engine
        )
    assert [str(w.message) for w in unknown(caught)] == PLACE_WARNINGS[2:]
    assert isinstance(site.c.spot.type, sa.LargeBinary)

    with pytest.warns(SAWarning) as caught:
        site = sa.Table("site", sa.MetaData(), include_columns=["id"], autoload_with=places.engine)
    assert [str(w.message) for w in unknown(caught)] == PLACE_WARNINGS[2:]
    assert site.c.keys() == ["id"]


def test_warnings_as_errors_stop_reflection(places):
    metadata = sa.MetaData()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(SAWarning, match="Did not recognize type"):
            sa.inspect(places.engine).get_columns("place")
        with pytest.raises(SAWarning, match="Did not recognize type"):
            metadata.reflect(places.engine)
        assert not metadata.tables

        # The documented filter restores the result, like SQLAlchemy's own warning.
        warnings.filterwarnings("ignore", "Did not recognize type", SAWarning)
        assert len(sa.inspect(places.engine).get_columns("place")) == 3


@pytest.mark.parametrize("definition,warns", [
    ("x" * 3999, False),
    ("x" * 4000, True),
    ("x" * 3990 + " " * 10, True),
    (EMOJI * 2000, True),  # 4,000 UTF-16 code units, as SQL Server counts.
    (EMOJI * 1999 + "x", False),
    ("x" * 3999 + "\ud83d", True),
    (None, False),
], ids=["3999", "4000", "spaces", "emoji-4000", "emoji-3999", "half-pair", "null"])
def test_long_view_definition_warns(linked, definition, warns):
    linked.add({"VIEWS": [
        {"TABLE_SCHEMA": "sales", "TABLE_NAME": "v", "VIEW_DEFINITION": definition}
    ]})
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert sa.inspect(linked.engine).get_view_definition("v") == definition
    assert [(w.category, str(w.message), w.filename) for w in caught] == [(
        SAWarning,
        "The definition of linked view 'sales.v' reached the 4,000-character limit of "
        "INFORMATION_SCHEMA and may be cut off",
        __file__,
    )] * warns


def test_long_view_warning_as_error(linked):
    linked.add({"VIEWS": [
        {"TABLE_SCHEMA": "sales", "TABLE_NAME": "v", "VIEW_DEFINITION": "x" * 4000}
    ]})
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(SAWarning, match="may be cut off"):
            sa.inspect(linked.engine).get_view_definition("v")


def column_argument(engine):
    return sa.Table(
        "item", sa.MetaData(),
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=False),
        autoload_with=engine,
    )


def column_event(engine):
    metadata = sa.MetaData()

    @sa.event.listens_for(metadata, "column_reflect")
    def no_identity(inspector, table, column_info):
        if (table.name, column_info["name"]) == ("item", "id"):
            column_info["autoincrement"] = False

    metadata.reflect(engine, only=["item"])
    return metadata.tables["item"]


INSERT = "INSERT INTO item (id, name) VALUES (?, ?)"


@pytest.mark.filterwarnings("ignore:Linked autoload reflects only")
@pytest.mark.parametrize("load,expected", [
    (
        lambda engine: sa.Table("item", sa.MetaData(), autoload_with=engine),
        ["SET IDENTITY_INSERT item ON", INSERT, "SET IDENTITY_INSERT item OFF"],
    ),
    (column_argument, [INSERT]),
    (column_event, [INSERT]),
], ids=["default", "column", "event"])
def test_insert_with_explicit_id(linked, load, expected):
    """SQL Server rejects SET IDENTITY_INSERT on a host table without an identity."""
    linked.add(table("item", ("id", "int"), ("name", "nvarchar"), key=["id"]))
    item = load(linked.engine)
    with linked.engine.begin() as conn:
        conn.execute(item.insert(), {"id": 7, "name": "x"})
    assert linked.host_sql == expected


class Marker(ClauseElement):
    inherit_cache = False


@compiles(Marker)
def _default_marker(element, compiler, **kw):
    return "default"


@compiles(Marker, "mssql")
def _mssql_marker(element, compiler, **kw):
    return "mssql"


class LinkedMarker(ClauseElement):
    inherit_cache = False


@compiles(LinkedMarker, "mssql", "linked_mssql")
def _linked_marker(element, compiler, **kw):
    return "both"


def test_constructs_targeted_at_mssql(linked):
    """Document which of them apply. SQLAlchemy matches most by dialect name."""
    dialect = linked.engine.dialect
    item = sa.Table("item", sa.MetaData(), sa.Column("id", sa.Integer))

    def sql(element):
        return str(element.compile(dialect=dialect))

    for name, applies in [("mssql", False), ("linked_mssql", True)]:
        assert ("NOLOCK" in sql(sa.select(item).with_hint(item, "WITH (NOLOCK)", name))) is applies
        option = sa.select(item).with_statement_hint("OPTION (MAXDOP 1)", name)
        assert ("MAXDOP" in sql(option)) is applies
        kind = sa.String().with_variant(sa.Unicode(), name)
        assert isinstance(kind.dialect_impl(dialect), sa.Unicode) is applies
        ddl = sa.DDL(f"PRINT '{name}'").execute_if(dialect=name)
        sa.event.listen(item, "after_create", ddl)
    assert sql(Marker()) == "default"
    assert sql(LinkedMarker()) == "both"

    with linked.engine.begin() as conn:
        item.create(conn, checkfirst=False)
    assert linked.host_sql[1:] == ["PRINT 'linked_mssql'"]

    both = sa.String().with_variant(sa.Unicode(), "mssql", "linked_mssql")
    assert isinstance(both.dialect_impl(dialect), sa.Unicode)

    # Keyword options are read by the inherited MSSQL compiler, so they still apply.
    index = sa.Index("ix", item.c.id, mssql_clustered=True)
    assert "CLUSTERED" in sql(CreateIndex(index))
