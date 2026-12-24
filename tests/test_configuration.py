"""Every linked setting takes effect or raises, whichever way it is supplied."""
import copy
import re
import threading
import time

import pyodbc
import pytest
import sqlalchemy as sa
from sqlalchemy import event, inspect
from sqlalchemy.engine import URL
from sqlalchemy.pool import QueuePool

from linked_sqlserver_dialect import base  # Also registers the checkout's dialect.

SETTINGS = {"linked_server", "database", "schema", "pk_overrides"}
TARGET = {"linked_server": "LS", "database": "Remote"}
SECRET = "s3cret-pw"
SOURCE = re.compile(r"\[([^]]*)\]\.\[([^]]*)\]\.\[INFORMATION_SCHEMA\]\.\[(\w+)\]")


class FakeCursor:
    """Answer the host's first-connection queries and a small linked catalog."""

    description = None
    rowcount = -1

    def __init__(self, calls):
        self.calls = calls
        self.rows = []

    def execute(self, sql, params=()):
        self.calls.append((sql, tuple(params)))
        columns = ["value"]
        if "INFORMATION_SCHEMA" not in sql:
            answer = 1
            if "ProductVersion" in sql:
                answer = "16.0.1000.6"
            elif "isolation" in sql.lower():
                answer = "READ COMMITTED"
            self.rows = [(answer,)]
        else:
            assert sql.count("?") == len(params)
            wanted = dict(zip(re.findall(r"(\w+) = \?", sql), params, strict=True))
            found = [
                row
                for row in (("dbo", "Item"), ("sales", "Orders"))
                if row[0] == wanted.get("TABLE_SCHEMA", row[0])
                and row[1].lower() == wanted.get("TABLE_NAME", row[1]).lower()
            ]
            if ".[COLUMNS]" in sql:
                columns = [
                    "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE",
                    "CHARACTER_MAXIMUM_LENGTH", "NUMERIC_PRECISION", "NUMERIC_SCALE",
                    "DATETIME_PRECISION", "IS_NULLABLE", "COLUMN_DEFAULT",
                ]
                rows = [
                    (*row, column, "int", None, 10, 0, None, "NO", None)
                    for row in found for column in ("id", "a", "b", "c")
                ]
                if "SELECT TABLE_SCHEMA" not in sql:
                    columns, rows = columns[2:], [row[2:] for row in rows]
                self.rows = rows
            elif ".[TABLE_CONSTRAINTS]" in sql:
                columns = ["COLUMN_NAME", "CONSTRAINT_NAME"]
                self.rows = [("id", "PK") for _ in found]
            else:
                columns = re.findall(r"TABLE_(?:SCHEMA|NAME)", sql.split(" FROM ")[0])
                self.rows = [
                    tuple(row[column == "TABLE_NAME"] for column in columns) for row in found
                ]
        self.description = [(column, None, None, None, None, None, None) for column in columns]

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def setinputsizes(self, *args):
        pass

    def close(self):
        pass


class FakeDBAPIConnection:
    autocommit = False

    def __init__(self, calls):
        self.calls = calls

    def cursor(self):
        return FakeCursor(self.calls)

    def add_output_converter(self, *args):
        pass

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


class Server:
    def __init__(self):
        self.calls = []
        self.connects = []

    def connect(self, *args, **kwargs):
        assert not SETTINGS & set(kwargs), "A linked setting reached pyodbc"
        assert not any(value in str(args) for value in ("LS", "Remote", "pk_overrides"))
        self.connects.append((args, kwargs))
        return FakeDBAPIConnection(self.calls)


@pytest.fixture
def server(monkeypatch):
    server = Server()
    monkeypatch.setattr(pyodbc, "connect", server.connect)
    return server


def make_url(**query):
    query = {"driver": "ODBC Driver 18 for SQL Server", **query}
    return URL.create("linked_mssql+pyodbc", "user", SECRET, "host", 1433, "HostDb", query)


def make_engine(url=None, connect_args=None, **kw):
    kw.setdefault("poolclass", QueuePool)
    return sa.create_engine(make_url(**(url or {})), connect_args=connect_args or {}, **kw)


def target(server, engine):
    """Return the linked server, database and schema that a listing used."""
    inspect(engine).get_table_names()
    sql, params = [call for call in server.calls if "INFORMATION_SCHEMA" in call[0]][-1]
    linked_server, database, _ = SOURCE.search(sql).groups()
    return linked_server, database, params[0] if params else None


def key(engine, name="Item", schema="dbo"):
    return inspect(engine).get_pk_constraint(name, schema=schema)["constrained_columns"]


def grow(engine):
    """Open more DBAPI connections than the pool already holds."""
    connections = [engine.connect() for _ in range(3)]
    for connection in connections:
        connection.close()


# Precedence


@pytest.mark.parametrize(
    ("supplied", "expected"),
    [
        ({"linked_server": "LS2"}, ("LS2", "Remote", "dbo")),
        ({"database": "Other"}, ("LS", "Other", "dbo")),
        ({"schema": "sales"}, ("LS", "Remote", "sales")),
        ({"schema": None}, ("LS", "Remote", None)),
        ({"schema": ""}, ("LS", "Remote", None)),
        ({"linked_server": "LS2", "database": "Other", "schema": "x"}, ("LS2", "Other", "x")),
        ({}, ("LS", "Remote", "dbo")),
    ],
)
def test_connect_args_win_over_the_url_field_by_field(server, supplied, expected):
    engine = make_engine({**TARGET, "schema": "dbo"}, supplied)

    assert target(server, engine) == expected


@pytest.mark.parametrize("in_url", [("linked_server",), ("database",), ("database", "schema"), ()])
def test_a_target_can_be_split(server, in_url):
    settings = {**TARGET, "schema": "sales"}
    url = {name: settings.pop(name) for name in in_url}

    assert target(server, make_engine(url, settings)) == ("LS", "Remote", "sales")


def test_autoload_uses_the_connect_args_schema(server):
    engine = make_engine({**TARGET, "schema": "dbo"}, {"schema": "sales"})
    metadata = sa.MetaData()

    with pytest.warns(sa.exc.SAWarning, match="Linked autoload"):
        metadata.reflect(engine)
    with pytest.warns(sa.exc.SAWarning, match="Linked autoload"):
        table = sa.Table("Orders", sa.MetaData(), autoload_with=engine)

    assert list(metadata.tables) == ["Orders"]
    assert table.primary_key.columns.keys() == ["id"]


def test_engine_from_config(server):
    url = make_url(**TARGET, schema="dbo").render_as_string(hide_password=False)
    engine = sa.engine_from_config(
        {"sqlalchemy.url": url, "sqlalchemy.connect_args": {"schema": "sales"}}
    )

    assert target(server, engine) == ("LS", "Remote", "sales")


@pytest.mark.parametrize("name", sorted(SETTINGS))
def test_create_engine_rejects_settings_as_keywords(server, name):
    with pytest.raises(TypeError, match=f"'{name}'"):
        make_engine(TARGET, **{name: "x"})


# Incomplete or invalid settings


@pytest.mark.parametrize(
    ("url", "connect_args"),
    [
        ({"linked_server": "LS"}, {}),
        ({}, {"database": "Remote"}),
        ({"schema": "dbo"}, {}),
        ({}, {"pk_overrides": {"dbo.Item": ["a"]}}),
        (TARGET, {"linked_server": None}),
        (TARGET, {"database": ""}),
    ],
)
def test_an_incomplete_target_raises_before_connecting(server, url, connect_args):
    engine = make_engine(url, connect_args)

    for _ in range(2):  # A failure must not be remembered as a valid setup.
        with pytest.raises(ValueError, match="'linked_server' and 'database'") as caught:
            engine.connect()
        assert SECRET not in str(caught.value)
    assert not server.connects


@pytest.mark.parametrize("connect_args", [{}, {"linked_server": None, "database": None}])
def test_ordinary_sql_works_without_linked_settings(server, connect_args):
    engine = make_engine({}, connect_args)

    with engine.connect() as connection:
        assert connection.scalar(sa.text("SELECT 1")) == 1
        with pytest.raises(ValueError, match="'linked_server' and 'database'"):
            inspect(connection).get_table_names()


@pytest.mark.parametrize("name", sorted(SETTINGS))
@pytest.mark.parametrize("as_text", [True, False])
def test_a_repeated_url_parameter_raises(server, name, as_text):
    url = make_url(**{**TARGET, name: ("one=a", "two=b")})
    if as_text:
        url = url.render_as_string(hide_password=False)

    with pytest.raises(ValueError, match=f"'{name}'") as caught:
        sa.create_engine(url)

    message = str(caught.value)
    assert SECRET not in message and "linked_mssql" not in message and "one" not in message


@pytest.mark.parametrize("name", ["linked_server", "database", "schema"])
def test_connect_args_names_must_be_text(server, name):
    with pytest.raises(TypeError, match=f"'{name}'"):
        make_engine(TARGET, {name: ("one", "two")}).connect()
    assert not server.connects


@pytest.mark.parametrize(
    "overrides",
    ["dbo.Item=", "=id", "dbo.=id", {"dbo.Item": []}, {"dbo.Item": " , "}, {"": ["id"]}],
)
def test_an_override_without_a_table_or_columns_raises(server, overrides):
    with pytest.raises(ValueError, match="pk_overrides"):
        make_engine(TARGET, {"pk_overrides": overrides}).connect()


# Primary key overrides


def test_overrides_merge_by_table_and_connect_args_win(server):
    engine = make_engine(
        {**TARGET, "pk_overrides": "dbo.Item=a;sales.Orders=a"},
        {"pk_overrides": {"dbo.Item": ["b"]}},
    )

    assert key(engine) == ["b"]
    assert key(engine, "Orders", "sales") == ["a"]


@pytest.mark.parametrize(
    ("url", "connect_args", "expected"),
    [
        # Different case can mean different tables, so the exact name wins.
        ("dbo.Item=a", "dbo.ITEM=b", ["a"]),
        ("dbo.item=a", "dbo.Item=b", ["b"]),
        # Neither is exact, so connect_args win.
        ("dbo.item=a", "dbo.ITEM=b", ["b"]),
        ("dbo.item=a;dbo.ITEM=c", "dbo.item=b", ["b"]),
    ],
)
def test_overrides_that_differ_only_in_case(server, url, connect_args, expected):
    engine = make_engine({**TARGET, "pk_overrides": url}, {"pk_overrides": connect_args})

    assert key(engine) == expected


@pytest.mark.parametrize("before_connecting", [True, False])
@pytest.mark.parametrize(
    ("url", "connect_args"),
    [("dbo.Item=a", None), (None, "dbo.Item=a"), ("dbo.Item=a", {"dbo.Item": ["c"]})],
)
def test_a_runtime_override_survives_new_connections(
    server, before_connecting, url, connect_args
):
    engine = make_engine(
        {**TARGET, **({"pk_overrides": url} if url else {})},
        {"pk_overrides": connect_args} if connect_args else {},
    )
    if not before_connecting:
        assert key(engine) == (["c"] if url and connect_args else ["a"])
    engine.dialect._pk_overrides[("dbo", "Item")] = ["b"]

    assert key(engine) == ["b"]
    grow(engine)
    assert key(engine) == ["b"]
    engine.dispose()
    assert key(engine) == ["b"]
    assert len(server.connects) == 4


@pytest.mark.parametrize("change", ["edit", "remove", "disable", "none", "same value"])
def test_every_early_change_to_a_url_override_beats_connect_args(server, change):
    engine = make_engine(
        {**TARGET, "pk_overrides": "dbo.Item=a"}, {"pk_overrides": "dbo.Item=b"}
    )
    overrides = engine.dialect._pk_overrides
    if change == "edit":
        overrides[("dbo", "Item")].append("c")
    elif change == "remove":
        del overrides[("dbo", "Item")]
    else:
        overrides[("dbo", "Item")] = {"disable": [], "none": None}.get(change, ["a"])

    expected = {"edit": ["a", "c"], "same value": ["a"]}.get(change, ["id"])
    assert key(engine) == expected
    assert engine.dialect._pk_overrides is overrides


def test_an_early_runtime_override_stays_last(server):
    engine = make_engine(TARGET, {"pk_overrides": "dbo.item=a"})
    engine.dialect._pk_overrides[("dbo", "ITEM")] = ["b"]

    assert key(engine) == ["b"]


def test_a_removed_override_stays_removed(server):
    engine = make_engine(TARGET, {"pk_overrides": "dbo.Item=a"})
    assert key(engine) == ["a"]
    del engine.dialect._pk_overrides[("dbo", "Item")]

    engine.dispose()
    assert key(engine) == ["id"]


def test_reading_the_connect_args_again_keeps_a_runtime_override(server):
    engine = make_engine({**TARGET, "pk_overrides": "dbo.Item=a"})
    engine.dialect._pk_overrides[("dbo", "Item")] = ["b"]

    engine.dialect.create_connect_args(engine.url)
    assert key(engine) == ["b"]

    with pytest.raises(ValueError, match="'schema'"):
        engine.dialect.create_connect_args(engine.url.update_query_dict({"schema": "x"}))


# Connection life cycle


@pytest.mark.parametrize("name", sorted(SETTINGS))
def test_a_listener_can_change_settings_only_until_the_first_connection(server, name):
    engine = make_engine({**TARGET, "schema": "dbo"}, {"schema": "sales"})
    first = {**TARGET, "schema": "listener", "pk_overrides": "dbo.Item=a", "timeout": 5}
    supplied = dict(first)

    @event.listens_for(engine, "do_connect")
    def change(dialect, record, cargs, cparams):
        cparams.update(supplied)

    assert target(server, engine) == ("LS", "Remote", "listener")
    grow(engine)
    assert all(kwargs == {"timeout": 5} for _, kwargs in server.connects)

    supplied[name] = "dbo.Item=b"
    engine.dispose()
    with pytest.raises(ValueError, match=f"'{name}'"):
        engine.connect()
    supplied[name] = first[name]
    assert target(server, engine) == ("LS", "Remote", "listener")
    assert key(engine) == ["a"]


def test_a_failed_first_attempt_can_be_retried(server, monkeypatch):
    engine = make_engine(TARGET, {"schema": "sales", "pk_overrides": "dbo.Item=a"})

    def refuse(*args, **kwargs):
        raise pyodbc.OperationalError("08001", "unreachable")

    with monkeypatch.context() as patch:
        patch.setattr(pyodbc, "connect", refuse)
        with pytest.raises(sa.exc.OperationalError):
            engine.connect()
    engine.dialect._pk_overrides[("dbo", "Item")] = ["b"]

    assert target(server, engine) == ("LS", "Remote", "sales")
    assert key(engine) == ["b"]


def test_custom_creator_uses_the_url(server):
    engine = make_engine(
        {**TARGET, "schema": "sales", "pk_overrides": "dbo.Item=a"},
        creator=lambda: FakeDBAPIConnection(server.calls),
    )
    assert target(server, engine) == ("LS", "Remote", "sales")
    assert key(engine) == ["a"]

    engine = make_engine({"linked_server": "LS"}, creator=engine.pool._creator)
    with pytest.raises(ValueError, match="custom creator"):
        inspect(engine).get_table_names()


def test_option_engines_share_the_configuration(server):
    engine = make_engine(TARGET, {"schema": "sales", "pk_overrides": "dbo.Item=a"})
    other = engine.execution_options(isolation_level="AUTOCOMMIT")
    assert target(server, other) == ("LS", "Remote", "sales")
    engine.dialect._pk_overrides[("dbo", "Item")] = ["b"]
    other.dispose()

    assert key(other) == key(engine) == ["b"]


def test_threads_opening_the_first_connections_share_one_setup(server, monkeypatch):
    engine = make_engine(
        {**TARGET, "schema": "dbo", "pk_overrides": "dbo.Item=a"},
        {"schema": "sales", "pk_overrides": "dbo.Item=b"},
        pool_size=8,
    )
    barrier = threading.Barrier(8)
    results = []
    parsed = []

    def slow_parse(value):  # Leave time for the other threads to interfere.
        parsed.append(value)
        time.sleep(0.05)
        return parse(value)

    parse = base._parse_pk_overrides
    monkeypatch.setattr(base, "_parse_pk_overrides", slow_parse)

    def work():
        barrier.wait()
        with engine.connect() as connection:
            inspector = inspect(connection)
            results.append((inspector.get_table_names(), key(connection)))

    threads = [threading.Thread(target=work) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results == [(["Orders"], ["b"])] * 8
    assert parsed == ["dbo.Item=b"]


# Independent engines


def test_engines_sharing_inputs_stay_independent(server):
    url = make_url(**TARGET, pk_overrides="sales.Orders=a")
    connect_args = {"schema": "sales", "timeout": 5, "pk_overrides": {"dbo.Item": ["a"]}}
    before = copy.deepcopy(connect_args)
    first, second = (
        sa.create_engine(url, connect_args=connect_args, poolclass=QueuePool) for _ in range(2)
    )
    assert key(first) == key(second) == ["a"]

    first.dialect._pk_overrides[("dbo", "Item")].append("b")
    first.dialect._pk_overrides[("sales", "Orders")] = ["b"]
    first.dispose()

    assert key(first) == ["a", "b"]
    assert key(second) == ["a"]
    assert key(second, "Orders", "sales") == ["a"]
    assert connect_args == before
    assert url.query["pk_overrides"] == "sales.Orders=a"

    # Reusing the dict for another engine must not disturb connected engines.
    connect_args["pk_overrides"]["dbo.Item"] = ["c"]
    grow(second)
    assert key(second) == ["a"]
    assert key(sa.create_engine(url, connect_args=connect_args)) == ["c"]


# Identifiers


@pytest.mark.parametrize("name", ["LS :colon", ":a:b", "a::b", "a :b :c", "end:", r"SRV\:x", r"S\I :é"])
def test_identifiers_can_contain_colons(server, name):
    schema = "sales :x"
    engine = make_engine({"linked_server": name, "database": name, "schema": schema})

    assert target(server, engine) == (name, name, schema)
    inspector = inspect(engine)
    assert inspector.has_table("Item", schema="dbo")
    assert inspector.get_columns("Item") == []
    assert [column["name"] for column in inspector.get_columns("Item", schema="dbo")][0] == "id"
    assert key(engine) == ["id"]
    linked = [(sql, params) for sql, params in server.calls if "INFORMATION_SCHEMA" in sql]
    for sql, params in linked:
        assert {match[:2] for match in SOURCE.findall(sql)} == {(name, name)}
        assert schema not in sql and params


@pytest.mark.parametrize("name", ["a]b", "a[b", "a;b", "a'b", "a\nb", "a\rb", "a\tb"])
@pytest.mark.parametrize("field", ["linked_server", "database"])
@pytest.mark.parametrize("in_url", [True, False])
def test_rejected_characters_stay_rejected(server, name, field, in_url):
    settings = {**TARGET, field: name + " :x"}
    engine = make_engine(settings if in_url else {}, {} if in_url else settings)

    with pytest.raises(ValueError, match="Invalid identifier"):
        inspect(engine).get_table_names()
    assert not any("INFORMATION_SCHEMA" in sql for sql, _ in server.calls)
