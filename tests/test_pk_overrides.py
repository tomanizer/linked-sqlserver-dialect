"""Never let a primary key override yield a partial, wrong or shared key."""
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import Engine
from sqlalchemy.engine.reflection import ObjectKind
from sqlalchemy.pool import StaticPool

from linked_sqlserver_dialect import LinkedMSDialect_pyodbc
from tests.conftest import FakeResult

pytestmark = pytest.mark.filterwarnings("ignore:Linked autoload reflects only")

EMPTY_PK = {"constrained_columns": [], "name": None}
# (schema, table): (visible columns, catalog key)
TABLES = {
    ("sales", "orders"): (["region", "order_id", "note"], ["region", "order_id"]),
    ("sales", "no_key"): (["id", "label"], []),
    ("sales", "twins"): (["Id", "ID", "code"], []),
    ("sales", "hidden_key"): (["tenant_id"], ["tenant_id", "secret_id"]),
    ("sales", "no_columns"): ([], ["id"]),
    ("dbo", "Item"): (["id", "code"], ["id"]),
    ("dbo", "item"): (["id", "code"], ["id"]),
}


@pytest.fixture
def linked(monkeypatch, request):
    """Connect to a fake linked catalog, case-sensitive unless told otherwise."""

    def setup(overrides=None, *, tables=TABLES, schema=None, constraint="PK", fold=str):
        dialect = LinkedMSDialect_pyodbc(
            linked_server="LS", database="Remote", schema=schema, pk_overrides=overrides
        )
        engine = Engine(StaticPool(creator=Mock), dialect, sa.URL.create("linked_mssql"))
        connection = engine.connect()
        request.addfinalizer(connection.close)
        calls = connection.info["calls"] = []

        def execute(statement, params=None):
            sql = str(statement)
            params = params or {}
            calls.append(sql)
            assert "[LS].[Remote].[INFORMATION_SCHEMA]." in sql
            wanted = params.get("table_name", params.get("object_name"))
            wanted = params.get("names", wanted and [wanted])
            found = [
                (owner, name, *value)
                for (owner, name), value in tables.items()
                if owner == params.get("schema", owner)
                and (wanted is None or fold(name) in map(fold, wanted))
            ]
            if ".[COLUMNS]" in sql:
                return FakeResult(mappings=[dict(
                    TABLE_SCHEMA=owner, TABLE_NAME=name, COLUMN_NAME=column,
                    DATA_TYPE="int", CHARACTER_MAXIMUM_LENGTH=None,
                    NUMERIC_PRECISION=10, NUMERIC_SCALE=0, DATETIME_PRECISION=None,
                    IS_NULLABLE="NO", COLUMN_DEFAULT=None,
                ) for owner, name, columns, _ in found for column in columns])
            if ".[TABLE_CONSTRAINTS]" in sql:
                return FakeResult(rows=[
                    (column, constraint) if "table_name" in params
                    else (owner, name, column, constraint)
                    for owner, name, _, key in found for column in key
                ])
            if sql.startswith("SELECT TABLE_NAME "):
                return FakeResult(rows=[(name,) for _, name, *_ in found])
            if sql.startswith("SELECT TOP (2) TABLE_SCHEMA "):
                return FakeResult(rows=[(owner,) for owner, *_ in found])
            if "COUNT(*) OVER (PARTITION BY TABLE_SCHEMA, TABLE_NAME)" in sql:
                groups = [(owner, fold(name)) for owner, name, *_ in found]
                return FakeResult(rows=[
                    (owner, name, "BASE TABLE", groups.count((owner, fold(name))))
                    for owner, name, *_ in found
                ])
            assert sql.startswith("SELECT TABLE_SCHEMA, TABLE_NAME ")
            return FakeResult(rows=[(owner, name) for owner, name, *_ in found])

        monkeypatch.setattr(connection, "execute", execute)
        return connection

    return setup


def load_table(connection, name, schema, **kw):
    return sa.Table(name, sa.MetaData(), schema=schema, autoload_with=connection, **kw)


def load_metadata(connection, name, schema):
    metadata = sa.MetaData()
    metadata.reflect(connection, schema=schema, only=[name])
    return metadata.tables[f"{schema}.{name}"]


LOADERS = pytest.mark.parametrize("load", [load_table, load_metadata], ids=["table", "metadata"])


def key_of(table):
    return table.primary_key.columns.keys()


# Column names


@LOADERS
@pytest.mark.parametrize("columns,expected", [
    (["region", "ORDER_ID"], ["region", "order_id"]),
    (["Order_Id", "REGION"], ["order_id", "region"]),
    (["note"], ["note"]),
])
def test_override_uses_catalog_spelling(linked, load, columns, expected):
    connection = linked({"sales.orders": columns})
    assert key_of(load(connection, "orders", "sales")) == expected


@LOADERS
def test_exact_column_beats_case_insensitive_match(linked, load):
    assert key_of(load(linked({"sales.twins": ["ID"]}), "twins", "sales")) == ["ID"]


@LOADERS
@pytest.mark.parametrize("name,columns,bad", [
    ("orders", ["region", "ordr_id"], "ordr_id"),
    ("no_key", ["missing"], "missing"),
    ("twins", ["code", "id"], "id"),  # Matches both Id and ID.
    ("orders", ["region", "REGION"], "REGION"),  # Two declared, one visible.
    ("orders", ["REGION", "region"], "region"),
])
def test_unknown_override_column_raises(linked, load, name, columns, bad):
    connection = linked({f"sales.{name}": columns})
    with pytest.raises(sa.exc.InvalidRequestError) as caught:
        load(connection, name, "sales")
    assert f"'sales.{name}'" in str(caught.value)
    assert f"'{bad}'" in str(caught.value)


def test_unknown_column_without_schema_names_table(linked):
    with pytest.raises(sa.exc.InvalidRequestError, match="'orders'.*'nope'"):
        load_table(linked({"orders": ["nope"]}), "orders", None)


@LOADERS
@pytest.mark.parametrize("constraint", ["PK", None])
def test_catalog_key_with_unreflected_column_is_empty(linked, load, constraint):
    # Without a constraint name, a catalog key looks just like an override.
    table = load(linked(constraint=constraint), "hidden_key", "sales")
    assert key_of(table) == []
    assert table.primary_key.name is None


@LOADERS
def test_unnamed_catalog_key_is_kept(linked, load):
    assert key_of(load(linked(constraint=None), "orders", "sales")) == ["region", "order_id"]


@pytest.mark.parametrize("overrides", [None, {"sales.orders": ["REGION", "order_id"]}])
@pytest.mark.parametrize("options,columns,key", [
    ({"include_columns": ["region", "note"]}, ["region", "note"], ["region"]),
    ({"include_columns": ["note"]}, ["note"], []),
])
def test_include_columns_still_narrows_the_key(linked, overrides, options, columns, key):
    table = load_table(linked(overrides), "orders", "sales", **options)
    assert table.c.keys() == columns
    assert key_of(table) == key


@pytest.mark.parametrize("overrides", [None, {"sales.orders": ["REGION", "order_id"]}])
def test_exclude_columns_still_narrows_the_key(linked, overrides):
    connection = linked(overrides)
    table = sa.Table("orders", sa.MetaData(), schema="sales")
    sa.inspect(connection).reflect_table(table, None, exclude_columns=["region"])
    assert table.c.keys() == ["order_id", "note"]
    assert key_of(table) == ["order_id"]


# Reflecting several tables


def test_bad_override_stops_metadata_reflect_before_adding_tables(linked):
    metadata = sa.MetaData()
    with pytest.raises(sa.exc.InvalidRequestError, match="'sales.no_key'.*'nope'"):
        metadata.reflect(
            linked({"sales.no_key": ["nope"]}), schema="sales", only=["orders", "no_key"]
        )
    assert not metadata.tables


@pytest.mark.parametrize("size", [1, 101])
def test_bad_override_on_unselected_table_is_ignored(linked, size):
    names = [f"t{i}" for i in range(size)]
    tables = {("sales", name): (["id"], ["id"]) for name in [*names, "other"]}
    connection = linked({"sales.other": ["nope"], "elsewhere.gone": ["nope"]}, tables=tables)
    metadata = sa.MetaData()
    metadata.reflect(connection, schema="sales", only=names)
    assert {key_of(table)[0] for table in metadata.tables.values()} == {"id"}
    assert len(metadata.tables) == size


@LOADERS
def test_override_without_visible_columns_keeps_missing_table_error(linked, load):
    with pytest.raises(sa.exc.NoSuchTableError):
        load(linked({"sales.no_columns": ["nope"]}), "no_columns", "sales")


# Ownership of returned values


@pytest.mark.parametrize("filter_names", [None, ["orders"], ["orders", "no_key"]])
def test_editing_a_result_does_not_change_configuration(linked, filter_names):
    connection = linked({"sales.orders": ["region", "order_id"]})
    inspector = sa.inspect(connection)

    def single():
        return inspector.get_pk_constraint("orders", schema="sales")

    def bulk():
        result = inspector.get_multi_pk_constraint(schema="sales", filter_names=filter_names)
        return result["sales", "orders"]

    expected = {"constrained_columns": ["region", "order_id"], "name": None}
    for read in (single, bulk, single, bulk):
        value = read()
        assert value == expected
        value["constrained_columns"].pop()
        value["name"] = "edited"
    assert key_of(load_table(connection, "orders", "sales")) == ["region", "order_id"]


# Table names


@LOADERS
def test_exact_table_spelling_wins(linked, load):
    for overrides in (
        {"dbo.item": ["code"], "dbo.Item": ["id", "code"]},
        {"dbo.Item": ["id", "code"], "dbo.item": ["code"]},
        {"item": ["code"], "Item": ["id", "code"]},
        "dbo.item=code;dbo.Item=id,code",
    ):
        connection = linked(overrides)
        assert key_of(load(connection, "item", "dbo")) == ["code"]
        assert key_of(load(connection, "Item", "dbo")) == ["id", "code"]


@pytest.mark.parametrize("override", ["dbo.item", "item"])
@pytest.mark.parametrize("filter_names", [None, []])
def test_bulk_keeps_override_off_case_variant(linked, override, filter_names):
    inspector = sa.inspect(linked({override: ["code"]}))
    result = inspector.get_multi_pk_constraint(schema="dbo", filter_names=filter_names)
    assert result["dbo", "item"]["constrained_columns"] == ["code"]
    assert result["dbo", "Item"] == {"constrained_columns": ["id"], "name": "PK"}


def test_metadata_keeps_override_off_case_variant(linked):
    metadata = sa.MetaData()
    metadata.reflect(linked({"dbo.item": ["code"]}), schema="dbo")
    assert key_of(metadata.tables["dbo.item"]) == ["code"]
    assert key_of(metadata.tables["dbo.Item"]) == ["id"]


def test_single_lookup_cannot_see_case_variant(linked):
    # Documented limit: detecting dbo.item here would need another statement.
    connection = linked({"dbo.item": ["code"]})
    key = sa.inspect(connection).get_pk_constraint("Item", schema="dbo")
    assert key["constrained_columns"] == ["code"]
    assert not connection.info["calls"]


def test_case_insensitive_database_keeps_matching_overrides(linked):
    tables = {("dbo", "Item"): (["Id"], []), ("archive", "item"): (["id"], [])}
    connection = linked({"item": ["ID"]}, tables=tables, fold=str.lower)
    inspector = sa.inspect(connection)
    # The same name in another schema says nothing about case sensitivity.
    assert inspector.get_multi_pk_constraint() == {
        (None, "Item"): {"constrained_columns": ["ID"], "name": None},
        (None, "item"): {"constrained_columns": ["ID"], "name": None},
    }
    # Both spellings name one table when the caller chose them.
    result = inspector.get_multi_pk_constraint(schema="dbo", filter_names=["item", "ITEM"])
    assert [key["constrained_columns"] for key in result.values()] == [["ID"], ["ID"]]
    assert key_of(load_table(connection, "ITEM", "dbo")) == ["Id"]


def test_schema_override_beats_exact_table_only_override(linked):
    inspector = sa.inspect(linked({"Item": ["id"], "DBO.ITEM": ["code"]}))
    assert inspector.get_pk_constraint("Item", schema="dbo")["constrained_columns"] == ["code"]


def test_last_entry_wins_without_an_exact_spelling(linked):
    inspector = sa.inspect(linked({"dbo.item": ["id"], "dbo.Item": ["code"]}))
    assert inspector.get_pk_constraint("ITEM", schema="dbo")["constrained_columns"] == ["code"]


@pytest.mark.parametrize("key", [("sales", "no_key"), ("Sales", "No_Key"), (None, "NO_KEY")])
@pytest.mark.parametrize("columns", [["id"], ("ID",)])
def test_runtime_override(linked, key, columns):
    connection = linked()
    connection.dialect._pk_overrides[key] = columns
    assert key_of(load_table(connection, "no_key", "sales")) == ["id"]


# Direct Inspector calls


def test_direct_calls_return_unknown_override_unchecked(linked):
    connection = linked({"sales.orders": ["region", "nope"]})
    inspector = sa.inspect(connection)
    expected = {"constrained_columns": ["region", "nope"], "name": None}
    assert inspector.get_pk_constraint("orders", schema="sales") == expected
    assert not connection.info["calls"]
    result = inspector.get_multi_pk_constraint(schema="sales", filter_names=["orders"])
    assert result == {("sales", "orders"): expected}
    assert len(connection.info["calls"]) == 1
    result = inspector.get_multi_pk_constraint(schema="sales", kind=ObjectKind.ANY)
    assert result["sales", "orders"] == expected
    assert result["sales", "hidden_key"]["constrained_columns"] == ["tenant_id", "secret_id"]
    assert len(connection.info["calls"]) == 3


@pytest.mark.parametrize("overrides,expected", [(None, 4), ({"sales.orders": ["REGION"]}, 3)])
def test_autoload_statement_count(linked, overrides, expected):
    connection = linked(overrides)
    load_table(connection, "orders", "sales")
    assert len(connection.info["calls"]) == expected
