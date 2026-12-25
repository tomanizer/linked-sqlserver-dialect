# Public linked reflection trace

The recording connection in `test_public_reflection.py` stops at the first host metadata query. Building the
Engine directly excludes host connection initialization. The linked
`dbo.widget` has a composite key to check ordering, and `archive.widget`
exposes a different marker.

## Before and after [#7](https://github.com/tomanizer/linked-sqlserver-dialect/issues/7)

Python 3.12.9, explicit schema `dbo`, one filtered table name. These results
come from generated SQL and simulated metadata. Both dependency lines now
follow the same linked paths for the supported calls.

| Public call | 2.0.59 before | 2.1.10 before | Both after |
| --- | --- | --- | --- |
| Inspector.get_columns | remote_id | remote_id | tenant_id, remote_id |
| Inspector.get_pk_constraint | remote_id | remote_id | tenant_id, remote_id |
| Inspector.get_pk_constraint with override | virtual_id, no SQL | virtual_id, no SQL | virtual_id, no SQL |
| Inspector.get_multi_columns | remote_id | host sys.objects | tenant_id, remote_id |
| Inspector.get_multi_pk_constraint | remote_id | host sys.objects | tenant_id, remote_id |
| Inspector.get_multi_pk_constraint with override | remote listing then virtual_id | host sys.objects | remote existence check then virtual_id |
| Inspector.has_table | host INFORMATION_SCHEMA.TABLES | host sys.objects | remote TABLES |
| Table autoload | remote columns and key, then host foreign keys | host sys.objects | remote columns and key, then host foreign keys |

## Column and primary key lookups

- Bulk result keys keep the schema passed to Inspector, including `None`.
  The lookup uses the explicit schema, then the configured default. Without
  either, duplicate names among matching objects raise `InvalidRequestError`.
- A filter of one name gets a bound linked `TABLES` lookup, so SQL Server
  matches the name using its collation and Inspector keeps the caller's
  spelling. A match uses a targeted metadata read unless its key is overridden.
- Two or more distinct names are discovered together, at most 100 per
  statement. Names found with exactly the requested spelling, in one schema,
  and with no other spelling that the server treats as equal share one metadata
  read per chunk. Every other name gets the lookups above, including missing
  names. If the matches span schemas, or SQL Server denies a batched statement,
  every name does. See [ADR 0010](../.governance/decisions/0010-filtered-batches.md).
- An omitted or empty filter lists matching objects once. The next statement
  reads columns or keys for the effective schema, or across visible schemas
  when unqualified. Rows must match both the discovered schema and object.
  With one match the read targets that object. With no matches or all keys
  overridden, the metadata read is unnecessary. A recognized key permission
  denial during a batch read triggers individual lookups to isolate denials.
- Missing objects are omitted even with a key override or `ANY` kind and scope.
  Column results omit objects with no visible columns. A visible object without
  a primary key gets an empty key unless overridden.
- Bulk column and key calls default to tables and can
  include views. Temporary objects and materialized views are unsupported.
  Requesting only those objects returns an empty mapping.

## MetaData selections

`MetaData.reflect(only=...)` first lists available names. When the result of
that selection is empty, reflection stops after the inventory. A direct
Inspector bulk call with an empty filter continues to request all matching
objects.

SQLAlchemy 2.0 and 2.1 can discard a filter for more than 100 selected names
covering over half the inventory. The linked Inspector retains the selected
names from the private `_get_reflection_info` hook. In a batched lookup the
dialect excludes unselected names before checking for ambiguity. A duplicate
selected name across schemas still requires an explicit schema. The recording
fixture loads 101 selected tables in five statements, including inventory,
column and primary key discovery and both metadata reads. A selection that
SQLAlchemy does forward also takes five, up to 100 exact names in one schema. Recheck filter
forwarding and statement counts when upgrading SQLAlchemy.

## Existence and DDL after [#15](https://github.com/tomanizer/linked-sqlserver-dialect/issues/15)

Use `Inspector.has_table` or, on 2.1, `Inspector.has_multi_table` to check
linked tables and views. Both use the same schema and ambiguity rules as
column lookup. The latter runs one bound linked `TABLES` query per distinct
name and returns `{(requested_schema, requested_name): bool}`. Missing names
map to `False`. An empty request returns `{}` without querying the catalog.

The recording connection in `test_existence.py` simulates a host with only
`dbo.host_only` and a linked catalog containing `archive.linked_only`. Its
linked default schema is `archive`. It captures planned DDL without executing it.

| Call | SQLAlchemy 2.0.59 | SQLAlchemy 2.1.10 |
| --- | --- | --- |
| Inspector.has_table | Linked TABLES | Linked TABLES |
| Inspector.has_multi_table | Unavailable | Previously host sys.objects, now linked TABLES |
| MetaData.create_all and drop_all with checkfirst | Previously linked TABLES, now host INFORMATION_SCHEMA.TABLES | Host sys.objects and sys.schemas |

On 2.0 the old check planned to create `host_only` and drop `linked_only`.
Both clients now plan to create `linked_only` on the host and drop `host_only`.
The linked Inspector handles reflection while the inherited MSSQL dialect
handles DDL checks against the host. Recheck this separation on upgrades.

## Partial autoload after [#13](https://github.com/tomanizer/linked-sqlserver-dialect/issues/13)

Before this fix, on Python 3.14.6 with SQLAlchemy 2.0.59 and 2.1.10, both
`Table(..., autoload_with=connection)` and `MetaData.reflect(connection)`
first reached the inherited foreign key lookup after loading linked columns
and keys. The first host read was `INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS`
on 2.0 and `sys.objects` on 2.1. The inherited methods could then read the
following host metadata.

| Path | SQLAlchemy 2.0.59 | SQLAlchemy 2.1.10 |
| --- | --- | --- |
| Object matching | `INFORMATION_SCHEMA.TABLES` for empty results | `sys.objects` and `sys.schemas` before bulk lookups |
| Foreign keys | `INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS`, `KEY_COLUMN_USAGE` and `sys.*` index metadata | Same sources |
| Indexes | `sys.indexes`, `sys.index_columns`, `sys.columns`, `sys.tables`, `sys.schemas` | Similar, using `sys.objects` in place of `sys.tables` |
| Table comments | `fn_listextendedproperty` | `sys.extended_properties` joined to objects and schemas |
| Unique constraints, check constraints and table options | Unsupported | Unsupported |

The linked Inspector marks SQLAlchemy's internal `_get_reflection_info` batch
so unsupported features contribute no entries. It emits an `SAWarning` for
partial results. Direct requests for those features raise `NotImplementedError`
without querying the host. Recheck this private hook on dependency upgrades.

Both public paths now query only four-part linked `INFORMATION_SCHEMA` sources.
For one table, Table uses `TABLES` and `COLUMNS`, then `TABLES` and a join of
`TABLE_CONSTRAINTS` with `KEY_COLUMN_USAGE` for the primary key. MetaData
also lists names from `TABLES` first, plus `VIEWS` when requested. Connection
initialization and ordinary statements still run on the host.

In the live HostDb and RemoteDb collision fixture, both calls returned
`remote_marker` and the ordered key `(tenant_id, id)` for `dbo.reflection_probe`.
The counts below exclude host connection setup. MetaData used
`only=["reflection_probe"]`. Each cell shows total statements and how many
read host metadata.

| SQLAlchemy | Table before | MetaData before | Table after | MetaData after |
| --- | --- | --- | --- | --- |
| 2.0.59 | 10 (6 host) | 17 (6 host) | 4 (0 host) | 5 (0 host) |
| 2.1.10 | 12 (8 host) | 16 (8 host) | 4 (0 host) | 5 (0 host) |

## Reproduce

Run from the repository root on Python 3.11 or 3.12.

```sh
for line in 2.0 2.1; do
    envdir=$(mktemp -d)
    python3 -m venv "$envdir"
    "$envdir/bin/python" -m pip install -e '.[dev]' "SQLAlchemy==$line.*"
    "$envdir/bin/python" -m pytest -qs tests/test_public_reflection.py tests/test_existence.py
done
```

For live collision coverage, follow the [sandbox instructions](../README.md#verify-reflection-against-the-sandbox).
The integration tests first verify the host marker using ordinary SQL, then
record every cursor statement during each public reflection operation.
