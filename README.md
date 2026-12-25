# linked-sqlserver-dialect

SQLAlchemy dialect for **SQL Server linked servers** where reflection must use
`INFORMATION_SCHEMA` (no `sp_tables` / `sp_columns` access).

**Upgrading from 0.3.0?** Check any engine that uses `pk_overrides`, or that names
the linked server in the URL and has linked settings in `connect_args`. 0.3.0 ignored
some of these. They can now raise, or change the key, schema or linked database in
use. See the [migration notes](https://github.com/tomanizer/linked-sqlserver-dialect/blob/main/CHANGELOG.md).

## Requirements

- Python >= 3.11
- SQLAlchemy >= 2.0
- `pyodbc`
- **Microsoft ODBC Driver 17+ for SQL Server**

## Install

```bash
pip install linked-sqlserver-dialect
```

For local development from a git checkout:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
python -m pytest -q
```

## Usage

Provide linked server metadata via URL query parameters:

```python
from sqlalchemy import create_engine, inspect

engine = create_engine(
    "linked_mssql+pyodbc://user:pass@host/db"
    "?driver=ODBC+Driver+17+for+SQL+Server"
    "&linked_server=MyLinkedServer"
    "&database=RemoteDb"
    "&schema=dbo"
)

insp = inspect(engine)
print(insp.get_table_names())        # uses INFORMATION_SCHEMA.TABLES
print(insp.get_columns("MyTable"))   # uses INFORMATION_SCHEMA.COLUMNS
```

Note: if you're running from a source checkout *without* installing the package,
add `import linked_sqlserver_dialect` once before `create_engine(...)` so the
dialect gets registered.

Or via `connect_args`:

```python
from sqlalchemy import create_engine

engine = create_engine(
    "linked_mssql+pyodbc://user:pass@host/db?driver=ODBC+Driver+17+for+SQL+Server",
    connect_args={"linked_server": "MyLinkedServer", "database": "RemoteDb", "schema": "dbo"},
)
```

### How settings combine

You can set `linked_server`, `database`, `schema` and `pk_overrides` in the URL,
in `connect_args` or partly in each. None of them reach pyodbc.

- `connect_args` wins for each setting it contains. An empty or `None` `schema`
  there means no default schema. An empty `linked_server` or `database` counts
  as missing.
- `pk_overrides` entries from both places are merged. For the same spelling of a
  table name, `connect_args` wins. Entries that differ in case both stay, and
  [the matching rules](#primary-keys-missing-pks) choose between them.
- The URL is read when you create the engine. SQLAlchemy passes on
  `connect_args` only when it connects, so the first connection attempt with
  valid settings fixes them for the life of the engine. Later connections and
  `dispose()` do not read them again.
- If you supply any of these settings without both `linked_server` and
  `database`, the first connection raises `ValueError` before contacting the
  server. With none of them, ordinary SQL works and linked reflection raises.
- Repeating one of these parameters in the URL raises `ValueError` from
  `create_engine()`.
- A `do_connect` event listener can change them for the first connection only.
  A different value later raises `ValueError`. To open the connection yourself
  in a listener, call `dialect.connect(*cargs, **cparams)`, not `pyodbc.connect()`.

**With `creator` or `pool`, put linked settings in the URL.** SQLAlchemy then
ignores `connect_args` without telling the dialect, so no error is possible for
a setting there. An incomplete target raises on the first linked reflection.

Linked server and database names can contain colons and spaces, but not
brackets, semicolons, single quotes, tabs or line breaks.

## Supported reflection and limitations

These Inspector methods query the linked database on SQLAlchemy 2.0 and 2.1.

| Metadata | Methods |
| --- | --- |
| Tables and views | `get_table_names()`, `get_view_names()`, `has_table()` (includes views) |
| Columns | `get_columns()`, `get_multi_columns()` |
| Primary keys | `get_pk_constraint()`, `get_multi_pk_constraint()` (best effort, with overrides) |
| View text | `get_view_definition()` (best effort, at most 4,000 characters) |

On SQLAlchemy 2.1, `Inspector.has_multi_table(table_names, schema=None)`
checks linked tables and views. It returns a boolean for each distinct
`(schema, name)` pair, including `False` for missing objects. An empty list
returns `{}`. Bulk column and key lookups default to tables. All bulk
result keys keep the requested schema, including `None` when omitted.
See the [reflection matrix](https://github.com/tomanizer/linked-sqlserver-dialect/blob/main/docs/reflection-matrix.md) for filtering, round
trips and the tested versions. The [sandbox benchmark](https://github.com/tomanizer/linked-sqlserver-dialect/blob/main/docs/benchmarks.md)
measured two statements for all columns or all primary keys of 100 tables
per call, and also two for a filter of up to 100 names. To get this, use the exact
catalog spelling and names from one schema. Other names are looked up one by one.
Specify a schema to limit the metadata read. Without one, a full lookup can span
all visible schemas.

**Ordinary SQL and DDL execute on the host.** The table existence checks for
`create_all(checkfirst=True)` and `drop_all(checkfirst=True)` use the host
catalog through the standard MSSQL dialect. Use `inspect(engine)` for linked
existence checks. Never use linked reflection to decide which host tables to
drop. A host table with the same name can be dropped even if its columns differ.

### Partial autoload

`Table(..., autoload_with=engine)` and `MetaData.reflect(bind=engine)` load
linked columns and best-effort primary keys, including overrides. SQLAlchemy
emits an `SAWarning` explaining which metadata is omitted. Empty foreign key,
index and constraint collections do **not** establish that the remote object
has none. Do not use this partial metadata to reconstruct a database schema.

Direct Inspector requests for foreign keys, indexes, unique or check constraints,
table comments or table options raise `NotImplementedError`, including their
bulk forms. Schema, sequence, temporary object and materialized view listings
and `has_schema()`, `has_index()` and `has_sequence()` are also unsupported.
Ordinary queries against a reflected table still execute on the host.

### Metadata that is hidden, missing or cut off

| Metadata | What you get |
| --- | --- |
| Column defaults | `None` for **every** column if the linked login has SELECT but not VIEW DEFINITION. It looks the same as a column without a default. A default longer than 4,000 characters is cut off there **without a warning** |
| Unknown types, such as `geography` and `hierarchyid` | `NullType`, with an `SAWarning` naming the type, column and object |
| View text | At most the first 4,000 characters. An `SAWarning` says that text of that length may be cut off. A definition of exactly 4,000 characters warns too |
| Identity columns | Not marked. See [the insert workaround](#insert-explicit-ids-on-the-host) |
| Computed columns | Look like ordinary columns |
| Collation | Not read, so character types have no `collation` |

SQL Server counts most emoji and some rare characters as two, so Python's
`len()` can be below 4,000 for text that was cut off. If the cut falls in the
middle of such a character, pyodbc raises `UnicodeDecodeError` instead.

The type warning also appears for a column that you define yourself in `Table()`.
If you turn warnings into errors, both warnings stop the call. To allow
unknown types, ignore that warning:

```python
import warnings

from sqlalchemy.exc import SAWarning

warnings.filterwarnings("ignore", "Did not recognize type", SAWarning)
```

### Insert explicit ids on the host

SQLAlchemy assumes that a single integer key is an identity column. If you
insert a row with an explicit id, it first sends `SET IDENTITY_INSERT ... ON`.
On a host table without an identity column, SQL Server rejects that with error
8106. Set `autoincrement=False` on the key to prevent it:

```python
from sqlalchemy import Column, Integer, MetaData, Table

accounts = Table(
    "accounts",
    MetaData(),
    Column("id", Integer, primary_key=True, autoincrement=False),
    schema="sales",
    autoload_with=engine,
)
```

For `MetaData.reflect()`, use an event. List only tables whose host key is not an
identity:

```python
from sqlalchemy import MetaData, event

metadata = MetaData()


@event.listens_for(metadata, "column_reflect")
def no_identity(inspector, table, column_info):
    if (table.name, column_info["name"]) == ("accounts", "id"):
        column_info["autoincrement"] = False


metadata.reflect(engine, schema="sales", only=["accounts"])
```

### Constructs targeted at `mssql`

This dialect is named `linked_mssql`, so SQLAlchemy ignores constructs that name
`mssql` as their dialect: `with_hint()`, `with_statement_hint()`, `with_variant()`,
`execute_if()` and `@compiles`. Name `linked_mssql` too, for example
`String().with_variant(Unicode(), "mssql", "linked_mssql")`. Index options such as
`mssql_clustered=True` still work.

### Select linked rows

A statement against a reflected table reads the **host**, as described above. To
read the linked rows, copy the table with a three-part schema and use an alias:

```python
from sqlalchemy import MetaData, Table, select

orders = Table("orders", MetaData(), schema="sales", autoload_with=engine)
remote = orders.to_metadata(
    MetaData(), schema="[MyLinkedServer].[RemoteDb].sales"
).alias("r")

with engine.connect() as conn:
    rows = conn.execute(select(remote.c.order_id)).all()
```

Without the alias, SQL Server rejects the column names with error 4104. The host
still runs this statement and fetches the rows through the linked server.
SQLAlchemy inserts the bracketed text as written, so never build it from user input.

## Choosing a schema

For `get_columns()`, `get_pk_constraint()` and `get_view_definition()`, the
call's `schema` argument takes precedence over the configured default. Without
either, the dialect performs one additional linked lookup for visible matches.
Column and key lookups consider tables and views. Definition lookups consider
views only.

A unique match selects its schema. Multiple matches raise
`sqlalchemy.exc.InvalidRequestError`. To disambiguate, pass a schema explicitly,
for example `insp.get_columns("orders", schema="sales")`. With no match, expect
an empty column list, an empty key (unless overridden) or a `None` definition.
Without a schema, `has_table()` and bulk lookups also reject ambiguous names.
Name listings still span visible schemas when no schema is set.

## Missing metadata and query failures

- `get_view_definition()` returns `None` for a missing row or a SQL `NULL` definition.
- Without an override, `get_pk_constraint()` returns
  `{"constrained_columns": [], "name": None}` for no rows or a `NULL` column
  name anywhere in a key. A `NULL` constraint name alone leaves the columns intact.
- These same empty results apply when SQL Server denies access during schema
  discovery or the final metadata read. For `get_multi_pk_constraint()`, denied
  object discovery yields `{}`. A denied batch key read falls back to individual
  lookups so a denial affects only that object's key.

The dialect recognizes a permission denial only when pyodbc reports the Microsoft
ODBC Driver's SQL Server diagnostic with SQLSTATE `42000` and native error `229`
on a valid connection. Other diagnostic formats, syntax errors, connection
failures and malformed row shapes propagate to the caller. This fallback applies
only to view definitions and primary keys. It does not apply to column reflection,
name listings or existence checks.

## Primary keys (missing PKs)

Many linked-server scenarios expose tables/views without primary key metadata.
SQLAlchemy can still reflect them, but ORM mapping typically needs a primary key.

Schema resolution happens before key overrides. A schema-qualified override
takes precedence over a table-only override, which takes precedence over
reflected keys. A table-only override still applies when the lookup finds no
visible object. If SQL Server denies the discovery query as described above, the dialect
cannot rule out ambiguity and returns an empty key even with a table-only
override. Pass a schema or set a default to bypass this lookup. An override
alone cannot disambiguate a name.

`Table` and `MetaData` autoload check every key against the reflected columns,
so a key is never shortened without notice:

- An override column matches its exact spelling, or else the only column that
  differs just in case. The key then uses the catalog spelling.
- Any other override column raises `sqlalchemy.exc.InvalidRequestError` naming
  the table and column. Two spellings of one column also raise. One bad
  override stops the whole `MetaData.reflect()` call before it adds any table.
  Overrides for tables that are not being loaded are not checked.
- A linked catalog key that names a column you cannot see yields an empty key.
- As in SQLAlchemy, columns that you leave out yourself are also left out of the
  key. This applies to `include_columns`, `exclude_columns` and extending an
  existing table with `autoload_replace=False`.

Direct `get_pk_constraint()` and `get_multi_pk_constraint()` calls do **not**
check override columns, because that would need another query. They return the
configured names, even unknown ones. You can edit any returned key without
changing the configuration.

Table and schema names in overrides also match regardless of case. If several
overrides at the same level (schema-qualified or table-only) match, the exact
table spelling wins, then the exact schema spelling, then the entry added last.
On a case-sensitive linked database, an override for `dbo.item` alone can also
apply to `dbo.Item`. Unfiltered `get_multi_pk_constraint()` calls and
`MetaData.reflect()` prevent this when they read both tables. `Table` autoload,
other lookups and a `MetaData.reflect()` call that selects only one of the
tables do not. Give each such table its own schema-qualified override with the
exact spelling.

You can provide **primary key overrides** in a few ways:

- **URL query param (string format)**:
  - `pk_overrides=dbo.example_table=id;dbo.other=col1,col2`

- **`connect_args` (dict or string)**:
  - `connect_args={"pk_overrides": {"dbo.example_table": ["id"]}}`
  - `connect_args={"pk_overrides": "dbo.example_table=id;dbo.other=col1,col2"}`

- **Advanced (runtime mutation)**: if you already created an engine and want to inject
  overrides programmatically:

  - `engine.dialect._pk_overrides[("dbo", "example_table")] = ["id"]`

  Names in this form can use any case. To replace a configured override, use its
  spelling. Otherwise both entries remain and the rules above choose between them.
  The change lasts for the life of the engine, including after `dispose()`. You
  can make it before or after the first connection. To delete an entry that came
  from `connect_args`, wait until after the first connection.

An entry without a table name or without columns raises `ValueError`.

## Smoke test

Run a real end-to-end check against your environment:

```bash
export LINKED_MSSQL_URL='linked_mssql+pyodbc://user:pass@host/db?driver=ODBC+Driver+17+for+SQL+Server&linked_server=MyLinkedServer&database=RemoteDb&schema=dbo'
python scripts/smoke_test.py --table MyTable
```

## Local devcontainer + linked-server sandbox (recommended for manual testing)

This repo includes a local-only Docker Compose setup with:

- `sql1`: primary SQL Server (your app connects here)
- `sql2`: remote SQL Server (hosts the schema/data)
- `init`: seeds `sql2` and creates a linked server on `sql1`

### Verify reflection against the sandbox

Follow [the sandbox setup and fixture checks](https://github.com/tomanizer/linked-sqlserver-dialect/blob/main/docs/sandbox.md) through the
marker comparison. Keep the containers running for the tests. In each
development environment, set `SANDBOX_PASSWORD` privately to the URL-encoded
local sandbox password. Use `127.0.0.1:14331` on the host or `sql1` inside the
devcontainer. The URL path selects **HostDb** on sql1. The `database` query
parameter selects **RemoteDb** through LS_REMOTE.

```bash
(
  export LINKED_MSSQL_URL="linked_mssql+pyodbc://sa:${SANDBOX_PASSWORD:?}@127.0.0.1:14331/HostDb?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes&linked_server=LS_REMOTE&database=RemoteDb"
  python -m pytest -q tests/integration/test_linked_reflection.py
)
```

Run once with `SQLAlchemy>=2.0,<2.1` and once with `SQLAlchemy>=2.1,<2.2`.
The tests compare host and linked markers, ordered keys, view metadata,
overrides and duplicate names across schemas. They also trace autoload SQL
after connection setup to detect host metadata reads. They set their own schema and
key options. An unset `LINKED_MSSQL_URL` skips these tests. A supplied but
invalid or unreachable URL fails setup. Keep this variable unset during
ordinary offline runs. Follow the sandbox cleanup instructions when finished.

### Notes / troubleshooting

- If using **ODBC Driver 18**, encryption is enabled by default; `TrustServerCertificate=yes` is the simplest local-dev setting.
- On macOS, you can install the Microsoft driver via Homebrew tap:
  - `brew tap microsoft/mssql-release`
  - `brew install microsoft/mssql-release/msodbcsql18 microsoft/mssql-release/mssql-tools18`
- Linked server provider support in SQL Server Linux images can vary. If `init` fails while running `sp_addlinkedserver`, check the `init` container logs and we can adjust the provider/options.
- Passwords are hard-coded for local dev only. Change them before sharing this setup.


