# linked-sqlserver-dialect

SQLAlchemy dialect for **SQL Server linked servers** where reflection must use
`INFORMATION_SCHEMA` (no `sp_tables` / `sp_columns` access).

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

## Scope / Limitations (by design)

The dialect supports these linked-server reflection methods.

- Tables: `get_table_names()`
- Columns: `get_columns()`
- Views: `get_view_names()` and best-effort `get_view_definition()`
- Primary keys: best-effort `get_pk_constraint()` and explicit overrides

Linked-server foreign key and index reflection are unsupported.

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
Name listings still span visible schemas when no schema is set.

## Missing metadata and query failures

- `get_view_definition()` returns `None` for a missing row or a SQL `NULL` definition.
- Without an override, `get_pk_constraint()` returns
  `{"constrained_columns": [], "name": None}` for no rows or a `NULL` column
  name anywhere in a key. A `NULL` constraint name alone leaves the columns intact.
- These same empty results apply when SQL Server denies access during schema
  discovery or the final metadata read. For `get_multi_pk_constraint()`, denied
  object discovery yields `{}`. A denied key read affects only that object's key.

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

You can provide **primary key overrides** in a few ways:

- **URL query param (string format)**:
  - `pk_overrides=dbo.example_table=id;dbo.other=col1,col2`

- **`connect_args` (dict or string)**:
  - `connect_args={"pk_overrides": {"dbo.example_table": ["id"]}}`
  - `connect_args={"pk_overrides": "dbo.example_table=id;dbo.other=col1,col2"}`

- **Advanced (runtime mutation)**: if you already created an engine and want to inject
  overrides programmatically:

  - `engine.dialect._pk_overrides[("dbo", "example_table")] = ["id"]`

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

### Start it

From the repo root:

```bash
docker compose up -d --build
```

### Run a real reflection check against the sandbox

From your host, connect on `127.0.0.1:14331`. Both SQL Server ports are bound to IPv4 loopback.

```bash
export LINKED_MSSQL_URL='linked_mssql+pyodbc://sa:YourStrong(!)Password1@127.0.0.1:14331/master?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes&linked_server=LS_REMOTE&database=RemoteDb&schema=dbo'
python scripts/smoke_test.py --table example_table
```

From inside the devcontainer (service DNS name `sql1`):

```bash
export LINKED_MSSQL_URL='linked_mssql+pyodbc://sa:YourStrong(!)Password1@sql1/master?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes&linked_server=LS_REMOTE&database=RemoteDb&schema=dbo'
python scripts/smoke_test.py --table example_table
```

### Notes / troubleshooting

- If using **ODBC Driver 18**, encryption is enabled by default; `TrustServerCertificate=yes` is the simplest local-dev setting.
- On macOS, you can install the Microsoft driver via Homebrew tap:
  - `brew tap microsoft/mssql-release`
  - `brew install microsoft/mssql-release/msodbcsql18 microsoft/mssql-release/mssql-tools18`
- Linked server provider support in SQL Server Linux images can vary. If `init` fails while running `sp_addlinkedserver`, check the `init` container logs and we can adjust the provider/options.
- Passwords are hard-coded for local dev only. Change them before sharing this setup.


