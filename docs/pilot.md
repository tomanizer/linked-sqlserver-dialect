# Pilot of the published 0.3.0 package

**No real consumer has taken part yet.** These results come from an isolated
simulation run on 2026-12-24 against two disposable SQL Server containers
with synthetic data. They support continued use with the limits below. Wider
adoption should wait for the fixes in the 0.4 milestone and for feedback from
at least one consenting user.

## What was tested

The package was installed from PyPI without a cache into clean environments
outside the checkout. Both files matched the hashes recorded in
[#37](https://github.com/tomanizer/linked-sqlserver-dialect/issues/37).
`pip check` passed, and `create_engine` found the dialect before anything
imported the package.

The suite ran 47 cases through public SQLAlchemy calls on SQLAlchemy 2.0.0,
2.0.59 and 2.1.10, with Python 3.12.9, pyodbc 5.5.0, ODBC Driver 18 and SQL
Server 2022. Results were the same on all three: 46 passed and one failed.
Tracing after connection setup found no host catalog reads during reflection.

| Area | Result |
| --- | --- |
| Listings, views, single and bulk columns and keys | Pass. Single and bulk agree |
| Composite key order, schemas, names shared with the host | Pass |
| Table and MetaData autoload, with empty, small and large selections | Pass, with the partial metadata warning |
| Missing, ambiguous, hidden and permission-denied objects | Pass, as documented |
| Unsupported Inspector calls | `NotImplementedError`, no SQL sent |
| Names with spaces, brackets, percent signs, colons and non-ASCII letters | Pass for tables and columns |
| Case-sensitive linked database | Pass for columns. Overrides fail, see below |
| Linked server name containing a colon after a space | **Fail** |
| Ordinary SQL, pool reuse and disposal | Pass, on the host |
| Upgrade from 0.2.1 and rollback on SQLAlchemy 2.0.59 | Pass. Direct foreign key calls change from `NoSuchTableError` to `NotImplementedError` |

Column types matched SQLAlchemy's own dialect connected directly to the linked
database, apart from the losses listed below. Time and date types keep their
precision here, which the direct dialect drops.

## Findings

| Finding | Tracked in |
| --- | --- |
| A key override with a wrong or differently cased column leaves a partial key. An ORM could then load or delete the wrong rows | [#39](https://github.com/tomanizer/linked-sqlserver-dialect/issues/39) |
| An override applies to both `Item` and `item` in a case-sensitive database, and editing a returned key changes the engine's setting | [#39](https://github.com/tomanizer/linked-sqlserver-dialect/issues/39) |
| `connect_args` settings are ignored when the URL already sets a target, and a new connection undoes a runtime override | [#40](https://github.com/tomanizer/linked-sqlserver-dialect/issues/40) |
| Column defaults are always `None` unless the linked login has VIEW DEFINITION. Long view definitions stop at 4,000 characters. Unknown types become `NullType` without a warning | [#41](https://github.com/tomanizer/linked-sqlserver-dialect/issues/41) |
| `MetaData.reflect` on 10 tables sends 41 statements, about four per table, because SQLAlchemy passes every name as a filter | [#35](https://github.com/tomanizer/linked-sqlserver-dialect/issues/35) |

Until these are fixed, spell override columns exactly as `get_columns()`
returns them, and put all linked settings either in the URL or in
`connect_args`, not both. Check that each reflected key is complete before
mapping an ORM class.

## Read linked rows

A reflected Table selects from the host. To read the linked rows, copy it with
a three-part schema **and use an alias**. Without the alias SQL Server rejects
the column names with error 4104. This was checked live on all three versions.

```python
from sqlalchemy import MetaData, Table, select

table = Table("orders", MetaData(), schema="sales", autoload_with=engine)
remote = table.to_metadata(
    MetaData(), schema="[MyLinkedServer].[RemoteDb].sales"
).alias("r")

with engine.connect() as conn:
    rows = conn.execute(select(remote.c.order_id)).all()
```

SQLAlchemy inserts the bracketed text as written. Never build it from user input.

## Try it on your server

This check only reads metadata, for one schema that you choose. Large schemas
can take a while. Use a login you would normally use, on a non-production
server if you can. Set `LINKED_MSSQL_URL` privately, including `linked_server`
and `database`. Use a fresh environment with
`pip install linked-sqlserver-dialect==0.3.0`.

```python
import collections
import os
import time

import sqlalchemy as sa

schema = "dbo"
engine = sa.create_engine(os.environ["LINKED_MSSQL_URL"])
sent = []
with engine.connect() as conn:
    sa.event.listen(conn, "before_cursor_execute", lambda *args: sent.append(args[2]))
    inspector = sa.inspect(conn)
    for method in ("get_multi_columns", "get_multi_pk_constraint"):
        sent.clear()
        start = time.perf_counter()
        try:
            found = getattr(inspector, method)(schema=schema)
        except Exception as error:
            print(method, "failed with", type(error).__name__)
            continue
        print(method, len(found), "tables,", len(sent), "statements,",
              round(time.perf_counter() - start, 1), "seconds")
        if method == "get_multi_columns":
            columns = [column for table in found.values() for column in table]
            print("types", collections.Counter(type(c["type"]).__name__ for c in columns))
            print("columns with a default", sum(c["default"] is not None for c in columns))
        else:
            print("tables without a key", sum(not k["constrained_columns"] for k in found.values()))
print("SQLAlchemy", sa.__version__)
```

The output contains counts and type names, and no credentials or object names.
Review it, then open an issue with:

- the output, plus your Python, ODBC driver and SQL Server versions
- whether the linked login has VIEW DEFINITION, if you know
- anything missing or wrong compared with the real tables
- which missing metadata matters most to you: foreign keys, indexes, unique
  constraints, defaults or identity columns

Do not post connection URLs, driver error text or schema details in public.

## Not covered

The simulation says nothing about production latency, large or busy catalogs,
older SQL Server versions, other providers, Windows clients or integrated
authentication. Timings from it are not reported because the test machine was
heavily loaded.
