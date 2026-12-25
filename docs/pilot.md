# Pilot of 0.3.0 and 0.4.0

**No results from a real consumer have been recorded yet.** These results come from an isolated
simulation against two disposable SQL Server containers with synthetic data. Wider
adoption should wait for feedback from at least one consenting user.

## Results for 0.4.0

The same 47 cases were repeated on 2026-12-25 with a wheel built from the 0.4.0
source, on SQLAlchemy 2.0.0, 2.0.59 and 2.1.10. **All 47 passed on each version.**
Compared with 0.3.0:

- The linked server name with a colon now works. It was the only failure.
- Reading all nine tables and views of a schema with `MetaData.reflect` takes 6
  statements instead of 38. Selecting seven tables takes 5 instead of 29.
- Unknown types now produce an `SAWarning`.
- An override set at runtime survives a reconnect, and editing a returned key no
  longer changes the configuration.
- Outside `MetaData.reflect`, every working case took the same number of statements.

One limit remains. In a case-sensitive database, a single-table lookup still applies
an override for `item` to `Item`, unless `Item` has its own. See
[the README](../README.md#primary-keys-missing-pks).

## What was tested with 0.3.0

This part ran on 2026-12-24.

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
| Case-sensitive linked database | Pass for columns. Overrides failed in 0.3.0, see below |
| Linked server name containing a colon after a space | **Fail** |
| Ordinary SQL, pool reuse and disposal | Pass, on the host |
| Upgrade from 0.2.1 and rollback on SQLAlchemy 2.0.59 | Pass. Direct foreign key calls now raise `NotImplementedError`. In 0.2.1 they looked for the table on the host and raised `NoSuchTableError` when it was absent |

Compared with SQLAlchemy's own dialect connected directly to the linked
database, base types, lengths and numeric precision matched. Linked reflection
loses character collation and does not mark identity or computed columns. It
reports `FLOAT(53)` as `FLOAT`, which is the same type. It keeps the precision of
time and date types, which the direct dialect drops.

## Findings in 0.3.0

Version 0.4.0 fixes most of these. For metadata it cannot read, it warns or documents the
limit. The case-sensitive override fault is only partly fixed, as described above.

| Finding | Tracked in |
| --- | --- |
| A key override with a wrong or differently cased column leaves a partial key. An ORM could then load or delete the wrong rows | [#39](https://github.com/tomanizer/linked-sqlserver-dialect/issues/39) |
| An override applies to both `Item` and `item` in a case-sensitive database, and editing a returned key changes the engine's setting | [#39](https://github.com/tomanizer/linked-sqlserver-dialect/issues/39) |
| `linked_server`, `database` and `schema` in `connect_args` are ignored when the URL already sets a target. A new connection undoes a runtime override if `connect_args` also has one for that table. A linked server name such as `LS :colon` fails | [#40](https://github.com/tomanizer/linked-sqlserver-dialect/issues/40) |
| Column defaults are always `None` unless the linked login has VIEW DEFINITION. Long view definitions stop at 4,000 characters. Unknown types become `NullType` without a warning. Missing identity information makes an insert with an explicit id fail on a host table that has no identity column | [#41](https://github.com/tomanizer/linked-sqlserver-dialect/issues/41) |
| `MetaData.reflect` on 10 tables sends 41 statements, about four per table, because SQLAlchemy passes every name as a filter | [#35](https://github.com/tomanizer/linked-sqlserver-dialect/issues/35) |

If you stay on 0.3.0, spell override columns exactly as `get_columns()`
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
and `database`, and URL-encode any special characters in the password. Use a
fresh environment with `pip install linked-sqlserver-dialect`.

```python
import collections
import os
import time

import sqlalchemy as sa

schema = "dbo"


def check(conn):
    sent = []
    sa.event.listen(conn, "before_cursor_execute", lambda *args: sent.append(args[2]))
    inspector = sa.inspect(conn)
    for method in ("get_multi_columns", "get_multi_pk_constraint"):
        sent.clear()
        start = time.perf_counter()
        found = getattr(inspector, method)(schema=schema)
        print(method, len(found), "tables,", len(sent), "statements,",
              round(time.perf_counter() - start, 1), "seconds")
        if method == "get_multi_columns":
            columns = [column for table in found.values() for column in table]
            print("types", collections.Counter(type(c["type"]).__name__ for c in columns))
            print("columns with a default", sum(c["default"] is not None for c in columns))
        else:
            print("tables without a key", sum(not k["constrained_columns"] for k in found.values()))


print("SQLAlchemy", sa.__version__)
try:
    with sa.create_engine(os.environ["LINKED_MSSQL_URL"]).connect() as conn:
        check(conn)
except Exception as error:
    # The full message can contain the password, host, user or object names.
    print("Failed with", type(error).__name__)
```

The script prints counts, type names and the class of any error. It does not
print credentials or object names. Review the output, then open an issue with:

- the output, plus your package, Python, ODBC driver and SQL Server versions
- whether the linked login has VIEW DEFINITION, if you know
- anything missing or wrong compared with the real tables
- which missing metadata matters most to you: foreign keys, indexes, unique
  constraints, defaults or identity columns

Do not post connection URLs, tracebacks, driver error text or schema details in
public.

## Not covered

The simulation says nothing about production latency, large or busy catalogs,
older SQL Server versions, other providers, Windows clients or integrated
authentication. Timings from it are not reported because the test machine was
heavily loaded.
