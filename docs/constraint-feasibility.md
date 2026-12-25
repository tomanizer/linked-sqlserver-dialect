# Linked foreign key and index metadata

Can four-part `INFORMATION_SCHEMA` queries support foreign keys, unique
constraints and indexes correctly? This page records what the disposable
sandbox returned for [#36](https://github.com/tomanizer/linked-sqlserver-dialect/issues/36).
Nothing here is implemented. These calls still raise `NotImplementedError`,
and autoload still warns that it omits them.

| Metadata | Recommendation | Reason |
| --- | --- | --- |
| Foreign keys | Defer | Correct for most keys, but one legal schema returns the wrong table with no sign of an error |
| Indexes | Exclude | No `INFORMATION_SCHEMA` view describes them |
| Unique constraints | Go, Inspector only, if the maintainer wants to extend the API | Names and ordered columns were complete for every visible table |

No real consumer has told us which missing metadata matters most. That gap
affects priority for all three.

## Foreign keys

`REFERENTIAL_CONSTRAINTS` names the referenced key but not the referenced
table. The table and its columns must be found by looking up that key name in
`KEY_COLUMN_USAGE`, then pairing columns by `ORDINAL_POSITION`. The fixture
compares the result with `sys.foreign_key_columns` read directly on sql2.

| Case | Linked result |
| --- | --- |
| Reference to a primary key or unique constraint, single or composite | Correct |
| Foreign key declared in a different order from its table's columns | Correct |
| Cross-schema, self-referencing and circular references | Correct |
| Same constraint name in two schemas | Correct when joined on schema and name |
| `NO ACTION`, `CASCADE`, `SET NULL`, `SET DEFAULT` | Correct |
| Disabled or untrusted constraint | Returned like any other, with no flag |
| Reference to a unique index that is not a constraint | Index name returned, but no key columns. The referenced table is unknown |
| As above, and another table in that schema has a constraint with the index's name | **Wrong table and column, no error** |
| Referenced table not visible | Foreign key returned with a NULL referenced schema and name |

### Column order is safe

SQL Server has no `POSITION_IN_UNIQUE_CONSTRAINT`, so pairing by position
looked risky. The fixture tried all 36 combinations of key order and reference
order for three columns, against a primary key, a unique constraint and a
unique index, with and without `NOCHECK`. SQL Server accepted the 36 trials
where the orders matched and rejected the other 180 with error 1776. In every
accepted trial the catalog's pairs matched the key positions. SQL Server also
refused to drop a referenced index or recreate it in another order. That last
check was manual and is not in the script. We found no Microsoft documentation
that promises this, and only tested the version below.

### The wrong-table case

Index names are unique per table. Constraint names are unique per schema. So
`parent_ix` can have a unique index `UX_clash` while `decoy` has a unique
constraint `UX_clash`. A foreign key to `parent_ix.code2` then resolves to
`decoy.wrong`. The rows look exactly like a valid key, so the dialect could not
detect it. The case should be rare, but we have no data on how often it occurs.

SQLAlchemy's own MSSQL dialect, connected directly to sql2, is also confused by
this fixture. It returns two column pairs for the one-column key. It handles the
ordinary unique index case by reading `sys.indexes`.

## Indexes and unique constraints

The `INFORMATION_SCHEMA` view definitions on sql2 read constraints. None lists
an index. The only trace of a plain index is its name when a foreign key
references it.

| Object | Visible | Lost |
| --- | --- | --- |
| Primary key | Name and ordered columns | |
| Unique constraint | Name and ordered columns | Descending order, disabled state |
| Unique, non-unique, composite or filtered index | Nothing | Everything, including `INCLUDE` columns and filters |

`get_indexes()` could therefore return only the indexes behind unique
constraints. Callers would read that as a full list.

## Permissions

Each row uses its own remote login and linked server.

| Remote permission | Tables seen | Foreign keys | Unique constraints |
| --- | --- | --- | --- |
| `SELECT` on both schemas | 17 | 12 | 4 |
| `SELECT` and `VIEW DEFINITION` on both schemas | 17 | 12 | 4 |
| `SELECT` on three referencing tables only | 3 | 3, all with a NULL referenced key | 0 |
| `SELECT` on one referenced table only | 1 | 0 | 0 |
| `SELECT` on one column in each of three tables | 3 | 1, complete | 2, complete |
| `SELECT`, with `DENY VIEW DEFINITION` | 0 | 0 | 0 |
| None | 0 | 0 | 0 |

`VIEW DEFINITION` added nothing to `SELECT` here. A column grant exposed the
whole table's keys, as Microsoft's
[metadata visibility](https://learn.microsoft.com/en-us/sql/relational-databases/security/metadata-visibility-configuration)
page describes.

Hidden metadata produces missing rows, not errors. In every case above, a
visible table showed all its own constraints, so no rows for a visible table
meant none. If the table itself is absent from `TABLES`, "none" and "not
visible" cannot be told apart. A caller can also not learn which tables
reference a visible one unless it can see them.

The Microsoft pages for
[`REFERENTIAL_CONSTRAINTS`](https://learn.microsoft.com/en-us/sql/relational-databases/system-information-schema-views/referential-constraints-transact-sql)
and [`KEY_COLUMN_USAGE`](https://learn.microsoft.com/en-us/sql/relational-databases/system-information-schema-views/key-column-usage-transact-sql)
describe the referenced key as a UNIQUE constraint and do not mention the plain
index or NULL cases. They warn against relying on these views for an object's schema.

## SQLAlchemy behaviour

A throwaway prototype returned foreign keys during autoload, on SQLAlchemy
2.0.59 and 2.1.10. Both versions gave the same results. The prototype read each
view once per batch.

| Call | Statements without keys | With keys | Extra tables loaded |
| --- | --- | --- | --- |
| `Table` with one reference | 4 | 14 | Referenced table, including one in another schema |
| `Table` with `resolve_fks=False` | 4 | 7 | None |
| `MetaData.reflect` of 15 tables, before #51 batched columns and keys | 61 | 85 | One from another schema |
| `MetaData.reflect(only=[...])`, one table | 5 | 15 | Referenced table, although not selected |

- `referred_table` is a required string. There is no way to return a key whose
  target is unknown. Leaving it out would make the list look complete.
- With no `schema` argument, returning an absolute `referred_schema` loaded a
  self-referencing table twice, as `node` and `fk_a.node`. Returning `None` for
  a target in the same schema avoided this.
- That `None` target is looked up by bare name when no default schema is set, so
  a duplicate name in another schema would raise the existing ambiguity error.
  We did not run that case.
- Circular references loaded. `MetaData.sorted_tables` then warns that it cannot
  sort them.
- Returned keys would change joins, ORM relationships and any DDL generated from
  the metadata. That DDL runs on the host.
- `get_unique_constraints()` needs only a name and ordered `column_names`. The
  MSSQL dialect raises `NotImplementedError` for it on both versions, and reports
  unique constraints through `get_indexes()` instead.

## Performance

Single-user timings on a shared laptop, three runs each. Treat them as rough.

| Linked query | First run | Later runs |
| --- | --- | --- |
| One view, filtered by schema | 1.0 to 1.6 s | 30 to 340 ms |
| `TABLE_CONSTRAINTS` joined to `KEY_COLUMN_USAGE`, one table | 9.4 s | 190 to 220 ms |
| Three-way foreign key join, one table | 5.6 s | 30 to 410 ms |
| Three-way foreign key join, one schema | 5.1 s | 220 to 380 ms |

The first run was slow for every shape, and joins were the slowest. Reading each
view separately and matching rows in the client avoids the joins. We did not
measure a large catalog.

## Proposed scope

**Unique constraints.** Add `get_unique_constraints()` and its bulk form using
the primary key query with a different `CONSTRAINT_TYPE`. Accept it when:

- name and column order match `sys.*` for single, composite and same-named constraints;
- a visible table with none returns `[]`, and a table that is not visible raises
  `NoSuchTableError`;
- permission errors propagate, and are never returned as an empty list;
- documentation says that disabled constraints are included, and that plain
  unique indexes are not;
- autoload results, statement counts and its warning are unchanged.

**Foreign keys.** Reopen when a consumer needs them and the maintainer accepts
the wrong-table case or approves another source. If so, limit the work to
`get_foreign_keys()` and its bulk form. Accept it when:

- every correct case above passes against `sys.foreign_key_columns`;
- an unknown target raises an error that names the key, and is never omitted;
- the wrong-table and disabled cases are documented;
- autoload does not load referenced tables unless a separate decision allows it.

Four-part `sys.foreign_key_columns` and `sys.indexes` were readable through the
`SELECT` login. They would remove the wrong-table case and make indexes possible.
This package exists for servers where only `INFORMATION_SCHEMA` can be relied on,
so using them would be a new contract and needs its own decision.

**Indexes.** No work. Keep `NotImplementedError`.

## Reproduce

Follow the [sandbox setup](sandbox.md) through both `init` runs. In the same
shell, run the script on sql2 and then sql1. It creates its own `fk_a` and
`fk_b` schemas, `fk_` logins and `LS_FK_` linked servers, and can be run again.

```sh
export FK_PASSWORD="$(openssl rand -hex 16)aA1"
for target in "sql2 RemoteDb" "sql1 HostDb"; do
  docker compose exec -T -e FK_PASSWORD "${target% *}" bash -c \
    'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -b -C -W -s "|" -S localhost -U sa -d "$0"' \
    "${target#* }" < scripts/feasibility_constraints.sql || break
done
unset FK_PASSWORD
```

The sql2 run ends with `Remote catalog matches.` and the sql1 run with
`Linked constraint evidence matches.` Both compare their results with one shared
set of expected values, and any difference stops the script with an error.

| Run | Checked against expected values |
| --- | --- |
| sql2, from `sys.*` | Column order trials, foreign key pairs, referenced key names, delete and update rules, disabled and untrusted flags, ordered columns of every primary key and unique constraint, and all index properties of `fk_a.indexed` |
| sql1, for each of the seven logins | Visible tables, foreign key pairs, referenced key names, delete and update rules, ordered columns of every primary key and unique constraint, and the counts in the permissions table |

Generated primary key names are compared only by their `PK__` prefix. The trials
check that SQL Server rejected a mismatched order, but accept either error 1776
or the general error 1750 that follows it.

These findings came from separate manual checks that the script does not repeat:
dropping or recreating a referenced index, the text of the `INFORMATION_SCHEMA`
view definitions, the MSSQL dialect connected directly to sql2, linked reads of
`sys.*`, the SQLAlchemy prototype and the timings.

Tested on SQL Server 2022 CU28 GDR (16.0.4335.5) on Linux with the MSOLEDBSQL
provider, ODBC Driver 18, pyodbc 5.5.0 and Python 3.12. Not tested: other SQL
Server versions, Azure SQL, Windows, other providers, case-sensitive catalogs,
column-level `DENY`, `VIEW DEFINITION` without `SELECT`, and temporal or
partitioned tables.
