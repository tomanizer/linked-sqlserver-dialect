# Public linked reflection trace

The recording connection stops at the first host metadata query. Building the
Engine directly excludes host connection initialization. The host's `widget`
exposes `host_id`. The linked `dbo.widget` now has a composite key to check
ordering, and `archive.widget` exposes a different marker.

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

## Lookup behavior

- Bulk result keys keep the schema passed to Inspector, including `None`.
  The lookup uses the explicit schema, then the configured default. Without
  either, duplicate names among matching objects raise `InvalidRequestError`.
- Each distinct filtered name gets a bound linked `TABLES` lookup, so SQL
  Server matches names using its collation and Inspector keeps the caller's
  spelling. An omitted or empty filter lists matching objects once. The
  single-object methods then read metadata per match. Large filters can
  therefore incur many round trips.
- Missing objects are omitted even with a key override or `ANY` kind and scope.
  Column results omit objects with no visible columns. A visible object without
  a primary key gets an empty key unless overridden.
- `has_table` includes tables and views. Bulk calls default to tables and can
  include views. Temporary objects and materialized views are unsupported.
  Requesting only those objects returns an empty mapping.
- Full autoload remains unsupported. Foreign key reflection first reaches
  host `INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS` on 2.0 and host
  `sys.objects` on 2.1. [#13](https://github.com/tomanizer/linked-sqlserver-dialect/issues/13)
  tracks this and other unsupported paths.

## Reproduce

Run from the repository root on Python 3.11 or 3.12.

```sh
for line in 2.0 2.1; do
    envdir=$(mktemp -d)
    python3 -m venv "$envdir"
    "$envdir/bin/python" -m pip install -e '.[dev]' "SQLAlchemy==$line.*"
    "$envdir/bin/python" -m pytest -qs -rx tests/test_public_reflection.py
done
```

Add `--runxfail` to surface the remaining host foreign key lookup as a
failure. Only autoload has a strict expected failure. An earlier host query
before linked columns and keys, an unexpected exception or a passing autoload
test fails CI.
