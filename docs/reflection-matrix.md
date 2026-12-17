# Public linked reflection trace

Python 3.12, explicit schema `dbo`, one filtered table name. The recording
connection stops at the first host metadata query. These are observations of
generated SQL and simulated results, not live server responses.

| Public call | SQLAlchemy 2.0.59 | SQLAlchemy 2.1.10 |
| --- | --- | --- |
| Inspector.get_columns | remote_id | remote_id |
| Inspector.get_pk_constraint | remote_id | remote_id |
| Inspector.get_pk_constraint with override | virtual_id, no SQL | virtual_id, no SQL |
| Inspector.get_multi_columns | remote_id | host sys.objects |
| Inspector.get_multi_pk_constraint | remote_id | host sys.objects |
| Inspector.get_multi_pk_constraint with override | remote table listing then virtual_id | host sys.objects |
| Inspector.has_table | host INFORMATION_SCHEMA.TABLES | host sys.objects |
| Table autoload | remote columns and key, then host foreign keys | host sys.objects |

The fixture defines a host widget with host_id and a linked widget with
remote_id. Building the Engine directly excludes server version and default
schema initialization. The recorder intercepts execution on a real SQLAlchemy
Connection. A matching host name could hide incorrect routing on a live server.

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

Add `--runxfail` to surface the host lookups as failures. Strict expected
failures apply only to the observed calls and HostLookup exceptions. New
exceptions and unexpected passes fail CI. For [#7](https://github.com/tomanizer/linked-sqlserver-dialect/issues/7),
remove the corresponding markers as bulk and existence routing is fixed.
Track unsupported foreign key and other autoload paths separately before
claiming full autoload support.
