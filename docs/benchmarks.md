# Linked reflection benchmark

Reflecting all columns or all primary keys now takes **two statements per
Inspector call** for both 10 and 100 tables in the sandbox. Before
[#27](https://github.com/tomanizer/linked-sqlserver-dialect/issues/27), the
same calls took 11 and 101 statements respectively. Each call still discovers
objects first, then reads metadata in one batch for the selected schema.

Filtered calls are slower than they need to be. Each name takes two statements,
so filtering to 100 names takes 200. A prototype in the benchmark script needs
two for up to 100 names that match exactly, and returned the same results. See
[Filtered lookups](#filtered-lookups). A recognized permission denial on a batch
key query triggers individual lookups, outside these counts.

## Local results

Both SQLAlchemy versions issued the same number of statements per call. Times
are median milliseconds over three runs on Python 3.12.9, pyodbc 5.5.0,
Microsoft ODBC Driver 18 and SQL Server 16.0.4335.5.

The machine was busy with other work: the load average was 21 to 23 on four
cores. Every case ran once per round, so the load affected all of them. Compare
rows with each other and do not treat the times as expected latency.

| Tables in schema | Inspector call | Statements | 2.0.59 ms | 2.1.10 ms |
| ---: | --- | ---: | ---: | ---: |
| 10 | get_table_names | 1 | 20 | 22 |
| 10 | get_multi_columns | 2 | 67 | 70 |
| 10 | get_multi_pk_constraint | 2 | 42 | 43 |
| 100 | get_table_names | 1 | 22 | 20 |
| 100 | get_multi_columns | 2 | 82 | 81 |
| 100 | get_multi_pk_constraint | 2 | 71 | 70 |

## Filtered lookups

Filters on the 100-table schema. "Current" is the Inspector and "batched" is the
prototype:

| Call | Names | Current statements | Batched statements | Current ms (2.0.59 / 2.1.10) | Batched ms (2.0.59 / 2.1.10) |
| --- | ---: | ---: | ---: | ---: | ---: |
| get_multi_columns | 1 | 2 | 2 | 27 / 29 | 28 / 28 |
| get_multi_columns | 2 | 4 | 2 | 56 / 56 | 29 / 29 |
| get_multi_columns | 5 | 10 | 2 | 134 / 146 | 27 / 28 |
| get_multi_columns | 10 | 20 | 2 | 273 / 274 | 31 / 32 |
| get_multi_columns | 25 | 50 | 2 | 698 / 703 | 36 / 36 |
| get_multi_columns | 100 | 200 | 2 | 3007 / 2694 | 58 / 59 |
| get_multi_pk_constraint | 1 | 2 | 2 | 40 / 39 | 43 / 36 |
| get_multi_pk_constraint | 2 | 4 | 2 | 79 / 76 | 52 / 52 |
| get_multi_pk_constraint | 5 | 10 | 2 | 191 / 196 | 53 / 53 |
| get_multi_pk_constraint | 10 | 20 | 2 | 404 / 407 | 54 / 53 |
| get_multi_pk_constraint | 25 | 50 | 2 | 981 / 999 | 57 / 54 |
| get_multi_pk_constraint | 100 | 200 | 2 | 4014 / 4213 | 74 / 73 |

`MetaData.reflect()` has the same cost, because SQLAlchemy passes its selection
to both calls as a filter. Reflecting 10 tables took 41 statements and about
0.7 seconds. Selecting 25 of 100 took 101 statements and about 1.7 seconds.

### Decision

Batch filtered lookups in the dialect. One name costs the same as today, and two
or more cost less. The change is tracked in
[#51](https://github.com/tomanizer/linked-sqlserver-dialect/issues/51).

The safe rule, as the prototype applies it:

- Send bound names in an `IN` list, at most 100 at a time.
- Use a batched row only if its name equals the requested name exactly. Only the
  server knows its collation, so every other name, including a missing one, gets
  today's targeted lookup.
- Without a schema, if the matches span more than one schema, use targeted
  lookups for all the names. They raise the ambiguity error.
- Permission denials must fall back to individual lookups, as unfiltered key
  calls do now. The prototype does not cover denials or key overrides.

The script requires the prototype and the Inspector to agree on names that
differ in case, duplicates, missing names, and names found in two schemas.

Chunks of 100 stay well below SQL Server's limit of 2,100 parameters. In a
separate manual check, one list of 2,000 names took 6.6 seconds, 2,090 took 12.4
and 2,200 failed. A temporary table or a join to host data was not
considered, because reflection only reads linked metadata.

## Method and limits

The script checks both inventories, column order and nullability, key names
and key order before timing, then verifies each result again. It uses one
open connection and a fresh Inspector per call. The timer includes SQL
tracing and result fetching. It excludes connection setup, Inspector creation
and result checks. After host initialization, a cursor event checks that each
reflection SELECT uses only the expected four-part linked sources. Both runs
passed without host catalog reads during reflection.

The count measures statements sent to the host. Server-side work and network
trips between servers are invisible to this counter. The empty three-column
tables, warm caches, busy machine and small sample limit how well these times
predict production latency or differences between SQLAlchemy versions.

## Reproduce

From the checkout root, follow [sandbox setup](sandbox.md) through the fixture
check. Keep the same shell and disposable Compose project. Install Microsoft
ODBC Driver 18 on the client. Run the seed twice in **sql2** to check that the
same tables can be reused. It checks the remote fixture and creates only
missing schemas and tables. The Python benchmark only reads metadata.

```sh
for pass in 1 2; do
  docker compose -p "${COMPOSE_PROJECT_NAME:?}" exec -T sql2 bash -c \
    'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -b -C -S localhost -U sa -d RemoteDb' \
    < scripts/seed_benchmark.sql || break
done
```

Continue only if both seeds succeeded. Keep shell tracing off. This example
sets `LINKED_MSSQL_URL` only for the benchmark process, using the disposable
sql1 password without printing it or passing it on the command line.

```sh
work=$(mktemp -d)
for version in 2.0.59 2.1.10; do
  python3.12 -m venv "$work/$version" || break
  py="$work/$version/bin/python"
  "$py" -m pip install -e . "SQLAlchemy==$version" "pyodbc==5.5.0" || break
  "$py" - <<'PY' || break
import os
import subprocess
import sys
from urllib.parse import quote

password = subprocess.check_output(
    ["docker", "compose", "-p", os.environ["COMPOSE_PROJECT_NAME"],
     "exec", "-T", "sql1", "printenv", "MSSQL_SA_PASSWORD"], text=True
).strip()
os.environ["LINKED_MSSQL_URL"] = (
    f"linked_mssql+pyodbc://sa:{quote(password, safe='')}@127.0.0.1:14331/HostDb"
    "?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
    "&linked_server=LS_REMOTE&database=RemoteDb"
)
os.execl(sys.executable, sys.executable, "-m", "scripts.benchmark_reflection", "--repeats", "3")
PY
done
```

The script accepts 1 to 10 repeats. A failed check or inconsistent statement
count stops the run without publishing partial timings. Afterward, follow the
[sandbox teardown](sandbox.md) for this disposable project.
