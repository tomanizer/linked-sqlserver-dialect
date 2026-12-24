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

The machine was busy with other work: the load average was 11 to 13 on four
cores. Every case ran once per round, so the load affected all of them. Compare
rows with each other and do not treat the times as expected latency.

| Tables in schema | Inspector call | Statements | 2.0.59 ms | 2.1.10 ms |
| ---: | --- | ---: | ---: | ---: |
| 10 | get_table_names | 1 | 18 | 23 |
| 10 | get_multi_columns | 2 | 64 | 76 |
| 10 | get_multi_pk_constraint | 2 | 41 | 40 |
| 100 | get_table_names | 1 | 21 | 18 |
| 100 | get_multi_columns | 2 | 86 | 91 |
| 100 | get_multi_pk_constraint | 2 | 72 | 95 |

## Filtered lookups

Filters on the 100-table schema. "Current" is the Inspector and "batched" is the
prototype:

| Call | Names | Current statements | Batched statements | Current ms (2.0.59 / 2.1.10) | Batched ms (2.0.59 / 2.1.10) |
| --- | ---: | ---: | ---: | ---: | ---: |
| get_multi_columns | 1 | 2 | 2 | 26 / 33 | 28 / 32 |
| get_multi_columns | 2 | 4 | 2 | 53 / 54 | 28 / 28 |
| get_multi_columns | 5 | 10 | 2 | 129 / 153 | 29 / 34 |
| get_multi_columns | 10 | 20 | 2 | 261 / 288 | 31 / 32 |
| get_multi_columns | 25 | 50 | 2 | 666 / 772 | 32 / 34 |
| get_multi_columns | 100 | 200 | 2 | 2690 / 2976 | 63 / 56 |
| get_multi_pk_constraint | 1 | 2 | 2 | 38 / 41 | 35 / 40 |
| get_multi_pk_constraint | 2 | 4 | 2 | 71 / 74 | 49 / 54 |
| get_multi_pk_constraint | 5 | 10 | 2 | 192 / 229 | 47 / 80 |
| get_multi_pk_constraint | 10 | 20 | 2 | 395 / 411 | 51 / 64 |
| get_multi_pk_constraint | 25 | 50 | 2 | 940 / 1093 | 59 / 53 |
| get_multi_pk_constraint | 100 | 200 | 2 | 3908 / 4477 | 69 / 80 |

`MetaData.reflect()` has the same cost, because SQLAlchemy passes its selection
to both calls as a filter. Reflecting 10 tables took 41 statements and about
0.7 seconds. Selecting 25 of 100 took 101 statements and about 1.8 seconds.

### Decision

Batch filtered lookups in the dialect. For names that match exactly, one costs
the same as today and two or more cost less. The change is tracked in
[#51](https://github.com/tomanizer/linked-sqlserver-dialect/issues/51).

The safe rule, as the prototype applies it:

- Look up a single name exactly as today.
- For more, discover the tables with bound names in an `IN` list, at most 100 at
  a time, in the effective schema. That includes a configured default schema.
- If the matches span more than one schema, use targeted lookups for every name.
  Names that collide then raise the ambiguity error.
- Otherwise read metadata for that one schema only. Without this, a view that
  shares a table's name in another schema would add its columns to the table.
- Use a batched row only if discovery returned exactly the requested spelling and
  no other spelling of it. Only the server knows its collation, so every other
  name, including a missing one, gets today's targeted lookup.
- Permission denials must fall back to individual lookups, as unfiltered key
  calls do now. The prototype does not cover denials or key overrides.

The discovery is extra work when names do not match exactly. Each chunk of names
can then cost one statement more than today:

| Filter | Current statements | Batched statements |
| --- | ---: | ---: |
| Two names in another case | 4 | 5 |
| Two missing names | 2 | 3 |
| Two exact names in different schemas, no schema given | 4 | 5 |

The script requires the prototype and the Inspector to agree on names that
differ in case, duplicates, missing names, and names found in two schemas.
Offline tests also cover a view that shares a name, a catalog with two spellings
and a default schema.

Chunks of 100 stay well below SQL Server's limit of 2,100 parameters. In a
separate manual check, one list of 2,000 names took 6.6 seconds, 2,090 took 12.4
and 2,200 failed. A temporary table or a join to host data was not
considered, because reflection only reads linked metadata.

## Method and limits

The script checks both inventories, column order and nullability, key names
and key order before timing, then verifies each result again. It uses one
open connection and a fresh Inspector per call. The timer includes SQL
tracing, Inspector creation and result fetching. It excludes connection setup
and result checks. After host initialization, a cursor event checks that each
reflection SELECT uses only the expected four-part linked sources. Both runs
passed without host catalog reads during reflection.

The count measures statements sent to the host. Server-side work and network
trips between servers are invisible to this counter. The empty three-column
tables, warm caches, fixed order within each round, busy machine and small
sample limit how well these times predict production latency or differences
between SQLAlchemy versions.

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
