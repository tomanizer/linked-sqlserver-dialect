# Linked reflection benchmark

Reflecting all columns or all primary keys now takes **two statements per
Inspector call** for both 10 and 100 tables in the sandbox. Before
[#27](https://github.com/tomanizer/linked-sqlserver-dialect/issues/27), the
same calls took 11 and 101 statements respectively. Each call still discovers
objects first, then reads metadata in one batch for the selected schema.

A filter of up to 100 names also takes two statements since
[#51](https://github.com/tomanizer/linked-sqlserver-dialect/issues/51), if the names
match exactly. It took two for each name before. See
[Filtered lookups](#filtered-lookups). A recognized permission denial on a batch
query triggers individual lookups, outside these counts.

## Local results

Both SQLAlchemy versions issued the same number of statements per call. Times
are median milliseconds over ten runs on Python 3.12.9, pyodbc 5.5.0,
Microsoft ODBC Driver 18 and SQL Server 2022 CU28.

The machine was busy with other work: the one-minute load average was 30 to 35 on
four cores. Every case ran once per round, so the load affected all of them. Compare
rows with each other and do not treat the times as expected latency.

| Tables in schema | Inspector call | Statements | 2.0.59 ms | 2.1.10 ms |
| ---: | --- | ---: | ---: | ---: |
| 10 | get_table_names | 1 | 37 | 34 |
| 10 | get_multi_columns | 2 | 108 | 113 |
| 10 | get_multi_pk_constraint | 2 | 80 | 68 |
| 100 | get_table_names | 1 | 34 | 26 |
| 100 | get_multi_columns | 2 | 197 | 120 |
| 100 | get_multi_pk_constraint | 2 | 188 | 102 |

## Filtered lookups

Filters on the 100-table schema, before and after #51. "10 of 10" uses the 10-table
schema. The old code ran three rounds at a load average of 12 to 19 and the new code
ran ten at 30 to 35, so the times probably understate the gain:

| Call | Names | Statements before | Statements after | Before ms (2.0.59 / 2.1.10) | After ms (2.0.59 / 2.1.10) |
| --- | ---: | ---: | ---: | ---: | ---: |
| get_multi_columns | 1 | 2 | 2 | 35 / 26 | 42 / 37 |
| get_multi_columns | 2 | 4 | 2 | 77 / 57 | 40 / 36 |
| get_multi_columns | 5 | 10 | 2 | 187 / 139 | 40 / 34 |
| get_multi_columns | 10 | 20 | 2 | 368 / 274 | 40 / 43 |
| get_multi_columns | 25 | 50 | 2 | 777 / 834 | 77 / 46 |
| get_multi_columns | 100 | 200 | 2 | 2987 / 3131 | 120 / 100 |
| get_multi_pk_constraint | 1 | 2 | 2 | 37 / 40 | 56 / 56 |
| get_multi_pk_constraint | 2 | 4 | 2 | 85 / 75 | 95 / 78 |
| get_multi_pk_constraint | 5 | 10 | 2 | 214 / 215 | 140 / 88 |
| get_multi_pk_constraint | 10 | 20 | 2 | 475 / 435 | 84 / 98 |
| get_multi_pk_constraint | 25 | 50 | 2 | 1111 / 1388 | 127 / 93 |
| get_multi_pk_constraint | 100 | 200 | 2 | 4338 / 5412 | 176 / 106 |
| MetaData.reflect | 10 of 10 | 41 | 5 | 685 / 797 | 171 / 132 |
| MetaData.reflect | 25 of 100 | 101 | 5 | 1912 / 1951 | 263 / 206 |

SQLAlchemy passes a `MetaData.reflect()` selection to both calls as a filter, so it
gains the same way. These counts come from simulated catalogs and were the same on
SQLAlchemy 2.0.0, 2.0.59 and 2.1.10:

| Selection | Statements before | Statements after |
| --- | ---: | ---: |
| 1 of 100 | 5 | 5 |
| 25 of 100 | 101 | 5 |
| 100 of 100 | 401 | 5 |
| 101 of 320 | 405 | 9 |
| 200 of 320, where SQLAlchemy drops the filter | 5 | 5 |

### Which names are batched

Names are bound in an `IN` list, at most 100 per statement. A name shares the batch
if discovery found exactly that spelling, all matches are in one schema, and the
server counts no other name that it treats as equal. Every other name gets the same
lookups as before, so results, ambiguity errors and warnings do not change.
[ADR 0010](../.governance/decisions/0010-filtered-batches.md) explains the rule.

The discovery is extra work when names do not match exactly. Each chunk of names
can then cost one statement more than before:

| Filter | Statements before | Statements after |
| --- | ---: | ---: |
| Two names in another case | 4 | 5 |
| Two missing names | 2 | 3 |
| Two exact names in different schemas, no schema given | 4 | 5 |

The script requires a filter to agree with single-name lookups on names that differ
in case, duplicates, missing names, and names found in two schemas. Offline tests
compare both paths on generated catalogs with similar spellings, views, denials
and key overrides.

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
