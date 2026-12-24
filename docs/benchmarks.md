# Linked reflection benchmark

Reflecting all columns or all primary keys now takes **two statements per
Inspector call** for both 10 and 100 tables in the sandbox. Before
[#27](https://github.com/tomanizer/linked-sqlserver-dialect/issues/27), the
same calls took 11 and 101 statements respectively. Each call still discovers
objects first, then reads metadata in one batch for the selected schema.

Filtering to the first and last table still takes four statements. Each name
gets a targeted lookup under SQL Server's collation. Filtering can reduce
returned data even when it takes more statements. A recognized permission
denial on a batch key query triggers individual lookups, outside these counts.

## Local results

Both SQLAlchemy versions issued the same number of statements per call. Times
are median milliseconds over three calls on Python 3.12.9, pyodbc 5.5.0,
Microsoft ODBC Driver 18.06.0001 and SQL Server 16.0.4335.5.

| Tables in schema | Inspector call | Tables returned | Statements | 2.0.59 ms | 2.1.10 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10 | get_table_names | 10 | 1 | 19.24 | 22.00 |
| 10 | get_multi_columns | 10 | 2 | 110.31 | 204.83 |
| 10 | get_multi_columns | 2 | 4 | 64.17 | 70.22 |
| 10 | get_multi_pk_constraint | 10 | 2 | 56.28 | 54.87 |
| 10 | get_multi_pk_constraint | 2 | 4 | 118.08 | 82.40 |
| 100 | get_table_names | 100 | 1 | 25.66 | 79.51 |
| 100 | get_multi_columns | 100 | 2 | 249.40 | 149.09 |
| 100 | get_multi_columns | 2 | 4 | 102.46 | 64.15 |
| 100 | get_multi_pk_constraint | 100 | 2 | 109.69 | 91.52 |
| 100 | get_multi_pk_constraint | 2 | 4 | 204.51 | 68.38 |

The script checks both inventories, column order and nullability, key names
and key order before timing, then verifies each result again. It uses one
open connection and a fresh Inspector per call. The timer includes SQL
tracing and result fetching. It excludes connection setup, Inspector creation
and result checks. After host initialization, a cursor event checks that each
reflection SELECT uses only the expected four-part linked sources. Both runs
passed without host catalog reads during reflection.

The count measures statements sent to the host. Server-side work and network
trips between servers are invisible to this counter. The empty three-column
tables, warm caches, fixed run order and small sample limit how well these times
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
