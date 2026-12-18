# Linked reflection benchmark

In a local Docker run, reflecting all columns or all primary keys cost **101
statements for 100 tables**. Each bulk call first discovers the tables and then
reads metadata once per table. Filtering to the first and last table took four
statements at both sizes because discovery also runs once per requested name.

## Local results

Both SQLAlchemy versions issued the same number of statements per call. Times
are median milliseconds over three calls on Python 3.12.9, pyodbc 5.5.0,
Microsoft ODBC Driver 18.06.0001 and SQL Server 16.0.4335.5.

| Tables in schema | Inspector call | Tables returned | Statements | 2.0.59 ms | 2.1.10 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10 | get_table_names | 10 | 1 | 34.29 | 24.12 |
| 10 | get_multi_columns | 10 | 11 | 274.01 | 311.82 |
| 10 | get_multi_columns | 2 | 4 | 85.27 | 88.81 |
| 10 | get_multi_pk_constraint | 10 | 11 | 823.21 | 316.57 |
| 10 | get_multi_pk_constraint | 2 | 4 | 179.86 | 90.97 |
| 100 | get_table_names | 100 | 1 | 49.52 | 23.09 |
| 100 | get_multi_columns | 100 | 101 | 2890.09 | 3002.70 |
| 100 | get_multi_columns | 2 | 4 | 77.64 | 70.26 |
| 100 | get_multi_pk_constraint | 100 | 101 | 3332.88 | 4317.67 |
| 100 | get_multi_pk_constraint | 2 | 4 | 114.17 | 320.45 |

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
