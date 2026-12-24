# Verify linked reflection against a disposable sandbox

Run from the root of this checkout with Docker Compose and free loopback ports
14331 and 14332. Use only the bundled local SQL Server services. The project
name below isolates this run from the default Compose project. Choose an unused
name and keep the same shell for all commands.

```sh
export COMPOSE_PROJECT_NAME="linked-probe-$$"
docker compose up -d --wait sql1 sql2 &&
docker compose run --rm --no-deps init &&
docker compose run --rm --no-deps init &&
docker compose exec -T sql1 bash -c 'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -b -C -S localhost -U sa' < scripts/check_fixture.sql
```

Both init runs must succeed against the same containers. The last command
connects to sql1, uses HostDb and queries RemoteDb through LS_REMOTE with the
existing read-only login. It prints the columns of the empty probe tables.
Compare the marker columns against this table.

| Object | Marker | Primary key in order |
| --- | --- | --- |
| HostDb.dbo.reflection_probe | host_marker | id |
| RemoteDb.dbo.reflection_probe | remote_marker | tenant_id, id |
| RemoteDb.archive.reflection_probe | archive_marker | id |

The remote dbo key deliberately reverses the declaration order. The check
also requires visibility of dbo.reflection_probe_view on RemoteDb. Missing
or cross-contaminated markers, a missing view or an unexpected remote dbo key order cause a nonzero
exit. Keep live acceptance pending if Docker, the linked provider or either
initialization fails. Inspect the first error before retrying.

For the dialect tests, connect to HostDb on sql1 and configure the linked
server as LS_REMOTE and the remote database as RemoteDb. Set the schema to
dbo or archive to select the corresponding marker. Omit it to exercise
ambiguous table names. The original example_table and example_view remain
available in RemoteDb.dbo.

The live tests also use LS_DENIED, a second linked server whose remote login is
denied key and view metadata. A pair initialized before it was added needs
another `init` run. Do not change the fixture while the tests run: SQL Server can
end a metadata query as a deadlock victim (error 1205).

After recording results, remove only this disposable project in the same shell.

```sh
docker compose -p "${COMPOSE_PROJECT_NAME:?}" down
unset COMPOSE_PROJECT_NAME
```

## GitHub Actions

Pull requests and pushes to main run separate integration jobs for SQLAlchemy
2.0 and 2.1 on Python 3.12. Each job uses a fresh Ubuntu runner with Microsoft
ODBC Driver 18 and the same Compose pair, double initialization and sqlcmd
check shown above. It reads the disposable sql1 password from the container,
masks it and the connection URL, and sets `LINKED_MSSQL_URL` only in the test
process. No repository secrets are needed.

The job runs `python -m pytest -q tests/integration` against HostDb on
127.0.0.1 port 14331 with linked_server=LS_REMOTE and database=RemoteDb.
A setup error, timeout, test failure, empty suite or any skipped integration
test fails the job. Cleanup runs even after failures. The separate unit and
build matrix keeps the default opt-in behavior, so skips there are expected.
