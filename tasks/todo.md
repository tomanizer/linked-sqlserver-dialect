# Historical 0.3 issue briefs

Track status and subsequent changes on GitHub. All tasks include the AGENTS.md checks.

## A — Trace public reflection calls on SQLAlchemy 2.0 and 2.1

[Issue #4](https://github.com/tomanizer/linked-sqlserver-dialect/issues/4)

**Dependencies** None after the reviewed baseline. **Files** tests/test_public_reflection.py,
.github/workflows/ci.yml, docs/reflection-matrix.md.

- [ ] Exercise Inspector single and bulk columns, primary keys, has_table and
  Table autoload using a recording connection with different host and remote
  metadata. Distinguish connection initialization from object lookup.
- [ ] Record which calls return remote, host, unsupported or missing data on
  each line. Include a PK override. Keep production code unchanged.
- [ ] Run the focused file under 'SQLAlchemy>=2.0,<2.1' and 'SQLAlchemy>=2.1,<2.2'
  in separate environments. Keep existing Python coverage. Document any
  failures with a reproducer and explicit follow-up. Never assert host data
  as the correct result or blanket-skip a failing matrix job.

## B — Build a collision fixture for the isolated sandbox

[Issue #5](https://github.com/tomanizer/linked-sqlserver-dialect/issues/5)

**Dependencies** None after the reviewed baseline. **Files** mssql/primary.sql,
mssql/remote.sql, scripts/check_fixture.sql, docs/sandbox.md.

- [ ] Seed a dedicated host test database and remote tables of the same name
  with distinct marker columns. Add a second remote schema, composite key and
  view. Preserve existing examples and read-only access.
- [ ] Run initialization twice on a disposable sandbox. Verify with sqlcmd -b
  against sql1 that local and four-part queries return different markers and
  both remote schemas are visible. Document exact commands. Block live
  acceptance if Docker or the provider is unavailable.

## C — Prevent ambiguous single-object metadata

[Issue #6](https://github.com/tomanizer/linked-sqlserver-dialect/issues/6)

**Dependencies** A and maintainer approval of schema semantics.
**Files** linked_sqlserver_dialect/base.py, tests/test_schema_resolution.py, README.md.

- [ ] Cover explicit schema, configured default, omitted unique, missing and
  duplicated names for columns, view definitions and keys. Preserve explicit
  schema precedence and document PK override precedence.
- [ ] Ensure ambiguous results cannot combine schemas or silently select the
  first definition. Test the agreed exception and bound filter values.
- [ ] Run pytest -q tests/test_schema_resolution.py and A's public path tests.

## D — Keep supported bulk and existence lookups on the linked database

[Issue #7](https://github.com/tomanizer/linked-sqlserver-dialect/issues/7)

**Dependencies** A and C. **Files** linked_sqlserver_dialect/base.py,
tests/test_public_reflection.py, docs/reflection-matrix.md.

- [ ] Fix confirmed routing gaps from A for bulk columns, bulk PKs and has_table.
  Preserve filters, schema keys, key ordering, overrides and missing results.
- [ ] Assert no host object lookup for supported paths on both SQLAlchemy lines.
  For additional autoload paths record limitations and open separate briefs
  before expanding scope.
- [ ] Repeat A's matrix and compare the before and after traces.

## E — Separate missing metadata from failed queries

[Issue #8](https://github.com/tomanizer/linked-sqlserver-dialect/issues/8)

**Dependencies** D and maintainer agreement on fallback behavior.
**Files** linked_sqlserver_dialect/base.py, tests/test_metadata_errors.py, README.md.

- [ ] Specify expected permission, missing row and NULL outcomes for views and
  keys. Preserve documented best-effort behavior for agreed cases.
- [ ] Simulate connection failure, malformed results and programming errors.
  Verify unexpected errors propagate without exposing credentials in new logs.
- [ ] Run pytest -q tests/test_metadata_errors.py against both dependency lines.

## F — Verify release behavior against the sandbox

[Issue #9](https://github.com/tomanizer/linked-sqlserver-dialect/issues/9)

**Dependencies** B, D and E. **Files** scripts/smoke_test.py,
tests/integration/test_linked_reflection.py, README.md, CHANGELOG.md.

- [ ] Add an opt-in integration check against B. Assert remote markers,
  composite PK order, views, override behavior and schema ambiguity. Fail
  explicitly when a requested live run cannot connect.
- [ ] Run the integration file with LINKED_MSSQL_URL set for each dependency
  line. Record versions and sanitized results. Confirm ordinary pytest works
  without a database and document supported paths and remaining limitations.
- [ ] Build wheel and sdist and run twine check --strict on both. Hand off
  release evidence without tagging or publishing.
