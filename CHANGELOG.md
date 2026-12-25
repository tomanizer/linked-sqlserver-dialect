# Changelog

## 0.4.0 (2026-12-25)

### Migration from 0.3.0

Check each point below that applies to you. **The first three can change results
without an error from this package.**

- **Settings in `connect_args`:** if the URL names a linked server and database,
  0.3.0 ignored `linked_server`, `database` and `schema` in `connect_args`. They now
  win, even if the URL does not set the same one. The engine can then read another
  linked database or schema. An empty or `None` schema now clears the URL's schema,
  so listings cover every visible schema.
- **Which key override applies:** 0.3.0 stored table names in lowercase. 0.4.0 keeps
  your spelling, and an exact match wins. If code changes or deletes a configured entry
  through `engine.dialect._pk_overrides`, it must now use the configured spelling.
  With another spelling the old key can stay in force. Entries added at runtime in
  mixed case, which 0.3.0 ignored, now apply. If the URL and `connect_args`
  both override a table, spell its name the same in both.
- **Hidden key columns:** if the linked login cannot see every column of a key,
  autoload now returns an empty key, where 0.3.0 returned a partial one. ORM mapping
  then fails until you add an override that identifies rows by visible columns.
- **Override columns:** spell every `pk_overrides` column as the linked catalog does.
  Case may differ. Autoload now raises `InvalidRequestError` for an unknown column,
  where 0.3.0 silently shortened the key. An entry without a table or columns raises
  `ValueError`.
- **Incomplete settings:** a linked setting without both `linked_server` and
  `database` now raises `ValueError` at the first connection, even if you only run
  ordinary SQL. `pk_overrides` alone counts as a linked setting.
- **Warnings as errors:** unknown column types and view text of 4,000 characters now
  emit `SAWarning`. Ignore those two if your tests or jobs turn warnings into errors.

To roll back, pin `linked-sqlserver-dialect==0.3.0`. The package stores nothing, so
no data needs converting. **Some settings that work in 0.4.0 fail or are ignored in
0.3.0**, so before rolling back:

- Spell override columns exactly as in the catalog, including case. Otherwise 0.3.0
  silently shortens the key.
- Use lowercase table and schema names in `engine.dialect._pk_overrides`. 0.3.0
  ignores others.
- Put `linked_server`, `database` and `schema` all in the URL or all in
  `connect_args`.
- Do not rely on separate overrides for tables whose names differ only in case. 0.3.0
  applies the last one to both.
- Put the final key in `connect_args` if you override that table there. 0.3.0 restores
  it on every new connection, which undoes changes made at runtime.
- Add an override for any table with a key column that the login cannot see. 0.3.0
  returns a partial key for it.
- Linked server or database names that contain a colon can raise an error.

Still unsupported: foreign keys, indexes, unique and check constraints, identity and
computed column markers, and collation. No external user had tested this version when
it was prepared. See [the pilot report](docs/pilot.md).

### Added

- `SAWarning` for each column whose type is not recognized and becomes
  `NullType`, such as `geography`.
- `SAWarning` when `get_view_definition()` returns text that reached the
  4,000-character limit of INFORMATION_SCHEMA and may be cut off. The text is
  unchanged. **If you turn warnings into errors, both now stop the call.** See
  [how to allow unknown types](README.md#metadata-that-is-hidden-missing-or-cut-off).
- README sections on hidden defaults and other missing metadata, on inserting
  explicit ids with `autoincrement=False`, on constructs targeted at `mssql` and on
  selecting linked rows.

### Fixed

- `Table` and `MetaData` autoload no longer shorten a primary key when one of
  its columns was not reflected. An override column now matches regardless of
  case and takes the catalog spelling. An unknown or ambiguous override column
  raises `InvalidRequestError`, so correct any misspelled `pk_overrides` before
  upgrading. A linked key with a column you cannot see becomes an empty key.
- Editing a returned key no longer changes the configured override.
- Overrides whose table names differ only in case stay separate, and the exact
  spelling wins. `_pk_overrides` keeps the configured spelling instead of
  lowercase. See [the remaining limit](README.md#primary-keys-missing-pks) for
  case-sensitive linked databases.
- `linked_server`, `database` and `schema` in `connect_args` are no longer
  ignored when the URL sets a target. `connect_args` wins for each setting, and
  a target can be split between the two. **Read the migration notes above before
  upgrading.** Look for wrappers that always pass every setting: an
  explicit `None` or empty value now counts too. It clears a `schema` from the
  URL, so reflection covers every visible schema. For the other two it makes the
  target incomplete, which raises. See
  [how settings combine](README.md#how-settings-combine).
- `connect_args` settings apply once per engine, so `dispose()` and new
  connections no longer undo a runtime key override.
- Linked server and database names can contain colons.

### Changed

- `get_multi_columns()` and `get_multi_pk_constraint()` with `filter_names`, and
  `MetaData.reflect()` selections, take two statements for each 100 exact names in
  one schema instead of two for each name. Results, errors and warnings are the
  same. Names in another case, missing names and names that span schemas still
  need their own lookups, plus at most one statement for each 100 names.
- Settings that were silently ignored or garbled now raise. This covers linked
  settings without both `linked_server` and `database` (at the first connection,
  even for ordinary SQL), repeated URL parameters, names that are not strings,
  `pk_overrides` entries without a table or columns, `pk_overrides` values in
  `connect_args` that are not a dict or string (even if empty, such as `[]`), and
  values that a `do_connect` listener changes after the first connection.

### Verification

- CI also tests SQLAlchemy 2.0.0, the oldest supported version, and a linked login
  that is denied access to metadata.

## 0.3.0 (2026-12-24)

### Migration from 0.2.1

- Inspect linked objects with `inspect(engine)`. Single and bulk columns,
  primary keys and existence checks now use the linked catalog. SQLAlchemy
  2.1 also supports `Inspector.has_multi_table()`. DDL and its table
  existence checks use the host.
- Pass an explicit or default schema if names overlap. Ambiguous lookups
  raise `InvalidRequestError` even when a table-only key override exists.
  `MetaData.reflect(only=...)` ignores ambiguous names outside the selection,
  including when no objects are selected.
- Handle `NotImplementedError` on direct requests for unsupported metadata.
  Autoload emits `SAWarning` and returns only columns and best-effort primary
  keys. Omitted constraints and indexes may exist on the linked server.
- View and key queries now propagate unexpected errors. Missing metadata and
  recognized SQL Server permission denials retain best-effort results.
- Full-schema column and primary-key reflection now use a discovery query
  and at most one metadata query per call under normal permissions. A denied
  key query falls back to individual lookups. Name filters retain targeted
  queries. See the [local measurements](docs/benchmarks.md).

### Verification and packaging

- Run linked-server integration tests in CI on SQLAlchemy 2.0 and 2.1.
- Include the test helpers, sandbox and benchmark in the source distribution.
  Source builds require setuptools 77.0.3 or newer for the license metadata.

## 0.2.1 (2025-12-24)

### Changed
- Support Python >= 3.11.

## 0.2.0 (2025-12-24)

### Added
- View reflection:
  - `get_view_names()`
  - `get_view_definition()` (best-effort)
- Primary key handling:
  - `get_pk_constraint()` (best-effort via INFORMATION_SCHEMA)
  - `pk_overrides` to supply PKs when metadata is missing (URL query param or `connect_args`)
- Local devcontainer + Docker Compose sandbox for manual testing (linked server + seeded schema).

## 0.1.0 (2025-12-24)

Initial release.

### Added
- `linked_mssql+pyodbc` dialect for SQL Server linked servers.
- Reflection via `INFORMATION_SCHEMA` (no stored procedure usage):
  - `get_table_names()`
  - `get_columns()`
- Support for passing `linked_server`, `database`, and optional default `schema` via:
  - URL query params
  - `connect_args`
- Unit tests and a tiny end-to-end smoke test script.


