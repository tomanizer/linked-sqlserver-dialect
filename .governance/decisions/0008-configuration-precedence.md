# Apply linked settings once, with connect_args over the URL

## Context

`linked_server`, `database` and `schema` in `connect_args` were dropped when
the URL already set a target, so metadata could come from the wrong catalog. A
target split between the two failed. `connect_args` overrides were applied again on
each DBAPI connection, which undid runtime changes.

The two sources arrive at different times. `create_engine()` gives the dialect
the URL, but passes `connect_args` to it only on each connection. With a custom
`creator` or `pool` it discards them.

## Decision

- Later sources win field by field: the URL, then `connect_args`. A field that
  is present counts, even if empty. An empty `schema` clears the default.
- Apply the URL in `create_connect_args()`. Apply `connect_args` in the first
  `Dialect.connect()` call, under a lock and before contacting the server.
  Configuration is then fixed, even if that connection fails. If validation
  fails, nothing is applied and the next attempt validates again.
- Accept the same values later. Raise `ValueError` for different ones, which
  only a `do_connect` listener or a direct dialect call can supply. An edit
  inside the original `pk_overrides` dict is not read, so reusing that dict for
  another engine cannot break a connected one.
- Half a target cannot be rejected at `create_engine()`, because `connect_args`
  may hold the rest. Raise at the first connection if any linked setting is
  present without both names. When the dialect does not open the connection,
  raise at the first linked reflection.
- Reject repeated URL parameters at `create_engine()`, naming only the parameter.
- Merge overrides per table. Runtime changes to `_pk_overrides` beat both
  sources, including changes made before the first connection. The dialect finds
  those by comparing the dict with what it stored.
- Keep URL and `connect_args` overrides that differ in case as separate entries.
  They can name two tables in a case-sensitive database. The rules in
  [0006](0006-primary-key-overrides.md) choose, so an exact URL spelling beats an
  inexact `connect_args` one. If neither is exact, `connect_args` wins.
- Escape colons in the four-part name for `text()`. Validation is unchanged.

Alternatives: raising on any conflict would break the existing `pk_overrides`
precedence and differ from driver arguments. Folding override names would merge
two real tables. Reading `connect_args` at engine creation would need access to a
private closure in SQLAlchemy.

## Consequences

Engines with conflicting values change to the `connect_args` target. An engine
with an incomplete target now fails even for ordinary SQL.

`connect_args` given together with `creator` or `pool` cannot be detected, nor
can those of an engine whose `do_connect` listener opens the connection without
`dialect.connect()`. Such a listener also sees the raw settings. The README tells
users what to do instead. Before the first connection there is no `connect_args`
override to delete, so an early deletion of one has no effect.
