# Warn about lost types and view text, and document the rest

## Context

Linked reflection lost metadata without any sign. Unknown types became `NullType`,
long view definitions stopped at 4,000 characters, and defaults were `None` for a
login without VIEW DEFINITION. Identity, computed columns and collation were
missing. SQLAlchemy's own MSSQL dialect warns about unknown types.

Only some losses are visible in the rows the dialect reads. A type it cannot map
and a text at the limit are. A hidden default looks exactly like no default.

## Decision

- Warn with `SAWarning` for each column that falls back to `NullType`, including a
  missing type name or an unusable length. Start with SQLAlchemy's own wording,
  "Did not recognize type", so that one filter covers both dialects.
- Add the object name. Python's default filter shows a text once per line of code,
  so two tables with the same column would otherwise give one warning.
- Quote names with `repr()`. A CLR type or a column can have any name, including
  line breaks and control characters.
- Point the warning at the first line outside SQLAlchemy and this package. A
  repeat from that line stays hidden by default, as with any Python warning. Keep
  no record of earlier warnings.
- Warn when a view definition has 4,000 or more UTF-16 code units, which is how
  `nvarchar(4000)` counts. A definition of exactly that length also warns, because
  it looks the same as one that was cut off. Return the text unchanged.
- Document hidden defaults, identity, computed columns, collation and constructs
  targeted at `mssql`. A test pins the INSERT with and without
  `autoincrement=False`.

Alternatives: `sqlalchemy.util.warn()` would point at this package, so the default
filter would hide a repeat anywhere in the process. Warning when every default is
`None` would be wrong for most tables. Comparing with the true length needs another
metadata source. `INFORMATION_SCHEMA.COLUMNS` does have `COLLATION_NAME`, but
reading it would change returned types. Forcing `autoincrement=False` would stop
SQLAlchemy from enabling explicit ids on host tables that do have an identity. These need a separate decision.

## Consequences

Code that turns warnings into errors now fails on unknown types and long view
definitions. It can ignore either message. A column that the caller defines or
excludes still warns, as in SQLAlchemy.

If the limit cuts a surrogate pair in half, pyodbc raises `UnicodeDecodeError`
before the dialect sees the text. That is unchanged and documented.
