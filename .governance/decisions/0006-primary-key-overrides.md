# Reject primary key overrides that do not match the linked columns

## Context

SQLAlchemy skips a key column that is not among the reflected columns. A
misspelled override column therefore left a shorter key, and an ORM class
mapped from it could load or delete the wrong rows. Overrides also returned
the configured list itself, and lost the spelling that separates `dbo.item`
from `dbo.Item` on a case-sensitive linked database.

## Decision

Check keys in the linked Inspector's reflection hook. `Table` and `MetaData`
both use it, it holds the columns and keys together, and it runs before
SQLAlchemy applies `include_columns` and `exclude_columns`.

- An override column matches exactly, or else through a unique
  case-insensitive match that takes the catalog spelling. Anything else raises
  `InvalidRequestError` naming the table and column. So do two spellings that
  match one column.
- A catalog key naming an unreflected column becomes an empty key, like a key
  containing a `NULL` column name. The user cannot correct it, so it is not an error.
- Mark override keys with a private `dict` subclass. An unnamed catalog key has
  the same contents, and a marker entry would change the public result.
- A bad override on a selected table fails the whole `MetaData.reflect()` call
  before any table is added. SQLAlchemy could instead skip the table with a
  warning (`UnreflectableTableError`), but a missing table is easy to overlook
  and the configuration needs correcting either way. Ignore overrides for
  unselected tables. If no columns are visible, keep `NoSuchTableError`.
- Direct Inspector key calls stay unchecked. A check would add a query.
- Return a new list for every override result.

Keep the configured spelling of override names. A schema-qualified override
still beats a table-only one. Within a level, prefer the exact table spelling,
then the exact schema spelling, then the last entry. If one schema is seen to
hold both spellings, an override for one never applies to the other.

## Consequences

Users with a wrong override column see an error in place of a wrong key.
Statement counts do not change, except that a table which no longer borrows
another table's override needs a query for its own key.

A lookup that reads only `dbo.Item` cannot know that `dbo.item` exists. It
still applies an override meant for `dbo.item`, so `Table` autoload can differ
from a full `MetaData.reflect()`. Exact overrides for both tables avoid this.
Detecting it for a single table would need another query for each lookup. A
`MetaData.reflect()` call that selects only one of the two tables has the same
limit. There SQLAlchemy has already listed both, but the dialect compares only
the selected names.

A runtime entry whose spelling differs from a configured one is now a second
entry rather than a replacement. The same holds for URL and `connect_args`
entries. This check relies on SQLAlchemy's private reflection hook and its
result object. Run the public override tests on dependency upgrades.
