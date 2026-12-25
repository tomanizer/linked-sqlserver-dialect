# Read filtered columns and keys in batches

## Context

`get_multi_columns()` and `get_multi_pk_constraint()` used two statements for each
filtered name, so 100 names took 200. `MetaData.reflect()` passes its selection as a
filter and had the same cost. See [the benchmark](../../docs/benchmarks.md).

A batch must not change any result. A targeted lookup compares names on the server
and raises if a name matches two objects. Batched rows have to be assigned to names
in Python, which does not know the server's comparison. That comparison can also be
looser than the catalog's own, for example on a linked server with
`use remote collation` off. `cafe` and `café` can then be two tables that one lookup
finds together.

## Decision

- Discover two or more names in one statement for each chunk of up to 100 bound
  names, in the effective schema. Read metadata for the safe names in one more.
- Let the server say which names it treats as equal. Discovery also selects
  `COUNT(*) OVER (PARTITION BY TABLE_SCHEMA, TABLE_NAME)`. A name is safe if a row has
  exactly that spelling and its count is 1.
- Count tables and views together, whatever kind was requested. A targeted column
  read cannot tell a table from a similarly named view in the same schema.
- If matching objects of the requested kind are in more than one schema, no name is safe.
- Look up every other name as before, including missing names and other spellings.
  A single name sends the same SQL as before.
- Read a batch from the one discovered schema. Keep only rows with the discovered
  schema and the exact name.
- If a batched statement is denied, start again with targeted lookups. They decide
  what the denial means. Other errors propagate.
- `MetaData` takes the same path. Its names come from the catalog, but the dialect
  does not rely on that. The rules for overrides and selections in
  [0004](0004-metadata-selections.md) and [0006](0006-primary-key-overrides.md) stay.

The count is reliable because `PARTITION BY` and `=` use the same collation, that of
the column. On SQL Server 2022 they agreed for 38 difficult names in 159 collations,
including final spaces, width, kana, `ß` and emoji. SQL Server normally
filters names on the linked server and counts them on the host. If the filter uses the
catalog's own collation, two names in one schema cannot be equal.

Alternatives:

- Comparing names in Python. Lowercasing misses accents. Even a rule limited to ASCII
  names fails, because Hungarian collations treat `asszony` and `aszszony` as equal.
  Any safe rule would also give up batching for names such as `Übersicht`.
- `CASE` or a join to number the requested names. SQL Server rejected a `CASE` with 12
  branches on the sandbox's linked server, and a join to host data can fetch the whole
  catalog view.
- One `UNION ALL` branch for each name. It keeps the exact semantics but still costs
  one remote lookup for each name.

## Consequences

Names that match exactly in one schema take two statements for each chunk. Other
names cost at most one more discovery statement for each chunk than before. A denied
key read costs up to one more for each chunk read.

This replaces the rule in [0002](0002-bulk-metadata.md) that name filters use targeted
reads. Existence checks stay targeted.

A linked server marked `collation compatible` when it is not, and with
`use remote collation` off, could compare in one place and count in the other. Every
batched row would still have the exact schema and name, but an ambiguity error could
be missed. SQL Server documents wrong results for that setting.
