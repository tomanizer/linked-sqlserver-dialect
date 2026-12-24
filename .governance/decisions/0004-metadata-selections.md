# Preserve MetaData selections during linked reflection

## Context

SQLAlchemy decides which names to load before it requests a metadata batch.
It can omit a large selection from the bulk calls. An empty filter also has
different meanings for MetaData and direct Inspector calls. Both cases could
cause an excluded name shared by two schemas to raise an ambiguity error.

## Decision

Retain the names chosen from the catalog inventory at the existing linked
Inspector hook. Consult them only within the marked autoload batch. Return
no objects for an empty selection. Filter discovery results before testing
for duplicate names so excluded objects cannot affect the returned metadata.
Keep ambiguity errors for selected objects, direct Inspector empty-filter
behaviour, bound targeted queries and full-catalog batching.

## Consequences

The selected names require memory proportional to the selection. SQLAlchemy
can still request a broad metadata read, but only matching objects enter the
results. This relies on the private reflection hook forwarding the inventory
and selection. Exercise the public selection tests on dependency upgrades.
