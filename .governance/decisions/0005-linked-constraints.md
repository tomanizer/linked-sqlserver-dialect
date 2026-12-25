# Limit linked constraint reflection to what INFORMATION_SCHEMA can prove

## Status

Accepted by the maintainer on 2026-12-25 for foreign keys and indexes: both stay
out for now. Unique constraints are still a proposal. No behaviour changes with
this record.

## Context

Foreign keys, indexes and unique constraints raise `NotImplementedError` for
linked objects, and autoload warns that it omits them. The
[feasibility study](../../docs/constraint-feasibility.md) compared four-part
INFORMATION_SCHEMA results with the remote catalog. No consumer has yet said
which of these they need.

Foreign keys resolved correctly when they referenced a primary key or unique
constraint. A key that references a plain unique index has no visible target
table. If another table in that schema has a constraint with the index's name,
the result is the wrong table with no sign of an error. Indexes do not appear
in INFORMATION_SCHEMA. Unique constraints were complete for every visible table.

## Decision

Defer foreign keys until a consumer needs them and the maintainer accepts the
wrong-table case or approves another metadata source. Exclude indexes. Allow
unique constraints through direct Inspector calls only. Leave autoload, its
warning and the other unsupported calls unchanged.

## Consequences

Callers keep an explicit error in place of incomplete or wrong metadata. Those
who need foreign keys must declare them. Adding unique constraints is a separate
change with its own review, using the acceptance criteria in the study. Reading
remote `sys.*` views would lift most limits, but it changes which catalog the
package depends on and needs its own decision.
