# 1. Material change policy

## Status

Accepted.

## Context

Some changes alter what users of this project rely on. They need an explicit
decision and a review by someone who did not write them. Most changes do not,
and should not pay for that ceremony.

## Decision

A material change does any of the following:

- Changes the public dialect: the `linked_mssql` dialect names, URL query
  parameters (`linked_server`, `database` and others), `create_engine` options
  or `pk_overrides`.
- Changes which catalog a call reads: the linked server's four-part
  `INFORMATION_SCHEMA`, or the host connection. This covers reflection,
  Inspector existence checks and `Table` autoload.
- Changes the results or errors that callers see for missing, ambiguous or
  inaccessible linked objects, or for unexpected metadata errors.
- Changes how identifiers are validated or how filter values are bound.
- Changes the supported Python or SQLAlchemy versions.
- Changes release, versioning or packaging behaviour, including what the
  sdist or wheel contains.
- Changes these governance controls: the checks, hooks, workflows or review
  rules that gate merges.

A material change needs:

1. **Classification before implementation.** The PR ticks "Material change".
   If the classification is disputed, treat the change as material.
2. **An ADR.** Add a decision record in `.governance/decisions/` or update the
   controlling one, and name it on the PR's `ADR:` line.
3. **An independent review of the exact head commit.** An agent or person who
   wrote none of the change reviews the head commit and returns
   `REVIEWED_SHA: <sha>` and `VERDICT: PASS`. The `independent-reviewer`
   Claude agent does this. It is instructed to edit and push nothing; its
   independence rests on those instructions and on having written none of
   the change. A new push needs a new verdict.

The `review-record` check enforces the tier, the `ADR:` line and the verdict.
It ignores HTML comments. It refuses a description with a comment that is
unclosed, does not start its line, or contains a review record, a verdict or a
ticked box, because quoted markers can enclose visible text. It requires the ADR
file to exist and accepts only a verdict that is exactly `PASS`. It does not compare the ticked tier with the
changed files, and it cannot tell who wrote the record. Those stay with the
reviewer and the person who merges. The check blocks merging only if a branch
ruleset requires it, which is the maintainer's choice.

### Not material

Refactoring, tests, documentation, formatting and performance work are
non-material when observable behaviour stays the same. CI work is non-material
only when it does not change which checks run or what they require. Benchmarks, the SQL
Server sandbox and test fixtures are non-material unless they change what CI
requires. They still need
proportionate checks and normal review.

## Consequences

Review effort follows impact. A readability edit does not authorise a
behaviour change, and a changed contract always carries a written decision.
