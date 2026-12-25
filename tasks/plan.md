# Linked reflection roadmap

Use [GitHub Issues](https://github.com/tomanizer/linked-sqlserver-dialect/issues)
for live status and [the coordinator guide](kickoff.md) to resume a run.
The [initial briefs](todo.md) record the first milestone.

## What to preserve

The 0.3 work established linked Inspector reads, schema disambiguation,
best-effort keys and partial autoload. The [reflection matrix](../docs/reflection-matrix.md)
records the checks against colliding host and linked objects. Ordinary SQL
and DDL, including checkfirst, must still use the host. The live fixture
must distinguish host and remote markers and verify ordered composite keys.
An unsupported lookup must never fall back to the host catalog.

## The 0.4 programme

Version 0.3.0 was published on 2026-12-24. Its scope is recorded in the
[changelog](../CHANGELOG.md) and in issues
[#27](https://github.com/tomanizer/linked-sqlserver-dialect/issues/27),
[#29](https://github.com/tomanizer/linked-sqlserver-dialect/issues/29) and
[#30](https://github.com/tomanizer/linked-sqlserver-dialect/issues/30). The
[pilot report](../docs/pilot.md) and an independent audit set the order below.
Work is tracked in the
[0.4.0 milestone](https://github.com/tomanizer/linked-sqlserver-dialect/milestone/1).
Items 1 to 5 are merged, and filtered lookups are batched
([#51](https://github.com/tomanizer/linked-sqlserver-dialect/issues/51)). Item 6 has a
[feasibility report](../docs/constraint-feasibility.md) and no implementation.
[Version 0.4.0](https://github.com/tomanizer/linked-sqlserver-dialect/releases/tag/v0.4.0)
was published on 2026-12-25 from commit `ead3dc4`
([#57](https://github.com/tomanizer/linked-sqlserver-dialect/issues/57)).

1. **Complete keys** ([#39](https://github.com/tomanizer/linked-sqlserver-dialect/issues/39)).
   An override must never leave a partial key or change through a returned result.
2. **Predictable configuration** ([#40](https://github.com/tomanizer/linked-sqlserver-dialect/issues/40)).
   URL and `connect_args` settings must combine by a stated rule, once per engine.
3. **Bounded filtered lookups** ([#35](https://github.com/tomanizer/linked-sqlserver-dialect/issues/35)).
   Measure first. Implement in a separate issue only if collation, requested
   spelling, ambiguity errors and parameter limits can be preserved.
4. **Visible limits** ([#41](https://github.com/tomanizer/linked-sqlserver-dialect/issues/41)).
   Warn about or document metadata that is hidden, cut off or not recognized.
5. **Engineering controls** ([#42](https://github.com/tomanizer/linked-sqlserver-dialect/issues/42),
   [#43](https://github.com/tomanizer/linked-sqlserver-dialect/issues/43)). Close
   gaps in the review check and worktree tool. Test the oldest supported
   SQLAlchemy and real permission denials.
6. **Foreign keys and indexes** ([#36](https://github.com/tomanizer/linked-sqlserver-dialect/issues/36)).
   Decide each separately from evidence. Neither is a condition for 0.4.
   Keep the unsupported contract until the maintainer approves a change.
7. **Prepare a candidate** from the reviewed, green merged commit. Follow
   [the release checks](kickoff.md#release-checks). Publication is a distinct
   maintainer decision.

Changes to `linked_sqlserver_dialect/base.py` run one at a time.

## Open maintainer decisions

- Whether to add unique constraints for direct Inspector calls. Foreign keys and
  indexes stay out for now, see
  [ADR 0005](../.governance/decisions/0005-linked-constraints.md).

The maintainer approved Trusted Publishing and required checks on 2026-12-25. Setup
is tracked in [#56](https://github.com/tomanizer/linked-sqlserver-dialect/issues/56).
No pilot results from a real consumer have been recorded for 0.3.0 or 0.4.0.

## GitHub operating model

Start with the [coordinator kickoff and resume instructions](kickoff.md).

Use Issues for scope and status, PRs for evidence and CI for repeatable checks.
Start with two workers and one coordinator. A saved issue filter is sufficient.
Keep a single writer for queue state, especially when workers share a login.

| Label | Who moves it and when |
| --- | --- |
| agent:backlog | Coordinator records new or dependent work |
| agent:ready | Coordinator verifies criteria, merged dependencies and file ownership |
| agent:active | Coordinator records run ID, assigned worker, base SHA and branch before dispatch |
| agent:blocked | Coordinator records failed check or decision, next owner and resume condition |
| agent:review | Coordinator links the PR and hands evidence to an independent reviewer |

Use exactly one state label per open task. Close on merge. Reconcile runs
and PRs before every dispatch. Assign at most two independent implementations
with disjoint files. After two failed attempts at the same check, attach
sanitized evidence, mark the issue blocked and record the next action.
Inspect a missing worker's branch, last commit and PR before reassignment.
Keep release credentials away from workers and PR code.
