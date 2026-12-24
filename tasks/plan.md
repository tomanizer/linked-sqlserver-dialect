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

## Next release

1. **Bound full-schema costs** ([#27](https://github.com/tomanizer/linked-sqlserver-dialect/issues/27)).
   The [benchmark](../docs/benchmarks.md) baseline was 101 host statements
   per unfiltered column or primary key call for 100 tables. Target at most
   two per call at 10 and 100 tables on both SQLAlchemy lines. Preserve
   schema handling, collation, overrides and error behaviour. Track statement
   counts separately from timings.
2. **Exercise the installed package** ([#29](https://github.com/tomanizer/linked-sqlserver-dialect/issues/29)).
   In CI load the dialect by its entry point from a built wheel outside the
   checkout. Require the live suite to run without skips on both lines.
   This work can proceed independently of the query changes.
3. **Preserve explicit selections** ([#30](https://github.com/tomanizer/linked-sqlserver-dialect/issues/30)).
   After #27, cover empty and large MetaData selections in the presence of
   excluded duplicate names. Require an error for a selected ambiguous name.
   Recheck private reflection hooks when upgrading SQLAlchemy.
4. **Prepare a candidate** from the reviewed, green merged commit. Follow
   [the release checks](kickoff.md#release-checks). Confirm the unpublished
   version is still available. Keep previously reviewed artifacts separate.
   Publication is a distinct maintainer decision.

## After the pilot

- Measure filtered lookups with large selections. Consider bounded batches
  only if server-side collation, requested spelling, ordering and parameter
  limits can be preserved. Compare metadata with single-object calls.
- Before extending autoload, test whether four-part INFORMATION_SCHEMA can
  describe foreign keys including composite order and referenced schemas
  under limited permissions. Evaluate index coverage separately. Require
  evidence for each feature before changing the unsupported contract. If a
  different metadata source is necessary, bring that decision to the maintainer.
- Review installation failures, unexpected warnings, host reads and query
  counts with a consenting pilot user before broader adoption. Evaluate
  Trusted Publishing separately with a maintainer-approved permissions plan.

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
