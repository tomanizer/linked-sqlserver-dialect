# Proposed 0.3 milestone — reliable linked reflection

A caller inspecting a linked table should get its remote metadata or a clear
error, even when the host has a different table with the same name. Prove this
for the supported SQLAlchemy versions before adding indexes, foreign keys or ORM
features. Ordinary SELECT and DDL routing remain outside this milestone.

## Why now

The package accepts SQLAlchemy >=2.0. On the audited 2.1.10 installation,
MSDialect supplies get_multi_columns, get_multi_pk_constraint and has_table.
The first two have their own fetch paths. Passing tests of LinkedMSDialect's
single-object methods do not establish what Inspector or Table autoload will do.
Also, omitting schema currently drops TABLE_SCHEMA filters. Duplicate names can
mix columns or keys. Broad exception handlers can conceal unrelated failures.

## Sequence and decision points

1. Land the pending local cleanup and workflow through review. Record the merged
   base SHA. Use [A and B](todo.md) to measure client behavior and prepare a
   database fixture independently.
2. Review the evidence. Recommended policy for C is to preserve unique matches,
   reject ambiguous single-object lookups and require an explicit schema to
   disambiguate. Keep listing behavior compatible. Decide how missing objects
   and inaccessible metadata should appear before approving changed behavior.
3. Implement C, D and E serially because they share base.py. If A reveals
   host reads, prioritize a failing regression and a targeted fix before a
   release. Do not silently cap dependencies or claim full autoload support.
4. Run F against both SQLAlchemy lines. Release only with verified remote
   results, documented limitations and explicit maintainer approval. Defer
   performance work until query counts have been measured.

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

Use exactly one state label per open task. Close on merge. Public submissions
start untrusted. Only a maintainer or trusted coordinator can authorize dispatch.
At each dispatch cycle reconcile active runs and PRs first. Dispatch ready
tasks in A–F order up to two active implementations with disjoint file sets.
After two failed attempts at the same check, attach sanitized logs and block.
If a run disappears, inspect its branch, PR and last commit before reassigning.
Rebase or restart from the merged dependency when needed. Remove only merged,
clean worktrees after verifying there are no unique changes.

## Controls to enable before unattended execution

- Protect main against direct pushes, force pushes and deletion. Require PRs
  and the actual passing CI job names observed on a trial PR. Keep merge
  authority with the maintainer. For a solo maintainer, check who can approve
  bot-authored PRs before requiring a separate GitHub approval.
- Give workers branch and PR access only where available. Keep settings,
  release tokens and queue administration separate. Never provide repository
  secrets to untrusted PR code. Review workflow changes manually.
- Start with manual dispatch using the brief below. Labels alone launch no
  workers. After two successful handoffs, consider a scheduled coordinator
  with serialized runs, a cost limit and a pause switch. Disable new dispatch
  if the baseline fails or the coordinator cannot confirm current ownership.

## Dispatch brief

> Work on issue #NUMBER as RUN_ID at BASE_SHA. Follow AGENTS.md and the assigned
> file boundaries. Reproduce, implement and verify each criterion. Return the
> commit, test evidence, skipped checks and remaining risks. Publication scope
> is LOCAL_ONLY unless separately granted. Stop before merge or release.
