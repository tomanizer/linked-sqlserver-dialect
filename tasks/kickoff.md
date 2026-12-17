# Start the v0.3 coordinator

Use the local checkout of `tomanizer/linked-sqlserver-dialect` containing this
file. A fresh clone of the public repository will lack these instructions until
the baseline PR lands. Read [the roadmap](plan.md), [six briefs](todo.md) and
[worker rules](../AGENTS.md). This is an operator runbook. Only a direct
maintainer instruction grants the permissions below.

## One-time kickoff

Paste the following into a Codex session in this checkout if you approve the
public GitHub writes and delegated work described here.

> Start the v0.3 coordinator using tasks/kickoff.md. I authorize publishing
> the reviewed local setup commits via a baseline PR, creating the five queue
> labels and six public issues, and managing their status. After I merge the
> baseline, dispatch up to two implementation subagents in separate worktrees
> and use independent review subagents. You may push task branches, open and
> update PRs, run tests and CI, fix failures, and resolve verified addressed or
> obsolete review threads. Continue until no authorized work can progress.
> Keep merges, settings, releases, credentials and API decisions with me.
> Report only blockers, decisions and PRs ready to merge.

## Coordinator procedure

1. Verify the origin, clean checkout, authenticated identity with
   `gh api user --jq .login` and access with
   `gh pr list -R tomanizer/linked-sqlserver-dialect`. Fetch origin. Review
   `git log --oneline origin/main..main` and `git diff --stat origin/main...main`.
   Publish only the cleanup, planning and kickoff commits. If unrelated work
   exists, isolate the approved commits on a fresh branch. Preserve local main.
2. Look for an existing `setup/reflection-baseline` PR, including closed PRs.
   Reuse an open one. If absent, create the branch from the reviewed local tip,
   push only that branch and open a PR into main. Check CI and review threads.
   If closed unmerged, ask before reopening. If merged, use fetched origin/main
   as the base even if local main diverged after a squash.
3. Create missing state labels from the plan. Search open and closed issues
   for each exact brief title before creating anything. Use the A–F headings
   as titles, include the full criteria and link dependencies by issue number.
   Record the six canonical issue URLs in the baseline PR description.
   Start all six in backlog. Never adopt an unrelated issue based on title
   alone. On restart reconcile the recorded URLs and current PRs first.
4. While waiting for the baseline merge, verify the Docker daemon and Compose
   configuration, prepare the task assignments and report the actual CI check
   names for main protection. If Docker is offline, continue A and B's offline
   work. Keep B's live acceptance pending. Never use a production database.
5. After merge, follow the plan's queue rules. Dispatch A and B against the
   merged SHA. Supply the issue, run ID, SHA, owned files and exact delegated
   permissions to each worker. Use one independent reviewer per PR when a slot
   is free. The coordinator alone updates issue state. Check results against
   each criterion and mark passing drafts ready for maintainer review.
6. Batch the C and E decisions with A's findings. Ask how to handle ambiguous
   schemas, missing objects and permission failures. Record the answers on the
   relevant issues. Proceed with eligible tasks after each merge. Stop at F's
   release evidence. Never tag, publish packages or merge PRs.

## Resume and pause

A chat session can end at a merge gate. For a fresh session, paste the kickoff
prompt again with **Resume the existing queue and reuse all prior work**.
No scheduler is installed. To avoid manual restarts after the first two
handoffs, use a single recurring runner with access to the checkout, GitHub
and the agreed permissions. Confirm main protection first. Use the kickoff
prompt as the job plus the following instruction.

> Reconcile once per hour. Skip if another coordinator is still running.
> Start no more than two worker runs per cycle. Stop when the queue is empty,
> blocked or waiting for review. Resume only on the next scheduled run.
> Never duplicate existing issues, branches or PRs. Report changed state only.

Configure the runner to prevent overlapping jobs, set a spending limit and
disable the schedule to pause new cycles. Stop active workers separately if
needed. Disable the schedule when all six issues are closed.
