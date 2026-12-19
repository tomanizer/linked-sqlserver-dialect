# Agent Worktree Policy

This repository uses the governance overlay. The overlay keeps the clone that
has the main branch checked out as a **protected main clone**. Agents never
edit, commit or push there. Each task gets its own worktree and branch.

## Layout

```text
<repo>/                                  protected main clone, always on main
<repo>-worktrees/<agent>/<task>/         one worktree per task
                                         branch <agent>/<task>
```

Change the root with `git config governance.agentWorktreeRoot <path>` or
`GOVERNANCE_AGENT_WORKTREE_ROOT`. Change the protected clone with
`governance.agentMainClone` or `GOVERNANCE_AGENT_MAIN_CLONE`. The main branch
and remote names are set in `.governance/config.json`.

## One-time setup per clone

```sh
python3 .governance/agent_worktree.py install-hooks
python3 .governance/agent_worktree.py doctor
```

`install-hooks` sets `core.hooksPath` to `.githooks`, `pull.ff` to `only` and
`fetch.prune` to `true` for this clone.

## Required workflow

1. Create or reuse the task's worktree from anywhere in the repository:

   ```sh
   python3 .governance/agent_worktree.py ensure --agent <agent> <task>
   ```

   A new branch starts from the remote main branch after a fast-forward of
   the protected clone. Pass `--base <commit>` to start from an agreed commit
   instead. An existing branch is reused only when it contains that base.
2. `cd` to the path on the printed `next: cd …` line before you write any
   file. It is absolute, so it works wherever you ran `ensure`.
3. Commit and push only the task branch, then open a pull request.
4. Start a new task, not new commits, once the task's pull request has merged.

Claude Code sessions use agent `claude`. The `WorktreeCreate` hook routes
Claude's own worktree creation through the same tool.

## Guardrails

| Where | What it refuses |
|---|---|
| `pre-commit` | A commit in the protected clone, on the main branch, on a detached head, or in a worktree outside `<root>/<agent>/<task>` |
| `pre-push` | The same, plus a push to or from the main branch, and a push to a branch whose pull request already merged with no open PR |
| Claude `PreToolUse` | A file edit in the protected clone, or under `<root>/claude/` outside a registered `claude/<task>` worktree |
| Claude `SessionStart` / `CwdChanged` | Nothing. It warns when the session sits in the protected clone or on the main branch. |
| `review-record` workflow | A PR that ticks no risk tier, or a material PR without an ADR and a passing independent review of its head commit |

Each block, and each deliberate override, is appended to
`governance-events.log` in the clone's Git directory, which is never committed.
`python3 .governance/events.py report` summarises it.

## Exceptions

- Set `GOVERNANCE_ALLOW_PUSH_AFTER_MERGE=1` to push to a merged branch
  deliberately. The override is logged.
- `git commit --no-verify` and `git push --no-verify` skip the hooks and are
  **not** logged. Say in the PR when you used them.
- Where no protected clone can be found, for example in a single cloud
  checkout, the Claude hooks stay quiet. The Git hooks refuse every commit and
  push until a protected clone is found: check out the main branch in one
  worktree, or set `governance.agentMainClone` or
  `GOVERNANCE_AGENT_MAIN_CLONE`.
