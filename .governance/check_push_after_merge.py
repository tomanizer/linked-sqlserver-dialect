"""Refuse a push to a branch whose pull request has already merged.

The ``pre-push`` hook runs this script for every branch it pushes. Commits
pushed to a branch after its PR merged reach no PR and never land on the main
branch, while the work looks delivered. When the branch has a merged PR and no
open PR, the push stops and the agent is told to start a new branch.

The script asks GitHub through the ``gh`` command line. When ``gh`` is
missing, unauthenticated, offline or slow, it prints a warning and allows the
push, so offline work is not blocked. Set ``GOVERNANCE_ALLOW_PUSH_AFTER_MERGE=1``
to push to such a branch deliberately; the override is logged.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import events  # noqa: E402

Runner = Callable[[Sequence[str]], str]
OVERRIDE = "GOVERNANCE_ALLOW_PUSH_AFTER_MERGE"


def run_gh(args: Sequence[str]) -> str:
    """Run ``gh`` with ``args`` and return its standard output."""
    result = subprocess.run(
        ["gh", *args],
        check=True,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=20,
    )
    return result.stdout


def merged_pr_without_open_pr(branch: str, run: Runner) -> int | None:
    """Return the newest merged PR number for ``branch`` when it has no open PR."""
    output = run(
        [
            "pr",
            "list",
            "--head",
            branch,
            "--state",
            "all",
            "--limit",
            "20",
            "--json",
            "number,state,isCrossRepository",
        ]
    )
    # ``--head`` matches the branch name only; a fork can use the same name, so
    # keep PRs whose head branch lives in this repository.
    pulls = [pull for pull in json.loads(output) if not pull.get("isCrossRepository", False)]
    if any(pull["state"] == "OPEN" for pull in pulls):
        return None
    merged = [int(pull["number"]) for pull in pulls if pull["state"] == "MERGED"]
    return max(merged) if merged else None


def main(argv: Sequence[str] | None = None, run: Runner = run_gh) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 1:
        print("usage: check_push_after_merge.py <branch>", file=sys.stderr)
        return 2
    branch = args[0]
    if os.environ.get(OVERRIDE) == "1":
        events.record("push-after-merge-override", branch=branch)
        return 0
    try:
        number = merged_pr_without_open_pr(branch, run)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError) as error:
        print(
            f"warning: could not check whether {branch} already has a merged PR ({error}); "
            "push allowed.",
            file=sys.stderr,
        )
        return 0
    if number is None:
        return 0
    events.record("push-after-merge-block", branch=branch, pr=number)
    print(
        f"error: PR #{number} from {branch} has already merged, and no open PR uses this "
        "branch. Commits pushed now would not reach main. Start a new branch from "
        f"the main branch for further work, or set {OVERRIDE}=1 to push deliberately.",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
