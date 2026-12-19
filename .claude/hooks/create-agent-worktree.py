#!/usr/bin/env python3
"""Route Claude isolated worktrees through the repository worktree helper.

``policy_paths.resolve`` finds the protected main clone and the worktree root
the same way as ``.governance/agent_worktree.py``. When it finds none, the hook
explains how to configure them and exits with status 1.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import policy_paths


def slugify(value: str) -> str:
    slug = re.sub(r"[^a-zA-Z0-9._-]+", "-", value.strip().lower()).strip("-._")
    return slug or "claude-session"


def _registered_worktree(main_clone: Path, path: Path) -> bool:
    result = subprocess.run(
        ["git", "-C", str(main_clone), "worktree", "list", "--porcelain"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        return False
    needle = f"worktree {path.expanduser().resolve(strict=False)}"
    return needle in result.stdout.splitlines()


def _requested_task(payload: dict[str, Any]) -> str:
    for key in ("name", "task", "session_title", "agent_type"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return slugify(value)
    session_id = payload.get("session_id")
    if isinstance(session_id, str) and session_id.strip():
        return slugify(session_id[:12])
    return "claude-session"


def _resolve_paths(payload: dict[str, Any]) -> policy_paths.PolicyPaths | None:
    cwd = payload.get("cwd")
    return policy_paths.resolve(Path(cwd) if isinstance(cwd, str) and cwd else Path.cwd())


def _load_payload() -> dict[str, Any] | None:
    try:
        payload = json.load(sys.stdin)
    except ValueError:
        sys.stderr.write("Error: Invalid JSON payload on stdin\n")
        return None
    if not isinstance(payload, dict):
        sys.stderr.write("Error: Invalid JSON payload on stdin\n")
        return None
    return payload


def main() -> int:
    payload = _load_payload()
    if payload is None:
        return 1
    paths = _resolve_paths(payload)
    if paths is None:
        sys.stderr.write(
            "Cannot create a Claude worktree: the protected main clone was not found. "
            "Run Claude from a checkout of this repository, or set GOVERNANCE_AGENT_MAIN_CLONE "
            "(or `git config governance.agentMainClone`) and GOVERNANCE_AGENT_WORKTREE_ROOT.\n"
        )
        return 1
    task = _requested_task(payload)
    target = paths.worktree_root / "claude" / task

    if target.exists():
        if _registered_worktree(paths.main_clone, target):
            sys.stdout.write(str(target.expanduser().resolve(strict=False)) + "\n")
            return 0
        sys.stderr.write(f"refusing to use existing non-worktree path: {target}\n")
        return 1

    command = [
        sys.executable,
        ".governance/agent_worktree.py",
        "--main-clone",
        str(paths.main_clone),
        "--worktree-root",
        str(paths.worktree_root),
        "new",
        "--agent",
        "claude",
        "--no-sync",
        task,
    ]
    result = subprocess.run(
        command,
        cwd=paths.main_clone,
        check=False,
        capture_output=True,
        text=True,
    )
    if result.stdout:
        sys.stderr.write(result.stdout)
    if result.stderr:
        sys.stderr.write(result.stderr)
    if result.returncode != 0:
        return result.returncode

    sys.stdout.write(str(target.expanduser().resolve(strict=False)) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
