#!/usr/bin/env python3
"""Warn Claude when a session is running from the protected main checkout.

``policy_paths.resolve`` finds the protected main clone the same way as
``.governance/agent_worktree.py``. When it finds none, the hook stays quiet.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import policy_paths


def _real(path: Path) -> Path:
    return path.expanduser().resolve(strict=False)


def _is_relative_to(path: Path, parent: Path) -> bool:
    path_text = str(_real(path)).casefold()
    parent_text = str(_real(parent)).rstrip(os.sep).casefold()
    return path_text == parent_text or path_text.startswith(parent_text + os.sep)


def _branch(cwd: Path) -> str:
    result = subprocess.run(
        ["git", "-C", str(cwd), "branch", "--show-current"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        return ""
    return result.stdout.strip()


def _resolve_paths(cwd: Path) -> policy_paths.PolicyPaths | None:
    return policy_paths.resolve(cwd)


def warning_for(payload: dict[str, Any]) -> str:
    """Return the startup warning, or an empty string when cwd is compliant."""
    raw_cwd = payload.get("new_cwd") or payload.get("cwd")
    if not isinstance(raw_cwd, str) or not raw_cwd:
        return ""
    cwd = _real(Path(raw_cwd))
    paths = _resolve_paths(cwd)
    if paths is None:
        return ""
    protected = _real(paths.main_clone)
    if not (_is_relative_to(cwd, protected) or _is_relative_to(cwd, paths.worktree_root)):
        return ""
    branch = _branch(cwd)
    main_name = policy_paths.main_branch()
    if _is_relative_to(cwd, protected) or branch == main_name:
        return (
            "Workspace protection: this Claude session is in the protected "
            f"main checkout ({protected}) or on branch '{main_name}'. Do not write files. "
            "Before edits, run `python3 .governance/agent_worktree.py ensure --agent claude <task-name>` "
            f"and cd to the printed worktree under {paths.claude_root}."
        )
    return ""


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
    warning = warning_for(payload)
    if not warning:
        return 0
    event = payload.get("hook_event_name") or "SessionStart"
    sys.stdout.write(
        json.dumps(
            {
                "hookSpecificOutput": {
                    "hookEventName": event,
                    "additionalContext": warning,
                },
                "systemMessage": warning,
            }
        )
        + "\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
