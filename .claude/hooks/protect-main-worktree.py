#!/usr/bin/env python3
"""Block Claude file edits in the protected main checkout.

``policy_paths.resolve`` finds the protected main clone and the Claude worktree
root the same way as ``.governance/agent_worktree.py``, from the edited file's directory,
the session directory or the hook's own checkout. When it finds none, the hook
blocks the edit in a repository that has ``main`` checked out and otherwise, for
example in a cloud checkout, allows it.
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


def _session_cwd(payload: dict[str, Any]) -> Path:
    cwd = payload.get("cwd")
    if isinstance(cwd, str) and cwd:
        return Path(cwd)
    return Path.cwd()


def _resolve_paths(payload: dict[str, Any]) -> policy_paths.PolicyPaths | None:
    target = _tool_path(payload)
    if target is None:
        return None
    return policy_paths.resolve_for_edit(_session_cwd(payload), target)


def _checked_out_on_main(target: Path) -> bool:
    return policy_paths.checked_out_on_main(target)


def _tool_path(payload: dict[str, Any]) -> Path | None:
    tool_input = payload.get("tool_input")
    if not isinstance(tool_input, dict):
        return None
    raw_path = tool_input.get("file_path") or tool_input.get("notebook_path")
    if not isinstance(raw_path, str) or not raw_path:
        return None
    path = Path(raw_path).expanduser()
    if path.is_absolute():
        return path
    return _session_cwd(payload) / path


def _worktree_task_root(path: Path, claude_root: Path) -> Path | None:
    root = _real(claude_root)
    target = _real(path)
    if not _is_relative_to(target, root):
        return None
    try:
        relative = target.relative_to(root)
    except ValueError:
        relative = Path(*target.parts[len(root.parts) :])
    if len(relative.parts) < 2:
        return None
    return root / relative.parts[0]


def _registered_claude_worktree(path: Path, claude_root: Path) -> bool:
    task_root = _worktree_task_root(path, claude_root)
    if task_root is None or not task_root.exists():
        return False
    top_level = subprocess.run(
        ["git", "-C", str(task_root), "rev-parse", "--show-toplevel"],
        check=False,
        capture_output=True,
        text=True,
    )
    if top_level.returncode != 0:
        return False
    if _real(Path(top_level.stdout.strip())) != _real(task_root):
        return False
    branch = subprocess.run(
        ["git", "-C", str(task_root), "branch", "--show-current"],
        check=False,
        capture_output=True,
        text=True,
    )
    return branch.returncode == 0 and branch.stdout.strip().startswith("claude/")


def _decision_for_paths(target: Path, paths: policy_paths.PolicyPaths) -> tuple[bool, str]:
    if _is_relative_to(target, paths.claude_root):
        if _registered_claude_worktree(target, paths.claude_root):
            return True, ""
        return (
            False,
            "Claude may only edit registered worktrees under "
            f"{paths.claude_root}/<task> on a claude/<task> branch. "
            "Run `python3 .governance/agent_worktree.py ensure --agent claude <task-name>` first.",
        )

    if _is_relative_to(target, paths.main_clone):
        return (
            False,
            "Blocked edit in protected main checkout. Do not write under "
            f"{paths.main_clone}. Run `python3 .governance/agent_worktree.py ensure --agent claude <task-name>`, "
            "cd to the printed worktree under "
            f"{paths.claude_root}, and retry there.",
        )

    return True, ""


def decision_for(payload: dict[str, Any]) -> tuple[bool, str]:
    """Return whether the tool call is allowed and the reason.

    The protected clone is looked up from the file's directory, then from the
    session directory, then from the hook's own checkout. When none is found, the
    edit is still refused in a repository that has ``main`` checked out, because
    that working tree is a protected clone.
    """
    target = _tool_path(payload)
    if target is None:
        return True, ""
    paths = _resolve_paths(payload)
    if paths is None:
        if _checked_out_on_main(target):
            return (
                False,
                "Blocked edit in a checkout of branch main, which is a protected clone, "
                "and the protected clone could not be located from this session. "
                "Run `python3 .governance/agent_worktree.py ensure --agent claude <task-name>` from the "
                "repository, cd to the printed worktree, and retry there.",
            )
        return True, ""
    return _decision_for_paths(target, paths)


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
    allowed, reason = decision_for(payload)
    if allowed:
        return 0
    target = _tool_path(payload)
    policy_paths.record_event("claude-edit-block", path=str(target), reason=reason)
    output = {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": reason,
        }
    }
    sys.stdout.write(json.dumps(output) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
