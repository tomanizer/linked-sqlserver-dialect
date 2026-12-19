"""Find the protected main clone and the Claude worktree root for the hooks.

The hooks use the same order as ``.governance/agent_worktree.py``: the
``GOVERNANCE_AGENT_MAIN_CLONE`` and ``GOVERNANCE_AGENT_WORKTREE_ROOT`` environment
variables, then the repository's local Git config, then the worktree that has
``main`` checked out. ``GOVERNANCE_AGENT_CLAUDE_WORKTREE_ROOT`` overrides the
directory for Claude worktrees, which is otherwise ``<worktree root>/claude``.

When none of these finds a protected clone, for example in a cloud agent's
single checkout, ``resolve`` returns ``None`` and the hooks leave the session
alone instead of applying one laptop's paths.

A session can start outside any repository, for example in the home directory or a
scratch directory, and still edit files in the protected clone. For such an edit,
``resolve_for_edit`` looks from the directory of the file being edited, then from the
session directory, then from the hook's own checkout. ``checked_out_on_main``
lets the hook refuse an edit in a repository that has ``main`` checked out when
none of those finds the protected clone.
"""

from __future__ import annotations

import argparse
import importlib.util
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType

REPO_ROOT = Path(__file__).resolve().parents[2]
ENV_CLAUDE_ROOT = "GOVERNANCE_AGENT_CLAUDE_WORKTREE_ROOT"


@dataclass(frozen=True)
class PolicyPaths:
    """Paths that decide where Claude may edit files."""

    main_clone: Path
    worktree_root: Path
    claude_root: Path


def _agent_worktree() -> ModuleType:
    name = "governance_agent_worktree"
    if name in sys.modules:
        return sys.modules[name]
    path = REPO_ROOT / ".governance" / "agent_worktree.py"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    # Dataclasses in the module look themselves up in sys.modules.
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def main_branch() -> str:
    """Return the protected branch name from the overlay config, ``main`` by default."""
    try:
        return str(_agent_worktree().MAIN_BRANCH)
    except (ImportError, OSError, AttributeError):
        return "main"


def resolve(cwd: Path) -> PolicyPaths | None:
    """Return the policy paths seen from ``cwd``, or ``None`` when none are found."""
    try:
        agent_worktree = _agent_worktree()
    except (ImportError, OSError):
        return None
    args = argparse.Namespace(main_clone=None, worktree_root=None)
    try:
        agent_worktree.resolve_policy_paths(args, cwd=cwd)
    except (agent_worktree.AgentWorktreeError, OSError):
        return None
    override = os.environ.get(ENV_CLAUDE_ROOT, "").strip()
    claude_root = Path(override).expanduser() if override else args.worktree_root / "claude"
    return PolicyPaths(
        main_clone=args.main_clone,
        worktree_root=args.worktree_root,
        claude_root=claude_root.resolve(),
    )


def _existing_directory(path: Path) -> Path | None:
    """Return ``path`` or its nearest ancestor that is a directory."""
    candidate = path
    for _ in range(len(path.parts) + 1):
        if candidate.is_dir():
            return candidate
        if candidate.parent == candidate:
            return None
        candidate = candidate.parent
    return None


def _hook_checkouts() -> list[Path]:
    """Return the checkout this hook runs from: ``$CLAUDE_PROJECT_DIR``, then its own files."""
    checkouts: list[Path] = []
    project_dir = os.environ.get("CLAUDE_PROJECT_DIR", "").strip()
    if project_dir:
        checkouts.append(Path(project_dir).expanduser())
    checkouts.append(REPO_ROOT)
    return checkouts


def _covers(paths: PolicyPaths, target: Path) -> bool:
    """Whether ``target`` is in the protected clone or the Claude worktree root."""
    resolved = target.expanduser().resolve(strict=False)
    return any(
        resolved.is_relative_to(root.resolve(strict=False))
        for root in (paths.main_clone, paths.claude_root)
    )


def resolve_for_edit(cwd: Path, target: Path) -> PolicyPaths | None:
    """Return the policy paths for an edit of ``target``, or ``None`` when none are found.

    The directory of the file being edited is tried first, then the session
    directory, ``$CLAUDE_PROJECT_DIR`` and the hook's own checkout. The first
    result whose protected clone or Claude worktree root contains the file wins,
    so a session started in an unrelated repository that also has ``main`` checked
    out cannot edit this repository's protected clone. When no result contains the
    file, the first result found is returned.
    """
    target_directory = _existing_directory(target.parent)
    candidates = [*([target_directory] if target_directory else []), cwd, *_hook_checkouts()]
    first: PolicyPaths | None = None
    for directory in candidates:
        paths = resolve(directory)
        if paths is None:
            continue
        if _covers(paths, target):
            return paths
        first = first or paths
    return first


def checked_out_on_main(target: Path) -> bool:
    """Whether ``target`` is in a repository whose working tree has ``main`` checked out."""
    directory = _existing_directory(target.parent)
    if directory is None:
        return False
    top_level = subprocess.run(
        ["git", "-C", str(directory), "rev-parse", "--show-toplevel"],
        check=False,
        capture_output=True,
        text=True,
    )
    if top_level.returncode != 0:
        return False
    branch = subprocess.run(
        ["git", "-C", top_level.stdout.strip(), "branch", "--show-current"],
        check=False,
        capture_output=True,
        text=True,
    )
    return branch.returncode == 0 and branch.stdout.strip() == main_branch()


def record_event(event: str, **fields: object) -> None:
    """Log a block to the governance event log; never raise."""
    try:
        agent_worktree = _agent_worktree()
        agent_worktree.events.record(event, **fields)
    except Exception:  # noqa: BLE001 - logging must never change a hook's decision
        return
