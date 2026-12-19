"""Record what the governance controls blocked or let through, for later review.

Each block and each deliberate override appends one JSON line to
``governance-events.log`` in the repository's common Git directory, so every
worktree of a clone writes to the same file and nothing is committed. Recording
never fails the caller: a log that cannot be written is skipped silently.

Run ``python3 .governance/events.py <event> [key=value ...]`` from a shell hook,
and ``python3 .governance/events.py report`` to summarise the log.
"""

from __future__ import annotations

import datetime
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

LOG_NAME = "governance-events.log"
ENV_LOG = "GOVERNANCE_EVENT_LOG"


def log_path(cwd: Path | None = None) -> Path | None:
    """Return the log file of the repository containing ``cwd``, or ``None`` outside one.

    ``GOVERNANCE_EVENT_LOG`` names another file instead.
    """
    override = os.environ.get(ENV_LOG, "").strip()
    if override:
        return Path(override).expanduser()
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
            cwd=cwd,
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0 or not result.stdout.strip():
        return None
    return Path(result.stdout.strip()) / LOG_NAME


def record(event: str, cwd: Path | None = None, **fields: Any) -> None:
    """Append ``event`` with ``fields`` to the log; never raise."""
    try:
        path = log_path(cwd)
        if path is None:
            return
        entry = {
            "time": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "event": event,
            **fields,
        }
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, sort_keys=True) + "\n")
    except Exception:  # noqa: BLE001 - logging must never block the control it records
        return


def read(path: Path) -> list[dict[str, Any]]:
    """Return the log's entries, skipping lines that are not JSON objects."""
    entries: list[dict[str, Any]] = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return entries
    for line in lines:
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict):
            entries.append(entry)
    return entries


def report(entries: list[dict[str, Any]]) -> str:
    """Return a count of entries per event, with the first and last time seen."""
    if not entries:
        return "no governance events recorded"
    counts: dict[str, int] = {}
    for entry in entries:
        name = str(entry.get("event", "?"))
        counts[name] = counts.get(name, 0) + 1
    times = sorted(str(entry.get("time", "")) for entry in entries if entry.get("time"))
    lines = [f"{len(entries)} events from {times[0] if times else '?'} to {times[-1] if times else '?'}"]
    lines += [f"{count:5d}  {name}" for name, count in sorted(counts.items())]
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    if not argv:
        print("usage: events.py <event> [key=value ...] | events.py report", file=sys.stderr)
        return 2
    if argv == ["report"]:
        path = log_path()
        print(report(read(path)) if path else "not inside a Git repository")
        if path:
            print(f"log: {path}")
        return 0
    fields = dict(item.split("=", 1) for item in argv[1:] if "=" in item)
    record(argv[0], **fields)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
