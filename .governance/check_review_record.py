"""Fail a pull request that declares no risk tier, or a material one without a passing review.

Part of the governance overlay. A material change (see
``.governance/decisions/0001-material-change-policy.md``) needs an ADR and an
independent review of the exact commit that merges. When author, reviewer and
merger act as one GitHub account, GitHub cannot require that review; this
check reads the record the reviewer's verdict leaves in the pull request
description instead.

Every pull request except Dependabot's ticks exactly one box in the
description's Risk section: "Non-material development change" or "Material
change". Without that declaration the check cannot tell which rule applies, so
it fails. A box counts as ticked when a list item starts with the text that the
template writes, ignoring case: ``- [x] Non-material`` or ``- [x] Material
change``. The same words in a sentence do not count. Text inside HTML comments
does not count anywhere, because a reader of the pull request cannot see it. The
check cannot tell a comment from quoted markers around visible text. It therefore
fails when a comment is unclosed or does not start its line, and when it contains
a review record, a verdict or a ticked box.

A material change also names its ADR on a line ``ADR: <link or path>``. The line
must contain the path of a file that exists in ``.governance/decisions/``.

A review record is a line that names a reviewed commit: a token ending in
``REVIEWED_SHA`` (for example ``REVIEWED_SHA``, ``INDEPENDENT_REVIEWED_SHA``)
followed by at least seven hexadecimal characters, optionally in backticks or
bold. Its verdict is the rest of that line if it is exactly ``PASS`` or says
``FINDINGS``, "changes required" or ``FAIL``. Otherwise it is the first
``VERDICT:`` line after it and before the next record, which passes only if its
value is exactly ``PASS``. The check passes when the last record naming the pull request's head has the
verdict ``PASS``, so an earlier commit's pass does not count for a later head.
A push changes the head, so the check fails again until the reviewer's verdict
names the new commit.
"""

from __future__ import annotations

import json
import os
import re
import sys
from collections.abc import Sequence
from pathlib import Path

MATERIAL_BOX = "[x] Material change"
NON_MATERIAL_BOX = "[x] Non-material"
# Up to eight characters between the token and the commit admit Markdown such
# as "**REVIEWED_SHA:** `abc1234`".
REVIEWED = re.compile(r"[A-Z_]*REVIEWED_SHA\b\W{0,8}([0-9a-f]{7,40})\b")
# A list number such as "2." may precede the verdict, as when a reviewer's
# numbered report is pasted verbatim.
VERDICT_LINE = re.compile(r"^\W*(?:\d+\.\s*)?\W*VERDICT:(.*)")
ADR_LINE = re.compile(r"^[^\S\n]*[-*_>\s]*?ADR:[*_` \t]*([^\n]*?)[*_` \t]*$", re.MULTILINE)
ADR_FILE = re.compile(r"\.governance/decisions/([\w.-]+\.md)\b")
DECISIONS = Path(__file__).resolve().parent / "decisions"
# A comment starts its own line. A marker elsewhere may be quoted text.
COMMENT = re.compile(r"^[^\S\n]*<!--(?:-?>|.*?-->)", re.DOTALL | re.MULTILINE)
DECIDES = re.compile(r"REVIEWED_SHA|VERDICT:|\[x\]", re.IGNORECASE)
# The whole value must be PASS. Only Markdown emphasis may surround it.
PASS = re.compile(r"[\s*_`]*(?:VERDICT:[\s*_`]*)?PASS[\s*_`]*")
NOT_PASS = re.compile(r"\bFINDINGS\b|changes required|\bFAIL", re.IGNORECASE)
DEPENDABOT = "dependabot[bot]"


def ticks(body: str, box: str) -> bool:
    """Return whether a list item starts with the ticked box, ignoring case."""
    item = r"^[^\S\n]*(?:>[^\S\n]*)*[-*+][^\S\n]+" + re.escape(box)
    return re.search(item, body, re.IGNORECASE | re.MULTILINE) is not None


def _verdict(value: str) -> bool | None:
    """Return True for exactly PASS, False for findings, None for anything else."""
    if NOT_PASS.search(value):
        return False
    return True if PASS.fullmatch(value) else None


def review_records(body: str) -> list[tuple[tuple[str, ...], bool | None]]:
    """Return each record's reviewed commits and verdict, in description order."""
    records: list[tuple[tuple[str, ...], bool | None]] = []
    open_record: int | None = None
    for line in body.splitlines():
        matches = list(REVIEWED.finditer(line))
        reviewed = tuple(match[1] for match in matches)
        if reviewed:
            records.append((reviewed, _verdict(line[matches[-1].end():])))
            open_record = len(records) - 1 if records[-1][1] is None else None
        elif open_record is not None and (stated := VERDICT_LINE.match(line)):
            records[open_record] = (records[open_record][0], _verdict(stated[1]) is True)
            open_record = None
    return records


def records_passing_review(body: str, head_sha: str) -> bool:
    """Return whether the last record naming ``head_sha`` has a passing verdict."""
    verdicts = [
        verdict
        for reviewed, verdict in review_records(body)
        if any(head_sha.startswith(sha) for sha in reviewed)
    ]
    return bool(verdicts) and verdicts[-1] is True


def names_adr(body: str) -> bool:
    """Return whether an ``ADR:`` line names a decision record that exists."""
    return any(
        (DECISIONS / name).is_file()
        for line in ADR_LINE.findall(body)
        for name in ADR_FILE.findall(line)
    )


def problems(body: str, head_sha: str, author: str = "") -> list[str]:
    """Return why the description fails the check; empty when it passes."""
    if author == DEPENDABOT:
        return []
    opened = body.count("<!--")
    comments = COMMENT.findall(body)
    # Quoted markers can enclose visible text. Never skip a decision between them.
    if opened != len(comments) or any(map(DECIDES.search, comments)):
        return [
            "The check cannot tell which text of the PR description is visible. Start each "
            "HTML comment on its own line and close it. Do not quote comment markers, or put "
            "a review record, verdict or ticked box inside a comment."
        ]
    body = COMMENT.sub("", body)
    material, non_material = ticks(body, MATERIAL_BOX), ticks(body, NON_MATERIAL_BOX)
    if material and non_material:
        return ["Tick only one box in the Risk section of the PR description."]
    if not material and not non_material:
        return [
            "Tick one box in the Risk section of the PR description: 'Non-material "
            "development change' or 'Material change' (see the PR template). "
            "A material change also needs a passing independent review of its head commit."
        ]
    if non_material:
        return []
    found: list[str] = []
    if not names_adr(body):
        found.append(
            "This PR ticks 'Material change' but its 'ADR:' line does not name an existing "
            "decision record. Give the path, such as .governance/decisions/0001-example.md."
        )
    if records_passing_review(body, head_sha):
        return found
    return found + [
        f"This PR ticks 'Material change' but its description records no passing "
        f"independent review of the head commit {head_sha[:9]}. Add the reviewer's "
        f"'REVIEWED_SHA: {head_sha}' and 'VERDICT: PASS' lines, or a line naming that "
        f"commit followed only by PASS, once the review of this head has passed."
    ]


def main(argv: Sequence[str] | None = None) -> int:
    del argv
    event_path = os.environ.get("GITHUB_EVENT_PATH")
    if not event_path:
        print("review-record: skipping (no GITHUB_EVENT_PATH)")
        return 0
    with open(event_path, encoding="utf-8") as handle:
        pull_request = json.load(handle).get("pull_request") or {}
    found = problems(
        pull_request.get("body") or "",
        pull_request["head"]["sha"],
        (pull_request.get("user") or {}).get("login", ""),
    )
    for message in found:
        print(f"::error title=Review record::{message}")
    if not found:
        print("review-record: OK")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
