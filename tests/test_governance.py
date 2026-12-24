"""Check the merge record and worktree tools. They are not part of the package."""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
GOVERNANCE = ROOT / ".governance"
if not GOVERNANCE.is_dir():
    pytest.skip("The source archive omits the governance tools", allow_module_level=True)
sys.path.insert(0, str(GOVERNANCE))
import check_review_record as record  # noqa: E402

HEAD = "a" * 40
OLD = "b" * 40
ADR = "ADR: .governance/decisions/0001-material-change-policy.md"


def body(verdict, adr=ADR, box="- [x] Material change: name the ADR"):
    return f"{box}\n\n{adr}\n\n{verdict}\n"


@pytest.mark.parametrize("verdict", [
    f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS",
    f"REVIEWED_SHA: {HEAD}\nBASE_SHA: {OLD}\nVERDICT: PASS\n\nNo blocking findings.",
    f"**REVIEWED_SHA:** `{HEAD}`\n**VERDICT:** `PASS`",
    f"1. REVIEWED_SHA: {HEAD[:9]}\n2. VERDICT: PASS",
    f"REVIEWED_SHA: {HEAD} PASS",
    f"REVIEWED_SHA: {HEAD} VERDICT: PASS",
    f"REVIEWED_SHA: {OLD}\nVERDICT: FINDINGS\nREVIEWED_SHA: {HEAD}\nVERDICT: PASS",
])
def test_accept_exact_pass(verdict):
    assert record.problems(body(verdict), HEAD) == []


@pytest.mark.parametrize("verdict", [
    "",
    "REVIEWED_SHA: \nVERDICT:",
    f"REVIEWED_SHA: {OLD}\nVERDICT: PASS",
    f"REVIEWED_SHA: {HEAD}\nVERDICT: FINDINGS",
    f"REVIEWED_SHA: {HEAD}\nVERDICT: did not PASS",
    f"REVIEWED_SHA: {HEAD}\nVERDICT: BLOCKED until tests PASS",
    f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS or FINDINGS",
    f"REVIEWED_SHA: {HEAD} (awaiting PASS)",
    f"<!-- REVIEWED_SHA: {HEAD}\nVERDICT: PASS -->",
    f"<!-- REVIEWED_SHA: {HEAD}\nVERDICT: PASS",
    f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS\nREVIEWED_SHA: {HEAD}\nVERDICT: FINDINGS",
])
def test_reject_other_verdicts(verdict):
    assert len(record.problems(body(verdict), HEAD)) == 1


@pytest.mark.parametrize("adr,count", [
    ("ADR: [0001](../blob/main/.governance/decisions/0001-material-change-policy.md)", 0),
    ("ADR:", 1), ("ADR: none", 1), ("ADR: .governance/decisions/9999-missing.md", 1),
    (f"<!-- {ADR} -->", 1),
])
def test_adr_must_exist(adr, count):
    passed = f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS"
    assert len(record.problems(body(passed, adr), HEAD)) == count


def test_risk_box():
    non_material = "- [x] Non-material development change"
    assert record.problems(body("", "ADR: ", non_material), HEAD) == []
    assert record.problems(body("", box=f"<!-- {non_material} -->"), HEAD)
    assert record.problems(body("", box=f"{non_material}\n- [x] Material change"), HEAD)
    # The same words in a sentence are not a declaration.
    prose = f"The old rule skipped `{non_material[2:]}` and `[x] Material change`."
    passed = f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS\n{prose}"
    assert record.problems(body(passed), HEAD) == []
    assert record.problems(body(passed, box=prose), HEAD)
    template = (ROOT / ".github/pull_request_template.md").read_text(encoding="utf-8")
    assert record.problems(template, HEAD)


@pytest.mark.parametrize("text", [
    "A line with `<!--` in code",
    "A line with `<!--` in code\n<!-- and a real comment -->",
])
def test_unclear_comments_are_refused(text):
    # A reader can see the later verdict, so the check must not skip over it.
    records = f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS\n{{}}REVIEWED_SHA: {HEAD}\nVERDICT: FINDINGS"
    first, last = text.split("\n")[0] + "\n", "\n".join(text.split("\n")[1:])
    [problem] = record.problems(body(records.format(first) + "\n" + last), HEAD)
    assert "comment" in problem


@pytest.mark.parametrize("closer", ["`-->`", "a --> b"])
def test_record_between_quoted_markers_is_refused(closer):
    text = (f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS\nThe marker `<!--` opens a comment\n"
            f"REVIEWED_SHA: {HEAD}\nVERDICT: FINDINGS\n{closer}")
    [problem] = record.problems(body(text), HEAD)
    assert "comment" in problem


@pytest.mark.parametrize("material", [False, True])
def test_completed_template_passes(material):
    text = (ROOT / ".github/pull_request_template.md").read_text()
    changes = [("- [ ] Non-material", "- [x] Non-material")]
    if material:
        changes = [
            ("- [ ] Material change", "- [x] Material change"),
            ("\nADR: \n", "\nADR: .governance/decisions/0001-material-change-policy.md\n"),
            ("\nREVIEWED_SHA: \nVERDICT:", f"\nREVIEWED_SHA: {HEAD}\nVERDICT: PASS"),
        ]
    for old, new in changes:
        assert text.count(old) == 1
        text = text.replace(old, new)
    assert record.problems(text, HEAD) == []


@pytest.mark.parametrize("records", [
    f"REVIEWED_SHA: {HEAD}\n`<!--`\nVERDICT: FINDINGS\n`-->`\nVERDICT: PASS",
    f"REVIEWED_SHA: {HEAD} VERDICT: `<!--` FINDINGS `-->` PASS",
    f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS\nREVIEWED_SHA: `<!--` {HEAD}\nVERDICT: FINDINGS\n`-->`",
    f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS\n`<!--`\n- [x] Non-material\n`-->`",
])
def test_quoted_markers_never_hide_a_decision(records):
    assert record.problems(body(records), HEAD)


@pytest.mark.parametrize("comment", ["<!-->", "<!--->", "<!-- x -->", "<!-- a\nb -->"])
def test_complete_comments_end_where_github_ends_them(comment):
    passed = f"REVIEWED_SHA: {HEAD}\nVERDICT: PASS\n{comment}\n"
    assert record.problems(body(passed), HEAD) == []
    failed = f"{passed}REVIEWED_SHA: {HEAD}\nVERDICT: FINDINGS\n-->"
    assert record.problems(body(failed), HEAD)


def test_job_does_not_judge_the_description():
    # GitHub's contains() cannot tell a ticked box from one inside a comment.
    workflow = (ROOT / ".github/workflows/review-record.yml").read_text(encoding="utf-8")
    assert "pull_request.body" not in workflow


def git(cwd, *args):
    return subprocess.run(
        ["git", "-c", "user.name=test", "-c", "user.email=test@example.org", *args],
        cwd=cwd, check=True, capture_output=True, text=True,
    ).stdout.strip()


def commit(cwd, name):
    git(cwd, "commit", "-q", "--allow-empty", "-m", name)
    return git(cwd, "rev-parse", "HEAD")


@pytest.fixture
def clones(tmp_path, monkeypatch):
    """Return a protected clone and a colleague's clone of the same remote."""
    for name in list(os.environ):
        if name.startswith(("GOVERNANCE_", "GIT_")) or name == "CLAUDE_PROJECT_DIR":
            monkeypatch.delenv(name)
    git(tmp_path, "init", "-q", "--bare", "-b", "main", "remote.git")
    git(tmp_path, "clone", "-q", "remote.git", "other")
    other = tmp_path / "other"
    git(other, "checkout", "-q", "-B", "main")
    for source in (GOVERNANCE, ROOT / ".claude" / "hooks"):
        for file in source.glob("*.*"):
            copy = other / file.relative_to(ROOT)
            copy.parent.mkdir(parents=True, exist_ok=True)
            copy.write_bytes(file.read_bytes())
    git(other, "add", "-A")
    commit(other, "base")
    git(other, "push", "-q", "origin", "main")
    git(tmp_path, "clone", "-q", "remote.git", "repo")
    return tmp_path / "repo", other


def ensure(main, *args):
    return subprocess.run(
        [sys.executable, "-B", ".governance/agent_worktree.py", "ensure", "--agent", "agent", *args],
        cwd=main, capture_output=True, text=True,
    )


@pytest.mark.parametrize("fetched", [False, True], ids=["unfetched", "stale"])
@pytest.mark.parametrize("use_base", [False, True])
def test_worktree_starts_at_the_remote_task_head(clones, fetched, use_base):
    main, other = clones
    git(other, "checkout", "-q", "-b", "agent/7")
    first = commit(other, "work 1")
    git(other, "push", "-q", "origin", "agent/7")
    if fetched:
        git(main, "fetch", "-q", "origin")
        commit(other, "work 2")
        git(other, "push", "-q", "origin", "agent/7")
    expected = git(other, "rev-parse", "HEAD")
    if use_base and not fetched:
        git(main, "fetch", "-q", "origin", "agent/7:refs/probe")  # Make the base available.
    result = ensure(main, *(["--base", first] if use_base else []), "7")
    assert result.returncode == 0, result.stderr
    assert git(main.parent / "repo-worktrees/agent/7", "rev-parse", "HEAD") == expected


def run_hook(main, task):
    return subprocess.run(
        [sys.executable, "-B", str(main / ".claude/hooks/create-agent-worktree.py")],
        cwd=main, input=json.dumps({"name": task, "cwd": str(main)}),
        capture_output=True, text=True,
    )


def test_hook_starts_from_the_current_remote_main(clones):
    main, other = clones
    before = git(main, "rev-parse", "HEAD")
    expected = commit(other, "main moved")
    git(other, "push", "-q", "origin", "main")
    result = run_hook(main, "new-task")
    assert result.returncode == 0, result.stderr
    assert git(result.stdout.strip(), "rev-parse", "HEAD") == expected
    # --no-sync leaves the protected checkout itself alone.
    assert git(main, "rev-parse", "HEAD") == before


def test_hook_works_offline(clones):
    main, _ = clones
    git(main, "remote", "set-url", "origin", str(main.parent / "unreachable.git"))
    result = run_hook(main, "offline")
    assert result.returncode == 0, result.stderr
    assert "could not fetch" in result.stderr


@pytest.mark.parametrize("use_base", [False, True])
def test_offline_reuses_a_known_task_branch(clones, use_base):
    main, other = clones
    base = git(main, "rev-parse", "HEAD")
    git(other, "checkout", "-q", "-b", "claude/known")
    expected = commit(other, "work")
    git(other, "push", "-q", "origin", "claude/known")
    git(main, "fetch", "-q", "origin")
    git(main, "remote", "set-url", "origin", str(main.parent / "unreachable.git"))
    if use_base:
        result = ensure(main, "--agent", "claude", "--base", base, "known")
    else:
        result = run_hook(main, "known")
    assert result.returncode == 0, result.stderr
    assert "last fetched" in result.stderr
    assert git(main.parent / "repo-worktrees/claude/known", "rev-parse", "HEAD") == expected


def test_creation_and_edit_guard_agree_on_the_root(clones, monkeypatch, tmp_path):
    main, _ = clones
    monkeypatch.setenv("GOVERNANCE_AGENT_CLAUDE_WORKTREE_ROOT", str(tmp_path / "custom"))
    created = Path(run_hook(main, "task").stdout.strip())
    code = (
        "import sys; sys.path.insert(0, '.claude/hooks'); import policy_paths, pathlib;"
        "print(policy_paths.resolve(pathlib.Path.cwd()).claude_root)"
    )
    root = subprocess.run([sys.executable, "-B", "-c", code], cwd=main, check=True,
                          capture_output=True, text=True).stdout.strip()
    assert created.parent == Path(root)
