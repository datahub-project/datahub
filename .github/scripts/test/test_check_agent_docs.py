import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import check_agent_docs as linter


def _write(root: Path, rel: str, content: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def _tracked(root: Path) -> list[str]:
    """Every file under ``root``: in these scratch trees, the files are the fixture."""
    return sorted(
        p.relative_to(root).as_posix()
        for p in root.rglob("*")
        if p.is_file() and ".git" not in p.relative_to(root).parts
    )


def _lint(path: Path, root: Path) -> list[linter.Finding]:
    return linter.lint_file(path, root, linter.TrackedIndex(_tracked(root)))


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)


def _repo(tmp_path: Path, files: dict[str, str]) -> Path:
    """A real git repo with ``files`` committed, so main() can run against it."""
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "config", "user.email", "t@example.com")
    _git(tmp_path, "config", "user.name", "t")
    for rel, content in files.items():
        _write(tmp_path, rel, content)
    _git(tmp_path, "add", "-A")
    _git(tmp_path, "commit", "-q", "-m", "init")
    return tmp_path


# ------------------------------------------------------------------ references


def test_references_resolve_from_file_parents_root_and_link_forms(
    tmp_path: Path,
) -> None:
    _write(tmp_path, "mod/src/pkg/source/sql/config.py", "")
    _write(tmp_path, "docs/how/guide.md", "")
    _write(tmp_path, "docs/how/my file.md", "")
    path = _write(
        tmp_path,
        "mod/src/pkg/source/AGENTS.md",
        "- See `source/sql/config.py:12`, `sql/config.py` and the `sql/` directory\n"
        "  as `mod/src/pkg/source/sql`.\n"
        "- Repo doc: [guide](../../../../docs/how/guide.md#section) and `docs/how/guide.md`.\n"
        '- Root-anchored [g](/docs/how/guide.md?plain=1), [t](sql/config.py "title"),\n'
        "  encoded [s](../../../../docs/how/my%20file.md), [q](sql/config.py 'single'),\n"
        "  protocol-relative [cdn](//cdn.example.com/x.js).\n"
        "- Not paths: `report.failures`, `exc=`, `/tmp/*.env`, `:mod:lint`, `@AGENTS.md`,\n"
        "  `try/finally`, `origin/master`, `tests/`, `docs/generated/...`.\n"
        "- URL: `https://example.com/x` and [site](https://example.com/y).\n"
        "- A quoted link example in a code span: `[label](path/to/doc.md)`.\n"
        "\n[ref]: ../../../../docs/how/guide.md\n",
    )

    assert _lint(path, tmp_path) == []


def test_dead_references_in_every_form(tmp_path: Path) -> None:
    _write(tmp_path, "sub/real.md", "")
    path = _write(
        tmp_path,
        "AGENTS.md",
        "- Backtick: `src/does/not/exist.py:123` and again `src/does/not/exist.py`.\n"
        "- Case: `Sub/real.md` (tracked as `sub/real.md`).\n"
        '- Links: [t](missing/a.md "title"), [r][ref], [root](/missing/c.md),\n'
        "  above the repo [up](../../outside.md).\n"
        "\n[ref]: missing/b.md\n",
    )

    findings = _lint(path, tmp_path)

    assert sorted(f.key for f in findings) == [
        "../../outside.md",
        "/missing/c.md",
        "Sub/real.md",
        "missing/a.md",
        "missing/b.md",
        "src/does/not/exist.py",
    ]


def test_generated_paths_are_valid_without_being_tracked(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        "mod/AGENTS.md",
        "- `docs/generated/x.md`, `docs/generated/`, `scripts/generated/flags.json`, `build/libs/x.jar`,\n"
        "  `smoke-test/venv/bin/python`, `node_modules/pkg/index.js`.\n"
        "- `docs-website/graphql/combined.graphql` is generated, `docs-website/graphql/combined.graphql.bak` is not.\n"
        "- But `.claude/skills/gone/SKILL.md` and `docs/wip/x.md` are dead.\n",
    )

    findings = _lint(path, tmp_path)

    assert sorted(f.key for f in findings) == [
        ".claude/skills/gone/SKILL.md",
        "docs-website/graphql/combined.graphql.bak",
        "docs/wip/x.md",
    ]


def test_fences_hide_their_content_and_an_open_fence_is_a_finding(
    tmp_path: Path,
) -> None:
    closed = _write(
        tmp_path,
        "AGENTS.md",
        "```bash\ncat src/missing/in/fence.py\n`also/missing.py`\n```\n"
        "````markdown\n```python\n`nested/missing.py`\n```\n````\n",
    )
    left_open = _write(
        tmp_path,
        "mod/AGENTS.md",
        "- `before/open.py`\n```bash\n- `hidden/by/fence.py`\n",
    )

    assert _lint(closed, tmp_path) == []
    assert [(f.kind, f.line, f.key) for f in _lint(left_open, tmp_path)] == [
        ("fence", 2, ""),
        ("ref", 1, "before/open.py"),
    ]


def test_agents_md_has_no_per_file_budget_but_bugbot_does(tmp_path: Path) -> None:
    big_guide = _write(tmp_path, "AGENTS.md", "\n".join(["x"] * 400) + "\n")
    bugbot = _write(tmp_path, ".cursor/BUGBOT.md", "\n".join(["x"] * 121) + "\n")

    assert _lint(big_guide, tmp_path) == []
    assert [(f.kind, f.key) for f in _lint(bugbot, tmp_path)] == [("budget", "121")]


def test_agent_file_discovery_covers_rules_and_skips_skill_references() -> None:
    tracked = [
        "AGENTS.md",
        "mod/CLAUDE.md",
        ".cursor/rules/x.mdc",
        ".claude/rules/r.md",
        ".claude/rules/sub/r.md",
        ".claude/skills/s/SKILL.md",
        ".claude/skills/s/references/long.md",
        "README.md",
    ]

    found = {p.as_posix() for p in linter.tracked_agent_files(Path("/r"), tracked)}

    assert found == {
        "/r/AGENTS.md",
        "/r/mod/CLAUDE.md",
        "/r/.cursor/rules/x.mdc",
        "/r/.claude/rules/r.md",
        "/r/.claude/rules/sub/r.md",
        "/r/.claude/skills/s/SKILL.md",
    }


# ------------------------------------------------------------- guides and shims


def test_guide_chain_sums_root_and_nested_agents_md_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(linter, "STACK_CHAR_BUDGET", 1_000)
    _write(tmp_path, "AGENTS.md", "r" * 600)
    _write(tmp_path, "CLAUDE.md", "@AGENTS.md\n")  # shim, never counted
    _write(tmp_path, "mod/AGENTS.md", "m" * 300)
    _write(tmp_path, "mod/CLAUDE.md", "@AGENTS.md\n")
    _write(tmp_path, "mod/deep/AGENTS.md", "d" * 200)  # 600 + 300 + 200 > 1,000
    _write(tmp_path, "mod/deep/CLAUDE.md", "@AGENTS.md\n")
    _write(tmp_path, "other/AGENTS.md", "o" * 100)  # 600 + 100, fine
    _write(tmp_path, "other/CLAUDE.md", "@AGENTS.md\n")
    tracked = _tracked(tmp_path)

    chains = linter.guide_chains(tracked)
    findings = linter.lint_stacks(tmp_path, tracked)

    assert [p.as_posix() for p in chains[Path("mod/deep")]] == [
        "AGENTS.md",
        "mod/AGENTS.md",
        "mod/deep/AGENTS.md",
    ]
    assert [(f.path.as_posix(), f.kind, f.key) for f in findings] == [
        ("mod/deep/AGENTS.md", "stack", "500")  # the chain minus the root guide
    ]
    assert linter.lint_shims(tmp_path, tracked) == []


def test_shim_pairing_is_enforced_both_ways(tmp_path: Path) -> None:
    _write(tmp_path, "AGENTS.md", "root")
    _write(tmp_path, "CLAUDE.md", "# CLAUDE.md\n\n@AGENTS.md\n")  # heading: not exact
    _write(tmp_path, "a/AGENTS.md", "no companion")
    _write(tmp_path, "b/CLAUDE.md", "real content, no AGENTS.md")
    _write(tmp_path, "c/AGENTS.md", "ok")
    _write(tmp_path, "c/CLAUDE.md", "@AGENTS.md\n")

    findings = linter.lint_shims(tmp_path, _tracked(tmp_path))

    assert [(f.path.as_posix(), f.kind) for f in findings] == [
        ("AGENTS.md", "shim"),
        ("a/AGENTS.md", "shim"),
        ("b/CLAUDE.md", "shim"),
    ]


def test_missing_worktree_file_is_a_finding_not_a_crash(tmp_path: Path) -> None:
    tracked = ["AGENTS.md", "CLAUDE.md"]  # listed by git, deleted without git rm

    assert [f.kind for f in linter.lint_shims(tmp_path, tracked)] == ["shim"]
    assert linter.lint_stacks(tmp_path, tracked) == []


# ----------------------------------------------------------------------- baseline


def test_baseline_round_trips_through_the_file_including_shim_entries(
    tmp_path: Path,
) -> None:
    baseline_path = tmp_path / "baseline.txt"
    shim = linter.Finding(Path("x/CLAUDE.md"), 1, "shim", "", "")
    ref = linter.Finding(Path("y/AGENTS.md"), 3, "ref", "gone/file.py", "")
    baseline_path.write_text(
        "# header\n" + shim.baseline_entry() + "\n" + ref.baseline_entry() + "\n"
    )

    unexpected, stale = linter.apply_baseline(
        [shim, ref], linter.load_baseline(baseline_path)
    )

    assert unexpected == [] and stale == []


def test_baseline_entries_tolerate_stale_and_ceiling_semantics() -> None:
    ref = linter.Finding(Path("x/AGENTS.md"), 1, "ref", "gone/file.py", "")
    stack = linter.Finding(Path("mod/AGENTS.md"), 1, "stack", "50000", "")
    budget = linter.Finding(Path(".cursor/BUGBOT.md"), 150, "budget", "150", "")

    unexpected, stale = linter.apply_baseline(
        [ref, stack, budget],
        {
            "x/AGENTS.md\tref\tgone/file.py",
            "x/AGENTS.md\tref\tfixed/already.py",  # no longer triggers
            "mod/AGENTS.md\tstack\t49000",  # grew past its ceiling
            ".cursor/BUGBOT.md\tbudget\t160",  # shrank: ceiling must drop
        },
    )

    assert unexpected == [stack]
    assert stale == [
        ".cursor/BUGBOT.md\tbudget\t160",
        "x/AGENTS.md\tref\tfixed/already.py",
    ]


def test_shrink_baseline_never_adds_or_raises() -> None:
    old = {
        "mod/AGENTS.md\tstack\t60000",
        "x/AGENTS.md\tref\tgone.py",
        "x/AGENTS.md\tref\tfixed.py",
    }
    findings = [
        linter.Finding(Path("mod/AGENTS.md"), 1, "stack", "55000", ""),  # lowered
        linter.Finding(Path("x/AGENTS.md"), 1, "ref", "gone.py", ""),  # kept
        linter.Finding(Path("x/AGENTS.md"), 1, "ref", "new.py", ""),  # new: refused
        linter.Finding(Path("y/AGENTS.md"), 1, "stack", "70000", ""),  # new: refused
    ]

    admitted, refused = linter.shrink_baseline(findings, old)

    assert admitted == {"mod/AGENTS.md\tstack\t55000", "x/AGENTS.md\tref\tgone.py"}
    assert refused == ["x/AGENTS.md\tref\tnew.py", "y/AGENTS.md\tstack\t70000"]


# --------------------------------------------------------------------------- main


def test_main_end_to_end_on_a_small_repo(
    tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    repo = _repo(
        tmp_path,
        {
            "AGENTS.md": "- `docs/gone.md`\n",
            "CLAUDE.md": "@AGENTS.md\n",
            "mod/AGENTS.md": "- fine\n",
            "mod/CLAUDE.md": "@AGENTS.md\n",
            ".github/scripts/check_agent_docs_baseline.txt": "# keep me\n",
        },
    )
    baseline_file = repo / ".github/scripts/check_agent_docs_baseline.txt"

    # 1. A new finding fails, and the shrink-only update refuses it without
    #    touching the baseline file.
    assert linter.main([], root=repo) == 1
    assert "docs/gone.md" in capsys.readouterr().err
    assert linter.main(["--update-baseline"], root=repo) == 1
    assert "Not admitted" in capsys.readouterr().err
    assert baseline_file.read_text() == "# keep me\n"

    # 2. Admitted explicitly, the run is clean.
    assert linter.main(["--update-baseline", "--allow-growth"], root=repo) == 0
    assert linter.main([], root=repo) == 0

    # 3. Fixing the reference makes the entry stale: exit 1 until the baseline shrinks.
    _write(repo, "docs/gone.md", "")
    _git(repo, "add", "-A")
    assert linter.main([], root=repo) == 1
    assert "no longer matches" in capsys.readouterr().err
    assert linter.main(["--update-baseline"], root=repo) == 0
    assert linter.main([], root=repo) == 0

    # 4. --allow-growth alone is a usage error.
    with pytest.raises(SystemExit) as exc:
        linter.main(["--allow-growth"], root=repo)
    assert exc.value.code == 2


def test_a_link_resolves_only_from_the_file_directory(tmp_path: Path) -> None:
    _write(tmp_path, "docs/real.md", "")
    path = _write(
        tmp_path,
        "sub/AGENTS.md",
        "- `docs/real.md` is fine from the root, but [x](docs/real.md) is not:\n"
        "  the link means sub/docs/real.md. [ok](../docs/real.md) is the link form.\n",
    )

    assert [(f.line, f.key) for f in _lint(path, tmp_path)] == [(1, "docs/real.md")]


def test_only_a_bare_fence_line_closes_a_fence(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        "AGENTS.md",
        "```\n```text  <- not a closing fence, it has an info string\n"
        "`still/hidden.py`\n```\n`now/visible.py`\n",
    )

    assert [f.key for f in _lint(path, tmp_path)] == ["now/visible.py"]
