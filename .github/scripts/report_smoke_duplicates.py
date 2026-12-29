"""Summarize a jscpd --baseline-from-ref JSON report without printing source snippets.

Usage: report_smoke_duplicates.py REPORT BASE

Stdout gets one line per new pair (a workflow annotation under GitHub Actions)
and one totals line. Under GitHub Actions the full Markdown summary is appended
to $GITHUB_STEP_SUMMARY.
"""

import json
import os
import sys
from pathlib import Path
from typing import Any

Pair = dict[str, Any]
Location = tuple[str, int, int]

TOP_EXISTING = 20


def location(fragment: dict[str, Any]) -> Location:
    path = Path("smoke-test") / fragment["name"]
    start, end = fragment["start"], fragment["end"]
    if path.is_absolute() or ".." in path.parts or path.suffix != ".py" or not 1 <= start <= end:
        raise ValueError("Invalid clone location")
    return str(path), int(start), int(end)


def escape_data(text: str) -> str:
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def escape_property(text: str) -> str:
    return escape_data(text).replace(":", "%3A").replace(",", "%2C")


def cell(path: str, start: int, end: int) -> str:
    name = path.replace("`", "'").replace("|", "\\|").replace("\n", " ")
    return f"`{name}:{start}-{end}`"


def table(pairs: list[Pair]) -> str:
    rows = ["| Location | Duplicate of | Lines | Tokens |", "| --- | --- | ---: | ---: |"]
    for pair in pairs:
        a, b = location(pair["firstFile"]), location(pair["secondFile"])
        rows.append(f"| {cell(*a)} | {cell(*b)} | {pair['lines']} | {pair['tokens']} |")
    return "\n".join(rows)


def summary(
    totals: dict[str, Any], new: list[Pair], existing: list[Pair], base: str, mode: str, advice: str
) -> str:
    lines = [
        "### Smoke test Python duplication",
        "",
        f"Mode: {mode}",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| New pairs vs base | {len(new)} ({sum(pair['lines'] for pair in new):,} lines) |",
        f"| Total pairs | {totals['clones']:,} |",
        f"| Duplicated lines | {totals['duplicatedLines']:,} of {totals['lines']:,}"
        f" ({totals['percentage']:.2f}%) |",
        f"| Files scanned | {totals['sources']:,} |",
        f"| Base | `{base}` |",
        "",
        "#### New pairs",
        "",
        table(new) if new else "No new duplicates.",
        "",
    ]
    if advice:
        lines += [advice, ""]
    if existing:
        top = sorted(
            existing,
            key=lambda p: (-p["lines"], -p["tokens"], p["firstFile"]["name"]),
        )[:TOP_EXISTING]
        lines += [
            "<details>",
            f"<summary>Biggest existing pairs (top {len(top)} of {len(existing)}"
            " by duplicated lines)</summary>",
            "",
            table(top),
            "",
            "</details>",
            "",
        ]
    lines += [
        "#### Reproduce locally",
        "",
        "```bash",
        f"BASE={base} bash .github/scripts/check_smoke_duplicates.sh",
        "```",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    report_path, base = sys.argv[1:3]
    report = json.loads(Path(report_path).read_text())
    totals = report["statistics"]["total"]
    pairs = report["duplicates"]
    new = [pair for pair in pairs if pair["isNew"]]
    existing = [pair for pair in pairs if not pair["isNew"]]
    if totals["sources"] < 1 or len(pairs) != totals["clones"] or len(new) != totals["newClones"]:
        raise ValueError("Incomplete jscpd comparison")

    in_actions = os.getenv("GITHUB_ACTIONS") == "true"
    head = os.getenv("PR_HEAD_REPO")
    target = os.getenv("TARGET_REPO")
    # Require positive identification before blocking a contributor.
    same_repo = in_actions and bool(head) and head == target
    if not in_actions:
        mode = "informational: local scan"
    elif not head or not target:
        mode = "informational: unknown PR origin"
    elif same_repo:
        mode = "blocking: same-repo PR"
    else:
        mode = "informational: fork PR"
    print(f"Mode: {mode}")
    for pair in new:
        a, b = location(pair["firstFile"]), location(pair["secondFile"])
        if not in_actions:
            print(f"New duplicate: {a[0]}:{a[1]}-{a[2]} and {b[0]}:{b[1]}-{b[2]}")
            continue
        for (path, start, end), (other, other_start, other_end) in ((a, b), (b, a)):
            print(
                f"::warning file={escape_property(path)},line={start},endLine={end}"
                f"::New duplicate of {escape_data(other)}:{other_start}-{other_end}"
            )
    print(
        f"New pairs: {len(new)} among {totals['clones']} total pairs in "
        f"{totals['sources']} files. {totals['duplicatedLines']} duplicated lines "
        f"({totals['percentage']:.2f}%). Base {base}."
    )
    advice = ""
    if same_repo and new:
        advice = (
            "Extract the shared code or update both copies where appropriate, "
            "then rerun the comparison."
        )
    if in_actions:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
            output.write(summary(totals, new, existing, base, mode, advice))
    if advice:
        print(f"::error::{advice}")
        print(f"BASE={base} bash .github/scripts/check_smoke_duplicates.sh")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
