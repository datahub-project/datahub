"""Render jscpd --new-only JSON without printing source snippets."""

import json
import os
import sys
from pathlib import Path


def location(fragment):
    path = Path("smoke-test") / fragment["name"]
    line = fragment["start"]
    if path.is_absolute() or ".." in path.parts or path.suffix != ".py" or line < 1:
        raise ValueError("Invalid clone location")
    name = str(path).replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    return name, int(line)


def main():
    report = json.loads(Path(sys.argv[1]).read_text())
    totals = report["statistics"]["total"]
    pairs = report["duplicates"]
    if totals["sources"] < 1 or len(pairs) != totals["newClones"]:
        raise ValueError("Incomplete jscpd comparison")
    ranges = []
    for pair in pairs:
        a, b = location(pair["firstFile"]), location(pair["secondFile"])
        labels = []
        for (name, start), key in ((a, "firstFile"), (b, "secondFile")):
            end = int(pair[key]["end"])
            name = name.replace("`", "%60")
            labels.append(f"`{name}:L{start}-L{end}`")
        ranges.append(f"- {labels[0]} ↔ {labels[1]}")
        for (path, line), (other, start) in ((a, b), (b, a)):
            path = path.replace(":", "%3A").replace(",", "%2C")
            print(f"::warning file={path},line={line}::New duplicate with {other}:{start}")

    summary = (
        "### Smoke test Python duplication\n\n"
        f"New pairs: {len(pairs)} among {totals['clones']} total pairs in "
        f"{totals['sources']} files. {totals['duplicatedLines']} duplicated lines "
        f"({totals['percentage']:.2f}%).\n\n"
        f"`BASE={sys.argv[2]} bash .github/scripts/check_smoke_duplicates.sh`\n"
    )
    print(summary)
    if os.getenv("GITHUB_ACTIONS") == "true":
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
            output.write(summary)
            if ranges:
                output.write("\n" + "\n".join(ranges) + "\n")


if __name__ == "__main__":
    main()
