#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

scanner=(uv tool run jscpd@5.4.4)
if [[ $("${scanner[@]}" --version) != "jscpd 5.4.4" ]]; then
  echo "Expected jscpd 5.4.4 via uv" >&2
  exit 1
fi

base=$(git rev-parse --verify --end-of-options "${BASE:-HEAD}^{commit}")
roots=(datahub-upgrade/src/{test,bootTest}/java)
for dir in "${roots[@]}"; do
  [[ -d $dir ]] || { echo "Missing $dir" >&2; exit 1; }
done

out=$(mktemp -d)
trap 'rm -rf -- "$out"' EXIT
status=0
"${scanner[@]}" --config datahub-upgrade/.jscpd.json \
  --baseline-from-ref "$base" --fail-on-new-clones=0 --fail-on-empty \
  --reporters json --output "$out" "${roots[@]}" || status=$?

if [[ ! -s $out/jscpd-report.json ]]; then
  echo "jscpd did not produce a report" >&2
  exit 1
fi

python3 - "$out/jscpd-report.json" <<'PY'
import json
import sys

with open(sys.argv[1]) as report:
    data = json.load(report)
pairs = data["duplicates"]
if not isinstance(pairs, list) or len(pairs) != data["statistics"]["total"]["clones"]:
    sys.exit("Invalid jscpd report")


def location(file):
    return f'{file["name"]}:{file["start"]}-{file["end"]}'


for pair in pairs:
    if not isinstance(pair["isNew"], bool):
        sys.exit("Invalid jscpd baseline flag")
    if pair["isNew"]:
        print("New duplicate:", location(pair["firstFile"]), location(pair["secondFile"]))
PY
exit "$status"
