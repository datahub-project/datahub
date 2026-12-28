#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
scope=${1:?Expected smoke, upgrade or scripts}
shift
case "$scope" in
  smoke) config=.jscpd.json; roots=(smoke-test) ;;
  upgrade) config=datahub-upgrade/.jscpd.json; roots=(datahub-upgrade/src/{test,bootTest}/java) ;;
  scripts) config=.github/scripts/.jscpd.json; roots=(.github/scripts) ;;
  *) echo "Unknown duplication scope: $scope" >&2; exit 2 ;;
esac
for dir in "${roots[@]}"; do
  [[ -d $dir ]] || { echo "Missing $dir" >&2; exit 1; }
done

# Bump this pin manually together with the version check below.
scanner=(uv tool run jscpd@5.4.4)
if [[ $("${scanner[@]}" --version) != "jscpd 5.4.4" ]]; then
  echo "Expected jscpd 5.4.4 via uv" >&2
  exit 1
fi
# REPORT_DIR keeps the JSON and HTML reports (CI uploads the HTML one).
if [[ $scope == smoke && -n ${REPORT_DIR:-} ]]; then
  out=$REPORT_DIR
  mkdir -p "$out"
  reporters=json,html
else
  out=$(mktemp -d)
  trap 'rm -rf -- "$out"' EXIT
  reporters=json
fi
args=(--config "$config" --fail-on-empty)
case "${1:-}" in
  --inventory) true ;;
  # Without --new-only the report keeps every pair, each flagged isNew against BASE.
  "") BASE=$(git rev-parse --verify --end-of-options "${BASE:-HEAD}^{commit}")
      args+=(--baseline-from-ref "$BASE")
      # Smoke reports enforce only same-repository PRs. Other scopes always block.
      if [[ $scope != smoke ]]; then args+=(--fail-on-new-clones=0); fi ;;
  *) echo "Usage: $0 $scope [--inventory]" >&2; exit 2 ;;
esac
status=0
"${scanner[@]}" \
  --reporters "$reporters" --output "$out" "${args[@]}" "${roots[@]}" >&2 || status=$?
report="$out/jscpd-report.json"
if [[ $scope == smoke || ${1:-} == --inventory ]]; then
  if ((status)); then exit "$status"; fi
  if [[ ${1:-} == --inventory ]]; then
    cat "$report"
  else
    python3 .github/scripts/report_smoke_duplicates.py "$report" "$BASE"
  fi
  exit 0
fi

if [[ ! -s $report ]]; then
  echo "jscpd did not produce a report" >&2
  exit 1
fi

# jscpd reports names relative to the scanned roots' common parent.
case "$scope" in
  upgrade) prefix=datahub-upgrade/src ;;
  scripts) prefix=.github/scripts ;;
esac
python3 - "$report" "$prefix" "$scope" "$BASE" <<'PY'
import json
import os
import sys

report_path, prefix, scope, base = sys.argv[1:]
with open(report_path) as report:
    data = json.load(report)
pairs = data["duplicates"]
if not isinstance(pairs, list) or len(pairs) != data["statistics"]["total"]["clones"]:
    sys.exit("Invalid jscpd report")


def location(file):
    return f'{prefix}/{file["name"]}:{file["start"]}-{file["end"]}'


found = False
for pair in pairs:
    if not isinstance(pair["isNew"], bool):
        sys.exit("Invalid jscpd baseline flag")
    if pair["isNew"]:
        found = True
        print("New duplicate:", location(pair["firstFile"]), location(pair["secondFile"]))
if found:
    error = "::error::" if os.getenv("GITHUB_ACTIONS") == "true" else ""
    print(f"{error}New duplicate code. Extract the shared code, then rerun the comparison.")
    print(f"BASE={base} bash .github/scripts/check_duplicates.sh {scope}")
PY
exit "$status"
