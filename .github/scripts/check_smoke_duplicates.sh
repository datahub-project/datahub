#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
# Bump this pin manually together with the version check below.
scanner=(uv tool run jscpd@5.4.4)
if [[ $("${scanner[@]}" --version) != "jscpd 5.4.4" ]]; then
  echo "Expected jscpd 5.4.4 via uv" >&2
  exit 1
fi
# REPORT_DIR keeps the JSON and HTML reports (CI uploads the HTML one).
if [[ -n ${REPORT_DIR:-} ]]; then
  out=$REPORT_DIR
  mkdir -p "$out"
  reporters=json,html
else
  out=$(mktemp -d)
  trap 'rm -rf -- "$out"' EXIT
  reporters=json
fi
args=(--config .jscpd.json --fail-on-empty)
case "${1:-}" in
  --inventory) true ;;
  # Without --new-only the report keeps every pair, each flagged isNew against BASE.
  "") BASE=$(git rev-parse --verify "${BASE:-HEAD}^{commit}")
      args+=(--baseline-from-ref "$BASE") ;;
  *) echo "Usage: $0 [--inventory]" >&2; exit 2 ;;
esac
"${scanner[@]}" \
  --reporters "$reporters" --output "$out" "${args[@]}" smoke-test >&2
report="$out/jscpd-report.json"
if [[ ${1:-} == --inventory ]]; then
  cat "$report"
else
  python3 .github/scripts/report_smoke_duplicates.py "$report" "$BASE"
fi
