#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
scanner=(uv tool run jscpd@5.4.4)
if [[ $("${scanner[@]}" --version) != "jscpd 5.4.4" ]]; then
  echo "Expected jscpd 5.4.4 via uv" >&2
  exit 1
fi
out=$(mktemp -d)
trap 'rm -f "$out/jscpd-report.json"; rmdir "$out"' EXIT
imports='(?m)^[ \t]*from[ \t]+[\w.]+[ \t]+import[ \t]*\([^)]*\),(?m)^[ \t]*(?:from[ \t]+[\w.]+[ \t]+)?import[ \t]+[^(\n]+$'
case "${1:-}" in
  --inventory) args=() ;;
  "") BASE=$(git rev-parse --verify "${BASE:-HEAD}^{commit}")
      args=(--baseline-from-ref "$BASE" --new-only) ;;
  *) echo "Usage: $0 [--inventory]" >&2; exit 2 ;;
esac
"${scanner[@]}" --config .jscpd.json --ignore-pattern "$imports" --fail-on-empty \
  --reporters json --output "$out" "${args[@]}" smoke-test >&2
report="$out/jscpd-report.json"
if [[ ${1:-} == --inventory ]]; then
  cat "$report"
else
  python3 .github/scripts/report_smoke_duplicates.py "$report" "$BASE"
fi
