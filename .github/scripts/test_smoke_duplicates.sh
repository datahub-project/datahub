#!/usr/bin/env bash
# Run from the repository root. Integration test with a real scanner and disposable history.
# Each case prints one "ok:" line. The output of the commands under test goes to a log
# that is printed only when a case fails.
set -euo pipefail
repo=$(mktemp -d)
trap 'rm -rf -- "$repo"' EXIT
mkdir -p "$repo/.github/scripts" "$repo/smoke-test/venv"
cp .jscpd.json .github/actions/jscpd-check/check.sh "$repo/"
cp .github/scripts/{check_duplicates.sh,check_smoke_duplicates.sh,report_smoke_duplicates.py} "$repo/.github/scripts/"
cd "$repo"
log="$repo/log"
summary="$repo/summary"
report=.github/scripts/report_smoke_duplicates.py

fail() {
  echo "FAIL: $1"
  sed 's/^/  | /' "${2:-$log}"
  exit 1
}

# run CMD...: CMD must succeed.
run() {
  local status=0
  "$@" > "$log" 2>&1 || status=$?
  ((status == 0)) || fail "'$*' exited with $status"
}

# expect_fail NAME PATTERN CMD...: CMD must fail and print PATTERN (extended regex).
expect_fail() {
  local name=$1 pattern=$2
  shift 2
  if "$@" > "$log" 2>&1; then
    fail "$name: succeeded unexpectedly"
  fi
  grep -Eq -- "$pattern" "$log" || fail "$name: output lacks /$pattern/"
  echo "ok: $name fails as expected"
}

# has FILE PATTERN: FILE contains a line matching PATTERN (extended regex).
has() {
  grep -Eq -- "$2" "$1" || fail "$(basename "$1") lacks /$2/" "$1"
}

# count FILE PATTERN N: exactly N lines of FILE match PATTERN.
count() {
  local found
  found=$(grep -Ec -- "$2" "$1" || true)
  [[ $found == "$3" ]] || fail "$(basename "$1") has $found lines matching /$2/, expected $3" "$1"
}

git init -q -b main
git config user.name Tester
git config user.email tester@example.org
export JSCPD_SCOPE=smoke
export TARGET_REPO=example/project PR_HEAD_REPO=example/project
export GITHUB_ACTIONS=true GITHUB_STEP_SUMMARY=$summary
for i in {1..30}; do echo "value_$i = transform($i, scale=10)"; done > smoke-test/a.py
git add smoke-test/a.py
git commit -qm initial
export PR_BASE
PR_BASE=$(git rev-parse HEAD)
git switch -qc topic
cp smoke-test/a.py smoke-test/venv/ignored.py
cp smoke-test/a.py outside.py
cp smoke-test/a.py smoke-test/ignored.txt
git commit --allow-empty -qm topic

run bash check.sh
has "$log" 'blocking: same-repo PR'
has "$summary" 'blocking: same-repo PR'
echo "ok: same-repo PR without new pairs passes"
has "$log" '^New pairs: 0 among 0 total pairs in 1 files\.'
count "$log" '^::warning' 0
echo "ok: ignored and out-of-scope copies are not reported"
has "$summary" '^No new duplicates\.$'
has "$summary" '^\| New pairs vs base \| 0 \(0 lines\) \|$'
has "$summary" '^\| Duplicated lines \| 0 of 30 \(0\.00%\) \|$'
has "$summary" '^\| Files scanned \| 1 \|$'
has "$summary" "^\| Base \| \`$PR_BASE\` \|$"
has "$summary" "^BASE=$PR_BASE bash \.github/scripts/check_smoke_duplicates\.sh$"
count "$summary" '<details>' 0
echo "ok: summary shows totals, base and no new duplicates"

expect_fail "unavailable base" 'Base commit 1{40} is not available' \
  env PR_BASE=1111111111111111111111111111111111111111 bash check.sh
expect_fail "comparison with HEAD itself" 'distinct from HEAD' \
  env PR_BASE="$(git rev-parse HEAD)" bash check.sh
expect_fail "unwritable step summary" 'IsADirectoryError' \
  env GITHUB_STEP_SUMMARY="$repo" bash check.sh
expect_fail "unreadable report" 'JSONDecodeError' python3 "$report" /dev/null "$PR_BASE"

cp smoke-test/a.py 'smoke-test/b,c.py'
rm "$summary"
expect_fail "same-repo PR with a new pair" 'Extract the shared code or update both copies' bash check.sh
for output in "$summary" "$log"; do
  has "$output" 'blocking: same-repo PR'
  has "$output" 'Extract the shared code or update both copies'
  has "$output" "^BASE=$PR_BASE bash \.github/scripts/check_smoke_duplicates\.sh$"
done
mv 'smoke-test/b,c.py' saved.py
run bash check.sh
has "$log" '^New pairs: 0 '
mv saved.py 'smoke-test/b,c.py'
run env -u PR_HEAD_REPO GITHUB_STEP_SUMMARY="$repo/unknown" bash check.sh
has "$log" 'informational: unknown PR origin'
has "$repo/unknown" 'informational: unknown PR origin'
count "$log" '^::warning file=' 2
echo "ok: absent head repository cannot trigger enforcement"

export PR_HEAD_REPO=contributor/project
rm "$summary"
run env REPORT_DIR="$repo/reports" bash check.sh
has "$log" 'informational: fork PR'
has "$summary" 'informational: fork PR'
count "$log" '^::warning file=smoke-test/' 2
has "$log" '^::warning file=smoke-test/b%2Cc\.py,line=1,endLine=30::New duplicate of smoke-test/a\.py:1-30$'
count "$log" '^\|' 0
echo "ok: new pair annotated at both locations, stdout stays short"
has "$summary" '^\| New pairs vs base \| 1 \(30 lines\) \|$'
has "$summary" '^\| `smoke-test/(a|b,c)\.py:1-30` \| `smoke-test/(a|b,c)\.py:1-30` \| 30 \| [0-9]+ \|$'
echo "ok: summary table lists the new pair with lines and tokens"
test -s reports/jscpd-report.html || fail "REPORT_DIR lacks jscpd-report.html"
echo "ok: REPORT_DIR keeps the HTML report"

bash .github/scripts/check_smoke_duplicates.sh --inventory > inventory.json 2> "$log"
python3 -c 'import json; assert len(json.load(open("inventory.json"))["duplicates"]) == 1' \
  || fail "inventory does not list the pair"
echo "ok: inventory lists every pair"

# Synthetic reports: 6 new pairs exceed the per-step allowance of ten annotations,
# and 25 existing pairs exceed the 20 shown in the collapsible section.
python3 - <<'PYTHON'
import copy
import json

with open("inventory.json") as source:
    template = json.load(source)
pair = template["duplicates"][0]
pairs = []
for index in range(31):
    clone = copy.deepcopy(pair)
    clone["isNew"] = index < 6
    clone["lines"] = 100 + index
    clone["firstFile"]["name"] = f"f{index}.py"
    pairs.append(clone)
template["duplicates"] = pairs
template["statistics"]["total"].update(clones=31, newClones=6)
with open("many.json", "w") as output:
    json.dump(template, output)
template["statistics"]["total"]["newClones"] = 5
with open("mismatch.json", "w") as output:
    json.dump(template, output)
template["statistics"]["total"]["newClones"] = 6
template["duplicates"][0]["firstFile"]["name"] = "../escape.py"
with open("escape.json", "w") as output:
    json.dump(template, output)
PYTHON
run env GITHUB_STEP_SUMMARY="$repo/many" python3 "$report" many.json "$PR_BASE"
count "$repo/many" '^\| `smoke-test/' 26
has "$repo/many" '^<summary>Biggest existing pairs \(top 20 of 25 by duplicated lines\)</summary>$'
first=$(grep -A4 '^<summary>' "$repo/many" | grep -m1 '^| `')
[[ $first == '| `smoke-test/f30.py:'* ]] || fail "largest existing pair is not first" "$repo/many"
echo "ok: summary lists all new pairs and the 20 largest existing ones, largest first"
expect_fail "report with a wrong new-pair count" 'Incomplete jscpd comparison' \
  python3 "$report" mismatch.json "$PR_BASE"
expect_fail "report with a path outside smoke-test" 'Invalid clone location' \
  python3 "$report" escape.json "$PR_BASE"

git add 'smoke-test/b,c.py'
git commit -qm copy
git switch -q main
git commit --allow-empty -qm advance
parent=$(git rev-parse HEAD)
git merge -q --no-ff topic -m merge
rm "$summary"
run bash check.sh
has "$log" '^PR base differs'
has "$log" "Base $parent\.$"
has "$summary" "^BASE=$parent bash"
echo "ok: merge checkout compares with its first parent"

run env -u GITHUB_ACTIONS BASE=HEAD bash .github/scripts/check_smoke_duplicates.sh
has "$log" '^New pairs: 0 '
echo "ok: unchanged tree has no new pairs"
sed -i '15s/transform/replace/' smoke-test/a.py
run env -u GITHUB_ACTIONS bash .github/scripts/check_smoke_duplicates.sh
has "$log" '^New duplicate: smoke-test/'
count "$log" '^::' 0
echo "ok: partial edit of a copy is reported locally without workflow commands"
expect_fail "unknown local base" 'Needed a single revision' \
  env BASE=missing bash .github/scripts/check_smoke_duplicates.sh

mv smoke-test elsewhere
mkdir smoke-test
expect_fail "empty scope" 'analyzed no files' bash check.sh
