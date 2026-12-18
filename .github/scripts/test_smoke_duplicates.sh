#!/usr/bin/env bash
# Run from the repository root. Integration test with a real scanner and disposable history.
set -euo pipefail
repo=$(mktemp -d)
trap 'rm -rf -- "$repo"' EXIT
mkdir -p "$repo/.github/scripts" "$repo/smoke-test/venv"
cp .jscpd.json .github/actions/jscpd-dup-check/check.sh "$repo/"
cp .github/scripts/{check_smoke_duplicates.sh,report_smoke_duplicates.py} "$repo/.github/scripts/"
cd "$repo"
git init -q -b main
git config user.name Tester
git config user.email tester@example.org
export GITHUB_ACTIONS=true GITHUB_STEP_SUMMARY="$repo/summary"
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
bash check.sh > log
grep -q 'New pairs: 0' log
if PR_BASE=1111111111111111111111111111111111111111 bash check.sh; then exit 1; fi
if GITHUB_STEP_SUMMARY="$repo" bash check.sh; then exit 1; fi
if python3 .github/scripts/report_smoke_duplicates.py /dev/null "$PR_BASE"; then exit 1; fi
cp smoke-test/a.py 'smoke-test/b,c.py'
bash check.sh > log
test "$(grep -c '^::warning file=smoke-test/' log)" = 2
grep -q 'b%2Cc.py,line=1' log
grep -q 'New pairs: 1' summary
grep -Eq 'a.py:L1-L[0-9]+.*↔.*b,c.py:L1-L[0-9]+|b,c.py:L1-L[0-9]+.*↔.*a.py:L1-L[0-9]+' summary
bash .github/scripts/check_smoke_duplicates.sh --inventory > inventory.json
python3 -c 'import json; assert len(json.load(open("inventory.json"))["duplicates"]) == 1'
# Six pairs exceed the per-step allowance of ten annotations.
python3 - <<'PYTHON'
import json
with open("inventory.json") as source:
    report = json.load(source)
report["duplicates"] *= 6
report["statistics"]["total"].update(clones=6, newClones=6)
with open("many.json", "w") as output:
    json.dump(report, output)
PYTHON
GITHUB_STEP_SUMMARY="$repo/many" python3 .github/scripts/report_smoke_duplicates.py many.json "$PR_BASE" > log
test "$(grep -c '↔' many)" = 6
git add 'smoke-test/b,c.py'
git commit -qm copy
git switch -q main
git commit --allow-empty -qm advance
parent=$(git rev-parse HEAD)
git merge -q --no-ff topic -m merge
bash check.sh > log
grep -q '^PR base differs' log
grep -q "BASE=$parent " log
BASE=HEAD bash .github/scripts/check_smoke_duplicates.sh | grep -q 'New pairs: 0'
sed -i '15s/transform/replace/' smoke-test/a.py
bash .github/scripts/check_smoke_duplicates.sh > log
grep -q '^::warning file=' log
if BASE=missing bash .github/scripts/check_smoke_duplicates.sh; then exit 1; fi
mv smoke-test elsewhere
mkdir smoke-test
if bash check.sh; then exit 1; fi
