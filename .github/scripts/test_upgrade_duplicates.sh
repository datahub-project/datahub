#!/usr/bin/env bash
set -euo pipefail

root=$(git rev-parse --show-toplevel)
fixture=$(mktemp -d)
trap 'rm -rf -- "$fixture"' EXIT
cd "$fixture"
git init -q
main=datahub-upgrade/src/test/java
boot=datahub-upgrade/src/bootTest/java
mkdir -p "$main" "$boot"
cp "$root/datahub-upgrade/.jscpd.json" datahub-upgrade/
mkdir -p .github/scripts
cp "$root/.github/scripts/"{check_duplicates.sh,.jscpd.json} .github/scripts/
cp "$root/.github/scripts/check_upgrade_duplicates.sh" .github/scripts/
upgrade=.github/scripts/check_upgrade_duplicates.sh
for i in {1..20}; do echo "result$i = calculate($i, $i)"; done > .github/scripts/source.py

write_class() {
  echo "class $1 {"
  echo "  void run() {"
  for i in {1..20}; do
    echo "    $2($i, $i);"
  done
  echo "  }"
  echo "}"
}

expect_failure() {
  if bash "${@:2}" >log 2>&1; then
    cat log
    echo "Expected failure for $1" >&2
    exit 1
  fi
}

write_class First legacy > "$main/First.java"
write_class Second legacy > "$main/Second.java"
write_class Original distinct > "$main/Original.java"
echo 'class Boot {}' > "$boot/Boot.java"
git add .
git -c user.name=Test -c user.email=test@example.org commit -qm baseline
export BASE
BASE=$(git rev-parse HEAD)
bash "$upgrade"

write_class Copy distinct > "$boot/Copy.java"
git add "$boot/Copy.java"
git -c user.name=Test -c user.email=test@example.org commit -qm copy
expect_failure "new cross-suite clone" "$upgrade"
grep -F "$boot/Copy.java:" log
grep -F "$main/Original.java:" log
grep -Fx "BASE=$BASE bash .github/scripts/check_duplicates.sh upgrade" log
rm "$boot/Copy.java" "$main/Second.java"
bash "$upgrade"

for name in One Two; do
  {
    for i in {1..20}; do echo "import example.package$i.Type$i;"; done
    echo "class $name {}"
  } > "$boot/$name.java"
done
bash "$upgrade"
BASE=missing-ref expect_failure "invalid base" "$upgrade"
mv "$boot" saved
expect_failure "missing bootTest directory" "$upgrade"
mkdir "$boot"
rm "$main/First.java" "$main/Original.java"
expect_failure "empty input" "$upgrade"

cp .github/scripts/source.py .github/scripts/copy.py
expect_failure "new script clone" .github/scripts/check_duplicates.sh scripts
grep -F '.github/scripts/copy.py:' log
rm .github/scripts/copy.py
bash .github/scripts/check_duplicates.sh scripts

for i in {1..20}; do echo "echo item$i | grep item$i"; done > .github/scripts/source.sh
cp .github/scripts/source.sh .github/scripts/copy.sh
expect_failure "new shell clone" .github/scripts/check_duplicates.sh scripts
grep -F '.github/scripts/copy.sh:' log
rm .github/scripts/copy.sh
bash .github/scripts/check_duplicates.sh scripts
