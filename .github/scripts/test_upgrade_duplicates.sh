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
cp "$root/.github/scripts/check_upgrade_duplicates.sh" check.sh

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
  if bash check.sh >log 2>&1; then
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
bash check.sh

write_class Copy distinct > "$boot/Copy.java"
git add "$boot/Copy.java"
git -c user.name=Test -c user.email=test@example.org commit -qm copy
expect_failure "new cross-suite clone"
grep -F 'Copy.java:' log
grep -F 'Original.java:' log
rm "$boot/Copy.java" "$main/Second.java"
bash check.sh

for name in One Two; do
  {
    for i in {1..20}; do echo "import example.package$i.Type$i;"; done
    echo "class $name {}"
  } > "$boot/$name.java"
done
bash check.sh
BASE=missing-ref expect_failure "invalid base"
mv "$boot" saved
expect_failure "missing bootTest directory"
mkdir "$boot"
rm "$main/First.java" "$main/Original.java"
expect_failure "empty input"
