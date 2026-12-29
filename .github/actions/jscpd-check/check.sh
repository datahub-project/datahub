#!/usr/bin/env bash
set -euo pipefail

# Read the commit itself so shallow boundaries don't hide a merge parent.
parents=$(git cat-file commit HEAD | sed -n '1,/^$/s/^parent //p')
first=$(head -1 <<< "$parents")
echo "PR base $PR_BASE, checkout first parent $first"
BASE=$PR_BASE
if [[ $(wc -w <<< "$parents") == 2 ]]; then
  BASE=$first
  if [[ "$BASE" != "$PR_BASE" ]]; then
    echo "PR base differs from merge parent. Using the checked-out merge's first parent."
  fi
fi
if [[ ! $BASE =~ ^[0-9a-f]{40}$ || "$BASE" == "$(git rev-parse HEAD)" ]]; then
  echo "::error::Expected a full comparison SHA distinct from HEAD."
  exit 1
fi
if ! git cat-file -e "$BASE^{commit}" 2>/dev/null; then
  git fetch --no-tags --depth=1 origin "$BASE" || true
  if ! git cat-file -e "$BASE^{commit}" 2>/dev/null; then
    echo "::error::Base commit $BASE is not available."
    exit 1
  fi
fi
export BASE
bash .github/scripts/check_duplicates.sh "${JSCPD_SCOPE:?Expected a duplication scope}"
