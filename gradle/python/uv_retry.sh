#!/bin/bash
# Source this file to make `uv` retry once when it crashes with a segfault.
#
# On CI runners `uv pip install` occasionally dies with SIGSEGV (exit 139) before
# installing anything, across several uv releases, and fails the whole job. A
# second attempt succeeds. Only that crash is retried: any other failure, such as
# a resolution error or a missing package, is returned unchanged.
# Test: gradle/python/test_uv_retry.sh

# retry_on_segfault CMD [ARGS...]: run CMD, and run it once more if it segfaulted.
# The status is captured with `||` so a caller running under `set -e` still retries.
retry_on_segfault() {
  local status=0
  "$@" || status=$?
  if [[ ${status} -eq 139 ]]; then
    echo "command crashed with a segfault (exit 139); retrying once: $*" >&2
    status=0
    "$@" || status=$?
  fi
  return "${status}"
}

uv() {
  retry_on_segfault command uv "$@"
}
