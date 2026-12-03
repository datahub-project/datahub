#!/bin/bash
# Source this file to make `uv` retry once when it crashes with a segfault.
#
# On CI runners `uv pip install` occasionally dies with SIGSEGV (exit 139) before
# installing anything, across several uv releases, and fails the whole job. A
# second attempt succeeds. Only that crash is retried: any other failure, such as
# a resolution error or a missing package, is returned unchanged.
# Test: gradle/python/test_uv_retry.sh

uv() {
  command uv "$@"
  local status=$?
  if [[ ${status} -eq 139 ]]; then
    echo "uv crashed with a segfault (exit 139); retrying once: uv $*" >&2
    command uv "$@"
    status=$?
  fi
  return "${status}"
}
