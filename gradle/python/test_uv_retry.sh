#!/bin/bash
# Scenario table for uv_retry.sh.
#
# A stub `uv` on PATH stands in for the real binary. It can crash with a real
# SIGSEGV (the shell then reports exit 139, exactly as CI saw it), fail with an
# ordinary error, or succeed. Each call is counted so the tests can tell a retry
# from a single run.
# Run: gradle/python/test_uv_retry.sh

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UNDER_TEST="${SCRIPT_DIR}/uv_retry.sh"

STUB_DIR="$(mktemp -d)"
trap 'rm -rf "${STUB_DIR}"' EXIT

# UV_STUB_PLAN is a space-separated list of outcomes, one per call: "segv", "ok",
# or an exit code. Calls past the end of the plan succeed.
cat >"${STUB_DIR}/uv" <<'STUB'
#!/bin/bash
count_file="${UV_STUB_COUNT_FILE}"
calls=$(($(cat "${count_file}" 2>/dev/null || echo 0) + 1))
echo "${calls}" >"${count_file}"
read -r -a plan <<<"${UV_STUB_PLAN:-}"
outcome="${plan[$((calls - 1))]:-ok}"
case "${outcome}" in
  segv) kill -SEGV $$ ;;
  ok) exit 0 ;;
  *) exit "${outcome}" ;;
esac
STUB
chmod +x "${STUB_DIR}/uv"

failures=0

# run_case NAME PLAN EXPECTED_EXIT EXPECTED_CALLS
run_case() {
  local name="$1" plan="$2" want_exit="$3" want_calls="$4"
  local count_file="${STUB_DIR}/count-${name}"
  rm -f "${count_file}"
  # A fresh bash, so the case sees only what uv_retry.sh defines, as a Gradle
  # Exec task would. SHELL_OPTS lets a case run the caller under `set -e`.
  PATH="${STUB_DIR}:${PATH}" UV_STUB_PLAN="${plan}" UV_STUB_COUNT_FILE="${count_file}" \
    bash -c "${SHELL_OPTS:-} source '${UNDER_TEST}' && ${COMMAND:-uv} pip install example" >/dev/null 2>&1
  local got_exit=$?
  local got_calls
  got_calls=$(cat "${count_file}" 2>/dev/null || echo 0)
  if [[ "${got_exit}" == "${want_exit}" && "${got_calls}" == "${want_calls}" ]]; then
    echo "ok   ${name}"
  else
    echo "FAIL ${name}: exit ${got_exit} (want ${want_exit}), calls ${got_calls} (want ${want_calls})"
    failures=$((failures + 1))
  fi
}

run_case "success-runs-once" "ok" 0 1
run_case "segfault-then-success-retries" "segv ok" 0 2
run_case "segfault-twice-fails" "segv segv" 139 2
run_case "ordinary-error-not-retried" "2" 2 1
# Another signal death (134 is SIGABRT): only the segfault is known to be transient.
run_case "other-signal-not-retried" "134" 134 1
SHELL_OPTS="set -e;" run_case "segfault-retried-under-set-e" "segv ok" 0 2
# The environment bootstrap runs uv as `python -m uv`, not through the `uv` function.
COMMAND="retry_on_segfault uv" run_case "wrapped-command-retried" "segv ok" 0 2

if ((failures > 0)); then
  echo "${failures} case(s) failed"
  exit 1
fi
echo "all cases passed"
