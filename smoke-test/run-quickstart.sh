#!/bin/bash
set -euxo pipefail

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "$DIR"

# installDev (Gradle start-up plus the venv) takes 1-2 min and the containers do
# not need it, so it runs in the background while compose starts. The venv is
# activated at the end of this script, which smoke.sh sources.
install_dev_pid=""
install_dev_log=""
if [[ "${SKIP_INSTALL_DEV:-}" != "true" ]]; then
  install_dev_log=$(mktemp)
  ../gradlew :smoke-test:installDev >"$install_dev_log" 2>&1 &
  install_dev_pid=$!
fi

mkdir -p ~/.datahub/plugins/frontend/auth/
echo "test_user:test_pass" >> ~/.datahub/plugins/frontend/auth/user.props

# Generate temporary token signing keys
DATAHUB_TOKEN_SERVICE_SIGNING_KEY=$(openssl rand -base64 32)
DATAHUB_TOKEN_SERVICE_SALT=$(openssl rand -base64 32)

echo "DATAHUB_VERSION = $DATAHUB_VERSION"
DATAHUB_SEARCH_IMAGE="${DATAHUB_SEARCH_IMAGE:=opensearchproject/opensearch}"
DATAHUB_SEARCH_TAG="${DATAHUB_SEARCH_TAG:=3.7.0}"
XPACK_SECURITY_ENABLED="${XPACK_SECURITY_ENABLED:=plugins.security.disabled=true}"
ELASTICSEARCH_USE_SSL="${ELASTICSEARCH_USE_SSL:=false}"
USE_AWS_ELASTICSEARCH="${USE_AWS_ELASTICSEARCH:=true}"

# Smoke settings come from the smoke job layer (smoke-test/env, see env/README.md), which compose
# reads through the job slot of each service's env_file list. Compose resolves a relative job dir
# from docker/profiles/, so the path is absolute. Mode follows the Docker-free launcher: ci when CI
# is set.
export DATAHUB_ENV_JOB_DIR="$DIR/env"
# Compose skips a missing job or extension folder silently (required: false), so check them here.
[[ -d "$DATAHUB_ENV_JOB_DIR" ]] || { echo "ERROR: DATAHUB_ENV_JOB_DIR $DATAHUB_ENV_JOB_DIR does not exist" >&2; exit 1; }
if [[ -n "${DATAHUB_ENV_EXTENSION_DIR:-}" ]]; then
  ext_dir="$DATAHUB_ENV_EXTENSION_DIR"; [[ "$ext_dir" == /* ]] || ext_dir="$DIR/../docker/profiles/$ext_dir"
  [[ -d "$ext_dir/docker" ]] || { echo "ERROR: DATAHUB_ENV_EXTENSION_DIR has no docker/ folder: $ext_dir/docker" >&2; exit 1; }
fi
DATAHUB_ENV_MODE=local
[[ -z "${CI+x}" ]] || DATAHUB_ENV_MODE=ci
export DATAHUB_ENV_MODE

# Usage-aggregation metrics tests wait for the next flush, so each one waited up to a
# full interval (compose default 30s). smoke-test/env/gms.env sets the same default, but compose
# resolves its ${KEY:-default} against the 30 that env/common/gms.env sets earlier, and the
# standalone consumers and system-update read the key from other files. Only the shell reaches
# them all.
export USAGE_AGGREGATION_FLUSH_INTERVAL_SECONDS="${USAGE_AGGREGATION_FLUSH_INTERVAL_SECONDS:-5}"

# The two settings left inline cannot move to the job layer without changing which services get
# them: the shell value reaches only the services that name the key. DATAHUB_TELEMETRY_ENABLED is
# named by every GMS and consumer service but by the debug system-update services only,
# KAFKA_LISTENER_CONCURRENCY by the MAE/MCE consumers except four postgres ones.
quickstart_compose() {
  DATAHUB_TELEMETRY_ENABLED=false \
  DOCKER_COMPOSE_BASE="file://$( dirname "$DIR" )" \
  DATAHUB_SEARCH_IMAGE="$DATAHUB_SEARCH_IMAGE" DATAHUB_SEARCH_TAG="$DATAHUB_SEARCH_TAG" \
  XPACK_SECURITY_ENABLED="$XPACK_SECURITY_ENABLED" ELASTICSEARCH_USE_SSL="$ELASTICSEARCH_USE_SSL" \
  USE_AWS_ELASTICSEARCH="$USE_AWS_ELASTICSEARCH" \
  DATAHUB_VERSION=${DATAHUB_VERSION} \
  KAFKA_LISTENER_CONCURRENCY=3 \
  DATAHUB_ACTIONS_IMAGE=acryldata/datahub-actions \
  DATAHUB_TOKEN_SERVICE_SIGNING_KEY=${DATAHUB_TOKEN_SERVICE_SIGNING_KEY} \
  DATAHUB_TOKEN_SERVICE_SALT=${DATAHUB_TOKEN_SERVICE_SALT} \
  DATAHUB_LOCAL_ACTIONS_ENV=$(pwd)/test_resources/actions/actions.env  \
  docker compose --project-directory ../docker/profiles --profile "${PROFILE_NAME:-quickstart-consumers}" "$@"
}

# CI can serve individual services from a previously published tag instead of
# rebuilding them (see .github/scripts/resolve_image_builds.sh), so print the
# tags compose actually resolved. A green test run against a stale image looks
# identical to a correct one without this.
echo "Resolved service images:"
resolved_images=$(quickstart_compose config --images)
echo "$resolved_images"

# A digest-pinned reference has to end at the digest. Trailing text means a
# compose template appended a variant suffix *outside* its ${VAR:-...}
# substitution, which the daemon rejects as "invalid reference format" only at
# `up` time -- minutes later, with no mention of which template is at fault.
# Fail here, where the offending reference can be named.
while read -r image; do
  [[ -n "${image}" ]] || continue
  if [[ "${image}" == *"@sha256:"* ]] && [[ ! "${image}" =~ @sha256:[0-9a-f]{64}$ ]]; then
    echo "ERROR: malformed digest reference: ${image}" >&2
    echo "       A digest must be the last element of the reference. Text after it" >&2
    echo "       usually means a compose template appends a suffix outside the" >&2
    echo "       \${VAR:-...} substitution that carries the pinned digest." >&2
    exit 1
  fi
done <<<"${resolved_images}"

# EXPECT_PR_TAGGED_IMAGES lists the docker repos CI built for this run. Each one
# has to come up on DATAHUB_VERSION; if it resolved to the reused tag instead,
# the tests would run against binaries that predate the change and still pass,
# because the reused images are known-good by construction. That is the one
# failure this whole mechanism has to make loud, so fail here rather than hand a
# green run back. Unset outside CI, where nothing is reused.
for repo in ${EXPECT_PR_TAGGED_IMAGES:-}; do
  resolved=$(echo "$resolved_images" | grep "/${repo}:" || true)
  if [[ -z "$resolved" ]]; then
    if [[ "${PROFILE_NAME:-quickstart-consumers}" == "quickstart-consumers" ]]; then
      # Default profile: every expected repository must resolve. An absent
      # service here means compose configuration regressed, and skipping would
      # quietly bypass the stale-image assertion.
      echo "ERROR: ${repo} was built for this run but does not resolve to any" >&2
      echo "       service in the default compose profile." >&2
      exit 1
    fi
    # A non-default profile (smoke: label / dispatch) legitimately runs fewer
    # services (e.g. quickstartPg has no MAE/MCE); assert only what it runs.
    echo "NOTE: ${repo} is not part of profile ${PROFILE_NAME}; skipping tag assertion"
    continue
  fi
  if [[ "$resolved" != *":${DATAHUB_VERSION}"* ]]; then
    echo "ERROR: ${repo} was built for this run but resolved to '${resolved}'," >&2
    echo "       not a ${DATAHUB_VERSION} tag. The tests would run against a stale image." >&2
    exit 1
  fi
done

quickstart_compose up -d --quiet-pull --wait --wait-timeout 900

if [[ -n "$install_dev_pid" ]]; then
  install_dev_rc=0
  wait "$install_dev_pid" || install_dev_rc=$?
  cat "$install_dev_log"
  rm -f "$install_dev_log"
  if [[ "$install_dev_rc" -ne 0 ]]; then
    echo "ERROR: :smoke-test:installDev failed with exit code $install_dev_rc" >&2
    exit "$install_dev_rc"
  fi
  set +x
  echo "Activating virtual environment"
  source venv/bin/activate
  set -x
fi
