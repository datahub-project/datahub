#!/bin/bash
#
# Download test artifacts from recent successful CI runs.
#
# This script uses resolve_workflow_runs.sh to fetch workflow runs and downloads
# test result artifacts, organizing them by run ID for later processing.

set -euxo pipefail

# Default values
OUTPUT_DIR="./dev-artifacts/test-results"
RUN_COUNT=3
WORKFLOW_NAME="e2e-tests.yml"
REPOSITORY=""
# Artifact name prefix to download. Default matches smoke-test result artifacts; override for
# other workflows (e.g. "build-and-test" for Gradle JUnit from build-and-test.yml).
ARTIFACT_PREFIX="Test Results (smoke tests)"
ALLOW_FAILED=false
EVENT=""
NO_FAIL_ON_EMPTY=false

# Parse arguments
usage() {
    cat <<EOF
Usage: $0 [OPTIONS]

Download test artifacts from recent CI runs.

OPTIONS:
    --output-dir DIR      Output directory for artifacts (default: ./dev-artifacts/test-results)
    --run-count N         Number of recent runs to download (default: 3)
    --workflow NAME       Workflow file name (default: e2e-tests.yml)
    --repository REPO     Repository in format owner/repo (default: auto-detect from git)
    --artifact-prefix STR Artifact name prefix to download (default: "Test Results (smoke tests)")
    --event EVENT         Only runs started by this event, e.g. push or schedule (default: any)
    --allow-failed        Also harvest completed-but-failed runs (default: off, success-only).
                          Only success and failure conclusions are selected; cancelled and
                          in-progress runs are always skipped.
    --no-fail-on-empty    Exit 0 and print a "NO_DATA=true" sentinel when no qualifying runs
                          or no artifacts are found (default: off, exits 1 on no runs).
    -h, --help            Show this help message

REQUIREMENTS:
    - GitHub CLI (gh) must be installed and authenticated
    - Must be run from within a git repository (unless --repository is specified)

EXAMPLE:
    # Smoke test weights (default prefix)
    $0 --output-dir ./dev-artifacts/test-results --run-count 3

    # Ingestion integration test weights (harvest per-batch junit artifacts)
    $0 --output-dir ./test-artifacts --run-count 3 \
        --workflow metadata-ingestion.yml --artifact-prefix "metadata-ingestion-test-results" \
        --allow-failed --no-fail-on-empty
EOF
    exit 1
}

while [[ $# -gt 0 ]]; do
    case $1 in
        --output-dir)
            OUTPUT_DIR="$2"
            shift 2
            ;;
        --run-count)
            RUN_COUNT="$2"
            shift 2
            ;;
        --workflow)
            WORKFLOW_NAME="$2"
            shift 2
            ;;
        --artifact-prefix)
            ARTIFACT_PREFIX="$2"
            shift 2
            ;;
        --repository)
            REPOSITORY="$2"
            shift 2
            ;;
        --event)
            EVENT="$2"
            shift 2
            ;;
        --allow-failed)
            ALLOW_FAILED=true
            shift
            ;;
        --no-fail-on-empty)
            NO_FAIL_ON_EMPTY=true
            shift
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo "Unknown option: $1"
            usage
            ;;
    esac
done

# Check for gh CLI
if ! command -v gh &> /dev/null; then
    echo "Error: GitHub CLI (gh) is not installed."
    echo "Install from: https://cli.github.com/"
    exit 1
fi

# Check gh authentication
if ! gh auth status &> /dev/null; then
    echo "Error: GitHub CLI is not authenticated."
    echo "Run: gh auth login"
    exit 1
fi

# Auto-detect repository if not specified
if [[ -z "$REPOSITORY" ]]; then
    if ! git rev-parse --git-dir &> /dev/null; then
        echo "Error: Not in a git repository and --repository not specified"
        exit 1
    fi

    # Get remote URL and extract owner/repo
    REMOTE_URL=$(git config --get remote.origin.url || echo "")
    if [[ -z "$REMOTE_URL" ]]; then
        echo "Error: No remote.origin.url found in git config"
        exit 1
    fi

    # Parse repository from various URL formats
    if [[ $REMOTE_URL =~ github.com[:/]([^/]+)/([^/.]+) ]]; then
        REPOSITORY="${BASH_REMATCH[1]}/${BASH_REMATCH[2]}"
    else
        echo "Error: Could not parse repository from remote URL: $REMOTE_URL"
        exit 1
    fi
fi

echo "============================================================"
echo "Downloading test artifacts"
echo "============================================================"
echo "Repository: $REPOSITORY"
echo "Workflow: $WORKFLOW_NAME"
echo "Run count: $RUN_COUNT"
echo "Artifact prefix: $ARTIFACT_PREFIX"
echo "Event: ${EVENT:-any}"
echo "Output directory: $OUTPUT_DIR"
if [[ "$ALLOW_FAILED" == "true" ]]; then
    echo "Mode: success + failure runs (--allow-failed)"
else
    echo "Mode: success-only runs"
fi
if [[ "$NO_FAIL_ON_EMPTY" == "true" ]]; then
    echo "Empty handling: soft-skip with NO_DATA sentinel (--no-fail-on-empty)"
else
    echo "Empty handling: fail on no runs"
fi
echo "============================================================"
echo

# Create output directory
mkdir -p "$OUTPUT_DIR"

# Run selection (created>= window, local sort) lives in resolve_workflow_runs.sh.
echo "Fetching recent workflow runs from master branch..."
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
resolve_args=(
    --workflow "$WORKFLOW_NAME"
    --repository "$REPOSITORY"
    --branch master
    --run-count "$RUN_COUNT"
)
if [[ -n "$EVENT" ]]; then
    resolve_args+=(--event "$EVENT")
fi
if [[ "$ALLOW_FAILED" == "true" ]]; then
    resolve_args+=(--allow-failed)
fi
if [[ "$NO_FAIL_ON_EMPTY" == "true" ]]; then
    resolve_args+=(--no-fail-on-empty)
fi
RUNS_JSON=$("$SCRIPT_DIR/resolve_workflow_runs.sh" "${resolve_args[@]}")

RUN_IDS=$(printf '%s' "$RUNS_JSON" | jq -r '.[].id')

if [[ -z "$RUN_IDS" ]]; then
    if [[ "$NO_FAIL_ON_EMPTY" == "true" ]]; then
        echo "NO_DATA=true"
        exit 0
    fi
    echo "Error: No qualifying workflow runs on master"
    exit 1
fi

# Convert to array (portable way without readarray)
RUN_ID_ARRAY=()
while IFS= read -r line; do
    RUN_ID_ARRAY+=("$line")
done <<< "$RUN_IDS"

echo "Found ${#RUN_ID_ARRAY[@]} successful runs:"
for run_id in "${RUN_ID_ARRAY[@]}"; do
    echo "  - Run ID: $run_id"
done
echo

# Track total artifacts successfully extracted across all runs. The download
# loop below runs in a subshell (piped input), so a counter file is used to
# propagate the count back to this shell for the empty-data check.
DOWNLOAD_COUNT_FILE=$(mktemp)
echo 0 > "$DOWNLOAD_COUNT_FILE"

# Download artifacts for each run
for run_id in "${RUN_ID_ARRAY[@]}"; do
    echo "------------------------------------------------------------"
    echo "Processing run ID: $run_id"
    echo "------------------------------------------------------------"

    RUN_DIR="$OUTPUT_DIR/run-$run_id"
    mkdir -p "$RUN_DIR"

    # List all artifacts for this run
    echo "Fetching artifact list..."
    # Pass the prefix via jq --arg (not shell interpolation) so a quote/backslash in it can't
    # break or inject into the jq program. Pipe to standalone jq since gh's --jq takes no --arg.
    ARTIFACTS=$(gh api --paginate "repos/$REPOSITORY/actions/runs/$run_id/artifacts" \
        | jq -c --arg prefix "$ARTIFACT_PREFIX" '.artifacts[] | select(.name | startswith($prefix)) | {name: .name, id: .id}')

    if [[ -z "$ARTIFACTS" ]]; then
        echo "Warning: No test result artifacts found for run $run_id"
        continue
    fi

    # Parse artifacts JSON and download each one
    echo "$ARTIFACTS" | jq -c '.' | while read -r artifact; do
        artifact_name=$(echo "$artifact" | jq -r '.name')
        artifact_id=$(echo "$artifact" | jq -r '.id')

        echo "  Downloading: $artifact_name"

        # Determine subdirectory based on artifact name
        if [[ $artifact_name =~ "pytests" ]]; then
            # Extract batch number if present
            if [[ $artifact_name =~ pytests[[:space:]]+([0-9]+) ]]; then
                batch_num="${BASH_REMATCH[1]}"
                artifact_subdir="$RUN_DIR/pytests-$batch_num"
            else
                artifact_subdir="$RUN_DIR/pytests-0"
            fi
        elif [[ $artifact_name =~ ^playwright-junit-([0-9]+)$ ]]; then
            # Each shard's artifact contains a same-named test-results/junit.xml; without a
            # per-shard subdirectory here, every shard after the first overwrites the last
            # extracted into the shared "other" dir, silently dropping 7/8 shards' data.
            artifact_subdir="$RUN_DIR/playwright-${BASH_REMATCH[1]}"
        elif [[ $artifact_name =~ ^metadata-ingestion-test-results-([0-9]+)$ ]]; then
            # Same problem for metadata-ingestion: every unit test shard writes
            # test-results/junit.quick.xml, so a shared dir keeps one shard's timings.
            artifact_subdir="$RUN_DIR/metadata-ingestion-${BASH_REMATCH[1]}"
        else
            artifact_subdir="$RUN_DIR/other"
        fi

        mkdir -p "$artifact_subdir"

        # Download artifact (gh will create a zip file)
        if gh api "repos/$REPOSITORY/actions/artifacts/$artifact_id/zip" > "$artifact_subdir/artifact.zip" 2>/dev/null; then
            # Unzip artifact
            if unzip -q "$artifact_subdir/artifact.zip" -d "$artifact_subdir" 2>/dev/null; then
                rm "$artifact_subdir/artifact.zip"
                echo "    ✓ Downloaded and extracted to: $artifact_subdir"
                echo $(( $(cat "$DOWNLOAD_COUNT_FILE") + 1 )) > "$DOWNLOAD_COUNT_FILE"
            else
                echo "    ✗ Failed to extract artifact"
                rm -f "$artifact_subdir/artifact.zip"
            fi
        else
            echo "    ✗ Failed to download artifact"
        fi
    done

    echo "  Completed run $run_id"
    echo
done

TOTAL_DOWNLOADS=$(cat "$DOWNLOAD_COUNT_FILE")
rm -f "$DOWNLOAD_COUNT_FILE"

# Soft-skip when no artifacts were harvested across all runs.
if [[ "$TOTAL_DOWNLOADS" -eq 0 ]]; then
    if [[ "$NO_FAIL_ON_EMPTY" == "true" ]]; then
        echo "NO_DATA=true"
        exit 0
    fi
    echo "Error: No test result artifacts were downloaded from any run"
    exit 1
fi

echo "============================================================"
echo "Download complete!"
echo "============================================================"
echo "Artifacts saved to: $OUTPUT_DIR"
echo
echo "Directory structure:"
ls -lh "$OUTPUT_DIR" | tail -n +2 | awk '{print "  " $9}'
echo
echo "Next step: Generate test weights with:"
echo "  python .github/scripts/generate_test_weights.py \\"
echo "    --input-dir $OUTPUT_DIR \\"
echo "    --pytest-output ./dev-artifacts/generated-weights/pytest_weights.json"
