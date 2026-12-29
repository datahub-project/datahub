# Selective CI for Integration Tests

The selective CI system runs only the integration tests relevant to the connectors changed in a PR, instead of running the full integration test suite every time.

## How it works

The `scripts/selective_ci_checks.py` script analyzes the list of changed files in a PR and decides which integration tests to run:

1. **If any file outside `source/{connector}/` changed** (e.g. `api/`, `emitter/`, `setup.py`, `metadata-models/`), it runs the full test suite — these are core changes that could affect any connector.

2. **If only connector source files changed**, it builds a targeted test matrix:

   - Each changed connector's integration tests are included.
   - If a connector imports from another connector (e.g. `bigquery_v2` imports from `sql/`), changing `sql/` also triggers `bigquery_v2` tests. Dependencies are resolved automatically by parsing Python imports with `ast`.

3. **Integration test or golden file changes** trigger that specific connector's tests (e.g. editing `tests/integration/powerbi/golden.json` runs PowerBI tests). Files directly in `tests/integration/` (not in a subdirectory) trigger the full suite since they are shared test infrastructure.

4. **Script-only, doc-only, or unit-test-only changes** skip integration tests entirely.

## Python versions and performance tests

Pull requests run every job on Python 3.11 only and skip `testPerformance`. Pushes to `master` and `releases/**`, published releases and manual runs keep the full matrix: `testQuick` on 3.11, 3.12 and 3.13, integration tests on 3.11 and 3.13, and `testPerformance` on 3.11. A problem that only shows on a newer Python is therefore caught after merge. To get the full matrix before merging, for example for a dependency bump or a change to version-specific code, add the `run-all-ingestion-tests` label to the PR.

## Unit test shards

`testQuick` runs as 4 parallel jobs per Python version (`QUICK_SHARDS` in the workflow). Each job sets `DATAHUB_UNIT_TEST_SHARD=<index>/<count>`, and `tests/conftest.py` gives every file under `tests/unit/` to exactly one shard. It balances them by the durations in `tests/integration_test_weights.json`, which the weekly Update Test Weights workflow refreshes from CI runs. A new file gets the median file weight until then. A shard does not import other shards' files. The repository-wide checks (lock file, generated JSON, connector mappings) run on shard 0 only.

To reproduce one shard locally:

```bash
DATAHUB_UNIT_TEST_SHARD=1/4 pytest tests/unit -m 'not integration'
```

## Connector discovery

Connectors are discovered automatically through two complementary mechanisms:

### 1. Convention-based discovery

If `source/{name}/` exists and `tests/integration/{name}/` exists, the connector is registered automatically — no configuration needed.

For single-file connectors (`source/feast.py`, etc.), the corresponding `tests/integration/feast/` directory is matched with exact-path semantics.

### 2. Entry-point-based discovery

For connectors whose source lives inside a **shared directory** (e.g. `source/sql/`, `source/usage/`), the system reads the `datahub.ingestion.source.plugins` entry points from `setup.py` to map each integration test directory to its source module. This enables **per-file narrowing**: changing `source/sql/clickhouse.py` runs only `tests/integration/clickhouse/`, not all other SQL connector tests.

When a file in a shared directory has no entry-point match (e.g. `source/sql/sql_common.py`, which is a shared utility), narrowing is disabled for that change and the import graph is consulted instead — so all connectors that import from `sql/` get their tests triggered.

## Affected connectors

Besides the test matrix, the script reports `affected_connectors`: the `setup.py` plugin names whose source changed in the PR, directly or through an import. The list includes connectors that have no integration tests in this repository. For example, changing `source/aws/glue.py` lists `glue` while the test matrix stays empty. Integration test and golden file changes are not counted, and the list is empty when the full suite runs. Selection follows the import graph at the source-directory level, so a change to a shared helper (e.g. `source/aws/aws_common.py`) lists every plugin in the dependent directories, not only the ones that call the changed code.

The connector tests trigger (`.github/workflows/connector-tests-trigger.yml`) maps these names to the connectors tested in `acryldata/connector-tests`. When that repository adds a connector, add its plugin names to that mapping.

## When you need `connector.yaml`

A `connector.yaml` file in the source directory is only required for exceptions:

### Non-matching directory names

If the test directory name differs from the source directory name:

```yaml
# Example: src/datahub/ingestion/source/myconnector/connector.yaml
# (hypothetical — only needed when the test dir name doesn't match the source dir name)
test_path: tests/integration/my-connector-tests/
```

### Extra source paths

If a connector's source spans multiple directories:

```yaml
# src/datahub/ingestion/source/powerbi/connector.yaml
extra_source_paths:
  - src/datahub/ingestion/source/powerbi_report_server/
  - src/datahub/ingestion/source/common/m_query/
```

An extra source path may sit inside another source directory, as `common/m_query/` sits inside the shared `common/`. A changed file belongs to the connector with the longest matching path, so a change under `common/m_query/` runs the Power BI tests and the tests of connectors that import `common/m_query/`, not the tests of every connector that imports `common/`. A connector whose extra source path changed is never narrowed by entry point, so a PR that also changes a Power BI entry-point module still reaches those importers.

### Extra test paths

If a connector's tests span multiple directories:

```yaml
# Example: src/datahub/ingestion/source/myconnector/connector.yaml
# (hypothetical — only needed when a connector has more than one test directory)
extra_test_paths:
  - tests/integration/myconnector-extra/
```

### Connectors with unit tests only

If a connector has no integration tests and its unit tests (which run in `testQuick` on every PR) cover it, say so explicitly:

```yaml
# src/datahub/ingestion/source/myconnector/connector.yaml
integration_tests: false
```

A change to that connector then runs no integration tests. Without this, it trips the safety net below and runs the full integration suite. Connectors that import from it still get their own tests through the import graph. `--validate` rejects `integration_tests: false` on a connector that has integration tests.

Connectors that live inside a shared source directory (like `source/sql/`) do **not** need a `connector.yaml` — their tests are discovered automatically via entry-point analysis.

## Adding a new connector

### If your test directory name matches your source directory name

Nothing to do. Create `source/myconnector/` and `tests/integration/myconnector/`, and the selective CI system will discover it automatically.

### If your test directory name differs

Create a `connector.yaml` in your source directory:

```yaml
# src/datahub/ingestion/source/myconnector/connector.yaml
test_path: tests/integration/my-connector-tests/
```

### If your connector lives inside a shared source directory (e.g. `source/sql/`)

Nothing to do. Register the connector as an entry point in `setup.py` — the selective CI system reads entry points automatically to map your connector to its test directory. When your connector's source file changes, only its tests run. When a shared utility (like `sql_common.py`) changes, the full set of SQL connector tests runs via import-graph analysis.

## Running the script locally

```bash
# See what would run for a given set of changes
# Requires a git checkout with origin/<base-ref> reachable (i.e. git fetch first)
cd metadata-ingestion
python scripts/selective_ci_checks.py --dry-run --base-ref master

# Validate all connector.yaml mappings
python scripts/selective_ci_checks.py --validate

# Force full suite (used by the run-all-ingestion-tests label)
python scripts/selective_ci_checks.py --force-all
```

## How import analysis works

The `build_import_graph()` function:

1. Scans every `.py` file in each connector's source directory
2. Parses `import` and `from ... import` statements using Python's `ast` module
3. Maps imported modules back to known connector source directories
4. Builds a dependency graph: `connector_a → {connector_b, connector_c}`

When `connector_b` changes, the graph is consulted to find all connectors that import from it, and their tests are added to the matrix.

This catches non-obvious dependencies like `dbt` importing `sql/sql_types.py` — something a human maintaining a manual dependency list would likely miss.

## Safe defaults

- **Unknown files** under `source/` that don't belong to any known connector trigger the full suite.
- **Non-connector files** (api/, emitter/, setup.py, metadata-models/) always trigger the full suite.
- **Shared test infrastructure** (files directly in `tests/integration/`, e.g. `conftest.py`) triggers the full suite.
- **Documentation files** (`.md`) anywhere under `metadata-ingestion/` or `metadata-models/` are ignored, including inside connector source directories. They don't affect runtime behavior. All other file types follow the rules above.
- The `run-all-ingestion-tests` label on a PR forces the full suite regardless of changes, on every Python version.
- If the detection script crashes, the gate job fails the PR — it never silently passes.
- **Safety net**: if changed source directories produce no test matrix entries (e.g. a source dir with no test path and no entry-point coverage), the full suite runs with a warning — changed code is never silently untested. Connectors marked `integration_tests: false` are exempt.

## `connector.yaml` reference

| Field                | Required | Description                                                                                   |
| -------------------- | -------- | --------------------------------------------------------------------------------------------- |
| `test_path`          | No       | Override the default test directory (default: `tests/integration/{source_dir_name}/`)         |
| `extra_source_paths` | No       | Additional source directories covered by this connector's tests                               |
| `extra_test_paths`   | No       | Additional test directories for this connector                                                |
| `test_paths`         | No       | Legacy list form of test directories (validate-only; prefer `test_path` + `extra_test_paths`) |
| `integration_tests`  | No       | `false` for a connector covered by unit tests only; exempts it from the safety net            |

Shared base directories (like `source/sql/`, `source/usage/`) no longer need a `connector.yaml` — entry-point analysis handles test discovery for all connectors within them automatically.
