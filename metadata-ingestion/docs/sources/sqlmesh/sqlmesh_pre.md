### Overview

The `sqlmesh` source plugin reads SQLMesh project metadata directly from the SQLMesh Python
API—no running SQLMesh server is required. It emits Dataset entities on the
`urn:li:dataPlatform:sqlmesh` platform and links each one to its corresponding warehouse
view (Snowflake, BigQuery, DuckDB, etc.) as a sibling, so DataHub merges both into a
single unified view in the UI.

### Prerequisites

- Python 3.9 or later
- The `sqlmesh` Python package installed in the ingestion environment:
  `pip install 'acryl-datahub[sqlmesh]'`
- Read access to the SQLMesh project directory (config files and model SQL)
- If using a remote gateway (Snowflake, BigQuery, etc.), valid gateway credentials
  in the SQLMesh project config—the source plugin loads the SQLMesh context which opens
  a connection to resolve model metadata

#### Concepts and setup

The rest of this section covers the concepts and setup you need before configuring
a recipe.

#### Project location: local, S3, or Git

`project_path` accepts three kinds of location, so the SQLMesh project does not have to
be checked out next to the ingestion process:

- **Local directory** (default) — a filesystem path, e.g. `project_path: /opt/sqlmesh_project`.
- **S3 prefix** — `project_path: s3://my-bucket/sqlmesh_project` with an `aws_connection`
  block for credentials. The entire prefix is downloaded to a temporary directory for the
  run, so the whole project tree (config, `models/`, `audits/`, `macros/`, seeds) must live
  under that prefix.
- **Git repository** — a `git_info` block shallow-clones the repo (authenticated with an SSH
  deploy key); `project_path` is then interpreted _relative to the checkout_ (`.`, the
  default, is the repo root; use a subdirectory such as `sqlmesh/` when the project isn't at
  the root).

```yaml
# S3
source:
  type: sqlmesh
  config:
    project_path: s3://my-bucket/sqlmesh_project
    aws_connection:
      aws_region: us-east-1
      # aws_access_key_id / aws_secret_access_key, aws_role, or an instance profile

# Git
source:
  type: sqlmesh
  config:
    git_info:
      repo: https://github.com/my-org/my-sqlmesh-repo
      branch: main
      deploy_key_file: /secrets/sqlmesh_deploy_key
    project_path: sqlmesh # relative to the repo root
```

#### Fingerprint table abstraction

SQLMesh internally manages model versions through **fingerprint tables**—versioned physical
tables with hashes in their names (e.g., `schema.model__47716296`). These are implementation
details that track snapshots and enable efficient incremental processing. The connector
automatically abstracts away this complexity: fingerprint tables are never exposed in DataHub.

Instead, users see only the **logical views** (clean published model names like `schema.model`)
and the **physical source tables** that feed into them. This keeps the data lineage graph
clean and focused on business semantics, not internal versioning mechanics.

#### Sibling stitching

For sibling URNs to stitch correctly, the `sqlmesh` connector and your warehouse connector
must agree on the dataset name. Key config options:

- **`target_platform_instance`** — must match the `platform_instance` in your warehouse recipe exactly.
- **`default_catalog`** — required when SQLMesh model names are two-part (`schema.model`) but
  your warehouse connector emits three-part URNs (`catalog.schema.table`).
- **`convert_urns_to_lowercase`** — auto-enabled for Snowflake; set manually for other
  case-folding warehouses.

#### Variables in model names

External models can use SQLMesh variables in their names, e.g. `name: my_db.@{src_schema}.@{src_table}`
in `external_models/*.yaml`. SQLMesh keeps such a name as written but renders the variables in the
models that read the table, so the connector renders the name the same way: with the project's
`variables`, the `variables` of the model's own gateway on top and the built-in `gateway` variable,
split into parts the way the model's dialect quotes it, and normalized as SQLMesh normalizes table names
(with the model's own default catalog). The external model then gets the URN of the table it stands
for, and its dependents' lineage reaches it.

- **Several gateways:** each model is rendered with its own gateway's variables, catalog and dialect, and
  a dependent is matched only to models in its own gateway's context. A model on another gateway whose
  SQL uses the same variables reads that gateway's table, as in SQLMesh.
- **Several repos:** if the SQLMesh Context loads more than one repo, each repo's `variables` apply to
  its own models.
- **The same external declared on several gateways** keeps one dataset per gateway. An audit results
  file that names it by its unrendered name can't be matched to one of the ingested copies; its run
  events are skipped with a warning, so name such models by their rendered name there.

The name is used as written, with a warning in the run report, when a variable isn't defined for the
model's gateway, or its value is empty, null, a list or a mapping, or holds a dot (including a decimal
number) or a quote character, or starts or ends with whitespace (DataHub dataset names separate parts
with dots), or the gateway's variables can't be read, or the model's repo can't be told, or the name
can't be rendered, or it renders to another model's name. A value that itself references a variable is
left as written, as SQLMesh does, with a warning.

#### Column-level lineage

SQLMesh parses all SQL through [SQLGlot](https://github.com/tobymao/sqlglot), so
column-level lineage is available natively for all SQL models without any additional
configuration. Python models (ibis, pandas) do not have column-level lineage available.

#### Data quality audits

SQLMesh audit definitions (`not_null`, `unique_values`, `unique_combination_of_columns`,
`number_of_rows`, `forall`, `accepted_range`, `accepted_values`) are emitted as typed
DataHub [Assertion](https://docs.datahub.com/docs/managed-datahub/observe/assertions)
entities and appear on the **Validation** tab of each dataset.

To surface pass/fail run results on the Validation tab, produce a JSON results file
and point `audit_results_path` at it. The expected format is described in the config
reference below.

#### Multi-gateway projects

SQLMesh projects can declare multiple gateways targeting different warehouses
(e.g. staging models on BigQuery, curated models on Snowflake). The connector
reads `ctx.engine_adapters` to discover every gateway and routes each model's
sibling URN to the correct warehouse platform automatically.

Configuration:

- Top-level `target_platform` / `target_platform_instance` / `default_catalog`
  continue to apply to the project's **default** gateway (`default_gateway:`
  in the SQLMesh config).
- `gateway_overrides:` provides per-gateway values for any non-default
  gateway. Each entry takes the same four fields, all optional. Anything
  omitted is auto-detected from the gateway's connection config or falls
  back to the project-level default.

Example multi-gateway recipe:

```yaml
source:
  type: sqlmesh
  config:
    project_path: /path/to/sqlmesh_project
    target_platform: snowflake # for the default gateway
    target_platform_instance: prod_snowflake
    default_catalog: analytics
    gateway_overrides:
      bigquery_lake:
        target_platform: bigquery
        target_platform_instance: prod_bigquery
        default_catalog: lake-prod
      duckdb_sandbox:
        target_platform: duckdb
        target_platform_instance: dev_duckdb
```

For a single-gateway project just omit `gateway_overrides` — behaviour is
unchanged.

#### Authentication and secrets

Two kinds of credentials matter for an ingest run:

| Credential                                  | Where it lives                                 | How to provide it                                                                           |
| ------------------------------------------- | ---------------------------------------------- | ------------------------------------------------------------------------------------------- |
| **DataHub GMS token**                       | DataHub sink config                            | `${DATAHUB_TOKEN}` interpolated in the recipe                                               |
| **Tobiko Cloud token** (Enterprise only)    | This connector's config                        | `tobiko_cloud_token: ${TOBIKO_TOKEN}` _or_ `tobiko_cloud_token_file: ${SECRETS_DIR}/tobiko` |
| **Warehouse credentials** (Snowflake, etc.) | SQLMesh project's `config.yaml` or `config.py` | SQLMesh's own env-var interpolation — `password: ${SNOWFLAKE_PASSWORD}` etc.                |

The two patterns the connector itself supports:

1. **Env-var inline** — every config field is interpolated by DataHub's YAML
   loader, so any `${ENV_VAR}` reference works. Use this for tokens that
   change rarely.

2. **Env-var-specified file path** — for tokens that rotate (Kubernetes
   projected secret volumes etc.) point a `*_file` field at the mount path:

   ```yaml
   source:
     type: sqlmesh
     config:
       tobiko_cloud_token_file: ${SECRETS_DIR}/tobiko-cloud-token
   ```

   File reads go through a 60-second TTL cache so the connector picks up
   rotated tokens within one cache window without restarting the ingestion
   process.

For multi-gateway projects, every gateway in the SQLMesh project must have
working credentials at ingest time — SQLMesh opens a connection per
gateway when loading the Context. Set those credentials via env vars in
the SQLMesh project's `config.yaml`:

```yaml
gateways:
  snowflake_prod:
    connection:
      type: snowflake
      user: ${SNOWFLAKE_USER}
      password: ${SNOWFLAKE_PASSWORD}
      account: ${SNOWFLAKE_ACCOUNT}
  bigquery_lake:
    connection:
      type: bigquery
      method: service-account
      keyfile: ${BIGQUERY_KEYFILE}
```

The connector inherits whatever credentials SQLMesh resolves; it never
reads warehouse creds directly. If a gateway can't open its connection
the corresponding models still get URN routing (sibling stitching uses
metadata only), but volume / freshness signals that need
`ctx.engine_adapter` will skip for that gateway and the report shows
`has_warehouse_query_access: False`.

#### Warehouse permissions

The connector inherits whatever SQLMesh's gateway has. The minimum the
SQLMesh user / service account needs at ingestion time:

- **Read on the SQLMesh state schema** (`sqlmesh__*`, or the configured
  `state_connection` schema). Used to read `snapshot.updated_ts` for
  freshness and `snapshot.table_name()` for the authoritative fingerprint
  name. Without this the connector still emits assertion **definitions**
  but skips the freshness OperationAspect and the volume row count.
- **`SELECT` on the fingerprint tables** themselves
  (`<catalog>.sqlmesh__<schema>.*`). Used for the `SELECT COUNT(*)`
  query that populates `DatasetProfile.rowCount` for the volume
  assertion baseline.
- **No write privileges needed** — the connector is read-only.

If you're using a Tobiko Cloud deployment the state-store read is
fulfilled by the cloud API token; the warehouse read still applies.

#### The SQLMesh project directory is required

Unlike state and warehouse access (which the connector can degrade
around), the **SQLMesh project files themselves are mandatory**.
SQLMesh's Python API loads everything — model SQL, audits, macros,
the gateway config — from a directory; there is no API path that
returns model metadata without it. If the connector can't read
`config.yaml` / `config.py` at `project_path`, ingestion fails fast.

This affects deployment in a few ways depending on where the project
lives:

- **Same repo as the warehouse / dbt project**: trivial — the project
  is in the working tree, point `project_path` at it.
- **Separate repo**: clone or sync the SQLMesh project alongside the
  recipe at ingest time. In CI this is typically a second
  `actions/checkout` for the SQLMesh repo. In Kubernetes a `git-sync`
  sidecar (or initContainer that does a shallow clone) is the standard
  pattern, both for keeping the project current and for avoiding a
  full image rebuild on every commit.
- **Tobiko Cloud-managed projects**: the source files still live in
  the user's git repo even when state is in Tobiko Cloud — Tobiko
  Cloud doesn't host the SQL. Same patterns apply.
- **Project doesn't fit on the ingestion host** (very large repos):
  the connector only reads the files; no SQLMesh-side execution
  happens during ingest. A sparse-checkout limited to the SQLMesh
  project subtree is sufficient.

What the connector reads from the project at ingestion time:

- `config.yaml` / `config.py` — for the gateway list and SQLMesh
  defaults
- `models/**/*.sql` and `models/**/*.py` — model definitions, audits,
  lineage
- `audits/**` and `macros/**` — referenced by models
- `external_models.yaml` — declared external sources (Category 2)

Optional / read separately from a configured path:

- `audit_results_path` JSON — produced externally by
  `sqlmesh audit --output` or your own tooling; outside `project_path`

#### What works with vs without state-store access

The connector probes three capabilities once at Context load
(`has_state`, `has_warehouse_query`, `has_graph`) and surfaces them in
the report. Different emissions depend on different probes.

**Happy path — all three available:**

| Emission                                        | Depends on                                                                                                                 |
| ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| Dataset entities + schema + lineage             | nothing (just project files)                                                                                               |
| Sibling URN routing                             | nothing                                                                                                                    |
| Assertion **definitions** (audit only)          | nothing                                                                                                                    |
| Assertion **run events** (audit pass/fail)      | `audit_results_path` JSON file (no probes needed)                                                                          |
| Volume `DatasetProfile.rowCount`                | `include_profiling: true` (default) + `has_state` (for authoritative fingerprint name) + `has_warehouse_query` (for COUNT) |
| Pipeline `OperationAspect.lastUpdatedTimestamp` | `has_state` (for `snapshot.updated_ts`)                                                                                    |

**Minimal path — state store unavailable** (`has_state: false`):

The connector still emits the full metadata model — datasets, schema,
column-level lineage, audits, assertion definitions, siblings,
containers, ownership, tags. The audit assertions are `CUSTOM` (SQLMesh
runs them, DataHub records the definition and the pass/fail run events
from `audit_results_path`), so they populate the Validation tab
regardless of state availability. What you **lose**:

- `OperationAspect` for fingerprint rebuild timestamps — DataHub doesn't
  see "when did SQLMesh last apply this model".
- `DatasetProfile.rowCount` from this connector — your warehouse
  connector still profiles the underlying table, so volume baselines
  for Cloud Monitor flow through the warehouse connector instead.

Reasons you'd land in this state:

- **Tobiko Cloud without a token**: the connector falls back to a local
  DuckDB stub for state; `has_state` is technically `True` against the
  stub but useless. Set `tobiko_cloud_token` to recover.
- **State schema permissions** the SQLMesh role doesn't have.
- **Fresh project that has never run `plan/apply`**: the state schema
  exists but is empty; nothing to skip into.

Minimal recipe that explicitly opts out of state-dependent emissions
(useful for environments where the state store is off-limits and you
want a clean ingest report without the "skipped" warnings):

```yaml
source:
  type: sqlmesh
  config:
    project_path: /path/to/sqlmesh_project
    gateway: snowflake_prod
    target_platform_instance: prod_snowflake
    default_catalog: ANALYTICS
    sqlmesh_platform_instance: prod
    include_column_lineage: true
    include_profiling: false # skip SELECT COUNT(*) queries and the warehouse connectivity probe
    convert_urns_to_lowercase: true
    # OperationAspect + DatasetProfile are emitted when state/warehouse are reachable.
    # Create freshness/volume monitors in DataHub against those timeseries.
    stateful_ingestion:
      enabled: true
```

What this gives you: **complete dataset metadata, the audit Validation tab, and
Operation/Profile timeseries for the monitors you create.** Strictly less than
the happy path, but still the bulk of the value.

#### Real-world configuration examples

End-to-end Snowflake setup, the most common case:

```yaml
# In your SQLMesh project's config.yaml
gateways:
  snowflake_prod:
    connection:
      type: snowflake
      user: ${SNOWFLAKE_USER}
      password: ${SNOWFLAKE_PASSWORD}
      account: ${SNOWFLAKE_ACCOUNT}
      warehouse: COMPUTE_WH
      role: SQLMESH_ROLE
      database: ANALYTICS # the catalog SQLMesh writes to
default_gateway: snowflake_prod
model_defaults:
  dialect: snowflake
```

```yaml
# DataHub ingestion recipe
source:
  type: sqlmesh
  config:
    project_path: /path/to/sqlmesh_project
    gateway: snowflake_prod
    # target_platform auto-detects to "snowflake" from the gateway dialect
    target_platform_instance: prod_snowflake # must match Snowflake connector
    default_catalog: ANALYTICS # set when SQLMesh model names are 2-part
    environment: prod # SQLMesh environment to ingest from
    sqlmesh_platform_instance: prod # namespace for urn:li:dataPlatform:sqlmesh
    include_column_lineage: true
    convert_urns_to_lowercase: true # Snowflake auto-folds — required for stitching
    stateful_ingestion:
      enabled: true
      remove_stale_metadata: true

sink:
  type: datahub-rest
  config:
    server: ${DATAHUB_GMS_URL}
    token: ${DATAHUB_TOKEN}
```

Env vars expected at runtime: `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`,
`SNOWFLAKE_ACCOUNT`, `DATAHUB_GMS_URL`, `DATAHUB_TOKEN`.

##### BigQuery service-account JSON

```yaml
# SQLMesh config.yaml
gateways:
  bigquery_lake:
    connection:
      type: bigquery
      method: service-account
      keyfile: ${GOOGLE_APPLICATION_CREDENTIALS} # path to JSON key
      project: my-gcp-project
default_gateway: bigquery_lake
model_defaults:
  dialect: bigquery
```

`GOOGLE_APPLICATION_CREDENTIALS` may point at a path mounted by a
secret manager (GCP Secret Manager, K8s projected secret, etc.). The
file is read by the BigQuery client library directly; the connector
itself doesn't touch it.

##### Tobiko Cloud Enterprise

```yaml
source:
  type: sqlmesh
  config:
    project_path: /path/to/sqlmesh_project
    gateway: snowflake_prod # must be set so tobikodata knows which gateway
    # Either inline:
    tobiko_cloud_token: ${TOBIKO_CLOUD_TOKEN}
    # OR file-based (preferred for K8s with rotated tokens):
    tobiko_cloud_token_file: ${SECRETS_DIR}/tobiko-cloud-token
    # Only needed when the project's config.py doesn't already declare it
    # tobiko_cloud_url: https://my-org.tobiko.cloud
```

Without a token, the connector falls back to a local DuckDB stub for
state — model definitions still load from project files, but
`snapshot.updated_ts` and other state-derived signals are unavailable
(`has_state_store_access: False` in the report).

##### Running in Kubernetes

The connector ships no special K8s requirements. Common setup:

- Mount the SQLMesh project as a `configMap` or `git-sync` sidecar.
- Mount warehouse credentials and the Tobiko Cloud token via
  **projected secret volumes** under e.g. `/var/run/secrets/`. Point
  `tobiko_cloud_token_file` at the mount path. The 60-second TTL cache
  means token rotation is picked up within one cache window without
  pod restart.
- Set `SECRETS_DIR` so the env-var-interpolation pattern shown above
  works without hardcoding paths.
- Run the connector as a `CronJob` or via Airflow / Dagster /
  GitHub Actions on whatever cadence makes sense for your refresh
  rate (commonly once per day, aligned with the SQLMesh apply cron).

##### Running in CI/CD (GitHub Actions example)

```yaml
- name: Ingest SQLMesh metadata to DataHub
  env:
    SNOWFLAKE_USER: ${{ secrets.SNOWFLAKE_USER }}
    SNOWFLAKE_PASSWORD: ${{ secrets.SNOWFLAKE_PASSWORD }}
    SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
    DATAHUB_GMS_URL: ${{ secrets.DATAHUB_GMS_URL }}
    DATAHUB_TOKEN: ${{ secrets.DATAHUB_TOKEN }}
  run: |
    pip install 'acryl-datahub[sqlmesh]'
    datahub ingest -c recipe.yml
```

Run this step **after** your `sqlmesh plan` / `sqlmesh apply` step in
the same workflow so the freshness `OperationAspect` reflects the
just-completed rebuild, and so the optional `audit_results_path` JSON
(if you produce one with `sqlmesh audit --output`) shows the latest
pass/fail.
