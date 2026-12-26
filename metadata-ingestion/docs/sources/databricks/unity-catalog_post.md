### Capabilities

#### Genie Agents

Set `include_genie_spaces: true` to ingest Genie Agents as external AI agents.
Use `genie_space_pattern` to filter by space ID. The ingestion identity needs
at least **CAN EDIT** on each selected space to export its configuration through
the [Genie management API](https://databricks-sdk-py.readthedocs.io/en/latest/workspace/dashboards/genie.html).

The connector extracts names, descriptions, text instructions, and Databricks
platform associations. Agent identity uses the workspace URL, space ID, and
environment, so renaming a space does not change its URN. Keep the workspace URL
stable between runs.

Tables and metric views listed in the exported configuration become upstream
datasets, using the same dataset URNs as ordinary Unity Catalog ingestion.
These edges describe configured dependencies, not observed query activity.
Set `include_table_lineage: false` to disable their emission.

Genie discovery is workspace-wide and independent of catalog, schema, and table
filters. Dependencies can reference datasets excluded by those filters. Spaces
returned by the API are ingested independently; dashboard companion spaces are
not folded into dashboards. Workspace folder containers, SQL function tools,
benchmarks, and runtime access history are not extracted.

A space that cannot be exported, an incomplete or invalid export, an unsupported
export version, or an oversized metadata payload is reported as a warning. The
warning names the space ID and, when relevant, the bad identifier or the aspect
that exceeded the payload limit. If that agent was ingested on a previous run,
it is kept so stateful stale-entity deletion does not remove it, and deletion
continues for the rest of the run. A failure while listing spaces is also
reported as a warning. Because the full set of spaces is unknown, every
previously ingested agent is kept for that run; stale-entity deletion still runs
for tables, views, notebooks, and other Unity Catalog entities. An unexpected
error is reported as an ingestion failure, which skips stale-entity deletion for
the whole run. Export versions 1 and 2 are supported.
Oversized metadata is rejected before any aspects for that space are emitted;
instructions and declared dependencies are not silently truncated.
A valid empty source list emits empty lineage to remove obsolete dependencies
when `incremental_lineage` is disabled (the default). With `incremental_lineage`
enabled, new dependencies are added and previously reported dependencies remain.

The server must include the `aiAgent` entity (DataHub v1.7.0 or later).

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Metric Views

[Unity Catalog Metric Views](https://docs.databricks.com/aws/en/metric-views/) are first-class semantic layer assets that expose dimensions and measures via a YAML specification. DataHub labels them with the `Metric View` subtype whenever the installed `databricks-sdk` can identify them (see below). Reading their YAML, described below, is opt-in with `include_metric_views: true`.

```yaml
source:
  type: unity-catalog
  config:
    include_metric_views: true
    metric_view_pattern:
      allow:
        - my_catalog\.analytics\..*
```

When enabled, each metric view emits:

- A `Metric View` subtype so it is distinguishable from regular tables and views in the UI.
- A `ViewProperties` aspect carrying the raw YAML body with `viewLanguage: YAML`. The `materialized` flag is set when the YAML contains `materialization: materialized` (v0.1 string form) or any `materialization:` object (v1.1 form).
- The dataset description, taken from the YAML top-level `comment` when present (falls back to the underlying Unity Catalog table comment otherwise).
- Upstream lineage parsed from the YAML `source` and `joins[].source` fields. Both 3-part (`catalog.schema.table`) and 2-part (`schema.table`, resolved against the metric view's own catalog) identifiers are supported, as are backtick-quoted parts (`` `db.with.dots`.schema.table ``). Nested join hierarchies (snowflake-style joins) are walked recursively — every join target along the chain becomes an upstream, and every alias along the chain becomes resolvable in dimension and measure expressions.
- Column-level lineage parsed from each `fields[].expr` / `dimensions[].expr` / `measures[].expr` using the Databricks SQL dialect (requires `include_column_lineage: true`, which is the default). Unqualified columns map to the source table; `<join_name>.column` references map through the join's `source`.
- Intra-view field-to-field lineage for `MEASURE(name)` composable measure references. A measure expressed as `MEASURE(total_revenue) / MEASURE(order_count)` emits two upstream edges to the `total_revenue` and `order_count` measures within the same metric view dataset. Matching is case-insensitive; the emitted URN uses the canonical case from the spec.
- A `Dimension` tag on schema fields matching a YAML `fields[].name` or `dimensions[].name`, and a `Measure` tag on those matching `measures[].name`. Measures with a non-empty `window:` block get an additional `Window Measure` tag alongside `Measure`.
- Per-column descriptions taken from the YAML `fields[].comment` / `dimensions[].comment` / `measures[].comment` when present, with `description` accepted as a v0.1 fallback (falls back to the underlying Unity Catalog column comment otherwise).
- A filtered set of custom properties: the Spark engine config snapshot Unity Catalog injects as `view.sqlConfig.spark.*` keys (~150 entries per view) is dropped, since it is identical across views in a workspace and crowds the UI. All other source-table properties are preserved unchanged.

#### Metric view custom properties

The following spec-level properties are surfaced on the metric view dataset so the spec is inspectable without re-reading the YAML body:

- `metric_view.spec_version` — the spec version (e.g. `1.1`).
- `metric_view.filter` — the top-level `filter:` expression.
- `metric_view.joins` — the entire `joins:` hierarchy as a JSON string, preserving `on:` predicates, `using:` shorthand, and any nested joins.
- `metric_view.materialization.schedule` / `metric_view.materialization.mode` / `metric_view.materialization.materialized_views` — when `materialization:` is a v1.1 object, each subkey lands as a queryable property.
- `metric_view.join.<join name>.cardinality` and `metric_view.join.<join name>.rely.<key>` — a join's `cardinality` and `rely` settings, for joins that set them. The join name is lowercased.

Per-field agent metadata (Databricks Runtime 17.3+, YAML 1.1) is exposed as dataset-level custom properties keyed `metric_view.field.<name>.*`:

- `display_name` — human-readable label for the field. Truncated to 255 characters; truncation events are counted in the ingestion report.
- `synonyms` — comma-joined alternative names. Each entry is limited to 255 characters and the list is capped at 10 entries per field (per the Databricks v1.1 spec). Per-item truncations, invalid-type drops, and the 10-cap are each recorded in the ingestion report.
- `format.type` and its subkeys (for dimensions and measures) — `number`, `currency`, `percentage`, `byte`, `date`, and `date_time` formats are supported. Each known subkey is exposed individually (including nested `decimal_places.type` and `decimal_places.places`); unknown subkeys are dropped and counted in the ingestion report.
- `window.order` / `window.range` / `window.semiadditive` for single-entry window measures, or `window` as a JSON string for multi-entry windows. Window properties are emitted on measures only.

If a metric view's `source` is a SQL subquery, or if it uses a 1-part identifier that DataHub can't resolve, the YAML lineage path is skipped and DataHub falls back to the Unity Catalog table-lineage REST API for upstream resolution.

`include_metric_views` is `false` by default for backwards compatibility. When the flag is off, metric views are still emitted as `Metric View` datasets with their YAML body as the view definition, but without the lineage, tags, descriptions and properties read from the YAML. When the installed `databricks-sdk` predates `TableType.METRIC_VIEW`, metric views cannot be told apart from tables and are emitted with the `Table` subtype.

#### Metric views as Semantic Models and Metrics

With `include_metric_views: true`, metric views can be ingested as [Semantic Models and Metrics](https://docs.datahub.com/docs/features/feature-guides/metrics-and-semantic-models) instead of `Metric View` datasets. `emit_semantic_model_entities` controls this, the same way as the Snowflake source's setting for semantic views:

| Value            | Behavior                                                                                                                                                                                             |
| ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `null` (default) | On DataHub Cloud 2.1.0 or later with Metrics enabled, emits Semantic Models and Metrics. Elsewhere (older Cloud, OSS without an explicit opt-in, or runs with no DataHub connection) emits datasets. |
| `true`           | Request Semantic Models and Metrics. On OSS, the server must register these entities.                                                                                                                |
| `false`          | Always emit `Metric View` datasets.                                                                                                                                                                  |

If the DataHub server's version cannot be read, or checking whether Metrics are enabled on the server fails, metric views are emitted as `Metric View` datasets and the report says why.

Each metric view then becomes:

- A **Semantic Model** holding the YAML as its definition and the `joins` as relationships.
- A **logical dataset** (subtype `Semantic Model Dataset`) named `<metric view>.source` for the `source` table, and one named `<metric view>.<join name>` per join, nested joins included. Each has upstream lineage to the table it reads, with column-level lineage when `include_column_lineage` is on. A subquery `source` becomes the logical dataset's view definition. A `source` that is a subquery, or a name that is not a 2- or 3-part table name, takes its upstreams from Unity Catalog table lineage, provided it is the only table in the metric view that cannot be read as a table name; otherwise it has no upstreams and the report says so.
- **Dimensions** as fields on the logical dataset their `expr` reads. They can be declared under `fields:`, the key Databricks documents, or under its synonym `dimensions:`. Unqualified columns read `source`. A dimension reading columns from several tables is placed on `source`, the grain the metric view is computed at, and the report counts it.
- A **Metric** per measure, downstream of the logical datasets its `expr` reads (`COUNT(1)` reads `source`). With `include_column_lineage` on, its column lineage (`fieldUpstreams`) points at the logical dataset fields its `expr` reads: a dimension whose `expr` is just that column, or a join key. A column that no dimension or join key exposes has no field to point at, so it gets no column edge and is counted in `num_metric_view_measure_columns_without_field`; the dataset edge still covers it. `MEASURE(name)` references become metric-to-metric `derivedFrom` lineage. The view's `filter` and a measure's `window` are kept as trailing comments on the expression, since neither is part of `expr`.

A join becomes a relationship when its `on` condition compares columns qualified with the two tables' names (for example `source.customer_id = customer.id`) or when it has a `using` list. Join columns that the metric view does not declare as fields are added to the logical datasets as join keys, not as dimensions, since the metric view cannot be grouped by them. A join whose condition uses unqualified columns does not say which table each column belongs to, so it is left out of the relationships and reported. The relationship's cardinality comes from the join's `cardinality`: `many_to_one`, or no value (the Databricks default), gives many-to-one, and `one_to_many` gives one-to-many, reading from the parent table to the joined one. Any other value leaves the cardinality unset and is reported. A join whose `on` condition is not valid SQL is also left out of the relationships, and the report includes the parse error.

A field's description (`comment`), display name, synonyms and format are read from the YAML. Unity Catalog can move them out of the YAML it returns and keep them on the metric view's columns instead, in which case they are read from the matching column. Depending on the workspace, Unity Catalog may keep only the description, as the column comment, and drop the display name, synonyms and format, so those are then not ingested. A value written in the YAML takes precedence over the column's. The view's `filter` is read the same way. This applies whether metric views are emitted as Semantic Models or as `Metric View` datasets.

On both paths, `fields:` and `dimensions:` are read together, `fields:` first. A field or measure name declared twice keeps its first definition, and the report lists the repeated names. Field and measure entries without a name are skipped and counted in the report.

Semantic Models and Metrics have no custom properties, so the `metric_view.*` properties described above go on the logical datasets instead. The view-level properties (filter, spec version, joins, materialization) and each measure's `metric_view.field.<name>.*` properties are on `<metric view>.source`. Each dimension's `metric_view.field.<name>.*` properties are on the logical dataset that holds the dimension. Unity Catalog's own table properties, such as `metric_view.from.name` or `metric_view.where`, are not copied to the logical datasets as such. When the YAML has no `filter`, the value of `metric_view.where` is still used as the view's filter (`metric_view.filter`).

In this mode:

- Previously ingested `Metric View` datasets are removed by stateful ingestion. Edits made to them in DataHub are not moved to the new entities. The `Dimension`, `Measure` and `Window Measure` tags this source added to metric view fields are soft-deleted (hidden) along with the old datasets. Other assets that were tagged with them still reference them.
- Usage statistics and profiling are not collected for metric views.
- Lineage that points at a metric view, from Unity Catalog table lineage, Genie agents and notebooks, points at its logical datasets instead. Column-level lineage from a dimension moves to the dimension's field; column-level lineage from a measure is dropped, since a measure is a Metric rather than a dataset field.
- A metric view whose YAML cannot be read, or that cannot be mapped to a Semantic Model, is skipped and reported, and the other tables in its schema are still ingested. It is not emitted as a `Metric View` dataset instead, so its entity type does not change between runs. With stateful ingestion, the Semantic Model, Metrics and logical datasets an earlier run ingested for it are kept rather than removed; a `Metric View` dataset from a run that ingested metric views as datasets is removed. Lineage to a skipped view points at its logical datasets that are kept, or, without stateful ingestion, at those its YAML names; when neither is known (its YAML cannot be read and stateful ingestion is off, or nothing was kept from an earlier run), lineage to it is dropped.

#### Usage statistics

Usage is enabled by default (`include_usage_statistics: true`). Choose how query history is read with `usage_data_source`:

- `AUTO` (default) — system tables when `warehouse_id` is set; otherwise the REST API.
- `SYSTEM_TABLES` — `system.query.history` only (requires `warehouse_id`).
- `API` — REST API only.

On the **system-tables path**, query history is joined to `system.access.table_lineage` on `statement_id`. When lineage rows exist, dataset references come from lineage; otherwise queries are parsed with sqlglot. Set `skip_sqlglot_when_system_table_lineage_missing: true` to skip queries with no lineage rows instead of parsing them.

- `include_operational_stats` (default `true`) — when `false`, only `SELECT` statements are fetched.
- `include_queries` / `include_query_usage_statistics` — emit Query entities and per-query popularity (system-tables path only).
- `include_column_usage_stats` (default `false`) — when `true`, force full sqlglot parsing of every usage query so column-level usage statistics (`fieldCounts`) are produced. This bypasses the faster preparsed system-table lineage path and is slower; it also overrides `push_down_database_pattern_access_history` and `skip_sqlglot_when_system_table_lineage_missing`.

`push_down_database_pattern_access_history: true` applies `catalog_pattern` filtering in `system.access.table_lineage` and semi-joins query history to statements that have lineage in the configured time window. Statements without lineage rows are not fetched (even when `catalog_pattern` allows all catalogs).

:::warning Coverage vs. speed tradeoff

`skip_sqlglot_when_system_table_lineage_missing` and `push_down_database_pattern_access_history` trade usage **coverage** for speed, not just parsing time. Databricks only records a `system.access.table_lineage` row for statements that emit a lineage event (typically a minority of warehouse/serverless queries) — `CREATE`, `DESCRIBE`, `SET`, and most other statements have no lineage row at all. Enabling either option therefore drops usage and operations for every statement that lacks lineage in the time window, which is usually the large majority of activity. They are off by default for this reason; leave them off unless you specifically want to restrict usage to the lineage-bearing subset in exchange for faster, lighter ingestion.

The default preparsed path emits table-level usage only (no column `fieldCounts`). Set `include_column_usage_stats: true` to regain column-level usage statistics via full sqlglot parsing at the cost of speed.

:::

#### Data Quality Monitoring (anomaly detection)

DataHub ingests [Databricks data quality monitoring (anomaly detection)](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-quality-monitoring/anomaly-detection/results) results as DataHub **assertions**. When `data_quality.enabled: true`, DataHub reads the `system.data_quality_monitoring.table_results` system table and, for each ingested table, publishes one assertion per anomaly-detection check with a run event per scan. The pass/fail/error verdict is Databricks' own (`status`) — DataHub does not derive its own threshold.

```yaml
source:
  type: unity-catalog
  config:
    warehouse_id: "<your-warehouse-id>"
    data_quality:
      enabled: true
      # Optional: widen or narrow how many days of scans are published.
      max_window_days: 7
```

Behavior:

- Three checks are published per table: **commit freshness** (`freshness.commit_freshness`), **daily row count** (`completeness.daily_row_count`), and **total row count** (`completeness.total_row_count`). Each is a separate assertion keyed on the dataset and check (not the scan time), so re-ingestion appends run events rather than duplicating assertions.
- Assertions are labelled **Databricks Data Quality Monitoring**. Databricks' `Healthy`/`Unhealthy`/`Error` statuses map to `SUCCESS`/`FAILURE`/`ERROR`, and a check that reports an `error_code` (for example `FAILED_TO_FIT_MODEL`) is `ERROR` whatever its status. Otherwise `Training` and `Unknown` scans are not a pass/fail verdict and are skipped, as are the table-level and per-group status rollups (so a failure is not counted twice). Any other status is skipped and reported as a warning.
- For the row-count checks the observed `last_value` is reported as the assertion's actual aggregate value, and the per-scan predicted band (`min_predicted_value`/`max_predicted_value`) is attached to the run's `nativeResults`. The commit-freshness `last_value`/`predicted_value` are timestamps, so they are reported on `nativeResults` rather than as an aggregate.
- `max_window_days` bounds how far back scans are published, counted back from the ingestion `end_time` (default: the most recent 7 days), so each run reports the latest scans rather than replaying all history. The window ignores `start_time`, so pinning `end_time` to backfill lineage or usage moves it too.
- An assertion stays in DataHub when a later run has no scans for it in the window (for example a paused monitor); stateful ingestion does not remove it. Hive metastore tables are not covered.

Permissions: the results system table is read over SQL, so a running SQL warehouse (`warehouse_id`) is required. `system.data_quality_monitoring.table_results` is **account-admin only** by default, is **metastore-wide**, and contains **sample values** from every catalog, so an account admin must grant the ingesting principal an explicit `SELECT` on it — share it only with principals authorized to see metastore-wide results.

#### Pipeline Expectations (assertions)

DataHub ingests [pipeline expectation](https://docs.databricks.com/aws/en/ldp/expectations) results from [Lakeflow pipelines](https://docs.databricks.com/aws/en/ldp/) (also called Spark Declarative Pipelines, formerly Delta Live Tables) as DataHub **assertions**. When `pipeline_expectations.enabled: true`, DataHub lists the workspace's pipelines and reads each pipeline's event log. For each expectation on a dataset, it publishes a dataset-level assertion, plus one run result for each pipeline update that started and finished between `start_time` and `end_time`. The assertion passes when no records failed the expectation.

```yaml
source:
  type: unity-catalog
  config:
    pipeline_expectations:
      enabled: true
      # Optional: restrict which pipelines are read, matched on the pipeline name.
      pipeline_pattern:
        allow: [".*"]
```

Behavior:

- The event log is read over the pipelines REST API, so **no SQL warehouse is required** for this feature.
- One assertion is published per expectation per dataset, scoped to the dataset's rows. Each update gets its own run result, keyed on the update id and stamped with the time the update finished, so updates that run faster than ingestion are not dropped, and re-ingesting an overlapping window rewrites the same run results. The window is the same one used for usage and lineage; widen `start_time` to backfill older updates.
- `passed_records` and `failed_records`, summed across the update's micro-batches, are reported on the run result.
- An update is published only when it both started and finished inside the window, so its counts cover the whole update. An update still running at `end_time`, or one that started before `start_time`, is skipped and listed in the report. **Continuous pipelines are not supported**: their update keeps running, so it never finishes inside a window.
- A completed update passes or fails on its `failed_records`. A failed or canceled update is published only for expectations that recorded failures: it may have stopped before writing the batch that violated an expectation (for example an `expect_or_fail` abort), so zero failures there is not a pass. A missing or non-numeric count is never read as zero.
- The expectation's action, **when the event payload includes it**, is captured on the assertion and maps to failure severity: `expect_or_fail` / `expect_or_drop` at **high** severity, a plain `expect` (warn-only) at **low**. Databricks commonly omits the action from the event log, in which case no severity is set. The expectation's SQL predicate is likewise not present in the event log, so the assertion records the pass criterion (`failed_records == 0`) rather than the original constraint expression.
- Each expectation's dataset is resolved to a Unity Catalog dataset using the pipeline's target `catalog` and `schema`; pipelines without a Unity Catalog target are skipped.
- Assertions are not removed by stateful ingestion: which assertions a run sees depends on which updates finished in the window, so one a later run doesn't see is kept.

Permissions: the ingesting principal needs read access (`CAN_VIEW`) on the pipelines whose expectations you want to publish; a pipeline whose event log cannot be read is reported as a warning and skipped.

#### Delta Lake External Tables

When `emit_siblings` is enabled (the default), the connector emits sibling relationships between Unity Catalog external tables and their corresponding `delta-lake` platform entities for tables stored on S3 or other object storage. This means you may see a second dataset entity for each external Delta table — one under the `databricks` platform and one under `delta-lake` — linked as siblings in DataHub. Set `emit_siblings: false` in your recipe to disable this behavior if you don't need cross-platform linkage.

#### Volumes

When `include_volumes` is enabled, each Unity Catalog volume is ingested as a container with the `Volume` subtype, inside its schema container next to that schema's tables. The container carries the volume's comment, owner, tags (when `include_tags` is enabled), created and updated times, and properties for `volume_type` (`MANAGED` or `EXTERNAL`), `storage_location`, `volume_id`, `metastore_id`, `created_by`, `updated_by`, `browse_only` and, when set, `access_point` and `encryption_algorithm`. Use `volume_pattern` to filter volumes by `catalog.schema.volume` name.

##### Datasets inside volumes

Volumes often hold the raw files that tables are loaded from. To catalog them, list the folders that hold datasets in `volume_path_specs`. Each entry uses the same `include` syntax as the S3 and ABS sources, starting with `/Volumes/<catalog>/<schema>/<volume>/` and naming the dataset folder with a whole `{table}` path segment. Every folder that matches `{table}` becomes one dataset with the `Volume Data` subtype, and the files under it are its partitions. Single files are not ingested as datasets.

```yaml
source:
  type: unity-catalog
  config:
    include_volumes: true
    volume_path_specs:
      - include: /Volumes/my_catalog/analytics/landing/raw/{table}/*/*.parquet
      - include: /Volumes/*/*/exports/{table}/*.csv
```

For `/Volumes/my_catalog/analytics/landing/raw/orders/2026/part-0.parquet`, the dataset is `orders`, with `/Volumes/my_catalog/analytics/landing/raw/orders` as its qualified name and urn. Each dataset records the number of files, their total size and the latest modification time. Folders between the volume and the dataset (`raw` here) are emitted as `Folder` containers; set `include_volume_folders: false` to put datasets directly under the volume.

Files are listed with the Databricks Files API, which needs `READ VOLUME` on the volume and a token with the `files` scope. Only folders a path spec can match are walked. Volumes the principal can only browse are skipped with a warning. If a folder cannot be listed, the run reports a failure so stateful ingestion does not remove datasets it could not see, and datasets at, under or above that folder are emitted without file counts, sizes, modification time or an inferred schema.

Set `include_volume_dataset_schemas: true` to infer each dataset's schema from its most recently modified `parquet`, `csv`, `tsv`, `json`, `jsonl` or `avro` file. This needs the `databricks-volume-schemas` extra (`pip install 'acryl-datahub[unity-catalog,databricks-volume-schemas]'`). `volume_schema_max_rows` (default 100) limits the rows sampled, and files over `volume_schema_max_bytes` (default 100 MiB) or compressed files are skipped. A dataset whose schema cannot be inferred is still emitted, without a schema.

##### Lineage to volume datasets

When a table's lineage reports a read from a `/Volumes/...` path (with or without a `dbfs:` prefix), the path is matched against `volume_path_specs` and the table gets an upstream to that volume dataset. A path the path spec does not ingest as a file is looked up once with the Files API to tell a folder, which maps to the dataset it belongs to, from a file the path spec does not ingest. If the Files API cannot say (the lookup fails, or the path no longer exists), the path's name decides: a last segment with a non-numeric extension is taken as a file. The path is then counted once as `num_external_upstreams_volume_kind_guessed`, and a failed lookup also adds a warning to the report. A path holding glob characters (`*`, `?`, `[`, `]`, `{`) is read as a literal name when the Files API finds it; otherwise it is a glob. A glob naming files with a literal format (such as `*.parquet` or `*.json.gz`) maps to its table when the path spec would ingest a file of that literal name; any other glob below the table's folder maps to that table. A glob at or above the table's folder, one whose format is itself a pattern (`*.*`, `*.[cC]sv`), or one the path spec would not ingest gets no upstream. Paths that no path spec matches, files whose extension the path spec does not ingest, and paths in a volume, schema or catalog the recipe filters out get no upstream and are counted in the report as `num_external_upstreams_volume_unmatched`.

#### Lakehouse Federation (foreign catalogs)

DataHub detects Unity Catalog **foreign catalogs** (Lakehouse Federation) and links their tables to the external source dataset each one mirrors (PostgreSQL, SQL Server, MySQL, Snowflake, Redshift, BigQuery, Oracle, Teradata, another Databricks workspace, or Glue/Hive).

- `include_federation_lineage` (default `true`) emits an upstream **COPY** lineage edge from each foreign-catalog table to the external source dataset it mirrors. Column-level lineage is added when `include_column_lineage` is set. Set it to `false` to skip the cross-platform link.
- `emit_federation_structured_properties` (default `true`) marks the foreign catalog with structured properties (`platform`, `remote_database`, `connection`, `catalog_type`) so federated catalogs are facetable in the UI.
- `include_federation_column_backfill` (default `true`) fills in a foreign-catalog table's columns from the external source when Unity Catalog has not synced them yet (structure only — governance is not copied).
- For the link to resolve, the external source must be ingested separately, and its `platform_instance` and case-folding must match. Use `federation_connection_details` (keyed by Unity Catalog connection name) to align them:

```yaml
source:
  type: unity-catalog
  config:
    include_federation_lineage: true
    federation_connection_details:
      pg_conn:
        platform_instance: prod-pg
        env: PROD
```

:::caution Dangling lineage to an un-ingested external source

The upstream lineage edge only resolves if the external source is **also ingested into DataHub** as its own recipe, using the exact same `platform_instance` (and `convert_urns_to_lowercase`) that you set in `federation_connection_details`. If the external source is never ingested, or is ingested with a different `platform_instance` or case-folding setting, the edge points at a dataset URN that DataHub never creates — a dangling external dataset that never reconciles with the real one.

:::

The `emit_siblings` option described under _Delta Lake External Tables_ above is unrelated: it governs only the Delta Lake (S3 external table) sibling path, not Lakehouse Federation.

#### Probe support

`datahub recipe probe` checks a recipe against the live workspace before a run. It uses the recipe's own credentials and reads metadata only, through the same Unity Catalog REST API as ingestion.

| Command              | Parameters                   | Returns                                                                                                         |
| -------------------- | ---------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `catalogs`           | `limit`                      | The catalogs the recipe reads: the pinned `catalogs` list when set, otherwise every catalog the credential sees |
| `schemas`            | `catalog`, `limit`           | The schemas in one catalog                                                                                      |
| `tables`             | `catalog`, `schema`, `limit` | The tables in one schema                                                                                        |
| `views`              | `catalog`, `schema`, `limit` | The views and materialized views in one schema                                                                  |
| `metric_views`       | `catalog`, `schema`, `limit` | The metric views in one schema                                                                                  |
| `columns`            | `catalog`, `schema`, `table` | Each column's name, type, nullability, comment and partition index                                              |
| `notebooks`          | `limit`                      | Notebook paths under `/Shared/`, and any other path the recipe would ingest                                     |
| `service_principals` | `limit`                      | Display names of the service principals the credential can list, which ingestion uses to show owners by name    |
| `sql`                | `query`, `limit`             | The result of one `SELECT` over `information_schema`, run on the warehouse named by `warehouse_id`              |

`probe filter` gives the verdict ingestion makes. Keep these rules in mind when you read it:

- `table_pattern` is matched against `catalog.schema.table`, and applies to views and metric views before `view_pattern` or `metric_view_pattern`. `metric_view_pattern` applies only while `include_metric_views` is on.
- `catalog_pattern` and `schema_pattern` are matched against the full id, `catalog` or `catalog.schema`. Pass the containing names with `--parent`.
- With `catalogs` set, a catalog missing from that list is excluded.
- Notebooks are matched by path against `notebook_pattern`, and are all excluded while `include_notebooks` is off.

A notebook path outside `/Shared/` that the recipe would not ingest is left out of `notebooks` and only counted in a warning, because user folders and personal repos are named after people. `sql` fails without `warehouse_id`, and running it can start a stopped warehouse, which costs money; no other command touches the warehouse. With `include_hive_metastore` on, ingestion reads `hive_metastore` through the warehouse, so the probe lists nothing inside it and says so in a warning.

An object the credential lacks a Unity Catalog privilege on comes back empty, with a warning. Any other refusal fails the command: an invalid or revoked token, a principal without workspace access, an IP access list block, or a `workspace_url` with no metastore behind it.

#### Advanced

##### Multiple Databricks Workspaces

If you have multiple databricks workspaces **that point to the same Unity Catalog metastore**, our suggestion is to use separate recipes for ingesting the workspace-specific Hive Metastore catalog and Unity Catalog metastore's information schema.

To ingest Hive metastore information schema

- Setup one ingestion recipe per workspace
- Use platform instance equivalent to workspace name
- Ingest only hive_metastore catalog in the recipe using config `catalogs: ["hive_metastore"]`

To ingest Unity Catalog information schema

- Disable hive metastore catalog ingestion in the recipe using config `include_hive_metastore: False`
- Ideally, just ingest from one workspace
- To ingest from both workspaces (e.g. if each workspace has different permissions and therefore restricted view of the UC metastore):
  - Use same platform instance for all workspaces using same UC metastore
  - Ingest usage from only one workspace (you lose usage from other workspace)
  - Use filters to only ingest each catalog once, but shouldn’t be necessary

`platform_instance` is part of the URN of tables, views, notebooks and containers. ML model group and version URNs don't include the platform instance; it appears only in their platform instance aspect.

Known issue: when several recipes with different platform instances cover the same metastore, an ML model shows the platform instance, container and browse path of the most recent run. Ingest ML models from one recipe only (set `include_ml_models: false` in the others).

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

- Datasets inside volumes are only ingested for folders that `volume_path_specs` names. Lineage to a volume path that no path spec matches is not emitted.
- The recipe probe does not check `volume_path_specs`.

### Troubleshooting

#### No data lineage captured or missing lineage

Check that you meet the [Unity Catalog lineage requirements](https://docs.databricks.com/data-governance/unity-catalog/data-lineage.html#requirements).

Also check the [Unity Catalog limitations](https://docs.databricks.com/data-governance/unity-catalog/data-lineage.html#limitations) to make sure that lineage would be expected to exist in this case.

#### Lineage extraction is too slow

Unity Catalog REST API requires one call per table (table lineage) and one call per column (column lineage). To improve performance, disable column lineage with `include_column_lineage: false`.

Similarly, `include_table_constraints: true` adds one `tables.get()` call per non-Hive table to fetch primary key and foreign key constraints. For workspaces with thousands of tables this adds latency; leave the flag disabled (the default) if Primary Key / Foreign Key metadata is not needed.

#### Missing or incomplete usage statistics

- On the system-tables path, queries without rows in `system.access.table_lineage` are parsed with sqlglot unless `skip_sqlglot_when_system_table_lineage_missing: true`.
- With `push_down_database_pattern_access_history: true`, only statements with lineage in the time window are fetched. Disable pushdown or relax `catalog_pattern` if usage looks incomplete.
- If the ingestion report contains **Databricks query text is redacted**, Databricks returned `<REDACTED>` instead of SQL text. Behavior depends on the configured usage path:

  - On the default system-tables path (`usage_data_source: AUTO` with `warehouse_id` set, or `SYSTEM_TABLES`) with `include_column_usage_stats: false`: table-level usage statistics (`totalSqlQueries`, `uniqueUserCount`, `userCounts`) are preserved because upstream tables come from `system.access.table_lineage`. `Query` entities are not emitted for redacted queries, so column-level usage statistics (`fieldCounts`), operational statistics, per-query usage counts, and the top-SQL sample are absent for them. The top-SQL sample on affected tables may show a single `<REDACTED>` entry indicating how many queries were masked in the bucket.
  - On the REST API path (`usage_data_source: API`) or when `include_column_usage_stats: true`: redacted queries are dropped entirely and contribute nothing to usage — those paths require parsing SQL text.
  - Create the account-level group `databricks_pii_access` and add the ingestion principal to it, while retaining its existing system-table or Query History API permissions. You can verify access by running the following query as the ingestion principal:

  ```sql
  SELECT statement_text
  FROM system.query.history
  WHERE execution_status = 'FINISHED'
  ORDER BY start_time DESC
  LIMIT 5;
  ```

  The result should contain SQL text rather than `<REDACTED>`.
