### Capabilities

The connector extracts the following metadata:

- **Cubes and views.** Cubes are ingested as datasets with subtype `Cube`. By default, views are ingested as datasets with subtype `Semantic Model` (the same subtype as dbt semantic-layer models). Set `emit_semantic_model_entities: true` to emit each view as a first-class `semanticModel` instead: included cubes become logical datasets (subtype `Semantic Model Dataset`) with lineage to the Cube datasets, and each view measure becomes a `metric` entity. The view dataset is not emitted in that mode, so re-ingest with stateful ingestion to drop previous view datasets. Requires a DataHub server that registers `semanticModel`/`metric` (Cloud >= 2.1.0, or OSS with `METRICS_ENABLED=true`). Cubes and views are grouped under a container representing the deployment. The container links back to the deployment UI (derived from `api_url`, or set `deployment_url`).
- **Schema** — each measure and dimension becomes a schema field. Measures carry their aggregation type (e.g. `count`, `sum`) in the native data type; primary-key dimensions are flagged as part of the key. Fields are tagged `Measure` or `Dimension` — and `Temporal` for time dimensions (disable with `tag_measures_and_dimensions: false`).
- **Descriptions and properties** — titles, descriptions, segment names, source file name, and any custom `meta` defined in the model.
- **Structural metadata** — joins (with relationship), hierarchies (with levels), folders/nested folders (with members), and pre-aggregation names are captured as dataset custom properties (disable with `emit_member_details: false`).
- **Measure presentation hints** — each measure's `format`, drill-down members, and cumulative flag are stored on the schema field as `jsonProps`.
- **Hidden members** — cubes, views, and members marked `public: false` / `isVisible: false` are skipped by default; set `include_hidden: true` to ingest them.
- **Tags, glossary terms, owners, domains, and documentation links** — derived from the `meta` defined on cubes/views via `meta_mapping`, and from member `meta` via `column_meta_mapping` (same syntax as the dbt connector). Domains can also be assigned by name pattern via the `domain` config.
- **Reports and workbooks** (Cube Cloud only) — saved [reports](https://docs.cube.dev/api-reference/reports/list-reports) become DataHub **charts** with input lineage to the cubes/views they query, and [workbooks](https://docs.cube.dev/api-reference/workbooks/get-workbooks) become DataHub **dashboards** containing those charts. Owners and titles are carried across. Disable with `include_reports: false` / `include_workbooks: false`, and filter with `report_pattern` / `workbook_pattern`.

#### Lineage

Lineage is emitted when `include_lineage` is enabled (the default):

- **View to cube** — in dataset mode, views are linked to the cubes they are built on, including column-level lineage derived from each member's `aliasMember`. In semantic-model mode, that hop is `metric` → logical dataset → Cube dataset, and, when `include_column_lineage` is enabled (the default), each metric also has column-level lineage to its measure's column on the logical dataset.
- **Cube to warehouse** — on Cube Cloud with the Metadata API, table and column references are read directly. On Cube Core, table-level lineage is parsed from each cube's SQL definition when `parse_sql_for_lineage` and `warehouse_platform` are set. Column-level lineage on Cube Core is best-effort: since `/v1/meta` does not expose per-member SQL, members are matched by name against the upstream table's columns as found in DataHub (so the warehouse must be ingested first, and members whose name differs from the underlying column — e.g. aggregate measures — are not linked).
- **Report and workbook to view** — on Cube Cloud, charts (reports) carry input lineage to the cubes/views in their query, and dashboards (workbooks) contain those charts, extending the chain to `warehouse → cube → view → chart → dashboard`. When `emit_semantic_model_entities` is true, a report that queried a view points at that view's logical datasets instead of a view dataset.

Disable column-level lineage with `include_column_lineage: false`.

#### Cube Cloud authentication and metadata merging

On Cube Cloud the connector reads both endpoints and merges them: `/v1/meta` supplies the structural and presentation metadata (joins, hierarchies, folders, formats, visibility), while the [Metadata API](https://docs.cube.dev/reference/control-plane-api) (`/v1/entities`, `/v1/data-sources`) supplies warehouse and column-level lineage. This gives a Cloud ingestion the union of both.

The Metadata API requires a metadata-scoped JWT. You can either:

- Provide a pre-generated token in `api_token`, or
- Let the connector mint one automatically: set `cloud_api_key` (a Cube Cloud API key from Account → API keys) together with `deployment_id` and `environment_id`. The connector calls the Control Plane `tokens-for-meta-sync` endpoint to obtain a short-lived, metadata-only token. Override the Control Plane host with `cloud_api_url` if it differs from the `api_url` host, and embed a `security_context` to scope multi-tenant visibility.

If the Metadata API cannot be reached, the connector logs a warning and continues with `/v1/meta` only (structural metadata and view-to-cube lineage, but no warehouse lineage). If a single entity in its response cannot be parsed, only that entity is skipped and reported; the others keep their lineage. The skip is reported as a failure, which skips stale removal, when `include_private` is set or when `/v1/meta` does not return that entity. Empty (`null`) items in the response are counted and ignored.

#### Multiple data sources

A Cube deployment can read from several data sources, and each cube picks one with `data_source`. The connector finds each cube's data source and builds its warehouse lineage against that data source's warehouse:

- On Cube Cloud with the Metadata API, each table and column reference names its data source, so no extra requests are made.
- Otherwise, when Cube Cloud lists more than one data source, or `data_source_warehouses` names a data source other than `default`, the connector sends one `/v1/sql` request per cube. Cube compiles the query to SQL and reports its data source without running it against the warehouse. Private cubes (`public: false`) are not looked up, because Cube refuses queries on them; they use the top-level `warehouse_*` settings unless the Metadata API names their data source. If a request fails, the cube's lineage uses the top-level `warehouse_*` settings and the failure is counted in the report.

The `default` data source, and any cube whose data source is unknown, uses the top-level `warehouse_*` settings. Any other data source gets the platform and database Cube Cloud reports for it:

- On the same platform as the `default` data source (including a data source of the same type when `warehouse_platform` names it differently, such as `glue` for Athena), it keeps the `default` data source's platform, instance, env and lowercasing, including any `data_source_warehouses` override for `default`, and uses its database if Cube reports none. If it is a separate account, such as a second Snowflake account, set its `platform_instance` explicitly.
- On a different platform, it gets `warehouse_env`, no platform instance and no default database.

On Cube Core, which does not list its data sources, set `platform` for each one. Override any of these per data source, including `default`, with `data_source_warehouses`:

```yaml
source:
  type: cube
  config:
    api_url: "https://example.cubecloud.dev/cubejs-api"
    api_token: "${CUBE_API_TOKEN}"
    deployment_type: CLOUD
    warehouse_platform_instance: main_account # the default data source
    data_source_warehouses:
      sales: # a second Snowflake account
        platform_instance: sales_account
      bigquery_src:
        platform: bigquery
        database: my-gcp-project
```

The connector lists the Cube Cloud data sources even when `warehouse_platform` is set, so other data sources still get their own platform. A data source with no known platform falls back to the top-level settings, with a warning. Set `resolve_data_sources: false` to use the top-level settings for every cube. This is also how to keep the earlier behavior: before per-data-source lineage, every cube used the top-level settings, so upgrading moves the lineage of cubes on other data sources to their own warehouse, and on deployments whose Metadata API does not name each reference's data source it adds one `/v1/sql` request per cube.

#### Reports and workbooks (Cube Cloud Platform API)

Reports and workbooks are read from the Cube Cloud [Platform API](https://docs.cube.dev/api-reference/introduction), which is authenticated with a Cube Cloud API key as a `Bearer` token. Set `cloud_api_key` and `deployment_id` to enable this (`environment_id` is _not_ required for reports/workbooks — it is only needed when minting a Metadata API token). When these are absent, or for Cube Core, report/workbook ingestion is skipped silently. A failed Platform API call logs a warning and does not abort the run.

#### Multi-tenancy and context variables

Cube [context variables](https://cube.dev/docs/reference/data-model/context-variables) (`COMPILE_CONTEXT`, `SECURITY_CONTEXT`, `FILTER_PARAMS`, `FILTER_GROUP`, `SQL_UTILS`) are data-model authoring constructs, not metadata the APIs expose as structured fields — there is nothing separate to ingest. They affect the connector only indirectly:

- **`COMPILE_CONTEXT` (multi-tenancy).** Cube compiles a different data model per security context. The connector ingests the single compiled model that matches the security context carried by its token: set `security_context` when minting a token via the Control Plane API, or rely on the claims baked into a directly-supplied `api_token`. To catalog multiple tenants, run one ingestion per tenant — but their cubes and views share names, so distinguish them with `platform_instance` / `env` (or `cube_pattern` / `view_pattern`) to avoid URN collisions.
- **`FILTER_PARAMS` / `SQL_UTILS` in cube SQL.** The SQL returned by `/v1/meta` is already compiled (`FILTER_PARAMS` render to their defaults and `COMPILE_CONTEXT` is resolved), so Cube Core SQL lineage parsing operates on the resolved SQL and is wrapped defensively if a template still cannot be parsed. On Cube Cloud the Metadata API returns resolved `table_references` / `column_references`, so templating is irrelevant there.

### Limitations

- The `/v1/meta` endpoint does not return cubes, views, or members marked `public: false`, and on Cube Cloud the Metadata API omits them too, cutting any view lineage that passes through them. On Cube Cloud, set `include_private: true` to request them from the Metadata API. This needs the `meta-private` token scope; see the `include_private` option description for its prerequisites, who can get the scope, and what happens when it is refused. On Cube Core such cubes are not ingested as datasets, though lineage edges to them are still emitted.
- Warehouse lineage on Cube Cloud requires a metadata-scoped token for the Metadata API (supplied via `api_token`, or minted automatically with `cloud_api_key` + `deployment_id` + `environment_id`). Without it, the connector falls back to `/v1/meta` and only view-to-cube lineage is available.
- The Control Plane **audit-logs export** and **Orchestration API** (pre-aggregation build jobs) are intentionally not used — they are operational/governance surfaces rather than data-catalog metadata, and the audit-logs export is an Enterprise-only CSV stream.
- Column-level lineage on Cube Core relies on member names matching the warehouse column names (Cube's default convention) and on the upstream table's schema already being present in DataHub. Members backed by a renamed or computed expression (e.g. `total_amount` over `amount`, or any aggregate measure) are not column-linked, since Cube Core's `/v1/meta` does not expose the underlying member SQL. Cube Cloud's Metadata API provides exact references and has no such limitation.
- **Usage statistics and query profiling are not ingested.** Cube does not expose query history through a pull API — it is only available via [Query History export](https://cube.dev/docs/product/administration/monitoring/query-history-export), which pushes logs to an external sink (e.g. S3). Ingesting that exported data would be a separate pipeline rather than a Metadata API feature.
- Pre-aggregation definitions are not exposed by Cube Core's `/v1/meta` (it returns only `measures`, `dimensions`, `segments`, `hierarchies`, and `folders`); they are an internal caching concern. Where a payload does include them, their names are captured as custom properties.

### Troubleshooting

#### "Required scope is missing" / Metadata API falls back to `/v1/meta`

The configured `api_token` is a regular REST/data token rather than a metadata-scoped token. Either set `cloud_api_key` + `deployment_id` + `environment_id` so the connector mints a metadata token via the Control Plane API, supply a pre-generated metadata token in `api_token`, or set `use_metadata_api: false` to silence the fallback warning.

#### No warehouse lineage appears

Confirm `warehouse_platform` is set (or auto-detected), and that the upstream datasets were ingested with the same `warehouse_platform_instance` and `warehouse_env` you configured here.

#### Warehouse lineage edges do not connect to existing datasets

When run against a DataHub instance (the usual case), the connector reconciles the casing of upstream warehouse table URNs and column names against what the warehouse connector actually ingested — it looks up the real schema in DataHub and snaps Cube's reported identifiers to it. This handles platforms that fold identifiers differently (Postgres/Redshift lower-case, Snowflake upper-case, BigQuery case-sensitive) without per-platform configuration.

When the upstream schema is not yet in DataHub (e.g. the warehouse has not been ingested, or a dry run with no server), there is nothing to reconcile against, so the connector falls back to its configured behaviour: it lowercases upstream warehouse table and column names by default. If the warehouse connector was configured with `convert_urns_to_lowercase: false`, set `convert_lineage_urns_to_lowercase: false` here so the fallback URNs match. Ingesting the warehouse first is the most reliable fix.
