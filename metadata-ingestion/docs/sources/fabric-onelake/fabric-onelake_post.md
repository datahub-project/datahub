### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Basic Recipe

```yaml
source:
  type: fabric-onelake
  config:
    # Authentication (using service principal)
    credential:
      authentication_method: service_principal
      client_id: ${AZURE_CLIENT_ID}
      client_secret: ${AZURE_CLIENT_SECRET}
      tenant_id: ${AZURE_TENANT_ID}

    # Optional: Platform instance (use as tenant identifier)
    # platform_instance: "contoso-tenant"

    # Optional: Environment
    # env: PROD

    # Optional: Filter workspaces by name pattern
    # workspace_pattern:
    #   allow:
    #     - "prod-.*"
    #   deny:
    #     - ".*-test"

    # Optional: Filter lakehouses by name pattern
    # lakehouse_pattern:
    #   allow:
    #     - ".*"
    #   deny: []

    # Optional: Filter warehouses by name pattern
    # warehouse_pattern:
    #   allow:
    #     - ".*"
    #   deny: []

    # Optional: Filter tables by name pattern
    # table_pattern:
    #   allow:
    #     - ".*"
    #   deny: []

sink:
  type: datahub-rest
  config:
    server: "http://localhost:8080"
```

#### Advanced Configuration

```yaml
source:
  type: fabric-onelake
  config:
    credential:
      authentication_method: service_principal
      client_id: ${AZURE_CLIENT_ID}
      client_secret: ${AZURE_CLIENT_SECRET}
      tenant_id: ${AZURE_TENANT_ID}

    # Platform instance (represents tenant)
    platform_instance: "contoso-tenant"

    # Environment
    env: PROD

    # Filtering
    workspace_pattern:
      allow:
        - "prod-.*"
        - "shared-.*"
      deny:
        - ".*-test"
        - ".*-dev"

    lakehouse_pattern:
      allow:
        - ".*"
      deny:
        - ".*-backup"

    warehouse_pattern:
      allow:
        - ".*"
      deny: []

    table_pattern:
      allow:
        - ".*"
      deny:
        - ".*_temp"
        - ".*_backup"

    view_pattern:
      allow:
        - ".*"
      deny:
        - ".*_internal"

    # Feature flags
    extract_lakehouses: true
    extract_warehouses: true
    extract_schemas: true # Set to false to skip schema containers
    extract_views: true # Requires sql_endpoint.enabled

    # API timeout (seconds)
    api_timeout: 30

    # Stateful ingestion (optional)
    stateful_ingestion:
      enabled: true
      remove_stale_metadata: true

sink:
  type: datahub-rest
  config:
    server: "http://localhost:8080"
```

#### Using Managed Identity

```yaml
source:
  type: fabric-onelake
  config:
    credential:
      authentication_method: managed_identity
      # For user-assigned managed identity, specify client_id
      # client_id: ${MANAGED_IDENTITY_CLIENT_ID}

    platform_instance: "contoso-tenant"
    env: PROD

sink:
  type: datahub-rest
  config:
    server: "http://localhost:8080"
```

#### Using Azure CLI (Local Development)

```yaml
source:
  type: fabric-onelake
  config:
    credential:
      authentication_method: cli
      # Run 'az login' first

    platform_instance: "contoso-tenant"
    env: DEV

sink:
  type: datahub-rest
  config:
    server: "http://localhost:8080"
```

#### Schema Extraction

Schema extraction (column metadata) is supported via the SQL Analytics Endpoint. This feature extracts column names, data types, nullability, and ordinal positions from tables in both Lakehouses and Warehouses.

See [SQL Analytics Endpoint Setup](#sql-analytics-endpoint-setup) under Prerequisites for ODBC driver installation.

#### Schema Extraction Configuration

Schema extraction is enabled by default. You can configure it as follows:

```yaml
source:
  type: fabric-onelake
  config:
    credential:
      authentication_method: service_principal
      client_id: ${AZURE_CLIENT_ID}
      client_secret: ${AZURE_CLIENT_SECRET}
      tenant_id: ${AZURE_TENANT_ID}

    # Schema extraction configuration
    extract_schema:
      enabled: true # Enable schema extraction (default: true)
      method: sql_analytics_endpoint # Currently only this method is supported

    # SQL Analytics Endpoint configuration
    sql_endpoint:
      enabled: true # Enable SQL endpoint connection (default: true)
      # Optional: ODBC connection options
      # odbc_driver: "ODBC Driver 18 for SQL Server"  # Default: "ODBC Driver 18 for SQL Server"
      # encrypt: "yes"  # Enable encryption (default: "yes")
      # trust_server_certificate: "no"  # Trust server certificate (default: "no")
      query_timeout: 30 # Timeout for SQL queries in seconds (default: 30)
```

#### How It Works

1. **Endpoint Discovery**: The SQL Analytics Endpoint URL is automatically fetched from the Fabric API for each Lakehouse/Warehouse. The endpoint format is `<unique-identifier>.datawarehouse.fabric.microsoft.com` and cannot be constructed from workspace_id alone.
2. **Authentication**: Uses the same Azure credentials configured for REST API access with Azure AD token injection
3. **Connection**: Connects to the SQL Analytics Endpoint using ODBC with the discovered endpoint URL
4. **Query**: Queries `INFORMATION_SCHEMA.COLUMNS` to extract column metadata (required for schema extraction)
5. **Type Mapping**: SQL Server data types are automatically mapped to DataHub types using the standard type mapping system

**References:**

- [What is the SQL analytics endpoint for a lakehouse?](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-sql-analytics-endpoint)
- [Warehouse connectivity in Microsoft Fabric](https://learn.microsoft.com/en-us/fabric/data-warehouse/connectivity)
- [Connect to Fabric Data Warehouse](https://learn.microsoft.com/en-us/fabric/data-warehouse/how-to-connect)

#### Important Notes

- **Endpoint URL Discovery**: The SQL Analytics Endpoint URL is automatically fetched from the Fabric API for each Lakehouse/Warehouse. The endpoint format is `<unique-identifier>.datawarehouse.fabric.microsoft.com` and cannot be constructed from workspace_id alone. If the endpoint URL cannot be retrieved from the API, schema extraction will fail for that item.
- **No Fallback**: Unlike legacy Power BI Premium endpoints, Fabric SQL Analytics Endpoints do not support fallback connection strings. The endpoint must be obtained from the API.

#### Disabling Schema Extraction

To disable schema extraction and ingest tables without column metadata:

```yaml
source:
  type: fabric-onelake
  config:
    extract_schema:
      enabled: false
```

#### View Extraction

Views in Lakehouses and Warehouses are ingested as DataHub `Dataset` entities with the `View` subtype. Each view dataset includes:

- Column-level schema metadata (sourced from `INFORMATION_SCHEMA.COLUMNS` alongside table columns).
- The original view definition (`CREATE VIEW` SQL), captured from `INFORMATION_SCHEMA.VIEWS`.
- Upstream table lineage parsed from the view definition via the SQL parsing aggregator.

See [View Extraction](#view-extraction) under Prerequisites for required ODBC setup and the `VIEW DEFINITION` permission needed to read view definitions.

##### Configuration

```yaml
source:
  type: fabric-onelake
  config:
    # View extraction is enabled by default. Set to false to skip views.
    extract_views: true

    # Filter views by name pattern. Format: 'schema.view' or just 'view' for default schema.
    view_pattern:
      allow:
        - ".*"
      deny:
        - ".*_internal"

    # View extraction requires the SQL Analytics Endpoint (enabled by default).
    sql_endpoint:
      enabled: true
```

##### How It Works

1. **Discovery**: The connector queries `INFORMATION_SCHEMA.VIEWS` on the SQL Analytics Endpoint to list views and capture their definitions.
2. **Filtering**: Each view is matched against `view_pattern` using the `schema.view_name` form.
3. **Schema**: Column metadata is reused from the same `INFORMATION_SCHEMA.COLUMNS` query that powers table schema extraction — no extra queries per view.
4. **Lineage**: View definitions are passed to the SQL parsing aggregator to derive view → upstream table lineage. View URNs and upstream table URNs are resolved within the same workspace and item.

#### Usage Statistics

The connector extracts query usage statistics from each Lakehouse and Warehouse by reading the [`queryinsights.exec_requests_history`](https://learn.microsoft.com/en-us/fabric/data-warehouse/query-insights) view on the SQL Analytics Endpoint. Usage and lineage are attached only to datasets this run ingested. Tables that appear only inside query text, including the connector's own schema and profiling SQL, are not created as assets. Warehouse tables are listed from the OneLake catalog, not from query history.

Each captured query is parsed by the SQL parsing aggregator and emitted as:

- `datasetUsageStatistics` aspects — query counts, distinct user counts, top users, top fields, and (when enabled) top SQL queries, bucketed by the configured window.
- `operation` aspects — per-query operation events (insert, update, delete, etc.) when `usage.include_operational_stats` is enabled.

See [Query Usage Statistics](#query-usage-statistics) under Prerequisites for the required workspace role (Contributor or higher) and ODBC setup.

##### Configuration

```yaml
source:
  type: fabric-onelake
  config:
    # Usage extraction is enabled by default. Set to false to skip query usage.
    usage:
      include_usage_statistics: true

      # When true, the SQL filter excludes rows where status != 'Succeeded'
      # (canceled / failed queries are skipped at the source).
      skip_failed_queries: true

      # Optional: emit per-query operation aspects in addition to aggregated
      # datasetUsageStatistics. Defaults to true (inherited from BaseUsageConfig).
      include_operational_stats: true

      # Optional: include top SQL queries in the usage payload.
      include_top_n_queries: true
      top_n_queries: 10

      # Optional: window the connector queries from queryinsights. Defaults to
      # the standard BaseUsageConfig "last bucket" window. Fabric retains
      # queryinsights for 30 days.
      bucket_duration: DAY
      # start_time: "2026-04-01T00:00:00Z"
      # end_time:   "2026-05-01T00:00:00Z"

    # Usage extraction depends on the SQL Analytics Endpoint.
    extract_schema:
      enabled: true
    sql_endpoint:
      enabled: true
```

All standard `BaseUsageConfig` fields (`bucket_duration`, `start_time`, `end_time`, `top_n_queries`, `format_sql_queries`, `include_top_n_queries`, `include_operational_stats`, `user_email_pattern`, etc.) are supported under the `usage` block.

When stateful ingestion is enabled, the usage time window is checkpointed only after a successful run, so a partial or failed run won't silently skip the next window.

#### Schemas-Enabled vs Schemas-Disabled Lakehouses

The connector automatically handles both schemas-enabled and schemas-disabled lakehouses:

- **Schemas-Enabled Lakehouses**: The connector uses OneLake Delta Table APIs to list schemas first, then tables within each schema. This requires Storage audience tokens (`https://storage.azure.com/.default`).
- **Schemas-Disabled Lakehouses**: The connector uses the standard Fabric REST API `/tables` endpoint, which lists all tables. Tables without an explicit schema are automatically assigned to the `dbo` schema in DataHub. This uses Power BI API scope tokens.

**Important**: All tables in DataHub will have a schema in their URN, even for schemas-disabled lakehouses. Tables without an explicit schema are normalized to use the `dbo` schema by default. This ensures consistent URN structure across all Fabric entities.

The connector automatically detects the lakehouse type and uses the appropriate API endpoint. No configuration changes are needed.

#### Stateful Ingestion

The connector supports stateful ingestion to track ingested entities and remove stale metadata. Enable it with:

```yaml
stateful_ingestion:
  enabled: true
  remove_stale_metadata: true
```

When enabled, the connector will:

- Track all ingested workspaces, lakehouses, warehouses, schemas, and tables
- Remove entities from DataHub that no longer exist in Fabric
- Maintain state across ingestion runs

#### Shortcuts

Shortcut detection is enabled by default (`shortcuts.enabled`). Each lakehouse is checked against the [OneLake Shortcuts API](https://learn.microsoft.com/en-us/rest/api/fabric/core/onelake-shortcuts/list-shortcuts). Shortcuts whose path is under `Tables` are matched to ingested tables. Those tables are tagged `shortcut` and receive these custom properties:

| Property                         | Value                                                                                   |
| -------------------------------- | --------------------------------------------------------------------------------------- |
| `shortcut_origin_name`           | Original table name at the target                                                       |
| `shortcut_origin_path`           | Target path (`Tables/<schema>/<table>` for OneLake; location plus subpath for external) |
| `shortcut_origin_workspace_id`   | Target workspace GUID (OneLake targets only)                                            |
| `shortcut_origin_workspace_name` | Target workspace display name, resolved via `GET /workspaces/{id}`                      |
| `shortcut_origin_item_id`        | Target lakehouse/item GUID (OneLake targets only)                                       |
| `shortcut_origin_item_name`      | Target item display name, resolved via `GET /workspaces/{id}/items/{id}`                |

In a schemas-enabled lakehouse, a shortcut directly under `Tables` is a **schema shortcut**: every table under that local schema is the table of the same name under the target schema. Those tables get the same tag and properties, with `shortcut_origin_path` set to the target path followed by the table name.

Display names are resolved once per workspace and item. If the caller cannot read the target workspace or item, the `_name` properties are omitted and the GUIDs remain.

`shortcuts.include_lineage` (off by default) also emits an upstream dataset when the shortcut target is another OneLake table (`Tables/<schema>/<table>` or `Tables/<table>`, or a table under a `Tables/<schema>` schema shortcut) even when this run does not ingest that origin table. The upstream URN comes from the target's workspace and item IDs, so the edge connects when the origin is ingested by a later run or by another recipe that uses the same `platform_instance`, `env` and `convert_urns_to_lowercase`. When the run ingests the origin and both tables have schema, each shortcut column is also linked to the origin column of the same name, so column lineage needs both workspaces in the same recipe. An origin that the run does not ingest (for example in a workspace excluded by `workspace_pattern`, one the identity cannot read, or one ingested by another recipe) gets table-level lineage only, and is listed under `shortcut_upstreams_not_ingested` in the report. The shortcut API does not return the target's item type, so a target in an item this connector does not ingest (a mirrored, SQL or KQL database) gets an upstream that only another source can fill in. Shortcuts to ADLS, S3, and other external locations keep the tag and origin properties and do not get a dataset upstream. The caller needs `OneLake.Read.All` or `OneLake.ReadWrite.All`.

#### Notebooks

Notebook ingestion is off by default. Set `include_notebooks: true` to ingest each workspace notebook as a `Dataset` dual-subtyped **Notebook + View**, so the UI labels it a Notebook. The decoded source is stored as the dataset's view definition, so the UI renders it in the "View Definition" tab. The view definition is the notebook's code split into its cells, each with a lightweight `-- Cell N --` delimiter; the Fabric scaffolding (the `# META {...}` metadata and `# CELL`/`# MARKDOWN` markers) is stripped, leaving only the code and the user's own in-code comments. Markdown cells are preserved as a labelled comment block. The language (`python`, `sql`, `scala`, or `r`) is stored in the `language` custom property when the content file suffix identifies it, and `path` is always set.

`notebook_pattern` filters on the notebook path. The path is `/<folder>/.../<name>`, built from the workspace folder listing and the notebook display name. A notebook in the workspace root is `/<name>`. Example: `^/Shared/.*`.

For each notebook that passes the pattern, the connector calls `POST /workspaces/{workspaceId}/notebooks/{notebookId}/getDefinition?format=fabricGitSource` to decode the source. If the definition request fails, the notebook is still ingested as a plain Notebook dataset without a view definition.

The caller needs `Workspace.Read.All` or `Workspace.ReadWrite.All`.

#### Notebook Execution: Lineage and Run History

`include_notebook_execution` (off by default, requires `include_notebooks: true`) also models each notebook as a **pipeline**: one DataFlow per notebook (subtype "Fabric Spark Pipeline"), and under it one Spark-job DataJob (subtype "Fabric Spark Job") **per table the notebook writes**. Each job carries that output table's own upstreams, so lineage renders as `input → [job] → output` — precise table-to-table edges with the notebook transformation attributed, not one job with a cross-product of every table the notebook ever read and wrote. The lineage lives on the jobs, not the notebook dataset, so the code (view) and the lineage (process) stay cleanly separated. It emits two things from the notebook's run history over `notebook_execution_history_days` (default 7): table-level **lineage** on the per-output jobs, and a **run history** of `DataProcessInstance`s on the DataFlow.

**Lineage.** Fabric exposes no API that lists the tables a notebook reads or writes, and the source text hides them when paths are built at run time (e.g. `spark.read.format("delta").load(f"{source}{table}")` or `DeltaTable.forPath(spark, target)`). So the connector reads the **resolved Spark physical plans** of each run instead: for every run in the window it fetches the run's SQL executions from the Spark monitoring API (`livySessions` + the Spark History Server SQL API) and extracts the `abfss://` OneLake table paths actually read and written. A write to a catalog table (`saveAsTable`, `INSERT INTO`, `MERGE INTO`) names its target by workspace, lakehouse, schema and table instead of a path; the connector resolves those names to the lakehouse ids it listed in this run, and reports a write it cannot resolve (for example into a workspace this run does not scan). Attribution is **order-aware within a run**: a notebook usually reads a table in one Spark execution and writes a derived table in a later execution whose plan references a cached relation rather than the source path, so each written table is credited with the tables read earlier in the same run (the read set resets after each write). This keeps independent, sequential pipelines precise instead of collapsing a run into a cross-product, and recovers read-then-write edges that span executions. Those paths map directly to the GUID-based dataset URNs the connector emits. Because a notebook may apply only specific cells on a given run, lineage is **accumulated across all of the notebook's runs** in the window, giving a complete picture over time. Edges are kept whether or not this run ingests the tables, so a table that another recipe ingests, or that sits in a schema the identity cannot read, still gets the edge once it is ingested with the same `platform_instance`, `env` and `convert_urns_to_lowercase`. Paths that name the lakehouse instead of its GUID, `Files/` paths and internal Spark scratch paths (shuffle, lakehouse-warmup) are dropped. When a notebook has no run in the window, its plans cannot be read or a run has more SQL executions than the connector pages through, the jobs from earlier runs are kept rather than removed as stale. With `incremental_lineage`, which adds to earlier edges instead of replacing them, earlier jobs are always kept.

**Run history.** A Fabric run executes the whole notebook (the Job Scheduler reports one status per run, not per table), so for each run in the window the connector emits a `DataProcessInstance` of the notebook's DataFlow, read from the Job Scheduler `GET /workspaces/{id}/items/{itemId}/jobs/instances` API. Each instance records start/end time and the run result (success / failure / skipped).

Because lineage is only accumulated over the runs within the window, a full re-state would drop an edge once its run ages out of `notebook_execution_history_days`. Set `incremental_lineage: true` to emit each job's lineage as an additive patch instead: parsed edges are added to whatever is already in DataHub (including manually added edges), so lineage accumulates across ingestions rather than being replaced each run.

Python notebooks (the Python experience, not PySpark) run no Spark application, so their runs get no lineage from Spark plans; the run report counts them as `python_notebook_sessions_skipped`.

This makes extra API calls per notebook run, so it is slower than table/view extraction alone.

```yaml
source:
  type: fabric-onelake
  config:
    include_notebooks: true
    include_notebook_execution: true
    notebook_execution_history_days: 7
```

##### Column-Level Lineage from Notebooks

With `include_notebook_column_lineage` (on by default, used only when `include_notebook_execution` is on), each notebook job also carries column-level lineage, read from the same Spark plans as the table lineage. Spark gives every column an id that stays the same across a notebook run, so a written column is followed back through the run's earlier steps to the table columns it comes from: renames, casts and other expressions, aggregates, window functions, unions, unpivots (`stack`) and cached DataFrames. No notebook code is parsed.

A column gets no column lineage when:

- it is built only from literals;
- it comes from data that was never read from a table, such as `createDataFrame` or pandas;
- it is computed in a part of the write's query that Spark does not print, such as a write whose query ends in a sort or filter;
- the table is written by path (`df.write.save("Tables/...")`) rather than by name: Spark does not print the query of a path write, so these tables get table lineage only.

A table that only feeds columns is still added as a table-level input of the job.

###### Getting Lineage for More Than 25 Columns

Spark prints at most `spark.sql.debug.maxToStringFields` items of a list in a plan, 25 by default. A write with more columns lists the first 25 and ends with `... N more fields`, and those other columns have no column lineage. The run report shows a "Spark Plan Columns Not Printed" warning naming each such table and how many columns were left out.

Raise the setting in the Spark configuration the notebooks run with. Any of these works; only runs after the change are affected:

- **Environment (recommended):** in the workspace's Fabric Environment, open **Spark compute > Spark properties**, add `spark.sql.debug.maxToStringFields` with a value larger than your widest table, for example `1000`, and publish the environment. Notebooks that use it, or all notebooks if it is the workspace default environment, pick it up on their next session.
- **Notebook session:** add a first cell with

  ```text
  %%configure
  {"conf": {"spark.sql.debug.maxToStringFields": "1000"}}
  ```

- **In code:** run `spark.conf.set("spark.sql.debug.maxToStringFields", "1000")` before the cells that write tables.

Larger values make Spark's plans, and so its event logs and the Spark UI, longer.

##### Linking Notebooks to the Pipelines That Run Them

A Fabric Data Factory pipeline runs a notebook through a notebook activity (`TridentNotebook`). With `include_pipeline_links: true` (off by default, requires `include_notebook_execution: true`), the connector reads the Data Pipeline definitions in each scanned workspace and adds each activity that runs a notebook as an upstream job of that notebook's per-table jobs. Lineage then reads pipeline activity, notebook job, output table. The tables stay on the notebook's jobs only, so each table keeps one producer.

The activity URNs are built the way the [Fabric Data Factory](./fabric-data-factory.md) source builds them, from this recipe's `env` and `platform_instance`, so run that source with the same values. Each source still works on its own: without the Data Factory source the links point at activities DataHub does not have, and without this option the Data Factory activity still carries the notebook's URNs as custom properties. Only literal notebook ids in top-level activities are linked: a notebook chosen by a pipeline expression, or run inside a ForEach, If Condition or Until activity, is not.

Every pipeline in the workspaces this recipe scans is read, whatever the Data Factory recipe's `workspace_pattern` and `pipeline_pattern`, so keep the two recipes' scope the same, or links point at activities the Data Factory source does not ingest. A pipeline in a workspace this recipe does not scan is never read. Reading a pipeline definition needs read and write permission on the pipeline, so a Viewer gets a warning per pipeline. When a pipeline cannot be read, the run warns and adds its notebook lineage to what is there instead of replacing it, so links from earlier runs stay.

```yaml
source:
  type: fabric-onelake
  config:
    include_notebooks: true
    include_notebook_execution: true
    include_pipeline_links: true
```

#### Profiling

When `profiling.enabled` is `true`, the connector profiles each ingested table through that item's SQL Analytics Endpoint. The connection is `mssql+pyodbc` with the Microsoft ODBC Driver for SQL Server, and the statistics are computed by the same SQLAlchemy profiler the `mssql-odbc` source uses. Profiles are attached to the Fabric dataset URN, not a separate SQL Server dataset.

`profile_pattern` filters tables as `schema.table` and columns as `schema.table.column`, the same way `mssql-odbc` does. Column metrics (`include_field_null_count`, `include_field_distinct_count`, min/max/mean/median/stddev, quantiles, histograms, distinct value frequencies, and sample values), `profile_table_level_only`, `query_combiner_enabled`, and `max_workers` all apply. Set `turn_off_expensive_profiling_metrics` to skip quantiles, histograms, frequencies, and sample values.

`profile_table_row_limit`, `profile_table_size_limit`, and `profile_if_updated_since_days` are not enforced: every ingested table that `profile_pattern` allows is profiled, whatever its size or last update. The `mssql-odbc` source does not enforce them either. Use `profile_pattern` to keep large tables out of profiling.

`profiling.enabled` requires `sql_endpoint.enabled=true`.

#### Probe support

`datahub recipe probe` lists what the recipe's credential can see and judges it
the way ingestion will, without running an ingestion. Commands take display
names, which every `*_pattern` matches, and also accept GUIDs (the ids in
DataHub URNs). `datahub recipe probe methods --recipe recipe.yml` lists every
command and its parameters.

```bash
datahub recipe probe run workspaces --recipe recipe.yml
datahub recipe probe run tables --recipe recipe.yml \
  --workspace sales-ws --item lh_main --schema dbo
datahub recipe probe filter --recipe recipe.yml --kind Table \
  --parent sales-ws --parent lh_main --parent dbo --name orders
```

- `workspaces`, `lakehouses` and `warehouses` return each item's `name` and
  `id`. `schemas`, `tables` and `views` return names, and `columns`,
  `view_definition` and `sql_endpoint` describe one object.
- Tables of a schemas-disabled lakehouse are under `dbo`. `table_pattern` and
  `view_pattern` match `<schema>.<name>`.
- Pass `--item-type Lakehouse` or `--item-type Warehouse` only when a lakehouse
  and a warehouse share a name.
- A table or view verdict applies `schema_pattern` and `table_pattern` or
  `view_pattern`. It does not apply `lakehouse_pattern`, `warehouse_pattern` or
  `workspace_pattern`, because a parent path cannot say whether the item is a
  lakehouse or a warehouse, and the result carries a warning saying so. Judge
  those levels with `--kind "Fabric Lakehouse"`, `--kind "Fabric Warehouse"` or
  `--kind "Fabric Workspace"`.
- `extract_lakehouses`, `extract_warehouses` and `extract_views` set to `false`
  are reported as the reason a lakehouse, warehouse or view is excluded.
- `probe filter --kind "Fabric Schema"` does not model `extract_schemas: false`:
  ingestion then emits no schema containers, but `schema_pattern` still filters
  the tables, so the verdict still applies to them.
- Address workspaces and items by display name when a listing feeds
  `probe filter --from-run`. A GUID works for `probe run`, but the listing's
  parent path then carries the GUID, and patterns match display names. The
  result warns when this happens.
- `views`, `columns` and `view_definition` connect to the item's SQL Analytics
  Endpoint. They need `sql_endpoint.enabled: true` and the ODBC driver on the
  machine running the probe. `sql_endpoint` makes REST calls only, and reports
  the endpoint host ingestion would connect to.
- An empty `tables` result with a warning means the listing was refused (HTTP
  403 on a schemas-enabled lakehouse, or 404 on a staging warehouse). It does
  not mean there are no tables. Ingestion skips these items silently.
- The probe reads metadata only: no rows, no `queryinsights` query history, and
  no item definitions.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

- **Metadata Sync Delays**: The SQL Analytics Endpoint may have delays in reflecting schema changes. New columns or schema modifications may take minutes to hours to appear.
- **Missing Tables**: Some tables may not be visible in the SQL endpoint due to:
  - Unsupported data types
  - Permission issues
  - Table count limits in very large databases
- **Unreadable Schemas**: In a schemas-enabled lakehouse, a schema whose table listing returns HTTP 403 or 404 (typically a schema shortcut to a workspace the ingestion identity cannot read, or to a deleted target) is skipped with a warning. Its tables from earlier runs are kept from stale-entity removal until the schema can be read again or is denied with `schema_pattern`.
- **Graceful Degradation**: If schema extraction fails for a table, the table will still be ingested without column metadata (no ingestion failure)
- **View Extraction Requires SQL Endpoint**: Views are only discovered through the SQL Analytics Endpoint. If `sql_endpoint.enabled` is `false`, or if the endpoint is unreachable for a given Lakehouse/Warehouse, views in that item will not be ingested.
- **Usage Statistics Retention**: Fabric `queryinsights` retains query history for only **30 days**. Older usage cannot be backfilled, regardless of the configured `usage.start_time`.
- **Usage Statistics Requires SQL Endpoint**: Usage extraction reads `queryinsights.exec_requests_history` over the SQL Analytics Endpoint. If `sql_endpoint.enabled` is `false`, the configuration validator will reject `usage.include_usage_statistics=true`. If the endpoint is unreachable for a specific Lakehouse/Warehouse, usage for that item is skipped without failing the run.
- **Profiling Requires SQL Endpoint**: Table and column profiling queries the SQL Analytics Endpoint. If `sql_endpoint.enabled` is `false`, the configuration validator will reject `profiling.enabled=true`. If the endpoint is unreachable for a specific Lakehouse/Warehouse, profiling for that item is skipped.
- **Profiling Covers Tables Only**: Views are registered for usage tracking but are not profiled — only Delta/warehouse tables are.
- **Shortcuts Are Lakehouse Tables**: Shortcut detection lists `Tables` shortcuts on lakehouses. File shortcuts and warehouse items are not tagged. Schema shortcuts are supported only for schemas-enabled lakehouses, where the tables under them are listed by the OneLake table API. If the shortcuts API fails for a lakehouse, that lakehouse is ingested without shortcut tags.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
