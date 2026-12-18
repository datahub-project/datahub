### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### User and Ownership Handling

PowerBI Source supports two modes for handling user ownership:

##### Soft References Mode (Recommended - Default)

When `ownership.create_corp_user: false` (default), PowerBI will:

- Extract ownership information as URN references only
- NOT create user entities in DataHub
- User profiles must come from your identity provider (LDAP/SCIM/Okta)

This is the recommended approach as it prevents PowerBI from overwriting user profiles from your identity provider.

```yaml
ownership:
  create_corp_user: false # Default - soft references only
```

##### Full User Creation Mode (Opt-in)

When `ownership.create_corp_user: true`, PowerBI will:

- Create user entities with `displayName` and `email` from PowerBI
- This may overwrite existing user profiles from LDAP/Okta/SCIM

**Warning**: Only use this if PowerBI is your authoritative source for user information.

```yaml
ownership:
  create_corp_user: true # Opt-in - creates user entities
```

##### Filtering Owners by Access Rights

You can limit which users become owners using `owner_criteria`. Only users with at least one of the specified access rights will be assigned as owners:

```yaml
ownership:
  owner_criteria:
    - ReadWriteReshareExplore
    - Owner
    - Admin
```

Valid values depend on the PowerBI access right types for your resources (e.g., dataset, report, dashboard). If `owner_criteria` is not set or is an empty list, all users with `principalType: User` qualify as owners.

With `metadata_api_mode: workspace_apis`, dashboard and report owners come from workspace roles, so a non-empty `owner_criteria` is matched against the role names `Admin`, `Member`, `Contributor` and `Viewer` and must include at least one of them; item-level rights such as `ReadWriteReshareExplore` and `Owner` never match in this mode. In the example above only `Admin` applies, so it keeps workspace Admins. An unset or empty `owner_criteria` still makes every user principal an owner.

#### Admin scan vs. workspace listing

PowerBI ingestion uses two metadata paths per workspace:

| Path                       | When                                                                               | What it fetches                                                                                                                            | API volume                         |
| -------------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------- |
| Admin scan                 | The configured principal has admin-API access and the workspace scan returns data. | Reports, users, datasets, lineage, endorsements — all from a single workspace scan response.                                               | 1 scan request per workspace batch |
| Workspace listing fallback | The admin scan returns no data for a workspace (permissions, throttling, etc.).    | Reports via the per-workspace `/reports` endpoint; users via `/admin/reports/{id}/users` per report (only when `extract_ownership: true`). | O(workspaces + reports) requests   |

When the fallback engages, the ingestion report includes a **Report Scan Fallback Active** entry per workspace so you can correlate that workspace's slower ingestion with the missing scan output.

#### Workspace APIs mode

`metadata_api_mode: workspace_apis` replaces the admin scan with workspace-scoped calls (see the prerequisites above for the permissions it needs):

| Metadata                               | `admin_scan` (default)                              | `workspace_apis`                                                                                     |
| -------------------------------------- | --------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Datasets, tables, columns, measures    | Scanner API (`datasetSchema`, `datasetExpressions`) | `GET /groups/{id}/datasets` plus the semantic model's TMDL definition (`getDefinition`)              |
| Table and column lineage               | M expressions from the scan                         | M expressions from TMDL partitions, through the same parser, so upstream URNs are identical          |
| DirectLake lineage                     | Scan `relations` and Fabric artifact lists          | Fabric item listing; the lakehouse SQL endpoint referenced by the model is resolved to its lakehouse |
| Table, column and measure descriptions | Dataset description only                            | TMDL `///` doc comments on tables, columns and measures                                              |
| Ownership                              | Per-item users from the scan                        | Workspace role assignments (`GET /groups/{id}/users`)                                                |
| Paginated report to dataset binding    | `/reports/{id}/datasources`                         | The report's `.rdl` definition, falling back to `/reports/{id}/datasources`                          |
| Endorsements, apps, `modified_since`   | Supported                                           | Not available; the options are rejected                                                              |

Call volume replaces one scan per `scan_batch_size` workspaces with per-item requests:

- **Per workspace:** the item and dataset listings, plus the report, dashboard and user listings when `extract_reports`, `extract_dashboards` and `extract_ownership` are on.
- **Per semantic model:** one `getDefinition` (a long-running operation, polled for up to `scan_timeout` seconds) and its parameters, plus its refresh history and schedule with `extract_refresh_history`.
- **Per report:** its pages, plus its definition with `extract_report_field_usage`. A paginated report fetches its `.rdl` definition instead, and its data sources when that gives no binding.
- **Per dashboard:** its tiles.
- **Per Lakehouse:** one call to resolve its SQL analytics endpoint (with `extract_fabric_endpoint_lineage`, also a Warehouse call when no host is found).
- **Per dataflow:** one `getDefinition`, with `extract_dataflows`.

Fabric throttles at 500 calls per minute per principal; throttled calls are retried.

Push and streaming semantic models have no definition: they are ingested without tables, schema or lineage, with a warning.

##### Options that read item definitions

These options are off by default. Unless noted, they need `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions: true`.

| Option                            | What it adds                                                                                                                                                                                                          |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `extract_model_relationships`     | Semantic-model relationships as foreign-key constraints on the `from` table. Inactive relationships are marked `(inactive)`.                                                                                          |
| `extract_report_field_usage`      | On each report page chart, `inputFields` for the columns and measures its visuals and filters read, plus `visualCount` and `visualTypes`. Charts and tiles list only the tables they read as inputs.                  |
| `extract_report_filters`          | Report- and page-level filters as `filters` / `filterCount` properties (a truncated summary). Requires `extract_report_field_usage`.                                                                                  |
| `extract_report_visuals`          | Each visual on a report page as its own chart (subtype `PowerBI Visual`) with its own `inputFields`. Requires `extract_report_field_usage`.                                                                           |
| `extract_dax_reference_lineage`   | Lineage from DAX references: into calculated columns, and between measures. Requires `extract_column_level_lineage`.                                                                                                  |
| `extract_model_properties`        | Column and measure properties (key, nullable, hidden, format, display folder) and table properties (storage mode, partitions, incremental refresh, RLS roles, dataset parameters). Requires `extract_dataset_schema`. |
| `extract_composite_model_lineage` | Lineage from a composite model's remote tables to the source semantic model's tables, when that model is ingested in the same run. Requires `extract_lineage`.                                                        |
| `extract_dataflows`               | Dataflow Gen2 items as containers, their load-enabled queries as datasets with lineage, and edges from semantic-model tables that read them. `workspace_apis` only.                                                   |

Paginated reports get neither field usage, filters nor visuals.

Without any of these options, `workspace_apis` mode (or enrichment) still follows each column's TMDL `sourceColumn` for column lineage, gives calculated tables lineage from the model tables their DAX reads, and, with `extract_column_level_lineage`, gives measures lineage from the columns of other tables they reference.

:::caution Sensitive values
`extract_report_filters` records the literal values filters compare against, and `extract_model_properties` records RLS filters exactly as authored, which can contain user names or emails. Dataset parameters whose names look like secrets are masked as `***`, and role members are never ingested.
:::

Things to know before enabling them:

- **`extract_report_visuals` adds one chart per visual**, keyed by the visual's name in the report definition. With `patch_metadata: true` a removed visual stays listed on its report; run once with `patch_metadata: false` to rewrite the list.
- **`extract_dax_reference_lineage` writes `upstreamLineage` on tables that had none** (for example a measures-only table), replacing upstreams authored for them in the UI.
- **`extract_dataflows` lineage is table-level only.** Dataflow datasets have no schema. Mashup parameters are not resolved, so a source that takes its server or database from a parameter gets no upstream edge, or one that skips `server_to_platform_instance`.
- **Lineage is withheld, not wiped, on partial failures.** When a table's M source or composite-model source does not resolve in a run, or its upstream dataflow failed for a reason other than a 401/403, the connector writes no `upstreamLineage` for it, so the lineage stored by earlier runs is kept. With `enrich_from_item_definitions`, the same applies when a model's definition fetch fails for a reason other than a 401/403; a 401/403 there keeps emitting the scan's lineage.

##### Other options

These work in both metadata modes:

- `extract_refresh_history`: the latest completed and the latest failed refresh of each dataset as `Operation` aspects (`customOperationType: REFRESH`) on its tables, and its import refresh schedule as `refreshSchedule.*` custom properties. A failed refresh carries Power BI's error code and description, which can include data-source host and login names. The refresh-history call needs write permission on the dataset (for example `Contributor`).
- `extract_report_page_urls`: each page chart links to its URL in the Power BI service.
- `name_untitled_tiles`: a tile without a title is named `Tile <n>` after its position on the dashboard. The name can change when tiles are reordered; the URN does not.
- `extract_fabric_endpoint_lineage`: see below.

##### Fabric Lakehouse and Warehouse lineage

A semantic-model table that reads a Fabric Lakehouse or Warehouse in DirectLake mode always gets lineage to the OneLake table. With `extract_fabric_endpoint_lineage: true`, a table that reads one through its SQL analytics endpoint (`Sql.Database`, `Value.NativeQuery` or ODBC against a `*.datawarehouse.fabric.microsoft.com` host) also gets lineage to the OneLake table (`fabric-onelake` platform) instead of a generic `mssql` one. Map the workspace id in `server_to_platform_instance` to set the OneLake `platform_instance` and `env`.

Power BI lowercases lineage URNs while the OneLake connector keeps the source casing, so mixed-case names only join once the casing is reconciled. Set the pipeline-level `flags.auto_resolve_lineage_urns` with `platform: fabric-onelake` in this recipe (see [Lineage URN casing](https://docs.datahub.com/docs/metadata-ingestion/docs/dev_guides/lineage_urn_casing), which also covers the lowercasing alternatives and their trade-offs).

An endpoint that is not among the ingested workspaces' items keeps the generic `mssql` edge, with a warning. Datamarts, mirrored databases and SQL databases are never mapped to OneLake, because the OneLake connector does not ingest their tables; they keep the generic `mssql` edge too.

##### Failures

In `workspace_apis` mode, anything that would leave entities missing from a run is a failure rather than a warning, because stale-entity removal would otherwise soft-delete them on a green run. The main cases:

- A semantic model's or dataflow's `getDefinition` failing for any reason: refused (`Fabric API Permission Denied`), timed out or a server error (`Semantic Model Definition Not Fetched`, `Dataflow Definition Not Fetched`). Increase `scan_timeout` if the long-running operation times out.
- A dataset listing that fails (`GET /groups/{id}/datasets`), refused or otherwise, which removes the tables and lineage of every semantic model in that workspace.
- A report's pages that cannot be fetched (`Report Pages Not Fetched`), or, with `extract_report_visuals`, visual charts that cannot be built (`Report Visuals Not Emitted`), including when the report definition cannot be fetched.
- A dataflow mashup member that cannot be split out of the mashup (`Dataflow Query Not Parsed`), since it may define a load-enabled entity. A query whose M expression does not parse is only a warning.
- Every semantic-model definition in the run failing (`No Item Definitions Fetched`).

Other problems, such as a report definition that cannot be fetched (outside the visuals case above), a DAX reference or Fabric endpoint that does not resolve, or a dataflow outside `workspace_id_pattern`, are warnings in the ingestion report, each with a title naming the cause. With `enrich_from_item_definitions`, definition failures are warnings too, since the scan already provided the entities; only the visuals case above stays a failure.

#### Lineage

This source extracts table lineage for tables present in PowerBI Datasets. Lets consider a PowerBI Dataset `SALES_REPORT` and a PostgreSQL database is configured as data-source in `SALES_REPORT` dataset.

Consider `SALES_REPORT` PowerBI Dataset has a table `SALES_ANALYSIS` which is backed by `SALES_ANALYSIS_VIEW` of PostgreSQL Database then in this case `SALES_ANALYSIS_VIEW` will appear as upstream dataset for `SALES_ANALYSIS` table.

You can control table lineage ingestion using `extract_lineage` configuration parameter, by default it is set to `true`.

With `emit_report_dataset_edges: false`, the next ingestion run removes all direct report-to-table edges on non-paginated reports, including edges added manually or by other sources. This option defaults to `true`. Page lineage is unchanged, and paginated reports keep their direct edges because they have no pages.

PowerBI Source extracts the lineage information by parsing PowerBI M-Query expressions and from dataset data returned by the PowerBI API.

The source will attempt to extract information from ODBC connection strings in M-Query expressions to determine the database type. If the database type matches a supported platform and the source is able to extract enough information to construct a valid Dataset URN, it will extract lineage for that data source.

PowerBI Source will extract lineage for the below listed PowerBI Data Sources:

1.  Snowflake
2.  Oracle
3.  PostgreSQL
4.  Microsoft SQL Server
5.  Google BigQuery
6.  Databricks
7.  MySQL
8.  Amazon Redshift
9.  Amazon Athena
10. Starburst / Trino

Native SQL query parsing is supported for `Snowflake`, `Amazon Redshift`, `Oracle`, and ODBC data sources.

#### Semantic Model and Metric Entities

In the classic shape each Power BI dataset is a `Semantic Model` **container** whose tables are `Table` datasets, and measures are schema fields on those tables.

With `emit_semantic_model_entities` on, each Power BI dataset maps to first-class semantic entities instead:

- the dataset becomes a **`semanticModel`** entity, filed under its workspace. It gets the same owner and endorsement tags as its tables, and with `extract_model_relationships` the model's active relationships as join paths between its tables,
- each table becomes a logical dataset with subtype **`Semantic Model Dataset`**. It keeps its dataset URN and every aspect of the classic shape (schema, lineage, ownership, tags), and its columns and measures are annotated as dimensions and measures,
- each measure becomes a **`metric`** entity with its DAX expression. It reads its own table and the tables its DAX references, and with `extract_column_level_lineage` the fields too.

Hidden measures are not emitted as metrics; set `include_hidden_measures_as_metrics: true` to include them. Hidden columns and measures stay annotated fields of their table either way.

Lineage resolves end to end as `Metric -> Semantic Model Dataset -> physical table`.

Settings:

- **The default follows the server:** on for DataHub Cloud >= 2.1.0 unless the Metrics feature is disabled, off for OSS and older Cloud servers. Set `true` to request it (OSS needs `METRICS_ENABLED=true`), or `false` to keep the classic shape.
- **It needs `include_workspace_name_in_dataset_urn: true`**, so tables of same-named datasets in different workspaces get their own URNs. An explicit `true` without it fails the recipe; when the server would turn it on by default, the run keeps the classic shape and reports why. Turning `include_workspace_name_in_dataset_urn` on changes the URN of every table: see the breaking-changes note linked from its description.
- **`extract_datasets_to_containers` has no effect:** the semanticModel replaces the dataset container.
- **Azure Analysis Services does not compete:** that connector does not write Power BI semantic models when it reads the XMLA endpoint with `platform: powerbi`.

Switching between the shapes, in either direction:

- **Run with a `stateful_ingestion` block enabled in the recipe.** Stale-entity removal then deletes what only the previous shape emitted: the dataset containers (with `extract_datasets_to_containers`) when turning it on, the semanticModel and metric entities when turning it off. Removal is skipped for a run that reports a failure. When more than `fail_safe_threshold` (75% by default) of the previous entities would go, removal is skipped and the run fails, which turning it off can trigger.
- **Tables keep their URNs.** The first run in the classic shape rewrites their subtype and browse path. The `semanticModelProperties` and field annotations stay on the tables, pointing at the removed model, until the tables are deleted.

:::caution Pin the setting
Left unset, the shape is decided on every run from the server version and the Metrics setting, so a server upgrade or a failed server check can switch it. If the Metrics check fails, stale-entity removal is skipped for that run. Removed entities are soft-deleted: what you added to them in DataHub (documentation, owners, glossary terms, tags, domains) is hidden with them and comes back if they are restored. Set `emit_semantic_model_entities` to `true` or `false` to keep one shape.
:::

```yaml
source:
  type: powerbi
  config:
    emit_semantic_model_entities: true
    include_workspace_name_in_dataset_urn: true
```

#### ODBC Hierarchical Navigation

When a table navigates an ODBC source (`Odbc.DataSource(..., [HierarchicalNavigation=true])`), the upstream URN is built from the navigation levels in the shape that platform's own source plugin emits:

| Platform                                                                  | URN shape               |
| ------------------------------------------------------------------------- | ----------------------- |
| Oracle, Hive                                                              | `schema.table`          |
| BigQuery, Snowflake, Postgres, MSSQL, Redshift, Databricks, Db2, Informix | `database.schema.table` |
| Athena                                                                    | `database.table`        |
| MySQL, Teradata                                                           | `database.table`        |
| Other platforms (Sybase, Elasticsearch, Excel, ...)                       | not emitted             |

Db2, Informix and Teradata have no `dataset_type_mapping` key of their own, so their ODBC lineage is emitted while `dataset_type_mapping` includes `Odbc` (the default), and takes that entry's `platform_instance` when platform instances are resolved from `dataset_type_mapping`. Db2 lineage comes from navigation only: the SQL parser has no Db2 dialect, so `Odbc.Query` on Db2 reports a SQL parsing failure and emits no lineage. The other platforms in the table follow their own key, for example `Sql` for MSSQL, `MySQL` or `Snowflake`. ODBC lineage to the platforms in the last row is not emitted: their DataHub sources, where one exists, name datasets differently, so the URNs would not join.

Upstream URNs are lowercased while `convert_lineage_urns_to_lowercase` is on (the default). The Informix and Oracle sources emit lower-case names for unquoted identifiers, so their ODBC lineage joins with the default. The Db2 source keeps the case Db2 stores, usually upper case (`TESTDB.SALES.ORDERS`), so Db2 lineage joins only with `convert_lineage_urns_to_lowercase: false`. The Teradata source keeps the case each object was created with unless it runs with `convert_urns_to_lowercase: true`, so Teradata lineage joins with the default only for lower-case names or with that option on. That flag applies to every upstream in the recipe, so with it off the other platforms' URNs also keep the case Power BI reports.

For MySQL and Teradata, navigation with a Schema but no Database level emits `schema.table`: the schema is the database. Navigation with both levels is skipped with a warning unless the two names match, since `database.table` cannot keep a second level without merging tables from different schemas.

If navigation does not expose every level, for example a driver that reports no catalog so the navigation starts at the schema, supply the missing levels per DSN with `dsn_to_database_schema`. Navigation always wins: the mapping only fills levels that navigation did not supply, and only levels the platform's URN shape uses. Three-tier platforms use both parts. MySQL, Teradata and the other platforms in the last table row use only the database part. Hive uses a one-part value as the schema, Athena uses the second part (or a one-part value) as its database, and Oracle never uses a one-part value as the schema.

```yaml
source:
  type: powerbi
  config:
    dsn_to_database_schema:
      bq_analytics: my_project # BigQuery: supplies the project
      snow_dsn: ANALYTICS.PUBLIC # Snowflake: database.schema
      hive_prod: product_analytics # Hive: a one-part value is the schema
      oracle_dsn: ORCL.HR # Oracle: database.schema; the database is used only with default_database (below)
```

If a required level still cannot be resolved (for other platforms, the database), lineage for that table is skipped with a `Can not determine qualified table name` warning (`Cannot build two-tier ODBC table name` for Oracle and Hive) that names the DSN. A navigation step without a `Kind` of `Database`, `Schema`, `Table` or `View`, such as `Source{[Name="sales"]}`, names a level that cannot be placed, so the table is skipped with an `ODBC navigation level not recognised` warning instead of filling that level from `dsn_to_database_schema`.

Oracle over ODBC emits `schema.table` by default. If your Oracle ingestion uses `add_database_name_to_urn: true`, set `default_database` under `server_to_platform_instance`. For a DSN-only connection string the key is the DSN name, not a TNS alias. The database then comes from navigation, then the `dsn_to_database_schema` value, then `default_database`:

```yaml
source:
  type: powerbi
  config:
    server_to_platform_instance:
      oracle_dsn:
        default_database: ORCL # emits orcl.hr.employees instead of hr.employees
```

Databricks navigation through the constant `SPARK` catalog of the Simba Spark driver treats the catalog as missing, because `spark.<schema>.<table>` never matches a Databricks catalog. Supply the real catalog with `dsn_to_database_schema`, for example `spark_dsn: hive_metastore`; without it the table is skipped with a warning.

DSN names in `dsn_to_platform_name` and `dsn_to_database_schema` are matched case-insensitively, and braces around a DSN name are ignored, so `dsn={My DSN}` matches the key `My DSN` or `{My DSN}` in every mapping. A recipe may list the same DSN under keys that differ only in case or braces, but they must map to the same target (the same platform, or the same database and schema, compared case-insensitively unless `convert_lineage_urns_to_lowercase` is off); conflicting values fail config validation.

ODBC SQL queries (`Odbc.Query`) are parsed as SQL and keep their own URN shapes: the per-platform rules above apply only to hierarchical navigation, with these exceptions. Oracle queries follow the same `default_database` rule as navigation and fall back to `default_schema` for unqualified tables, so both paths emit the same URN. A one-part `dsn_to_database_schema` value is not used as the schema here either: if neither the value nor `default_schema` gives a schema, unqualified tables are emitted as `table` with an `Oracle ODBC query lineage missing schema` warning, as for native Oracle queries, instead of being skipped. For MySQL and Teradata, the `dsn_to_database_schema` part that navigation uses (the database) fills only unqualified table names, so both paths emit `database.table`. For Hive, the schema (or a one-part value) fills only unqualified table names, so both paths emit `schema.table`. For Athena both paths drop the leading catalog, keep the server's `platform_instance`, and apply `athena_table_platform_override`.

#### Oracle TNS Aliases and Inline Native Queries

PowerBI users can connect to Oracle via a TNS alias (any `tnsnames.ora`-based deployment) and embed SQL inline using a `Query=` argument:

```text
let
  Source = Oracle.Database(
    "EDWPSFN",
    [HierarchicalNavigation = true,
     Query = "SELECT … FROM PS_VENDOR, PS_COR_CNTRCT_PROJ …"])
in
  Source
```

Three Oracle.Database first-argument forms are recognized:

1. EZ-Connect: `host:port/service[.domain]`
2. Bare TNS alias: e.g. `EDWPSFN`, `MYDB.WORLD`
3. Full TNS descriptor: `(DESCRIPTION=(ADDRESS=…)(CONNECT_DATA=(SERVICE_NAME=foo)))`

For the bare-alias and descriptor forms, the alias / SERVICE_NAME becomes the `server` key for `server_to_platform_instance` lookup. The lookup is case-insensitive, so `EDWPSFN` in the M-Query matches an `EDWPSFN` (or `edwpsfn`) entry in the recipe.

##### Matching the Oracle URN shape (database segment)

The generated upstream URN must match the URN that your Oracle ingestion produces for the same table, otherwise the lineage edge points at a dataset that does not exist. Oracle ingestion emits **2-part `schema.table`** URNs by default, and **3-part `database.schema.table`** URNs only when it runs with `add_database_name_to_urn: true`.

PowerBI derives the database segment from the connection form:

| Oracle.Database form           | Database segment              |
| ------------------------------ | ----------------------------- |
| EZ-Connect `host:port/service` | the `service` (always 3-part) |
| Bare TNS alias / descriptor    | none — 2-part by default      |

So a bare TNS alias produces a 2-part URN, which is correct for a default Oracle ingestion. If your Oracle ingestion uses `add_database_name_to_urn: true`, set `default_database` on the alias entry to supply the missing segment (use the same value as the Oracle ingestion's `database` / `urn_db_name`):

```yaml
source:
  type: powerbi
  config:
    server_to_platform_instance:
      EDWPSFN:
        default_database: edwprd # only if Oracle ingestion uses 3-part URNs
        default_schema: sysadm # owner schema for unqualified inline-SQL tables
        # platform_instance: EDWPSFN  # only set this if your Oracle ingestion uses one
```

##### Qualifying unqualified inline SQL (`default_schema`)

Because inline `Query=` SQL often references unqualified tables, declare a `default_schema` on the alias entry so those references resolve to the ingested Oracle datasets. `default_schema` only applies to inline native SQL — hierarchical navigation takes the schema from the M-Query itself.

If `default_schema` is missing and the inline SQL references unqualified tables, lineage will still be drawn for any qualified tables in the SQL, and a structured warning will appear in the ingestion report telling you exactly which alias needs the knob set.

At least one of `default_schema` / `default_database` must be set for an Oracle entry; a mapping that needs neither should be a plain `platform_instance` / `env` entry.

#### BigQuery EXTERNAL_QUERY Federation

If you query BigQuery from PowerBI, you may use BigQuery federation
(`EXTERNAL_QUERY("project.region.connection", "<sql>")`) to run SQL on an external
engine such as Cloud SQL or AlloyDB. The generic SQL parser cannot resolve those
calls — the arguments are string literals, not table identifiers — so the federated
upstream is skipped (and reported in the ingestion report) unless you map each
connection to its external platform.

**Requirements:** `native_query_parsing: true`,
`enable_advance_lineage_sql_construct: true`, and `extract_lineage: true` (the
default). Federation is resolved while extracting lineage, so configuring the
mapping with any of these disabled fails config validation rather than silently
doing nothing. The target `platform` must be one of the platforms PowerBI
lineage supports: `athena`, `bigquery`, `databricks`, `fabric-onelake`, `hive`,
`mssql`, `mysql`, `odbc`, `oracle`, `postgres`, `redshift`, `snowflake`, or
`trino`.
Other DataHub platforms such as `cloudsql`, `alloydb`, `spanner`, or `mariadb`
are rejected at config validation even though they exist in DataHub, so point
the mapping at the engine's wire-compatible platform instead (Cloud SQL and
AlloyDB expose `postgres` or `mysql`). If you narrow `dataset_type_mapping`,
keep the target platform's PowerBI name in that mapping so the resolved upstream
is not filtered out.

**Configuration:**

```yaml
source:
  type: powerbi
  config:
    native_query_parsing: true
    enable_advance_lineage_sql_construct: true
    # ... other config ...
    bigquery_external_query_connection_to_platform:
      "my-gcp-project.us-east1.my_cloudsql_connection":
        platform: postgres # required; e.g. postgres, mysql
        default_database: ext_db # optional; match your external source's URN shape
        default_schema: public # optional
        # platform_instance: pg-prod  # optional
        # env: PROD                  # optional
```

The map key is the connection id exactly as it appears as the first
`EXTERNAL_QUERY` argument (`project.region.connection`). The mapping is a no-op for
queries that do not contain `EXTERNAL_QUERY` calls. Unmapped connections are
reported as info (`BigQuery EXTERNAL_QUERY connection not mapped`); parse failures
and empty resolutions are reported as warnings under `SQL Parsing Failure`.

#### Athena Federated Query Platform Override

When using Amazon Athena via ODBC that queries federated data sources (e.g., Athena querying MySQL via a federated connector), the lineage URNs will default to the Athena platform. Use `athena_table_platform_override` to point lineage to the actual source platform instead of Athena.

The rewritten URN keeps Athena's `database.table` name, so it only matches a target whose own source plugin emits two-part names, such as MySQL. A three-tier target such as Postgres emits `database.schema.table`, so an override to it never connects.

**Configuration:**

```yaml
source:
  type: powerbi
  config:
    # ... other config ...
    dsn_to_platform_name:
      MyAthenaDSN: athena
    athena_table_platform_override:
      # DSN-scoped entry (takes precedence)
      - dsn: MyAthenaDSN
        database: analytics
        table: users
        platform: mysql
        platform_instance: mysql_prod # optional; see below
      # Global entry (fallback for any DSN)
      - database: reporting
        table: orders
        platform: mysql
```

**Fields:**

- `database`, `table`: the Athena `database.table` after the catalog is stripped. Matched case-insensitively.
- `platform`: the DataHub platform of the federated source.
- `dsn` (optional): limits the entry to one DSN. DSN-scoped entries take precedence over global ones, so the same table name can map differently across Athena data sources.
- `platform_instance` (optional): set this when the federated source is ingested under a platform instance, so the URN matches that source's entities. Athena's own platform instance is never carried over.
- `env` (optional): the env the federated source is ingested under, such as `PROD`. Defaults to the Athena server's env.

An entry that matches no Athena upstream during a run is reported as `Athena table platform override never matched` at info level. It is not a warning because a correct entry's table may not be processed in every run, for example with `modified_since` or workspace filters.

**Note:** This override only applies to Athena ODBC connections. For other ODBC platforms, lineage will use the platform determined from the DSN configuration.

For example, consider the SQL query shown below. The table `OPERATIONS_ANALYTICS.TRANSFORMED_PROD.V_UNIT_TARGET` will be ingested as an upstream table.

```shell
let
  Source = Value.NativeQuery(
    Snowflake.Databases(
      "sdfsd788.ws-east-2.fakecomputing.com",
      "operations_analytics_prod",
      [Role = "OPERATIONS_ANALYTICS_MEMBER"]
    ){[Name = "OPERATIONS_ANALYTICS"]}[Data],
    "select #(lf)UPPER(REPLACE(AGENT_NAME,\'-\',\'\')) AS Agent,#(lf)TIER,#(lf)UPPER(MANAGER),#(lf)TEAM_TYPE,#(lf)DATE_TARGET,#(lf)MONTHID,#(lf)TARGET_TEAM,#(lf)SELLER_EMAIL,#(lf)concat((UPPER(REPLACE(AGENT_NAME,\'-\',\'\'))), MONTHID) as AGENT_KEY,#(lf)UNIT_TARGET AS SME_Quota,#(lf)AMV_TARGET AS Revenue_Quota,#(lf)SERVICE_QUOTA,#(lf)BL_TARGET,#(lf)SOFTWARE_QUOTA as Software_Quota#(lf)#(lf)from OPERATIONS_ANALYTICS.TRANSFORMED_PROD.V_UNIT_TARGETS#(lf)#(lf)where YEAR_TARGET >= 2020#(lf)and TEAM_TYPE = \'foo\'#(lf)and TARGET_TEAM = \'bar\'",
    null,
    [EnableFolding = true]
  ),
  #"Added Conditional Column" = Table.AddColumn(
    Source,
    "Has PS Software Quota?",
    each
      if [TIER] = "Expansion (Medium)" then
        "Yes"
      else if [TIER] = "Acquisition" then
        "Yes"
      else
        "No"
  )
in
  #"Added Conditional Column"
```

Use full-table-name in `from` clause. For example dev.public.category

#### M-Query Pattern Supported For Lineage Extraction

Lets consider a M-Query which combine two PostgreSQL tables. Such M-Query can be written as per below patterns.

**Pattern-1**

```shell
let
Source = PostgreSQL.Database("localhost", "book_store"),
book_date = Source{[Schema="public",Item="book"]}[Data],
issue_history = Source{[Schema="public",Item="issue_history"]}[Data],
combine_result  = Table.Combine({book_date, issue_history})
in
combine_result
```

**Pattern-2**

```shell
let
Source = PostgreSQL.Database("localhost", "book_store"),
combine_result  = Table.Combine({Source{[Schema="public",Item="book"]}[Data], Source{[Schema="public",Item="issue_history"]}[Data]})
in
combine_result
```

`Pattern-2` is _not_ supported for upstream table lineage extraction as it uses nested item-selector i.e. {Source{[Schema="public",Item="book"]}[Data], Source{[Schema="public",Item="issue_history"]}[Data]} as argument to M-QUery table function i.e. Table.Combine

`Pattern-1` is supported as it first assigns the table from schema to variable and then variable is used in M-Query Table function i.e. Table.Combine

#### Extract endorsements to tags

By default, extracting endorsement information to tags is disabled. The feature may be useful if organization uses [endorsements](https://learn.microsoft.com/en-us/power-bi/collaborate-share/service-endorse-content) to identify content quality.

Please note that the default implementation overwrites tags for the ingested entities, if you need to preserve existing tags, consider using a [transformer](../../../../metadata-ingestion/docs/transformer/dataset_transformer.md#simple-add-dataset-globaltags) with `semantics: PATCH` tags instead of `OVERWRITE`.

#### Profiling

The profiling implementation is done through querying [DAX query endpoint](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/execute-queries). Therefore, the principal needs to have permission to query the datasets to be profiled. Usually this means that the service principal should have `Contributor` role for the workspace to be ingested. Profiling is done with column-based queries to be able to handle wide datasets without timeouts.

Take into account that the profiling implementation executes a fairly big number of DAX queries, and for big datasets this is a significant load to the PowerBI system.

The `profiling_pattern` setting may be used to limit profiling actions to only a certain set of resources in PowerBI. Both allowed and deny rules are matched against the following pattern for every table in a PowerBI Dataset: `workspace_name.dataset_name.table_name`. Users may limit profiling with these settings at table level, dataset level or workspace level.

#### Probing a PowerBI recipe

`datahub recipe probe` checks a PowerBI recipe against the live tenant before a run. It authenticates with the recipe's own service principal and `environment`, uses the same REST endpoints, paging and retries as ingestion, and returns metadata only. It never starts the admin workspace scan. Run it with the read-only service principal that ingestion uses.

| Command            | Parameters  | Returns                                                                                                                            |
| ------------------ | ----------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `workspaces`       | `limit`     | Each listed workspace's name, id, type, `type_allowed` (the `workspace_type_filter` verdict) and, with the admin API, state        |
| `reports`          | `workspace` | The reports in one workspace, by workspace name, with `type` `Report` or `PaginatedReport`, and the workspace's id, type and state |
| `dashboards`       | `workspace` | The dashboards in one workspace, by workspace name, with the workspace's id, type and state                                        |
| `admin_api_access` | none        | Whether the credential can call the read-only admin APIs                                                                           |
| `api`              | `path`      | One raw response from `/groups`, `/groups/{id}/reports` or `/groups/{id}/dashboards`                                               |

The workspace listing follows the recipe: the regular API's member workspaces by default, or the whole tenant with `admin_apis_only`. It is narrowed by `modified_since` the same way ingestion narrows it. If no workspace was modified since that date, ingestion applies no filter and lists every workspace, and the probe does the same and says so. If PowerBI rejects the date, for example because it is more than 30 days ago, the probe fails with an error that names `modified_since`. If the modified-workspaces list cannot be read at all, for example without admin API access, ingestion lists every workspace, and the probe does the same with a warning.

Ingestion keeps a workspace only when it passes `workspace_name_pattern`, `workspace_id_pattern` and `workspace_type_filter` together, and its admin scan also skips any workspace whose state is not `Active`. A name alone answers only the first of these, so save the listing and judge them all from it. The state is judged only when the listing has one, which means with `admin_apis_only`:

```shell
datahub recipe probe run workspaces --recipe recipe.yml --report-to workspaces.json
datahub recipe probe filter --recipe recipe.yml --kind Workspace --from-run workspaces.json
datahub recipe probe run reports --recipe recipe.yml --workspace "Sales"
```

The id and type rules are judged only from a record that carries the workspace's id and type. With `--name` instead of `--from-run`, there is none, so the result judges the name alone and warns that the id and type rules need such a record. Reports and dashboards have no filters of their own: their workspace's verdict decides, and `extract_reports` and `extract_dashboards` switch them off. Each report and dashboard record carries its workspace's `workspace_id`, `workspace_type` and `workspace_state`, so a saved `reports` or `dashboards` run judged with `--from-run` applies all three workspace rules and the state rule. The same warning still appears there, because the `--parent` workspace itself is judged by name, but the verdicts use the facts on each row. A saved record with an id but no type is a workspace whose type is null, and it is excluded by `workspace_type_filter`, as ingestion excludes it. `reports` and `dashboards` also warn when ingestion would read nothing in the workspace, and name the rule that drops it. With `--parent` and `--name` alone, only the workspace's name is judged.

`admin_api_access: denied` means ingestion still runs but gets none of the workspace scan's metadata: no scan-derived lineage, endorsements or apps, because the scan always uses the admin APIs, even with `admin_apis_only: false`. Paginated-report datasource lineage still comes through the regular API.

Personal workspaces are named after their owner. Unless `workspace_type_filter` includes their type, ingestion skips them, and the probe counts them in a warning without listing them, in `workspaces` and in the `api` command's `/groups` response alike. In the `/groups` response, a record with no type is withheld too, since it may be a personal workspace. The `api` command refuses a path that would be sent differently from how it is written, such as `/./groups` or `/group%73`: write the path as it is sent, with spaces and non-ASCII characters percent-encoded. The `api` command does not allow the admin endpoints, `$expand`, datasets, datasources, parameters or users, so it cannot return these names, email addresses or connection details.

### Limitations

- Some metadata and lineage fields are only available through admin APIs or specific tenant settings. In `workspace_apis` mode endorsements, apps, `modified_since` and per-item owners are not available, and the service principal needs the `Contributor` role rather than read-only access.
- Lineage quality depends on available model metadata and supported query/source patterns.
- Large tenants with many workspaces can require longer extraction windows.

### Troubleshooting

- **Authentication failures**: verify `tenant_id`, `client_id`, and `client_secret`, and confirm the app has the required Power BI API permissions.
- **Missing workspaces/assets**: check service principal access to target workspaces or enable the required admin API mode/settings.
- **Lineage gaps**: confirm lineage-related config is enabled and that semantic models expose supported upstream source details.
