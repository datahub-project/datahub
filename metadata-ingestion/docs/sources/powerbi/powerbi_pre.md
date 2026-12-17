### Overview

The `powerbi` module ingests metadata from Powerbi into DataHub. It is intended for production ingestion workflows and module-specific capabilities are documented below.

This plugin extracts the following:

- Power BI dashboards, tiles and datasets
- Names, descriptions and URLs of dashboard and tile
- Owners of dashboards

### Prerequisites

:::note Breaking Change
`metastore` in a Databricks `server_to_platform_instance` entry was removed in [#22290](https://github.com/datahub-project/datahub/pull/22290). A recipe that sets it still runs, with a warning, but Databricks lineage now uses `catalog.schema.table`. Keep `platform_instance` in that entry equal to your Unity Catalog recipe's. See the [breaking-changes note](https://docs.datahub.com/docs/how/breaking-changes).
:::

In order to execute this source, you will need to have a Microsoft Entra Application service principal and grant permissions to it inside Power BI.

[Power BI's APIs](https://learn.microsoft.com/en-us/rest/api/power-bi/) can be categorized into two sets of API methods, with different permission structures:

- Public APIs are designed for developers to interact with specific resources within a tenant, and require the Entra application to be explicitly granted access to individual Workspaces.
- The Admin APIs are designed for administrators to interact with the entire Power BI tenant at a high level, and return metadata on all Power BI resources.

The recommended way to execute Power BI ingestion is to do both: add your Entra application to the workspaces you want to ingest, andgrant it access to the public _and_ Admin APIs. That way ingestion can extract the most metadata.

#### Public APIs ingestion

To grant public API access to your Entra application:

1. **Grant permissions to access Fabric public APIs:** Add your Entra Application's parent Entra Group under your Power BI/Fabric tenant settings in order to grant API access.

   a. In Power BI or Fabric, go to `Settings` -> `Admin portal`

   b. In the `Admin portal`, navigate to `Tenant settings`

   d. Under `Developer Settings`, enable the option `Service principals can call Fabric Public APIs` (or `Allow service principals to use Power BI APIs` in older versions of Power BI), and add your application's Entra group under `Specific security groups`.

2. **Add your Entra application as a member of your Power BI workspaces:** For workspaces which you want to ingest into DataHub, add the Entra application as a member. For most cases `Viewer` role is enough, but for profiling the `Contributor` role is required.

If you have granted your Entra application permissions to the public APIs and added it as a member in a workspace, then the Power BI Source will be able to ingest the below metadata of that particular workspace:

- Dashboards
- Dashboard Tiles
- Reports
- Report Pages

If you don't want to add an Entra application as a member in your workspace, then you can enable `admin_apis_only: true` in your recipe to use the Power BI Admin API only. Caveats of setting `admin_apis_only` to `true`:

- Report Pages will not get ingested as the page API is not available in the Power BI Admin API
- [Power BI Parameters](https://learn.microsoft.com/en-us/power-query/power-query-query-parameters) will not get resolved to actual values while processing M-Query for table lineage
- Dataset profiling is unavailable, as it requires access to the non-admin workspace API

#### Admin APIs ingestion

To grant admin API access to the Entra application:

1. **Grant permissions to access Admin APIs:** Add your Entra Application's parent Entra Group under your Power BI/Fabric tenant settings in order to grant API access.

   a. In Power BI or Fabric, go to `Settings` -> `Admin portal`

   b. In the `Admin portal`, navigate to `Tenant settings`

   d. For each of the following options, enable the option and add your Entra application's Group under `Specific security groups`:

   - `Service principals can access read-only admin APIs`
   - `Enhance admin APIs responses with detailed metadata`
   - `Enhance admin APIs responses with DAX and mashup expressions`

If you have granted your Entra application permissions to the Admin APIs, then the Power BI Source will be able to ingest the below listed metadata of that particular workspace:

- Lineage
- Datasets
- Endorsement as tag
- Dashboards
- Dashboard Tiles
- Reports
- Report Pages
- App

#### Workspace APIs ingestion (no admin API access)

If granting tenant-level admin API access is not an option, set `metadata_api_mode: workspace_apis`. In this mode the connector never calls the Admin Scanner API:

- Semantic-model schemas, M expressions and lineage come from the Fabric item-definition APIs (TMDL for semantic models, PBIR for reports).
- Ownership comes from workspace role assignments.

##### Requirements

All requirements are scoped to the workspaces you ingest.

| Requirement                                                                                                    | Why                                                                                                                              |
| -------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| Tenant setting `Allow service principals to use Power BI APIs` (Developer settings)                            | Every Power BI REST call (workspaces, datasets, reports, dashboards, refresh history and schedule, workspace users).             |
| Tenant setting `Service principals can use Fabric APIs` (Developer settings)                                   | Fabric item listing and `getDefinition` for semantic models, reports and paginated reports.                                      |
| **Contributor** role on each workspace (a security group containing the application is fine)                   | `getDefinition` and the full dataset listing need read _and_ write item permission; `Viewer` only returns dataset ids and names. |
| The same role on workspaces that host shared semantic models used by your reports                              | Report-to-dataset lineage is resolved across workspaces only for datasets the principal can read.                                |
| No encrypted (protected) sensitivity labels on the semantic models and reports, or usage rights to remove them | Fabric refuses `getDefinition` for items with an encrypted label.                                                                |
| `environment: COMMERCIAL`                                                                                      | The connector only knows the commercial Fabric API endpoint.                                                                     |

No Microsoft Entra application permissions need to change: both API families are authorized through the tenant settings and workspace roles above. The application requests a second token audience (`https://api.fabric.microsoft.com/.default`) in addition to the Power BI one.

:::caution Viewer role is not enough for lineage
If the principal only has the `Viewer` role on a workspace, the dataset listing still returns each dataset's id and name, so the workspace, its reports and dashboards are ingested and linked to their datasets. But `getDefinition` is refused, so:

- Those datasets have no tables, columns, measures or upstream lineage, and the run reports a failure for each refused semantic-model definition.
- A refused report definition only loses visual field usage and is a warning. The exception is a Power BI report (not a paginated report) with `extract_report_visuals` on: the run also reports a `Report Visuals Not Emitted` failure.

Grant `Contributor` on every workspace you expect lineage from.
:::

##### What is ingested

- Workspaces, dashboards and tiles
- Reports and report pages
- Datasets with tables, columns, measures and their descriptions
- M expressions
- Table and column lineage, including DirectLake lineage to Fabric Lakehouses and Warehouses
- Paginated-report dataset bindings
- Owners derived from workspace roles

##### What stays admin-only

The connector rejects these options together with `workspace_apis`:

- `extract_endorsements_to_tags`
- `filter_dataset_endorsements`
- `extract_app`
- `modified_since`
- `admin_apis_only`
- Per-report and per-dashboard owners. Owners are the workspace's members instead, filtered by `ownership.owner_criteria` against `Admin`, `Member`, `Contributor` and `Viewer`.

##### Report field usage and filters

With `extract_report_field_usage` enabled, a Power BI report whose definition is fetched and parsed gets, on each page chart, the model fields its visuals read. The fields its report-level and page-level filters read are added to the page's `inputFields`. Both definition formats are supported:

- PBIR (`definition/pages/*/visuals/*/visual.json`)
- PBIR-Legacy (a single `report.json`)

Set `extract_report_filters: true` as well to record those filters as `filters` / `filterCount` properties on the report and its pages.

- A report whose definition is refused or cannot be parsed gets neither its filters nor their fields.
- Paginated reports never get field usage or filters.
- `filters` is a summary, not the complete filter definition:
  - It holds at most 50 entries. `filterCount` is the full count and `filtersTruncated: true` marks a shortened list.
  - A rendered condition is cut to 500 characters and lists at most 20 `In` values.
  - A condition shape the connector does not recognize is kept as its raw JSON, cut to 200 characters.

:::caution Filters can contain business data
A filter's rendered condition includes the literal values it compares against (for example the selected categories or thresholds), so these properties can contain business data. That is why they need their own flag.
:::

**Chart and tile inputs.** When field usage is extracted, a page chart and a tile pinned from a report list as inputs only the model tables their fields read, out of the tables this run emitted:

- A model left out by `filter_dataset_endorsements` gives its charts no table inputs at all.
- A table counts as read when a field reference names it, even if that field is missing from the fetched schema.

In some cases a chart falls back to listing the whole model as its inputs:

| Case                                                                                                                                                                              | Result                                                                                                                                                                                                                                                                    |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A page whose definition was fetched and parsed, but whose field references resolve to no table                                                                                    | The page keeps the whole model, and so does a tile pinned from a report where any page falls back this way. Counted as `report_pages_inputs_fallback` and surfaced as a `Page Inputs Fell Back To Whole Model` warning. A visual chart in this state has no table inputs. |
| A report whose definition is refused or cannot be parsed                                                                                                                          | Keeps the whole model, without a warning.                                                                                                                                                                                                                                 |
| A page missing from the definition, a PBIR page whose `page.json` is missing, or a page of a definition where some part or filter failed to parse (visual-level filters included) | Keeps the whole model, without a fallback warning, since its field references would be incomplete. The parse failure is warned on its own.                                                                                                                                |

##### Report visuals

With `extract_report_visuals` enabled, each visual on a Power BI report page whose definition parses becomes its own Chart entity with subtype `PowerBI Visual`, listed on the report next to its page charts. Paginated reports have no visuals. The flag requires `extract_report_field_usage`, and so `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.

Each visual chart carries:

- `inputFields` for exactly the model columns and measures that visual reads
- Its title, or `<visualType> on <page>` when the visual has none
- A chart type where the Power BI visual type maps to one (bar, line, area, pie, scatter, table, text)
- The raw `visualType`, when the definition names one
- With `extract_report_filters` enabled, its visual-level filters as `filters` / `filterCount` properties

How visual charts behave:

- Page charts are unchanged. Expect one chart per visual: a report with many visuals produces correspondingly more entities.
- Visual charts are keyed by the visual's stable name in the report definition, so renaming a visual's title keeps its URN. Visuals removed from a report are soft-deleted by stateful ingestion like any other entity.
- Visual groups (containers that only arrange other visuals) are skipped and counted.
- A visual with no name, or with the same name as an earlier visual on its page, is skipped with a warning, because the name keys the chart URN.

Visual charts exist only when the report definition is read. When a report's visuals cannot be built in a run, the run reports a `Report Visuals Not Emitted` failure, which keeps stale-entity removal from soft-deleting visual charts that still exist. This happens when:

- Its page list cannot be fetched. In `workspace_apis` mode this failure is titled `Report Pages Not Fetched` instead.
- No Fabric token could be acquired.
- Its definition is refused, fails or cannot be parsed.
- A part of it cannot be decoded, or a visual's own part is unreadable.
- A page is missing from the definition.

:::note
Because the report's chart list is patched add-only when `patch_metadata` is `true`, a visual removed from the report (or all visuals, when you turn the flag off again) stays listed on the report dashboard although its chart is soft-deleted. Run the connector once with `patch_metadata: false` after such a change so the list is rewritten.
:::

##### Page URLs and untitled tiles

These two flags work independently of `extract_report_field_usage` and of `metadata_api_mode`, so they also work in `admin_scan`:

- `extract_report_page_urls: true`: each page chart links to its URL in the Power BI service.
- `name_untitled_tiles: true`: a tile without a title is named `Tile <n>` after its 1-based position in the dashboard's tile list. Adding, removing or reordering tiles can change that name between runs; the chart URN stays the same.

##### Fabric Lakehouse and Warehouse lineage

The connector lists each workspace's Fabric items and registers the SQL analytics endpoint of every Lakehouse (one `GET lakehouses/{id}` call per lakehouse) and Warehouse (a warehouse is its own endpoint). A semantic-model table that reads one of them in DirectLake mode gets upstream lineage to the OneLake table.

Set `extract_fabric_endpoint_lineage: true` to do the same for a table that reads an endpoint through any of these:

- An Import/DirectQuery `Sql.Database("<endpoint>.datawarehouse.fabric.microsoft.com", ...)` query, as a table navigation or a native `[Query=...]`. Regional `<endpoint>.<env>-datawarehouse.fabric.microsoft.com` hosts and the `tcp:<host>,1433` / `<host>:1433` forms are included.
- A `Value.NativeQuery` over such a `Sql.Database`.
- An ODBC connection whose server is such a host (`Odbc.Query`, or a navigation to a database, schema and table).

Such a table gets upstream lineage to the OneLake table (`fabric-onelake` platform, the URN the OneLake connector emits, up to casing as described below) instead of a generic `mssql` one.

- The flag applies in both metadata modes, since the admin scan also lists the workspace's Lakehouses and Warehouses.
- Map the workspace id in `server_to_platform_instance` to set the OneLake `platform_instance` and `env`.
- These OneLake edges are not subject to `dataset_type_mapping`, same as DirectLake lineage, so narrowing that mapping never turns such an edge into none. Dataflow Gen2 entities get the same mapping.
- Without the flag such a table keeps the generic `mssql` edge, unqualified tables in its SQL are not assumed to be in `dbo`, and none of the Fabric endpoint warnings below are raised.

**URN casing.** By default Power BI lowercases the whole lineage URN, while the OneLake connector keeps schema, table and column casing, so for mixed-case names the edges only join when the casing is reconciled. The options:

| Option                                                                                                        | Effect                                                                                                                                                                                                                                            |
| ------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Pipeline-level `flags.auto_resolve_lineage_urns` with `platform: fabric-onelake` in this recipe (recommended) | Rewrites each upstream table and column reference to the casing of the OneLake entity already in DataHub. See [Lineage URN casing](https://docs.datahub.com/docs/metadata-ingestion/docs/dev_guides/lineage_urn_casing).                          |
| `convert_urns_to_lowercase: true` on the OneLake connector                                                    | Aligns table-level edges for every query shape, but also lowercases that connector's column names (while column-level edges from table navigations keep the source's column casing), and re-keys datasets the OneLake connector already ingested. |
| `convert_lineage_urns_to_lowercase: false` on this connector                                                  | Keeps the casing for navigations and DirectLake only. SQL queries (`[Query=...]`, `Value.NativeQuery` and `Odbc.Query`) are parsed with the SQL Server convention, which lowercases the table names they read.                                    |

**Endpoint matching.** A `Sql.Database` query may name the endpoint by id or by the item's display name.

- In `workspace_apis` mode a display name only matches on the workspace's own endpoint host. A workspace whose host the Fabric API does not report gets a `Fabric Endpoint Host Unknown` warning and matches on any host.
- The admin scan reports no host, so there a display name matches the workspace's item on any host.

**Warnings and unsupported shapes.**

| Situation                                                                                                                                  | Result                                                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A query names an endpoint that is not among the workspace's items (for example a lakehouse in a workspace outside your workspace patterns) | Keeps its generic `mssql` edge; `Fabric Endpoint Not Resolved` warning.                                                                                                                                    |
| A display name is shared by several items                                                                                                  | `Fabric Endpoint Name Ambiguous` warning.                                                                                                                                                                  |
| A `Sql.Databases` navigation, or a navigation without an `Item`                                                                            | Not mapped; `Fabric Endpoint M Shape Unsupported` warning.                                                                                                                                                 |
| The server argument is a dataset parameter the connector could not resolve (missing from the dataset)                                      | Not mapped; falls through to the generic SQL Server handling.                                                                                                                                              |
| Datamarts, mirrored databases and SQL databases                                                                                            | Not covered: the OneLake connector does not ingest their tables, so no OneLake edge is emitted. `Sql.Database` queries against them keep the generic `mssql` edge; `Fabric Endpoint Not Resolved` warning. |

##### DAX and model-internal lineage

In both metadata API modes a calculated column (one defined by a DAX expression) gets no column-level edge to the upstream table.

In `workspace_apis` mode or with `enrich_from_item_definitions`:

- Column lineage also follows each column's TMDL `sourceColumn`, so a field renamed in the model still points at the right column of the upstream table.
- A calculated table gets table-level lineage from the model tables its DAX reads.
- With `extract_column_level_lineage`, a measure that reads columns of other tables gets column-level edges from them.
- These model-internal edges are withheld for a table whose M source does not resolve in that run, so the lineage stored by earlier runs is kept.

Set `extract_dax_reference_lineage: true` (requires `extract_column_level_lineage`) to also derive lineage from the rest of the DAX:

- A calculated column gets column-level edges from the columns and measures its expression reads.
- A measure that references another measure gets an edge from it.
- Edges are only emitted to tables and fields that exist in the parsed model.
- A DAX reference that does not resolve is counted in `dax_references_unresolved` and surfaced as a `DAX Reference Not Resolved` warning.
- A bare `[Column]` inside a table iterator such as `SUMX` or `FILTER` belongs to the iterated table, which cannot be told without evaluating the DAX. It is counted in `dax_references_unattributed` and gets neither an edge nor a warning.
- DAX is only read from TMDL definitions, so this applies to `workspace_apis` mode or `enrich_from_item_definitions`. Without the flag, only the table-qualified references of measures and the tables read by calculated tables are checked.

:::caution
Enabling `extract_dax_reference_lineage` makes the connector write `upstreamLineage` on tables that previously had none (for example a measures-only table whose measures read each other), which replaces any upstreams authored for those tables in the UI.
:::

##### Model properties

Set `extract_model_properties: true` (requires `extract_dataset_schema`) to also ingest the model properties the TMDL definition carries.

Each schema field gets:

- `isPartOfKey` from `isKey`
- `nullable` from an explicit `isNullable` (an explicit `isNullable: false` is the same as the aspect's default)
- A JSON object in its `jsonProps` with the rest:
  - Columns: `isHidden` (only written when true), `formatString`, `displayFolder`, `dataCategory`, `sortByColumn` and `summarizeBy` (omitted when it is the Desktop default `none`)
  - Measures: `isHidden`, `formatString`, `displayFolder` and `hasKpi`

Each table's custom properties gain:

| Property                                                                                                                                                                               | Content                                                                                                            |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `storageMode`                                                                                                                                                                          | `Import`, `DirectQuery`, `Dual`, `DirectLake`, `Push`, or `Hybrid` when the table's partitions use different modes |
| `partitionCount`                                                                                                                                                                       | Number of partitions                                                                                               |
| `incrementalRefresh: true`, `refreshPolicy.rollingWindowGranularity`, `refreshPolicy.rollingWindowPeriods`, `refreshPolicy.incrementalGranularity`, `refreshPolicy.incrementalPeriods` | Only when the table has a refresh policy                                                                           |
| `rlsRoles`, `rlsRoleCount`                                                                                                                                                             | The row-level-security roles that filter the table, as a JSON list of `{role, filter}`                             |
| `parameter.<name>`                                                                                                                                                                     | Every dataset parameter, with its current value cut to 1000 characters                                             |

Row-level security and parameters:

- The RLS `filter` is the role's DAX exactly as authored, so it can contain hard-coded user names or emails if the model's author wrote them into the filter.
- Role members are identities and are never ingested.
- A role filtering a table that is not in the model is reported as an `RLS Filter Table Not Found` warning.
- A role file that cannot be parsed, or that has a `tablePermission` without a table name, is reported as a `TMDL Role Not Parsed` warning. The filters that did parse are kept, and the model does not fail.
- A parameter value is emitted as `***` when the parameter's name:
  - contains `secret`, `token`, `password`, `pwd`, `pass`, `credential`, `key`, `auth`, `connection`, `sas`, `signature`, `cert`, `private`, `jwt` or `bearer` (substring match, so over-masking is the safe direction), or
  - has `pat` as a whole word (`PAT`, `GitHubPAT`, `my_pat`, but not `FilePath` or `Pattern`).

##### Composite models

Composite models (`DirectQuery to Power BI semantic model`) are ingested like any other model. With `extract_composite_model_lineage: true` (requires `extract_lineage`) their remote tables are also linked to the tables of the semantic model they read:

- Table-level lineage to the source table.
- With `extract_column_level_lineage`, column-level lineage for every column the remote table mirrors, matched by the column's source name, so a column renamed on the composite model still resolves. A column calculated on the composite model is covered by the DAX lineage instead.

The source model is matched by dataset id when the connection carries one, otherwise by workspace and model name, and only against the semantic models ingested in the same run. The source model's workspace must be in the workspace pattern and readable by the principal with the roles above.

When the source cannot be resolved, the table gets no edge rather than a guessed one, with a matching `composite_model_*` counter in the report:

| Situation                                                    | Warning                                                                                                                            |
| ------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| Source model was not ingested, or its definition was refused | `Composite Model Source Not Ingested`                                                                                              |
| The name matches more than one ingested model                | `Composite Model Source Ambiguous`. Rename one of them, or republish the composite model so its connection carries the dataset id. |
| A table missing from the source model                        | `Composite Model Source Table Not Found`                                                                                           |
| A column missing from the source model                       | `Composite Model Column Not Resolved`                                                                                              |

A run writes no `upstreamLineage` for a remote table whose source model or source table does not resolve, so the lineage an earlier run stored for it stays in place until the source resolves again. Tables that read any other Analysis Services server are ingested without lineage.

##### Dataflow Gen2

With `extract_dataflows: true` the connector also reads each workspace's Dataflow Gen2 items through `getDefinition` (one call per dataflow; the same `Contributor` role applies).

- Each dataflow becomes a container in its workspace, and each of its load-enabled queries a dataset with subtype `Dataflow Entity`, carrying the query's M expression.
- With `extract_lineage` (the default), upstream lineage is parsed from that M expression exactly as for semantic-model tables (Snowflake, SQL Server, Databricks, Fabric and the other supported sources), including through helper queries that are not loaded themselves.
- Dataflow datasets have no schema, so there is no column-level lineage for them.
- Dataflow mashup parameters are not resolved: a source such as `Sql.Database(#"Server", ...)` whose server or database is a parameter yields no upstream edge.

**Tables that read a dataflow.** Semantic-model tables that read a dataflow through `PowerPlatform.Dataflows` or `PowerBI.Dataflows` get an upstream edge to the matching dataflow dataset, but only when that dataflow was ingested in the same run.

- A reference to a dataflow in a workspace outside `workspace_id_pattern` is reported as a `Dataflow Not Ingested` warning instead of an edge.
- Without `extract_dataflows`, which includes every `admin_scan` run, tables that read a dataflow get no edge either, and each reference is reported as `Dataflow Not Ingested` info instead of a warning.
- Each table and dataflow entity pair is reported once per run.

**Failures and stored lineage.**

- A dataflow mashup member that cannot be parsed is reported as a `Dataflow Query Not Parsed` failure, since it may define a load-enabled entity. The dataflow's other queries are still ingested.
- A table whose only external source is such a dataflow keeps the lineage stored by earlier runs instead of being rewritten with its model-internal edges alone.
- A table or dataflow entity that reads a dataflow which failed in this run (its definition fetch, its mashup, or its workspace's Fabric item listing) also keeps its stored lineage, counted in `dataflow_lineage_withheld`, so other sources do not replace the edge to that dataflow.
- A refused `getDefinition` or item listing (401 or 403) fails on every run, so it does not withhold lineage.
- A reference whose workspace id the connector cannot read is withheld when any workspace's item listing failed this run.

#### Enriching the admin scan with item definitions

If you keep the default `metadata_api_mode: admin_scan` (for endorsements, apps, `modified_since` or per-item owners) but also want what only the item definitions carry, set `enrich_from_item_definitions: true`.

After the admin scan has built each workspace's datasets, the connector reads through the Fabric item APIs:

- Each semantic model's TMDL definition. Push and streaming models have none and keep their scan metadata.
- With `extract_report_field_usage`, each report's definition. Paginated reports and reports without pages are skipped.

It overlays onto the scanned tables:

- Each column's `sourceColumn`, for column lineage
- Calculated-column and measure DAX references
- Table, column and measure descriptions where the scan has none
- Relationships, model properties, composite-model connections and report field usage, only when `extract_model_relationships`, `extract_model_properties`, `extract_composite_model_lineage` and `extract_report_field_usage` are set

It unlocks `extract_model_relationships`, `extract_report_field_usage` (and with it `extract_report_visuals`), `extract_dax_reference_lineage`, `extract_model_properties` and `extract_composite_model_lineage` in `admin_scan` mode, each with the behavior described above for `workspace_apis` mode, and column lineage follows each column's TMDL `sourceColumn` the same way.

**Requirements.** The same as for `workspace_apis` mode: the tenant setting `Service principals can use Fabric APIs` and the **Contributor** role on each ingested workspace. The admin API access the scan needs stays as it is. The flag:

- Cannot be combined with `admin_apis_only` (`getDefinition` needs workspace membership).
- Cannot be combined with `metadata_api_mode: workspace_apis`, which always reads the definitions.
- Needs `environment: COMMERCIAL`.

**The scan stays the source of truth** for which tables and columns exist:

| Situation                                                                                                                              | Result                                                                                                                                                                                                                        |
| -------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A table is only in the definition                                                                                                      | Not added; `Definition Table Not In Scan` warning.                                                                                                                                                                            |
| A scanned table is not in the definition                                                                                               | Keeps its scan metadata; `Scan Table Not In Definition` warning.                                                                                                                                                              |
| A definition cannot be fetched or parsed                                                                                               | `Item Definition Not Fetched`, `TMDL Table Not Parsed`, `Report Definition Not Parsed` or `Report Definition Part Not Parsed` warning, not a failure: the scan already provided the entities, so only the enrichment is lost. |
| The definition of a Power BI report (not a paginated report) fails with `extract_report_visuals` on                                    | Also a `Report Visuals Not Emitted` failure, since its visual charts exist only in the definition.                                                                                                                            |
| A model's definition cannot be fetched for a reason other than a 401/403 refusal (a server error, a timeout or an unreadable response) | Its tables get no `upstreamLineage` that run, so the lineage an earlier enriched run stored is kept.                                                                                                                          |
| A refused call (401/403, missing Contributor role)                                                                                     | Keeps emitting the scan's lineage.                                                                                                                                                                                            |
