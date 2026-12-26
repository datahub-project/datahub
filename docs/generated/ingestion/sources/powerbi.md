


# PowerBI

## Overview

Microsoft Power BI is a business intelligence and analytics platform. Learn more in the [official Microsoft Power BI documentation](https://powerbi.microsoft.com/).

The DataHub integration for Microsoft Power BI covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table- and column-level lineage, data profiling, ownership, tags, and stateful deletion detection.

## Concept Mapping

| Source Concept    | DataHub Concept                                                                                                                             | Notes                              |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------- |
| `Dashboard`       | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —)                                                                             |                                    |
| `Dataset's Table` | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)                                                                           |                                    |
| `Tile`            | [Chart](../../metamodel/entities/chart.md) (subtype: `PowerBI Tile`)                                                                        |                                    |
| `Report.webUrl`   | `Chart.externalUrl`                                                                                                                         |                                    |
| `Workspace`       | [Container](../../metamodel/entities/container.md) (subtype: `Workspace`, `PersonalGroup`, `Personal`, `AdminWorkspace` or `AdminInsights`) | The subtype is the workspace type. |
| `Report`          | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Report`)                                                                      |                                    |
| `PaginatedReport` | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `PaginatedReport`)                                                             |                                    |
| `Page`            | [Chart](../../metamodel/entities/chart.md) (subtype: `PowerBI Page`)                                                                        |                                    |
| `App`             | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `App`)                                                                         |                                    |
| `Dataset`         | [Container](../../metamodel/entities/container.md) (subtype: `Semantic Model`)                                                              |                                    |
| `User`            | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)                                                                              |                                    |
| `Endorsement`     | [Tag](../../metamodel/entities/tag.md) (subtype: —)                                                                                         |                                    |
| `Column lineage`  | Column-level lineage (`FineGrainedLineage`)                                                                                                 |                                    |

- If `Tile` is created from report then `Chart.externalUrl` is set to Report.webUrl.
- The `Page` is unavailable for PowerBI PaginatedReport, and is not extracted when `admin_apis_only` is enabled.
- `Dashboard` and `Tile` require `extract_dashboards` (default `true`); `Report`, `PaginatedReport` and `Page` require `extract_reports` (default `true`).
- `Workspace` is emitted as a `Container` when `extract_workspaces_to_containers` is enabled (default `true`); only workspace types listed in `workspace_type_filter` (default `["Workspace"]`) are ingested.
- Tables of datasets not used by any report or dashboard are emitted only with `extract_independent_datasets` (default `false`).
- `App` is emitted only when `extract_app` is enabled (default `false`).
- `Dataset` (semantic model) is emitted as a `Container` (SubType `Semantic Model`) holding its tables only when `extract_datasets_to_containers` is enabled.
- `User` is emitted as a `CorpUser` when `extract_ownership` and `ownership.create_corp_user` are enabled.
- `Endorsement` is emitted as a `Tag` on dashboards, reports and dataset tables when `extract_endorsements_to_tags` is enabled (default `false`).


## Module `powerbi`
![GA](https://img.shields.io/badge/support%20status-GA-brightgreen)


### Important Capabilities
| Capability | Status | Notes |
| ---------- | ------ | ----- |
| Asset Containers | ✅ | Enabled by default. Supported for types - Workspace, Semantic Model, Dataflow. |
| Column-level Lineage | ✅ | Enabled by default, configured using `extract_column_level_lineage`. In `metadata_api_mode: workspace_apis` or with `enrich_from_item_definitions`, `extract_report_field_usage` adds the model fields each report page reads as `inputFields` on the page chart, and `extract_report_visuals` (which requires `extract_report_field_usage`) emits each named, non-group visual as its own chart with the fields it reads. |
| [Data Profiling](../../../../metadata-ingestion/docs/dev_guides/sql_profiles.md) | ✅ | Optionally enabled via configuration profiling.enabled. |
| Descriptions | ✅ | Enabled by default. |
| [Detect Deleted Entities](../../../../metadata-ingestion/docs/dev_guides/stateful.md#stale-entity-removal) | ✅ | Enabled by default via stateful ingestion. |
| Extract Ownership | ✅ | Disabled by default, configured using `extract_ownership`. In `metadata_api_mode: workspace_apis` owners come from workspace roles. |
| Extract Tags | ✅ | Endorsements via `extract_endorsements_to_tags`. Optionally enabled via `extract_sensitivity_label`. The sensitivity label id on a dataset, report, or dashboard (`sensitivityLabel.labelId` in the workspace scan) is resolved to a name and description with Microsoft Graph. `extract_sensitivity_label.output` chooses a tag or a glossary term, and a glossary term's description is the label description. A dataset label is applied to each of its tables. Needs the Admin Scanner API, so not available with `metadata_api_mode: workspace_apis`. |
| Glossary Terms | ✅ | Optionally enabled via `extract_sensitivity_label`. The sensitivity label id on a dataset, report, or dashboard (`sensitivityLabel.labelId` in the workspace scan) is resolved to a name and description with Microsoft Graph. `extract_sensitivity_label.output` chooses a tag or a glossary term, and a glossary term's description is the label description. A dataset label is applied to each of its tables. Needs the Admin Scanner API, so not available with `metadata_api_mode: workspace_apis`. |
| [Operation Capture](../../../api/tutorials/operations.md) | ✅ | Optionally enabled via `extract_refresh_history`: the latest completed and latest failed dataset refresh as Operation aspects, plus the refresh schedule as custom properties. |
| [Platform Instance](../../../platform-instances.md) | ✅ | Enabled by default. |
| [Probe](../../../cli.md#recipe) | ✅ | Check what a recipe would ingest before running it, with `datahub recipe probe`. |
| Schema Metadata | ✅ | Enabled by default. |
| Table-Level Lineage | ✅ | Enabled by default, configured using `extract_lineage`. In `metadata_api_mode: workspace_apis` lineage comes from the semantic-model definitions (TMDL partitions) without admin API access. With `extract_dataflows` (workspace_apis only) Dataflow Gen2 entities get upstream lineage from their M queries and downstream lineage to the semantic-model tables that read them. |
| Test Connection | ✅ | Enabled by default. |

### Overview

The `powerbi` module ingests metadata from Powerbi into DataHub. It is intended for production ingestion workflows and module-specific capabilities are documented below.

This plugin extracts the following:

- Power BI dashboards, tiles and datasets
- Names, descriptions and URLs of dashboard and tile
- Owners of dashboards

### Prerequisites

:::note Breaking Change
`metastore` in a Databricks `server_to_platform_instance` entry was removed in [#22290](https://github.com/datahub-project/datahub/pull/22290). A recipe that sets it still runs, with a warning, but Databricks lineage now uses `catalog.schema.table`. Keep `platform_instance` in that entry equal to your Unity Catalog recipe's. See the [breaking-changes note](/docs/how/breaking-changes).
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

If granting tenant-level admin API access is not an option, set `metadata_api_mode: workspace_apis`. The connector then never calls the Admin Scanner API: schemas, M expressions and lineage come from the Fabric item definitions (TMDL for semantic models, PBIR for reports), and owners come from workspace roles. See [Workspace APIs mode](#workspace-apis-mode) for what this mode ingests and the options it unlocks.

Requirements, scoped to the workspaces you ingest:

| Requirement                                                                                                    | Why                                                                                                                              |
| -------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| Tenant setting `Allow service principals to use Power BI APIs` (Developer settings)                            | Every Power BI REST call (workspaces, datasets, reports, dashboards, refresh history and schedule, workspace users).             |
| Tenant setting `Service principals can use Fabric APIs` (Developer settings)                                   | Fabric item listing and `getDefinition` for semantic models, reports and paginated reports.                                      |
| **Contributor** role on each workspace (a security group containing the application is fine)                   | `getDefinition` and the full dataset listing need read _and_ write item permission; `Viewer` only returns dataset ids and names. |
| The same role on workspaces that host shared semantic models used by your reports                              | Report-to-dataset lineage is resolved across workspaces only for datasets the principal can read.                                |
| No encrypted (protected) sensitivity labels on the semantic models and reports, or usage rights to remove them | Fabric refuses `getDefinition` for items with an encrypted label.                                                                |
| `environment: COMMERCIAL`                                                                                      | The connector only knows the commercial Fabric API endpoint.                                                                     |

No Microsoft Entra application permissions need to change. The application requests a second token audience (`https://api.fabric.microsoft.com/.default`) in addition to the Power BI one.

:::caution Viewer is not enough
With only the `Viewer` role, workspaces, reports and dashboards are still ingested, but semantic models get no tables, columns, measures or lineage, and the run reports a failure for each refused definition. Grant `Contributor` on every workspace you expect lineage from.
:::

These options need the admin APIs and are rejected together with `workspace_apis`: `extract_endorsements_to_tags`, `filter_dataset_endorsements`, `extract_app`, `modified_since` and `admin_apis_only`. Per-report and per-dashboard owners are also unavailable; owners are the workspace's members instead.

#### Enriching the admin scan with item definitions

To keep the default `metadata_api_mode: admin_scan` (for endorsements, apps, `modified_since` or per-item owners) and still get what only the item definitions carry, set `enrich_from_item_definitions: true`. After the scan, the connector reads each semantic model's TMDL definition (and, with `extract_report_field_usage`, each report's definition) and overlays column lineage, DAX references and missing descriptions onto the scanned tables. It also unlocks the definition-based options described in [Workspace APIs mode](#workspace-apis-mode) in `admin_scan` mode.

- **Requirements:** the same as `workspace_apis` mode (the `Service principals can use Fabric APIs` tenant setting, **Contributor** on each workspace and `environment: COMMERCIAL`), on top of the admin API access the scan already needs. It cannot be combined with `admin_apis_only` or `metadata_api_mode: workspace_apis`.
- **The scan stays the source of truth** for which tables and columns exist. Mismatches between the scan and the definition are reported as warnings.
- **A definition that cannot be fetched or parsed is a warning, not a failure**, since the scan already provided the entities. The exception is a Power BI report with `extract_report_visuals` on, whose visual charts exist only in the definition.


### Install the Plugin
```shell
pip install 'acryl-datahub[powerbi]'
```

### Starter Recipe
Check out the following recipe to get started with ingestion! See [below](#config-details) for full configuration options.


For general pointers on writing and running a recipe, see our [main recipe guide](../../../../metadata-ingestion/README.md#recipes).
```yaml
source:
  type: "powerbi"
  config:
    # Your Power BI tenant identifier
    tenant_id: a949d688-67c0-4bf1-a344-e939411c6c0a

    # Microsoft Entra Application identifier
    client_id: 12345678-abcd-abcd-abcd-123456789012
    # Microsoft Entra Application client secret value
    client_secret: Abc12d~efg3hijkl_45Abcdefg67aBcdef89
    
    # Ingest elements of below PowerBi Workspace into Datahub
    workspace_name_pattern:
      allow:
        - MyWorkspace
      deny:
        - PrivateWorkspace

    # Optional -- ingest without tenant admin API access. Needs the Contributor role on
    # each workspace and the tenant setting "Service principals can use Fabric APIs".
    # Endorsements, apps and modified_since are not available in this mode: when you
    # enable it, also remove modified_since and filter_dataset_endorsements below
    # (and extract_app / extract_endorsements_to_tags if set), or the recipe is rejected.
    # metadata_api_mode: workspace_apis
    # Optional -- keep the admin scan but also read the semantic-model and report definitions
    # to overlay sourceColumn lineage, DAX references, descriptions (where the scan has
    # none), relationships, model properties and report field usage onto the scanned
    # tables. Same Contributor role and Fabric tenant setting as workspace_apis; not with
    # admin_apis_only.
    # enrich_from_item_definitions: true
    # Enrichment read from the semantic-model and report definitions
    # (workspace_apis or enrich_from_item_definitions)
    # extract_model_relationships: true
    # extract_report_field_usage: true
    # Report, page and visual filters as properties; their conditions hold
    # literal values. Requires extract_report_field_usage: true.
    # extract_report_filters: true
    # One Chart entity per named, non-group report visual (groups, unnamed and
    # duplicate-named visuals are skipped); requires extract_report_field_usage
    # extract_report_visuals: true
    # Lineage as table -> visual -> page -> report; requires extract_report_visuals
    # emit_visual_page_report_lineage: true
    # Lineage from the rest of the DAX: calculated columns and measure-to-measure
    # references (calculated tables are always covered). workspace_apis only, and
    # requires extract_column_level_lineage: true, or the recipe is rejected.
    # extract_dax_reference_lineage: true
    # Field properties (formatString, displayFolder, isHidden, ...), storage mode, partitions,
    # incremental refresh, RLS role filters (never members) and masked dataset parameters.
    # workspace_apis only, and requires extract_dataset_schema: true.
    # extract_model_properties: true
    # Lineage from a composite model's remote tables to the semantic model they read
    # extract_composite_model_lineage: true
    # Dataflow Gen2 items as containers of datasets, with lineage to and from them when
    # extract_lineage is on (workspace_apis only)
    # extract_dataflows: true
    # Latest completed and latest failed dataset refresh as Operation aspects, and the
    # refresh schedule as refreshSchedule.* custom properties (works in both modes)
    # extract_refresh_history: true

    # Enable / Disable ingestion of ownership information for dashboards
    extract_ownership: true
    
    # Enable/Disable extracting workspace information to DataHub containers
    extract_workspaces_to_containers: true
    
    # Enable / Disable ingestion of endorsements.
    # Please notice that this may overwrite any existing tags defined to ingested entities!
    extract_endorsements_to_tags: false

    # Sensitivity label on datasets, reports, and dashboards. The label GUID
    # comes from sensitivityLabel.labelId in the workspace scan. The name and
    # description come from Microsoft Graph. output is tag or glossary_term.
    # A glossary term's description is the label description. A dataset label
    # is applied to each of its tables.
    # extract_sensitivity_label:
    #   enabled: false
    #   output: tag
    
    # Optional -- This mapping is optional and only required to configure platform-instance for upstream tables
    # A mapping of PowerBI datasource's server i.e host[:port] to data platform instance.
    # :port is optional and only needed if your datasource server is running on non-standard port.
    # For Google BigQuery the datasource's server is google bigquery project name.
    # For Fabric OneLake (DirectLake lineage), use PowerBI workspace ID as the key.
    # The platform_instance typically represents the Fabric tenant identifier, matching how
    # the OneLake connector uses platform_instance to group workspaces by tenant.
    server_to_platform_instance:
        ap-south-1.snowflakecomputing.com:
          platform_instance: operational_instance
          env: DEV
        oracle-server:1920:
          platform_instance: high_performance_production_unit
          env: PROD
        big-query-sales-project:
          platform_instance: sn-2
          env: QA
        # Fabric OneLake: workspace ID -> (platform_instance, env)
        # platform_instance is typically the Fabric tenant identifier
        ff23fbe3-7418-42f8-a675-9f10eb2b78cb:  # PowerBI workspace ID
          platform_instance: contoso-tenant  # Fabric tenant/platform instance
          env: PROD

    # Need admin_api (not available with metadata_api_mode: workspace_apis), only ingest workspace that are modified since...
    modified_since: "2023-02-10T00:00:00.0000000Z"

    ownership:
        # create powerbi user as datahub corpuser, false will still extract ownership of workspace/ dashboards
        create_corp_user: false
        # use email to build user urn instead of powerbi user identifier
        use_powerbi_email: true
        # remove email suffix like @acryl.io
        remove_email_suffix: true
        # only ingest user with certain authority
        owner_criteria: ["ReadWriteReshareExplore","Owner","Admin"]
    # wrap powerbi tables (datahub dataset) under 1 powerbi dataset (datahub container)
    extract_datasets_to_containers: true
    # only ingest dataset that are endorsed, like "Certified" (not available with metadata_api_mode: workspace_apis)
    filter_dataset_endorsements: 
      allow:
        - Certified
      
    # extract powerbi dashboards and tiles
    extract_dashboards: false
    # extract powerbi dataset table schema
    extract_dataset_schema: true

    # Lowercase upstream column-level lineage field paths. Leave false unless the
    # warehouse source was ingested with convert_column_urns_to_lowercase.
    # convert_column_urns_to_lowercase: true

    # Enable PowerBI dataset profiling
    profiling:
      enabled: false
    # Pattern to limit which resources to profile
    # Matched resource format is following:
    # workspace_name.dataset_name.table_name
    profile_pattern:
      deny:
        - .*


sink:
  # sink configs

```

### Config Details

                
#### Options


Note that a `.` is used to denote nested fields in the YAML recipe.


<div className='config-table'>

| Field | Description |
|:--- |:--- |
| <div className="path-line"><span className="path-main">client_id</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Azure app client identifier  |
| <div className="path-line"><span className="path-main">client_secret</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string(password)</span></div> | Azure app client secret  |
| <div className="path-line"><span className="path-main">tenant_id</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | PowerBI tenant identifier  |
| <div className="path-line"><span className="path-main">admin_apis_only</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Retrieve metadata using PowerBI Admin API only. If this is enabled, then Report Pages will not be extracted. Admin API access is required if this setting is enabled <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">app_url_pattern</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "WORKSPACE_BASED", "REDIRECT_BASED"  |
| <div className="path-line"><span className="path-main">convert_column_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Lowercase the column name in upstream column-level lineage schemaField URNs. Off by default, so the column casing matches a warehouse that keeps its original column names. Turn this on when that warehouse was ingested with convert_column_urns_to_lowercase, so the column-level edge resolves against its lowercased schema fields. PowerBI's own dataset fields keep their original casing. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">convert_lineage_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to convert the urns of ingested lineage dataset to lowercase <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">convert_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to convert the PowerBI assets urns to lowercase <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">dsn_to_database_schema</span></div> <div className="type-name-line"><span className="type-name">map(str,string)</span></div> |   |
| <div className="path-line"><span className="path-main">dsn_to_platform_name</span></div> <div className="type-name-line"><span className="type-name">map(str,string)</span></div> |   |
| <div className="path-line"><span className="path-main">emit_report_dataset_edges</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to emit direct lineage between Power BI reports and their input tables. When false, the next ingestion run removes all direct report-to-table edges on non-paginated reports, including edges added manually or by other sources. Page lineage is unchanged. Paginated reports keep their direct edges because they have no pages. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">emit_visual_page_report_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Chain visual charts into their page: table -> visual -> page -> report. The page takes its visuals as inputs and keeps a direct edge only to tables none of its visuals read (for example a table used only by a page filter) or whose column only a filter reads, and the report lists its pages but not their visuals. Column lineage follows the same path. When false, pages and visuals both read the tables directly and are both listed on the report. Set `emit_report_dataset_edges: false` as well to remove the direct table -> report edges. Requires `extract_report_visuals`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">enable_advance_lineage_sql_construct</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to enable advance native sql construct for parsing like join, sub-queries. along this flag , the native_query_parsing should be enabled. By default convert_lineage_urns_to_lowercase is enabled, in-case if you have disabled it in previous ingestion execution then it may break lineageas this option generates the upstream datasets URN in lowercase. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">enrich_from_item_definitions</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | With `metadata_api_mode: admin_scan`, also read each semantic model's TMDL definition (and, with `extract_report_field_usage`, each report's definition) through the Fabric item APIs and overlay what the Admin Scanner API lacks onto the scanned tables: column `sourceColumn` names for column lineage, calculated-column and measure DAX references, descriptions, relationships, model properties and report field usage. The scan stays the source of truth for which tables and columns exist; tables present only in the definition are not added and are reported. A definition that cannot be fetched is an `Item Definition Not Fetched` warning, never a failure; unless the call was refused (401/403), that model's tables also emit no lineage that run, so lineage stored by an earlier enriched run is kept. Needs the Contributor role on each workspace and the tenant setting 'Service principals can use Fabric APIs', like `workspace_apis` mode; cannot be combined with `admin_apis_only` or `metadata_api_mode: workspace_apis` (which always reads the definitions). Unlocks `extract_model_relationships`, `extract_report_field_usage` (and with it `extract_report_visuals`), `extract_dax_reference_lineage`, `extract_model_properties` and `extract_composite_model_lineage` in `admin_scan` mode. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">environment</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "COMMERCIAL", "GOVERNMENT"  |
| <div className="path-line"><span className="path-main">extract_app</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to ingest workspace app. Requires DataHub server 0.14.2+. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_column_level_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract column level lineage. Works only if configs `native_query_parsing`, `enable_advance_lineage_sql_construct` & `extract_lineage` are enabled. Works for M-Query where native SQL is used for transformation. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_composite_model_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Link the remote tables of a composite model (one that uses 'DirectQuery to Power BI semantic model') to the tables of the semantic model they read: table-level lineage to the source table and, with `extract_column_level_lineage`, column-level lineage for each column the remote table mirrors. The source model is matched by dataset id when the connection carries one, else by workspace and model name, and only against the semantic models ingested in this run, so its workspace must be in the workspace pattern and readable by the principal. A source that was not ingested, or a name that matches more than one ingested model, is reported (`Composite Model Source Not Ingested` / `Composite Model Source Ambiguous`) and gets no edge. Requires `extract_lineage` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_dashboards</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to ingest PBI Dashboard and Tiles as Datahub Dashboard and Chart <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_dataflows</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Ingest Dataflow Gen2 items: each dataflow becomes a container in its workspace and each of its load-enabled queries a dataset with subtype `Dataflow Entity`, with upstream lineage parsed from the query's M expression and downstream lineage to the semantic-model tables that read it through `PowerPlatform.Dataflows` / `PowerBI.Dataflows`. Dataflow datasets are named `dataflows.<dataflow id>.<query name>`: keyed by id like dashboards and charts, so they cannot collide with a semantic model of the same name, and deliberately unaffected by `include_workspace_name_in_dataset_urn`. Adds one Fabric getDefinition call per dataflow. Requires `metadata_api_mode: workspace_apis`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_dataset_schema</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to ingest PBI Dataset Table columns and measures. Note: this setting must be `true` for schema extraction and column lineage to be enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_datasets_to_containers</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | PBI tables will be grouped under a Datahub Container, the container reflect a PBI Dataset <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_dax_reference_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Derive lineage inside a semantic model from the rest of its DAX: a calculated column gets column-level edges from the columns and measures its expression reads, and a measure that references another measure gets an edge from it. A calculated table's table-level lineage from the tables its DAX reads, and a measure's edges from columns of other tables, are emitted without this flag. Edges are only emitted to tables and fields that exist in the model. A DAX reference that does not resolve is counted and reported as a `DAX Reference Not Resolved` warning; DAX is only read from TMDL definitions (`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`), and without this flag only the table-qualified references of measures and the tables read by calculated tables are checked. Enabling it makes the connector write `upstreamLineage` on tables that previously had none (for example a table whose only lineage is a measure reading another measure), replacing upstreams authored in the UI for those tables. Requires `extract_column_level_lineage` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_endorsements_to_tags</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract endorsements to tags, note that this may overwrite existing tags. Admin API access is required if this setting is enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_fabric_endpoint_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Map M sources that read a Fabric SQL analytics endpoint (`Sql.Database` over a `*.datawarehouse.fabric.microsoft.com` host, a `Value.NativeQuery` over one, or an ODBC connection to one) to the OneLake table of the Lakehouse or Warehouse behind it (`fabric-onelake` platform) instead of a generic `mssql` table. Unqualified tables in such queries are read as `dbo`, and in `workspace_apis` mode a workspace with only warehouses costs one warehouse properties call. Works in both metadata API modes. DirectLake lineage does not need this flag. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_independent_datasets</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract datasets not used in any PowerBI visualization <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether lineage should be ingested between X and Y. Admin API access is required if this setting is enabled, except with `metadata_api_mode: workspace_apis`, where lineage is read from the semantic-model definitions (TMDL partitions). <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_model_properties</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Emit semantic-model properties read from the TMDL definition. On each schema field: `isKey` becomes `isPartOfKey`, an explicit `isNullable` becomes `nullable` (an explicit `isNullable: false` equals the aspect default), and the remaining field properties (`isHidden`, only written when true; `formatString`, `displayFolder`, `dataCategory`, `sortByColumn`, `summarizeBy` unless it is the default `none`, and `hasKpi` for measures) are serialized as a JSON object in the field's `jsonProps`. On each table's `datasetProperties.customProperties`: `storageMode` (`Import`, `DirectQuery`, `Dual`, `DirectLake`, `Push`, or `Hybrid` for mixed partition modes), `partitionCount`, `incrementalRefresh` with the `refreshPolicy.*` settings when the table has a refresh policy, `rlsRoles` (a JSON list of `{role, filter}` for the row-level-security roles that filter the table; `filter` is the role's DAX exactly as authored and may contain hard-coded user names or emails) with `rlsRoleCount`, and `parameter.<name>` for each dataset parameter, cut to 1000 characters. A parameter value is replaced by `***` when its name contains (as a substring, so over-masking is the safe direction) `secret`, `token`, `password`, `pwd`, `pass`, `credential`, `key`, `auth`, `connection`, `sas`, `signature`, `cert`, `private`, `jwt` or `bearer`, or has `pat` as a whole word (`PAT`, `GitHubPAT`, `my_pat`, but not `FilePath`). Role members are never ingested. Requires `extract_dataset_schema` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_model_relationships</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Emit semantic-model relationships as foreign-key constraints on the `from` table's schema. Requires `extract_dataset_schema` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_ownership</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether ownership should be ingested. Admin API access is required if this setting is enabled, except with `metadata_api_mode: workspace_apis`, where owners are derived from workspace role assignments. Note that enabling this may overwrite owners that you've added inside DataHub's web application. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_refresh_history</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Fetch each dataset's recent refreshes and configured refresh schedule. The latest completed and the latest failed refresh are emitted as Operation aspects on the dataset's tables, and the schedule as `refreshSchedule.*` custom properties. Adds two API calls per dataset; works in both metadata API modes, but reading the refresh history needs write permission on the dataset (for example the Contributor role), and it uses the workspace API, so it cannot be combined with `admin_apis_only`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_report_field_usage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Read each report's definition to record which model columns and measures its visuals use, emitted as `inputFields` on the page charts together with visual counts and types. The fields a page-level filter reads join that page's `inputFields`, and the fields a report-level filter reads join every page's; set `extract_report_filters` to also record the filters themselves. When the report definition parses completely and the model is emitted, page charts and tiles pinned from the report list only the model tables their fields read as inputs, instead of every table of the model (a model excluded by `filter_dataset_endorsements` gives its charts no table inputs). A table counts as read when a field reference names it, even if that field is missing from the fetched schema; a page whose references match no table (or a tile pinned from a report where any page falls back) keeps the whole emitted model, and a visual in that state has no table inputs. Adds one Fabric getDefinition call per report. Requires `extract_reports`, `extract_dataset_schema` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_report_filters</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Record each report's report-level and page-level filters as a `filters` property (a JSON-encoded list of name, type, target field and condition) plus `filterCount` on the report and its page charts, and the visual-level filters on visual charts when `extract_report_visuals` is on. A filter's condition includes the literal values it compares against (for example the selected categories or thresholds), which may be business data, so this is a separate opt-in. Turning it off stops updating these properties but keeps the ones an earlier run stored on reports; run once with `patch_metadata: false` to remove them. Requires `extract_report_field_usage`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_report_page_urls</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Set each report page chart's `chartUrl` to the page's URL in the Power BI service (the report URL plus the page name). Works in both metadata API modes. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_report_visuals</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Emit each visual of a report page (except visual groups and visuals without a unique name on their page) as its own Chart entity (subtype `PowerBI Visual`) under the report, with `inputFields` for exactly the model columns and measures that visual reads, the visual's title and type, and, with `extract_report_filters`, its visual-level filters as `filters` / `filterCount` properties. Page charts are unchanged. Requires `extract_report_field_usage`, and so either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. Note: with `patch_metadata: true` the report's chart list is patched add-only, so a visual removed from the report (or all visuals when this flag is turned off again) stays listed on the report dashboard even though its chart is soft-deleted; run once with `patch_metadata: false` to rewrite the list. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_reports</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether reports should be ingested <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_workspaces_to_containers</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Extract workspaces to DataHub containers <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">include_workspace_name_in_dataset_urn</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | It is recommended to set this to true, as it helps prevent the overwriting of datasets.Read section #11560 at https://docs.datahub.com/docs/how/breaking-changes/ before enabling this option.To maintain backward compatibility, this is set to False. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">incremental_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | When enabled, emits lineage as incremental to existing lineage already in DataHub. When disabled, re-states lineage on each run. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">m_query_parse_timeout</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Timeout for PowerBI M-query parsing in seconds. Table-level lineage is determined by analyzing the M-query expression. Increase this value if you encounter the 'M-Query Parsing Timeout' message in the connector report. <div className="default-line default-line-with-docs">Default: <span className="default-value">70</span></div> |
| <div className="path-line"><span className="path-main">metadata_api_mode</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "ADMIN_SCAN", "WORKSPACE_APIS"  |
| <div className="path-line"><span className="path-main">modified_since</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Get only recently modified workspaces based on modified_since datetime '2023-02-10T00:00:00.0000000Z', excludeInActiveWorkspaces limit to last 30 days <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">name_untitled_tiles</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Name a dashboard tile that has no title `Tile <n>`, after its 1-based position in the dashboard's tile list, instead of leaving the chart's title empty. Reordering a dashboard's tiles can rename its untitled tiles; the chart URNs do not change. Works in both metadata API modes. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">native_query_parsing</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether PowerBI native query should be parsed to extract lineage <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">patch_metadata</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Patch dashboard metadata <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The instance of the platform that all assets produced by this recipe belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">scan_batch_size</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | batch size for sending workspace_ids to PBI, 100 is the limit <div className="default-line default-line-with-docs">Default: <span className="default-value">1</span></div> |
| <div className="path-line"><span className="path-main">scan_timeout</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Seconds to wait for a PowerBI admin scan to complete, and, with `metadata_api_mode: workspace_apis`, for each Fabric getDefinition operation. <div className="default-line default-line-with-docs">Default: <span className="default-value">60</span></div> |
| <div className="path-line"><span className="path-main">workspace_id_as_urn_part</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | It is recommended to set this to True only if you have legacy workspaces based on Office 365 groups, as those workspaces can have identical names. To maintain backward compatibility, this is set to False which uses workspace name <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by this connector belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">athena_table_platform_override</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | List of platform overrides for Athena federated queries. Use this to override the platform when Athena queries data from federated sources (e.g., MySQL) via ODBC. The lineage will point to the actual source platform instead of Athena. The rewritten URN keeps the database.table name, so only targets whose source plugin emits two-part names (not three-tier platforms such as Postgres) match. This override is applied AFTER catalog stripping, so use 2-part names (database.table), not 3-part names (catalog.database.table). Overrides with a DSN specified take precedence over those without. <div className="default-line default-line-with-docs">Default: <span className="default-value">&#91;&#93;</span></div> |
| <div className="path-line"><span className="path-prefix">athena_table_platform_override.</span><span className="path-main">AthenaPlatformOverride</span></div> <div className="type-name-line"><span className="type-name">AthenaPlatformOverride</span></div> | Configuration for overriding the platform of Athena federated tables. <br />  <br /> Use this when Athena queries data from federated sources (e.g., MySQL) and you <br /> want the lineage to point to the actual source platform instead of Athena. The <br /> rewritten URN keeps Athena's database.table name, so it only matches targets whose <br /> own source plugin emits two-part names.  |
| <div className="path-line"><span className="path-prefix">athena_table_platform_override.AthenaPlatformOverride.</span><span className="path-main">database</span>&nbsp;<abbr title="Required if AthenaPlatformOverride is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | The database name in the Athena query (after catalog stripping).  |
| <div className="path-line"><span className="path-prefix">athena_table_platform_override.AthenaPlatformOverride.</span><span className="path-main">platform</span>&nbsp;<abbr title="Required if AthenaPlatformOverride is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | The target DataHub platform name (e.g., 'mysql'). The URN keeps Athena's database.table name, so only targets whose source plugin emits two-part names match; a three-tier target such as 'postgres' (which emits database.schema.table) never joins.  |
| <div className="path-line"><span className="path-prefix">athena_table_platform_override.AthenaPlatformOverride.</span><span className="path-main">table</span>&nbsp;<abbr title="Required if AthenaPlatformOverride is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | The table name in the Athena query.  |
| <div className="path-line"><span className="path-prefix">athena_table_platform_override.AthenaPlatformOverride.</span><span className="path-main">dsn</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Optional DSN to scope this override to a specific data source. If specified, this override only applies when the query comes from this DSN. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">athena_table_platform_override.AthenaPlatformOverride.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Optional platform_instance of the target platform. Set this when the federated source (e.g. the MySQL server) is ingested under a platform_instance, so the overridden lineage URN matches that connector's entities. The Athena platform_instance is never carried over — it names an Athena deployment, not the source. Leave unset to target instance-less entities. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">athena_table_platform_override.AthenaPlatformOverride.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Optional environment of the target platform's entities (e.g. 'PROD'). Set this when the federated source is ingested under a different env than the Athena server. Leave unset to keep the Athena server's env. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">bigquery_external_query_connection_to_platform</span></div> <div className="type-name-line"><span className="type-name">map(str,BigQueryExternalQueryPlatformDetail)</span></div> | Maps a BigQuery ``EXTERNAL_QUERY`` connection to the external source it federates to. <br />  <br /> BigQuery federation (``EXTERNAL_QUERY(connection, sql)``) runs the inner SQL on an <br /> external engine such as Cloud SQL or AlloyDB (which expose MySQL/PostgreSQL). The <br /> connection id (``project.region.connection``) does not reveal the external platform, <br /> so this mapping supplies it, letting M-Query lineage point at the real upstream table <br /> on that platform instead of failing to resolve a URN. ``platform`` must be a <br /> recognized DataHub platform (see ``SupportedDataPlatform``).  |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | DataHub platform instance name. To generate correct urn for upstream dataset, this should match with platform instance name used in ingestion recipe of other datahub sources. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">platform</span>&nbsp;<abbr title="Required if bigquery_external_query_connection_to_platform is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Target DataHub platform of the external source the EXTERNAL_QUERY federates to (e.g. 'postgres', 'mysql', 'snowflake').  |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">default_database</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Database prepended to unqualified or 2-part table names in the federated (inner) SQL. The EXTERNAL_QUERY connection id does not carry the external database name, so set this when your external source's ingestion emits 3-part database.schema.table URNs so the lineage URNs match. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">default_schema</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Schema applied to unqualified table references in the federated (inner) SQL. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by DataHub platform ingestion source belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">extract_sensitivity_label</span></div> <div className="type-name-line"><span className="type-name">PowerBiSensitivityLabelConfig</span></div> | Ingest a Power BI artifact's sensitivity label as a tag or glossary term.  |
| <div className="path-line"><span className="path-prefix">extract_sensitivity_label.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Read each dataset, report, and dashboard sensitivity label id from the workspace scan and resolve its name and description from Microsoft Graph. The app registration must be able to acquire a token for Microsoft Graph with application permission SensitivityLabels.Read.All. Needs the Admin Scanner API: not available with `metadata_api_mode: workspace_apis`. The labels are written as full GlobalTags or GlossaryTerms aspects, which replace tags or terms added in the UI on those entities. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">extract_sensitivity_label.</span><span className="path-main">output</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "tag", "glossary_term" <div className="default-line default-line-with-docs">Default: <span className="default-value">tag</span></div> |
| <div className="path-line"><span className="path-main">filter_dataset_endorsements</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">filter_dataset_endorsements.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-prefix">filter_dataset_endorsements.</span><span className="path-main">allow</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | List of regex patterns to include in ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'. <div className="default-line default-line-with-docs">Default: <span className="default-value">&#91;&#x27;.&#42;&#x27;&#93;</span></div> |
| <div className="path-line"><span className="path-prefix">filter_dataset_endorsements.allow.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-prefix">filter_dataset_endorsements.</span><span className="path-main">deny</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | List of regex patterns to exclude from ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'. <div className="default-line default-line-with-docs">Default: <span className="default-value">&#91;&#93;</span></div> |
| <div className="path-line"><span className="path-prefix">filter_dataset_endorsements.deny.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">ownership</span></div> <div className="type-name-line"><span className="type-name">OwnershipMapping</span></div> |   |
| <div className="path-line"><span className="path-prefix">ownership.</span><span className="path-main">create_corp_user</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to create user entities from PowerBI data. When False (RECOMMENDED): PowerBI emits ownership URNs only (soft references). User profiles must come from LDAP/SCIM/Okta. When True (OPT-IN): PowerBI creates users with displayName and email from PowerBI. WARNING: May overwrite existing user profiles from other sources. Use only if PowerBI is your authoritative user source. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-prefix">ownership.</span><span className="path-main">dataset_configured_by_as_owner</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Take PBI dataset configuredBy as dataset owner if exist <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">ownership.</span><span className="path-main">remove_email_suffix</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Remove PowerBI User email suffix for example, @acryl.io <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">ownership.</span><span className="path-main">use_powerbi_email</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Use PowerBI User email to ingest as corpuser, default is powerbi user identifier <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-prefix">ownership.</span><span className="path-main">owner_criteria</span></div> <div className="type-name-line"><span className="type-name">One of array, null</span></div> | Need to have certain authority to qualify as owner for example ['ReadWriteReshareExplore','Owner','Admin'] <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">ownership.owner_criteria.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">profile_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">profile_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">server_to_platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of map(str,union), map(str,union)</span></div> |   |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null, union(anyOf), string, null</span></div> | DataHub platform instance name. To generate correct urn for upstream dataset, this should match with platform instance name used in ingestion recipe of other datahub sources. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">default_database</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Database segment prepended to the table name to opt into 3-part ``database.schema.table`` Oracle URNs. Used on three paths: (1) native ``Oracle.Database`` SQL when the connection is a bare TNS alias or descriptor (which carries no database), (2) ODBC hierarchical navigation when the navigation does not itself supply a database node, and (3) ODBC SQL queries (``Odbc.Query``). On the ODBC paths a navigation database wins, then the database segment of a dsn_to_database_schema value (including a one-part value), and only then default_database; without default_database, ODBC URNs carry no database. Set this to match the database segment your Oracle ingestion uses, only when that ingestion emits 3-part ``database.schema.table`` URNs (``add_database_name_to_urn: true``); leave unset for the default 2-part URNs and for EZ-Connect ``host:port/service`` connections. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">default_schema</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Owner/schema applied to unqualified table references inside ``Oracle.Database(…, Query="…")`` inline native SQL, so they resolve to your ingested Oracle datasets. Also used for ODBC SQL queries (``Odbc.Query``) when dsn_to_database_schema gives the DSN no schema. Not used by hierarchical navigation. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by DataHub platform ingestion source belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">workspace_id_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">workspace_id_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">workspace_name_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">workspace_name_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">workspace_type_filter</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | Ingest the metadata of the workspace where the workspace type corresponds to the specified workspace_type_filter. Note: This field works in conjunction with 'workspace_id_pattern'. Both must be matched for a workspace to be processed. <div className="default-line default-line-with-docs">Default: <span className="default-value">&#91;&#x27;Workspace&#x27;&#93;</span></div> |
| <div className="path-line"><span className="path-prefix">workspace_type_filter.</span><span className="path-main">enum</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "Workspace", "PersonalGroup", "Personal", "AdminWorkspace", "AdminInsights"  |
| <div className="path-line"><span className="path-main">profiling</span></div> <div className="type-name-line"><span className="type-name">PowerBiProfilingConfig</span></div> |   |
| <div className="path-line"><span className="path-prefix">profiling.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether profiling of PowerBI datasets should be done <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">stateful_ingestion</span></div> <div className="type-name-line"><span className="type-name">One of StatefulStaleMetadataRemovalConfig, null</span></div> | PowerBI Stateful Ingestion Config. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">fail_safe_threshold</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'. <div className="default-line default-line-with-docs">Default: <span className="default-value">75.0</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">remove_stale_metadata</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |

</div>




#### Schema


The [JSONSchema](https://json-schema.org/) for this configuration is inlined below.


```javascript
{
  "$defs": {
    "AllowDenyPattern": {
      "additionalProperties": false,
      "description": "A class to store allow deny regexes.\n\nPatterns are matched against the start of the string only, not the entire\nstring - a pattern does not need to match to the end to be considered a match.\nFor example, the pattern \"prod\" matches \"prod\", \"prod_east\", and \"production\".\nTo require an exact match, anchor your pattern explicitly, e.g. \"^prod$\".",
      "properties": {
        "allow": {
          "default": [
            ".*"
          ],
          "description": "List of regex patterns to include in ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'.",
          "items": {
            "type": "string"
          },
          "title": "Allow",
          "type": "array"
        },
        "deny": {
          "default": [],
          "description": "List of regex patterns to exclude from ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'.",
          "items": {
            "type": "string"
          },
          "title": "Deny",
          "type": "array"
        },
        "ignoreCase": {
          "anyOf": [
            {
              "type": "boolean"
            },
            {
              "type": "null"
            }
          ],
          "default": true,
          "description": "Whether to ignore case sensitivity during pattern matching.",
          "title": "Ignorecase"
        }
      },
      "title": "AllowDenyPattern",
      "type": "object"
    },
    "AthenaPlatformOverride": {
      "additionalProperties": false,
      "description": "Configuration for overriding the platform of Athena federated tables.\n\nUse this when Athena queries data from federated sources (e.g., MySQL) and you\nwant the lineage to point to the actual source platform instead of Athena. The\nrewritten URN keeps Athena's database.table name, so it only matches targets whose\nown source plugin emits two-part names.",
      "properties": {
        "database": {
          "description": "The database name in the Athena query (after catalog stripping).",
          "minLength": 1,
          "title": "Database",
          "type": "string"
        },
        "table": {
          "description": "The table name in the Athena query.",
          "minLength": 1,
          "title": "Table",
          "type": "string"
        },
        "platform": {
          "description": "The target DataHub platform name (e.g., 'mysql'). The URN keeps Athena's database.table name, so only targets whose source plugin emits two-part names match; a three-tier target such as 'postgres' (which emits database.schema.table) never joins.",
          "minLength": 1,
          "title": "Platform",
          "type": "string"
        },
        "dsn": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Optional DSN to scope this override to a specific data source. If specified, this override only applies when the query comes from this DSN.",
          "title": "Dsn"
        },
        "platform_instance": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Optional platform_instance of the target platform. Set this when the federated source (e.g. the MySQL server) is ingested under a platform_instance, so the overridden lineage URN matches that connector's entities. The Athena platform_instance is never carried over \u2014 it names an Athena deployment, not the source. Leave unset to target instance-less entities.",
          "title": "Platform Instance"
        },
        "env": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Optional environment of the target platform's entities (e.g. 'PROD'). Set this when the federated source is ingested under a different env than the Athena server. Leave unset to keep the Athena server's env.",
          "title": "Env"
        }
      },
      "required": [
        "database",
        "table",
        "platform"
      ],
      "title": "AthenaPlatformOverride",
      "type": "object"
    },
    "BigQueryExternalQueryPlatformDetail": {
      "additionalProperties": false,
      "description": "Maps a BigQuery ``EXTERNAL_QUERY`` connection to the external source it federates to.\n\nBigQuery federation (``EXTERNAL_QUERY(connection, sql)``) runs the inner SQL on an\nexternal engine such as Cloud SQL or AlloyDB (which expose MySQL/PostgreSQL). The\nconnection id (``project.region.connection``) does not reveal the external platform,\nso this mapping supplies it, letting M-Query lineage point at the real upstream table\non that platform instead of failing to resolve a URN. ``platform`` must be a\nrecognized DataHub platform (see ``SupportedDataPlatform``).",
      "properties": {
        "platform_instance": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "DataHub platform instance name. To generate correct urn for upstream dataset, this should match with platform instance name used in ingestion recipe of other datahub sources.",
          "title": "Platform Instance"
        },
        "env": {
          "default": "PROD",
          "description": "The environment that all assets produced by DataHub platform ingestion source belong to",
          "title": "Env",
          "type": "string"
        },
        "platform": {
          "description": "Target DataHub platform of the external source the EXTERNAL_QUERY federates to (e.g. 'postgres', 'mysql', 'snowflake').",
          "minLength": 1,
          "title": "Platform",
          "type": "string"
        },
        "default_database": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Database prepended to unqualified or 2-part table names in the federated (inner) SQL. The EXTERNAL_QUERY connection id does not carry the external database name, so set this when your external source's ingestion emits 3-part database.schema.table URNs so the lineage URNs match.",
          "title": "Default Database"
        },
        "default_schema": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Schema applied to unqualified table references in the federated (inner) SQL.",
          "title": "Default Schema"
        }
      },
      "required": [
        "platform"
      ],
      "title": "BigQueryExternalQueryPlatformDetail",
      "type": "object"
    },
    "OraclePlatformDetail": {
      "additionalProperties": false,
      "properties": {
        "platform_instance": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "DataHub platform instance name. To generate correct urn for upstream dataset, this should match with platform instance name used in ingestion recipe of other datahub sources.",
          "title": "Platform Instance"
        },
        "env": {
          "default": "PROD",
          "description": "The environment that all assets produced by DataHub platform ingestion source belong to",
          "title": "Env",
          "type": "string"
        },
        "default_schema": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Owner/schema applied to unqualified table references inside ``Oracle.Database(\u2026, Query=\"\u2026\")`` inline native SQL, so they resolve to your ingested Oracle datasets. Also used for ODBC SQL queries (``Odbc.Query``) when dsn_to_database_schema gives the DSN no schema. Not used by hierarchical navigation.",
          "title": "Default Schema"
        },
        "default_database": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Database segment prepended to the table name to opt into 3-part ``database.schema.table`` Oracle URNs. Used on three paths: (1) native ``Oracle.Database`` SQL when the connection is a bare TNS alias or descriptor (which carries no database), (2) ODBC hierarchical navigation when the navigation does not itself supply a database node, and (3) ODBC SQL queries (``Odbc.Query``). On the ODBC paths a navigation database wins, then the database segment of a dsn_to_database_schema value (including a one-part value), and only then default_database; without default_database, ODBC URNs carry no database. Set this to match the database segment your Oracle ingestion uses, only when that ingestion emits 3-part ``database.schema.table`` URNs (``add_database_name_to_urn: true``); leave unset for the default 2-part URNs and for EZ-Connect ``host:port/service`` connections.",
          "title": "Default Database"
        }
      },
      "title": "OraclePlatformDetail",
      "type": "object"
    },
    "OwnershipMapping": {
      "additionalProperties": false,
      "properties": {
        "create_corp_user": {
          "default": true,
          "description": "Whether to create user entities from PowerBI data. When False (RECOMMENDED): PowerBI emits ownership URNs only (soft references). User profiles must come from LDAP/SCIM/Okta. When True (OPT-IN): PowerBI creates users with displayName and email from PowerBI. WARNING: May overwrite existing user profiles from other sources. Use only if PowerBI is your authoritative user source.",
          "title": "Create Corp User",
          "type": "boolean"
        },
        "use_powerbi_email": {
          "default": true,
          "description": "Use PowerBI User email to ingest as corpuser, default is powerbi user identifier",
          "title": "Use Powerbi Email",
          "type": "boolean"
        },
        "remove_email_suffix": {
          "default": false,
          "description": "Remove PowerBI User email suffix for example, @acryl.io",
          "title": "Remove Email Suffix",
          "type": "boolean"
        },
        "dataset_configured_by_as_owner": {
          "default": false,
          "description": "Take PBI dataset configuredBy as dataset owner if exist",
          "title": "Dataset Configured By As Owner",
          "type": "boolean"
        },
        "owner_criteria": {
          "anyOf": [
            {
              "items": {
                "type": "string"
              },
              "type": "array"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Need to have certain authority to qualify as owner for example ['ReadWriteReshareExplore','Owner','Admin']",
          "title": "Owner Criteria"
        }
      },
      "title": "OwnershipMapping",
      "type": "object"
    },
    "PlatformDetail": {
      "additionalProperties": false,
      "properties": {
        "platform_instance": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "DataHub platform instance name. To generate correct urn for upstream dataset, this should match with platform instance name used in ingestion recipe of other datahub sources.",
          "title": "Platform Instance"
        },
        "env": {
          "default": "PROD",
          "description": "The environment that all assets produced by DataHub platform ingestion source belong to",
          "title": "Env",
          "type": "string"
        }
      },
      "title": "PlatformDetail",
      "type": "object"
    },
    "PowerBiAppUrlPattern": {
      "enum": [
        "WORKSPACE_BASED",
        "REDIRECT_BASED"
      ],
      "title": "PowerBiAppUrlPattern",
      "type": "string"
    },
    "PowerBiEnvironment": {
      "enum": [
        "COMMERCIAL",
        "GOVERNMENT"
      ],
      "title": "PowerBiEnvironment",
      "type": "string"
    },
    "PowerBiMetadataApiMode": {
      "enum": [
        "ADMIN_SCAN",
        "WORKSPACE_APIS"
      ],
      "title": "PowerBiMetadataApiMode",
      "type": "string"
    },
    "PowerBiProfilingConfig": {
      "additionalProperties": false,
      "properties": {
        "enabled": {
          "default": false,
          "description": "Whether profiling of PowerBI datasets should be done",
          "title": "Enabled",
          "type": "boolean"
        }
      },
      "title": "PowerBiProfilingConfig",
      "type": "object"
    },
    "PowerBiSensitivityLabelConfig": {
      "additionalProperties": false,
      "description": "Ingest a Power BI artifact's sensitivity label as a tag or glossary term.",
      "properties": {
        "enabled": {
          "default": false,
          "description": "Read each dataset, report, and dashboard sensitivity label id from the workspace scan and resolve its name and description from Microsoft Graph. The app registration must be able to acquire a token for Microsoft Graph with application permission SensitivityLabels.Read.All. Needs the Admin Scanner API: not available with `metadata_api_mode: workspace_apis`. The labels are written as full GlobalTags or GlossaryTerms aspects, which replace tags or terms added in the UI on those entities.",
          "title": "Enabled",
          "type": "boolean"
        },
        "output": {
          "default": "tag",
          "description": "Where to store the label. `tag` creates a DataHub tag named after the label. `glossary_term` creates a glossary term whose id is the label GUID, whose display name is the label name, and whose description is the label description.",
          "enum": [
            "tag",
            "glossary_term"
          ],
          "title": "Output",
          "type": "string"
        }
      },
      "title": "PowerBiSensitivityLabelConfig",
      "type": "object"
    },
    "StatefulStaleMetadataRemovalConfig": {
      "additionalProperties": false,
      "description": "Base specialized config for Stateful Ingestion with stale metadata removal capability.",
      "properties": {
        "enabled": {
          "default": false,
          "description": "Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False",
          "title": "Enabled",
          "type": "boolean"
        },
        "remove_stale_metadata": {
          "default": true,
          "description": "Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled.",
          "title": "Remove Stale Metadata",
          "type": "boolean"
        },
        "fail_safe_threshold": {
          "default": 75.0,
          "description": "Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'.",
          "maximum": 100.0,
          "minimum": 0.0,
          "title": "Fail Safe Threshold",
          "type": "number"
        }
      },
      "title": "StatefulStaleMetadataRemovalConfig",
      "type": "object"
    }
  },
  "additionalProperties": false,
  "properties": {
    "extract_sensitivity_label": {
      "$ref": "#/$defs/PowerBiSensitivityLabelConfig",
      "description": "Ingest each dataset, report, and dashboard sensitivity label as a DataHub tag or glossary term."
    },
    "incremental_lineage": {
      "default": false,
      "description": "When enabled, emits lineage as incremental to existing lineage already in DataHub. When disabled, re-states lineage on each run.",
      "title": "Incremental Lineage",
      "type": "boolean"
    },
    "env": {
      "default": "PROD",
      "description": "The environment that all assets produced by this connector belong to",
      "title": "Env",
      "type": "string"
    },
    "platform_instance": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "The instance of the platform that all assets produced by this recipe belong to",
      "title": "Platform Instance"
    },
    "stateful_ingestion": {
      "anyOf": [
        {
          "$ref": "#/$defs/StatefulStaleMetadataRemovalConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "PowerBI Stateful Ingestion Config."
    },
    "environment": {
      "$ref": "#/$defs/PowerBiEnvironment",
      "default": "COMMERCIAL",
      "description": "PowerBI environment to connect to. Options: 'commercial' (default) for commercial PowerBI, 'government' for PowerBI Government Community Cloud (GCC)"
    },
    "tenant_id": {
      "description": "PowerBI tenant identifier",
      "title": "Tenant Id",
      "type": "string"
    },
    "workspace_id_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex patterns to filter PowerBI workspaces in ingestion by ID. By default all IDs are allowed unless they are filtered by name using 'workspace_name_pattern'. Note: This field works in conjunction with 'workspace_type_filter' and both must be considered when filtering workspaces."
    },
    "workspace_name_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex patterns to filter PowerBI workspaces in ingestion by name. By default all names are allowed unless they are filtered by ID using 'workspace_id_pattern'. Note: This field works in conjunction with 'workspace_type_filter' and both must be considered when filtering workspaces."
    },
    "server_to_platform_instance": {
      "additionalProperties": {
        "anyOf": [
          {
            "$ref": "#/$defs/OraclePlatformDetail"
          },
          {
            "$ref": "#/$defs/PlatformDetail"
          }
        ]
      },
      "default": {},
      "description": "Mapping from a PowerBI datasource server to the DataHub platform instance (and env) of its upstream tables, so lineage URNs match your other DataHub sources. The key is the server as it appears in the M-query, i.e. `host[:port]` (`:port` only for non-standard ports); for Google BigQuery it is the project name, for Databricks Unity Catalog the workspace FQDN, and for Oracle the EZ-Connect host, bare TNS alias, or descriptor SERVICE_NAME (case-insensitive). The value is a platform-detail object; Oracle servers may add `default_schema`/`default_database`.",
      "title": "Server To Platform Instance",
      "type": "object"
    },
    "dsn_to_platform_name": {
      "additionalProperties": {
        "type": "string"
      },
      "default": {},
      "description": "A mapping of ODBC DSN to DataHub data platform name. For example with an ODBC connection string 'DSN=database' where the database type is 'PostgreSQL' you would configure the mapping as 'database: postgres'.",
      "title": "Dsn To Platform Name",
      "type": "object"
    },
    "dsn_to_database_schema": {
      "additionalProperties": {
        "type": "string"
      },
      "default": {},
      "description": "A mapping of ODBC DSN to database names with optional schema names (some database platforms such a MySQL use the table name pattern 'database.table', while others use the pattern 'database.schema.table'). This mapping is used both for ODBC SQL query parsing and for ODBC hierarchical navigation. If ODBC SQL queries do not reference fully qualified table names, or if the hierarchical navigation steps do not expose every level of the qualified name (e.g. a driver that reports no catalog, so navigation starts at the schema), then you should configure mappings for your DSNs to supply the missing high-order levels. For example with an ODBC connection string 'DSN=database' where the database is 'prod' you would configure the mapping as 'database: prod'. If the database is 'prod' and the schema is 'data' then mapping would be 'database: prod.data'. For Oracle, on both hierarchical navigation and ODBC SQL queries, use 'database.schema': a one-part value is not used as the schema, and the database segment only appears in the URN when default_database is set for the server in server_to_platform_instance. When it does, this mapping's database (one-part value included) wins over default_database, so a one-part schema name here would become the database. Oracle ODBC SQL queries fall back to default_schema when this mapping gives no schema. For MySQL, Teradata and Hive ODBC SQL queries, the part navigation uses (the database for MySQL and Teradata, the schema or a one-part value for Hive) fills only unqualified table names. The other per-platform rules apply to hierarchical navigation only: for other ODBC SQL queries the value is passed to the SQL parser as the default database and schema unchanged.",
      "title": "Dsn To Database Schema",
      "type": "object"
    },
    "athena_table_platform_override": {
      "default": [],
      "description": "List of platform overrides for Athena federated queries. Use this to override the platform when Athena queries data from federated sources (e.g., MySQL) via ODBC. The lineage will point to the actual source platform instead of Athena. The rewritten URN keeps the database.table name, so only targets whose source plugin emits two-part names (not three-tier platforms such as Postgres) match. This override is applied AFTER catalog stripping, so use 2-part names (database.table), not 3-part names (catalog.database.table). Overrides with a DSN specified take precedence over those without.",
      "items": {
        "$ref": "#/$defs/AthenaPlatformOverride"
      },
      "title": "Athena Table Platform Override",
      "type": "array"
    },
    "bigquery_external_query_connection_to_platform": {
      "additionalProperties": {
        "$ref": "#/$defs/BigQueryExternalQueryPlatformDetail"
      },
      "default": {},
      "description": "Mapping from a BigQuery ``EXTERNAL_QUERY`` connection id (``project.region.connection``, the first argument of EXTERNAL_QUERY) to the external source it federates to. BigQuery federation runs the inner SQL on an external engine such as Cloud SQL or AlloyDB (which expose MySQL/PostgreSQL); configure this so PowerBI lineage resolves to the real upstream table on that platform instead of failing. The value sets the target `platform` (required, must be one of `athena`, `bigquery`, `databricks`, `fabric-onelake`, `hive`, `mssql`, `mysql`, `odbc`, `oracle`, `postgres`, `redshift` or `snowflake`, and its PowerBI name must remain in `dataset_type_mapping` if you narrow that mapping) plus optional `platform_instance`, `env`, `default_database`, and `default_schema`. Requires `extract_lineage`, `native_query_parsing`, and `enable_advance_lineage_sql_construct`. If the outer native query cannot be parsed, lineage is skipped for the whole table (native upstreams included), not just the federated part.",
      "title": "Bigquery External Query Connection To Platform",
      "type": "object"
    },
    "client_id": {
      "description": "Azure app client identifier",
      "title": "Client Id",
      "type": "string"
    },
    "client_secret": {
      "description": "Azure app client secret",
      "format": "password",
      "title": "Client Secret",
      "type": "string",
      "writeOnly": true
    },
    "scan_timeout": {
      "default": 60,
      "description": "Seconds to wait for a PowerBI admin scan to complete, and, with `metadata_api_mode: workspace_apis`, for each Fabric getDefinition operation.",
      "title": "Scan Timeout",
      "type": "integer"
    },
    "scan_batch_size": {
      "default": 1,
      "description": "batch size for sending workspace_ids to PBI, 100 is the limit",
      "exclusiveMinimum": 0,
      "maximum": 100,
      "title": "Scan Batch Size",
      "type": "integer"
    },
    "workspace_id_as_urn_part": {
      "default": false,
      "description": "It is recommended to set this to True only if you have legacy workspaces based on Office 365 groups, as those workspaces can have identical names. To maintain backward compatibility, this is set to False which uses workspace name",
      "title": "Workspace Id As Urn Part",
      "type": "boolean"
    },
    "extract_ownership": {
      "default": false,
      "description": "Whether ownership should be ingested. Admin API access is required if this setting is enabled, except with `metadata_api_mode: workspace_apis`, where owners are derived from workspace role assignments. Note that enabling this may overwrite owners that you've added inside DataHub's web application.",
      "title": "Extract Ownership",
      "type": "boolean"
    },
    "extract_reports": {
      "default": true,
      "description": "Whether reports should be ingested",
      "title": "Extract Reports",
      "type": "boolean"
    },
    "ownership": {
      "$ref": "#/$defs/OwnershipMapping",
      "default": {
        "create_corp_user": true,
        "use_powerbi_email": true,
        "remove_email_suffix": false,
        "dataset_configured_by_as_owner": false,
        "owner_criteria": null
      },
      "description": "Configure how is ownership ingested"
    },
    "modified_since": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Get only recently modified workspaces based on modified_since datetime '2023-02-10T00:00:00.0000000Z', excludeInActiveWorkspaces limit to last 30 days",
      "title": "Modified Since"
    },
    "extract_dashboards": {
      "default": true,
      "description": "Whether to ingest PBI Dashboard and Tiles as Datahub Dashboard and Chart",
      "title": "Extract Dashboards",
      "type": "boolean"
    },
    "extract_dataset_schema": {
      "default": true,
      "description": "Whether to ingest PBI Dataset Table columns and measures. Note: this setting must be `true` for schema extraction and column lineage to be enabled.",
      "title": "Extract Dataset Schema",
      "type": "boolean"
    },
    "extract_lineage": {
      "default": true,
      "description": "Whether lineage should be ingested between X and Y. Admin API access is required if this setting is enabled, except with `metadata_api_mode: workspace_apis`, where lineage is read from the semantic-model definitions (TMDL partitions).",
      "title": "Extract Lineage",
      "type": "boolean"
    },
    "emit_report_dataset_edges": {
      "default": true,
      "description": "Whether to emit direct lineage between Power BI reports and their input tables. When false, the next ingestion run removes all direct report-to-table edges on non-paginated reports, including edges added manually or by other sources. Page lineage is unchanged. Paginated reports keep their direct edges because they have no pages.",
      "title": "Emit Report Dataset Edges",
      "type": "boolean"
    },
    "extract_endorsements_to_tags": {
      "default": false,
      "description": "Whether to extract endorsements to tags, note that this may overwrite existing tags. Admin API access is required if this setting is enabled.",
      "title": "Extract Endorsements To Tags",
      "type": "boolean"
    },
    "filter_dataset_endorsements": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Filter and ingest datasets which are 'Certified' or 'Promoted' endorsement. If both are added, dataset which are 'Certified' or 'Promoted' will be ingested . Default setting allows all dataset to be ingested"
    },
    "extract_workspaces_to_containers": {
      "default": true,
      "description": "Extract workspaces to DataHub containers",
      "title": "Extract Workspaces To Containers",
      "type": "boolean"
    },
    "extract_datasets_to_containers": {
      "default": false,
      "description": "PBI tables will be grouped under a Datahub Container, the container reflect a PBI Dataset",
      "title": "Extract Datasets To Containers",
      "type": "boolean"
    },
    "native_query_parsing": {
      "default": true,
      "description": "Whether PowerBI native query should be parsed to extract lineage",
      "title": "Native Query Parsing",
      "type": "boolean"
    },
    "convert_urns_to_lowercase": {
      "default": false,
      "description": "Whether to convert the PowerBI assets urns to lowercase",
      "title": "Convert Urns To Lowercase",
      "type": "boolean"
    },
    "convert_lineage_urns_to_lowercase": {
      "default": true,
      "description": "Whether to convert the urns of ingested lineage dataset to lowercase",
      "title": "Convert Lineage Urns To Lowercase",
      "type": "boolean"
    },
    "convert_column_urns_to_lowercase": {
      "default": false,
      "description": "Lowercase the column name in upstream column-level lineage schemaField URNs. Off by default, so the column casing matches a warehouse that keeps its original column names. Turn this on when that warehouse was ingested with convert_column_urns_to_lowercase, so the column-level edge resolves against its lowercased schema fields. PowerBI's own dataset fields keep their original casing.",
      "title": "Convert Column Urns To Lowercase",
      "type": "boolean"
    },
    "admin_apis_only": {
      "default": false,
      "description": "Retrieve metadata using PowerBI Admin API only. If this is enabled, then Report Pages will not be extracted. Admin API access is required if this setting is enabled",
      "title": "Admin Apis Only",
      "type": "boolean"
    },
    "extract_independent_datasets": {
      "default": false,
      "description": "Whether to extract datasets not used in any PowerBI visualization",
      "title": "Extract Independent Datasets",
      "type": "boolean"
    },
    "enable_advance_lineage_sql_construct": {
      "default": true,
      "description": "Whether to enable advance native sql construct for parsing like join, sub-queries. along this flag , the native_query_parsing should be enabled. By default convert_lineage_urns_to_lowercase is enabled, in-case if you have disabled it in previous ingestion execution then it may break lineageas this option generates the upstream datasets URN in lowercase.",
      "title": "Enable Advance Lineage Sql Construct",
      "type": "boolean"
    },
    "extract_column_level_lineage": {
      "default": true,
      "description": "Whether to extract column level lineage. Works only if configs `native_query_parsing`, `enable_advance_lineage_sql_construct` & `extract_lineage` are enabled. Works for M-Query where native SQL is used for transformation.",
      "title": "Extract Column Level Lineage",
      "type": "boolean"
    },
    "profile_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex patterns to filter tables for profiling during ingestion. Note that only tables allowed by the `table_pattern` will be considered. Matched format is 'workspacename.datasetname.tablename'"
    },
    "profiling": {
      "$ref": "#/$defs/PowerBiProfilingConfig",
      "default": {
        "enabled": false
      }
    },
    "patch_metadata": {
      "default": true,
      "description": "Patch dashboard metadata",
      "title": "Patch Metadata",
      "type": "boolean"
    },
    "workspace_type_filter": {
      "default": [
        "Workspace"
      ],
      "description": "Ingest the metadata of the workspace where the workspace type corresponds to the specified workspace_type_filter. Note: This field works in conjunction with 'workspace_id_pattern'. Both must be matched for a workspace to be processed.",
      "items": {
        "enum": [
          "Workspace",
          "PersonalGroup",
          "Personal",
          "AdminWorkspace",
          "AdminInsights"
        ],
        "type": "string"
      },
      "title": "Workspace Type Filter",
      "type": "array"
    },
    "include_workspace_name_in_dataset_urn": {
      "default": false,
      "description": "It is recommended to set this to true, as it helps prevent the overwriting of datasets.Read section #11560 at https://docs.datahub.com/docs/how/breaking-changes/ before enabling this option.To maintain backward compatibility, this is set to False.",
      "title": "Include Workspace Name In Dataset Urn",
      "type": "boolean"
    },
    "extract_app": {
      "default": false,
      "description": "Whether to ingest workspace app. Requires DataHub server 0.14.2+.",
      "title": "Extract App",
      "type": "boolean"
    },
    "app_url_pattern": {
      "$ref": "#/$defs/PowerBiAppUrlPattern",
      "default": "WORKSPACE_BASED",
      "description": "URL pattern for Power BI App external links. 'workspace_based' uses /groups/{workspace-id}/apps/{app-id} (default). 'redirect_based' uses /Redirect?action=OpenApp&appId={app-id}."
    },
    "m_query_parse_timeout": {
      "default": 70,
      "description": "Timeout for PowerBI M-query parsing in seconds. Table-level lineage is determined by analyzing the M-query expression. Increase this value if you encounter the 'M-Query Parsing Timeout' message in the connector report.",
      "title": "M Query Parse Timeout",
      "type": "integer"
    },
    "metadata_api_mode": {
      "$ref": "#/$defs/PowerBiMetadataApiMode",
      "default": "ADMIN_SCAN",
      "description": "Which API family supplies semantic-model metadata (tables, columns, measures, M expressions, lineage). `admin_scan` (default) uses the Admin Scanner API and requires tenant-level admin API access. `workspace_apis` instead reads semantic-model (TMDL) and report definitions through the Fabric item APIs and needs only the Contributor role on each ingested workspace plus the tenant setting 'Service principals can use Fabric APIs'. In `workspace_apis` mode endorsements, sensitivity labels, apps, `modified_since` and per-report owners are unavailable (ownership comes from workspace roles), and the `environment` must be COMMERCIAL."
    },
    "enrich_from_item_definitions": {
      "default": false,
      "description": "With `metadata_api_mode: admin_scan`, also read each semantic model's TMDL definition (and, with `extract_report_field_usage`, each report's definition) through the Fabric item APIs and overlay what the Admin Scanner API lacks onto the scanned tables: column `sourceColumn` names for column lineage, calculated-column and measure DAX references, descriptions, relationships, model properties and report field usage. The scan stays the source of truth for which tables and columns exist; tables present only in the definition are not added and are reported. A definition that cannot be fetched is an `Item Definition Not Fetched` warning, never a failure; unless the call was refused (401/403), that model's tables also emit no lineage that run, so lineage stored by an earlier enriched run is kept. Needs the Contributor role on each workspace and the tenant setting 'Service principals can use Fabric APIs', like `workspace_apis` mode; cannot be combined with `admin_apis_only` or `metadata_api_mode: workspace_apis` (which always reads the definitions). Unlocks `extract_model_relationships`, `extract_report_field_usage` (and with it `extract_report_visuals`), `extract_dax_reference_lineage`, `extract_model_properties` and `extract_composite_model_lineage` in `admin_scan` mode.",
      "title": "Enrich From Item Definitions",
      "type": "boolean"
    },
    "extract_model_relationships": {
      "default": false,
      "description": "Emit semantic-model relationships as foreign-key constraints on the `from` table's schema. Requires `extract_dataset_schema` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
      "title": "Extract Model Relationships",
      "type": "boolean"
    },
    "extract_report_field_usage": {
      "default": false,
      "description": "Read each report's definition to record which model columns and measures its visuals use, emitted as `inputFields` on the page charts together with visual counts and types. The fields a page-level filter reads join that page's `inputFields`, and the fields a report-level filter reads join every page's; set `extract_report_filters` to also record the filters themselves. When the report definition parses completely and the model is emitted, page charts and tiles pinned from the report list only the model tables their fields read as inputs, instead of every table of the model (a model excluded by `filter_dataset_endorsements` gives its charts no table inputs). A table counts as read when a field reference names it, even if that field is missing from the fetched schema; a page whose references match no table (or a tile pinned from a report where any page falls back) keeps the whole emitted model, and a visual in that state has no table inputs. Adds one Fabric getDefinition call per report. Requires `extract_reports`, `extract_dataset_schema` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
      "title": "Extract Report Field Usage",
      "type": "boolean"
    },
    "extract_report_filters": {
      "default": false,
      "description": "Record each report's report-level and page-level filters as a `filters` property (a JSON-encoded list of name, type, target field and condition) plus `filterCount` on the report and its page charts, and the visual-level filters on visual charts when `extract_report_visuals` is on. A filter's condition includes the literal values it compares against (for example the selected categories or thresholds), which may be business data, so this is a separate opt-in. Turning it off stops updating these properties but keeps the ones an earlier run stored on reports; run once with `patch_metadata: false` to remove them. Requires `extract_report_field_usage`.",
      "title": "Extract Report Filters",
      "type": "boolean"
    },
    "extract_dax_reference_lineage": {
      "default": false,
      "description": "Derive lineage inside a semantic model from the rest of its DAX: a calculated column gets column-level edges from the columns and measures its expression reads, and a measure that references another measure gets an edge from it. A calculated table's table-level lineage from the tables its DAX reads, and a measure's edges from columns of other tables, are emitted without this flag. Edges are only emitted to tables and fields that exist in the model. A DAX reference that does not resolve is counted and reported as a `DAX Reference Not Resolved` warning; DAX is only read from TMDL definitions (`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`), and without this flag only the table-qualified references of measures and the tables read by calculated tables are checked. Enabling it makes the connector write `upstreamLineage` on tables that previously had none (for example a table whose only lineage is a measure reading another measure), replacing upstreams authored in the UI for those tables. Requires `extract_column_level_lineage` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
      "title": "Extract Dax Reference Lineage",
      "type": "boolean"
    },
    "extract_model_properties": {
      "default": false,
      "description": "Emit semantic-model properties read from the TMDL definition. On each schema field: `isKey` becomes `isPartOfKey`, an explicit `isNullable` becomes `nullable` (an explicit `isNullable: false` equals the aspect default), and the remaining field properties (`isHidden`, only written when true; `formatString`, `displayFolder`, `dataCategory`, `sortByColumn`, `summarizeBy` unless it is the default `none`, and `hasKpi` for measures) are serialized as a JSON object in the field's `jsonProps`. On each table's `datasetProperties.customProperties`: `storageMode` (`Import`, `DirectQuery`, `Dual`, `DirectLake`, `Push`, or `Hybrid` for mixed partition modes), `partitionCount`, `incrementalRefresh` with the `refreshPolicy.*` settings when the table has a refresh policy, `rlsRoles` (a JSON list of `{role, filter}` for the row-level-security roles that filter the table; `filter` is the role's DAX exactly as authored and may contain hard-coded user names or emails) with `rlsRoleCount`, and `parameter.<name>` for each dataset parameter, cut to 1000 characters. A parameter value is replaced by `***` when its name contains (as a substring, so over-masking is the safe direction) `secret`, `token`, `password`, `pwd`, `pass`, `credential`, `key`, `auth`, `connection`, `sas`, `signature`, `cert`, `private`, `jwt` or `bearer`, or has `pat` as a whole word (`PAT`, `GitHubPAT`, `my_pat`, but not `FilePath`). Role members are never ingested. Requires `extract_dataset_schema` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
      "title": "Extract Model Properties",
      "type": "boolean"
    },
    "extract_composite_model_lineage": {
      "default": false,
      "description": "Link the remote tables of a composite model (one that uses 'DirectQuery to Power BI semantic model') to the tables of the semantic model they read: table-level lineage to the source table and, with `extract_column_level_lineage`, column-level lineage for each column the remote table mirrors. The source model is matched by dataset id when the connection carries one, else by workspace and model name, and only against the semantic models ingested in this run, so its workspace must be in the workspace pattern and readable by the principal. A source that was not ingested, or a name that matches more than one ingested model, is reported (`Composite Model Source Not Ingested` / `Composite Model Source Ambiguous`) and gets no edge. Requires `extract_lineage` and either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
      "title": "Extract Composite Model Lineage",
      "type": "boolean"
    },
    "extract_report_visuals": {
      "default": false,
      "description": "Emit each visual of a report page (except visual groups and visuals without a unique name on their page) as its own Chart entity (subtype `PowerBI Visual`) under the report, with `inputFields` for exactly the model columns and measures that visual reads, the visual's title and type, and, with `extract_report_filters`, its visual-level filters as `filters` / `filterCount` properties. Page charts are unchanged. Requires `extract_report_field_usage`, and so either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. Note: with `patch_metadata: true` the report's chart list is patched add-only, so a visual removed from the report (or all visuals when this flag is turned off again) stays listed on the report dashboard even though its chart is soft-deleted; run once with `patch_metadata: false` to rewrite the list.",
      "title": "Extract Report Visuals",
      "type": "boolean"
    },
    "emit_visual_page_report_lineage": {
      "default": false,
      "description": "Chain visual charts into their page: table -> visual -> page -> report. The page takes its visuals as inputs and keeps a direct edge only to tables none of its visuals read (for example a table used only by a page filter) or whose column only a filter reads, and the report lists its pages but not their visuals. Column lineage follows the same path. When false, pages and visuals both read the tables directly and are both listed on the report. Set `emit_report_dataset_edges: false` as well to remove the direct table -> report edges. Requires `extract_report_visuals`.",
      "title": "Emit Visual Page Report Lineage",
      "type": "boolean"
    },
    "name_untitled_tiles": {
      "default": false,
      "description": "Name a dashboard tile that has no title `Tile <n>`, after its 1-based position in the dashboard's tile list, instead of leaving the chart's title empty. Reordering a dashboard's tiles can rename its untitled tiles; the chart URNs do not change. Works in both metadata API modes.",
      "title": "Name Untitled Tiles",
      "type": "boolean"
    },
    "extract_report_page_urls": {
      "default": false,
      "description": "Set each report page chart's `chartUrl` to the page's URL in the Power BI service (the report URL plus the page name). Works in both metadata API modes.",
      "title": "Extract Report Page Urls",
      "type": "boolean"
    },
    "extract_refresh_history": {
      "default": false,
      "description": "Fetch each dataset's recent refreshes and configured refresh schedule. The latest completed and the latest failed refresh are emitted as Operation aspects on the dataset's tables, and the schedule as `refreshSchedule.*` custom properties. Adds two API calls per dataset; works in both metadata API modes, but reading the refresh history needs write permission on the dataset (for example the Contributor role), and it uses the workspace API, so it cannot be combined with `admin_apis_only`.",
      "title": "Extract Refresh History",
      "type": "boolean"
    },
    "extract_dataflows": {
      "default": false,
      "description": "Ingest Dataflow Gen2 items: each dataflow becomes a container in its workspace and each of its load-enabled queries a dataset with subtype `Dataflow Entity`, with upstream lineage parsed from the query's M expression and downstream lineage to the semantic-model tables that read it through `PowerPlatform.Dataflows` / `PowerBI.Dataflows`. Dataflow datasets are named `dataflows.<dataflow id>.<query name>`: keyed by id like dashboards and charts, so they cannot collide with a semantic model of the same name, and deliberately unaffected by `include_workspace_name_in_dataset_urn`. Adds one Fabric getDefinition call per dataflow. Requires `metadata_api_mode: workspace_apis`.",
      "title": "Extract Dataflows",
      "type": "boolean"
    },
    "extract_fabric_endpoint_lineage": {
      "default": false,
      "description": "Map M sources that read a Fabric SQL analytics endpoint (`Sql.Database` over a `*.datawarehouse.fabric.microsoft.com` host, a `Value.NativeQuery` over one, or an ODBC connection to one) to the OneLake table of the Lakehouse or Warehouse behind it (`fabric-onelake` platform) instead of a generic `mssql` table. Unqualified tables in such queries are read as `dbo`, and in `workspace_apis` mode a workspace with only warehouses costs one warehouse properties call. Works in both metadata API modes. DirectLake lineage does not need this flag.",
      "title": "Extract Fabric Endpoint Lineage",
      "type": "boolean"
    }
  },
  "required": [
    "tenant_id",
    "client_id",
    "client_secret"
  ],
  "title": "PowerBiDashboardSourceConfig",
  "type": "object"
}
```





### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Sensitivity labels

Power BI stores a sensitivity label on datasets, reports, and dashboards. The workspace scan returns the label id (`sensitivityLabel.labelId`). When `extract_sensitivity_label.enabled` is true, ingestion resolves that id through Microsoft Graph and stores the label name and description.

`output: tag` (the default) creates a DataHub tag named after the label. `output: glossary_term` creates a glossary term whose id is the label GUID, whose display name is the label name, and whose description is the label description.

A dataset's label is applied to each of its tables, and to the dataset container when `extract_datasets_to_containers` is enabled. Reports and dashboards use their own labels. The app registration needs the Microsoft Graph application permission `SensitivityLabels.Read.All`, in addition to the Power BI API permission.

Endorsements and a sensitivity tag are written as one set of tags, so enabling both does not drop either.

Sensitivity labels need the Admin Scanner API, so `extract_sensitivity_label.enabled` cannot be combined with `metadata_api_mode: workspace_apis`; the config is rejected. Like `extract_endorsements_to_tags`, the labels are written as the entity's whole set of tags or glossary terms, which replaces tags or terms added in the DataHub UI on those entities.

A label that cannot be resolved, for example because the Graph permission is missing, is skipped and reported as a warning in the ingestion report; `sensitivity_labels_resolved` and `sensitivity_labels_failed` count the distinct label ids looked up.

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
| `emit_visual_page_report_lineage` | Visuals as inputs of their page, giving table → visual → page → report. Requires `extract_report_visuals`.                                                                                                            |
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
- **`emit_visual_page_report_lineage` takes visuals off the report's chart list**, because they reach the report through their page. A page keeps a direct edge only to tables none of its visuals read, or whose column only a filter reads. Column lineage follows the same path: a page column comes from each visual that reads it, or from the table when only a filter does. With `patch_metadata: true` each run removes the report's current visuals from its chart list; a visual since deleted from the report stays listed until a run with `patch_metadata: false`. Set `emit_report_dataset_edges: false` too to remove the direct table-to-report edges.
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

Power BI lowercases lineage URNs while the OneLake connector keeps the source casing, so mixed-case names only join once the casing is reconciled. Set the pipeline-level `flags.auto_resolve_lineage_urns` with `platform: fabric-onelake` in this recipe (see [Lineage URN casing](/docs/metadata-ingestion/docs/dev_guides/lineage_urn_casing), which also covers the lowercasing alternatives and their trade-offs).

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

Column-level lineage keeps the warehouse column's original casing. Set `convert_column_urns_to_lowercase: true` when the upstream source was ingested with `convert_column_urns_to_lowercase`, so the upstream `schemaField` path is lowercased and the edge resolves. PowerBI's own fields stay in their original casing.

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

- Some metadata and lineage fields are only available through admin APIs or specific tenant settings. In `workspace_apis` mode endorsements, sensitivity labels, apps, `modified_since` and per-item owners are not available, and the service principal needs the `Contributor` role rather than read-only access.
- Lineage quality depends on available model metadata and supported query/source patterns.
- Large tenants with many workspaces can require longer extraction windows.

### Troubleshooting

- **Authentication failures**: verify `tenant_id`, `client_id`, and `client_secret`, and confirm the app has the required Power BI API permissions.
- **Missing workspaces/assets**: check service principal access to target workspaces or enable the required admin API mode/settings.
- **Lineage gaps**: confirm lineage-related config is enabled and that semantic models expose supported upstream source details.


### Code Coordinates
- Class Name: `datahub.ingestion.source.powerbi.powerbi.PowerBiDashboardSource`
- Browse on [GitHub](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/powerbi/powerbi.py)


:::tip Questions?

If you've got any questions on configuring ingestion for PowerBI, feel free to ping us on [our Slack](https://datahub.com/slack).
:::



:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-ingestion](https://github.com/datahub-project/datahub/tree/master/metadata-ingestion) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
