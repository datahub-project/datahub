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
- [Power BI Parameters](https://learn.microsoft.com/en-us/power-query/power-query-query-parameters) are resolved from the scan's M expressions, which carry each parameter's current value. Only text, number and logical values are resolved; a list, date or computed parameter is left unresolved, so a source that takes its server or database from one gets no upstream lineage.
- Dataset profiling is unavailable, as it requires access to the non-admin workspace API

To keep those for some workspaces, set `enrich_member_workspaces: true` and add the Entra application as a member of them. Every workspace is still listed and scanned through the admin APIs, and report pages, paginated report lineage, dataset parameters and profiling are fetched through the regular APIs for the workspaces the application belongs to. A service principal can be a member of at most 1,000 workspaces, so this is how one recipe covers a larger tenant. If the member workspaces cannot be listed, the run reports a failure and ingests nothing, so charts from earlier runs stay as they were.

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
