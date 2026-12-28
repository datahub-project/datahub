### Overview

The `unity-catalog` module ingests metadata from Databricks into DataHub. It is intended for production ingestion workflows and module-specific capabilities are documented below.

### Prerequisites

:::note Breaking Change
`include_metastore` was removed in [#22282](https://github.com/datahub-project/datahub/pull/22282). A recipe that sets it to `true` fails validation; remove it, and every Databricks URN changes to `catalog.schema.table` with no metastore container. Set `platform_instance` if you ingest several metastores; workspaces that share a metastore must use the same `platform_instance`. See the [breaking-changes note](https://docs.datahub.com/docs/how/breaking-changes).
:::

- Get your Databricks instance's [workspace url](https://docs.databricks.com/workspace/workspace-details.html#workspace-instance-names-urls-and-ids)
- Create a [Databricks Service Principal](https://docs.databricks.com/administration-guide/users-groups/service-principals.html#what-is-a-service-principal)
  - You can skip this step and use your own account to get things running quickly,
    but we strongly recommend creating a dedicated service principal for production use.

#### Authentication Options

You can authenticate with Databricks using OAuth, Azure authentication, a Personal Access Token (legacy), or Databricks unified authentication:

**Option 1: OAuth**

- Generate a Databricks OAuth secret using the following guide:
  - [Authorize service principal access to Databricks with OAuth](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m#oauth-m2m-manual)

**Option 2: Azure Authentication (for Azure Databricks)**

- Create a Microsoft Entra ID application:
  - Follow the [Microsoft Entra ID app registration guide](https://learn.microsoft.com/en-us/entra/identity-platform/quickstart-register-app)
  - Note down the `client_id` (Application ID), `tenant_id` (Directory ID), and create a `client_secret`
- Grant the Microsoft Entra ID application access to your Databricks workspace:
  - Add the service principal to your Databricks workspace following [this guide](https://docs.databricks.com/administration-guide/users-groups/service-principals.html#add-a-service-principal-to-your-azure-databricks-account-using-the-account-console)

**Option 3: Personal Access Token (PAT) (legacy)**

- Generate a Databricks Personal Access token following the following guides:
  - [Service Principals](https://docs.databricks.com/administration-guide/users-groups/service-principals.html#personal-access-tokens)
  - [Personal Access Tokens](https://docs.databricks.com/dev-tools/auth.html#databricks-personal-access-tokens)

**Option 4: Unified authentication**

- Set authentication configuration via environment variables or Databricks configuration profiles, as specified in the [Databricks unified authentication guide](https://docs.databricks.com/aws/en/dev-tools/auth/unified-auth).

#### Provision your service account:

- To ingest your workspace's metadata and lineage, your service principal must have all of the following:
  - One of: metastore admin role, ownership of, or `USE CATALOG` privilege on any catalogs you want to ingest
  - One of: metastore admin role, ownership of, or `USE SCHEMA` privilege on any schemas you want to ingest
  - Ownership of or `SELECT` privilege on any tables and views you want to ingest
  - [Ownership documentation](https://docs.databricks.com/data-governance/unity-catalog/manage-privileges/ownership.html)
  - [Privileges documentation](https://docs.databricks.com/data-governance/unity-catalog/manage-privileges/privileges.html)
- To ingest legacy hive_metastore catalog (`include_hive_metastore` - enabled by default), your service principal must have all of the following:
  - `READ_METADATA` and `USAGE` privilege on `hive_metastore` catalog
  - `READ_METADATA` and `USAGE` privilege on schemas you want to ingest
  - `READ_METADATA` and `USAGE` privilege on tables and views you want to ingest
  - [Hive Metastore Privileges documentation](https://docs.databricks.com/en/sql/language-manual/sql-ref-privileges-hms.html)
- To ingest your workspace's notebooks and respective lineage, your service principal must have `CAN_READ` privileges on the folders containing the notebooks you want to ingest: [guide](https://docs.databricks.com/en/security/auth-authz/access-control/workspace-acl.html#folder-permissions).
- To `include_volumes` (disabled by default), your service principal must have one of: ownership of, `READ VOLUME`, or `BROWSE` privilege on the volumes you want to ingest. Only volume metadata is read unless `volume_path_specs` is set; listing files for those datasets needs `READ VOLUME` and a token with the `files` scope.
- To ingest Genie agents (`include_genie_spaces`, disabled by default), the ingestion identity sees only the spaces it can access. It needs **CAN EDIT** on each space to export that space's configuration. A space it can list but cannot export is reported as a warning and left unchanged.
- To `include_usage_statistics` (enabled by default), your service principal must have one of the following:
  - When `usage_data_source` is `SYSTEM_TABLES`, or `AUTO` (default) with `warehouse_id` configured: `CAN_USE` on the SQL warehouse and `SELECT` on `system.query.history` and `system.access.table_lineage`.
  - Otherwise (REST API path): `CAN_MANAGE` on the SQL warehouse: [guide](https://docs.databricks.com/security/auth-authz/access-control/sql-endpoint-acl.html).
  - Databricks is rolling out query-text masking in `system.query.history`, the Query History REST API, and audit logs (per their August 2026 notice, starting August 26, 2026). To read unmasked query text, the principal must be an account admin or a member of the account-level `databricks_pii_access` group. Create this group with the exact name `databricks_pii_access` and add the DataHub ingestion principal while retaining the permissions above. Without this access, Databricks returns `<REDACTED>` for the affected queries, and behavior differs by configured usage path:
    - **Default system-tables path (`usage_data_source: AUTO` with `warehouse_id` set, or `SYSTEM_TABLES`) with `include_column_usage_stats: false`:** table-level usage statistics (`totalSqlQueries`, `uniqueUserCount`, `userCounts`) are preserved because upstream tables come from `system.access.table_lineage` and don't need SQL text. `Query` entities are **not** emitted for redacted queries (to avoid polluting the catalog with placeholder entries), so column-level usage statistics, operational statistics, per-query usage counts, and the top-SQL sample are absent for those queries. The top-SQL sample on affected tables may contain a `<REDACTED>` entry indicating how many queries were masked.
    - **REST API path (`usage_data_source: API`), or any path with `include_column_usage_stats: true`:** redacted queries are dropped entirely and no usage statistics are emitted for them, because these paths require parsing SQL text.
    - Native table and column lineage from `system.access.*` is unaffected. See [Manage account-level groups](https://docs.databricks.com/aws/en/admin/users-groups/groups).
- To `include_table_constraints` (disabled by default), no additional permissions are required beyond the `SELECT` privilege already listed above. The connector uses the same `tables.get()` API endpoint.
- To ingest `profiling` information with the default SQLAlchemy profiler (`method: sqlalchemy`), you need `SELECT` privilege on tables and views.
- To ingest `profiling` information with `method: analyze` and `call_analyze: true` (enabled by default), your service principal must have ownership or `MODIFY` privilege on any tables you want to profile.
  - Alternatively, you can run [ANALYZE TABLE](https://docs.databricks.com/sql/language-manual/sql-ref-syntax-aux-analyze-table.html) yourself on any tables you want to profile, then set `call_analyze` to `false`.
    You will still need `SELECT` privilege on those tables to fetch the results.
- Check the starter recipe below and replace `workspace_url` and either `token` (for PAT authentication) or `azure_auth` credentials (for Azure authentication) with your information from the previous steps.

#### Permissions for DataHub Cloud Assertions (Observe)

If you plan to use DataHub Cloud's [Freshness](../../../managed-datahub/observe/freshness-assertions.md), [Volume](../../../managed-datahub/observe/volume-assertions.md), or [Column](../../../managed-datahub/observe/column-assertions.md) Assertions on Databricks, the required Unity Catalog privileges depend on which **Source** you select in the assertion builder:

| Source Type                                                                        | Required Privilege(s)                                                                                              | Notes                                                                                                                                                                                                                      |
| ---------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Table Statistics**                                                               | `MODIFY` (or ownership) on the target table                                                                        | Runs `ANALYZE TABLE ... COMPUTE STATISTICS` followed by `DESCRIBE TABLE EXTENDED`. On Delta tables this is metadata-only (reads file-level stats from the transaction log). Tables only, not Views. Default Volume Source. |
| **Information Schema**                                                             | `USE CATALOG` + `USE SCHEMA` on the containing catalog/schema, plus `SELECT` on `system.information_schema.tables` | Queries the Unity Catalog `information_schema.tables` view. Tables only, not Views.                                                                                                                                        |
| **Audit Log**                                                                      | `SELECT` on `system.access.audit` (requires Unity Catalog system schemas to be enabled)                            | Reads workspace audit events. Tables only.                                                                                                                                                                                 |
| **File Metadata**                                                                  | `SELECT` on the target table                                                                                       | Reads file-level modification time via Delta transaction log metadata. Delta tables only.                                                                                                                                  |
| **Query** / **Last Modified Column** / **High Watermark Column** / **Field Value** | `SELECT` on the target table                                                                                       | Runs SQL queries against the table. Works for Tables and Views.                                                                                                                                                            |
| **DataHub Operation** / **DataHub Dataset Profile**                                | _(none)_                                                                                                           | Uses DataHub metadata only, no Databricks access needed.                                                                                                                                                                   |

In addition, the service principal used for assertion evaluation needs `USE CATALOG` and `USE SCHEMA` on the catalog and schema containing the target tables, and must be granted access to a SQL Warehouse (`CAN_USE` permission) to run statements.
