


# Azure Analysis Services

## Overview

[Azure Analysis Services](https://learn.microsoft.com/azure/analysis-services/) is a fully managed
platform-as-a-service that hosts SQL Server Analysis Services tabular models in Azure. Analysts
connect to these models from tools such as Power BI, Excel, and any client that speaks the XMLA
protocol. The same connector also works against Power BI Premium semantic models exposed through
the Power BI XMLA endpoint.

DataHub ingests each tabular model as a cube dataset. The cube's fields are the model's visible
columns and measures, and its upstream lineage points directly at the physical tables those
partitions read, such as Databricks tables. Set `emit_semantic_model.enabled` to also emit a
semantic model whose member datasets are the model's tables, with visible columns as dimensions and
measures as metrics. Set `emit_semantic_model.ingest_hidden_metrics.enabled` to include hidden measures.
Relationships are foreign-key constraints. The TMSL definition is stored on the cube, and on the
semantic model when that option is enabled. Optional features include upstream lineage parsed
from partition M/Power Query and native SQL, and intra-model column-level lineage derived from
DAX dependencies.

## Concept Mapping

| Source Concept             | DataHub Concept                                            | Notes                                                                                            |
| -------------------------- | ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| Server                     | [Container](../../metamodel/entities/container.md)         | Subtype `Analysis Services Server`                                                               |
| Model (database / catalog) | [Container](../../metamodel/entities/container.md)         | Subtype `Semantic Model`                                                                         |
| Model (cube)               | [Dataset](../../metamodel/entities/dataset.md)             | Subtype `Cube`; fields are the visible columns and measures                                      |
| Table                      | [Dataset](../../metamodel/entities/dataset.md)             | Subtype `Semantic Model Dataset` (plus `View` when M-backed)                                     |
| Calculated table           | [Dataset](../../metamodel/entities/dataset.md)             | Subtypes `Semantic Model Dataset`, `Calculated Table`                                            |
| Column / calculated column | Schema Field                                               | Columns that are not hidden are also semantic dimensions                                         |
| Measure                    | Schema Field, [Metric](../../metamodel/entities/metric.md) | Hidden measures are metrics only when `emit_semantic_model.ingest_hidden_metrics.enabled` is set |
| Relationship               | Foreign Key Constraint                                     | Also a join on the semantic model                                                                |


## Module `azure-analysis-services`
![Alpha](https://img.shields.io/badge/support%20status-Alpha-lightgrey)


### Important Capabilities
| Capability | Status | Notes |
| ---------- | ------ | ----- |
| Asset Containers | ✅ | Enabled by default. Supported for types - Analysis Services Server, Semantic Model. |
| Column-level Lineage | ✅ | Enabled by default, configure using `extract_column_level_lineage`. |
| Descriptions | ✅ | Enabled by default. |
| [Detect Deleted Entities](../../../../metadata-ingestion/docs/dev_guides/stateful.md#stale-entity-removal) | ✅ | Enabled by default via stateful ingestion. |
| [Platform Instance](../../../platform-instances.md) | ✅ | Enabled by default. |
| Schema Metadata | ✅ | Enabled by default. |
| Table-Level Lineage | ✅ | Enabled by default, configure using `extract_lineage`. |
| Test Connection | ✅ | Enabled by default. |

### Overview

This connector extracts tabular model metadata from Azure Analysis Services (and Power BI Premium
semantic models) through the XMLA endpoint. It emits each model as a cube dataset whose fields are
the visible columns and measures, with upstream lineage directly to the physical tables. Set
`emit_semantic_model.enabled` to also emit a semantic model and metrics. It can optionally resolve
upstream lineage from partition queries and intra-model column lineage from DAX dependencies.

### Prerequisites

The connector talks to the server's XMLA endpoint over HTTPS using an Azure AD bearer token, so no
.NET runtime or ADOMD client is required.

1. Identify the server endpoint:
   - Azure Analysis Services: `asazure://<region>.asazure.windows.net/<server>`. Only the public
     Azure cloud is supported.
   - Power BI Premium: `powerbi://api.powerbi.com/v1.0/myorg/<workspace>`, or
     `api.powerbigov.us` for Power BI GCC, the same clouds the Power BI connector supports. A guest
     user replaces `myorg` with the home tenant, as a domain or tenant id:
     `powerbi://api.powerbi.com/v1.0/contoso.onmicrosoft.com/<workspace>`.
2. Provision an identity and make it an administrator of each model to ingest: add it to a model
   role with the Administrator permission, or make it a server administrator. The connector reads
   metadata through the `$SYSTEM.TMSCHEMA_*` Dynamic Management Views and `DISCOVER_CALC_DEPENDENCY`,
   which a Read role cannot query.
3. Choose an `auth_type`:

   - `service_principal` (default, recommended): `tenant_id`, `client_id` and `client_secret`.
   - `username_password`: `tenant_id`, `client_id`, `username` and `password`. It uses the resource
     owner password flow, which cannot complete MFA or conditional-access prompts, so the account
     must be exempt from both. `tenant_id` is required because this flow cannot discover the home
     tenant.
   - `device_code` and `interactive`: a person must finish the sign-in at a terminal or in a browser,
     so use them only for local runs of the `datahub` CLI. They are not offered in the managed
     ingestion form, because a managed executor has no one to complete the sign-in.

   Or set `credential` instead of `auth_type`, with the same options as the Azure Data Factory
   connector: `managed_identity` (system- or user-assigned), `cli`, `default`
   (`DefaultAzureCredential`) or `service_principal`. A scheduled run inside Azure can then sign in
   with managed or workload identity and store no client secret:

   ```yaml
   credential:
     authentication_method: managed_identity
     # managed_identity_client_id: "<client id of a user-assigned identity>"
   ```

   `credential` cannot be combined with `auth_type` or the top-level `tenant_id`, `client_id`,
   `client_secret`, `username` and `password`, unless they are blank or `auth_type` is left at
   `service_principal`.


### Install the Plugin
```shell
pip install 'acryl-datahub[azure-analysis-services]'
```

### Starter Recipe
Check out the following recipe to get started with ingestion! See [below](#config-details) for full configuration options.


For general pointers on writing and running a recipe, see our [main recipe guide](../../../../metadata-ingestion/README.md#recipes).
```yaml
source:
  type: "azure-analysis-services"
  config:
    # Azure Analysis Services endpoint (or a Power BI Premium XMLA endpoint).
    # Power BI GCC uses api.powerbigov.us. A Power BI guest user puts the home tenant in
    # place of myorg: powerbi://api.powerbi.com/v1.0/<tenant>/<workspace>.
    server: "asazure://westeurope.asazure.windows.net/myserver"

    # Service-principal authentication (recommended for automation).
    # username_password also needs tenant_id and cannot satisfy MFA or
    # conditional access. device_code and interactive need a person to finish
    # the sign-in, so use them only for local CLI runs. To use managed identity,
    # Azure CLI or DefaultAzureCredential, replace these four lines with:
    #   credential:
    #     authentication_method: managed_identity
    auth_type: "service_principal"
    tenant_id: "a949d688-67c0-4bf1-a344-e939411c6c0a"
    client_id: "12345678-abcd-abcd-abcd-123456789012"
    client_secret: "${AAS_CLIENT_SECRET}"

    # Optional: restrict which models / tables are ingested.
    database_pattern:
      allow:
        - "Sales.*"
    table_pattern:
      deny:
        - ".*_staging"

    # The cube dataset is always emitted. Set enabled to also emit a semantic
    # model, dimension annotations, and metrics. Default false.
    emit_semantic_model:
      enabled: false
      # Hidden measures are skipped as metrics and cube fields unless enabled.
      # They still appear as schema fields on their table. tag_hidden_metrics
      # applies hidden_metric_tag to those metrics only. Tagging is ignored when
      # enabled is false. Only applies when emit_semantic_model.enabled is true.
      ingest_hidden_metrics:
        enabled: false
        tag_hidden_metrics: false
        hidden_metric_tag: "hidden_metric"

    # Lineage feature toggles.
    extract_lineage: true
    extract_column_level_lineage: true
    extract_model_definition: true

    # Map upstream servers referenced in partition M/Power Query to their DataHub
    # platform instance / env so lineage stitches to the native connector's URNs.
    server_to_platform_instance:
      myserver.database.windows.net:
        platform_instance: prod_sql
        env: PROD

    # A SQL partition whose data source connection string carries only a DSN
    # names no product; map the DSN to its platform or it gets no lineage.
    # dsn_to_platform_name:
    #   my_dsn: databricks

    # Set platform to "powerbi" when the models are also ingested by the Power BI
    # connector. Its tables then keep everything the Power BI connector writes
    # (names, schemas, custom properties, lineage); this connector only adds
    # the semantic model aspects Power BI does not emit.
    # This needs a Power BI Premium endpoint: server: "powerbi://api.powerbi.com/v1.0/myorg/<workspace>".
    # platform: "powerbi"

    # Lowercase model and table dataset URNs so they match Power BI lineage,
    # which lowercases upstream URNs by default. Leave unset to keep the
    # catalog's casing. Do not change this after the first ingestion.
    # convert_urns_to_lowercase: true

    stateful_ingestion:
      enabled: true
      remove_stale_metadata: true

sink:
  # sink configs

```

### Config Details

                
#### Options


Note that a `.` is used to denote nested fields in the YAML recipe.


<div className='config-table'>

| Field | Description |
|:--- |:--- |
| <div className="path-line"><span className="path-main">server</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Analysis Services connection string. Either an Azure AS endpoint ``asazure://<region>.asazure.windows.net/<server>`` or a Power BI Premium XMLA endpoint ``powerbi://api.powerbi.com/v1.0/myorg/<workspace>``. Power BI GCC (``api.powerbigov.us``) is accepted, as is a tenant domain or id in place of ``myorg`` for guest access.  |
| <div className="path-line"><span className="path-main">auth_type</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "service_principal", "device_code", "interactive", "username_password"  |
| <div className="path-line"><span className="path-main">client_id</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Azure AD application (client) id. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">client_secret</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | Client secret for the service principal. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">convert_lineage_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Lowercase upstream dataset URNs to match connectors that lowercase names. Has no effect when ``convert_urns_to_lowercase`` is true, which lowercases every URN. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">convert_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Lowercase model and table dataset URNs. Set this when those URNs must match another connector that lowercases names, including Power BI lineage (``convert_lineage_urns_to_lowercase`` defaults to true). This value is part of each dataset's URN identity. Changing it after ingestion re-keys every dataset; with stateful ingestion the old-cased URNs are soft-deleted. Pick one value before the first run and leave it unchanged. When true, every dataset URN the run emits is lowercased, upstream lineage included, whatever ``convert_lineage_urns_to_lowercase`` says. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">dsn_to_platform_name</span></div> <div className="type-name-line"><span className="type-name">map(str,string)</span></div> |   |
| <div className="path-line"><span className="path-main">enable_advance_lineage_sql_construct</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Use the advanced SQL-construct path when resolving native-query lineage. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_column_level_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Extract column-level lineage (upstream CLL and intra-model DAX dependencies). <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Extract upstream lineage from partition M/Power Query and native SQL. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_model_definition</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Attach the full TMSL model definition to the cube dataset, and to the semantic model when emit_semantic_model.enabled is true. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_roles</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Extract security roles as custom properties. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">include_workspace_name_in_dataset_urn</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Requires ``platform`` aligned to ``powerbi`` (a Power BI Premium XMLA endpoint); rejected otherwise. Prefixes table dataset URNs with the workspace name so they stitch to a Power BI ingestion that also sets ``include_workspace_name_in_dataset_urn``. The workspace GUID variant (Power BI's ``workspace_id_as_urn_part``) is not derivable from the XMLA endpoint, so only the workspace name is used. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">m_query_parse_timeout</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Timeout in seconds for parsing a single M/Power Query expression. <div className="default-line default-line-with-docs">Default: <span className="default-value">30</span></div> |
| <div className="path-line"><span className="path-main">native_query_parsing</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Parse ``Value.NativeQuery`` native SQL found inside M expressions. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">password</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | Password for the username_password auth mode. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">request_timeout</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Per-request timeout in seconds for XMLA calls. <div className="default-line default-line-with-docs">Default: <span className="default-value">60</span></div> |
| <div className="path-line"><span className="path-main">tenant_id</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Azure AD tenant (directory) id. Required for service_principal and username_password. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">username</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Username for the username_password auth mode. The account must not require MFA. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">verify_ssl</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to verify SSL certificates when calling the XMLA endpoint. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by this connector belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">bigquery_external_query_connection_to_platform</span></div> <div className="type-name-line"><span className="type-name">map(str,BigQueryExternalQueryPlatformDetail)</span></div> | Maps a BigQuery ``EXTERNAL_QUERY`` connection to the external source it federates to. <br />  <br /> BigQuery federation (``EXTERNAL_QUERY(connection, sql)``) runs the inner SQL on an <br /> external engine such as Cloud SQL or AlloyDB (which expose MySQL/PostgreSQL). The <br /> connection id (``project.region.connection``) does not reveal the external platform, <br /> so this mapping supplies it, letting M-Query lineage point at the real upstream table <br /> on that platform instead of failing to resolve a URN. ``platform`` must be a <br /> recognized DataHub platform (see ``SupportedDataPlatform``).  |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | DataHub platform instance name. To generate correct urn for upstream dataset, this should match with platform instance name used in ingestion recipe of other datahub sources. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">platform</span>&nbsp;<abbr title="Required if bigquery_external_query_connection_to_platform is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Target DataHub platform of the external source the EXTERNAL_QUERY federates to (e.g. 'postgres', 'mysql', 'snowflake').  |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">default_database</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Database prepended to unqualified or 2-part table names in the federated (inner) SQL. The EXTERNAL_QUERY connection id does not carry the external database name, so set this when your external source's ingestion emits 3-part database.schema.table URNs so the lineage URNs match. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">default_schema</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Schema applied to unqualified table references in the federated (inner) SQL. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">bigquery_external_query_connection_to_platform.`key`.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by DataHub platform ingestion source belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">credential</span></div> <div className="type-name-line"><span className="type-name">One of AzureCredentialConfig, null</span></div> | Shared Azure credential, as the Azure Data Factory connector takes: 'default' (DefaultAzureCredential), 'service_principal', 'managed_identity' or 'cli'. Use it for scheduled runs inside Azure, where managed or workload identity avoids storing a client secret. When set, leave ``auth_type`` and the top-level ``tenant_id``, ``client_id``, ``client_secret``, ``username`` and ``password`` unset or blank. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">authentication_method</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "default", "service_principal", "managed_identity", "cli"  |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">client_id</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Azure Application (client) ID. Required for service_principal authentication. Find this in Azure Portal > App registrations > Your app > Overview. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">client_secret</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | Azure client secret. Required for service_principal authentication. Create in Azure Portal > App registrations > Your app > Certificates & secrets. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">exclude_cli_credential</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | When using 'default' authentication, exclude Azure CLI credential. Useful in production to avoid accidentally using developer credentials. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">exclude_environment_credential</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | When using 'default' authentication, exclude environment variables. Environment variables checked: AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, AZURE_TENANT_ID. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">exclude_managed_identity_credential</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | When using 'default' authentication, exclude managed identity. Useful during local development when managed identity is not available. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">managed_identity_client_id</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Client ID for user-assigned managed identity. Leave empty to use system-assigned managed identity. Only used when authentication_method is 'managed_identity'. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">tenant_id</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Azure tenant (directory) ID. Required for service_principal authentication. Find this in Azure Portal > Microsoft Entra ID > Overview. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">database_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">database_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">emit_semantic_model</span></div> <div className="type-name-line"><span className="type-name">EmitSemanticModelConfig</span></div> |   |
| <div className="path-line"><span className="path-prefix">emit_semantic_model.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Also emit a semantic model for the catalog: tables become semantic model datasets, visible columns are annotated as dimensions, and measures are emitted as metrics. The cube dataset and its direct upstream lineage are always emitted. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">emit_semantic_model.</span><span className="path-main">ingest_hidden_metrics</span></div> <div className="type-name-line"><span className="type-name">IngestHiddenMetricsConfig</span></div> |   |
| <div className="path-line"><span className="path-prefix">emit_semantic_model.ingest_hidden_metrics.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Ingest measures marked hidden, and measures on a hidden table, as metrics. Hidden measures are skipped otherwise. They still appear as schema fields on their table. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">emit_semantic_model.ingest_hidden_metrics.</span><span className="path-main">hidden_metric_tag</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Tag applied to hidden metrics when ``tag_hidden_metrics`` is enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">hidden&#95;metric</span></div> |
| <div className="path-line"><span className="path-prefix">emit_semantic_model.ingest_hidden_metrics.</span><span className="path-main">tag_hidden_metrics</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Tag metrics created from hidden measures. Ignored when ``enabled`` is false. The tag name is ``hidden_metric_tag``. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">server_to_platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of map(str,union), map(str,union)</span></div> |   |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null, union(anyOf), string, null</span></div> | DataHub platform instance name. To generate correct urn for upstream dataset, this should match with platform instance name used in ingestion recipe of other datahub sources. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">default_database</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Database segment prepended to the table name to opt into 3-part ``database.schema.table`` Oracle URNs. Used on three paths: (1) native ``Oracle.Database`` SQL when the connection is a bare TNS alias or descriptor (which carries no database), (2) ODBC hierarchical navigation when the navigation does not itself supply a database node, and (3) ODBC SQL queries (``Odbc.Query``). On the ODBC paths a navigation database wins, then the database segment of a dsn_to_database_schema value (including a one-part value), and only then default_database; without default_database, ODBC URNs carry no database. Set this to match the database segment your Oracle ingestion uses, only when that ingestion emits 3-part ``database.schema.table`` URNs (``add_database_name_to_urn: true``); leave unset for the default 2-part URNs and for EZ-Connect ``host:port/service`` connections. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">default_schema</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Owner/schema applied to unqualified table references inside ``Oracle.Database(…, Query="…")`` inline native SQL, so they resolve to your ingested Oracle datasets. Also used for ODBC SQL queries (``Odbc.Query``) when dsn_to_database_schema gives the DSN no schema. Not used by hierarchical navigation. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_to_platform_instance.`key`.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by DataHub platform ingestion source belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">table_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">table_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">stateful_ingestion</span></div> <div className="type-name-line"><span className="type-name">One of StatefulStaleMetadataRemovalConfig, null</span></div> | Stateful ingestion / stale-entity removal configuration. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">fail_safe_threshold</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'. <div className="default-line default-line-with-docs">Default: <span className="default-value">75.0</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">remove_stale_metadata</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |

</div>




#### Schema


The [JSONSchema](https://json-schema.org/) for this configuration is inlined below.


```javascript
{
  "$defs": {
    "AasAuthType": {
      "enum": [
        "service_principal",
        "device_code",
        "interactive",
        "username_password"
      ],
      "title": "AasAuthType",
      "type": "string"
    },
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
    "AzureAuthenticationMethod": {
      "description": "Supported Azure authentication methods.\n\n- DEFAULT: Uses DefaultAzureCredential which auto-detects credentials from\n  environment variables, managed identity, Azure CLI, etc.\n- SERVICE_PRINCIPAL: Uses client ID, client secret, and tenant ID\n- MANAGED_IDENTITY: Uses Azure Managed Identity (system or user-assigned)\n- CLI: Uses Azure CLI credential (requires `az login`)",
      "enum": [
        "default",
        "service_principal",
        "managed_identity",
        "cli"
      ],
      "title": "AzureAuthenticationMethod",
      "type": "string"
    },
    "AzureCredentialConfig": {
      "additionalProperties": false,
      "description": "Unified Azure authentication configuration.\n\nThis class provides a reusable authentication configuration that can be\ncomposed into any Azure connector's configuration. It supports multiple\nauthentication methods and returns a TokenCredential that works with\nany Azure SDK client.\n\nExample usage in a connector config:\n    class MyAzureConnectorConfig(ConfigModel):\n        credential: AzureCredentialConfig = Field(\n            default_factory=AzureCredentialConfig,\n            description=\"Azure authentication configuration\"\n        )\n        subscription_id: str = Field(...)",
      "properties": {
        "authentication_method": {
          "$ref": "#/$defs/AzureAuthenticationMethod",
          "default": "default",
          "description": "Authentication method to use. Options: 'default' (auto-detects from environment), 'service_principal' (client ID + secret + tenant), 'managed_identity' (Azure Managed Identity), 'cli' (Azure CLI credential). Recommended: Use 'default' which tries multiple methods automatically."
        },
        "client_id": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Azure Application (client) ID. Required for service_principal authentication. Find this in Azure Portal > App registrations > Your app > Overview.",
          "title": "Client Id"
        },
        "client_secret": {
          "anyOf": [
            {
              "format": "password",
              "type": "string",
              "writeOnly": true
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Azure client secret. Required for service_principal authentication. Create in Azure Portal > App registrations > Your app > Certificates & secrets.",
          "title": "Client Secret"
        },
        "tenant_id": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Azure tenant (directory) ID. Required for service_principal authentication. Find this in Azure Portal > Microsoft Entra ID > Overview.",
          "title": "Tenant Id"
        },
        "managed_identity_client_id": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Client ID for user-assigned managed identity. Leave empty to use system-assigned managed identity. Only used when authentication_method is 'managed_identity'.",
          "title": "Managed Identity Client Id"
        },
        "exclude_cli_credential": {
          "default": false,
          "description": "When using 'default' authentication, exclude Azure CLI credential. Useful in production to avoid accidentally using developer credentials.",
          "title": "Exclude Cli Credential",
          "type": "boolean"
        },
        "exclude_environment_credential": {
          "default": false,
          "description": "When using 'default' authentication, exclude environment variables. Environment variables checked: AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, AZURE_TENANT_ID.",
          "title": "Exclude Environment Credential",
          "type": "boolean"
        },
        "exclude_managed_identity_credential": {
          "default": false,
          "description": "When using 'default' authentication, exclude managed identity. Useful during local development when managed identity is not available.",
          "title": "Exclude Managed Identity Credential",
          "type": "boolean"
        }
      },
      "title": "AzureCredentialConfig",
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
    "EmitSemanticModelConfig": {
      "additionalProperties": false,
      "properties": {
        "enabled": {
          "default": false,
          "description": "Also emit a semantic model for the catalog: tables become semantic model datasets, visible columns are annotated as dimensions, and measures are emitted as metrics. The cube dataset and its direct upstream lineage are always emitted.",
          "title": "Enabled",
          "type": "boolean"
        },
        "ingest_hidden_metrics": {
          "$ref": "#/$defs/IngestHiddenMetricsConfig",
          "description": "Hidden measures, and measures on hidden tables, as metrics and as cube fields. Only applies when ``enabled`` is true."
        }
      },
      "title": "EmitSemanticModelConfig",
      "type": "object"
    },
    "IngestHiddenMetricsConfig": {
      "additionalProperties": false,
      "properties": {
        "enabled": {
          "default": false,
          "description": "Ingest measures marked hidden, and measures on a hidden table, as metrics. Hidden measures are skipped otherwise. They still appear as schema fields on their table.",
          "title": "Enabled",
          "type": "boolean"
        },
        "tag_hidden_metrics": {
          "default": false,
          "description": "Tag metrics created from hidden measures. Ignored when ``enabled`` is false. The tag name is ``hidden_metric_tag``.",
          "title": "Tag Hidden Metrics",
          "type": "boolean"
        },
        "hidden_metric_tag": {
          "default": "hidden_metric",
          "description": "Tag applied to hidden metrics when ``tag_hidden_metrics`` is enabled.",
          "title": "Hidden Metric Tag",
          "type": "string"
        }
      },
      "title": "IngestHiddenMetricsConfig",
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
    "convert_urns_to_lowercase": {
      "default": false,
      "description": "Lowercase model and table dataset URNs. Set this when those URNs must match another connector that lowercases names, including Power BI lineage (``convert_lineage_urns_to_lowercase`` defaults to true). This value is part of each dataset's URN identity. Changing it after ingestion re-keys every dataset; with stateful ingestion the old-cased URNs are soft-deleted. Pick one value before the first run and leave it unchanged. When true, every dataset URN the run emits is lowercased, upstream lineage included, whatever ``convert_lineage_urns_to_lowercase`` says.",
      "title": "Convert Urns To Lowercase",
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
      "description": "The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details.",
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
      "description": "Stateful ingestion / stale-entity removal configuration."
    },
    "server": {
      "description": "Analysis Services connection string. Either an Azure AS endpoint ``asazure://<region>.asazure.windows.net/<server>`` or a Power BI Premium XMLA endpoint ``powerbi://api.powerbi.com/v1.0/myorg/<workspace>``. Power BI GCC (``api.powerbigov.us``) is accepted, as is a tenant domain or id in place of ``myorg`` for guest access.",
      "title": "Server",
      "type": "string"
    },
    "include_workspace_name_in_dataset_urn": {
      "default": false,
      "description": "Requires ``platform`` aligned to ``powerbi`` (a Power BI Premium XMLA endpoint); rejected otherwise. Prefixes table dataset URNs with the workspace name so they stitch to a Power BI ingestion that also sets ``include_workspace_name_in_dataset_urn``. The workspace GUID variant (Power BI's ``workspace_id_as_urn_part``) is not derivable from the XMLA endpoint, so only the workspace name is used.",
      "title": "Include Workspace Name In Dataset Urn",
      "type": "boolean"
    },
    "credential": {
      "anyOf": [
        {
          "$ref": "#/$defs/AzureCredentialConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Shared Azure credential, as the Azure Data Factory connector takes: 'default' (DefaultAzureCredential), 'service_principal', 'managed_identity' or 'cli'. Use it for scheduled runs inside Azure, where managed or workload identity avoids storing a client secret. When set, leave ``auth_type`` and the top-level ``tenant_id``, ``client_id``, ``client_secret``, ``username`` and ``password`` unset or blank."
    },
    "auth_type": {
      "$ref": "#/$defs/AasAuthType",
      "default": "service_principal",
      "description": "Authentication mode: 'service_principal' (client id/secret), 'device_code', 'interactive', or 'username_password'. 'device_code' and 'interactive' need a person to finish the sign-in at a terminal or browser, so use them only for local CLI runs. 'username_password' uses the resource owner password flow, which azure-identity deprecates and which cannot satisfy MFA or conditional access; it also needs ``tenant_id``. Prefer 'service_principal', or ``credential`` for managed identity, Azure CLI or DefaultAzureCredential. Ignored when ``credential`` is set."
    },
    "tenant_id": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Azure AD tenant (directory) id. Required for service_principal and username_password.",
      "title": "Tenant Id"
    },
    "client_id": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Azure AD application (client) id.",
      "title": "Client Id"
    },
    "client_secret": {
      "anyOf": [
        {
          "format": "password",
          "type": "string",
          "writeOnly": true
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Client secret for the service principal.",
      "title": "Client Secret"
    },
    "username": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Username for the username_password auth mode. The account must not require MFA.",
      "title": "Username"
    },
    "password": {
      "anyOf": [
        {
          "format": "password",
          "type": "string",
          "writeOnly": true
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Password for the username_password auth mode.",
      "title": "Password"
    },
    "verify_ssl": {
      "default": true,
      "description": "Whether to verify SSL certificates when calling the XMLA endpoint.",
      "title": "Verify Ssl",
      "type": "boolean"
    },
    "request_timeout": {
      "default": 60,
      "description": "Per-request timeout in seconds for XMLA calls.",
      "exclusiveMinimum": 0,
      "title": "Request Timeout",
      "type": "integer"
    },
    "database_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex patterns for databases (models/catalogs) to include."
    },
    "table_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex patterns for tables to include."
    },
    "extract_lineage": {
      "default": true,
      "description": "Extract upstream lineage from partition M/Power Query and native SQL.",
      "title": "Extract Lineage",
      "type": "boolean"
    },
    "extract_column_level_lineage": {
      "default": true,
      "description": "Extract column-level lineage (upstream CLL and intra-model DAX dependencies).",
      "title": "Extract Column Level Lineage",
      "type": "boolean"
    },
    "extract_model_definition": {
      "default": true,
      "description": "Attach the full TMSL model definition to the cube dataset, and to the semantic model when emit_semantic_model.enabled is true.",
      "title": "Extract Model Definition",
      "type": "boolean"
    },
    "emit_semantic_model": {
      "$ref": "#/$defs/EmitSemanticModelConfig",
      "description": "Semantic model, dimension, and metric output. See ``EmitSemanticModelConfig``."
    },
    "extract_roles": {
      "default": true,
      "description": "Extract security roles as custom properties.",
      "title": "Extract Roles",
      "type": "boolean"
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
      "description": "Map an upstream server named in a partition's M/Power Query to its DataHub platform instance / env so lineage stitches to the native connector's URNs.",
      "title": "Server To Platform Instance",
      "type": "object"
    },
    "native_query_parsing": {
      "default": true,
      "description": "Parse ``Value.NativeQuery`` native SQL found inside M expressions.",
      "title": "Native Query Parsing",
      "type": "boolean"
    },
    "enable_advance_lineage_sql_construct": {
      "default": true,
      "description": "Use the advanced SQL-construct path when resolving native-query lineage.",
      "title": "Enable Advance Lineage Sql Construct",
      "type": "boolean"
    },
    "convert_lineage_urns_to_lowercase": {
      "default": true,
      "description": "Lowercase upstream dataset URNs to match connectors that lowercase names. Has no effect when ``convert_urns_to_lowercase`` is true, which lowercases every URN.",
      "title": "Convert Lineage Urns To Lowercase",
      "type": "boolean"
    },
    "m_query_parse_timeout": {
      "default": 30,
      "description": "Timeout in seconds for parsing a single M/Power Query expression.",
      "exclusiveMinimum": 0,
      "title": "M Query Parse Timeout",
      "type": "integer"
    },
    "dsn_to_platform_name": {
      "additionalProperties": {
        "type": "string"
      },
      "description": "Map an ODBC DSN to the DataHub platform behind it (e.g. ``{'warehouse': 'databricks'}``). A DSN-only data source connection string names no product, so SQL partitions on it get lineage only when their DSN is mapped here. Also used by M ``Odbc.*`` sources.",
      "title": "Dsn To Platform Name",
      "type": "object"
    },
    "bigquery_external_query_connection_to_platform": {
      "additionalProperties": {
        "$ref": "#/$defs/BigQueryExternalQueryPlatformDetail"
      },
      "description": "Map a BigQuery ``EXTERNAL_QUERY`` connection id (``project.region.connection``) to the external source it federates to, so lineage points at the real upstream table. Needs ``native_query_parsing`` and ``enable_advance_lineage_sql_construct``.",
      "title": "Bigquery External Query Connection To Platform",
      "type": "object"
    }
  },
  "required": [
    "server"
  ],
  "title": "AzureAnalysisServicesConfig",
  "type": "object"
}
```





### Capabilities

#### Lineage

When `extract_lineage` is enabled, the connector parses each table's M/Power Query partition
expression (including `Value.NativeQuery` native SQL) to build upstream table lineage. Use
`server_to_platform_instance` to map the servers named in those expressions to the DataHub platform
instance and environment of the native connector so the URNs line up and entities stitch together.

A legacy query partition stores native SQL against a provider data source instead of M. The
connector detects the source platform from the data source's connection string (driver, provider or
host, such as Databricks, SQL Server or Snowflake), parses the SQL on that platform, and resolves its
platform instance and environment through `server_to_platform_instance`. For Databricks and Trino it
reads `Catalog` and `Schema` (or `Database`) from the connection string and qualifies a bare table as
`catalog.schema.table`; a reference that is already fully qualified is left unchanged. The
connection string itself is not kept, because it can contain a secret.

A connection string that carries only a `DSN` (plus, for example, `Catalog` and `Schema`) names no
product, so the connector cannot tell the platform. Map the DSN with `dsn_to_platform_name`, for
example `dsn_to_platform_name: {my_dsn: databricks}`. Without a mapping, those partitions get no
upstream lineage and the run reports a `SQL partition has no known source platform` warning. The
connector emits the upstream reference and does not create the upstream dataset. A table that has
not been ingested shows as a hidden edge until its own connector creates it.

With `extract_column_level_lineage` enabled, the connector additionally emits intra-model
column-level lineage for DAX measures and calculated columns, derived from
`DISCOVER_CALC_DEPENDENCY`.

#### Cube dataset

The catalog is always a dataset with subtype `Cube`. Its schema lists each visible column and each
measure as `Table.Name`. A column or measure is left off when it, or its table, is marked hidden.
Hidden measures are included when `emit_semantic_model.ingest_hidden_metrics.enabled` is set, which also requires `emit_semantic_model.enabled`. The cube's upstream
lineage points at the physical tables its partitions read, such as Databricks tables, and does not
pass through the model's own table datasets.

#### Semantic model

`emit_semantic_model.enabled` (default false) also emits the catalog as a semantic model entity. Its summary lists the tables, and the active relationships
between them. Each table is a dataset with subtype `Semantic Model Dataset`; its columns and
measures stay on that dataset as schema fields.

Each measure that is not hidden is also a metric of the semantic model. The metric carries the
DAX expression and is linked to its table. When column-level lineage is enabled, it is also
linked to the other tables its DAX reads. `emit_semantic_model.ingest_hidden_metrics.enabled` (default false) also
emits measures that are hidden, or that sit on a hidden table. With
`emit_semantic_model.ingest_hidden_metrics.tag_hidden_metrics`, those metrics get the tag named by
`emit_semantic_model.ingest_hidden_metrics.hidden_metric_tag` (default `hidden_metric`). Visible metrics are not
tagged. A column that is not hidden, and whose table is not hidden, is a dimension of the
model. A date/time column is flagged as a time dimension. Metric
ids are the measure names, with characters that are reserved in URNs (such as `,`, `(`, `)` and
`%`) percent-encoded, so distinct measure names keep distinct URNs and a raw percent sign never
breaks the metrics page. The measure's display name is kept on the metric. DAX is recorded with the
`OTHER` expression dialect, as the semantic model has no DAX dialect. A table excluded by
`table_pattern` is left off the model, and a relationship that names it is not emitted. Inactive
relationships are not emitted. The TMSL
definition, when `extract_model_definition` is enabled, is the semantic model's native definition.

#### Power BI URN alignment

Set `platform: powerbi` (requires `server` to be a Power BI Premium `powerbi://` endpoint) to make the
table URNs mirror the Power BI connector's table naming (`<dataset>.<table>`). An AAS-backed Power BI
semantic model then enriches the tables the Power BI connector creates instead of appearing as a
separate platform.

In this mode the table datasets belong to the Power BI connector, and the two connectors complement
each other instead of overwriting each other:

- The Power BI connector writes each table's name, description, schema, subtypes, view definition,
  custom properties, container, status and upstream lineage as whole aspects on every run, so this
  connector writes none of them. Power BI derives the same M-Query lineage from the same model.
  Run the Power BI connector to create the tables.
- This connector adds only what the Power BI connector never writes: the semantic model membership
  and dimension aspects, when `emit_semantic_model.enabled` is set.
- These work units are not primary, so stale-entity removal in this connector never soft-deletes a
  Power BI table.

The server and model containers, the cube dataset and the semantic model are still emitted in full,
under the `powerbi` platform.

`convert_urns_to_lowercase` lowercases the semantic model id and the table dataset names inside their URNs. It defaults to false, so a model keeps the catalog casing Analysis Services returns. Power BI lineage lowercases upstream dataset URNs by default, so set `convert_urns_to_lowercase: true` here when the table URNs must match that lineage. The displayed names are unchanged. Do not change this after the first ingestion: it re-keys every dataset and the semantic model.

### Limitations

- Only tabular models are supported. Multidimensional (MDX) cubes are out of scope.
- Security role descriptions are surfaced as model custom properties; row-level security filters are not ingested.
- `username_password` cannot complete MFA or conditional-access prompts.
- `device_code` and `interactive` need a person to finish the sign-in, so they work only for local
  CLI runs, not on a managed executor.
- With `platform: powerbi`, table names, descriptions, schemas, custom properties and lineage come
  from the Power BI connector.

### Troubleshooting

#### Authentication failures

Confirm the identity is in a model role with the Administrator permission (or is a server
administrator) and that the endpoint
region and cloud suffix in `server` match the cloud the identity lives in. For service principals,
verify `tenant_id`, `client_id`, and `client_secret` are all set. For `username_password`, set
`tenant_id` and check that MFA and conditional access do not apply to the account. A guest user on
Power BI must name the home tenant in place of `myorg`.

#### SQL partitions without lineage

A `SQL partition has no known source platform` warning means the data source's connection string
names no product, usually because it only carries a `DSN`. Add the DSN to `dsn_to_platform_name`.

#### Metadata view failures

If the tables, columns, measures or partitions view fails, or returns a row that fails validation,
the source skips that model and reports a failure. If another view fails (model, relationships,
roles, data sources, calculation dependencies) or the model definition cannot be read, the model is
still ingested, but the aspects that view feeds are not written. For example, a failed relationships
read leaves each table's schema as the last complete run wrote it, so its foreign keys stay. The
`aspects_withheld_after_partial_read` counter in the ingestion report shows how many aspects were
held back.


### Code Coordinates
- Class Name: `datahub.ingestion.source.azure_analysis_services.source.AzureAnalysisServicesSource`
- Browse on [GitHub](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/azure_analysis_services/source.py)


:::tip Questions?

If you've got any questions on configuring ingestion for Azure Analysis Services, feel free to ping us on [our Slack](https://datahub.com/slack).
:::



:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-ingestion](https://github.com/datahub-project/datahub/tree/master/metadata-ingestion) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
