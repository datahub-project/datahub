### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Database and Schema Name Handling

The Fivetran source uses **quoted identifiers** for database and schema names to properly handle special characters and case-sensitive names. This follows Snowflake's quoted identifier convention, which is then transpiled to the target database dialect (Snowflake, BigQuery, or Databricks).

**Important Notes:**

- **Database names** are automatically wrapped in double quotes (e.g., `use database "my-database"`)
- **Schema names** are automatically wrapped in double quotes (e.g., `"my-schema".table_name`)
- This ensures proper handling of database and schema names containing:
  - Hyphens (e.g., `my-database`)
  - Spaces (e.g., `my database`)
  - Special characters (e.g., `my.database`)
  - Case-sensitive names (e.g., `MyDatabase`)

**Migration Impact:**

- If you have database or schema names with special characters, they will now be properly quoted in SQL queries
- This change ensures consistent behavior across all supported destination platforms
- No configuration changes are required - the quoting is handled automatically

**Case Sensitivity Considerations:**

- **Important**: In Snowflake, unquoted identifiers are automatically converted to uppercase when stored and resolved (e.g., `mydatabase` becomes `MYDATABASE`), while double-quoted identifiers preserve the exact case as entered (e.g., `"mydatabase"` stays as `mydatabase`). See [Snowflake's identifier documentation](https://docs.snowflake.com/en/sql-reference/identifiers-syntax#double-quoted-identifiers) for details.
- **Backward Compatibility**: The system automatically handles backward compatibility for valid unquoted identifiers (identifiers containing only letters, numbers, and underscores). These identifiers are automatically uppercased before quoting to match Snowflake's behavior for unquoted identifiers. This means:
  - If your database/schema name is a valid unquoted identifier (e.g., `fivetran_logs`, `MY_SCHEMA`), it will be automatically uppercased to match existing Snowflake objects created without quotes
  - No configuration changes are required for standard identifiers (letters, numbers, underscores only)
- **Recommended**: For best practices and to ensure consistency, maintain the exact case of your database and schema names in your configuration to match what's stored in Snowflake

#### Snowflake destination Configuration Guide

1. If your fivetran platform connector destination is snowflake, you need to provide user details and its role with correct privileges in order to fetch metadata.
2. Snowflake system admin can follow this guide to create a fivetran_datahub role, assign it the required privileges, and assign it to a user by executing the following Snowflake commands from a user with the ACCOUNTADMIN role or MANAGE GRANTS privilege.

```sql
create or replace role fivetran_datahub;

// Grant access to a warehouse to run queries to view metadata
grant operate, usage on warehouse "<your-warehouse>" to role fivetran_datahub;

// Grant access to view database and schema in which your log and metadata tables exist
// Note: Database and schema names are automatically quoted, so use quoted identifiers if your names contain special characters
grant usage on DATABASE "<fivetran-log-database>" to role fivetran_datahub;
grant usage on SCHEMA "<fivetran-log-database>"."<fivetran-log-schema>" to role fivetran_datahub;

// Grant access to execute select query on schema in which your log and metadata tables exist
grant select on all tables in SCHEMA "<fivetran-log-database>"."<fivetran-log-schema>" to role fivetran_datahub;

// Grant the fivetran_datahub to the snowflake user.
grant role fivetran_datahub to user snowflake_user;
```

#### Bigquery destination Configuration Guide

1. If your fivetran platform connector destination is bigquery, you need to setup a ServiceAccount as per [BigQuery docs](https://cloud.google.com/iam/docs/creating-managing-service-accounts#iam-service-accounts-create-console) and select BigQuery Data Viewer and BigQuery Job User IAM roles.
2. Create and Download a service account JSON keyfile and provide bigquery connection credential in bigquery destination config.

#### Databricks destination Configuration Guide

1. Get your Databricks instance's [workspace url](https://docs.databricks.com/workspace/workspace-details.html#workspace-instance-names-urls-and-ids)
2. Create a [Databricks Service Principal](https://docs.databricks.com/administration-guide/users-groups/service-principals.html#what-is-a-service-principal)
   1. You can skip this step and use your own account to get things running quickly, but we strongly recommend creating a dedicated service principal for production use.
3. Generate a Databricks Personal Access token following the following guides:
   1. [Service Principals](https://docs.databricks.com/administration-guide/users-groups/service-principals.html#personal-access-tokens)
   2. [Personal Access Tokens](https://docs.databricks.com/dev-tools/auth.html#databricks-personal-access-tokens)
4. Provision your service account, to ingest your workspace's metadata and lineage, your service principal must have all of the following:
   1. One of: metastore admin role, ownership of, or `USE CATALOG` privilege on any catalogs you want to ingest
   2. One of: metastore admin role, ownership of, or `USE SCHEMA` privilege on any schemas you want to ingest
   3. Ownership of or `SELECT` privilege on any tables and views you want to ingest
   4. [Ownership documentation](https://docs.databricks.com/data-governance/unity-catalog/manage-privileges/ownership.html)
   5. [Privileges documentation](https://docs.databricks.com/data-governance/unity-catalog/manage-privileges/privileges.html)
5. Check the starter recipe below and replace `workspace_url` and `token` with your information from the previous steps.

#### Working with Platform Instances

If you have multiple instances of source/destination systems that are referred in your `fivetran` setup, you'd need to configure platform instance for these systems in `fivetran` recipe to generate correct lineage edges. Refer the document [Working with Platform Instances](https://docs.datahub.com/docs/platform-instances) to understand more about this.

While configuring the platform instance for source system you need to provide connector id as key and for destination system provide destination id as key.
When creating the connection details in the fivetran UI make a note of the destination Group ID of the service account, as that will need to be used in the `destination_to_platform_instance` configuration.
I.e:

<p align="center">
  <img width="70%"  src="https://github.com/datahub-project/static-assets/raw/main/imgs/integrations/bigquery/bq-connection-id.png"/>
</p>

In this case the configuration would be something like:

```yaml
destination_to_platform_instance:
  greyish_positive: <--- this comes from bigquery destination - see screenshot
    database: <big query project ID>
    env: PROD
```

##### Example - Multiple Postgres Source Connectors each reading from different postgres instance

```yml
# Map of connector source to platform instance
sources_to_platform_instance:
  postgres_connector_id1:
    platform_instance: cloud_postgres_instance
    env: PROD

  postgres_connector_id2:
    platform_instance: local_postgres_instance
    env: DEV
```

##### Example - Multiple Snowflake Destinations each writing to different snowflake instance

```yml
# Map of destination to platform instance
destination_to_platform_instance:
  snowflake_destination_id1:
    platform_instance: prod_snowflake_instance
    env: PROD

  snowflake_destination_id2:
    platform_instance: dev_snowflake_instance
    env: PROD
```

#### Probe support

`datahub recipe probe` answers "what is in this Fivetran account, and what would my recipe pick up?" before a run. It reads from the same place ingestion does, which is chosen by `log_source`. In `log_database` mode that is the Fivetran log in your warehouse. In `rest_api` mode it is the Fivetran REST API, with the log used for lineage and sync history when `fivetran_log_config` is also set.

```shell
datahub recipe probe methods --recipe fivetran.yml
datahub recipe probe run destinations --recipe fivetran.yml
datahub recipe probe run connectors --recipe fivetran.yml --destination <destination_id>
datahub recipe probe run connector_tables --recipe fivetran.yml --connector <connector_id or name>
datahub recipe probe run sync_history --recipe fivetran.yml --connector <connector_id or name>
datahub recipe probe filter --recipe fivetran.yml --kind Connector --parent <destination_id> --name <name>
```

Listings include connectors your patterns would drop, so `probe filter` can explain why. `--parent` judges `destination_patterns` as well as `connector_patterns`.

In `rest_api` mode, ingestion keeps a connector when `connector_patterns` allows **either** its connector ID **or** its name. Save the listing with `probe run connectors --report-to out.json` and judge it with `probe filter --kind Connector --from-run out.json`, which passes each connector's `connector_id` alongside its name. With names alone the verdict covers the name only, and says so.

In `log_database` mode, a connector whose log row has no `destination_id` is judged excluded as `null_destination_id`: ingestion stops the run on it unless `connector_patterns` drops it first.

The probe returns metadata only: IDs, names, flags, table and column names, and run status. It never returns user emails or sync message text. It offers no raw SQL or REST passthrough, because the Fivetran log tables are ordinary warehouse tables that hold user emails and run messages, not a catalog.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

#### Supported Destinations

Works only for:

- Snowflake destination
- Bigquery destination
- Databricks destination

#### Ingestion Limits

To prevent excessive data ingestion, the following configurable limits apply per connector. They apply equally in `log_database` and `rest_api` modes:

- **Sync History**: `max_jobs_per_connector` (default: 500)
- **Table Lineage**: `max_table_lineage_per_connector` (default: 120)
- **Column Lineage**: `max_column_lineage_per_connector` (default: 1000)

Set them at the top of the source config:

```yaml
source:
  type: fivetran
  config:
    max_jobs_per_connector: 1000 # Increase sync history limit
    max_table_lineage_per_connector: 500 # Increase table lineage limit
    max_column_lineage_per_connector: 5000 # Increase column lineage limit
    fivetran_log_config:
      # ... destination config ...
```

For backward compatibility, the same fields are still accepted under `fivetran_log_config` (with a deprecation warning); top-level placement wins on conflict.

The limits keep warehouse cost and ingestion time bounded, so they are not raised automatically. What happens when a connector exceeds a lineage limit depends on where its lineage is read from.

**Lineage read from the Fivetran log** (`log_database` mode, or `rest_api` mode with a `fivetran_log_config` block, for connectors the log covers):

- The limits count distinct table pairs and distinct column pairs, and keep the most recent ones per connector.
- The ingestion report shows one warning per truncated connector, `Fivetran connector table lineage truncated` or `Fivetran connector column lineage truncated`. The warning names the connector and gives the number of pairs in the log, how many the query kept and how many it dropped, the setting to raise, and the value that would keep them all.
- The `num_table_lineage_entries_dropped_by_limit` and `num_column_lineage_entries_dropped_by_limit` report counters hold the dropped pairs across connectors.
- The column lineage limit counts all of a connector's column pairs together, so tables whose lineage was created earlier can lose all of their column lineage. Those tables still get table-level lineage, but their column lineage is emitted empty, which replaces any column lineage an earlier run published for them. Column pairs are emitted only for table pairs that also fit `max_table_lineage_per_connector`; when both limits truncate a connector, the column warning says so. If you need complete column lineage, raise `max_column_lineage_per_connector` to at least the total in the warning, and `max_table_lineage_per_connector` too if it was hit.

**Lineage read from the Fivetran REST API** (`rest_api` mode, for connectors without lineage in a log): tables and columns are taken in schema order until a limit is reached, not newest first. The report shows the same warning titles, without counts, and these connectors don't add to the counters above.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
