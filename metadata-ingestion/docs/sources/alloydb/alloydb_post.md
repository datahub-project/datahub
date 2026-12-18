### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features. Everything the [Postgres source](postgres.md) supports applies here, configured the same way.

### Lineage from other tools

Other DataHub sources link to these datasets only when they build their URNs on the `alloydb` platform. Most see AlloyDB as a plain Postgres connection and use `postgres` unless told otherwise. Set the platform to `alloydb` in the option below. Where the option also takes `platform_instance` and `env`, use the same values as this recipe. AlloyDB tables are named `database.schema.table`, so also set the option's database field (for example `default_database` for Power BI, `default_db` for Looker) when the tool's SQL does not name the database; otherwise the URN misses the database part and matches no AlloyDB table.

| Source                                                | Option                                                                                                                                               |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Hex](hex.md)                                         | Automatic for Hex's AlloyDB connection type. For a connection Hex reports as Postgres, `connection_platform_map.<id>.platform`                       |
| [Power BI](powerbi.md)                                | `bigquery_external_query_connection_to_platform.<connection>.platform`. Only BigQuery `EXTERNAL_QUERY` federation, not direct PostgreSQL connections |
| [Azure Analysis Services](azure-analysis-services.md) | `bigquery_external_query_connection_to_platform.<connection>.platform`                                                                               |
| [Looker](looker.md) (LookML)                          | `connection_to_platform_map.<connection>.platform`                                                                                                   |
| [dbt](dbt.md)                                         | `target_platform`                                                                                                                                    |
| [SQLMesh](sqlmesh.md)                                 | `target_platform`, or `gateway_overrides.<gateway>.target_platform` per gateway                                                                      |
| [Fivetran](fivetran.md)                               | `sources_to_platform_instance.<connector id>.platform`, or `destination_to_platform_instance.<destination id>.platform`                              |
| [Airbyte](airbyte.md)                                 | `sources_to_platform_instance.<source id>.platform`, or `destinations_to_platform_instance.<destination id>.platform`                                |
| [Hightouch](hightouch.md)                             | `sources_to_platform_instance.<source id>.platform`, or `destination_to_platform_instance.<destination id>.platform`                                 |
| [Grafana](grafana.md)                                 | `connection_to_platform_map.<datasource>.platform`                                                                                                   |
| [Qlik Sense](qlik-sense.md)                           | `data_connection_to_platform_instance.<connection>.platform`                                                                                         |
| [ODCS](odcs.md)                                       | `server_overrides` entry with `platform: alloydb`                                                                                                    |
| [Metabase](metabase.md)                               | `engine_platform_map: {postgres: alloydb}`. This maps every Postgres database in Metabase, so use it only when all are AlloyDB                       |

Other sources with a platform mapping option, such as Tableau (`lineage_overrides.platform_override_map`) or Monte Carlo (`connection_to_platform_map`), accept `alloydb` the same way; see that source's page. A source with no such option reports AlloyDB lineage on `postgres` URNs.

### Limitations

- One recipe covers one AlloyDB instance. The source does not discover instances; run a recipe per instance, each with its own `platform_instance`.
- The source has no Google IAM login of its own. Use the AlloyDB Auth Proxy with `--auto-iam-authn` for IAM database users.
- Overriding `schema_pattern`, `table_pattern` or `view_pattern` replaces the AlloyDB defaults. Keep their deny entries in your own pattern, or AlloyDB's system schemas and extension views come back.

### Troubleshooting

- **`google_ml`, `google_columnar_engine`, `pgsnap` or `g_columnar_*` datasets appear.** A pattern override dropped the AlloyDB deny entries; add them back. Other `google_*` schemas, such as `google_ads` from an ELT tool, are user data and are ingested on purpose.
- **A schema of your own named `ai` is missing.** The default `schema_pattern` denies `ai` because AlloyDB's ML integration (`google_ml_integration`) creates a schema of that name. To ingest your own `ai` schema, set `schema_pattern` without the `^ai$` entry, keeping the others.
- **A recipe that sets only `table_pattern` also filters views.** That is inherited Postgres behavior: `view_pattern` defaults to `table_pattern` when a recipe sets only the latter. Include the extension-view deny entry in `table_pattern`, or set `view_pattern` as well.
- **Connection refused or timeouts.** Check that the Auth Proxy is running for this instance and that the recipe's `host_port` points at the proxy's local port.
