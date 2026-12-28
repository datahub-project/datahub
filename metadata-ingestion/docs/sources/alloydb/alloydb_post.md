### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features. Everything the [Postgres source](postgres.md) supports applies here, configured the same way.

### Limitations

- This source is Alpha. It has been run against one AlloyDB instance (PostgreSQL 16) through the AlloyDB Auth Proxy, covering databases, schemas, tables, views, columns, view lineage, the default deny lists, a `CONNECT`-only login and an IAM login with `--auto-iam-authn`. Profiling, query lineage and usage from `pg_stat_statements`, and stateful deletion come from the Postgres source and have not yet been tested on AlloyDB.
- One recipe covers one AlloyDB instance. The source does not discover instances; run a recipe per instance, each with its own `platform_instance`.
- The source has no Google IAM login of its own. Use the AlloyDB Auth Proxy with `--auto-iam-authn` for IAM database users.
- Overriding `schema_pattern`, `table_pattern` or `view_pattern` replaces the AlloyDB defaults. Keep their deny entries in your own pattern, or AlloyDB's system schemas and extension views come back.

### Troubleshooting

- **`google_ml`, `google_columnar_engine`, `pgsnap` or `g_columnar_*` datasets appear.** A pattern override dropped the AlloyDB deny entries; add them back. Other `google_*` schemas, such as `google_ads` from an ELT tool, are user data and are ingested on purpose.
- **A schema of your own named `ai` is missing.** The default `schema_pattern` denies `ai` because AlloyDB's ML integration (`google_ml_integration`) creates a schema of that name. To ingest your own `ai` schema, set `schema_pattern` without the `^ai$` entry, keeping the others.
- **A recipe that sets only `table_pattern` also filters views.** That is inherited Postgres behavior: `view_pattern` defaults to `table_pattern` when a recipe sets only the latter. Include the extension-view deny entry in `table_pattern`, or set `view_pattern` as well.
- **Connection refused or timeouts.** Check that the Auth Proxy is running for this instance and that the recipe's `host_port` points at the proxy's local port.
