### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features. Everything the [Postgres source](../postgres/README.md) supports applies here, configured the same way.

### Limitations

- One recipe covers one AlloyDB instance. The source does not discover instances; run a recipe per instance, each with its own `platform_instance`.
- The source has no Google IAM login of its own. Use the AlloyDB Auth Proxy with `--auto-iam-authn` for IAM database users.
- Overriding `schema_pattern`, `table_pattern` or `view_pattern` replaces the AlloyDB defaults. Keep their deny entries in your own pattern, or AlloyDB's system schemas and extension views come back.

### Troubleshooting

- **Hundreds of `google_*`, `pgsnap` or `g_columnar_*` datasets appear.** A pattern override dropped the AlloyDB deny entries; add them back.
- **A recipe that sets only `table_pattern` also filters views.** That is inherited Postgres behavior: `view_pattern` defaults to `table_pattern` when a recipe sets only the latter. Include the extension-view deny entry in `table_pattern`, or set `view_pattern` as well.
- **Connection refused or timeouts.** Check that the Auth Proxy is running for this instance and that the recipe's `host_port` points at the proxy's local port.
