### Capabilities

#### Usage statistics

The module reads finished `SELECT` queries from `completed_queries` and aggregates the tables and columns listed in each query's `accessed_metadata` into dataset usage statistics (top queries, per-user and per-column counts) for the catalog set in `database`. Users without an email address get `@<email_domain>` appended.

#### Query history and lineage

With `include_query_history: true`, the module also reads finished statements of the types in `query_history_query_types` (`SELECT`, `INSERT`, `MERGE`, `UPDATE` and `DELETE` by default; `INSERT` also covers `CREATE TABLE AS`) whose `end_time` falls within the `start_time`/`end_time` window, so a long statement that spans two runs is read once. Each statement is parsed with the session catalog and schema it ran with, so unqualified table names resolve the way Trino resolved them. The module emits:

- a Query entity for each distinct statement, with its users and run times
- query usage statistics, which surface popular queries on each dataset
- table- and column-level lineage from `INSERT`, `CREATE TABLE AS` and `MERGE` statements, when `include_query_lineage` is enabled (default). Lineage is written as a patch, so it adds to the connector lineage that the `trino` module writes on the same datasets instead of replacing it. Set `incremental_lineage: true` in the `trino` module recipe as well (see Limitations).
- operation aspects for written tables, when `include_operations` is enabled

Dataset usage statistics keep coming from `accessed_metadata` only, so enabling query history does not double-count usage. Query entities and dataset usage statistics use the same user URNs. Dataset URNs match those of the `trino` module (platform `trino`, `<catalog>.<schema>.<table>`, same `platform_instance` and `env`).

By default, only statements that read or write a table in the catalog set in `database` are kept. Set `query_history_catalog_pattern` to cover other catalogs, for example:

```yaml
include_query_history: true
query_history_catalog_pattern:
  allow:
    - "hive"
    - "iceberg"
```

### Limitations

- Only `FINISHED` statements are read; failed and cancelled queries are ignored.
- Column-level lineage needs the schemas of the tables involved, which the module loads from DataHub as it parses each statement. Ingest them with the `trino` module first and run this module with a DataHub connection (for example the `datahub-rest` sink, or `datahub_api`); without one, you get table-level lineage only.
- Statements that the SQL parser cannot handle produce no lineage; they are counted in the ingestion report.
- Rows without a user are skipped, as in the usage statistics, and counted in the ingestion report.
- Because query lineage is written as a patch, an upstream that a later statement no longer reads is not removed automatically.
- By default the `trino` module re-states `upstreamLineage` on each run (it writes the connector lineage to Hive, Iceberg and other connectors as a full aspect). Each `trino` run then removes the query-derived upstreams until this module runs again. To keep both, set `incremental_lineage: true` in the `trino` module recipe, which makes it write its lineage as a patch too:

  ```yaml
  source:
    type: trino
    config:
      # ...
      incremental_lineage: true
  ```

- SEP keeps `completed_queries` rows until its data retention setting (`insights.data-retention.max-age`) removes them, so the time window can only reach back as far as SEP retained the rows.

### Troubleshooting

- **No usage or queries**: check that `insights.persistence-enabled` is set on the SEP coordinator and that `SELECT * FROM <audit_catalog>.<audit_schema>.completed_queries LIMIT 1` works as the ingestion user.
- **Query history is truncated**: the report warns when the time window holds more rows than `max_query_history_rows`; only the newest rows are read. Raise the limit or shorten the time window.
- **Lineage points at the wrong datasets**: make sure `platform_instance` and `env` match the `trino` module recipe.
