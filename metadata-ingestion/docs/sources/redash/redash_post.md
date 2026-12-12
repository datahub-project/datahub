### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Chart lineage

The integration can use an SQL parser to try to parse the tables the chart depends on. This parsing is disabled by default,
but can be enabled by setting `parse_table_names_from_sql: true`. The parser is based on the [`sqlglot`](https://pypi.org/project/sqlglot/) package.

#### Ingesting multiple Redash instances

Dashboard and chart URNs are built from Redash's numeric IDs, so two Redash instances can produce the same URN for different objects. When ingesting more than one Redash instance, set a distinct `platform_instance` in each ingestion recipe. The platform instance is prefixed to the IDs (for example `urn:li:dashboard:(redash,my_instance.1)`), and each dashboard and chart is linked to that platform instance.

Setting `platform_instance` on an ingestion recipe that has already run changes the URNs of its dashboards and charts, so the entities ingested before the change are not updated in place. If stateful ingestion is enabled on that recipe, the first run after setting `platform_instance` can trip the default `stateful_ingestion.fail_safe_threshold` (75%); raise `fail_safe_threshold` or set `ignore_old_state: true` for that run, or migrate existing metadata with `datahub migrate dataplatform2instance`.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
