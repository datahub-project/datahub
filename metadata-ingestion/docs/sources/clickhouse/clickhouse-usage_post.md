### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Usage Extraction Scope

The `clickhouse-usage` module focuses on usage extraction from query logs. Use it when you only need usage telemetry without full schema/lineage extraction from the main `clickhouse` module.

#### Repeated Queries

Query-log rows that share a `normalized_query_hash` are the same statement with different literal values. The module parses each such statement once and counts its executions per user and time bucket, so the usage counts are the same as when every row is parsed. In the top queries of a dataset the statement appears once, with the total count and the literal values of one of its executions.

The hash does not distinguish table names that ClickHouse normalizes away: a dictionary named in a string literal, as in `dictGet('my_db.my_dict', ...)`, or an identifier with three or more digits, as in `my_db.events_20240101`. Rows that differ in such names are counted as different statements.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
