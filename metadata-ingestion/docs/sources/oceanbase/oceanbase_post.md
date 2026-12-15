### Capabilities

- Ingests OceanBase tables and views with schema, column comment, and primary key metadata.
- Records each table's partition scheme: the partitioning method, expression, partition count and, for composite partitioning, the subpartition method and expression, as table properties. Columns the partition or subpartition expression refers to are flagged as partitioning keys.
- Supports optional profiling and view lineage extraction when enabled.
- Supports secure connections through TLS client configuration.

#### Partition Details

The partition scheme is read from `information_schema.PARTITIONS`, so it needs no extra privilege beyond seeing the table. For a table partitioned as `PARTITION BY RANGE COLUMNS(created_at)`, the dataset gets these custom properties:

| Property                   | Example value      | Meaning                                                                      |
| -------------------------- | ------------------ | ---------------------------------------------------------------------------- |
| `partition_method`         | `RANGE COLUMNS`    | The partitioning method                                                      |
| `partition_expression`     | `` `created_at` `` | The expression exactly as OceanBase reports it                               |
| `partition_count`          | `12`               | Number of partitions                                                         |
| `subpartition_method`      | `KEY`              | Present only for composite partitioning                                      |
| `subpartition_expression`  | `` `id` ``         | Present only for composite partitioning                                      |
| `total_subpartition_count` | `24`               | Subpartitions across all partitions, present only for composite partitioning |

If the partition query fails, the source reports a warning and carries on without partition information. Tables and columns are still ingested.

#### Migration from MySQL Connector

If you were previously ingesting OceanBase using the MySQL connector, switch to the dedicated OceanBase connector so assets are modeled with the OceanBase platform:

**Configuration changes:**

- Change `type: mysql` -> `type: oceanbase`
- Remove `include_usage_statistics` if you set it; it is not supported for OceanBase

**Important:** Dataset URNs will change from `platform:mysql` to `platform:oceanbase`. This creates new entities in DataHub. Enable stateful ingestion with `remove_stale_metadata: true` to automatically clean up old MySQL-based entities.

### Limitations

- Only MySQL-mode tenants are supported. Oracle-mode tenants are not.
- The `information_schema`, `mysql`, `oceanbase`, `performance_schema`, and `sys` databases are always excluded, whatever `database_pattern` says. Setting `database` to one of them is rejected.
- Usage statistics and query-based lineage are not supported: OceanBase has neither `performance_schema` nor `mysql.general_log`, so `include_usage_statistics` is rejected.
- AWS IAM authentication is not supported; use a username and password.
- Lineage completeness depends on available view definitions and SQL parsing coverage.
- In stored procedures, table references that are qualified with the database name (`my_db.my_table`) can resolve to the wrong dataset in procedure lineage. Unqualified references (`my_table`) resolve to the procedure's own database. The MySQL source shares this behavior. To skip procedures, set `include_stored_procedures: false`.
- Profiling on very large databases or wide tables can increase extraction time. `profile_table_row_limit` and `profile_table_size_limit` use the row and size estimates in `information_schema.TABLES`.

### Troubleshooting

- **Permission errors**: verify the ingestion user has the required metadata grants on all included databases.
- **Connection failures**: validate `host_port`, the database name, and whether the runtime can reach the OceanBase instance. Through OBProxy the `username` must include the tenant (`user@tenant`).
- **No databases found**: you may be connected to a different tenant than you expect, or to the `sys` tenant. Check which tenant the `username` selects.
- **TLS handshake issues**: confirm `ssl_ca`, `ssl_cert`, and `ssl_key` paths and certificate compatibility with the server.
