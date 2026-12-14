### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Example Queries File

```json
{"query": "SELECT x FROM my_table", "timestamp": 1689232738.051, "user": "user_a", "downstream_tables": [], "upstream_tables": ["my_database.my_schema.my_table"]}
{"query": "INSERT INTO my_table VALUES (1, 'a')", "timestamp": 1689232737.669, "user": "user_b", "downstream_tables": ["my_database.my_schema.my_table"], "upstream_tables": []}
```

**Note:** This uses newline-delimited JSON format (NDJSON), where each line is a separate JSON object.

#### Query File Format

The source expects newline-delimited JSON (NDJSON), with one query object per line. Common fields:

- `query` (required): SQL text to parse
- `timestamp` (optional): query execution timestamp
- `user` (optional): actor used for usage attribution
- `session_id` (optional): session key used to resolve temporary tables across related queries
- `default_db` / `default_schema` (optional): per-record defaults for resolving unqualified table names. They override the source-level `default_db` / `default_schema`, so a single run can mix records from different databases. Blank values fall back to the source-level defaults.
- `downstream_tables` / `upstream_tables` (optional): explicit lineage hints; when both are provided, SQL parsing is bypassed and the lineage is used directly

#### Reading Queries from Elasticsearch / OpenSearch

Instead of a file, the source can read query records directly from an Elasticsearch or OpenSearch index via `query_source`. This is useful when executed SQL is shipped to a search cluster (for example, database audit logs forwarded to Elasticsearch) rather than kept in a file. Exactly one of `query_file` and `query_source` must be set.

```yaml
source:
  type: sql-queries
  config:
    platform: mariadb
    query_source:
      type: elasticsearch
      index: audit-*
      connection:
        host: https://es.internal:9200
        username: "${ES_USER}"
        password: "${ES_PASSWORD}"
        use_ssl: true
        verify_certs: true
      # Map Elasticsearch document fields to query-record fields. Dotted paths
      # are supported for nested documents.
      field_mappings:
        query: object
        timestamp: "@timestamp"
        user: username
        session_id: connectionid
        default_schema: database
      email_domain: example.com # bare usernames become <user>@example.com
      unescape_sql: true # undo backslash-escaped quotes stored by audit logs
      # Elasticsearch query DSL added to the read. This backend has no time
      # window of its own, so bound the range here.
      query_filter:
        range:
          "@timestamp":
            gte: "now-30d"
```

Notes:

- `connection` takes the same settings as the `elasticsearch` source, so username/password, API key, mutual TLS and AWS IAM (SigV4) authentication through `connection.aws_config` are all available. `connection.aws_config` is separate from the top-level `aws_config`, which is only used to read an `s3://` `query_file`.
- Every run reads every matching document. Use `query_filter` to limit the time range, for example to the period since the previous run.
- Documents whose mapped `query` field is empty or absent are skipped, so an index that mixes query records with non-query events (such as connect/disconnect audit entries) can be read directly without a filter. If no document has a value there, the run fails, because that almost always means `field_mappings.query` names the wrong field. A mapped optional field that no document has is reported as a warning. On an index where most documents are not queries, add a `query_filter` that selects the query events to cut the volume read.
- When a `timestamp` field is mapped, records are read in ascending timestamp order so session temporary-table lineage resolves correctly. The field is read from `_source` and also used to sort, so it must be mapped as `date` (or `keyword`) in the index; Elasticsearch cannot sort on a `text` field.
- Requests time out after `request_timeout_seconds` (60 by default). A failed connection is retried `max_retries` times; a timeout or a 502/503/504 response is not retried, because the scroll may already have advanced and a resend could skip a page. The run reports the failure and stops without emitting lineage, so a partial read never replaces fuller lineage.

#### Reading Queries from a SQL Table

If query records are kept in a database table, such as a MySQL/MariaDB audit log or a query history table, the source can read them with `query_source.type: sql_table`. It runs one SELECT through SQLAlchemy and maps the result columns onto query-record fields.

```yaml
source:
  type: sql-queries
  config:
    platform: mysql
    query_source:
      type: sql_table
      connection:
        scheme: mysql+pymysql
        host_port: audit-db.internal:3306
        database: audit
        username: "${AUDIT_DB_USER}"
        password: "${AUDIT_DB_PASSWORD}"
      # One row per query record, oldest first. Bound the time range here.
      query: >-
        SELECT event_time, thread_id, argument,
          SUBSTRING_INDEX(user_host, '[', 1) AS user_name
        FROM mysql.general_log
        WHERE command_type = 'Query'
          AND event_time >= NOW() - INTERVAL 1 DAY
        ORDER BY event_time
      field_mappings:
        query: argument
        timestamp: event_time
        user: user_name
        session_id: thread_id
      email_domain: example.com
```

Notes:

- The `query` is executed as written. Connect with a dedicated read-only account that can only read the audit table; the database grants are the authorization boundary, not this connector.
- `connection` always needs `scheme` and `host_port`. Set `sqlalchemy_uri` as well to replace the URL built from the individual fields. Install the driver for your database alongside the `sql-queries` extra.
- The query is read through a server-side cursor that stays open while records are processed. On MySQL a long run can exceed `net_write_timeout`; raise it for the session, for example with `connection.options.connect_args.init_command: "SET SESSION net_write_timeout=600"`, or narrow the query's time range.
- Every run executes the same `query`, so put the time range in its `WHERE` clause. `ORDER BY` the timestamp column so session temporary-table lineage resolves correctly.
- Column names in `field_mappings` are matched exactly, then case-insensitively, since databases differ in how they case unquoted names. A mapped column the query doesn't return fails the run and lists the columns it did return.
- `general_log.user_host` holds values like `app[app] @ host [10.0.0.1]`, so the example keeps only the account name; mapping `user_host` directly would make one user per host.
- Binary columns (such as `BLOB` SQL text) are decoded as UTF-8. Timestamps without a time zone are read as UTC, so convert local-time columns to UTC in the `query`.

#### Incremental Lineage

When stateful ingestion is enabled, lineage extraction can progress incrementally over new query records while preserving historical checkpoints.

#### Temporary Table Support

`session_id` enables correlation of temporary-table creation and downstream usage across query sequences, improving lineage continuity.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
