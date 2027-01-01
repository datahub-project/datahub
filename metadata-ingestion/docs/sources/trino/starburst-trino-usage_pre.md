### Overview

The `starburst-trino-usage` module reads the query history that Starburst Enterprise (SEP) records in its backend service database (called the query logger in older SEP releases) and turns it into dataset usage statistics for the Trino datasets ingested by the `trino` module.

When you enable `include_query_history`, the module also emits a [Query](../../metamodel/entities/query.md) entity for each distinct statement, query usage statistics (popular queries), and table- and column-level lineage parsed from `INSERT`, `CREATE TABLE AS` and `MERGE` statements.

### Prerequisites

#### Enable SEP query history

The module reads the `completed_queries` table that SEP writes for every query. Enable it on the coordinator with `insights.persistence-enabled=true` and point `insights.jdbc.url`, `insights.jdbc.user` and `insights.jdbc.password` at the backend database (PostgreSQL, or MySQL with `sql_mode=ANSI`). See [Backend service](https://docs.starburst.io/latest/admin/backend-service.html) in the Starburst documentation.

#### Expose the backend database as a catalog

The module queries `completed_queries` through Trino, so create a catalog over the backend database with the PostgreSQL (or MySQL) connector, using the same JDBC connection details. For example, `etc/catalog/sepbackendservice.properties`:

```properties
connector.name=postgresql
connection-url=jdbc:postgresql://backend-db.example.com:5432/sep_backend
connection-user=datahub_reader
connection-password=<password>
```

Set `audit_catalog` to that catalog's name and `audit_schema` to the schema that holds `completed_queries` (`public` by default). To read the query history from a different location, set `query_log_catalog` and `query_log_schema`.

#### Permissions

The Trino user in the ingestion recipe needs `SELECT` on `<audit_catalog>.<audit_schema>.completed_queries`.
