### Overview

The `alloydb` module ingests metadata from AlloyDB for PostgreSQL through the Postgres source, with AlloyDB's system databases, schemas and extension views excluded by default. Datasets use the `postgres` platform.

### Prerequisites

#### Connectivity

The source connects to one AlloyDB instance per recipe. The simplest route is the [AlloyDB Auth Proxy](https://cloud.google.com/alloydb/docs/auth-proxy/overview), run next to the ingestion and pointed at the instance; the recipe then connects to the proxy's local port. Add `--public-ip` when the instance is reached over its public IP, and `--auto-iam-authn` to log in as an IAM database user without a password.

#### Permissions

Metadata comes from the PostgreSQL system catalogs, which are not filtered by table privileges. A login with `CONNECT` on each database is enough to extract every schema, table, view and column; it needs no `SELECT` on tables and no `USAGE` on schemas. Use `schema_pattern`, `table_pattern` and `database_pattern` to limit what is catalogued, not grants.

```sql
CREATE ROLE datahub LOGIN PASSWORD '<password>';
GRANT CONNECT ON DATABASE <database> TO datahub;  -- once per database
```

Profiling needs `SELECT` on the tables it profiles.

#### Query-based lineage and usage (optional)

`include_query_lineage` and `include_usage_statistics` read `pg_stat_statements`. On AlloyDB the setup is shorter than on self-managed PostgreSQL:

- Every AlloyDB version (PostgreSQL 14 and later) meets the PostgreSQL 13 requirement of the [Postgres source](postgres.md).
- `pg_stat_statements` is available on every instance. AlloyDB manages `shared_preload_libraries` itself, so there is no configuration file to edit and no restart.

Create the extension in each database you want query lineage for, as a member of `alloydbsuperuser` (by default, the `postgres` user), and let the DataHub login read the statistics:

```sql
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;  -- once per database
GRANT pg_read_all_stats TO datahub;
```

To keep more queries, or to track statements inside functions, set the `pg_stat_statements.max` and `pg_stat_statements.track` [database flags](https://cloud.google.com/alloydb/docs/reference/database-flags) on the instance. Changing `pg_stat_statements.max` restarts the instance.
