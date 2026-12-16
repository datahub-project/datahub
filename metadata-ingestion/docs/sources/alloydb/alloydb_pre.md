### Prerequisites

#### Connectivity

The source connects to one AlloyDB instance per recipe. The simplest route is the [AlloyDB Auth Proxy](https://cloud.google.com/alloydb/docs/auth-proxy/overview), run next to the ingestion and pointed at the instance; the recipe then connects to the proxy's local port. Add `--public-ip` when the instance is reached over its public IP, and `--auto-iam-authn` to log in as an IAM database user without a password.

#### Permissions

Metadata comes from the PostgreSQL system catalogs, which are not filtered by table privileges. A login with `CONNECT` on each database is enough to extract every schema, table, view and column; it needs no `SELECT` on tables and no `USAGE` on schemas. Use `schema_pattern`, `table_pattern` and `database_pattern` to limit what is catalogued, not grants.

```sql
CREATE ROLE datahub LOGIN PASSWORD '<password>';
GRANT CONNECT ON DATABASE <database> TO datahub;  -- once per database
```

Profiling, usage and query-based lineage need more (`SELECT` on tables, `pg_read_all_stats`); see the [Postgres source](../postgres/README.md).

#### Keeping URNs from the Postgres source

This source emits datasets on the `alloydb` platform. If you already ingest AlloyDB with the `postgres` source, or emit lineage to `postgres` URNs for it, switching changes every URN. To keep them, stay on `type: postgres` and copy this source's default `database_pattern`, `schema_pattern` and `table_pattern` into that recipe.
