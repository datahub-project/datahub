---
title: SQL Parsing
---

# The DataHub SQL Parser

Many data platforms are built on top of SQL, which means deeply understanding SQL queries is critical for understanding column-level lineage, usage, and more.

DataHub's SQL parser is built on top of [sqlglot](https://github.com/tobymao/sqlglot) and adds a number of additional features to improve the accuracy of SQL parsing.

In our benchmarks, the DataHub SQL parser generates lineage for 97-99% of queries (lineage coverage; correctness is tested separately) and outperforms other SQL parsers on coverage by a wide margin.

We've published a blog post on some of the technical details of the parser: [Extracting Column-Level Lineage from SQL](https://datahub.com/blog/extracting-column-level-lineage-from-sql/).

## Built-in SQL Parsing Support

If you're using a tool that DataHub already [integrates with](https://docs.datahub.com/integrations), check the documentation for that specific integration.
Most of our integrations, including Snowflake, BigQuery, Redshift, dbt, Looker, PowerBI, Airflow, etc, use the SQL parser to generate column-level lineage and usage statistics.

If you’re using a different database system for which we don’t support column-level lineage out of the box, but you do have a database query log available, the [SQL queries](../generated/ingestion/sources/sql-queries.md) connector can generate column-level lineage and table/column usage statistics from the query log.

## SDK Support

Our SDK provides a [`DataHubGraph.parse_sql_lineage()`](../../python-sdk/clients/graph-client.mdx#datahub.ingestion.graph.client.DataHubGraph.parse_sql_lineage) method for programmatically parsing SQL queries.

The resulting object contains a `sql_parsing_result.debug_info.confidence_score` field, which is a 0-1 value indicating the confidence of the parser.

There are also a number of utilities in the `datahub.sql_parsing` module. The `SqlParsingAggregator` is particularly useful, as it can also resolve lineage across temp tables and table renames/swaps. When several definitions write into the same table, each one gets its own Query.
Note that these utilities are not officially part of the DataHub SDK and hence do not have the same level of stability and support as the rest of the SDK.

## Capabilities

### Supported

- Table-level lineage for `SELECT`, `CREATE`, `INSERT`, `UPDATE`, `DELETE`, and `MERGE` statements
- Column-level lineage for `SELECT` (including `SELECT INTO`), `CREATE VIEW`, `CREATE TABLE AS SELECT` (CTAS), `INSERT`, and `UPDATE` statements
- Subqueries
- CTEs
- `UNION ALL` constructs - will merge lineage across the clauses of the `UNION`
- Several definitions writing into the same table (for example ClickHouse materialized views with `TO`) each keep their own column-level lineage into that table.
- `SELECT *` and similar expressions will automatically be expanded with the table schemas registered in DataHub. This includes support for platform instances.
- Automatic handling for systems where table and column names are case insensitive. Generally requires that `convert_urns_to_lowercase` is enabled when the corresponding table schemas were ingested into DataHub.
  - Specifically, we'll do fuzzy matching against the table names and schemas to resolve the correct URNs. We do not support having multiple tables/columns that only differ in casing.
- For BigQuery, sharded table suffixes will automatically be normalized. For example, `proj.dataset.table_20230616` will be normalized to `proj.dataset.table_yyyymmdd`. This matches the behavior of our BigQuery ingestion connector, and hence will result in lineage linking up correctly.

### Not supported

- Scalar `UDFs` - We will generate lineage pointing at the columns that are inputs to the UDF, but will not be able to understand the UDF itself.
- Table-valued functions, including tabular `UDFs` (e.g. `generate_series()`, ClickHouse `mysql()` / `s3()`). They are skipped: they don't appear as upstreams, and lineage through them to the tables they read isn't captured. Tables passed explicitly as arguments, such as `TABLE x` in BigQuery `ML.PREDICT`, are still captured. For MSSQL, table-valued functions (e.g. `dbo.fn(...)`, `OPENQUERY`, `STRING_SPLIT`) may still show up as upstream datasets named after the function.
- `json_extract` and similar functions
- `UNNEST` - We will do a best-effort job, but cannot reliably generate column-level lineage in the presence of `UNNEST` constructs.
- Structs - We will do a best-effort attempt to resolve struct subfields, but it is not guaranteed. This will only impact column-level lineage.
  - This extends to things like dynamic table unpacking e.g. `SELECT IF (main.id is not null, main, extras).* FROM my_schema.main_users main FULL JOIN my_schema.external_users extras USING (id)` in BigQuery.
- Snowflake's multi-table inserts
- Multi-statement SQL / SQL scripting

### Limitations

- We only support the 20+ SQL dialects supported by the underlying [sqlglot](https://github.com/tobymao/sqlglot) library.
- There's a few SQL syntaxes that we don't support yet, but intend to support in the future.
  - `INSERT INTO (col1_new, col2_new) SELECT col1_old, col2_old FROM ...`. We only support `INSERT INTO` statements that either (1) don't specify a column list, or (2) specify a column list that matches the columns in the `SELECT` clause.
  - `MERGE INTO` statements - Table-level lineage is captured. Column-level lineage is best effort: columns are matched by name, so it is reliable only when source and target column names match.
- In cases where the table schema information in DataHub is outdated or otherwise incorrect, we may not be able to generate accurate column-level lineage.
- We sometimes trip over BigQuery queries that use the `_partitiontime` and `_partitiondate` pseudo-columns with a table name prefix e.g. `my_table._partitiontime` fails. However, unqualified references like `_partitiontime` and `_partitiondate` will be fine.
- We do not consider columns referenced in filtering or organizational clauses such as `WHERE`, `GROUP BY`, `ORDER BY`, `JOIN`, `HAVING`, or `PARTITION BY` to be part of lineage. For example, `SELECT col1, col2 FROM upstream_table WHERE col3 = 3` will not generate any lineage related to `col3`.
- We generally only analyze static table references. For example, this Snowflake query will not generate any lineage: `SELECT * FROM identifier('my_db.my_schema.my_table')`, since the `identifier` function is resolved at SQL runtime.

### Resolving tables stored in another casing

When the SQL spells a table in a different casing than DataHub stores, the parser can miss the table's schema and lose its column-level lineage. `DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2` controls a lookup that searches DataHub for the stored casing:

| Value              | Behavior                                                                                                                                                           |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `false` (or unset) | Uses the existing lookup (v1).                                                                                                                                     |
| `shadow`           | Lineage still comes from v1. The new lookup (v2) runs alongside it and only adds counters to the report. Use it to see what v2 would change before you turn it on. |
| `true`             | Uses v2.                                                                                                                                                           |

`shadow` and `true` send extra search requests to DataHub. Both need DataHub 1.8.0 or later (DataHub Cloud 2.2.0); with an older version the parser logs a warning and uses v1. Datasets created before that version whose names contain uppercase letters are found only after the `BackfillDatasetAliases` system update has processed them. The parser does not check this, so let it finish before you judge v2 by the `shadow` counters.

The lookup runs in a schema resolver, usually one per platform, platform instance and environment. When DataHub is connected, each resolver that this variable affects is listed by name, such as `snowflake, my_instance (PROD)`, with its `lookup_version` and counters. A repeated name gets `#2`; resolvers that share counters are one entry, with their names joined by `+`. Sources that parse SQL without looking up schemas in DataHub, such as Superset and Redash, are not affected and not listed. Neither is MicroStrategy, which always uses v1.

- **Ingestion:** the source report, under `schema_resolvers`. It lists up to 10, those with the most table lookups (`num_table_lookups`) first. Some sources, such as Snowflake, show the same numbers under `sql_aggregator` too, so don't add them up.
- **Airflow:** the same list, at debug level in the task log when a task finishes. It covers every task run in that process.
- **Python SDK:** `collect_schema_resolver_reports(graph)` from `datahub.sql_parsing.schema_resolver_reports` returns the full report of every resolver. Pass the `DataHubGraph` that parsed the SQL; with `DataHubClient`, create the client from it: `DataHubClient(graph=graph)`.

### Disabling the native sqlglot extensions

By default DataHub ships sqlglot with its mypyc-compiled C extensions (`sqlglot[c]`) for faster parsing. If you hit memory or stability issues that you suspect are caused by these compiled extensions, set `DATAHUB_SQLGLOT_DISABLE_C=1` to force sqlglot to load its pure-Python implementation instead. This is applied per process and takes effect without changing any installed packages; DataHub logs a warning when the toggle is active so it's visible in your logs.
