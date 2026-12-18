### Capabilities

#### Lineage

When `extract_lineage` is enabled, the connector parses each table's M/Power Query partition
expression (including `Value.NativeQuery` native SQL) to build upstream table lineage. Use
`server_to_platform_instance` to map the servers named in those expressions to the DataHub platform
instance and environment of the native connector so the URNs line up and entities stitch together.

A legacy query partition stores native SQL against a provider data source instead of M. The
connector detects the source platform from the data source's connection string (driver, provider or
host, such as Databricks, SQL Server or Snowflake), parses the SQL on that platform, and resolves its
platform instance and environment through `server_to_platform_instance`. For Databricks and Trino it
reads `Catalog` and `Schema` (or `Database`) from the connection string and qualifies a bare table as
`catalog.schema.table`; a reference that is already fully qualified is left unchanged. The
connection string itself is not kept, because it can contain a secret.

A connection string that carries only a `DSN` (plus, for example, `Catalog` and `Schema`) names no
product, so the connector cannot tell the platform. Map the DSN with `dsn_to_platform_name`, for
example `dsn_to_platform_name: {my_dsn: databricks}`. Without a mapping, those partitions get no
upstream lineage and the run reports a `SQL partition has no known source platform` warning. The
connector emits the upstream reference and does not create the upstream dataset. A table that has
not been ingested shows as a hidden edge until its own connector creates it.

With `extract_column_level_lineage` enabled, the connector additionally emits intra-model
column-level lineage for DAX measures and calculated columns, derived from
`DISCOVER_CALC_DEPENDENCY`.

#### Cube dataset

The catalog is always a dataset with subtype `Cube`. Its schema lists each visible column and each
measure as `Table.Name`. A column or measure is left off when it, or its table, is marked hidden.
Hidden measures are included when `emit_semantic_model.ingest_hidden_metrics.enabled` is set, which also requires `emit_semantic_model.enabled` and is ignored with `platform: powerbi`. The cube's upstream
lineage points at the physical tables its partitions read, such as Databricks tables, and does not
pass through the model's own table datasets.

#### Semantic model

`emit_semantic_model.enabled` (default false) also emits the catalog as a semantic model entity. It is ignored with `platform: powerbi` (see below). Its summary lists the tables, and the active relationships
between them. Each table is a dataset with subtype `Semantic Model Dataset`; its columns and
measures stay on that dataset as schema fields.

Each measure that is not hidden is also a metric of the semantic model. The metric carries the
DAX expression and is linked to its table. When column-level lineage is enabled, it is also
linked to the other tables its DAX reads. `emit_semantic_model.ingest_hidden_metrics.enabled` (default false) also
emits measures that are hidden, or that sit on a hidden table. With
`emit_semantic_model.ingest_hidden_metrics.tag_hidden_metrics`, those metrics get the tag named by
`emit_semantic_model.ingest_hidden_metrics.hidden_metric_tag` (default `hidden_metric`). Visible metrics are not
tagged. A column that is not hidden, and whose table is not hidden, is a dimension of the
model. A date/time column is flagged as a time dimension. Metric
ids are the measure names, with characters that are reserved in URNs (such as `,`, `(`, `)` and
`%`) percent-encoded, so distinct measure names keep distinct URNs and a raw percent sign never
breaks the metrics page. The measure's display name is kept on the metric. DAX is recorded with the
`OTHER` expression dialect, as the semantic model has no DAX dialect. A table excluded by
`table_pattern` is left off the model, and a relationship that names it is not emitted. Inactive
relationships are not emitted. The TMSL
definition, when `extract_model_definition` is enabled, is the semantic model's native definition.

#### Power BI XMLA endpoint with `platform: powerbi`

Set `platform: powerbi` (requires `server` to be a Power BI Premium `powerbi://` endpoint) when the
Power BI connector also ingests the same workspace. The Power BI connector then owns everything it
writes for a Power BI dataset, and this connector does not compete with it:

- The tables are the Power BI connector's datasets. It writes their name, description, schema,
  subtypes, view definition, custom properties, container, status and upstream lineage as whole
  aspects on every run, and derives the same M-Query lineage from the same model, so this
  connector writes nothing on them. Run the Power BI connector to create the tables.
- The Power BI connector also owns each dataset's semantic model, its metrics, and the tables'
  semantic model membership and dimension aspects (`emit_semantic_model_entities` on that
  connector). `emit_semantic_model`, including its hidden-measure options, is ignored in this mode,
  and the run reports a warning when it is set: a second model from this connector would show each
  dataset twice and flip the tables' membership between runs.

This connector still emits the server and model containers and the cube dataset, with its
upstream lineage, under the `powerbi` platform.

#### URN casing

`convert_urns_to_lowercase` (default false) lowercases the cube and table dataset names inside their
URNs, and their upstream lineage URNs. When the semantic model is emitted, it also lowercases the
semantic model id, its server segment and the metric ids. Power BI lineage lowercases upstream
dataset URNs by default, so set `convert_urns_to_lowercase: true` when these URNs must match that
lineage. The displayed names are unchanged. Do not change this after the first ingestion: it
re-keys every dataset and the semantic model.

### Limitations

- Only tabular models are supported. Multidimensional (MDX) cubes are out of scope.
- Security role descriptions are surfaced as model custom properties; row-level security filters are not ingested.
- `username_password` cannot complete MFA or conditional-access prompts.
- `device_code` and `interactive` need a person to finish the sign-in, so they work only for local
  CLI runs, not on a managed executor.
- With `platform: powerbi`, table names, descriptions, schemas, custom properties and lineage come
  from the Power BI connector.

### Troubleshooting

#### Authentication failures

Confirm the identity is in a model role with the Administrator permission (or is a server
administrator) and that the endpoint
region and cloud suffix in `server` match the cloud the identity lives in. For service principals,
verify `tenant_id`, `client_id`, and `client_secret` are all set. For `username_password`, set
`tenant_id` and check that MFA and conditional access do not apply to the account. A guest user on
Power BI must name the home tenant in place of `myorg`.

#### SQL partitions without lineage

A `SQL partition has no known source platform` warning means the data source's connection string
names no product, usually because it only carries a `DSN`. Add the DSN to `dsn_to_platform_name`.

#### Metadata view failures

If the tables, columns, measures or partitions view fails, or returns a row that fails validation,
the source skips that model and reports a failure. If another view fails (model, relationships,
roles, data sources, calculation dependencies) or the model definition cannot be read, the model is
still ingested, but the aspects that view feeds are not written. For example, a failed relationships
read leaves each table's schema as the last complete run wrote it, so its foreign keys stay. The
`aspects_withheld_after_partial_read` counter in the ingestion report shows how many aspects were
held back.
