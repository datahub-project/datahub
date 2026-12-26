### Capabilities

#### Supported model kinds

All SQLMesh model kinds are supported: `FULL`, `INCREMENTAL_BY_TIME_RANGE`,
`INCREMENTAL_BY_UNIQUE_KEY`, `INCREMENTAL_BY_PARTITION`, `SCD_TYPE_2`, `VIEW`, `SEED`,
`EXTERNAL`, and `EMBEDDED`. Each maps to a DataHub dataset subtype (`Model`, `Seed`,
`Source`, or `Embedded`).

#### Lineage to warehouse tables

As with dbt, each SQLMesh dataset except an `EMBEDDED` model (which has no warehouse
object) is a sibling of its warehouse table and is linked into the lineage graph, so
lineage runs through SQLMesh from table to table:

- Each model that builds a table adds a `model → warehouse table` edge to it, with
  column mappings when `include_column_lineage` is on. The edge is patched, so the
  warehouse source plugin's own lineage on that table is kept.
- Each external model (a `Source`) takes the table it declares as its upstream.
- `skip_external_models_in_lineage: true` takes external models off the path: models
  read their warehouse tables directly, like dbt's `skip_sources_in_lineage`. The
  external model keeps its table edge but not the column mappings, so the table
  doesn't show column lineage into an entity nothing reads from.
- Outside `prod`, models link to their environment's views (for example
  `analytics__dev.orders`). External models and undeclared tables keep their own
  names, because SQLMesh doesn't create environment copies of them.
- If the project's `environment_catalog_mapping` matches the environment, the mapped
  catalog replaces the model's own, in `prod` too unless `virtual_environment_mode` is
  `dev_only`, and outside `prod` the environment suffix is still added.
- If the warehouse platform can't be resolved (no `target_platform`, and none detected
  from the gateway), the warehouse links are skipped and the run reports a warning.
  Upstream lineage from undeclared tables is dropped too, and the report lists the
  dropped edges in `upstreams_dropped_unresolved_platform`. A detected platform that
  no DataHub source is known to use (for example `spark`) also gets a warning; set
  `target_platform` to the platform your warehouse source plugin emits.
- Lineage on SQLMesh datasets is restated on each run, as with dbt, so dependencies
  removed from the project drop out. The exception, also as with dbt, is a model left
  with no upstreams: no lineage is emitted for it, so its previous lineage stays.
  SQLMesh dataset URNs don't include the environment, so ingest each environment
  under its own `env` or `platform_instance`.

The warehouse source plugin must also keep the SQLMesh edge. Most warehouse sources
(Snowflake, BigQuery, Redshift and others) default to `incremental_lineage: false`,
which rewrites the table's lineage on every run and drops the `model → warehouse table`
edge until SQLMesh is ingested again. Set `incremental_lineage: true` on the warehouse
recipe, as for dbt.

Column field paths use the same casing as column lineage: lowercased when
`convert_urns_to_lowercase` is in effect, unless `convert_column_urns_to_lowercase: false`.
The column mappings to the warehouse table use the same casing, so it must match the
warehouse source plugin's field paths. Snowflake lowercases them unless
`preserve_column_case` is set; keep the default lowercasing unless it is.

#### Data quality assertions

SQLMesh audits become DataHub **`CUSTOM`** assertions attached to the SQLMesh
logical URN (sibling stitching surfaces them on the warehouse sibling in the
UI):

- Each built-in audit (`not_null`, `unique_values`,
  `unique_combination_of_columns`, `number_of_rows`, `forall`,
  `accepted_range`, `accepted_values`) and any unrecognised audit name becomes
  an `AssertionType.CUSTOM` assertion with `customAssertion.type = "SQLMesh"`.
- Useful semantics (scope / operator / aggregation / fields / kwargs) are
  carried as custom properties. The source plugin does **not** invent a SQL
  statement for DataHub to evaluate — SQLMesh executes the audits.
- Pass/fail history comes from an external `audit_results_path` JSON
  (`sqlmesh audit --output`). Failures can emit Incidents when
  `emit_incidents_on_failure` is enabled.

#### Freshness and volume signals

The source plugin does **not** emit `FRESHNESS` or `VOLUME` assertion definitions
(there is no Cloud path that auto-attaches a monitor to an ingested assertion).
Instead it emits the timeseries signals users can point monitors at:

- **`OperationAspect`** with `customOperationType=SQLMESH_FINGERPRINT_REBUILD`
  from `snapshot.updated_ts` (when the SQLMesh state store is reachable)
- **`DatasetProfile.rowCount`** from a warehouse `COUNT(*)` against the
  physical fingerprint table (when the gateway engine adapter is reachable)

`sqlmesh.cron` / `interval_unit` are still ingested as dataset custom
properties for reference; they are **not** mapped into a freshness SLA.

#### Stateful ingestion

When `stateful_ingestion.enabled: true`, the source plugin tracks emitted URNs across runs
and soft-deletes entities that have been removed from the SQLMesh project.

### Limitations

- **Python models**: Python-based SQLMesh models (ibis, pandas) are supported for
  schema extraction when `columns_to_types` is defined, but column-level lineage is
  not available.
- **Audit run results**: Pass/fail status on the Validation tab requires an external
  JSON results file (`audit_results_path`). The source plugin does not execute audits
  itself at ingestion time.
- **Sibling merging**: Sibling stitching requires the warehouse source plugin to be running
  and producing URNs that match this source plugin's output. Verify URN alignment using
  `preview_urns: true` before full ingestion. The warehouse sibling edge is patched
  (not overwritten) so an existing dbt sibling relationship is preserved.

### Troubleshooting

#### URNs do not stitch with warehouse entities

Run with `preview_urns: true` to print a sample of generated sqlmesh and warehouse URN
pairs before emitting. Compare these against the URNs your warehouse source plugin produces.
Common causes:

- `target_platform_instance` mismatch — must be identical in both recipes
- Missing `default_catalog` — needed when model names are two-part but warehouse URNs
  are three-part
- Case mismatch — enable `convert_urns_to_lowercase: true` for Snowflake and other
  case-folding warehouses

#### Context fails to load

If ingestion logs `Could not initialize SQLMesh context`, check:

- The `project_path` points to a valid SQLMesh project directory (contains a
  `config.yaml` or `config.py`)
- The specified `gateway` name matches a gateway defined in the project config
- All Python dependencies for Python models are installed in the ingestion environment
  (for example `ibis-framework` for ibis models)

#### DuckDB "cannot open file" error

If you see `IO Error: Cannot open file "...": No such file or directory` when using a DuckDB
gateway, your `config.yaml` contains a relative `database:` path (e.g. `db/myproject.db`).
SQLMesh resolves this path against the working directory of the process that loads it, not
against `project_path`.

Run the source plugin from the SQLMesh project directory:

```bash
cd /path/to/sqlmesh_project
datahub ingest -c recipe.yml
```

Or switch to an absolute path in your SQLMesh `config.yaml`:

```yaml
gateways:
  local:
    connection:
      type: duckdb
      database: /absolute/path/to/myproject.db
```
