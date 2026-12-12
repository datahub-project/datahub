


# MicroStrategy

## Overview

[MicroStrategy](https://www.microstrategy.com/) is an enterprise business intelligence platform for building governed dossiers, dashboards, reports, cubes, metrics, and attributes over business data.

The DataHub integration for MicroStrategy ingests projects and folders as containers, dossiers/documents as dashboards, visualizations as charts, and embedded dashboard datasets/cubes as datasets with schema fields derived from MicroStrategy metrics, attributes, and attribute forms. It can also ingest MicroStrategy reports as chart entities with report-scoped source datasets when `extract_reports` is enabled. The connector records project source warehouse/source type summaries when datasource APIs are available.

Lineage is emitted from datasets to visualizations and report source datasets to reports through `ChartInfo.inputs` and `ChartInfo.inputEdges` when the connector can resolve bindings from definitions or runtime details. When metadata exposes metric and attribute references, the connector also emits chart `InputFields` for the fields used by each visualization or report. Direct dossier dataset edges are disabled by default because large BI dashboards can reference many datasets and make lineage graphs noisy; set `emit_dashboard_dataset_edges: true` only when dashboard-level fallback lineage is preferred. Report Services documents expose no visualizations through the REST API, so they are linked to their datasets directly by default (`emit_document_dataset_edges`). Coarse table-level warehouse lineage from SQL-view APIs is also disabled by default; set `extract_warehouse_lineage: true` for dashboard dataset -> warehouse table edges or `extract_report_sql_lineage: true` for report source dataset -> warehouse table edges before field-level metric, attribute, or fact lineage is available.

## Concept Mapping

| Source Concept                                   | DataHub Concept                                                                             | Notes                                                                                                                                                                                                                                             |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Project                                          | [Container](../../metamodel/entities/container.md) (subtype: `Project`)                     | Project-scoped APIs require `X-MSTR-ProjectID`.                                                                                                                                                                                                   |
| Folder                                           | [Container](../../metamodel/entities/container.md) (subtype: `Folder`)                      | Created when search results expose folder or location context.                                                                                                                                                                                    |
| Dossier / dashboard                              | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Dossier`)                     | Read from the dossier definition API. Requires `extract_dashboards` (default `true`).                                                                                                                                                             |
| Report Services document                         | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Document`)                    | Object subtype 14081; read from the document definition API. Requires `extract_dashboards` (default `true`).                                                                                                                                      |
| Visualization                                    | [Chart](../../metamodel/entities/chart.md) (subtype: `Visualization`)                       | Lineage via `ChartInfo.inputs`, `inputEdges` and `InputFields` when dataset and field IDs can be mapped. Requires `extract_charts` (default `true`).                                                                                              |
| Report                                           | [Chart](../../metamodel/entities/chart.md) (subtype: `Report`)                              | Lineage from a report-scoped source dataset. Opt-in via `extract_reports` (default `false`); only dashboard-linked reports unless `extract_independent_reports` (default `false`).                                                                |
| Dashboard dataset (report)                       | [Dataset](../../metamodel/entities/dataset.md) (subtype: `MicroStrategy Dataset`)           | Schema fields from embedded `availableObjects`. Requires `extract_cubes` (default `true`).                                                                                                                                                        |
| Dashboard dataset (cube)                         | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Cube`)                            | Intelligent and super cubes (object subtype 776/779); `MicroStrategy Dataset` when the object info lookup fails. Requires `extract_cubes` (default `true`).                                                                                       |
| Report source dataset                            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `MicroStrategy Dataset` or `Cube`) | Schema fields from the report definition's `availableObjects`; `Cube` when the report reads a cube. Requires `extract_reports` (default `false`).                                                                                                 |
| Source warehouse table                           | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                 | Referenced only as a lineage upstream; its subtype is set by that platform's own source. From model lineage (`extract_model_lineage`, default `true`) or SQL views (`extract_warehouse_lineage` / `extract_report_sql_lineage`, default `false`). |
| Source warehouse / datasource                    | Custom properties                                                                           | Warehouse names, types and connection metadata via `extract_source_warehouses` (default `true`).                                                                                                                                                  |
| Metric                                           | Schema field with `Measure` tag                                                             | Metric IDs are preserved in field `jsonProps`; derived metrics (`extract_derived_metrics`, default `true`) also get the `Derived` tag.                                                                                                            |
| Attribute / form                                 | Schema field with `Dimension` tag                                                           | Date/time forms also receive the `Temporal` tag.                                                                                                                                                                                                  |
| `Measure` / `Dimension` / `Temporal` / `Derived` | [Tag](../../metamodel/entities/tag.md) (subtype: —)                                         | On schema fields. `Measure`, `Dimension` and `Temporal` require `tag_measures_and_dimensions` (default `true`); `Derived` comes with `extract_derived_metrics` (default `true`).                                                                  |
| Owner                                            | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)                              | `TECHNICAL_OWNER` of dashboards, reports and datasets when the API exposes an owner. Requires `ingest_owner` (default `true`).                                                                                                                    |
| Metric / attribute glossary                      | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —)                      | Field glossary terms from the explicit `metric_glossary_term_mapping` / `attribute_glossary_term_mapping` maps; the connector does not create glossary terms.                                                                                     |
| Chapter / page placement                         | [Structured Property](../../metamodel/entities/structuredProperty.md) (subtype: —)          | `io.acryl.microstrategy.chapter`, `.page` and `.pagePosition` on Visualization charts. Opt-in via `emit_chapter_page_structured_properties` (default `false`).                                                                                    |
| Field lineage                                    | Column-level lineage (`fineGrainedLineages`)                                                | Dataset fields to warehouse columns when warehouse lineage resolves; metrics to the sibling fields their formula references with `extract_metric_formula_lineage` (default `false`).                                                              |
| Usage                                            | Usage statistics                                                                            | Dashboard, chart and dataset usage from the Platform Analytics cube. Opt-in via `extract_usage_statistics` (default `false`).                                                                                                                     |
| Project schema                                   | [Semantic Model](../../metamodel/entities/semanticModel.md) (subtype: —)                    | One per project, browsed under the project container. Opt-in via `emit_semantic_model_entities` (default `false`).                                                                                                                                |
| Logical table                                    | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Semantic Model Dataset`)          | Upstream lineage to warehouse tables. Opt-in via `emit_semantic_model_entities` (default `false`).                                                                                                                                                |
| Metric (project catalog)                         | [Metric](../../metamodel/entities/metric.md) (subtype: —)                                   | Lineage resolved from the metric expression. Opt-in via `emit_semantic_model_entities` (default `false`).                                                                                                                                         |


## Module `microstrategy`
![Alpha](https://img.shields.io/badge/support%20status-Alpha-lightgrey)


### Important Capabilities
| Capability | Status | Notes |
| ---------- | ------ | ----- |
| Asset Containers | ✅ | Projects and folders emit as containers. |
| Column-level Lineage | ✅ | Modeling API field lineage from MicroStrategy metrics and attributes to source warehouse fields. |
| Dataset Usage | ✅ | Dashboard and report usage from the Platform Analytics cube when `extract_usage_statistics` is enabled. |
| Descriptions | ✅ | Enabled by default. |
| [Detect Deleted Entities](../../../../metadata-ingestion/docs/dev_guides/stateful.md#stale-entity-removal) | ✅ | Enabled via stateful ingestion. |
| Extract Ownership | ✅ | Enabled by default via `ingest_owner`. |
| Extract Tags | ✅ | Metric, attribute, temporal, and derived-metric field tags. |
| [Platform Instance](../../../platform-instances.md) | ✅ | Enabled by default. |
| Schema Metadata | ✅ | Enabled by default. |
| Table-Level Lineage | ✅ | Visualization and report inputs when resolvable. |
| Test Connection | ✅ | Enabled by default. |

### Overview

[MicroStrategy](https://www.microstrategy.com/) is an enterprise business intelligence platform for building governed dossiers, dashboards, reports, cubes, metrics, and attributes over business data.

This source ingests projects and folders as containers, dossiers/documents as dashboards, visualizations as charts, and embedded dashboard datasets/cubes as datasets with schema fields derived from MicroStrategy metrics, attributes, and attribute forms. It can also ingest MicroStrategy reports as chart entities with report-scoped source datasets when `extract_reports` is enabled, and it records project source warehouse summaries when datasource APIs are available.

Lineage is emitted from datasets to visualizations (and from report source datasets to reports) through `ChartInfo.inputs` and `ChartInfo.inputEdges`, with chart `InputFields` when metric and attribute references are exposed. Optional coarse table-level warehouse lineage from SQL-view APIs is disabled by default; enable `extract_warehouse_lineage` or `extract_report_sql_lineage` to emit dataset-to-warehouse-table edges.

### Prerequisites

Create a MicroStrategy user with read access to the projects, dossiers, documents, and reports you want to ingest. For production metadata extraction, use username/password authentication with access to Library APIs and project-scoped metadata search. Guest authentication is useful for public demo exploration but does not expose all modeling APIs.

Install the connector with its extra, `pip install 'acryl-datahub[microstrategy]'`, so the SQL parsing dependencies used by SQL-view lineage are present. When `extract_lineage` is enabled together with `extract_warehouse_lineage` or `extract_report_sql_lineage`, a missing dependency fails the run with a message naming the extra when the first SQL view is parsed, rather than being counted as a parse failure for every SQL view.

For optional upstream warehouse table lineage, the MicroStrategy principal needs access to create a dashboard/dossier instance and read the dataset SQL-view API. This lineage is coarse table-level lineage and is disabled by default until field-level metric, attribute, or fact lineage is available. Modeling privileges such as Architect/editor access can expose additional logical model details, but they are not required for SQL-view physical table lineage when the SQL-view APIs are available.

For optional report ingestion, the principal needs project-scoped report search and report definition access. For optional report SQL lineage, it also needs permission to create report instances and read the report SQL-view API.


### Install the Plugin
```shell
pip install 'acryl-datahub[microstrategy]'
```

### Starter Recipe
Check out the following recipe to get started with ingestion! See [below](#config-details) for full configuration options.


For general pointers on writing and running a recipe, see our [main recipe guide](../../../../metadata-ingestion/README.md#recipes).
```yaml
source:
  type: microstrategy
  config:
    base_url: "https://your-company.example.com/MicroStrategyLibrary"

    auth:
      type: password
      username: "${MSTR_USERNAME}"
      password: "${MSTR_PASSWORD}"

    platform_instance: production
    env: PROD

    # Optional regex filters. All projects, dashboards, and reports are
    # ingested by default; scope them like this when needed:
    # project_pattern:
    #   allow:
    #     - "^Finance$"
    # dashboard_pattern:
    #   allow:
    #     - "^Quarterly Business Review$"
    # report_pattern:
    #   deny:
    #     - "^Scratch.*"

    extract_dashboards: true
    extract_charts: true
    extract_reports: false
    extract_report_definitions: true
    extract_cubes: true
    extract_lineage: true
    extract_visualization_details: true
    extract_source_warehouses: true
    extract_dashboard_dependencies: true
    extract_metric_expressions: true
    extract_model_lineage: true

    # Additionally emit each project's schema as a first-class semanticModel
    # (one logical dataset per MicroStrategy logical table, one metric entity
    # per project metric with lineage). Additive; existing dashboard/report
    # datasets are unaffected. Requires a server that registers those entities
    # (Cloud >= 2.1.0, or OSS with METRICS_ENABLED=true).
    # emit_semantic_model_entities: true

    # Optional coarse table-level lineage from MicroStrategy SQL-view APIs.
    # Keep disabled unless you want dataset -> warehouse table edges without
    # field-level metric / attribute / fact lineage.
    extract_warehouse_lineage: false
    extract_report_sql_lineage: false

    # Map each MicroStrategy datasource / connection name to the platform,
    # platform instance, env, and URN casing it was ingested under, so warehouse
    # lineage URNs match those tables. Keying by connection name lets several
    # connections to the same platform (e.g. prod vs dev Snowflake) resolve
    # independently. Matched against the connection name first, then the
    # datasource name. Datasources with no entry auto-detect their platform and
    # use this connector's env, no platform instance, and lowercase URNs.
    # datasource_platform_mapping:
    #   "Snowflake Prod":
    #     platform: snowflake
    #     platform_instance: my_snowflake_instance
    #     env: PROD
    #     convert_urns_to_lowercase: true
    #   "Snowflake Sales":
    #     platform: snowflake
    #     # Used only where neither the datasource nor the connection names a database or schema.
    #     default_database: SALES_DB
    #     default_schema: SALES

    # Disabled by default to keep DataHub lineage graphs focused on
    # dataset -> visualization edges.
    emit_dashboard_dataset_edges: false

    tag_measures_and_dimensions: true
    ingest_owner: true

    stateful_ingestion:
      enabled: true
      remove_stale_metadata: true

    # Skip dashboards and reports unchanged since the last run. Needs
    # stateful ingestion and a DataHub sink.
    # skip_unchanged_objects: true

sink:
  type: datahub-rest
  config:
    server: "http://localhost:8080"

```

### Config Details

                
#### Options


Note that a `.` is used to denote nested fields in the YAML recipe.


<div className='config-table'>

| Field | Description |
|:--- |:--- |
| <div className="path-line"><span className="path-main">base_url</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | MicroStrategy Library base URL, for example `https://your-company.example.com/MicroStrategyLibrary`.  |
| <div className="path-line"><span className="path-main">answer_dashboard_prompts</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Answer a dashboard's prompts when its visualizations are refused (HTTP 406) for unanswered prompts, so their details can be read. Each prompt gets its `dashboard_prompt_answers` entry, else its default, else (for a required element prompt) the first element MicroStrategy lists; other prompts are left unanswered. Reading the visualizations afterwards runs the dashboard against the warehouse, bounded by `warehouse_lineage_sql_timeout_seconds` and `max_consecutive_execution_timeouts`. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">answer_report_prompts_with_defaults</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Answer a prompted report's prompts with their default answers when its SQL view is refused (HTTP 406) for unanswered prompts, so the report gets warehouse lineage. Reports with a required prompt that has no default are still skipped. Off by default because answering prompts may start the report's execution against the warehouse. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">attribute_glossary_term_mapping</span></div> <div className="type-name-line"><span className="type-name">map(str,string)</span></div> |   |
| <div className="path-line"><span className="path-main">dashboard_instance_resolve_only</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to create dossier and document instances with `resolveOnly: true`, which Strategy documents as resolving the dashboard without executing it. Instances back visualization runtime details and SQL-view warehouse lineage; executing them runs the dashboard's queries against the warehouse and can take minutes per dashboard. Off by default until verified to return the same runtime grid and SQL view as an executed instance. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">dataset_field_order</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "report", "alphabetical" <div className="default-line default-line-with-docs">Default: <span className="default-value">report</span></div> |
| <div className="path-line"><span className="path-main">dataset_identity</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "per_dashboard", "per_report"  |
| <div className="path-line"><span className="path-main">emit_chapter_page_structured_properties</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Also record each dossier visualization chart's chapter and page as DataHub structured properties, so charts can be filtered by chapter and page in search and the placement is read by AI tools: `io.acryl.microstrategy.chapter` (MicroStrategy Chapter, text), `io.acryl.microstrategy.page` (MicroStrategy Page, text) and `io.acryl.microstrategy.pagePosition` (MicroStrategy Page Position, a number: the page's 1-based position within its chapter, the same value as the `microstrategyPageIndex` custom property). The `microstrategyChapter` and `microstrategyPage` custom properties are emitted regardless. The three property definitions (applicable to charts) are created in DataHub on the first run with this flag on and re-emitted unchanged after that; each run replaces the chart's structured property values with these. A visualization the dossier does not place on a page gets no values. Default is false. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">emit_dashboard_dataset_edges</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Emit DashboardInfo.datasetEdges as a fallback. Disabled by default because BI dashboards with many datasets make lineage views noisy. Governs dossiers only; see `emit_document_dataset_edges` for Report Services documents. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">emit_document_dataset_edges</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to record a Report Services document's datasets as DashboardInfo.datasetEdges, so the document lists its datasets and lineage reads dataset -> document. The REST API exposes no visualizations for a document (its definition lists layouts as chapters without pages), so unlike a dossier it has no charts to carry dataset lineage; without these edges the document is an empty page. When charts and lineage are extracted, a dataset that one of the document's charts already reads gets no direct edge, so lineage reads dataset -> chart -> document once. Independent of `emit_dashboard_dataset_edges`, which keeps governing dossiers. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">emit_semantic_model_entities</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | If true, additionally emit one `semanticModel` entity per project (logical datasets with subtype `Semantic Model Dataset`, one per MicroStrategy logical table, plus a `metric` entity per project-wide Base/Derived/Consolidated metric with lineage resolved from its expression). This is additive: existing report/dashboard/dataset emission is unaffected. Default is false. Requires a DataHub server that registers semanticModel/metric (Cloud >= 2.1.0, or OSS with `METRICS_ENABLED=true`) and `extract_model_lineage` access to the MicroStrategy modeling APIs. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_charts</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract visualizations as DataHub charts. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_cubes</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract embedded dashboard datasets as DataHub datasets. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_dashboard_dependencies</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to call metadata search lineage APIs for direct dashboard components such as metrics, attributes, filters, and functions. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_dashboards</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract dossiers/documents as DataHub dashboards. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_derived_metrics</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to surface derived metrics (grid columns marked `derived: true`) as schema fields on the dataset backing their column group, tagged `Derived`. When the dataset is a report, its definition is fetched (GET /api/model/reports/{id}, falling back to GET /api/v2/reports/{id}) so report-level derived metrics carry the report's object name and formula; every derived metric the report defines is emitted, not only those a grid displays. Derived metrics no definition exposes are visualization-local and carry provenance but no expression. Adds one or two API calls per distinct report-backed dataset per project. Grid input requires `extract_lineage` and `extract_visualization_details`. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_document_dataset_sql_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to emit dataset-to-warehouse lineage for the datasets of Report Services documents. A document's datasets are grid reports, and the dossier SQL-view API answers a document instance with views that carry no SQL, so each report-backed dataset's SQL is read through a report instance instead (`POST /api/v2/reports/{id}/instances`, `GET /api/v2/reports/{id}/instances/{instance}/sqlView`, then `DELETE` of the instance) and parsed like a dossier SQL view. Creating a report instance may execute the report against the warehouse: one execution per distinct report per run (a report shared by several documents is read once), subject to `warehouse_lineage_sql_timeout_seconds` and `max_consecutive_execution_timeouts`. Cube datasets have no report SQL view and are skipped. Requires `extract_warehouse_lineage`. Off by default: document datasets then get no warehouse lineage from SQL, but still get model field lineage from `extract_model_lineage` (with `extract_lineage`) for fields the model maps to a single table. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_independent_reports</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract reports not referenced by any ingested dashboard. By default only dashboard-linked reports are ingested (`report_pattern` still applies), so scoping dashboards also scopes reports. The linkage comes from `extract_dashboard_dependencies`; when dashboards or dependencies are not extracted, all matching reports are ingested. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to emit dataset-to-chart lineage when resolved from definitions. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_metric_expressions</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to fetch metric model definitions with expression tokens and attach expression metadata to metric schema fields when the MicroStrategy principal has access. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_metric_formula_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to parse `{Metric Name}` references out of catalog metric expressions (fetched via `extract_metric_expressions`) and emit field-to-field lineage from a metric to the sibling fields it references on the same dataset. Best effort: references to objects that are not fields of the dataset are counted in the report and skipped. Disabled by default. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_model_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to attempt modeling/table API access needed for logical table and source warehouse lineage. If privileges are missing, the connector reports the failure and continues. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_report_definitions</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to fetch report definitions for source dataset, metric, and attribute details when `extract_reports` is enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_report_sql_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to execute report SQL-view APIs and emit coarse table-level lineage from report source datasets to source warehouse datasets. Disabled by default for the same reason as `extract_warehouse_lineage`. Field-level model lineage (`extract_model_lineage` with `extract_lineage`) does not need it: without report SQL, fields the model maps to a single table still get column lineage; with it, the tables the SQL read narrow the rest. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_reports</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract MicroStrategy reports as DataHub charts. Disabled by default because reports can be numerous and are independent from dossier visualization extraction. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_source_warehouses</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to call the MicroStrategy datasource management APIs to discover project source warehouse names, source types, database versions, DBMS names, and connection metadata. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_usage_statistics</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to extract dashboard and report usage statistics (view counts, unique users, per-user counts) by querying the MicroStrategy Platform Analytics telemetry cube. Requires the Platform Analytics project to be enabled on the environment (standard on MicroStrategy Cloud) and readable by the ingestion principal. Disabled by default. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_visualization_details</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to execute dashboards and fetch per-visualization runtime definitions to resolve dataset-to-visualization lineage when the static dashboard definition does not include dataset IDs. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">extract_warehouse_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to execute dashboard/dossier SQL-view APIs and emit upstream coarse table-level lineage from MicroStrategy datasets to source warehouse datasets parsed from SQL. Disabled by default because this is not field-level metric, attribute, or fact lineage. The connector discovers the warehouse platform from MicroStrategy datasource metadata and does not store raw SQL. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">include_hidden</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to include hidden MicroStrategy objects when APIs support it. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">include_personal_folders</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to ingest personal folders: each user's profile folder tree under the project's 'Profiles' system folder, holding that user's 'My Reports', 'My Objects' and similar folders. Excluded by default: dashboards, documents and reports filed there are skipped before any definition is fetched (counted in `personal_folder_objects_skipped`) and their folder containers are not emitted. The Profiles root is resolved by id via GET /api/folders/preDefined (EnumDSSXMLFolderNames 19/20) plus the profile folder's own ancestors; when that fails, an ancestor folder named 'Profiles' or 'My Reports' (case-insensitive) identifies personal content instead. Set true to ingest them. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">ingest_owner</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to map API owner fields to DataHub ownership aspects. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">max_consecutive_execution_timeouts</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Stop executing dashboards and reports in a project after this many consecutive instance creations time out (`warehouse_lineage_sql_timeout_seconds`). The remaining content in that project is still ingested, without visualization runtime details or SQL-view lineage. Bounds a run against a project of heavy content that never finishes executing. 0 disables the limit. <div className="default-line default-line-with-docs">Default: <span className="default-value">3</span></div> |
| <div className="path-line"><span className="path-main">max_retries</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Maximum retry attempts for transient API failures. <div className="default-line default-line-with-docs">Default: <span className="default-value">3</span></div> |
| <div className="path-line"><span className="path-main">max_workers</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | How many requests the connector sends to the Intelligence Server at once while reading dashboards, reports and metrics. Output is the same for any value. Set to 1 to send one request at a time. <div className="default-line default-line-with-docs">Default: <span className="default-value">4</span></div> |
| <div className="path-line"><span className="path-main">metric_glossary_term_mapping</span></div> <div className="type-name-line"><span className="type-name">map(str,string)</span></div> |   |
| <div className="path-line"><span className="path-main">page_size</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Number of objects requested per paginated metadata search call. <div className="default-line default-line-with-docs">Default: <span className="default-value">1000</span></div> |
| <div className="path-line"><span className="path-main">platform_analytics_project_name</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Name of the MicroStrategy project that hosts Platform Analytics telemetry. Only change this if the environment renamed the standard project. <div className="default-line default-line-with-docs">Default: <span className="default-value">Platform Analytics</span></div> |
| <div className="path-line"><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">resolve_report_metrics_via_instance</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to read report Modeling definitions through a Modeling-service report instance (`POST /api/model/reports/{id}/instances`, passed in the `X-MSTR-MS-Instance` header), so derived metrics can be resolved; without it the definition is read statically and on some tenants carries no metric expressions. It also enables reading document-level derived metrics (defined in a dossier or document on top of a dataset) from the Modeling document definition, which is otherwise never consulted for them; that endpoint is not in Strategy's published API specification and has no instance route, so it is read statically. Off by default because it adds instance create and delete calls for every report-backed dataset. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">semantic_model_metric_scope</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "all", "referenced"  |
| <div className="path-line"><span className="path-main">skip_unchanged_objects</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Skip re-reading dashboards (dossiers and documents) and standalone reports that have not changed since the last successful run. An object is skipped only when its version, last-modified time, name, owner, description, certification and folder path, the same properties of every report, cube and metric it uses, the project's warehouse datasources and their connections' database and schema (and its logical tables when `extract_model_lineage` is on), the recipe and the connector version all match the previous run, and every entity it emitted is still present in DataHub with the same change fingerprint. The fingerprint is written to the `microstrategyFingerprint` custom property of each dashboard, report chart and report dataset, only while this option is on. Under `dataset_identity: per_report`, a shared report dataset is re-emitted together with every dashboard that uses it whenever any of them changes. Skipped entities are kept during stale entity removal and keep receiving usage statistics. Requires stateful ingestion and a DataHub graph connection; otherwise a warning is reported and everything is read. Changes that leave these properties untouched are not detected: for example a warehouse table's columns changing in DataHub, an attribute or fact edit, a metric nested inside a used metric, a logical table change while `extract_model_lineage` is off, a transformer added to the recipe (it only applies to re-read objects), or new connector code in a development build, which always reports the same version. A write the sink rejects is not retried while the object stays unchanged, unless that entity's status or stamp is missing from DataHub. To force a full re-read, run once with `stateful_ingestion.ignore_old_state: true` or with this option off. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">tag_measures_and_dimensions</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Tag metric fields as Measure, attribute fields as Dimension, and date/time attribute forms as Temporal. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">timeout_seconds</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | HTTP request timeout in seconds. Model and metric search calls use the larger of this and 120 seconds. <div className="default-line default-line-with-docs">Default: <span className="default-value">30</span></div> |
| <div className="path-line"><span className="path-main">usage_cube_name</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Name of the Platform Analytics cube to query for usage. The default is the aggregate telemetry cube shipped with Platform Analytics; a custom cube works as long as it exposes Date, Project, Object, and User attributes and an executions metric. <div className="default-line default-line-with-docs">Default: <span className="default-value">Platform Analytics (Agg)</span></div> |
| <div className="path-line"><span className="path-main">usage_lookback_days</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | How many days of usage history to request from the Platform Analytics cube. The shipped aggregate cube typically retains a 14-day rolling window, so larger values only help when the environment retains more history. <div className="default-line default-line-with-docs">Default: <span className="default-value">14</span></div> |
| <div className="path-line"><span className="path-main">usage_query_timeout_seconds</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | HTTP timeout in seconds for Platform Analytics cube query calls. Cube execution is server-side work and can be slower than metadata definition APIs. <div className="default-line default-line-with-docs">Default: <span className="default-value">180</span></div> |
| <div className="path-line"><span className="path-main">use_predefined_folder_names</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Resolve MicroStrategy's predefined folders via GET /api/folders/preDefined and shape the folder hierarchy as Strategy Web shows it: the 'Reports' folder (EnumDSSXMLFolderNames type 7) takes its label 'Shared Reports', and the project root folder and 'Public Objects' are omitted, with their children moved up a level. This drives browse-path matching, container identity and display. Adds one cached API call per project. If the lookup fails, the project's dashboards and reports are skipped and the run reports a failure. Disable this to keep the raw hierarchy and prior container URNs, or on servers without this endpoint; see docs/how/breaking-changes.md. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">verify_ssl</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to verify SSL certificates for MicroStrategy API calls. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">warehouse_lineage_sql_timeout_seconds</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | HTTP timeout in seconds for SQL-view APIs. These calls can be slower than metadata definition APIs because MicroStrategy must create and resolve a dashboard instance. <div className="default-line default-line-with-docs">Default: <span className="default-value">180</span></div> |
| <div className="path-line"><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by this connector belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">auth</span></div> <div className="type-name-line"><span className="type-name">One of MicroStrategyGuestAuth, MicroStrategyPasswordAuth</span></div> | Authentication mode. Use `type: guest` for public demo-style access or `type: password` with username/password for authenticated tenants.  |
| <div className="path-line"><span className="path-prefix">auth.</span><span className="path-main">password</span>&nbsp;<abbr title="Required if auth is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string(password)</span></div> | MicroStrategy password.  |
| <div className="path-line"><span className="path-prefix">auth.</span><span className="path-main">username</span>&nbsp;<abbr title="Required if auth is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | MicroStrategy username.  |
| <div className="path-line"><span className="path-prefix">auth.</span><span className="path-main">type</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Const value: guest <div className="default-line default-line-with-docs">Default: <span className="default-value">guest</span></div> |
| <div className="path-line"><span className="path-main">cube_platform_mapping</span></div> <div className="type-name-line"><span className="type-name">map(str,ConnectionPlatformConfig)</span></div> |   |
| <div className="path-line"><span className="path-prefix">cube_platform_mapping.`key`.</span><span className="path-main">platform</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | DataHub platform name (for example `snowflake`) to override the one auto-detected from the datasource's database type. Set this when the warehouse is custom or its database type is not recognized. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">cube_platform_mapping.`key`.</span><span className="path-main">convert_column_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Lowercase the upstream column URNs of model fields when DataHub has no schema for the warehouse table; when it has one, its column casing is used. Defaults to `convert_urns_to_lowercase`. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">cube_platform_mapping.`key`.</span><span className="path-main">convert_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Lowercase the upstream warehouse dataset and column URNs. Set to false when this warehouse was ingested with case preserved so lineage URNs match. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-prefix">cube_platform_mapping.`key`.</span><span className="path-main">default_database</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Database to qualify table names with when neither the MicroStrategy connection nor the datasource names one. On platforms whose names are database.schema.table, such as Snowflake, logical table lineage needs one. Ignored for Athena, whose names are schema.table. On Teradata it qualifies bare table names when no schema is set. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">cube_platform_mapping.`key`.</span><span className="path-main">default_schema</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Schema to qualify table names with when neither the MicroStrategy connection nor the datasource names one. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">cube_platform_mapping.`key`.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The platform instance the warehouse was ingested under. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">cube_platform_mapping.`key`.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The environment the warehouse was ingested under. Defaults to this connector's `env` when unset. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">dashboard_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">dashboard_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">dashboard_prompt_answers</span></div> <div className="type-name-line"><span className="type-name">map(str,array)</span></div> |   |
| <div className="path-line"><span className="path-prefix">dashboard_prompt_answers.`key`.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">datasource_platform_mapping</span></div> <div className="type-name-line"><span className="type-name">map(str,ConnectionPlatformConfig)</span></div> |   |
| <div className="path-line"><span className="path-prefix">datasource_platform_mapping.`key`.</span><span className="path-main">platform</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | DataHub platform name (for example `snowflake`) to override the one auto-detected from the datasource's database type. Set this when the warehouse is custom or its database type is not recognized. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">datasource_platform_mapping.`key`.</span><span className="path-main">convert_column_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Lowercase the upstream column URNs of model fields when DataHub has no schema for the warehouse table; when it has one, its column casing is used. Defaults to `convert_urns_to_lowercase`. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">datasource_platform_mapping.`key`.</span><span className="path-main">convert_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Lowercase the upstream warehouse dataset and column URNs. Set to false when this warehouse was ingested with case preserved so lineage URNs match. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-prefix">datasource_platform_mapping.`key`.</span><span className="path-main">default_database</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Database to qualify table names with when neither the MicroStrategy connection nor the datasource names one. On platforms whose names are database.schema.table, such as Snowflake, logical table lineage needs one. Ignored for Athena, whose names are schema.table. On Teradata it qualifies bare table names when no schema is set. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">datasource_platform_mapping.`key`.</span><span className="path-main">default_schema</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Schema to qualify table names with when neither the MicroStrategy connection nor the datasource names one. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">datasource_platform_mapping.`key`.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The platform instance the warehouse was ingested under. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">datasource_platform_mapping.`key`.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The environment the warehouse was ingested under. Defaults to this connector's `env` when unset. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">folder_path_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">folder_path_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">folder_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">folder_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">project_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">project_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">report_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">report_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">stateful_ingestion</span></div> <div className="type-name-line"><span className="type-name">One of StatefulStaleMetadataRemovalConfig, null</span></div> | Stateful ingestion config with stale entity removal support. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">fail_safe_threshold</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'. <div className="default-line default-line-with-docs">Default: <span className="default-value">75.0</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">remove_stale_metadata</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |

</div>




#### Schema


The [JSONSchema](https://json-schema.org/) for this configuration is inlined below.


```javascript
{
  "$defs": {
    "AllowDenyPattern": {
      "additionalProperties": false,
      "description": "A class to store allow deny regexes.\n\nPatterns are matched against the start of the string only, not the entire\nstring - a pattern does not need to match to the end to be considered a match.\nFor example, the pattern \"prod\" matches \"prod\", \"prod_east\", and \"production\".\nTo require an exact match, anchor your pattern explicitly, e.g. \"^prod$\".",
      "properties": {
        "allow": {
          "default": [
            ".*"
          ],
          "description": "List of regex patterns to include in ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'.",
          "items": {
            "type": "string"
          },
          "title": "Allow",
          "type": "array"
        },
        "deny": {
          "default": [],
          "description": "List of regex patterns to exclude from ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'.",
          "items": {
            "type": "string"
          },
          "title": "Deny",
          "type": "array"
        },
        "ignoreCase": {
          "anyOf": [
            {
              "type": "boolean"
            },
            {
              "type": "null"
            }
          ],
          "default": true,
          "description": "Whether to ignore case sensitivity during pattern matching.",
          "title": "Ignorecase"
        }
      },
      "title": "AllowDenyPattern",
      "type": "object"
    },
    "ConnectionPlatformConfig": {
      "additionalProperties": false,
      "properties": {
        "platform": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "DataHub platform name (for example `snowflake`) to override the one auto-detected from the datasource's database type. Set this when the warehouse is custom or its database type is not recognized.",
          "title": "Platform"
        },
        "platform_instance": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "The platform instance the warehouse was ingested under.",
          "title": "Platform Instance"
        },
        "env": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "The environment the warehouse was ingested under. Defaults to this connector's `env` when unset.",
          "title": "Env"
        },
        "convert_urns_to_lowercase": {
          "default": true,
          "description": "Lowercase the upstream warehouse dataset and column URNs. Set to false when this warehouse was ingested with case preserved so lineage URNs match.",
          "title": "Convert Urns To Lowercase",
          "type": "boolean"
        },
        "convert_column_urns_to_lowercase": {
          "anyOf": [
            {
              "type": "boolean"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Lowercase the upstream column URNs of model fields when DataHub has no schema for the warehouse table; when it has one, its column casing is used. Defaults to `convert_urns_to_lowercase`.",
          "title": "Convert Column Urns To Lowercase"
        },
        "default_database": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Database to qualify table names with when neither the MicroStrategy connection nor the datasource names one. On platforms whose names are database.schema.table, such as Snowflake, logical table lineage needs one. Ignored for Athena, whose names are schema.table. On Teradata it qualifies bare table names when no schema is set.",
          "title": "Default Database"
        },
        "default_schema": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Schema to qualify table names with when neither the MicroStrategy connection nor the datasource names one.",
          "title": "Default Schema"
        }
      },
      "title": "ConnectionPlatformConfig",
      "type": "object"
    },
    "MicroStrategyDatasetIdentity": {
      "enum": [
        "per_dashboard",
        "per_report"
      ],
      "title": "MicroStrategyDatasetIdentity",
      "type": "string"
    },
    "MicroStrategyGuestAuth": {
      "additionalProperties": false,
      "properties": {
        "type": {
          "const": "guest",
          "default": "guest",
          "title": "Type",
          "type": "string"
        }
      },
      "title": "MicroStrategyGuestAuth",
      "type": "object"
    },
    "MicroStrategyPasswordAuth": {
      "additionalProperties": false,
      "properties": {
        "type": {
          "const": "password",
          "default": "password",
          "title": "Type",
          "type": "string"
        },
        "username": {
          "description": "MicroStrategy username.",
          "title": "Username",
          "type": "string"
        },
        "password": {
          "description": "MicroStrategy password.",
          "format": "password",
          "title": "Password",
          "type": "string",
          "writeOnly": true
        }
      },
      "required": [
        "username",
        "password"
      ],
      "title": "MicroStrategyPasswordAuth",
      "type": "object"
    },
    "SemanticModelMetricScope": {
      "enum": [
        "all",
        "referenced"
      ],
      "title": "SemanticModelMetricScope",
      "type": "string"
    },
    "StatefulStaleMetadataRemovalConfig": {
      "additionalProperties": false,
      "description": "Base specialized config for Stateful Ingestion with stale metadata removal capability.",
      "properties": {
        "enabled": {
          "default": false,
          "description": "Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False",
          "title": "Enabled",
          "type": "boolean"
        },
        "remove_stale_metadata": {
          "default": true,
          "description": "Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled.",
          "title": "Remove Stale Metadata",
          "type": "boolean"
        },
        "fail_safe_threshold": {
          "default": 75.0,
          "description": "Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'.",
          "maximum": 100.0,
          "minimum": 0.0,
          "title": "Fail Safe Threshold",
          "type": "number"
        }
      },
      "title": "StatefulStaleMetadataRemovalConfig",
      "type": "object"
    }
  },
  "additionalProperties": false,
  "properties": {
    "env": {
      "default": "PROD",
      "description": "The environment that all assets produced by this connector belong to",
      "title": "Env",
      "type": "string"
    },
    "platform_instance": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details.",
      "title": "Platform Instance"
    },
    "stateful_ingestion": {
      "anyOf": [
        {
          "$ref": "#/$defs/StatefulStaleMetadataRemovalConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Stateful ingestion config with stale entity removal support."
    },
    "base_url": {
      "description": "MicroStrategy Library base URL, for example `https://your-company.example.com/MicroStrategyLibrary`.",
      "title": "Base Url",
      "type": "string"
    },
    "auth": {
      "description": "Authentication mode. Use `type: guest` for public demo-style access or `type: password` with username/password for authenticated tenants.",
      "discriminator": {
        "mapping": {
          "guest": "#/$defs/MicroStrategyGuestAuth",
          "password": "#/$defs/MicroStrategyPasswordAuth"
        },
        "propertyName": "type"
      },
      "oneOf": [
        {
          "$ref": "#/$defs/MicroStrategyGuestAuth"
        },
        {
          "$ref": "#/$defs/MicroStrategyPasswordAuth"
        }
      ],
      "title": "Auth"
    },
    "verify_ssl": {
      "default": true,
      "description": "Whether to verify SSL certificates for MicroStrategy API calls.",
      "title": "Verify Ssl",
      "type": "boolean"
    },
    "timeout_seconds": {
      "default": 30,
      "description": "HTTP request timeout in seconds. Model and metric search calls use the larger of this and 120 seconds.",
      "exclusiveMinimum": 0,
      "title": "Timeout Seconds",
      "type": "integer"
    },
    "max_retries": {
      "default": 3,
      "description": "Maximum retry attempts for transient API failures.",
      "minimum": 0,
      "title": "Max Retries",
      "type": "integer"
    },
    "page_size": {
      "default": 1000,
      "description": "Number of objects requested per paginated metadata search call.",
      "exclusiveMinimum": 0,
      "title": "Page Size",
      "type": "integer"
    },
    "max_workers": {
      "default": 4,
      "description": "How many requests the connector sends to the Intelligence Server at once while reading dashboards, reports and metrics. Output is the same for any value. Set to 1 to send one request at a time.",
      "maximum": 32,
      "minimum": 1,
      "title": "Max Workers",
      "type": "integer"
    },
    "project_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "description": "Regex patterns to filter MicroStrategy projects by name."
    },
    "dashboard_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "description": "Regex patterns to filter MicroStrategy dossiers/dashboards by name."
    },
    "report_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "description": "Regex patterns to filter MicroStrategy reports by name."
    },
    "folder_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "description": "Regex patterns to filter folder containers by name. When an intermediate folder is denied, its children re-parent to the nearest allowed ancestor rather than being dropped, so this cannot exclude content; personal folders are excluded by `include_personal_folders` instead. To scope by location use `folder_path_pattern`."
    },
    "folder_path_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "description": "Regex patterns to filter dashboards, documents and reports by the folder path they are filed under. The path is the project name, then each folder from the project root down to the object's own folder, joined with `/`, for example `Sales_Project/Shared Reports/Finance/Monthly Close`. Folder names are the ones the browse path shows: with `use_predefined_folder_names` the project root folder and 'Public Objects' are omitted and 'Shared Reports' carries its MicroStrategy-assigned label; `folder_pattern` plays no part. Patterns match from the start of the path, so anchor with `$` or `(/|$)` to stop a folder matching its similarly named siblings. Unlike `folder_pattern`, a denied path excludes the object: it is skipped before any definition is fetched or instance executed, so its visualizations and datasets are not emitted either, and the skip is counted in `dashboards_filtered_by_folder_path` / `reports_filtered_by_folder_path`. Dashboard-linked reports are filtered on their own path. An object whose folder ancestry the search result does not carry cannot be matched (counted in `folder_paths_unresolved`): it is ingested with a warning under the default allow-all pattern and skipped once a pattern is set."
    },
    "include_personal_folders": {
      "default": false,
      "description": "Whether to ingest personal folders: each user's profile folder tree under the project's 'Profiles' system folder, holding that user's 'My Reports', 'My Objects' and similar folders. Excluded by default: dashboards, documents and reports filed there are skipped before any definition is fetched (counted in `personal_folder_objects_skipped`) and their folder containers are not emitted. The Profiles root is resolved by id via GET /api/folders/preDefined (EnumDSSXMLFolderNames 19/20) plus the profile folder's own ancestors; when that fails, an ancestor folder named 'Profiles' or 'My Reports' (case-insensitive) identifies personal content instead. Set true to ingest them.",
      "title": "Include Personal Folders",
      "type": "boolean"
    },
    "use_predefined_folder_names": {
      "default": true,
      "description": "Resolve MicroStrategy's predefined folders via GET /api/folders/preDefined and shape the folder hierarchy as Strategy Web shows it: the 'Reports' folder (EnumDSSXMLFolderNames type 7) takes its label 'Shared Reports', and the project root folder and 'Public Objects' are omitted, with their children moved up a level. This drives browse-path matching, container identity and display. Adds one cached API call per project. If the lookup fails, the project's dashboards and reports are skipped and the run reports a failure. Disable this to keep the raw hierarchy and prior container URNs, or on servers without this endpoint; see docs/how/breaking-changes.md.",
      "title": "Use Predefined Folder Names",
      "type": "boolean"
    },
    "include_hidden": {
      "default": false,
      "description": "Whether to include hidden MicroStrategy objects when APIs support it.",
      "title": "Include Hidden",
      "type": "boolean"
    },
    "extract_dashboards": {
      "default": true,
      "description": "Whether to extract dossiers/documents as DataHub dashboards.",
      "title": "Extract Dashboards",
      "type": "boolean"
    },
    "extract_charts": {
      "default": true,
      "description": "Whether to extract visualizations as DataHub charts.",
      "title": "Extract Charts",
      "type": "boolean"
    },
    "extract_reports": {
      "default": false,
      "description": "Whether to extract MicroStrategy reports as DataHub charts. Disabled by default because reports can be numerous and are independent from dossier visualization extraction.",
      "title": "Extract Reports",
      "type": "boolean"
    },
    "extract_report_definitions": {
      "default": true,
      "description": "Whether to fetch report definitions for source dataset, metric, and attribute details when `extract_reports` is enabled.",
      "title": "Extract Report Definitions",
      "type": "boolean"
    },
    "extract_independent_reports": {
      "default": false,
      "description": "Whether to extract reports not referenced by any ingested dashboard. By default only dashboard-linked reports are ingested (`report_pattern` still applies), so scoping dashboards also scopes reports. The linkage comes from `extract_dashboard_dependencies`; when dashboards or dependencies are not extracted, all matching reports are ingested.",
      "title": "Extract Independent Reports",
      "type": "boolean"
    },
    "extract_cubes": {
      "default": true,
      "description": "Whether to extract embedded dashboard datasets as DataHub datasets.",
      "title": "Extract Cubes",
      "type": "boolean"
    },
    "extract_lineage": {
      "default": true,
      "description": "Whether to emit dataset-to-chart lineage when resolved from definitions.",
      "title": "Extract Lineage",
      "type": "boolean"
    },
    "extract_visualization_details": {
      "default": true,
      "description": "Whether to execute dashboards and fetch per-visualization runtime definitions to resolve dataset-to-visualization lineage when the static dashboard definition does not include dataset IDs.",
      "title": "Extract Visualization Details",
      "type": "boolean"
    },
    "extract_source_warehouses": {
      "default": true,
      "description": "Whether to call the MicroStrategy datasource management APIs to discover project source warehouse names, source types, database versions, DBMS names, and connection metadata.",
      "title": "Extract Source Warehouses",
      "type": "boolean"
    },
    "extract_dashboard_dependencies": {
      "default": true,
      "description": "Whether to call metadata search lineage APIs for direct dashboard components such as metrics, attributes, filters, and functions.",
      "title": "Extract Dashboard Dependencies",
      "type": "boolean"
    },
    "extract_metric_expressions": {
      "default": true,
      "description": "Whether to fetch metric model definitions with expression tokens and attach expression metadata to metric schema fields when the MicroStrategy principal has access.",
      "title": "Extract Metric Expressions",
      "type": "boolean"
    },
    "extract_derived_metrics": {
      "default": true,
      "description": "Whether to surface derived metrics (grid columns marked `derived: true`) as schema fields on the dataset backing their column group, tagged `Derived`. When the dataset is a report, its definition is fetched (GET /api/model/reports/{id}, falling back to GET /api/v2/reports/{id}) so report-level derived metrics carry the report's object name and formula; every derived metric the report defines is emitted, not only those a grid displays. Derived metrics no definition exposes are visualization-local and carry provenance but no expression. Adds one or two API calls per distinct report-backed dataset per project. Grid input requires `extract_lineage` and `extract_visualization_details`.",
      "title": "Extract Derived Metrics",
      "type": "boolean"
    },
    "extract_metric_formula_lineage": {
      "default": false,
      "description": "Whether to parse `{Metric Name}` references out of catalog metric expressions (fetched via `extract_metric_expressions`) and emit field-to-field lineage from a metric to the sibling fields it references on the same dataset. Best effort: references to objects that are not fields of the dataset are counted in the report and skipped. Disabled by default.",
      "title": "Extract Metric Formula Lineage",
      "type": "boolean"
    },
    "extract_model_lineage": {
      "default": true,
      "description": "Whether to attempt modeling/table API access needed for logical table and source warehouse lineage. If privileges are missing, the connector reports the failure and continues.",
      "title": "Extract Model Lineage",
      "type": "boolean"
    },
    "extract_warehouse_lineage": {
      "default": false,
      "description": "Whether to execute dashboard/dossier SQL-view APIs and emit upstream coarse table-level lineage from MicroStrategy datasets to source warehouse datasets parsed from SQL. Disabled by default because this is not field-level metric, attribute, or fact lineage. The connector discovers the warehouse platform from MicroStrategy datasource metadata and does not store raw SQL.",
      "title": "Extract Warehouse Lineage",
      "type": "boolean"
    },
    "extract_report_sql_lineage": {
      "default": false,
      "description": "Whether to execute report SQL-view APIs and emit coarse table-level lineage from report source datasets to source warehouse datasets. Disabled by default for the same reason as `extract_warehouse_lineage`. Field-level model lineage (`extract_model_lineage` with `extract_lineage`) does not need it: without report SQL, fields the model maps to a single table still get column lineage; with it, the tables the SQL read narrow the rest.",
      "title": "Extract Report Sql Lineage",
      "type": "boolean"
    },
    "extract_document_dataset_sql_lineage": {
      "default": false,
      "description": "Whether to emit dataset-to-warehouse lineage for the datasets of Report Services documents. A document's datasets are grid reports, and the dossier SQL-view API answers a document instance with views that carry no SQL, so each report-backed dataset's SQL is read through a report instance instead (`POST /api/v2/reports/{id}/instances`, `GET /api/v2/reports/{id}/instances/{instance}/sqlView`, then `DELETE` of the instance) and parsed like a dossier SQL view. Creating a report instance may execute the report against the warehouse: one execution per distinct report per run (a report shared by several documents is read once), subject to `warehouse_lineage_sql_timeout_seconds` and `max_consecutive_execution_timeouts`. Cube datasets have no report SQL view and are skipped. Requires `extract_warehouse_lineage`. Off by default: document datasets then get no warehouse lineage from SQL, but still get model field lineage from `extract_model_lineage` (with `extract_lineage`) for fields the model maps to a single table.",
      "title": "Extract Document Dataset Sql Lineage",
      "type": "boolean"
    },
    "resolve_report_metrics_via_instance": {
      "default": false,
      "description": "Whether to read report Modeling definitions through a Modeling-service report instance (`POST /api/model/reports/{id}/instances`, passed in the `X-MSTR-MS-Instance` header), so derived metrics can be resolved; without it the definition is read statically and on some tenants carries no metric expressions. It also enables reading document-level derived metrics (defined in a dossier or document on top of a dataset) from the Modeling document definition, which is otherwise never consulted for them; that endpoint is not in Strategy's published API specification and has no instance route, so it is read statically. Off by default because it adds instance create and delete calls for every report-backed dataset.",
      "title": "Resolve Report Metrics Via Instance",
      "type": "boolean"
    },
    "warehouse_lineage_sql_timeout_seconds": {
      "default": 180,
      "description": "HTTP timeout in seconds for SQL-view APIs. These calls can be slower than metadata definition APIs because MicroStrategy must create and resolve a dashboard instance.",
      "exclusiveMinimum": 0,
      "title": "Warehouse Lineage Sql Timeout Seconds",
      "type": "integer"
    },
    "answer_report_prompts_with_defaults": {
      "default": false,
      "description": "Answer a prompted report's prompts with their default answers when its SQL view is refused (HTTP 406) for unanswered prompts, so the report gets warehouse lineage. Reports with a required prompt that has no default are still skipped. Off by default because answering prompts may start the report's execution against the warehouse.",
      "title": "Answer Report Prompts With Defaults",
      "type": "boolean"
    },
    "answer_dashboard_prompts": {
      "default": true,
      "description": "Answer a dashboard's prompts when its visualizations are refused (HTTP 406) for unanswered prompts, so their details can be read. Each prompt gets its `dashboard_prompt_answers` entry, else its default, else (for a required element prompt) the first element MicroStrategy lists; other prompts are left unanswered. Reading the visualizations afterwards runs the dashboard against the warehouse, bounded by `warehouse_lineage_sql_timeout_seconds` and `max_consecutive_execution_timeouts`.",
      "title": "Answer Dashboard Prompts",
      "type": "boolean"
    },
    "dashboard_prompt_answers": {
      "additionalProperties": {
        "items": {
          "type": "string"
        },
        "type": "array"
      },
      "description": "Element names to answer dashboard element prompts with, keyed by prompt name or ID. Applies to element prompts only; a name that is not listed leaves the prompt unanswered.",
      "title": "Dashboard Prompt Answers",
      "type": "object"
    },
    "dashboard_instance_resolve_only": {
      "default": false,
      "description": "Whether to create dossier and document instances with `resolveOnly: true`, which Strategy documents as resolving the dashboard without executing it. Instances back visualization runtime details and SQL-view warehouse lineage; executing them runs the dashboard's queries against the warehouse and can take minutes per dashboard. Off by default until verified to return the same runtime grid and SQL view as an executed instance.",
      "title": "Dashboard Instance Resolve Only",
      "type": "boolean"
    },
    "max_consecutive_execution_timeouts": {
      "default": 3,
      "description": "Stop executing dashboards and reports in a project after this many consecutive instance creations time out (`warehouse_lineage_sql_timeout_seconds`). The remaining content in that project is still ingested, without visualization runtime details or SQL-view lineage. Bounds a run against a project of heavy content that never finishes executing. 0 disables the limit.",
      "minimum": 0,
      "title": "Max Consecutive Execution Timeouts",
      "type": "integer"
    },
    "emit_dashboard_dataset_edges": {
      "default": false,
      "description": "Emit DashboardInfo.datasetEdges as a fallback. Disabled by default because BI dashboards with many datasets make lineage views noisy. Governs dossiers only; see `emit_document_dataset_edges` for Report Services documents.",
      "title": "Emit Dashboard Dataset Edges",
      "type": "boolean"
    },
    "emit_document_dataset_edges": {
      "default": true,
      "description": "Whether to record a Report Services document's datasets as DashboardInfo.datasetEdges, so the document lists its datasets and lineage reads dataset -> document. The REST API exposes no visualizations for a document (its definition lists layouts as chapters without pages), so unlike a dossier it has no charts to carry dataset lineage; without these edges the document is an empty page. When charts and lineage are extracted, a dataset that one of the document's charts already reads gets no direct edge, so lineage reads dataset -> chart -> document once. Independent of `emit_dashboard_dataset_edges`, which keeps governing dossiers.",
      "title": "Emit Document Dataset Edges",
      "type": "boolean"
    },
    "emit_chapter_page_structured_properties": {
      "default": false,
      "description": "Also record each dossier visualization chart's chapter and page as DataHub structured properties, so charts can be filtered by chapter and page in search and the placement is read by AI tools: `io.acryl.microstrategy.chapter` (MicroStrategy Chapter, text), `io.acryl.microstrategy.page` (MicroStrategy Page, text) and `io.acryl.microstrategy.pagePosition` (MicroStrategy Page Position, a number: the page's 1-based position within its chapter, the same value as the `microstrategyPageIndex` custom property). The `microstrategyChapter` and `microstrategyPage` custom properties are emitted regardless. The three property definitions (applicable to charts) are created in DataHub on the first run with this flag on and re-emitted unchanged after that; each run replaces the chart's structured property values with these. A visualization the dossier does not place on a page gets no values. Default is false.",
      "title": "Emit Chapter Page Structured Properties",
      "type": "boolean"
    },
    "extract_usage_statistics": {
      "default": false,
      "description": "Whether to extract dashboard and report usage statistics (view counts, unique users, per-user counts) by querying the MicroStrategy Platform Analytics telemetry cube. Requires the Platform Analytics project to be enabled on the environment (standard on MicroStrategy Cloud) and readable by the ingestion principal. Disabled by default.",
      "title": "Extract Usage Statistics",
      "type": "boolean"
    },
    "usage_lookback_days": {
      "default": 14,
      "description": "How many days of usage history to request from the Platform Analytics cube. The shipped aggregate cube typically retains a 14-day rolling window, so larger values only help when the environment retains more history.",
      "exclusiveMinimum": 0,
      "maximum": 365,
      "title": "Usage Lookback Days",
      "type": "integer"
    },
    "platform_analytics_project_name": {
      "default": "Platform Analytics",
      "description": "Name of the MicroStrategy project that hosts Platform Analytics telemetry. Only change this if the environment renamed the standard project.",
      "title": "Platform Analytics Project Name",
      "type": "string"
    },
    "usage_cube_name": {
      "default": "Platform Analytics (Agg)",
      "description": "Name of the Platform Analytics cube to query for usage. The default is the aggregate telemetry cube shipped with Platform Analytics; a custom cube works as long as it exposes Date, Project, Object, and User attributes and an executions metric.",
      "title": "Usage Cube Name",
      "type": "string"
    },
    "usage_query_timeout_seconds": {
      "default": 180,
      "description": "HTTP timeout in seconds for Platform Analytics cube query calls. Cube execution is server-side work and can be slower than metadata definition APIs.",
      "exclusiveMinimum": 0,
      "title": "Usage Query Timeout Seconds",
      "type": "integer"
    },
    "emit_semantic_model_entities": {
      "default": false,
      "description": "If true, additionally emit one `semanticModel` entity per project (logical datasets with subtype `Semantic Model Dataset`, one per MicroStrategy logical table, plus a `metric` entity per project-wide Base/Derived/Consolidated metric with lineage resolved from its expression). This is additive: existing report/dashboard/dataset emission is unaffected. Default is false. Requires a DataHub server that registers semanticModel/metric (Cloud >= 2.1.0, or OSS with `METRICS_ENABLED=true`) and `extract_model_lineage` access to the MicroStrategy modeling APIs.",
      "title": "Emit Semantic Model Entities",
      "type": "boolean"
    },
    "semantic_model_metric_scope": {
      "$ref": "#/$defs/SemanticModelMetricScope",
      "default": "all",
      "description": "`all` emits every catalog metric in the semantic model. `referenced` emits only the metrics the ingested dashboards and reports use, plus the metrics those are built from."
    },
    "tag_measures_and_dimensions": {
      "default": true,
      "description": "Tag metric fields as Measure, attribute fields as Dimension, and date/time attribute forms as Temporal.",
      "title": "Tag Measures And Dimensions",
      "type": "boolean"
    },
    "ingest_owner": {
      "default": true,
      "description": "Whether to map API owner fields to DataHub ownership aspects.",
      "title": "Ingest Owner",
      "type": "boolean"
    },
    "dataset_field_order": {
      "default": "report",
      "description": "Order of the schema fields emitted for each dataset. `report` (the default) mirrors Strategy's own Datasets panel: the attributes first, then the metrics, each run sorted by the name the report displays, with report-derived metrics sorted in among the catalog ones. `alphabetical` sorts every field by name in a single run, the behaviour of earlier releases. Either way the DataHub schema tab re-sorts the fields alphabetically when the column header is clicked.",
      "enum": [
        "report",
        "alphabetical"
      ],
      "title": "Dataset Field Order",
      "type": "string"
    },
    "dataset_identity": {
      "$ref": "#/$defs/MicroStrategyDatasetIdentity",
      "default": "per_dashboard",
      "description": "What one dataset entity represents. `per_dashboard` keys each dataset by the dossier or document that embeds it. `per_report` keys one dataset per report per project. Switching changes every dataset URN, so with stateful ingestion the previous entities are soft-deleted on the next run."
    },
    "datasource_platform_mapping": {
      "additionalProperties": {
        "$ref": "#/$defs/ConnectionPlatformConfig"
      },
      "description": "Optional mapping from MicroStrategy datasource or connection name to the platform, platform instance, environment, and URN casing that warehouse was ingested under. MicroStrategy can hold several connections to the same warehouse platform (for example a prod and a dev Snowflake account), so keying by connection name lets each resolve to the right instance. Entries are matched against the datasource's connection name first, then its datasource name. `default_database` and `default_schema` fill in names that MicroStrategy leaves out. Datasources with no entry auto-detect their platform and use this connector's `env`, no platform instance, and lowercase URNs.",
      "title": "Datasource Platform Mapping",
      "type": "object"
    },
    "cube_platform_mapping": {
      "additionalProperties": {
        "$ref": "#/$defs/ConnectionPlatformConfig"
      },
      "description": "Optional mapping from cube name or object ID to the warehouse its published SQL reads, for super cubes of imported data, whose connection Strategy does not expose. Intelligent cubes resolve it from the project schema unless mapped here. `platform` is required. Live-connect cubes have no published SQL.",
      "title": "Cube Platform Mapping",
      "type": "object"
    },
    "metric_glossary_term_mapping": {
      "additionalProperties": {
        "type": "string"
      },
      "description": "Optional explicit mapping from MicroStrategy metric ID or name to DataHub glossary term URN.",
      "title": "Metric Glossary Term Mapping",
      "type": "object"
    },
    "attribute_glossary_term_mapping": {
      "additionalProperties": {
        "type": "string"
      },
      "description": "Optional explicit mapping from MicroStrategy attribute/form ID or name to DataHub glossary term URN.",
      "title": "Attribute Glossary Term Mapping",
      "type": "object"
    },
    "skip_unchanged_objects": {
      "default": false,
      "description": "Skip re-reading dashboards (dossiers and documents) and standalone reports that have not changed since the last successful run. An object is skipped only when its version, last-modified time, name, owner, description, certification and folder path, the same properties of every report, cube and metric it uses, the project's warehouse datasources and their connections' database and schema (and its logical tables when `extract_model_lineage` is on), the recipe and the connector version all match the previous run, and every entity it emitted is still present in DataHub with the same change fingerprint. The fingerprint is written to the `microstrategyFingerprint` custom property of each dashboard, report chart and report dataset, only while this option is on. Under `dataset_identity: per_report`, a shared report dataset is re-emitted together with every dashboard that uses it whenever any of them changes. Skipped entities are kept during stale entity removal and keep receiving usage statistics. Requires stateful ingestion and a DataHub graph connection; otherwise a warning is reported and everything is read. Changes that leave these properties untouched are not detected: for example a warehouse table's columns changing in DataHub, an attribute or fact edit, a metric nested inside a used metric, a logical table change while `extract_model_lineage` is off, a transformer added to the recipe (it only applies to re-read objects), or new connector code in a development build, which always reports the same version. A write the sink rejects is not retried while the object stays unchanged, unless that entity's status or stamp is missing from DataHub. To force a full re-read, run once with `stateful_ingestion.ignore_old_state: true` or with this option off.",
      "title": "Skip Unchanged Objects",
      "type": "boolean"
    }
  },
  "required": [
    "base_url"
  ],
  "title": "MicroStrategyConfig",
  "type": "object"
}
```





### Capabilities

#### Lineage Behavior

By default, the connector emits lineage from MicroStrategy datasets to visualizations by setting `ChartInfo.inputs` and `ChartInfo.inputEdges`. When visualization metadata exposes metric and attribute references, it also emits chart `InputFields` pointing at the MicroStrategy dataset fields used by each visualization. It does not emit direct dataset-to-dashboard edges because those edges can make DataHub lineage views noisy for large BI dashboards.

Set `emit_dashboard_dataset_edges: true` if you want every dossier dataset to appear directly upstream of the dossier as fallback lineage.

Report Services documents are the exception. The document definition API returns a document's layouts as chapters without pages and no visualizations anywhere in the response, so a document is emitted as a dashboard with no charts and nothing to carry its dataset lineage. The connector therefore records a document's datasets directly as `DashboardInfo.datasetEdges` (`emit_document_dataset_edges`, enabled by default): the document page lists its datasets and lineage reads dataset -> document, continuing to warehouse tables when `extract_document_dataset_sql_lineage` is on. This is governed by `emit_document_dataset_edges` alone -- `emit_dashboard_dataset_edges` keeps governing dossiers, so a recipe that leaves the dossier fallback off still links its documents. The layout names are recorded on the document as the `microstrategyLayouts` (in definition order, separated by `; `) and `microstrategyLayoutCount` custom properties, and the ingestion report counts the edges in `document_dataset_edges`. When a document instance does return visualizations and charts and lineage are extracted, a dataset that one of its charts already reads gets no direct edge, so lineage reads dataset -> chart -> document once; `dashboard_dataset_edges_covered_by_charts` counts the edges left out.

The definition APIs do not expose a visualization's dataset binding directly, so the connector resolves it in tiers. First it reads the modeling document API: derived metrics and attributes are scoped to a single dataset, so a visualization grid referencing them identifies its source dataset with certainty. For compound-grid visualizations, the connector then binds each column group (`columnSets`) to its backing dataset using the page name, group-name tokens, the group's member object IDs, and — when the page's datasets correspond one-to-one with the groups — elimination for the leftover pair; a partially bound grid keeps its resolved groups and counts the rest in the `column_sets_unbound` report counter. When neither applies, the connector falls back to inferring the binding from shared object references and name tokens. If that inference cannot exclude any dataset (for example, dashboards built from one cube per time period where all cubes share one object catalog), the visualization is treated as unresolved and gets no dataset inputs rather than an all-to-all fan-out; use `emit_dashboard_dataset_edges: true` to keep such dashboards connected to their datasets.

When `extract_visualization_details: true`, the connector creates a dashboard instance and calls the v2 visualization definition endpoint to resolve dataset-to-visualization lineage when the static dashboard definition does not include dataset IDs. Use `dashboard_pattern` to scope live validation runs, for example:

```yaml
dashboard_pattern:
  allow:
    - "^Quarterly Business Review$"
```

#### Reports

Set `extract_reports: true` to ingest MicroStrategy reports as DataHub chart entities with the `Report` subtype. Report extraction is disabled by default because report libraries can be much larger than curated dossiers. Use `report_pattern` (by name) or `folder_path_pattern` (by folder path) to scope report extraction.

When dashboards are also extracted, only reports referenced by an ingested dashboard are ingested by default, so scoping dashboards with `dashboard_pattern` scopes reports too. Linked reports are fetched directly by id rather than by enumerating the project's report library, so large report libraries do not slow down scoped runs. Set `extract_independent_reports: true` to also ingest reports not used by any dashboard (every report matching `report_pattern`); this enumerates the full report library. This scoping relies on `extract_dashboard_dependencies` for the dashboard-to-report linkage; without it, or without dashboard extraction, all matching reports are ingested.

When report definitions expose source and `availableObjects` metadata, the connector emits a report-scoped MicroStrategy source dataset containing the report metrics, attributes, and attribute forms. Report lineage uses `ChartInfo.inputs`, `ChartInfo.inputEdges`, and chart `InputFields` from that report source dataset to the report chart.

If `extract_dashboard_dependencies: true` and `extract_reports: true`, dashboards that expose report dependencies link to the matching report chart entities. Reports are a separate lineage path from dossier visualizations:

```text
Dashboard/Dossier -> Visualization -> MicroStrategy Dataset
Dashboard/Dossier -> Report -> MicroStrategy Report Source Dataset
```

Set `extract_report_sql_lineage: true` only when you also want optional coarse report source dataset -> warehouse table lineage from the report SQL-view API. This setting is disabled by default and does not emit direct warehouse edges to reports or dashboards.

A prompted report's SQL view is refused with HTTP 406 until its prompts are answered, so by default such a report gets no warehouse lineage and the run warns "Prompted Report Skipped for Warehouse Lineage". Set `answer_report_prompts_with_defaults: true` to answer each prompt that has a default (`PUT /api/reports/{id}/instances/{instance}/prompts/answers` with `useDefault`) and read the SQL view again; optional prompts without a default are left unanswered. A report is skipped when a required prompt has no default, when none of its prompts has a default, or when its SQL view is still refused after answering. Strategy does not document whether answering the last prompt starts the report's execution against the warehouse, so treat it like report instance creation: `warehouse_lineage_sql_timeout_seconds` and `max_consecutive_execution_timeouts` apply. The ingestion report counts `prompted_report_sql_views`, `prompted_reports_answered`, `prompted_reports_without_defaults` and `prompted_reports_still_prompted`.

A prompted dashboard's visualizations are refused the same way, so by default (`answer_dashboard_prompts: true`) the connector answers the prompts once per dashboard and reads the visualizations again. Each prompt is answered with its `dashboard_prompt_answers` entry (element names, keyed by prompt name or ID), else its default, else, for a required element prompt, the first element Strategy lists. `dashboard_prompt_answers` applies to element prompts only; object, level and value prompts are answered only from their defaults. When a configured element name is not listed for its prompt, the prompt is left unanswered (warning "Configured Dashboard Prompt Answer Not Found") rather than falling back to its default, so a typo is reported instead of silently replaced. Element prompts only filter data, so the answer does not change which attributes and metrics a visualization uses. Optional prompts without an answer are left unanswered. A dashboard with a required prompt that cannot be answered, or any prompted dashboard when `answer_dashboard_prompts: false`, keeps only what the dashboard definition gives and the run warns "Prompted Dashboard Visualization Not Read"; it still counts as read, so `skip_unchanged_objects` skips it while it is unchanged. Reading a visualization after its prompts are answered runs the dashboard against the warehouse, with `dashboard_instance_resolve_only` too, since that setting only applies to creating the instance. A default answer can select a wide range, such as a default time filter, so these reads use `warehouse_lineage_sql_timeout_seconds` with a single attempt and count towards `max_consecutive_execution_timeouts`. A failed prompt listing, answer or read leaves the dashboard partly read, so the next run tries it again. The ingestion report counts `dashboard_prompts_answered` and `visualizations_prompt_blocked`.

```yaml
dashboard_prompt_answers:
  "Enter Location": ["1020"]
```

#### Dataset Identity

By default (`dataset_identity: per_dashboard`) a dataset is keyed by the dossier or document that embeds it, so a report used by several dashboards appears once per dashboard. Set `dataset_identity: per_report` to get one dataset per report per project, keyed `<project>.<report>`, which every visualization that uses the report links to. Independent reports under `per_report` need both `extract_reports` and `extract_independent_reports`. Under `per_report`:

- With `extract_reports`, no `Report` chart or report-scoped source dataset is emitted. The report's owner (with `ingest_owner`) is set on the report dataset, and the report's usage is emitted as `DatasetUsageStatistics` on that dataset instead of `ChartUsageStatistics` (`totalSqlQueries` is not set).
- A report dataset that fails to emit is skipped and reported as a failure, which also skips stale-entity removal for that run.
- A dashboard's dependency on a report that its datasets do not include is not linked.

Switching changes every dataset URN, so raise `stateful_ingestion.fail_safe_threshold` for the run that switches. The design note is `dataset_identity.md` in the connector's source directory (`metadata-ingestion/src/datahub/ingestion/source/microstrategy/`).

#### Source Warehouses

When `extract_source_warehouses: true`, the connector calls MicroStrategy datasource management APIs for each project and records a source warehouse summary on the project container. The summary includes the datasource count, source database types, datasource types, and DBMS names exposed by MicroStrategy.

If a dashboard dataset payload includes a direct source warehouse reference, the connector also records datasource ID, datasource name, source type, database version, DBMS name, connection ID/name, and available database/schema context as dataset custom properties.

When `extract_warehouse_lineage: true`, the connector executes the dashboard/dossier SQL-view API and emits coarse upstream lineage from each MicroStrategy dataset to the physical warehouse datasets parsed from SQL. When field-level model lineage resolves for a dataset, its table-level upstreams are restricted to the tables evidenced by field lineage — tables the SQL only joins for filtering (dimension lookups, calendar subqueries) are not emitted as upstreams. Datasets without field-level lineage keep the full SQL-derived table set. It does not store raw SQL or connection strings. This setting is disabled by default because SQL-view lineage is table-level and does not prove field-level metric, attribute, or fact lineage. The connector uses dataset-level source warehouse metadata when MicroStrategy provides it. It only falls back to project-level datasource metadata when the project resolves to one unambiguous warehouse context, so multi-source projects do not get broad dataset-to-table edges from an arbitrary datasource. The resulting lineage shape is:

```text
Dashboard/Dossier -> Visualization -> MicroStrategy Dataset -> Warehouse Dataset
```

Report Services documents (as opposed to dossiers) get no warehouse lineage from that path: the dossier SQL-view API answers a document instance with dataset views that carry no SQL, so the connector does not call it for documents. A document's datasets are grid reports, so set `extract_document_dataset_sql_lineage: true` (together with `extract_warehouse_lineage`) to read each report-backed dataset's SQL through a report instance instead -- `POST /api/v2/reports/{id}/instances`, `GET /api/v2/reports/{id}/instances/{instance}/sqlView`, then `DELETE` of the instance, the same sequence `extract_report_sql_lineage` uses -- and attach the parsed upstreams to the document-scoped dataset. Creating a report instance may execute the report against the warehouse, one execution per distinct report per run: a grid report shared by several documents is read once and its lineage attached to every document-scoped dataset that embeds it, and a failed read is not retried for the next document. `warehouse_lineage_sql_timeout_seconds` and `max_consecutive_execution_timeouts` apply. Cube datasets have no report SQL view and are skipped. The ingestion report counts `document_dataset_sql_views_scanned`, `document_dataset_sql_views_parsed`, `document_dataset_sql_views_reused`, `document_dataset_sql_view_failures` and `document_datasets_skipped_not_grid_report`. Disabled by default; document datasets then get no warehouse lineage from SQL, but still get model field lineage for fields the model maps to a single table.

The connector intentionally keeps direct `DashboardInfo.datasetEdges` disabled by default for dossiers so they do not draw edges directly to every dataset in DataHub lineage views; documents, which have no charts, get them by default (see Lineage Behavior).

#### Dependency and Model Lineage Enrichment

When `extract_dashboard_dependencies: true`, the connector uses MicroStrategy metadata search lineage APIs to record direct dashboard component dependency summaries, including dependency counts by MicroStrategy object type.

When `extract_metric_expressions: true`, the connector fetches accessible metric model definitions and stores expression token summaries in metric field `jsonProps`.

When `extract_model_lineage: true`, the connector probes modeling table APIs needed for logical table and physical source warehouse lineage. Missing privileges are reported as warnings and counters; the connector continues with dashboard, dataset, metric, and source warehouse metadata. With `emit_semantic_model_entities` enabled, a 403 on the model tables endpoint fails the run instead (see Semantic Model). With `extract_lineage` also on, a dataset whose SQL was not read still gets column lineage from the model for each attribute or fact that maps to exactly one warehouse table, and the tables behind those columns become its upstreams. A field the model maps to several tables gets no lineage, because the model does not say which table a report read. The warehouse URNs are built from the datasource, so the edges join the warehouse datasets whenever that source is ingested, even if it has not run yet.

Warehouse table URNs are lowercased unless the datasource's `datasource_platform_mapping` entry sets `convert_urns_to_lowercase: false`, which keeps MicroStrategy's casing. When the warehouse was ingested with mixed or upper case, so neither choice matches every table, enable the pipeline-level [`flags.auto_resolve_lineage_urns`](/docs/metadata-ingestion/docs/dev_guides/lineage_urn_casing) with the warehouse platform in `upstream_platforms`. It reconciles the upstream table and column URNs it can resolve with the casing of the dataset already in DataHub; a reference with no match, or several, is left as is, and column casing needs that dataset's schema. It needs a DataHub connection and a server on v1.7.0 or later whose dataset aliases backfill has succeeded.

`convert_column_urns_to_lowercase` sets the column casing of model field lineage separately from `convert_urns_to_lowercase`, per datasource in `datasource_platform_mapping`. It only applies when DataHub has no schema for the warehouse table; when it has one, the column URN uses the casing stored there. It defaults to `convert_urns_to_lowercase`. It does not change the columns of dossier SQL-view lineage, whose casing comes from the SQL parser.

With `extract_model_lineage: true`, the dossier SQL-view API is read for dashboard datasets even when `extract_warehouse_lineage` is off, because the SQL-derived tables are what anchor model field edges to a warehouse table. A table-level upstream is emitted only for a table that a model field edge also resolves to, so `extract_warehouse_lineage: false` still keeps tables without field-level lineage out of the graph. Those SQL views are counted in the same `warehouse_lineage_sql_views_*` counters as warehouse lineage.

Logical tables take their warehouse from their primary datasource when a project has several source warehouses. The table is matched to a project datasource by exact ID, then by exact name; if more than one datasource matches, the table gets no warehouse lineage. Datasources are compared after their connection's database and schema are applied, and count as one warehouse only when the whole resolved warehouse matches: platform, platform instance, env, database, schema and URN casing. A datasource of an unrecognized type that `datasource_platform_mapping` does not map counts as its own warehouse, so its tables get no warehouse lineage rather than another datasource's platform. The `model_tables_resolved_by_datasource` and `model_tables_without_warehouse_context` report counters show the result.

Dataset SQL-view lineage and logical table lineage build table URNs from the same database and schema: the datasource's own, overridden by its connection's. Connections are looked up once per project, which adds one API call per connection. If a connection lookup fails and neither the datasource nor its defaults can qualify a bare table name, the datasource is skipped (`datasources_skipped_without_database`) instead of emitting lineage to a table URN with a guessed database. `default_database` and `default_schema` in `datasource_platform_mapping` fill in a database or schema that neither the connection nor the datasource names; a name MicroStrategy provides always wins over the default. A `default_database` also stops that skip. On platforms whose names are `database.schema.table` (Snowflake, BigQuery, Databricks, SQL Server, Postgres, Redshift, Trino, Presto), logical table names need a database, so `default_schema` alone does not produce logical table lineage there. On Oracle, `default_schema` alone gives `schema.table`. Athena and Teradata tables are `schema.table`. Athena ignores `default_database`; on Teradata, the database qualifies bare table names when no schema is set. The MicroStrategy namespace is never used as a database.

#### Semantic Model

Set `emit_semantic_model_entities: true` to additionally emit each project's schema as a first-class `semanticModel` entity, separate from the dashboard/report datasets described above. Attributes and Facts are project-wide MicroStrategy schema objects reusable across every report and cube in a project, so the project — not any one report — is the unit of a semantic model:

- One `semanticModel` entity per project.
- One logical dataset (subtype `Semantic Model Dataset`) per MicroStrategy logical table, with attributes emitted as `Dimension`-annotated fields and facts as `Measure`-annotated fields. Each logical dataset carries coarse upstream lineage to its physical warehouse table when a warehouse context is resolved for that table (see Dependency and Model Lineage Enrichment). A logical view (a logical table defined by SQL) takes its upstreams from parsing that SQL instead. Tables the SQL names without the database or schema its platform needs, when the datasource gives no default, are skipped (`sql_upstreams_skipped_unqualified`), as is `DUAL` on Oracle, MySQL and MariaDB. A physical table whose name cannot be fully qualified, or a logical view with no SQL, gets no upstream (`semantic_model_tables_without_warehouse_name`).
- One `metric` entity per project metric (Base, Derived/Compound, and Consolidated), with lineage resolved from the metric's own expression: a Base metric's `metricUpstreams` point at the logical dataset(s) backing the facts/attributes it reads; a Derived/Compound metric's `metricRelationships.derivedFrom` points at the `metric` entities it is computed from; a Consolidated metric resolves its consolidation's attribute references (one extra API call per distinct consolidation, cached across metrics that share one) and sets `metricUpstreams` from those. Each metric also carries column lineage (`metricUpstreams.fieldUpstreams`) to the fact and attribute fields it reads, on every logical dataset that exposes them. A fact or attribute that no logical table exposes is counted in `semantic_model_metric_upstream_fields_unresolved`.
- Relationships between logical datasets, derived from MicroStrategy's attribute hierarchy API: an attribute shared across more than one logical table triggers a lookup of that attribute's parent/child relationships, and a `semanticModelRelationship` is emitted when the two ends resolve to different tables (a hierarchy encoded entirely within one lookup table's columns has nothing to join, so no relationship is emitted for that case).

This is additive: it does not change the dashboard/report/dataset emission described elsewhere on this page, and is disabled by default. It requires `extract_model_lineage` access to the MicroStrategy modeling APIs (the same access `extract_model_lineage` already needs) and a DataHub server that registers `semanticModel`/`metric` (Cloud >= 2.1.0, or OSS with `METRICS_ENABLED=true`).

A failed metric search or model tables read marks the run as failed and skips stale-entity removal, so previously ingested metrics are kept. A metric whose own model cannot be fetched is listed in `failed_metric_model_ids`. If DataHub already has that metric, its previous expression and upstream lineage are kept and the metric is only marked as seen (`metrics_kept_after_model_failure`); a metric DataHub has never seen is emitted without expression or upstream lineage. When DataHub cannot be queried (no DataHub connection, such as a file sink, or a failed lookup), the metric is skipped instead (`metrics_skipped_after_model_failure`) so nothing is overwritten. A failed lookup also fails the run, as does having no DataHub connection while stale-entity removal is enabled. After 20 metric model failures in a row the connector stops reading that project's metrics and fails the run; requests already sent when that happens are finished or abandoned, so up to `max_workers` more metric models may be requested. A 403 on the model tables endpoint for a project fails the run; exclude projects without modeling access with `project_pattern`.

Datasets and charts are linked to the semantic model metrics they use with an `upstreamMetrics` aspect, so lineage runs from the warehouse through the logical datasets and metrics to the reports and dossiers that use them. A dataset or chart is only linked to metrics DataHub has after the run (emitted, or kept after a failed model read); a report-level derived metric has no metric entity and is not linked. The links are written in full each run, so a metric a dataset stops using is unlinked, but only when the metric pass read the whole scope; a failed metric search or a tripped failure limit leaves the previous links in place. When `emit_semantic_model_entities` is turned off and DataHub still has this instance's MicroStrategy metrics, the next run clears these links on the datasets and charts it reads, as stale-entity removal soft-deletes the metrics. Without a `platform_instance`, MicroStrategy metrics from any instance count, so the links keep being rewritten empty while another instance's metrics exist. If that lookup in DataHub fails, the run fails and stale-entity removal is skipped; without a DataHub connection the links are not cleared. A chart whose runtime visualization detail could not be read keeps its previous links that run. `metric_consumers_linked` and `metric_consumer_edges_emitted` count them.

By default every metric in the project catalog is emitted. Set `semantic_model_metric_scope: referenced` to emit only the metrics used by the datasets of the dashboards and reports in scope, plus every metric those are built from; no other metric definitions are fetched, and the metrics left out are counted in `semantic_model_metrics_out_of_scope`. With `skip_unchanged_objects`, a skipped dashboard or report keeps the metrics it used last time. When a kept metric's model cannot be read, the metrics it was built from are taken from DataHub so they stay in scope. Changing the scope re-reads every object on the next run, and metrics that fall out of scope are soft-deleted by stale-entity removal. On a large catalog that switch can remove more than the `stateful_ingestion.fail_safe_threshold` share of entities (75% by default), so stale-entity removal keeps them and fails the run, and every later run does the same. Raise the threshold for the run that switches scope, then set it back. If a read cannot see which metrics an object uses (the read failed, or a report definition or report dataset could not be read) and the object has no earlier record of them (for example on the first `referenced` run), every metric the last run emitted for its project is kept for that run. A read that only missed lineage still records the metrics it saw. `semantic_model_metric_scope: referenced` requires `emit_semantic_model_entities`, and `extract_dashboards` or `extract_reports`. The object is named in the "Kept Object Without Metric References" warning, the kept metrics are counted in `metrics_kept_for_unknown_references`, and stale-entity removal still runs for everything else.

#### Large projects and report counters

Report SQL, dataset lookups, derived metric definitions, metric models, and the SQL parse cache are dropped at the end of each project, so memory and temporary disk follow the largest project rather than the whole run; `cache_project_resets` counts the resets. Large entries spill to temporary disk.

Identical SQL is parsed once per project and reused for every dataset that shares it. `sql_parses_executed` counts actual parses, `sql_parse_cache_hits` and `sql_parse_failure_cache_hits` count reuse, and `report_sql_fetched` counts report SQL reads. A SQL view that fails to parse is reported once as a warning and counted in `sql_parse_failure_count`. `sqlglot_warnings_suppressed` counts the repetitive `Unsupported property` warnings that the SQL parser logs for MicroStrategy's volatile temp tables, which are hidden from the log.

`Failed to fetch upstream schemas from DataHub` and `Failed to fetch warehouse schema from DataHub` are warnings. Column lineage from the affected upstream tables is skipped for that SQL view, and the lookup is retried the next time the table is used (`warehouse_schema_lookup_failures`).

#### Concurrent requests

`max_workers` (default 4, at most 32) sets how many requests the connector sends to the Intelligence Server at once. Dashboards, reports and metrics are still emitted in the same order, and the output is the same as with `max_workers: 1`. Every concurrent dashboard or report read can execute it on the Intelligence Server, so each worker can hold an execution job and its working-set memory at the same time. Keep `max_workers` below the Intelligence Server's limits on concurrent jobs per user and per project, and lower it if the server reports job or memory limits being exceeded. Changing `max_workers` does not count as a recipe change for `skip_unchanged_objects`.

#### Incremental runs

Set `skip_unchanged_objects: true` to skip re-reading dashboards, standalone reports and per-report datasets that have not changed since the last run. It needs stateful ingestion and a DataHub connection (so not a file sink); without them a warning is reported and every object is read.

Each object's entities are stamped with a `microstrategyFingerprint` custom property, and an extra checkpoint job, `microstrategy_unchanged_objects`, records what each object emitted. On the next run an object is skipped only when its fingerprint matches, the stamp is still in DataHub, and every entity recorded for it still exists and is not soft-deleted. Otherwise it is read again.

The fingerprint covers the object's own metadata (name, owner, description, version, modification date, certification, folder path) and the same for every report, cube and metric it uses, the project's source warehouses and their connections' database and schema, the recipe options that shape the output, and the connector version. Changing the recipe or upgrading the connector therefore reads everything once; `auth`, timeouts, retries, page size and the usage statistics options do not count as changes. Patterns such as `dashboard_pattern` count too. Edits the fingerprint does not see, such as an attribute or fact change, a metric nested inside a used metric, or a transformer added to the recipe, take effect when the object is next read. A prompted report skipped by design counts as a complete read: prompt answering is off, a required prompt has no default, no prompt has a default, or the SQL view is still refused after answering. A prompt list that comes back empty does not count, so that report is read again.

A read that did not complete (a failed definition, SQL view, dependency, linked report or model table call, or a malformed visualization) is never stamped, so it is read again on the next run, and its previous entities are kept instead of being soft-deleted. If the saved checkpoint cannot be read, or is over `stateful_ingestion.max_checkpoint_state_size`, a warning is reported and the next run reads every object.

Removals are still detected: a dashboard or report that disappears from MicroStrategy, or is excluded by a pattern, has its previous entities soft-deleted by stale-entity removal as in a full run.

#### Subtypes

Entity subtypes follow MicroStrategy's own vocabulary, so a business user can filter DataHub by the kind of object they know. Dashboards are `Dossier` for a dossier (what Strategy now calls a dashboard) and `Document` for a Report Services document (object subtype 14081). Datasets are `Cube` for intelligent and super cubes (object subtypes 776 and 779) and `MicroStrategy Dataset` for a report used as a dataset; the distinction comes from the dataset's own object info lookup described under Folder Navigation, so a dataset whose lookup failed keeps `MicroStrategy Dataset`. Visualizations are `Visualization` and reports are `Report`.

#### Folder Navigation

The connector builds its browse hierarchy by walking each object's MicroStrategy folder ancestry, which reflects the metadata layer's internal folder names rather than the curated grouping Strategy Web's Library shows (favorites, "My Reports" vs. "Shared Reports", hidden system folders). With `use_predefined_folder_names: true` (the default), the connector resolves well-known folders via `GET /api/folders/preDefined` and reshapes the hierarchy to match Strategy Web: the folder Strategy Web calls "Shared Reports" (internally named "Reports") gets its MicroStrategy-assigned label everywhere — container identity (URN), `folder_pattern` matching, and display — and two system containers Strategy Web never shows are omitted entirely, with their children re-parented to the nearest kept ancestor: the project root folder (named after the project, which would render as a duplicate project level) and "Public Objects". If the predefined-folder lookup fails, the project's dashboards and reports are skipped and the run reports a failure, rather than filing them under raw-name containers with different URNs. Set `use_predefined_folder_names: false` to keep the raw metadata hierarchy (for example if you already ingested these folders and want to avoid the resulting container URN changes; see `docs/how/breaking-changes.md`).

Datasets embedded in a dossier (and report source datasets) are catalog objects in their own right -- reports or cubes with their own folder, which is frequently not the dossier's folder. The connector looks each dataset object up once per project (`GET /api/objects/{id}?type=3`) and places the dataset under its own folder ancestry, relabelled and pruned exactly like the dossier's path, so the breadcrumb matches where Strategy Web files the object. The dataset's "View in MicroStrategy" link opens the dataset object itself in Library when Library can render it (reports); intelligent and super cubes have no Library viewer, so they keep linking to the dossier or report that embeds them. If the object lookup fails, the dataset falls back to the dossier's folder and URL, keeps the `MicroStrategy Dataset` subtype, and the `dataset_object_lookup_failures` report counter is incremented.

With `dataset_identity: per_report` and `extract_cubes: true`, a report built on a cube (a view report, whose definition names the cube as its source) lists the cube's dataset as its upstream, so lineage runs from the cube to the report and its chart. A cube that only view reports read, and no dossier embeds, is emitted too, with its schema from `GET /api/v2/cubes/{id}`, so it is in the catalog even when its own warehouse lineage is unknown. The edge is only emitted when the cube's dataset is emitted, or kept unchanged, in the same run, and `view_report_cube_edges` counts it. Strategy's cube SQL view (`GET /api/v2/cubes/{id}/sqlView`) returns a published cube's SQL but not the connection it runs on. An intelligent cube (subtype 776) is built on the project schema, so with `extract_lineage` and `extract_warehouse_lineage` its SQL is parsed on the project's only warehouse, or, when the project has several, on the one datasource that every model table the SQL reads uses (this needs `extract_model_lineage`). When those tables name several datasources or none, the cube gets no warehouse lineage and `cube_sql_connection_unresolved` counts it. A super cube (subtype 779) holds imported data outside the schema, so it only gets warehouse lineage when `cube_platform_mapping` maps it, by cube name or object ID, to the warehouse its SQL reads. A mapping also overrides the schema for an intelligent cube. The entry takes the same fields as `datasource_platform_mapping` (`platform`, which is required, plus `platform_instance`, `env`, `default_database`, `default_schema`, `convert_urns_to_lowercase` and `convert_column_urns_to_lowercase`), and needs both `extract_lineage` and `extract_warehouse_lineage`. Each cube's SQL is read once per project. `cube_sql_views_scanned` counts each time cube SQL is attached to a dataset, including reuse of the cached read. Live-connect and file-import super cubes have no published SQL; a mapped one is reported as "Cube SQL unavailable".

```yaml
extract_warehouse_lineage: true
cube_platform_mapping:
  Daily Sales Cube:
    platform: mssql
    platform_instance: reporting
    convert_urns_to_lowercase: true
```

Personal folders -- each user's profile folder tree under the project's "Profiles" system folder, holding that user's "My Reports", "My Objects" and similar folders -- are excluded by default (`include_personal_folders: false`). Dashboards, documents and reports filed there are skipped before any definition is fetched, so they cost no further API calls; the skips are counted in `personal_folder_objects_skipped` (with names sampled in `personal_folder_objects_skipped_samples`) and no folder container under the Profiles tree is emitted. A dataset that lives in a personal folder but is embedded by a public dossier or report is still ingested (it is part of that dossier's lineage) and is parented under the embedding dossier's folder rather than the personal one. With stateful ingestion, personal content ingested by an earlier run is soft-deleted on the next run like any other object that disappeared. Set `include_personal_folders: true` to ingest personal folders.

Personal content is identified by folder id where possible. `GET /api/folders/preDefined` with EnumDSSXMLFolderNames types 19 (the logged-in principal's profile folder) and 20 (its "My Reports") returns the principal's own folders; the profile folder's immediate parent -- read from `GET /api/objects/{id}?type=8` -- is the project's Profiles system folder, and any object whose ancestor chain passes through that folder is personal, whichever user owns it. This is one extra predefined-folder call and one object lookup per project (`personal_folder_roots_resolved` counts the projects where it succeeded). When that resolution fails (an older server or insufficient privilege) the connector reports a warning, and when the Profiles folder cannot be identified without an error (the principal has no profile folder, or its parent is a hidden system folder) it reports an info entry; either way it falls back to ancestor folder names: an ancestor named "Profiles" or "My Reports" (case-insensitive, plus the type-20 folder's label when it was returned) marks an object as personal. The fallback is exact on default-language installations but cannot recognise renamed or localized folders, and would also match a public folder that happens to carry one of those names.

Note that `folder_pattern` cannot exclude content: a denied folder re-parents its children to the nearest allowed ancestor, so a `deny: ["^My Reports$"]` rule removes the folder container but still ingests everything in it under the user's folder. To scope ingestion by location, use `folder_path_pattern` instead.

#### Scoping by Folder Path

Business users navigate Strategy Web by folder, and `folder_path_pattern` scopes ingestion the same way: each dashboard, document and report is matched against its folder path, which is the project name, then each folder from the project root down to the object's own folder, joined with `/`. The folder names are exactly the ones the browse path shows, built from the same ancestry and the same predefined-folder resolution: with `use_predefined_folder_names: true` the project root folder and "Public Objects" are omitted and "Shared Reports" carries its MicroStrategy-assigned label; with it `false`, the raw hierarchy is the path. `folder_pattern` plays no part in the path. For a dossier in project `Sales_Project` filed under `Shared Reports/Finance/Monthly Close`, the path is `Sales_Project/Shared Reports/Finance/Monthly Close`, so

```yaml
folder_path_pattern:
  allow:
    - "^Sales_Project/Shared Reports/Finance/Monthly Close(/|$)"
```

ingests that folder and everything beneath it, and nothing else. Patterns match from the start of the path, so the trailing `(/|$)` is what stops a sibling such as `Monthly Close Archive` from matching too; `deny` wins over `allow`.

Unlike `folder_pattern`, a denied path excludes the object. It is skipped right after the name patterns (`dashboard_pattern`, `report_pattern`), before any definition is fetched or instance executed, so it costs no further API calls, and its visualizations and datasets are not emitted. Reports are filtered on their own path, whether enumerated via `extract_independent_reports` or fetched because an ingested dashboard links to them; the dashboard's chart edge to a linked report is not affected by the report's folder, so a dashboard in an allowed folder can still reference a report chart that was not ingested. Skips are counted in `dashboards_filtered_by_folder_path` and `reports_filtered_by_folder_path`, with the object name and path sampled in `folder_path_filtered_samples`.

An object whose search result carries no folder ancestry has no path to match and is counted in `folder_paths_unresolved`. Under the default allow-all pattern it is ingested and a `Folder path unresolved` warning is recorded, so the catalog never silently shrinks; once a pattern is configured it is skipped and counted with the other skips, so the scope never silently widens.

#### Metric and Attribute Tags

MicroStrategy metrics and attributes are emitted as schema fields on the dashboard dataset/cube. Fields are listed the way Strategy's own Datasets panel lists them -- the attributes first, then the metrics, each run sorted by the name the report displays, with report-derived metrics sorted in among the catalog ones -- so a dataset reads the same way in both products; set `dataset_field_order: alphabetical` to sort every field by name in a single run instead (the DataHub schema tab re-sorts alphabetically on a column-header click either way). An attribute contributes one field per form, and the form name is appended (`District Number.DESC`) only where the attribute contributes more than one; a single-form attribute keeps its bare name. The connector attaches canonical DataHub tags to the fields:

- `urn:li:tag:Measure` for metrics.
- `urn:li:tag:Dimension` for attributes and attribute forms.
- `urn:li:tag:Temporal` for date/time attribute forms.
- `urn:li:tag:Derived` for visualization-local derived metrics (see below).

These tags are written to source-managed `SchemaMetadata` field metadata, not editable schema metadata.

#### Derived Metrics and Column Groups

Compound-grid dossier visualizations show **derived metrics** as grid columns marked `derived: true` (for example an inline percent-to-plan calculation). With `extract_derived_metrics: true` (the default), the connector surfaces each one as a schema field on the dataset backing its column group, tagged `Measure` + `Derived`. Derived metrics whose column group cannot be attributed to a dataset are counted in the `derived_metrics_unattached` report counter rather than silently dropped. The grid input comes from the runtime grids already fetched for lineage, so this requires `extract_lineage` and `extract_visualization_details`.

Where the derived metric is defined decides what the field carries. A derived metric is frequently a **report-level** object: the dossier dataset is a report, and the metric is one of that report's objects with a formula (what Strategy Web's Metric Editor shows on the report). For every report-backed dossier dataset the connector fetches the report definition -- `GET /api/model/reports/{id}` (Modeling service, 2021 Update 7 or later), falling back to `GET /api/v2/reports/{id}` -- and emits every derived metric the report defines, named as the report names it (a dossier grid may alias it differently; the chart field then shows the alias with the report name in `microstrategyObjectName`), with the formula in the field description and in the `microstrategyMetricExpressionText` / `microstrategyMetricExpressionTokens` jsonProps, and `microstrategyDerivedMetricSource: report`. A grid-derived metric the report also defines is upgraded in place (matched by object id, then by normalized name), never duplicated. Cubes cannot define derived metrics and are not consulted. With `extract_metric_formula_lineage: true`, `{Name}` and `[Name]` references in these formulas produce the same field-to-field lineage as catalog metric formulas. Only a derived metric that no report or document definition exposes is treated as visualization-local, with a description naming the column group and source visualization and `microstrategyDerivedMetricSource: visualization`. The `report_derived_metrics_extracted` and `report_definition_failures` counters track this; a report whose definition cannot be fetched keeps grid-level provenance for its derived metrics. The Modeling report definition marks report-level derived metrics with `isEmbedded` but carries no formula for them; with `extract_metric_expressions: true` the connector asks `GET /api/model/metrics/{id}` for each such metric (cached per metric) and counts successes in `report_derived_metric_models_resolved`. Most report-level derived metrics have no standalone model object, so a 404 is counted in `report_derived_metric_models_absent` without a warning; any other refusal is aggregated under the metric-model warning and `failed_metric_model_ids`. When the v2 endpoint supplies the names, the derived metrics keep their report names but no formula, and the field description says the v2 definition supplies names only. That happens in two ways, counted separately: the Modeling call failed (`report_model_definition_failures` counts each report with the HTTP status in `report_model_definition_failure_samples`, and one warning per project names the first affected report), or the Modeling call answered but listed no derived metric definition the connector recognises (`report_model_definitions_empty`; with debug logging enabled the payload's key skeleton is logged once per project). When the Modeling endpoint answers but no derived metric carries an expression the connector can read, `report_definitions_without_expressions` is incremented and the field description says "Formula not present in the Modeling API report definition"; with debug logging enabled, lines prefixed `[mstr-derived-debug]` record the payload's key skeleton (keys, list lengths and value types only -- no names or values) so the actual response shape can be read from the execution log. This does not depend on `extract_reports`. It adds one or two API calls per distinct report-backed dataset per project.

Compound grids also organize their columns into named **column groups** (`columnSets`, e.g. one group per business domain), often repeating the same metric names per group with different logic behind each — the grouping is what tells a reader what they are looking at. The connector surfaces this two ways: the chart's `microstrategyColumnGroups` custom property records each group's member metrics and backing dataset, and grouped schema fields carry a `microstrategyColumnGroup` entry in their field `jsonProps`.

#### Chart Field Names and Order

When a runtime grid definition is available (`extract_visualization_details: true`), a visualization's chart fields are named and ordered the way the grid header reads. Row, column and page-by attributes come first, unqualified: a single displayed form is shown as just the attribute name (`Region Number`, not `Region Number.NUMBER`), and only the forms the grid displays become chart fields. Each column group's metrics follow as `GROUP.header`, in group order, where the header is the grid's own text -- when a dossier renames a metric, the alias is the field name and the catalog object name is retained in the field description and in the `microstrategyObjectName` jsonProps entry. Each header cell is attributed to one dataset: the column group's bound dataset or, for ungrouped attributes, the first input dataset in group order that carries the object. The chart field's `schemaFieldUrn` always keeps the dataset's real field path, so dataset schemas and column-level lineage are unaffected by the renaming. Objects a visualization references outside any grid header (and every object when no runtime grid was fetched) keep the previous behaviour: emitted from every input dataset and prefixed with the group or dataset name when more than one dataset feeds the chart.

#### Dossier Chapters and Pages

Every visualization chart records where it sits in its dossier as custom properties: `microstrategyChapter` and `microstrategyPage` (the chapter and page names), `microstrategyChapterKey` and `microstrategyPageKey` (their definition keys), and `microstrategyChapterIndex` and `microstrategyPageIndex` (1-based positions, so charts can be listed in reading order). Custom properties are indexed by DataHub search, so a business user can find every visualization on a given page by typing the page name as free text, or by searching the exact `microstrategyPage=<name>` term (likewise `microstrategyChapter=<name>`) to match only that property. The properties are omitted for a visualization the dossier definition does not place on a page.

Set `emit_chapter_page_structured_properties: true` to also record the placement as structured properties, which search can filter on (custom properties only match as text) and which the chart's Properties tab shows beside its other structured properties: `io.acryl.microstrategy.chapter` (MicroStrategy Chapter) and `io.acryl.microstrategy.page` (MicroStrategy Page), both text, and `io.acryl.microstrategy.pagePosition` (MicroStrategy Page Position), a number holding the page's 1-based position within its chapter -- the same value as `microstrategyPageIndex`. The three definitions apply to charts and are created in DataHub on the first run with the flag on, in that order so the chart lists its chapter above its page; later runs re-emit them unchanged. The ingestion report counts them in `chapter_page_structured_property_definitions_emitted` and the charts given values in `charts_with_chapter_page_structured_properties`. Each run replaces a chart's structured property values with these; a visualization the dossier does not place on a page gets none, and the custom properties above are emitted either way. Disabled by default.

#### Metric Formula Lineage

Set `extract_metric_formula_lineage: true` to parse `{Metric Name}` references out of catalog metric expressions (fetched via `extract_metric_expressions`) and emit field-to-field lineage from each metric to the sibling fields it references on the same dataset. This is best effort: references to objects that are not fields of the dataset (for example, a catalog metric not exposed on the cube) are counted in the `metric_formula_refs_unresolved` report counter and skipped. Disabled by default.

#### Usage Statistics

Set `extract_usage_statistics: true` to emit daily view counts, unique-user counts, and per-user usage for ingested dashboards and reports. MicroStrategy has no per-object usage REST endpoint; the connector queries the Platform Analytics telemetry cube (the `Platform Analytics (Agg)` cube in the `Platform Analytics` project) through the standard cube instance APIs and joins the telemetry rows to ingested entities by object GUID.

Requirements and behavior:

- Platform Analytics must be enabled on the environment (standard on MicroStrategy Cloud) and the ingestion principal needs read access to the Platform Analytics project. When the project or cube is missing, the connector records one warning and continues without usage.
- The cube's attributes and metrics are resolved by name (`Date`, `Project`, `Object`, `User`, and `Num Executions` or `Count Actions`), so renamed or heavily customized telemetry cubes are skipped with a warning explaining what was missing. Use `usage_cube_name` to point at a custom cube that exposes the same objects.
- `usage_lookback_days` bounds the request window (default 14 days — the shipped aggregate cube typically retains a 14-day rolling window). Usage freshness depends on the environment's Platform Analytics cube refresh schedule.
- Usage rows for objects outside the ingested scope are counted in the `usage_objects_unmatched` report counter and skipped.

### Limitations

- Warehouse lineage from the SQL-view APIs is coarse table-level lineage and is disabled by default (`extract_warehouse_lineage` and `extract_report_sql_lineage`). Field-level metric, attribute and fact lineage to warehouse columns comes from the model's field definitions (`extract_model_lineage`), not from these flags: without report SQL, fields the model maps to a single table still get it, and with report SQL the tables the SQL read narrow the rest.
- Report extraction is disabled by default (`extract_reports`) because report libraries can be much larger than curated dossiers.
- Direct dossier-to-dataset edges are disabled by default; enable `emit_dashboard_dataset_edges` only if you want dashboard-level fallback lineage, which can make lineage views noisy for large dossiers. Report Services documents, which expose no visualizations, are linked to their datasets by default (`emit_document_dataset_edges`).
- Modeling APIs (logical tables, metric expressions) may return 403 when the principal lacks modeling privileges. Missing privileges are reported as warnings and counters, and ingestion continues with dashboard, dataset, metric, and source warehouse metadata, except that `emit_semantic_model_entities` fails the run on a model tables 403.
- In projects with several source warehouses, the connector does not guess a warehouse: a dataset gets SQL-view edges only when MicroStrategy names its warehouse, and a report's source dataset gets one only when a dashboard embeds the report.
- Dataset `upstreamLineage` is replaced wholesale while any upstream tables remain, but a dataset whose warehouse lineage disappears entirely keeps the previous run's aspect (stale-entity removal deletes entities, not aspects). Remove leftovers with `datahub delete --urn <urn> --aspect upstreamLineage` or a rollback of the earlier run. Avoid pipeline-level incremental-lineage transformers with this source: their patch-add semantics prevent edge reductions from propagating.

### Troubleshooting

#### Missing dataset-to-visualization lineage

If charts do not show upstream datasets, the static dashboard definition may not include dataset IDs. Set `extract_visualization_details: true` so the connector creates a dashboard instance and resolves bindings from the v2 visualization definition endpoint. This requires the principal to have instance-creation privileges; use `dashboard_pattern` to scope the run while validating.

#### 403 errors on modeling or SQL-view APIs

Apart from the model tables 403 under `emit_semantic_model_entities` (see above), the connector does not fail ingestion on modeling API 403s — it records warnings and counters in the ingestion report and continues. Check the report counters to see which APIs were inaccessible, and grant the principal instance-creation and SQL-view access (for warehouse lineage) or modeling privileges (for `extract_metric_expressions` / `extract_model_lineage`) as needed.

#### "MicroStrategy dossier model unreadable" warnings

Strategy's Modeling service answers `GET /api/model/documents/{id}` with an error for some dossiers, most often a 500 with `Unknown value '-1' for class '...EnumDSSBaseFormType'`. The error comes from one of the dossier's derived attribute forms, and no request parameter or other endpoint avoids it. The dossier is still ingested from its definition, but its document-level derived metrics and derived attributes are missing, and its visualizations are matched to datasets by object and name. The warning lists each affected dossier, and `document_model_definition_failures` counts them. The error repeats every run until the dossier is fixed, so raise it with Strategy support or fix and re-save the dossier's derived attributes. Other per-dossier failures of that endpoint (a 404, a timeout, or retries that ran out) are reported as "MicroStrategy dossier model not read" instead.

#### Session invalidation mid-run

MicroStrategy can invalidate the session token at any time (idle or absolute timeouts, concurrent-session limits, administrator action). The connector re-authenticates automatically and replays the failed request; the `sessions_reauthenticated` counter in the ingestion report shows when this happened. If re-login itself fails — or the server rejects a request immediately after a successful re-login — the run aborts with a single `MicroStrategy Authentication Lost` failure instead of failing every remaining project. Avoid signing in elsewhere with the ingestion service account while a run is in progress if your tenant enforces concurrent-session limits.

#### Empty or incomplete results

If little or no metadata is ingested, verify that the principal has Library API access and project-scoped metadata search, and check that `project_pattern` (and `dashboard_pattern` / `report_pattern` / `folder_path_pattern`, if set) are not filtering out the content you expect; `folder_path_filtered_samples` in the report shows the paths that were denied. Guest authentication works for public demo exploration but does not expose all modeling APIs.


### Code Coordinates
- Class Name: `datahub.ingestion.source.microstrategy.source.MicroStrategySource`
- Browse on [GitHub](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/microstrategy/source.py)


:::tip Questions?

If you've got any questions on configuring ingestion for MicroStrategy, feel free to ping us on [our Slack](https://datahub.com/slack).
:::



:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-ingestion](https://github.com/datahub-project/datahub/tree/master/metadata-ingestion) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
