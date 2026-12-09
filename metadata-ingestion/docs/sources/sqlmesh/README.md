## Overview

[SQLMesh](https://sqlmesh.com) is an open-source DataOps framework for building and operating SQL transformation pipelines. It manages model versioning, virtual environments, incremental execution, and data quality audits across warehouses including Snowflake, BigQuery, Databricks, DuckDB, and others.

DataHub ingests SQLMesh model metadata—schema, lineage, column-level lineage, descriptions, and data quality audits—and links each model to its corresponding warehouse view as a sibling entity. This follows the same pattern as the dbt connector: the SQLMesh entity owns model definitions and lineage while the warehouse connector contributes runtime metadata such as query history, profiling, and usage. DataHub merges both views in the UI automatically.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| `"sqlmesh"` | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | Registered by the source with its display name and logo |
| Catalog of a model's FQN | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Only for three-part (`catalog.schema.model`) names |
| Schema of a model's FQN | [Container](../../metamodel/entities/container.md) (subtype: `Schema`) | Nested under the catalog container when there is one; holds the model datasets |
| Model (kinds `FULL`, `INCREMENTAL_*`, `SCD_TYPE_2*`, `VIEW`, `CUSTOM`, `MANAGED`) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Model`) | On the `sqlmesh` platform |
| `SEED` model | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Seed`) | |
| `EXTERNAL` model | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Source`) | Gets `COPY` upstream lineage from its warehouse table |
| `EMBEDDED` model | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Embedded`) | No warehouse sibling |
| Model `depends_on` | Table-level lineage (`upstreamLineage`) | Requires `include_lineage` (default `true`) |
| Column dependencies | Column-level lineage (`fineGrainedLineages` in `upstreamLineage`) | Requires `include_column_lineage` (default `true`) and `include_lineage` (default `true`) |
| Model columns and column descriptions | Schema fields (`schemaMetadata`) | Requires `include_schema` (default `true`) |
| Model description and properties | `datasetProperties` description and custom properties | Custom properties require `include_model_properties` (default `true`) |
| Model `tags` | [Tag](../../metamodel/entities/tag.md) (subtype: —) | Prefixed with `tag_prefix` (default `sqlmesh:`) |
| Model `owner` | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) | Ownership; identity can be extracted with `owner_extraction_pattern` (default none) |
| Warehouse table/view the model writes to | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Only patched with a sibling link (and, for managed models, `COPY` lineage from the model); its subtype is set by that platform's own source. Primary side set by `sqlmesh_is_primary_sibling` (default `true`) |
| Last rebuild / row count from SQLMesh state | `operation` and `datasetProfile` (row count) aspects | Only when the SQLMesh state store is reachable; row count is not emitted for `EXTERNAL`/`EMBEDDED` models |
| Audit definition | [Assertion](../../metamodel/entities/assertion.md) (subtype: —) | Custom assertion on the model dataset |
| Audit run result | `assertionRunEvent` (pass / fail) on the Assertion | Requires `audit_results_path` (default none) |
| Failed audit run | [Incident](../../metamodel/entities/incident.md) (subtype: —) | Requires `audit_results_path` (default none) and `emit_incidents_on_failure` (default `true`) |
