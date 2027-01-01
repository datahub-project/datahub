## Overview

Google Cloud Knowledge Catalog (Dataplex) is a is a fully managed service that automates the discovery and inventory of your distributed data and AI assets. Learn more in the [official Google Cloud Knowledge Catalog (Dataplex) documentation](https://cloud.google.com/dataplex).

The DataHub integration uses the Universal Catalog entries as the source of truth and maps them into DataHub datasets and containers with provider-native URNs (for example `bigquery`, `cloudsql`, `spanner`, `pubsub`, and `bigtable`). It also captures table-level lineage, Business Glossary ingestion and stateful deletion detection.

## Concept Mapping

The ingestion is entry-type driven: each Universal Catalog `entry_type` maps to a specific DataHub entity type and hierarchy behavior.

| Source Concept                                                                                                                                  | DataHub Concept                                                          | Notes                                                                                                                              |
| ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| Google Cloud project (from each entry's FQN)                                                                                                    | [Container](../../metamodel/entities/container.md) (subtype: `Project`)  | On the same platform as the child entry; top level                                                                                 |
| `bigquery-dataset` entry                                                                                                                        | [Container](../../metamodel/entities/container.md) (subtype: `Dataset`)  | Platform `bigquery`                                                                                                                |
| `cloudsql-mysql-instance`, `cloud-spanner-instance`, `cloud-bigtable-instance` entries                                                          | [Container](../../metamodel/entities/container.md) (subtype: `Instance`) | Platforms `cloudsql`, `spanner`, `bigtable`                                                                                        |
| `cloudsql-mysql-database`, `cloud-spanner-database`, `dataproc-metastore-database` entries                                                      | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Platforms `cloudsql`, `spanner`, `dataproc-metastore`                                                                              |
| `dataproc-metastore-service` entry                                                                                                              | [Container](../../metamodel/entities/container.md) (subtype: `Service`)  | Platform `dataproc-metastore`                                                                                                      |
| `bigquery-table`, `cloudsql-mysql-table`, `cloud-spanner-table`, `cloud-bigtable-table`, `dataproc-metastore-table`, `vertexai-dataset` entries | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)        | On the entry's native platform (see the entry-type table below)                                                                    |
| `bigquery-view` entry                                                                                                                           | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)         | Platform `bigquery`                                                                                                                |
| `cloud-spanner-graph` entry                                                                                                                     | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Graph`)        | Platform `spanner`; schema read from the graph-schema aspect                                                                       |
| `pubsub-topic` entry                                                                                                                            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Topic`)        | Platform `pubsub`                                                                                                                  |
| Entry schema aspect                                                                                                                             | Schema fields (`schemaMetadata`)                                         | Requires `include_schema` (default `true`)                                                                                         |
| Entry aspects and entry source                                                                                                                  | Custom properties                                                        | Aspect types filtered by `aspect_type_pattern` (default denies `datahub-.*`)                                                       |
| Dataplex Lineage API links                                                                                                                      | Table-level lineage (`upstreamLineage`)                                  | Requires `include_lineage` (default `true`)                                                                                        |
| Lineage upstream not ingested in this run                                                                                                       | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)              | Only referenced as an upstream; its subtype is set by that platform's own source                                                   |
| Business Glossary                                                                                                                               | [Glossary Node](../../metamodel/entities/glossaryNode.md) (subtype: —)   | Requires `include_glossaries` (default `true`)                                                                                     |
| Glossary Category                                                                                                                               | [Glossary Node](../../metamodel/entities/glossaryNode.md) (subtype: —)   | Nested under its glossary or parent category. Requires `include_glossaries` (default `true`)                                       |
| Glossary Term                                                                                                                                   | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —)   | Requires `include_glossaries` (default `true`); a term synced back from DataHub is reconciled to the original DataHub term instead |
| Term-to-asset link                                                                                                                              | `glossaryTerms` on the linked Dataset or Container                       | Opt-in via `include_glossary_term_associations` (default `false`)                                                                  |

### Supported entry-type mapping

| Google Cloud Knowledge Catalog (Dataplex) entry type short name | DataHub platform     | Emitted entity         | Parent relationship                    |
| :-------------------------------------------------------------- | :------------------- | :--------------------- | :------------------------------------- |
| _(project, derived from each entry's FQN)_                      | same as child entry  | Container (`Project`)  | Top-level (no parent)                  |
| `bigquery-dataset`                                              | `bigquery`           | Container (`Dataset`)  | Parent is project container            |
| `bigquery-table`                                                | `bigquery`           | Dataset (`Table`)      | Parent is BigQuery dataset container   |
| `bigquery-view`                                                 | `bigquery`           | Dataset (`View`)       | Parent is BigQuery dataset container   |
| `cloudsql-mysql-instance`                                       | `cloudsql`           | Container (`Instance`) | Parent is project container            |
| `cloudsql-mysql-database`                                       | `cloudsql`           | Container (`Database`) | Parent is Cloud SQL instance container |
| `cloudsql-mysql-table`                                          | `cloudsql`           | Dataset (`Table`)      | Parent is Cloud SQL database container |
| `cloud-spanner-instance`                                        | `spanner`            | Container (`Instance`) | Parent is project container            |
| `cloud-spanner-database`                                        | `spanner`            | Container (`Database`) | Parent is Spanner instance container   |
| `cloud-spanner-table`                                           | `spanner`            | Dataset (`Table`)      | Parent is Spanner database container   |
| `cloud-spanner-graph`                                           | `spanner`            | Dataset (`Graph`)      | Parent is Spanner database container   |
| `cloud-bigtable-instance`                                       | `bigtable`           | Container (`Instance`) | Parent is project container            |
| `cloud-bigtable-table`                                          | `bigtable`           | Dataset (`Table`)      | Parent is Bigtable instance container  |
| `pubsub-topic`                                                  | `pubsub`             | Dataset (`Topic`)      | Parent is project container            |
| `vertexai-dataset`                                              | `vertexai`           | Dataset (`Table`)      | Parent is project container            |
| `dataproc-metastore-service`                                    | `dataproc-metastore` | Container (`Service`)  | Parent is project container            |
| `dataproc-metastore-database`                                   | `dataproc-metastore` | Container (`Database`) | Parent is Metastore service container  |
| `dataproc-metastore-table`                                      | `dataproc-metastore` | Dataset (`Table`)      | Parent is Metastore database container |

### Business Glossary mapping

Dataplex [Business Glossaries](https://cloud.google.com/dataplex/docs/glossaries-overview) are ingested as a three-level hierarchy of DataHub Glossary entities.

| Dataplex entity | DataHub entity | URN pattern                                                    |
| :-------------- | :------------- | :------------------------------------------------------------- |
| Glossary        | `GlossaryNode` | `dataplex.{project_id}.{location}.{glossary_id}`               |
| Category        | `GlossaryNode` | `dataplex.{project_id}.{location}.{glossary_id}.{category_id}` |
| Term            | `GlossaryTerm` | `dataplex.{project_id}.{location}.{glossary_id}.{term_id}`     |

Terms are marked as `EXTERNAL` with a `source_url` pointing to the Dataplex console entry. When `include_glossary_term_associations` is enabled (default `false`), the connector also resolves term-to-asset links via the Dataplex `lookupEntryLinks` API and attaches the corresponding `GlossaryTerm` to each linked DataHub dataset or container ingested in the same run.
