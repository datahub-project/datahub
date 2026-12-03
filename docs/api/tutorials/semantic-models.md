---
description: "Tutorial for emitting Semantic Models, Metrics, and Logical Datasets in DataHub using the Python SDK (datahub.sdk)."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Semantic Models & Metrics

## Why Would You Use Semantic Models and Metrics?

Semantic Models and Metrics let you describe a **logical layer** over your physical data: a
`semanticModel` groups one or more logical `dataset`s (each a "Semantic Model Dataset" subtype),
exposes dimensions and measures via schema-field-anchored `semanticFieldAnnotation`s, and
serves as the backing model for `metric` entities. Lineage flows
`Metric → Logical Dataset → Physical Dataset` (the SemanticModel is a container of its
members, not a lineage hop), giving consumers a stable, source-agnostic surface for
analytics, governance, and AI-assisted exploration.

This mirrors modeling that already exists inside the Snowflake connector, lifted into the
high-level SDK so any producer (connector or direct SDK user) can emit the same entities
without re-implementing the aspect wiring.

### Goal Of This Guide

This guide will show you how to:

- Build a `SemanticModel` with two logical datasets, schema fields, and a relationship.
- Emit `metric` entities backed by the model, including one metric derived from another.
- Record column-level lineage from a metric to the logical columns it reads.
- Declare which charts, dashboards and datasets read a metric.
- Serialize every emitted MCP to a file and inspect the resulting aspect shapes.

## Prerequisites

For this tutorial, you need DataHub SDK v2 (`datahub.sdk.*`) installed. If you are running
the example from the `metadata-ingestion` package, the venv is set up by
`../gradlew :metadata-ingestion:installDev`.

## Build a Semantic Model with Logical Datasets and Metrics

The example below builds the full lineage chain
`Metric -> Logical Dataset -> Physical Dataset` (with SemanticModel as a container of
its datasets and metrics) using the high-level `datahub.sdk` builders, then writes
every emitted MCP to a JSON file so the resulting aspect shapes can be inspected.

```python
{{ inline /metadata-ingestion/examples/library/semantic_model_create.py show_path_as_comment }}
```

### What the SDK emits for you

When you call `entity.as_workunits()` on each builder, the SDK produces the full aspect set and
wires the lineage chain automatically:

- **`semanticModel`**: a `Status`, a `SemanticModelInfo` (name, description, optional
  `relationships` — membership is **not** listed here), and a model-level `AiContext`
  **only when non-empty**.
- **Logical `dataset`s**: each gets `SubTypes([SEMANTIC_MODEL_DATASET])`, a
  `SemanticModelProperties(alias, semanticModel=<model urn>)` membership pointer
  (`IsPartOf`), a `SchemaMetadata` with the declared fields, and — when `upstreams` is
  provided — an `UpstreamLineage` to the physical datasets. For every field, the SDK
  emits a `schemaField`-anchored `semanticFieldAnnotation` (with `expression`
  auto-synthesized as `f"{alias}.{field_path}"` when not provided) and, when non-empty,
  a field-anchored `aiContext`.
- **`metric`s**: each gets `Status`, `MetricInfo` (with `semanticModel=<model urn>`
  membership (`ModeledBy`) and an optional `expression`; the expression is **never**
  fabricated when omitted), and an `AiContext` only when non-empty. Lineage is written only
  for the arguments you pass, so leaving one out keeps what DataHub already has:
  - `MetricRelationships` holds `derived_from`, `parent_metric` and `related_metrics`, and is
    written whole when any of them is set. Setting one on a new `Metric` clears the other two
    in DataHub, so the producer that owns a metric's relationships should pass all three.
    When none is set, the SDK still makes sure the aspect exists, without changing an
    existing one, so the metric is listed at the top level of its model.
  - `MetricUpstreams` holds `datasetUpstreams`, pointing at the Semantic Model Dataset
    URN(s) the metric reads from, and `fieldUpstreams`, pointing at their columns when the
    metric has any or you pass `upstream_fields`.

Lineage is `Metric → Logical Dataset → Physical Dataset` via `metricUpstreams` and each
logical dataset's `upstreamLineage`. The SemanticModel is a container (bounding box) of its
members, not a lineage hop.

### Expected Output

Running the example writes `semantic_model_create.json` in the working directory. Open it
and verify the aspect shapes match the producer contract:

- URN patterns: `urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)`,
  `urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,total_revenue)`, and
  `urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.orders_ds,PROD)`.
- Logical datasets carry the `Semantic Model Dataset` subtype.
- Each logical dataset's `semanticModelProperties` points back at the model URN with the
  right `alias`.
- `semanticFieldAnnotation` MCPs are anchored on `schemaField` URNs and the `expression`
  falls back to `ORDERS.order_id` when not explicitly provided.
- `aiContext` is only present on fields/entities that had non-empty inputs.
- `total_revenue` emits `metricUpstreams.fieldUpstreams` pointing at the `amount` column
  of `orders_ds`, and `metricUpstreams.datasetUpstreams` pointing at `orders_ds` itself,
  which the SDK adds because the column belongs to it.
- `orders_ds` emits an `upstreamLineage` with a column mapping from its logical columns
  to the physical `raw.orders` columns.

### Remove a dataset from a model

A logical dataset records which model it belongs to, and that link is required, so it can't
be cleared. Leaving a dataset out of `SemanticModel(datasets=...)` or `set_datasets` does not
detach it. A logical dataset usually exists only inside its model, so to remove it, soft-delete
it with `client.entities.delete(dataset_urn)`. Connectors with stateful ingestion do this for
you when a dataset disappears from the source.

## Create a Metric

A metric can also be emitted on its own, pointing at a semantic model that is already in
DataHub. Besides the lineage arguments, `Metric` takes an `external_url`, a `subtype` (for
example the metric type in the source tool) and a `browse_path`. Metrics and semantic models
cannot belong to a container, so `browse_path` is how they are placed in the browse tree; it
accepts the same values as a dataset's `parent_container`.

```python
{{ inline /metadata-ingestion/examples/library/metric_create.py show_path_as_comment }}
```

## Column-Level Lineage for Metrics

Column-level lineage for a semantic-model-backed metric takes two hops:

1. **Metric → logical column.** Pass the logical columns the metric reads as
   `upstream_fields` (or use `set_upstream_fields`, `add_upstream_field` and
   `remove_upstream_field`). These are `schemaField` URNs of the Semantic Model Datasets.
   DataHub requires every column's dataset to be one of the metric's upstream datasets, so
   the SDK adds it for you.
2. **Logical column → physical column.** This mapping belongs to the logical dataset, not
   to the metric. Pass it on the `SemanticModelDataset` through `upstreams`, for example
   `{physical_dataset_urn: {"amount": ["amount"]}}`.

When you pass `upstream_datasets` or `upstream_fields`, `metricUpstreams` is written in
full, so a re-emitted metric replaces its upstream datasets and columns. Leave both out to
keep what DataHub has, for example when you only update a metric's description. To change the upstream datasets of a metric that is already
in DataHub without losing its column lineage, read it first and call
`set_upstream_datasets`. By default it keeps the columns whose dataset is still upstream;
pass `upstream_fields=[...]` to replace them, or `upstream_fields=[]` to clear them.
`remove_upstream_dataset` also removes that dataset's columns.

```python
{{ inline /metadata-ingestion/examples/library/metric_update_upstreams.py show_path_as_comment }}
```

## Declare What Reads a Metric

Charts, dashboards and datasets can record the metrics they read with `upstream_metrics`
(or `set_upstream_metrics`, `add_upstream_metric` and `remove_upstream_metric`). The edge is
stored on the reader, and DataHub shows it as the metric's downstream lineage.

If you do not set `upstream_metrics`, the SDK does not send it and the metrics already
stored for that entity stay as they are. Setting it to `[]` clears them.

A metric cannot be passed as an input dataset: `input_datasets` and dataset `upstreams`
only accept dataset URNs and point to `upstream_metrics` when given a metric.

```python
{{ inline /metadata-ingestion/examples/library/chart_add_upstream_metrics.py show_path_as_comment }}
```

DataHub rejects a dataset that reads a metric when that metric also reads the dataset,
because the two edges would form a cycle.

## Add Metric Lineage with the Lineage Client

`client.lineage.add_lineage` adds a single edge to an entity that already exists in
DataHub:

| Upstream               | Downstream                  | Stored as                                  |
| ---------------------- | --------------------------- | ------------------------------------------ |
| Dataset                | Metric                      | the metric's upstream datasets             |
| Column (`schemaField`) | Metric                      | the metric's upstream columns and datasets |
| Metric                 | Metric                      | the downstream metric's `derived_from`     |
| Metric                 | Chart, Dashboard or Dataset | the downstream entity's `upstream_metrics` |

```python
{{ inline /metadata-ingestion/examples/library/lineage_metric_add.py show_path_as_comment }}
```

:::note
Each call sends a patch that adds one edge and keeps the edges already there. Adding a
column also adds its dataset to the metric. Adding an edge that already exists replaces it.
:::

## Which Connectors Write Metric Column Lineage

Connectors that emit semantic models and metrics (Snowflake, dbt, Databricks Unity
Catalog, Cube and MicroStrategy) write table-level metric lineage. Whether a connector
also writes metric column lineage (`fieldUpstreams`) is described on its own source page.
You can always add column lineage and metric readers (`upstreamMetrics`) yourself with
the SDK.

## API Reference

For the full surface area of each builder, see the
[SDK Entities Reference](../../../python-sdk/sdk-v2/entities.mdx).

- `SemanticModel` — `datahub.sdk.semantic_model.SemanticModel`
- `SemanticModelDataset` — `datahub.sdk.semantic_model.SemanticModelDataset`
- `Metric` — `datahub.sdk.metric.Metric`

## Server compatibility

The `semanticModel`, `metric`, and logical-`dataset` entities require a server
build that registers the semantic-model metadata model. Emitting to a server
that does not register these aspects fails loudly — the server rejects the
unregistered aspect and `emit_mcps` raises.

For a clear, actionable error instead of a server-side rejection, call the
opt-in preflight helper before emitting:

```python
from datahub.sdk import DataHubClient, require_metrics_support

client = DataHubClient(server="...", token="...")
require_metrics_support(client)  # raises if the server version is too old
```

The helper delegates to `RestServiceConfig.supports_feature`: it raises when the
server reports a version that does not support these entities, and fails open
when there is no version signal to check (the operator is then responsible for
running a build that includes the model). It is **not** wired into
`DataHubClient.upsert` automatically — call it explicitly when you want the
preflight.

### Read-modify-write caveat for logical datasets

Per-field `semanticFieldAnnotation` and field-level `aiContext` on a
`SemanticModelDataset` are **create-only**. A logical dataset shares the
`dataset` entity type, so `client.entities.get(<dataset urn>)` hydrates it as a
base `Dataset` — the field-anchored annotations live on `schemaField` URNs, not
in the dataset's aspect bag, and are not carried back on a read. To update a
logical dataset, rebuild a fresh `SemanticModelDataset` and re-attach its fields
via the `schema` constructor kwarg rather than read-modify-writing the fetched
`Dataset`.
