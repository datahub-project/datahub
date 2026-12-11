---
title: Apache Ossie vs dbt MetricFlow, LookML, and Cube
description: "Compare semantic model formats, query engines, licenses, and Ossie conversion paths for dbt MetricFlow, LookML, and Cube."
---

# Apache Ossie vs dbt MetricFlow, LookML, and Cube

MetricFlow, LookML, and Cube define models for their own query engines, while Apache Ossie defines a vendor-neutral format for exchanging models between tools. Keep your existing semantic layer for queries and use Ossie when you need to move definitions, checking the destination's supported format and conversion limits below.

Ossie is pre-release (`0.3.0.dev0`, no Apache release), and the Apache converters are development packages not published on PyPI, while MetricFlow, Looker, and Cube are released products.

## What differs?

|                              | Apache Ossie                                                                    | dbt MetricFlow                                                                                               | LookML (Looker)                                                                                                 | Cube                                                                                                                                               |
| ---------------------------- | ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| Purpose                      | Exchange semantic models ([layers][ossie-layers])                               | Generate SQL from metrics ([overview][metricflow-about])                                                     | Model data for Looker queries ([overview][lookml])                                                              | Model data for Core query APIs ([overview][cube-readme])                                                                                           |
| Maintainer and governance    | Apache, incubating ([status](https://incubator.apache.org/projects/ossie.html)) | dbt Labs ([project][metricflow-readme])                                                                      | Google, through Looker ([docs][lookml])                                                                         | Cube Dev, Inc. ([package](https://github.com/cube-js/cube/blob/0873bd29dbc8c4767061965f6cf032558efa2a17/packages/cubejs-server-core/package.json)) |
| Spec or format license       | Apache 2.0 ([license][ossie-license])                                           | Shared definitions: Apache 2.0 ([package](https://github.com/dbt-labs/dbt-semantic-interfaces/tree/v0.10.5)) | Commercial product (Looker); no separate format license published ([docs][lookml])                              | Core docs/code; no separate spec license ([license][cube-license])                                                                                 |
| Engine license               | No engine supplied ([layers][ossie-layers])                                     | Apache 2.0 since v0.209.0 (earlier AGPL, then BSL) ([history][metricflow-readme])                            | Commercial product (Looker) ([docs][lookml])                                                                    | Core backend: Apache 2.0; client: MIT ([licenses][cube-readme])                                                                                    |
| File format and main objects | YAML/JSON: datasets, fields, relationships, metrics ([spec][ossie-spec])        | YAML: semantic models, entities, dimensions, metrics ([spec][dbt-latest])                                    | `.lkml`: models, views, Explores, dimensions, measures, joins ([objects][lookml-terms])                         | YAML/JavaScript: cubes, views, measures, dimensions, joins, pre-aggregations ([cubes][cube-cubes])                                                 |
| Current version and date     | `0.3.0.dev0`, November 9, 2026; unreleased ([history][ossie-history])           | 0.214.0, November 16, 2026 ([release](https://github.com/dbt-labs/metricflow/releases/tag/v0.214.0))         | Looker 26.24; notes November 6, 2026 ([release notes](https://docs.cloud.google.com/looker/docs/release-notes)) | 1.8.37, December 2, 2026 ([release](https://github.com/cube-js/cube/releases/tag/v1.8.37))                                                         |
| Who can query it?            | Tools that implement or convert it ([layers][ossie-layers])                     | Local CLI; hosted APIs on Starter+ ([architecture][dbt-architecture])                                        | Looker; third-party JDBC via BigQuery connection ([interface][looker-sql])                                      | Postgres-compatible SQL, REST, GraphQL ([APIs][cube-intro])                                                                                        |
| Converts to/from Ossie       | Separate Apache converters ([repository][converters])                           | Native JSON ↔ dbt; versions below ([input][dbt-ossie])                                                      | Ossie → LookML only; development exporter ([exporter][lookml-converter])                                        | YAML ↔ Ossie; preview integration or offline converter ([integration][cube-ossie])                                                                |

The hosted dbt Semantic Layer service and APIs are proprietary ([architecture][dbt-architecture]). Ossie's spec also defines relational and wide-table query interfaces ([layers][ossie-layers]). MetricFlow's YAML specs use the names latest and legacy rather than separate version numbers ([spec][dbt-latest]). LookML changes with Looker releases rather than a separate language version.

## When should I use which?

- **Keep querying existing metrics:** keep your tool and its query interfaces.
- **dbt 1.12 or later:** use dbt's native path first. It reads Ossie JSON at version `0.1.0` or `0.1.1` from `osi/` and writes `target/osi_document.json` at parse time ([input][dbt-ossie], [output][dbt-artifact]). dbt does not read `0.3.0.dev0`. Use the Apache dbt converter (compiled `semantic_manifest.json` ↔ Ossie) only when you need something the native path does not do, and review its drop warnings ([converter][dbt-converter]).
- **Looker:** the Apache `bigquery/` exporter converts Ossie → LookML only and is in development. There is no LookML → Ossie importer, so moving a Looker project into Ossie is manual work today ([exporter and roadmap][lookml-converter]).
- **Cube:** ask Cube support to turn on its preview Ossie integration, then use it through the Platform API, the CLI, and the IDE, for YAML models only ([integration][cube-ossie]); or use the offline Apache converter for YAML model files ([converter][cube-converter]).
- **dbt to Looker or Cube through Ossie:** not documented end to end today. dbt reads Ossie 0.1.x with models wrapped in a `semantic_model` list, while the Apache LookML and Cube converters read flat-root Ossie YAML, so expect to reshape files and compare query results ([dbt input][dbt-ossie], [LookML exporter][lookml-converter], [Cube converter][cube-converter]).

**First step this week for a dbt team:** try dbt's native Ossie output (`target/osi_document.json`) on one project and read it.

## Common confusions

- **MetricFlow and the dbt Semantic Layer:** MetricFlow is the SQL-building engine. The hosted service and its APIs have separate proprietary terms ([architecture][dbt-architecture]).
- **dbt measures and simple metrics:** simple metrics replace measures in the latest YAML spec, available with dbt v1.12, Fusion, and the platform's Latest track. Older examples use `measures` and `type_params` ([spec comparison][dbt-latest]).
- **Cube and Cube Core:** Core is the open-source semantic layer. Cube is the commercial platform built on it, including the preview Ossie integration ([project][cube-readme], [integration][cube-ossie]).
- **Cube's dbt pull and metric conversion:** dbt pull imports models, columns, and relationships, skipping dbt metrics and semantic models ([dbt integration][cube-dbt]).

## The same calculations in four formats

These examples show the same two metrics in each syntax, not a conversion. They sum `amount` as `total_order_amount` and count orders as `order_count`. Assume one row per order with a unique, non-null `id`. Each tool's model points at the same orders data. These are single-table definitions, without joins. The dbt example also declares the `ordered_at` time dimension its spec requires for aggregation time; the others do not need one.

### Apache Ossie

```yaml
version: "0.3.0.dev0"
name: sales
datasets:
  - name: orders
    source: sales.public.orders
    primary_key: [id]
    fields:
      - name: id
        expression:
          sql: id
      - name: amount
        expression:
          sql: amount
    metrics:
      - name: total_order_amount
        expression:
          sql: SUM(amount)
      - name: order_count
        expression:
          sql: COUNT(id)
```

Both metrics belong to `orders` and read its declared fields ([metric scoping][ossie-spec]). This uses the current development spec; dbt and Snowflake read 0.1.x in their own shapes ([version guidance](./apache-ossie.md#which-version-should-i-write)). Use the [Ossie page's validation setup](./apache-ossie.md#tools-for-working-with-ossie-today) with its pinned current schema.

### dbt MetricFlow, latest YAML spec

```yaml
models:
  - name: orders
    semantic_model:
      enabled: true
    agg_time_dimension: ordered_at
    columns:
      - name: id
        entity:
          type: primary
          name: order
      - name: ordered_at
        granularity: day
        dimension:
          type: time
    metrics:
      - name: total_order_amount
        type: simple
        agg: sum
        expr: amount
      - name: order_count
        type: simple
        agg: count
        expr: 1
```

This follows the official [latest spec's time-dimension example][dbt-latest] and [simple-metric examples][dbt-simple], with renamed fields and metrics. It requires an existing `orders` dbt model exposing `id`, `amount`, and `ordered_at`.

### LookML

```lookml
view: orders {
  sql_table_name: sales.public.orders ;;
  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }
  dimension: amount {
    type: number
    sql: ${TABLE}.amount ;;
  }
  measure: order_count {
    type: count
  }
  measure: total_order_amount {
    type: sum
    sql: ${amount} ;;
  }
}
```

This follows the `count` and `total_amount` measures in Google's [What is LookML? example][lookml], renamed here, with `sql_table_name` added. Put the view in a view file and expose it through `explore: orders {}` in a model file with the connection and include settings for your project ([project concepts][lookml-terms]).

### Cube

```yaml
cubes:
  - name: orders
    sql_table: sales.public.orders
    measures:
      - name: order_count
        sql: id
        type: count
      - name: total_order_amount
        sql: amount
        type: sum
```

This follows the official [measure `name` example][cube-measures], renaming `count` and `total_amount`, with `sql_table` as in the [cube definition][cube-cubes]. Save it under the model folder ([file layout][cube-syntax]).

The LookML, Cube, and dbt snippets follow documentation examples. Compile them in your project before use.

## How do I use them together?

**dbt:** start with the native input/output above and choose the [version and shape your destination accepts](./apache-ossie.md#which-version-should-i-write). The Apache converter reads and writes compiled `semantic_manifest.json`, not dbt source YAML, and requires Ossie input with a flat model root. It drops metrics including conversion metrics, private metrics, and metrics with unsupported window, grain, offset, time-spine, or non-additive semantics. It also drops natural entities. Cumulative metrics keep their base aggregation with a semantics-loss warning ([limitations][dbt-converter]).

**Looker:** split the Apache exporter's LookML sections into view and model files. It drops extensions, unique keys, and metric datatypes. Window functions require manual rewriting ([limitations][lookml-converter]).

**Cube:** the preview integration converts YAML models in both directions and skips JavaScript models ([integration][cube-ossie]). The offline Apache converter does not convert JavaScript, TypeScript, or Jinja-templated YAML. It keeps Cube-only features in `nonportable_extensions` entries for `CUBE`, and Ossie-only features in `meta.ossie` ([mapping][cube-converter]). Preserving metadata does not make another engine execute those features.

Cube's `count` and `sum` measures handle duplicated rows from joins, but an Ossie expression cannot carry Cube's fan-out correction ([measures][cube-measures], [conversion limits][cube-ossie]).

The Apache converters have package version `0.2.0.dev0`. Use the [source repository][converters] for these unpublished development packages. Review conversion warnings and test the destination's query results against the originals.

## Versions at a glance

Last checked **December 8, 2026**. The Ossie spec was read at commit `0d83b6dc`. See [Ossie's version history](./apache-ossie.md#what-changed-between-versions) for format migrations and the table's product release links for engine history.

[metricflow-about]: https://github.com/dbt-labs/docs.getdbt.com/blob/b324766c986bb6fa5e5cbb747ce36e0beac58646/website/docs/docs/build/about-metricflow.md
[metricflow-readme]: https://github.com/dbt-labs/metricflow/blob/4dd212bdeac462b70c968410666d0f3ffc815ce8/README.md
[dbt-architecture]: https://github.com/dbt-labs/docs.getdbt.com/blob/b324766c986bb6fa5e5cbb747ce36e0beac58646/website/docs/docs/use-dbt-semantic-layer/sl-architecture.md
[dbt-latest]: https://github.com/dbt-labs/docs.getdbt.com/blob/b324766c986bb6fa5e5cbb747ce36e0beac58646/website/docs/docs/build/latest-metrics-spec.md
[dbt-simple]: https://docs.getdbt.com/docs/build/simple
[dbt-ossie]: https://docs.getdbt.com/docs/build/ossie-semantic-models
[dbt-artifact]: https://docs.getdbt.com/reference/artifacts/sl-manifest
[lookml]: https://docs.cloud.google.com/looker/docs/what-is-lookml
[lookml-terms]: https://docs.cloud.google.com/looker/docs/lookml-terms-and-concepts
[looker-sql]: https://docs.cloud.google.com/looker/docs/sql-interface
[cube-readme]: https://github.com/cube-js/cube/blob/0873bd29dbc8c4767061965f6cf032558efa2a17/README.md
[cube-license]: https://github.com/cube-js/cube/blob/0873bd29dbc8c4767061965f6cf032558efa2a17/LICENSE
[cube-intro]: https://github.com/cube-js/cube/blob/0873bd29dbc8c4767061965f6cf032558efa2a17/docs-mintlify/docs/introduction.mdx
[cube-syntax]: https://docs.cube.dev/docs/data-modeling/concepts/syntax
[cube-cubes]: https://docs.cube.dev/docs/data-modeling/cubes
[cube-measures]: https://docs.cube.dev/reference/data-modeling/measures
[cube-ossie]: https://github.com/cube-js/cube/blob/0873bd29dbc8c4767061965f6cf032558efa2a17/docs-mintlify/docs/integrations/apache-ossie.mdx
[cube-dbt]: https://github.com/cube-js/cube/blob/0873bd29dbc8c4767061965f6cf032558efa2a17/docs-mintlify/docs/integrations/dbt.mdx
[ossie-spec]: https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md
[ossie-layers]: https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec_layers.md
[ossie-license]: https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/LICENSE
[ossie-history]: https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md
[converters]: https://github.com/apache/ossie-converters/tree/637375a2b2e26d8aedaa8d98fbebc74bf37bc240
[dbt-converter]: https://github.com/apache/ossie-converters/blob/637375a2b2e26d8aedaa8d98fbebc74bf37bc240/dbt/README.md
[lookml-converter]: https://github.com/apache/ossie-converters/blob/637375a2b2e26d8aedaa8d98fbebc74bf37bc240/bigquery/README.md
[cube-converter]: https://github.com/apache/ossie-converters/blob/637375a2b2e26d8aedaa8d98fbebc74bf37bc240/cube/README.md
