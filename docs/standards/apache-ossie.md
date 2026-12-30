---
title: What is Apache Ossie?
description: "Apache Ossie is an open format for exchanging semantic models (datasets, joins, and metrics) between tools. Which version to write, a small model, and validation."
---

# What is Apache Ossie?

Apache Ossie is an open YAML/JSON format for exchanging semantic models (datasets, fields, joins, and metrics) between tools, developed as an [incubating project](https://incubator.apache.org/projects/ossie.html) at the Apache Software Foundation. It has [no stable release](https://ossie.apache.org/downloads/), and its development format still changes. The current development version is `0.3.0.dev0`, following the [September 2025 launch by Snowflake and partners](https://www.snowflake.com/en/blog/open-semantic-interchange-ai-standard/). [dbt](https://docs.getdbt.com/docs/build/ossie-semantic-models) and [Snowflake](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml) currently accept `0.1.1`, not the current development version.

Open Semantic Interchange (OSI) became Apache Ossie to avoid confusion with other projects using OSI, including the Open Source Initiative. Older articles and product interfaces still use OSI ([rename announcement](https://ossie.apache.org/updates/ossie-enters-apache-incubator/)).

## Which version should I write?

**No single file works everywhere today:** dbt 1.12, Snowflake import, and the current spec each accept a different shape. Choose the shape your destination documents.

**Current spec:** one model at the root, with no surrounding `semantic_model` list. Use this for tools targeting the [current schema](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json).

<!-- generated:current-target start -->

```yaml
version: "0.3.0.dev0"
name: sales
datasets: [{ name: orders, source: analytics.public.orders }]
```

<!-- generated:current-target end -->

**dbt 1.12:** write `0.1.1` (dbt also accepts `0.1.0`) in `osi/sales.json`, with `osi/` alongside `dbt_project.yml` at the project root. Any other version string raises a parse error. `source` must be the warehouse location of a dbt model, matched by database, schema, and alias: here, a model named `fct_orders` at `analytics.public.fct_orders` ([dbt setup](https://docs.getdbt.com/docs/build/ossie-semantic-models)). The example's expression `dialects` lists follow the [upstream 0.1.1 schema](https://github.com/apache/ossie/blob/osi-0.1.1-rc1/core-spec/osi-schema.json), which validates this JSON.

<!-- generated:dbt-target start -->

```json
{
  "version": "0.1.1",
  "semantic_model": [
    {
      "name": "sales",
      "datasets": [
        {
          "name": "orders",
          "source": "analytics.public.fct_orders",
          "fields": [
            {
              "name": "order_id",
              "expression": {
                "dialects": [
                  {
                    "dialect": "ANSI_SQL",
                    "expression": "order_id"
                  }
                ]
              }
            }
          ]
        }
      ],
      "metrics": [
        {
          "name": "order_count",
          "expression": {
            "dialects": [
              {
                "dialect": "ANSI_SQL",
                "expression": "COUNT(orders.order_id)"
              }
            ]
          }
        }
      ]
    }
  ]
}
```

<!-- generated:dbt-target end -->

Run `dbt compile`: dbt discovers JSON recursively under the root project's `osi/` directory (or configured `osi-paths`) and writes `target/osi_document.json`, `manifest.json`, and `semantic_manifest.json`. Check the model and metric in those artifacts and review warnings for dropped constructs.

**Snowflake import, per Snowflake's documentation:** `0.1.1` with the model at the root. No upstream schema matches this combination: validate the model in the current spec shape first, then rewrite it to Snowflake's shape and test the import. Run this [import](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml) with an existing `analytics.public.orders` table containing `order_id`, and permission to read it and create a semantic view in `analytics.public`:

<!-- generated:snowflake-target start -->

```sql
CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML(
  'analytics.public',
  $$
version: "0.1.1"
name: sales
datasets:
  - name: orders
    source: analytics.public.orders
    fields:
      - name: order_id
        expression:
          dialects:
            - dialect: SNOWFLAKE
              expression: order_id
metrics:
  - name: order_count
    expression:
      dialects:
        - dialect: SNOWFLAKE
          expression: COUNT(order_id)
  $$
);
```

<!-- generated:snowflake-target end -->

dbt's `target/osi_document.json` cannot be passed to Snowflake import as is: dbt writes a `semantic_model` wrapper, while Snowflake expects the model at the root ([dbt documents and artifacts](https://docs.getdbt.com/docs/build/ossie-semantic-models), [Snowflake import](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml)).

The first argument is the target database and schema. The YAML `name` supplies the view name. The [export function](https://docs.snowflake.com/en/sql-reference/functions/system_read_ossie_yaml_from_semantic_view) below returns a `semantic_model` wrapper, so its result differs from the root-level import shape.

```sql
SELECT SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW('analytics.public.sales');
```

## What does an Ossie file look like?

This current-spec model joins orders to customers and defines two calculations. In a dataset metric, `source.<column>` reads a column of the dataset's table directly ([model and expression rules](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md)).

<!-- generated:minimal start -->

```yaml
version: "0.3.0.dev0"
name: sales
datasets:
  - name: orders
    source: analytics.public.orders
    fields:
      - name: order_id
        expression:
          sql: order_id
      - name: customer_id
        expression:
          sql: customer_id
        dimension: {}
    metrics:
      - name: revenue
        expression:
          sql: SUM(source.amount)
  - name: customers
    source: analytics.public.customers
    primary_key: [customer_id]
    fields:
      - name: customer_id
        expression:
          sql: customer_id
relationships:
  - name: orders_to_customers
    from: orders
    to: customers
    from_columns: [customer_id]
    to_columns: [customer_id]
    cardinality: ManyToOne
metrics:
  - name: order_count
    expression:
      sql: COUNT(orders.order_id)
```

<!-- generated:minimal end -->

- `version` selects the format; `name` names the model.
- Each dataset's `name` identifies it within the model; `source` names its underlying table.
- `expression` contains the calculation. `expression: { sql: order_id }` reads the source column with portable SQL.
- `dimension: {}` marks `customer_id` for grouping or filtering.
- `customers.primary_key` identifies its unique customer field.
- `relationships` pairs the two declared `customer_id` fields. `ManyToOne` describes many orders per customer without enforcing the join ([relationship rules](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#cardinality)).

## The core ideas

A **model metric** calculates across declared fields: `COUNT(orders.order_id)` counts orders with a non-null ID. A **dataset metric** belongs to one dataset: `SUM(source.amount)` sums `amount` without declaring it as a field.

See [metric scoping](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#metric-scoping) for composing calculations. `sql` uses [OSSIE_SQL_2026](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/expression_language.md), Ossie's portable SQL subset. Put vendor expressions in `nonportable_dialects`.

## Common mistakes

- Snowflake silently skips any field or metric without a `SNOWFLAKE` or `ANSI_SQL` dialect expression, so an expression given only as portable `sql` is dropped ([dialect rules](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml#usage-notes)).
- dbt's `source` must resolve to a dbt model's warehouse location, not a seed, snapshot, or unrelated table.
- Use `semantic_model` for dbt 0.1.1 documents, but root-level models for the current spec and Snowflake import.
- Use expression `dialects` lists in 0.1.1 and `nonportable_dialects` in 0.3.0.dev0.
- A schema pass doesn't mean the model works. Compare query results in the destination with the originals.

## Tools for working with Ossie today

Start with the validator, which checks both structure and references ([setup](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/validation/README.md)); install [uv](https://docs.astral.sh/uv/getting-started/installation/) and Git, then run:

```bash
git clone https://github.com/apache/ossie.git
cd ossie
uv run validation/validate.py ../model.yaml
```

**Pin the schema revision:** save a schema from a fixed commit. Pass `--schema ../ossie-schema.json` to the validator:

```bash
git show 43b84be42c242426cc7fb319607299b476ec0707:core-spec/ossie-schema.json > ../ossie-schema.json
```

For a 0.1.1 file, pass the older `core-spec/osi-schema.json` from the `osi-0.1.1-rc1` tag via `--schema`; the validator's current semantic checks apply only to root-level models ([validator](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/validation/validate.py)). Install the Python SDK from the clone with `pip install ./python` ([package](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/python/pyproject.toml)).

| Tool                                                                                                                       | Use                                                                        |
| -------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| [Schema and validator](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/validation/README.md) | Author and validate current-spec YAML/JSON.                                |
| [Python SDK](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/python/README.md)               | Load and save models; install from source.                                 |
| [Cube converter](https://github.com/apache/ossie-converters/blob/main/cube/README.md)                                      | Cube YAML ↔ Ossie.                                                        |
| [dbt converter](https://github.com/apache/ossie-converters/blob/main/dbt/README.md)                                        | MetricFlow manifest ↔ Ossie.                                              |
| [Microsoft converter](https://github.com/apache/ossie-converters/blob/main/microsoft/README.md)                            | Power BI / Fabric ↔ Ossie; targets 0.3.0.dev0.                            |
| [BigQuery converter](https://github.com/apache/ossie-converters/blob/main/bigquery/README.md)                              | Ossie → LookML; active development.                                        |
| [Databricks converter](https://github.com/apache/ossie-converters/blob/main/databricks/README.md)                          | Unity Catalog metric views ↔ Ossie.                                       |
| [Snowflake converter](https://github.com/apache/ossie-converters/blob/main/snowflake/README.md)                            | Ossie → Cortex Analyst YAML, a different target from semantic-view import. |

Clone [ossie-converters](https://github.com/apache/ossie-converters/blob/main/README.md) with `git clone --recurse-submodules https://github.com/apache/ossie-converters.git`, enter the converter directory, and follow its README. Check its mapping limits.

The [compliance suites](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/compliance/README.md) and [portability suite](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/compliance/portability/grader/README.md) are for engine and converter authors.

<details>
<summary>Remaining converters and tools</summary>

Here, an ontology is a model of concepts and their relationships.

| Converter                                                                                                   | Direction | Format or limit                                            |
| ----------------------------------------------------------------------------------------------------------- | --------- | ---------------------------------------------------------- |
| [gooddata](https://github.com/apache/ossie-converters/blob/main/gooddata/README.md)                         | Both      | Writes ANSI_SQL and MAQL expressions                       |
| [hex](https://github.com/apache/ossie-converters/blob/main/hex/README.md)                                   | Export    | Export documented; portable sql alone unsupported.         |
| [holistics](https://github.com/apache/ossie-converters/blob/main/holistics/README.md)                       | Both      | AQL stays vendor-specific                                  |
| [honeydew](https://github.com/apache/ossie-converters/blob/main/honeydew/README.md)                         | Both      | Flat models only                                           |
| [lightdash](https://github.com/apache/ossie-converters/blob/main/lightdash/README.md)                       | Both      | Native models are the default export                       |
| [omni](https://github.com/apache/ossie-converters/blob/main/omni/README.md)                                 | Both      | Offline directory conversion                               |
| [orionbelt](https://github.com/apache/ossie-converters/blob/main/orionbelt/README.md)                       | Both      | Python 3.12+                                               |
| [salesforce](https://github.com/apache/ossie-converters/blob/main/salesforce/README.md)                     | Both      | Java 21+ and Maven                                         |
| [sigma](https://github.com/apache/ossie-converters/blob/main/sigma/README.md)                               | Both      | Sigma data-model files                                     |
| [slayer](https://github.com/apache/ossie-converters/blob/main/slayer/README.md)                             | Both      | SLayer native store.                                       |
| [solid](https://github.com/apache/ossie-converters/blob/main/solid/README.md)                               | Both      | Reads 0.1.1, 0.2.0.dev0, and 0.3.0.dev0                    |
| [tableau](https://github.com/apache/ossie-converters/blob/main/tableau/README.md)                           | Both      | TDS export supports Snowflake and BigQuery                 |
| [thoughtspot](https://github.com/apache/ossie-converters/blob/main/thoughtspot/README.md)                   | Both      | Reads and writes sets of files, without an API connection  |
| [wisdom](https://github.com/apache/ossie-converters/blob/main/wisdom/README.md)                             | Both      | Reports information loss as warnings                       |
| [wisdom-semantic-view](https://github.com/apache/ossie-converters/blob/main/wisdom-semantic-view/README.md) | Both      | Snowflake semantic views ↔ Wisdom exports.                |
| [celonis](https://github.com/apache/ossie-converters/blob/main/celonis/README.md)                           | Both      | Targets 0.3.0.dev0                                         |
| [nvidia](https://github.com/apache/ossie-converters/blob/main/nvidia/README.md)                             | Both      | Formerly GSF                                               |
| [palantir](https://github.com/apache/ossie-converters/blob/main/palantir/README.md)                         | Import    | Produces an Ossie ontology, not only a core semantic model |
| [relationalai](https://github.com/apache/ossie-converters/blob/main/relationalai/README.md)                 | Export    | Ossie ontology → PyRel.                                    |
| [ataccama](https://github.com/apache/ossie-converters/blob/main/ataccama/README.md)                         | Import    | Scoped catalog extraction only                             |
| [atlan](https://github.com/apache/ossie-converters/blob/main/atlan/README.md)                               | Both      | Offline conversion                                         |
| [polaris](https://github.com/apache/ossie-converters/blob/main/polaris/README.md)                           | Both      | Bootstrap only                                             |
| [ontology](https://github.com/apache/ossie-converters/blob/main/ontology/README.md)                         | Both      | Ossie ontology objects ↔ YAML.                            |
| [linkml](https://github.com/apache/ossie-converters/blob/main/linkml/README.md)                             | Both      | LinkML ↔ Ossie ontology.                                  |
| [owl](https://github.com/apache/ossie-converters/blob/main/owl/README.md)                                   | Both      | Through LinkML                                             |
| [rdfs](https://github.com/apache/ossie-converters/blob/main/rdfs/README.md)                                 | Both      | Lossy                                                      |
| [shacl](https://github.com/apache/ossie-converters/blob/main/shacl/README.md)                               | Export    | Through LinkML                                             |

- [Ossie SQL Test runner](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/ost/README.md): compare query output with expected results.
- [Honeydew native integration](https://honeydew.ai/docs/integration/apache-ossie-osi): documents an older 0.2.0.dev0 shape.

</details>

## How does it differ from a semantic layer?

Ossie exchanges definitions. A semantic layer also interprets them to generate or run queries ([specification layers](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec_layers.md)).

See [Apache Ossie vs dbt MetricFlow, LookML, and Cube](./apache-ossie-vs-metricflow-lookml-cube.md) for formats, query interfaces, and conversion limits.

For explanations, review history, and how to link them to a metric definition, see [OKF vs Apache Ossie](./okf-vs-apache-ossie.md).

| Tool                     | Concrete integration                                                                                                                                                                                                                                                                                                                                              |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| LookML                   | [LookML](https://cloud.google.com/looker/docs/what-is-lookml) is Looker's language for dimensions, aggregates, and relationships. The BigQuery converter above exports Ossie to LookML.                                                                                                                                                                           |
| MetricFlow               | [MetricFlow](https://docs.getdbt.com/docs/build/about-metricflow) builds SQL for metrics in dbt's Semantic Layer. [dbt 1.12](https://docs.getdbt.com/docs/build/ossie-semantic-models) accepts Ossie as an alternative input; the dbt converter above maps its semantic manifest both ways.                                                                       |
| Cube                     | Cube is a semantic layer for defining dimensions, measures, and joins. Its [preview integration](https://docs.cube.dev/docs/integrations/apache-ossie) converts models in both directions.                                                                                                                                                                        |
| Snowflake semantic views | Snowflake semantic views are database objects holding semantic definitions for querying. [Import](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml) and [export](https://docs.snowflake.com/en/sql-reference/functions/system_read_ossie_yaml_from_semantic_view) exchange model definitions with Ossie. |

## What changed between versions?

<!-- generated:versions start -->

| Version               | Date or period                           | Status                       | Use it?                                                        |
| --------------------- | ---------------------------------------- | ---------------------------- | -------------------------------------------------------------- |
| Before 0.1.1          | 2025-12-12–2026-03-09                    | Historical drafts            | Read historical files only.                                    |
| 0.1.1 / osi-0.1.1-rc1 | 2026-03-09–2026-05-19; RC tag 2026-05-19 | Release candidate only       | When your tool requires it.                                    |
| 0.2.0.dev0            | 2026-05-19–2026-11-09                    | Abandoned development label  | Only for an existing integration. No 0.2.0 release is planned. |
| 0.3.0.dev0            | Since 2026-11-09                         | Current development; mutable | For the current spec, with a schema revision pinned.           |
| 0.3.0-incubating      | Planned; no date announced               | Planned release              | Wait for the release.                                          |

<!-- generated:versions end -->

### Before 0.1.1

Early drafts had no version field, followed by a withdrawn `1.0` label. Neither was a stable release ([history](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md)).

### Migrating 0.1.1 to 0.3.0.dev0

- Move each entry of `semantic_model` into its own file, with its properties at the root, and update `version`.
- Remove root `dialects` and `vendors`. Move portable expressions into `sql`; rename other expression `dialects` lists to `nonportable_dialects`.
- Rename `custom_extensions` to `nonportable_extensions` and convert string `data` payloads to objects.
- Declare fields used by keys, relationships, and model metrics. Use nonempty names and keys, listing each key field once.

The abandoned `0.2.0.dev0` label covered several incompatible shapes ([history](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md)).

## Using it with DataHub

DataHub catalogs [metrics and semantic models](../features/feature-guides/metrics-and-semantic-models.md). To catalog a `0.3.0.dev0` model, follow [Load an Apache Ossie model into DataHub](../features/feature-guides/ossie-compatibility.md).

## Sources

- [Core specification](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md) and [change log](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md).
- [Converter repository](https://github.com/apache/ossie-converters); individual tool instructions are linked above.

<!-- generated:checked start -->

Last checked against the [upstream specification](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md): 2026-12-07.

<!-- generated:checked end -->
