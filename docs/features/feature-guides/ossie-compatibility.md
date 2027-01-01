---
title: Load an Apache Ossie model into DataHub
description: Map an Ossie semantic model to DataHub entities, work around the gaps, and load it with the Python SDK.
---

# Load an Apache Ossie model into DataHub

To catalog an Ossie YAML model, use the Python loader below. DataHub has no Ossie YAML importer or exporter.
DataHub catalogs definitions; it does not execute their SQL or create warehouse tables.
You need `acryl-datahub` 1.7.0.5+, Python 3.10+, a DataHub server (Core 1.7.0+ or Cloud 2.1.0+), its URL, and a token.
For format versions and validation, see [What is Apache Ossie?](../../standards/apache-ossie.md).

## Map your model to DataHub

| Ossie concept                                | DataHub SDK mapping                                                                                                                     |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| Model `name`, `description`                  | `SemanticModel` ID, name, and description.                                                                                              |
| `datasets[]`                                 | `SemanticModelDataset`, a Dataset with subtype `Semantic Model Dataset`; set `semantic_model` and use the dataset name as `alias`.      |
| Dataset `source`                             | Physical table URNs in `upstreams`, matching your warehouse ingestion, including platform instance and environment.                     |
| `datasets[].fields[]`                        | `SemanticFieldInput` entries in the dataset's `schema`; copy `name` to `field_path`, plus description, expression, and AI context.      |
| `metrics[]`, `datasets[].metrics[]`          | `Metric` entities with `semantic_model`; include the dataset name in dataset-scoped metric IDs.                                         |
| Metric `name`, `display_name`, `description` | Use Ossie `name` in the ID; SDK `name` is `display_name` when present, otherwise Ossie `name`. Copy the description.                    |
| `relationships[]`                            | `SemanticModelRelationshipInput`: dataset names become `from_alias` / `to_alias`, and field lists become `from_columns` / `to_columns`. |

Validate field and key references with Ossie's semantic validator before loading.
Don't swap relationship `from` and `to`: map `ManyToOne` (default) to `N_ONE`,
`OneToMany` to `ONE_N`, and `OneToOne` to `ONE_ONE`.

## Limitations and workarounds

The loader keeps your YAML in `native_definition`. DataHub stores it without parsing it and cannot provide a lossless round trip.
Use [structured properties](../../api/tutorials/structured-properties.md) to store additional metadata such as labels, key order, and metric datatypes. Presentation hints do not control DataHub's UI.

| Ossie information                                       | Gap and what to do                                                                                                                         |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Document `version`                                      | No dedicated field.                                                                                                                        |
| A query in Dataset `source`                             | A query is not a table URN: use `view_definition` and supply input tables as `upstreams`; adapt the loader before using query sources.     |
| `primary_key` order, `unique_keys`                      | Per-field key flags lose composite-key order and alternate keys.                                                                           |
| Field `display_name`, `label`                           | `SemanticFieldInput` has no display-name argument. Keep `field_path` as the identifier.                                                    |
| Field `datatype`                                        | Map to warehouse type strings. The example omits precision and timezone detail. Resolve missing or `Opaque` types from the source schema.  |
| Metric `datatype`                                       | No metric type field.                                                                                                                      |
| Field and metric `extended_metadata`                    | No full presentation-hint mapping. A field's `default_aggregation` can inform `aggregation_function` when you explicitly assign `MEASURE`. |
| Dataset-scoped metric identity                          | No dataset-scope field; encode scope in the ID and supply lineage explicitly.                                                              |
| Unknown dialect names                                   | `OTHER` loses the dialect name. The loader keeps every `nonportable_dialects` entry and portable `sql` as `OTHER` when both are present.   |
| Dataset `ai_context`                                    | Logical datasets have no AI context aspect; move applicable guidance to the model or its fields.                                           |
| `nonportable_extensions[]`, separate ontology documents | No automatic mapping. Define extension and glossary mappings yourself.                                                                     |

## Load your YAML with the SDK

```bash
pip install "acryl-datahub>=1.7.0.5" PyYAML
```

Builders first appeared in SDK **1.6.0.17**. Metric lineage requires **1.7.0.5**. See the [server requirements](./metrics-and-semantic-models.md#prerequisites).
Get the GMS URL from your administrator (`http://localhost:8080` locally) and a token from
**Settings → Access Tokens** ([token setup](../../authentication/personal-access-tokens.md)).

Save this input as `orders_model.ossie.yaml`:

```yaml
version: "0.3.0.dev0"
name: orders_model
ai_context: { instructions: Use for revenue analytics. }
datasets:
  - name: ORDERS
    source: analytics.raw.orders
    primary_key: [order_id]
    fields:
      - { name: order_id, datatype: Integer, expression: { sql: order_id } }
      - {
          name: customer_id,
          datatype: Integer,
          expression: { sql: customer_id },
        }
      - name: order_ts
        datatype: DateTime
        expression: { sql: order_ts }
        dimension: { is_time: true }
      - { name: amount, datatype: Float, expression: { sql: amount } }
  - name: CUSTOMERS
    source: analytics.raw.customers
    primary_key: [customer_id]
    fields:
      - {
          name: customer_id,
          datatype: Integer,
          expression: { sql: customer_id },
        }
relationships:
  - name: orders_to_customers
    from: ORDERS
    to: CUSTOMERS
    from_columns: [customer_id]
    to_columns: [customer_id]
    cardinality: ManyToOne
metrics:
  - name: total_revenue
    display_name: Total revenue
    expression: { sql: SUM(ORDERS.amount) }
    ai_context: { synonyms: [revenue] }
```

Save this as `load_ossie.py`. Set `DATAHUB_GMS_URL` and `DATAHUB_GMS_TOKEN` in your shell and run `python load_ossie.py orders_model.ossie.yaml`.
`platform` and `env` must match your warehouse ingestion. `path` is your namespace for model and metric URNs, not the warehouse database.
Match `platform_instance` and `convert_urns_to_lowercase` to your ingestion recipe too.
Snowflake defaults to lowercasing table URNs, so the script lowercases YAML `source` names.

```python
import argparse
import json
import os
from pathlib import Path

import yaml
from datahub.metadata.schema_classes import DialectClass, SemanticFieldTypeClass
from datahub.metadata.urns import DatasetUrn
from datahub.sdk import (
    AiContextInput, DataHubClient, DialectExpressionInput, Metric, SemanticFieldInput,
    SemanticModel, SemanticModelDataset, SemanticModelRelationshipInput,
)

platform = "snowflake"
env = "PROD"
path = "analytics.PROD"
platform_instance: str | None = None
convert_urns_to_lowercase = True
# Check each type string with resolve_sql_type(type_string, platform) for your platform.
types = {"String": "varchar", "Integer": "int", "Decimal": "decimal", "Float": "float",
         "Boolean": "boolean", "Date": "date", "Time": "time",
         "DateTime": "timestamp_ntz", "DateTimeTz": "timestamp_tz"}
cardinalities = {"ManyToOne": "N_ONE", "OneToMany": "ONE_N", "OneToOne": "ONE_ONE"}


def expression(
    sql: str | None = None, nonportable_dialects: list[dict[str, str]] | None = None,
) -> list[DialectExpressionInput]:
    expressions: list[DialectExpressionInput] = []
    if sql is not None:
        expressions.append(DialectExpressionInput(expression=sql, dialect=DialectClass.OTHER))
    for entry in nonportable_dialects or []:
        dialect = entry["dialect"]
        if dialect not in {"ANSI_SQL", "SNOWFLAKE", "MDX", "TABLEAU", "DATABRICKS", "MAQL"}:
            dialect = DialectClass.OTHER
        expressions.append(DialectExpressionInput(expression=entry["expression"], dialect=dialect))
    return expressions


def ai(value: object) -> AiContextInput | None:
    if isinstance(value, str):
        return AiContextInput(instructions=value)
    if not isinstance(value, dict):
        return None
    known = {k: v for k, v in value.items() if k in {"instructions", "synonyms", "examples"}}
    extra = {k: v for k, v in value.items() if k not in known}
    return AiContextInput(**known, custom_instructions=json.dumps(extra) if extra else None)


parser = argparse.ArgumentParser()
parser.add_argument("yaml_path", type=Path)
args = parser.parse_args()
for key in ("DATAHUB_GMS_URL", "DATAHUB_GMS_TOKEN"):
    if not os.environ.get(key):
        parser.error(f"Set {key} before running this script")
text = args.yaml_path.read_text()
data = yaml.safe_load(text)
model = SemanticModel(platform=platform, path=path, id=data["name"], name=data["name"],
                      description=data.get("description"), native_definition=text,
                      ai_context=ai(data.get("ai_context")))
datasets: list[SemanticModelDataset] = []
for dataset in data.get("datasets", []):
    fields: list[SemanticFieldInput] = []
    for field in dataset.get("fields", []):
        datatype = field.get("datatype")
        if datatype not in types:
            raise ValueError(f"{dataset['name']}.{field['name']}: datatype {datatype!r} is missing or "
                             "unsupported. Supply a concrete source-schema datatype and type mapping.")
        dimension = field.get("dimension", {})
        # A field used in a metric is not automatically a measure.
        fields.append(SemanticFieldInput(
            field_path=field["name"], type=types[datatype],
            semantic_type=(SemanticFieldTypeClass.DIMENSION if "dimension" in field
                           else SemanticFieldTypeClass.OTHER),
            is_part_of_key=field["name"] in dataset.get("primary_key", []),
            is_time_dimension=dimension.get("is_time", datatype in
                                           {"Date", "Time", "DateTime", "DateTimeTz"}),
            description=field.get("description"), expression=expression(**field["expression"]),
            ai_context=ai(field.get("ai_context"))))
    source = dataset["source"].lower() if convert_urns_to_lowercase else dataset["source"]
    datasets.append(SemanticModelDataset(
        platform=platform, name=f"{path}.{data['name']}.{dataset['name']}", env=env,
        semantic_model=model.urn, alias=dataset["name"], schema=fields,
        description=dataset.get("description"),
        upstreams=[DatasetUrn.create_from_ids(
            platform_id=platform, table_name=source, platform_instance=platform_instance, env=env)]))
model.set_datasets(datasets)
model.set_relationships([SemanticModelRelationshipInput(
    name=r.get("name"), from_alias=r["from"], from_columns=r["from_columns"],
    to_alias=r["to"], to_columns=r["to_columns"], ai_context=ai(r.get("ai_context")),
    cardinality=cardinalities[r.get("cardinality", "ManyToOne")],
) for r in data.get("relationships", [])])
metrics: list[Metric] = []
for scope, definitions in [(None, data.get("metrics", []))] + [
    (d["name"], d.get("metrics", [])) for d in data.get("datasets", [])
]:
    for metric in definitions:
        metrics.append(Metric(
            platform=platform, path=f"{path}.{data['name']}",
            id=f"{scope}.{metric['name']}" if scope else metric["name"],
            name=metric.get("display_name", metric["name"]), semantic_model=model.urn,
            description=metric.get("description"), expression=expression(**metric["expression"]),
            ai_context=ai(metric.get("ai_context")),
            upstream_datasets=[d.urn for d in datasets if d.alias == scope] if scope else None))

client = DataHubClient(server=os.environ["DATAHUB_GMS_URL"], token=os.environ["DATAHUB_GMS_TOKEN"])
for entity in [model, *datasets, *metrics]:
    client.entities.upsert(entity)
```

Re-running is safe: `upsert` overwrites the aspects it writes, including edits made in DataHub.
Metrics or datasets removed from the YAML remain in DataHub. Soft-delete one with `client.entities.delete("<entity-urn>")`.

Model-level metrics such as `total_revenue` appear without upstream lineage in DataHub; add it by passing the referenced logical dataset URNs in `Metric(upstream_datasets=[...])` ([SDK guide](../../api/tutorials/semantic-models.md)).

## Check that it worked

After the upserts, fetch the model back in the same script:

```python
loaded = client.entities.get(model.urn)
print(loaded.urn, loaded.name)
assert loaded.native_definition == text
```

Search for `orders_model` or `Total revenue`. The **Metrics** sidebar (`/metrics`) groups metrics by model.
See [Exploring Metrics](./metrics-and-semantic-models.md#exploring-metrics) to enable it.

Checked against Ossie `0.3.0.dev0`.
