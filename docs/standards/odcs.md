---
title: What is ODCS? The Open Data Contract Standard
description: "ODCS (Open Data Contract Standard) is the Linux Foundation Bitol project's YAML standard for data contracts. See an example, the dbt comparison, and DataHub import."
---

# What is ODCS? The Open Data Contract Standard

The Open Data Contract Standard (ODCS) is a YAML standard, maintained by the Linux Foundation AI & Data's Bitol project, for data contracts that record what a data producer promises consumers about a dataset's schema, quality, and service levels. It is licensed under Apache 2.0 and versioned through releases; the current approved release is **v3.2.0**, published on **September 8, 2026** ([release](https://github.com/bitol-io/open-data-contract-standard/releases/tag/v3.2.0)).

A contract file records the table schema, quality rules, service-level agreements (SLAs), responsible team, and servers where the data lives. It describes the promise. Tools validate the file and test whether the data meets it ([specification](https://github.com/bitol-io/open-data-contract-standard/blob/v3.2.0/docs/README.md)).

## What does a small contract look like?

Save this as `orders.odcs.yaml`. It describes one Snowflake table, two quality checks, an owner, and a one-hour freshness promise:

<!-- generated:contract start -->

```yaml
apiVersion: v3.2.0
kind: DataContract
id: orders-contract
name: Orders
version: 1.0.0
status: active
team:
  name: Commerce data
  members:
    - username: data-owner
      role: owner
servers:
  - server: production
    type: snowflake
    account: example-account
    database: my_db
    schema: my_schema
schema:
  - name: orders
    physicalName: orders
    properties:
      - name: order_id
        logicalType: integer
        required: true
        unique: true
      - name: amount
        logicalType: number
        quality:
          - id: amount-not-null
            type: library
            metric: nullValues
            mustBe: 0
      - name: updated_at
        logicalType: timestamp
    quality:
      - id: orders-not-empty
        type: library
        metric: rowCount
        mustBeGreaterThan: 0
slaProperties:
  - property: latency
    value: 1
    unit: h
    element: orders.updated_at
```

<!-- generated:contract end -->

`apiVersion` selects the ODCS format. `version` is your agreement's version, and `id` identifies the agreement across edits. `schema` lists tables and their typed `properties`. Here, `order_id` is required and unique, `amount` must have zero nulls, and the table must contain at least one row. The latency SLA uses `updated_at` to describe freshness. `team` names the responsible team and its owner, while `servers` locates the physical table ([quality metrics](https://github.com/bitol-io/open-data-contract-standard/blob/v3.2.0/docs/data-quality.md), [SLAs](https://github.com/bitol-io/open-data-contract-standard/blob/v3.2.0/docs/service-level-agreement.md)).

## Do I need ODCS if I have dbt model contracts?

Use both when consumers need an agreement beyond a dbt model's column names and types. A dbt model contract checks that a model produces its declared schema when dbt builds it. ODCS carries the wider agreement across tools ([dbt contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts)).

| You need to…                                                                       | Use                                                                                         |
| ---------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| Enforce a model's declared column names and types during a dbt build               | dbt model contracts.                                                                        |
| Share quality expectations, freshness, owners, and server locations with consumers | ODCS.                                                                                       |
| Build with dbt and publish the agreement to other tools                            | Both. Pick one as the source of truth for columns and review both in the same pull request. |

## How do I check a contract?

Choose the JSON Schema script for CI without an extra CLI, or datacontract-cli if you also want its linting. Validate before importing. These commands pin the schema to the v3.2.0 release and the Python dependencies to specific versions:

```bash
python -m pip install jsonschema==4.26.0 pyyaml==6.0.4
curl -fsSL https://raw.githubusercontent.com/bitol-io/open-data-contract-standard/v3.2.0/schema/odcs-json-schema-v3.2.0.json -o odcs-schema.json
python - <<'PY'
import json
import yaml
from jsonschema import Draft202012Validator

with open("odcs-schema.json") as stream:
    schema = json.load(stream)
with open("orders.odcs.yaml") as stream:
    contract = yaml.safe_load(stream)
Draft202012Validator.check_schema(schema)
Draft202012Validator(schema).validate(contract)
print("Valid ODCS contract")
PY
```

A pass prints `Valid ODCS contract` and exits `0`. Invalid YAML or a schema violation raises an error and exits nonzero. This checks the file, not the Snowflake data or whether the SLA is met.

Pin the schema at a release tag for reproducible CI. The version-named file on the default branch receives fixes, so validation results can change ([schema README](https://github.com/bitol-io/open-data-contract-standard/blob/v3.2.0/schema/README.md)).

[Data Contract CLI](https://docs.datacontract.com/open-data-contract-standard) is another option: version **1.2.12** supports ODCS v3.0.0 through v3.2.0. To lint the example:

```bash
python -m pip install datacontract-cli==1.2.12
datacontract lint orders.odcs.yaml
```

Common mistakes that fail the v3.2.0 release schema:

- Omitting `apiVersion`: a required key is missing at the contract root.
- Writing `apiVersion: 3.2.0`: the allowed value is `v3.2.0`, including the `v`.
- Using only `rule: rowCount` in a library quality check: v3.1.0 onward requires `metric: rowCount` at the rule's path, such as `schema[0].quality[0]`.
- Adding a free-form top-level key such as `ownerTeam`: put extensions in `customProperties`, as entries with `property` and `value`.

## How do I import it into DataHub?

Install the [`odcs` ingestion source](../generated/ingestion/sources/odcs.md):

```bash
python -m pip install 'acryl-datahub[odcs]'
```

Ingest the physical table with the [Snowflake source](../generated/ingestion/sources/snowflake.md) first, then save this as `recipe.yml`. Supply `DATAHUB_GMS_TOKEN` using a [personal access token](../authentication/personal-access-tokens.md):

```yaml
source:
  type: odcs
  config:
    path: ./orders.odcs.yaml
    strict_validation: true
    env: PROD
    data_contract_urn: id # Keep the contract identity tied to the ODCS id
    bind_to_physical_dataset: true
sink:
  type: datahub-rest
  config:
    server: http://localhost:8080 # DataHub Cloud: https://<your-instance>.acryl.io/gms
    token: "${DATAHUB_GMS_TOKEN}" # Settings > Access Tokens > Generate Personal Access Token
```

Run `datahub ingest -c recipe.yml`.

**Check it worked:** find `my_db.my_schema.orders` on Snowflake in the UI and open its **Contract** tab. This recipe groups the quality, freshness, and schema assertions there, preserving Snowflake's schema, descriptions, and owners. A check with no run history has not passed yet.

### Report check results

DataHub stores and shows results for these declared assertions; your pipeline or another tool runs each check and posts its result.

List the table's assertion URNs with the [dataset assertions query](../api/tutorials/custom-assertions.md#get-assertions-for-dataset). Use the same token as the recipe; reporting requires **Edit Assertions** on the table:

```bash
DATAHUB_GMS_URL='http://localhost:8080' # Cloud: https://<your-instance>.acryl.io/gms
curl -fsS "$DATAHUB_GMS_URL/api/graphql" \
  -H "Authorization: Bearer $DATAHUB_GMS_TOKEN" \
  -H 'Content-Type: application/json' --data-binary @- <<'JSON'
{"query":"{ dataset(urn: \"urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_schema.orders,PROD)\") { assertions(start: 0, count: 1000) { total assertions { urn info { type description customProperties { key value } } } } } }"}
JSON
```

Each assertion's `description` names its rule, such as `rowCount` or `nullValues on amount`. Its custom properties carry the rule's `odcs.rule.id`, `odcs.rule.name` and `odcs.rule.metric`, so give each quality rule an `id` in the contract and match results by it. Copy the URN of the check you ran (here, the one whose `odcs.rule.id` is `orders-not-empty`). After it passes, post `SUCCESS` using that URN and its execution time in Unix milliseconds; replace both sample values below:

```bash
ASSERTION_URN='urn:li:assertion:paste-the-returned-urn-id-here'
TIMESTAMP_MILLIS=1796688000000
curl -fsS "$DATAHUB_GMS_URL/api/graphql" \
  -H "Authorization: Bearer $DATAHUB_GMS_TOKEN" \
  -H 'Content-Type: application/json' --data-binary @- <<JSON
{"query":"mutation { reportAssertionResult(urn: \"$ASSERTION_URN\", result: { timestampMillis: $TIMESTAMP_MILLIS, type: SUCCESS }) }"}
JSON
```

`data.reportAssertionResult: true` confirms the result was recorded. Report each check separately, using `FAILURE` or `ERROR` when appropriate ([reporting API](../api/tutorials/custom-assertions.md#report-results-for-custom-assertions)). [datacontract-cli 1.2.12](https://github.com/datacontract/datacontract-cli/blob/v1.2.12/datacontract/cli.py) can run the checks with `datacontract test` and a configured source connection; post each result to the assertion whose `odcs.rule.id` matches. The table's **Quality** tab shows every check on it together: the contract's assertions, your dbt tests (which the dbt source ingests as their own assertions), and any checks you add in Observe.

**On DataHub Cloud, Observe can run the same kinds of checks for you.** [DataHub Cloud Observe](../managed-datahub/observe/overview.md) runs freshness, volume, column, schema and custom SQL checks on the Snowflake table itself, on a schedule, with anomaly detection and Slack alerts. Set up the equivalent checks there: a [volume check](../managed-datahub/observe/volume-assertions.md) for `orders-not-empty`, a [column check](../managed-datahub/observe/column-assertions.md) for nulls in `amount`, and a [freshness check](../managed-datahub/observe/freshness-assertions.md) for the one-hour latency SLA. Their results show on the same **Quality** tab. Observe doesn't run the assertions the ODCS import declares; those still need results posted as above.

### Details

- **Defaults this page relies on:** `emit_assertions`, `emit_schema_assertion` and `emit_data_contract` are on by default. Turning one off leaves out the quality and freshness assertions, the schema assertion, or the contract, and the steps above don't apply to what's left out. A schema entry with no assertions gets no contract, so turning off both assertion settings also leaves out the contract. Cleaning up a retired contract also needs `emit_data_contract` on.
- **Versions and validation:** the source reads v3.0.0, v3.0.1, v3.0.2, v3.1.0, and v3.2.0, checking all three v3.0 releases against the v3.0.2 schema. Other versions, including v2, are skipped with a warning. This recipe skips invalid files; without `strict_validation: true`, it proceeds with warnings.
- **Binding:** the first mappable `servers[]` entry supplies `database.schema.table`, using the schema entry's `physicalName` (else `name`) and source `env` (`PROD` here). `account` does not take part. `MY_DB.MY_SCHEMA.ORDERS` binds to `my_db.my_schema.orders`, matching Snowflake ingestion's default lowercasing. Set `lowercase_physical_urns: false` only when Snowflake ingestion uses `convert_urns_to_lowercase: false`.
- **Platform instance:** if Snowflake ingestion sets `platform_instance`, match it with `server_overrides: [{server: production, env: PROD, platform_instance: your_instance}]` in the ODCS config. Match its `env` too.
- **Missing table:** with this recipe's DataHub connection, a table not found produces a warning. The contract and assertions go on a separate `odcs` dataset representing the contract's table definition. Ingest the Snowflake table first, then re-run the ODCS recipe to bind them to it. A successfully bound, one-server contract needs no separate dataset or **Logical Models** flag.
- **Stored file and identity:** the full contract file is stored with the contract; a file too large to store is left out, with a warning. With `data_contract_urn: id`, re-runs keep its identity while the ODCS `id` and schema entry's `id` (else `name`) stay stable; changing `version` alone creates no new contract.
- **Lifecycle:** `status: deprecated` keeps the contract `ACTIVE`. `status: retired` stops emitting the contract and assertions. With this recipe's connection, the source soft-deletes its prior contract unless input could not be read or this run still emits the same contract URN. Neither status deprecates the physical Snowflake table.

## How do agents use an imported contract?

An agent can find a table's contract and latest check results before writing SQL. Treat a contract in `PENDING` state (not yet active) or a check with no completed run as unverified.

Use the [Model Context Protocol (MCP) server](../features/feature-guides/mcp.md#tools):

- Search for the physical table, then call `get_entities` with `fields=["contract"]` for its contract URN and state.
- Fetch the contract URN with `get_entities` to read its state, member assertions, and each member's latest completed run. DataHub Cloud also returns assertion status and a combined result.
- For an assertion's definition and recent observed values, call `get_entities` on its URN with `fields=["info", "runEvents"]`.

[ODCS v3.2.0 adds](https://github.com/bitol-io/open-data-contract-standard/blob/v3.2.0/CHANGELOG.md):

- `context`: instructions, verified questions and answers, and constraints. This recipe does not copy that context into the Snowflake table's description.
- `synonyms`: alternate names. This recipe does not copy column synonyms into Snowflake column AI context; DataHub does not yet map table synonyms.
- `semanticType`: columns, measures, and dimensions. DataHub excludes measures from schema assertions and skips their column quality rules on a bound table; other semantic roles are not yet mapped.

## How do I migrate older contracts?

**v2 to v3 is a redesign.** Rebuild the schema and server sections rather than changing only `apiVersion` ([v3.0.0 changes](https://github.com/bitol-io/open-data-contract-standard/blob/v3.0.0/CHANGELOG.md)):

| v2 key                                       | v3 key or structure                           |
| -------------------------------------------- | --------------------------------------------- |
| `uuid`                                       | `id`                                          |
| `datasetDomain`                              | `domain`                                      |
| `dataset` / `table` / `columns`              | `schema[]` / `properties[]`                   |
| `stakeholders`                               | `team`                                        |
| `isNullable`                                 | `required`, with the boolean meaning reversed |
| `isUnique` / `isPrimaryKey` / `sampleValues` | `unique` / `primaryKey` / `examples`          |

**v3.0 to v3.1:** change library quality `rule` to `metric` and choose a supported metric name. The `team` array is deprecated in v3.1.0 but remains accepted until v4. Moving it to `team.members`, with the team name on the enclosing object, is recommended. Each custom property needs both `property` and `value`. Replace boolean `exclusiveMinimum` and `exclusiveMaximum` with numeric bounds, and validate again: the JSON Schema rejects more unknown keys ([v3.1.0 changes](https://github.com/bitol-io/open-data-contract-standard/blob/v3.1.0/CHANGELOG.md)).

**v3.1 to v3.2:** existing contracts need no structural rewrite. The new context, synonyms, semantic roles, maps, and vectors are optional. Update `apiVersion` and validate against your chosen v3.2.0 schema ([v3.2.0 changes](https://github.com/bitol-io/open-data-contract-standard/blob/v3.2.0/CHANGELOG.md)).

## Versions and status

The older **Data Contract Specification (DCS)** was deprecated in favor of ODCS on December 5, 2025 ([notice](https://github.com/datacontract/datacontract-specification), [migration guide](https://docs.datacontract.com/migrate-dcs-to-odcs)).

<details>
<summary>Every ODCS version, from the internal template to v3.2.0</summary>

<!-- generated:versions start -->

| Version                                                                                                                      | Release date           | Status                  | What changed                                               |
| ---------------------------------------------------------------------------------------------------------------------------- | ---------------------- | ----------------------- | ---------------------------------------------------------- |
| [v1](https://github.com/bitol-io/open-data-contract-standard/blob/bce4b869ac4e615e59bda3875f4575144cedd1e2/CHANGELOG.md)     | Never released         | Deprecated              | Internal template for tables, quality, and system ratings. |
| [v2.0.0](https://github.com/bitol-io/open-data-contract-standard/blob/bce4b869ac4e615e59bda3875f4575144cedd1e2/CHANGELOG.md) | Not recorded           | Superseded; no tag      | Added versioning, descriptions, team, and SLAs.            |
| [v2.1.0](https://github.com/bitol-io/open-data-contract-standard/blob/bce4b869ac4e615e59bda3875f4575144cedd1e2/CHANGELOG.md) | 2023-03-23 (changelog) | Superseded; no tag      | Expanded quality rules and physical names.                 |
| [v2.1.1](https://github.com/bitol-io/open-data-contract-standard/tree/v2.1.1)                                                | 2023-04-26 (changelog) | Superseded              | First open-source version; extended SLA values.            |
| [v2.2.0](https://github.com/bitol-io/open-data-contract-standard/tree/v2.2.0)                                                | 2023-07-27             | Superseded              | Named ODCS; moved to the AIDA User Group.                  |
| [v2.2.1](https://github.com/bitol-io/open-data-contract-standard/tree/v2.2.1)                                                | 2023-12-18             | Superseded              | First JSON Schema; joined Bitol.                           |
| [v2.2.2](https://github.com/bitol-io/open-data-contract-standard/tree/v2.2.2)                                                | 2024-05-23             | Approved; final v2      | Fixed schema types; added documentation site.              |
| [v3.0.0](https://github.com/bitol-io/open-data-contract-standard/tree/v3.0.0)                                                | 2024-10-20             | Superseded              | Redesigned schema, quality, servers, and team.             |
| [v3.0.1](https://github.com/bitol-io/open-data-contract-standard/tree/v3.0.1)                                                | 2025-01-08             | Superseded              | Extended definition links and custom properties.           |
| [v3.0.2](https://github.com/bitol-io/open-data-contract-standard/tree/v3.0.2)                                                | 2025-03-31             | Superseded              | Added physical column names and team details.              |
| [v3.1.0](https://github.com/bitol-io/open-data-contract-standard/tree/v3.1.0)                                                | 2025-12-08             | Approved; older release | Added relationships, stable IDs, and metric library.       |
| [v3.2.0](https://github.com/bitol-io/open-data-contract-standard/tree/v3.2.0)                                                | 2026-09-08             | Approved; current       | Added AI context, synonyms, maps, and vectors.             |

<!-- generated:versions end -->

Dates follow GitHub releases where available, which sometimes differ from the [changelog](https://github.com/bitol-io/open-data-contract-standard/blob/bce4b869ac4e615e59bda3875f4575144cedd1e2/CHANGELOG.md).

</details>

Bitol's [2026–2027 roadmap (April 2026)](https://github.com/bitol-io/tsc/blob/b4c6374689190f65c001c635d1f144e4e1a51db2/260421%20Bitol%20Roadmap%202026%20-%202027%20%287.6.1%29.pdf) plans v3.3.0 for Q4 with [RFC 0027 on unstructured data quality](https://github.com/bitol-io/tsc/blob/b4c6374689190f65c001c635d1f144e4e1a51db2/rfcs/0027-unstructured-data-quality.md). As of December 7, 2026, the checked upstream has no v3.3.0 tag or announced release day.

<!-- generated:checked start -->

Last checked against the [upstream specification](https://github.com/bitol-io/open-data-contract-standard/blob/bce4b869ac4e615e59bda3875f4575144cedd1e2/docs/README.md): 2026-12-07.

<!-- generated:checked end -->
