## Overview

The [Open Data Contract Standard](https://bitol.io/) (ODCS) is a vendor-neutral YAML standard
for data contracts, maintained by the Linux Foundation's Bitol project. A contract describes
what a dataset should look like: its schema, quality rules, servers, owners, tags, SLAs and
support channels. The spec text and JSON Schemas live in the
[open-data-contract-standard repository](https://github.com/bitol-io/open-data-contract-standard).

The `odcs` source reads ODCS v3.0, v3.1 and v3.2 files and turns each `schema[]` entry
into a dataset with its schema, description, owners, tags, links and glossary terms. By
default it also emits one assertion per quality rule, a schema-compliance assertion and a
native data contract; each can be turned off. These go on a **logical** dataset on the
`odcs` platform, linked with `logicalParent` to the physical table when the entry binds to
one; with `bind_to_physical_dataset`, a bound entry whose table is in DataHub gets them on
the physical table itself. Domains, data product output ports and stale-metadata removal are optional.

:::info Logical Models are in private beta

The logical `odcs` datasets, and the assertions on them, are always ingested but only show
in the UI when the `LOGICAL_MODELS_ENABLED` feature flag is on (off by default). The `odcs`
platform is marked as logical.

:::

## Concept Mapping

Fields not listed here are not mapped; [Limitations](#limitations) on the module page lists
which of those are reported. Quality rules are covered in
[Quality rules](#quality-rule-mapping).

| ODCS                                                                                     | DataHub                                                               | Notes                                                                                                                                                                                              |
| ---------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id` + `schema[].name`                                                                   | Logical `odcs` Dataset                                                | One per `schema[]` entry, named `{contract_id}.{schema_name}` by default (`logical_dataset_name_template`). With physical binding, a bound entry of a one-server contract has none.                |
| `name` + `schema[].name`                                                                 | `datasetProperties.name`                                              | `"<contract name> — <schema name>"` when both are set.                                                                                                                                             |
| `id`, `version`, `apiVersion`, `status`, `domain`, `dataProduct`, …                      | `datasetProperties.customProperties`                                  | `odcs.id`, `odcs.version`, `odcs.apiVersion`, `odcs.status`, `odcs.schemaName`, `odcs.physicalName`, `odcs.sourceFile`, `odcs.qualityRuleCount`, `odcs.domain`, `odcs.dataProduct`, `odcs.tenant`. |
| Table and contract descriptions, `dataGranularityDescription`, `context`                 | `datasetProperties.description`                                       | See [Descriptions](#descriptions).                                                                                                                                                                 |
| `schema[].properties[]`                                                                  | `schemaMetadata.fields[]`                                             | Nested properties get dotted paths (`address.city`). Unknown types fall back to `NullType` and are reported.                                                                                       |
| Property `required` / `primaryKey`                                                       | `nullable` / `isPartOfKey`                                            | `nullable = not required`.                                                                                                                                                                         |
| Property `description`, `transformLogic`, `transformDescription`, `enum`, `businessName` | Field description                                                     | See [Descriptions](#descriptions).                                                                                                                                                                 |
| Top-level, `schema[].tags[]` and property `tags[]`                                       | `globalTags`                                                          | `tag_prefix` is prepended when set. Top-level tags follow `replicate_contract_metadata`.                                                                                                           |
| `team[]`                                                                                 | `ownership`                                                           | Unknown roles become Technical Owner (reported). Members with `dateOut` are skipped. Follows `replicate_contract_metadata`.                                                                        |
| `authoritativeDefinitions[]` (any level)                                                 | `institutionalMemory`                                                 | Links DataHub can't store are skipped and reported.                                                                                                                                                |
| Property `authoritativeDefinitions[]` with `type: businessDefinition`                    | Field glossary term                                                   | See [Glossary terms](#glossary-terms).                                                                                                                                                             |
| Property `classification`                                                                | Field glossary term                                                   | `classification-<value>`, or the term `classification_glossary_term_mapping` maps the value to.                                                                                                    |
| `slaProperties[]`, `property: latency`                                                   | Freshness assertion                                                   | With `emit_assertions`; referenced from the data contract when one is written. See [SLAs](#slas).                                                                                                  |
| `slaProperties[]`, `property: retention`                                                 | Dataset glossary term                                                 | With `retention_glossary_terms`. See [SLAs](#slas).                                                                                                                                                |
| `support[]`                                                                              | `institutionalMemory`                                                 | `Support: <channel> (<tool>)`. Channels without a storable URL are reported.                                                                                                                       |
| Typed `servers[]` entry                                                                  | `logicalParent` on the physical dataset                               | See [Physical table resolution](#physical-table-resolution).                                                                                                                                       |
| `domain`                                                                                 | `domains` on the logical datasets                                     | With `emit_domain_association`. A missing domain is created unless `verify_domain_exists`. See [Domains](#domains).                                                                                |
| `dataProduct`                                                                            | Data Product output port                                              | With `emit_data_product_association`. The bound physical table, or the logical dataset when unbound. See [Data product output ports](#data-product-output-ports).                                  |
| `status`                                                                                 | `dataContractStatus`, `deprecation`                                   | See [Data contracts](#data-contracts).                                                                                                                                                             |
| Whole document                                                                           | `dataContractProperties.rawContract`                                  | With `data_contract_urn: id`.                                                                                                                                                                      |
| Declared schema                                                                          | `DATA_SCHEMA` assertion                                               | See [Schema-compliance assertion](#schema-compliance-assertion).                                                                                                                                   |
| v3.2 `logicalType: vector`                                                               | `ArrayType` field                                                     | Dimensions, element type and model are not recorded.                                                                                                                                               |
| v3.2 `deprecated` (schema object, property)                                              | `deprecation` on the dataset / field                                  | Explicit `false` clears it.                                                                                                                                                                        |
| v3.2 property `synonyms[]`                                                               | Field `aiContext.synonyms`                                            | Replaces the field's synonyms; `status: deprecated` entries are skipped, `locale` and `source` dropped.                                                                                            |
| v3.2 `semanticType: measure`                                                             | Kept in `schemaMetadata`, left out of the schema-compliance assertion | A measure is an aggregate, not a column. No metric entity is created.                                                                                                                              |
