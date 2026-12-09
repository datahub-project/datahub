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

| Source Concept| DataHub Concept| Notes |
| --- | --- | --- |
| `id` + `schema[].name` | Logical `odcs` [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | One per `schema[]` entry, named `{contract_id}.{schema_name}` by default (`logical_dataset_name_template`). With physical binding, a bound entry of a one-server contract has none. |
| `name` + `schema[].name` | `datasetProperties.name` | `"<contract name> — <schema name>"` when both are set. |
| `id`, `version`, `apiVersion`, `status`, `domain`, `dataProduct`, … | `datasetProperties.customProperties` | `odcs.id`, `odcs.version`, `odcs.apiVersion`, `odcs.status`, `odcs.schemaName`, `odcs.physicalName`, `odcs.sourceFile`, `odcs.qualityRuleCount`, `odcs.domain`, `odcs.dataProduct`, `odcs.tenant`. |
| Table and contract descriptions, `dataGranularityDescription` | `datasetProperties.description` | See [Descriptions](#descriptions). |
| v3.2 `context` (contract and `schema[]`) | Dataset `aiContext` | On servers without AI context on datasets, or without a connection, it goes into the description. See [Descriptions](#descriptions). |
| `schema[].properties[]` | `schemaMetadata.fields[]` | Nested properties get dotted paths (`address.city`). Unknown types fall back to `NullType` and are reported. |
| Property `required` / `primaryKey` | `nullable` / `isPartOfKey` | `nullable = not required`. |
| Property `description`, `transformLogic`, `transformDescription`, `enum`, `businessName` | Field description | See [Descriptions](#descriptions). |
| Top-level, `schema[].tags[]` and property `tags[]` | [Tag](../../metamodel/entities/tag.md) (subtype: —) in `globalTags` | `tag_prefix` is prepended when set. Top-level tags follow `replicate_contract_metadata`. |
| `team[]` | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) or [Corp Group](../../metamodel/entities/corpGroup.md) (subtype: —) in `ownership` | A Corp Group only when given as a `urn:li:corpGroup:` urn. Unknown roles become Technical Owner (reported). Members with `dateOut` are skipped. Follows `replicate_contract_metadata`. |
| `authoritativeDefinitions[]` (any level) | `institutionalMemory` | Links DataHub can't store are skipped and reported. |
| Property `authoritativeDefinitions[]` with `type: businessDefinition` | Field [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | See [Glossary terms](#glossary-terms). |
| Property `classification` | Field [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | `classification-<value>`, or the term `classification_glossary_term_mapping` maps the value to. |
| `slaProperties[]`, `property: latency` | Freshness [Assertion](../../metamodel/entities/assertion.md) (subtype: —) | With `emit_assertions` (default `true`); referenced from the data contract when one is written. See [SLAs](#slas). |
| `slaProperties[]`, `property: retention` | Dataset [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | With `retention_glossary_terms` (default empty). See [SLAs](#slas). |
| `support[]` | `institutionalMemory` | `Support: <channel> (<tool>)`. Channels without a storable URL are reported. |
| Typed `servers[]` entry | `logicalParent` on the physical [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | With `emit_logical_parent` (default `true`); the physical dataset's subtype is set by its platform's own source. See [Physical table resolution](#physical-table-resolution). |
| `domain` | [Domain](../../metamodel/entities/domain.md) (subtype: —) in `domains` on the logical datasets | Opt-in via `emit_domain_association` (default `false`). A missing domain is created unless `verify_domain_exists` (default `false`). See [Domains](#domains). |
| `dataProduct` | [Data Product](../../metamodel/entities/dataProduct.md) (subtype: —) output port | Opt-in via `emit_data_product_association` (default `false`). The bound physical table, or the logical dataset when unbound. See [Data product output ports](#data-product-output-ports). |
| `schema[]` entry | [Data Contract](../../metamodel/entities/dataContract.md) (subtype: —) | With `emit_data_contract` (default `true`). See [Data contracts](#data-contracts). |
| `status` | `dataContractStatus`, `deprecation`, and the data contract's lifecycle stage in `status` | Draft, In Review, Deprecated or Archived, when the DataHub server accepts that stage on data contracts. See [Data contracts](#data-contracts). |
| Whole document | `dataContractProperties.rawContract` | With `data_contract_urn: id` (default `ENTITY`). |
| Declared schema | `DATA_SCHEMA` [Assertion](../../metamodel/entities/assertion.md) (subtype: —) | With `emit_schema_assertion` (default `true`). See [Schema-compliance assertion](#schema-compliance-assertion). |
| v3.2 `logicalType: vector` | `ArrayType` field | Dimensions, element type and model are not recorded. |
| v3.2 `deprecated` (schema object, property) | `deprecation` on the dataset / field | Explicit `false` clears it. |
| v3.2 property `synonyms[]` | Field `aiContext.synonyms` | Attributed to the contract. A column whose AI context another source stated gets them in its description instead. `status: deprecated` entries are skipped, `locale` and `source` dropped. |
| v3.2 `semanticType: measure` | Kept in `schemaMetadata`, left out of the schema-compliance assertion | A measure is an aggregate, not a column. No metric entity is created. |
