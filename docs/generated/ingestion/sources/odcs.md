


# Open Data Contract Standard

## Overview

The [Open Data Contract Standard](https://bitol.io/) (ODCS) is a vendor-neutral YAML standard
for data contracts, maintained by the Linux Foundation's Bitol project. A contract describes
what a dataset should look like: its schema, quality rules, servers, owners, tags, SLAs and
support channels. The spec text and JSON Schemas live in the
[open-data-contract-standard repository](https://github.com/bitol-io/open-data-contract-standard).
New to ODCS? See [What is ODCS?](../../../standards/odcs.md) for the format, its versions and a
small example.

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

| Source Concept                                                                           | DataHub Concept                                                                                                                                   | Notes                                                                                                                                                                                              |
| ---------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id` + `schema[].name`                                                                   | Logical `odcs` [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                                                        | One per `schema[]` entry, named `{contract_id}.{schema_name}` by default (`logical_dataset_name_template`). With physical binding, a bound entry of a one-server contract has none.                |
| `name` + `schema[].name`                                                                 | `datasetProperties.name`                                                                                                                          | `"<contract name> — <schema name>"` when both are set.                                                                                                                                             |
| `id`, `version`, `apiVersion`, `status`, `domain`, `dataProduct`, …                      | `datasetProperties.customProperties`                                                                                                              | `odcs.id`, `odcs.version`, `odcs.apiVersion`, `odcs.status`, `odcs.schemaName`, `odcs.physicalName`, `odcs.sourceFile`, `odcs.qualityRuleCount`, `odcs.domain`, `odcs.dataProduct`, `odcs.tenant`. |
| Table and contract descriptions, `dataGranularityDescription`                            | `datasetProperties.description`                                                                                                                   | See [Descriptions](#descriptions).                                                                                                                                                                 |
| v3.2 `context` (contract and `schema[]`)                                                 | Dataset `aiContext`                                                                                                                               | On servers without AI context on datasets, or without a connection, it goes into the description. See [Descriptions](#descriptions).                                                               |
| `schema[].properties[]`                                                                  | `schemaMetadata.fields[]`                                                                                                                         | Nested properties get dotted paths (`address.city`). Unknown types fall back to `NullType` and are reported.                                                                                       |
| Property `required` / `primaryKey`                                                       | `nullable` / `isPartOfKey`                                                                                                                        | `nullable = not required`.                                                                                                                                                                         |
| Property `description`, `transformLogic`, `transformDescription`, `enum`, `businessName` | Field description                                                                                                                                 | See [Descriptions](#descriptions).                                                                                                                                                                 |
| Top-level, `schema[].tags[]` and property `tags[]`                                       | [Tag](../../metamodel/entities/tag.md) (subtype: —) in `globalTags`                                                                               | `tag_prefix` is prepended when set. Top-level tags follow `replicate_contract_metadata`.                                                                                                           |
| `team[]`                                                                                 | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) or [Corp Group](../../metamodel/entities/corpGroup.md) (subtype: —) in `ownership` | A Corp Group only when given as a `urn:li:corpGroup:` urn. Unknown roles become Technical Owner (reported). Members with `dateOut` are skipped. Follows `replicate_contract_metadata`.             |
| `authoritativeDefinitions[]` (any level)                                                 | `institutionalMemory`                                                                                                                             | Links DataHub can't store are skipped and reported.                                                                                                                                                |
| Property `authoritativeDefinitions[]` with `type: businessDefinition`                    | Field [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —)                                                                      | See [Glossary terms](#glossary-terms).                                                                                                                                                             |
| Property `classification`                                                                | Field [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —)                                                                      | `classification-<value>`, or the term `classification_glossary_term_mapping` maps the value to.                                                                                                    |
| `slaProperties[]`, `property: latency`                                                   | Freshness [Assertion](../../metamodel/entities/assertion.md) (subtype: —)                                                                         | With `emit_assertions` (default `true`); referenced from the data contract when one is written. See [SLAs](#slas).                                                                                 |
| `slaProperties[]`, `property: retention`                                                 | Dataset [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —)                                                                    | With `retention_glossary_terms` (default empty). See [SLAs](#slas).                                                                                                                                |
| `support[]`                                                                              | `institutionalMemory`                                                                                                                             | `Support: <channel> (<tool>)`. Channels without a storable URL are reported.                                                                                                                       |
| Typed `servers[]` entry                                                                  | `logicalParent` on the physical [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                                       | With `emit_logical_parent` (default `true`); the physical dataset's subtype is set by its platform's own source. See [Physical table resolution](#physical-table-resolution).                      |
| `domain`                                                                                 | [Domain](../../metamodel/entities/domain.md) (subtype: —) in `domains` on the logical datasets                                                    | Opt-in via `emit_domain_association` (default `false`). A missing domain is created unless `verify_domain_exists` (default `false`). See [Domains](#domains).                                      |
| `dataProduct`                                                                            | [Data Product](../../metamodel/entities/dataProduct.md) (subtype: —) output port                                                                  | Opt-in via `emit_data_product_association` (default `false`). The bound physical table, or the logical dataset when unbound. See [Data product output ports](#data-product-output-ports).          |
| `schema[]` entry                                                                         | [Data Contract](../../metamodel/entities/dataContract.md) (subtype: —)                                                                            | With `emit_data_contract` (default `true`). See [Data contracts](#data-contracts).                                                                                                                 |
| `status`                                                                                 | `dataContractStatus`, `deprecation`, and the data contract's lifecycle stage in `status`                                                          | Draft, In Review, Deprecated or Archived, when the DataHub server accepts that stage on data contracts. See [Data contracts](#data-contracts).                                                     |
| Whole document                                                                           | `dataContractProperties.rawContract`                                                                                                              | With `data_contract_urn: id` (default `ENTITY`).                                                                                                                                                   |
| Declared schema                                                                          | `DATA_SCHEMA` [Assertion](../../metamodel/entities/assertion.md) (subtype: —)                                                                     | With `emit_schema_assertion` (default `true`). See [Schema-compliance assertion](#schema-compliance-assertion).                                                                                    |
| v3.2 `logicalType: vector`                                                               | `ArrayType` field                                                                                                                                 | Dimensions, element type and model are not recorded.                                                                                                                                               |
| v3.2 `deprecated` (schema object, property)                                              | `deprecation` on the dataset / field                                                                                                              | Explicit `false` clears it.                                                                                                                                                                        |
| v3.2 property `synonyms[]`                                                               | Field `aiContext.synonyms`                                                                                                                        | Attributed to the contract. A column whose AI context another source stated gets them in its description instead. `status: deprecated` entries are skipped, `locale` and `source` dropped.         |
| v3.2 `semanticType: measure`                                                             | Kept in `schemaMetadata`, left out of the schema-compliance assertion                                                                             | A measure is an aggregate, not a column. No metric entity is created.                                                                                                                              |


## Module `odcs`
![Alpha](https://img.shields.io/badge/support%20status-Alpha-lightgrey)


### Important Capabilities
| Capability | Status | Notes |
| ---------- | ------ | ----- |
| Descriptions | ✅ | Dataset and column descriptions. |
| [Detect Deleted Entities](../../../../metadata-ingestion/docs/dev_guides/stateful.md#stale-entity-removal) | ✅ | Via standard stateful ingestion (`stateful_ingestion.remove_stale_metadata`): only the logical `odcs` Datasets, Assertions, and native data contracts ODCS owns are stale-removed; physical datasets, their `logicalParent` links, the optional physical-dataset contract, and any data product the contract names are never marked removed. |
| Extract Ownership | ✅ | Owners derived from `team[]`. |
| Extract Tags | ✅ | Top-level and column-level `tags`. |
| Schema Metadata | ✅ | Canonical schema (types, descriptions, keys) from `schema[].properties[]`. |

### Overview

The `odcs` module reads ODCS v3.0, v3.1 and v3.2 contract files and emits, per `schema[]`
entry, a dataset with the contract's schema and metadata, its quality rules as assertions,
and a native data contract. By default these go on a logical `odcs` dataset, linked to the
physical table when one resolves; [Choosing a mapping](#choosing-a-mapping) covers the alternative of putting
them on the physical table directly.

:::info Looking for the `*.dhub.dc.yaml` CLI?

`datahub datacontract upsert` and its `*.dhub.dc.yaml` files are unrelated to this source and
are being phased out. Ingest ODCS YAML with `source.type: odcs` and `datahub ingest`.

:::

### Prerequisites

#### Install

```bash
pip install 'acryl-datahub[odcs]'
```

#### Supported contracts

- `apiVersion` 3.0.0, 3.0.1 and 3.0.2 (validated against the v3.0.2 JSON Schema), 3.1.0 and
  3.2.0. Anything
  else, including v2.x, is skipped with a warning. `odcs_versions` sets the accepted list.
- One file can describe several tables: each `schema[]` entry becomes its own dataset.
  Contract-level owners, top-level tags and the contract description apply to each of them.
- v3.2 support is partial: v3.2 contracts are accepted and validated, and only the
  additions in the Concept Mapping table are mapped.

#### Where contracts are read from

`path` takes one location or a list mixing any of these:

| Location                    | Example                                | Needs                                                                            |
| --------------------------- | -------------------------------------- | -------------------------------------------------------------------------------- |
| Local file, directory, glob | `./contracts/`, `'**/*.odcs.yaml'`     | —                                                                                |
| S3                          | `s3://my-bucket/contracts/*.odcs.yaml` | `aws_connection`                                                                 |
| GCS                         | `gs://my-bucket/contracts/*.odcs.yaml` | `gcs_connection` (HMAC credentials)                                              |
| HTTP(S), single file        | `https://example.com/orders.odcs.yaml` | `http_connection` for auth: a bearer `token` or `username`/`password`, not both  |
| Git repository              | `git_info` + `path: contracts/`        | An SSH deploy key. Non-URI `path` entries resolve relative to the shallow clone. |

Missing connection blocks are caught when the recipe is validated. `http_connection` also
takes `verify_ssl: false` for trusted hosts with self-signed certificates; turning it off is
reported as a warning. Directories are scanned for `file_extensions` (`.yaml`, `.yml`,
`.odcs.yaml`, `.odcs.yml`).

#### File safety

| Setting                | Default | Effect                                                                                                                                                                                                                             |
| ---------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `max_input_file_bytes` | 5 MB    | Larger files are skipped with a warning before parsing.                                                                                                                                                                            |
| `follow_symlinks`      | `false` | Symlinks are not followed, since that can expose files outside the root in a shared directory. When on, symlinks found in a directory or glob must point inside it; a symlink named directly in `path` is read wherever it points. |
| `strict_validation`    | `false` | Files failing JSON Schema validation are ingested with warnings. Set `true` to skip them; recommended for untrusted input.                                                                                                         |

#### Ingest physical tables first

Physical tables are found from the contract's `servers[]`. With a DataHub connection
(datahub-rest sink) and `verify_physical_urns_exist` on (the default), a table that isn't in
DataHub yet is left unbound with a warning instead of being created as an empty stub. Run the
physical platform's source (Snowflake, Postgres, …) before this one.

#### Enable Logical Models to see logical datasets

Logical `odcs` datasets show in the UI only with `LOGICAL_MODELS_ENABLED` on. On DataHub
Core, set it as an environment variable on the `datahub-gms` container; on DataHub Cloud, ask
your administrator. The metadata is ingested either way.


### Install the Plugin
```shell
pip install 'acryl-datahub[odcs]'
```

### Starter Recipe
Check out the following recipe to get started with ingestion! See [below](#config-details) for full configuration options.


For general pointers on writing and running a recipe, see our [main recipe guide](../../../../metadata-ingestion/README.md#recipes).
```yaml
source:
  type: odcs
  config:
    # Path to a single ODCS YAML file, a directory of contracts, or a glob.
    # May also be a list of any of the above. Each file may describe multiple
    # tables (one `schema[]` entry per table) — every entry becomes its own
    # logical `odcs` Dataset carrying the contract's schema and assertions.
    path: ./contracts/

    # `path` also accepts remote locations:
    #   path: s3://my-bucket/contracts/*.odcs.yaml   # requires aws_connection
    #   path: gs://my-bucket/contracts/*.odcs.yaml   # requires gcs_connection
    #   path: https://example.com/orders.odcs.yaml   # single file only (no globs)
    # aws_connection:
    #   aws_region: us-east-1
    # gcs_connection:
    #   credential:
    #     hmac_access_id: "..."
    #     hmac_access_secret: "..."
    # http_connection:                    # auth for http(s):// URLs; omit for public URLs
    #   token: "${ODCS_HTTP_TOKEN}"       # bearer token (Authorization: Bearer ...)
    #   # username: my-user               # OR basic auth (mutually exclusive with token)
    #   # password: "${ODCS_HTTP_PASSWORD}"
    #   # verify_ssl: false               # skip TLS verification (trusted hosts only)

    # Or clone a Git repository and scan it; non-URI `path` entries above are
    # resolved relative to the checkout (e.g. `path: contracts/`).
    # git_info:
    #   repo: https://github.com/acme/data-contracts
    #   branch: main
    #   deploy_key_file: ~/.ssh/datahub_odcs_deploy_key

    # Physical binding (the logicalParent link) is derived automatically from
    # each contract's spec-required `servers[].type` — no mapping is needed for
    # postgres / mysql / snowflake / bigquery / redshift / databricks /
    # sqlserver / trino servers. Optional overrides refine env or
    # platform_instance for a named `servers[].server` value:
    # server_overrides:
    #   - server: prod-snowflake
    #     env: PROD
    #     platform_instance: prod

    # Explicit per-table physical URNs (contract id -> schema entry name -> URN).
    # An empty string deliberately leaves that entry unbound; absent names fall
    # back to server-based derivation.
    # physical_urn_overrides:
    #   "orders.v1":
    #     orders: "urn:li:dataset:(urn:li:dataPlatform:snowflake,prod.sales.orders,PROD)"
    #     legacy_orders: ""

    # Put assertions and contracts on the physical table instead of a logical
    # dataset (needs id-keyed contract urns and emit_logical_parent: true):
    # data_contract_urn: id
    # data_contract_urn_prefix: acme/data-contracts
    # bind_to_physical_dataset: true

    # Your own glossary terms for classifications and retention SLAs:
    # classification_glossary_term_mapping:
    #   confidential: urn:li:glossaryTerm:Tier.Confidential
    # retention_glossary_terms:
    #   - min_days: 365
    #     term: urn:li:glossaryTerm:Retention.1Year

    # Standard stateful ingestion: removing a schema[] entry from a contract
    # marks its logical dataset + assertions removed on the next run. Physical
    # datasets are never touched.
    # stateful_ingestion:
    #   enabled: true
    #   remove_stale_metadata: true

    # Optional knobs — uncomment to override defaults.
    #
    # verify_physical_urns_exist: true   # with a DataHub graph: skip logicalParent links whose derived URN doesn't exist
    # lowercase_physical_urns: true      # lowercase composed physical names for platforms that lowercase by default (snowflake)
    # emit_assertions: true              # assertions from quality[] rules and latency SLAs
    # emit_schema_assertion: true        # one DATA_SCHEMA assertion per schema[] entry pinning the contract's schema
    # schema_assertion_compatibility: SUPERSET   # or EXACT_MATCH / SUBSET
    # emit_logical_parent: true          # the physical->logical PhysicalInstanceOf link
    # tag_prefix: "odcs."                # prepend to every emitted tag
    # strict_validation: false           # set true to reject contracts that fail JSON Schema validation
    #
    # Owner identity normalization: ODCS `team[].username` is a username OR an
    # email. Pick at most one of these to match how your identity source keys
    # users. Unresolved owners are reported (report.owners_unresolved) but
    # still emitted — they resolve once the user is provisioned.
    # strip_owner_email_domain: false    # alice@acme.com -> corpuser alice
    # owner_email_domain: acme.com       # alice -> corpuser alice@acme.com
    # odcs_versions: ["3.0.0", "3.0.1", "3.0.2", "3.1.0", "3.2.0"]
    # logical_dataset_name_template: "{contract_id}.{schema_name}"  # logical odcs dataset URN name
    #
    # Filter which logical datasets are ingested by their composed name
    # ({contract_id}.{schema_name}). Deny takes precedence over allow.
    # dataset_pattern:
    #   allow:
    #     - ".*"
    #   deny:
    #     - "^sandbox\\..*"
    # follow_symlinks: false             # follow symlinks when scanning a directory
    # file_extensions: [".yaml", ".yml", ".odcs.yaml", ".odcs.yml"]
    # max_input_file_bytes: 5242880      # 5 MB; larger files are skipped with a warning
    #
    # Write contract-level owners and top-level tags to every logical dataset on
    # each ingest. Set false to stop writing them, so owners edited in DataHub stay.
    # Schema-entry tags are always written and replace the dataset's tags.
    # replicate_contract_metadata: true
# Default sink is datahub-rest and doesn't need to be configured.
# See https://docs.datahub.com/docs/metadata-ingestion/sink_docs/datahub for customization.

```

### Config Details

                
#### Options


Note that a `.` is used to denote nested fields in the YAML recipe.


<div className='config-table'>

| Field | Description |
|:--- |:--- |
| <div className="path-line"><span className="path-main">path</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">One of string, array</span></div> | ODCS YAML files to read: a local file, directory or glob, an `s3://` or `gs://` URI, or an `http(s)://` URL, or a list of these. Relative to the repository when `git_info` is set.  |
| <div className="path-line"><span className="path-prefix">path.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">bind_to_physical_dataset</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Put a bound entry's assertions and contract on its physical table instead of the logical dataset. Requires `data_contract_urn: ID` and `emit_logical_parent`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">classification_glossary_term_mapping</span></div> <div className="type-name-line"><span className="type-name">map(str,string)</span></div> |   |
| <div className="path-line"><span className="path-main">data_contract_urn</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "ENTITY", "ID"  |
| <div className="path-line"><span className="path-main">data_contract_urn_prefix</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Prefix for `ID` contract urns, e.g. `<github org>/<repo>`, so ODCS ids only need to be unique within one repository. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">emit_assertions</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Emit assertions for `quality[]` rules and `latency` SLAs. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">emit_data_contract</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Emit a native data contract per `schema[]` entry, referencing its assertions. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">emit_data_product_association</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Add each contract's dataset to the Data Product its `dataProduct` names, as an output port. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">emit_domain_association</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Set the Domain the contract's `domain` names on its logical datasets. A contract without `domain` clears it; a value that doesn't resolve leaves it unchanged. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">emit_logical_parent</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Link each bound physical table to its logical dataset with `logicalParent`. Turn off to keep ODCS from writing onto physical tables. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">emit_physical_data_contract</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | With `emit_data_contract`, also put the contract on the bound physical table. With the default `entity` urn this replaces a hand-written contract on that table. Requires `emit_logical_parent`. Not supported with `data_contract_urn: ID`; use `bind_to_physical_dataset`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">emit_schema_assertion</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Emit a schema assertion per `schema[]` entry that pins the declared columns. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">follow_symlinks</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Follow symlinks. Those found in a directory or glob must point inside it; a symlink named directly in `path` is read wherever it points. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">logical_dataset_name_template</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Template for the logical `odcs` dataset name (the URN name segment). Available placeholders: `{contract_id}`, `{schema_name}`, `{contract_version}`. <div className="default-line default-line-with-docs">Default: <span className="default-value">&#123;contract&#95;id&#125;.&#123;schema&#95;name&#125;</span></div> |
| <div className="path-line"><span className="path-main">lowercase_physical_urns</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Lowercase physical dataset names for platforms whose connectors lowercase urns (Snowflake, Glue, and Iceberg servers bound to Glue). Logical `odcs` urns keep the contract's casing. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">max_input_file_bytes</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Maximum size of an ODCS YAML file to load. Files exceeding this are skipped with a warning. Defaults to 5 MB. This guards the YAML parser from unbounded inputs. <div className="default-line default-line-with-docs">Default: <span className="default-value">5242880</span></div> |
| <div className="path-line"><span className="path-main">owner_email_domain</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Append `@<domain>` to bare owner usernames. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">physical_urn_overrides</span></div> <div className="type-name-line"><span className="type-name">map(str,map)</span></div> |   |
| <div className="path-line"><span className="path-main">replicate_contract_metadata</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Write the contract's owners and top-level tags to its logical datasets. Turn off to stop writing both, which keeps owners edited in DataHub. Schema-entry tags are always written and replace the dataset's tags. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">schema_assertion_compatibility</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "EXACT_MATCH", "SUPERSET", "SUBSET"  |
| <div className="path-line"><span className="path-main">strict_validation</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Skip contracts that fail ODCS JSON Schema validation instead of only reporting them. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">strip_owner_email_domain</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Map an email owner such as `alice@acme.com` to the user `alice`. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">tag_prefix</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Optional prefix prepended to every tag emitted from ODCS `tags` and property-level `tags` (e.g. `odcs.`). Useful for distinguishing ODCS-sourced tags. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">verify_data_product_exists</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Only add to Data Products that exist. Turn off to create a product DataHub confirms is missing at `urn:li:dataProduct:<value>`; with a file sink the id-derived urn is used unverified and nothing is created. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">verify_domain_exists</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Only set Domains that exist. Off by default, so a domain DataHub confirms is missing is created at `urn:li:domain:<value>`; with a file sink the id-derived urn is set unverified and nothing is created. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">verify_physical_urns_exist</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | With a DataHub connection, only bind to physical tables that exist in DataHub, so no stub datasets are created. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by this connector belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">aws_connection</span></div> <div className="type-name-line"><span className="type-name">One of AwsConnectionConfig, null</span></div> | AWS connection details for reading ODCS files from `s3://` URIs in `path`. Required when any `path` entry is an S3 URI. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_access_key_id</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | AWS access key ID. Can be auto-detected, see [the AWS boto3 docs](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html) for details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_advanced_config</span></div> <div className="type-name-line"><span className="type-name">object</span></div> | Advanced AWS configuration options. These are passed directly to [botocore.config.Config](https://botocore.amazonaws.com/v1/documentation/api/latest/reference/config.html). `max_pool_connections` defaults to 25 rather than botocore's 10; raise it when more threads than that share one client, e.g. dbt `artifact_read_concurrency` above 25.  |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_endpoint_url</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The AWS service endpoint. This is normally [constructed automatically](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/core/session.html), but can be overridden here. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_profile</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The [named profile](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-profiles.html) to use from AWS credentials. Falls back to default profile if not specified and no access keys provided. Profiles are configured in ~/.aws/credentials or ~/.aws/config. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_proxy</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | A set of proxy configs to use with AWS. See the [botocore.config](https://botocore.amazonaws.com/v1/documentation/api/latest/reference/config.html) docs for details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_region</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | AWS region code. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_retry_mode</span></div> <div className="type-name-line"><span className="type-name">Enum</span></div> | One of: "legacy", "standard", "adaptive" <div className="default-line default-line-with-docs">Default: <span className="default-value">standard</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_retry_num</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Number of times to retry failed AWS requests. See the [botocore.retry](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/retries.html) docs for details. <div className="default-line default-line-with-docs">Default: <span className="default-value">5</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_secret_access_key</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | AWS secret access key. Can be auto-detected, see [the AWS boto3 docs](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html) for details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_session_token</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | AWS session token. Can be auto-detected, see [the AWS boto3 docs](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html) for details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">read_timeout</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | The timeout for reading from the connection (in seconds). <div className="default-line default-line-with-docs">Default: <span className="default-value">60</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.</span><span className="path-main">aws_role</span></div> <div className="type-name-line"><span className="type-name">One of string, array, null</span></div> | AWS roles to assume. If using the string format, the role ARN can be specified directly. If using the object format, the role can be specified in the RoleArn field and additional available arguments are the same as [boto3's STS.Client.assume_role](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/sts.html?highlight=assume_role#STS.Client.assume_role). <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">aws_connection.aws_role.</span><span className="path-main">union</span></div> <div className="type-name-line"><span className="type-name">One of string, AwsAssumeRoleConfig</span></div> |   |
| <div className="path-line"><span className="path-prefix">aws_connection.aws_role.union.</span><span className="path-main">RoleArn</span>&nbsp;<abbr title="Required if union is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | ARN of the role to assume.  |
| <div className="path-line"><span className="path-prefix">aws_connection.aws_role.union.</span><span className="path-main">ExternalId</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | External ID to use when assuming the role. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">dataset_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">dataset_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">file_extensions</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | File extensions considered ODCS YAML files when scanning a directory.  |
| <div className="path-line"><span className="path-prefix">file_extensions.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">gcs_connection</span></div> <div className="type-name-line"><span className="type-name">One of GCSConnectionConfig, null</span></div> | GCS HMAC credentials for `gs://` paths. Required when any `path` entry is a GCS URI. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">gcs_connection.</span><span className="path-main">credential</span>&nbsp;<abbr title="Required if gcs_connection is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">HMACKey</span></div> |   |
| <div className="path-line"><span className="path-prefix">gcs_connection.credential.</span><span className="path-main">hmac_access_id</span>&nbsp;<abbr title="Required if credential is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Access ID  |
| <div className="path-line"><span className="path-prefix">gcs_connection.credential.</span><span className="path-main">hmac_access_secret</span>&nbsp;<abbr title="Required if credential is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string(password)</span></div> | Secret  |
| <div className="path-line"><span className="path-prefix">gcs_connection.</span><span className="path-main">endpoint_url</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | GCS S3-compatible endpoint URL. Useful for testing with local S3-compatible servers. <div className="default-line default-line-with-docs">Default: <span className="default-value">https://storage.googleapis.com</span></div> |
| <div className="path-line"><span className="path-main">git_info</span></div> <div className="type-name-line"><span className="type-name">One of GitInfo, null</span></div> | Git repository to clone and read contracts from, with an SSH deploy key. Its `repo`, `branch` and `url_template` also build the link each contract gets to its file. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">repo</span>&nbsp;<abbr title="Required if git_info is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Name of your Git repo e.g. https://github.com/datahub-project/datahub or https://gitlab.com/gitlab-org/gitlab. If organization/repo is provided, we assume it is a GitHub repo.  |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">branch</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Branch on which your files live by default. Typically main or master. This can also be a commit hash. <div className="default-line default-line-with-docs">Default: <span className="default-value">main</span></div> |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">clone_timeout</span></div> <div className="type-name-line"><span className="type-name">One of integer, null</span></div> | Timeout in seconds for git clone operations. Set to None to disable the timeout. <div className="default-line default-line-with-docs">Default: <span className="default-value">300</span></div> |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">deploy_key</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | A private key that contains an ssh key that has been configured as a deploy key for this repository. See deploy_key_file if you want to use a file that contains this key. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">deploy_key_file</span></div> <div className="type-name-line"><span className="type-name">One of string(file-path), null</span></div> | A private key file that contains an ssh key that has been configured as a deploy key for this repository. Use a file where possible, else see deploy_key for a config field that accepts a raw string. We expect the key not have a passphrase. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">repo_ssh_locator</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The url to call `git clone` on. We infer this for github and gitlab repos, but it is required for other hosts. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">url_subdir</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Prefix to prepend when generating URLs for files - useful when files are in a subdirectory. Only affects URL generation, not git operations. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">git_info.</span><span className="path-main">url_template</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Template for generating a URL to a file in the repo e.g. '{repo_url}/blob/{branch}/{file_path}'. We can infer this for GitHub and GitLab repos, and it is otherwise required.It supports the following variables: {repo_url}, {branch}, {file_path} <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">http_connection</span></div> <div className="type-name-line"><span className="type-name">One of HTTPConnectionConfig, null</span></div> | Bearer token or basic auth, and TLS verification, for `http(s)://` paths. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">http_connection.</span><span className="path-main">password</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | Password for HTTP Basic authentication (requires username). <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">http_connection.</span><span className="path-main">token</span></div> <div className="type-name-line"><span className="type-name">One of string(password), null</span></div> | Bearer token sent as an `Authorization: Bearer <token>` header. Mutually exclusive with username/password. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">http_connection.</span><span className="path-main">username</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Username for HTTP Basic authentication (requires password). <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">http_connection.</span><span className="path-main">verify_ssl</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Verify the server's TLS certificate. Disable only for trusted hosts with self-signed certificates. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">odcs_versions</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | List of supported ODCS `apiVersion` values. Contracts with `apiVersion` outside this list are skipped with a warning.  |
| <div className="path-line"><span className="path-prefix">odcs_versions.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">retention_glossary_terms</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | Glossary terms for a table's `retention` SLA: the entry with the largest `min_days` not above the retention is added to the dataset.  |
| <div className="path-line"><span className="path-prefix">retention_glossary_terms.</span><span className="path-main">RetentionGlossaryTerm</span></div> <div className="type-name-line"><span className="type-name">RetentionGlossaryTerm</span></div> |   |
| <div className="path-line"><span className="path-prefix">retention_glossary_terms.RetentionGlossaryTerm.</span><span className="path-main">min_days</span>&nbsp;<abbr title="Required if RetentionGlossaryTerm is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Smallest retention, in days, that maps to `term`.  |
| <div className="path-line"><span className="path-prefix">retention_glossary_terms.RetentionGlossaryTerm.</span><span className="path-main">term</span>&nbsp;<abbr title="Required if RetentionGlossaryTerm is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Glossary term urn, e.g. `urn:li:glossaryTerm:Retention.13Months`.  |
| <div className="path-line"><span className="path-main">server_overrides</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | Per-server overrides for physical binding: `env`, `platform_instance` or `platform` for a named `servers[].server`, for every contract or one (`contract`).  |
| <div className="path-line"><span className="path-prefix">server_overrides.</span><span className="path-main">ServerMapping</span></div> <div className="type-name-line"><span className="type-name">ServerMapping</span></div> | Per-server overrides for physical dataset binding. <br />  <br /> The physical platform is normally derived from the spec-required <br /> `servers[].type`; an override entry refines that derivation for a named <br /> `servers[].server` — most commonly to set `env` or `platform_instance`, <br /> or to force a different platform id.  |
| <div className="path-line"><span className="path-prefix">server_overrides.ServerMapping.</span><span className="path-main">server</span>&nbsp;<abbr title="Required if ServerMapping is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | The value of `servers[].server` in the ODCS contract. If `match_any` is True, this is treated as a wildcard match for any server.  |
| <div className="path-line"><span className="path-prefix">server_overrides.ServerMapping.</span><span className="path-main">contract</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Apply this mapping to one contract only, by its ODCS `id`. It wins over mappings for every contract. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_overrides.ServerMapping.</span><span className="path-main">match_any</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Apply this mapping to any server no more specific mapping matches (with `contract`, any server of that contract). <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">server_overrides.ServerMapping.</span><span className="path-main">platform</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Optional DataHub data platform identifier (e.g. `postgres`, `snowflake`). When unset, the platform is derived from the server's `type`. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_overrides.ServerMapping.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Optional DataHub platform instance, used when the same platform is deployed multiple times (e.g. multiple Snowflake accounts). <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">server_overrides.ServerMapping.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment / fabric type for the produced physical dataset URNs (e.g. PROD, DEV). <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">stateful_ingestion</span></div> <div className="type-name-line"><span className="type-name">One of StatefulStaleMetadataRemovalConfig, null</span></div> | Stateful Ingestion Config <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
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
    "AwsAssumeRoleConfig": {
      "additionalProperties": true,
      "properties": {
        "RoleArn": {
          "description": "ARN of the role to assume.",
          "title": "Rolearn",
          "type": "string"
        },
        "ExternalId": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "External ID to use when assuming the role.",
          "title": "Externalid"
        }
      },
      "required": [
        "RoleArn"
      ],
      "title": "AwsAssumeRoleConfig",
      "type": "object"
    },
    "AwsConnectionConfig": {
      "additionalProperties": false,
      "description": "Common AWS credentials config.\n\nCurrently used by:\n    - Glue source\n    - SageMaker source\n    - dbt source",
      "properties": {
        "aws_access_key_id": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "AWS access key ID. Can be auto-detected, see [the AWS boto3 docs](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html) for details.",
          "title": "Aws Access Key Id"
        },
        "aws_secret_access_key": {
          "anyOf": [
            {
              "format": "password",
              "type": "string",
              "writeOnly": true
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "AWS secret access key. Can be auto-detected, see [the AWS boto3 docs](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html) for details.",
          "title": "Aws Secret Access Key"
        },
        "aws_session_token": {
          "anyOf": [
            {
              "format": "password",
              "type": "string",
              "writeOnly": true
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "AWS session token. Can be auto-detected, see [the AWS boto3 docs](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html) for details.",
          "title": "Aws Session Token"
        },
        "aws_role": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "items": {
                "anyOf": [
                  {
                    "type": "string"
                  },
                  {
                    "$ref": "#/$defs/AwsAssumeRoleConfig"
                  }
                ]
              },
              "type": "array"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "AWS roles to assume. If using the string format, the role ARN can be specified directly. If using the object format, the role can be specified in the RoleArn field and additional available arguments are the same as [boto3's STS.Client.assume_role](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/sts.html?highlight=assume_role#STS.Client.assume_role).",
          "title": "Aws Role"
        },
        "aws_profile": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "The [named profile](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-profiles.html) to use from AWS credentials. Falls back to default profile if not specified and no access keys provided. Profiles are configured in ~/.aws/credentials or ~/.aws/config.",
          "title": "Aws Profile"
        },
        "aws_region": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "AWS region code.",
          "title": "Aws Region"
        },
        "aws_endpoint_url": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "The AWS service endpoint. This is normally [constructed automatically](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/core/session.html), but can be overridden here.",
          "title": "Aws Endpoint Url"
        },
        "aws_proxy": {
          "anyOf": [
            {
              "additionalProperties": {
                "type": "string"
              },
              "type": "object"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "A set of proxy configs to use with AWS. See the [botocore.config](https://botocore.amazonaws.com/v1/documentation/api/latest/reference/config.html) docs for details.",
          "title": "Aws Proxy"
        },
        "aws_retry_num": {
          "default": 5,
          "description": "Number of times to retry failed AWS requests. See the [botocore.retry](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/retries.html) docs for details.",
          "title": "Aws Retry Num",
          "type": "integer"
        },
        "aws_retry_mode": {
          "default": "standard",
          "description": "Retry mode to use for failed AWS requests. See the [botocore.retry](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/retries.html) docs for details.",
          "enum": [
            "legacy",
            "standard",
            "adaptive"
          ],
          "title": "Aws Retry Mode",
          "type": "string"
        },
        "read_timeout": {
          "default": 60,
          "description": "The timeout for reading from the connection (in seconds).",
          "title": "Read Timeout",
          "type": "number"
        },
        "aws_advanced_config": {
          "additionalProperties": true,
          "description": "Advanced AWS configuration options. These are passed directly to [botocore.config.Config](https://botocore.amazonaws.com/v1/documentation/api/latest/reference/config.html). `max_pool_connections` defaults to 25 rather than botocore's 10; raise it when more threads than that share one client, e.g. dbt `artifact_read_concurrency` above 25.",
          "title": "Aws Advanced Config",
          "type": "object"
        }
      },
      "title": "AwsConnectionConfig",
      "type": "object"
    },
    "DataContractUrnMode": {
      "description": "How the native `dataContract` urn is keyed.",
      "enum": [
        "ENTITY",
        "ID"
      ],
      "title": "DataContractUrnMode",
      "type": "string"
    },
    "GCSConnectionConfig": {
      "additionalProperties": false,
      "description": "GCS connection using HMAC keys, accessed via the S3-compatible XML API.",
      "properties": {
        "credential": {
          "$ref": "#/$defs/HMACKey",
          "description": "GCS HMAC credentials. See https://cloud.google.com/storage/docs/authentication/hmackeys"
        },
        "endpoint_url": {
          "default": "https://storage.googleapis.com",
          "description": "GCS S3-compatible endpoint URL. Useful for testing with local S3-compatible servers.",
          "title": "Endpoint Url",
          "type": "string"
        }
      },
      "required": [
        "credential"
      ],
      "title": "GCSConnectionConfig",
      "type": "object"
    },
    "GitInfo": {
      "additionalProperties": false,
      "description": "A reference to a Git repository, including a deploy key that can be used to clone it.",
      "properties": {
        "repo": {
          "description": "Name of your Git repo e.g. https://github.com/datahub-project/datahub or https://gitlab.com/gitlab-org/gitlab. If organization/repo is provided, we assume it is a GitHub repo.",
          "title": "Repo",
          "type": "string"
        },
        "branch": {
          "default": "main",
          "description": "Branch on which your files live by default. Typically main or master. This can also be a commit hash.",
          "title": "Branch",
          "type": "string"
        },
        "url_subdir": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Prefix to prepend when generating URLs for files - useful when files are in a subdirectory. Only affects URL generation, not git operations.",
          "title": "Url Subdir"
        },
        "url_template": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Template for generating a URL to a file in the repo e.g. '{repo_url}/blob/{branch}/{file_path}'. We can infer this for GitHub and GitLab repos, and it is otherwise required.It supports the following variables: {repo_url}, {branch}, {file_path}",
          "title": "Url Template"
        },
        "deploy_key_file": {
          "anyOf": [
            {
              "format": "file-path",
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "A private key file that contains an ssh key that has been configured as a deploy key for this repository. Use a file where possible, else see deploy_key for a config field that accepts a raw string. We expect the key not have a passphrase.",
          "title": "Deploy Key File"
        },
        "deploy_key": {
          "anyOf": [
            {
              "format": "password",
              "type": "string",
              "writeOnly": true
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "A private key that contains an ssh key that has been configured as a deploy key for this repository. See deploy_key_file if you want to use a file that contains this key.",
          "title": "Deploy Key"
        },
        "repo_ssh_locator": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "The url to call `git clone` on. We infer this for github and gitlab repos, but it is required for other hosts.",
          "title": "Repo Ssh Locator"
        },
        "clone_timeout": {
          "anyOf": [
            {
              "type": "integer"
            },
            {
              "type": "null"
            }
          ],
          "default": 300,
          "description": "Timeout in seconds for git clone operations. Set to None to disable the timeout.",
          "title": "Clone Timeout"
        }
      },
      "required": [
        "repo"
      ],
      "title": "GitInfo",
      "type": "object"
    },
    "HMACKey": {
      "additionalProperties": false,
      "properties": {
        "hmac_access_id": {
          "description": "Access ID",
          "title": "Hmac Access Id",
          "type": "string"
        },
        "hmac_access_secret": {
          "description": "Secret",
          "format": "password",
          "title": "Hmac Access Secret",
          "type": "string",
          "writeOnly": true
        }
      },
      "required": [
        "hmac_access_id",
        "hmac_access_secret"
      ],
      "title": "HMACKey",
      "type": "object"
    },
    "HTTPConnectionConfig": {
      "additionalProperties": false,
      "description": "Authentication and TLS options for reading files over http(s)://.",
      "properties": {
        "token": {
          "anyOf": [
            {
              "format": "password",
              "type": "string",
              "writeOnly": true
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Bearer token sent as an `Authorization: Bearer <token>` header. Mutually exclusive with username/password.",
          "title": "Token"
        },
        "username": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Username for HTTP Basic authentication (requires password).",
          "title": "Username"
        },
        "password": {
          "anyOf": [
            {
              "format": "password",
              "type": "string",
              "writeOnly": true
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Password for HTTP Basic authentication (requires username).",
          "title": "Password"
        },
        "verify_ssl": {
          "default": true,
          "description": "Verify the server's TLS certificate. Disable only for trusted hosts with self-signed certificates.",
          "title": "Verify Ssl",
          "type": "boolean"
        }
      },
      "title": "HTTPConnectionConfig",
      "type": "object"
    },
    "RetentionGlossaryTerm": {
      "additionalProperties": false,
      "properties": {
        "min_days": {
          "description": "Smallest retention, in days, that maps to `term`.",
          "minimum": 0,
          "title": "Min Days",
          "type": "integer"
        },
        "term": {
          "description": "Glossary term urn, e.g. `urn:li:glossaryTerm:Retention.13Months`.",
          "title": "Term",
          "type": "string"
        }
      },
      "required": [
        "min_days",
        "term"
      ],
      "title": "RetentionGlossaryTerm",
      "type": "object"
    },
    "SchemaAssertionCompatibility": {
      "description": "Compatibility mode for the emitted DATA_SCHEMA assertion.\n\nMember names are the DataHub `SchemaAssertionCompatibilityClass` constants,\nso this enum is the single source of truth for the valid set; the mapper\npasses the member value straight onto the assertion aspect.",
      "enum": [
        "EXACT_MATCH",
        "SUPERSET",
        "SUBSET"
      ],
      "title": "SchemaAssertionCompatibility",
      "type": "string"
    },
    "ServerMapping": {
      "additionalProperties": false,
      "description": "Per-server overrides for physical dataset binding.\n\nThe physical platform is normally derived from the spec-required\n`servers[].type`; an override entry refines that derivation for a named\n`servers[].server` \u2014 most commonly to set `env` or `platform_instance`,\nor to force a different platform id.",
      "properties": {
        "server": {
          "description": "The value of `servers[].server` in the ODCS contract. If `match_any` is True, this is treated as a wildcard match for any server.",
          "title": "Server",
          "type": "string"
        },
        "contract": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Apply this mapping to one contract only, by its ODCS `id`. It wins over mappings for every contract.",
          "title": "Contract"
        },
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
          "description": "Optional DataHub data platform identifier (e.g. `postgres`, `snowflake`). When unset, the platform is derived from the server's `type`.",
          "title": "Platform"
        },
        "env": {
          "default": "PROD",
          "description": "The environment / fabric type for the produced physical dataset URNs (e.g. PROD, DEV).",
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
          "description": "Optional DataHub platform instance, used when the same platform is deployed multiple times (e.g. multiple Snowflake accounts).",
          "title": "Platform Instance"
        },
        "match_any": {
          "default": false,
          "description": "Apply this mapping to any server no more specific mapping matches (with `contract`, any server of that contract).",
          "title": "Match Any",
          "type": "boolean"
        }
      },
      "required": [
        "server"
      ],
      "title": "ServerMapping",
      "type": "object"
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
  "description": "Config for the ODCS ingestion source.\n\nReads Open Data Contract Standard (ODCS) v3.x YAML files from a path (file,\ndirectory, or glob) and materializes each `schema[]` entry as a **logical\ndataset** on the `odcs` platform: dataset properties, canonical schema\nmetadata, ownership, tags, quality + schema-compliance assertions, and a\nlink to the source document. When a physical dataset can be resolved from\nthe contract's typed `servers[]` (refined via `server_overrides` or\n`physical_urn_overrides`), the source also emits a `logicalParent` link\nfrom the physical dataset to the logical one.",
  "properties": {
    "env": {
      "default": "PROD",
      "description": "The environment that all assets produced by this connector belong to",
      "title": "Env",
      "type": "string"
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
      "description": "Stateful Ingestion Config"
    },
    "path": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "items": {
            "type": "string"
          },
          "type": "array"
        }
      ],
      "description": "ODCS YAML files to read: a local file, directory or glob, an `s3://` or `gs://` URI, or an `http(s)://` URL, or a list of these. Relative to the repository when `git_info` is set.",
      "title": "Path"
    },
    "aws_connection": {
      "anyOf": [
        {
          "$ref": "#/$defs/AwsConnectionConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "AWS connection details for reading ODCS files from `s3://` URIs in `path`. Required when any `path` entry is an S3 URI."
    },
    "gcs_connection": {
      "anyOf": [
        {
          "$ref": "#/$defs/GCSConnectionConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "GCS HMAC credentials for `gs://` paths. Required when any `path` entry is a GCS URI."
    },
    "git_info": {
      "anyOf": [
        {
          "$ref": "#/$defs/GitInfo"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Git repository to clone and read contracts from, with an SSH deploy key. Its `repo`, `branch` and `url_template` also build the link each contract gets to its file."
    },
    "http_connection": {
      "anyOf": [
        {
          "$ref": "#/$defs/HTTPConnectionConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Bearer token or basic auth, and TLS verification, for `http(s)://` paths."
    },
    "server_overrides": {
      "description": "Per-server overrides for physical binding: `env`, `platform_instance` or `platform` for a named `servers[].server`, for every contract or one (`contract`).",
      "items": {
        "$ref": "#/$defs/ServerMapping"
      },
      "title": "Server Overrides",
      "type": "array"
    },
    "lowercase_physical_urns": {
      "default": true,
      "description": "Lowercase physical dataset names for platforms whose connectors lowercase urns (Snowflake, Glue, and Iceberg servers bound to Glue). Logical `odcs` urns keep the contract's casing.",
      "title": "Lowercase Physical Urns",
      "type": "boolean"
    },
    "verify_physical_urns_exist": {
      "default": true,
      "description": "With a DataHub connection, only bind to physical tables that exist in DataHub, so no stub datasets are created.",
      "title": "Verify Physical Urns Exist",
      "type": "boolean"
    },
    "tag_prefix": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Optional prefix prepended to every tag emitted from ODCS `tags` and property-level `tags` (e.g. `odcs.`). Useful for distinguishing ODCS-sourced tags.",
      "title": "Tag Prefix"
    },
    "strip_owner_email_domain": {
      "default": false,
      "description": "Map an email owner such as `alice@acme.com` to the user `alice`.",
      "title": "Strip Owner Email Domain",
      "type": "boolean"
    },
    "owner_email_domain": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Append `@<domain>` to bare owner usernames.",
      "title": "Owner Email Domain"
    },
    "strict_validation": {
      "default": false,
      "description": "Skip contracts that fail ODCS JSON Schema validation instead of only reporting them.",
      "title": "Strict Validation",
      "type": "boolean"
    },
    "replicate_contract_metadata": {
      "default": true,
      "description": "Write the contract's owners and top-level tags to its logical datasets. Turn off to stop writing both, which keeps owners edited in DataHub. Schema-entry tags are always written and replace the dataset's tags.",
      "title": "Replicate Contract Metadata",
      "type": "boolean"
    },
    "odcs_versions": {
      "description": "List of supported ODCS `apiVersion` values. Contracts with `apiVersion` outside this list are skipped with a warning.",
      "items": {
        "type": "string"
      },
      "title": "Odcs Versions",
      "type": "array"
    },
    "emit_assertions": {
      "default": true,
      "description": "Emit assertions for `quality[]` rules and `latency` SLAs.",
      "title": "Emit Assertions",
      "type": "boolean"
    },
    "emit_schema_assertion": {
      "default": true,
      "description": "Emit a schema assertion per `schema[]` entry that pins the declared columns.",
      "title": "Emit Schema Assertion",
      "type": "boolean"
    },
    "schema_assertion_compatibility": {
      "$ref": "#/$defs/SchemaAssertionCompatibility",
      "default": "SUPERSET",
      "description": "How the schema assertion compares columns: `SUPERSET`, `EXACT_MATCH` or `SUBSET`."
    },
    "emit_logical_parent": {
      "default": true,
      "description": "Link each bound physical table to its logical dataset with `logicalParent`. Turn off to keep ODCS from writing onto physical tables.",
      "title": "Emit Logical Parent",
      "type": "boolean"
    },
    "emit_data_contract": {
      "default": true,
      "description": "Emit a native data contract per `schema[]` entry, referencing its assertions.",
      "title": "Emit Data Contract",
      "type": "boolean"
    },
    "emit_physical_data_contract": {
      "default": false,
      "description": "With `emit_data_contract`, also put the contract on the bound physical table. With the default `entity` urn this replaces a hand-written contract on that table. Requires `emit_logical_parent`. Not supported with `data_contract_urn: ID`; use `bind_to_physical_dataset`.",
      "title": "Emit Physical Data Contract",
      "type": "boolean"
    },
    "bind_to_physical_dataset": {
      "default": false,
      "description": "Put a bound entry's assertions and contract on its physical table instead of the logical dataset. Requires `data_contract_urn: ID` and `emit_logical_parent`.",
      "title": "Bind To Physical Dataset",
      "type": "boolean"
    },
    "classification_glossary_term_mapping": {
      "additionalProperties": {
        "type": "string"
      },
      "description": "Map of ODCS property `classification` value (case-insensitive) to a glossary term urn, used instead of the `classification-<value>` term.",
      "title": "Classification Glossary Term Mapping",
      "type": "object"
    },
    "retention_glossary_terms": {
      "description": "Glossary terms for a table's `retention` SLA: the entry with the largest `min_days` not above the retention is added to the dataset.",
      "items": {
        "$ref": "#/$defs/RetentionGlossaryTerm"
      },
      "title": "Retention Glossary Terms",
      "type": "array"
    },
    "data_contract_urn": {
      "$ref": "#/$defs/DataContractUrnMode",
      "default": "ENTITY",
      "description": "How contract urns are keyed: `ENTITY` (default) on the dataset, or `ID` on the ODCS id and the schema entry's `id`, else its name."
    },
    "data_contract_urn_prefix": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Prefix for `ID` contract urns, e.g. `<github org>/<repo>`, so ODCS ids only need to be unique within one repository.",
      "title": "Data Contract Urn Prefix"
    },
    "emit_data_product_association": {
      "default": false,
      "description": "Add each contract's dataset to the Data Product its `dataProduct` names, as an output port.",
      "title": "Emit Data Product Association",
      "type": "boolean"
    },
    "verify_data_product_exists": {
      "default": true,
      "description": "Only add to Data Products that exist. Turn off to create a product DataHub confirms is missing at `urn:li:dataProduct:<value>`; with a file sink the id-derived urn is used unverified and nothing is created.",
      "title": "Verify Data Product Exists",
      "type": "boolean"
    },
    "emit_domain_association": {
      "default": false,
      "description": "Set the Domain the contract's `domain` names on its logical datasets. A contract without `domain` clears it; a value that doesn't resolve leaves it unchanged.",
      "title": "Emit Domain Association",
      "type": "boolean"
    },
    "verify_domain_exists": {
      "default": false,
      "description": "Only set Domains that exist. Off by default, so a domain DataHub confirms is missing is created at `urn:li:domain:<value>`; with a file sink the id-derived urn is set unverified and nothing is created.",
      "title": "Verify Domain Exists",
      "type": "boolean"
    },
    "physical_urn_overrides": {
      "additionalProperties": {
        "additionalProperties": {
          "type": "string"
        },
        "type": "object"
      },
      "description": "Explicit physical dataset urns, keyed by contract id and then `schema[]` entry name. An empty string leaves an entry unbound.",
      "title": "Physical Urn Overrides",
      "type": "object"
    },
    "logical_dataset_name_template": {
      "default": "{contract_id}.{schema_name}",
      "description": "Template for the logical `odcs` dataset name (the URN name segment). Available placeholders: `{contract_id}`, `{schema_name}`, `{contract_version}`.",
      "title": "Logical Dataset Name Template",
      "type": "string"
    },
    "dataset_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "description": "Allow and deny regexes on the logical dataset name, `{contract_id}.{schema_name}` by default."
    },
    "file_extensions": {
      "description": "File extensions considered ODCS YAML files when scanning a directory.",
      "items": {
        "type": "string"
      },
      "title": "File Extensions",
      "type": "array"
    },
    "max_input_file_bytes": {
      "default": 5242880,
      "description": "Maximum size of an ODCS YAML file to load. Files exceeding this are skipped with a warning. Defaults to 5 MB. This guards the YAML parser from unbounded inputs.",
      "title": "Max Input File Bytes",
      "type": "integer"
    },
    "follow_symlinks": {
      "default": false,
      "description": "Follow symlinks. Those found in a directory or glob must point inside it; a symlink named directly in `path` is read wherever it points.",
      "title": "Follow Symlinks",
      "type": "boolean"
    }
  },
  "required": [
    "path"
  ],
  "title": "ODCSSourceConfig",
  "type": "object"
}
```





### Capabilities

The **Important Capabilities** table above lists what this source emits. The sections below
cover ODCS-specific behaviour.

#### Choosing a mapping

Every `schema[]` entry becomes a dataset, a set of assertions and a data contract. Where they
go depends on two settings.

|                               | Logical model (default)                                       | Physical binding                                             |
| ----------------------------- | ------------------------------------------------------------- | ------------------------------------------------------------ |
| Settings                      | —                                                             | `bind_to_physical_dataset: true`, `data_contract_urn: id`    |
| Assertions and contract on    | A logical `odcs` dataset                                      | The physical table                                           |
| Logical `odcs` dataset        | Always                                                        | Except a bound entry of a one-server contract                |
| Link from the physical table  | `logicalParent` (`PhysicalInstanceOf`)                        | `logicalParent` when a logical dataset exists                |
| Visible without the beta flag | No                                                            | Yes                                                          |
| Contract urn                  | Keyed on the dataset, or on the ODCS id with `id`             | Keyed on the ODCS id                                         |
| Use when                      | Contracts are written before the table exists, or span tables | Each contract describes production tables already in DataHub |

Logical model, the default:

```yaml
source:
  type: odcs
  config:
    path: ./contracts/
```

Physical binding:

```yaml
source:
  type: odcs
  config:
    path: ./contracts/
    data_contract_urn: id
    data_contract_urn_prefix: acme/data-contracts # optional
    bind_to_physical_dataset: true
```

With physical binding, a bound `schema[]` entry whose table is in DataHub gets its quality,
freshness and schema assertions and its data contract on the physical table, so results
posted to them build one history on the table people use. Its schema, description, owners
and tags stay as its own source ingested them, and the declared schema lives in the schema
assertion and `rawContract`. Two additions are attributed to the contract, so each run
replaces only what the contract gave and other sources' entries stay:

- the contract's description (table description, grain and contract description) as an entry
  in the table's `documentation`. It is removed when the contract has none, and, with stateful
  ingestion, when the table is unbound or the contract is retired or deleted, with the same
  exceptions and table check as glossary terms. The entry is searchable. In DataHub Cloud the
  entity page shows it only when the table has no description of its own (edited or ingested)
  and no other source's `documentation` entry; the open-source entity page doesn't show
  `documentation` entries;
- glossary terms (see [Glossary terms](#glossary-terms)).

The contract's v3.2 `context` becomes the table's AI context (instructions, custom instructions,
examples), attributed to the contract like its description entry, when the table has none or has
only what this contract stated. An AI context has one author: if another source, another contract or
a person stated any of it, synonyms included, it stays, the context goes into the contract's
description entry instead, and a warning names the table. That also happens when the table's AI
context can't be read, and on servers without AI context on datasets or runs without a connection.
Every ODCS write of a table's AI context is attributed, so an AI context without attribution counts
as someone else's, unless it matches the contract's context exactly. The context is cleared from
the AI context when the contract drops it, and, with stateful ingestion, when the table is unbound
or the contract is retired or deleted, unless another source has restated it since or it has lost
its attribution (a warning names the table, since it may still hold the contract's old context);
one that can't be read is retried on the next run. When two contracts share a table and one drops
its context in the run where the other writes there, the write is kept. Without stateful ingestion
no run records where it wrote, so a contract without context has its table's AI context read, and
cleared only when it is attributed to the contract; tables whose AI context can't be read are
counted in one warning. A run that can't check whether the server has AI context on datasets
leaves the AI context an earlier run wrote as it is.

The rest of this mapping:

- Entries that are unbound, or whose table isn't in DataHub, keep the logical mapping. The
  table is only checked with a DataHub connection and `verify_physical_urns_exist` on; without
  them it's assumed to exist. If the lookup fails, the assertions still go on the table so
  their urns don't change, and the logical dataset is kept for that run.
- Column assertions use each property's `physicalName` (else `name`), matched against the
  table's columns in DataHub: exactly, or ignoring case when only one column fits. Without a
  DataHub connection, or for a column not found, it's lowercased for Snowflake and Glue while
  `lowercase_physical_urns` is on. Rules on a `semanticType: measure` property aren't written for a
  bound entry (reported as an info), since a measure isn't a column of the table.
- Turning binding on for an existing source moves the assertions from the logical dataset to
  the table: stale removal soft-deletes the logical-keyed assertions, and their result history
  stays with them.
- A bound entry of a contract with exactly one server gets no logical dataset. Every other
  entry keeps one: an unbound entry, a table not found or whose lookup failed, and the entries
  of a contract with no servers or several. When an entry stops having one, a `logicalParent`
  link an earlier run wrote from the table to it is cleared.
- A rule without an `id` is keyed on the table and what it checks (its schema entry, column
  and check, without its name, description or annotations), so renaming or reordering it keeps
  its history, but changing the check starts a new one. A text rule's description is its check.
  Rules in one schema entry that check the same thing are numbered in order, so each keeps its
  own assertion, and a warning names them.
  These rules are reported; give each an `id` to keep one history through any edit.
- `bind_to_physical_dataset` requires `data_contract_urn: id`, so the contract can't replace a
  hand-written one on the table, and `emit_logical_parent`, the switch for writing onto
  physical datasets.
- Domains are only set on logical datasets, so a one-server contract gets none (reported).
- Two contracts bound to one table are reported.
- DataHub shows one data contract per dataset. If the table already has another live
  contract (hand-written, made in the UI, another source's, or another `schema[]` entry's,
  including one in the same contract or run), the data contract isn't written and a warning
  names both. The assertions still are, and a contract an earlier run wrote there is kept,
  not stale-removed. A soft-deleted or archived contract doesn't count, since DataHub
  doesn't show it.
- When an entry gains or changes its `id`, the new contract replaces the one under its old
  key, soft-deleted and reported in the same run, if `remove_stale_metadata` is on, the
  previous run wrote it and no other live contract blocks the table. Otherwise the old one
  blocks it until you delete it.
- With a DataHub connection, every contract bound to a physical table is decided once every
  file is read, so the outcome doesn't depend on read order. A table held only by contracts
  this source wrote in the previous run takes the new contract if this run moved those
  elsewhere or stopped writing them, for example after an `id` or
  `data_contract_urn_prefix` change. The ones no longer written are soft-deleted, and both
  are reported.
- A contract that isn't written, or fails to build, keeps the one an earlier run wrote under
  its key and the old-key contracts it would have replaced. When its key is new, the
  contracts an earlier run wrote for the same ODCS contract that no entry has now are kept
  too, with a warning, since one may be its contract under its old key; stale removal
  removes them in the first run that writes the new contract with nothing unread.
- A contract keyed on an entry's `name` belongs to that entry once it has an `id`: another
  entry on the same table waits for it. Any other old key of the same ODCS contract is
  replaced only in a run that writes every one of its entries with a new key.
- If part of the run can't be read (a file, contract, path, a table's contracts, or the run
  reported a failure), stale removal removes nothing in that run and a warning names what
  couldn't be read. A table whose contracts couldn't be looked up gets no new contract in
  that run. Without a DataHub connection the contract is written unchecked.

#### Data contracts

One native `dataContract` is emitted per `schema[]` entry (`emit_data_contract`, on by
default) and shows on the **Contract** tab. It references the entry's schema, quality and
freshness assertions without duplicating them, and is skipped when the entry has no
assertions.

**Contract urns**

| `data_contract_urn` | Urn                                                       | Goes on                                                                               | Owned by ODCS                                                                            |
| ------------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `entity` (default)  | Derived from the dataset, as the DataHub SDK does         | The logical dataset; also the bound physical table with `emit_physical_data_contract` | The logical one only; the physical copy can be hand-written, so it's never stale-removed |
| `id`                | `urn:li:dataContract:[<prefix>/]<odcs id>/<schema entry>` | The physical table with `bind_to_physical_dataset`, else logical                      | Yes, managed by stale removal                                                            |

With `entity`, the logical contract only renders under `LOGICAL_MODELS_ENABLED`, so the table
people browse has no contract until the flag is on or `emit_physical_data_contract` is set
(which needs `emit_logical_parent`). The physical contract's urn is the one a hand-written
contract on that table would use, so enabling it makes ODCS the owner of that table's
contract, and two contracts bound to one table share it.

With `id`:

- `data_contract_urn_prefix` (e.g. `<org>/<repo>`) only needs ids to be unique per repository.
- The schema entry part is the entry's `id` (ODCS v3.1+), which the spec asks to keep stable
  across versions, else its `name`. Give entries an `id` so renaming one keeps its contract.
- With `emit_data_contract` on, `emit_physical_data_contract` is refused, since it would move the contract onto the
  physical table without its assertions; `bind_to_physical_dataset` moves both.
- Characters DataHub reserves in urns are percent-encoded, and so is a `/` inside the id or
  schema entry part. A urn longer than 512 bytes once URL-encoded is skipped with a warning; the dataset and
  assertions are still emitted. So is an entry whose contract id, or schema entry `id` and
  `name`, are blank, without a contract (reported).
- `rawContract` holds the whole file, not only the entry, with `user:password@` in URLs
  redacted. Anyone who can view the contract can read it, so keep secrets out of contract
  files. If the file would make the aspect too large, only `rawContract` is left
  out, with a warning; the data contract is still written.
- Keep ids unique among the files a source reads. Files that share an id keep separate data
  contracts while their entries' keys differ, reported as an info. With
  `bind_to_physical_dataset`, only the first file read with an id whose entries have
  assertions gets its data contracts; the contracts an earlier run wrote for the others are
  kept, and a warning names the files.
- Switching an existing source from `entity` to `id` replaces the contracts on its logical
  datasets, which stale removal soft-deletes on the next run. A contract an earlier run wrote
  on a physical table with `emit_physical_data_contract` isn't removed, and as another live
  contract it keeps the new one off that table, with a warning, until you delete it.

**Contract status**

ODCS `status` sets the contract's state and, where the DataHub server accepts it on data
contracts, one of DataHub's built-in lifecycle stages:

| ODCS `status` | Contract state | Lifecycle stage | Logical dataset | Notes                                                            |
| ------------- | -------------- | --------------- | --------------- | ---------------------------------------------------------------- |
| `active`      | `ACTIVE`       | None            | —               | Clears a stage an earlier run, or someone in DataHub, set.       |
| `deprecated`  | `ACTIVE`       | Deprecated      | Deprecated      | Still in force until retired.                                    |
| `retired`     | Not emitted    | Archived        | Deprecated      | No assertions, and nothing added to its data product. See below. |
| `proposed`    | `PENDING`      | In Review       | —               |                                                                  |
| `draft`       | `PENDING`      | Draft           | —               |                                                                  |
| Anything else | `PENDING`      | None            | —               |                                                                  |

A retired contract, with `emit_data_contract` on:

- The data contract an earlier run emitted moves to the Archived stage, which hides it from
  default search, browse and its dataset but keeps it. One that an earlier run soft-deleted is
  archived too. Each move is reported; one already archived isn't sent again or reported.
- It stays in the stale-removal state while its file says retired, so stale removal
  soft-deletes it once the file is gone.
- Where the server doesn't accept Archived on data contracts, it's soft-deleted instead: right
  away with a DataHub connection, otherwise by stale removal. One already soft-deleted isn't
  sent again.
- Neither happens while another contract in this run emits the same data contract urn, part of
  the run couldn't be read, or the data contract or the server's lifecycle stages couldn't be
  read from DataHub. It stays as it is, and a later run tries again.
- A dataset-keyed contract on a physical table may be hand-written, so it's only reported.
- A change made in DataHub, such as clearing the Archived stage, lasts until the next run. To
  bring a contract back, set its status back to `active`.

How the stage is written:

- The file decides the stage. ODCS writes the contract's `status` aspect whole on every run, so a
  stage set in DataHub lasts until the next run. A run that can't read the server's lifecycle
  stages (no DataHub connection, or the read failed) doesn't write the `status` aspect of a
  contract whose status maps to a stage, so the stage an earlier run set stays; an info says so.
- The stage needs a DataHub connection. ODCS reads the server's lifecycle stages once a run and
  uses a stage only if its entity types include `dataContract`, or are unset. DataHub adds
  `dataContract` to Draft, In Review, Deprecated and Archived on new instances, and with a
  one-time system update on existing ones, unless the stage was set to apply to every entity
  type or to none, or deleted. Where the server doesn't accept the stage, the contract gets only
  its state, and a retired one is soft-deleted; an info names the stage.
- ODCS doesn't set `lifecycleLastUpdated`. Stamping it on every run would add a version each
  time; the contract's timeline records who changed the stage and when. A stamp set in DataHub
  is cleared by the next run, with the rest of the aspect.
- The built-in stages have no transition policy. Where an admin added one
  (`allowedPreviousStages`) and it doesn't allow the move, DataHub keeps the stage as it was,
  without an error.

An active contract sharing the logical dataset with a deprecated or retired one in the same
run wins without reading DataHub, unless its own schema entry sets `deprecated: true`. It
never lifts a `deprecated: true` that any schema entry sets in the same run, whatever that
contract's status. Once a contract is `active` again, the deprecation an earlier run set is
cleared; a `draft`, unknown or missing status keeps it. That clear needs a DataHub connection,
and its absence is reported. It covers a deprecation set by any ODCS contract, such as one that
shared the dataset and is gone (when its id has no whitespace). Only ODCS's exact notes count:
a deprecation set by hand in DataHub, or an ODCS note with text added, stays. A
one-server contract bound to its table has no logical dataset to deprecate, so its status is
only reported, never written onto the table. The status itself is kept in `odcs.status`.

#### Where a contract came from

Each contract links to its file, so people can open it from DataHub:

- **Files from the git checkout** (`git_info`) link to the file on the git host, built from
  `git_info`'s `repo`, `branch` and `url_template` (inferred for GitHub and GitLab). Without
  `branch`, the link uses the branch the clone checked out, the repository's default; when that
  can't be read, it uses `main` and reports it. `url_subdir` is ignored, since the file path is
  already relative to the repository. The link carries no credentials and none of the repo
  URL's own query or fragment; a query the `url_template` adds is kept. It follows the branch,
  not a commit, so a new commit leaves the link unchanged.
- **`http(s)://` contracts** link to their URL, without credentials, query or fragment.
- **A raw `#`, `?` or `/` in a URL's password** can make part of the password read as the host,
  so such URLs are never trusted. A `repo` or `url_template` with one gives no links, and an
  `http(s)://` contract with a raw `#` or `?` in its password is skipped without being fetched.
  Both are reported with the credentials and query masked, or the whole address after the
  scheme when a `#` or `?` comes before the last `@`, since that `@` could be in the query.
  Percent-encode those characters to fix it.
- **Local files outside a checkout, and `s3://` and `gs://` files**, have no link.

The link is the `externalUrl` of what the source owns: the contract's assertions (unless a
rule's `authoritativeDefinitions` already set one), its logical datasets, and its data
contract. The data contract's `externalUrl` needs a DataHub server that has the field, which the
source checks over GraphQL (introspection isn't needed); on an older server, without a connection, or when the check
fails, it is left out and reported. With physical binding, the assertions and data contract on a table link to the file
too, but the table's own `datasetProperties` belongs to its source and gets no link.

Glossary-term and description attributions carry the same details in their `sourceDetail`:

| Key            | Value                                                                                                                                                              |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `odcs.id`      | The contract's `id`                                                                                                                                                |
| `odcs.file`    | The file, relative to the git repository or to the configured `path` it was found under, or the URL without credentials, query or fragment. Never an absolute path |
| `odcs.version` | The contract's `version`, when set                                                                                                                                 |
| `odcs.url`     | The link above, when there is one                                                                                                                                  |

None of these change with a commit, so re-ingesting an unchanged contract rewrites nothing on
the tables it touches.

#### Physical table resolution

Each `schema[]` entry is resolved to a physical table in this order:

1. `physical_urn_overrides[<contract id>][<schema entry name>]`: an explicit dataset urn, or
   `""` to leave the entry unbound on purpose. Names absent from the map fall back to step 2;
   keys matching no entry are reported. A value that isn't a dataset urn with a known env
   (`PROD`, not `prod`), or contains `${VAR}`, leaves the entry unbound with a warning.
2. The contract's first server whose `type` maps to a platform. The table name
   (`physicalName`, else `name`) is qualified with the server's own fields:

| Server `type`            | DataHub platform    | Physical name                                                     |
| ------------------------ | ------------------- | ----------------------------------------------------------------- |
| `postgres`, `postgresql` | `postgres`          | `database.schema.table`                                           |
| `redshift`               | `redshift`          | `database.schema.table`                                           |
| `sqlserver`              | `mssql`             | `database.schema.table`                                           |
| `snowflake`              | `snowflake`         | `database.schema.table`, lowercased                               |
| `bigquery`               | `bigquery`          | `project.dataset.table`                                           |
| `databricks`             | `databricks`        | `catalog.schema.table`                                            |
| `trino`                  | `trino`             | `catalog.schema.table`                                            |
| `mysql`                  | `mysql`             | `database.table`                                                  |
| `oracle`                 | `oracle`            | Not composable: use a dotted `physicalName` or an override        |
| `glue`                   | `glue`              | `database.table`, lowercased                                      |
| `iceberg`                | `glue` or `iceberg` | `namespace.table`, lowercased when bound to `glue`                |
| anything else            | —                   | Unbound; the logical dataset and its assertions are still emitted |

- `server_overrides` refines `env`, `platform_instance` or `platform` per `servers[].server`
  (`match_any: true` for a catch-all). Add `contract: <odcs id>` to apply an entry to one
  contract only; it wins over entries for every contract, so one server name can be DEV in
  one contract and PROD in another. Entries whose `contract` matches no contract read in the run are
  reported.
- Snowflake and Glue names are lowercased to match their connectors;
  `lowercase_physical_urns: false` turns that off for both. Set it to `false` only if your
  Snowflake ingestion runs with `convert_urns_to_lowercase: false` and your contracts already
  use Glue's lowercase names, since one setting covers both.
- An `iceberg` server binds to `glue` when its `catalogUrl` is an AWS Glue host
  (`glue.<region>.amazonaws.com`, including FIPS and China endpoints, with or without
  `https://`) and `warehouse` is absent or the account id; the namespace is then the Glue
  database. A `warehouse` naming another catalog (such as S3 Tables,
  `<account>:s3tablescatalog/<bucket>`) leaves it unbound. Any other `catalogUrl` binds to
  `iceberg`. A `server_overrides` platform replaces this choice, still with `namespace.table`.
- `glue` servers weren't mappable before v3.2 support, so a v3.0/v3.1 contract listing a
  `glue` server before another mappable one now binds to the Glue table.
- A `physicalName` that already contains a dot is used as written
  (`report.physical_names_passthrough`).
- Missing server fields leave the entry unbound with the reason; a schema name is never
  guessed. A server refused for an unresolved `${VAR}` stops the search.
- With a DataHub connection and `verify_physical_urns_exist` on, a table not in DataHub is
  left unbound with a warning rather than created as a stub. With a file sink there's no
  check.
- `logicalParent` is single-valued: two entries binding one table, in one run or across runs,
  are reported, and the last one wins.

#### Quality rule mapping

Each `quality[]` rule, at table or column level, becomes an assertion on the entry's dataset,
whether or not a physical table resolves.

| ODCS rule                                                                         | DataHub assertion                                                                                       |
| --------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| v3.1 `metric: nullValues` with `mustBe: 0`                                        | `FieldAssertionInfo` + `FieldValuesAssertion` (`NOT_NULL`)                                              |
| v3.1 `metric: nullValues` with another threshold                                  | `FieldAssertionInfo` + `FieldMetricAssertion` (`NULL_COUNT`, or `NULL_PERCENTAGE` with `unit: percent`) |
| v3.1 `metric: duplicateValues` / v3.0 `rule: duplicateCount` with `mustBe: 0`     | `FieldAssertionInfo` + `FieldMetricAssertion` (`UNIQUE_PERCENTAGE` == 100)                              |
| v3.1 `metric: invalidValues` (`arguments.validValues`) / v3.0 `rule: validValues` | `FieldAssertionInfo` + `FieldValuesAssertion` (`IN`)                                                    |
| v3.1 `metric: invalidValues` with `arguments.pattern`                             | `FieldAssertionInfo` + `FieldValuesAssertion` (`REGEX_MATCH`)                                           |
| `metric: rowCount` (v3.0 `rule: rowCount`)                                        | `VolumeAssertionInfo` (`unit: rows` only)                                                               |
| `type: sql` with a `query` and a mappable threshold                               | `SqlAssertionInfo`                                                                                      |
| `type: custom` (`engine` + `implementation`)                                      | `CustomAssertionInfo` (`type` = the engine, `logic` = the implementation)                               |
| `type: text`                                                                      | `CustomAssertionInfo` (`logic` = the description)                                                       |
| Anything else with content                                                        | `CustomAssertionInfo` (the original rule as `logic`)                                                    |
| No operator and no body                                                           | Skipped with a warning (`report.rules_skipped_no_threshold`)                                            |

:::warning Thresholds are mapped exactly or not at all

- No threshold (the v3.0 `validValues` form) and `mustBe: 0` both mean no failing rows.
- An integral `mustBeLessOrEqualTo` becomes a fail threshold in rows (`unit: rows`) or percent
  (`unit: percent`).
- Everything else becomes a `CustomAssertionInfo` carrying the metric, arguments, thresholds
  and unit, listed in `report.rules_routed_to_custom`: strict less-than tolerances,
  non-integral percents, `mustNotBeBetween`, duplicate-count tolerances, percent row counts,
  multi-column `duplicateValues` (`arguments.properties`) and `missingValues`.

:::

- The v3.1 key is `metric`. `rule` is accepted as the v3.0 key and as a deprecated v3.1 alias,
  with an info for v3.1 contracts.
- Each assertion carries `odcs.id`, `odcs.rule.id`, `odcs.rule.metric`, `odcs.rule.unit` and
  serialized `odcs.rule.arguments` (plus dimension, severity and businessImpact when set) in
  `customProperties`, a `dataPlatformInstance` for `odcs`, and an `externalUrl` from the
  rule's `authoritativeDefinitions`.
- Assertion urns come from the contract id, the rule's `id` and the target dataset, so
  renaming or reordering rules keeps them. A rule without an `id` is keyed on its name, kind
  and column instead (on its position when it has no name), so renaming it, or reordering
  unnamed rules, gives it a new urn; with physical binding it is keyed on what it checks (see
  [Choosing a mapping](#choosing-a-mapping)).
- Uniqueness is only checked through a rule (`metric: duplicateValues` with `mustBe: 0`);
  property `unique: true` isn't mapped.

**`{object}` in SQL rules.** When the entry is bound, `{object}` and `${object}` in a rule's
`query` become the table's name without the platform instance (e.g.
`my_catalog.my_schema.orders`), unquoted, and lowercased when `lowercase_physical_urns`
lowercased the urn. An override urn's name is used as written, minus the contract server's
platform instance when its `server_overrides` entry sets one on the same platform. When the
name might start with another `server_overrides` instance on that platform (or on one left
unset), its SQL name is unknown, so the placeholder is kept and reported. A table that isn't
bound, or isn't found with `verify_physical_urns_exist`, keeps the placeholder with a warning,
unless it was unbound on purpose with `""`. Placeholders in `implementation` aren't replaced
and are reported as unresolved variables; `{{object}}` is left as written.

#### Schema-compliance assertion

Each `schema[]` entry with properties gets one `DATA_SCHEMA` assertion carrying the declared
schema, so schema drift becomes an evaluable violation. Measures (`semanticType: measure`) are
left out of it.

| `schema_assertion_compatibility` | An instance must                       |
| -------------------------------- | -------------------------------------- |
| `SUPERSET` (default)             | Contain at least the contract's fields |
| `EXACT_MATCH`                    | Have exactly the contract's fields     |
| `SUBSET`                         | Have no fields beyond the contract's   |

`emit_schema_assertion: false` turns it off.

#### SLAs

**`latency`** becomes a freshness assertion, referenced from the data contract (with
`emit_assertions`). It's declared, not run.

- It needs a whole positive `value` and a `unit` of `min`, `h`, `d`, `w`, `mo` or `y` (or the
  spelled-out forms). `30 s`, `1.5 h`, `PT1H`, a bare `m` or a value too large for an interval
  is reported.
- It goes on each table its `element` (or `slaDefaultElement`) names: the table (`table`,
  `table.column`), one of its columns (dotted path such as `address.street`, or
  `physicalName`), or `<table the contract doesn't have>.column`. No element means every
  table. One matching no table is reported.
- Its urn follows the SLA's `id` when set; a repeat of an earlier SLA is reported and skipped.
- `element` and `driver` are kept as `odcs.sla.element` and `odcs.sla.driver`.

**`retention`** becomes a dataset glossary term with `retention_glossary_terms`. An SLA
applies when it's contract-wide or its element names the table or one of its columns
(`orders.created_at`); with several, the longest retention counts. The entry with the largest
`min_days` not above it is used. A week is 7 days, a year 365 and a month a twelfth of a year,
so 13 months is about 395.4 days: a `min_days` of 395 matches it, 396 doesn't.

```yaml
retention_glossary_terms:
  - min_days: 365
    term: urn:li:glossaryTerm:Retention.1Year
  - min_days: 395
    term: urn:li:glossaryTerm:Retention.13Months
```

Retentions that aren't a finite number of days, match no table, or are below every entry are
reported. Thresholds must be unique.

Other SLA properties (frequency, availability, …) aren't recorded; they're listed as
`<root>.slaProperties[property=<name>]` in `report.spec_fields_ignored`.

#### Descriptions

The source rebuilds the descriptions of the logical dataset and its fields from the contract
on every run, so text never duplicates and removed fields lose theirs. Descriptions edited in
DataHub are kept and shown instead.

| Description | Built from, in order                                                                                                                                                                                                                                                                                       |
| ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Dataset     | The table's `description`; `**Grain:**` from `dataGranularityDescription`; the contract `description` (purpose, usage, limitations), repeated on each table; v3.2 `context` only where it can't be the AI context (below), as `**Guidance for AI and analysts:**`                                          |
| Field       | The property's `description`; `**Business name:**`; `**Derivation:**` from `transformDescription` with `transformLogic` as a SQL block; `**Allowed values:**` from the v3.2 `enum`; v3.2 `synonyms` only where they can't be the column's AI context (see [Limitations](#limitations)), as `**Synonyms:**` |

- `context`, contract level then table level, becomes the dataset's AI context: its instructions
  (or string form) as instructions, `constraints` as custom instructions, and
  `verifiedStatements` as `Q: … A: …` examples. On a server without AI context on datasets, or a
  run without a connection, it goes into the description instead, as instructions, a
  `**Constraints:**` list and a `**Verified Q&A:**` list, and the run reports it once. `${VAR}` in
  it is kept as written. It is cleared when the contract drops it, as on a bound table (above).
- `enum` values show in JSON spelling (`true`, `null`, `1.5`), dates as `2024-01-01`, each with
  its `label` and `description`. A value one line can't show exactly (empty, extra blanks, a
  line break) is quoted as JSON, e.g. `""`. An entry with no `value` is dropped and reported.
- `businessName` is skipped when it only re-cases the column name (`OrderId` for `order_id`).
- Entry `id`, `tags`, `customProperties` and `authoritativeDefinitions` on context entries and
  enum values aren't recorded.

#### Links

The logical dataset links to the contract's web `authoritativeDefinitions` URLs (contract,
table and property level), labelled with their `type`, and to each `support` channel's `url`,
labelled `Support: <channel>` plus its `tool` and `description` when set. A support channel
without a URL DataHub can store is reported as an info. A
bound entry with no logical dataset gets no links.

#### Glossary terms

A property's `classification`, and its `authoritativeDefinitions` with
`type: businessDefinition` whose `url` isn't a web link or a path, become field glossary
terms. A reference becomes a term urn by one rule: a `urn:li:glossaryTerm:` urn is used as is;
anything else is trimmed and lowercased, `:` becomes `-` (dropping the whitespace around it)
and other whitespace runs become `_`. Letters and digits in any script, `_`, `-` and `.` are
kept. Any other character (`+`, `&`, parentheses, …), or nothing on one side of a `:`, means
no term, reported as skipped, so distinct references never collapse onto one term.

| Contract value                   | Glossary term                                     |
| -------------------------------- | ------------------------------------------------- |
| `url: "term:order_line"`         | `urn:li:glossaryTerm:term-order_line`             |
| `url: "External Glossary Term"`  | `urn:li:glossaryTerm:external_glossary_term`      |
| `url: "a.b"`                     | `urn:li:glossaryTerm:a.b`                         |
| `url: "urn:li:glossaryTerm:a.b"` | `urn:li:glossaryTerm:a.b`                         |
| `classification: confidential`   | `urn:li:glossaryTerm:classification-confidential` |
| `classification: 機密`           | `urn:li:glossaryTerm:classification-機密`         |
| `classification: A+`             | None, reported as skipped                         |

To use your own classification terms instead, map each value (case-insensitively) with
`classification_glossary_term_mapping`. A value missing from the map keeps the
`classification-<value>` term and is reported; two keys differing only by case are rejected.

```yaml
classification_glossary_term_mapping:
  confidential: urn:li:glossaryTerm:Tier.Confidential
  public: urn:li:glossaryTerm:Tier.Public
```

- Terms are referenced, never created: create them (for example with a business glossary
  file) for the references to resolve. With a DataHub connection, a missing term is reported
  once.
- Only property-level references are mapped. A contract- or schema-level business definition
  that isn't a web link is reported as a skipped link.

**Terms written by patch.** Retention terms, and column terms on a table bound with
`bind_to_physical_dataset`, are patched and attributed to the data contract. Each run replaces
only the terms that contract gave, so terms from people or other sources stay.

- Physical column terms need a DataHub connection: the table's columns are read and matched by
  physical name, exactly or else ignoring case when only one column fits. Other columns, and a
  table with no schema in DataHub, are reported instead of written. Properties matching the
  same column have their terms merged onto it, with a warning. A measure isn't a column, so
  the table gets none of its terms.
- With stateful ingestion and `remove_stale_metadata` on (the default), the run ends by
  removing the contract's terms from any column, table or contract it no longer writes to (a
  dropped column, a retired or deleted contract, a table no longer bound). Each removal is
  reported with the entity and attribution. Without stateful ingestion this cleanup doesn't
  happen, and that's reported.
- Nothing is removed when a file, path or contract couldn't be read, the run reported a
  failure, no contract was read, the run keeps no new state (`ignore_new_state`), or
  `remove_stale_metadata` is off. While a table's columns can't be read, or a property matches
  none of them, the column terms that could be on it stay; its retention term still follows
  the contract.
- A logical dataset the run no longer writes keeps its terms, since stale removal soft-deletes
  it. With a DataHub connection, a table is checked before its terms are removed: a missing
  table gets no patch, which would bring it back as a bare entity, and one whose check fails
  keeps its terms until a run can check it. Without a connection there's no check and the
  patch is written.

#### Owners and tags

Contract-level owners (`team[]`) and top-level tags are written to each logical dataset on
every run, replacing edits made in DataHub. With `replicate_contract_metadata: false` they're
not written, so owners edited in DataHub stay. Schema-entry and property tags are always
written, and a schema entry's tags replace the dataset's: tags edited in DataHub stay only on a
dataset whose schema entry has none.

`team[].username` is a username or an email, and must match how your identity source keys
users. Set one of these to normalise it (explicit `urn:li:corpuser:` and `urn:li:corpGroup:`
values pass through):

| Setting                          | Effect                              |
| -------------------------------- | ----------------------------------- |
| `strip_owner_email_domain: true` | `alice@acme.com` → corpuser `alice` |
| `owner_email_domain: acme.com`   | `alice` → corpuser `alice@acme.com` |

With a DataHub connection, owners that don't resolve are reported
(`report.owners_unresolved`, once each) but still written, and work once the user exists.

#### Domains

`emit_domain_association: true` sets the DataHub Domain named by the contract's free-text
`domain` on its logical datasets. Physical datasets are never touched, since another source or
a person often sets their domain. ODCS has no sub-domain field.

The value resolves in this order:

1. As an id: a full `urn:li:domain:...` value, or `urn:li:domain:<value>`, when that domain
   exists. A urn that isn't a plain Domain urn (another entity's, odd casing) is never read
   as an id.
2. An exact, case-insensitive match on a domain's name, which is how a value like `Sales`
   finds a domain created in the UI with a generated id. A name shared by several domains (such
   as same-named sub-domains) is ambiguous and skipped with a warning.

When nothing matches, ODCS creates `urn:li:domain:<value>` (a full Domain urn keeps its own
id), named after the id, with a
description saying the ODCS connector created it (`report.domains_created`). That needs a
DataHub connection that confirmed the domain is absent, and a value that forms a valid id;
values with commas or parentheses must match by name. Values differing only in case reuse a
domain created earlier in the run. `verify_domain_exists: true` reports a missing domain
instead. It defaults to `false`, unlike `verify_data_product_exists`, because a domain is a
simple grouping that's safe to create.

- The contract owns the domain: removing `domain` clears it on the next run, including one set
  by hand. An unresolved value leaves the current domain.
- ODCS never renames, redescribes or stale-removes a domain, even one it created.
- A failed lookup is reported (`report.domains_unresolved`), creates nothing and leaves the
  current domain, so a transient error can't create a duplicate or swap a domain.
- With a file sink there's no connection: the id-derived urn is set unverified with a warning,
  and nothing is created.

#### Data product output ports

In the Bitol model a data product is authored separately (ODPS) and lists its contracts under
`outputPorts`; ODCS only carries the free-text `dataProduct` back-reference.
`emit_data_product_association: true` adds the dataset each contract governs to that product
**as an output port** (`outputPort: true`), which the product page's Output Ports module, the
lineage "output ports only" filter and the search preview read.

- The asset is the physical table when the contract binds to one (it renders without the
  beta flag), otherwise the logical dataset. The contract itself is never the asset:
  `DataProductContains` takes datasets, jobs, dashboards and the like, not contracts.
- A `retired` contract adds nothing; a membership an earlier run added is kept, reported as an
  info.
- The value resolves to a full `urn:li:dataProduct:...` value, then `urn:li:dataProduct:<value>`
  when that product exists, then an exact case-insensitive display-name match. A name like
  `Orders, Retail (EU)` can only match by name, since commas and parentheses can't appear in
  an id.
- Nothing matching is reported (`report.data_products_unresolved`) and skipped; a name shared
  by several products is skipped too. Name matches are counted in
  `report.data_products_resolved_by_name`. With a file sink the id-derived urn is used
  unverified.
- `verify_data_product_exists: false` is for contract-first workflows: ODCS creates the product
  at `urn:li:dataProduct:<value>`, named after the value and not removed. That's the urn
  `datahub dataproduct upsert` derives from a product id, so the product can later be taken
  over from a DataProduct YAML, and one created that way is found by ODCS. The name is only
  written on a product this run creates.
- All contracts naming a product go into one additive patch per run, so ODCS never clears
  assets it didn't add and never stale-removes the product. Dropping `dataProduct`, or the
  contract, leaves the port; remove it in the UI or with the DataProduct SDK. An asset the
  product already has is promoted to an output port in place.

#### Filtering

`dataset_pattern` allow and deny regexes match the composed logical dataset name
(`{contract_id}.{schema_name}`, per `logical_dataset_name_template`), ignoring case by
default. A non-matching entry is skipped with its assertions and link, and listed in
`report.filtered`. Deny wins over allow. `path` globs, by contrast, filter by file location.

#### Stale metadata removal

With a `stateful_ingestion` block (server-side checkpoints, needs a DataHub connection),
removing a `schema[]` entry or file soft-deletes what ODCS owns on the next run. The
`fail_safe_threshold` guard (75% by default) blocks mass deletions from config or naming
changes.

| Removed by stale removal                               | Never removed                                           |
| ------------------------------------------------------ | ------------------------------------------------------- |
| Logical `odcs` datasets and their assertions           | Physical datasets and the `logicalParent` links on them |
| Contracts on logical datasets, and all `id`-keyed ones | Dataset-keyed contracts on physical tables              |
| Assertions on physical tables                          | Data products and domains, including ones ODCS created  |

Glossary terms are removed separately, see [Glossary terms](#glossary-terms).

### Limitations

- **Logical Models are in private beta.** Logical datasets and their assertions are ingested
  with `LOGICAL_MODELS_ENABLED` off, just not shown.
- **Variables aren't resolved.** v3.2 `${VAR}` and `${VAR:-default}` are kept as written. One in
  a server `type`, a name-composing server field, an Iceberg `catalogUrl` (or `warehouse` on a
  Glue catalog) or `physicalName` leaves the entry unbound with a warning, and later servers
  aren't tried, since the contract may not describe them. Bind it with
  `physical_urn_overrides`. One in a rule's `query` or `implementation` is copied unresolved
  and reported, so resolve variables before ingestion (for example with `envsubst` in CI).
- **YAML numbers.** Unquoted numbers are read as plain decimals: `0777` or `12:30` keeps its
  text rather than becoming YAML 1.1 octal or base-60.
- **First mappable server only.** A contract naming several platforms binds to the first;
  use `physical_urn_overrides` for per-table control.
- **Nested columns.** Field assertions reference columns by dotted property path
  (`address.city`), as the logical schema does. Propagation to physical datasets whose
  connectors encode nested paths differently depends on DataHub's propagation.
- **Measures.** Column rules on a `semanticType: measure` property become field assertions on
  the logical dataset, where they can't be evaluated against a physical table. On a bound
  entry they're skipped and reported as an info.
- **v3.2 coverage is partial.** Not yet mapped: schema-object `synonyms`, other
  `semanticType` uses, and server `encoding` and `workgroup`.
- **`deprecated` keys.** Deleting a property's `deprecated` key doesn't undo an earlier run;
  set `deprecated: false`. On a schema object of an active contract, deleting the key clears
  the deprecation an earlier ODCS run set, with a DataHub connection.
- **Synonyms.** A property's synonyms become its column's AI context on the logical dataset,
  attributed to the contract, under the same one-author rule as a table's: when the column has none,
  or only what this contract stated. Synonyms that earlier versions wrote without any attribution
  count as the contract's (a person's edit is attributed to them); the values they replace are
  reported. If another source or a person stated the column's AI context, or it can't be read, it
  stays as is, the synonyms go into the column's description as `**Synonyms:**`, and a warning names
  the column. Unattributed instructions or examples, as AI context written before attribution
  existed has, make the column's AI context someone else's too; that is reported as info rather
  than a warning, since it stays so on every run, and synonyms earlier versions merged into it stay
  until it is removed. Deleting the key, or a list whose entries are all off-spec, keeps earlier ones; `[]`,
  or a list of only `status: deprecated` entries, clears the contract's. Without a DataHub
  connection the AI context is written whole (reported once), and an empty list writes nothing, so
  clearing synonyms needs a connection.
- **Off-spec v3.2 values.** With `strict_validation: false`, invalid `deprecated`, `synonyms` or
  `semanticType` values are dropped with a warning; with `true` the contract fails validation.
- **Links.** `authoritativeDefinitions` and `support` URLs DataHub can't store (relative paths like
  `../docs/orders.md`, schemes other than http, https, ftp and mailto, or URLs with spaces or
  characters such as `|`, `{`, `}`) are skipped, reported once per file.
- **Schema validation needs the bundled schemas.** The v3.0.2, v3.1.0 and v3.2.0 JSON Schemas
  ship with the plugin. If one is missing for a supported `apiVersion` (for example after a
  packaging regression), the contract is parsed without validation, so `strict_validation`
  does nothing for it.
- **ODPS isn't read.** Port names and versions, `type`, `sbom`, `inputContracts`, input and
  management ports, and a product's own description, owners and domain are unavailable. A port
  is identified by its dataset, so one contract across several ports, or several contracts on
  one port, can't be represented, and a contract listed under `inputPorts` is still marked as
  an output port.
- **Not mapped:** `price`, `roles`, SLA properties other than `latency` and `retention`,
  `relationships` (foreign keys), schema-field `logicalParent` links, `customProperties` (only
  `odcs.*` provenance is written), and export back to ODCS. Fields read but not mapped:
  property `unique`, `primaryKeyPosition`, `partitioned`, `partitionKeyPosition`,
  `criticalDataElement` and `encryptedName`; schema-object `businessName`;
  `contractCreatedTs`; rule `method`, `schedule` and `scheduler`; team `dateIn` and
  `replacedByUsername`; server `environment`, `location` and `region`; SLA `valueExt`,
  `schedule` and `scheduler`; support `invitationUrl`. These are listed once per file in
  `report.spec_fields_ignored`; genuinely unknown fields warn individually.
- **Other reported lossy mappings:** dropped off-spec values, `${VAR}` in rule queries,
  `{object}` on an unbound or missing table and invalid `physical_urn_overrides` values are
  warnings; owner roles defaulted to Technical Owner are infos.

### Troubleshooting

#### Where are the assertions?

On the logical `odcs` dataset's **Quality** tab, which needs `LOGICAL_MODELS_ENABLED`; with
`bind_to_physical_dataset`, on the physical table. Without physical binding, DataHub
propagates expectations to physical tables through `PhysicalInstanceOf`.

#### My logical `odcs` dataset doesn't show

Turn on `LOGICAL_MODELS_ENABLED` (see [Prerequisites](#prerequisites)). The metadata is ingested
either way.

#### No `logicalParent` link

Check `report.unmappable_servers` and the per-entry infos: no `servers[]`, a server `type`
without a platform (`kafka`, `s3`, …), or missing name fields (a postgres server without
`schema`). With a DataHub connection, `report.physical_urns_unverified` counts tables not in
DataHub yet: ingest the platform first, or set `verify_physical_urns_exist: false`.

#### A rule became a custom assertion

Expected for anything outside the typed list in [Quality rules](#quality-rule-mapping), such as
`missingValues`, `mustNotBeBetween` or vendor rules. They're kept as written rather than
approximated.

#### I removed a table but the physical dataset is still there

Expected: the physical dataset belongs to its own source. Stale removal soft-deletes the
logical dataset and its assertions. The `logicalParent` on the physical table isn't cleared,
since ODCS never removes what it doesn't own, so it points at the soft-deleted logical dataset
until the table is bound again or you clear it.

#### A contract owner shows as an unresolved user

The contract's username or email doesn't match how your identity source keys users. Set
`strip_owner_email_domain` or `owner_email_domain` (see [Owners and tags](#owners-and-tags)).

#### My owner edits were reverted

Contract owners and top-level tags are rewritten each run. Set
`replicate_contract_metadata: false` to stop writing them.

#### A domain was created that I didn't expect

The value matched no existing domain by id or name, so ODCS created it. Set `domain` to the
existing domain's id, or `verify_domain_exists: true` to report instead.

#### A remote contract was skipped and the report hides its error

A remote contract that can't be read or processed is skipped, and the report and
`files_skipped` name it with its URL's credentials and query masked. When the URL has either,
the error's own text is left out too, since it repeats the URL: the report gives the error's
type, the HTTP status when there is one, and for an error while processing the contract, where
in the code it was raised. To see the whole error, give the credentials in `http_connection`,
where you can, rather than in the URL.

---

The canonical spec and JSON Schemas are in the
[open-data-contract-standard repository](https://github.com/bitol-io/open-data-contract-standard);
[bitol.io](https://bitol.io/) has an introduction and the adopter list.


### Code Coordinates
- Class Name: `datahub.ingestion.source.odcs.odcs_source.ODCSSource`
- Browse on [GitHub](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/odcs/odcs_source.py)


:::tip Questions?

If you've got any questions on configuring ingestion for Open Data Contract Standard, feel free to ping us on [our Slack](https://datahub.com/slack).
:::



:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-ingestion](https://github.com/datahub-project/datahub/tree/master/metadata-ingestion) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
