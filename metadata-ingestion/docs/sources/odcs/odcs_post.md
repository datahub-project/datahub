### Capabilities

Use the **Important Capabilities** table above as the source of truth for which DataHub
features this source emits. The notes below cover ODCS-specific behavior that the table
does not capture.

#### Descriptions

The source owns the descriptions of the logical `odcs` dataset and its fields and rebuilds
them from the contract on every run, so re-running never duplicates text and removing a
field from the contract removes its text. Descriptions edited in DataHub are kept and shown
instead.

- **Dataset:** the table's `description`, then `**Grain:**` with its
  `dataGranularityDescription`, then the contract `description` (purpose, usage,
  limitations). A contract with several tables repeats the contract description on each.
- **Field:** the property's `description`, then a `**Derivation:**` section with its
  `transformDescription` and its `transformLogic` as a SQL block, then `**Allowed values:**`
  from the v3.2 `enum` (each value with its `label` and `description`). Values are shown as
  text in JSON spelling (`true`, `null`, `1.5`), dates as `2024-01-01`, and a value a single line
  can't show exactly (empty, extra blanks, a line break) quoted as JSON, e.g. `""`. An entry with no `value` is dropped and reported.
- **v3.2 `context`:** contract-level and then table-level `context` is appended to the dataset
  description as a `**Guidance for AI and analysts:**` section: the instructions (or the string
  form), a `**Constraints:**` list from `constraints` and a `**Verified Q&A:**` list from
  `verifiedStatements`. Datasets have no AI context aspect, so the description is where people
  and Ask DataHub read it. `${VAR}` references in it are kept as written. Entry `id`, `tags`,
  `customProperties` and `authoritativeDefinitions` on context entries and enum values are not
  recorded.

#### Quality rule mapping

Each entry in a `schema[]` (table-level) or `properties[]` (column-level) `quality[]` array
becomes a DataHub assertion **attached to the logical `odcs` dataset**, emitted whether or
not a physical binding resolves. The library vocabulary is spec-exact and
version-dependent:

| ODCS rule                                                                         | DataHub aspect                                                                   |
| --------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| v3.1 `metric: nullValues` with `mustBe: 0`                                        | `FieldAssertionInfo` + `FieldValuesAssertion` (`NOT_NULL`)                       |
| v3.1 `metric: nullValues` with another threshold                                  | `FieldAssertionInfo` + `FieldMetricAssertion` (`NULL_COUNT` / `NULL_PERCENTAGE`) |
| v3.1 `metric: duplicateValues` / v3.0 `rule: duplicateCount` with `mustBe: 0`     | `FieldAssertionInfo` + `FieldMetricAssertion` (`UNIQUE_PERCENTAGE` == 100)       |
| v3.1 `metric: invalidValues` (`arguments.validValues`) / v3.0 `rule: validValues` | `FieldAssertionInfo` + `FieldValuesAssertion` (`IN`)                             |
| v3.1 `metric: invalidValues` with `arguments.pattern`                             | `FieldAssertionInfo` + `FieldValuesAssertion` (`REGEX_MATCH`)                    |
| `metric: rowCount` (v3.0 `rule: rowCount`)                                        | `VolumeAssertionInfo` (`unit: rows` only)                                        |
| `type: sql` with a `query` and a mappable threshold                               | `SqlAssertionInfo`                                                               |
| `type: custom` (`engine` + `implementation`)                                      | `CustomAssertionInfo` (`type` = the engine, `logic` = the implementation)        |
| `type: text`                                                                      | `CustomAssertionInfo` (`logic` = the description)                                |
| Anything else with content                                                        | `CustomAssertionInfo` (original rule intent preserved as `logic`)                |
| Anything with no operator and no body                                             | Skipped with a warning                                                           |

The v3.1 library key is `metric`; `rule` is accepted as the v3.0 canonical key and as the
deprecated v3.1 alias (v3.1 documents using `rule` get an informational notice). Every
assertion carries ODCS provenance in `customProperties` (`odcs.id`, `odcs.rule.id`,
`odcs.rule.metric`, `odcs.rule.unit`, serialized `odcs.rule.arguments`, dimension /
severity / businessImpact when present), a `dataPlatformInstance` aspect attributing it to
the `odcs` platform, and an `externalUrl` from the rule's `authoritativeDefinitions` when
provided. Assertion URNs are seeded from the spec's `quality.id` when present, so renames
and reordering do not churn identities.

When a table binds to a physical dataset, `{object}` and `${object}` in a rule's `query`
are replaced with the bound table's name, for example `my_catalog.my_schema.orders`, without
the platform instance. The name is not quoted. A name derived from `servers[]` is lowercased
when `lowercase_physical_urns` lowercases the URN. A `physical_urn_overrides` URN's dataset
name is used as written, minus the platform instance of the contract's server when that
server's `server_overrides` entry sets one on the same platform. If the name may instead start
with a `server_overrides` instance that the contract's server doesn't account for (any case,
on the same platform or one left unset), its SQL name is unknown, so the placeholder is kept
and reported. With `verify_physical_urns_exist`, a table that is
not found in DataHub is not substituted. A table that is not bound or not found keeps the
placeholder and gets a warning, unless it was unbound on purpose with an empty
`physical_urn_overrides` entry. An override value that is not a dataset URN with a known env (`PROD`, not
`prod`), or that contains `${VAR}`, leaves the table unbound with a warning (a `${VAR}` value is reported, and counted,
as an unresolved variable). Placeholders in `implementation` are not
replaced and are reported as unresolved variables. `{{object}}` is left as written.

:::warning Routing is exact; nothing is approximated

Tolerances map to typed assertions only when they are exactly representable:

- No threshold at all (the v3.0 `validValues` form) and `mustBe: 0` both mean "no failing
  rows tolerated".
- An integral `mustBeLessOrEqualTo` maps to a fail threshold in rows (`unit: rows`) or
  percent (`unit: percent`).
- Everything else — strict less-than tolerances, non-integral percents,
  `mustNotBeBetween`, duplicate-count tolerances, percent-based `rowCount`, multi-column
  `duplicateValues` (`arguments.properties`), `missingValues` — is preserved as a
  `CustomAssertionInfo` whose `logic` carries a stable rendition of the original rule
  (metric, arguments, thresholds, unit) rather than being approximated into a typed shape.
- Rules routed to custom are listed in `report.rules_routed_to_custom`; rules with no
  modelable content at all are skipped and listed in `report.rules_skipped_no_threshold`.

:::

#### Schema-compliance assertion

For every `schema[]` entry that declares properties, the source emits one `DATA_SCHEMA`
assertion (`SchemaAssertionInfo`) on the logical dataset carrying the contract's declared
schema. This makes schema drift an evaluable contract violation rather than an implied
one. `schema_assertion_compatibility` controls the mode: `SUPERSET` (default — an instance
must contain at least the contract's fields, extras allowed), `EXACT_MATCH`, or `SUBSET`.
Disable with `emit_schema_assertion: false`.

#### Physical dataset binding (the `logicalParent` link)

Binding exists to link physical datasets to their logical model — assertions never depend
on it. Resolution per `schema[]` entry, in priority order:

1. `physical_urn_overrides[<contract id>][<schema entry name>]` — an explicit URN, or an
   empty string to deliberately leave the entry unbound. Entries absent from the map fall
   back to derivation; keys that match no schema entry warn. A value that is not a dataset
   URN leaves the entry unbound and is reported as a warning.
2. The contract's first mappable `servers[]` entry. The platform comes from the
   spec-required `servers[].type` (or a matching `server_overrides` entry: one for the
   contract, `contract: <id>`, wins over one for every contract), and the table
   name (`physicalName`, falling back to `name`) is qualified with the server's own fields
   per the platform's URN convention:

| Server `type` | DataHub platform               | Physical name                                                                              |
| ------------- | ------------------------------ | ------------------------------------------------------------------------------------------ |
| `postgres`    | `postgres`                     | `database.schema.table`                                                                    |
| `redshift`    | `redshift`                     | `database.schema.table`                                                                    |
| `sqlserver`   | `mssql`                        | `database.schema.table`                                                                    |
| `snowflake`   | `snowflake`                    | `database.schema.table` (lowercased by default; `lowercase_physical_urns: false` opts out) |
| `bigquery`    | `bigquery`                     | `project.dataset.table`                                                                    |
| `databricks`  | `databricks`                   | `catalog.schema.table`                                                                     |
| `trino`       | `trino`                        | `catalog.schema.table`                                                                     |
| `mysql`       | `mysql`                        | `database.table`                                                                           |
| `oracle`      | `oracle`                       | not composable — supply a dotted `physicalName` or an explicit override                    |
| `glue`        | `glue`                         | `database.table`, lowercased (see note)                                                    |
| `iceberg`     | `glue` or `iceberg` (see note) | `namespace.table`                                                                          |
| anything else | —                              | unbound (logical dataset and assertions unaffected)                                        |

Notes on `glue` and `iceberg`:

- Glue stores names in lowercase, so composed `glue` names are lowercased
  (`lowercase_physical_urns: false` opts out).
- An `iceberg` server binds to `glue` when its `catalogUrl` is an AWS Glue host
  (`glue.<region>.amazonaws.com`, including FIPS and China endpoints, with or without
  `https://`) and `warehouse` is absent
  or the account ID; the namespace is then the Glue database. A `warehouse` naming another
  catalog (for example S3 Tables, `<account>:s3tablescatalog/<bucket>`) leaves the entry
  unbound. Any other `catalogUrl` binds to `iceberg`. A `server_overrides` platform replaces
  this choice but the name is still `namespace.table`.
- `glue` server entries were unmappable before v3.2 support. A v3.0/v3.1 contract that lists a
  `glue` server before another mappable server now binds to the Glue table.

A `physicalName` that already contains a dot is used verbatim (assumed pre-qualified) and
counted in `report.physical_names_passthrough`. Missing server fields leave the entry
unbound with an actionable reason — the source never guesses a schema name. When a DataHub
graph is available and `verify_physical_urns_exist` is on (default), derived URNs that do
not exist in DataHub are left unbound with a warning instead of creating stub datasets.
Two schema entries binding the same physical dataset warn: `logicalParent` is
single-valued, so the last writer wins.

#### Data product output ports

In the Bitol model a data product is authored separately (ODPS) and lists its contracts
under `outputPorts` — the interfaces it promises to consumers. ODCS carries only the
back-reference, a free-text `dataProduct` field. With
`emit_data_product_association: true` the source follows that back-reference: the dataset
each contract governs is added to the named Data Product **as an output port**
(`outputPort: true`), which is what the product page's Output Ports module, the lineage
"output ports only" filter, and the search-preview pill read.

The asset added is the **physical dataset** when the contract binds to one — that is the
table consumers actually query, and it renders without the Logical Models beta flag. An
unbound contract contributes its logical `odcs` dataset instead. The DataContract entity
itself is never the asset: DataHub's `DataProductContains` relationship accepts datasets,
jobs, dashboards and the like, not contracts. A `retired` contract adds nothing; a
membership an earlier run added is kept, reported as an info.

The product is expected to exist already, so the `dataProduct` value is resolved against
DataHub in order:

1. a full `urn:li:dataProduct:...` value, used verbatim;
2. `urn:li:dataProduct:<value>`, when a product exists under that id;
3. an exact, case-insensitive match on a product's **display name** — ODCS documents the
   field as the product's name, and a name like `Orders, Retail (EU)` can never be an id
   because commas and parens are structural in DataHub urns.

A value matching nothing is reported (`report.data_products_unresolved`) and skipped rather
than turned into a stub product. A name carried by more than one product is ambiguous and
also skipped — set `dataProduct` to the intended product's id. Values resolved by name are
counted in `report.data_products_resolved_by_name`; with a file sink there is no graph to
resolve against, so the id-derived urn is used unverified.

Set `verify_data_product_exists: false` for a contract-first workflow, where ODCS creates
the product at `urn:li:dataProduct:<value>`, names it after the value, and marks it not
removed. The id is the value itself rather than a generated guid, exactly as
`datahub dataproduct upsert` derives a urn from a product's `id` — so a product ODCS
created can later be taken over from a DataProduct yaml, and a product created that way is
found by ODCS. The name is written only for a product this run creates; on a product that
already exists ODCS never touches its display name.

Every contract naming the same product contributes to one patch per run, so a product
assembled from several contracts gets a single update. Because the patch is additive, ODCS
never clears assets it did not add and the product is never stale-removed — dropping the
`dataProduct` field, or a whole contract, leaves the port in place; remove it in the UI or
via the DataProduct SDK. An asset the product already carries is promoted to an output port
in place.

#### Domains

ODCS names a contract's data domain in the free-text `domain` field (there is no sub-domain
field). With `emit_domain_association: true` the source sets that DataHub Domain on the
contract's **logical `odcs` datasets**. Physical datasets are never touched, because their
domain is often set by another connector or by hand.

The value is resolved against DataHub in order:

1. the value as an id: a full `urn:li:domain:...` value, or `urn:li:domain:<value>`, when a
   domain exists under that urn;
2. an exact, case-insensitive match on a domain's **name**. Domains created in the UI get
   generated ids, so this is how a value like `Sales` finds them.

A name carried by more than one domain (for example, same-named sub-domains under different
parents) is ambiguous and skipped with a warning; set `domain` to the intended domain's id. A
value that is a urn but not a plain Domain urn (another entity's urn, odd casing) is never
read as an id.

When nothing matches, ODCS **creates** the domain at `urn:li:domain:<value>`, named after its
id (the value itself, or the id part of a full urn), with a description noting that the ODCS
connector created it (`report.domains_created`). Creation needs a DataHub graph that has
confirmed the domain is absent, and a value that forms a valid id. A value that cannot (for
example, one containing commas or parentheses) must match an existing domain by name.
Values that differ only in case reuse the domain created earlier in the same run. Set
`verify_domain_exists: true` to report a missing domain instead of creating it. Unlike
`verify_data_product_exists`, it defaults to `false`, because a domain is a simple grouping
that is safe to create from a contract.

ODCS never rewrites the name or description of an existing domain and never stale-removes a
domain, even one it created. A failed lookup is reported (`report.domains_unresolved`),
creates nothing, and leaves the datasets' current domain in place, so a transient error can
neither produce a duplicate nor replace a domain. With a file sink there is no graph: the
id-derived urn is set unverified with a warning, and nothing is created.

With the option on, the contract owns the logical dataset's domain: dropping `domain` from a
contract clears it on the next run. An unresolved value leaves the current domain in place.

#### Glossary terms

A property's `classification`, and each of its `authoritativeDefinitions` with
`type: businessDefinition` whose `url` is not a web link or a path, become glossary terms on
the field. A reference becomes a term urn by one fixed rule: a `urn:li:glossaryTerm:` urn is
used as is; anything else is trimmed and lowercased, each `:` becomes `-` (whitespace around
it is dropped), and other runs of whitespace become `_`. Letters and digits in any script,
`_`, `-` and `.` are kept as they are. A reference containing any other character (such as
`+`, `&` or parentheses), or with nothing on one side of a `:`, names no term: it is
reported as a skipped term reference rather than mapped, so distinct references never
collapse onto one term. A classification is resolved as `classification:<value>`.

| Contract value                   | Glossary term                                     |
| -------------------------------- | ------------------------------------------------- |
| `url: "term:order_line"`         | `urn:li:glossaryTerm:term-order_line`             |
| `url: "External Glossary Term"`  | `urn:li:glossaryTerm:external_glossary_term`      |
| `url: "a.b"`                     | `urn:li:glossaryTerm:a.b`                         |
| `url: "urn:li:glossaryTerm:a.b"` | `urn:li:glossaryTerm:a.b`                         |
| `classification: confidential`   | `urn:li:glossaryTerm:classification-confidential` |
| `classification: 機密`           | `urn:li:glossaryTerm:classification-機密`         |
| `classification: A+`             | none: reported as skipped                         |

Create the terms with these ids (for example with a business glossary file) for the
references to resolve. The source never creates terms: it does not emit the key aspect
DataHub would otherwise add for a referenced term, and with a DataHub graph available
(datahub-rest sink) it warns once per term that does not exist. Only property-level
references are mapped; a business definition at contract or schema level that is not a web
link is reported as a skipped link.

To use your own classification terms, map each value to a term urn with
`classification_glossary_term_mapping`. Values are matched case-insensitively; a value
missing from the map keeps the `classification-<value>` term and is reported:

```yaml
classification_glossary_term_mapping:
  confidential: urn:li:glossaryTerm:Tier.Confidential
  public: urn:li:glossaryTerm:Tier.Public
```

A `retention` SLA can add a term to the dataset with `retention_glossary_terms`. An SLA
applies to a table when it is contract-wide or its element names the table or one of its
columns (`orders.created_at`); with several, the longest retention counts. The entry with the
largest `min_days` that is not above that retention is used. A week is 7 days, a year 365 and
a month a twelfth of a year, so 13 months is about 395.4 days: a `min_days` of 395 matches
it, 396 does not:

```yaml
retention_glossary_terms:
  - min_days: 365
    term: urn:li:glossaryTerm:Retention.1Year
  - min_days: 395
    term: urn:li:glossaryTerm:Retention.13Months
```

Retention terms, and column terms on a table bound with `bind_to_physical_dataset`, are
added by patch and attributed to the data contract. Each run replaces only the terms that
contract gave the dataset or column, so terms added by people or by other sources stay. On a
physical table, column terms need a DataHub connection: the source reads the table's columns
and matches each by physical name, exactly or else ignoring case when only one column fits;
other columns are reported instead of written. Properties that match the same column have
their terms merged onto it, with a warning. A measure is not a column, so the table gets
none of its terms. With stateful ingestion and `remove_stale_metadata` on (the default),
terms on a column, table or contract a run no longer writes to (a dropped column, a retired
or deleted contract, a table no longer bound) are removed at the end of the run. A logical
dataset the run no longer writes keeps its terms, because stale removal soft-deletes it.
With a DataHub connection, the source checks a table before removing its terms: a missing
table gets no patch, which would bring it back as a bare entity, and a table whose check
fails keeps its terms until a run can check it. Without a connection there is no check and
the patch is written. Nothing is removed when a file, path or
contract couldn't be read, the run reported a failure, no contract was read, the run keeps
no new state (`ignore_new_state`), or `remove_stale_metadata` is off. While a table's
columns can't be read, or a property matches none of them, the column terms that could be
on it stay; its retention term still follows the contract. The run reports each case.

#### What changes for existing users

Re-ingesting a contract now adds the following with no config change
(`classification_glossary_term_mapping` and `retention_glossary_terms` are opt-in):

- a freshness assertion per `latency` SLA, referenced from the logical `dataContract`'s
  `freshness` (with `emit_assertions`, the default);
- `support` channels as links on the logical dataset;
- glossary terms on fields, from `classification` and business definitions;
- a `**Business name:**` section in field descriptions.

Property-level business definitions such as `term:order_line` are no longer reported as
skipped links. Latency SLAs that cannot be placed or converted, and support channels
without a link, are now reported.

### Limitations

- ODCS v3.0, v3.1 and v3.2 only. Contracts reporting v2.x in `apiVersion` are skipped with a
  warning.
- **Logical Models are in private beta** and render in the UI only when
  `LOGICAL_MODELS_ENABLED` is enabled (off by default). The logical datasets and their
  assertions are ingested while the flag is off — they just aren't displayed.
- **Nested-column assertions and field-path resolution.** Field-scoped assertions reference
  the column by its dotted property path (`address.city`), matching the logical dataset's
  own `schemaMetadata`. Propagation onto physical datasets whose connectors encode nested
  struct paths differently is subject to the platform propagation mechanism.
- **Property-level `required` / `primaryKey` map into `schemaMetadata`** (nullability,
  keys); `unique: true` is not mapped and is not checked by the schema-compliance assertion.
  Express uniqueness as a `quality[]` rule (`metric: duplicateValues` with `mustBe: 0`) to get
  a typed field assertion.
- `authoritativeDefinitions` URLs that DataHub can't store as links (relative paths such as
  `../docs/orders.md`, schemes other than http, https, ftp and mailto, or URLs containing
  spaces or characters such as `|`, `{` and `}`) are skipped and reported in one warning per
  file.
- File loading is capped at 5 MB by default (`max_input_file_bytes`). Larger YAML files
  are skipped with a warning before parsing.
- Out of scope: `price`, `roles`, SLA properties other than `latency`, property
  `criticalDataElement`, v3.1 `relationships` (foreign keys), `customProperties` → DataHub
  `customProperties` (only the `odcs.*` provenance subset is emitted), schemaField-level
  `logicalParent` column links, and ODCS export. Spec-valid fields the source does not map
  are reported once per file as an info and listed in `report.spec_fields_ignored`
  (unmapped SLA properties as `<root>.slaProperties[property=<name>]`). Besides whole
  sections such as price and roles, these include fields the source reads but does not
  map: `unique`, `primaryKeyPosition`, `partitioned`, `partitionKeyPosition`,
  `criticalDataElement`, `encryptedName` and `physicalName` on properties, `businessName`
  on schema objects, `contractCreatedTs`, quality-rule `method` / `schedule` /
  `scheduler`, team-member `dateIn` / `replacedByUsername`, server `environment` /
  `location` / `region`, SLA `valueExt` / `schedule` / `scheduler`, and support
  `invitationUrl`. These may land in a follow-up.
- **SLA freshness assertions are declared, not run.** Like the quality-rule assertions, the
  freshness assertion from a `latency` SLA records the contract's promise on the logical
  dataset; the SLA's `element` and `driver` are kept in the assertion's `odcs.sla.element`
  and `odcs.sla.driver` properties. It is placed on a table when its element names the
  table (`table` or `table.column`), a column of it (by dotted path such as
  `address.street`, or `physicalName`), or names no table of the contract but a column of
  that table (`<unknown table>.column`); an SLA without an element applies to every table. A latency SLA
  that matches no table, cannot be read as a whole interval (`30 s`, `1.5 h`, `PT1H`, bare
  `m`, values too large for an interval), or repeats an earlier one is reported as a warning,
  once per contract. The assertion's urn follows the
  SLA's `id` when it has one. `retention` SLAs become glossary terms with
  `retention_glossary_terms` (see Glossary terms); other SLA properties (frequency, availability, …)
  are not recorded yet.
- **Lossy mappings are reported.** Besides the info above: off-spec values that were
  dropped, `${VAR}` references in quality `query` text, `{object}` placeholders on a table
  that is not bound or not found in DataHub, and `physical_urn_overrides` values that are not
  dataset URNs, are warnings; team roles defaulted to Technical Owner are infos.
- **ODCS v3.2 coverage is partial.** v3.2 contracts are accepted and validated; only the
  mappings below are implemented. `logicalType: vector` maps to an array type (dimensions and
  element type are not recorded); `deprecated: true` on a schema object or property emits a
  `deprecation` aspect on the logical dataset or field, and an explicit `deprecated: false`
  clears it; property
  `synonyms` map to the field's AI context synonyms (`status: deprecated` entries are skipped;
  `locale` and `source` are dropped). Properties with `semanticType: measure` are aggregates,
  not physical columns, so they stay in the logical schema but are left out of the
  schema-compliance assertion. Column-level `quality[]` rules on a measure still become field
  assertions on the logical dataset; they cannot be evaluated against a physical table.
  Deleting a property's `deprecated` key does not undo an earlier run; set
  `deprecated: false` instead. On a schema object of an active contract, deleting the key
  clears the deprecation an earlier ODCS run set when there is a DataHub connection to read
  it. The contract owns a field's synonyms: they **replace** synonyms set on that field
  in DataHub. Only an explicit `synonyms: []` clears them; deleting the key, or a list with no
  usable entry, leaves earlier synonyms in place. With a DataHub connection the field's other
  AI context (instructions, examples) is kept, and the field is skipped with a warning if that
  context cannot be read; without one, the AI context aspect is written as a whole (reported
  once as an info), and an empty list writes nothing, so clearing synonyms needs a DataHub
  connection. With `strict_validation: false` (the default), off-spec `deprecated`,
  `synonyms` or `semanticType` values are dropped and reported as a warning rather than
  rejecting the contract; with `strict_validation: true` the contract fails JSON Schema
  validation instead.
  `context` and `enum` go into descriptions (see [Descriptions](#descriptions)). Accepted but not
  yet mapped: schema-object `synonyms`, other `semanticType` uses, and the server fields
  `encoding` and `workgroup`. These may land in a
  follow-up.
- **Variables are not resolved.** v3.2 `${VAR}` / `${VAR:-default}` references are kept
  verbatim. A server `type`, a name-composing server field, an Iceberg `catalogUrl` (or, on a
  Glue catalog, `warehouse`), or `physicalName` that contains one leaves the physical binding
  unbound,
  reported as a warning; use `physical_urn_overrides` to bind it explicitly. A server refused
  this way stops the search: later servers are not tried, since the contract may not describe
  them. A `${VAR}` in a quality rule's `query` or `implementation` is copied into its
  assertion unresolved and reported as a warning, so resolve variables before ingestion (for
  example with `envsubst` in CI). Unquoted numbers are read as plain decimals only: a value
  such as `0777` or `12:30` keeps its text instead of becoming YAML 1.1 octal or base-60.
- **ODPS documents are not read.** `emit_data_product_association` marks the datasets a
  contract governs as output ports of the product the contract names, but the product side
  of the Bitol model is not ingested: no ODPS file is parsed, so port names, port versions,
  `type`, `sbom`, `inputContracts`, input ports, and management ports are all unavailable,
  and a product's own metadata (description, owners, domain) is never written. Port identity
  is therefore the dataset, not the ODPS `name`/`version` pair, so "one contract across
  several output ports" and "several contracts on one port" remain unrepresentable. A
  contract listed under a product's `inputPorts` rather than `outputPorts` cannot be
  distinguished from ODCS alone; it would be marked as an output port too.
- **Schema validation depends on the bundled JSON Schemas.** The v3.0.2 / v3.1.0 / v3.2.0 schemas
  are vendored with the plugin, so `strict_validation` normally works out of the box. If a
  contract declares a supported `apiVersion` for which no validator is available (e.g. a
  packaging regression that dropped a schema file), the contract is parsed **without**
  schema checking rather than being rejected — `strict_validation` becomes a no-op for
  those contracts. Confirm the schemas shipped with your install if you rely on strict
  validation as a hard gate.
- **Contract metadata replication**: By default, contract-level ownership and tags are
  written to every logical dataset on each run. If you edit these aspects in the DataHub UI,
  they will be overwritten on the next ingest. Set `replicate_contract_metadata: false` to
  disable replication (useful for one-time enrichment workflows).
- **Mixed-platform `servers[]`**: binding uses the first server whose `type` maps to a
  platform; contracts that reference multiple platforms bind to that one only. Use
  `physical_urn_overrides` for per-table control.

### Troubleshooting

#### Where do the emitted assertions appear?

On the **logical `odcs` dataset** — open it in the UI (requires `LOGICAL_MODELS_ENABLED`)
and look under its **Quality / Assertions** tab. Assertions are not written to physical
datasets by this source; DataHub propagates expectations to physical instances via the
`PhysicalInstanceOf` relationship.

#### My contract produced no logicalParent link

Check `report.unmappable_servers` and the per-entry info messages: the contract may
declare no `servers[]`, use a server `type` with no platform mapping (e.g. `kafka`, `s3`),
or be missing the fields needed to qualify a table name (e.g. a postgres server without
`schema`). With a DataHub graph attached, `report.physical_urns_unverified` counts derived
URNs that were skipped because they do not exist in DataHub yet — ingest the physical
platform first, or set `verify_physical_urns_exist: false` to link optimistically.

#### My logical `odcs` dataset doesn't appear in the UI

Logical Models are in private beta and require the `LOGICAL_MODELS_ENABLED` feature flag
(off by default). Enable it to view logical datasets, their assertions, and their
`logicalParent` links. The metadata is still ingested while the flag is off — it just
isn't displayed. The flag is set on the GMS service (for DataHub Core, the
`LOGICAL_MODELS_ENABLED` environment variable on the `datahub-gms` container; on DataHub
Cloud, ask your administrator to enable it).

#### My `missingValues`/`mustNotBeBetween`/vendor rule shows up as a Custom Assertion

Expected. See [Quality rule mapping](#quality-rule-mapping) for the exact typed-assertion
allowlist and the threshold-representability rules. Anything outside them is preserved
verbatim as `CustomAssertionInfo` rather than approximated.

#### I removed a table from my ODCS file but the physical dataset is still in DataHub

That's expected. ODCS owns the logical `odcs` Dataset and the Assertions it emitted; the
physical Dataset belongs to its platform-of-record source (postgres / snowflake / …), and
the `logicalParent` link is a non-destructive enrichment. With `stateful_ingestion`
enabled, removing the `schema[]` entry marks the logical dataset and its assertions
removed on the next ODCS ingest — never the physical dataset.

Note the asymmetry: because the physical dataset is intentionally kept out of the ODCS
stateful checkpoint, the `logicalParent` pointer previously written onto it is **not**
cleared when its logical parent is soft-deleted. The physical dataset therefore retains a
`logicalParent` pointing at a now soft-deleted logical dataset until it is next bound or
manually cleaned up. This is deliberate (ODCS must never mutate a physical dataset it does
not own), but it does leave a stale pointer.

#### My contract owner shows up as an unresolved user

ODCS `team[].username` is a username **or** an email, and DataHub resolves the owner
against whatever identifier your identity source (Okta / Azure AD / SCIM / …) ingests
users under. If the two disagree — the contract says `alice@acme.com` but DataHub knows
the user as `alice`, or vice versa — the ownership reference dangles. Set exactly one of
`strip_owner_email_domain: true` (emails → local part) or `owner_email_domain: acme.com`
(bare usernames → emails) to normalize contract identifiers to your convention; explicit
`urn:li:corpuser:` / `urn:li:corpGroup:` values pass through untouched. When ingesting
through a DataHub graph, owners that don't resolve are flagged in the run report
(`report.owners_unresolved`, one warning per unique owner) — the reference is still
emitted and becomes functional as soon as the user is provisioned.

#### I edited owners on a logical dataset and the next ingest reverted them

By default, contract-level ownership replicates on every ingest, so any UI edits are
overwritten. Set `replicate_contract_metadata: false` in the source config to switch to
first-sight-only emission, which preserves UI edits after the initial ingest. The same
setting also governs top-level tags.

---

For the canonical ODCS spec and JSON Schemas, see the
[open-data-contract-standard repository](https://github.com/bitol-io/open-data-contract-standard).
For an audience-friendly entry point and adopter list, see
[bitol.io](https://bitol.io/).
