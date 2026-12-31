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
  happen, and that's reported, unless
  [your own pipeline keeps the state](#running-the-source-from-your-own-pipeline).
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

#### Running the source from your own pipeline

This is for code that runs `ODCSSource` as a library and keeps one checkpoint, with its own
stale removal, for everything it publishes. A recipe doesn't need it: use `stateful_ingestion`.

Turn the source's own `stateful_ingestion` off (a pipeline with a name and a DataHub connection
has it on by default), give the source what your last run saved, and save what this one returns:

```python
from datahub.ingestion.source.odcs.odcs_caller_state import ODCSCallerState
from datahub.ingestion.source.odcs.odcs_source import ODCSSource
from datahub.utilities.urns.urn import guess_entity_type

# On the first run: ODCSCallerState(urns=[], written_targets=[])
saved = ODCSCallerState.model_validate_json(checkpoint)

source = ODCSSource.create(
    {"path": "contracts/", "stateful_ingestion": {"enabled": False}}, ctx
)
source.use_caller_state(saved)

urns, only_patched = set(), set()
try:
    for workunit in source.get_workunits():
        urn = workunit.get_urn()
        if guess_entity_type(urn) in ("dataset", "assertion", "dataContract"):
            (urns if workunit.is_primary_source else only_patched).add(urn)
        ...  # emit it
finally:
    # After a run that raised too: nothing else records what it wrote.
    run = source.caller_result()
    urns.update(run.kept_urns)
    # Nothing is removed yet, so add to what was saved.
    checkpoint = ODCSCallerState(
        urns=sorted(urns.union(saved.urns)),
        written_targets=run.written_targets + saved.written_targets,
    ).model_dump_json()
    ...  # save it
    if run.complete:
        stale = set(saved.urns) - urns - only_patched
        ...  # soft-delete these
        checkpoint = ODCSCallerState(
            urns=sorted(urns), written_targets=run.written_targets
        ).model_dump_json()
        ...  # save it
```

- **Save only what this source wrote or kept.** It soft-deletes data contracts in `urns` itself
  when a contract replaces them, for example after a schema entry's `id` changed, so a data
  contract from another source could be deleted. Leave out the other entity types it writes,
  such as tags and structured properties: other sources use them too.
- **Don't stale-remove what the run only patched.** A workunit that isn't primary adds a
  contract's terms or description to a table that another source owns, or soft-deletes a data
  contract that this source replaced or retired.
- **Use `run.complete`, not the failure list.** It is true only once you have taken the last
  workunit and nothing failed. The source works ahead of the workunits you have received, so
  after a run that raised, or that you stopped, its lists alone can leave out something that is
  still in DataHub.
- **`run.kept_urns` can hold everything.** It lists what the source left in place without writing
  it: a data contract whose table couldn't be checked, a retired one that is archived, or all of
  `urns` when a file, a path or a table's contracts couldn't be read. Most of these are warnings,
  so the run can still be complete.
- **A run that reads no contract keeps everything,** since a wrong path looks the same as an
  empty one. When the last contract really is gone, stale-remove the saved `urns` yourself. The
  terms, descriptions and AI context it gave physical tables stay, as they do with
  `stateful_ingestion`.
- **Pass `None` only when you couldn't read your checkpoint.** The run reports a failure, so it
  isn't complete. It keeps retired contracts, and doesn't replace one whose `id` changed. It
  still removes the table terms, descriptions and AI context that a contract it reads no longer
  gives. Afterwards read your checkpoint again and add to it. If you still can't, keep the
  result until you can, since nothing else records what that run wrote.
- **If your checkpoint is from before you saved the targets,** pass an empty list for them. What
  earlier runs gave a column, table or contract that is no longer read then stays, as it does
  without `stateful_ingestion`.
- **Expect one extra read per table.** On every run, the source reads the AI context of each
  table and logical dataset whose contract has no context, in case an earlier run wrote some
  before you saved the targets.

Another source can run this one inside its own. It then takes the workunits from this source's
`get_workunits_internal()`, since the outer pipeline applies the workunit processors, and two
things are different:

- **`run.complete` only covers what you took from this source.** The outer pipeline can hold
  workunits back, so treat the run as complete once that has also emitted its last workunit
  without a failure.
- **Drop the `glossaryTermKey` aspects the outer pipeline adds.** It adds one for every glossary
  term a contract names, which creates terms that don't exist. This source drops them in its own
  `get_workunits()`.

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
