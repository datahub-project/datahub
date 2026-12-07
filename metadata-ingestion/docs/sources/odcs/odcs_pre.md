### Overview

The `odcs` module ingests Open Data Contract Standard (ODCS) v3.0, v3.1 and v3.2 YAML files from
a path, directory, or glob, and models each contract as a **logical dataset** on the `odcs`
platform: dataset properties, canonical schema metadata, ownership, top-level and
column-level tags, a link to the source document, and the contract's `quality[]` rules as
Assertions attached to the logical dataset. When a `schema[]` entry resolves to a physical
dataset (derived from the contract's typed `servers[]`), the source also emits a
`logicalParent` link from the physical dataset to the logical one. ODCS is governed by
the Linux Foundation under the Bitol project; see [bitol.io](https://bitol.io/) and the
[open-data-contract-standard repository](https://github.com/bitol-io/open-data-contract-standard).

:::info Looking for the deprecated `*.dhub.dc.yaml` CLI?

The `datahub datacontract upsert` flow that consumes `*.dhub.dc.yaml` files is unrelated to
this source and is being phased out. To ingest ODCS YAML, use `source.type: odcs` via
`datahub ingest -c <recipe.yml>` instead.

:::

### Prerequisites

**A single ODCS file may describe multiple tables.** Each `schema[]` entry becomes its own
logical `odcs` Dataset. Contract-level owners and top-level tags apply to every logical
dataset by default, and the contract `description` is added to every table's description. See the Concept Mapping table on the platform
Overview above for per-row semantics, and the [Limitations](#limitations) section below for
how to disable replication.

- ODCS v3.0, v3.1 and v3.2 are supported (any `3.0.x` patch level validates against the same
  v3.0.2 JSON Schema; `3.1.0` and `3.2.0` against their own schemas). Contracts whose
  `apiVersion` reports v2.x — or any value outside `odcs_versions` — are skipped with a warning.
- **Filter which datasets are ingested with `dataset_pattern`.** The allow/deny regexes
  match the composed logical dataset name (`{contract_id}.{schema_name}`, per
  `logical_dataset_name_template`). A non-matching `schema[]` entry is skipped along with its
  assertions and `logicalParent` link, and recorded under `report.filtered`. Deny takes
  precedence over allow. This is orthogonal to `path` globs, which filter by file location
  rather than contract content.
- **Assertions attach to the logical dataset by default.** Quality rules and the
  schema-compliance assertion are emitted whether or not a physical table exists yet, so
  contract-first workflows keep their expectations. Propagation of those expectations onto
  bound physical datasets is handled by DataHub via the `PhysicalInstanceOf` relationship —
  not by this source.
- **`bind_to_physical_dataset: true` puts them on the physical table.** For each bound
  `schema[]` entry whose table exists in DataHub, the quality, freshness and schema
  assertions and the data contract target the physical dataset, so results teams post build
  one history on the table people use. A contract with exactly one server gets no logical
  `odcs` dataset at all; with several servers, the logical dataset and its `logicalParent`
  link are still emitted. Nothing else is written onto the physical table: its schema,
  description, owners and tags stay as its own source ingested them, and the declared schema
  lives in the schema assertion and `rawContract`. Entries that are unbound, or whose table
  is not in DataHub, keep the logical mapping; the table is only checked with a DataHub
  connection and `verify_physical_urns_exist` on, and is otherwise assumed to exist. Give every quality rule an `id`, since that keeps
  an assertion's history when rules are renamed or reordered. This requires
  `data_contract_urn: id`, so the contract cannot replace a
  hand-written one on the same table, and `emit_logical_parent`, the switch for writing onto
  physical tables. DataHub shows one data contract per dataset, so when the table already
  has another live contract (hand-written, made in the UI, another source's, or another
  `schema[]` entry's, including one in the same contract or the same run), the data contract is not written and a warning
  names both; the assertions still are, and a contract an earlier run wrote there is kept,
  not stale-removed. When an entry gains or changes its `id`, the new contract replaces its
  contract under the old key, soft-deleted and reported in the same run, if `remove_stale_metadata` is
  on, the previous run wrote it and no other live contract blocks the table; otherwise the
  old one blocks it until you delete it.
  With a DataHub connection, every data contract bound to a physical table is decided once
  every file is read, all tables together, so a contract id or `data_contract_urn_prefix`
  change, or entries moving between tables, doesn't depend on read order. A table held only
  by contracts this source wrote in the previous run (which needs `remove_stale_metadata` on)
  takes the new contract if this run moved those elsewhere or stopped writing them; the ones
  no longer written are soft-deleted, both reported. A contract that isn't written, or fails
  to build, keeps the one an earlier run wrote under its key and the old-key contracts it
  would have replaced, and the contracts that would have moved off its table stay there.
  When its key is new (the entry gained or changed its id, or is new), the contracts an
  earlier run wrote for the same ODCS contract that no entry has now are kept too, on
  whichever table they are, since one may be that entry's contract under its old key; a
  warning names them, and stale removal removes them in the first run that writes the new
  contract with nothing unread. A
  contract keyed on an entry's `name` belongs to that entry once it has an `id`: another
  entry on the same table waits for it rather than replacing it. Any other old key of the
  same ODCS contract (an `id` that changed or was dropped) is replaced only in a run that
  writes every one of that contract's entries with a new key.
  If part of the run couldn't be read (a file, contract or path, a table's contracts, or the
  run reported a failure), stale removal removes nothing in that run, the contracts on
  tables it may still write are kept, and a warning names what couldn't be read; a table
  whose contracts couldn't be looked up gets no new contract in that run. Without a
  DataHub connection the contract is written unchecked. Two schema entries that share a data
  contract urn are a configuration error: only one gets the contract, the table the other is
  bound to may be left without one, and a warning names both. When a one-server entry stops having a logical dataset, the
  `logicalParent` link an earlier run wrote from the table to it is cleared.
  Column assertions on the table use each property's `physicalName`, matched against the
  table's columns in DataHub (exactly, or ignoring case when only one column fits). Without a
  DataHub connection, or for a column not found, it is lowercased for platforms whose
  connectors lowercase columns (Snowflake, Glue) while `lowercase_physical_urns` is on. Rules
  on a `semanticType: measure` property are not bound, since a measure is not a column.
  If the table lookup fails, the assertions still go on the table so their urns stay the
  same, and the logical dataset is kept for that run. Turning this on for an existing source
  moves the assertions from the logical dataset to the table: stale removal soft-deletes the
  logical-keyed assertions and their result history stays with them.
- **A native `dataContract` is emitted per `schema[]` entry** (`emit_data_contract`, default
  on) so contracts surface on the **Contract tab**. By default it is written only on the
  logical `odcs` dataset — the self-consistent home, since the referenced assertions target
  it. That contract renders in the UI only under `LOGICAL_MODELS_ENABLED`, so the table
  consumers browse stays empty on the Contract tab until either that flag is enabled or you
  opt into `emit_physical_data_contract` (default off), which _also_ writes the contract onto
  the bound physical table. The physical write is always non-primary because the contract URN
  matches the hand-authored SDK convention exactly — enabling it makes ODCS the owner of that
  table's contract — and it requires `emit_logical_parent`.
- **Contract status follows the ODCS `status`.** `active` and `deprecated` contracts are
  active in DataHub, since a deprecated contract is still in force until it is retired, and
  `proposed` and `draft` ones are pending. A `deprecated` or `retired` contract also marks its
  logical `odcs` dataset deprecated. A `retired` contract emits no data contract and no
  assertions. With `emit_data_contract` on (the default), the contract an earlier run emitted
  is soft-deleted at the end of the run, with a DataHub connection or by stale removal, unless
  another contract in this run emits the same data contract urn or part of the run couldn't
  be read. A contract already soft-deleted isn't sent again. Restoring it in DataHub lasts
  until the next run; set the status back to `active` to bring it back. A dataset-keyed
  contract on a physical table may be hand-written, so it is only reported. A retired
  contract adds nothing to its data product.
- **An active contract lifts the deprecation ODCS set.** When an active contract shares a
  logical dataset with a deprecated or retired one in the same run, it wins without reading
  DataHub, unless its own schema entry sets `deprecated: true`. It never lifts a
  `deprecated: true` that any schema entry sets in the same run, whatever that contract's
  status. Lifting a deprecation an
  earlier run wrote needs a DataHub connection, and covers a deprecation set by any ODCS
  contract, such as one that shared the dataset and is gone (when its id has no whitespace). Only ODCS's
  exact notes count: a deprecation set by hand in DataHub, or an ODCS note with text added, is
  left alone. The ODCS status itself stays in the `odcs.status` property. A one-server contract
  bound to its physical table has no logical dataset to deprecate, so its status is only
  reported.
- **Contract URNs can follow the ODCS `id`.** By default a contract URN is derived from the
  dataset it governs, so with `emit_physical_data_contract` two contracts bound to one table,
  or an ODCS contract and a hand-written one, become one entity. Set
  `data_contract_urn: id` to key each `schema[]` entry's contract as
  `urn:li:dataContract:<id>/<schema entry>`, with `data_contract_urn_prefix: <org>/<repo>` in
  front if ids are only unique within a repository. Keep ids unique among the files a source
  reads. Files that share an id keep separate data contracts while their entries' keys
  differ, reported as an info; with `bind_to_physical_dataset` only the first file read with
  an id whose entries have assertions gets its data contracts (even when a table one of its
  entries binds already has another contract, so that entry gets none), the contracts an earlier run wrote for
  the others are kept, and a warning names the files. The schema entry part is the entry's
  `id` (ODCS v3.1+), which the spec asks to keep stable across versions, else its `name`; give
  entries an `id` so renaming one keeps its contract. Characters DataHub reserves in URNs are
  percent-encoded, and so is a `/` inside the id or schema entry part. Each entry with at least one
  assertion, a non-empty id and schema entry part (an entry with either blank gets no data
  contract, reported as a warning; its dataset and assertions are still emitted), and a URN within DataHub's 512-byte limit once URL-encoded, then has a single
  contract that ODCS owns and stale removal manages, holding the
  full ODCS YAML in `rawContract`, with any `user:password@` in URLs redacted. It goes on the
  physical table with `bind_to_physical_dataset` when the entry is bound, otherwise on the
  logical dataset: with its assertions either way. With `emit_data_contract` on,
  `emit_physical_data_contract` is refused in this mode, since it would move the contract onto the physical table without them.
  Switching an existing source to `id` replaces the dataset-keyed contracts on its
  logical datasets, which stale removal soft-deletes on the next run. A dataset-keyed
  contract an earlier run wrote on a physical table with `emit_physical_data_contract` is
  not removed, and as another live contract it keeps the new one off that table, with a
  warning, until you delete it.
- **`rawContract` holds the whole contract file.** With `data_contract_urn: id`, each
  `schema[]` entry's contract stores all of the file, not only its own entry, so anyone who
  can view one of those contracts in DataHub can read the full file. Keep secrets out of
  contract files: only `user:password@` in URLs is redacted. If the file would make the
  aspect too large, only `rawContract` is left out, with a warning; the data contract is
  still written.
- **Physical binding is derived from the contract itself.** The spec requires
  `servers[].type`; the source maps supported types (postgres, mysql, snowflake, bigquery,
  redshift, databricks, sqlserver, trino, glue, iceberg) to DataHub platforms and composes fully-qualified
  dataset names from the server's own fields (e.g. `database.schema.table`). Use
  `server_overrides` to refine `env` / `platform_instance` (for every contract, or for one
  with `contract: <id>`, so one server name can be DEV in one contract and PROD in another;
  overrides whose `contract` matches no contract read in the run are reported),
  or `physical_urn_overrides`
  (keyed by contract id, then `schema[]` entry name) for explicit URNs. Binding sets the `logicalParent` link and, with `bind_to_physical_dataset`, where the
  assertions and contract go.
- **Derived physical URNs are verified by default.** With a DataHub graph available
  (datahub-rest sink), a derived URN that does not exist in DataHub is left unbound with a
  warning instead of creating a stub dataset (`verify_physical_urns_exist: false` opts out).
  With a file sink there is no graph, and links are emitted without verification.
- **Data product output ports are opt-in.** The contract-level `dataProduct` field is free
  text, so it is emitted only as the `odcs.dataProduct` custom property by default. Set
  `emit_data_product_association: true` to add the dataset each contract governs to that
  Data Product as an output port — matching ODPS, where a product lists its contracts under
  `outputPorts`. The product must already exist, resolved by id or by display name; the
  association is an additive patch that never clears assets added by hand or by another
  source.
- **Domain assignment is opt-in.** The contract-level `domain` field is emitted only as the
  `odcs.domain` custom property by default. Set `emit_domain_association: true` to set that
  DataHub Domain on the contract's logical `odcs` datasets, resolved by id or by name and
  created when missing (`verify_domain_exists: true` reports it instead). The contract then
  owns that domain: removing `domain` from a contract clears it, including one set by hand.
- **Logical Models are in private beta.** The logical `odcs` datasets this source emits —
  and the assertions attached to them — render in the UI only when `LOGICAL_MODELS_ENABLED`
  is enabled (off by default). The metadata is ingested either way. The recommended workflow
  is: ingest the physical platform source (postgres / snowflake / …), ingest ODCS, and
  enable `LOGICAL_MODELS_ENABLED` to see the logical models, their assertions, and their
  physical links.
- Files are loaded leniently by default (`strict_validation: false`) so that contracts with
  extra or non-conformant fields are accepted with warnings. Spec-valid sections the source
  does not read (pricing, relationships, …) are summarized once per file as an
  info (`report.spec_fields_ignored`), together with fields the source reads but does not map;
  genuinely unknown fields warn individually. See [Limitations](#limitations) for the full
  list and the other lossy mappings that are reported. Set `strict_validation: true` to fail on
  JSON Schema violations — recommended for multi-tenant or untrusted directories.
- **Stale-metadata removal uses standard stateful ingestion.** Enable it via the
  `stateful_ingestion` block (server-side checkpoints; requires a DataHub graph). When you
  remove a `schema[]` entry from a contract file, the corresponding logical `odcs` Dataset
  and Assertion URNs are marked removed on the next run. Physical datasets and their
  `logicalParent` links are **never** marked removed — those are owned by their
  platform-of-record source. The `fail_safe_threshold` guard (default 75%) blocks mass
  deletions caused by config or naming changes.
- Symlinks are not followed by default (`follow_symlinks: false`). If your directory layout
  organises contracts using symlinks, set `follow_symlinks: true` deliberately. The default
  is conservative because following symlinks in a shared directory can disclose files
  outside the configured root.
- Files larger than `max_input_file_bytes` (default 5 MB) are skipped with a warning before
  parsing.
- **Contracts can live in object stores, over HTTP, or in a Git repository.** In addition to
  local paths, `path` accepts `s3://` / `gs://` object-store URIs (single file or glob),
  `http(s)://` URLs to a single file, and any mix of these in a list. S3 URIs require an
  `aws_connection` block and GCS URIs a `gcs_connection` block (both validated up front).
  For authenticated `http(s)://` URLs, set an `http_connection` block with either a bearer
  `token` or basic-auth `username`/`password` (the two are mutually exclusive), plus an
  optional `verify_ssl: false` toggle for trusted hosts with self-signed certificates
  (disabling it emits a warning). Public URLs need no `http_connection`.
  Set `git_info` to shallow-clone a repository (using an SSH deploy key) and
  scan it; each non-URI `path` entry is then resolved relative to the checkout (e.g.
  `path: contracts/` or `path: '**/*.odcs.yaml'`). Install the extra dependencies with
  `pip install 'acryl-datahub[odcs]'`.
