# datahub datapack

> **Experimental**: This command is under active development. Command surface and behavior may change in future releases.

The `datapack` command manages curated collections of metadata (data packs) that can be loaded into DataHub for demos, testing, or bootstrapping new instances. Data packs contain pre-built MCPs (Metadata Change Proposals) with datasets, dashboards, lineage, ownership, glossary terms, and more.

## Quick Start

```shell
# List available data packs
datahub datapack list

# Load the showcase-ecommerce pack (rich demo with 1000+ entities)
datahub datapack load showcase-ecommerce

# Remove it when done
datahub datapack unload showcase-ecommerce
```

## Commands

### list

List all available data packs from the registry.

```shell
datahub datapack list [--tag TAG] [--format table|json]
```

**Options:**

- `--tag` - Filter packs by tag (e.g., `demo`, `snowflake`, `lineage`)
- `--format` - Output format: `table` (default) or `json`

**Example:**

```shell
datahub datapack list --tag demo

# Name            Description                                Size     Trust     Tags
# bootstrap       Default DataHub bootstrap data...          ~100 KB  verified  demo, bootstrap
# showcase-ecommerce        Rich demo dataset with 1049 entities...    ~2.7 MB  verified  demo, rich, snowflake, ...

```

### info

Show detailed information about a specific data pack.

```shell
datahub datapack info NAME
```

**Example:**

```shell
datahub datapack info showcase-ecommerce

# Name:            showcase-ecommerce
# Description:     Rich demo dataset with 1049 entities...
# URL:             https://raw.githubusercontent.com/datahub-project/static-assets/...
# Size:            ~2.7 MB
# Trust:           verified
# Tags:            demo, rich, snowflake, looker, powerbi, tableau, lineage, governance
# Reference time:  2025-07-08T16:15:42.552000+00:00
# Cached:          yes
# Loaded:          yes (run_id=datapack-showcase-ecommerce-..., at 2026-03-22T..., status=complete)
```

### load

Download and load a data pack into DataHub.

```shell
datahub datapack load NAME [OPTIONS]
```

**Options:**

- `--url URL` - Load from an arbitrary URL instead of the registry. Supports `http://`, `https://`, and `file://` schemes.
- `--dry-run` - Validate the pack without writing. See [Dry run](#dry-run).
- `--no-cache` - Force re-download even if the pack is cached.
- `--force` - Override server version compatibility checks.
- `--as-of DATETIME` - Set the target time for time-shifting (default: current time). Useful for making historical data appear fresh.
- `--no-time-shift` - Load with original timestamps (skip time-shifting).
- `--reference-timestamp MILLIS` - Epoch milliseconds the pack was captured at (a positive integer). Overrides the registry and index value used as the time-shift anchor. Has no effect with `--no-time-shift`.
- `--trust-community` - Allow loading community-contributed packs.
- `--trust-custom` - Allow loading from unverified URLs.
- `--no-rename-colliding-properties` - Fail instead of loading a structured property under a new URN when its search field survives an earlier delete. See [Reloading Structured Properties](#reloading-structured-properties).

**What happens during load:**

1. **Registry lookup** - Resolves the pack name to a URL
2. **Trust and version checks** - Checks the pack's trust tier and the server's minimum version
3. **Download & cache** - Downloads the pack files (cached in `~/.datahub/datapack-cache/`)
4. **Load tracking** - Records the run ID and server as `in_progress` before ingestion starts, so a load that fails partway can still be unloaded
5. **Referential integrity check** - Warns about URN references that are neither defined anywhere in the pack nor present on the server. Each file is read once and only its URNs and structured property definitions are kept; each URN missing from the pack is then looked up on the server, one request per URN.
6. **Schema fetch** - Queries the server's entity registry once for the schema downshift
7. **Structured properties** - Creates the pack's structured property definitions that are not on the server yet, renaming any whose search field survives an earlier delete (see [Reloading Structured Properties](#reloading-structured-properties)). Skipped for a pack without structured properties.
8. Then, for each file in order:

   - **Schema downshift** - Filters out aspects the server does not support (prevents errors from Cloud-only features on OSS)
   - **System metadata cleanup** - Removes server bookkeeping left over from an export (see [System Metadata](#system-metadata))
   - **Structured property renames** - Points the file's references at renamed structured properties
   - **Time-shifting** - Rebases timestamps so the data appears fresh
   - **Certification attribution** - When the CLI's token names its user, sets the actor of certification stamps to that user, because the server rejects certifications attributed to anyone else
   - **Ingestion** - Runs the file through the standard ingestion pipeline

   The rewritten copy of a file is written to a temporary directory and deleted after its ingestion.

9. **Load tracking** - Marks the run `complete`, or `failed` if any step raised, with any structured property renames

#### Dry run

`datahub datapack load NAME --dry-run` checks the pack without writing to DataHub. It still downloads the pack into the local cache.

- Parses each file and reports record and entity counts per file, for MCP and MCE (`proposedSnapshot`) records. A file that is not valid JSON fails the dry run.
- Reports how many records the schema downshift would drop, per entity type and aspect.
- Reports how many records carry system metadata that would be removed.
- Checks URN references across the whole pack, and against the server when it is reachable.
- Reports which structured properties would be loaded under a new URN, using reads only: a copy left by an earlier load, or a property removed from the server earlier. Whether a property's search field survives a hard delete can only be learned by writing, so such a property is not reported.
- Reports the time-shift delta that would be applied.

If DataHub is unreachable, the server checks are skipped with a note and the local checks still run. No load record is created.

**Examples:**

```shell
# Load the showcase-ecommerce pack
datahub datapack load showcase-ecommerce

# Load from a local file
datahub datapack load my-data --url file:///path/to/data.json --trust-custom

# Load with timestamps anchored to a specific date
datahub datapack load showcase-ecommerce --as-of 2025-06-15

# Preview without loading
datahub datapack load showcase-ecommerce --dry-run
```

### unload

Remove all entities that were loaded by a data pack.

```shell
datahub datapack unload NAME [--hard] [--dry-run]
```

Uses the ingestion rollback infrastructure to revert the load. Only works for packs loaded via `datahub datapack load`.

A load that failed partway is recorded as `failed` and can be unloaded the same way.

Loading a pack again into a server it is already recorded for (complete, failed or soft-unloaded) reuses that load's run ID, so a single rollback removes both loads. A separate run ID would not work: when DataHub receives an aspect identical to the stored one, it stamps the stored row with the new run ID but does not update the index that rollback searches, so neither run's rollback would remove that row, and the entity would not be removed because its key still carries the first run ID.

A soft unload keeps the runs in the record as `soft_unloaded`. The soft-deleted entities still carry the run ID, so a later `unload --hard` removes them, and loading the pack again writes under the same run ID, so a later unload still removes everything. Loading again does not undelete an entity unless the pack itself sets its `status` aspect; the others stay soft-deleted. To start over, run `unload --hard` before loading again. A hard unload removes the runs from the record. If the record holds several runs for the server (written by concurrent loads or by earlier CLI versions), unload rolls back every one, newest first; rows re-stamped by a later run with unchanged content can then remain, so check the result and delete what is left if needed.

Each run is recorded with the server it loaded into. Unload only rolls back the runs recorded for the server the CLI is connected to, and lists any runs of other servers it skipped; they stay in the record so they can be unloaded from that server later. Unload warns when a run is still recorded as `in_progress`. If a rollback fails, the command exits with an error and the runs not yet rolled back stay recorded, so running unload again retries them.

Load records written by this version are not readable by older CLI versions, which report that the pack has no load record.

**Options:**

- `--hard` - Hard-delete entities (irreversible). Default is soft-delete; run `unload --hard` later to remove the soft-deleted entities.
- `--dry-run` - Show what would be deleted without deleting.

**Example:**

```shell
# Soft-delete (reversible)
datahub datapack unload showcase-ecommerce

# Hard-delete (irreversible)
datahub datapack unload showcase-ecommerce --hard
```

## Creating a pack from a live instance

`datahub datapack publish` (hidden, experimental) exports entities from the instance your CLI points at into a pack that `datahub datapack load` can replay on an empty instance of the same or a newer version.

```shell
# Name the instance with --profile on every command, so publish reads the
# source and load writes the target you mean.
# Everything whose URN contains "mypack." (recommended: namespace your pack's ids)
datahub --profile source datapack publish mypack --urn-pattern 'mypack\.' --include-timeseries --output-dir ./mypack

# Explicit URNs, no search involved
datahub --profile source datapack publish mypack --urn urn:li:tag:mypack.pii --urn-file urns.txt

# Search filters
datahub --profile source datapack publish mypack --entity-type dataset --platform snowflake --env PROD

# Try it before publishing (the command prints this with the full path).
# Confirm the target first: datahub --profile test profile current --format json
datahub --profile test datapack load mypack --url "file://$PWD/mypack/index.json" --trust-custom --no-cache
```

| Option                                        | Description                                                                                                                                                                                                                                                                                                              |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `--urn` / `--urn-file`                        | Export these URNs only (repeatable / one per line). Cannot be combined with the search filters.                                                                                                                                                                                                                          |
| `--urn-pattern`                               | Regex; keep only URNs it matches. Applied while enumerating.                                                                                                                                                                                                                                                             |
| `--entity-type`                               | Entity types to enumerate (repeatable). Default: every type the server registers that this CLI models, except the excluded types below. Types the CLI does not model (newer than the CLI, or DataHub Cloud only) are listed and left out.                                                                                |
| `--platform`, `--env`                         | Search filters applied to each entity type.                                                                                                                                                                                                                                                                              |
| `--query`                                     | Search query; matches indexed text, so it can miss entities. Prefer `--urn-pattern` to scope a pack.                                                                                                                                                                                                                     |
| `--include-timeseries`                        | Also export timeseries aspects (profiles, operations, usage, assertion runs).                                                                                                                                                                                                                                            |
| `--timeseries-limit`                          | Latest values kept per entity and timeseries aspect (default 10).                                                                                                                                                                                                                                                        |
| `--pack-version`                              | `version` written to `index.json`. Default: a hash of the data files, so `load` re-downloads a changed export.                                                                                                                                                                                                           |
| `--output-dir`                                | Output directory (default `./<name>/`). Must be empty or not exist.                                                                                                                                                                                                                                                      |
| `--force`                                     | Write into a non-empty output directory: this command's file names there are removed first, other files are kept and listed; leave them out when you upload the pack.                                                                                                                                                    |
| `--allow-partial`                             | Write the pack even when some entities could not be enumerated or exported. Failing to resolve the entity types to export still stops the command. Without it the command exits with an error and writes nothing. A partial pack has `"partial": true` in `index.json`, and `datapack load` warns that it is incomplete. |
| `--yes`                                       | Skip the confirmation for an unfiltered export. The prompt lists the types that will be exported and the excluded ones.                                                                                                                                                                                                  |
| `--description`, `--tags`                     | Description and comma-separated tags for `registry-entry.json`.                                                                                                                                                                                                                                                          |
| `--min-server-version`, `--min-cloud-version` | Minimum versions for `registry-entry.json`, as `MAJOR.MINOR.PATCH`. If neither is given, the source server's version is written to `min_server_version` (OSS) or `min_cloud_version` (Cloud).                                                                                                                            |

The pack name must start with a letter or digit and contain only letters, digits, `.`, `_` and `-`.

### What is exported

Entities are enumerated through the OpenAPI search scroll, one entity type at a time. The scroll applies the server's default search flags and has no option to change them, so it does not find entities in a lifecycle stage hidden from search, non-latest versions of versioned entities, or restricted entities. Name such entities with `--urn` or `--urn-file`; those are read directly, not searched.

Types left out of the default enumeration. Name the type with `--entity-type`, or name its entities with `--urn` / `--urn-file`, to include them:

- Every `dataHub*` type: secrets, access tokens, connections, policies, roles, ingestion sources, execution requests, views, personas, page templates and other instance configuration.
- Instance configuration and state: `globalSettings`, `inviteToken`, `telemetry`, `searchTemplate`, `service` (MCP server URLs and custom headers), `platformResource` (connector and application state), `role` (access-management roles and their actors), `test` (metadata tests and their actions), `post` (announcements).
- `query` (SQL text can embed literals and credentials) and `dataProcessInstance` (run history); both can be very large.
- Catalogs the server builds or bootstraps: `dataType`, `entityType`, `dataPlatform`, `lifecycleStageType`. A custom platform or lifecycle stage that an exported entity references is added to the pack automatically, as is a referenced structured property definition (the server rejects a value whose definition is missing); bootstrapped ones are not.

These are skipped, and counted in the summary:

- Soft-deleted entities, and search hits for entities that no longer exist.
- Entities written only by the server's bootstrap (for example the built-in ownership types), unless named with `--urn`.
- `schemaField` entities that hold only what the server derives from their dataset (`status`, `schemaFieldAliases`). Field entities with their own metadata, such as documentation or structured properties, are exported.

These aspects are never exported, whatever the flags, because they carry credentials, per-user settings or privilege grants: `corpUserCredentials`, `corpUserSettings`, `roleMembership`, `slackUserInfo` and `icebergWarehouseInfo`. Users and groups themselves are exported. A user's `groupMembership` and `nativeGroupMembership` keep only groups that are in the pack; membership in any other group would join a same-named group on the target, along with its policies. The summary reports the dropped aspects and memberships.

Records omit `systemMetadata` and the server-generated key aspect (kept only when it is an entity's sole aspect). Server-maintained aspects such as `browsePathsV2` are exported as read, because the server does not regenerate them identically (ingestion-provided paths include containers).

### Pack layout

| File                    | Contents                                                                                                                                                  |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `index.json`            | `version`, `reference_timestamp` and the file list.                                                                                                       |
| `01-prerequisites.json` | Waited. Custom platforms and lifecycle stages. Structured property definitions must name existing platforms, and an entity's lifecycle stage must exist.  |
| `02-definitions.json`   | Waited. Structured property definitions and ownership types. The server rejects a structured property value whose definition does not exist yet.          |
| `03-data.json`          | Every other entity: tags, glossary, domains, users, groups, business attributes and forms first (parents before children), then the rest by type and URN. |
| `04-timeseries.json`    | Only with `--include-timeseries`, oldest values first.                                                                                                    |
| `registry-entry.json`   | An entry for `metadata-ingestion/src/datahub/cli/datapack/resources/registry.json`; replace the `url` placeholder after uploading the files.              |

Files with no records are left out; the others keep their names. "Waited" files have `wait_for_completion`, so the loader finishes writing them before it starts the next file. Within a file the order is deterministic: exporting the same metadata again writes the same records in the same order. The files are byte-identical only when the exported data carries its own timestamps (otherwise `reference_timestamp` is the export time) and, with `--include-timeseries`, no new timeseries values arrived in between.

`reference_timestamp` is the newest timestamp the loader time-shifts, or the export time if the data has none. The command lists referenced URNs that are not in the export (actors in audit stamps and attributions are not counted). `registry-entry.json` has no `sha256`, because a checksum of `index.json` would not cover the data files.

## Built-in Data Packs

| Pack                   | Description                                                                         | Entities | Platforms                                                       |
| ---------------------- | ----------------------------------------------------------------------------------- | -------- | --------------------------------------------------------------- |
| **bootstrap**          | Lightweight bootstrap data with basic datasets, dashboards, users, and tags         | ~50      | Kafka, Hive, HDFS                                               |
| **showcase-ecommerce** | Rich e-commerce demo with lineage, governance, glossary, domains, and data products | ~1,050   | Snowflake, Looker, PowerBI, Tableau, dbt, Spark, PostgreSQL, S3 |
| **search-quality**     | Cranfield datasets plus the longtail-ecommerce catalog for search regression        | ~4,800   | cranfield, long-tail, ecommerce                                 |

## Trust Model

Data packs have three trust tiers:

- **Verified** - Published by the DataHub project. Loads without prompting.
- **Community** - Third-party contributed packs in the registry. Requires `--trust-community`.
- **Custom** - Loaded via `--url` from an arbitrary source. Requires `--trust-custom`.

SHA256 checksums in the registry provide integrity verification for community packs. Verified packs from trusted origins (GitHub/datahub-project) skip checksum verification.

## Ingestion Source

Data packs can also be loaded via standard ingestion recipes using the `demo-data` source type:

```yaml
source:
  type: demo-data
  config:
    pack_name: "showcase-ecommerce"
    # OR: pack_url: "https://example.com/data.json"
    no_time_shift: false
    as_of: "2025-06-15T00:00:00Z"
    trust_community: false
    trust_custom: false
    no_cache: false
```

With no configuration, `demo-data` loads the `bootstrap` pack (backward compatible with existing recipes). Specify `pack_name` to load a different pack.

This is useful for scheduled or automated loading via `datahub ingest`.

## Technical Details

### Multi-File Index

Data packs can consist of multiple files, referenced by an `index.json`:

```json
{
  "files": [
    { "path": "01-definitions.json", "wait_for_completion": true },
    { "path": "02-data.json" }
  ]
}
```

Files are loaded sequentially via OpenAPI **`async_batch`** ingestion. When `wait_for_completion` is set, that file is emitted with **`async_wait`** so the loader blocks on OpenAPI trace completion before starting the next file. Other files use **`async`** (same batch sink, no trace wait). This ensures ordering dependencies are respected (e.g., structured property definitions must be persisted before assignments in a later file can reference them).

Each entry in `files` can be a plain string (filename) or an object with `path` and optional `wait_for_completion`.

### Schema Downshift

When loading a pack, the CLI queries the server's entity registry (`/openapi/v1/registry/models/entity/specifications`) to discover which `(entityType, aspectName)` pairs are supported. MCPs with unsupported aspects are automatically filtered out. This allows a single data pack to work across both DataHub Core and DataHub Cloud, with Cloud-only aspects gracefully skipped on Core.

### Time-Shifting

Each pack has a `reference_timestamp` indicating when it was captured (set to the max timestamp in the data so the newest data appears as "just now" after shifting). During load, timestamps are shifted by `now - reference_timestamp` so the data appears fresh. Use `--as-of` to anchor to a different time, or `--no-time-shift` to keep original timestamps.

These epoch-millisecond fields move:

- Any `lastObserved`, `timestampMillis` or `lastUpdatedTimestamp`, and any `time` next to an `actor` (audit stamps).
- A list of instants named per aspect, so the same field name can mean different things in different aspects. It includes the `assertionRunSummary` last passed, failed, errored and initialized times, which then stay in line with the shifted `assertionRunEvent` values. It also covers incident start and summary times, the incident external link `lastSyncTimeMillis`, `decommissionTime`, chart and dashboard `lastRefreshed`, usage `lastViewedAt` and `lastExecutedAt`, the usage features `lastOperationTimestampMs`, partition summary times, post times, the ML model `date`, the `createdAt` times on ML model groups, deployments, hyperparameters, metrics and training runs, `created.time` and `lastModified.time` without an actor on dataset, container, data flow, data job and ML model properties, and `partitionSpec.timePartition.startTimeMillis` on timeseries aspects and on aspects the CLI does not know. The full list is `ASPECT_TIMESTAMP_PATHS` in `time_shift.py`.

Everything else keeps its value. This covers durations and offsets (`durationMillis`, `windowStartOffsetMs`), counts, values in seconds, date strings, and timestamps written as strings in `customProperties` or structured property values. `datapack publish` uses the same rules to derive a pack's `reference_timestamp`, except that `decommissionTime` does not count: it is a planned date, usually in the future, so it moves with the pack but never sets the reference.

An `index.json` may carry a top-level `reference_timestamp` (epoch milliseconds). It is used when the registry entry has none, so packs loaded with `--url` shift too. Precedence: `--reference-timestamp`, then the registry value, then the index value; the registry wins over the index so official packs shift exactly as before. An index value that is not a positive integer is ignored with a warning. If `--as-of` is given but no reference timestamp is available, a warning is printed. Aspects stored as JSON strings (`aspect.value` with `contentType: application/json`) are shifted as well.

### System Metadata

Server bookkeeping in each record's `systemMetadata` (run IDs, versions, telemetry trace IDs) is removed before ingestion, so identifiers left over from an export cannot break `wait_for_completion` checks. `lastObserved` and other properties, such as `sampleData`, are kept.

### Reloading Structured Properties

A search index cannot drop a field. When a structured property is deleted, for example by `datahub datapack unload` (soft or `--hard`), its field stays in the entity-index mapping, and DataHub rejects creating a property with that field again until the entity indices are rebuilt. A soft-deleted property cannot be loaded over at all, because DataHub rejects every write to its definition; the loader loads it under a new URN as described below, or fails with `--no-rename-colliding-properties`.

The loader creates every structured property definition of the pack that is not on the server yet before ingesting the files, with the load's run ID, so `unload` removes it. When DataHub rejects one because its search field already exists, the loader renames it only if that field is left over from a deleted property:

- No other property on the server, and no other property in the pack, uses that field. Qualified names that differ only by `.` and `_`, such as `a.b` and `a_b`, share a field; that is a real naming conflict, and the load fails and names the other property.
- A rejection because the server could not check its mapping ("Unable to verify ...") is not a reason to rename; ingestion handles the property as usual.

The property is then created as `<id>_reload<N>`, with qualified name `<qualified name>_reload<N>` and the same display name, and the pack's references are rewritten to it. The loader prints one line per renamed property. `datahub datapack info NAME` lists the renames of each recorded run, with the server it loaded into.

The numbering is deterministic, so any later load of the pack, from any machine or caller (including the `demo-data` source and `datahub docker ingest-sample-data`), finds a renamed copy on the server and reuses it instead of creating another one. A copy that was itself unloaded is skipped and the next number is used.

Rewritten references are exact matches only: string values and map keys equal to the property URN, the URN as a whole component of another URN (`(...,<urn>,...)`), JSON-string aspects, and search filter fields `structuredProperties.<id>` and the versioned `structuredProperties._versioned.<name>.<version>.<type>` (each also with a subfield such as `.keyword`, `.delimited` or `.ngram`), such as those in views. Not rewritten: free text such as descriptions and documentation, JSON embedded in other string fields, and references to the property from outside the pack.

Costs:

- After a rename, the property's URN and qualified name differ from the pack's, so anything outside the pack that references the original URN does not see the loaded values.
- Each unload and reload cycle leaves one unused field per renamed property in the search index until the next reindex.
- Detection relies on search to list the live structured properties. A property created moments earlier may not be listed yet, so a real conflict with it can be renamed instead of failing.

To keep the original URNs, unload the pack, rebuild the entity indices with the SystemUpdate job (reindex), and load again. To fail instead of renaming, pass `--no-rename-colliding-properties`, or set `rename_colliding_properties: false` in a `demo-data` recipe.

### Caching

- **Pack files**: Cached in `~/.datahub/datapack-cache/` by URL hash
- **Registry**: Cached in `~/.datahub/datapack-registry-cache.json` with 1-hour TTL
- **Schema**: Cached in `~/.datahub/openapi_schema_cache/` by server URL + commit hash

Use `--no-cache` on load to force re-download.
