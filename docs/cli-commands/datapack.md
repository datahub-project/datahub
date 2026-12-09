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
- `--dry-run` - Validate the pack without writing. Exits with an error if the load would stop at its pre-flight check. See [Dry run](#dry-run).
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
4. **Cloud-only files** - When the index lists `cloud_files`, reads the server kind from its `/config` endpoint and skips those files with one line each unless the server is DataHub Cloud. See [Packs for DataHub Cloud and open source](#packs-for-datahub-cloud-and-open-source).
5. **Schema fetch** - Queries the server's entity registry once for the schema downshift
6. **Pre-flight check** - Reads each file once, before anything is written. Leaving out the records the schema downshift drops, it stops the load when a record references an entity type the server does not register, or when the CLI cannot parse a record (for example an enum value this CLI does not know). The error names the file, record index, entity URN and aspect of each such record. It also keeps the structured property definitions, and warns about URN references that are neither defined anywhere in the pack nor present on the server; each URN missing from the pack is looked up on the server, one request per URN.
7. **Load tracking** - Records the run ID and server as `in_progress` once the pre-flight passes and before the first write, so a load that fails partway can still be unloaded. A load stopped by the pre-flight writes nothing and leaves any earlier record of the pack unchanged.
8. **Structured properties** - Creates the pack's structured property definitions that are not on the server yet, renaming any whose search field survives an earlier delete (see [Reloading Structured Properties](#reloading-structured-properties)). Skipped for a pack without structured properties.
9. Then, for each file in order:

   - **Schema downshift** - Filters out records whose entity type or aspect the server does not register, with a count per type and aspect (see [Schema Downshift](#schema-downshift))
   - **System metadata cleanup** - Removes server bookkeeping left over from an export (see [System Metadata](#system-metadata))
   - **Structured property renames** - Points the file's references at renamed structured properties
   - **Time-shifting** - Rebases timestamps so the data appears fresh
   - **Certification attribution** - When the CLI's token names its user, sets the actor of certification stamps to that user, because the server rejects certifications attributed to anyone else
   - **Ingestion** - Runs the file through the standard ingestion pipeline. MCP records are sent as written, not parsed into this CLI's model classes, so fields and aspects the CLI does not define reach the server (see [Records are sent as written](#records-are-sent-as-written)). If the server rejects records, the loader lists each distinct server error once, with the number of records the sink reported for it (see [Server rejections](#server-rejections)).

   The rewritten copy of a file is written to a temporary directory and deleted after its ingestion.

10. **Load tracking** - Marks the run `complete`, or `failed` if any step raised, with any structured property renames

#### Dry run

`datahub datapack load NAME --dry-run` checks the pack without writing to DataHub. It still downloads the pack into the local cache.

- Lists the Cloud-only files that would be skipped on this server. When the server is unreachable, its kind is unknown and they are reported as skipped.
- Names the target server's kind in one line (`Target server: DataHub Cloud (<url>).`, open source or unknown) when the pack has Cloud-only files or records the server would drop. A load prints the same line.
- Parses each file and reports record and entity counts per file, for MCP and MCE (`proposedSnapshot`) records. A file that is not valid JSON fails the dry run.
- Reports how many records the schema downshift would drop, per aspect and per entity type the server does not register.
- Runs the pre-flight check of a load and lists, per file, the records that reference an entity type the server does not register and the records this CLI cannot parse, with record index, entity URN, aspect and reason. If there are any, the dry run exits with an error, because the load would stop before writing anything.
- Counts the records that carry fields this CLI does not model, with the first field path; they are sent as written.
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

| Option                                        | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `--urn` / `--urn-file`                        | Export these URNs only (repeatable / one per line). Cannot be combined with the search filters.                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `--urn-pattern`                               | Regex; keep only URNs it matches. Applied while enumerating.                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `--entity-type`                               | Entity types to enumerate (repeatable). Default: every type the server registers that this CLI models, except the excluded types below. Types the CLI does not model (newer than the CLI, or DataHub Cloud only) are listed and left out; name them here, with `--include-unmodeled-aspects`, to export them.                                                                                                                                                                                                                        |
| `--platform`, `--env`                         | Search filters applied to each entity type.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `--query`                                     | Search query; matches indexed text, so it can miss entities. Prefer `--urn-pattern` to scope a pack.                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `--include-timeseries`                        | Also export timeseries aspects (profiles, operations, usage, assertion runs).                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `--timeseries-limit`                          | Latest values kept per entity and timeseries aspect (default 10).                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `--cloud-entity-type`                         | Entity type only DataHub Cloud registers (repeatable). Its records, every record that references one (including a structured property that lists it among its entity types), and every record that references an entity left only in the Cloud files, go to the `05-cloud*.json` files, which the index lists under `cloud_files`. A custom platform, lifecycle stage, structured property or ownership type moves with all of its records. See [Packs for DataHub Cloud and open source](#packs-for-datahub-cloud-and-open-source). |
| `--include-unmodeled-aspects`                 | Also export every aspect this CLI's model does not define, as the server returns it, including aspects the server computes itself and per-user or per-group settings. Off by default, because the sensitive-aspect list only names aspects the CLI knows. Combine it with `--exclude-aspect` for anything that should not ship. Fields the model lacks inside known aspects are always kept.                                                                                                                                         |
| `--exclude-aspect`                            | Aspect never to export (repeatable). Applies to regular and timeseries aspects and wins over every other option; the summary lists what it left out.                                                                                                                                                                                                                                                                                                                                                                                 |
| `--replace-actor`                             | `FROM=TO`: write actor URN `TO` wherever an exported audit stamp (`{time, actor}`) names `FROM` as its `actor` or `impersonator` (repeatable), for stamps the server fills with the writing user.                                                                                                                                                                                                                                                                                                                                    |
| `--time-shift-path`                           | `aspectName:dotted.path` of an epoch-millisecond field the loader's built-in rules do not move (repeatable). Written to `index.json` as `time_shift_paths`; see [Time-Shifting](#time-shifting).                                                                                                                                                                                                                                                                                                                                     |
| `--pack-version`                              | `version` written to `index.json`. Default: a hash of the data files, so `load` re-downloads a changed export.                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `--output-dir`                                | Output directory (default `./<name>/`). Must be empty or not exist.                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `--force`                                     | Write into a non-empty output directory: this command's file names there are removed first, other files are kept and listed; leave them out when you upload the pack.                                                                                                                                                                                                                                                                                                                                                                |
| `--allow-partial`                             | Write the pack even when some entities could not be enumerated or exported. Failing to resolve the entity types to export still stops the command. Without it the command exits with an error and writes nothing. A partial pack has `"partial": true` in `index.json`, and `datapack load` warns that it is incomplete.                                                                                                                                                                                                             |
| `--yes`                                       | Skip the confirmation for an unfiltered export. The prompt lists the types that will be exported and the excluded ones.                                                                                                                                                                                                                                                                                                                                                                                                              |
| `--description`, `--tags`                     | Description and comma-separated tags for `registry-entry.json`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `--min-server-version`, `--min-cloud-version` | Minimum versions for `registry-entry.json`, as `MAJOR.MINOR.PATCH`. If neither is given, the source server's version is written to `min_server_version` (OSS) or `min_cloud_version` (Cloud).                                                                                                                                                                                                                                                                                                                                        |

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

Aspects are read as the server returns them (the raw `entitiesV2` and timeseries responses), not only as this CLI's model can represent them. An aspect the CLI models is written as its model serializes it, which is what packs have always contained, and any field the model does not define is added back from the server's value, so a pack exported from a server with a richer model keeps those fields. An aspect the CLI does not model at all is left out and listed in the summary, because the sensitive-aspect list can only name aspects the CLI knows; pass `--include-unmodeled-aspects` to export such aspects as returned, after checking they hold nothing sensitive. That flag exports every such aspect the server returns, including aspects it computes on its own (summaries, usage features) and per-user or per-group settings, so name each one that should not ship with `--exclude-aspect`. Timeseries values keep unmodeled fields too; timeseries aspects the CLI does not model are not read.

A record of an aspect the CLI does model, but whose value its model cannot hold (for example an enum value only a newer server defines), is exported as the server returned it and listed in the summary. It goes to the matching Cloud-only file (`05-cloud-prerequisites.json`, `05-cloud-definitions.json` or `05-cloud.json`, as in the table below), listed under `cloud_files`, even without `--cloud-entity-type`: the loader's pre-flight stops a base file that holds a record it cannot parse, but sends such a record in a Cloud-only file and lets the server decide. Open-source DataHub skips that file and still loads the base files; a pack with only Cloud-only files fails there without writing anything. When the source is not DataHub Cloud, `publish` warns as well: open-source targets will not load those records, so upgrade the CLI to the source server's version and export again to keep them in the base files.

Records omit `systemMetadata` and the server-generated key aspect (kept only when it is an entity's sole aspect). Server-maintained aspects such as `browsePathsV2` are exported as read, because the server does not regenerate them identically (ingestion-provided paths include containers).

### Pack layout

| File                          | Contents                                                                                                                                                               |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `index.json`                  | `version`, `reference_timestamp`, the file list and, with `--time-shift-path`, `time_shift_paths`.                                                                     |
| `01-prerequisites.json`       | Waited. Custom platforms and lifecycle stages. Structured property definitions must name existing platforms, and an entity's lifecycle stage must exist.               |
| `02-definitions.json`         | Waited. Structured property definitions and ownership types. The server rejects a structured property value whose definition does not exist yet.                       |
| `03-data.json`                | Every other entity: tags, glossary, domains, users, groups, business attributes and forms first (parents before children), then the rest by type and URN.              |
| `04-timeseries.json`          | Only with `--include-timeseries`, oldest values first.                                                                                                                 |
| `05-cloud-prerequisites.json` | Cloud-only custom platforms and lifecycle stages. Waited, listed first under `cloud_files`.                                                                            |
| `05-cloud-definitions.json`   | Cloud-only structured property definitions and ownership types. Waited, listed under `cloud_files` after the prerequisites.                                            |
| `05-cloud.json`               | Every other Cloud-only record: the Cloud-only entity types first, then the rest as in `03-data.json`, then timeseries values. Waited, listed last under `cloud_files`. |
| `registry-entry.json`         | An entry for `metadata-ingestion/src/datahub/cli/datapack/resources/registry.json`; replace the `url` placeholder after uploading the files.                           |

The `05-cloud*.json` files exist only with `--cloud-entity-type`, or when a record holds a value this CLI's model cannot hold, and load only on DataHub Cloud, after every other file and in the order `cloud_files` lists them. Files with no records are left out; the others keep their names. "Waited" files have `wait_for_completion`, so the loader finishes writing them before it starts the next file. Within a file the order is deterministic: exporting the same metadata again writes the same records in the same order. The files are byte-identical only when the exported data carries its own timestamps (otherwise `reference_timestamp` is the export time) and, with `--include-timeseries`, no new timeseries values arrived in between.

`reference_timestamp` is the newest timestamp the loader time-shifts, or the export time if the data has none. If that newest timestamp is within 24 hours of the export, usually because the server stamped an aspect when it was written, the command warns and names the entity, aspect and field, so you can load with `--reference-timestamp` or re-export with `--exclude-aspect`. It also warns when that timestamp is more than 24 hours after the export (a skewed source clock or a bad `--time-shift-path` field), since a load before that time would move the pack into the past. The command lists referenced URNs that are not in the export (actors in audit stamps and attributions are not counted). The built-in roles (Admin, Editor, Reader) always count as present, because every server bootstraps them; other referenced roles are listed as missing. `registry-entry.json` has no `sha256`, because a checksum of `index.json` would not cover the data files.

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

Each entry in `files` can be a plain string (filename) or an object with `path` and optional `wait_for_completion`. An optional `cloud_files` list, in the same format, names files that load only on DataHub Cloud; see the next section. A file may be listed only once.

### Packs for DataHub Cloud and open source

One pack can carry content that only DataHub Cloud accepts and still load cleanly on open-source DataHub:

```json
{
  "files": [
    { "path": "02-definitions.json", "wait_for_completion": true },
    { "path": "03-data.json" }
  ],
  "cloud_files": [{ "path": "05-cloud.json", "wait_for_completion": true }]
}
```

The files in `cloud_files` load after every file in `files`, in their listed order, and only when the server is DataHub Cloud (its `/config` endpoint reports a server environment other than open source). On open-source DataHub, or when the CLI cannot read the server config, each is skipped with one line, and the base pack loads alone. The CLI reads the server kind only for packs that list `cloud_files`. A pack with only Cloud files fails on open source without writing anything.

The Cloud files are a separate list, not a flag on a `files` entry, because CLIs released before this list existed read only `files` and ignore keys they do not know inside an entry: such a CLI would load a flagged file on open source and fail. With a separate list, every combination either loads the right files or loads the base pack cleanly:

| CLI          | Open-source server                 | DataHub Cloud                                   |
| ------------ | ---------------------------------- | ----------------------------------------------- |
| This version | Base pack; Cloud files skipped     | Base pack, then the Cloud files                 |
| Older        | Base pack (`cloud_files` not read) | Base pack only; the Cloud content is not loaded |

What goes where:

| Content                                                               | On open source                                                                                                                                            | Put it in     |
| --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| An aspect only Cloud registers, on an entity type both register       | Dropped by the schema downshift, with a count                                                                                                             | Any file      |
| A field only Cloud defines, inside an aspect both register            | Sent as written; open-source GMS ignores fields its model does not define                                                                                 | Any file      |
| An entity type only Cloud registers                                   | Dropped by the schema downshift, with a count; with an older CLI, rejected by the server and the load fails                                               | `cloud_files` |
| A record that references a URN of an entity type only Cloud registers | Stops this CLI's load before anything is written; with an older CLI, rejected with the other records sent in the same request                             | `cloud_files` |
| An enum value this CLI does not know                                  | In a base file: stops the load before anything is written, on any server. In a Cloud-only file: sent as written with a warning, and DataHub Cloud decides | `cloud_files` |

`datahub datapack publish --cloud-entity-type TYPE` produces this layout from a DataHub Cloud instance. The command cannot tell which entity types open-source DataHub lacks, so name each one. Records of an aspect only Cloud registers stay in the base files, where the schema downshift handles them. A record holding a value this CLI's model cannot hold, such as an enum value only Cloud defines, goes to the Cloud-only file; fields only Cloud defines are exported as read.

### Pre-flight check

Before the first write, the loader checks every file that will load:

- **Entity types**: a record whose entity type the server does not register is dropped with a count per type, like an aspect the server does not register. GMS would reject it, and with it the other records of the same request.
- **References to entity types the server lacks**: a kept record that contains a URN of an entity type the server does not register stops the load. GMS rejects an aspect whose URN field names an unregistered entity type, together with the other records sent in the same request, so such a load would end half-written. Every standalone URN string in the aspect counts, including free-text fields, because the CLI cannot tell typed URN fields from text without the server's full schema. Records dropped by the schema downshift are not checked. Move such a record to a file in `cloud_files`.
- **Records the CLI cannot parse**: the pre-flight parses a copy of each MCP record into this CLI's model, as a validation only. If that fails in a base file, the load stops: the server might reject the record partway through the load, and the base files must load on every server. The usual cause is an enum value this CLI does not define; the message names the field and value. Using a newer CLI, or fixing the record, resolves it. In a file listed under `cloud_files`, such a record is sent as written with a warning naming it: those files target DataHub Cloud's richer model and load after the whole base pack, so a rejection there leaves the base pack complete and the load recorded as `failed`.
- **Fields this CLI does not model**: a record whose copy parses but loses fields in the process is fine. It is sent as written, and the pre-flight prints how many such records each file has.

The check reads only the server's entity registry, which does not describe every field, so it cannot catch an enum value that this CLI knows but an older server does not. The server rejects such a record at load time.

### Records are sent as written

The loader passes each MCP record's aspect to the server as the JSON the pack holds, with the file source's `parse_aspects: false`, instead of parsing it into this CLI's model classes and serializing it again. A field or aspect this CLI version does not define is therefore not lost on the way. The server decides: open-source GMS ignores fields its model does not define, and rejects unknown enum values. The rewrites the loader makes (schema downshift, system metadata cleanup, structured property renames, time shift, certification attribution) work on the JSON and keep every other field; the pipeline still stamps each record with the load's run ID. MCE (`proposedSnapshot`) records, such as the `bootstrap` pack, are still parsed into the model, because the file source has no raw form for them, and converted to MCPs; the load reports the file source's deprecation warning for them.

### Server rejections

The REST sink sends records in batches of up to 100, split into one request per entity type and sent in turn. When the server rejects a request, the batch stops: requests sent before it were written, the rejected request and the rest of the batch were not. The sink then reports every record of the batch as failed, so the pipeline summary names many records that have nothing to do with the error. After the summary, the loader prints each distinct server error once, with the number of records reported for it and, when the message names it, the rejected URN or the unregistered entity type. The load stops at that file, is recorded as `failed`, and `datahub datapack unload` removes what was written.

### Records stored but not yet searchable

For a file with `wait_for_completion`, the loader waits until the server confirms each record in its primary store and its search index. Some servers report a search-index error for a record that is stored but whose search document is not visible yet; the CLI waits that out for up to 30 seconds. If the server still has not confirmed the search index, but the primary store holds every reported record, the loader reads each record of the file back and continues with a warning when all of them are stored with the values the pack sent (it retries for up to 60 seconds). Timeseries values and MCE snapshots cannot be read back one by one, so a file with such records still fails in that case, as does any record the server did not store.

### Schema Downshift

When loading a pack, the CLI queries the server's entity registry (`/openapi/v1/registry/models/entity/specifications`) to discover which `(entityType, aspectName)` pairs are supported. MCPs whose entity type or aspect the server does not register are filtered out, with a count per entity type and per aspect. This lets aspects that only DataHub Cloud registers stay in the base files of a pack. MCE (`proposedSnapshot`) records are not filtered. If the registry cannot be read, nothing is filtered and the reference check against entity types is skipped.

### Time-Shifting

Each pack has a `reference_timestamp` indicating when it was captured (set to the max timestamp in the data so the newest data appears as "just now" after shifting). During load, timestamps are shifted by `now - reference_timestamp` so the data appears fresh. Use `--as-of` to anchor to a different time, or `--no-time-shift` to keep original timestamps.

These epoch-millisecond fields move:

- Any `lastObserved`, `timestampMillis` or `lastUpdatedTimestamp`, and any `time` next to an `actor` (audit stamps).
- A list of instants named per aspect, so the same field name can mean different things in different aspects. It includes the `assertionRunSummary` last passed, failed, errored and initialized times, which then stay in line with the shifted `assertionRunEvent` values. It also covers incident start and summary times, the incident external link `lastSyncTimeMillis`, `decommissionTime`, chart and dashboard `lastRefreshed`, usage `lastViewedAt` and `lastExecutedAt`, the usage features `lastOperationTimestampMs`, partition summary times, post times, the ML model `date`, the `createdAt` times on ML model groups, deployments, hyperparameters, metrics and training runs, `created.time` and `lastModified.time` without an actor on dataset, container, data flow, data job and ML model properties, and `partitionSpec.timePartition.startTimeMillis` on timeseries aspects and on aspects the CLI does not know. The full list is `ASPECT_TIMESTAMP_PATHS` in `time_shift.py`.

Everything else keeps its value. This covers durations and offsets (`durationMillis`, `windowStartOffsetMs`), counts, values in seconds, date strings, and timestamps written as strings in `customProperties` or structured property values. `datapack publish` uses the same rules to derive a pack's `reference_timestamp`, except that `decommissionTime` does not count: it is a planned date, usually in the future, so it moves with the pack but never sets the reference.

A pack can declare more timestamp fields in its index, for fields the built-in list does not know, as a top-level `time_shift_paths` object: aspect name to a list of dotted paths inside that aspect's payload, with the same grammar as `ASPECT_TIMESTAMP_PATHS` (field names joined by dots; list levels are skipped, so `items.createdAt` matches `createdAt` in every element of `items`):

```json
{ "time_shift_paths": { "exampleAspect": ["result.example.createdAt"] } }
```

The loader moves these in addition to its own rules, and `datapack publish --time-shift-path exampleAspect:result.example.createdAt` writes them and counts them when it derives `reference_timestamp`. Entries that are not an aspect name with a list of such paths are ignored with a warning in the load and the dry run. Inside MCE (`proposedSnapshot`) records they apply only to aspects that already have built-in paths, because the loader finds an MCE aspect's name through that table; MCP records are not limited this way. Older CLIs ignore the key.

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
