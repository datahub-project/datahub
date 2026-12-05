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

**What happens during load:**

1. **Registry lookup** - Resolves the pack name to a URL
2. **Trust and version checks** - Checks the pack's trust tier and the server's minimum version
3. **Download & cache** - Downloads the pack files (cached in `~/.datahub/datapack-cache/`)
4. **Load tracking** - Records the run ID and server as `in_progress` before ingestion starts, so a load that fails partway can still be unloaded
5. **Referential integrity check** - Warns about URN references that are neither defined anywhere in the pack nor present on the server. Each file is read once and only its URNs are kept; each URN missing from the pack is then looked up on the server, one request per URN.
6. **Schema fetch** - Queries the server's entity registry once for the schema downshift
7. Then, for each file in order:

   - **Schema downshift** - Filters out aspects the server does not support (prevents errors from Cloud-only features on OSS)
   - **System metadata cleanup** - Removes server bookkeeping left over from an export (see [System Metadata](#system-metadata))
   - **Time-shifting** - Rebases timestamps so the data appears fresh
   - **Certification attribution** - When the CLI's token names its user, sets the actor of certification stamps to that user, because the server rejects certifications attributed to anyone else
   - **Ingestion** - Runs the file through the standard ingestion pipeline

   The rewritten copy of a file is written to a temporary directory and deleted after its ingestion.

8. **Load tracking** - Marks the run `complete`, or `failed` if any step raised

#### Dry run

`datahub datapack load NAME --dry-run` checks the pack without writing to DataHub. It still downloads the pack into the local cache.

- Parses each file and reports record and entity counts per file, for MCP and MCE (`proposedSnapshot`) records. A file that is not valid JSON fails the dry run.
- Reports how many records the schema downshift would drop, per entity type and aspect.
- Reports how many records carry system metadata that would be removed.
- Checks URN references across the whole pack, and against the server when it is reachable.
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

Each pack has a `reference_timestamp` indicating when it was captured (set to the max timestamp in the data so the newest data appears as "just now" after shifting). During load, all temporal fields (timestamps in system metadata, timeseries aspects, audit stamps) are shifted by `now - reference_timestamp` so the data appears fresh. Use `--as-of` to anchor to a different time, or `--no-time-shift` to keep original timestamps.

An `index.json` may carry a top-level `reference_timestamp` (epoch milliseconds). It is used when the registry entry has none, so packs loaded with `--url` shift too. Precedence: `--reference-timestamp`, then the registry value, then the index value; the registry wins over the index so official packs shift exactly as before. An index value that is not a positive integer is ignored with a warning. If `--as-of` is given but no reference timestamp is available, a warning is printed. Aspects stored as JSON strings (`aspect.value` with `contentType: application/json`) are shifted as well.

### System Metadata

Server bookkeeping in each record's `systemMetadata` (run IDs, versions, telemetry trace IDs) is removed before ingestion, so identifiers left over from an export cannot break `wait_for_completion` checks. `lastObserved` and other properties, such as `sampleData`, are kept.

### Caching

- **Pack files**: Cached in `~/.datahub/datapack-cache/` by URL hash
- **Registry**: Cached in `~/.datahub/datapack-registry-cache.json` with 1-hour TTL
- **Schema**: Cached in `~/.datahub/openapi_schema_cache/` by server URL + commit hash

Use `--no-cache` on load to force re-download.
