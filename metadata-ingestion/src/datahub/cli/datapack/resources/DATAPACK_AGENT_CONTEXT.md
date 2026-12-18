# DataHub Datapack CLI - Agent Context

Best practices for AI agents using `datahub datapack`.

**Status: Experimental** — command surface and behavior may change.

## Quick Reference

```bash
# Discover available packs
datahub datapack list --format json

# Inspect a specific pack
datahub datapack info showcase-ecommerce

# Load a named pack (with schema downshift + time-shifting)
datahub datapack load showcase-ecommerce

# Load from an arbitrary URL
datahub datapack load my-pack --url https://example.com/data.json --trust-custom

# Load from a local file
datahub datapack load my-pack --url file:///path/to/data.json --trust-custom

# Validate without writing: skipped Cloud-only files, record counts, dropped
# aspects and entity types, records that would stop the load, references, time shift.
# Exits non-zero if the load would stop before writing.
datahub datapack load showcase-ecommerce --dry-run

# Remove loaded pack data
datahub datapack unload showcase-ecommerce
```

## Key Concepts

- **Data packs** are curated collections of MCPs (Metadata Change Proposals) that populate a DataHub instance with sample or reference metadata.
- **Registry**: Packs are discovered from a JSON registry (remote with local cache, bundled fallback for offline use).
- **Trust tiers**: `verified` (loads freely), `community` (requires `--trust-community`), `custom` (requires `--trust-custom`).
- **Schema downshift**: Automatically filters out MCPs whose entity type or aspect the target server does not register, with counts (prevents batch poisoning).
- **Cloud-only files**: An index may list `cloud_files` next to `files`. They load last and only on DataHub Cloud; elsewhere, or when the server kind cannot be read, each is skipped with one line. Older CLIs ignore the list and load only `files`. `publish --cloud-entity-type TYPE` (repeatable) moves records of TYPE, and records referencing it, to waited Cloud-only files under `cloud_files`: `05-cloud-prerequisites.json` (platforms, lifecycle stages), `05-cloud-definitions.json` (structured properties, ownership types) and `05-cloud.json` (everything else).
- **Records sent as written**: MCP aspects go to the server as the JSON in the pack (no typed round trip), so fields and aspects this CLI does not model are kept; the server decides. MCE (`proposedSnapshot`) records are still parsed. `publish` reads raw aspects and keeps unmodeled fields; aspects the CLI does not model are left out unless `--include-unmodeled-aspects` (check them for sensitive content first).
- **Pre-flight**: Before the first write (and before the load record), a load stops and lists the file, record index, URN and aspect of the records (up to ten per kind of problem, then a count of the rest) that reference an entity type the server does not register, or that the CLI cannot parse (usually an unknown enum value). Nothing is written then. In a Cloud-only file, a record the CLI cannot parse is sent as written with a warning instead. Fix: move the record to a Cloud-only file, or use a newer CLI.
- **Time-shifting**: Rebases timestamps so historical data appears fresh relative to the current time.
- **Load tracking**: Each load records its `run_id` and server before ingesting, so a load that fails partway can still be unloaded. Reloading into a server the pack is already recorded for reuses that load's run ID (GMS re-stamps unchanged rows with a new run ID without updating the index rollback reads, so two run IDs could not both be rolled back). A soft unload keeps the run as `soft_unloaded`, so `unload --hard` can follow it; a reload after a soft unload leaves entities soft-deleted unless the pack sets their `status`, so run `unload --hard` before loading again. Unload rolls back every run recorded for the server it is connected to and leaves runs of other servers recorded.
- **Reloading structured properties**: A search index keeps a deleted structured property's field, so after an unload DataHub rejects re-creating the property until a reindex. The loader then creates it as `<id>_reload<N>` (qualified name likewise) and rewrites the pack's exact references to it (URNs, URN components, JSON-string aspects, `structuredProperties.<id>` and `structuredProperties._versioned.<name>.<version>.<type>` filter fields and their subfields; not free text). It prints one line per rename; `datahub datapack info NAME` lists them per run and server; `--dry-run` reports likely renames from reads only. Later loads from any caller reuse the copy found on the server. URNs differ after a rename and each cycle leaves one unused search field until a reindex. A real conflict (another live property, or one in the pack, whose qualified name differs only by `.` vs `_`) fails the load. `--no-rename-colliding-properties` fails instead of renaming; to keep original URNs, unload, reindex with the SystemUpdate job, and load again.

## Built-in Packs

| Name                 | Description                                                                        | Size    |
| -------------------- | ---------------------------------------------------------------------------------- | ------- |
| `bootstrap`          | Lightweight bootstrap data (datasets, dashboards, users, tags)                     | ~100 KB |
| `showcase-ecommerce` | Rich e-commerce demo with 1049 entities across Snowflake, Looker, PowerBI, Tableau | ~2.7 MB |
| `search-quality`     | Search-test corpus. Load with `file://` until the pack is on `master`              | ~9 MB   |

## Agent Workflow

### Loading sample data into a fresh instance

```bash
# 1. Ensure datahub is initialized
datahub init --username datahub --password datahub

# 2. Load the showcase-ecommerce pack
datahub datapack load showcase-ecommerce

# 3. Verify it loaded
datahub datapack info showcase-ecommerce
```

### Loading with custom time anchor

```bash
# Make timestamps appear as if data was loaded on a specific date
datahub datapack load showcase-ecommerce --as-of 2025-01-15
```

### Cleaning up

```bash
# Soft-delete (reversible)
datahub datapack unload showcase-ecommerce

# Hard-delete (irreversible)
datahub datapack unload showcase-ecommerce --hard
```

### Creating a pack from a live instance

```bash
# Pass --profile on every command so the export and the load hit the instances you mean
# Scope by URN regex (namespace pack ids, e.g. "mypack."); --query can miss entities
datahub --profile <source> datapack publish mypack --urn-pattern 'mypack\.' --include-timeseries --output-dir ./mypack
# Or list URNs explicitly (also the only way to reach entities hidden from default search)
datahub --profile <source> datapack publish mypack --urn <urn> --urn-file urns.txt --output-dir ./mypack
# Verify on an empty instance (the command prints this line with the full path);
# confirm the target first with: datahub --profile <target> profile current --format json
datahub --profile <target> datapack load mypack --url "file://$PWD/mypack/index.json" --trust-custom --no-cache
```

Writes `index.json`, `01-prerequisites.json` (custom platforms and lifecycle stages, waited), `02-definitions.json` (structured properties and ownership types, waited), `03-data.json`, optional `04-timeseries.json`, and `registry-entry.json`; empty files are left out. The output directory must be empty unless `--force`. Any enumeration or export failure exits non-zero and writes nothing unless `--allow-partial`, which marks the index `partial` (load then warns); failing to resolve the entity types to export (an unknown `--entity-type`, or an unreadable entity registry) always stops the command. Referenced custom platforms, lifecycle stages and structured property definitions are added automatically. Types this CLI does not model are left out of the default enumeration and listed. Credentials, user settings, role grants and memberships in groups outside the pack are never exported. Secret-bearing and instance-config types (`dataHub*`, `service`, `platformResource`, `role`, `test`, `post`, `query`, ...) are left out of the default enumeration; name the type with `--entity-type`, or its entities with `--urn` / `--urn-file`, to include them. Check the "referenced URNs are not in the export" warnings and add those URNs if the pack must stand alone. If it warns that the newest timestamp is within 24 hours of the export (a server write-time stamp) or more than 24 hours after it (a skewed clock or bad field), pass `--reference-timestamp` to `load`, or re-export with `--exclude-aspect` for the aspect it names.

## Error Handling

- **Version mismatch**: `--force` to override server version checks.
- **Trust blocked**: Use `--trust-community` or `--trust-custom` as appropriate.
- **SHA256 mismatch**: Hard error, cannot override. Re-download with `--no-cache`.
- **Schema incompatibility**: Handled automatically by downshift filter. Filtered MCPs are logged.
- **Dangling references**: Warnings are informational. Data loads successfully; some UI links may not resolve.
- **Load stopped by the pre-flight**: Nothing was written and no unload is needed. Fix the records it names.
- **Load failed partway**: Run `datahub datapack unload NAME --hard` to remove what was written, then load again. The pipeline summary blames every record of a rejected sink batch; the loader prints the distinct server errors after it. Read those.
- **Structured property field already exists**: Renamed automatically when the field is left over from a delete (see above). If the load fails naming another property, give one of the two a different qualified name.

## Ingestion Source

Data packs can also be loaded via ingestion recipes using `demo-data`:

```yaml
source:
  type: demo-data
  config:
    pack_name: "showcase-ecommerce" # OR pack_url: "https://..."
    no_time_shift: false
    as_of: "2025-01-15T00:00:00Z"
    trust_community: false
    trust_custom: false
    no_cache: false
    rename_colliding_properties: true # false fails the load instead of renaming
```

With no config, `demo-data` loads the `bootstrap` pack (backward compatible).
