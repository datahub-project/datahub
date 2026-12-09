---
title: Rolling Back a Zero-Downtime Upgrade
description: "What to set when rolling a zero-downtime upgrade back to the previous version, what to expect while it runs on data the newer version wrote, and what to do after rolling forward."
---

# Rolling Back a Zero-Downtime Upgrade

During a zero-downtime upgrade, the newer version can write data the previous version doesn't know:
entity types, aspects, references to new entity types, and enum values or union members added to
aspects both versions know. If you then roll back to the previous version, it fails on that data
unless unknown-data tolerance is on. With it on, the previous version works around that data and
leaves the newer version's rows in place for when it returns.

This page covers what to set, what to expect while the previous version runs, and what to do after
rolling forward.

## Turn on tolerance

Set `UNKNOWN_DATA_TOLERANCE_ENABLED=true` on the version you roll back to, in GMS, the consumers and
system update. It is off by default and turns on both kinds of tolerance:

| Setting                                   | What it tolerates                                                              |
| ----------------------------------------- | ------------------------------------------------------------------------------ |
| `UNKNOWN_ENTITY_ASPECT_TOLERANCE_ENABLED` | Entity types, aspects and references to entity types the registry doesn't know |
| `UNKNOWN_ENUM_TOLERANCE_ENABLED`          | Enum symbols and union members added to aspects the running version knows      |

Each setting overrides `UNKNOWN_DATA_TOLERANCE_ENABLED` for its kind. With both off, data the
running version doesn't know fails the request, consumer batch or upgrade step.

An unknown entity type is tolerated only if a newer version registered it: its
`urn:li:entityType:datahub.<name>` row exists, written by that version's system update. Any other
unknown type, such as a typo, is rejected.

A row or change event counts as the newer version's when it carries a newer `schemaVersion`,
references an entity type only the newer version registered, or fails validation only on enum values
or union members the previous version doesn't define (adding those doesn't bump `schemaVersion`).

If the newer version changed both kinds and only one is tolerated, the previous version's system
update fails on the other, except for a row stamped with a newer `schemaVersion`, which is left in
place under either kind. New optional fields need neither setting, except searchable ones in V3
indices: with entity and aspect tolerance off, the previous version's system update re-applies
mappings or reindexes for them.

## While the previous version runs

### Reads and search

- Entity types and aspects the previous version doesn't know are skipped by reads, search, GraphQL,
  the consumers, index restores and ingestion-run rollbacks. Their rows stay in place.
- References to unknown entity types inside known aspects are left out when an aspect is read or
  indexed, wherever they sit in a list, a map or an optional field. An aspect whose required field
  references one is served unchanged when read.
- API requests that name an unknown entity type or aspect return `400` instead of `500`, and an
  OpenAPI delete of an unknown aspect returns `400` instead of a `200` that left the row in place.
  The Python REST emitter retries a `500` but not a `400`: during a rolling forward upgrade, re-send
  a proposal for a new entity type that reached a pod still on the old version once the upgrade
  completes.

### Graph

- Graph edges to entity types only the newer version knows stay as the newer version wrote them,
  including when restore indices re-indexes the aspect.
- When a change from the newer version removes such an element, the element's edges to known entity
  types are removed too.
- Results built from the graph (relationship counts, lineage, related entities) can therefore include
  references that entity reads and search leave out. They agree again after
  [rolling forward](#after-rolling-forward).

### Saves

- A write keeps the stored references it couldn't have seen, so writing back what was read changes
  nothing. A write that adds such a reference is rejected.
- Fields only the newer version understands are dropped by any change saved during the rollback
  window.
- Adding a version to a version set whose versioning scheme only the newer version defines is
  rejected, so that scheme isn't replaced.
- For an aspect whose stored value holds an enum value or union member only the newer version
  defines:
  - a request that replaces the whole aspect replaces it;
  - a patch, or an edit that reads the stored aspect and writes it back with a change, is rejected
    and the stored value stays. This includes GraphQL edits such as adding an owner;
  - post-commit side effects of a save get the previous value without validating it, so they still
    see what the save removed. A warning naming the aspect is logged, at most once a minute per
    entity type and aspect;
  - if the previous value is invalid for another reason, side effects of an upsert run without it,
    so they see what the save added but not what it removed. This is counted in
    `mcl_previous_from_newer_version_omitted`.

### Kafka batch MCP consumer

The consumer writes each poll in groups of `batchIngestSize` proposals (default 50).

- A proposal that adds a reference to an entity type only the newer version knows goes to the
  failure topic on its own, and the rest of its group is saved.
- After such a rejection, the rest of the group is written one proposal at a time, and a proposal
  that then fails, for any reason, also goes to the failure topic on its own. MCP observers (such as
  ingestion run metrics) run before each write, so they can see the rest of the group twice, and the
  rejected proposal once although it was not saved.
- A write with `If-Entity-Exists: true` to an entity that a timeseries write in the same group
  creates is dropped when the group is written, but saved when it is written on its own after such a
  rejection, because the entity then exists.
- If the reference is added by a side effect or a write hook, not by a proposal in the group, the
  whole group goes to the failure topic.
- A proposal for an entity type or aspect the previous version doesn't know goes to the failure topic
  on its own. A proposal whose entity urn can't be parsed is dropped and logged.

### Ingestion-run rollback

- A rollback of an ingestion run leaves the newer version's rows of unknown entity types or aspects
  in place, still marks the run rolled back, and reports how many it left in the response's
  `aspectsLeftInPlace`.
- A hard rollback keeps an entity the run created when a newer version's row on it, for an aspect
  the previous version doesn't know, belongs to another run. The run's own aspects are still rolled
  back.

### Deleting an entity

Hard-deleting an entity removes the references to it held by entities the previous version knows. A
reference held by an entity of a type only the newer version knows stays. Each one is counted in
`datahub.cascade.outcomes` with outcome `unknown_reference_left`, and the cleanup logs one warning
that names the deleted urn and how many references it left per entity type. To remove them, see
[After rolling forward](#after-rolling-forward).

### Deleting a structured property

Hard-deleting a structured property removes its values from the entities the previous version knows.
An entity of a type only the newer version knows, or whose key holds one (such as a schema field of
such an entity), keeps the value until the newer version or a later write removes it.

### Change events and system update

- A change event whose new value the newer version wrote and that fails validation is dropped on its
  own. One whose new value is valid but whose previous value the newer version wrote is indexed from
  its new value. Any other invalid change event fails indexing as before.
- System-update steps that re-save stored rows leave the newer version's rows as they are and log a
  warning: `MigrateAspects` leaves every such row; the criterion-filter step and the default global
  settings step leave those that fail validation. If the criterion-filter step runs during a
  rollback, it re-saves a newer row that passes validation, dropping fields only the newer version
  added. It runs once per version, so it is skipped after a rollback to a version that already ran
  it.
- Invalid-enum consistency checks (including `assertion-invalid-type`, whose fix hard-deletes the
  assertion) don't report an aspect stamped with the running schema version whose only invalid
  values are enum symbols or union members the newer version defines.

### Restoring a backup

`RestoreBackup` clears the aspect table and writes the backup back, so on the previous version:

- a row the newer version wrote is restored without what the previous version can't read, such as a
  reference to an unknown entity type, and that value is lost;
- a row that fails only on an enum value or union member the newer version defines is not restored
  (with enum tolerance on).

Each backup file gets two summary lines in the upgrade report: the newer version's rows restored
without those values, and the newer version's rows not restored.

## After rolling forward

A search document the previous version rewrote during the rollback window, by a change or by
restore indices, doesn't hold the references to entity types only the newer version knows, even
though the stored rows do. Rolling forward doesn't put them back. After rolling forward, run
[restore indices](restore-indices.md) on the newer version for the entity types changed or restored
during that window.

If the previous version hard-deleted an entity during that window and logged that it left references
held by entities of unknown types, run restore indices for the entity types the warning names, then
remove those references with `datahub delete references --urn <deleted urn>`.

## Metrics

| Metric                                                           | Counts                                                                                                                                                  |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `unknown_to_registry_skipped`                                    | Rows and items skipped because their entity type or aspect is unknown, and indexed change events whose references to unknown entity types were left out |
| `unknown_references_kept`                                        | Stored references to unknown entity types a write kept                                                                                                  |
| `invalid_mcl_skipped`                                            | Change events whose new value the newer version wrote and that fail validation                                                                          |
| `mcl_previous_from_newer_version_omitted`                        | Change events indexed or saved without a previous value the newer version wrote                                                                         |
| `mcp.batch.malformed_urn`                                        | Batch proposals dropped because their urn can't be parsed                                                                                               |
| `mcp.batch.unknown_dropped`                                      | Batch proposals for unknown types dropped because the failure topic send failed                                                                         |
| `datahub.cascade.outcomes` with outcome `unknown_reference_left` | References to a deleted entity left in place because the referrer's entity type is unknown                                                              |

The first three are exported through JMX per class, not on the Prometheus endpoint. Outside a
rollback, a rise in `unknown_to_registry_skipped` can mean a plugin model that registered entity
types earlier no longer loads.
