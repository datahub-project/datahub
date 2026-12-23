---
description: "Freeze an entity into immutable, labelled version snapshots and read it back at any version."
---

# Version Snapshots

This page explains how to freeze an entity as a named, read-only copy (a version snapshot), read it back later, and run the feature safely. The entity you keep editing is called HEAD. A snapshot is a separate entity of the same type, so anything that can read an entity can read a snapshot.

You can snapshot datasets (with their columns), data products, glossary terms, ML models, AI agents, APIs, agent skills and assertions. [Snapshot policies](#snapshot-policies) decide which aspects are copied.

An entity that already belongs to an ordinary version set, such as a linked ML model version, can't be snapshotted.

The feature is a work in progress and its APIs may still change. It is off by default. Set both `ENTITY_VERSIONING_ENABLED=true` and `ENTITY_SNAPSHOTTING_ENABLED=true` to use it.

:::warning
Read [Rolling out](#rolling-out) before you turn snapshots on. Once snapshots exist, both flags must stay on: they keep snapshots read-only and make access follow the live entity.
:::

## A first example

Create a snapshot of a dataset:

```graphql
mutation {
  createVersionSnapshot(
    input: {
      urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.table,PROD)"
      snapshotVersion: { version: "1.0.0", sortId: "001.000.000" }
    }
  ) {
    version
    snapshot {
      urn
    }
    versionSet {
      urn
    }
  }
}
```

Keep editing HEAD as usual. To read the frozen copy later, ask for the live URN at that version:

```graphql
query {
  resolveVersion(
    urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.table,PROD)"
    version: "1.0.0"
  ) {
    urn
  }
}
```

Pass `latest` for the newest snapshot (the live entity if there are none yet), or `HEAD` for the live entity. Always resolve a version this way. The format of a snapshot's URN is not a contract, so don't build or parse one.

Use the [OpenAPI endpoints](#openapi) for AI agents and agent skills. GraphQL can't return those types: `createVersionSnapshot` would create the snapshot and then report an error.

## How it works

HEAD and its snapshots belong to a version set (`urn:li:versionSet:...`), which records its `head` and its `latest` snapshot. The first snapshot of an entity creates the set and labels the live entity `HEAD`.

**Labels.** Either supply a label and a `sortId`, or supply neither and let the server assign `1`, `2`, `3` and so on. The first snapshot of a set fixes which of the two it uses. A label is 1 to 64 letters, digits and `. + -`. `HEAD` and `latest` are reserved in any letter case.

**Ordering.** A `sortId` is 1 to 64 letters, digits and `. _ + -`, compared as a plain string. Zero-pad numeric parts (`001.002.000`), and encode a pre-release so that it sorts below its release. Each new snapshot must sort above the current latest, so create versions in increasing order.

**Columns.** A dataset snapshot also copies the columns named in the dataset's schema that have metadata of their own, such as structured properties set on the column. A column without any gets no copy; it is still described by the snapshot's schema.

**References.** When a copied aspect points at another entity that is HEAD of its own version set, the copy points at that set's latest snapshot instead. Snapshot the referenced entities first if you want the copy to point at their current state. The create result lists each versionable reference under `pins`, either `PINNED` (rewritten to a snapshot) or `LIVE` (still pointing at the live entity, which may change). Either kind dangles if its target is deleted later.

## Deleting

To remove an entity's whole history, delete its version set:

```graphql
mutation {
  deleteVersionSet(
    input: { versionSet: "<version set urn>", deleteHead: false }
  ) {
    head
    deletedSnapshots
    deletedColumnCopies
    headDeleted
  }
}
```

This permanently deletes every snapshot with its column copies, the assertion snapshots that target those snapshots, and then the set. HEAD stays as an ordinary, unversioned entity unless you pass `deleteHead: true`.

The call is synchronous, so it takes longer the more snapshots and columns there are. If it fails, times out partway or reports `HEAD_MODIFIED`, call it again. It finds snapshots partly through search and the graph, so a snapshot with your own label that was created moments earlier can be missed and left behind. Don't create snapshots of the entity while the delete runs. The call also works when the flags are off.

A version set that has a HEAD can't be hard deleted directly, because that would strand its snapshots. The request is refused, and `deleteVersionSet` is the way to do it. That still holds after all its snapshots are gone. A version set without a HEAD has no snapshots, so `deleteVersionSet` refuses it; delete it like any other entity.

You can hard delete a single snapshot like any other entity. If it was the latest one, `latest` resolves to nothing until the next snapshot is created.

Don't hard delete HEAD on its own if it has snapshots. The snapshots remain, but can't be resolved any more, and policies based on HEAD's owners, domain or tags stop granting access to them. Use `deleteVersionSet` with `deleteHead: true` instead.

Other snapshots may point at the ones you delete. A data product snapshot, for example, keeps a reference to the dataset snapshots it was pinned to, and that reference then dangles.

## Behavior

**Read-only.** Writes to a snapshot are rejected, except for `status`, any `writableAspects`, and DataHub's own system-update steps. A snapshot's columns accept only `status`. A bulk API request that includes a rejected write fails as a whole.

**Inert.** A snapshot's change events update the search index and its version set, and are skipped by DataHub's other change-log hooks. In the graph, a snapshot keeps its `VersionOf` edge and the relationships its policy includes. It has no lineage.

**Authorized as HEAD.** Policies are evaluated against HEAD, so HEAD's current owners, domain and tags decide who can see its snapshots. A policy that names HEAD's URN covers its snapshots. If a snapshot's HEAD can't be determined, only policies that apply to all resources grant access.

**Hidden from search.** Search, autocomplete and browse return HEAD only. A snapshot is returned when the filter names it by URN, or when `filterNonLatestVersions` is `false`. To find the newest snapshot, use `resolveVersion` with `latest`.

**No hints about hidden versions.** A version you may not view is reported as if it did not exist. The OpenAPI resolve calls return 403 if you may not read the live entity, whether or not it exists.

## Things to know

**Write first, then snapshot.** A snapshot copies what is committed when it runs, so wait for asynchronous writes to finish first. Pass `ifUnmodifiedSince` with the time of your own last write to catch a later change that slipped in. The check is best effort and can't see a write that is still queued.

**Retries.** A create with your own label is idempotent: a retry with the same label and `sortId` returns the existing snapshot with `alreadyExisted: true`, even if that snapshot was soft-deleted since. A create with a server-assigned label is not, so pass `expectedLatest` if you may retry it.

**Soft delete.** A soft-deleted snapshot resolves as not found. `latest` does not fall back to an older snapshot. Its column copies are soft-deleted with it only when `MCP_SIDE_EFFECTS_SCHEMA_FIELD_ENABLED=true`, which is off by default.

**Profiles and operations.** These aren't copied. In GraphQL, `datasetProfiles` and `operations` on a dataset snapshot return HEAD's history up to the time the snapshot was taken, and need the same rights as on HEAD. Other usage and operation statistics are empty on a snapshot.

**Structured properties.** A structured property can't be hard deleted while a snapshot holds a value for it. Soft delete it instead. The check uses the search index, so it can miss a snapshot created moments ago.

## Rolling out

1. **Prepare your own consumers first.** Every change event for a snapshot carries the snapshot's own URN in `systemMetadata.properties.versionSnapshot`. A custom consumer of metadata change logs should skip an event when that value, or the same key in `previousSystemMetadata`, equals the event's entity URN. Otherwise it treats the snapshot as a new live entity.
2. **Upgrade every component, then turn the flags on everywhere:** GMS, the consumers and system-update.
3. **Keep them on.** If you turn `ENTITY_SNAPSHOTTING_ENABLED` off once snapshots exist, they are no longer protected against writes. Access to a snapshot is then decided by its own frozen owners, domain and tags, so someone removed from HEAD may regain access to older snapshots. Rolling back to a release without this feature is not supported, because older versions treat snapshots as ordinary live entities.

A create is one transaction, so very large entities are refused. These settings on GMS control the limits:

| Setting                                         | Default | Effect                                                                                                        |
| ----------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------- |
| `VERSION_SNAPSHOT_MAX_COLUMNS`                  | 5000    | Columns copied per snapshot                                                                                   |
| `VERSION_SNAPSHOT_MAX_ASPECTS`                  | 50000   | Aspect rows written per snapshot, columns included                                                            |
| `VERSION_SNAPSHOT_MAX_CONCURRENT_ASPECT_WRITES` | 100000  | Approximate rows that creates may write at once, per GMS pod. Must be at least `VERSION_SNAPSHOT_MAX_ASPECTS` |
| `VERSION_SNAPSHOT_WRITE_QUEUE_TIMEOUT_SECONDS`  | 60      | How long a create waits for its turn before `CREATE_LIMIT_REACHED`                                            |

## Snapshot policies

A policy makes an entity type snapshottable and says what a snapshot of it copies. The defaults ship in `version_snapshot_policies.yaml`, which GMS reads at startup. A type with no policy can't be snapshotted.

| Field                     | Meaning                                                                                                                  |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `urnKeyField`             | The string key field that names a snapshot (dataset `name`). Required.                                                   |
| `excludedAspects`         | Aspects not copied. Every other non-timeseries aspect is.                                                                |
| `writableAspects`         | Aspects that may still be written to a snapshot, besides `status`. Not for columns or timeseries aspects. Default: none. |
| `includedRelationships`   | Graph edges a snapshot keeps when they point at another snapshot. All others are dropped.                                |
| `columns.excludedAspects` | Column aspects not copied. A policy without `columns` copies no columns.                                                 |

Some rules always apply and need not be listed. `versionProperties`, `status`, the key aspect and timeseries aspects are never copied, and `status` is always writable, so a snapshot can be soft-deleted. The default policies also leave out aspects that describe HEAD's surroundings rather than its content, such as `deprecation`, `forms` and `testResults`.

To change a type's policy, write the `versionSnapshotPolicyInfo` aspect of `urn:li:versionSnapshotPolicy:<entity type>`. The stored policy **replaces** the default for that type, so write the complete policy: every exclusion you want to keep, and the `columns` and `includedRelationships` blocks where the default has them. Without `includedRelationships`, for example, data product snapshots lose the links to their assets. This example also stops copying ownership to dataset snapshots:

```shell
cat > dataset-policy.json <<'JSON'
{
  "policy": {
    "com.linkedin.versionset.EntitySnapshotPolicy": {
      "urnKeyField": "name",
      "excludedAspects": [
        "ownership", "deprecation", "forms", "dataProducts", "siblings",
        "testResults", "usageFeatures", "storageFeatures"
      ],
      "columns": {"excludedAspects": ["deprecation", "forms", "testResults"]}
    }
  }
}
JSON
datahub put --urn "urn:li:versionSnapshotPolicy:dataset" \
  --aspect versionSnapshotPolicyInfo -d dataset-policy.json
```

Every server picks up a stored change within 30 seconds. A change to `includedRelationships` reaches existing snapshots only when they are reindexed. To go back to the default, hard delete the stored policy (`datahub delete --urn "urn:li:versionSnapshotPolicy:dataset" --hard`). To ship policies with a deployment instead, put YAML files in the directory named by `VERSION_SNAPSHOT_POLICY_PLUGIN_PATH`.

## APIs

### GraphQL

`createVersionSnapshot` also accepts two optional preconditions:

- `expectedLatest`: the latest label you based your decision on (`HEAD` before the first snapshot). The call fails with `STALE_LATEST` if it has moved.
- `ifUnmodifiedSince`: epoch milliseconds. The call fails with `HEAD_MODIFIED` if HEAD or one of its columns was written after it.

`batchResolveVersions` resolves up to 1000 pairs, in request order, and a bad item fails only itself. `listCurrentVersions` pages through the versioned entities of a type with their latest version:

```graphql
query {
  batchResolveVersions(items: [{ urn: "<live urn>", version: "latest" }]) {
    urn
    requestedVersion
    errorCode
    errorMessage
    resolved {
      version
      entity {
        urn
      }
    }
  }
  listCurrentVersions(entityType: "dataset", count: 100) {
    results {
      urn
      version
      entity {
        urn
      }
    }
    nextScrollId
  }
}
```

Entities you may not view are left out of `listCurrentVersions`, so a page can hold fewer results than `count`, or none. Keep paging until `nextScrollId` is null.

To list the snapshots of one entity, search its version set:

```graphql
query {
  versionSet(urn: "<version set urn>") {
    versionsSearch(input: { query: "*", count: 100 }) {
      searchResults {
        entity {
          urn
        }
      }
    }
  }
}
```

The result includes HEAD. `versionProperties` on an entity has `isHead` and `isSnapshot`, which tell a live entity from a snapshot.

### OpenAPI

All paths are under `/openapi/v3/entity`.

| Call                                            | Purpose                                                                             |
| ----------------------------------------------- | ----------------------------------------------------------------------------------- |
| `POST /versioning/snapshot/{entityUrn}`         | Create. Optional body: `version`, `sortId`, `expectedLatest`, `ifUnmodifiedSince`   |
| `GET /versioning/resolve/{entityUrn}?version=`  | Read an entity at a version (default `latest`). The label is in `X-DataHub-Version` |
| `POST /versioning/resolve`                      | Batch resolve. Body: a list of `{urn, version}`                                     |
| `GET /versioning/current/{entityType}`          | List live entities with their latest version. Parameters: `count`, `scrollId`       |
| `DELETE /versioning/versionSet/{versionSetUrn}` | Delete a set and its snapshots. Parameter: `deleteHead` (default `false`)           |

Where GraphQL `resolveVersion` returns null, the OpenAPI call returns 404.

### Permissions

Creating a snapshot needs edit rights on HEAD and, once it exists, on its version set. Resolving and listing need view rights. Deleting a version set needs delete rights on the set and, while it exists, on HEAD.

### Errors

A GraphQL error carries the code below in `extensions.versionSnapshotCode` and says in `extensions.retryable` whether trying again can help. An OpenAPI error has the HTTP status and a body with `error` (the code), `message` and `retryable`.

| Code                                                                                                                         | HTTP | What to do                                                              |
| ---------------------------------------------------------------------------------------------------------------------------- | ---- | ----------------------------------------------------------------------- |
| `CREATE_LIMIT_REACHED`                                                                                                       | 503  | Retry after a short wait                                                |
| `STALE_LATEST`, `HEAD_MODIFIED`                                                                                              | 409  | Read HEAD or the latest version again, then retry                       |
| `LABEL_EXISTS`, `SORT_ID_NOT_ABOVE_LATEST`                                                                                   | 409  | Choose another label or a higher `sortId`                               |
| `HEAD_REMOVED`                                                                                                               | 409  | Restore the soft-deleted entity first                                   |
| `NOT_SNAPSHOT_SET`                                                                                                           | 400  | The version set has no HEAD. Delete it like any other entity            |
| `NOT_FOUND`                                                                                                                  | 404  | The entity does not exist                                               |
| `SNAPSHOT_TOO_LARGE`                                                                                                         | 413  | Raise the limits under [Rolling out](#rolling-out)                      |
| `INVALID_LABEL`, `RESERVED_LABEL`, `INVALID_SORT_ID`, `LABEL_MODE_MISMATCH`, `NOT_LIVE`, `NOT_SNAPSHOTTABLE`, `URN_TOO_LONG` | 400  | Fix the request                                                         |
| `INVALID_SNAPSHOT_POLICY`                                                                                                    | 500  | Fix the stored policy                                                   |
| `UNSUPPORTED_BACKEND`                                                                                                        | 500  | Not available on Cassandra, which lacks the transactions a create needs |
| `FEATURE_DISABLED`                                                                                                           | 501  | Turn on both flags                                                      |
