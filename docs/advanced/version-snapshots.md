---
title: "Version Snapshots"
description: "Reference for version snapshots in DataHub: enabling them, labels, snapshot policies, GraphQL and OpenAPI calls, and error codes."
---

# Version Snapshots

A version snapshot is a labelled, read-only copy of an entity's metadata. This page is a reference for developers who call the snapshot APIs and for administrators who run DataHub. To learn what snapshots are for and how to use them, start with the [Entity Versioning](../features/feature-guides/entity-versioning.md) guide.

## How It Works

The entity you take a snapshot of is called **HEAD**. It keeps its URN, and you continue to edit it as usual. Each snapshot is a new entity of the same type, with its own URN. HEAD and its snapshots belong to one [version set](../generated/metamodel/entities/versionSet.md), which is created with the first snapshot.

Snapshots differ from other entities in a few ways:

- **They are read-only.** DataHub rejects changes to a snapshot. You can still soft delete or hard delete one.
- **They use HEAD's access policies.** Anyone who can view HEAD can view its snapshots.
- **They don't appear in search, autocomplete or browse.** Look them up with the [resolve APIs](#apis) instead.
- **They have no lineage.** Lineage stays on HEAD, and changes to HEAD don't propagate to its snapshots.

If an entity refers to another entity that has snapshots, its snapshot refers to the latest snapshot of that entity. For example, a snapshot of a Data Product contains the latest snapshots of its datasets. References to entities without snapshots continue to point to the live entity.

## Enabling Snapshots

Snapshots are off by default. To enable them:

1. Upgrade all DataHub components to a version that supports snapshots.
2. If you have custom consumers of the Metadata Change Log topics, update them to [skip snapshot events](#skipping-snapshots-in-custom-consumers).
3. Set `ENTITY_VERSIONING_ENABLED=true` and `ENTITY_SNAPSHOTTING_ENABLED=true` on `datahub-gms`, `datahub-upgrade`, and the MCE and MAE consumers if you run them separately.

:::caution
Keep both variables on once you have taken snapshots. If you turn them off, or roll back to a version of DataHub without snapshots, existing snapshots can be edited, and access to them is decided by the owners, domain and tags they were created with instead of HEAD's.
:::

### Limits

Each snapshot is written in a single transaction. The following environment variables on `datahub-gms` limit its size:

| Variable                                        | Default | Description                                                                                                                                |
| ----------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `VERSION_SNAPSHOT_MAX_COLUMNS`                  | 5000    | Maximum number of columns copied for one snapshot                                                                                          |
| `VERSION_SNAPSHOT_MAX_ASPECTS`                  | 50000   | Maximum number of aspects written for one snapshot, including those of its columns                                                         |
| `VERSION_SNAPSHOT_MAX_CONCURRENT_ASPECT_WRITES` | 100000  | Approximate number of aspects that each GMS instance writes at once, across all snapshots. Must be at least `VERSION_SNAPSHOT_MAX_ASPECTS` |
| `VERSION_SNAPSHOT_WRITE_QUEUE_TIMEOUT_SECONDS`  | 60      | How long a request waits for its turn before it fails with `CREATE_LIMIT_REACHED`                                                          |

### Skipping Snapshots in Custom Consumers

Change events for a snapshot have the snapshot's URN in `systemMetadata.properties.versionSnapshot`. If your consumer should only process live entities, skip an event when this value, or the same property in `previousSystemMetadata`, equals the event's `entityUrn`.

## Labels and Ordering

| Field     | Allowed values                                                                                      |
| --------- | --------------------------------------------------------------------------------------------------- |
| `version` | 1 to 64 letters, digits, `.`, `+` or `-`. `HEAD` and `latest` are reserved.                         |
| `sortId`  | 1 to 64 letters, digits, `.`, `_`, `+` or `-`. Must sort after the `sortId` of the latest snapshot. |

Provide both fields, or leave out both to let DataHub assign `1`, `2`, `3` and so on. The first snapshot of an entity determines which of the two you use from then on.

A `sortId` is compared as text. Pad numbers with zeros, and make sure that a pre-release sorts before its release:

| `version`    | `sortId`           |
| ------------ | ------------------ |
| `1.9.0`      | `001.009.000.1`    |
| `1.10.0-rc1` | `001.010.000.0.01` |
| `1.10.0`     | `001.010.000.1`    |

## Viewing Snapshots in the UI

HEAD is labelled **Live** in the UI. Select the label next to an entity's name to list its versions, with **Live** first and the newest snapshot marked **Latest version**.

To link to a version, add `?version=` and a label to the URL of the live entity, for example `?version=1.2.0`. `HEAD` and `latest` also work. The version opens on the tab that the link points to.

A snapshot's page has a banner that links back to the live version, and no edit controls. Lineage, related assets, queries, data quality and incidents are only shown on the live version. Health on a snapshot is shown as of that version.

<p align="center">
  <img width="80%" alt="Opening version 1 of a dataset as a read-only page and going back to the live version" src="https://github.com/user-attachments/assets/4a2600ad-6d22-45c0-8b0d-65ad01ef4796"/>
</p>

## Creating a Snapshot From a Pipeline

A snapshot contains the metadata that is stored in DataHub at the time of the request. If your pipeline writes metadata first, use synchronous writes, or [wait for asynchronous writes to finish](./api-tracing.md), before you take the snapshot.

Two optional fields help when several people or jobs work on the same entity:

- `expectedLatest`: The label that you expect to be the latest, or `HEAD` if there are no snapshots yet. The request fails if someone else has taken a snapshot in the meantime. Set this field if your pipeline retries requests without its own labels, so that a retry doesn't create a second snapshot. Retries are safe if you use your own labels.
- `ifUnmodifiedSince`: The time of your own last write, in epoch milliseconds. The request fails if HEAD has changed since then.

```graphql
mutation {
  createVersionSnapshot(
    input: {
      urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.orders,PROD)"
      expectedLatest: "2"
      ifUnmodifiedSince: 1767225600000
    }
  ) {
    version
  }
}
```

## Snapshot Policies

A snapshot policy defines what is copied into the snapshots of an entity type. DataHub includes a default policy for Datasets, Data Products, Glossary Terms, ML Models, Assertions, APIs, AI Agents and Agent Skills. You can find the default policies in [version_snapshot_policies.yaml](https://github.com/datahub-project/datahub/blob/master/metadata-io/src/main/resources/boot/version_snapshot_policies.yaml).

By default, snapshots leave out aspects that describe the current state of the live entity, such as its deprecation, lifecycle stage and form assignments.

| Field                     | Description                                                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `urnKeyField`             | Required. The part of the URN that DataHub adds the version to, such as `name` for datasets.                             |
| `excludedAspects`         | Aspects that are not copied.                                                                                             |
| `writableAspects`         | Aspects that can still be edited on a snapshot. None by default.                                                         |
| `includedRelationships`   | Relationships to other snapshots that are kept, such as `DataProductContains` for Data Products.                         |
| `columns.excludedAspects` | Column aspects that are not copied. If you leave out `columns`, metadata stored on the columns themselves is not copied. |

To change what is copied for an entity type, write the `versionSnapshotPolicyInfo` aspect of `urn:li:versionSnapshotPolicy:<entity type>`. You need the **Manage Platform Settings** privilege.

Your policy replaces the default policy for that entity type, so start from a copy of the default. The following example is the default policy for datasets, with `ownership` added to the excluded aspects:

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

The new policy applies to new snapshots within 30 seconds. To go back to the default, delete your policy:

```shell
datahub delete --urn "urn:li:versionSnapshotPolicy:dataset" --hard
```

## Deleting Snapshots

To delete all snapshots of an entity, use `deleteVersionSet`. This permanently deletes the snapshots, any snapshots of assertions on them, and the version set. HEAD is kept, as an ordinary entity without versions. The metadata that a dataset snapshot stores on its columns is deleted only if `DATAHUB_HARD_DELETE_DELETE_COLUMNS_ENABLED` is `true` (default `false`).

```graphql
mutation {
  deleteVersionSet(input: { versionSet: "<version set urn>" }) {
    head
    deletedSnapshots
    queued
  }
}
```

Avoid taking new snapshots of the entity until the version set is gone. If the request fails or times out, send it again. If `queued` is `true`, the delete was accepted and runs in the background, so `deletedSnapshots` is empty.

:::caution
To delete an entity that has snapshots, first call `deleteVersionSet`, then hard delete the entity. If you only hard delete the entity, its snapshots are left behind and can no longer be looked up by version.
:::

You can delete a single snapshot like any other entity.

## APIs

The format of a snapshot's URN may change. Use the resolve APIs to look one up instead of building the URN yourself.

### GraphQL

| Operation                                                                 | Description                                                                       |
| ------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| [createVersionSnapshot](../../graphql/mutations.md#createversionsnapshot) | Takes a snapshot of an entity                                                     |
| [resolveVersion](../../graphql/queries.md#resolveversion)                 | Returns one version of an entity, or null if it doesn't exist                     |
| [batchResolveVersions](../../graphql/queries.md#batchresolveversions)     | Resolves up to 1000 versions in one request                                       |
| [listCurrentVersions](../../graphql/queries.md#listcurrentversions)       | Lists the entities of a type that have snapshots, with the latest version of each |
| [deleteVersionSet](../../graphql/mutations.md#deleteversionset)           | Deletes all snapshots of an entity                                                |

`resolveVersion` and `batchResolveVersions` also accept entities without snapshots. If the entity has no versions, `latest` and `HEAD` return the entity itself. If it is a linked version, `latest` returns the latest version in its set.

The following query returns the latest version of two datasets:

```graphql
query {
  batchResolveVersions(
    items: [
      {
        urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.orders,PROD)"
        version: "latest"
      }
      {
        urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.returns,PROD)"
        version: "latest"
      }
    ]
  ) {
    urn
    resolved {
      version
      entity {
        urn
      }
    }
    errorCode
    errorMessage
  }
}
```

`listCurrentVersions` returns results in pages. Pass the `nextScrollId` of each page as the `scrollId` of the next request, until it is null:

```graphql
query {
  listCurrentVersions(entityType: "dataset", count: 100) {
    results {
      urn
      version
    }
    nextScrollId
  }
}
```

### OpenAPI

All paths start with `/openapi/v3/entity`.

| Request                                         | Description                                                                                                                       |
| ----------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `POST /versioning/snapshot/{entityUrn}`         | Takes a snapshot. Optional body fields: `version`, `sortId`, `expectedLatest`, `ifUnmodifiedSince`                                |
| `GET /versioning/resolve/{entityUrn}`           | Returns the entity at the version in the `version` parameter (default `latest`), with its label in the `X-DataHub-Version` header |
| `POST /versioning/resolve`                      | Resolves several versions. The body is a list of `{"urn": ..., "version": ...}`                                                   |
| `GET /versioning/current/{entityType}`          | Lists the entities of a type that have snapshots. Optional parameters: `count`, `scrollId`                                        |
| `DELETE /versioning/versionSet/{versionSetUrn}` | Deletes all snapshots of an entity                                                                                                |

For example, to take a snapshot labelled `1.3.0`:

```shell
curl -X POST "http://localhost:8080/openapi/v3/entity/versioning/snapshot/urn%3Ali%3Adataset%3A(urn%3Ali%3AdataPlatform%3Asnowflake%2Csales.customers%2CPROD)" \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"version": "1.3.0", "sortId": "001.003.000"}'
```

### Errors

GraphQL returns the error code in `extensions.versionSnapshotCode`. OpenAPI returns it in the `error` field of the response body.

| Code                                                 | HTTP status | What to do                                                                          |
| ---------------------------------------------------- | ----------- | ----------------------------------------------------------------------------------- |
| `INVALID_LABEL`, `RESERVED_LABEL`, `INVALID_SORT_ID` | 400         | Use values allowed by [Labels and Ordering](#labels-and-ordering).                  |
| `LABEL_MODE_MISMATCH`                                | 400         | Use the same kind of label as the first snapshot: your own, or assigned by DataHub. |
| `NOT_LIVE`                                           | 400         | Use the URN of the live entity instead of a snapshot.                               |
| `NOT_SNAPSHOTTABLE`                                  | 400         | The entity type has no snapshot policy, or the entity already uses linked versions. |
| `NOT_SNAPSHOT_SET`                                   | 400         | The version set has no snapshots. Delete it like any other entity.                  |
| `URN_TOO_LONG`                                       | 400         | Use a shorter label.                                                                |
| `NOT_FOUND`                                          | 404         | Check that the entity exists.                                                       |
| `STALE_LATEST`, `HEAD_MODIFIED`                      | 409         | The entity or its latest version has changed. Check the changes, then try again.    |
| `LABEL_EXISTS`                                       | 409         | Use a different label.                                                              |
| `SORT_ID_NOT_ABOVE_LATEST`                           | 409         | Use a `sortId` that sorts after the latest snapshot.                                |
| `HEAD_REMOVED`                                       | 409         | Restore the soft-deleted entity first.                                              |
| `SNAPSHOT_TOO_LARGE`                                 | 413         | Raise the [limits](#limits).                                                        |
| `INVALID_SNAPSHOT_POLICY`                            | 500         | Fix the [snapshot policy](#snapshot-policies) of the entity type.                   |
| `UNSUPPORTED_BACKEND`                                | 500         | Snapshots aren't available on Cassandra.                                            |
| `FEATURE_DISABLED`                                   | 501         | [Enable snapshots](#enabling-snapshots).                                            |
| `CREATE_LIMIT_REACHED`                               | 503         | Wait a moment, then try again.                                                      |
