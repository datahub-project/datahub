---
title: "Entity Versioning"
description: "Give each released state of a dataset, data product, model or glossary term its own stable version, so consumers can point at exactly the state they used."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Entity Versioning

<FeatureAvailability/>

Entity versioning lets you keep each released state of an asset as its own version. The asset can keep changing, and anyone who used version 2 can still open version 2 and see its metadata as it was.

Use it when:

- consumers need to know which state of a dataset a report, contract or model was built against;
- a data product release should record the exact versions of the assets it shipped with;
- you want to keep past states for audit, while search shows only the current one.

Versioning is off by default. Your DataHub administrator turns it on with `ENTITY_VERSIONING_ENABLED=true`. Snapshots and the calls that read a version also need `ENTITY_SNAPSHOTTING_ENABLED=true`. Read [Rolling out](../../advanced/version-snapshots.md#rolling-out) before you turn on the second flag, because it has to stay on once snapshots exist.

:::note
Snapshots are a work in progress and their APIs may still change. For now you create and read them through the API, not the UI.
:::

## Concepts

| Term            | Meaning                                                                                                                                                           |
| --------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Version set** | The group that holds all versions of one asset.                                                                                                                   |
| **Version**     | One member of a version set. It has its own URN and a label.                                                                                                      |
| **Label**       | A version's name, such as `2` or `1.3.0`.                                                                                                                         |
| **Latest**      | The newest version in the set.                                                                                                                                    |
| **Snapshot**    | A version that DataHub made by copying an asset's metadata at one moment. It is read-only.                                                                        |
| **HEAD**        | The live asset that snapshots are copied from. People and ingestion keep editing it, and its URN never changes. An asset becomes HEAD when you first snapshot it. |

## Two ways to version

How you version an asset depends on what your source does when something changes: it either creates a new entity or updates the one it has.

**Separate entities.** Each version is its own entity, created by your source. MLflow, for example, registers every model version as a separate model. The versions are linked into one version set, and nothing is copied. DataHub doesn't lock them, so they stay stable only as long as nobody edits the old ones.

**Snapshots.** One entity is edited in place by ingestion, the UI and the API. When a state is ready to release, you take a snapshot. DataHub copies the metadata into a new read-only entity, labels it and adds it to the version set.

|                         | Separate entities                                                                     | Snapshots                                                        |
| ----------------------- | ------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| Who creates a version   | Your source                                                                           | You, by calling `createVersionSnapshot`                          |
| How it joins the set    | The connector links it, or you do                                                     | Automatically                                                    |
| Is there a live entity? | No, only versions                                                                     | Yes, HEAD                                                        |
| Can a version change?   | Yes, DataHub doesn't stop edits                                                       | No, edits are rejected                                           |
| Default search shows    | The latest version                                                                    | HEAD                                                             |
| Good for                | Model versions, yearly tables, anything the source already keeps as separate entities | Datasets, data products and glossary terms that change over time |

An asset uses one way or the other. You can't snapshot an entity that is already one of several linked versions.

## Example: model versions from MLflow

A team trains a churn model and registers each good run in MLflow. The connector creates a model for every registered version and links it into the version set of `churn_model`.

1. **Version 1 arrives.** Ingestion creates `churn_model_1` with the label `1`. It is the only version, so it is the latest.
2. **Version 2 arrives.** `churn_model_2` becomes the latest. Search now shows `churn_model_2`. `churn_model_1` is out of default search, but its page and URN still work.

### Linking versions yourself

If your connector doesn't link versions, you can. Suppose you have one table per year, `orders_2025` and `orders_2026`. Link them oldest first, because each newly linked entity becomes the latest:

```graphql
mutation {
  linkAssetVersion(
    input: {
      versionSet: "urn:li:versionSet:(orders,dataset)"
      linkedEntity: "urn:li:dataset:(urn:li:dataPlatform:snowflake,orders_2025,PROD)"
      version: "2025"
    }
  ) {
    urn
  }
}
```

Repeat the call for `orders_2026` with the same `versionSet`. The first call creates the version set, and you choose the ID (`orders` here). Keep labels unique within the set yourself, since DataHub doesn't enforce it for linked versions.

In the UI, open a dataset, ML model or API and choose **Link a Newer Version** from its menu.

### Approving a version before it becomes the latest

A version in a hidden [lifecycle stage](../../glossary/business-glossary.md#lifecycle-stages), such as Draft, is never the latest. That lets you prepare a new version while everyone still sees the approved one. Glossary terms are set up for this:

1. The term `Active Customer` has one version, which is published and is the latest.
2. An owner chooses **New version** from the term's menu. DataHub makes a copy in the Draft stage. The published version stays the latest and is the one search shows.
3. The owner edits the draft and moves it to Published. It becomes the latest and replaces the old version in search.

| After step | Versions              | Latest and shown in search |
| ---------- | --------------------- | -------------------------- |
| 1          | First                 | First                      |
| 2          | First, second (Draft) | First                      |
| 3          | First, second         | Second                     |

If the latest version is later moved to a hidden stage, the newest visible version takes its place. [Versioning a Term](../../glossary/business-glossary.md#versioning-a-term) has the details.

## Example: a dataset that changes over time

`sales.orders` is ingested from Snowflake, and its owners add descriptions and tags in DataHub. The team wants to publish releases of it.

**Take the first snapshot.** The live dataset stays where it is and becomes HEAD:

```graphql
mutation {
  createVersionSnapshot(
    input: {
      urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.orders,PROD)"
    }
  ) {
    version
    snapshot {
      urn
    }
  }
}
```

DataHub creates the version set and returns version `1`, with the URN of the snapshot.

**Keep working.** Ingestion adds a column, and an owner rewrites the description. Both changes go to the live dataset. Version 1 still has the old columns and description.

**Release again.** The same call now returns version `2`, which includes the new column and description.

**Fix a mistake.** If someone tries to edit version 1, DataHub rejects the change. To release a fix, edit the live dataset and take another snapshot. DataHub has no call to restore an old version over the live one.

**Read a version.** Pass the live URN and the version you want:

```graphql
query {
  resolveVersion(
    urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.orders,PROD)"
    version: "1"
  ) {
    urn
  }
}
```

| You ask for | You get          |
| ----------- | ---------------- |
| `"1"`       | Version 1        |
| `"latest"`  | Version 2        |
| `"HEAD"`    | The live dataset |

Always look up a version this way, or keep the URN you got back. Don't build a snapshot's URN yourself, because its format may change.

### Choosing labels

DataHub numbers snapshots `1`, `2`, `3` unless you supply your own labels, such as semantic versions. The first snapshot decides which of the two an asset uses, and you can't mix them later. With your own labels you also pass a `sortId`, which tells DataHub how to order them:

```graphql
mutation {
  createVersionSnapshot(
    input: {
      urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.customers,PROD)"
      snapshotVersion: { version: "1.3.0", sortId: "001.003.000" }
    }
  ) {
    version
  }
}
```

Each new version must sort after the current latest, so you can't add an older release afterwards. [Labels and ordering](../../advanced/version-snapshots.md#labels-and-ordering) has the exact rules.

## Example: a data product release

A snapshot of a data product records which version of each asset it shipped with. Say the live data product `sales_analytics` contains three assets:

- `sales.orders`, whose latest snapshot is version 2;
- `churn_model_3`, one of the linked MLflow versions;
- `sales.returns`, a dataset that has never been snapshotted.

Snapshot the assets that changed first, then the data product. The new snapshot, version 1 of `sales_analytics`, contains:

| Asset in the live data product | Asset in version 1              | Why                                                           |
| ------------------------------ | ------------------------------- | ------------------------------------------------------------- |
| `sales.orders`                 | `sales.orders`, version 2       | It has snapshots, so the release points at the latest one.    |
| `churn_model_3`                | `churn_model_3`                 | It is already one particular version, so it is kept as it is. |
| `sales.returns`                | `sales.returns`, the live asset | It has no snapshot to point at.                               |

The live data product doesn't change. It still contains the live `sales.orders`.

Later the team takes version 3 of `sales.orders` and then version 2 of `sales_analytics`. The new release points at `sales.orders` version 3, and the first release still points at version 2.

**Snapshot the assets first.** Taking a snapshot of a data product never takes snapshots of its assets. Because `sales.returns` had none, version 1 of the data product shows `sales.returns` as it is today, not as it was at release. To avoid that, snapshot `sales.returns` before the data product. The result of `createVersionSnapshot` lists what happened to such references under `pins`: `PINNED` ones point at a snapshot, and `LIVE` ones still point at a live asset.

The same rule covers everything a snapshot refers to. A glossary term that has snapshots is replaced by its latest one. Owners, tags and domains always refer to the live entity.

## Finding versions

**Search shows one result per asset.** For linked versions it is the latest version. For an asset with snapshots it is the live asset, and its snapshots stay out of search, autocomplete and browse. Every version still opens directly by its URN.

**To see all versions of an asset**, search its version set with [`versionsSearch`](../../advanced/version-snapshots.md#graphql). For linked versions, you can also open the versions list from the asset's page in the UI.

**Lifecycle stages work differently for the two ways.** A linked version in a hidden stage is never the latest, as shown [above](#approving-a-version-before-it-becomes-the-latest). Snapshots don't need a stage. Don't hide the live asset to make search show its snapshot: that takes the asset out of default search altogether.

## What to expect from a snapshot

**It holds metadata, not data.** A snapshot copies the asset's description, schema, column metadata, ownership, tags, terms, domain and properties. It leaves out things that describe the live asset's situation, such as its lifecycle stage, deprecation and forms. Administrators can change [what is copied](../../advanced/version-snapshots.md#snapshot-policies).

**It is quiet.** A snapshot has no lineage, and changes made to the live asset don't spread to it. Look at the live asset for lineage and for new assertion results.

**The same people can see it.** Access to a snapshot follows the live asset. Someone who loses access to the asset also loses access to its snapshots.

**It is taken only when you ask.** DataHub never creates a snapshot on its own. Some teams take one at each release, and others after every meaningful update from their pipeline. If you write metadata just before the snapshot, [wait for the write to finish](../../advanced/version-snapshots.md#creating-snapshots-safely).

You can snapshot datasets, data products, glossary terms, ML models, AI agents, APIs, agent skills and assertions. Use the [OpenAPI endpoints](../../advanced/version-snapshots.md#openapi) for AI agents and agent skills.

## Removing versions

To delete an asset's whole snapshot history, use `deleteVersionSet`. It permanently deletes the version set and all its snapshots, and keeps the live asset as an ordinary, unversioned one:

```graphql
mutation {
  deleteVersionSet(input: { versionSet: "<version set urn>" }) {
    deletedSnapshots
  }
}
```

You can also delete a single snapshot like any other entity. Before you do, check whether something still points at it, such as a data product release, because that reference will lead nowhere afterwards.

Don't hard delete a live asset that has snapshots. They would be left behind with no way to look them up by version. Call `deleteVersionSet` with `deleteHead: true` instead, which deletes the asset together with its history. [Deleting](../../advanced/version-snapshots.md#deleting) covers the details.

To take a linked version out of its set without deleting it, use `unlinkAssetVersion`. If it was the latest, the version before it becomes the latest.

## API calls at a glance

| Call                    | What it does                                                                    |
| ----------------------- | ------------------------------------------------------------------------------- |
| `createVersionSnapshot` | Takes a snapshot of a live asset                                                |
| `resolveVersion`        | Returns one version of an asset                                                 |
| `batchResolveVersions`  | Does the same for up to 1000 assets                                             |
| `listCurrentVersions`   | Lists the versioned live assets of one type, each with its latest version       |
| `deleteVersionSet`      | Deletes an asset's snapshots and their version set                              |
| `linkAssetVersion`      | Adds an entity to a version set as its latest version                           |
| `unlinkAssetVersion`    | Removes a linked version from its set                                           |
| `versionSet`            | Reads a version set, its latest version and, with `versionsSearch`, all of them |

`resolveVersion` with `latest` or `HEAD` returns an unversioned asset itself, so a client can call it without first checking whether the asset has versions. For linked versions, pass the URN of any version in the set with `latest` or a label. They have no `HEAD`, so asking for it returns nothing.

If several people or jobs may release the same asset, pass `expectedLatest` to `createVersionSnapshot`. The call then fails if someone else released a version first.

[Version Snapshots](../../advanced/version-snapshots.md) has the full reference: OpenAPI endpoints, permissions, error codes, limits and rollout steps.
