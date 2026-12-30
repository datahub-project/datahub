---
title: "Entity Versioning"
description: "Use Entity Versioning in DataHub to keep each released version of a dataset, data product, model or glossary term, and return to any of them later."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# About DataHub Entity Versioning

<FeatureAvailability/>

Entity Versioning lets you keep multiple versions of the same asset in DataHub. The asset can keep changing, while anyone who relies on an earlier version can still find it and see its metadata as it was.

Entity Versioning can help you:

- Release a dataset or data product to consumers, and let them stay on the version they built against
- Record exactly which version of each asset went into a data product release
- Keep previous definitions and schemas for audits, without cluttering search results

There are two ways to version an asset:

- **Linked versions**: Each version is already a separate entity in DataHub, such as the versions of a model in MLflow. You link them together so that DataHub knows they are versions of the same thing.
- **Snapshots**: There is a single entity that changes over time, such as a Snowflake table. When it's ready to release, you take a snapshot, and DataHub saves a read-only copy of its metadata.

In both cases, the versions of an asset are grouped in a **version set**. The newest version in the set is marked as the **latest**.

|                                | Linked versions                                | Snapshots                                            |
| ------------------------------ | ---------------------------------------------- | ---------------------------------------------------- |
| **Best for**                   | Models, yearly tables, reviewed glossary terms | Datasets and data products that are updated in place |
| **Can a version be edited?**   | Yes                                            | No                                                   |
| **What appears in search**     | The latest version                             | The live asset                                       |
| **Where you can work with it** | UI, API and ingestion                          | API                                                  |

An asset can use linked versions or snapshots, but not both. Entity Versioning supports Datasets, Data Products, Glossary Terms, ML Models, Assertions, APIs, AI Agents and Agent Skills.

## Entity Versioning Setup, Prerequisites, and Permissions

Entity Versioning is off by default. To enable linked versions, set `ENTITY_VERSIONING_ENABLED=true` on the `datahub-gms` container.

Snapshots have a second variable, `ENTITY_SNAPSHOTTING_ENABLED`, which must be set on several DataHub components and stay on once you have taken snapshots. Follow the steps in [Enabling Snapshots](../../advanced/version-snapshots.md#enabling-snapshots).

What you need to work with versions:

- **Edit Entity** metadata privilege on an asset to take a snapshot of it. To link a version, you need this privilege on the asset, on the version set, and on the version that is currently the latest.
- **View Entity Page** metadata privilege on an asset to view its snapshots.
- **Delete** metadata privilege on an asset to delete its snapshots.

You can grant these privileges by creating a new [Metadata Policy](../../authorization/policies.md).

## Using Linked Versions

### Linking Versions During Ingestion

Some ingestion sources, including [MLflow](../../generated/ingestion/sources/mlflow.md) and [Vertex AI](../../generated/ingestion/sources/vertexai.md), link model versions for you. For example, when version 2 of the model `churn_model` is registered in MLflow, the next ingestion run adds `churn_model_2` to the same version set as `churn_model_1` and marks it as the latest.

### Linking Versions in the UI

You can link versions of Datasets, ML Models, and APIs from their entity pages. Say you have one table for each year, `orders_2025` and `orders_2026`. Start with the oldest:

1. Go to the page for `orders_2025`, click the menu dots on the top right, and select **Link a Newer Version**.
2. Enter a **Version Name**, such as `2025`. Leave **Previous Version** empty, since this is the first version.
3. Click **Create**.
4. Go to the page for `orders_2026` and repeat these steps, this time choosing `orders_2025` as the **Previous Version**.

`orders_2026` is now the latest version, and the one that appears in search. To see all versions, hover over the version label next to the name of either table.

To remove the latest version from its version set, select **Unlink from Previous Version** in the same menu. The version before it becomes the latest again.

### Linking Versions Using the API

Use the `linkAssetVersion` mutation to do the same from a script. The first call creates the version set, with an ID that you choose (`orders` in this example):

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

Each asset you link becomes the latest version, so link them from oldest to newest. Give each version a different label. For Python examples, see [VersionSet](../../generated/metamodel/entities/versionSet.md).

### Reviewing a Version Before Release

A version in a hidden [lifecycle stage](../../glossary/business-glossary.md#lifecycle-stages), such as **Draft**, is never the latest. This lets you prepare a new version while everyone else continues to see the approved one.

Glossary Terms work this way out of the box. When you select **New version** on a Term, DataHub creates a copy in the Draft stage. Once you move it to **Published**, it becomes the latest version and replaces the previous one in search. See [Versioning a Term](../../glossary/business-glossary.md#versioning-a-term).

## Using Snapshots

You keep working on the live asset as usual, and take a snapshot each time you want to release a version. The examples below use the `sales.orders` table from Snowflake.

### Taking a Snapshot

Use the `createVersionSnapshot` mutation with the URN of the live asset:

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

This creates version `1`. The snapshot includes the asset's description, schema, owners, tags, glossary terms, domain and properties. It contains metadata only, not the data in the table.

You can now continue to edit `sales.orders`, and ingestion can continue to update it. Version `1` stays the same. The next time you call `createVersionSnapshot`, you'll get version `2`.

A snapshot can't be edited. If you find a mistake in one, fix the live asset and take another snapshot.

:::tip
If a pipeline takes a snapshot right after it writes metadata, make sure that the write has finished first. [Creating a Snapshot From a Pipeline](../../advanced/version-snapshots.md#creating-a-snapshot-from-a-pipeline) shows how.
:::

### Using Your Own Version Labels

DataHub numbers snapshots `1`, `2`, `3` and so on. To use your own labels, such as semantic versions, provide a `version` and a `sortId`:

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

The `sortId` tells DataHub how to order your versions. It is compared as text, so pad numbers with zeros. Without the padding, `1.10.0` would sort before `1.9.0`. Each new version must sort after the latest one.

Decide on your labels before you take the first snapshot of an asset, because you can't switch between numbered versions and your own labels later.

### Finding a Version

Use the `resolveVersion` query with the URN of the live asset and the version you want:

```graphql
query {
  resolveVersion(
    urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.orders,PROD)"
    version: "1"
  ) {
    urn
    ... on Dataset {
      schemaMetadata {
        fields {
          fieldPath
        }
      }
    }
  }
}
```

`version` can be a label, `latest` for the newest snapshot, or `HEAD` for the live asset.

To list all versions of an asset, query its version set. The live asset is included in the results, with the version `HEAD`:

```graphql
query {
  dataset(
    urn: "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.orders,PROD)"
  ) {
    versionProperties {
      versionSet {
        urn
        versionsSearch(input: { query: "*", count: 100 }) {
          searchResults {
            entity {
              urn
              ... on Dataset {
                versionProperties {
                  version {
                    versionTag
                  }
                  isLatest
                }
              }
            }
          }
        }
      }
    }
  }
}
```

### Releasing a Data Product

A snapshot of a Data Product records which version of each asset was included in the release. For example, say the Data Product `sales_analytics` contains `sales.orders` and `sales.returns`. To release it:

1. Take a snapshot of `sales.orders` and of `sales.returns`.
2. Take a snapshot of `sales_analytics`.

The snapshot of `sales_analytics` contains the latest snapshot of each table. When you release a new version later, the earlier one continues to point to the snapshots it was released with.

:::note
Taking a snapshot of a Data Product does not take snapshots of the assets inside it. If an asset has no snapshot, the release points to the live asset, which can still change. To check, request `pins { from to status }` in the result of `createVersionSnapshot`: `PINNED` means that the release points to a snapshot, and `LIVE` means that it points to a live asset.
:::

### Deleting Snapshots

Before you delete snapshots, check that no Data Product release still points to them.

Use the `deleteVersionSet` mutation to permanently delete all snapshots of an asset. You can find the URN of the version set with the query in [Finding a Version](#finding-a-version).

```graphql
mutation {
  deleteVersionSet(input: { versionSet: "<version set urn>" }) {
    deletedSnapshots
  }
}
```

The live asset is kept. To delete it as well, hard delete it after this call. Don't hard delete the live asset first, because you can then no longer look up its snapshots by version.

You can also delete a single snapshot, the same way as any other entity.

## Additional Resources

- [Version Snapshots](../../advanced/version-snapshots.md): API reference, limits, error codes, and how to change what a snapshot includes
- [VersionSet](../../generated/metamodel/entities/versionSet.md): the entity that groups versions, with Python examples

### GraphQL

- [linkAssetVersion](../../../graphql/mutations.md#linkassetversion)
- [unlinkAssetVersion](../../../graphql/mutations.md#unlinkassetversion)
- [createGlossaryTermVersion](../../../graphql/mutations.md#createglossarytermversion)
- [createVersionSnapshot](../../../graphql/mutations.md#createversionsnapshot)
- [deleteVersionSet](../../../graphql/mutations.md#deleteversionset)
- [resolveVersion](../../../graphql/queries.md#resolveversion)
- [batchResolveVersions](../../../graphql/queries.md#batchresolveversions)
- [listCurrentVersions](../../../graphql/queries.md#listcurrentversions)
- [versionSet](../../../graphql/queries.md#versionset)

## FAQ and Troubleshooting

**Why can't I find a version in search?**

Search shows one result for each versioned asset, so that older versions don't crowd the results. For linked versions, this is the latest version. For snapshots, it is the live asset. You can still open any version using its URN.

**Who can see a snapshot?**

Anyone who can see the live asset. If someone loses access to the live asset, they lose access to its snapshots too.

**Can I restore an earlier snapshot?**

Not automatically. To go back to an earlier version, look it up with `resolveVersion` and apply its metadata to the live asset.

**Does a snapshot have lineage?**

No. Lineage is shown on the live asset only.

**How is this different from Schema History?**

[Schema History](../../schema-history.md) automatically tracks every change to a dataset's schema. Entity Versioning keeps the versions that you choose to release, along with the rest of their metadata, and gives each of them its own URN to refer to.

### Related Features

- [Data Products](../../dataproducts.md)
- [Business Glossary](../../glossary/business-glossary.md)
- [Schema History](../../schema-history.md)
