# VersionSet

The VersionSet entity groups together the versions of a single logical asset, such as the versions of an ML model or the releases of a dataset. It keeps track of which version is the latest.

A version set contains one of the following:

- **Linked versions**: Separate entities that are versions of the same asset. They are linked by an ingestion source, a user or an API call.
- **Snapshots**: Read-only copies of a live entity, together with the live entity itself. DataHub creates and maintains the version set when you take a snapshot.

To learn when to use each of them, see the [Entity Versioning](../../../features/feature-guides/entity-versioning.md) guide.

## Identity

Version sets are identified by two pieces of information:

- **ID**: A unique identifier for the version set. Ingestion sources typically generate a GUID from the platform and asset name. If you create a version set yourself, you can choose any ID.
- **Entity Type**: The type of entities that are grouped in this version set (e.g., `mlModel`, `dataset`). All entities within a single version set must be of the same type.

An example of a version set identifier is `urn:li:versionSet:(abc123def456,mlModel)`.

The URN structure follows the pattern: `urn:li:versionSet:(<id>,<entityType>)` where:

- `<id>` is a unique identifier string
- `<entityType>` is the entity type being versioned (e.g., `mlModel`, `dataset`)

## Important Capabilities

### Version Set Properties

Version sets maintain metadata about the collection of versioned entities through the `versionSetProperties` aspect. This aspect contains:

#### Latest Version Tracking

The `latest` field contains the URN of the latest version. DataHub updates it when a newer version is added. A version in a hidden [lifecycle stage](../../../glossary/business-glossary.md#lifecycle-stages), such as Draft, does not become the latest until it moves to a visible stage.

#### Live Entity

If the version set contains snapshots, the `head` field contains the URN of the live entity that they were taken from. The live entity has the version label `HEAD` and is never the latest version. DataHub manages this field, and it is empty for linked versions.

#### Versioning Scheme

The `versioningScheme` field determines who provides the `sortId` that orders the versions in the set:

- **LEXICOGRAPHIC_STRING**: You or the ingestion source provide the `sortId`. Sort IDs are compared as text, so pad numbers with zeros. For example, use `001.009.000` and `001.010.000` for versions `1.9.0` and `1.10.0`.
- **ALPHANUMERIC_GENERATED_BY_DATAHUB**: DataHub generates the `sortId`, and each new version is placed after the latest one. The `linkAssetVersion` GraphQL mutation and the UI use this scheme.

The versioning scheme can't be changed after the version set is created. `linkAssetVersion` can't add versions to a set that uses `LEXICOGRAPHIC_STRING`, such as those created by the MLflow source.

#### Custom Properties

Like other DataHub entities, version sets support custom properties for storing additional metadata specific to your use case.

<details>
<summary>Python SDK: Add custom properties to a version set</summary>

```python
{{ inline /metadata-ingestion/examples/library/version_set_add_properties.py show_path_as_comment }}
```

</details>

### Version Properties

Each version belongs to its version set through the `versionProperties` aspect on the versioned entity. This aspect contains:

- **versionSet**: URN of the version set this entity belongs to
- **version**: The label of the version, such as `1.0.0`. It must be unique within the version set
- **sortId**: The identifier used to order the versions in the set. It must be unique within the version set
- **aliases**: Alternative labels for the version, such as `stable` or `champion`
- **comment**: Optional documentation about what this version represents
- **isLatest**: Whether this is the latest version. DataHub maintains this field, so leave it unset when you write the aspect
- **isSnapshot**: Whether this version is a snapshot. DataHub maintains this field
- **sourceCreatedTimestamp** and **metadataCreatedTimestamp**: When the version was created in the source system and in DataHub

### Linking a Version

To add a version to an existing set, write its `versionProperties`. If its `sortId` sorts after the current latest version, DataHub makes it the latest.

<details>
<summary>Python SDK: Link an entity to a version set</summary>

```python
{{ inline /metadata-ingestion/examples/library/version_set_link_entity.py show_path_as_comment }}
```

</details>

### Creating a New Version Set

To create a version set, link the first version to a new version set URN. DataHub creates the version set for you. You can then add custom properties to it.

<details>
<summary>Python SDK: Create a version set by linking the first entity</summary>

```python
{{ inline /metadata-ingestion/examples/library/version_set_create.py show_path_as_comment }}
```

</details>

### Managing Multiple Versions

As you create new versions of an asset, link each one to the same version set with a different label and `sortId`.

<details>
<summary>Python SDK: Link multiple versions to a version set</summary>

```python
{{ inline /metadata-ingestion/examples/library/version_set_link_multiple_versions.py show_path_as_comment }}
```

</details>

### Taking Snapshots

Use the `createVersionSnapshot` GraphQL mutation or the OpenAPI endpoint to take a snapshot of a live entity. See [Using Snapshots](../../../features/feature-guides/entity-versioning.md#using-snapshots).

### Querying Version Sets and Versioned Entities

You can query a version set to find its latest version or list all of its versions.

<details>
<summary>Python SDK: Query a version set and its versions</summary>

```python
{{ inline /metadata-ingestion/examples/library/version_set_query.py show_path_as_comment }}
```

</details>

#### Querying via REST API

The standard DataHub REST APIs can be used to retrieve version set entities and their properties.

<details>
<summary>Fetch version set entity via REST API</summary>

```bash
# Fetch a version set by URN
curl 'http://localhost:8080/entities/urn%3Ali%3AversionSet%3A(abc123def456,mlModel)'

# Get all entities in a version set using relationships
curl 'http://localhost:8080/relationships?direction=INCOMING&urn=urn%3Ali%3AversionSet%3A(abc123def456,mlModel)&types=VersionOf'
```

</details>

#### Querying via GraphQL

The `versionsSearch` field returns the versions in the set, from newest to oldest:

<details>
<summary>GraphQL: Query version set with all versions</summary>

```graphql
query {
  versionSet(urn: "urn:li:versionSet:(abc123def456,mlModel)") {
    urn
    latestVersion {
      urn
      ... on MLModel {
        properties {
          name
          description
        }
      }
    }
    versionsSearch(input: { query: "*", start: 0, count: 10 }) {
      total
      searchResults {
        entity {
          urn
          ... on MLModel {
            versionProperties {
              version {
                versionTag
              }
              comment
              isLatest
              created {
                time
              }
            }
          }
        }
      }
    }
  }
}
```

</details>

## Integration Points

### Relationships with Other Entities

Versioned entities, such as datasets and ML models, have a `VersionOf` relationship to their version set.

### Supported Versioned Entities

The following entity types can be versioned: `dataset`, `dataProduct`, `glossaryTerm`, `mlModel`, `assertion`, `api`, `aiAgent` and `agentSkill`.

### Feature Flags

Entity versioning is off by default. To enable it, set `ENTITY_VERSIONING_ENABLED=true` on `datahub-gms`. To use snapshots, follow the steps in [Enabling Snapshots](../../../advanced/version-snapshots.md#enabling-snapshots).

### Ingestion Connector Usage

Several ingestion connectors automatically create and manage version sets:

- **MLflow**: Creates version sets for Registered Models, with each Model Version linked to the version set
- **Vertex AI**: Creates a version set for each model, with each model version linked to it
- **Langfuse**: Creates a version set for each prompt, with each prompt version linked to it
- **Custom Connectors**: You can create version sets programmatically in custom ingestion sources

## Notable Exceptions

### Single Entity Type Constraint

A version set can only contain entities of a single type. This is enforced through the `entityType` field in the version set key. You cannot mix different entity types (e.g., datasets and ML models) in the same version set.

### Authorization

Linking or unlinking a version requires the **Edit Entity** privilege on both the version set and the versioned entity. Linking a newer version also requires it on the version that is currently the latest.

### Version Label Uniqueness

Each version in a version set needs its own label and `sortId`. DataHub rejects a version that reuses one.

### Deletion Behavior

Before you delete a linked version, unlink it from its version set with the `unlinkAssetVersion` GraphQL mutation. If it was the latest version, the version before it becomes the latest.

A version set with snapshots can't be deleted directly. Use the `deleteVersionSet` GraphQL mutation, which deletes the version set together with its snapshots. See [Deleting Snapshots](../../../features/feature-guides/entity-versioning.md#deleting-snapshots).

### Search and Discovery

By default, search returns only the latest linked version of an asset, or the live entity if the asset has snapshots. To list all versions, use `versionsSearch` as shown [above](#querying-via-graphql).
