# VersionSnapshotPolicy
How createVersionSnapshot names and copies snapshots of one entity type, or of every type for the global policy (no entityType).


## Technical Reference Guide

The sections above provide an overview of how to use this entity. The following sections provide detailed technical information about how metadata is stored and represented in DataHub.

**Aspects** are the individual pieces of metadata that can be attached to an entity. Each aspect contains specific information (like ownership, tags, or properties) and is stored as a separate record, allowing for flexible and incremental metadata updates.

**Relationships** show how this entity connects to other entities in the metadata graph. These connections are derived from the fields within each aspect and form the foundation of DataHub's knowledge graph.

### Reading the Field Tables

Each aspect's field table includes an **Annotations** column that provides additional metadata about how fields are used:

- **⚠️ Deprecated**: This field is deprecated and may be removed in a future version. Check the description for the recommended alternative
- **Searchable**: This field is indexed and can be searched in DataHub's search interface
- **Searchable (fieldname)**: When the field name in parentheses is shown, it indicates the field is indexed under a different name in the search index. For example, `dashboardTool` is indexed as `tool`
- **→ RelationshipName**: This field creates a relationship to another entity. The arrow indicates this field contains a reference (URN) to another entity, and the name indicates the type of relationship (e.g., `→ Contains`, `→ OwnedBy`)

Fields with complex types (like `Edge`, `AuditStamp`) link to their definitions in the [Common Types](#common-types) section below.

### Aspects

#### versionSnapshotPolicyInfo

Python class: `VersionSnapshotPolicyInfoClass`

A version snapshot policy: either the rules for one entity type, or the global settings. The
policy's key id decides which: the entity type it covers ("dataset"), or "global".

A type with no policy can't be snapshotted (NOT_SNAPSHOTTABLE). Some rules are implicit and need
not be listed: versionProperties and status are never copied (a snapshot writes its own
versionProperties and starts live), status is always writable (so a snapshot can be
soft-deleted), and the key aspect and timeseries aspects are never copied.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| policy | union |  | The rules: an EntitySnapshotPolicy for a policy keyed by an entity type, a GlobalSnapshotPolicy f... |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "versionSnapshotPolicyInfo"
  },
  "name": "VersionSnapshotPolicyInfo",
  "namespace": "com.linkedin.versionset",
  "fields": [
    {
      "type": [
        {
          "type": "record",
          "name": "EntitySnapshotPolicy",
          "namespace": "com.linkedin.versionset",
          "fields": [
            {
              "type": "string",
              "name": "urnKeyField",
              "doc": "Key-aspect field that gets \"~\" and the label appended to name a snapshot (dataset \"name\":\nsales.orders becomes sales.orders~2). Must be a plain string field of the key aspect, not a URN\nor enum."
            },
            {
              "type": {
                "type": "array",
                "items": "string"
              },
              "name": "excludedAspects",
              "default": [],
              "doc": "Aspects not copied to a snapshot (deny list); every other non-timeseries aspect is copied."
            },
            {
              "type": {
                "type": "array",
                "items": "string"
              },
              "name": "writableAspects",
              "default": [],
              "doc": "Aspects a non-system caller may still write to an existing snapshot, besides status. Everything\nelse on a snapshot is read-only. versionProperties and the key aspect can't be writable."
            },
            {
              "type": {
                "type": "array",
                "items": "string"
              },
              "name": "includedRelationships",
              "default": [],
              "doc": "Relationships a snapshot keeps in the graph when they point at another snapshot (allow list),\ne.g. DataProductContains for a data product. VersionOf is always kept; every other edge of a\nsnapshot (lineage, edges to live entities, unlisted relationships) is dropped. Lineage\nrelationships and VersionOf can't be listed. Read when an edge is indexed, so a change reaches\nexisting snapshots only when they are reindexed."
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "VersionSnapshotColumnPolicy",
                  "namespace": "com.linkedin.versionset",
                  "fields": [
                    {
                      "type": {
                        "type": "array",
                        "items": "string"
                      },
                      "name": "excludedAspects",
                      "default": [],
                      "doc": "schemaField aspects not copied to a snapshot's columns. status is never copied and need not be\nlisted; snapshotProperties is written fresh on every column copy."
                    }
                  ],
                  "doc": "How a snapshot copies its columns (schemaField entities)."
                }
              ],
              "name": "columns",
              "default": null,
              "doc": "How a snapshot copies the schemaField entities its schemaMetadata names. Unset: columns are not\ncopied."
            }
          ],
          "doc": "How createVersionSnapshot names and copies snapshots of one entity type."
        },
        {
          "type": "record",
          "name": "GlobalSnapshotPolicy",
          "namespace": "com.linkedin.versionset",
          "fields": [
            {
              "type": {
                "type": "map",
                "values": "string"
              },
              "name": "settings",
              "default": {},
              "doc": "Global settings by name."
            }
          ],
          "doc": "Settings that apply to version snapshots of every type. These are rules of their own, not\ndefaults for the per-type policies. No setting is defined yet; the map is the place for future\nones, such as a configurable URN separator."
        }
      ],
      "name": "policy",
      "doc": "The rules: an EntitySnapshotPolicy for a policy keyed by an entity type, a\nGlobalSnapshotPolicy for the policy keyed \"global\"."
    }
  ],
  "doc": "A version snapshot policy: either the rules for one entity type, or the global settings. The\npolicy's key id decides which: the entity type it covers (\"dataset\"), or \"global\".\n\nA type with no policy can't be snapshotted (NOT_SNAPSHOTTABLE). Some rules are implicit and need\nnot be listed: versionProperties and status are never copied (a snapshot writes its own\nversionProperties and starts live), status is always writable (so a snapshot can be\nsoft-deleted), and the key aspect and timeseries aspects are never copied."
}
```





### Relationships

### [Global Metadata Model](https://github.com/datahub-project/static-assets/raw/main/imgs/datahub-metadata-model.png)
![Global Graph](https://github.com/datahub-project/static-assets/raw/main/imgs/datahub-metadata-model.png)


:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-models](https://github.com/datahub-project/datahub/tree/master/metadata-models) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
