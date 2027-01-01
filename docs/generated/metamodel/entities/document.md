# Document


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

#### documentInfo

Python class: `DocumentInfoClass`

Information about a document



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| customProperties | map | ✓ | Custom property bag. | Searchable |
| title | string |  | Optional title for the document. | Searchable |
| source | DocumentSource |  | Information about the external source of this document.  Only populated for third-party documents... |  |
| status | DocumentStatus | ✓ | Status of the document (published, unpublished.) |  |
| contents | DocumentContents | ✓ | Content of the document |  |
| created | [AuditStamp](#auditstamp) | ✓ | The time and actor who created the document. Search V3 does not index this stamp. The write is sy... | ⚠️ Deprecated, Searchable |
| lastModified | [AuditStamp](#auditstamp) | ✓ | The time and actor who last modified the document (any field). Search V3 does not index this stam... | ⚠️ Deprecated, Searchable |
| relatedAssets | RelatedAsset[] |  | Assets referenced by or related to this document. |  |
| relatedDocuments | RelatedDocument[] |  | Documents referenced by or related to this document. |  |
| parentDocument | ParentDocument |  | Parent article for this asset. |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "documentInfo",
    "schemaVersion": 3
  },
  "name": "DocumentInfo",
  "namespace": "com.linkedin.knowledge",
  "fields": [
    {
      "Searchable": {
        "/*": {
          "fieldType": "TEXT",
          "queryByDefault": true,
          "v3": {
            "copyToOther": true,
            "queryByDefault": false
          }
        }
      },
      "type": {
        "type": "map",
        "values": "string"
      },
      "name": "customProperties",
      "default": {},
      "doc": "Custom property bag."
    },
    {
      "Searchable": {
        "boostScore": 10.0,
        "enableAutocomplete": true,
        "fieldNameAliases": [
          "_entityName"
        ],
        "fieldType": "WORD_GRAM",
        "v3": {
          "lowercase": true,
          "mappings": [
            {
              "type": "KEYWORD"
            },
            {
              "subfield": "text",
              "type": "TEXT"
            },
            {
              "subfield": "stemmed",
              "type": "STEMMED"
            }
          ],
          "queryByDefault": true,
          "searchLabel": "name"
        }
      },
      "type": [
        "null",
        "string"
      ],
      "name": "title",
      "default": null,
      "doc": "Optional title for the document. "
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "DocumentSource",
          "namespace": "com.linkedin.knowledge",
          "fields": [
            {
              "Searchable": {
                "fieldType": "KEYWORD",
                "queryByDefault": false
              },
              "type": {
                "type": "enum",
                "symbolDocs": {
                  "EXTERNAL": "External - The document was ingested from an external source. ",
                  "NATIVE": "Created via the DataHub UI or API"
                },
                "name": "DocumentSourceType",
                "namespace": "com.linkedin.knowledge",
                "symbols": [
                  "NATIVE",
                  "EXTERNAL"
                ]
              },
              "name": "sourceType",
              "doc": "The type of the source (e.g., \"Confluence\", \"Notion\", \"Google Docs\", \"SharePoint\", \"Slack\")"
            },
            {
              "Searchable": {
                "fieldType": "KEYWORD",
                "queryByDefault": false,
                "v3": {
                  "queryByDefault": false,
                  "searchLabel": "externalUrl"
                }
              },
              "type": [
                "null",
                "string"
              ],
              "name": "externalUrl",
              "default": null,
              "doc": "URL to the external source where this document originated"
            },
            {
              "Searchable": {
                "fieldType": "KEYWORD",
                "queryByDefault": false,
                "v3": {
                  "boostScore": 2.0,
                  "lowercase": true,
                  "mappings": [
                    {
                      "type": "KEYWORD"
                    },
                    {
                      "subfield": "text",
                      "type": "TEXT"
                    },
                    {
                      "subfield": "stemmed",
                      "type": "STEMMED"
                    }
                  ],
                  "queryByDefault": true,
                  "searchLabel": "id"
                }
              },
              "type": [
                "null",
                "string"
              ],
              "name": "externalId",
              "default": null,
              "doc": "Unique identifier in the external system. Searchable in case we need to find ingested docs via filtering."
            }
          ],
          "doc": "Information about the source of a document, especially for externally sourced documents.\nThis record is embedded within DocumentInfo to track whether a document is first-party \n(created in DataHub) or third-party (ingested from external sources like Slack, Notion, etc.)"
        }
      ],
      "name": "source",
      "default": null,
      "doc": "Information about the external source of this document. \nOnly populated for third-party documents ingested from external systems."
    },
    {
      "type": {
        "type": "record",
        "name": "DocumentStatus",
        "namespace": "com.linkedin.knowledge",
        "fields": [
          {
            "Searchable": {
              "fieldType": "KEYWORD",
              "queryByDefault": false
            },
            "type": {
              "type": "enum",
              "symbolDocs": {
                "PUBLISHED": "Document is published and visible to others.",
                "UNPUBLISHED": "Document is not published to be consumed by others."
              },
              "name": "DocumentState",
              "namespace": "com.linkedin.knowledge",
              "symbols": [
                "PUBLISHED",
                "UNPUBLISHED"
              ],
              "doc": "The state of a document"
            },
            "name": "state",
            "doc": "The current visibility state of the document"
          }
        ],
        "doc": "Visibility status information for a document"
      },
      "name": "status",
      "doc": "Status of the document (published, unpublished.)"
    },
    {
      "type": {
        "type": "record",
        "name": "DocumentContents",
        "namespace": "com.linkedin.knowledge",
        "fields": [
          {
            "Searchable": {
              "fieldType": "RICH_TEXT",
              "v3": {
                "boostScore": 1.0,
                "mappings": [
                  {
                    "docValues": false,
                    "index": false,
                    "type": "KEYWORD"
                  },
                  {
                    "subfield": "text",
                    "type": "TEXT"
                  },
                  {
                    "subfield": "stemmed",
                    "type": "STEMMED"
                  }
                ],
                "queryByDefault": true,
                "searchLabel": "text"
              }
            },
            "type": "string",
            "name": "text",
            "doc": "The text contents of the document.\nThis needs to be added to semantic search! "
          }
        ],
        "doc": "The contents of a document"
      },
      "name": "contents",
      "doc": "Content of the document"
    },
    {
      "Searchable": {
        "/actor": {
          "fieldName": "creator",
          "fieldType": "URN",
          "queryByDefault": false,
          "v3": {
            "enabled": false
          }
        },
        "/time": {
          "fieldName": "createdAt",
          "fieldType": "DATETIME",
          "queryByDefault": false,
          "v3": {
            "enabled": false
          }
        }
      },
      "deprecated": "Use systemMetadata.aspectCreated instead.",
      "type": {
        "type": "record",
        "name": "AuditStamp",
        "namespace": "com.linkedin.common",
        "fields": [
          {
            "type": "long",
            "name": "time",
            "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
          },
          {
            "java": {
              "class": "com.linkedin.common.urn.Urn"
            },
            "type": "string",
            "name": "actor",
            "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
          },
          {
            "java": {
              "class": "com.linkedin.common.urn.Urn"
            },
            "type": [
              "null",
              "string"
            ],
            "name": "impersonator",
            "default": null,
            "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
          },
          {
            "type": [
              "null",
              "string"
            ],
            "name": "message",
            "default": null,
            "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
          }
        ],
        "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
      },
      "name": "created",
      "doc": "The time and actor who created the document.\nSearch V3 does not index this stamp. The write is systemMetadata.aspectCreated,\ncopied to _system.created.time and _system.created.actor."
    },
    {
      "Searchable": {
        "/actor": {
          "fieldName": "lastModifiedBy",
          "fieldType": "URN",
          "queryByDefault": false,
          "v3": {
            "enabled": false
          }
        },
        "/time": {
          "addToFilters": false,
          "fieldName": "lastModifiedAt",
          "fieldType": "DATETIME",
          "queryByDefault": false,
          "v3": {
            "enabled": false
          }
        }
      },
      "deprecated": "Use systemMetadata.aspectModified instead.",
      "type": "com.linkedin.common.AuditStamp",
      "name": "lastModified",
      "doc": "The time and actor who last modified the document (any field).\nSearch V3 does not index this stamp. The write is systemMetadata.aspectModified,\ncopied to _system.modified.time and _system.modified.actor."
    },
    {
      "type": [
        "null",
        {
          "type": "array",
          "items": {
            "type": "record",
            "name": "RelatedAsset",
            "namespace": "com.linkedin.knowledge",
            "fields": [
              {
                "Relationship": {
                  "entityTypes": [
                    "container",
                    "dataset",
                    "dataJob",
                    "dataFlow",
                    "dashboard",
                    "chart",
                    "application",
                    "mlModel",
                    "mlModelGroup",
                    "mlPrimaryKey",
                    "mlFeature",
                    "mlFeatureTable",
                    "dataProduct",
                    "domain",
                    "glossaryTerm",
                    "glossaryNode",
                    "tag",
                    "structuredProperty",
                    "metric",
                    "semanticModel"
                  ],
                  "name": "RelatedAsset"
                },
                "Searchable": {
                  "fieldName": "relatedAssets",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "java": {
                  "class": "com.linkedin.common.urn.Urn"
                },
                "type": "string",
                "name": "asset",
                "doc": "The asset referenced by or related to the document. "
              }
            ],
            "doc": "A data asset referenced by a document."
          }
        }
      ],
      "name": "relatedAssets",
      "default": null,
      "doc": "Assets referenced by or related to this document. "
    },
    {
      "type": [
        "null",
        {
          "type": "array",
          "items": {
            "type": "record",
            "name": "RelatedDocument",
            "namespace": "com.linkedin.knowledge",
            "fields": [
              {
                "Relationship": {
                  "entityTypes": [
                    "document"
                  ],
                  "name": "RelatedDocument"
                },
                "Searchable": {
                  "fieldName": "relatedDocuments",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "java": {
                  "class": "com.linkedin.common.urn.Urn"
                },
                "type": "string",
                "name": "document",
                "doc": "The document referenced by or related to the document. "
              }
            ],
            "doc": "An document referenced by or related to another document\nNote that this does NOT include child documents. "
          }
        }
      ],
      "name": "relatedDocuments",
      "default": null,
      "doc": "Documents referenced by or related to this document. "
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "ParentDocument",
          "namespace": "com.linkedin.knowledge",
          "fields": [
            {
              "Relationship": {
                "entityTypes": [
                  "document"
                ],
                "name": "IsChildOf"
              },
              "Searchable": {
                "fieldName": "parentDocument",
                "fieldType": "URN",
                "queryByDefault": false,
                "v3": {
                  "hasValuesFieldName": "hasParent",
                  "queryByDefault": false,
                  "searchLabel": "parent"
                }
              },
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": "string",
              "name": "document",
              "doc": "The hierarchical parent document for this document. "
            }
          ],
          "doc": "The parent document of the document. "
        }
      ],
      "name": "parentDocument",
      "default": null,
      "doc": "Parent article for this asset. "
    }
  ],
  "doc": "Information about a document"
}
```





#### okfProperties

Python class: `OkfPropertiesClass`

 An okfProperties without `raw` means the document is not (or no longer) an OKF concept; readers treat it like an absent aspect. When `raw` is present, `bundle`, `conceptId` and `type` are always set. 



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| bundle | OkfBundle |  | Bundle identity and format version. Concept identifiers are scoped to this bundle. |  |
| conceptId | string |  | Bundle-relative file path without the .md suffix, as defined by OKF. | Searchable (okfConceptId) |
| declaredId | string |  | The producer's own `id` key, unique only within its bundle; resolve it scoped to the bundle. | Searchable (okfDeclaredId) |
| type | string |  | Concept type, such as Guide, Table, Policy, or Runbook. | Searchable (okfType) |
| description | string |  | Description declared in frontmatter. | Searchable |
| status | string |  | Lifecycle status as written, conventionally draft, stable, or deprecated. | Searchable (okfStatus) |
| staleAfter | long |  | Absolute instant when the content becomes stale, in milliseconds since epoch. | Searchable (okfStaleAfter) |
| generated | [OkfStamp](#okfstamp) |  | Who or what produced the current content and, optionally, when. |  |
| verified | [OkfStamp](#okfstamp)[] |  | Independent verification events, normalized to a list. |  |
| raw | string |  | The original YAML frontmatter block, verbatim including delimiters. The only stored copy of the f... |  |
| revision | OkfRevision |  | The revision the concept was read at; the merge base for write-back. The file's location is bundl... |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "okfProperties",
    "schemaVersion": 2
  },
  "name": "OkfProperties",
  "namespace": "com.linkedin.okf",
  "fields": [
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "OkfBundle",
          "namespace": "com.linkedin.okf",
          "fields": [
            {
              "Searchable": {
                "addToFilters": false,
                "fieldName": "okfBundleLocation",
                "fieldType": "KEYWORD",
                "queryByDefault": false,
                "v3": {
                  "queryByDefault": false
                }
              },
              "type": "string",
              "name": "location",
              "doc": " Canonical URI of the bundle's location, without a branch or trailing slash for GitHub. "
            },
            {
              "Searchable": {
                "addToFilters": false,
                "fieldName": "okfBundleRootPath",
                "fieldType": "KEYWORD",
                "queryByDefault": false,
                "v3": {
                  "queryByDefault": false
                }
              },
              "type": "string",
              "name": "rootPath",
              "doc": " Bundle root relative to the location's root, without leading or trailing slashes; \".\" for a bundle at that root. "
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "okfVersion",
              "default": null,
              "doc": " Format version declared by okf_version in the bundle-root index.md frontmatter. "
            }
          ],
          "doc": " Identity and declared format version of an OKF knowledge bundle. "
        }
      ],
      "name": "bundle",
      "default": null,
      "doc": " Bundle identity and format version. Concept identifiers are scoped to this bundle. "
    },
    {
      "Searchable": {
        "fieldName": "okfConceptId",
        "fieldType": "KEYWORD",
        "queryByDefault": false,
        "v3": {
          "boostScore": 2.0,
          "lowercase": true,
          "mappings": [
            {
              "type": "KEYWORD"
            },
            {
              "subfield": "text",
              "type": "TEXT"
            },
            {
              "subfield": "stemmed",
              "type": "STEMMED"
            }
          ],
          "queryByDefault": true,
          "searchLabel": "id"
        }
      },
      "type": [
        "null",
        "string"
      ],
      "name": "conceptId",
      "default": null,
      "doc": " Bundle-relative file path without the .md suffix, as defined by OKF. "
    },
    {
      "Searchable": {
        "fieldName": "okfDeclaredId",
        "fieldType": "KEYWORD",
        "queryByDefault": false,
        "v3": {
          "boostScore": 2.0,
          "lowercase": true,
          "mappings": [
            {
              "type": "KEYWORD"
            },
            {
              "subfield": "text",
              "type": "TEXT"
            },
            {
              "subfield": "stemmed",
              "type": "STEMMED"
            }
          ],
          "queryByDefault": true,
          "searchLabel": "id"
        }
      },
      "type": [
        "null",
        "string"
      ],
      "name": "declaredId",
      "default": null,
      "doc": " The producer's own `id` key, unique only within its bundle; resolve it scoped to the bundle. "
    },
    {
      "Searchable": {
        "addToFilters": true,
        "fieldName": "okfType",
        "fieldType": "KEYWORD",
        "queryByDefault": false,
        "v3": {
          "queryByDefault": false
        }
      },
      "type": [
        "null",
        "string"
      ],
      "name": "type",
      "default": null,
      "doc": " Concept type, such as Guide, Table, Policy, or Runbook. "
    },
    {
      "Searchable": {
        "fieldType": "TEXT",
        "hasValuesFieldName": "hasDescription",
        "v3": {
          "mappings": [
            {
              "docValues": false,
              "index": false,
              "type": "KEYWORD"
            },
            {
              "subfield": "text",
              "type": "TEXT"
            },
            {
              "subfield": "stemmed",
              "type": "STEMMED"
            }
          ],
          "queryByDefault": true,
          "searchLabel": "description"
        }
      },
      "type": [
        "null",
        "string"
      ],
      "name": "description",
      "default": null,
      "doc": " Description declared in frontmatter. "
    },
    {
      "Searchable": {
        "addToFilters": true,
        "fieldName": "okfStatus",
        "fieldType": "KEYWORD",
        "queryByDefault": false,
        "v3": {
          "queryByDefault": false
        }
      },
      "type": [
        "null",
        "string"
      ],
      "name": "status",
      "default": null,
      "doc": " Lifecycle status as written, conventionally draft, stable, or deprecated. "
    },
    {
      "Searchable": {
        "fieldName": "okfStaleAfter",
        "fieldType": "DATETIME",
        "queryByDefault": false,
        "v3": {
          "queryByDefault": false
        }
      },
      "type": [
        "null",
        "long"
      ],
      "name": "staleAfter",
      "default": null,
      "doc": " Absolute instant when the content becomes stale, in milliseconds since epoch. "
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "OkfStamp",
          "namespace": "com.linkedin.okf",
          "fields": [
            {
              "type": "string",
              "name": "by",
              "doc": " Actor string as written, such as human:alice, process:nightly, or reference_agent/model. "
            },
            {
              "type": [
                "null",
                "long"
              ],
              "name": "at",
              "default": null,
              "doc": " Event time in milliseconds since epoch, when a valid timestamp with an offset is available. "
            }
          ],
          "doc": " A generation or verification event declared by an OKF producer. "
        }
      ],
      "name": "generated",
      "default": null,
      "doc": " Who or what produced the current content and, optionally, when. "
    },
    {
      "type": [
        "null",
        {
          "type": "array",
          "items": "com.linkedin.okf.OkfStamp"
        }
      ],
      "name": "verified",
      "default": null,
      "doc": " Independent verification events, normalized to a list. "
    },
    {
      "type": [
        "null",
        "string"
      ],
      "name": "raw",
      "default": null,
      "doc": " The original YAML frontmatter block, verbatim including delimiters. The only stored copy of the frontmatter: typed fields above are read from it, and write-back edits it in place. "
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "OkfRevision",
          "namespace": "com.linkedin.okf",
          "fields": [
            {
              "type": [
                "null",
                "string"
              ],
              "name": "ref",
              "default": null,
              "doc": " Branch or ref used to read the file. "
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "commit",
              "default": null,
              "doc": " Commit SHA for the imported revision, when available. "
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "blobSha",
              "default": null,
              "doc": " Git blob SHA for the imported file, when available. "
            }
          ],
          "doc": "The revision the concept was read at; the merge base for write-back. The file is\n`{conceptId}.md` under `bundle.rootPath` (omitted when \".\") in the repository at\n`bundle.location`, read at `ref`."
        }
      ],
      "name": "revision",
      "default": null,
      "doc": " The revision the concept was read at; the merge base for write-back. The file's location is bundle.location + bundle.rootPath + conceptId + .md. "
    }
  ],
  "doc": " An okfProperties without `raw` means the document is not (or no longer) an OKF concept; readers treat it like an absent aspect. When `raw` is present, `bundle`, `conceptId` and `type` are always set. "
}
```





#### documentSettings

Python class: `DocumentSettingsClass`

Settings specific to a document entity



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| showInGlobalContext | boolean | ✓ | Whether or not this document should be visible in the global context (e.g., global navigation, kn... | Searchable |
| lastModified | [AuditStamp](#auditstamp) |  | Last Modified Audit stamp | Searchable |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "documentSettings"
  },
  "name": "DocumentSettings",
  "namespace": "com.linkedin.knowledge",
  "fields": [
    {
      "Searchable": {
        "fieldType": "BOOLEAN",
        "queryByDefault": false
      },
      "type": "boolean",
      "name": "showInGlobalContext",
      "default": true,
      "doc": "Whether or not this document should be visible in the global context (e.g., global navigation, knowledge base search).\nWhen false, global search and the sidebar leave the document out by default, and its related assets still lead to it.\nThis is not access control: searches can still return it, for example a cross-entity search (searchAcrossEntities, scrollAcrossEntities, aggregateAcrossEntities, browseV2 or semanticSearchAcrossEntities) that filters on showInGlobalContext or sets includeHiddenLifecycleStages, or search with type DOCUMENT.\nWhen true, the document appears in the global documents space."
    },
    {
      "Searchable": {
        "/time": {
          "fieldName": "lastModifiedSettings",
          "fieldType": "DATETIME",
          "v3": {
            "enabled": false
          }
        }
      },
      "type": [
        "null",
        {
          "type": "record",
          "name": "AuditStamp",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "type": "long",
              "name": "time",
              "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
            },
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": "string",
              "name": "actor",
              "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
            },
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": [
                "null",
                "string"
              ],
              "name": "impersonator",
              "default": null,
              "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "message",
              "default": null,
              "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
            }
          ],
          "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
        }
      ],
      "name": "lastModified",
      "default": null,
      "doc": "Last Modified Audit stamp"
    }
  ],
  "doc": "Settings specific to a document entity"
}
```





#### status

Python class: `StatusClass`

The lifecycle status metadata of an entity, e.g. dataset, metric, feature, etc.
This aspect is used to represent soft deletes conventionally.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| removed | boolean | ✓ | Whether the entity has been removed (soft-deleted). Kept for backward compatibility. When lifecyc... | Searchable |
| lifecycleStage | string |  | The lifecycle stage of the entity, referencing a lifecycleStageType entity. When null, the entity... | Searchable |
| lifecycleLastUpdated | [AuditStamp](#auditstamp) |  | Attribution for the lifecycle stage transition — who moved the entity into its current stage and ... |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "status"
  },
  "name": "Status",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "Searchable": {
        "fieldType": "BOOLEAN"
      },
      "type": "boolean",
      "name": "removed",
      "default": false,
      "doc": "Whether the entity has been removed (soft-deleted).\nKept for backward compatibility. When lifecycleStage is set to a stage\nwith hideInSearch=true, this field is NOT automatically synced \u2014 the\nsearch layer uses lifecycleStage settings directly."
    },
    {
      "Searchable": {
        "fieldType": "KEYWORD",
        "queryByDefault": false
      },
      "java": {
        "class": "com.linkedin.common.urn.Urn"
      },
      "type": [
        "null",
        "string"
      ],
      "name": "lifecycleStage",
      "default": null,
      "doc": "The lifecycle stage of the entity, referencing a lifecycleStageType entity.\nWhen null, the entity is in its default active state (visible in search).\nWhen set, the referenced lifecycle stage's settings determine behavior\n(e.g., hideInSearch=true excludes the entity from default search results).\n\nUsers can override default filtering by explicitly filtering on this field."
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "AuditStamp",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "type": "long",
              "name": "time",
              "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
            },
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": "string",
              "name": "actor",
              "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
            },
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": [
                "null",
                "string"
              ],
              "name": "impersonator",
              "default": null,
              "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "message",
              "default": null,
              "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
            }
          ],
          "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
        }
      ],
      "name": "lifecycleLastUpdated",
      "default": null,
      "doc": "Attribution for the lifecycle stage transition \u2014 who moved the entity\ninto its current stage and when. Populated automatically by the\nsetLifecycleStage mutation; should be set by any code path that\nwrites the lifecycleStage field."
    }
  ],
  "doc": "The lifecycle status metadata of an entity, e.g. dataset, metric, feature, etc.\nThis aspect is used to represent soft deletes conventionally."
}
```





#### ownership

Python class: `OwnershipClass`

Ownership information of an entity.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| owners | Owner[] | ✓ | List of owners of the entity. |  |
| ownerTypes | map |  | Ownership type to Owners map, populated via mutation hook. | Searchable |
| lastModified | [AuditStamp](#auditstamp) | ✓ | Audit stamp containing who last modified the record and when. A value of 0 in the time field indi... |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "ownership"
  },
  "name": "Ownership",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "Owner",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "Relationship": {
                "entityTypes": [
                  "corpuser",
                  "corpGroup"
                ],
                "name": "OwnedBy"
              },
              "Searchable": {
                "addToFilters": true,
                "fieldName": "owners",
                "fieldType": "URN",
                "filterNameOverride": "Owned By",
                "hasValuesFieldName": "hasOwners",
                "queryByDefault": false,
                "v3": {
                  "hasValuesFieldName": "hasOwners",
                  "mappings": [
                    {
                      "type": "URN"
                    }
                  ],
                  "searchLabel": "owners"
                }
              },
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": "string",
              "name": "owner",
              "doc": "Owner URN, e.g. urn:li:corpuser:ldap, urn:li:corpGroup:group_name, and urn:li:multiProduct:mp_name\n(Caveat: only corpuser is currently supported in the frontend.)"
            },
            {
              "deprecated": true,
              "type": {
                "type": "enum",
                "symbolDocs": {
                  "BUSINESS_OWNER": "A person or group who is responsible for logical, or business related, aspects of the asset.",
                  "CONSUMER": "A person, group, or service that consumes the data\nDeprecated! Use TECHNICAL_OWNER or BUSINESS_OWNER instead.",
                  "CUSTOM": "Set when ownership type is unknown or a when new one is specified as an ownership type entity for which we have no\nenum value for. This is used for backwards compatibility",
                  "DATAOWNER": "A person or group that is owning the data\nDeprecated! Use TECHNICAL_OWNER instead.",
                  "DATA_STEWARD": "A steward, expert, or delegate responsible for the asset.",
                  "DELEGATE": "A person or a group that overseas the operation, e.g. a DBA or SRE.\nDeprecated! Use TECHNICAL_OWNER instead.",
                  "DEVELOPER": "A person or group that is in charge of developing the code\nDeprecated! Use TECHNICAL_OWNER instead.",
                  "NONE": "No specific type associated to the owner.",
                  "PRODUCER": "A person, group, or service that produces/generates the data\nDeprecated! Use TECHNICAL_OWNER instead.",
                  "STAKEHOLDER": "A person or a group that has direct business interest\nDeprecated! Use TECHNICAL_OWNER, BUSINESS_OWNER, or STEWARD instead.",
                  "TECHNICAL_OWNER": "person or group who is responsible for technical aspects of the asset."
                },
                "deprecatedSymbols": {
                  "CONSUMER": true,
                  "DATAOWNER": true,
                  "DELEGATE": true,
                  "DEVELOPER": true,
                  "PRODUCER": true,
                  "STAKEHOLDER": true
                },
                "name": "OwnershipType",
                "namespace": "com.linkedin.common",
                "symbols": [
                  "CUSTOM",
                  "TECHNICAL_OWNER",
                  "BUSINESS_OWNER",
                  "DATA_STEWARD",
                  "NONE",
                  "DEVELOPER",
                  "DATAOWNER",
                  "DELEGATE",
                  "PRODUCER",
                  "CONSUMER",
                  "STAKEHOLDER"
                ],
                "doc": "Asset owner types"
              },
              "name": "type",
              "doc": "The type of the ownership"
            },
            {
              "Relationship": {
                "entityTypes": [
                  "ownershipType"
                ],
                "name": "ownershipType"
              },
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": [
                "null",
                "string"
              ],
              "name": "typeUrn",
              "default": null,
              "doc": "The type of the ownership\nUrn of type O"
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "OwnershipSource",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": {
                        "type": "enum",
                        "symbolDocs": {
                          "AUDIT": "Auditing system or audit logs",
                          "DATABASE": "Database, e.g. GRANTS table",
                          "FILE_SYSTEM": "File system, e.g. file/directory owner",
                          "ISSUE_TRACKING_SYSTEM": "Issue tracking system, e.g. Jira",
                          "MANUAL": "Manually provided by a user",
                          "OTHER": "Other sources",
                          "SERVICE": "Other ownership-like service, e.g. Nuage, ACL service etc",
                          "SOURCE_CONTROL": "SCM system, e.g. GIT, SVN"
                        },
                        "name": "OwnershipSourceType",
                        "namespace": "com.linkedin.common",
                        "symbols": [
                          "AUDIT",
                          "DATABASE",
                          "FILE_SYSTEM",
                          "ISSUE_TRACKING_SYSTEM",
                          "MANUAL",
                          "SERVICE",
                          "SOURCE_CONTROL",
                          "OTHER"
                        ]
                      },
                      "name": "type",
                      "doc": "The type of the source"
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "url",
                      "default": null,
                      "doc": "A reference URL for the source"
                    }
                  ],
                  "doc": "Source/provider of the ownership information"
                }
              ],
              "name": "source",
              "default": null,
              "doc": "Source information for the ownership"
            },
            {
              "Searchable": {
                "/actor": {
                  "fieldName": "ownerAttributionActors",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/source": {
                  "fieldName": "ownerAttributionSources",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/time": {
                  "fieldName": "ownerAttributionDates",
                  "fieldType": "DATETIME",
                  "queryByDefault": false
                }
              },
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "MetadataAttribution",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "long",
                      "name": "time",
                      "doc": "When this metadata was updated."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": "string",
                      "name": "actor",
                      "doc": "The entity (e.g. a member URN) responsible for applying the assocated metadata. This can\neither be a user (in case of UI edits) or the datahub system for automation."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "source",
                      "default": null,
                      "doc": "The DataHub source responsible for applying the associated metadata. This will only be filled out\nwhen a DataHub source is responsible. This includes the specific metadata test urn, the automation urn."
                    },
                    {
                      "type": {
                        "type": "map",
                        "values": "string"
                      },
                      "name": "sourceDetail",
                      "default": {},
                      "doc": "The details associated with why this metadata was applied. For example, this could include\nthe actual regex rule, sql statement, ingestion pipeline ID, etc."
                    }
                  ],
                  "doc": "Information about who, why, and how this metadata was applied"
                }
              ],
              "name": "attribution",
              "default": null,
              "doc": "Information about who, why, and how this metadata was applied"
            }
          ],
          "doc": "Ownership information"
        }
      },
      "name": "owners",
      "doc": "List of owners of the entity."
    },
    {
      "Searchable": {
        "/$key": {
          "fieldType": "MAP_ARRAY",
          "queryByDefault": false
        }
      },
      "type": [
        {
          "type": "map",
          "values": {
            "type": "array",
            "items": "string"
          }
        },
        "null"
      ],
      "name": "ownerTypes",
      "default": {},
      "doc": "Ownership type to Owners map, populated via mutation hook."
    },
    {
      "type": {
        "type": "record",
        "name": "AuditStamp",
        "namespace": "com.linkedin.common",
        "fields": [
          {
            "type": "long",
            "name": "time",
            "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
          },
          {
            "java": {
              "class": "com.linkedin.common.urn.Urn"
            },
            "type": "string",
            "name": "actor",
            "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
          },
          {
            "java": {
              "class": "com.linkedin.common.urn.Urn"
            },
            "type": [
              "null",
              "string"
            ],
            "name": "impersonator",
            "default": null,
            "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
          },
          {
            "type": [
              "null",
              "string"
            ],
            "name": "message",
            "default": null,
            "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
          }
        ],
        "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
      },
      "name": "lastModified",
      "default": {
        "actor": "urn:li:corpuser:unknown",
        "impersonator": null,
        "time": 0,
        "message": null
      },
      "doc": "Audit stamp containing who last modified the record and when. A value of 0 in the time field indicates missing data."
    }
  ],
  "doc": "Ownership information of an entity."
}
```





#### domains

Python class: `DomainsClass`

Links from an Asset to its Domains



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| domains | string[] | ✓ | The Domains attached to an Asset | Searchable, → AssociatedWith |
| domainAssociations | DomainAssociation[] |  | Additional per-domain association metadata such as attribution and propagation source. A superset... |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "domains",
    "schemaVersion": 2
  },
  "name": "Domains",
  "namespace": "com.linkedin.domain",
  "fields": [
    {
      "Relationship": {
        "/*": {
          "entityTypes": [
            "domain"
          ],
          "name": "AssociatedWith"
        }
      },
      "Searchable": {
        "/*": {
          "addToFilters": true,
          "fieldName": "domains",
          "fieldType": "URN",
          "filterNameOverride": "Domain",
          "hasValuesFieldName": "hasDomain",
          "v3": {
            "copyToOther": true,
            "searchLabel": "domains"
          }
        }
      },
      "type": {
        "type": "array",
        "items": "string"
      },
      "name": "domains",
      "doc": "The Domains attached to an Asset"
    },
    {
      "type": [
        "null",
        {
          "type": "array",
          "items": {
            "type": "record",
            "name": "DomainAssociation",
            "namespace": "com.linkedin.domain",
            "fields": [
              {
                "java": {
                  "class": "com.linkedin.common.urn.Urn"
                },
                "type": "string",
                "name": "domain",
                "doc": "Urn of the associated domain. Corresponds to an entry in the parallel domains array."
              },
              {
                "type": [
                  "null",
                  "string"
                ],
                "name": "context",
                "default": null,
                "doc": "Additional context about the association"
              },
              {
                "Searchable": {
                  "/actor": {
                    "fieldName": "domainAttributionActors",
                    "fieldType": "URN",
                    "queryByDefault": false
                  },
                  "/source": {
                    "fieldName": "domainAttributionSources",
                    "fieldType": "URN",
                    "queryByDefault": false
                  },
                  "/time": {
                    "fieldName": "domainAttributionDates",
                    "fieldType": "DATETIME",
                    "queryByDefault": false
                  }
                },
                "type": [
                  "null",
                  {
                    "type": "record",
                    "name": "MetadataAttribution",
                    "namespace": "com.linkedin.common",
                    "fields": [
                      {
                        "type": "long",
                        "name": "time",
                        "doc": "When this metadata was updated."
                      },
                      {
                        "java": {
                          "class": "com.linkedin.common.urn.Urn"
                        },
                        "type": "string",
                        "name": "actor",
                        "doc": "The entity (e.g. a member URN) responsible for applying the assocated metadata. This can\neither be a user (in case of UI edits) or the datahub system for automation."
                      },
                      {
                        "java": {
                          "class": "com.linkedin.common.urn.Urn"
                        },
                        "type": [
                          "null",
                          "string"
                        ],
                        "name": "source",
                        "default": null,
                        "doc": "The DataHub source responsible for applying the associated metadata. This will only be filled out\nwhen a DataHub source is responsible. This includes the specific metadata test urn, the automation urn."
                      },
                      {
                        "type": {
                          "type": "map",
                          "values": "string"
                        },
                        "name": "sourceDetail",
                        "default": {},
                        "doc": "The details associated with why this metadata was applied. For example, this could include\nthe actual regex rule, sql statement, ingestion pipeline ID, etc."
                      }
                    ],
                    "doc": "Information about who, why, and how this metadata was applied"
                  }
                ],
                "name": "attribution",
                "default": null,
                "doc": "Information about who, why, and how this domain was applied.\nsourceDetail may carry flags such as 'propagated'='true' when set via glossary tree propagation."
              }
            ],
            "doc": "Properties of an applied domain association."
          }
        }
      ],
      "name": "domainAssociations",
      "default": null,
      "doc": "Additional per-domain association metadata such as attribution and propagation source.\nA superset of the domains field; entries correspond by domain URN.\nInitial migration handled by the DomainsMigrationMutator;\nthe two fields are kept in sync via the DomainsSyncMutationHook."
    }
  ],
  "doc": "Links from an Asset to its Domains"
}
```





#### dataProducts

Python class: `DataProductsClass`

Links from an Asset to the Data Products it belongs to.

This aspect is a denormalized, search-only mirror of the authoritative membership stored on the
Data Product side (dataProductProperties.assets). It is maintained by DataProductAssetsSideEffect
so that assets can be filtered and faceted by Data Product in normal search, the same way domains
and applications work. Unlike those aspects there is intentionally no @Relationship here: the
authoritative graph edge (DataProductContains) already exists from the Data Product side, and a
second reverse edge would double-count.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| dataProducts | DataProductAssociation[] | ✓ | The Data Products this asset belongs to, including per-membership fields such as outputPort. | Searchable |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "dataProducts",
    "schemaVersion": 1
  },
  "name": "DataProducts",
  "namespace": "com.linkedin.dataproduct",
  "fields": [
    {
      "Searchable": {
        "/*/destinationUrn": {
          "addToFilters": true,
          "fieldName": "dataProduct",
          "fieldType": "URN",
          "filterNameOverride": "Data Product",
          "hasValuesFieldName": "hasDataProduct",
          "v3": {
            "copyToOther": true,
            "searchLabel": "dataProduct"
          }
        },
        "/*/outputPort": {
          "addToFilters": true,
          "fieldName": "isDataProductOutputPort",
          "fieldType": "BOOLEAN",
          "filterNameOverride": "Data Product Output Port",
          "queryByDefault": false
        }
      },
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "DataProductAssociation",
          "namespace": "com.linkedin.dataproduct",
          "fields": [
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": [
                "null",
                "string"
              ],
              "name": "sourceUrn",
              "default": null,
              "doc": "Urn of the source of this relationship edge.\nIf not specified, assumed to be the entity that this aspect belongs to."
            },
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": "string",
              "name": "destinationUrn",
              "doc": "Urn of the destination of this relationship edge."
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "AuditStamp",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "long",
                      "name": "time",
                      "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": "string",
                      "name": "actor",
                      "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "impersonator",
                      "default": null,
                      "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "message",
                      "default": null,
                      "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
                    }
                  ],
                  "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
                }
              ],
              "name": "created",
              "default": null,
              "doc": "Audit stamp containing who created this relationship edge and when"
            },
            {
              "type": [
                "null",
                "com.linkedin.common.AuditStamp"
              ],
              "name": "lastModified",
              "default": null,
              "doc": "Audit stamp containing who last modified this relationship edge and when"
            },
            {
              "type": [
                "null",
                {
                  "type": "map",
                  "values": "string"
                }
              ],
              "name": "properties",
              "default": null,
              "doc": "A generic properties bag that allows us to store specific information on this graph edge."
            },
            {
              "type": "boolean",
              "name": "outputPort",
              "default": false,
              "doc": "If set to true, this asset is an output port of the Data Product."
            }
          ],
          "doc": "Represents an association of assets to a Data Product."
        }
      },
      "name": "dataProducts",
      "doc": "The Data Products this asset belongs to, including per-membership fields such as outputPort."
    }
  ],
  "doc": "Links from an Asset to the Data Products it belongs to.\n\nThis aspect is a denormalized, search-only mirror of the authoritative membership stored on the\nData Product side (dataProductProperties.assets). It is maintained by DataProductAssetsSideEffect\nso that assets can be filtered and faceted by Data Product in normal search, the same way domains\nand applications work. Unlike those aspects there is intentionally no @Relationship here: the\nauthoritative graph edge (DataProductContains) already exists from the Data Product side, and a\nsecond reverse edge would double-count."
}
```





#### structuredProperties

Python class: `StructuredPropertiesClass`

Properties about an entity governed by StructuredPropertyDefinition



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| properties | StructuredPropertyValueAssignment[] | ✓ | Custom property bag. |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "structuredProperties"
  },
  "name": "StructuredProperties",
  "namespace": "com.linkedin.structured",
  "fields": [
    {
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "StructuredPropertyValueAssignment",
          "namespace": "com.linkedin.structured",
          "fields": [
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": "string",
              "name": "propertyUrn",
              "doc": "The property that is being assigned a value."
            },
            {
              "type": {
                "type": "array",
                "items": [
                  "string",
                  "double"
                ]
              },
              "name": "values",
              "doc": "The value assigned to the property."
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "AuditStamp",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "long",
                      "name": "time",
                      "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": "string",
                      "name": "actor",
                      "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "impersonator",
                      "default": null,
                      "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "message",
                      "default": null,
                      "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
                    }
                  ],
                  "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
                }
              ],
              "name": "created",
              "default": null,
              "doc": "Audit stamp containing who created this relationship edge and when"
            },
            {
              "type": [
                "null",
                "com.linkedin.common.AuditStamp"
              ],
              "name": "lastModified",
              "default": null,
              "doc": "Audit stamp containing who last modified this relationship edge and when"
            },
            {
              "Searchable": {
                "/actor": {
                  "fieldName": "structuredPropertyAttributionActors",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/source": {
                  "fieldName": "structuredPropertyAttributionSources",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/time": {
                  "fieldName": "structuredPropertyAttributionDates",
                  "fieldType": "DATETIME",
                  "queryByDefault": false
                }
              },
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "MetadataAttribution",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "long",
                      "name": "time",
                      "doc": "When this metadata was updated."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": "string",
                      "name": "actor",
                      "doc": "The entity (e.g. a member URN) responsible for applying the assocated metadata. This can\neither be a user (in case of UI edits) or the datahub system for automation."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "source",
                      "default": null,
                      "doc": "The DataHub source responsible for applying the associated metadata. This will only be filled out\nwhen a DataHub source is responsible. This includes the specific metadata test urn, the automation urn."
                    },
                    {
                      "type": {
                        "type": "map",
                        "values": "string"
                      },
                      "name": "sourceDetail",
                      "default": {},
                      "doc": "The details associated with why this metadata was applied. For example, this could include\nthe actual regex rule, sql statement, ingestion pipeline ID, etc."
                    }
                  ],
                  "doc": "Information about who, why, and how this metadata was applied"
                }
              ],
              "name": "attribution",
              "default": null,
              "doc": "Information about who, why, and how this metadata was applied"
            }
          ]
        }
      },
      "name": "properties",
      "doc": "Custom property bag."
    }
  ],
  "doc": "Properties about an entity governed by StructuredPropertyDefinition"
}
```





#### subTypes

Python class: `SubTypesClass`

Sub Types. Use this aspect to specialize a generic Entity
e.g. Making a Dataset also be a View or also be a LookerExplore



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| typeNames | string[] | ✓ | The names of the specific types. | Searchable |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "subTypes"
  },
  "name": "SubTypes",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "Searchable": {
        "/*": {
          "addToFilters": true,
          "fieldType": "KEYWORD",
          "filterNameOverride": "Sub Type",
          "queryByDefault": false
        }
      },
      "type": {
        "type": "array",
        "items": "string"
      },
      "name": "typeNames",
      "doc": "The names of the specific types."
    }
  ],
  "doc": "Sub Types. Use this aspect to specialize a generic Entity\ne.g. Making a Dataset also be a View or also be a LookerExplore"
}
```





#### dataPlatformInstance

Python class: `DataPlatformInstanceClass`

The specific instance of the data platform that this entity belongs to



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| platform | string | ✓ | Data Platform | Searchable |
| instance | string |  | Instance of the data platform (e.g. db instance) | Searchable (platformInstance) |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "dataPlatformInstance",
    "schemaVersion": 2
  },
  "name": "DataPlatformInstance",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "Searchable": {
        "addToFilters": true,
        "fieldType": "URN",
        "filterNameOverride": "Platform",
        "v3": {
          "copyToOther": true,
          "searchLabel": "platform"
        }
      },
      "java": {
        "class": "com.linkedin.common.urn.Urn"
      },
      "type": "string",
      "name": "platform",
      "doc": "Data Platform"
    },
    {
      "Searchable": {
        "addToFilters": true,
        "fieldName": "platformInstance",
        "fieldType": "URN",
        "filterNameOverride": "Platform Instance",
        "v3": {
          "copyToOther": true,
          "searchLabel": "platformInstance"
        }
      },
      "java": {
        "class": "com.linkedin.common.urn.Urn"
      },
      "type": [
        "null",
        "string"
      ],
      "name": "instance",
      "default": null,
      "doc": "Instance of the data platform (e.g. db instance)"
    }
  ],
  "doc": "The specific instance of the data platform that this entity belongs to"
}
```





#### browsePathsV2

Python class: `BrowsePathsV2Class`

Shared aspect containing a Browse Path to be indexed for an entity.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| path | BrowsePathEntry[] | ✓ | A valid browse path for the entity. This field is provided by DataHub by default. This aspect is ... | Searchable |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "browsePathsV2"
  },
  "name": "BrowsePathsV2",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "Searchable": {
        "/*/id": {
          "fieldName": "browsePathV2",
          "fieldType": "BROWSE_PATH_V2"
        }
      },
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "BrowsePathEntry",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "type": "string",
              "name": "id",
              "doc": "The ID of the browse path entry. This is what gets stored in the index.\nIf there's an urn associated with this entry, id and urn will be the same"
            },
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": [
                "null",
                "string"
              ],
              "name": "urn",
              "default": null,
              "doc": "Optional urn pointing to some entity in DataHub"
            }
          ],
          "doc": "Represents a single level in an entity's browsePathV2"
        }
      },
      "name": "path",
      "doc": "A valid browse path for the entity. This field is provided by DataHub by default.\nThis aspect is a newer version of browsePaths where we can encode more information in the path.\nThis path is also based on containers for a given entity if it has containers.\n\nThis is stored in elasticsearch as unit-separator delimited strings and only includes platform specific folders or containers.\nThese paths should not include high level info captured elsewhere ie. Platform and Environment."
    }
  ],
  "doc": "Shared aspect containing a Browse Path to be indexed for an entity."
}
```





#### globalTags

Python class: `GlobalTagsClass`

Tag aspect used for applying tags to an entity



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| tags | TagAssociation[] | ✓ | Tags associated with a given entity | Searchable, → TaggedWith |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "globalTags"
  },
  "name": "GlobalTags",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "Relationship": {
        "/*/tag": {
          "entityTypes": [
            "tag"
          ],
          "name": "TaggedWith"
        }
      },
      "Searchable": {
        "/*/tag": {
          "addToFilters": true,
          "boostScore": 0.5,
          "fieldName": "tags",
          "fieldType": "URN",
          "filterNameOverride": "Tagged With",
          "hasValuesFieldName": "hasTags",
          "queryByDefault": true,
          "v3": {
            "mappings": [
              {
                "type": "URN"
              }
            ],
            "queryByDefault": true,
            "searchLabel": "tags"
          }
        }
      },
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "TagAssociation",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "java": {
                "class": "com.linkedin.common.urn.TagUrn"
              },
              "type": "string",
              "name": "tag",
              "doc": "Urn of the applied tag"
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "context",
              "default": null,
              "doc": "Additional context about the association"
            },
            {
              "Searchable": {
                "/actor": {
                  "fieldName": "tagAttributionActors",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/source": {
                  "fieldName": "tagAttributionSources",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/time": {
                  "fieldName": "tagAttributionDates",
                  "fieldType": "DATETIME",
                  "queryByDefault": false
                }
              },
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "MetadataAttribution",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "long",
                      "name": "time",
                      "doc": "When this metadata was updated."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": "string",
                      "name": "actor",
                      "doc": "The entity (e.g. a member URN) responsible for applying the assocated metadata. This can\neither be a user (in case of UI edits) or the datahub system for automation."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "source",
                      "default": null,
                      "doc": "The DataHub source responsible for applying the associated metadata. This will only be filled out\nwhen a DataHub source is responsible. This includes the specific metadata test urn, the automation urn."
                    },
                    {
                      "type": {
                        "type": "map",
                        "values": "string"
                      },
                      "name": "sourceDetail",
                      "default": {},
                      "doc": "The details associated with why this metadata was applied. For example, this could include\nthe actual regex rule, sql statement, ingestion pipeline ID, etc."
                    }
                  ],
                  "doc": "Information about who, why, and how this metadata was applied"
                }
              ],
              "name": "attribution",
              "default": null,
              "doc": "Information about who, why, and how this metadata was applied"
            }
          ],
          "doc": "Properties of an applied tag. For now, just an Urn. In the future we can extend this with other properties, e.g.\npropagation parameters."
        }
      },
      "name": "tags",
      "doc": "Tags associated with a given entity"
    }
  ],
  "doc": "Tag aspect used for applying tags to an entity"
}
```





#### glossaryTerms

Python class: `GlossaryTermsClass`

Related business terms information



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| terms | GlossaryTermAssociation[] | ✓ | The related business terms |  |
| auditStamp | [AuditStamp](#auditstamp) | ✓ | Audit stamp containing who reported the related business term |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "glossaryTerms"
  },
  "name": "GlossaryTerms",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "GlossaryTermAssociation",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "Relationship": {
                "entityTypes": [
                  "glossaryTerm"
                ],
                "name": "TermedWith"
              },
              "Searchable": {
                "addToFilters": true,
                "boostScore": 0.5,
                "fieldName": "glossaryTerms",
                "fieldType": "URN",
                "filterNameOverride": "Glossary Term",
                "hasValuesFieldName": "hasGlossaryTerms",
                "includeSystemModifiedAt": true,
                "systemModifiedAtFieldName": "termsModifiedAt",
                "v3": {
                  "includeSystemModifiedAt": false,
                  "mappings": [
                    {
                      "type": "URN"
                    }
                  ],
                  "queryByDefault": true,
                  "searchLabel": "glossaryTerms"
                }
              },
              "java": {
                "class": "com.linkedin.common.urn.GlossaryTermUrn"
              },
              "type": "string",
              "name": "urn",
              "doc": "Urn of the applied glossary term"
            },
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": [
                "null",
                "string"
              ],
              "name": "actor",
              "default": null,
              "doc": "The user URN which will be credited for adding associating this term to the entity"
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "context",
              "default": null,
              "doc": "Additional context about the association"
            },
            {
              "Searchable": {
                "/actor": {
                  "fieldName": "termAttributionActors",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/source": {
                  "fieldName": "termAttributionSources",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/time": {
                  "fieldName": "termAttributionDates",
                  "fieldType": "DATETIME",
                  "queryByDefault": false
                }
              },
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "MetadataAttribution",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "long",
                      "name": "time",
                      "doc": "When this metadata was updated."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": "string",
                      "name": "actor",
                      "doc": "The entity (e.g. a member URN) responsible for applying the assocated metadata. This can\neither be a user (in case of UI edits) or the datahub system for automation."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "source",
                      "default": null,
                      "doc": "The DataHub source responsible for applying the associated metadata. This will only be filled out\nwhen a DataHub source is responsible. This includes the specific metadata test urn, the automation urn."
                    },
                    {
                      "type": {
                        "type": "map",
                        "values": "string"
                      },
                      "name": "sourceDetail",
                      "default": {},
                      "doc": "The details associated with why this metadata was applied. For example, this could include\nthe actual regex rule, sql statement, ingestion pipeline ID, etc."
                    }
                  ],
                  "doc": "Information about who, why, and how this metadata was applied"
                }
              ],
              "name": "attribution",
              "default": null,
              "doc": "Information about who, why, and how this metadata was applied"
            }
          ],
          "doc": "Properties of an applied glossary term."
        }
      },
      "name": "terms",
      "doc": "The related business terms"
    },
    {
      "type": {
        "type": "record",
        "name": "AuditStamp",
        "namespace": "com.linkedin.common",
        "fields": [
          {
            "type": "long",
            "name": "time",
            "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
          },
          {
            "java": {
              "class": "com.linkedin.common.urn.Urn"
            },
            "type": "string",
            "name": "actor",
            "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
          },
          {
            "java": {
              "class": "com.linkedin.common.urn.Urn"
            },
            "type": [
              "null",
              "string"
            ],
            "name": "impersonator",
            "default": null,
            "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
          },
          {
            "type": [
              "null",
              "string"
            ],
            "name": "message",
            "default": null,
            "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
          }
        ],
        "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
      },
      "name": "auditStamp",
      "doc": "Audit stamp containing who reported the related business term"
    }
  ],
  "doc": "Related business terms information"
}
```





#### semanticContent

Python class: `SemanticContentClass`

Semantic content for enabling vector similarity search.

This aspect stores chunked text and embedding vectors for any entity that supports semantic search. Generation of the data for this aspect should be built in tight collaboration with the embedding generator during semantic search query processing. Chunk determination and generation can happen somewhat independently
The data in this aspect is directly passed along to the semantic search index.

Design notes:
- Supports multiple embedding models (e.g., different providers or versions)
- Supports chunked content for long documents
- Text field is optional to support privacy-sensitive use cases where
  only embeddings (not source text) are shared with DataHub



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| embeddings | map | ✓ | Map of embedding profile key to embedding data. The key is the model identifier (e.g., cohere_emb... |  |
| refreshMarker | SemanticRefreshMarker |  | Write time of each watched path, keyed by watch key (aspect name, or "aspect#path"). Moves forwar... |  |
| skipReason | string |  | Set (with an empty embeddings map) when the embedding pipeline deliberately declined to embed thi... |  |
| skippedAt | long |  | Timestamp (milliseconds since epoch) when the skip decision was recorded. |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "semanticContent",
    "schemaVersion": 3
  },
  "name": "SemanticContent",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "type": {
        "type": "map",
        "values": {
          "type": "record",
          "name": "EmbeddingModelData",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "type": "string",
              "name": "modelVersion",
              "doc": "Full model identifier including provider.\nExamples: bedrock/cohere.embed-english-v3, openai/text-embedding-ada-002"
            },
            {
              "type": "long",
              "name": "generatedAt",
              "doc": "Timestamp when embeddings were generated (milliseconds since epoch)."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "sourceTextSha256",
              "default": null,
              "doc": "SHA-256 hex digest over the UTF-8 bytes of the exact resolved source text these embeddings\nwere generated from (the semanticText override when set, else the entity's body text).\nWritten by the client that generates the embeddings so consumers (e.g. coverage reporting)\ncan detect genuinely stale embeddings by comparing against a hash of the current resolved\ntext, instead of relying on modification timestamps that move on non-content writes.\nProfiles generated for a watched binding may leave it unset: current and refreshMarker track\ntheir freshness."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "chunkingStrategy",
              "default": null,
              "doc": "Description of the chunking strategy used.\nExamples: sentence_boundary_400t, fixed_512_chars, paragraph"
            },
            {
              "type": "int",
              "name": "totalChunks",
              "doc": "Total number of chunks."
            },
            {
              "type": [
                "null",
                "int"
              ],
              "name": "totalTokens",
              "default": null,
              "doc": "Estimated total token count across all chunks."
            },
            {
              "type": {
                "type": "array",
                "items": {
                  "type": "record",
                  "name": "EmbeddingChunk",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "int",
                      "name": "position",
                      "doc": "Zero-based position/index of this chunk within the document."
                    },
                    {
                      "type": {
                        "type": "array",
                        "items": "float"
                      },
                      "name": "vector",
                      "doc": "The embedding vector for this chunk.\nDimensionality depends on the model (e.g., 1024 for Cohere v3)."
                    },
                    {
                      "type": [
                        "null",
                        "int"
                      ],
                      "name": "characterOffset",
                      "default": null,
                      "doc": "Character offset from start of source text.\nUsed for highlighting and navigation. Optional for privacy."
                    },
                    {
                      "type": [
                        "null",
                        "int"
                      ],
                      "name": "characterLength",
                      "default": null,
                      "doc": "Character length of the chunk in source text.\nOptional for privacy-sensitive use cases."
                    },
                    {
                      "type": [
                        "null",
                        "int"
                      ],
                      "name": "tokenCount",
                      "default": null,
                      "doc": "Estimated token count for this chunk."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "text",
                      "default": null,
                      "doc": "Original text of this chunk.\nOPTIONAL: May be omitted for privacy-sensitive data sources\nwhere only embeddings should be stored, not source text."
                    }
                  ],
                  "doc": "A single chunk of text with its embedding vector.\n\nChunks enable semantic search over long documents by breaking them\ninto smaller, semantically coherent pieces that fit within model\ncontext windows."
                }
              },
              "name": "chunks",
              "doc": "Individual chunks with their embedding vectors."
            },
            {
              "type": [
                "null",
                {
                  "type": "enum",
                  "name": "SemanticVectorState",
                  "namespace": "com.linkedin.common",
                  "symbols": [
                    "READY",
                    "EXCLUDED",
                    "SKIPPED"
                  ],
                  "doc": "What an embedding profile stores. A missing profile key means absent, so absent is not a value."
                }
              ],
              "name": "vectorState",
              "default": null,
              "doc": "What this profile stores. Absent when the field is missing and there are no chunks.\nLegacy data with chunks and no value is read as READY."
            },
            {
              "type": [
                "null",
                {
                  "type": "enum",
                  "name": "SemanticWorkState",
                  "namespace": "com.linkedin.common",
                  "symbols": [
                    "NONE",
                    "PENDING",
                    "BUDGET_DEFERRED",
                    "QUARANTINED"
                  ],
                  "doc": "Outstanding work for an embedding profile, independent of whether vectors are stored."
                }
              ],
              "name": "workState",
              "default": null,
              "doc": "Outstanding work for this profile. Independent of vectorState."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "stateReason",
              "default": null,
              "doc": "Why the profile is excluded, skipped, deferred, or quarantined."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "policyVersion",
              "default": null,
              "doc": "Policy version that produced the current vector or work state."
            },
            {
              "type": [
                "null",
                "boolean"
              ],
              "name": "current",
              "default": null,
              "doc": "True when the stored vectors match the profile's bound content.\nUnset on legacy data."
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "SemanticRefreshMarker",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": {
                        "type": "map",
                        "values": {
                          "type": "record",
                          "name": "SemanticSourceToken",
                          "namespace": "com.linkedin.common",
                          "fields": [
                            {
                              "type": "long",
                              "name": "createdTime",
                              "doc": "Creation time of the source aspect in milliseconds since epoch. Rows written before the\nserver recorded a creation time use the change's audit time instead."
                            },
                            {
                              "type": "long",
                              "name": "version",
                              "doc": "Version of the source aspect that made the change. A delete records the deleted version plus\none, so it orders after the last version it removed."
                            }
                          ],
                          "doc": "One source aspect version that changed a watched path. Tokens are ordered by createdTime, then\nversion. createdTime is the source aspect's creation time, so a deleted and recreated aspect,\nwhose version numbers restart, still orders after every version of the deleted one."
                        }
                      },
                      "name": "sources",
                      "default": {}
                    }
                  ],
                  "doc": "Forward-only record of each content source's last change.\nThe map key is a watch key: the aspect name when a profile watches the whole aspect, or\n\"aspect#path\" when it watches one path of it, so profiles watching different paths of one\naspect keep separate clocks. The value names the source aspect version that changed that path.\nA later change keeps the larger token."
                }
              ],
              "name": "refreshMarker",
              "default": null,
              "doc": "The entity refresh marker these vectors represent."
            },
            {
              "type": [
                "null",
                "boolean"
              ],
              "name": "dirty",
              "default": null,
              "doc": "Set when a content write could not name a version or timestamp.\nA metadata-service write always has a timestamp, so this stays unset there."
            },
            {
              "type": [
                "null",
                "boolean"
              ],
              "name": "partial",
              "default": null,
              "doc": "True when the chunk cap cut this profile before hashing."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "contentHash",
              "default": null,
              "doc": "Hash of the capped chunk payload that was embedded.\nDistinct from sourceTextSha256, which covers the resolved source text.\nWritten by the client that sends the payload. The server compares it when present and does\nnot compute it for profiles it generates."
            },
            {
              "type": [
                "null",
                "int"
              ],
              "name": "vectorDimension",
              "default": null,
              "doc": "Dimension of the stored vectors."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "textVersion",
              "default": null,
              "doc": "Version of the text rendering these embeddings were generated from, as major.minor.\nSet by a generator that renders its source text from configuration. A major different from\nthe generator's current one means the text changed enough to re-embed; a minor change does\nnot. Unset when the writer does not version its text."
            }
          ],
          "doc": "Embedding data for a specific model.\nContains metadata about the embedding generation and the chunked vectors."
        }
      },
      "name": "embeddings",
      "doc": "Map of embedding profile key to embedding data.\nThe key is the model identifier (e.g., cohere_embed_v3, openai_ada_002).\nOne entity holds any number of profiles. A write of one key leaves the others in place."
    },
    {
      "type": [
        "null",
        "com.linkedin.common.SemanticRefreshMarker"
      ],
      "name": "refreshMarker",
      "default": null,
      "doc": "Write time of each watched path, keyed by watch key (aspect name, or \"aspect#path\").\nMoves forward only.\nA profile stores its own copy of the marker its vectors represent."
    },
    {
      "type": [
        "null",
        "string"
      ],
      "name": "skipReason",
      "default": null,
      "doc": "Set (with an empty embeddings map) when the embedding pipeline deliberately declined to\nembed this entity, so consumers can distinguish never-embeddable entities from indexing\nlag or failures. Values written today: EMPTY_TEXT (no resolved text),\nBELOW_MIN_TEXT_LENGTH (resolved text shorter than the recipe's min_text_length),\nNO_INDEXABLE_CONTENT (text partitioned to no indexable elements), PARTITION_TIMEOUT\n(partitioning exceeded the recipe's partition_timeout_seconds). Overwritten with real\nembeddings when the entity later becomes embeddable and is processed.\nLegacy entity-wide marker. A per-profile skip records its reason on that profile\nand does not write this field. A reader that sees any profile key ignores it."
    },
    {
      "type": [
        "null",
        "long"
      ],
      "name": "skippedAt",
      "default": null,
      "doc": "Timestamp (milliseconds since epoch) when the skip decision was recorded."
    }
  ],
  "doc": "Semantic content for enabling vector similarity search.\n\nThis aspect stores chunked text and embedding vectors for any entity that supports semantic search. Generation of the data for this aspect should be built in tight collaboration with the embedding generator during semantic search query processing. Chunk determination and generation can happen somewhat independently\nThe data in this aspect is directly passed along to the semantic search index.\n\nDesign notes:\n- Supports multiple embedding models (e.g., different providers or versions)\n- Supports chunked content for long documents\n- Text field is optional to support privacy-sensitive use cases where\n  only embeddings (not source text) are shared with DataHub"
}
```





#### semanticText

Python class: `SemanticTextClass`

Curated text that supersedes an entity's primary textual content as the
source for semantic-search embeddings.

When present, the embedding pipeline embeds this text instead of the
entity's own content (e.g. a document's `contents.text`); when absent,
embeddings fall back to that content. This lets the full body stay on the
entity while a concise, curated representation (e.g. a short summary plus
sample questions) drives retrieval.

This aspect is a curated embedding *source*. It is distinct from
`semanticContent`, which stores the embedding *vectors* produced by the
embedding pipeline.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| text | string | ✓ | The curated embedding-source text. Keyword-indexed (under the `semanticText` field, matching the ... | Searchable (semanticText) |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "semanticText",
    "schemaVersion": 2
  },
  "name": "SemanticText",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "Searchable": {
        "fieldName": "semanticText",
        "fieldType": "TEXT",
        "v3": {
          "boostScore": 1.0,
          "mappings": [
            {
              "docValues": false,
              "index": false,
              "type": "KEYWORD"
            },
            {
              "subfield": "text",
              "type": "TEXT"
            },
            {
              "subfield": "stemmed",
              "type": "STEMMED"
            }
          ],
          "queryByDefault": true,
          "searchLabel": "text"
        }
      },
      "type": "string",
      "name": "text",
      "doc": "The curated embedding-source text. Keyword-indexed (under the\n`semanticText` field, matching the field this aspect replaced on\n`DocumentContents`) so it is searchable alongside the entity's primary\ncontent."
    }
  ],
  "doc": "Curated text that supersedes an entity's primary textual content as the\nsource for semantic-search embeddings.\n\nWhen present, the embedding pipeline embeds this text instead of the\nentity's own content (e.g. a document's `contents.text`); when absent,\nembeddings fall back to that content. This lets the full body stay on the\nentity while a concise, curated representation (e.g. a short summary plus\nsample questions) drives retrieval.\n\nThis aspect is a curated embedding *source*. It is distinct from\n`semanticContent`, which stores the embedding *vectors* produced by the\nembedding pipeline."
}
```





#### institutionalMemory

Python class: `InstitutionalMemoryClass`

Institutional memory of an entity. This is a way to link to relevant documentation and provide description of the documentation. Institutional or tribal knowledge is very important for users to leverage the entity.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| elements | InstitutionalMemoryMetadata[] | ✓ | List of records that represent institutional memory of an entity. Each record consists of a link,... |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "institutionalMemory"
  },
  "name": "InstitutionalMemory",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "InstitutionalMemoryMetadata",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "java": {
                "class": "com.linkedin.common.url.Url",
                "coercerClass": "com.linkedin.common.url.UrlCoercer"
              },
              "type": "string",
              "name": "url",
              "doc": "Link to an engineering design document or a wiki page."
            },
            {
              "type": "string",
              "name": "description",
              "doc": "Description of the link."
            },
            {
              "type": {
                "type": "record",
                "name": "AuditStamp",
                "namespace": "com.linkedin.common",
                "fields": [
                  {
                    "type": "long",
                    "name": "time",
                    "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
                  },
                  {
                    "java": {
                      "class": "com.linkedin.common.urn.Urn"
                    },
                    "type": "string",
                    "name": "actor",
                    "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
                  },
                  {
                    "java": {
                      "class": "com.linkedin.common.urn.Urn"
                    },
                    "type": [
                      "null",
                      "string"
                    ],
                    "name": "impersonator",
                    "default": null,
                    "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
                  },
                  {
                    "type": [
                      "null",
                      "string"
                    ],
                    "name": "message",
                    "default": null,
                    "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
                  }
                ],
                "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
              },
              "name": "createStamp",
              "doc": "Audit stamp associated with creation of this record"
            },
            {
              "type": [
                "null",
                "com.linkedin.common.AuditStamp"
              ],
              "name": "updateStamp",
              "default": null,
              "doc": "Audit stamp associated with updation of this record"
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "InstitutionalMemoryMetadataSettings",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "boolean",
                      "name": "showInAssetPreview",
                      "default": false,
                      "doc": "Show record in asset preview like on entity header and search previews"
                    }
                  ],
                  "doc": "Settings related to a record of InstitutionalMemoryMetadata"
                }
              ],
              "name": "settings",
              "default": null,
              "doc": "Settings for this record"
            }
          ],
          "doc": "Metadata corresponding to a record of institutional memory."
        }
      },
      "name": "elements",
      "doc": "List of records that represent institutional memory of an entity. Each record consists of a link, description, creator and timestamps associated with that record."
    }
  ],
  "doc": "Institutional memory of an entity. This is a way to link to relevant documentation and provide description of the documentation. Institutional or tribal knowledge is very important for users to leverage the entity."
}
```





#### documentation

Python class: `DocumentationClass`

Aspect used for storing all applicable documentations on assets.
This aspect supports multiple documentations from different sources.
There is an implicit assumption that there is only one documentation per
   source.
For example, if there are two documentations from the same source, the
   latest one will overwrite the previous one.
If there are two documentations from different sources, both will be
   stored.
Future evolution considerations:
The first entity that uses this aspect is Schema Field. We will expand this
    aspect to other entities eventually.
Each documentation entry is searchable as text. The aspect does not yet
    choose which entry is authoritative.
Ensuring that there is only one documentation per source is a business
    rule that is not enforced by the aspect yet. This will currently be enforced by the
    application that uses this aspect. We will eventually enforce this rule in
    the aspect using AspectMutators.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| documentations | DocumentationAssociation[] | ✓ | Documentations associated with this asset. We could be receiving docs from different sources |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "documentation",
    "schemaVersion": 2
  },
  "name": "Documentation",
  "namespace": "com.linkedin.common",
  "fields": [
    {
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "DocumentationAssociation",
          "namespace": "com.linkedin.common",
          "fields": [
            {
              "Searchable": {
                "fieldType": "RICH_TEXT",
                "queryByDefault": false,
                "v3": {
                  "boostScore": 1.0,
                  "mappings": [
                    {
                      "docValues": false,
                      "index": false,
                      "type": "KEYWORD"
                    },
                    {
                      "subfield": "text",
                      "type": "TEXT"
                    },
                    {
                      "subfield": "stemmed",
                      "type": "STEMMED"
                    }
                  ],
                  "queryByDefault": true,
                  "searchLabel": "text"
                }
              },
              "type": "string",
              "name": "documentation",
              "doc": "Description of this asset"
            },
            {
              "Searchable": {
                "/actor": {
                  "fieldName": "documentationAttributionActors",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/source": {
                  "fieldName": "documentationAttributionSources",
                  "fieldType": "URN",
                  "queryByDefault": false
                },
                "/time": {
                  "fieldName": "documentationAttributionDates",
                  "fieldType": "DATETIME",
                  "queryByDefault": false
                }
              },
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "MetadataAttribution",
                  "namespace": "com.linkedin.common",
                  "fields": [
                    {
                      "type": "long",
                      "name": "time",
                      "doc": "When this metadata was updated."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": "string",
                      "name": "actor",
                      "doc": "The entity (e.g. a member URN) responsible for applying the assocated metadata. This can\neither be a user (in case of UI edits) or the datahub system for automation."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "source",
                      "default": null,
                      "doc": "The DataHub source responsible for applying the associated metadata. This will only be filled out\nwhen a DataHub source is responsible. This includes the specific metadata test urn, the automation urn."
                    },
                    {
                      "type": {
                        "type": "map",
                        "values": "string"
                      },
                      "name": "sourceDetail",
                      "default": {},
                      "doc": "The details associated with why this metadata was applied. For example, this could include\nthe actual regex rule, sql statement, ingestion pipeline ID, etc."
                    }
                  ],
                  "doc": "Information about who, why, and how this metadata was applied"
                }
              ],
              "name": "attribution",
              "default": null,
              "doc": "Information about who, why, and how this metadata was applied"
            }
          ],
          "doc": "Properties of applied documentation including the attribution of the doc"
        }
      },
      "name": "documentations",
      "doc": "Documentations associated with this asset. We could be receiving docs from different sources"
    }
  ],
  "doc": "Aspect used for storing all applicable documentations on assets.\nThis aspect supports multiple documentations from different sources.\nThere is an implicit assumption that there is only one documentation per\n   source.\nFor example, if there are two documentations from the same source, the\n   latest one will overwrite the previous one.\nIf there are two documentations from different sources, both will be\n   stored.\nFuture evolution considerations:\nThe first entity that uses this aspect is Schema Field. We will expand this\n    aspect to other entities eventually.\nEach documentation entry is searchable as text. The aspect does not yet\n    choose which entry is authoritative.\nEnsuring that there is only one documentation per source is a business\n    rule that is not enforced by the aspect yet. This will currently be enforced by the\n    application that uses this aspect. We will eventually enforce this rule in\n    the aspect using AspectMutators."
}
```





#### documentUsageStatistics (Timeseries)

Python class: `DocumentUsageStatisticsClass`

Experimental (Subject to breaking change) -- Stats corresponding to a document's usage.

If this aspect represents the latest snapshot of the statistics about a Document, the eventGranularity field should be null.
If this aspect represents a bucketed window of usage statistics (e.g. over a day), then the eventGranularity field should be set accordingly.



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| timestampMillis | long | ✓ | The event timestamp field as epoch at UTC in milli seconds. |  |
| eventGranularity | TimeWindowSize |  | Granularity of the event if applicable |  |
| partitionSpec | PartitionSpec |  | The optional partition specification. |  |
| messageId | string |  | The optional messageId, if provided serves as a custom user-defined unique identifier for an aspe... |  |
| viewsCount | int |  | The total number of times this document has been read by a human in this bucket (e.g. UI views). ... |  |
| agentViewsCount | int |  | The total number of times this document has been read by an AI agent in this bucket, counted when... |  |
| uniqueUserCount | int |  | Number of distinct human users that read this document in this bucket |  |
| lastViewedAt | long |  | Timestamp (epoch millis) the document was last read, by either a human or an agent |  |
| userCounts | DatasetUserUsageCounts[] |  | Human users within this bucket, with frequency counts. Agent reads are excluded. |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "documentUsageStatistics",
    "type": "timeseries"
  },
  "name": "DocumentUsageStatistics",
  "namespace": "com.linkedin.knowledge",
  "fields": [
    {
      "type": "long",
      "name": "timestampMillis",
      "doc": "The event timestamp field as epoch at UTC in milli seconds."
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "TimeWindowSize",
          "namespace": "com.linkedin.timeseries",
          "fields": [
            {
              "type": {
                "type": "enum",
                "name": "CalendarInterval",
                "namespace": "com.linkedin.timeseries",
                "symbols": [
                  "SECOND",
                  "MINUTE",
                  "HOUR",
                  "DAY",
                  "WEEK",
                  "MONTH",
                  "QUARTER",
                  "YEAR"
                ]
              },
              "name": "unit",
              "doc": "Interval unit such as minute/hour/day etc."
            },
            {
              "type": "int",
              "name": "multiple",
              "default": 1,
              "doc": "How many units. Defaults to 1."
            }
          ],
          "doc": "Defines the size of a time window."
        }
      ],
      "name": "eventGranularity",
      "default": null,
      "doc": "Granularity of the event if applicable"
    },
    {
      "type": [
        {
          "type": "record",
          "name": "PartitionSpec",
          "namespace": "com.linkedin.timeseries",
          "fields": [
            {
              "TimeseriesField": {},
              "type": "string",
              "name": "partition",
              "doc": "A unique id / value for the partition for which statistics were collected,\ngenerated by applying the key definition to a given row."
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "TimeWindow",
                  "namespace": "com.linkedin.timeseries",
                  "fields": [
                    {
                      "type": "long",
                      "name": "startTimeMillis",
                      "doc": "Start time as epoch at UTC."
                    },
                    {
                      "type": "com.linkedin.timeseries.TimeWindowSize",
                      "name": "length",
                      "doc": "The length of the window."
                    }
                  ]
                }
              ],
              "name": "timePartition",
              "default": null,
              "doc": "Time window of the partition, if we are able to extract it from the partition key."
            },
            {
              "deprecated": true,
              "type": {
                "type": "enum",
                "name": "PartitionType",
                "namespace": "com.linkedin.timeseries",
                "symbols": [
                  "FULL_TABLE",
                  "QUERY",
                  "PARTITION"
                ]
              },
              "name": "type",
              "default": "PARTITION",
              "doc": "Unused!"
            }
          ],
          "doc": "A reference to a specific partition in a dataset."
        },
        "null"
      ],
      "name": "partitionSpec",
      "default": {
        "partition": "FULL_TABLE_SNAPSHOT",
        "type": "FULL_TABLE",
        "timePartition": null
      },
      "doc": "The optional partition specification."
    },
    {
      "type": [
        "null",
        "string"
      ],
      "name": "messageId",
      "default": null,
      "doc": "The optional messageId, if provided serves as a custom user-defined unique identifier for an aspect value."
    },
    {
      "TimeseriesField": {},
      "type": [
        "null",
        "int"
      ],
      "name": "viewsCount",
      "default": null,
      "doc": "The total number of times this document has been read by a human in this bucket (e.g. UI views).\nFollows the dataset/chart convention that a view count is a human view; agent reads are tracked separately in agentViewsCount."
    },
    {
      "TimeseriesField": {},
      "type": [
        "null",
        "int"
      ],
      "name": "agentViewsCount",
      "default": null,
      "doc": "The total number of times this document has been read by an AI agent in this bucket,\ncounted when an MCP tool returns the document. Disjoint from viewsCount (the two never\noverlap). Agent identity is intentionally not tracked, so agents never appear in userCounts."
    },
    {
      "TimeseriesField": {},
      "type": [
        "null",
        "int"
      ],
      "name": "uniqueUserCount",
      "default": null,
      "doc": "Number of distinct human users that read this document in this bucket"
    },
    {
      "TimeseriesField": {},
      "type": [
        "null",
        "long"
      ],
      "name": "lastViewedAt",
      "default": null,
      "doc": "Timestamp (epoch millis) the document was last read, by either a human or an agent"
    },
    {
      "TimeseriesFieldCollection": {
        "key": "user"
      },
      "type": [
        "null",
        {
          "type": "array",
          "items": {
            "type": "record",
            "name": "DatasetUserUsageCounts",
            "namespace": "com.linkedin.dataset",
            "fields": [
              {
                "java": {
                  "class": "com.linkedin.common.urn.Urn"
                },
                "type": "string",
                "name": "user",
                "doc": "The unique id of the user."
              },
              {
                "TimeseriesField": {},
                "type": "int",
                "name": "count",
                "doc": "Number of times the dataset has been used by the user."
              },
              {
                "TimeseriesField": {},
                "type": [
                  "null",
                  "string"
                ],
                "name": "userEmail",
                "default": null,
                "doc": "If user_email is set, we attempt to resolve the user's urn upon ingest"
              }
            ],
            "doc": "Records a single user's usage counts for a given resource"
          }
        }
      ],
      "name": "userCounts",
      "default": null,
      "doc": "Human users within this bucket, with frequency counts. Agent reads are excluded."
    }
  ],
  "doc": "Experimental (Subject to breaking change) -- Stats corresponding to a document's usage.\n\nIf this aspect represents the latest snapshot of the statistics about a Document, the eventGranularity field should be null.\nIf this aspect represents a bucketed window of usage statistics (e.g. over a day), then the eventGranularity field should be set accordingly."
}
```





### Common Types

These types are used across multiple aspects in this entity.

#### AuditStamp

Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage.

**Fields:**

- `time` (long): When did the resource/association/sub-resource move into the specific lifecyc...
- `actor` (string): The entity (e.g. a member URN) which will be credited for moving the resource...
- `impersonator` (string?): The entity (e.g. a service URN) which performs the change on behalf of the Ac...
- `message` (string?): Additional context around how DataHub was informed of the particular change. ...

#### OkfStamp

 A generation or verification event declared by an OKF producer. 

**Fields:**

- `by` (string): Actor string as written, such as human:alice, process:nightly, or reference_a...
- `at` (long?): Event time in milliseconds since epoch, when a valid timestamp with an offset...


### Relationships

#### Self
These are the relationships to itself, stored in this entity's aspects
- RelatedDocument (via `documentInfo.relatedDocuments.document`)
- IsChildOf (via `documentInfo.parentDocument.document`)
#### Outgoing
These are the relationships stored in this entity's aspects
- RelatedAsset

   - Container via `documentInfo.relatedAssets.asset`
   - Dataset via `documentInfo.relatedAssets.asset`
   - DataJob via `documentInfo.relatedAssets.asset`
   - DataFlow via `documentInfo.relatedAssets.asset`
   - Dashboard via `documentInfo.relatedAssets.asset`
   - Chart via `documentInfo.relatedAssets.asset`
   - Application via `documentInfo.relatedAssets.asset`
   - MlModel via `documentInfo.relatedAssets.asset`
   - MlModelGroup via `documentInfo.relatedAssets.asset`
   - MlPrimaryKey via `documentInfo.relatedAssets.asset`
   - MlFeature via `documentInfo.relatedAssets.asset`
   - MlFeatureTable via `documentInfo.relatedAssets.asset`
   - DataProduct via `documentInfo.relatedAssets.asset`
   - Domain via `documentInfo.relatedAssets.asset`
   - GlossaryTerm via `documentInfo.relatedAssets.asset`
   - GlossaryNode via `documentInfo.relatedAssets.asset`
   - Tag via `documentInfo.relatedAssets.asset`
   - StructuredProperty via `documentInfo.relatedAssets.asset`
   - Metric via `documentInfo.relatedAssets.asset`
   - SemanticModel via `documentInfo.relatedAssets.asset`
- OwnedBy

   - Corpuser via `ownership.owners.owner`
   - CorpGroup via `ownership.owners.owner`
- ownershipType

   - OwnershipType via `ownership.owners.typeUrn`
- AssociatedWith

   - Domain via `domains.domains`
- TaggedWith

   - Tag via `globalTags.tags`
- TermedWith

   - GlossaryTerm via `glossaryTerms.terms.urn`
### [Global Metadata Model](https://github.com/datahub-project/static-assets/raw/main/imgs/datahub-metadata-model.png)
![Global Graph](https://github.com/datahub-project/static-assets/raw/main/imgs/datahub-metadata-model.png)


:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-models](https://github.com/datahub-project/datahub/tree/master/metadata-models) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
