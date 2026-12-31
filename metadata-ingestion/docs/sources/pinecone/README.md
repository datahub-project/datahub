## Overview

Pinecone is a managed vector database platform used to store, index, and query high-dimensional vector embeddings for AI and machine learning applications. Learn more in the [official Pinecone documentation](https://docs.pinecone.io/).

The DataHub integration for Pinecone extracts metadata about indexes, namespaces, and vector collections, including inferred schemas from vector metadata fields.

## Concept Mapping

| Source Concept             | DataHub Concept                                                                         | Notes                                                                                                      |
| -------------------------- | --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `"pinecone"`               | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)                  |                                                                                                            |
| Pinecone account / project | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Only when `platform_instance` is set; used in URNs and container keys, not discovered from Pinecone        |
| Index                      | [Container](../../metamodel/entities/container.md) (subtype: `Pinecone Index`)          | Top-level container; index type, cloud, region and pod settings as custom properties                       |
| Namespace                  | [Container](../../metamodel/entities/container.md) (subtype: `Pinecone Namespace`)      | Nested under its Index; the default namespace is shown as `(default)`                                      |
| Vectors in a namespace     | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Vector Collection`)           | One per namespace, inside the Namespace container; vector count, dimension and metric as custom properties |
| Vector metadata fields     | Schema fields (`schemaMetadata`) on the Vector Collection dataset                       | Inferred from sampled vectors; requires `enable_schema_inference` (default `true`)                         |
