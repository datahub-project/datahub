## Overview

Pinecone is a managed vector database platform used to store, index, and query high-dimensional vector embeddings for AI and machine learning applications. Learn more in the [official Pinecone documentation](https://docs.pinecone.io/).

The DataHub integration for Pinecone extracts metadata about indexes, namespaces, and vector collections, including inferred schemas from vector metadata fields.

## Concept Mapping

| Source Concept    | DataHub Concept                  | Notes                                                |
| ----------------- | -------------------------------- | ---------------------------------------------------- |
| Pinecone Account  | Platform Instance                | Organizes assets within the platform context.        |
| Index             | Container (`Pinecone Index`)     | Top-level organizational unit storing vectors.       |
| Namespace         | Container (`Pinecone Namespace`) | Logical partition within an index.                   |
| Vector Collection | Dataset (`Vector Collection`)    | Represents the collection of vectors in a namespace. |
| Metadata Fields   | SchemaField                      | Inferred from sampled vector metadata.               |
