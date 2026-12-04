## Overview

Neo4J is a data platform used to store and query analytical or operational data. Learn more in the [official Neo4J documentation](https://neo4j.com/).

The DataHub integration for Neo4J covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures stateful deletion detection.

## Concept Mapping

| Neo4j Concept     | DataHub Concept                                           | Notes                                                                                  |
| ----------------- | --------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `"neo4j"`         | [Data Platform](../../metamodel/entities/dataPlatform.md) |                                                                                        |
| Node label        | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `Neo4j Node`; description lists its relationship patterns.                     |
| Relationship type | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `Neo4j Relationship`; description lists the node labels it connects.           |
| Property          | [SchemaField](../../metamodel/entities/schemaField.md)    | From `apoc.meta.schema()`; relationship-typed properties on nodes are typed as `node`. |
