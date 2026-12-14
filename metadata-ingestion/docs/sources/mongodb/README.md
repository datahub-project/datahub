## Overview

Mongodb is a data platform used to store and query analytical or operational data. Learn more in the [official Mongodb documentation](https://www.mongodb.com/).

The DataHub integration for Mongodb covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures stateful deletion detection.

The connector also supports Amazon DocumentDB through its MongoDB-compatible API.

## Concept Mapping

| Source Concept | DataHub Concept                                                          | Notes                                                                                                                               |
| -------------- | ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------- |
| `"mongodb"`    | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)   | `"documentdb"` when `platform` is set to `documentdb` (requires `hostingEnvironment: AWS_DOCUMENTDB`).                              |
| Database       | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | The `admin`, `config` and `local` databases are always skipped.                                                                     |
| Collection     | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)              | Named `<database>.<collection>`; `system.*` collections are skipped when `excludeSystemCollections` is enabled.                     |
| Document field | [Schema Field](../../metamodel/entities/schemaField.md) (subtype: —)     | When `enableSchemaInference` is enabled; inferred from sampled documents, nested fields joined with `.`, capped at `maxSchemaSize`. |
