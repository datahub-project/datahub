## Overview

Vertica is a data platform used to store and query analytical or operational data. Learn more in the [official Vertica documentation](https://www.opentext.com/products/vertica).

The DataHub integration for Vertica covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept                   | DataHub Concept                                           | Notes                                                                                                |
| -------------------------------- | --------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `Vertica`                        | [Data Platform](../../metamodel/entities/dataPlatform.md) |                                                                                                      |
| Database                         | [Container](../../metamodel/entities/container.md)        | Subtype `Database`.                                                                                  |
| Schema                           | [Container](../../metamodel/entities/container.md)        | Subtype `Schema`; nested under its Database container.                                               |
| Table                            | [Dataset](../../metamodel/entities/dataset.md)            |                                                                                                      |
| View                             | [Dataset](../../metamodel/entities/dataset.md)            |                                                                                                      |
| Projections                      | [Dataset](../../metamodel/entities/dataset.md)            |                                                                                                      |
| ML Model                         | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `ML Models`. Controlled by `include_models`.                                                 |
| Table / view / projection owner  | [CorpUser](../../metamodel/entities/corpuser.md)          | Emitted as a dataset owner.                                                                          |
| View and projection dependencies | Lineage edges                                             | Table-level upstream lineage. Controlled by `include_view_lineage` and `include_projection_lineage`. |
