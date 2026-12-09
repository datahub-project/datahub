## Overview

Vertica is a data platform used to store and query analytical or operational data. Learn more in the [official Vertica documentation](https://www.opentext.com/products/vertica).

The DataHub integration for Vertica covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept                   | DataHub Concept                                                          | Notes                                                                                                |
| -------------------------------- | ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------- |
| `Vertica`                        | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)   |                                                                                                      |
| Database                         | [Container](../../metamodel/entities/container.md) (subtype: `Database`) |                                                                                                      |
| Schema                           | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   | Nested under its Database container.                                                                 |
| Table                            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)        |                                                                                                      |
| View                             | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)         |                                                                                                      |
| Projections                      | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Projections`)  | Controlled by `include_projections` (default `true`).                                                |
| ML Model                         | [Dataset](../../metamodel/entities/dataset.md) (subtype: `ML Models`)    | Controlled by `include_models` (default `true`).                                                     |
| Table / view / projection owner  | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)           | Emitted as a dataset owner.                                                                          |
| View and projection dependencies | Lineage edges                                                            | Table-level upstream lineage. Controlled by `include_view_lineage` and `include_projection_lineage`. |
