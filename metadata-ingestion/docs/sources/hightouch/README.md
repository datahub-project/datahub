## Overview

Hightouch is a Reverse ETL platform that syncs data from your data warehouse to business tools such as CRMs, marketing automation platforms, and analytics applications. Learn more in the [official Hightouch documentation](https://hightouch.com/docs).

The DataHub integration for Hightouch covers sources, models, syncs, destinations, and sync run execution history. It captures coarse-grained and column-level lineage from sources through models to destinations, and supports stateful deletion detection.

## Concept Mapping

| Hightouch Object       | DataHub Entity                                                                                               | Description                                                                                  |
| ---------------------- | ------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| `Source`               | [Dataset](../../metamodel/entities/dataset.md)                                                               | Source database/warehouse (referenced as input)                                              |
| `Model`                | [Dataset](../../metamodel/entities/dataset.md)                                                               | SQL query or transformation (optional, platform: "hightouch")                                |
| `Sync`                 | [Data Job](../../metamodel/entities/dataJob.md)                                                              | Data pipeline that moves data from model to destination                                      |
| `Destination`          | [Dataset](../../metamodel/entities/dataset.md)                                                               | Target system (referenced as output)                                                         |
| `Sync Run`             | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md)                                     | Execution instance with statistics                                                           |
| `Workspace`            | [Container](../../metamodel/entities/container.md)                                                           | Subtype `Workspace`; holds the workspace's models and syncs                                  |
| Workspace syncs        | [Data Flow](../../metamodel/entities/dataFlow.md)                                                            | One per workspace; each `Sync` is a Data Job in it                                           |
| `Event Contract` event | [Dataset](../../metamodel/entities/dataset.md) and [Data Contract](../../metamodel/entities/dataContract.md) | Subtype `Event Contract`; with `include_contracts`; schema assertion in the contract         |
| `Event Source`         | [Dataset](../../metamodel/entities/dataset.md)                                                               | Subtype `Event Source`; upstream of the contract's event datasets (with `include_contracts`) |
