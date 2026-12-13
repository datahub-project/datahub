## Overview

OceanBase is a distributed SQL database that offers a MySQL-compatible mode and an Oracle-compatible mode. Learn more in the [official OceanBase documentation](https://en.oceanbase.com/).

The DataHub integration for OceanBase reads MySQL-mode tenants and covers core relational metadata entities such as databases, tables, views, and schema fields, including column comments and primary keys. It also captures partition schemes, view lineage, data profiling, stored procedures, and stateful deletion detection.

## Concept Mapping

| Source Concept              | DataHub Concept   | Notes                                                              |
| --------------------------- | ----------------- | ------------------------------------------------------------------ |
| OceanBase cluster or tenant | Platform Instance | Configure using the `platform_instance` field                      |
| Database                    | Container         | Groups tables and views                                            |
| Table or view               | Dataset           | Primary ingested technical asset                                   |
| Column                      | SchemaField       | Includes the column comment and primary key flag                   |
| Partition key column        | SchemaField       | Flagged as a partitioning key                                      |
| Partition scheme            | Custom Properties | Method, expression and counts, set on the table                    |
| View and table dependencies | Lineage edges     | Available when lineage extraction is enabled                       |
| Stored procedure            | Data Job          | Ingested when `include_stored_procedures` is enabled (the default) |
