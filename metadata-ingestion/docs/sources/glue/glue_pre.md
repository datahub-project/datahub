### Overview

The `glue` module ingests metadata from Glue into DataHub. It is intended for production ingestion workflows and module-specific capabilities are documented below.

This plugin extracts the following:

- Tables in the Glue catalog
- Column types associated with each table
- Table metadata, such as owner, description and parameters
- Jobs and their component transformations, data sources, and data sinks
- Upstream lineage from JDBC sources (e.g. PostgreSQL, MySQL, Redshift) referenced by Glue jobs

The source excludes dropped Iceberg columns that Glue marks with `iceberg.field.current: "false"`.
Set `include_non_current_iceberg_columns: true` in your ingestion recipe to include them.

### Prerequisites

Before running ingestion, ensure network connectivity to the source, valid authentication credentials, and read permissions for metadata APIs required by this module.

#### IAM permissions

For ingesting datasets, the following IAM permissions are required:

```
{
    "Effect": "Allow",
    "Action": [
        "glue:GetDatabases",
        "glue:GetTables"
    ],
    "Resource": [
        "arn:aws:glue:$region-id:$account-id:catalog",
        "arn:aws:glue:$region-id:$account-id:database/*",
        "arn:aws:glue:$region-id:$account-id:table/*"
    ]
}
```

For ingesting jobs (extract_transforms: True), the following additional permissions are required:

```
{
    "Effect": "Allow",
    "Action": [
        "glue:GetDataflowGraph",
        "glue:GetJobs",
        "glue:GetConnection",
        "s3:GetObject",
    ],
    "Resource": "*"
}
```

The `glue:GetConnection` permission is required when Glue jobs reference named connections (e.g. JDBC connections configured in the Glue console). If your jobs only use inline connection parameters, this permission is not needed.

When a Glue job reads or writes DynamoDB (`connection_type: dynamodb`) and the DAG node has no `dynamodb.tableArn` and no `dynamodb.sts.roleArn`, the connector calls `sts:GetCallerIdentity` to resolve the AWS account id used as the DynamoDB `platform_instance`. `sts:GetCallerIdentity` needs no IAM permission, but it does need network access to STS. Set `target_platform_configs.dynamodb.platform_instance` to resolve these nodes without an STS call. Nodes whose account cannot be resolved are skipped rather than emitting a URN with a guessed account.

For profiling datasets, the following additional permissions are required:

```
    {
    "Effect": "Allow",
    "Action": [
        "glue:GetPartitions",
    ],
    "Resource": "*"
}
```

#### Cross-Account Access

The Glue connector supports cross-account access via AWS STS AssumeRole. This allows DataHub running in one AWS account to ingest Glue metadata from a catalog in a different AWS account.

**Setup steps:**

1. **In the target account** (where the Glue catalog lives), create an IAM role with:
   - The Glue permissions policy shown above
   - A trust policy allowing the source account to assume the role:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::SOURCE-ACCOUNT-ID:role/DataHubExecutionRole"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "your-unique-external-id"
        }
      }
    }
  ]
}
```

2. **In the ingestion recipe**, configure `aws_config.aws_role` with the target role ARN:

**Simple ARN format:**

```yaml
source:
  type: glue
  config:
    aws_config:
      aws_role: "arn:aws:iam::TARGET-ACCOUNT-ID:role/DataHubGlueReadRole"
```

**With External ID** (recommended for security):

```yaml
source:
  type: glue
  config:
    aws_config:
      aws_role:
        RoleArn: "arn:aws:iam::TARGET-ACCOUNT-ID:role/DataHubGlueReadRole"
        ExternalId: "your-unique-external-id"
```

**Role chaining** (assume multiple roles in sequence):

```yaml
source:
  type: glue
  config:
    aws_config:
      aws_role:
        - "arn:aws:iam::INTERMEDIARY-ACCOUNT-ID:role/IntermediateRole"
        - RoleArn: "arn:aws:iam::TARGET-ACCOUNT-ID:role/DataHubGlueReadRole"
          ExternalId: "your-unique-external-id"
```

The connector uses [boto3's assume_role](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/sts.html#STS.Client.assume_role), so additional parameters like `RoleSessionName`, `DurationSeconds`, and `Policy` are also supported.

**Cross-account catalog access:**

For accessing a specific Glue catalog in another account (without assuming a role), use the `catalog_id` parameter:

```yaml
source:
  type: glue
  config:
    catalog_id: "123456789012" # Target account's AWS account ID
```

This is useful when Account A has shared its Glue catalog with Account B. If you're running ingestion from Account B and want to access Account A's catalog, specify Account A's ID in `catalog_id`.

**Platform instance considerations:**

- **Without platform instance**: If you ingest the same Glue catalog from different accounts without setting `platform_instance`, DataHub recognizes them as the same entities and creates a single dataset.
- **With platform instance**: Using different `platform_instance` values creates separate dataset entities with distinct URNs, useful for tracking the same data through different access paths.

**Mapping catalogs to platform instances:**

A single `platform_instance` stamps every table with the same instance. That is a problem when one ingestion run sees tables owned by **different** accounts — for example a cross-account `catalog_id` ingestion, or Lake Formation tables shared into your catalog. Those tables then get the ingestion account's instance, so their URNs do not match the ones the owning account's own Glue ingestion produces, and the same table appears twice.

Use `catalog_to_platform_instance` to map each owning catalog to the `platform_instance` (and optionally `env`) that the owner uses. Each table is stamped according to its own catalog. The key is the catalog's ARN authority `arn:aws:glue:{region}:{account-id}` — account **and** region, since the same account in two regions is two distinct catalogs:

```yaml
source:
  type: glue
  config:
    aws_region: us-east-1
    platform_instance: ingestion_acct # fallback for tables with no catalog mapping
    catalog_to_platform_instance:
      "arn:aws:glue:us-east-1:111122223333":
        platform_instance: domain_a
        env: PROD
      "arn:aws:glue:us-east-1:444455556666":
        platform_instance: domain_b
```

A table whose catalog is not listed falls back to the source's own `platform_instance`/`env`. For Lake Formation resource links, the connector also emits a table-level upstream lineage edge to the owning table's URN (resolved through this same map), so the shared table stitches back to its source instead of looking like a duplicate. With `include_column_lineage` enabled (the default), it also emits column-level lineage from each of the link's columns to the same-named column of the owning table; a link that has no schema gets only the table-level edge.

This covers both kinds of resource link:

- A **table-level** link is a single table that points at the shared table.
- A **database-level** link is a database that points at the shared database. Every table you see through it, including tables the owner adds later, is treated as a link to the matching table in the owning database.

Either way, the link dataset is named with your own catalog's platform instance and your local link name. Only its upstream edge uses the owning account's mapped instance.

- Add the owning account to `catalog_to_platform_instance` when its Glue ingestion uses a different `platform_instance` or `env` than this source. Otherwise the edge falls back to your own values and does not reach the owner's dataset.
- Key the owner's mapping on the owner's region. When Glue reports the shared table's region (`TargetTable.Region`), that region's key is tried first, then this source's `aws_region`, so a link to a table in another region matches `arn:aws:glue:<owner region>:<account-id>`.
- If the owner uses the same values, no mapping is needed, unless your link's database and table names match the owner's. The link and the owner then resolve to the same URN, so no edge is emitted.
- For a link to a view, the edge to the owner view replaces lineage parsed from the view's SQL; the owner's own ingestion parses that SQL. When the link and the owner resolve to the same URN (the case above), no edge is emitted and the link instead keeps lineage parsed from its SQL under this source's own `platform_instance`, which can name upstream datasets that do not exist and show as greyed-out nodes. Mapping the owning account, or renaming the link, fixes this too.

To tell a shared copy from its origin, every resource link dataset gets the subtype `Shared Copy` (listed after `Table` or `View`, so its real type is still the one shown in search and on the entity page; filter search by the `Shared Copy` type to find them) and these custom properties:

| Property                      | Example                                                                    | Meaning                                                                                                                                                                |
| ----------------------------- | -------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `shared_copy_origin_account`  | `111122223333`                                                             | The account (catalog) that owns the shared table                                                                                                                       |
| `shared_copy_origin_database` | `sales`                                                                    | The owning table's database                                                                                                                                            |
| `shared_copy_origin_table`    | `customer_agg`                                                             | The owning table's name                                                                                                                                                |
| `shared_copy_origin_region`   | `us-east-1`                                                                | The owning table's region, when Glue reports it                                                                                                                        |
| `shared_copy_origin_urn`      | `urn:li:dataset:(urn:li:dataPlatform:glue,acct_a.sales.customer_agg,PROD)` | The owning table's DataHub URN, the same one the upstream lineage edge points at. Not written when it would be the link's own URN or the target is missing identifiers |

The owning table carries none of these, so search results without the `Shared Copy` type are the origins.

In the DataHub UI, a dataset with the `Shared Copy` type shows a **Shared copy** badge next to its name, on its page and in search results. Hovering over the badge names the origin and links to it when `shared_copy_origin_urn` is set; otherwise it shows a hint to map the owning account in `catalog_to_platform_instance`. The link follows the same platform instance rules as the upstream edge above: if the owner ingests with different `platform_instance`/`env` values and is not mapped, both name a dataset that is not ingested.

The `shared_copy_origin_` prefix is reserved for these properties. A Glue table parameter whose name starts with it is not ingested as a custom property, and the ingestion report shows the warning "Glue table parameter uses a reserved key". Rename the parameter in Glue to keep it. With `incremental_properties` enabled, which only adds properties, ingestion also removes `shared_copy_origin_` keys it no longer writes from a shared copy or a table with such a parameter, so an origin link or parameter from an earlier run does not linger.

A resource link is only a pointer, so it carries no schema of its own in the catalog. By default (`resolve_resource_link_schema: true`) the connector populates the link's schema from the owning table so its columns are visible on the ingested dataset — read from **DataHub first** (when the owning account has already been ingested, so no extra AWS call is made) and otherwise from a **cross-account `glue:GetTable`** on the target (requires `glue:GetTable` permission on the shared table). When neither source is available the link is left schemaless and its columns remain reachable through the upstream lineage edge. Set `resolve_resource_link_schema: false` to always keep resource links schemaless.
