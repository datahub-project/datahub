### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Path Specs

Path Specs (`path_specs`) is a list of Path Spec (`path_spec`) objects where each individual `path_spec` represents one or more datasets. Include path (`path_spec.include`) represents formatted path to the dataset. This path must end with `*.*` or `*.[ext]` to represent leaf level. If `*.[ext]` is provided then files with only specified extension type will be scanned. "`.[ext]`" can be any of [supported file types](#supported-file-types). Refer [example 1](#example-1---individual-file-as-dataset) below for more details.

All folder levels need to be specified in include path. You can use `/*/` to represent a folder level and avoid specifying exact folder name. To map folder as a dataset, use `{table}` placeholder to represent folder level for which dataset is to be created. For a partitioned dataset, you can use placeholder `{partition_key[i]}` to represent name of `i`th partition and `{partition_value[i]}` to represent value of `i`th partition. During ingestion, `i` will be used to match partition_key to partition. Refer [example 2 and 3](#example-2---folder-of-files-as-dataset-without-partitions) below for more details.

Exclude paths (`path_spec.exclude`) can be used to ignore paths that are not relevant to current `path_spec`. This path cannot have named variables ( `{}` ). Exclude path can have `**` to represent multiple folder levels. Refer [example 4](#example-4---folder-of-files-as-dataset-with-partitions-and-exclude-filter) below for more details.

Refer [example 5](#example-5---advanced---either-individual-file-or-folder-of-files-as-dataset) if your bucket has more complex dataset representation.

**Additional points to note**

- Folder names should not contain {, }, \*, / in their names.
- Named variable {folder} is reserved for internal working. please do not use in named variables.

##### Partitioned Dataset support

If your dataset is partitioned by the `partition_key`=`partition_value` format, then the partition values are auto-detected.

Otherwise, you can specify partitions in the following way in the path_spec:

1. Specify partition_key and partition_value in the path like => `{partition_key[0]}={partition_value[0]}/{partition_key[1]}={partition_value[1]}/{partition_key[2]}={partition_value[2]}`
2. Partition key can be specify using named variables in the path_spec like => `year={year}/month={month}/day={day}`
   3 if the path is in the form of /value1/value2/value3 the source infer partition value from the path and assign partition_0, partition_1, partition_2 etc

Dataset creation time is determined by the creation time of earliest created file in the lowest partition while last updated time is determined by the last updated time of the latest updated file in the highest partition.

How the source determines the highest/lowest partition it is based on the traversal method set in the path_spec.

- If the traversal method is set to `MAX` then the source will try to find the latest partition by ordering the partitions each level and find the latest partition. This traversal method won't look for earliest partition/creation time but this is the fastest.
- If the traversal method is set to `MIN_MAX` then the source will try to find the latest and earliest partition by ordering the partitions each level and find the latest/earliest partition. This traversal sorts folders purely by name therefore it is fast but it doesn't guarantee the latest partition will have the latest created file.
- If the traversal method is set to `ALL` then the source will try to find the latest and earliest partition by listing all the files in all the partitions and find the creation/last modification time based on the file creations. This is the slowest but for non time partitioned datasets this is the only way to find the latest/earliest partition.

#### Path Specs - Examples

##### Example 1 - Individual file as Dataset

Bucket structure:

```
test-bucket
├── employees.csv
├── departments.json
└── food_items.csv
```

Path specs config to ingest `employees.csv` and `food_items.csv` as datasets:

```
path_specs:
    - include: s3://test-bucket/*.csv

```

This will automatically ignore `departments.json` file. To include it, use `*.*` instead of `*.csv`.

##### Example 2 - Folder of files as Dataset (without Partitions)

Bucket structure:

```
test-bucket
└──  offers
     ├── 1.avro
     └── 2.avro

```

Path specs config to ingest folder `offers` as dataset:

```
path_specs:
    - include: s3://test-bucket/{table}/*.avro
```

`{table}` represents folder for which dataset will be created.

##### Example 3 - Folder of files as Dataset (with Partitions)

Bucket structure:

```
test-bucket
├── orders
│   └── year=2022
│       └── month=2
│           ├── 1.parquet
│           └── 2.parquet
└── returns
    └── year=2021
        └── month=2
            └── 1.parquet

```

Path specs config to ingest folders `orders` and `returns` as datasets:

```
path_specs:
    - include: s3://test-bucket/{table}/{partition_key[0]}={partition_value[0]}/{partition_key[1]}={partition_value[1]}/*.parquet
```

or with partition auto-detection:

```
path_specs:
    - include: s3://test-bucket/{table}/
```

One can also use `include: s3://test-bucket/{table}/*/*/*.parquet` here however above format is preferred as it allows declaring partitions explicitly.

##### Example 4 - Folder of files as Dataset (with Partitions), and Exclude Filter

Bucket structure:

```
test-bucket
├── orders
│   └── year=2022
│       └── month=2
│           ├── 1.parquet
│           └── 2.parquet
└── tmp_orders
    └── year=2021
        └── month=2
            └── 1.parquet


```

Path specs config to ingest folder `orders` as dataset but not folder `tmp_orders`:

```
path_specs:
    - include: s3://test-bucket/{table}/{partition_key[0]}={partition_value[0]}/{partition_key[1]}={partition_value[1]}/*.parquet
      exclude:
        - **/tmp_orders/**
```

or with partition auto-detection:

```
path_specs:
    - include: s3://test-bucket/{table}/
```

##### Example 5 - Advanced - Either Individual file OR Folder of files as Dataset

Bucket structure:

```
test-bucket
├── customers
│   ├── part1.json
│   ├── part2.json
│   ├── part3.json
│   └── part4.json
├── employees.csv
├── food_items.csv
├── tmp_10101000.csv
└──  orders
    └── year=2022
        └── month=2
            ├── 1.parquet
            ├── 2.parquet
            └── 3.parquet

```

Path specs config:

```
path_specs:
    - include: s3://test-bucket/*.csv
      exclude:
        - **/tmp_10101000.csv
    - include: s3://test-bucket/{table}/*.json
    - include: s3://test-bucket/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.parquet
```

Above config has 3 path_specs and will ingest following datasets

- `employees.csv` - Single File as Dataset
- `food_items.csv` - Single File as Dataset
- `customers` - Folder as Dataset
- `orders` - Folder as Dataset
  and will ignore file `tmp_10101000.csv`

**Valid path_specs.include**

```python
s3://my-bucket/foo/tests/bar.avro # single file table
s3://my-bucket/foo/tests/*.* # multiple file level tables
s3://my-bucket/foo/tests/{table}/*.avro #table without partition
s3://my-bucket/foo/tests/{table}/ #table with partition autodetection. Partition only can be detected if it is in the format of key=value
s3://my-bucket/foo/tests/{table}/*/*.avro #table where partitions are not specified
s3://my-bucket/foo/tests/{table}/*.* # table where no partitions as well as data type specified
s3://my-bucket/{dept}/tests/{table}/*.avro # specifying keywords to be used in display name
s3://my-bucket/{dept}/tests/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.avro # specify partition key and value format
s3://my-bucket/{dept}/tests/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.avro # specify partition value only format
s3://my-bucket/{dept}/tests/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # for all extensions
s3://my-bucket/*/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # table is present at 2 levels down in bucket
s3://my-bucket/*/*/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # table is present at 3 levels down in bucket
```

**Valid path_specs.exclude**

- \*\*/tests/\*\*
- s3://my-bucket/hr/\*\*
- \*_/tests/_.csv
- s3://my-bucket/foo/\*/my_table/\*\*

If you would like to write a more complicated function for resolving file names, then a {transformer} would be a good fit.

:::caution

Specify as long fixed prefix ( with out /\*/ ) as possible in `path_specs.include`. This will reduce the scanning time and cost, specifically on AWS S3

:::

:::caution

Running profiling against many tables or over many rows can run up significant costs.
While we've done our best to limit the expensiveness of the queries the profiler runs, you
should be prudent about the set of tables profiling is enabled on or the frequency
of the profiling runs.

:::

:::caution

If you are ingesting datasets from AWS S3, we recommend running the ingestion on a server in the same region to avoid high egress costs.

:::

#### Supported file types

Supported file types are as follows:

- CSV (`*.csv`)
- TSV (`*.tsv`)
- JSONL (`*.jsonl`)
- JSON (`*.json`)
- Parquet (`*.parquet`)
- Apache Avro (`*.avro`)

Schemas for Parquet and Avro files are extracted as provided.

Schemas for schemaless formats (CSV, TSV, JSONL, JSON) are inferred. For CSV, TSV and JSONL files, we consider the first 100 rows by default, which can be controlled via the `max_rows` recipe parameter (see [below](#config-details))
JSON file schemas are inferred on the basis of the entire file (given the difficulty in extracting only the first few objects of the file), which may impact performance.
We are working on using iterator-based JSON parsers to avoid reading in the entire JSON object.

##### File type detection

The format of a file is detected from its name. The connector first checks the apparent extension (everything after the last dot) and accepts it only if it matches one of the supported file types listed above. For files compressed with `.gz`, `.gzip`, or `.bz2` (when `enable_compression` is enabled on the path_spec, which is the default), the compression suffix is stripped and the inner extension is checked the same way (so `data.json.gz` is treated as JSON).

This means file names whose stem contains dots — for example `events.account.update-2026-05-27-<hash>.gz` — are **not** misinterpreted as having an extension of `.update-2026-05-27-<hash>`. When compression is enabled, such files fall back to `path_spec.default_extension` if it is set, and are skipped otherwise; when compression is disabled, compressed files are skipped.

If your files have no real format extension (or, with compression enabled, have only a compression extension like `.gz`), set `default_extension` on the path_spec to tell the connector how to parse them:

```yaml
path_specs:
  - include: s3://my-bucket/{table}/
    default_extension: json
```

With `default_extension` set, any file whose format cannot be inferred from its name is parsed as that format. This includes stray files that happen to sit under the path — for example `.crc` checksum files or `.txt` manifests — which will be read as the default format and may produce a "could not infer schema" warning. Use the path_spec `exclude` patterns to filter such files out:

```yaml
path_specs:
  - include: s3://my-bucket/{table}/
    default_extension: json
    exclude:
      - "**/*.crc"
      - "**/*.txt"
```

#### Compressed files

When `path_spec.enable_compression` is `true` (the default), the connector transparently reads compressed files whose inner content is one of the supported file types above. Supported compression formats are `.gz` (and its `.gzip` alias), `.bz2`, and `.zip`.

For `.zip` archives:

- Only the **first entry with a supported extension** is read. If an archive contains more than one supported entry, a warning is added to the ingestion report and only the first is processed.
- The archive is selected by its name like any other compressed file, so name it with the inner format (`data.csv.zip`) or set `default_extension` for bare `archive.zip` files. The member that is read is the first one whose extension is in `file_types`, and its extension decides how it is parsed.
- macOS `__MACOSX/` and `._*` metadata members are ignored.
- Only the bytes needed (the central directory and the selected entry) are downloaded from S3 via range requests, so large archives are not fully downloaded for schema inference.
- To guard against zip-bomb archives, an entry whose **uncompressed** size exceeds `path_spec.max_zip_entry_size` (default 512 MiB) is skipped with a warning. Increase this value if you need to read larger entries.

Set `path_spec.enable_compression` to `false` to skip compressed files; they are not ingested.

#### Multiple AWS accounts

`ListBuckets` only returns buckets owned by the account of the calling credentials, so a bucket wildcard such as `s3://*/` discovers one account's buckets. To catalog several accounts from one recipe, list them under `aws_accounts`. For each account the source assumes that account's role, runs every path spec, and places the account's buckets under an `AWS Account` container, so the browse tree shows S3, then the account, then its buckets. Set up each role's trust policy as described in [Cross-Account Access](#cross-account-access).

```yaml
source:
  type: s3
  config:
    aws_config:
      aws_region: us-east-1
    aws_accounts:
      - aws_role: "arn:aws:iam::111111111111:role/DataHubS3Reader"
        name: analytics-prod # container name; defaults to the account ID
      - aws_role:
          RoleArn: "arn:aws:iam::222222222222:role/DataHubS3Reader"
          ExternalId: "<external id>"
    path_specs:
      - include: "s3://*/" # every bucket, including empty ones
        emit_folders_only: true
      - include: "s3://*/*/" # first level of folders in each bucket
        emit_folders_only: true
```

Bucket names are globally unique, so the account is not part of any URN. Bucket, folder and dataset URNs are the same as a single-account recipe produces, and lineage from other sources such as Glue or Athena still joins to them. The account only adds a parent container above each bucket.

Credentials must come from the default AWS credential chain: environment variables, or the instance or pod role. `aws_access_key_id` and `aws_profile` are rejected with `aws_accounts`, because roles are not assumed from them. Roles in `aws_config.aws_role` are assumed before each account's role, so a hub role can chain into every account. Do not list the role the executor already runs as, since assuming a role from itself fails unless the role trusts itself.

Every path spec runs in every account, so the bucket name in each `include` must be a wildcard or a placeholder such as `{table}`. With `emit_folders_only`, each account's role needs `s3:ListAllMyBuckets` and `s3:ListBucket`, but not `s3:GetObject`.

If an account fails, the run reports a failure and carries on with the other accounts. An account fails when:

- its role cannot be assumed or its credentials are rejected;
- its bucket list cannot be read; or
- none of its path specs ingested anything, and each one had a failed listing.

A single bucket or folder that cannot be listed does not fail the account; see [When a bucket or folder cannot be listed](#when-a-bucket-or-folder-cannot-be-listed).

Any failed account turns off stale-metadata removal for the whole run, so nothing is soft-deleted from any account, and the report sets `stale_removal_skipped_due_to_account_failures`. An account that fails on every run therefore stops stale metadata from being removed for all accounts: fix its role or bucket permissions, or remove it from `aws_accounts`. An account that works but matches nothing is reported as a warning, and no container is created for it.

Moving accounts that are already ingested by one recipe each into `aws_accounts` keeps their bucket, folder and dataset URNs, provided those recipes did not set `platform_instance`. Recipes that set `platform_instance` to the account produce different URNs, so switching creates new entities, and documentation, tags and terms added in DataHub do not carry over. Those recipes can keep running as they are.

`datahub recipe probe` does not support `aws_accounts`. Probe one account at a time by setting its role in `aws_config.aws_role`.

#### S3-specific mapping details

This ingestion source maps the following source system concepts to DataHub concepts:

#### Profiling

This plugin extracts:

- Row and column counts for each dataset
- For each column, if profiling is enabled:
  - null counts and proportions
  - distinct counts and proportions
  - minimum, maximum, mean, median, standard deviation, some quantile values
  - histograms or frequencies of unique values

Profiling is a pure-Python implementation (built on `pyarrow` and Apache DataSketches) and no longer requires Spark, Hadoop, PyDeequ, or any JVM. There is nothing extra to install beyond the `s3` extra, and no `s3a://` configuration is needed — the profiler reads files over the same `s3://` path used for schema inference. Distinct counts and quantiles/histograms are approximate (DataSketches), matching the precision the previous Spark/Deequ profiler provided.

Enabling profiling will slow down ingestion runs.

#### Checking path_specs before you ingest

`datahub recipe probe` lists what your recipe can see and judges it with the same `path_specs`
rules ingestion uses, without ingesting anything:

```shell
datahub recipe probe methods --recipe s3.yml
datahub recipe probe run buckets --recipe s3.yml
datahub recipe probe run folders --recipe s3.yml --bucket my-bucket --prefix data/
datahub recipe probe run objects --recipe s3.yml --bucket my-bucket --prefix data/
datahub recipe probe run datasets --recipe s3.yml --path-spec 0 --report-to datasets.json
datahub recipe probe filter --recipe s3.yml --from-run datasets.json
datahub recipe probe filter --recipe s3.yml --kind Table --name s3://my-bucket/data/events
datahub recipe probe run path_spec_folders --recipe s3.yml --path-spec 1 --report-to folders.json
datahub recipe probe filter --recipe s3.yml --kind Folder --from-run folders.json
datahub recipe probe run tags --recipe s3.yml --bucket my-bucket --key data/a.csv
```

- The listing commands only list (`ListBuckets`, `ListObjectsV2`). They never read object
  contents. `tags` is the one command beyond those two: it calls `GetBucketTagging` /
  `GetObjectTagging`, and only the lookups your recipe turns on (`use_s3_bucket_tags`,
  `use_s3_object_tags`). Use it to check that ingestion can read object tags: a denied
  `GetObjectTagging` fails an ingestion run. A failed `GetBucketTagging` is a warning:
  ingestion logs it and attaches no bucket tags.
- A probe-only IAM identity needs `s3:ListAllMyBuckets` and `s3:ListBucket`. It does not need
  `s3:GetObject`. Add `s3:GetBucketTagging` / `s3:GetObjectTagging` only to check tags.
- `datasets` lists candidates, including the ones `path_specs` drop; `probe filter` says which
  rule drops each one (for example `path_specs[0].tables_filter_pattern`).
- For a `{table}` path_spec the verdict is decided at the table folder. `exclude`, `file_types`
  and the files in the selected partitions are applied per file during ingestion, so a table
  folder whose files all fail them is reported as included, with a warning.
- `folders` lists the folders one level under a bucket and prefix, to write an include against.
  For an `emit_folders_only` path_spec, `datasets` lists nothing: list its folders with
  `path_spec_folders --path-spec N` and judge them with `probe filter --kind Folder`.
- A listing that is denied or dropped while `datasets` or `path_spec_folders` walks a path_spec
  is listed in the probe's failures, and the walk carries on with the next bucket or folder.
  Ingestion warns on the same listing and carries on too. See [When a bucket or folder cannot be listed](#when-a-bucket-or-folder-cannot-be-listed)
  for what ingestion does in each case.
- With `use_s3_content_type: true`, file extensions are not checked, the same as in ingestion.
- `buckets` needs `s3:ListAllMyBuckets`, and so does a path_spec whose bucket is a wildcard. A
  credential scoped to named buckets reports a failure, not an empty list.
- Recipes over local paths (platform `file`) cannot be probed, and a recipe without
  `aws_config` is refused, as ingestion refuses it.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.

#### When a bucket or folder cannot be listed

One path spec can cover many buckets and folders. If one of them cannot be listed, ingestion skips only that one and carries on with the rest.

| What happened                                                                                                                                                                                         | Result                                                                | Stale-metadata removal                                                                                      |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| One bucket or folder could not be listed (access denied, dropped connection, TLS error)                                                                                                               | Warning `Failed to list S3 path`. Everything else is ingested.        | That bucket's or folder's datasets from the last run are kept, and so are all folder and bucket containers. |
| A bucket does not exist, while another named bucket was read or a path spec has a bucket wildcard                                                                                                     | Warning `Missing bucket`. Everything else is ingested.                | Its datasets from the last run are soft-deleted, within the usual `fail_safe_threshold`.                    |
| No bucket the path specs name could be read: each one is missing, or its listings failed before returning anything. This usually means the endpoint, region or credentials point at a different store | Failure `None of the named buckets could be read`.                    | Nothing is soft-deleted.                                                                                    |
| No path spec ingested anything, and each one had a failed listing                                                                                                                                     | Failure `Nothing ingested after failed listings`.                     | Nothing is soft-deleted.                                                                                    |
| With `aws_accounts`, nothing was ingested from one account, and each of its path specs had a failed listing                                                                                           | Failure `Nothing ingested from an AWS account after failed listings`. | Nothing is soft-deleted from any account.                                                                   |
| The bucket list for a wildcard bucket such as `s3://*/data/` could not be read                                                                                                                        | Failure `Failed to list S3 buckets`. That path spec is skipped.       | Nothing is soft-deleted.                                                                                    |
| Credentials were rejected or expired, the clock is more than 15 minutes off, or a request was invalid (such as a malformed bucket name)                                                               | The run stops.                                                        | Nothing is soft-deleted.                                                                                    |

Datasets in a skipped bucket or folder were not seen in this run. They are kept so that stale-metadata removal does not soft-delete them. They are removed only after a later run lists that bucket or folder and no longer finds them. Stale-metadata removal only runs with `stateful_ingestion.remove_stale_metadata` enabled.

Folder and bucket containers are named by a hash of their path, so a skipped one cannot be told apart from the rest. In a run with any skipped listing, no stale container is soft-deleted, even under paths that were read. They are cleaned up by the next run without a skipped listing.
