### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

This connector ingests Azure Blob Storage (abbreviated to abs) datasets into DataHub. It allows mapping an individual
file or a folder of files to a dataset in DataHub.
To specify the group of files that form a dataset, use `path_specs` configuration in ingestion recipe. Refer
section [Path Specs](https://docs.datahub.com/docs/generated/ingestion/sources/s3/#path-specs) for more details.

#### Path Specs

Path Specs (`path_specs`) is a list of Path Spec (`path_spec`) objects, where each individual `path_spec` represents one or more datasets. The include path (`path_spec.include`) represents a formatted path to the dataset. This path must end with `*.*` or `*.[ext]` to represent the leaf level. If `*.[ext]` is provided, then only files with the specified extension type will be scanned. "`.[ext]`" can be any of the [supported file types](#supported-file-types). Refer to [example 1](#example-1---individual-file-as-dataset) below for more details.

All folder levels need to be specified in the include path. You can use `/*/` to represent a folder level and avoid specifying the exact folder name. To map a folder as a dataset, use the `{table}` placeholder to represent the folder level for which the dataset is to be created. For a partitioned dataset, you can use the placeholder `{partition_key[i]}` to represent the name of the `i`th partition and `{partition[i]}` to represent the value of the `i`th partition. During ingestion, `i` will be used to match the partition_key to the partition. Refer to [examples 2 and 3](#example-2---folder-of-files-as-dataset-without-partitions) below for more details.

Exclude paths (`path_spec.exclude`) can be used to ignore paths that are not relevant to the current `path_spec`. This path cannot have named variables (`{}`). The exclude path can have `**` to represent multiple folder levels. Refer to [example 4](#example-4---folder-of-files-as-dataset-with-partitions-and-exclude-filter) below for more details.

Refer to [example 5](#example-5---advanced---either-individual-file-or-folder-of-files-as-dataset) if your container has a more complex dataset representation.

**Additional points to note**

- Folder names should not contain {, }, \*, / in their names.
- Named variable {folder} is reserved for internal working. please do not use in named variables.

#### Path Specs - Examples

##### Example 1 - Individual file as Dataset

Container structure:

```
test-container
├── employees.csv
├── departments.json
└── food_items.csv
```

Path specs config to ingest `employees.csv` and `food_items.csv` as datasets:

```
path_specs:
    - include: https://storageaccountname.blob.core.windows.net/test-container/*.csv

```

This will automatically ignore `departments.json` file. To include it, use `*.*` instead of `*.csv`.

##### Example 2 - Folder of files as Dataset (without Partitions)

Container structure:

```
test-container
└──  offers
     ├── 1.avro
     └── 2.avro

```

Path specs config to ingest folder `offers` as dataset:

```
path_specs:
    - include: https://storageaccountname.blob.core.windows.net/test-container/{table}/*.avro
```

`{table}` represents folder for which dataset will be created.

##### Example 3 - Folder of files as Dataset (with Partitions)

Container structure:

```
test-container
├── orders
│   └── year=2022
│       └── month=2
│           ├── 1.parquet
│           └── 2.parquet
└── returns
    └── year=2021
        └── month=2
            └── 1.parquet

```

Path specs config to ingest folders `orders` and `returns` as datasets:

```
path_specs:
    - include: https://storageaccountname.blob.core.windows.net/test-container/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.parquet
```

One can also use `include: https://storageaccountname.blob.core.windows.net/test-container/{table}/*/*/*.parquet` here however above format is preferred as it allows declaring partitions explicitly.

##### Example 4 - Folder of files as Dataset (with Partitions), and Exclude Filter

Container structure:

```
test-container
├── orders
│   └── year=2022
│       └── month=2
│           ├── 1.parquet
│           └── 2.parquet
└── tmp_orders
    └── year=2021
        └── month=2
            └── 1.parquet


```

Path specs config to ingest folder `orders` as dataset but not folder `tmp_orders`:

```
path_specs:
    - include: https://storageaccountname.blob.core.windows.net/test-container/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.parquet
      exclude:
        - **/tmp_orders/**
```

##### Example 5 - Advanced - Either Individual file OR Folder of files as Dataset

Container structure:

```
test-container
├── customers
│   ├── part1.json
│   ├── part2.json
│   ├── part3.json
│   └── part4.json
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
    - include: https://storageaccountname.blob.core.windows.net/test-container/*.csv
      exclude:
        - **/tmp_10101000.csv
    - include: https://storageaccountname.blob.core.windows.net/test-container/{table}/*.json
    - include: https://storageaccountname.blob.core.windows.net/test-container/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.parquet
```

Above config has 3 path_specs and will ingest following datasets

- `employees.csv` - Single File as Dataset
- `food_items.csv` - Single File as Dataset
- `customers` - Folder as Dataset
- `orders` - Folder as Dataset
  and will ignore file `tmp_10101000.csv`

**Valid path_specs.include**

```python
https://storageaccountname.blob.core.windows.net/my-container/foo/tests/bar.avro # single file table
https://storageaccountname.blob.core.windows.net/my-container/foo/tests/*.* # multiple file level tables
https://storageaccountname.blob.core.windows.net/my-container/foo/tests/{table}/*.avro #table without partition
https://storageaccountname.blob.core.windows.net/my-container/foo/tests/{table}/*/*.avro #table where partitions are not specified
https://storageaccountname.blob.core.windows.net/my-container/foo/tests/{table}/*.* # table where no partitions as well as data type specified
https://storageaccountname.blob.core.windows.net/my-container/{dept}/tests/{table}/*.avro # specifying keywords to be used in display name
https://storageaccountname.blob.core.windows.net/my-container/{dept}/tests/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.avro # specify partition key and value format
https://storageaccountname.blob.core.windows.net/my-container/{dept}/tests/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.avro # specify partition value only format
https://storageaccountname.blob.core.windows.net/my-container/{dept}/tests/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # for all extensions
https://storageaccountname.blob.core.windows.net/my-container/*/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # table is present at 2 levels down in container
https://storageaccountname.blob.core.windows.net/my-container/*/*/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # table is present at 3 levels down in container
```

**Valid path_specs.exclude**

- \*\*/tests/\*\*
- https://storageaccountname.blob.core.windows.net/my-container/hr/**
- \*_/tests/_.csv
- https://storageaccountname.blob.core.windows.net/my-container/foo/*/my_table/**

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

#### Unstructured files

Set `unstructured.enabled` on a path spec to catalog every file under a folder, whatever its format (PDF, Office documents, email, images, audio, video, archives), as its own dataset with the `File` subtype. No schema is read.

```yaml
path_specs:
  - include: https://myaccount.blob.core.windows.net/my-container/filings/*/
    unstructured:
      enabled: true
      max_depth: 9 # subfolder levels to traverse (default 9)
      max_objects: 500 # files cataloged per folder (default and maximum 500)
      sampling:
        strategy: most_recent # first_n (default), pattern or most_recent
      stats_patterns: ["*10-K*"] # count files whose names match
```

- `include` names a folder (ending in `/`) or a single file. A `*` stands for a folder name, and each matching folder is cataloged separately. Paths are globs, as in every path spec: `*` and `?` are wildcards and `[...]` is a character class, so a name that contains `[` or `?` is written `[[]` or `[?]` (for example `file[[]1].pdf`). The bucket name cannot contain a wildcard. `{table}` and `**` are not used in a folder or file include; see below for an include that also names tables.
- Each file's dataset sits in a folder container under the folder named by `include`. Its properties include the object type (Document, Email, Image, Audio, Video, ...), MIME type, size, source URI, version or ETag, content language when the store has one, and the created and last-modified times.
- The folder named by `include` carries statistics as properties: `number_of_files`, `number_of_subfolders`, `total_size_in_bytes`, `files_beyond_max_depth` and `files_matching[<pattern>]` for each of `stats_patterns`. Statistics cover files down to `max_depth`.
- When a folder holds more than `max_objects` files, `sampling` picks which to catalog: `first_n` takes the first by path, `pattern` takes files whose names match `sampling.patterns`, and `most_recent` takes the most recently modified. The statistics still count every file.
- `include` must be a blob `https://` URI or an `abfss://` path; both give the same dataset names. Percent-encoded paths copied from the portal (`my%20docs/`) work too.
- `exclude` and hidden-path rules apply. Excludes follow the same glob rules, so one exclude means the same for the tables and the documents of a path spec. A relative exclude such as `**/*.tmp` matches at any depth. `emit_folders_only` cannot be combined with `unstructured`.
- A missing or unreadable path is reported as a failure and the other paths still run. An empty folder is reported as a warning. A file whose details cannot be read is still cataloged, with a warning.
- With stateful ingestion, a file that sampling leaves out stays in DataHub if an earlier run cataloged it, until it is deleted from storage. A file that is deleted, moves below `max_depth`, or matches an `exclude` is removed on the next run.
- **Scale**: each folder is listed once, page by page, and only the files to catalog are kept in memory, so a folder with millions of files needs memory for `max_objects` files. Listing time grows with the number of files under the folder, including files below `max_depth`, so point `include` at the folders you mean to catalog. Folders matched by one `include` are listed in parallel, up to the source-level `max_workers` (default 8) at a time.
- Content type, content language and creation time come from the blob listing. On ADLS Gen2 accounts, directories are counted as folders.

##### Tables and documents in one path spec

When `include` also names tables, the same path spec catalogs both. Files of a `file_types` format (Parquet, CSV, JSON, Avro and the others) are ingested as tables exactly as without `unstructured`; every other file under the folder before `{table}` (or before the file pattern) is cataloged as a File dataset.

```yaml
path_specs:
  - include: https://myaccount.blob.core.windows.net/my-container/finance/{table}/*.*
    unstructured:
      enabled: true
```

- `https://myaccount.blob.core.windows.net/my-container/finance/sales/part1.parquet` and its sibling files form the `finance/sales` table.
- `https://myaccount.blob.core.windows.net/my-container/finance/policy.pdf` and `https://myaccount.blob.core.windows.net/my-container/finance/sales/memo.docx` become File datasets.
- A table-format file is never cataloged as a File dataset, even where the table pattern does not reach it, so no file is cataloged twice.
- Table fields (`file_types`, `default_extension`, `table_name`, `tables_filter_pattern`, `extension_map`) apply to the tables. Changing `file_types` moves files between the two: a format left out of `file_types` is cataloged as documents.
- Folder statistics count the documents only.
- Tables are read from blob `https://` URIs, so an include that names tables uses that form rather than `abfss://`.

#### Last modified by (opt-in)

Azure records who wrote a file only in the storage account's logs, not in the file's properties. Set `last_modified_by` to read those logs from a Log Analytics workspace and add the writer to each file cataloged by an `unstructured` path spec.

```yaml
source:
  type: abs
  config:
    azure_config:
      account_name: myaccount
      container_name: my-container
      token_authentication: default # or managed_identity, or a service principal
    last_modified_by:
      enabled: true
      workspace_id: 00000000-0000-0000-0000-000000000000 # the workspace's Workspace ID
      lookback_days: 90 # default 90, up to 730
    path_specs:
      - include: https://myaccount.blob.core.windows.net/my-container/filings/*/
        unstructured:
          enabled: true
```

Set up the logs once per storage account:

1. Create a diagnostic setting on the account's **blob** service that sends the **StorageWrite** category to a Log Analytics workspace:

   ```shell
   az monitor diagnostic-settings create --name blob-writes \
     --resource "$(az storage account show -n myaccount -g my-rg --query id -o tsv)/blobServices/default" \
     --workspace "$(az monitor log-analytics workspace show -n my-workspace -g my-rg --query id -o tsv)" \
     --logs '[{"category":"StorageWrite","enabled":true}]'
   ```

2. Give the identity ingestion signs in as **Log Analytics Reader** on the workspace. `last_modified_by` needs an Entra ID sign-in (`token_authentication` or `client_id`, `client_secret` and `tenant_id`); account keys, SAS tokens and connection strings cannot query Log Analytics, and the recipe is rejected if one is used.
3. Use the workspace's **Workspace ID** (a GUID, on its Overview page) as `workspace_id`.

What gets recorded:

- The newest successful write in the logs (`PutBlob`, `PutBlockList`, copies, appends, and the ADLS Gen2 create, flush and rename operations).
- For a person, their user principal name, which also becomes the actor on the dataset's last-modified time. For a service principal or managed identity, its application or object ID. For a write made with an account key or SAS token, which has no identity, `AccountKey` or `SAS`. The value is stored as the `last_modified_by` property.
- Files with no write in the logs (written before logging was turned on, or before `lookback_days`) get no `last_modified_by`.

Things to know:

- Logs reach the workspace a few minutes after each write, so a file written just before a run may not have a writer yet.
- Each folder costs one query per 100 cataloged files. Log Analytics charges for the logs it ingests and keeps; set the workspace's retention to cover `lookback_days`.
- If the workspace cannot be queried, the files are still cataloged without `last_modified_by`, and the run reports a warning per folder.
- S3 and GCS do not support `last_modified_by` yet.

#### File type detection

The format of a file is detected from its name. The connector first checks the apparent extension (everything after the last dot) and accepts it only if it matches one of the supported file types above. For files compressed with `.gz`, `.gzip`, or `.bz2` (when `enable_compression` is enabled on the path_spec, which is the default), the compression suffix is stripped and the inner extension is checked the same way (so `data.json.gz` is treated as JSON). Extension matching is case-insensitive.

File names whose stem contains dots — for example `events.account.update-2026-05-27-<hash>.gz` — are **not** misinterpreted as having an extension of `.update-2026-05-27-<hash>`. When compression is enabled, such files fall back to `path_spec.default_extension` if it is set, and are skipped otherwise; when compression is disabled, compressed files are skipped. When `default_extension` is set, any other file whose format cannot be inferred from its name is parsed as that format, including stray files such as `.crc` checksums or `.txt` manifests; use the path_spec `exclude` patterns to filter those out.

#### Compressed files

When `path_spec.enable_compression` is `true` (the default), the connector transparently reads compressed files whose inner content is one of the supported file types. Supported compression formats are `.gz` (and its `.gzip` alias), `.bz2`, and `.zip`.

For `.zip` archives:

- Only the **first entry with a supported extension** is read. If an archive contains more than one supported entry, a warning is added to the ingestion report and only the first is processed.
- The archive is selected by its name like any other compressed file, so name it with the inner format (`data.csv.zip`) or set `default_extension` for bare `archive.zip` files. The member that is read is the first one whose extension is in `file_types`, and its extension decides how it is parsed.
- macOS `__MACOSX/` and `._*` metadata members are ignored.
- Only the bytes needed (the central directory and the selected entry) are downloaded from Azure Blob Storage via range requests, so large archives are not fully downloaded for schema inference.
- To guard against zip-bomb archives, an entry whose **uncompressed** size exceeds `path_spec.max_zip_entry_size` (default 512 MiB) is skipped with a warning. Increase this value if you need to read larger entries.

Set `path_spec.enable_compression` to `false` to skip compressed files; they are not ingested.

#### Compatibility

Profiling is a pure-Python implementation (built on `pyarrow` and Apache DataSketches) and does not require Spark, Hadoop, PyDeequ, or any JVM. There is nothing extra to install beyond the `abs` extra. Distinct counts and quantiles/histograms are approximate (DataSketches), matching the precision the previous Spark/Deequ profiler provided.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
