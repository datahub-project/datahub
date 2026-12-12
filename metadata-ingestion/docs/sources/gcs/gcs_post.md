### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Path Specs

**Example - Dataset per file**

Bucket structure:

```
test-gs-bucket
├── employees.csv
└── food_items.csv
```

Path specs config

```
path_specs:
    - include: gs://test-gs-bucket/*.csv

```

**Example - Datasets with partitions**

Bucket structure:

```
test-gs-bucket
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

Path specs config:

```
path_specs:
    - include: gs://test-gs-bucket/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.parquet
```

**Example - Datasets with partition and exclude**

Bucket structure:

```
test-gs-bucket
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

Path specs config:

```
path_specs:
    - include: gs://test-gs-bucket/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.parquet
      exclude:
        - **/tmp_orders/**
```

**Example - Datasets of mixed nature**

Bucket structure:

```
test-gs-bucket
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
    - include: gs://test-gs-bucket/*.csv
      exclude:
        - **/tmp_10101000.csv
    - include: gs://test-gs-bucket/{table}/*.json
    - include: gs://test-gs-bucket/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.parquet
```

**Valid path_specs.include**

```python
gs://my-bucket/foo/tests/bar.avro # single file table
gs://my-bucket/foo/tests/*.* # multiple file level tables
gs://my-bucket/foo/tests/{table}/*.avro #table without partition
gs://my-bucket/foo/tests/{table}/*/*.avro #table where partitions are not specified
gs://my-bucket/foo/tests/{table}/*.* # table where no partitions as well as data type specified
gs://my-bucket/{dept}/tests/{table}/*.avro # specifying keywords to be used in display name
gs://my-bucket/{dept}/tests/{table}/{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/*.avro # specify partition key and value format
gs://my-bucket/{dept}/tests/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.avro # specify partition value only format
gs://my-bucket/{dept}/tests/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # for all extensions
gs://my-bucket/*/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # table is present at 2 levels down in bucket
gs://my-bucket/*/*/{table}/{partition[0]}/{partition[1]}/{partition[2]}/*.* # table is present at 3 levels down in bucket
```

**Valid path_specs.exclude**

- \*\*/tests/\*\*
- gs://my-bucket/hr/\*\*
- \*_/tests/_.csv
- gs://my-bucket/foo/\*/my_table/\*\*

**Notes**

- `{table}` represents folder for which dataset will be created.
- include path must end with (`*.*` or `*.[ext]`) to represent leaf level.
- if `*.[ext]` is provided then only files with specified type will be scanned.
- `/*/ `represents single folder.
- `{partition[i]}` represents value of partition.
- `{partition_key[i]}` represents name of the partition.
- While extracting, "i" will be used to match partition_key to partition.
- all folder levels need to be specified in include. Only exclude path can have `**` like matching.
- exclude path cannot have named variables ( {} ).
- Folder names should not contain {, }, \*, / in their names.
- {folder} is reserved for internal working. please do not use in named variables.

If you would like to write a more complicated function for resolving file names, then a {transformer} would be a good fit.

:::caution

Specify as long fixed prefix ( with out /\*/ ) as possible in `path_specs.include`. This will reduce the scanning time and cost, specifically on Google Cloud Storage.

:::

:::caution

If you are ingesting datasets from Google Cloud Storage, we recommend running the ingestion on a server in the same region to avoid high egress costs.

:::

#### Unstructured files

Set `unstructured.enabled` on a path spec to catalog every file under a folder, whatever its format (PDF, Office documents, email, images, audio, video, archives), as its own dataset with the `File` subtype. No schema is read.

```yaml
path_specs:
  - include: gs://my-bucket/filings/*/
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
- `exclude` and hidden-path rules apply. Excludes follow the same glob rules, so one exclude means the same for the tables and the documents of a path spec. `emit_folders_only` cannot be combined with `unstructured`.
- A missing or unreadable path is reported as a failure and the other paths still run. An empty folder is reported as a warning. A file whose details cannot be read is still cataloged, with a warning.
- With stateful ingestion, a file that sampling leaves out stays in DataHub if an earlier run cataloged it, until it is deleted from storage. A file that is deleted, moves below `max_depth`, or matches an `exclude` is removed on the next run.
- Who last modified a file is not available on this source; the Azure Blob Storage source can read it from Azure Monitor logs (`last_modified_by`).
- **Scale**: each folder is listed once, page by page, and only the files to catalog are kept in memory, so a folder with millions of files needs memory for `max_objects` files. Listing time grows with the number of files under the folder, including files below `max_depth`, so point `include` at the folders you mean to catalog. Folders matched by one `include` are listed in parallel, up to the source-level `max_workers` (default 8) at a time.
- GCS is read through its S3-compatible API, so content type and language come from one request per cataloged file. GCS has no separate creation time in this API, only last modified.

##### Tables and documents in one path spec

When `include` also names tables, the same path spec catalogs both. Files of a `file_types` format (Parquet, CSV, JSON, Avro and the others) are ingested as tables exactly as without `unstructured`; every other file under the folder before `{table}` (or before the file pattern) is cataloged as a File dataset.

```yaml
path_specs:
  - include: gs://my-bucket/finance/{table}/*.*
    unstructured:
      enabled: true
```

- `gs://my-bucket/finance/sales/part1.parquet` and its sibling files form the `finance/sales` table.
- `gs://my-bucket/finance/policy.pdf` and `gs://my-bucket/finance/sales/memo.docx` become File datasets.
- A table-format file is never cataloged as a File dataset, even where the table pattern does not reach it, so no file is cataloged twice.
- Table fields (`file_types`, `default_extension`, `table_name`, `tables_filter_pattern`, `extension_map`) apply to the tables. Changing `file_types` moves files between the two: a format left out of `file_types` is cataloged as documents.
- Folder statistics count the documents only.

#### Checking path_specs before you ingest

`datahub recipe probe` lists what your recipe can see and judges it with the same `path_specs`
rules ingestion uses, without ingesting anything:

```shell
datahub recipe probe methods --recipe gcs.yml
datahub recipe probe run buckets --recipe gcs.yml
datahub recipe probe run folders --recipe gcs.yml --bucket my-bucket --prefix data/
datahub recipe probe run objects --recipe gcs.yml --bucket my-bucket --prefix data/
datahub recipe probe run datasets --recipe gcs.yml --path-spec 0 --report-to datasets.json
datahub recipe probe filter --recipe gcs.yml --from-run datasets.json
datahub recipe probe filter --recipe gcs.yml --kind Table --name gs://my-bucket/data/events
datahub recipe probe run path_spec_folders --recipe gcs.yml --path-spec 1 --report-to folders.json
datahub recipe probe filter --recipe gcs.yml --kind Folder --from-run folders.json
```

- The probe uses the same S3-compatible client and credentials as ingestion, and only lists
  (`ListBuckets`, `ListObjectsV2`). It never reads object contents. That limit is in the
  probe's code, not in the credential: `roles/storage.objectViewer` can read objects too.
- For a probe-only credential, grant `storage.buckets.list` and `storage.objects.list` only.
  Without `storage.buckets.list` on the project, `buckets` reports a failure, not an empty
  list.
- Names are `gs://` URIs, as you write them in `path_specs`. Bucket names are bare
  (`my-bucket`).
- `datasets` lists candidates, including the ones `path_specs` drop; `probe filter` says which
  rule drops each one (for example `path_specs[0].tables_filter_pattern`).
- For a `{table}` path_spec the verdict is decided at the table folder. `exclude`, `file_types`
  and the files in the selected partitions are applied per file during ingestion, so a table
  folder whose files all fail them is reported as included, with a warning. Use `objects` to
  check its files.
- `folders` lists the folders one level under a bucket and prefix, to write an include against.
  For an `emit_folders_only` path_spec, `datasets` lists nothing: list its folders with
  `path_spec_folders --path-spec N` and judge them with `probe filter --kind Folder`.
- For an `unstructured` path_spec, `datasets` lists the files ingestion would catalog, chosen
  the same way (depth limit, `exclude`, hidden paths and sampling), from listings alone. Each
  row names its folder and whether that folder was sampled. `path_spec_folders` lists the
  folders it matches. `probe filter --kind Table` judges a file (reporting
  `unstructured.max_depth`, `exclude` or hidden paths), but cannot know which files sampling
  will pick, so it warns when a folder may be sampled.
  When the path_spec also names tables, `datasets` lists its tables as well, and
  `probe filter` judges a table-format file by the table rules.
- A listing denied while `datasets` or `path_spec_folders` walks a path_spec (resolving its
  wildcards, or listing its table folders) is reported as a failure, at any depth: ingestion
  stops the whole run on it, so later path_specs are not ingested either. The rows listed
  before the denial are still returned. A missing bucket under a `{table}` path_spec is only a
  warning, because ingestion warns "Missing bucket" and skips that path_spec.
- A credential that is rejected (a wrong HMAC secret, or WIF / ADC credentials that cannot be
  loaded or refreshed) is reported as a connection error. The error names the failure type
  only, never the credential material, token file paths or the token endpoint's response.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

#### Supported file types

Supported file types are as follows:

- CSV
- TSV
- JSONL
- JSON
- Parquet
- Apache Avro

Schemas for Parquet and Avro files are extracted as provided.

Schemas for schemaless formats (CSV, TSV, JSONL, JSON) are inferred. For CSV, TSV and JSONL files, we consider the first 100 rows by default, which can be controlled via the `max_rows` recipe parameter (see [below](#config-details))
JSON file schemas are inferred on the basis of the entire file (given the difficulty in extracting only the first few objects of the file), which may impact performance.
We are working on using iterator-based JSON parsers to avoid reading in the entire JSON object.

#### File type detection

The format of a file is detected from its name. The connector first checks the apparent extension (everything after the last dot) and accepts it only if it matches one of the supported file types above. For files compressed with `.gz`, `.gzip`, or `.bz2` (when `enable_compression` is enabled on the path_spec, which is the default), the compression suffix is stripped and the inner extension is checked the same way (so `data.json.gz` is treated as JSON). Extension matching is case-insensitive.

File names whose stem contains dots — for example `events.account.update-2026-05-27-<hash>.gz` — are **not** misinterpreted as having an extension of `.update-2026-05-27-<hash>`. When compression is enabled, such files fall back to `path_spec.default_extension` if it is set, and are skipped otherwise; when compression is disabled, compressed files are skipped. When `default_extension` is set, any other file whose format cannot be inferred from its name is parsed as that format, including stray files such as `.crc` checksums or `.txt` manifests; use the path_spec `exclude` patterns to filter those out.

#### Compressed files

The GCS connector runs on the same code as the S3 connector, so it shares the same compression handling. When `path_spec.enable_compression` is `true` (the default), the connector transparently reads compressed files whose inner content is one of the supported file types. Supported compression formats are `.gz`, `.bz2`, and `.zip`.

For `.zip` archives:

- Only the **first entry with a supported extension** is read. If an archive contains more than one supported entry, a warning is added to the ingestion report and only the first is processed.
- The archive is selected by its name like any other compressed file, so name it with the inner format (`data.csv.zip`) or set `default_extension` for bare `archive.zip` files. The member that is read is the first one whose extension is in `file_types`, and its extension decides how it is parsed.
- macOS `__MACOSX/` and `._*` metadata members are ignored.
- Only the bytes needed (the central directory and the selected entry) are downloaded from Google Cloud Storage via range requests, so large archives are not fully downloaded for schema inference.
- To guard against zip-bomb archives, an entry whose **uncompressed** size exceeds `path_spec.max_zip_entry_size` (default 512 MiB) is skipped with a warning. Increase this value if you need to read larger entries.

Set `path_spec.enable_compression` to `false` to skip compressed files; they are not ingested.

#### Profiling

Profiling is supported for GCS and, when enabled, extracts:

- Row and column counts for each dataset
- For each column, if profiling is enabled:
  - null counts and proportions
  - distinct counts and proportions
  - minimum, maximum, mean, median, standard deviation, some quantile values
  - histograms or frequencies of unique values

Profiling is a pure-Python implementation (built on `pyarrow` and Apache DataSketches) and requires no Spark, Hadoop, or JVM. Distinct counts and quantiles/histograms are approximate (DataSketches). GCS files are read over the S3-interoperability endpoint using the same credentials configured for ingestion, so no extra setup is needed beyond enabling profiling.

Enabling profiling will slow down ingestion runs.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
