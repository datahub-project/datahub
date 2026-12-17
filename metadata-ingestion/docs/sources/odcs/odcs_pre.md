### Overview

The `odcs` module reads ODCS v3.0, v3.1 and v3.2 contract files and emits, per `schema[]`
entry, a dataset with the contract's schema and metadata, its quality rules as assertions,
and a native data contract. By default these go on a logical `odcs` dataset, linked to the
physical table when one resolves; [Choosing a mapping](#choosing-a-mapping) covers the alternative of putting
them on the physical table directly.

:::info Looking for the `*.dhub.dc.yaml` CLI?

`datahub datacontract upsert` and its `*.dhub.dc.yaml` files are unrelated to this source and
are being phased out. Ingest ODCS YAML with `source.type: odcs` and `datahub ingest`.

:::

### Prerequisites

#### Install

```bash
pip install 'acryl-datahub[odcs]'
```

#### Supported contracts

- `apiVersion` 3.0.0, 3.0.1 and 3.0.2 (validated against the v3.0.2 JSON Schema), 3.1.0 and
  3.2.0. Anything
  else, including v2.x, is skipped with a warning. `odcs_versions` sets the accepted list.
- One file can describe several tables: each `schema[]` entry becomes its own dataset.
  Contract-level owners, top-level tags and the contract description apply to each of them.
- v3.2 support is partial: v3.2 contracts are accepted and validated, and only the
  additions in the Concept Mapping table are mapped.

#### Where contracts are read from

`path` takes one location or a list mixing any of these:

| Location                    | Example                                | Needs                                                                            |
| --------------------------- | -------------------------------------- | -------------------------------------------------------------------------------- |
| Local file, directory, glob | `./contracts/`, `'**/*.odcs.yaml'`     | —                                                                                |
| S3                          | `s3://my-bucket/contracts/*.odcs.yaml` | `aws_connection`                                                                 |
| GCS                         | `gs://my-bucket/contracts/*.odcs.yaml` | `gcs_connection` (HMAC credentials)                                              |
| HTTP(S), single file        | `https://example.com/orders.odcs.yaml` | `http_connection` for auth: a bearer `token` or `username`/`password`, not both  |
| Git repository              | `git_info` + `path: contracts/`        | An SSH deploy key. Non-URI `path` entries resolve relative to the shallow clone. |

Missing connection blocks are caught when the recipe is validated. `http_connection` also
takes `verify_ssl: false` for trusted hosts with self-signed certificates; turning it off is
reported as a warning. Directories are scanned for `file_extensions` (`.yaml`, `.yml`,
`.odcs.yaml`, `.odcs.yml`).

#### File safety

| Setting                | Default | Effect                                                                                                                                                                                                                             |
| ---------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `max_input_file_bytes` | 5 MB    | Larger files are skipped with a warning before parsing.                                                                                                                                                                            |
| `follow_symlinks`      | `false` | Symlinks are not followed, since that can expose files outside the root in a shared directory. When on, symlinks found in a directory or glob must point inside it; a symlink named directly in `path` is read wherever it points. |
| `strict_validation`    | `false` | Files failing JSON Schema validation are ingested with warnings. Set `true` to skip them; recommended for untrusted input.                                                                                                         |

#### Ingest physical tables first

Physical tables are found from the contract's `servers[]`. With a DataHub connection
(datahub-rest sink) and `verify_physical_urns_exist` on (the default), a table that isn't in
DataHub yet is left unbound with a warning instead of being created as an empty stub. Run the
physical platform's source (Snowflake, Postgres, …) before this one.

#### Enable Logical Models to see logical datasets

Logical `odcs` datasets show in the UI only with `LOGICAL_MODELS_ENABLED` on. On DataHub
Core, set it as an environment variable on the `datahub-gms` container; on DataHub Cloud, ask
your administrator. The metadata is ingested either way.
