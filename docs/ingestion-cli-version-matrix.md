---
description: "Choose the DataHub CLI version for UI and scheduled ingestion per connector and per deployment from one JSON file, without redeploying GMS."
---

# Ingestion CLI Version Matrix

Every UI-triggered run, scheduled run and test connection installs a version of the DataHub CLI (`acryl-datahub`) before it runs the recipe. Without a matrix, that version is the one set on the ingestion source, or else `UI_INGESTION_DEFAULT_CLI_VERSION`.

The CLI version matrix is a JSON file that GMS reads on a schedule. It lets you choose the CLI version for each connector, roll a new version out to some deployments first, and change versions without redeploying GMS.

## The file

```json
{
  "v1.9.0": {
    "snowflake": {
      "_default": "1.9.0.2",
      "cohorts": [
        {
          "version": "1.9.0.3",
          "deployments": ["deployment-a", "deployment-b"]
        }
      ]
    },
    "bigquery": { "_default": "1.9.0.1" }
  }
}
```

- **Top-level keys** are GMS server versions. GMS only reads the entry whose key is exactly its own version, as reported by `GET /config` under `versions."acryldata/datahub".version`. When you upgrade GMS, add an entry for the new version.
- **Connector keys** are the recipe's `source.type` (`snowflake`, `bigquery`, …). Connectors that are not listed use the application default.
- **`_default`** is the version for that connector on every deployment.
- **`cohorts`** pin a version for some deployments. Cohorts are checked in order and the first one whose `deployments` list contains this deployment's ID wins. The deployment ID is `DATAHUB_EXECUTOR_CUSTOMER_ID`. When it is empty, no cohort matches.

A version is any PyPI release of `acryl-datahub`, or `bundled` to run from the venv pre-built into the executor image (see [Bundled ingestion virtual environments](docker/bundled-ingestion-venvs.md)).

GMS keeps working on a bad file. If the file is not a JSON object, GMS keeps the last version it read. If a single entry is malformed, GMS skips it, logs a warning that names it, and keeps the rest.

## Where the file lives

Set `INGESTION_VERSION_MATRIX_URL` on GMS. The scheme picks how it is read:

| URI                 | Read with                                                                                                             |
| ------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `s3://bucket/key`   | The AWS credentials GMS already uses for object storage                                                               |
| `gs://bucket/key`   | Application Default Credentials (Workload Identity on GKE)                                                            |
| `file:///path`      | The local filesystem                                                                                                  |
| `https://host/path` | Plain HTTPS. Set `INGESTION_VERSION_MATRIX_AUTH_TOKEN` if the URL needs an `Authorization` header (a private gist, …) |

GMS reads the file at startup and then every `INGESTION_VERSION_MATRIX_REFRESH_SECONDS` (600 by default). An unset or unreadable URI turns the matrix off and logs a warning. It never blocks GMS startup.

## How a run gets its version

By default, the version set on the ingestion source wins:

1. The CLI version set on the source (**Advanced → CLI Version** in the UI)
2. The first matching cohort for the connector
3. The connector's `_default`
4. `UI_INGESTION_DEFAULT_CLI_VERSION`

Each execution request records which step chose its version in the `cliVersionAudit` field of its `dataHubExecutionRequestInput` aspect: `SOURCE_CONFIG_OVERRIDE`, `MATRIX_COHORT`, `MATRIX_CONNECTOR_DEFAULT` or `APPLICATION_DEFAULT`. To read it:

```shell
datahub get --urn "urn:li:dataHubExecutionRequest:<id>" --aspect dataHubExecutionRequestInput
```

## Let the matrix decide every version

Set `INGESTION_VERSION_MATRIX_IGNORE_SOURCE_VERSION=true` on GMS to stop users from pinning versions. Every run then takes its version from the matrix, then from `UI_INGESTION_DEFAULT_CLI_VERSION`, and step 1 above is skipped.

Some versions are still used:

- **`bundled`.** It picks a runtime rather than a version, so a source set to `bundled` keeps running from the executor's pre-built venv.
- **System sources** (garbage collection, documents). They are bootstrapped with the version they need.
- **Every version, until a matrix has been read.** With no matrix, every pinned source would silently fall back to the default. So GMS keeps using source versions until the first successful read, and logs a warning at startup if no matrix is configured.

The flag never changes what is stored on a source. A version it skips is kept, so turning the flag off restores the old behavior. Each skipped version is also recorded on the execution request, in `cliVersionAudit.ignoredSourceVersion`.

In the UI, the **CLI Version** field is replaced by a **Use bundled venv** checkbox. Ticking it saves `bundled` on the source, and unticking it restores the version the source had before. Other edits leave the version alone. `bundled` only works for connectors built into the executor image. Other connectors fail with `Bundled startup venv not found` and do not fall back to installing a CLI.

### Turning it on safely

Sources pinned to a version usually have a reason, such as a regression in a newer CLI. Move those pins into the matrix before you turn the flag on:

1. List the pinned sources:

   ```graphql
   query {
     listIngestionSources(input: { start: 0, count: 1000 }) {
       ingestionSources {
         urn
         name
         type
         config {
           version
         }
       }
     }
   }
   ```

2. For each version you need to keep, add a cohort or a `_default` to the matrix. Sources set to `bundled` need nothing.
3. Check that the matrix loaded: GMS logs `Successfully refreshed ingestion version matrix`.
4. Set `INGESTION_VERSION_MATRIX_IGNORE_SOURCE_VERSION=true` and restart GMS.
5. Watch the next runs. Their `cliVersionAudit.ignoredSourceVersion` shows which pins were skipped.

## Configuration reference

| Environment variable                             | Default | Description                                                                           |
| ------------------------------------------------ | ------- | ------------------------------------------------------------------------------------- |
| `INGESTION_VERSION_MATRIX_URL`                   | (empty) | Location of the matrix file. Empty turns the matrix off.                              |
| `INGESTION_VERSION_MATRIX_REFRESH_SECONDS`       | `600`   | How often GMS reads the file again.                                                   |
| `INGESTION_VERSION_MATRIX_AUTH_TOKEN`            | (empty) | `Authorization` header for `http(s)` URLs only.                                       |
| `INGESTION_VERSION_MATRIX_IGNORE_SOURCE_VERSION` | `false` | Ignore the CLI version set on ingestion sources, except `bundled` and system sources. |
| `DATAHUB_EXECUTOR_CUSTOMER_ID`                   | (empty) | This deployment's ID, matched against cohort `deployments` lists.                     |
| `UI_INGESTION_DEFAULT_CLI_VERSION`               | (build) | Version used when neither the source nor the matrix picks one.                        |
