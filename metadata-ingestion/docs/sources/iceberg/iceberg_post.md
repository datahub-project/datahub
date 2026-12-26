### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Setting up connection to an Iceberg catalog

There are multiple servers compatible with the Iceberg Catalog specification. DataHub's `iceberg` connector uses `pyiceberg`
library to extract metadata from them. The recipe for the source consists of 2 parts:

1. `catalog` part which is passed as-is to the `pyiceberg` library and configures the connection and its details (i.e. authentication).
   The name of catalog specified in the recipe has no consequence, it is just a formal requirement from the library.
   Only one catalog will be considered for the ingestion.
2. The remaining configuration consists of parameters, such as `env` or `stateful_ingestion` which are standard
   DataHub's ingestor configuration parameters and are described in the [Config Details](#config-details) chapter.

This chapter showcases several examples of setting up connections to an Iceberg catalog, varying based on the underlying
implementation. Iceberg is designed to have catalog and warehouse separated, which is reflected in how we configure it.
It is especially visible when using Iceberg REST Catalog - which can use many blob storages
(AWS S3, Azure Blob Storage, MinIO) as a warehouse.

Note that, for advanced users, it is possible to specify a custom catalog client implementation via `py-catalog-impl`
configuration option - refer to `pyiceberg` documentation on details.

#### Glue catalog + S3 warehouse

The minimal configuration for connecting to Glue catalog with S3 warehouse:

```yaml
source:
  type: "iceberg"
  config:
    catalog:
      my_catalog:
        type: "glue"
        s3.region: "us-west-2"
        region_name: "us-west-2"
```

Where `us-west-2` is the region from which you want to ingest. The above configuration will work assuming your pod or environment in which
you run your datahub CLI is already authenticated to AWS and has proper permissions granted (see below). If you need
to specify secrets directly, use the following configuration as the template:

```yaml
source:
  type: "iceberg"
  config:
    catalog:
      demo:
        type: "glue"
        s3.region: "us-west-2"
        s3.access-key-id: "${AWS_ACCESS_KEY_ID}"
        s3.secret-access-key: "${AWS_SECRET_ACCESS_KEY}"
        s3.session-token: "${AWS_SESSION_TOKEN}"

        aws_access_key_id: "${AWS_ACCESS_KEY_ID}"
        aws_secret_access_key: "${AWS_SECRET_ACCESS_KEY}"
        aws_session_token: "${AWS_SESSION_TOKEN}"
        region_name: "us-west-2"
```

This example uses references to fill credentials (either from Secrets defined in Managed Ingestion or environmental variables).
It is possible (but not recommended due to security concerns) to provide those values in plaintext, directly in the recipe.

##### Glue and S3 permissions required

The role used by the ingestor for ingesting metadata from Glue Iceberg Catalog and S3 warehouse is:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["glue:GetDatabases", "glue:GetTables", "glue:GetTable"],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket", "s3:GetObjectVersion"],
      "Resource": [
        "arn:aws:s3:::<bucket used by the warehouse>",
        "arn:aws:s3:::<bucket used by the warehouse>/*"
      ]
    }
  ]
}
```

#### Iceberg REST Catalog + MinIO

The following configuration assumes MinIO defines authentication using the `s3.*` prefix. Note the specification of `s3.endpoint`, assuming
MinIO listens on port `9000` at `minio-host`. The `uri` parameter points at Iceberg REST Catalog (IRC) endpoint (in this case `iceberg-catalog:8181`).

```yaml
source:
  type: "iceberg"
  config:
    catalog:
      demo:
        type: "rest"
        uri: "http://iceberg-catalog:8181"
        s3.access-key-id: "${AWS_ACCESS_KEY_ID}"
        s3.secret-access-key: "${AWS_SECRET_ACCESS_KEY}"
        s3.region: "eu-east-1"
        s3.endpoint: "http://minio-host:9000"
```

#### Iceberg REST Catalog (with authentication) + S3

This example assumes IRC requires token authentication (via `Authorization` header). There are more options available,
see https://py.iceberg.apache.org/configuration/#rest-catalog for details. Moreover, the assumption here is that the
environment (i.e. pod) is already authenticated to perform actions against AWS S3.

```yaml
source:
  type: "iceberg"
  config:
    catalog:
      demo:
        type: "rest"
        uri: "http://iceberg-catalog-uri"
        token: "token-value"
        s3.region: "us-west-2"
```

##### Performance tuning for large REST catalogs

Ingesting a catalog with thousands of tables is dominated by one `loadTable` request per table. Three settings
decide how long that takes:

- `processing_threads` (default `1`) loads tables strictly one after another. Every table costs at least one
  catalog round trip, so raising it to e.g. `8` or `16` shortens the run almost proportionally. See
  [Troubleshooting](#exceptions-while-increasing-processing_threads) if you hit open-file limits.
- `snapshot-loading-mode` is passed to the REST catalog as the `snapshots` parameter of `loadTable`. DataHub only
  reads the current snapshot, so it defaults this to `refs` (snapshots referenced by a branch or tag) instead of
  the Iceberg default `all`. For tables with a long snapshot history this shrinks the response from megabytes to
  kilobytes. Set `snapshot-loading-mode: all` under the catalog if you need the previous behaviour.
- `header.X-Iceberg-Access-Delegation` controls credential vending. pyiceberg requests `vended-credentials` by
  default, which makes some catalogs (for example Apache Polaris) obtain temporary storage credentials on every
  `loadTable`. DataHub never reads data files unless profiling is enabled, so with profiling off you can turn this
  off, e.g. `header.X-Iceberg-Access-Delegation: ""` for Polaris. Whether an empty value is accepted depends on the
  catalog implementation, so check its documentation first.

```yaml
source:
  type: "iceberg"
  config:
    processing_threads: 8
    catalog:
      demo:
        type: "rest"
        uri: "http://iceberg-catalog-uri"
        snapshot-loading-mode: refs # DataHub default, shown for clarity
```

##### Special REST connection parameters for resiliency

Unlike other parameters provided in the dictionary under the `catalog` key, `connection` parameter is a custom feature in
DataHub, allowing to inject connection resiliency parameters to the REST connection made by the ingestor. `connection`
allows for 2 parameters:

- `timeout` is provided as amount of seconds, it needs to be whole number (or `null` to turn it off)
- `retry` is a complex object representing parameters used to create [urllib3 Retry object](https://urllib3.readthedocs.io/en/latest/reference/urllib3.util.html#module-urllib3.util.retry).
  There are many possible parameters, most important would be `total` (total retries) and `backoff_factor`. See the linked docs
  for the details.

```yaml
source:
  type: "iceberg"
  config:
    catalog:
      demo:
        type: "rest"
        uri: "http://iceberg-catalog-uri"
        connection:
          retry:
            backoff_factor: 0.5
            total: 3
          timeout: 120
```

To send custom HTTP headers with every request to the REST catalog, add them to the catalog configuration as
`header.<name>` properties. These are handled natively by pyiceberg, and are applied before the catalog is created,
so with the legacy `credential` flow they are also sent on the initial OAuth token request. With `auth.type: oauth2`
they are not sent on the token request. This is useful for catalogs requiring a header on all traffic, for example
Apache Polaris deployments requiring a `Polaris-Realm` header:

```yaml
source:
  type: "iceberg"
  config:
    env: dev
    catalog:
      my_catalog:
        type: rest
        uri: http://localhost:8181/api/catalog
        credential: client_id:client_secret
        header.Polaris-Realm: my-realm
```

#### Google BigLake REST Catalog + GCS warehouse

DataHub supports ingesting metadata from [Google BigLake](https://cloud.google.com/bigquery/docs/biglake-intro) via the Iceberg REST Catalog API.
BigLake provides unified governance and security for data across data lakes and data warehouses.

PyIceberg 0.9+ natively supports BigLake authentication using Google Cloud's Application Default Credentials (ADC).

##### Prerequisites

1. **GCP Project** with BigLake API enabled:

   ```bash
   gcloud services enable biglake.googleapis.com --project=YOUR_PROJECT_ID
   ```

2. **Service Account** with required permissions:

   - `biglake.catalogs.get`
   - `biglake.tables.get`
   - `biglake.tables.list`
   - `biglake.databases.get`
   - `biglake.databases.list`
   - Storage Object Viewer (for GCS buckets containing Iceberg data)

3. **BigLake Catalog** created in your GCP project:
   ```bash
   gcloud alpha biglake catalogs create CATALOG_NAME \
     --location=REGION \
     --project=PROJECT_ID
   ```

##### Authentication Setup

BigLake authentication uses Application Default Credentials (ADC). DataHub provides automatic OAuth scope fixing for seamless integration.

**Setup:**

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
export GCP_PROJECT_ID=your-project-id
export GCS_WAREHOUSE_BUCKET=your-bucket-name
```

##### Configuration

```yaml
source:
  type: iceberg
  config:
    catalog:
      my_biglake_catalog:
        type: rest
        uri: https://biglake.googleapis.com/iceberg/v1/restcatalog
        warehouse: gs://my-bucket
        auth:
          type: google
          google:
            scopes:
              - https://www.googleapis.com/auth/cloud-platform
        header.x-goog-user-project: my-project
        header.X-Iceberg-Access-Delegation: "" # End-user credentials mode
        connection:
          timeout: 120
          retry:
            total: 5
            backoff_factor: 0.3
```

**Key Configuration Parameters:**

- `auth.type: google` - Uses Application Default Credentials
- `auth.google.scopes` - OAuth scopes required for BigLake access
- `header.x-goog-user-project` - Specifies the GCP project for billing
- `header.X-Iceberg-Access-Delegation: ""` - Uses end-user credentials mode

##### How Authentication Works

When using `auth.type: google` with explicit scopes:

1. **Discovers credentials** using Google Cloud's Application Default Credentials (ADC) chain:

   - **Environment Variable**: `GOOGLE_APPLICATION_CREDENTIALS` pointing to service account JSON (most common)
   - **gcloud CLI**: Credentials from `gcloud auth application-default login`
   - **GCE/GKE Metadata Server**: Automatic when running on Google Cloud infrastructure
   - **Workload Identity**: Automatic when using GKE Workload Identity

2. **Uses explicit OAuth scopes**: The `auth.google.scopes` configuration ensures the correct `cloud-platform` scope is used for BigLake access

   - PyIceberg passes the scopes directly to `google.auth.default()`
   - Requires `google-auth` library to be installed (included in DataHub dependencies)

3. **Handles token refresh**: Automatic token refresh with no manual management needed

##### Using Managed Ingestion with Secrets

For production environments using Managed Ingestion (via the DataHub UI), you can securely store your GCP service account credentials as DataHub secrets instead of using environment variables.

**Step 1: Create a Secret in DataHub**

1. Navigate to **Settings** > **Secrets** in the DataHub UI
2. Click **Create new secret**
3. Enter a name (e.g., `BIGLAKE_SERVICE_ACCOUNT_JSON`)
4. Paste the **entire contents** of your GCP service account JSON file as the value
5. Optionally add a description
6. Click **Create**

**Step 2: Reference the Secret in Your Recipe**

Use the `${SECRET_NAME}` syntax to reference your secret in the ingestion recipe:

```yaml
source:
  type: iceberg
  config:
    env: prod
    catalog:
      my_biglake_catalog:
        type: rest
        uri: https://biglake.googleapis.com/iceberg/v1/restcatalog
        warehouse: gs://my-bucket
        auth:
          type: google
          google:
            credentials_json: ${BIGLAKE_SERVICE_ACCOUNT_JSON}
            scopes:
              - https://www.googleapis.com/auth/cloud-platform
        header.x-goog-user-project: my-project
        header.X-Iceberg-Access-Delegation: ""

sink:
  type: datahub-rest
  config:
    server: ${DATAHUB_GMS_URL}
    token: ${DATAHUB_GMS_TOKEN}
```

The secret will be automatically resolved at runtime when the ingestion executes.

**Alternative: Using Structured Credentials**

You can also use individual secrets for each credential component, which provides better validation:

```yaml
source:
  type: iceberg
  config:
    catalog:
      my_biglake_catalog:
        type: rest
        uri: https://biglake.googleapis.com/iceberg/v1/restcatalog
        warehouse: gs://my-bucket
        auth:
          type: google
          google:
            credentials:
              project_id: ${GCP_PROJECT_ID}
              private_key_id: ${GCP_PRIVATE_KEY_ID}
              private_key: ${GCP_PRIVATE_KEY}
              client_email: ${GCP_CLIENT_EMAIL}
              client_id: ${GCP_CLIENT_ID}
            scopes:
              - https://www.googleapis.com/auth/cloud-platform
        header.x-goog-user-project: ${GCP_PROJECT_ID}
        header.X-Iceberg-Access-Delegation: ""
```

Create these individual secrets in DataHub:

- `GCP_PROJECT_ID`
- `GCP_PRIVATE_KEY_ID`
- `GCP_PRIVATE_KEY` (the private key value from your service account JSON)
- `GCP_CLIENT_EMAIL`
- `GCP_CLIENT_ID`

**Step 3: Deploy via DataHub UI**

1. Navigate to **Data Sources** > **Create Source**
2. Select **Iceberg** as the source type
3. Enter a **Source Name**, then paste your recipe configuration with secret references into the recipe editor
4. Configure a schedule in the **Sync Schedule** section (optional)
5. Click **Save and Run**

##### Using Vended Credentials (Optional)

**Important**: Vended credentials require your BigLake catalog to be configured with `CREDENTIAL_MODE_SERVICE_ACCOUNT`. Most BigLake catalogs use `CREDENTIAL_MODE_END_USER` by default, which **does not** support vended credentials.

If you get an error stating "X-Iceberg-Access-Delegation header must not contain vended-credentials when credential mode is CREDENTIAL_MODE_END_USER", your catalog doesn't support this feature. Use the standard configuration with `header.X-Iceberg-Access-Delegation: ""` instead.

For catalogs that support vended credentials, set `header.X-Iceberg-Access-Delegation: vended-credentials`:

```yaml
source:
  type: iceberg
  config:
    catalog:
      my_biglake_catalog:
        type: rest
        uri: https://biglake.googleapis.com/iceberg/v1/restcatalog
        warehouse: gs://my-bucket
        auth:
          type: google
          google:
            scopes:
              - https://www.googleapis.com/auth/cloud-platform
        header.x-goog-user-project: my-project
        header.X-Iceberg-Access-Delegation: vended-credentials # Only for CREDENTIAL_MODE_SERVICE_ACCOUNT
```

**When to use vended credentials:**

- Running ingestion from environments without direct GCS access
- Implementing fine-grained access control through BigLake
- Avoiding long-lived service account keys

BigLake will generate short-lived service account token scoped to the specific tables being accessed.

##### Troubleshooting

**Error: "invalid_scope: Invalid OAuth scope or ID token audience provided"**

This error occurs when OAuth scopes are not properly configured. To fix:

- Ensure `auth.google.scopes` is set to `["https://www.googleapis.com/auth/cloud-platform"]` in your configuration
- Verify `google-auth` library is installed: `pip install google-auth`
- Check that `GOOGLE_APPLICATION_CREDENTIALS` points to a valid service account JSON file

**Error: "X-Iceberg-Access-Delegation header must not contain vended-credentials when credential mode is CREDENTIAL_MODE_END_USER"**

- Your BigLake catalog uses end-user credentials mode, which doesn't support vended credentials
- **Solution**: Use `header.X-Iceberg-Access-Delegation: ""` (empty string) in your configuration
- Vended credentials only work with `CREDENTIAL_MODE_SERVICE_ACCOUNT`

**Error: "Authentication failed"**

- Verify ADC is configured: `gcloud auth application-default print-access-token`
- Check service account has required permissions
- Ensure BigLake API is enabled: `gcloud services list --enabled | grep biglake`

**Error: "Catalog not found"**

- Verify catalog exists: `gcloud alpha biglake catalogs list --location=REGION --project=PROJECT`
- Check URI format: `https://biglake.googleapis.com/v1/projects/{PROJECT}/locations/{REGION}/catalogs/{CATALOG}`

**Error: "Permission denied on GCS warehouse"**

- Grant Storage Object Viewer role to service account:
  ```bash
  gsutil iam ch serviceAccount:SA_EMAIL:roles/storage.objectViewer gs://BUCKET_NAME
  ```

**Error: "User project header required"**

- Ensure `header.x-goog-user-project` is set to your GCP project ID

#### SQL catalog + Azure DLS as the warehouse

This example targets `Postgres` as the sql-type `Iceberg` catalog and uses Azure DLS as the warehouse.

```yaml
source:
  type: "iceberg"
  config:
    catalog:
      demo:
        type: sql
        uri: postgresql+psycopg2://user:password@sqldatabase.postgres.database.azure.com:5432/icebergcatalog
        adlfs.tenant-id: <Azure tenant ID>
        adlfs.account-name: <Azure storage account name>
        adlfs.client-id: <Azure Client/Application ID>
        adlfs.client-secret: <Azure Client Secret>
```

#### Concept Mapping

<!-- This should be a manual mapping of concepts from the source to the DataHub Metadata Model -->
<!-- Authors should provide as much context as possible about how this mapping was generated, including assumptions made, known shortcuts, & any other caveats -->

This ingestion source maps the following Source System Concepts to DataHub Concepts:

<!-- Remove all unnecessary/irrelevant DataHub Concepts -->

| Source Concept                                                                                                                          | DataHub Concept                                                        | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| --------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `iceberg`                                                                                                                               | [Data Platform](docs/generated/metamodel/entities/dataPlatform.md)     |                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Table                                                                                                                                   | [Dataset](docs/generated/metamodel/entities/dataset.md)                | An Iceberg table is registered inside a catalog using a name, where the catalog is responsible for creating, dropping and renaming tables. Catalogs manage a collection of tables that are usually grouped into namespaces. The name of a table is mapped to a Dataset name. If a [Platform Instance](https://docs.datahub.com/docs/platform-instances/) is configured, it will be used as a prefix: `<platform_instance>.my.namespace.table`. |
| [Table property](https://iceberg.apache.org/docs/latest/configuration/#table-properties)                                                | [User (a.k.a CorpUser)](docs/generated/metamodel/entities/corpuser.md) | The value of a table property can be used as the name of a CorpUser owner. This table property name can be configured with the source option `user_ownership_property`.                                                                                                                                                                                                                                                                        |
| [Table property](https://iceberg.apache.org/docs/latest/configuration/#table-properties)                                                | CorpGroup                                                              | The value of a table property can be used as the name of a CorpGroup owner. This table property name can be configured with the source option `group_ownership_property`.                                                                                                                                                                                                                                                                      |
| Table parent folders (excluding [warehouse catalog location](https://iceberg.apache.org/docs/latest/configuration/#catalog-properties)) | Container                                                              | Available in a future release                                                                                                                                                                                                                                                                                                                                                                                                                  |
| [Table schema](https://iceberg.apache.org/spec/#schemas-and-data-types)                                                                 | SchemaField                                                            | Maps to the fields defined within the Iceberg table schema definition.                                                                                                                                                                                                                                                                                                                                                                         |

#### DataHub Iceberg REST Catalog

DataHub also implements the Iceberg REST Catalog. See the [Iceberg Catalog documentation](docs/iceberg-catalog.md) for more details.

#### Integration Details

For advanced Iceberg behavior and tuning, refer to:

- [Iceberg catalog properties](https://iceberg.apache.org/docs/latest/configuration/#catalog-properties)
- [Iceberg table properties](https://iceberg.apache.org/docs/latest/configuration/#table-properties)
- [Iceberg specification](https://iceberg.apache.org/spec/)
- [PyIceberg configuration](https://py.iceberg.apache.org/)

#### Checking a recipe before ingesting

`datahub recipe probe` lists what the catalog holds and says what your patterns would keep, using
the same catalog configuration and credentials as ingestion. It reads catalog listings and table
metadata files only, never data files.

```shell
datahub recipe probe run namespaces --recipe recipe.yml
datahub recipe probe run tables --recipe recipe.yml --namespace sales
datahub recipe probe run columns --recipe recipe.yml --namespace sales --table orders
datahub recipe probe filter --recipe recipe.yml --kind Table --parent sales --name orders
```

Two matching rules are worth knowing when writing patterns:

- `namespace_pattern` is matched against the namespace name. Only top-level namespaces are
  ingested; tables in nested namespaces are not.
- `table_pattern` is matched against `<namespace>.<table>`, not the bare table name, so write
  `^sales\.orders$` rather than `^orders$`.

#### Catalog labels as tags

An Iceberg REST catalog can return labels when it loads a table. Labels are key-value metadata on the table and on its columns, such as classification or ownership. Databricks Unity Catalog uses them to expose its tags. The connector ingests these labels as DataHub tags:

- Table labels become tags on the dataset.
- Column labels become tags on the schema field with the same Iceberg field ID, including fields nested in structs.
- A label becomes the tag `key:value`, or `key` when its value is empty.

Labels are off by default. Set `extract_catalog_labels: true` to turn them on, and use `catalog_label_pattern` to ingest only some label keys:

```yaml
source:
  type: iceberg
  config:
    extract_catalog_labels: true
    catalog_label_pattern:
      deny:
        - "cost_center"
```

Before you turn them on, note how tags are written:

- A table with labels gets its full list of dataset tags from the connector. Tags added to that dataset in the DataHub UI are replaced.
- Removing every label from a table, or filtering them all out with `catalog_label_pattern`, does not remove its tags from DataHub. The connector writes no tags for a table without labels, so the tags from the last run stay. Column tags are rewritten on every run and do not have this problem.

Only REST catalogs return labels. Labels on list elements and map keys or values are not ingested; the ingestion report counts them in `catalog_labels_unmatched_field_ids`.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.

#### Exceptions while increasing `processing_threads`

Each processing thread will open several files/sockets to download manifest files from blob storage. If you experience
exceptions appearing when increasing `processing_threads` configuration parameter, try to increase limit of open
files (e.g. using `ulimit` in Linux).
