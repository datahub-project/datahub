### Overview

The `vertexai` module ingests metadata from Vertex AI into DataHub. It extracts Models, Datasets, Training Jobs, Endpoints, Experiments, Experiment Runs, Model Evaluations, and Pipelines from Vertex AI.

The source supports ingesting across multiple GCP projects by specifying `project_ids`, `project_labels`, or `project_id_pattern`. Use `env` (e.g., `PROD`, `DEV`, `STAGING`) to distinguish between environments. The optional `platform_instance` field namespaces resources to avoid URN collisions when ingesting from multiple Vertex AI setups.

> **Deprecation Notice**: The `project_id` (singular) configuration field is deprecated and will be removed in a future release. Use `project_ids` (list) instead:
>
> ```yaml
> # Deprecated
> project_id: my-project
>
> # Preferred
> project_ids:
>   - my-project
> ```
>
> **Migration behavior**: If `project_id` is set and `project_ids` is not, the value is automatically moved to `project_ids` and a deprecation warning is logged. If both are set with the same value, `project_id` is silently ignored. If both are set with conflicting values, ingestion fails with a validation error. No manual migration is required — update your recipe at your convenience to silence the warning.

**Performance**: Models, pipeline runs, experiments and experiment runs are read newest first, by update time. By default, every ingestion reads the whole history. To skip pipeline runs and custom training jobs that have not changed, load everything once and then turn on `skip_unchanged_runs` (see "Reading only what changed" below). Limits like `max_training_jobs_per_type` cap how many resources an ingestion processes. Vertex AI does not sort its job lists, so `max_training_jobs_per_type: 1000` keeps an arbitrary 1000 jobs of each type. With `skip_unchanged_runs` on, custom training jobs created since the last ingestion come first.

**Rate limiting**: If you see `429 Quota Exceeded` errors, or the report shows quota waits, turn on rate limiting with `rate_limit: true`. With it on, `requests_per_min` (default 600) is one budget for the whole run, covering every Vertex AI request and retry attempt across all projects and regions together. With it off, requests are not limited. Google's quota of 600 resource management requests per minute applies per project, per region. Lower `requests_per_min` (e.g. `300`) if other workloads share that quota.

Enabling `stateful_ingestion` soft-deletes entities that were deleted from Vertex AI since the previous run. Entities the connector could not read in a run are kept, and the report says why. A Vertex AI dataset that an AutoML job names stays while it exists in Vertex AI, also when `max_training_jobs_per_type` leaves that job out. `stateful_ingestion.ignore_old_state: true` turns soft-deletion off for that run.

For improved organization in the DataHub UI:

- Model versions are organized under their respective model group folders
- Pipeline tasks sit in their pipeline's folder, and nested tasks show under their container steps in Browse
- Pipeline runs, task runs and job records have no folder, except jobs ingested as Training Jobs before this release, which keep theirs. Pipeline runs show on the Runs tab of their pipeline, and task runs on the Runs tab of their own task

### Prerequisites

Before running ingestion, ensure network connectivity to the source, valid authentication credentials, and read permissions for metadata APIs required by this module.

#### Vertex AI setup

Refer to [Vertex AI documentation](https://cloud.google.com/vertex-ai/docs) for Vertex AI basics.

#### GCP Authentication

Set up Application Default Credentials (ADC) following [GCP docs](https://cloud.google.com/docs/authentication/provide-credentials-adc#how-to).

##### Permissions

Grant the following permissions to the service account on all target projects.

**Default GCP Role:** [roles/aiplatform.viewer](https://cloud.google.com/vertex-ai/docs/general/access-control#aiplatform.viewer)

The connector only reads. It never creates, updates or adds to a resource in Google Cloud. This role covers every permission below. Project auto-discovery also needs `resourcemanager.projects.get`, as described under Project Auto-Discovery Permissions.

| Permission                                             | Description                                                                           |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------- |
| `aiplatform.models.list`                               | Allows a user to view and list all ML models in a project                             |
| `aiplatform.models.get`                                | Allows a user to view details of a specific ML model                                  |
| `aiplatform.endpoints.list`                            | Allows a user to view and list all prediction endpoints in a project                  |
| `aiplatform.trainingPipelines.list`                    | Allows a user to view and list all training pipelines in a project                    |
| `aiplatform.customJobs.list`                           | Allows a user to view and list all custom jobs in a project                           |
| `aiplatform.customJobs.get`                            | Allows a user to view details of a specific custom job                                |
| `aiplatform.contexts.list`                             | Allows a user to view and list all contexts (experiments) in a project                |
| `aiplatform.contexts.get`                              | Allows a user to view details of a specific context                                   |
| `aiplatform.artifacts.list`                            | Allows a user to view and list all ML Metadata artifacts in a project                 |
| `aiplatform.artifacts.get`                             | Allows a user to view details of a specific ML Metadata artifact                      |
| `aiplatform.metadataStores.list`                       | Allows a user to view and list all metadata stores in a project                       |
| `aiplatform.metadataStores.get`                        | Allows a user to view details of a specific metadata store                            |
| `aiplatform.executions.list`                           | Allows a user to view and list all executions in a project                            |
| `aiplatform.executions.queryExecutionInputsAndOutputs` | Allows a user to read the input and output artifacts of an execution                  |
| `aiplatform.modelEvaluations.list`                     | Allows a user to view and list the evaluations of a model                             |
| `aiplatform.modelEvaluations.get`                      | Allows a user to view details of a specific model evaluation                          |
| `aiplatform.locations.list`                            | Lists a project's regions (for `discover_regions` or to check a region the SDK lacks) |
| `aiplatform.datasets.list`                             | Allows a user to view and list all datasets in a project                              |
| `aiplatform.datasets.get`                              | Allows a user to view details of a specific dataset                                   |
| `aiplatform.pipelineJobs.list`                         | Allows a user to view and list all pipeline jobs in a project                         |
| `aiplatform.pipelineJobs.get`                          | Allows a user to view details of a specific pipeline job                              |

The connector also reads the model links that DataHub already stores, so the token the recipe uses for DataHub (`datahub_api`, or the `datahub-rest` sink) needs read access to DataHub. A `datahub-kafka` sink needs `rest_fallback` or `datahub_api` for this. See Lineage for what happens without it.

:::note ML Metadata Permissions

ML Metadata extraction is enabled by default. All the permissions above are in `roles/aiplatform.viewer`. If the service account lacks the ML Metadata permissions, training jobs are written without the details below and the report warns. Experiments cannot be read at all without them, so for a project listed in `project_ids` the run fails, after writing everything else, until the permissions are granted or `include_experiments: false` is set. What each setting controls:

- `use_ml_metadata_for_lineage: false` stops the ML Metadata lineage calls for training jobs.
- `extract_execution_metrics: false` stops training-job hyperparameters and metrics from being read. With both this and `use_ml_metadata_for_lineage` set to `false`, training jobs make no ML Metadata calls.
- `include_evaluations: false` stops the model evaluation calls.
- Experiments and their runs always read ML Metadata (contexts, artifacts, executions). Only `include_experiments: false` stops them.

If a training-job ML Metadata read is refused, that job is written without ML Metadata lineage, hyperparameters and metrics, because the two are read together. Until the read has worked once in a region, 25 refusals in a row stop it there for the rest of the run. Turning off `use_ml_metadata_for_lineage` skips the artifact lineage call (`queryExecutionInputsAndOutputs`), so a refusal of only that permission then no longer costs hyperparameters and metrics.

:::

:::note Project Auto-Discovery Permissions

When using `project_labels` or `project_id_pattern` to auto-discover projects, the service account also needs `resourcemanager.projects.get` (granted via [`roles/browser`](https://cloud.google.com/iam/docs/understanding-roles#browser)) on each candidate project. This is in addition to the Vertex AI permissions listed above and is required so the Cloud Resource Manager `search_projects` API can return the project. If you specify `project_ids` explicitly, no Resource Manager permissions are needed.

:::

#### Create a service account and assign roles

1. Create a service account following [GCP docs](https://cloud.google.com/iam/docs/creating-managing-service-accounts#iam-service-accounts-create-console) and assign the role above
2. Download the service account JSON keyfile

   Example credential file:

   ```json
   {
     "type": "service_account",
     "project_id": "project-id-1234567",
     "private_key_id": "d0121d0000882411234e11166c6aaa23ed5d74e0",
     "private_key": "-----BEGIN PRIVATE KEY-----\nMIIyourkey\n-----END PRIVATE KEY-----",
     "client_email": "test@suppproject-id-1234567.iam.gserviceaccount.com",
     "client_id": "113545814931671546333",
     "auth_uri": "https://accounts.google.com/o/oauth2/auth",
     "token_uri": "https://oauth2.googleapis.com/token",
     "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
     "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/test%suppproject-id-1234567.iam.gserviceaccount.com"
   }
   ```

3. To provide credentials to the source, you can either:

   Set an environment variable:

   ```sh
   $ export GOOGLE_APPLICATION_CREDENTIALS="/path/to/keyfile.json"
   ```

   _or_

   Set credential config in your source based on the credential json file. For example:

   ```yml
   credential:
     private_key_id: "d0121d0000882411234e11166c6aaa23ed5d74e0"
     private_key: "-----BEGIN PRIVATE KEY-----\nMIIyourkey\n-----END PRIVATE KEY-----\n"
     client_email: "test@suppproject-id-1234567.iam.gserviceaccount.com"
     client_id: "123456678890"
   ```
