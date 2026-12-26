


# Vertex AI

## Overview

Vertexai is a machine learning platform. Learn more in the [official Vertexai documentation](https://cloud.google.com/vertex-ai).

The DataHub integration for Vertexai covers ML entities such as models, features, and related lineage metadata. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept                                                                                                                                       | DataHub Concept                                                                                      | Notes                                                                                                                                                              |
| ---------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `"vertexai"`                                                                                                                                         | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)                               |                                                                                                                                                                    |
| Google Cloud Project                                                                                                                                 | [Container](../../metamodel/entities/container.md) (subtype: `Project`)                              | Top of the Vertex AI hierarchy, one per ingested project                                                                                                           |
| Resource category                                                                                                                                    | [Container](../../metamodel/entities/container.md) (subtype: `Folder`)                               | One per project for each of Models, Training Jobs, Datasets, Endpoints, Pipelines, Experiments, Evaluations                                                        |
| [`Model`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Model)                                            | [ML Model Group](../../metamodel/entities/mlModelGroup.md) (subtype: `ML Model Group`)               | Groups the versions of a model. Requires `include_models` (default `true`)                                                                                         |
| Model folder                                                                                                                                         | [Container](../../metamodel/entities/container.md) (subtype: `Folder`)                               | One per Model under the Models folder; holds the Model Group and its versions                                                                                      |
| [`Model Version`](https://cloud.google.com/vertex-ai/docs/model-registry/versioning)                                                                 | [ML Model](../../metamodel/entities/mlModel.md) (subtype: `ML Model`)                                | Named `{model_name}_{version_id}`; linked to its Model Group, Version Set, training job, training data and endpoints. Requires `include_models` (default `true`)   |
| [`Endpoint`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Endpoint)                                      | [ML Model Deployment](../../metamodel/entities/mlModelDeployment.md) (subtype: —)                    | An endpoint a model version is deployed to, linked from the ML Model; in the Endpoints folder                                                                      |
| [`Model Evaluation`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.ModelEvaluation)                       | [ML Model Deployment](../../metamodel/entities/mlModelDeployment.md) (subtype: —)                    | One per evaluation of a model, in the Models folder. Requires `include_evaluations` (default `true`)                                                               |
| Managed Dataset (Text, Tabular, Image, Video, TimeSeries)                                                                                            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Dataset`)                                  | Emitted when it is the input of an ingested training job; in the Datasets folder. Requires `include_training_jobs` (default `true`)                                |
| Training Job (AutoML Text/Tabular/Image/Video/Forecasting, CustomJob, CustomTrainingJob, CustomContainerTrainingJob, CustomPythonPackageTrainingJob) | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Training Job`)   | In the Training Jobs folder. Requires `include_training_jobs` (default `true`)                                                                                     |
| CustomJob run by a pipeline task                                                                                                                     | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Training Job`)   | Child of the task run that ran it instead of in the Training Jobs folder; see Pipeline-backed jobs below                                                           |
| [`Experiment`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Experiment)                                  | [Container](../../metamodel/entities/container.md) (subtype: `Experiment`)                           | Under the Experiments folder. Requires `include_experiments` (default `true`)                                                                                      |
| [`Experiment Run`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.ExperimentRun)                           | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Experiment Run`) | Tracks params, metrics and artifacts. Requires `include_experiments` (default `true`)                                                                              |
| [`Execution`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Execution)                                    | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Execution`)      | ML Metadata execution started in an experiment run, with its input and output artifacts. Requires `include_experiments` (default `true`)                           |
| [`PipelineJob`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.PipelineJob) (pipeline template)            | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Pipeline`)                              | One stable Data Flow per pipeline, not per run. Requires `include_pipelines` (default `true`)                                                                      |
| Pipeline folder                                                                                                                                      | [Container](../../metamodel/entities/container.md) (subtype: `Folder`)                               | One per pipeline under the Pipelines folder; holds its Data Flow                                                                                                   |
| [Pipeline task](https://cloud.google.com/vertex-ai/docs/pipelines/build-pipeline#understanding-pipelines)                                            | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Task`)                                    | Every step, including nested steps, under its pipeline's Data Flow. Requires `include_pipelines` (default `true`)                                                  |
| PipelineJob run                                                                                                                                      | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Pipeline Run`)   | One per pipeline run. Requires `include_pipelines` (default `true`)                                                                                                |
| Pipeline task run                                                                                                                                    | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Task Run`)       | One per started execution of a step, linked to its Data Job. Requires `include_pipelines` (default `true`)                                                         |
| Artifact in GCS, BigQuery, S3, Azure Blob Storage or Snowflake                                                                                       | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                          | Only referenced as a lineage input/output of jobs, runs and tasks; its subtype is set by that platform's own source. URNs are aligned with `platform_instance_map` |

A Vertex AI Pipeline is identified by its compiled pipeline spec name (`pipelineInfo.name`, i.e. the `@pipeline(name="...")` argument); non-Kubeflow pipelines fall back to `display_name` with any timestamp suffix stripped. This lets lineage aggregate across runs of the same pipeline. **Breaking Change (v1.4.0)**: previously, each pipeline run created a separate DataFlow entity. Existing pipeline entities from earlier versions will appear as separate entities from new ingestion runs; enable stateful ingestion with stale entity removal to clean them up.

Every step of a pipeline is a DataJob, including nested steps: exit handlers, conditions, ParallelFor loops, sub-pipelines, and the tasks inside them. A top-level task is named by its name in the pipeline definition. A nested step is named by its full path: the keys of the steps above it in the pipeline definition and its own key, joined by `.` (for example `exit-handler-1.train`), so same-named steps in different sub-pipelines stay separate. The name shown is the step's display name, or its key when it has none. Nested DataJobs get browse paths under their container steps. Each step inside a ParallelFor is one DataJob, and each pass of the loop is a task run of that step. A step that never ran, such as one inside a condition that evaluated false, still gets its DataJob.

A task run exists only for a step that started: a step that was not triggered or is still pending has none. A task run links to its parent run (the pipeline run, or the run of its container step) and to the runs of the steps it depends on. A finished task run has a result, and the Vertex AI task state is its native result type. With `include_pipelines: true`, a custom job that a pipeline task ran is not written to the Training Jobs folder. It is written as a job record under the task run that ran it only when `include_training_jobs: true`, `training_job_type_pattern` allows `CustomJob`, and the other conditions in Pipeline-backed jobs below hold.

##### Vertex AI Concept Diagram

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/metadata-ingestion/vertexai/concept-mapping.png"/>
</p>


## Module `vertexai`
![Beta](https://img.shields.io/badge/support%20status-Beta-blue)


### Important Capabilities
| Capability | Status | Notes |
| ---------- | ------ | ----- |
| Asset Containers | ✅ | Enabled by default: Experiments are modeled as Container entities; model groups and pipeline templates create folder containers. |
| Descriptions | ✅ | Extract descriptions for Vertex AI Registered Models and Model Versions. |
| [Detect Deleted Entities](../../../../metadata-ingestion/docs/dev_guides/stateful.md#stale-entity-removal) | ✅ | Enabled by default via stateful ingestion. |
| [Platform Instance](../../../platform-instances.md) | ✅ | Optionally set via the `platform_instance` config field to namespace resources when ingesting from multiple Vertex AI setups. |
| Table-Level Lineage | ✅ | Enabled by default: training job → model, dataset → training job, and cross-platform lineage to GCS, BigQuery, S3, Snowflake, and Azure Blob Storage. |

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

**Performance**: Models, pipeline runs, experiments and experiment runs are read newest first, by update time. Training jobs are read in the order Vertex AI returns them, because the connector requests no order for them. Limits like `max_training_jobs_per_type` cap how many resources a run processes: for example, `max_training_jobs_per_type: 1000` processes the first 1000 training jobs of each type in that order.

**Rate limiting**: If you see `429 Quota Exceeded` errors, or the report shows quota waits, turn on rate limiting with `rate_limit: true`. With it on, `requests_per_min` (default 600) is one budget for the whole run, covering every Vertex AI request and retry attempt across all projects and regions together. With it off, requests are not limited. Google's quota of 600 resource management requests per minute applies per project, per region. Lower `requests_per_min` (e.g. `300`) if other workloads share that quota.

Enabling `stateful_ingestion` soft-deletes entities that were deleted from Vertex AI since the previous run. Entities the connector could not read in a run are kept, and the report says why. `stateful_ingestion.ignore_old_state: true` turns soft-deletion off for that run.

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


### Install the Plugin
```shell
pip install 'acryl-datahub[vertexai]'
```

### Starter Recipe
Check out the following recipe to get started with ingestion! See [below](#config-details) for full configuration options.


For general pointers on writing and running a recipe, see our [main recipe guide](../../../../metadata-ingestion/README.md#recipes).
```yaml
source:
  type: vertexai
  config:
    project_ids:
      - "my-project"
    # project_id: "my-project"  # [deprecated] Still works — auto-migrated to project_ids with a warning
    # region: "us-west2"  # [deprecated] Prefer 'regions' or 'discover_regions'
    regions:
      - "us-central1"
    # discover_regions: true  # Enumerate available regions and scan all. If discovery fails (not for an API that is off), the readable 'regions' are read instead
    # project_labels:
    #   - "env:prod"
    # project_id_pattern:
    #   allow:
    #     - ".*-prod"
# You must either set GOOGLE_APPLICATION_CREDENTIALS or provide credential as shown below
#   credential:
#      private_key: '-----BEGIN PRIVATE KEY-----\\nprivate-key\\n-----END PRIVATE KEY-----\\n'
#      private_key_id: "project_key_id"
#      client_email: "client_email"
#      client_id: "client_id"

sink:
  type: "datahub-rest"
  config:
    server: "http://localhost:8080"

```

### Config Details

                
#### Options


Note that a `.` is used to denote nested fields in the YAML recipe.


<div className='config-table'>

| Field | Description |
|:--- |:--- |
| <div className="path-line"><span className="path-main">bucket_uri</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Bucket URI used in your project <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">discover_regions</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | If true, discover available Vertex AI regions per project and scan all. If discovery fails for a reason other than the API being off or the project being invalid, the regions listed in 'regions' (else 'region') that the installed SDK can read are read instead, never 'global'. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">extract_execution_metrics</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Extract hyperparameters and metrics from ML Metadata Executions. Useful for training jobs that don't use Experiments but log to ML Metadata. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">include_evaluations</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Ingest model evaluations and evaluation metrics. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">include_experiments</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Ingest experiments and experiment runs. Their executions link to model versions only when `include_models` is on too, and to Vertex AI datasets only when `include_training_jobs` is on. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">include_models</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Ingest models and model versions from the registry. Pipeline task runs and experiment executions link to model versions only when this is on, with `include_pipelines` or `include_experiments` respectively. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">include_pipelines</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Ingest pipelines and tasks. With this on, a custom job that a pipeline task ran is written as a job record under that task run instead of as a Training Job. This needs the CustomJob listing: `include_training_jobs` on, `CustomJob` allowed, and within `max_training_jobs_per_type`. Task-run links to model versions also need `include_models`, and links to Vertex AI datasets need `include_training_jobs`. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">include_training_jobs</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Ingest training jobs and related run events. With include_pipelines on, this also decides whether job records are written for custom jobs that pipeline tasks ran, and pipeline task runs link to a Vertex AI dataset only when an AutoML training job read in the same ingestion used it. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">incremental_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Has no effect for Vertex AI, because pipeline task lineage is always added to what is already in DataHub. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">max_evaluations_per_model</span></div> <div className="type-name-line"><span className="type-name">One of integer, null</span></div> | Maximum evaluations per model. Default: 10, Max: 100. Set to None for unlimited (not recommended). <div className="default-line default-line-with-docs">Default: <span className="default-value">10</span></div> |
| <div className="path-line"><span className="path-main">max_experiments</span></div> <div className="type-name-line"><span className="type-name">One of integer, null</span></div> | Maximum number of experiments to ingest. Experiments are ordered by update_time descending (most recently updated first). Default: 1000, Max: 10000. Set to None for unlimited (not recommended). <div className="default-line default-line-with-docs">Default: <span className="default-value">1000</span></div> |
| <div className="path-line"><span className="path-main">max_models</span></div> <div className="type-name-line"><span className="type-name">One of integer, null</span></div> | Maximum number of models to ingest. Models are ordered by update_time descending (most recently updated first). Default: 10000, Max: 50000. Set to None for unlimited (not recommended). <div className="default-line default-line-with-docs">Default: <span className="default-value">10000</span></div> |
| <div className="path-line"><span className="path-main">max_runs_per_experiment</span></div> <div className="type-name-line"><span className="type-name">One of integer, null</span></div> | Maximum experiment runs per experiment. Runs are ordered by update_time descending (most recently updated first). Default: 100, Max: 1000. Set to None for unlimited (not recommended). <div className="default-line default-line-with-docs">Default: <span className="default-value">100</span></div> |
| <div className="path-line"><span className="path-main">max_training_jobs_per_type</span></div> <div className="type-name-line"><span className="type-name">One of integer, null</span></div> | Maximum training jobs per type (CustomJob, AutoML, etc.). Jobs are read in the order Vertex AI returns them, because the connector requests no order, and the limit keeps the first ones of each type. Default: 1000, Max: 10000. Set to None for unlimited (not recommended). Custom jobs that pipeline tasks ran count toward this limit, although with include_pipelines on they are written as job records, not Training Jobs. <div className="default-line default-line-with-docs">Default: <span className="default-value">1000</span></div> |
| <div className="path-line"><span className="path-main">ml_metadata_max_execution_search_limit</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Maximum number of ML Metadata executions to retrieve when searching for a training job. Ordered by LAST_UPDATE_TIME descending. Lower this if ingestion is slow or timing out. <div className="default-line default-line-with-docs">Default: <span className="default-value">500</span></div> |
| <div className="path-line"><span className="path-main">normalize_external_dataset_paths</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Strip partition segments from external dataset paths (GCS/S3/ABS) to create stable dataset URNs. When enabled, 'gs://bucket/data/year=2024/month=01/' becomes 'gs://bucket/data/'. Partition-level information is captured via DataProcessInstance. Default is False for backward compatibility. Will default to True in a future major version. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">rate_limit</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Slow down ingestion to avoid hitting Vertex AI API quota limits. Enable if you see '429 Quota Exceeded' errors during ingestion, or the report lists quota waits. When on, one budget of `requests_per_min` covers every Vertex AI request and retry attempt across all projects and regions of the run. When off, requests are not limited. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">region</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | [deprecated] Single Vertex AI region. Prefer 'regions' or 'discover_regions'. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">requests_per_min</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Max Vertex AI API requests per minute when `rate_limit` is enabled. This one budget covers every request and every retry attempt across all projects and regions of the run, not each project or region on its own. 600 is Google's quota for resource management requests per project, per region (see https://cloud.google.com/vertex-ai/docs/quotas). Lower this if other workloads share that quota. <div className="default-line default-line-with-docs">Default: <span className="default-value">600</span></div> |
| <div className="path-line"><span className="path-main">use_ml_metadata_for_lineage</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Extract lineage from Vertex AI ML Metadata API for CustomJob and other training jobs. This enables input dataset → training job → output model lineage for non-AutoML jobs. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">vertexai_url</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | VertexUI URI <div className="default-line default-line-with-docs">Default: <span className="default-value">https://console.cloud.google.com/vertex-ai</span></div> |
| <div className="path-line"><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by this connector belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">credential</span></div> <div className="type-name-line"><span className="type-name">One of GCPCredential, null</span></div> | GCP credential information <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">client_email</span>&nbsp;<abbr title="Required if credential is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Client email  |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">client_id</span>&nbsp;<abbr title="Required if credential is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Client Id  |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">private_key</span>&nbsp;<abbr title="Required if credential is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string(password)</span></div> | Private key in a form of '-----BEGIN PRIVATE KEY-----\nprivate-key\n-----END PRIVATE KEY-----\n'  |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">private_key_id</span>&nbsp;<abbr title="Required if credential is set">❓</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | Private key id  |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">auth_provider_x509_cert_url</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Auth provider x509 certificate url <div className="default-line default-line-with-docs">Default: <span className="default-value">https://www.googleapis.com/oauth2/v1/certs</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">auth_uri</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Authentication uri <div className="default-line default-line-with-docs">Default: <span className="default-value">https://accounts.google.com/o/oauth2/auth</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">client_x509_cert_url</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | If not set it will be default to https://www.googleapis.com/robot/v1/metadata/x509/client_email <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">project_id</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | Project id to set the credentials <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">token_uri</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Token uri <div className="default-line default-line-with-docs">Default: <span className="default-value">https://oauth2.googleapis.com/token</span></div> |
| <div className="path-line"><span className="path-prefix">credential.</span><span className="path-main">type</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | Authentication type <div className="default-line default-line-with-docs">Default: <span className="default-value">service&#95;account</span></div> |
| <div className="path-line"><span className="path-main">experiment_name_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">experiment_name_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">model_name_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">model_name_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">partition_pattern_rules</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | Regex patterns to identify and strip partition segments from paths. Applied when normalize_external_dataset_paths is enabled. Patterns are applied in order. <div className="default-line default-line-with-docs">Default: <span className="default-value">&#91;&#x27;/&#91;^/&#93;+=(&#91;^/&#93;+)&#x27;, &#x27;/dt=\\d&#123;4&#125;-\\d&#123;2&#125;-\\d&#123;2&#125;&#x27;, &#x27;/\...</span></div> |
| <div className="path-line"><span className="path-prefix">partition_pattern_rules.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">platform_instance_map</span></div> <div className="type-name-line"><span className="type-name">map(str,PlatformDetail)</span></div> | Platform instance, env and URN casing of one external platform whose datasets Vertex AI lineage references. Set convert_urns_to_lowercase to true for Snowflake, which lower-cases its URNs; leave it false for GCS, BigQuery, S3 and ABS.  |
| <div className="path-line"><span className="path-prefix">platform_instance_map.`key`.</span><span className="path-main">convert_urns_to_lowercase</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether to convert dataset urns to lowercase. This value is part of each dataset's URN identity, so it must stay fixed for the life of a deployment. Changing it after data has been ingested re-keys every dataset (e.g. `MyDb.MyTable` becomes `mydb.mytable`); with stateful ingestion enabled the old-cased URNs are then soft-deleted as stale while the new-cased ones are created, producing duplicate or orphaned entities. Pick one value before the first run and leave it unchanged. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">platform_instance_map.`key`.</span><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">platform_instance_map.`key`.</span><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by this connector belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">project_id_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">project_id_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">project_ids</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | Ingest specified GCP project ids. Overrides project_id_pattern.  |
| <div className="path-line"><span className="path-prefix">project_ids.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">project_labels</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | Ingest projects with these labels (key:value). Applied before project_id_pattern.  |
| <div className="path-line"><span className="path-prefix">project_labels.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">regions</span></div> <div className="type-name-line"><span className="type-name">array</span></div> | List of Vertex AI regions to scan. If empty and discover_regions is false, falls back to 'region'. When discover_regions is true and discovery fails for a reason other than the API being off or the project being invalid, the listed regions the installed SDK can read are read instead, never 'global'.  |
| <div className="path-line"><span className="path-prefix">regions.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">training_job_type_pattern</span></div> <div className="type-name-line"><span className="type-name">AllowDenyPattern</span></div> | A class to store allow deny regexes. <br />  <br /> Patterns are matched against the start of the string only, not the entire <br /> string - a pattern does not need to match to the end to be considered a match. <br /> For example, the pattern "prod" matches "prod", "prod_east", and "production". <br /> To require an exact match, anchor your pattern explicitly, e.g. "^prod$".  |
| <div className="path-line"><span className="path-prefix">training_job_type_pattern.</span><span className="path-main">ignoreCase</span></div> <div className="type-name-line"><span className="type-name">One of boolean, null</span></div> | Whether to ignore case sensitivity during pattern matching. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">stateful_ingestion</span></div> <div className="type-name-line"><span className="type-name">One of StatefulStaleMetadataRemovalConfig, null</span></div> | Stateful ingestion configuration for tracking and removing stale metadata. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">fail_safe_threshold</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'. <div className="default-line default-line-with-docs">Default: <span className="default-value">75.0</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">remove_stale_metadata</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |

</div>




#### Schema


The [JSONSchema](https://json-schema.org/) for this configuration is inlined below.


```javascript
{
  "$defs": {
    "AllowDenyPattern": {
      "additionalProperties": false,
      "description": "A class to store allow deny regexes.\n\nPatterns are matched against the start of the string only, not the entire\nstring - a pattern does not need to match to the end to be considered a match.\nFor example, the pattern \"prod\" matches \"prod\", \"prod_east\", and \"production\".\nTo require an exact match, anchor your pattern explicitly, e.g. \"^prod$\".",
      "properties": {
        "allow": {
          "default": [
            ".*"
          ],
          "description": "List of regex patterns to include in ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'.",
          "items": {
            "type": "string"
          },
          "title": "Allow",
          "type": "array"
        },
        "deny": {
          "default": [],
          "description": "List of regex patterns to exclude from ingestion. Patterns match from the start of the string only, not the entire string - anchor with '^...$' for an exact match, e.g. '^prod$'.",
          "items": {
            "type": "string"
          },
          "title": "Deny",
          "type": "array"
        },
        "ignoreCase": {
          "anyOf": [
            {
              "type": "boolean"
            },
            {
              "type": "null"
            }
          ],
          "default": true,
          "description": "Whether to ignore case sensitivity during pattern matching.",
          "title": "Ignorecase"
        }
      },
      "title": "AllowDenyPattern",
      "type": "object"
    },
    "GCPCredential": {
      "additionalProperties": false,
      "properties": {
        "project_id": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "Project id to set the credentials",
          "title": "Project Id"
        },
        "private_key_id": {
          "description": "Private key id",
          "title": "Private Key Id",
          "type": "string"
        },
        "private_key": {
          "description": "Private key in a form of '-----BEGIN PRIVATE KEY-----\\nprivate-key\\n-----END PRIVATE KEY-----\\n'",
          "format": "password",
          "title": "Private Key",
          "type": "string",
          "writeOnly": true
        },
        "client_email": {
          "description": "Client email",
          "title": "Client Email",
          "type": "string"
        },
        "client_id": {
          "description": "Client Id",
          "title": "Client Id",
          "type": "string"
        },
        "auth_uri": {
          "default": "https://accounts.google.com/o/oauth2/auth",
          "description": "Authentication uri",
          "title": "Auth Uri",
          "type": "string"
        },
        "token_uri": {
          "default": "https://oauth2.googleapis.com/token",
          "description": "Token uri",
          "title": "Token Uri",
          "type": "string"
        },
        "auth_provider_x509_cert_url": {
          "default": "https://www.googleapis.com/oauth2/v1/certs",
          "description": "Auth provider x509 certificate url",
          "title": "Auth Provider X509 Cert Url",
          "type": "string"
        },
        "type": {
          "default": "service_account",
          "description": "Authentication type",
          "title": "Type",
          "type": "string"
        },
        "client_x509_cert_url": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "If not set it will be default to https://www.googleapis.com/robot/v1/metadata/x509/client_email",
          "title": "Client X509 Cert Url"
        }
      },
      "required": [
        "private_key_id",
        "private_key",
        "client_email",
        "client_id"
      ],
      "title": "GCPCredential",
      "type": "object"
    },
    "PlatformDetail": {
      "additionalProperties": false,
      "description": "Platform instance, env and URN casing of one external platform whose datasets Vertex AI lineage references. Set convert_urns_to_lowercase to true for Snowflake, which lower-cases its URNs; leave it false for GCS, BigQuery, S3 and ABS.",
      "properties": {
        "convert_urns_to_lowercase": {
          "default": false,
          "description": "Whether to convert dataset urns to lowercase. This value is part of each dataset's URN identity, so it must stay fixed for the life of a deployment. Changing it after data has been ingested re-keys every dataset (e.g. `MyDb.MyTable` becomes `mydb.mytable`); with stateful ingestion enabled the old-cased URNs are then soft-deleted as stale while the new-cased ones are created, producing duplicate or orphaned entities. Pick one value before the first run and leave it unchanged.",
          "title": "Convert Urns To Lowercase",
          "type": "boolean"
        },
        "env": {
          "default": "PROD",
          "description": "The environment that all assets produced by this connector belong to",
          "title": "Env",
          "type": "string"
        },
        "platform_instance": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "description": "The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details.",
          "title": "Platform Instance"
        }
      },
      "title": "PlatformDetail",
      "type": "object"
    },
    "StatefulStaleMetadataRemovalConfig": {
      "additionalProperties": false,
      "description": "Base specialized config for Stateful Ingestion with stale metadata removal capability.",
      "properties": {
        "enabled": {
          "default": false,
          "description": "Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False",
          "title": "Enabled",
          "type": "boolean"
        },
        "remove_stale_metadata": {
          "default": true,
          "description": "Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled.",
          "title": "Remove Stale Metadata",
          "type": "boolean"
        },
        "fail_safe_threshold": {
          "default": 75.0,
          "description": "Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'.",
          "maximum": 100.0,
          "minimum": 0.0,
          "title": "Fail Safe Threshold",
          "type": "number"
        }
      },
      "title": "StatefulStaleMetadataRemovalConfig",
      "type": "object"
    }
  },
  "additionalProperties": false,
  "properties": {
    "incremental_lineage": {
      "default": false,
      "description": "Has no effect for Vertex AI, because pipeline task lineage is always added to what is already in DataHub.",
      "title": "Incremental Lineage",
      "type": "boolean"
    },
    "env": {
      "default": "PROD",
      "description": "The environment that all assets produced by this connector belong to",
      "title": "Env",
      "type": "string"
    },
    "platform_instance": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details.",
      "title": "Platform Instance"
    },
    "stateful_ingestion": {
      "anyOf": [
        {
          "$ref": "#/$defs/StatefulStaleMetadataRemovalConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Stateful ingestion configuration for tracking and removing stale metadata."
    },
    "normalize_external_dataset_paths": {
      "default": false,
      "description": "Strip partition segments from external dataset paths (GCS/S3/ABS) to create stable dataset URNs. When enabled, 'gs://bucket/data/year=2024/month=01/' becomes 'gs://bucket/data/'. Partition-level information is captured via DataProcessInstance. Default is False for backward compatibility. Will default to True in a future major version.",
      "title": "Normalize External Dataset Paths",
      "type": "boolean"
    },
    "partition_pattern_rules": {
      "default": [
        "/[^/]+=([^/]+)",
        "/dt=\\d{4}-\\d{2}-\\d{2}",
        "/\\d{4}/\\d{2}/\\d{2}"
      ],
      "description": "Regex patterns to identify and strip partition segments from paths. Applied when normalize_external_dataset_paths is enabled. Patterns are applied in order.",
      "items": {
        "type": "string"
      },
      "title": "Partition Pattern Rules",
      "type": "array"
    },
    "credential": {
      "anyOf": [
        {
          "$ref": "#/$defs/GCPCredential"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "GCP credential information"
    },
    "region": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "[deprecated] Single Vertex AI region. Prefer 'regions' or 'discover_regions'.",
      "title": "Region"
    },
    "include_models": {
      "default": true,
      "description": "Ingest models and model versions from the registry. Pipeline task runs and experiment executions link to model versions only when this is on, with `include_pipelines` or `include_experiments` respectively.",
      "title": "Include Models",
      "type": "boolean"
    },
    "include_training_jobs": {
      "default": true,
      "description": "Ingest training jobs and related run events. With include_pipelines on, this also decides whether job records are written for custom jobs that pipeline tasks ran, and pipeline task runs link to a Vertex AI dataset only when an AutoML training job read in the same ingestion used it.",
      "title": "Include Training Jobs",
      "type": "boolean"
    },
    "include_experiments": {
      "default": true,
      "description": "Ingest experiments and experiment runs. Their executions link to model versions only when `include_models` is on too, and to Vertex AI datasets only when `include_training_jobs` is on.",
      "title": "Include Experiments",
      "type": "boolean"
    },
    "include_pipelines": {
      "default": true,
      "description": "Ingest pipelines and tasks. With this on, a custom job that a pipeline task ran is written as a job record under that task run instead of as a Training Job. This needs the CustomJob listing: `include_training_jobs` on, `CustomJob` allowed, and within `max_training_jobs_per_type`. Task-run links to model versions also need `include_models`, and links to Vertex AI datasets need `include_training_jobs`.",
      "title": "Include Pipelines",
      "type": "boolean"
    },
    "include_evaluations": {
      "default": true,
      "description": "Ingest model evaluations and evaluation metrics.",
      "title": "Include Evaluations",
      "type": "boolean"
    },
    "use_ml_metadata_for_lineage": {
      "default": true,
      "description": "Extract lineage from Vertex AI ML Metadata API for CustomJob and other training jobs. This enables input dataset \u2192 training job \u2192 output model lineage for non-AutoML jobs.",
      "title": "Use Ml Metadata For Lineage",
      "type": "boolean"
    },
    "extract_execution_metrics": {
      "default": true,
      "description": "Extract hyperparameters and metrics from ML Metadata Executions. Useful for training jobs that don't use Experiments but log to ML Metadata.",
      "title": "Extract Execution Metrics",
      "type": "boolean"
    },
    "experiment_name_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex allow/deny pattern for experiment names."
    },
    "training_job_type_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex allow/deny pattern for training job class names (e.g., CustomJob)."
    },
    "model_name_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex allow/deny pattern for model display names."
    },
    "max_models": {
      "anyOf": [
        {
          "maximum": 50000,
          "type": "integer"
        },
        {
          "type": "null"
        }
      ],
      "default": 10000,
      "description": "Maximum number of models to ingest. Models are ordered by update_time descending (most recently updated first). Default: 10000, Max: 50000. Set to None for unlimited (not recommended).",
      "title": "Max Models"
    },
    "max_training_jobs_per_type": {
      "anyOf": [
        {
          "maximum": 10000,
          "type": "integer"
        },
        {
          "type": "null"
        }
      ],
      "default": 1000,
      "description": "Maximum training jobs per type (CustomJob, AutoML, etc.). Jobs are read in the order Vertex AI returns them, because the connector requests no order, and the limit keeps the first ones of each type. Default: 1000, Max: 10000. Set to None for unlimited (not recommended). Custom jobs that pipeline tasks ran count toward this limit, although with include_pipelines on they are written as job records, not Training Jobs.",
      "title": "Max Training Jobs Per Type"
    },
    "max_experiments": {
      "anyOf": [
        {
          "maximum": 10000,
          "type": "integer"
        },
        {
          "type": "null"
        }
      ],
      "default": 1000,
      "description": "Maximum number of experiments to ingest. Experiments are ordered by update_time descending (most recently updated first). Default: 1000, Max: 10000. Set to None for unlimited (not recommended).",
      "title": "Max Experiments"
    },
    "max_runs_per_experiment": {
      "anyOf": [
        {
          "maximum": 1000,
          "type": "integer"
        },
        {
          "type": "null"
        }
      ],
      "default": 100,
      "description": "Maximum experiment runs per experiment. Runs are ordered by update_time descending (most recently updated first). Default: 100, Max: 1000. Set to None for unlimited (not recommended).",
      "title": "Max Runs Per Experiment"
    },
    "max_evaluations_per_model": {
      "anyOf": [
        {
          "maximum": 100,
          "type": "integer"
        },
        {
          "type": "null"
        }
      ],
      "default": 10,
      "description": "Maximum evaluations per model. Default: 10, Max: 100. Set to None for unlimited (not recommended).",
      "title": "Max Evaluations Per Model"
    },
    "ml_metadata_max_execution_search_limit": {
      "default": 500,
      "description": "Maximum number of ML Metadata executions to retrieve when searching for a training job. Ordered by LAST_UPDATE_TIME descending. Lower this if ingestion is slow or timing out.",
      "title": "Ml Metadata Max Execution Search Limit",
      "type": "integer"
    },
    "rate_limit": {
      "default": false,
      "description": "Slow down ingestion to avoid hitting Vertex AI API quota limits. Enable if you see '429 Quota Exceeded' errors during ingestion, or the report lists quota waits. When on, one budget of `requests_per_min` covers every Vertex AI request and retry attempt across all projects and regions of the run. When off, requests are not limited.",
      "title": "Rate Limit",
      "type": "boolean"
    },
    "requests_per_min": {
      "default": 600,
      "description": "Max Vertex AI API requests per minute when `rate_limit` is enabled. This one budget covers every request and every retry attempt across all projects and regions of the run, not each project or region on its own. 600 is Google's quota for resource management requests per project, per region (see https://cloud.google.com/vertex-ai/docs/quotas). Lower this if other workloads share that quota.",
      "title": "Requests Per Min",
      "type": "integer"
    },
    "project_ids": {
      "description": "Ingest specified GCP project ids. Overrides project_id_pattern.",
      "items": {
        "type": "string"
      },
      "title": "Project Ids",
      "type": "array"
    },
    "project_labels": {
      "description": "Ingest projects with these labels (key:value). Applied before project_id_pattern.",
      "items": {
        "type": "string"
      },
      "title": "Project Labels",
      "type": "array"
    },
    "project_id_pattern": {
      "$ref": "#/$defs/AllowDenyPattern",
      "default": {
        "allow": [
          ".*"
        ],
        "deny": [],
        "ignoreCase": true
      },
      "description": "Regex patterns for project ids to include/exclude."
    },
    "regions": {
      "description": "List of Vertex AI regions to scan. If empty and discover_regions is false, falls back to 'region'. When discover_regions is true and discovery fails for a reason other than the API being off or the project being invalid, the listed regions the installed SDK can read are read instead, never 'global'.",
      "items": {
        "type": "string"
      },
      "title": "Regions",
      "type": "array"
    },
    "discover_regions": {
      "default": false,
      "description": "If true, discover available Vertex AI regions per project and scan all. If discovery fails for a reason other than the API being off or the project being invalid, the regions listed in 'regions' (else 'region') that the installed SDK can read are read instead, never 'global'.",
      "title": "Discover Regions",
      "type": "boolean"
    },
    "bucket_uri": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Bucket URI used in your project",
      "title": "Bucket Uri"
    },
    "vertexai_url": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": "https://console.cloud.google.com/vertex-ai",
      "description": "VertexUI URI",
      "title": "Vertexai Url"
    },
    "platform_instance_map": {
      "additionalProperties": {
        "$ref": "#/$defs/PlatformDetail"
      },
      "description": "Map external platform names (gcs, bigquery, s3, azure_blob_storage, snowflake) to their platform instance and env. Ensures URNs match native connectors for lineage connectivity.",
      "title": "Platform Instance Map",
      "type": "object"
    }
  },
  "title": "VertexAIConfig",
  "type": "object"
}
```





### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Lineage

The connector captures comprehensive lineage relationships including cross-platform lineage to external data sources:

**Core Vertex AI Lineage**:

- Training job → Model (AutoML jobs)
- Dataset → Training job (AutoML and ML Metadata-based)
- Training job → Output models (ML Metadata Executions)
- Model → Training datasets (direct upstream lineage via TrainingData aspect)
- Experiment run execution → Model version or Vertex AI dataset it names as an input or output
- Model evaluation → Model and test datasets (inputs)
- Pipeline task run → Model version it produced
- Pipeline task run → Model version it uses
- Pipeline run → Model version it produced, when no single task run can be named (no pipeline run output of a project and region is written in an ingestion where the model step kept a model of that project and region)
- Vertex AI dataset → Pipeline task run, and Pipeline task run → Vertex AI dataset, for a dataset that an AutoML training job read in the same ingestion, project and region used (see below)

**Pipeline task run model links**

With `include_pipelines: true` and `include_models: true`, a task run links to the exact model version it made or used, never to the model group. A producer shows on the version as its source run, and on the task run as an output. A run that picks a producer, or reads an AutoML training job that names the version, replaces the pipeline producer an earlier run stored as its source run, and a run that picks none keeps it, unless that run finds the stored step tied with another step that also ran while the version was created: either could have made it, so the version then names no source run, and `model_producer_stored_step_dropped` counts it. A user shows on the task run as an input only. Nothing is written to the "used by" lists of a model version or model group.

- A task run is the producer of a version when the version's `vertex-ai-pipelines-run-billing-id` label names a pipeline run this ingestion read and exactly one step of that run has a typed model output that names the version, or several do and exactly one of them was running when the version was created. When the version has no such label, a step is the producer when it is the only one with a typed output that names the version and the version was created while the step ran. A step counts as running when the version was created only if both its start and end times are recorded. If one run uploads a version of a model while another run's step that outputs the same model is still running, the version can be linked to that other step: that step's output names no version, so it resolves through the model's default alias to the other run's newer version. The wrong link is removed only by an ingestion that reads the uploading run after its step has ended. Even then, that step's output must name the version, by its ID or with no version while the default alias still points to it, and it must be typed as a model if the other step's output is. The two steps then tie: the version names no source run, and `model_producer_stored_step_dropped` counts it. If only the uploading step names the version, that step becomes its source run instead. Otherwise the wrong link stays, as it does for a version uploaded from outside any pipeline, for example from a notebook. A stored source run that a later tie does not include, such as a step whose pipeline run is no longer read, is kept as well.
- An output that is not typed as a model but names a model takes part in the choice of producer. For a version with the label, only steps of the pipeline run the label names are candidates, and inside that run a typed output beats an untyped one. For a version without it, the time check comes first, so a typed step that fails it does not block an untyped step that passes it. An untyped output makes its step the producer when it is the only candidate, meaning the only step whose untyped output names the version and that was running when the version was created, and, if the version has the label, the label names this pipeline run. With two or more candidates in the labelled run, the one that was running when the version was created is the producer; when none or several remain, the pipeline run is the producer. Without the label, two or more candidates give no producer. A reference that links nothing is counted (unless the warning "Pipeline task run links not fully written" is reported, or an error that is not Google's ends the read of the project, which its own entry reports). An untyped output of a version created before the step started is a use, unless the same step is the version's producer through another output. Any other untyped output is counted and links nothing. An importer's output that names a model version or a Vertex AI dataset is a use, and an alias, `default` or a bare reference follows the rule below.
- When the label names a run but no single step can be named, the pipeline run is the producer, and it shows the version as an output. A run whose task details were lost to a lasting error counts as not read here: its versions get no producer, so each keeps the source run stored earlier. In each ingestion, unless the warning "Pipeline task run links not fully written" is reported for that region, every pipeline run read in the same project and region that the label of a written version names gets its output rewritten: with the versions it is the producer of, or with none, so an earlier link of this kind is replaced. A pipeline run named only by a version that is now filtered out, deleted or not written keeps its old output. A pipeline run that this ingestion did not read gets no write. When the model step kept a model of the project and region for now (after a temporary error or an error that is not Google's), no pipeline run output of that project and region is written in that ingestion: a pipeline run keeps what it had stored, and one seen for the first time shows no outputs until a later ingestion reads that pipeline run again without keeping a model for now. A model whose version read fails with an error of Google's that is not temporary (a refusal, a not-found answer or another lasting kind) is kept but does not hold the pipeline run outputs back: they are rewritten without its versions, so while it cannot be read, a version of it that a pipeline run produced still names that run as its source run but no longer shows in the run's output. The task runs that use it are written without its link unless they keep their stored input and output for another reason, as described below. The connector judges this from the error in one ingestion: a model deleted while the ingestion runs gives a not-found answer and is treated this way in that ingestion. The version's source run still names it, unless an AutoML training job is the version's training job.
- A step that only passes a model on is a user, not a producer. So is a step served from the cache. A text value alone never makes a step a producer. The one exception is the run the version's label names: there, a step's typed output that names the version is taken as the producer's when no other step has one. Wrapper steps (DAG, condition, exit handler) get no model links, and their references are not counted.
- When an AutoML training job already names a version as its output, that job stays the version's training job. A pipeline step picked as the version's producer by the rules above still shows it as an output.
- A reference that names a version, by `@N` or a version ID, links to that version. A reference that names an alias links to the version that holds the alias at ingestion time, and one that names no version links to the holder of default. A typed output that is not the version's producer is a use only when the version was created before the step started; otherwise, or when either time is missing, it links nothing and is counted in `model_refs_typed_output_unresolved`, because the step may have made the version. A reference with no version (an alias, `default` or a bare model) that is a use, meaning the step's input or a typed output that is not the producer, links only if that version was created before the step started. Otherwise it gets no link and is counted in `model_refs_alias_newer_than_step`. This also applies when the version's creation time or the step's start time is unknown. Vertex AI keeps no history of where an alias pointed, so a version made at or after the step started is not known to be the one the step used. One wrong link cannot be avoided: if an alias later moves to a version that already existed before the step started, the task run links to that version, which it may never have used. In the opposite case, if an alias or `default` later moves to a version made after the step started, the next ingestion that writes the task run's input and output removes the link the task run showed before and counts the reference, unless the reference is an output of the task run and the task run is that version's producer, which then links it as its output.
- A link is written only for a version that this ingestion wrote, in the same project and region as the reference. A model that `model_name_pattern` or `max_models` leaves out gets no link, and with `include_models: false` no task run gets a model link.
- A task run that holds a model or Vertex AI dataset reference has its input and output written after the models of its project and region. Until then it is held in a temporary file, about 2 KB per task run, which is removed at the end of each project and region. If that read of models was held back or lost to a temporary or project-wide error (such as the API turned off) or to an error that is not Google's (a connector bug, or an error from DataHub), or the run uses a model that was kept as it was after a temporary error or an error that is not Google's, or a model listed twice that one listing wrote and another could not read because of a temporary error or an error that is not Google's, or a Vertex AI dataset that the training read did not write (a training job kept after a temporary error used it, the dataset list or the training job list was lost to a temporary error or to an error that is not Google's, or the config of an AutoML job could not be parsed), the task run keeps the input and output it had stored. If that task run is the producer of a version this ingestion wrote, the version still names it as its source run while its stored output does not list the version. A task run seen for the first time then gets none until a later ingestion reads that task run again with none of these causes left. Its links to datasets outside Vertex AI are then counted in `external_dataset_refs_not_written_this_run`. A task run that uses a model whose version read fails in this ingestion with an error of Google's that is not temporary (a refusal, a not-found answer or another lasting kind, which includes the models skipped after 25 refusals, counted until the read first works, stopped the read in that region) does not stay this way: it is written without the link to that model, and every other link of the run is written as usual. Each such reference is counted in `model_refs_version_list_lost`, and not in `model_refs_not_written_this_run`. A run that keeps its stored input and output for any of the other causes above (for example it also uses a model kept for now) is not rewritten, so a stored link to this model stays, and every model reference of that run, these too, is counted in `model_refs_not_written_this_run`. When a temporary error stopped the version reads before the refusals did, the models skipped after it are kept as they were, so their task runs keep what they had stored. A pipeline run output is kept when that read of models was held back or lost to a temporary or project-wide error or to an error that is not Google's, or when the model step kept a model for now, as described above; a model lost for good or a dataset that was not written does not keep it. If the models were lost to any other lasting error of Google's, the task run is written without model links.
- Apart from the references of wrapper steps, every reference the connector reads that matches nothing is counted in the ingestion report, in the `model_*`, `vertex_dataset_*` and `artifact_refs_*` counters, each with its reason, unless the warning "Pipeline task run links not fully written" is reported for that region. A task run read twice in one ingestion has its `artifact_refs_*` counted from the first read that has such a reference, so one that only a later read shows is not counted. When an error that is not Google's ends the read of a project after its pipelines were read, the task runs held at that point keep what they had stored and their model and Vertex AI dataset references are not counted; the entry for the project reports it, a failure for a listed project and a warning for a discovered one. A pipeline kept as it was after an error is not counted either: none of its references are counted, in any of these counters. A reference the connector never reads is not counted at all: those of a pipeline kept before its task runs were read, of a pipeline whose task details were lost, and of a task run whose artifacts were lost. The class description of `VertexAISourceReport` explains each counter.

**Experiment run model links**

With `include_experiments: true` and `include_models: true`, an execution of an experiment run links to the model versions and Vertex AI datasets its input and output artifacts name. The links are written on the execution only: it is never a version's source run, and nothing is written on the model version or model group.

- An output links only to a version it names by `@N` or a version ID, and only if this ingestion wrote that version. An output that links nothing is counted once, in the first that applies: `model_refs_version_list_lost` when its model's version read was lost, `model_refs_not_written_this_run` when it names another project or region, `model_refs_experiment_output_unpinned` when it names no version (an alias, `default` or a bare model), and `model_refs_not_written_this_run` when the version it names was not written.
- An input follows the task run rules above, with the time the execution was created in place of the time the step started: an alias, `default` or a bare reference links only to a version created before the execution was created.
- A Vertex AI dataset, as an input or an output, follows the task run rules too: it links only to a dataset this ingestion wrote in the same project and region, and is counted otherwise.
- For each output version it links, the execution gets the custom property `model version <model ID>@<version ID>`, whose value says whether the version was `created before this run was logged` or `created at or after this run was logged`. It is left out when either time is unknown.
- An execution that has such a property has its properties written twice, so the ingestion report counts that aspect twice for it.
- Experiments are read in the first region only, so a reference to a model in another region is counted as not written, in `model_refs_not_written_this_run`.
- An execution's references to other Vertex AI resources, such as an endpoint or a model evaluation, and references that cannot be parsed link nothing and are not counted.
- An execution that names no model and no Vertex AI dataset has its input and output rewritten after every full read of its artifacts, even when they are empty, so a link it no longer names, such as one an earlier version made to a placeholder model, is removed. A read that fails keeps the stored ones.
- An execution that names a model or a Vertex AI dataset keeps the input and output it had stored for the same causes as a task run, such as a model kept as it was, a Vertex AI dataset kept and not written, or its region's model step lost or held back. One seen for the first time then gets none, and its references are counted. That ingestion writes its properties without the `model version` custom properties, until a later ingestion writes its links again. An execution whose artifact read is lost to a lasting error keeps its stored input and output too, and that ingestion writes its properties without any artifact custom properties, as earlier versions did.

**Model entities that earlier versions wrote for experiment runs**

Earlier versions wrote a model entity for each model an experiment run's execution named as an input, named after the reference instead of the version: the model's numeric ID or custom ID, or the folder that follows `models/` in a storage path that also contains `projects/`, alone or followed by `@` and a version or alias (for example `1234567890@2` or `my-model@champion`). This version no longer writes these placeholder models. The URN of a real model version contains `<project>.model.<model ID>_<version ID>`, so before you upgrade, look for Vertex AI model URNs without `.model.` to see which ones you have.

- With stateful ingestion and `remove_stale_metadata` on, the first ingestion that reports no failure soft-deletes them. This needs the ingestions before the upgrade to have run with stateful ingestion and the same `pipeline_name`, so that their state lists them. An ingestion that reports a failure removes nothing. To restore one, run `datahub delete undo-by-filter --urn <urn>`. To keep tags or docs from a placeholder, copy them to the real model version. Restoring the placeholder also brings back its old link to the run in lineage.
- If the placeholders are more than three quarters of the entities the previous ingestion recorded (runs and executions are not counted), removing them trips `stateful_ingestion.fail_safe_threshold` (75 by default). The ingestion then reports a failure and removes nothing until you raise the threshold for one run. Deleting the placeholders by hand does not stop this, because the ingestion's saved state still lists them.
- If the first ingestion after the upgrade also keeps a model as it was, or holds its region's model step back, the executions it holds back keep their links to the removed placeholders until the next ingestion that reads them in full.
- An execution that no ingestion reads again keeps its links to the removed placeholders: a run past `max_runs_per_experiment` or `max_experiments`, a run that `experiment_name_pattern` leaves out, or an execution whose artifact read fails. One ingestion with the limit raised, the pattern widened or the read working again rewrites them.
- Without that state they stay. Soft-delete each one with `datahub delete --urn <urn> --soft`.

**Links the connector cannot make**

The connector cannot link:

- A model uploaded with the Vertex AI SDK from inside a custom step. Vertex AI records no typed output for it, so the version has a pipeline producer only when the step also writes the version's name to an output artifact and the rules above pick that step. A model version is linked to the pipeline step that made it when the step's model output URI names the version, using the versioned resource name (projects/PROJECT/locations/REGION/models/MODEL_ID@VERSION_ID, which the SDK returns as model.versioned_resource_name), and the version was created while the step ran. Adding the pipeline run's labels to the version links it to the pipeline run, not to a step; Vertex AI gives every step those labels in the VERTEX_AI_PIPELINES_RUN_LABELS environment variable. Google's ModelUploadOp 2.4.0 or later does both. A "Model output names no version" info entry lists sample pipeline tasks, with their project and region, that have a model output naming a model but not a version. Each task is judged by the newest pipeline run in which it ended with a model output, and by all its model outputs there, because a loop can run a task several times. `pipeline_tasks_model_output_without_version` counts all of these tasks.
- A reference to a model in another project or region. It is counted as not written by this run, as is a reference to a model or version that was filtered out, not read or deleted.
- A Vertex AI dataset, unless an AutoML training job read in the same ingestion, in the same project and region, used that dataset and the dataset list of that region was read. A task run or an experiment execution links to a Vertex AI dataset only then. Any other reference is counted, not linked: a dataset no such job used, any dataset after the dataset list was lost to a lasting error of Google's, a dataset in another project or region, or any dataset when `include_training_jobs` is off. A task run that uses a dataset only a kept job used (a job in the same project and region as the task run), or any in-scope dataset of the region that this ingestion did not write while its dataset list or its training job list is lost to a temporary error or an error that is not Google's, or an AutoML job's config could not be parsed, keeps the links it had instead, as described above, and its references are still counted.

**Pipeline task lineage** is always added and never replaced. A task keeps the inputs and outputs of all its task runs, and a link stays after a pipeline stops using a table. The connector does not remove such a link, and stale entity removal does not either. Links between tasks (dependencies) work the same way. `incremental_lineage` has no effect for Vertex AI, because task lineage is always added.

Artifacts that Vertex AI writes under a run's own folder have a new path on every run, so a task gains a link for each run.

**Model, model group and training data links** are only added. Before it writes a model, a model group or a model's training data, the connector reads the links DataHub already stores for them and adds this run's links to the stored ones, so a link to a job or dataset that was removed in Vertex AI stays, as does a link the connector no longer produces. There are two exceptions. A pipeline task run in `downstreamJobs`, which earlier versions wrote, is dropped when the run writes or updates that model or model group. And `trainingJobs` is only added to, except that a version's source run that is a pipeline task run or pipeline run is replaced when the run picks another producer for it or an AutoML training job names it (see the pipeline links above). The stored links are read in batches of 100, once per project and region. A model or model group that a run does not write gets a lineage-only update only over what DataHub already stores for it (its properties, or a model's training data); with nothing stored the update is not written, an info entry says so, and `lineage_only_writes_skipped` counts it. Stale-entity removal does not soft-delete a model version or model group that a training job read in the same run outputs, even when the run writes nothing for it, such as one the recipe excludes or one another recipe ingests. As before, a model that only a pipeline task or an experiment uses is soft-deleted when the run does not write it, and so is a model deleted in Vertex AI. One case is new: when a temporary error keeps a run from reading a training job in full, the model version and model group that the job names are kept, even if they were deleted in Vertex AI, because a run must not soft-delete what it could not read. Before, they were soft-deleted. The next run that reads that job in full soft-deletes them. A model DataHub does not store, such as one `model_name_pattern` denied before it was ever ingested, gets no update, so its training job's output can point at a model that is not in DataHub. Without a DataHub connection to read the stored links with, each model and model group the run writes carries only this run's links, which replace the stored ones, no lineage-only update is written, and a "Stored model links not read" entry says so: a warning, or an info for sinks that do not write to DataHub (`file`, `console`, `blackhole` and `datahub-lite`); the output of a `file` or `console` sink replaces the stored links when it is loaded into DataHub.

**Pipeline-backed jobs**

With `include_pipelines: true`, a custom job that a pipeline task ran is written as a job record under the task run that ran it, and it is not in the Training Jobs folder. Jobs ingested by earlier versions of the connector stay in that folder; the connector does not remove them, and stale entity removal does not either. With `include_pipelines: false`, it stays a Training Job in that folder.

A custom job counts as run by a pipeline task only when it carries the label `vertex-ai-pipelines-run-billing-id` and its display name is `caip_pipelines_<billing id>_<task id>` with that same billing id. Any other custom job, labelled or not, is written as a Training Job.

- Unless it was served from the cache, a task run names its jobs by resource name, and by job record URN when CustomJobs are listed. A job record exists only under the conditions below. Otherwise the named record does not exist.
- Job records exist only for jobs within `max_training_jobs_per_type`.
- Job records exist only when CustomJobs are listed: `include_training_jobs: true` and a `training_job_type_pattern` that allows `CustomJob`.
- A task run that was served from the cache names no job. Its job record belongs to the earlier run.
- A backing job whose pipeline run was not read in this ingestion, or whose run's task details could not be read, is skipped and counted in the report. When that region's pipeline list was read without errors, these skipped jobs also raise one warning per region in the ingestion report, "Pipeline-backed jobs skipped", with their count and a sample of job names. A job whose run was read but whose task is not in it is skipped and counted under its own reason. It raises the same warning even when the region's pipeline list had errors, and its name comes first in the sample.

**Cross-Platform Lineage** (external data sources):

The connector links Vertex AI resources to external datasets when referenced in job configurations or ML Metadata artifacts. Supported platforms:

- **Google Cloud Storage** (gs://...) → `gcs` platform
- **BigQuery** (bq://project.dataset.table or projects/.../datasets/.../tables/...) → `bigquery` platform
- **Amazon S3** (s3://..., s3a://...) → `s3` platform
- **Azure Blob Storage** (wasbs://..., abfss://...) → `abs` platform
- **Snowflake** (snowflake://...) → `snowflake` platform

Use `platform_instance_map` to configure platform instances and environments for external platforms, ensuring URNs match those from native connectors for proper lineage connectivity.

##### CustomJob Lineage

The connector supports extracting lineage and metrics from CustomJob training jobs using the **Vertex AI ML Metadata API**. This enables:

- **Full lineage tracking** for CustomJob: input datasets → training job → output models
- **Hyperparameters and metrics extraction** from training jobs that log to ML Metadata Executions
- **Model evaluation** ingestion with evaluation metrics and lineage to models

These features are controlled by the following configuration options:

- `use_ml_metadata_for_lineage` (default: `true`) — Extracts lineage from ML Metadata for CustomJob and other non-AutoML training jobs
- `extract_execution_metrics` (default: `true`) — Extracts hyperparameters and metrics from ML Metadata Executions
- `include_evaluations` (default: `true`) — Ingests model evaluations and evaluation metrics

:::tip "Log to Vertex AI ML Metadata"
For CustomJob lineage to work, your training jobs must log to Vertex AI ML Metadata. This happens automatically when using Vertex AI Experiments SDK or manually logging artifacts/executions to ML Metadata.
:::

```python
from google.cloud import aiplatform

aiplatform.init(project="your-project", location="us-central1")

dataset_artifact = aiplatform.Artifact.create(
    schema_title="system.Dataset",
    uri="gs://your-bucket/data/train.csv",
    display_name="training-dataset",
)

with aiplatform.start_execution(
    schema_title="system.ContainerExecution",
    display_name=f"training-job-{job_name}",
) as execution:
    execution.assign_input_artifacts([dataset_artifact])
    # ... training logic ...
    model_artifact = aiplatform.Artifact.create(
        schema_title="system.Model",
        uri=model_uri,
        display_name="trained-model",
    )
    execution.assign_output_artifacts([model_artifact])
```

##### Cross-Platform Lineage Configuration

To ensure external datasets are linked with the correct platform instances and environments (so URNs match those from native connectors), configure `platform_instance_map`:

```yaml
source:
  type: vertexai
  config:
    project_ids:
      - my-project
    platform_instance_map:
      gcs:
        platform_instance: prod-gcs
        env: PROD
      bigquery:
        platform_instance: prod-bq
        env: PROD
      s3:
        platform_instance: prod-s3
        env: PROD
      snowflake:
        platform_instance: prod-snowflake
        env: PROD
        convert_urns_to_lowercase: true # Required - Snowflake defaults to lowercase URNs
      abs:
        platform_instance: prod-abs
        env: PROD
```

**Platform-specific notes:**

- **Snowflake**: Must set `convert_urns_to_lowercase: true` to match the Snowflake connector's default behavior
- **All other platforms** (GCS, BigQuery, S3, ABS): Use the default `convert_urns_to_lowercase: false`

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

Experiment runs created during the Vertex Experiment Preview have no executions and no logged custom jobs (training-job links), so they are written without them. Their run times come from executions, so they are missing too. One shared info entry in the report covers all such runs, and nothing is kept for them.

The connector reads the links DataHub stores, adds this run's links and writes the result, with no check that the stored links are unchanged at write time. If two runs that read the same Vertex AI project at the same time both read the stored links before either writes, the later write of a model or model group replaces the earlier one, and a link that only the earlier run found is missing until a later run finds it again. This applies to two runs of one recipe, which also overwrite each other's ingestion state because that state is keyed on `pipeline_name`, and to two recipes with different pipeline names that read the same project.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then read the report: every problem names what it covers.

#### Failures and warnings

| Report entry | Run status                            | Soft-deletion                                                                                                                                                             |
| ------------ | ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Failure      | Failed (exit code 1)                  | Paused for the whole run, in every project. Everything ingested earlier is kept.                                                                                          |
| Warning      | Succeeded, "with at least N warnings" | Only the named scope is kept, but a list lost in one region keeps that resource type in the whole project (see below). Entities deleted elsewhere are still soft-deleted. |

- A **failure** means a project listed in `project_ids` could not be read at all, or one of its four lists (training jobs, experiments, pipelines or models) could not be read in a region with an error that repeats on every run (a refusal, a not-found answer or another lasting error). The run still writes everything else it could read, models included unless that region's models were held back (see below), and the failure names the `switch` that turns that read off (a refusal also names the permission when Google's error gives it). An error that is not Google's counts the same, except in the two cases the model hold-back bullet below describes. A failure from DataHub ("DataHub could not be read", see below) names the `include_models` switch but no Google permission, because none is missing, and the region's models are kept as they were, not written. The other projects are still ingested first, then the run ends as failed.
- A listed project whose every read fails is a **failure** even when each error is temporary, because nothing from it could be refreshed.
- A **warning** means one part could not be read: one item or one detail of an item, a list lost to a temporary error, or any lost part of a discovered project. The endpoint, dataset and evaluation reads are details, so losing one is always a warning. Repeated warnings merge into one entry that lists sample items and a total. Entity names do not carry their region, so a list lost in one region keeps that resource type's earlier entities in every region of the project.
- A **temporary error** (429, 503, timeout, or a retry that ran out) keeps the previous version of what could not be read. Something never ingested before stays absent until a run completes without that error.
- A **refusal** (permission denied) writes the entity without the detail it could not read. This replaces stored values only if access was lost after they were ingested. An entity that cannot be written without that detail is kept as it was. Once a read has worked for one item in a region, a refusal costs only its own item, because one model can have its own access policy. Before that, 25 refusals stop the read in that region for the rest of the run, and a not-found answer between them does not reset the count.
- A **not found** answer (404) is a part that could not be read. On a whole list, that resource type was not read in that region. On one item or one detail, only that item is affected, and the warning names it. A missing ML Metadata store is the exception: it means the project has never used ML Metadata, so it is reported as info and earlier experiments are soft-deleted.
- The links DataHub stores for models cannot be read when DataHub is unreachable, times out, or answers with 429 or a server error: that is a **warning** ("Model step skipped"), the region's models, model groups, deployments and evaluations stay as they were for the run, and the run succeeds, even when this is the project's only read. If DataHub refuses the read (401, 403 or 404), a listed project **fails** with "DataHub could not be read", and a discovered project gets a warning with the same title. The region's models are kept as they were either way. Give the token the recipe uses for DataHub read access, and check that its server address points at DataHub GMS, because a 404 can mean a wrong address. Any other answer from DataHub is treated as an error in the connector. If the state the last run saved cannot be read from DataHub, a listed project **fails** with "DataHub could not be read" and its earlier entities are kept.
- A training job or pipeline list lost to a temporary or project-wide error (such as the API turned off), or one pipeline's task details lost to a temporary error, holds back that region's models, model groups, evaluations and deployments for the run, because the producer links of the models cannot be known any other way; their earlier versions are kept. An error that is not Google's holds them back the same way, in the pipeline list, in one pipeline's task details, in building one pipeline, or in reading one task run's artifacts. A model step that a connector error held back is the warning "Model step skipped", also for a listed project. When an error that is not Google's ends the read of the project, or every read of it fails, the entry for the project is reported instead, a failure for a listed project. Only that region is held back: a model in another region or project is never linked to a pipeline of this region, so it is written as usual. A temporary stop of one training job's lookups does not: the job keeps its previous version, and the links its own listing names (the output model and its training data) are still written. Experiments never hold models back, because their links are written on the execution, not on the model. Any other lasting loss of Google's writes the models without that read's links. A training job list lost to an error that is not Google's does not hold the models back, and a version whose AutoML training job could not be read because of such an error gets no training job from that read, and neither does its model group; a training job DataHub already stores for them stays.

Pipeline and pipeline task URNs carry no project, and the URNs of pipeline, experiment and model group folders are hashes that do not show it. When a pipeline, experiment or model read is lost, or a whole project, in a project ingested before, the earlier ones of every project are kept this run, so their stale-entity removal pauses. The warning "Pipelines and containers kept in every project" names the project, region and read. A temporary loss in a discovered project keeps them the same way.

The connector removes entities only when Google says something you must act on, such as a refusal or the API turned off. When the error is neither Google's nor an expected DataHub error (see above), it points to a bug in the connector, which says nothing about the data, so no entity is removed, and the warning asks you to report it. A link that only the failed read can name is not added: the AutoML training job of a model version and of its model group (described above). The deployments of a model version are written without it, and so are the edges of an AutoML job to its own dataset and model (a job with no other edge on that side keeps its stored one). An AutoML job config that cannot be parsed has its own warning, which does not ask for a report. While it cannot be parsed, which is every ingestion that reads the job until it can, the Vertex AI datasets still listed in the region of the job are kept, and a task run in the region of the job whose config could not be parsed, and that names a Vertex AI dataset of that project and region that this ingestion did not write, keeps its stored input and output, and one seen for the first time gets none. A listed project still fails the run when the bug is in its training job, experiment or pipeline list, or in the model step itself. An error from DataHub says nothing about Vertex AI either, so it keeps everything too, but it is not a bug in the connector. A lasting loss in a discovered project (a refusal, the API turned off, or another Google error that repeats on every run) is not kept this way, so stale-entity removal goes on in every project: that project's earlier experiment folders are not kept, so stale-entity removal can soft-delete them. When the lost read covers its experiments, the warning "Experiment folders not kept while unreadable" names the project. They come back on the first run that reads them. Experiment runs are not removed; until then they show their experiment folder as removed. Its other earlier entities are kept. Pipelines are tied to their project through their folder in the last run's state, which keeps the pipeline, its tasks and its folder, and model group folders through the model group names, which carry the project. Experiment folders cannot be tied. A run that fails soft-deletes nothing.

Read the context of each entry as `project=..., region=..., resource=..., item=...`. Parts that do not apply are left out. A refusal also names the `service` and the `permission` that was missing, and a read that depends on a setting names the `switch` that turns it off. A list lost to a temporary error names only the pacing switch `rate_limit`, when that applies, and a model step that a connector error held back names none.

The report keeps only a sample of warnings and failures, so it also lists every lost or stopped read in full under `lost_reads`, by project, once per read and region. Each entry names the project and, unless the whole project was lost, the region and read (a failed region discovery names the read but no region, because the project is still read; a listed region that could not be checked names the `regions` list instead), the `service`, `permission` and `switch` when known (a model step that a connector error held back names no switch), and ends with `loss=temporary` or `loss=lasting`. It names no item, because it stands for the whole read in that region. Retries after a server error, a timeout, a dropped connection or a failed token refresh are counted by kind of call, project and region, and `temporary_error_retries` shows the largest counts; a quota wait is listed under `quota_retry_waits` instead.

#### Listed and discovered projects

A project counts as listed only when `project_ids` is set, or the deprecated `project_id`, which the connector moves into `project_ids`. Projects picked by `project_labels` or `project_id_pattern` without `project_ids` are discovered.

| Project state                                                      | Listed in `project_ids` | Discovered                     |
| ------------------------------------------------------------------ | ----------------------- | ------------------------------ |
| Vertex AI API turned off, or project deleted                       | Failure                 | Warning, earlier entities kept |
| API on, but no Vertex AI role (every read refused)                 | Failure                 | Warning, earlier entities kept |
| One resource type lost to an error on every run                    | Failure                 | Warning, earlier entities kept |
| Any other error on the whole project (a timeout, quota, not found) | Failure                 | Warning, earlier entities kept |

For a discovered project, the earlier entities kept leave out its experiment folders when Google's error lasts, here and in the region checks below, as described above.

To silence a warning for a discovered project you do not want, grant it a Vertex AI role such as `roles/aiplatform.viewer`, or exclude it with `project_id_pattern`. To fix a failure for a listed project, enable the API and grant the role, or remove it from `project_ids`. For one lost resource type, grant the permission the failure names, or set the `switch` it names, such as `include_experiments: false`.

When `discover_regions: true`, the connector lists each project's regions with `aiplatform.locations.list`. If that fails, the connector reads the regions in `regions` instead, or `region` if `regions` is not set. It reads only the listed regions the installed SDK can read, and never `global`. The "Region discovery failed" warning appears only when at least one listed region other than `global` can be read. With only an unreadable listed region, you get "Configured region could not be checked" and no discovery warning. Entity names do not carry their region, so the connector cannot tell which earlier entities belong to the listed regions: every earlier entity of the project is kept (in a discovered project with a lasting error, apart from experiment folders, as above), and stale-entity removal is paused for that project while discovery keeps failing. Pipelines, pipeline tasks and containers follow the rules above for a lost read in a listed or discovered project. An entity deleted from a listed region in that time is soft-deleted on the first run after discovery works again.

If a listed region is one the installed SDK does not know, nothing tells it from a misspelt one. That region gets a "Configured region could not be checked" failure for a listed project, or a warning for a discovered one. The context names the project, the service or permission, and the regions, and the discovery error is attached to it. The other listed regions are still read. If no listed region can be read, the project is not read. Earlier entities are kept either way. If nothing usable is listed (no `regions` or `region`, or only `global`), or the Vertex AI API is off in the project, the project rules above apply. To avoid the locations call, set `discover_regions: false` and list `regions` in the recipe.

The connector reads only the locations the installed Google Cloud SDK (`google-cloud-aiplatform`) accepts. Google lists some newer regions the SDK cannot read yet, multi-region locations such as `us` and `eu`, and the `global` location, which the connector does not read yet. These are skipped with one warning per project, "Vertex AI locations skipped", which names them under `newer_regions`, `multi_regions` and `unsupported`; nothing else in the project changes. A `global` set in `regions` is skipped the same way. With `discover_regions: false`, a region in `regions` (or `region`) that the SDK refuses is checked against Google's location list before any project is read. The first project is asked; if it refuses or has the API off, the next one is, until one answers: if Google lists it, it is skipped the same way; if not, the run fails with "Configured region is not a Vertex AI location", which names it, and no project is read. Entity names do not carry their region, so skipping a misspelt region would let stale-entity removal soft-delete the entities of the region meant. If no project answers, a temporary error stops the check, or the list is empty, the run fails with "Configured region could not be checked", which names the last project asked under `checked_in`: remove the region, or grant `aiplatform.locations.list`. In both cases earlier entities are kept. Full coverage of these locations is planned for a later release.

If one model's evaluation list cannot be read, earlier model evaluations in the project are kept, because evaluation names carry only the evaluation id and cannot be tied to a model. Evaluations deleted from other models are removed once that list reads again.


### Code Coordinates
- Class Name: `datahub.ingestion.source.vertexai.vertexai.VertexAISource`
- Browse on [GitHub](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/vertexai/vertexai.py)


:::tip Questions?

If you've got any questions on configuring ingestion for Vertex AI, feel free to ping us on [our Slack](https://datahub.com/slack).
:::



:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-ingestion](https://github.com/datahub-project/datahub/tree/master/metadata-ingestion) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
