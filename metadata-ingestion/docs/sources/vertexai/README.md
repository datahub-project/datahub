## Overview

Vertexai is a machine learning platform. Learn more in the [official Vertexai documentation](https://cloud.google.com/vertex-ai).

The DataHub integration for Vertexai covers ML entities such as models, features, and related lineage metadata. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| `"vertexai"` | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | |
| Google Cloud Project | [Container](../../metamodel/entities/container.md) (subtype: `Project`) | Top of the Vertex AI hierarchy, one per ingested project |
| Resource category | [Container](../../metamodel/entities/container.md) (subtype: `Folder`) | One per project for each of Models, Training Jobs, Datasets, Endpoints, Pipelines, Experiments, Evaluations |
| [`Model`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Model) | [ML Model Group](../../metamodel/entities/mlModelGroup.md) (subtype: `ML Model Group`) | Groups the versions of a model. Requires `include_models` (default `true`) |
| Model folder | [Container](../../metamodel/entities/container.md) (subtype: `Folder`) | One per Model under the Models folder; holds the Model Group and its versions |
| [`Model Version`](https://cloud.google.com/vertex-ai/docs/model-registry/versioning) | [ML Model](../../metamodel/entities/mlModel.md) (subtype: `ML Model`) | Named `{model_name}_{version_id}`; linked to its Model Group, Version Set, training job, training data and endpoints. Requires `include_models` (default `true`) |
| [`Endpoint`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Endpoint) | [ML Model Deployment](../../metamodel/entities/mlModelDeployment.md) (subtype: —) | An endpoint a model version is deployed to, linked from the ML Model; in the Endpoints folder |
| [`Model Evaluation`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.ModelEvaluation) | [ML Model Deployment](../../metamodel/entities/mlModelDeployment.md) (subtype: —) | One per evaluation of a model, in the Models folder. Requires `include_evaluations` (default `true`) |
| Managed Dataset (Text, Tabular, Image, Video, TimeSeries) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Dataset`) | Emitted when it is the input of an ingested training job; in the Datasets folder. Requires `include_training_jobs` (default `true`) |
| Training Job (AutoML Text/Tabular/Image/Video/Forecasting, CustomJob, CustomTrainingJob, CustomContainerTrainingJob, CustomPythonPackageTrainingJob) | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Training Job`) | In the Training Jobs folder. Requires `include_training_jobs` (default `true`) |
| CustomJob run by a pipeline task | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Training Job`) | Child of the task run that ran it instead of in the Training Jobs folder; see Pipeline-backed jobs below |
| [`Experiment`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Experiment) | [Container](../../metamodel/entities/container.md) (subtype: `Experiment`) | Under the Experiments folder. Requires `include_experiments` (default `true`) |
| [`Experiment Run`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.ExperimentRun) | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Experiment Run`) | Tracks params, metrics and artifacts. Requires `include_experiments` (default `true`) |
| [`Execution`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.Execution) | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Execution`) | ML Metadata execution started in an experiment run, with its input and output artifacts. Requires `include_experiments` (default `true`) |
| [`PipelineJob`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform.PipelineJob) (pipeline template) | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Pipeline`) | One stable Data Flow per pipeline, not per run. Requires `include_pipelines` (default `true`) |
| Pipeline folder | [Container](../../metamodel/entities/container.md) (subtype: `Folder`) | One per pipeline under the Pipelines folder; holds its Data Flow |
| [Pipeline task](https://cloud.google.com/vertex-ai/docs/pipelines/build-pipeline#understanding-pipelines) | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Task`) | Every step, including nested steps, under its pipeline's Data Flow. Requires `include_pipelines` (default `true`) |
| PipelineJob run | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Pipeline Run`) | One per pipeline run. Requires `include_pipelines` (default `true`) |
| Pipeline task run | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: `Task Run`) | One per started execution of a step, linked to its Data Job. Requires `include_pipelines` (default `true`) |
| Artifact in GCS, BigQuery, S3, Azure Blob Storage or Snowflake | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Only referenced as a lineage input/output of jobs, runs and tasks; its subtype is set by that platform's own source. URNs are aligned with `platform_instance_map` |

A Vertex AI Pipeline is identified by its compiled pipeline spec name (`pipelineInfo.name`, i.e. the `@pipeline(name="...")` argument); non-Kubeflow pipelines fall back to `display_name` with any timestamp suffix stripped. This lets lineage aggregate across runs of the same pipeline. **Breaking Change (v1.4.0)**: previously, each pipeline run created a separate DataFlow entity. Existing pipeline entities from earlier versions will appear as separate entities from new ingestion runs; enable stateful ingestion with stale entity removal to clean them up.

Every step of a pipeline is a DataJob, including nested steps: exit handlers, conditions, ParallelFor loops, sub-pipelines, and the tasks inside them. A top-level task is named by its name in the pipeline definition. A nested step is named by its full path: the keys of the steps above it in the pipeline definition and its own key, joined by `.` (for example `exit-handler-1.train`), so same-named steps in different sub-pipelines stay separate. The name shown is the step's display name, or its key when it has none. Nested DataJobs get browse paths under their container steps. Each step inside a ParallelFor is one DataJob, and each pass of the loop is a task run of that step. A step that never ran, such as one inside a condition that evaluated false, still gets its DataJob.

A task run exists only for a step that started: a step that was not triggered or is still pending has none. A task run links to its parent run (the pipeline run, or the run of its container step) and to the runs of the steps it depends on. A finished task run has a result, and the Vertex AI task state is its native result type. With `include_pipelines: true`, a custom job that a pipeline task ran is not written to the Training Jobs folder. It is written as a job record under the task run that ran it only when `include_training_jobs: true`, `training_job_type_pattern` allows `CustomJob`, and the other conditions in Pipeline-backed jobs below hold.

##### Vertex AI Concept Diagram

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/metadata-ingestion/vertexai/concept-mapping.png"/>
</p>
