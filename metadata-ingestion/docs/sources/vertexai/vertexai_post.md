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

- A model uploaded with the Vertex AI SDK from inside a custom step. Vertex AI records no typed output for it, so the version has a pipeline producer only when the step also writes the version's name to an output artifact and the rules above pick that step. A model version is linked to the pipeline step that made it when the step's model output URI names the version, using the versioned resource name (projects/PROJECT/locations/REGION/models/MODEL_ID@VERSION_ID, which the SDK returns as model.versioned_resource_name), and the version was created while the step ran. Adding the pipeline run's labels to the version links it to the pipeline run, not to a step; Vertex AI gives every step those labels in the VERTEX_AI_PIPELINES_RUN_LABELS environment variable. Google's ModelUploadOp 2.4.0 or later does both. A "Model output names no version" info entry lists sample pipeline tasks, with their project and region, that have a model output naming a model but not a version. Each task is judged by the newest pipeline run this ingestion read in which it ended with a model output, and by all its model outputs there, because a loop can run a task several times. `pipeline_tasks_model_output_without_version` counts all of these tasks.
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

#### Reading only what changed

By default, every ingestion reads all pipeline runs and training jobs. With `skip_unchanged_runs: true`, an ingestion skips the pipeline runs and custom training jobs that have not changed since the last one.

**How to start: load everything first, then turn it on**

1. Give the recipe a `pipeline_name` and a connection to DataHub: a `datahub-rest` sink, a `datahub-kafka` sink with `rest_fallback`, or `datahub_api`. Stateful ingestion is then on by default, and each ingestion saves its progress.
2. Run one ingestion without `skip_unchanged_runs`. It reads the whole history.
3. Look at its report. If it shows any of these, fix the cause and run this ingestion again:
   - failures, or `loss=lasting` under `lost_reads` (for example missing access)
   - the warning "Training jobs left out by the limit"
   - the warning "Region discovery failed"
   - the warning "Project skipped", for a project that you want to read
4. Add `skip_unchanged_runs: true` to the recipe. The next ingestion continues from the saved progress.

If a temporary error kept an ingestion with the setting off from finishing a project and region, the next one reads that region from the beginning, with the setting on as well.

Do the same after an upgrade from a version without this setting, because older versions did not save this progress.

**Very large projects.** The first full read can take many hours. If that is too long, turn `skip_unchanged_runs` on from the first ingestion. DataHub then gets the pipeline runs that changed and the custom training jobs that were created in the last `initial_lookback_days` days, the pipeline runs still in progress, and the newest run of each older pipeline. All other pipeline runs and custom training jobs are missing until you run one ingestion with `skip_unchanged_runs: false`. That ingestion reads the whole history, so plan the time for it.

If stateful ingestion or the connection is missing, for example with a `file` sink alone, every ingestion reads all pipeline runs and jobs, and `initial_lookback_days` has no effect either. If the recipe sets `skip_unchanged_runs: true`, an info note in the report says that this ingestion read everything, and why.

**What an ingestion with the setting on reads, per project and region**

- **Pipeline runs**: those that changed since the last ingestion, and those that were still running then.
- **Custom training jobs**, the jobs that pipeline tasks ran included: those created since the last ingestion. If a job was still running then, those created since the oldest job still running.
- **AutoML training jobs, models, endpoints and evaluations**: all of them, every time.
- **Experiment runs**: all of them, up to the limits in the recipe.

A project or region that has no saved progress, for example one you add later, starts with the last `initial_lookback_days` days (14 by default). The ingestion also reads its pipeline runs that are still running, whatever their age, and the newest run of each older pipeline. To load its whole history, run one ingestion with `skip_unchanged_runs: false`. Where an earlier ingestion read everything, `initial_lookback_days` is used only when you change a setting (see below).

Limits such as `max_models` and `max_training_jobs_per_type` always apply, with `skip_unchanged_runs` on or off. Vertex AI does not sort its job lists, so a job past the limit can be any job.

After you raise `max_training_jobs_per_type`, the next ingestion with `skip_unchanged_runs` on reads all AutoML jobs, but only the custom training jobs of at least the last `initial_lookback_days` days. Older custom training jobs that the limit left out stay missing until you run one ingestion with `skip_unchanged_runs: false` and a limit that is high enough.

**How it avoids missing changes**

- Each ingestion starts 10 minutes before the point up to which the last one read.
- What a temporary error kept an ingestion with the setting on from reading is read again by the next one.
- When the Vertex AI quota is used up, an ingestion with the setting on waits for the next minute and tries again, as often as needed. It stops a read only when it gets no answer for 10 minutes in a row. A large backlog can therefore take long in one ingestion. Progress is saved only at the end, so an ingestion that is stopped from outside starts again with the same backlog. When the quota gives no answer at all, each kind of read, such as the list of pipeline runs, waits up to 10 minutes in each project and region. With the setting off, it waits one minute.
- A model version without the pipeline label is matched to a pipeline step by time. While a pipeline run that was active at its upload still runs, the next ingestion reads every run that changed since the upload again, and compares them all. This lasts for 3 days after the upload at most.
- When an ingestion with the setting on ends with sink failures, the next one reads the same time again. It tries this for 14 days. After that, the warning "Records may be missing from DataHub" names the time it gave up. If the stored results of two such ingestions in a row cannot be read from DataHub, records of the first one can stay missing without a warning. If the ingestion had the setting off, run it again: the next one with the setting on goes back only about 14 days, and the same warning names the rest.
- With `remove_stale_metadata` on, a pipeline deleted in Vertex AI is removed by the next ingestion. If the pipeline runs of a region cannot be read, its pipelines are kept and checked again later.
- An ingestion with the setting off saves its progress as well, and the next one with the setting on continues from it.

**When to run one ingestion with `skip_unchanged_runs: false`**

- After you fix missing access or another error that repeats. A run or job that failed that way is reported by name. Once it has ended, it is not read again on its own.
- After an upgrade, to refresh older task runs and to fill in the pipeline steps of older model versions.
- After you add a project or region, to load its whole history.
- After you change a setting, when older runs and jobs should follow it too (see below).
- When `model_producer_may_be_wrong` in the report stays above zero for days, or `model_producer_timed_pick_not_confirmed` is above zero. Some model versions may then show the wrong pipeline step, or none.
- After DataHub refused records in two or more ingestions in a row. A model version can otherwise keep showing an old pipeline step.

**When you change a setting**

When you change a setting that decides what is written, such as `env` or `training_job_type_pattern`, the next ingestion starts again in every project and region. It reads at least the last `initial_lookback_days` days, the pipeline runs that are still running, and the newest run of each older pipeline. This is not the whole history. If older runs or jobs are skipped, an info note in the report names the settings. To read everything with the new settings, run one ingestion with `skip_unchanged_runs: false`. Turning `skip_unchanged_runs` on or off does not count as such a change. Changing a setting back has the same effect as changing it. The settings for credentials, projects, regions, rate limits, experiments and evaluations do not cause this.

Give each recipe its own `pipeline_name`. Two recipes that share one replace each other's saved progress, so each of their ingestions reads more than it needs to.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

Experiment runs created during the Vertex Experiment Preview have no executions and no logged custom jobs (training-job links), so they are written without them. Their run times come from executions, so they are missing too. One shared info entry in the report covers all such runs, and nothing is kept for them.

The connector reads the links DataHub stores, adds this run's links and writes the result, with no check that the stored links are unchanged at write time. If two runs that read the same Vertex AI project at the same time both read the stored links before either writes, the later write of a model or model group replaces the earlier one, and a link that only the earlier run found is missing until a later run finds it again. This applies to two runs of one recipe, which also overwrite each other's ingestion state because that state is keyed on `pipeline_name`, and to two recipes with different pipeline names that read the same project.

A model version without the pipeline label can keep a step that is not proven to be its maker. This happens when a step with an untyped output was linked first, and later two steps with a typed output fit the version alike. The version page then keeps the first step, while the page of that step no longer names the version. The report only counts such a version, in `model_producer_ambiguous`. This happens with `skip_unchanged_runs` on or off, and no later ingestion corrects it while both typed steps fit. When the pipeline run of one of them is deleted in Vertex AI, one ingestion with `skip_unchanged_runs: false` corrects it.

With `skip_unchanged_runs` on, DataHub can differ from Vertex AI in these cases:

- **Same pipeline name in two regions or projects**: both share one page in DataHub, and the page can show an older run of one of them.
- **Deleted newest run**: when the run of a pipeline that changed last is deleted in Vertex AI and older runs are left, the pipeline page keeps the details of the deleted run until another run changes.
- **Old job still running at the start**: a custom training job that was already older than 14 days, and still running, during the first ingestion is not read again after you turn the setting on. Its end and result are missing until one more ingestion with `skip_unchanged_runs: false`. If the setting was on from the first ingestion, `initial_lookback_days` counts instead of the 14 days.
- **Long custom training job**: while it runs, every ingestion reads all jobs created after it again.
- **Older model version without the pipeline label**: when no ingestion has read the whole history, a version made before the first lookback shows no pipeline step, unless DataHub already has one.
- **List of regions not read in the first ingestion**: with `discover_regions: true`, an ingestion that cannot read the list of regions reads only the listed `regions`. The others start later with the last `initial_lookback_days` days. To load their whole history, run one more ingestion with `skip_unchanged_runs: false`.
- **Step matched by time only**: while a pipeline run that was active at the upload still runs, a model version can show a wrong step, or none. The next ingestions correct it. If that run still runs 3 days after the upload, the version can keep a wrong step, or stay without one. Once the run has ended, one ingestion with `skip_unchanged_runs: false` corrects it.
- **Access refused for a time**: a pipeline run that has ended and that Vertex AI refuses is not read again on its own. If it is refused on the day on which the steps of a model version are compared, the version can keep or get the wrong step. If the list of models is refused, the page of a step that is read again on that day no longer names its model version, while the version page still shows the step. The report names the run, or the list of models. When access is back, one ingestion with `skip_unchanged_runs: false` corrects both. If a run that was active at the upload still runs then, the ingestions after it finish the correction, but only within 3 days of the upload. After that, run one more with `skip_unchanged_runs: false` once the run has ended.
- **Tie that ends later**: when two steps fit a model version alike, the version shows none. Later only one of them can fit, because the pipeline run of the other one is deleted in Vertex AI, or because the other one names a model alias that has moved on to another version. The version can then still show none, and the report may not say so. One ingestion with `skip_unchanged_runs: false` links the step that is left.
- **Experiment run that names a training job**: the link is written even when no ingestion read that job, and then points to a page without details.
- **Vertex AI stops answering partway on every ingestion**, with server errors or with a quota that gives no answer for 10 minutes: the oldest new runs and jobs stay unread until an ingestion that can read everything. Each of those ingestions reports "Detail read stopped after a temporary failure".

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
- The links DataHub stores for models cannot be read when DataHub is unreachable, times out, or answers with 429 or a server error: that is a **warning** ("Model step skipped"), the region's models, model groups, deployments and evaluations stay as they were for the run, and the run succeeds, even when this is the project's only read. If DataHub refuses the read (401, 403 or 404), a listed project **fails** with "DataHub could not be read", and a discovered project gets a warning with the same title. The region's models are kept as they were either way. Give the token the recipe uses for DataHub read access, and check that its server address points at DataHub GMS, because a 404 can mean a wrong address. Any other answer from DataHub is treated as an error in the connector. With `skip_unchanged_runs` on, if the state the last run saved cannot be read from DataHub, a listed project **fails** with "DataHub could not be read" and its earlier entities are kept. With it off, the run reads everything and does not need that state.
- A training job or pipeline list lost to a temporary or project-wide error (such as the API turned off), or one pipeline's task details lost to a temporary error, holds back that region's models, model groups, evaluations and deployments for the run, because the producer links of the models cannot be known any other way; their earlier versions are kept. An error that is not Google's holds them back the same way, in the pipeline list, in one pipeline's task details, in building one pipeline, or in reading one task run's artifacts. A model step that a connector error held back is the warning "Model step skipped", also for a listed project. When an error that is not Google's ends the read of the project, or every read of it fails, the entry for the project is reported instead, a failure for a listed project. Only that region is held back: a model in another region or project is never linked to a pipeline of this region, so it is written as usual. A temporary stop of one training job's lookups does not: the job keeps its previous version, and the links its own listing names (the output model and its training data) are still written. Experiments never hold models back, because their links are written on the execution, not on the model. Any other lasting loss of Google's writes the models without that read's links. A training job list lost to an error that is not Google's does not hold the models back, and a version whose AutoML training job could not be read because of such an error gets no training job from that read, and neither does its model group; a training job DataHub already stores for them stays.

Pipeline and pipeline task URNs carry no project, and the URNs of pipeline, experiment and model group folders are hashes that do not show it. When a pipeline, experiment or model read is lost, or a whole project, in a project ingested before, the earlier ones of every project are kept this run, so their stale-entity removal pauses. The warning "Pipelines and containers kept in every project" names the project, region and read. A temporary loss in a discovered project keeps them the same way.

The connector removes entities only when Google says something you must act on, such as a refusal or the API turned off. When the error is neither Google's nor an expected DataHub error (see above), it points to a bug in the connector, which says nothing about the data, so no entity is removed, and the warning asks you to report it. A link that only the failed read can name is not added: the AutoML training job of a model version and of its model group (described above). The deployments of a model version are written without it, and so are the edges of an AutoML job to its own dataset and model (a job with no other edge on that side keeps its stored one). An AutoML job config that cannot be parsed has its own warning, which does not ask for a report. While it cannot be parsed, which is every ingestion that reads the job until it can, the Vertex AI datasets still listed in the region of the job are kept, and a task run in the region of the job whose config could not be parsed, and that names a Vertex AI dataset of that project and region that this ingestion did not write, keeps its stored input and output, and one seen for the first time gets none. A listed project still fails the run when the bug is in its training job, experiment or pipeline list, or in the model step itself. An error from DataHub says nothing about Vertex AI either, so it keeps everything too, but it is not a bug in the connector. A lasting loss in a discovered project (a refusal, the API turned off, or another Google error that repeats on every run) is not kept this way, so stale-entity removal goes on in every project: that project's earlier experiment folders are not kept, so stale-entity removal can soft-delete them. When the lost read covers its experiments, the warning "Experiment folders not kept while unreadable" names the project. They come back on the first run that reads them. Experiment runs are not removed; until then they show their experiment folder as removed. Its other earlier entities are kept. Pipelines are tied to their project through their folder in the last run's state, which keeps the pipeline, its tasks and its folder, and model group folders through the model group names, which carry the project. Experiment folders cannot be tied. A run that fails soft-deletes nothing.

A Vertex AI dataset is soft-deleted when it was deleted in Vertex AI, or when no AutoML job that Vertex AI lists names it any more. A job that `max_training_jobs_per_type` leaves out still counts, so its dataset stays while it exists. A pipeline task run that is written in such an ingestion shows no link to that dataset.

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
