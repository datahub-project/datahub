import re
from datetime import timedelta
from typing import Dict, List, Literal, Set, Tuple

# Platform identifier
PLATFORM: Literal["vertexai"] = "vertexai"

# Progress logging configuration
PROGRESS_LOG_INTERVAL = 100

VERTEX_CALL_TIMEOUT_SECS: float = 60.0
# One full quota minute: Vertex AI quotas are per minute, so a shorter wait meets the same 429.
QUOTA_RETRY_WAIT_SECS: float = 60.0
# With `skip_unchanged_runs`: after so many waits in a row without an answer, a read stops.
QUOTA_WAITS_WITHOUT_ANSWER = 10

# Kubeflow Pipelines timestamp suffix pattern (appended to display_name for each run)
# Example: "my-pipeline-20241107083959" -> extract "my-pipeline"
KUBEFLOW_TIMESTAMP_SUFFIX_PATTERN = re.compile(r"-\d{14}$")

# Label Vertex puts on a pipeline run and on every CustomJob it starts for that run.
PIPELINE_BILLING_LABEL = "vertex-ai-pipelines-run-billing-id"
# The alias of the version a reference without a version resolves to.
DEFAULT_MODEL_ALIAS = "default"
# Display name of such a CustomJob: the run's billing id, then the task id (can be negative).
PIPELINE_BACKING_JOB_NAME = re.compile(r"^caip_pipelines_(-?\d+)_(-?\d+)$")

# Forms in which a Vertex AI model is written in an artifact URI. The project is an ID or a
# number; the part after "@" is a version ID when all digits, else an alias.
_VERTEX_PARENT = r"projects/(?P<project>[^/?#@\s]+)/locations/(?P<region>[^/?#@\s]+)"
_MODEL_TAIL = r"models/(?P<model_id>[^/?#@\s]+)(?:@(?P<suffix>[^/?#@\s]+))?"
_REST_PREFIX = r"https://(?:[a-z0-9-]+-)?aiplatform\.googleapis\.com/v[0-9a-z]+/"
MODEL_RESOURCE_NAME = re.compile(rf"^{_VERTEX_PARENT}/{_MODEL_TAIL}$")
MODEL_REST_URL = re.compile(rf"^{_REST_PREFIX}{_VERTEX_PARENT}/{_MODEL_TAIL}$")
MODEL_CONSOLE_LINK = re.compile(
    r"^https://console\.cloud\.google\.com/vertex-ai/models/locations/"
    r"(?P<region>[^/?#@\s]+)/models/(?P<model_id>[^/?#@\s]+)"
    r"(?:/versions/(?P<suffix>[^/?#@\s]+))?$"
)
PROJECT_NUMBER_PREFIX = re.compile(r"^projects/(?P<number>\d+)/")
VERTEX_DATASET_RESOURCE = re.compile(
    rf"^(?:{_REST_PREFIX})?{_VERTEX_PARENT}/datasets/(?P<dataset_id>[^/?#@\s]+)$"
)
# A Vertex resource that is not a model or a dataset. Under "models" or "datasets" only a
# sub-resource (models/<id>/evaluations/<n>) counts; a malformed model or dataset reference does not.
VERTEX_RESOURCE_NAME = re.compile(
    rf"^(?:{_REST_PREFIX})?{_VERTEX_PARENT}/"
    r"(?:(?!models/|datasets/)[^/\s]+/.+|(?:models|datasets)/[^/\s]+/[^/\s]+(?:/\S*)?)$"
)

# Schema titles in task details: the Google upload component's typed model output,
# and the executions of an importer step and of a wrapper (DAG) step.
VERTEX_MODEL_SCHEMA_TITLE = "google.VertexModel"
IMPORTER_EXECUTION_SCHEMA_TITLE = "system.ImporterExecution"
DAG_EXECUTION_SCHEMA_TITLE = "system.DagExecution"

# A custom property of an experiment execution, one per model version it links as an
# output: when that version was created, against the execution's create time.
EXECUTION_VERSION_FACT_KEY = "model version {model_id}@{version_id}"
EXECUTION_VERSION_CREATED_BEFORE = "created before this run was logged"
EXECUTION_VERSION_CREATED_AT_OR_AFTER = "created at or after this run was logged"

# Custom properties of a task run, naming the jobs that ran it (resource names and record URNs).
TASK_RUN_MAIN_JOB = "main_job"
TASK_RUN_MAIN_JOB_RECORD = "main_job_record"
TASK_RUN_FAILED_JOBS = "failed_jobs"
TASK_RUN_FAILED_JOB_RECORDS = "failed_job_records"
TASK_RUN_JOB_SEPARATOR = ","
# Custom property of a job record, naming the task run it belongs to.
JOB_PIPELINE_TASK_RUN = "pipeline_task_run"

# Field names for object attributes
UPDATE_TIME_FIELD = "update_time"
CREATE_TIME_FIELD = "create_time"

# Model version sorting configuration
# Padding for version IDs to ensure correct string-based sorting (supports up to 9,999,999,999)
VERSION_SORT_ID_PADDING = 10

# API ordering for incremental ingestion
ORDER_BY_UPDATE_TIME_DESC = f"{UPDATE_TIME_FIELD} desc"
ORDER_BY_CREATE_TIME_DESC = f"{CREATE_TIME_FIELD} desc"

# A window starts this far before the saved time, so a change that the list shows
# late, or a clock that differs from Google's, costs no run.
WINDOW_OVERLAP = timedelta(minutes=10)
# How far back an ingestion goes when no progress is saved yet: the default of
# `initial_lookback_days`, and always this far with `skip_unchanged_runs` off.
DEFAULT_LOOKBACK_DAYS = 14
# How far before its own start a window goes back for records that DataHub refused.
READ_AGAIN_LIMIT = timedelta(days=14)
# How long after its upload a model version can hold the saved time.
OPEN_VERSION_LIMIT = timedelta(days=3)
# Runs in these states can still change, so later ingestions read them by name.
IN_FLIGHT_STATES: Tuple[str, ...] = (
    "PIPELINE_STATE_PENDING",
    "PIPELINE_STATE_QUEUED",
    "PIPELINE_STATE_RUNNING",
    "PIPELINE_STATE_CANCELLING",
    "PIPELINE_STATE_PAUSED",
    "JOB_STATE_QUEUED",
    "JOB_STATE_PENDING",
    "JOB_STATE_RUNNING",
    "JOB_STATE_CANCELLING",
    "JOB_STATE_PAUSED",
    "JOB_STATE_UPDATING",
)


class ResourceReads:
    """The reads of a region: three in parallel (phase 1), then the model step."""

    TRAINING_JOBS = "training_jobs"
    EXPERIMENTS = "experiments"
    PIPELINES = "pipelines"
    MODELS = "models"


class DetailCalls:
    """Call kinds of detail reads: a stop covers one of these in one region."""

    TRAINING_JOB_LOOKUP = "training_job_lookup"
    ML_METADATA = "ml_metadata"
    ML_METADATA_ARTIFACTS = "ml_metadata_artifacts"
    ML_METADATA_EXECUTION_CACHE = "ml_metadata_execution_cache"
    AUTOML_OUTPUT_MODEL = "automl_output_model"
    TRAINING_DATASETS = "training_datasets"
    MODEL_LOOKUP = "model_lookup"
    ENDPOINT_LIST = "endpoint_list"
    EVALUATION_LOOKUP = "evaluation_lookup"
    EXPERIMENT_CONTEXT = "experiment_context"
    EXPERIMENT_RUN_INIT = "experiment_run_init"
    EXPERIMENT_RUN_LEGACY_METRICS = "experiment_run_legacy_metrics"
    EXPERIMENT_RUN_EXECUTIONS = "experiment_run_executions"
    EXPERIMENT_RUN_LOGGED_JOBS = "experiment_run_logged_jobs"
    EXPERIMENT_RUN_DETAIL = "experiment_run_detail"
    EXPERIMENT_RUN_ARTIFACTS = "experiment_run_artifacts"
    PIPELINE_LOOKUP = "pipeline_lookup"
    # Not a PIPELINE_LOOKUP: a failed one leaves the version as it is for one more
    # ingestion, and holds back neither the models nor a window.
    PIPELINE_RECHECK = "pipeline_recheck"
    PIPELINE_BUILD = "pipeline_build"
    PIPELINE_TASK_ARTIFACTS = "pipeline_task_artifacts"
    AUTOML_JOB_CONFIG = "automl_job_config"
    REGION_DISCOVERY = "region_discovery"


RATE_LIMIT_SWITCH = "rate_limit"

# Before a detail read has worked in a region, this many refusals stop it there:
# the permission is then most likely missing, not one item locked.
REFUSALS_BEFORE_STOP = 25

DETAIL_SWITCHES: Dict[str, str] = {
    DetailCalls.ML_METADATA: "extract_execution_metrics or use_ml_metadata_for_lineage",
    DetailCalls.ML_METADATA_ARTIFACTS: "use_ml_metadata_for_lineage",
    DetailCalls.ML_METADATA_EXECUTION_CACHE: "ml_metadata_max_execution_search_limit",
    DetailCalls.EVALUATION_LOOKUP: "include_evaluations",
}


# Only a pipeline's task details name the task runs that produced a model
# version, so a stopped lookup holds the region's models back to keep their
# producer links; every other kept item's links are rebuilt from its listing or
# never reach a written model.
LINKS_LOST_ON_STOP = frozenset({DetailCalls.PIPELINE_LOOKUP})
# An error of ours in any read of a pipeline's run changes which step produced a
# version, so it holds the models back as a stopped lookup does. Errors of
# Google's in the other two reads are not held back.
LINKS_LOST_ON_BUG = (
    DetailCalls.PIPELINE_LOOKUP,
    DetailCalls.PIPELINE_BUILD,
    DetailCalls.PIPELINE_TASK_ARTIFACTS,
)
# Reads whose loss leaves a training job's dataset unknown, so a run that names
# it cannot be told from one that names no dataset.
DATASET_READS = (DetailCalls.TRAINING_DATASETS, DetailCalls.AUTOML_JOB_CONFIG)
# A stop of one of these keeps every later model of the region as it was.
MODEL_KEEP_CALLS = (DetailCalls.MODEL_LOOKUP, DetailCalls.ENDPOINT_LIST)
MODEL_ASPECT_READ_BATCH = 100
STORED_MODEL_LINKS_NOT_READ_TITLE = "Stored model links not read"
STORED_MODEL_LINKS_FILE_SINK = "This run has no DataHub connection to read from, because its sink does not write to DataHub, so the links DataHub already stores for models and model groups are not read. Loading the output of a `file` or `console` sink into DataHub later replaces the stored links of each model and model group with the links found in this run, and no lineage-only update is written for a model or model group this run did not write. To keep the stored links, ingest with a `datahub-rest` sink or set `datahub_api`."
STORED_MODEL_LINKS_NO_CONNECTION = "The recipe has no DataHub connection the connector can read from, so the links DataHub already stores for models and model groups are not read. Each model and model group is written with only the links found in this run, which replace the stored links, and no lineage-only update is written for a model or model group this run did not write. Set `datahub_api` in the recipe, or `rest_fallback` on the `datahub-kafka` sink."
NON_DATAHUB_SINK_TYPES = frozenset({"file", "console", "blackhole", "datahub-lite"})
LINEAGE_ONLY_WRITE_SKIPPED_TITLE = "Model links not written"
LINEAGE_ONLY_WRITE_SKIPPED = "This run found new links for a model, model group or training data, and no lineage-only update was written for them, because DataHub does not store the properties or training data they would be added to."
MODEL_OUTPUT_NO_VERSION_TITLE = "Model output names no version"
MODEL_OUTPUT_NO_VERSION = "A pipeline step's model output names a model but not a version, so the connector infers which version the step made from the version's pipeline run label, the version the model's alias points to at ingestion time, and the step's run times. When pipeline runs overlap, or the alias moves to a newer version before ingestion, a version can be linked to the wrong step or to no step. Write the versioned resource name (projects/PROJECT/locations/REGION/models/MODEL_ID@VERSION_ID) as the output's URI, or upload with Google's ModelUploadOp (2.4.0 or later)."
DATAHUB_READ_ERROR_TITLE = "DataHub could not be read"
DATAHUB_READ_ERROR = "DataHub refused the read of the links it stores for models and model groups, or has no such route at that address, and the error repeats on every run, so this region's models, model groups, deployments and evaluations are kept as they were. The token the recipe uses for DataHub (`datahub_api`, or the sink) needs read access to DataHub, and a 401 can also mean that it is missing or expired. Its server address must point at DataHub GMS, because a 404 can mean a wrong address."
CHECKPOINT_READ_ERROR = "The state the last run saved could not be read from DataHub, so this project could not be read and its earlier entities are kept. Check that DataHub is reachable at the server address the recipe uses for it (`datahub_api`, or the sink) and that its token has read access to DataHub."
REGION_DISCOVERY_FAILED = "Could not list regions, so only the listed regions (`regions`, else `region`) are read. Entity names do not carry their region, so every earlier entity of the project is kept, except experiment folders when an 'Experiment folders not kept while unreadable' warning names the project: stale-entity removal is paused for this project until discovery works again. A refusal needs aiplatform.locations.list; to skip discovery, set `discover_regions: false` and list `regions`."
LOCATIONS_SKIPPED_TITLE = "Vertex AI locations skipped"
LOCATIONS_SKIPPED = "These locations of the project are not read. `newer_regions` are Vertex AI regions the installed Google Cloud SDK (google-cloud-aiplatform) cannot read yet; `multi_regions` are multi-region locations and `unsupported` is the `global` location, which the connector does not read yet. Full coverage is planned for a later release."
GLOBAL_LOCATION = "global"
SKIPPED_NEWER_REGIONS = "newer_regions"
SKIPPED_MULTI_REGIONS = "multi_regions"
SKIPPED_UNSUPPORTED = "unsupported"
REGION_UNKNOWN_TITLE = "Configured region is not a Vertex AI location"
REGION_UNKNOWN = "A region set in `regions` (or the deprecated `region`) is not in Google's list of Vertex AI locations, so no project is read. Earlier entities are kept and not soft-deleted. Correct the region name in the recipe."
REGION_UNCHECKED_TITLE = "Configured region could not be checked"
REGION_UNCHECKED = "A region set in `regions` (or the deprecated `region`) is not one the installed Google Cloud SDK (google-cloud-aiplatform) can read, and Google's list of Vertex AI locations could not be read to tell a newer region from a misspelt one, so no project is read. Each project's earlier entities are kept, except experiment folders when an 'Experiment folders not kept while unreadable' warning names the project. Remove the region from the recipe, or grant aiplatform.locations.list so it can be checked."
REGION_UNCHECKED_AFTER_DISCOVERY = "A region set in `regions` (or the deprecated `region`) is not one the installed Google Cloud SDK (google-cloud-aiplatform) can read, and discovery could not list Google's Vertex AI locations to tell a newer region from a misspelt one, so the regions named in the context are not read. The other listed regions are. The project's earlier entities are kept, except experiment folders when an 'Experiment folders not kept while unreadable' warning names the project. Remove the region from the recipe, or grant aiplatform.locations.list so it can be checked."
REGION_UNCHECKED_AFTER_DISCOVERY_NONE_READ = "A region set in `regions` (or the deprecated `region`) is not one the installed Google Cloud SDK (google-cloud-aiplatform) can read, and discovery could not list Google's Vertex AI locations to tell a newer region from a misspelt one, so no listed region can be read and this project is not read. The project's earlier entities are kept, except experiment folders when an 'Experiment folders not kept while unreadable' warning names the project. Remove the region from the recipe, or grant aiplatform.locations.list so it can be checked."
LEGACY_RUN_EXECUTIONS_TITLE = (
    "Experiment runs from Vertex Experiment Preview read without executions"
)
LEGACY_RUN_EXECUTIONS = (
    "Experiment runs created during the Vertex Experiment Preview have no "
    "executions or logged custom jobs, so they are written without them, and "
    "nothing is kept for them."
)
UNSCOPED_KEPT_TITLE = "Pipelines and containers kept in every project"
UNSCOPED_KEPT = "A read was lost in the project named in the context, so earlier pipelines, pipeline tasks or containers of every project are kept this run: their URNs do not show their project, so their stale-entity removal pauses."
UNSCOPED_KEPT_DISCOVERED = "A read was lost in the discovered project named in the context, so earlier pipelines, pipeline tasks or containers of every project are kept this run: their URNs do not show their project, so their stale-entity removal pauses. If this repeats on every run, exclude the project with `project_id_pattern`, or restore its access."
UNSCOPED_KEPT_DATAHUB = "DataHub could not be read in the project named in the context, so earlier pipelines, pipeline tasks or containers of every project are kept this run: their URNs do not show their project, so their stale-entity removal pauses. If this repeats on every run, check that DataHub is reachable at the server address the recipe uses for it (`datahub_api`, or the sink), that the address points at DataHub GMS, and that its token has read access to DataHub."
UNSCOPED_REMOVED_TITLE = "Experiment folders not kept while unreadable"
UNSCOPED_REMOVED = "A read in the discovered project named in the context was refused, or failed in a way that repeats, so its earlier experiment folders are not kept for it this run, and stale-entity removal can soft-delete them. They come back on the first run that reads them. To stop this, exclude the project with `project_id_pattern`, or restore its access."
QUOTA_WAITS_TITLE = "Vertex AI quota waits"
QUOTA_WAITS_RATE_LIMIT_OFF = "Some Vertex AI requests hit the quota and waited one minute before one retry, at most once per call kind, project and region in a run; a later 429 there is not waited out, and that read is lost. Each one is listed in `quota_retry_waits`, and the call kinds are in the context. A retry that failed again is reported on its own. To avoid the wait, turn on `rate_limit`."
QUOTA_WAITS_RATE_LIMIT_ON = "Some Vertex AI requests hit the quota even with `rate_limit` on, and waited one minute before one retry, at most once per call kind, project and region in a run; a later 429 there is not waited out, and that read is lost. Each one is listed in `quota_retry_waits`, and the call kinds are in the context. A retry that failed again is reported on its own. To avoid the wait, lower `requests_per_min` to leave room under the quota, which other workloads in the same project and region also use."
QUOTA_WAITS_REPEATED = "Some Vertex AI requests hit the quota and waited for the next minute, with `skip_unchanged_runs` on again and again until Vertex AI answered. A read that got no answer for 10 minutes in a row is lost, and is reported on its own. Each call kind, project and region that waited is listed in `quota_retry_waits`, and the call kinds are in the context. To avoid the waits, turn on `rate_limit`, or lower `requests_per_min` if it is on."
TEMPORARY_RETRIES_TITLE = "Vertex AI retries after temporary errors"
TEMPORARY_RETRIES_MESSAGE = "Some Vertex AI requests met a server error, a timeout, a dropped connection or a failed token refresh and were tried again. They are counted by call kind, project and region, `temporary_error_retries` shows the largest counts, and the call kinds are in the context."
INCREMENTAL_LINEAGE_IGNORED_TITLE = "Incremental lineage has no effect"
INCREMENTAL_LINEAGE_IGNORED = "`incremental_lineage` has no effect for Vertex AI, because pipeline task lineage is always added. You can remove it from the recipe."
WINDOW_SWITCH_IGNORED_TITLE = "Incremental reads need stateful ingestion"
WINDOW_SWITCH_IGNORED = "The settings named in the context have no effect without stateful ingestion, so every ingestion reads all pipeline runs and jobs. Turn on stateful ingestion to use them, or remove them from the recipe."
INCREMENTAL_READS_NO_CONNECTION_TITLE = "Incremental reads need a DataHub connection"
INCREMENTAL_READS_NO_CONNECTION = "The connector has no DataHub connection, so it cannot read the model links that DataHub already stores, and skipping unchanged runs could remove some of them. So this ingestion reads all pipeline runs and jobs, as with `skip_unchanged_runs` off. To make the setting work, add `datahub_api` to the recipe."
STATE_UNPARSEABLE_TITLE = "Saved state could not be parsed"
STATE_UNPARSEABLE = "The state the last run saved does not match the format this version reads, so this run treats it as no saved state and saves new state in its place. In each project and region it reads the pipeline runs that changed, and the custom training jobs that were created, in the last `initial_lookback_days` days. To read older ones, run once with `skip_unchanged_runs` set to false."
LAST_WINDOW_READ_AGAIN_TITLE = "Last ingestion is read again"
LAST_WINDOW_READ_AGAIN = "DataHub did not take all records of the last ingestion, or its result could not be read. So this ingestion starts further back than usual and reads recent pipeline runs and custom training jobs again. If this entry shows on every ingestion, look for sink failures in the last reports, and check that ingestion results are stored in DataHub."
RECORDS_GIVEN_UP_TITLE = "Records may be missing from DataHub"
RECORDS_GIVEN_UP = "DataHub did not take all records of earlier ingestions, and this ingestion no longer tries again for the time named in the context. Pipeline runs that changed and custom training jobs that were created in that time may be missing or incomplete in DataHub. Find the cause in the sink failures of the last ingestion reports. After you fix it, run one ingestion with `skip_unchanged_runs` set to false to add them."
OLDER_RUNS_NOT_READ_TITLE = "Older pipeline runs and custom training jobs skipped"
OLDER_RUNS_NOT_READ = "This ingestion reads only the pipeline runs that are still in progress or changed since the last ingestion, and the custom training jobs that were created since then, because `skip_unchanged_runs` is on. Where no progress is saved yet, it reads the last `initial_lookback_days` days, or everything if an ingestion with `skip_unchanged_runs` off did not finish there. All other runs and jobs are skipped, so DataHub keeps what it already stores for them, and warnings about them are not repeated even if the cause is still there. To read them again, run one ingestion with `skip_unchanged_runs: false`."
SETTINGS_CHANGED_TITLE = (
    "Older pipeline runs and custom training jobs skipped after a settings change"
)
SETTINGS_CHANGED = "The settings named in the context changed since the last ingestion, so this ingestion started again in every project and region. It read at least the pipeline runs that changed and the custom training jobs that were created in the last `initial_lookback_days` days, the runs still in progress, and the newest run of each older pipeline. Older runs and custom training jobs can be skipped. For those that are skipped, DataHub keeps what the old settings wrote, and what the old settings left out is still missing. To read everything with the new settings, run one ingestion with `skip_unchanged_runs: false`."
RUN_NOT_READ_AGAIN_TITLE = "Pipeline run is not read again on its own"
RUN_NOT_READ_AGAIN = "This pipeline run could not be read in full, and the error repeats, so later ingestions skip the run unless it changes in Vertex AI. After you fix the cause, run one ingestion with `skip_unchanged_runs` set to false to read it again."
LINKS_NOT_ADDED_LATER_TITLE = "Links of pipeline task runs are not added later"
LINKS_NOT_ADDED_LATER = "Reading or writing the model, dataset or training job links of pipeline task runs failed, and the error repeats. Later ingestions skip the runs read in this one unless they change in Vertex AI, so those links stay missing after the cause is fixed. After you fix it, or upgrade if it is an error in the connector, run one ingestion with `skip_unchanged_runs` set to false to add them."
PIPELINES_NOT_CHECKED_TITLE = "Deleted pipelines could not be checked"
PIPELINES_NOT_CHECKED = "This ingestion looked for deleted pipelines, but the pipeline runs of the region named in the context could not be read, or none of them names its pipeline. So each earlier pipeline that may still have a run there is kept, with its tasks and its folder. The next ingestion checks again. If this warning comes back with an error in the context, fix that error."
UNEXPECTED_ERROR_TITLE = "Unexpected error while reading Vertex AI"
UNEXPECTED_ERROR = "This looks like an error in the connector, not one from Google Cloud. Earlier entities are kept, because the error says nothing about what Vertex AI holds. Report it to DataHub with this entry and the ingestion log run with debug logging."
UNEXPECTED_DETAIL_ERROR = "This looks like an error in the connector, not one from Google Cloud, so this detail was skipped. What depends on it is written without it, or kept as it was when it cannot be written without it. Report it to DataHub with this entry and the ingestion log run with debug logging."
EVALUATIONS_KEPT_PROJECT_WIDE = "Earlier model evaluations in this project are kept until this model's evaluation list can be read, and evaluations deleted from other models are removed once it reads again. Evaluation names carry only the evaluation id, so they cannot be tied to one model."
PIPELINE_LIST_LOST_JOBS = "Pipeline-backed custom jobs of pipeline runs that were not read get no job record in this run; their job records from earlier runs are kept."
TRAINING_JOBS_LEFT_OUT_TITLE = "Training jobs left out by the limit"
TRAINING_JOBS_LEFT_OUT = "Vertex AI has more training jobs than `max_training_jobs_per_type` allows, so some were not read. To read them, raise the limit (up to 10,000), or set it to `null` for no limit."
TRAINING_JOBS_SKIPPED_LATER = " The next ingestion then reads the jobs of the last `initial_lookback_days` days. For older ones, run one ingestion with `skip_unchanged_runs: false`."
TRAINING_JOBS_LIMIT_FIRST = " Do this before you turn on `skip_unchanged_runs`, because ingestions with it on skip these jobs."
BACKING_JOBS_SKIPPED_TITLE = "Pipeline-backed jobs skipped"
BACKING_JOBS_SKIPPED = "Pipeline-backed custom jobs were skipped because their pipeline runs were not read in this ingestion (the run was deleted, was not updated since the last ingestion, or could not be read), or because their run was read but has no task run for them. These jobs get no job record in this run."
BACKING_JOBS_NOT_LINKED_TITLE = "Pipeline-backed jobs not linked"
BACKING_JOBS_NOT_LINKED = "Linking pipeline-backed custom jobs to their task runs failed in a region whose training job listing had already failed, so the jobs held from that listing get no job record in this run."
MODEL_STEP_SKIPPED_TITLE = "Model step skipped"
MODEL_STEP_HELD_BACK_BY_BUG = "This looks like an error in the connector, not one from Google Cloud, and it held this region's models back, so the model step was skipped in this region. Its earlier entities are kept and not soft-deleted. Report it to DataHub with this entry and the ingestion log run with debug logging."
MODEL_LINKS_NOT_WRITTEN_TITLE = "Pipeline task run links not fully written"
MODEL_LINKS_NOT_WRITTEN = "This looks like an error in the connector, not one from Google Cloud, so the model, dataset and producer links of the pipeline task runs, pipeline runs and experiment executions of this region that were not written yet were skipped. They keep the links they had; the ones already written are kept. Report it to DataHub with this entry and the ingestion log run with debug logging."
# The count is in pipeline_task_details_without_step; the context keeps only a sample.
UNMATCHED_DETAILS_TITLE = "Pipeline task details match no step"
UNMATCHED_DETAILS = "Some task details of a pipeline run match no step of its pipeline spec, so they get no task run."
EXTRA_ROOT_DETAILS_TITLE = "Pipeline task details at the root were skipped"
EXTRA_ROOT_DETAILS = "A pipeline run has more than one task detail at the root. Only the detail named after the run, if any, is used as its root; the others, and the details under them, get no task run and no task lineage."
# The sample size of both warnings above.
UNMATCHED_SAMPLE_SIZE = 10

# Pending task lineage links: about 48 MB is held at the flush threshold.
LINEAGE_FLUSH_PENDING_LINKS = 200_000
# Links per add patch: about 391 KB per 1,000 links bounds the message size.
LINEAGE_MAX_LINKS_PER_PATCH = 1_000

# The switch that turns each read off, named when a read is lost for good.
READ_SWITCHES: Dict[str, str] = {
    ResourceReads.TRAINING_JOBS: "include_training_jobs",
    ResourceReads.EXPERIMENTS: "include_experiments",
    ResourceReads.PIPELINES: "include_pipelines",
    ResourceReads.MODELS: "include_models",
}


class ResourceKinds:
    """The kind segment of an entity name: `{project}.{kind}.{id}`."""

    MODEL_GROUP = "model_group"
    MODEL = "model"
    ENDPOINT = "endpoint"
    DATASET = "dataset"
    JOB = "job"
    EXPERIMENT = "experiment"
    EXPERIMENT_RUN = "experiment_run"
    EXECUTION = "execution"
    PIPELINE_RUN = "pipeline_run"
    PIPELINE_TASK_RUN = "pipeline_task_run"
    MODEL_EVALUATION = "model_evaluation"


# The kind of a pipeline run or task run URN, taken right after the project ID (an
# optional domain, then no dots), so another source's link that only contains the
# kind does not match.
PIPELINE_RUN_URN = re.compile(
    r"^urn:li:dataProcessInstance:(?:[A-Za-z0-9.-]+:)?[A-Za-z0-9-]+\."
    rf"(?P<kind>{ResourceKinds.PIPELINE_TASK_RUN}|{ResourceKinds.PIPELINE_RUN})\."
)


class PipelineSpecKeys:
    """Keys of the compiled pipeline spec that the step tree reads."""

    ROOT = "root"
    DAG = "dag"
    TASKS = "tasks"
    COMPONENTS = "components"
    COMPONENT_REF = "componentRef"
    NAME = "name"
    DEPENDENT_TASKS = "dependentTasks"
    TASK_INFO = "taskInfo"
    PARAMETER_ITERATOR = "parameterIterator"
    ARTIFACT_ITERATOR = "artifactIterator"


# Type for external data platforms referenced in Vertex AI lineage
ExternalPlatform = Literal["gcs", "bigquery", "s3", "abs", "snowflake"]


class ExternalPlatforms:
    """
    Constants for external data platforms that may be referenced in Vertex AI lineage.
    Used for platform_instance_map configuration.

    Supported Platforms:
    - GCS: Google Cloud Storage (gs:// URIs)
    - BIGQUERY: BigQuery tables (bq:// or projects/.../datasets/.../tables/... URIs)
    - S3: Amazon S3 (s3://, s3a:// URIs)
    - AZURE_BLOB_STORAGE: Azure Blob Storage (wasbs://, abfss:// URIs)
    - SNOWFLAKE: Snowflake tables (snowflake:// URIs or table references)
    """

    GCS: ExternalPlatform = "gcs"
    BIGQUERY: ExternalPlatform = "bigquery"
    S3: ExternalPlatform = "s3"
    AZURE_BLOB_STORAGE: ExternalPlatform = "abs"
    SNOWFLAKE: ExternalPlatform = "snowflake"


# Type for resource category folder names
ResourceCategoryType = Literal[
    "Models",
    "Training Jobs",
    "Datasets",
    "Endpoints",
    "Pipelines",
    "Experiments",
    "Evaluations",
]


class ResourceCategory:
    """Container categories for organizing Vertex AI resources."""

    MODELS: ResourceCategoryType = "Models"
    TRAINING_JOBS: ResourceCategoryType = "Training Jobs"
    DATASETS: ResourceCategoryType = "Datasets"
    ENDPOINTS: ResourceCategoryType = "Endpoints"
    PIPELINES: ResourceCategoryType = "Pipelines"
    EXPERIMENTS: ResourceCategoryType = "Experiments"
    EVALUATIONS: ResourceCategoryType = "Evaluations"

    @classmethod
    def all(cls) -> List[ResourceCategoryType]:
        return [
            cls.MODELS,
            cls.TRAINING_JOBS,
            cls.DATASETS,
            cls.ENDPOINTS,
            cls.PIPELINES,
            cls.EXPERIMENTS,
            cls.EVALUATIONS,
        ]


class MLMetadataSchemas:
    # Artifact schemas
    DATASET = "system.Dataset"
    MODEL = "system.Model"
    ARTIFACT = "system.Artifact"
    METRICS = "system.Metrics"

    # Execution schemas
    CONTAINER_EXECUTION = "system.ContainerExecution"
    RUN = "system.Run"
    CUSTOM_JOB = "system.CustomJob"

    # Context schemas
    EXPERIMENT = "system.Experiment"
    PIPELINE_RUN = "system.PipelineRun"


class MLMetadataEventTypes:
    INPUT = "INPUT"
    OUTPUT = "OUTPUT"
    DECLARED_INPUT = "DECLARED_INPUT"
    DECLARED_OUTPUT = "DECLARED_OUTPUT"


class HyperparameterPatterns:
    # Heuristic lists derived from common ML framework naming conventions
    # (scikit-learn, Keras/TensorFlow, PyTorch, XGBoost). No single authoritative
    # source; extend as needed for frameworks not covered here.
    EXACT_MATCHES: Set[str] = {
        "learning_rate",
        "lr",
        "batch_size",
        "epochs",
        "num_epochs",
        "optimizer",
        "dropout",
        "dropout_rate",
        "num_layers",
        "hidden_units",
        "hidden_size",
        "num_hidden_layers",
        "max_depth",
        "min_samples_split",
        "min_samples_leaf",
        "n_estimators",
        "alpha",
        "beta",
        "gamma",
        "momentum",
        "weight_decay",
        "l1_ratio",
        "l2_ratio",
        "regularization",
        "max_iter",
        "max_iterations",
        "tolerance",
        "tol",
    }

    PREFIXES: Set[str] = {
        "param_",
        "hp_",
    }

    @classmethod
    def is_hyperparam(cls, key: str) -> bool:
        key_lower = key.lower()
        if key_lower in cls.EXACT_MATCHES:
            return True
        return any(key_lower.startswith(prefix) for prefix in cls.PREFIXES)


class MetricPatterns:
    # Heuristic lists derived from common ML framework naming conventions
    # (scikit-learn, Keras/TensorFlow, PyTorch, XGBoost). No single authoritative
    # source; extend as needed for frameworks not covered here.
    EXACT_MATCHES: Set[str] = {
        # Classification
        "accuracy",
        "precision",
        "recall",
        "f1",
        "f1_score",
        "auc",
        "roc_auc",
        "pr_auc",
        "log_loss",
        "binary_crossentropy",
        "categorical_crossentropy",
        # Regression
        "mse",
        "rmse",
        "mae",
        "mape",
        "r2",
        "r2_score",
        "mean_squared_error",
        "mean_absolute_error",
        "root_mean_squared_error",
        # Training/validation
        "loss",
        "val_loss",
        "train_loss",
        "val_accuracy",
        "train_accuracy",
        "validation_accuracy",
        "training_accuracy",
        "val_precision",
        "train_precision",
        "val_recall",
        "train_recall",
        "val_f1",
        "train_f1",
        "val_auc",
        "train_auc",
    }

    SUFFIXES: Set[str] = {
        "_score",
        "_metric",
        "_loss",
        "_accuracy",
        "_error",
        "_auc",
        "_precision",
        "_recall",
        "_f1",
    }

    PREFIXES: Set[str] = {
        "metric_",
        "eval_",
        "evaluation_",
        "test_",
        "valid_",
        "val_",
        "train_",
        "training_",
    }

    @classmethod
    def is_metric(cls, key: str) -> bool:
        key_lower = key.lower()
        if key_lower in cls.EXACT_MATCHES:
            return True
        if any(key_lower.endswith(suffix) for suffix in cls.SUFFIXES):
            return True
        return any(key_lower.startswith(prefix) for prefix in cls.PREFIXES)


class URIPatterns:
    """
    URI patterns for data sources referenced in Vertex AI.

    Supported URI Formats:
    - GCS: gs://bucket/path
    - BigQuery: bq://project.dataset.table or projects/.../datasets/.../tables/...
    - S3: s3://bucket/key or s3a://bucket/key
    - Azure Blob: wasbs://container@account.blob.core.windows.net/path
    - Azure Data Lake: abfss://container@account.dfs.core.windows.net/path
    - Snowflake: snowflake://account/database/schema/table
    """

    # Cloud storage prefixes
    GCS_PREFIX = "gs://"
    S3_PREFIX = "s3://"
    S3A_PREFIX = "s3a://"
    S3N_PREFIX = "s3n://"
    AZURE_WASB_PREFIX = "wasbs://"
    AZURE_ABFS_PREFIX = "abfss://"

    # Grouped prefixes for multi-scheme platforms
    S3_PREFIXES = (S3_PREFIX, S3A_PREFIX, S3N_PREFIX)
    ABS_PREFIXES = (AZURE_WASB_PREFIX, AZURE_ABFS_PREFIX)

    # Data warehouse prefixes
    BQ_PREFIX = "bq://"
    SNOWFLAKE_PREFIX = "snowflake://"

    # Schemes that dataset_urns_from_artifact_uri turns into dataset URNs
    EXTERNAL_PREFIXES = (
        (GCS_PREFIX, BQ_PREFIX, SNOWFLAKE_PREFIX) + S3_PREFIXES + ABS_PREFIXES
    )

    # Path patterns for full URIs
    DATASET_PATH_PATTERN = "/datasets/"
    TABLE_PATH_PATTERN = "/tables/"

    # Resource path components (used in URI parsing)
    PROJECTS_PREFIX = "projects/"
    PROJECTS_COMPONENT = "projects"
    DATASETS_COMPONENT = "datasets"
    TABLES_COMPONENT = "tables"

    # URI direction classifications
    CLASSIFICATION_INPUT = "input"
    CLASSIFICATION_OUTPUT = "output"

    @classmethod
    def looks_like_uri(cls, s: str) -> bool:
        """Check if string looks like a supported URI pattern."""
        return (
            s.startswith(cls.GCS_PREFIX)
            or s.startswith(cls.BQ_PREFIX)
            or s.startswith(cls.S3_PREFIX)
            or s.startswith(cls.S3A_PREFIX)
            or s.startswith(cls.AZURE_WASB_PREFIX)
            or s.startswith(cls.AZURE_ABFS_PREFIX)
            or s.startswith(cls.SNOWFLAKE_PREFIX)
            or cls.DATASET_PATH_PATTERN in s
        )

    @classmethod
    def is_input_like(cls, key_path: str) -> bool:
        key_lower = key_path.lower()
        return any(
            tok in key_lower
            for tok in ["input", "source", "training_data", "train_data"]
        )

    @classmethod
    def is_output_like(cls, key_path: str) -> bool:
        key_lower = key_path.lower()
        return any(
            tok in key_lower
            for tok in ["output", "destination", "sink", "model", "artifact"]
        )


class MLMetadataDefaults:
    DEFAULT_METADATA_STORE = "default"
    DEFAULT_PAGE_SIZE = 100
    MAX_PAGE_SIZE = 100  # API limitation
    MAX_EXECUTION_SEARCH_RESULTS = 500
    METADATA_STORE_PATH_TEMPLATE = (
        "projects/{project_id}/locations/{region}/metadataStores/{metadata_store}"
    )


class IngestionLimits:
    """Safety limits for ingestion to prevent resource exhaustion."""

    # Per-resource-type limits
    DEFAULT_MAX_MODELS = 10000
    DEFAULT_MAX_TRAINING_JOBS_PER_TYPE = 1000
    DEFAULT_MAX_EXPERIMENTS = 1000
    DEFAULT_MAX_RUNS_PER_EXPERIMENT = 100
    DEFAULT_MAX_EVALUATIONS_PER_MODEL = 10

    # Absolute maximum values (hard caps)
    ABSOLUTE_MAX_MODELS = 50000
    ABSOLUTE_MAX_TRAINING_JOBS_PER_TYPE = 10000
    ABSOLUTE_MAX_EXPERIMENTS = 10000
    ABSOLUTE_MAX_RUNS_PER_EXPERIMENT = 1000
    ABSOLUTE_MAX_EVALUATIONS_PER_MODEL = 100


# Duration formatting constants
class DurationUnit:
    """Time duration unit suffixes for formatted output."""

    DAYS = "d"
    HOURS = "h"
    MINUTES = "m"
    SECONDS = "s"
    MILLISECONDS = "ms"


# Label formatting constants
class LabelFormat:
    """Constants for formatting labels and metadata."""

    KEY_VALUE_SEPARATOR = ":"
    ITEM_SEPARATOR = ","


# External URL constants
class ExternalURLs:
    """URL templates for Vertex AI Console links."""

    # Base URL for all Vertex AI console pages
    BASE_URL = "https://console.cloud.google.com/vertex-ai"

    # URL path templates (use .format() to populate placeholders)
    MODEL = "/models/locations/{region}/models/{model_name}?project={project_id}"
    MODEL_VERSION = "/models/locations/{region}/models/{model_name}/versions/{version_id}?project={project_id}"
    TRAINING_JOB = "/training/training-pipelines?trainingPipelineId={job_name}?project={project_id}"
    EXPERIMENT = "/experiments/locations/{region}/experiments/{experiment_name}/runs?project={project_id}"
    EXPERIMENT_RUN = "/experiments/locations/{region}/experiments/{experiment_name}/runs/{run_name}/charts?project={project_id}"
    EXPERIMENT_ARTIFACTS = "/experiments/locations/{region}/experiments/{experiment_name}/runs/{run_name}/artifacts?project={project_id}"
    PIPELINE = "/pipelines/locations/{region}/runs/{pipeline_name}?project={project_id}"


# ML Model type constants
class MLModelType:
    """Constants for ML model type classifications."""

    ML_MODEL = "ML Model"


class TrainingJobTypes:
    """Vertex AI training job class names."""

    CUSTOM_JOB = "CustomJob"
    CUSTOM_TRAINING_JOB = "CustomTrainingJob"
    CUSTOM_CONTAINER_TRAINING_JOB = "CustomContainerTrainingJob"
    CUSTOM_PYTHON_PACKAGE_TRAINING_JOB = "CustomPythonPackageTrainingJob"
    AUTOML_TABULAR_TRAINING_JOB = "AutoMLTabularTrainingJob"
    AUTOML_TEXT_TRAINING_JOB = "AutoMLTextTrainingJob"
    AUTOML_IMAGE_TRAINING_JOB = "AutoMLImageTrainingJob"
    AUTOML_VIDEO_TRAINING_JOB = "AutoMLVideoTrainingJob"
    AUTOML_FORECASTING_TRAINING_JOB = "AutoMLForecastingTrainingJob"

    @classmethod
    def all(cls) -> List[str]:
        """Return all training job type names."""
        return [
            cls.CUSTOM_JOB,
            cls.CUSTOM_TRAINING_JOB,
            cls.CUSTOM_CONTAINER_TRAINING_JOB,
            cls.CUSTOM_PYTHON_PACKAGE_TRAINING_JOB,
            cls.AUTOML_TABULAR_TRAINING_JOB,
            cls.AUTOML_TEXT_TRAINING_JOB,
            cls.AUTOML_IMAGE_TRAINING_JOB,
            cls.AUTOML_VIDEO_TRAINING_JOB,
            cls.AUTOML_FORECASTING_TRAINING_JOB,
        ]


class DatasetTypes:
    """Vertex AI dataset class names."""

    TEXT_DATASET = "TextDataset"
    TABULAR_DATASET = "TabularDataset"
    IMAGE_DATASET = "ImageDataset"
    TIME_SERIES_DATASET = "TimeSeriesDataset"
    VIDEO_DATASET = "VideoDataset"

    @classmethod
    def all(cls) -> List[str]:
        """Return all dataset type names."""
        return [
            cls.TEXT_DATASET,
            cls.TABULAR_DATASET,
            cls.IMAGE_DATASET,
            cls.TIME_SERIES_DATASET,
            cls.VIDEO_DATASET,
        ]
