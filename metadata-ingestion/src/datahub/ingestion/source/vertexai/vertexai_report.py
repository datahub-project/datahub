import threading
from dataclasses import dataclass, field
from typing import Dict, List

from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.stats_collections import TopKDict, int_top_k_dict

# Phase 1 reads run in worker threads, so counters shared with them take a lock.
_COUNTER_LOCK = threading.Lock()


@dataclass
class VertexAISourceReport(StaleEntityRemovalSourceReport):
    """Report of a Vertex AI ingestion.

    Each Vertex AI model or dataset reference that a task run's or an experiment
    execution's artifacts name adds to exactly one of the reference counters below.
    The exceptions are in the connector docs, "Pipeline task run model links". The
    other counters count per task run, pipeline run or model version.

    model_links_producer_task_run: model references linked as an output of the task
        run, because the task run is the producer picked for that model version.
    model_links_producer_pipeline_run: model versions whose producer is their
        pipeline run, because no single task run can be named. One per version,
        counted when the model step writes the version, whether or not the pipeline
        run's output is written.
    model_links_user: model references linked as an input of the task run or
        experiment execution. A typed output of a task run that is not the picked
        producer of the version is a use too, and so is the output of an importer
        step.
    model_links_experiment_output: model references in an experiment execution's
        outputs, pinned to a version this ingestion wrote, linked as an output of
        the execution. The execution is never the version's source run.
    model_refs_experiment_output_unpinned: references without a version ID, so an
        alias, `default` or a bare model, in an experiment execution's outputs. They
        link nothing.
    model_refs_not_written_this_run: model references that link nothing because no
        version written by the model step of the project and region being read
        matches them: another project or region, or a model or version that was not
        read (except a model whose version list Google refuses or cannot find, see
        model_refs_version_list_lost), was filtered out or was deleted. It also
        counts every model reference of a task run or experiment execution that kept
        its stored links this run, because the model step was held back, or lost to
        a temporary or project-wide error or to an error that is not Google's, or
        because the run references a model that step kept as it was after such an
        error, or one that a listing wrote and a later listing of it could not read,
        or a Vertex AI dataset that the training read did not write: one a
        kept training job used, or any dataset of a region whose dataset list or
        training job list was lost to a temporary error or to an error that is not
        Google's, or where an AutoML job's config could not be parsed.
    external_dataset_refs_not_written_this_run: links to datasets outside Vertex AI
        (Cloud Storage, BigQuery and the other platforms) of a task run or
        experiment execution that kept its stored links this run, for the causes
        model_refs_not_written_this_run lists. One per dataset on each side.
    model_refs_version_list_lost: model references to a model whose version read
        failed in this ingestion with an error of Google's that is not temporary (a
        refusal, a not-found answer or another lasting kind, also when a stop on the
        read skipped it). Counted when the task run is written without the link. A run that keeps
        its stored links for another reason counts every model reference, these
        too, in model_refs_not_written_this_run.
    model_refs_alias_not_held: references without a version ID, so an alias or the
        default version, to a model this ingestion wrote, where no written version
        of it holds that alias. An untyped output of a step that is neither an importer
        nor a wrapper is counted under model_refs_untyped_output_unresolved instead;
        an importer's output is counted here.
    model_refs_alias_newer_than_step: references without a version ID, so an alias,
        `default` or a bare model, that would link as a use of a written version
        created at or after the step started (for an experiment execution, at or
        after the execution was created), or with no creation or start time known.
        No link is written: Vertex AI keeps no history of where an alias pointed, so
        the version the step used cannot be told.
    model_refs_typed_output_unresolved: model references in a typed google.VertexModel
        output of a step that is not the producer picked for the version, where the
        version has no creation time, the step has no start time, or the version was
        created at or after the step started. No link is written: the step may have
        made the version rather than used it.
    model_refs_untyped_output_unresolved: model references in an output that is not
        typed google.VertexModel, of a step that is neither an importer nor a
        wrapper, that link nothing although a version of that model was written:
        the version has no creation time, or the step has no start time, or the
        version was created at or after the step started and the step is not the
        producer picked for it; or the reference has an alias, or no version, that
        no written version holds. An untyped output of a version created before the
        step started links as an input of the step (model_links_user); one of a
        version the step is the picked producer of links as an output
        (model_links_producer_task_run).
    model_producer_run_not_read: with include_pipelines on, written versions with no
        training job whose producer label names a pipeline run this ingestion did
        not read, so no producer is linked.
    model_producer_ambiguous: written versions with no training job, no producer
        label and several task runs that could have produced them, so no producer
        is linked.
    model_producer_stored_step_dropped: of those, versions whose stored source run
        is one of those task runs, so it is no longer named as their source run.
    pipeline_tasks_model_output_without_version: pipeline tasks, counted once per
        project and region, with a model output that names a model but not a
        version in the newest pipeline run where the task ended with a model
        output. A "Model output names no version" info entry lists a sample.
    vertex_dataset_refs_linked: Vertex AI dataset references from the artifacts of a
        pipeline task or experiment execution that became links to a dataset written
        for the project and region being read.
    vertex_dataset_refs_not_written_this_run: Vertex AI dataset references that link
        nothing because no dataset of the project and region being read was
        written for them: another project or region, or a dataset that was not read
        or was filtered out. It also counts every dataset reference of a task run or
        experiment execution that kept its stored links this run, for the reasons
        under model_refs_not_written_this_run.
    artifact_refs_not_a_model: task run references to a Vertex AI resource that is
        neither a model nor a dataset, such as an endpoint. An experiment
        execution's are not counted.
    artifact_refs_unparseable: task run references that are neither a Vertex AI
        resource name nor an external dataset path. An experiment execution's are
        not counted.
    model_versions_without_producer: with include_pipelines on, written versions with
        no training job, no producer label and no task run that could have
        produced them, for which DataHub shows no maker either.
    model_producer_may_be_wrong: versions for which DataHub shows one step, while
        another step fits as well or better. The next ingestion compares the steps. A
        version that stays in this count for days needs one ingestion with
        skip_unchanged_runs off.
    model_producer_timed_pick_not_confirmed: written versions, older than the runs
        this ingestion read, for which DataHub shows no step and one step it read fits.
        Another step may fit as well, so none is linked. One ingestion with
        skip_unchanged_runs off reads every run and can tell.
    model_links_task_runs_held: task runs and experiment executions held until the
        model step finished. Each is written with its links after that step, or
        after phase 1 when no model step runs (models and evaluations both off);
        written without model edges when the model list was lost to a lasting
        error of Google's; or kept as
        stored (its input and output stay) for the reasons under
        model_refs_not_written_this_run, or after a connector error in the writing
        of the region (the warning "Pipeline task run links not fully written").
        Its references not yet counted when the error happened are not counted. A
        task run still held when an error
        that is not Google's ends the read of the project keeps what it had stored,
        and its model and Vertex AI dataset references are not counted; the entry
        for the project reports it.
    model_links_task_runs_held_peak: the most task runs and experiment executions
        held at once in any one project and region.
    model_links_task_runs_dropped: held task runs and experiment executions an error
        left unwritten, in the writing of a region (named in the warning "Pipeline
        task run links not fully written") or before it (named in the entry for the
        project). Each keeps what it had stored.
    """

    urns_carried_forward: int = 0
    items_kept_after_stop: int = 0
    pipeline_task_details_without_step: int = 0
    pipeline_task_details_extra_roots: int = 0
    runs_skipped_without_time: int = 0
    pipeline_nested_steps_written: int = 0
    pipeline_loop_passes: int = 0
    pipeline_task_runs_skipped_not_started: int = 0
    backing_jobs_linked: int = 0
    backing_jobs_skipped_run_not_read: int = 0
    backing_jobs_skipped_task_not_found: int = 0
    # Listed by an earlier ingestion too, and still without a task run to link to.
    backing_jobs_relisted: int = 0
    pipelines_checked_by_name: int = 0
    pipeline_lists_after_missing_run: int = 0
    training_jobs_skipped_by_cap: int = 0
    pipeline_lineage_patches_sent: int = 0
    pipeline_lineage_links_sent: int = 0
    model_links_producer_task_run: int = 0
    model_links_producer_pipeline_run: int = 0
    model_links_user: int = 0
    model_refs_not_written_this_run: int = 0
    model_refs_version_list_lost: int = 0
    model_refs_alias_not_held: int = 0
    model_refs_alias_newer_than_step: int = 0
    model_refs_untyped_output_unresolved: int = 0
    model_refs_typed_output_unresolved: int = 0
    model_links_experiment_output: int = 0
    model_refs_experiment_output_unpinned: int = 0
    external_dataset_refs_not_written_this_run: int = 0
    model_producer_run_not_read: int = 0
    model_producer_ambiguous: int = 0
    model_producer_stored_step_dropped: int = 0
    pipeline_tasks_model_output_without_version: int = 0
    vertex_dataset_refs_linked: int = 0
    vertex_dataset_refs_not_written_this_run: int = 0
    artifact_refs_not_a_model: int = 0
    artifact_refs_unparseable: int = 0
    model_versions_without_producer: int = 0
    model_producer_may_be_wrong: int = 0
    model_producer_timed_pick_not_confirmed: int = 0
    model_links_task_runs_held: int = 0
    model_links_task_runs_held_peak: int = 0
    model_links_task_runs_dropped: int = 0
    # Lineage-only updates not written: DataHub stores nothing to add them to, or
    # there is no connection to read it with.
    lineage_only_writes_skipped: int = 0
    # Each call kind, project and region that waited out a 429, once or, with
    # skip_unchanged_runs, repeatedly, named as the report's contexts name them.
    quota_retry_waits: List[str] = field(default_factory=list)
    # Retries after a temporary error, named the same way.
    temporary_error_retries: TopKDict[str, int] = field(default_factory=int_top_k_dict)
    # Every lost read by project, in full: warnings and failures keep only samples.
    lost_reads: Dict[str, List[str]] = field(default_factory=dict)

    def report_urns_carried_forward(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.urns_carried_forward += count

    def report_item_kept_after_stop(self) -> None:
        with _COUNTER_LOCK:
            self.items_kept_after_stop += 1

    def report_pipeline_task_details_without_step(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.pipeline_task_details_without_step += count

    def report_pipeline_task_details_extra_roots(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.pipeline_task_details_extra_roots += count

    def report_run_skipped_without_time(self) -> None:
        with _COUNTER_LOCK:
            self.runs_skipped_without_time += 1

    def report_pipeline_nested_step_written(self) -> None:
        with _COUNTER_LOCK:
            self.pipeline_nested_steps_written += 1

    def report_pipeline_loop_passes(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.pipeline_loop_passes += count

    def report_pipeline_task_runs_skipped_not_started(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.pipeline_task_runs_skipped_not_started += count

    def report_backing_job_linked(self) -> None:
        with _COUNTER_LOCK:
            self.backing_jobs_linked += 1

    def report_backing_job_skipped_run_not_read(self) -> None:
        with _COUNTER_LOCK:
            self.backing_jobs_skipped_run_not_read += 1

    def report_backing_job_skipped_task_not_found(self) -> None:
        with _COUNTER_LOCK:
            self.backing_jobs_skipped_task_not_found += 1

    def report_backing_job_relisted(self) -> None:
        with _COUNTER_LOCK:
            self.backing_jobs_relisted += 1

    def report_pipeline_checked_by_name(self) -> None:
        with _COUNTER_LOCK:
            self.pipelines_checked_by_name += 1

    def report_pipeline_list_after_missing_run(self) -> None:
        with _COUNTER_LOCK:
            self.pipeline_lists_after_missing_run += 1

    def report_training_jobs_skipped_by_cap(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.training_jobs_skipped_by_cap += count

    def report_pipeline_lineage_sent(self, patches: int, links: int) -> None:
        with _COUNTER_LOCK:
            self.pipeline_lineage_patches_sent += patches
            self.pipeline_lineage_links_sent += links

    def report_model_links_producer_task_run(self) -> None:
        with _COUNTER_LOCK:
            self.model_links_producer_task_run += 1

    def report_model_links_producer_pipeline_run(self) -> None:
        with _COUNTER_LOCK:
            self.model_links_producer_pipeline_run += 1

    def report_model_links_user(self) -> None:
        with _COUNTER_LOCK:
            self.model_links_user += 1

    def report_model_refs_not_written_this_run(self) -> None:
        with _COUNTER_LOCK:
            self.model_refs_not_written_this_run += 1

    def report_model_refs_version_list_lost(self) -> None:
        with _COUNTER_LOCK:
            self.model_refs_version_list_lost += 1

    def report_model_refs_alias_not_held(self) -> None:
        with _COUNTER_LOCK:
            self.model_refs_alias_not_held += 1

    def report_model_refs_alias_newer_than_step(self) -> None:
        with _COUNTER_LOCK:
            self.model_refs_alias_newer_than_step += 1

    def report_model_refs_untyped_output_unresolved(self) -> None:
        with _COUNTER_LOCK:
            self.model_refs_untyped_output_unresolved += 1

    def report_model_refs_typed_output_unresolved(self) -> None:
        with _COUNTER_LOCK:
            self.model_refs_typed_output_unresolved += 1

    def report_model_links_experiment_output(self) -> None:
        with _COUNTER_LOCK:
            self.model_links_experiment_output += 1

    def report_model_refs_experiment_output_unpinned(self) -> None:
        with _COUNTER_LOCK:
            self.model_refs_experiment_output_unpinned += 1

    def report_external_dataset_refs_not_written_this_run(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.external_dataset_refs_not_written_this_run += count

    def report_model_producer_run_not_read(self) -> None:
        with _COUNTER_LOCK:
            self.model_producer_run_not_read += 1

    def report_model_producer_ambiguous(self) -> None:
        with _COUNTER_LOCK:
            self.model_producer_ambiguous += 1

    def report_pipeline_tasks_model_output_without_version(self) -> None:
        with _COUNTER_LOCK:
            self.pipeline_tasks_model_output_without_version += 1

    def report_model_producer_stored_step_dropped(self) -> None:
        with _COUNTER_LOCK:
            self.model_producer_stored_step_dropped += 1

    def report_vertex_dataset_refs_linked(self) -> None:
        with _COUNTER_LOCK:
            self.vertex_dataset_refs_linked += 1

    def report_vertex_dataset_refs_not_written_this_run(self) -> None:
        with _COUNTER_LOCK:
            self.vertex_dataset_refs_not_written_this_run += 1

    def report_artifact_refs_not_a_model(self) -> None:
        with _COUNTER_LOCK:
            self.artifact_refs_not_a_model += 1

    def report_artifact_refs_unparseable(self) -> None:
        with _COUNTER_LOCK:
            self.artifact_refs_unparseable += 1

    def report_model_versions_without_producer(self) -> None:
        with _COUNTER_LOCK:
            self.model_versions_without_producer += 1

    def report_model_producer_may_be_wrong(self, count: int) -> None:
        with _COUNTER_LOCK:
            self.model_producer_may_be_wrong += count

    def report_model_producer_timed_pick_not_confirmed(self) -> None:
        with _COUNTER_LOCK:
            self.model_producer_timed_pick_not_confirmed += 1

    def report_model_links_task_run_held(self, is_new: bool, held: int) -> None:
        """One held task run or experiment execution, and the number its scope holds."""
        with _COUNTER_LOCK:
            if is_new:
                self.model_links_task_runs_held += 1
            self.model_links_task_runs_held_peak = max(
                self.model_links_task_runs_held_peak, held
            )

    def report_model_links_task_runs_dropped(self, dropped: int) -> None:
        with _COUNTER_LOCK:
            self.model_links_task_runs_dropped += dropped

    def report_lineage_only_write_skipped(self) -> None:
        with _COUNTER_LOCK:
            self.lineage_only_writes_skipped += 1

    def report_temporary_error_retries(self, context: str, count: int) -> None:
        with _COUNTER_LOCK:
            self.temporary_error_retries[context] += count

    def report_lost_read(self, project: str, context: str, temporary: bool) -> None:
        loss = "temporary" if temporary else "lasting"
        self.lost_reads.setdefault(project, []).append(f"{context}, loss={loss}")
