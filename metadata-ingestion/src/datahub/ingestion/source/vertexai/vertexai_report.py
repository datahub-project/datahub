import threading
from dataclasses import dataclass, field
from typing import Dict, List

from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.ingestion.source.vertexai.vertexai_constants import (
    PIPELINE_LINKS_ELSEWHERE,
)
from datahub.utilities.stats_collections import TopKDict, int_top_k_dict

# Phase 1 reads run in worker threads, so counters shared with them take a lock.
_COUNTER_LOCK = threading.Lock()


@dataclass
class VertexAISourceReport(StaleEntityRemovalSourceReport):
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
    pipeline_lineage_patches_sent: int = 0
    pipeline_lineage_links_sent: int = 0
    # Lineage-only updates not written: DataHub stores nothing to add them to, or
    # there is no connection to read it with.
    lineage_only_writes_skipped: int = 0
    # Each call kind, project and region that waited out a 429, named as the
    # report's contexts name them; at most one wait each.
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

    def report_pipeline_lineage_sent(self, patches: int, links: int) -> None:
        with _COUNTER_LOCK:
            self.pipeline_lineage_patches_sent += patches
            self.pipeline_lineage_links_sent += links

    def report_lineage_only_write_skipped(self) -> None:
        with _COUNTER_LOCK:
            self.lineage_only_writes_skipped += 1

    def report_temporary_error_retries(self, context: str, count: int) -> None:
        with _COUNTER_LOCK:
            self.temporary_error_retries[context] += count

    def report_lost_read(self, project: str, context: str, temporary: bool) -> None:
        loss = "temporary" if temporary else "lasting"
        self.lost_reads.setdefault(project, []).append(f"{context}, loss={loss}")

    def report_pipeline_links_elsewhere(self, context: str) -> None:
        # Its own entry, so the note is never lost among another entry's samples.
        self.warning(
            title="Models elsewhere may lose pipeline links",
            message=PIPELINE_LINKS_ELSEWHERE,
            context=context,
        )
