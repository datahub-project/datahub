from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple, cast

import pydantic

from datahub.configuration.common import ConfigModel
from datahub.configuration.time_window_config import (
    BucketDuration,
    get_bucket_duration_delta,
    get_time_bucket,
)
from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)
from datahub.utilities.time import datetime_to_ts_millis, ts_millis_to_datetime

_DIGEST_COUNTS_JOB_ID = JobId("performance_schema_digest_counts")


@dataclass(frozen=True)
class DigestRow:
    """One `events_statements_summary_by_digest` row, timestamps in UTC."""

    schema_name: Optional[str]
    digest: str
    digest_text: str
    count_star: int
    first_seen: datetime
    last_seen: datetime

    @property
    def key(self) -> str:
        # The table is keyed by (SCHEMA_NAME, DIGEST); SCHEMA_NAME is NULL for
        # statements run without a default database.
        return f"{self.schema_name or ''}\x00{self.digest}"


class DigestSnapshot(ConfigModel):
    count_star: pydantic.NonNegativeInt
    first_seen_millis: int
    last_seen_millis: Optional[int] = None
    # Executions already attributed to each usage bucket (bucket start millis).
    # Kept so every run re-emits a bucket's full total: usage aspects for the
    # same bucket overwrite each other downstream.
    bucket_counts: Dict[int, pydantic.NonNegativeInt] = pydantic.Field(
        default_factory=dict
    )
    # Only kept while bucket_counts is non-empty, so a digest that leaves the
    # table can still be re-emitted for buckets it already contributed to.
    schema_name: Optional[str] = None
    digest_text: Optional[str] = None


class DigestCountsCheckpointState(CheckpointStateBase):
    """Digest counters as of the snapshot, estimated for a historical cutoff."""

    # Latest LAST_SEEN in the read, capped at an explicit window end. A digest
    # first seen after this time cannot have been in the table at the snapshot.
    snapshot_millis: Optional[int] = None
    digests: Dict[str, DigestSnapshot] = pydantic.Field(default_factory=dict)


@dataclass
class DigestWindowUsage:
    row: DigestRow
    # Bucket start -> executions in that bucket. Empty when no execution in the
    # window can be counted (lineage only).
    bucket_counts: Dict[datetime, int] = field(default_factory=dict)
    has_baseline: bool = True


def _spread_over_buckets(
    count: int,
    lower: datetime,
    upper: datetime,
    window_start_bucket: datetime,
    end_time: datetime,
    bucket_duration: BucketDuration,
    *,
    fixed_end_time: bool,
) -> Tuple[Dict[int, int], int]:
    """Return the per-bucket counts and the share after an explicit end time.

    performance_schema only says how many executions happened between two
    snapshots, not when, so they are assumed to be spread evenly. Time before
    the first bucket is excluded from usage but has already passed at snapshot
    time. Overrun at the default end time is folded into its bucket.
    """
    end_bucket = get_time_bucket(end_time, bucket_duration)
    if upper <= lower:
        if fixed_end_time and upper >= end_time:
            return {}, count
        bucket = get_time_bucket(min(upper, end_time), bucket_duration)
        if bucket < window_start_bucket:
            return {}, 0
        return {datetime_to_ts_millis(bucket): count}, 0

    spread_end = min(upper, end_time) if fixed_end_time else upper
    step = get_bucket_duration_delta(bucket_duration)
    # (bucket, seconds); bucket None is time outside the window.
    segments: List[Tuple[Optional[datetime], float]] = []
    cursor = lower
    if cursor < min(window_start_bucket, spread_end):
        pre_window_end = min(spread_end, window_start_bucket)
        segments.append((None, (pre_window_end - cursor).total_seconds()))
        cursor = pre_window_end
    while cursor < spread_end:
        bucket = get_time_bucket(cursor, bucket_duration)
        segment_end = min(bucket + step, spread_end)
        segments.append(
            (min(bucket, end_bucket), (segment_end - cursor).total_seconds())
        )
        cursor = segment_end
    has_post_window_share = spread_end < upper
    if has_post_window_share:
        segments.append((None, (upper - max(lower, spread_end)).total_seconds()))

    total_seconds = sum(seconds for _, seconds in segments)
    # Largest-remainder rounding keeps the shares summing to `count`.
    exact = [(bucket, count * seconds / total_seconds) for bucket, seconds in segments]
    shares = [int(value) for _, value in exact]
    leftover = count - sum(shares)
    by_remainder = sorted(
        range(len(exact)), key=lambda i: exact[i][1] - shares[i], reverse=True
    )
    for i in by_remainder[:leftover]:
        shares[i] += 1

    spread: Dict[int, int] = {}
    for (segment_bucket, _), share in zip(exact, shares, strict=True):
        if segment_bucket is None or share == 0:
            continue
        key = datetime_to_ts_millis(segment_bucket)
        spread[key] = spread.get(key, 0) + share
    return spread, shares[-1] if has_post_window_share else 0


def attribute_digest_executions(
    rows: List[DigestRow],
    previous: Optional[DigestCountsCheckpointState],
    start_time: datetime,
    end_time: datetime,
    bucket_duration: BucketDuration,
    *,
    fixed_end_time: bool,
) -> Tuple[DigestCountsCheckpointState, List[DigestWindowUsage]]:
    """Turn cumulative digest counters into per-bucket execution counts.

    COUNT_STAR is a running total since the digest row was created, so the
    executions since the previous snapshot are its growth, spread evenly over
    the time since then. Without a snapshot the total is only usable when the
    row was created inside the window; otherwise the digest still yields
    lineage but no usage count. Returns the snapshot to persist and the usage
    of digests that ran in the window or already have counts in it.
    """
    if previous is not None and previous.snapshot_millis is not None:
        baseline_time = ts_millis_to_datetime(previous.snapshot_millis)
    else:
        previous = None
        baseline_time = start_time
    window_start_bucket = get_time_bucket(start_time, bucket_duration)
    oldest_bucket_millis = datetime_to_ts_millis(window_start_bucket)
    end_millis = datetime_to_ts_millis(end_time)
    preserve_previous = (
        fixed_end_time and previous is not None and baseline_time > end_time
    )

    def _in_window(bucket_counts: Dict[int, int]) -> Dict[int, int]:
        return {
            bucket: count
            for bucket, count in bucket_counts.items()
            if bucket >= oldest_bucket_millis
            and (not fixed_end_time or bucket < end_millis)
        }

    new_state = DigestCountsCheckpointState()
    usages: List[DigestWindowUsage] = []
    for row in rows:
        if fixed_end_time and row.first_seen >= end_time:
            continue
        first_seen_millis = datetime_to_ts_millis(row.first_seen)
        prior = previous.digests.get(row.key) if previous is not None else None
        # Counts already recorded for this digest stay, even across a counter
        # reset: re-emitting a bucket without them would overwrite its total.
        bucket_counts = _in_window(prior.bucket_counts) if prior is not None else {}

        new_executions: Optional[int]
        if (
            prior is not None
            and prior.first_seen_millis == first_seen_millis
            and row.count_star >= prior.count_star
        ):
            new_executions = row.count_star - prior.count_star
            executions_since = max(baseline_time, row.first_seen)
        elif row.first_seen >= baseline_time:
            # Created (or reset) after the baseline: every execution is new.
            new_executions = row.count_star
            executions_since = row.first_seen
        else:
            new_executions = None
            executions_since = row.first_seen

        post_window_count = 0
        if new_executions and not preserve_previous:
            spread, post_window_count = _spread_over_buckets(
                new_executions,
                lower=executions_since,
                upper=row.last_seen,
                window_start_bucket=window_start_bucket,
                end_time=end_time,
                bucket_duration=bucket_duration,
                fixed_end_time=fixed_end_time,
            )
            for bucket, count in spread.items():
                bucket_counts[bucket] = bucket_counts.get(bucket, 0) + count

        ends_after_window = fixed_end_time and row.last_seen >= end_time
        # Without a delta there is no safe estimate of the count at a historical cutoff.
        if not ends_after_window or new_executions is not None:
            new_state.digests[row.key] = DigestSnapshot(
                count_star=row.count_star - post_window_count,
                first_seen_millis=first_seen_millis,
                last_seen_millis=(
                    end_millis
                    if ends_after_window
                    else datetime_to_ts_millis(row.last_seen)
                ),
                bucket_counts=bucket_counts,
                schema_name=row.schema_name if bucket_counts else None,
                digest_text=row.digest_text if bucket_counts else None,
            )
        elif prior is not None and bucket_counts:
            new_state.digests[row.key] = prior.model_copy(
                update={"bucket_counts": bucket_counts}
            )
        if row.last_seen >= start_time or bucket_counts:
            usages.append(_window_usage(row, bucket_counts, new_executions is not None))

    # A digest gone from the table (reset or evicted) keeps the counts it
    # already contributed to this window.
    if previous is not None:
        for key, prior in previous.digests.items():
            if key in new_state.digests:
                continue
            bucket_counts = _in_window(prior.bucket_counts)
            if not bucket_counts or prior.digest_text is None:
                continue
            new_state.digests[key] = prior.model_copy(
                update={"bucket_counts": bucket_counts}
            )
            last_seen_millis = prior.last_seen_millis or max(bucket_counts)
            row = DigestRow(
                schema_name=prior.schema_name,
                digest=key.split("\x00", 1)[-1],
                digest_text=prior.digest_text,
                count_star=prior.count_star,
                first_seen=ts_millis_to_datetime(prior.first_seen_millis),
                last_seen=ts_millis_to_datetime(last_seen_millis),
            )
            usages.append(_window_usage(row, bucket_counts, True))

    if preserve_previous:
        assert previous is not None
        return previous, usages
    new_state.snapshot_millis = (
        previous.snapshot_millis if previous is not None else None
    )
    if rows:
        latest = max(datetime_to_ts_millis(row.last_seen) for row in rows)
        if fixed_end_time:
            latest = min(latest, end_millis)
        new_state.snapshot_millis = latest
    return new_state, usages


def _window_usage(
    row: DigestRow, bucket_counts: Dict[int, int], has_baseline: bool
) -> DigestWindowUsage:
    return DigestWindowUsage(
        row=row,
        bucket_counts={
            ts_millis_to_datetime(bucket): count
            for bucket, count in sorted(bucket_counts.items())
        },
        has_baseline=has_baseline,
    )


class DigestCountsStateHandler(
    StatefulIngestionUsecaseHandlerBase[DigestCountsCheckpointState]
):
    """Persists digest counters between runs so usage counts only new executions."""

    def __init__(self, source: StatefulIngestionSourceBase) -> None:
        self.state_provider = source.state_provider
        self.pipeline_name = source.ctx.pipeline_name
        self.run_id = source.ctx.run_id
        self.state_provider.register_stateful_ingestion_usecase_handler(self)

    @property
    def job_id(self) -> JobId:
        return _DIGEST_COUNTS_JOB_ID

    def is_checkpointing_enabled(self) -> bool:
        return self.state_provider.is_stateful_ingestion_configured()

    def create_checkpoint(self) -> Optional[Checkpoint[DigestCountsCheckpointState]]:
        if not self.is_checkpointing_enabled():
            return None
        assert self.pipeline_name is not None
        return Checkpoint(
            job_name=self.job_id,
            pipeline_name=self.pipeline_name,
            run_id=self.run_id,
            state=DigestCountsCheckpointState(),
        )

    def get_last_state(self) -> Optional[DigestCountsCheckpointState]:
        last_checkpoint = self.state_provider.get_last_checkpoint(
            self.job_id, DigestCountsCheckpointState
        )
        if last_checkpoint is None:
            return None
        return cast(DigestCountsCheckpointState, last_checkpoint.state)

    def set_current_state(self, state: DigestCountsCheckpointState) -> None:
        # Only called after a complete read, so a failed read leaves the last
        # committed snapshot in place for the next run.
        current = self.state_provider.get_current_checkpoint(self.job_id)
        if current is not None:
            current.state = state


def to_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)
