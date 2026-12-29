from datetime import datetime, timezone
from fractions import Fraction
from hashlib import sha256
from typing import Dict, List, Literal, Optional, Sequence, cast

import pydantic
from typing_extensions import Self

from datahub.configuration.time_window_config import (
    BucketDuration,
    get_bucket_duration_delta,
    get_time_bucket,
)
from datahub.ingestion.api.committable import CommitPolicy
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
MAX_CHECKPOINT_DIGESTS = 10_000


class DigestKey(pydantic.BaseModel, frozen=True):
    schema_name: Optional[str] = None
    digest: str


class DigestRow(pydantic.BaseModel, frozen=True):
    schema_name: Optional[str] = None
    digest: str
    digest_text: str
    count_star: pydantic.PositiveInt
    first_seen: pydantic.AwareDatetime
    last_seen: pydantic.AwareDatetime

    @pydantic.model_validator(mode="after")
    def validate_seen_times(self) -> Self:
        if self.first_seen > self.last_seen:
            raise ValueError("first_seen must be at or before last_seen")
        return self

    @property
    def key(self) -> DigestKey:
        return DigestKey(schema_name=self.schema_name, digest=self.digest)


class DigestSnapshot(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra="ignore")

    schema_name: Optional[str] = None
    digest: str
    count_star: pydantic.NonNegativeInt
    first_seen_millis: int
    last_seen_millis: int
    bucket_counts: Dict[int, int] = pydantic.Field(default_factory=dict)
    digest_text: Optional[str] = None
    digest_text_hash: Optional[str] = None


class DigestCountsCheckpointState(CheckpointStateBase):
    model_config = pydantic.ConfigDict(extra="ignore")

    schema_version: int = 1
    bucket_duration: Optional[BucketDuration] = None
    server_uuid: Optional[str] = None
    snapshot_millis: Optional[int] = None
    digests: List[DigestSnapshot] = pydantic.Field(default_factory=list)

    def index_by_key(self) -> Dict[DigestKey, DigestSnapshot]:
        return {
            DigestKey(schema_name=digest.schema_name, digest=digest.digest): digest
            for digest in self.digests
        }


class DigestWindowUsage(pydantic.BaseModel, frozen=True):
    row: DigestRow
    bucket_counts: Dict[datetime, int] = pydantic.Field(default_factory=dict)
    has_baseline: bool

    @pydantic.model_validator(mode="after")
    def validate_baseline(self) -> Self:
        if not self.has_baseline and self.bucket_counts:
            raise ValueError("bucket_counts require a baseline")
        return self


class TimeSegment(pydantic.BaseModel, frozen=True):
    kind: Literal["pre_window", "in_window", "after_end"]
    bucket: Optional[datetime] = None
    seconds: float


class BucketSpread(pydantic.BaseModel, frozen=True):
    bucket_counts: Dict[int, int]
    pre_window_count: int = 0
    after_window_count: int = 0


class ExecutionDelta(pydantic.BaseModel, frozen=True):
    count: int
    since: pydantic.AwareDatetime


class DigestAttribution(pydantic.BaseModel, frozen=True):
    state: DigestCountsCheckpointState
    usages: List[DigestWindowUsage]
    dropped_pre_window_executions: int = 0
    dropped_checkpoint_digests: int = 0
    server_uuid_changed: bool = False
    bucket_duration_changed: bool = False


class _UsageWindow(pydantic.BaseModel, frozen=True):
    start_time: pydantic.AwareDatetime
    start_bucket: pydantic.AwareDatetime
    end_bucket: pydantic.AwareDatetime
    cutoff: Optional[pydantic.AwareDatetime]
    bucket_duration: BucketDuration

    def retained_counts(self, snapshot: DigestSnapshot) -> Dict[int, int]:
        start = datetime_to_ts_millis(self.start_bucket)
        return {
            bucket: count
            for bucket, count in snapshot.bucket_counts.items()
            if bucket >= start
            and (self.cutoff is None or ts_millis_to_datetime(bucket) < self.cutoff)
        }


def _apportion(count: int, weights: Sequence[float]) -> List[int]:
    """Divide a count proportionally, breaking rounding ties in input order."""
    exact_weights = [Fraction(weight) for weight in weights]
    total = sum(exact_weights)
    if not total:
        return [0] * len(weights)
    exact = [count * weight / total for weight in exact_weights]
    shares = [int(share) for share in exact]
    by_remainder = sorted(
        range(len(exact)), key=lambda i: exact[i] - shares[i], reverse=True
    )
    for i in by_remainder[: count - sum(shares)]:
        shares[i] += 1
    return shares


def _time_segments(
    lower: datetime, upper: datetime, window: _UsageWindow
) -> List[TimeSegment]:
    spread_end = min(upper, window.cutoff) if window.cutoff is not None else upper
    step = get_bucket_duration_delta(window.bucket_duration)
    segments: List[TimeSegment] = []
    cursor = lower
    pre_window_end = min(spread_end, window.start_bucket)
    if cursor < pre_window_end:
        segments.append(
            TimeSegment(
                kind="pre_window",
                seconds=(pre_window_end - cursor).total_seconds(),
            )
        )
        cursor = pre_window_end
    while cursor < spread_end:
        bucket = get_time_bucket(cursor, window.bucket_duration)
        segment_end = min(bucket + step, spread_end)
        segments.append(
            TimeSegment(
                kind="in_window",
                bucket=min(bucket, window.end_bucket),
                seconds=(segment_end - cursor).total_seconds(),
            )
        )
        cursor = segment_end
    if spread_end < upper:
        segments.append(
            TimeSegment(
                kind="after_end",
                seconds=(upper - max(lower, spread_end)).total_seconds(),
            )
        )
    return segments


def _spread_over_buckets(
    count: int, lower: datetime, upper: datetime, window: _UsageWindow
) -> BucketSpread:
    """Estimate time shares for executions known only as a cumulative count."""
    first_bucket = datetime_to_ts_millis(window.start_bucket)
    if upper <= lower:
        if window.cutoff is not None and upper >= window.cutoff:
            return BucketSpread(bucket_counts={}, after_window_count=count)
        bucket = min(get_time_bucket(upper, window.bucket_duration), window.end_bucket)
        if bucket < window.start_bucket:
            return BucketSpread(
                bucket_counts={first_bucket: count}, pre_window_count=count
            )
        return BucketSpread(bucket_counts={datetime_to_ts_millis(bucket): count})

    segments = _time_segments(lower, upper, window)
    shares = _apportion(count, [segment.seconds for segment in segments])
    bucket_counts: Dict[int, int] = {}
    pre_window_count = after_window_count = 0
    for segment, share in zip(segments, shares, strict=True):
        if not share:
            continue
        if segment.kind == "after_end":
            after_window_count += share
            continue
        if segment.kind == "pre_window":
            pre_window_count += share
            bucket_millis = first_bucket
        else:
            assert segment.bucket is not None
            bucket_millis = datetime_to_ts_millis(segment.bucket)
        bucket_counts[bucket_millis] = bucket_counts.get(bucket_millis, 0) + share
    return BucketSpread(
        bucket_counts=bucket_counts,
        pre_window_count=pre_window_count,
        after_window_count=after_window_count,
    )


def _resolve_baseline(
    previous: Optional[DigestCountsCheckpointState], start_time: datetime
) -> datetime:
    if previous is not None and previous.snapshot_millis is not None:
        return ts_millis_to_datetime(previous.snapshot_millis)
    return start_time


def _compute_execution_delta(
    row: DigestRow, prior: Optional[DigestSnapshot], baseline: datetime
) -> Optional[ExecutionDelta]:
    if (
        prior is not None
        and prior.first_seen_millis == datetime_to_ts_millis(row.first_seen)
        and row.count_star >= prior.count_star
    ):
        return ExecutionDelta(
            count=row.count_star - prior.count_star,
            since=max(
                baseline, row.first_seen, ts_millis_to_datetime(prior.last_seen_millis)
            ),
        )
    if row.first_seen >= baseline:
        return ExecutionDelta(count=row.count_star, since=row.first_seen)
    return None


def _carry_over_evicted_digests(
    prior_digests: Dict[DigestKey, DigestSnapshot],
    snapshots: Dict[DigestKey, DigestSnapshot],
    window: _UsageWindow,
    usages: List[DigestWindowUsage],
) -> None:
    # A digest leaving the table must not reduce the total of a re-emitted bucket.
    for key, prior in prior_digests.items():
        if key in snapshots or prior.digest_text is None:
            continue
        bucket_counts = window.retained_counts(prior)
        if not bucket_counts:
            continue
        snapshots[key] = prior.model_copy(
            update={
                "bucket_counts": bucket_counts,
                "digest_text_hash": prior.digest_text_hash
                or sha256(prior.digest_text.encode("utf-8")).hexdigest(),
            }
        )
        row = DigestRow(
            schema_name=prior.schema_name,
            digest=prior.digest,
            digest_text=prior.digest_text,
            count_star=max(1, prior.count_star),
            first_seen=ts_millis_to_datetime(prior.first_seen_millis),
            last_seen=ts_millis_to_datetime(prior.last_seen_millis),
        )
        usages.append(_window_usage(row, bucket_counts, has_baseline=True))


def _compute_next_snapshot_millis(
    rows: List[DigestRow],
    previous: Optional[DigestCountsCheckpointState],
    cutoff: Optional[datetime],
) -> Optional[int]:
    previous_millis = previous.snapshot_millis if previous is not None else None
    if not rows:
        return previous_millis
    latest = max(row.last_seen for row in rows)
    if cutoff is not None:
        latest = min(latest, cutoff)
    latest_millis = datetime_to_ts_millis(latest)
    return (
        max(latest_millis, previous_millis)
        if previous_millis is not None
        else latest_millis
    )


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


def _backfill(
    rows: List[DigestRow],
    previous: DigestCountsCheckpointState,
    prior_digests: Dict[DigestKey, DigestSnapshot],
    window: _UsageWindow,
    bucket_duration_changed: bool,
) -> DigestAttribution:
    snapshots: Dict[DigestKey, DigestSnapshot] = {}
    usages: List[DigestWindowUsage] = []
    _carry_over_evicted_digests(prior_digests, snapshots, window, usages)
    usages.extend(
        _window_usage(row, {}, has_baseline=False)
        for row in rows
        if row.key not in snapshots
        and row.last_seen >= window.start_time
        and window.cutoff is not None
        and row.first_seen < window.cutoff
    )
    return DigestAttribution(
        state=previous, usages=usages, bucket_duration_changed=bucket_duration_changed
    )


def _record_digest(
    row: DigestRow,
    prior: Optional[DigestSnapshot],
    delta: Optional[ExecutionDelta],
    window: _UsageWindow,
    *,
    carry_bucket_counts: bool,
) -> DigestSnapshot:
    bucket_counts = (
        window.retained_counts(prior)
        if prior is not None and carry_bucket_counts
        else {}
    )
    count_star = row.count_star
    last_seen = row.last_seen
    if delta is not None:
        if delta.count:
            spread = _spread_over_buckets(
                delta.count, delta.since, row.last_seen, window
            )
            for bucket, count in spread.bucket_counts.items():
                bucket_counts[bucket] = bucket_counts.get(bucket, 0) + count
            count_star -= spread.after_window_count
        if window.cutoff is not None:
            last_seen = min(last_seen, max(window.cutoff, delta.since))
    # Without a delta, the counter is an observation at LAST_SEEN, not at cutoff.
    # The next run can count growth from that observation without guessing a baseline.
    return DigestSnapshot(
        schema_name=row.schema_name,
        digest=row.digest,
        count_star=count_star,
        first_seen_millis=datetime_to_ts_millis(row.first_seen),
        last_seen_millis=datetime_to_ts_millis(last_seen),
        bucket_counts=bucket_counts,
        digest_text=row.digest_text if bucket_counts else None,
        digest_text_hash=sha256(row.digest_text.encode("utf-8")).hexdigest(),
    )


def attribute_digest_executions(
    rows: List[DigestRow],
    previous: Optional[DigestCountsCheckpointState],
    start_time: datetime,
    end_time: datetime,
    bucket_duration: BucketDuration,
    *,
    cutoff: Optional[datetime] = None,
    server_uuid: Optional[str] = None,
) -> DigestAttribution:
    """Convert cumulative counters to per-bucket estimates and a new checkpoint."""
    server_uuid_changed = (
        previous is not None
        and previous.server_uuid is not None
        and server_uuid is not None
        and previous.server_uuid != server_uuid
    )
    bucket_duration_changed = (
        previous is not None
        and previous.bucket_duration is not None
        and previous.bucket_duration != bucket_duration
    )
    if server_uuid_changed:
        previous = None
    baseline = _resolve_baseline(previous, start_time)
    prior_digests = previous.index_by_key() if previous is not None else {}
    window = _UsageWindow(
        start_time=start_time,
        start_bucket=get_time_bucket(start_time, bucket_duration),
        end_bucket=get_time_bucket(end_time, bucket_duration),
        cutoff=cutoff,
        bucket_duration=bucket_duration,
    )
    carry_digests = {} if bucket_duration_changed else prior_digests
    if previous is not None and cutoff is not None and cutoff < baseline:
        return _backfill(rows, previous, carry_digests, window, bucket_duration_changed)

    snapshots: Dict[DigestKey, DigestSnapshot] = {}
    usages: List[DigestWindowUsage] = []
    for row in rows:
        if cutoff is not None and row.first_seen >= cutoff:
            continue
        prior = prior_digests.get(row.key)
        delta = _compute_execution_delta(row, prior, baseline)
        snapshot = _record_digest(
            row, prior, delta, window, carry_bucket_counts=not bucket_duration_changed
        )
        snapshots[row.key] = snapshot
        if row.last_seen >= start_time or snapshot.bucket_counts:
            has_baseline = delta is not None or bool(snapshot.bucket_counts)
            usages.append(_window_usage(row, snapshot.bucket_counts, has_baseline))
    _carry_over_evicted_digests(carry_digests, snapshots, window, usages)

    digests = list(snapshots.values())
    dropped = max(0, len(digests) - MAX_CHECKPOINT_DIGESTS)
    if dropped:
        digests = sorted(
            digests,
            key=lambda digest: (sum(digest.bucket_counts.values()), digest.count_star),
            reverse=True,
        )[:MAX_CHECKPOINT_DIGESTS]
    return DigestAttribution(
        state=DigestCountsCheckpointState(
            bucket_duration=bucket_duration,
            server_uuid=server_uuid
            or (previous.server_uuid if previous is not None else None),
            snapshot_millis=_compute_next_snapshot_millis(rows, previous, cutoff),
            digests=digests,
        ),
        usages=usages,
        dropped_checkpoint_digests=dropped,
        server_uuid_changed=server_uuid_changed,
        bucket_duration_changed=bucket_duration_changed,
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
        provider = self.state_provider.ingestion_checkpointing_state_provider
        if provider is not None and provider.commit_policy == CommitPolicy.ALWAYS:
            # The provider commits after the sink flushes and sees sink failures.
            provider.commit_policy = CommitPolicy.ON_NO_ERRORS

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
