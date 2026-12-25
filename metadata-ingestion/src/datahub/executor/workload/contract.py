"""A host-independent contract for a unit of work.

A workload is usually built once per process with `Workload.create`, then runs many
requests. Each `run` call gets a `WorkloadRequest` and a `WorkloadContext`, and either
returns a `WorkloadOutput` (success) or raises (failure). A host never calls `run`
itself: it hands the workload to a `datahub.executor.workload.runner.WorkloadRunner`,
which reports each run as a `WorkloadResult`: a status and, unless the run succeeded,
a classified error.

This contract is provisional: it may change in minor releases until ingestion runs on
it.

Example, run in this process with `InProcessWorkloadRunner`::

    class Echo(Workload):
        @classmethod
        def create(cls, config: WorkloadConfig, resources: WorkloadResources) -> "Echo":
            return cls()

        def describe(self) -> WorkloadInfo:
            return WorkloadInfo(name="echo", version="1.0", tasks=frozenset({"echo"}))

        def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
            ctx.raise_if_cancelled()
            return WorkloadOutput(outcome="ok", details={"arg_count": len(request.args)})

    config = WorkloadConfig(executor_id="default")
    runner = InProcessWorkloadRunner(Echo.create(config, WorkloadResources()))
    result = runner.run_sync(WorkloadRequest(task="echo", exec_id="1", args={"a": 1}))
    assert result.succeeded and result.details == {"arg_count": 1}
    runner.close()

Status, retry class, cancel reason and code fields are open strings, so a reader
accepts values a newer writer adds. The `StrEnum` classes below name the values this
version produces; the fields stay typed `str`, so a value outside them is still
accepted.
Inputs (`WorkloadRequest`, `WorkloadConfig`) reject unknown fields; the types that can
cross a process to a reader (`WorkloadResult`, `WorkloadError`, `WorkloadInfo`) ignore
them. A field added to an input later has a default, and a writer sends it only to a
reader that supports it.

Secrets
-------
A workload's result must not contain secrets, such as passwords and tokens:

- Never put a credential or a whole config in any field.
- Put text that explains what happened, such as an error message, a traceback or a
  log line, in `error.message`, `logs` or a text value in `report`.

As an extra safeguard, a host replaces the secrets it knows about (those registered
with `datahub.masking`) with a marker in these fields before it stores or shows them:

- `error.message`
- `logs`
- the text values in `report`
- progress messages

Masking catches only registered secrets.

A host leaves every other field as it is, because code reads them and acts on them:

- `outcome`
- `details`
- `error.code`, `error.retry`, `error.cancel_reason` and `error.details`
- the keys of `report`

In these fields, use only non-sensitive identifiers, counts and predefined codes.
`details` may also pass data on to another program unchanged, for example a request
built from stored definitions. Copy into it only values you know hold no secret,
never all of `args` or a config.

When you read a result, decide from codes and the fields left as they are, never
from masked text: masking can replace part or all of it.

A runner masks nothing. `datahub.executor.workload.executor.WorkloadExecutor` masks
results for the code that calls it.
"""

import logging
import threading
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Final,
    FrozenSet,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Type,
)

from pydantic import BaseModel, ConfigDict, Field, model_validator
from typing_extensions import Self

from datahub.configuration.env_vars import get_debug
from datahub.executor.request.execution_request import ExecutionRequest
from datahub.utilities.str_enum import StrEnum

if TYPE_CHECKING:
    from datahub.ingestion.graph.config import DatahubClientConfig
    from datahub.secret.secret_store import SecretStore

logger = logging.getLogger(__name__)

JsonDict = Dict[str, Any]
"""A mapping whose values must be JSON-safe. Not checked in-process."""


class WorkloadStatus(StrEnum):
    """Values of `WorkloadResult.status`. An unknown value means not succeeded."""

    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    REJECTED = "REJECTED"
    """Refused before any work started; the run had no side effects. A workload that
    rejects a request may still return a report and logs."""
    CANCELLED = "CANCELLED"


class RetryClass(StrEnum):
    """Values of `WorkloadError.retry`: whether a host may run the same request again.

    An unknown value means NEVER.
    """

    NEVER = "NEVER"
    """Do not run this request again."""
    SAFE = "SAFE"
    """The request may run again."""
    IF_IDEMPOTENT = "IF_IDEMPOTENT"
    """The request may run again only if its task is idempotent. A workload may raise
    it from `run`, and the runner resolves it (see `WorkloadRunner`); an error raised
    from `create` is not resolved."""


class ErrorCode(StrEnum):
    """The codes `InProcessWorkloadRunner` and `WorkloadCancelled` produce.

    The `RUNNER_` prefix is reserved for the runner; `WorkloadCancelled`'s code is the
    contract's own. A workload's codes must not start with it: a `WorkloadException`
    raised from `run` with such a code, other than `WorkloadCancelled`, ends the run
    FAILED with RUNNER_INVALID_OUTPUT, whose message names the code and keeps the
    workload's message; the result keeps the exception's report and logs. A runner
    cannot check a code raised from `Workload.create`, because the host calls
    `create`, not the runner.
    """

    RUNNER_INVALID_REQUEST = "RUNNER_INVALID_REQUEST"
    """REJECTED: the task is not one of `WorkloadInfo.tasks`. Retry NEVER."""
    RUNNER_UNAVAILABLE = "RUNNER_UNAVAILABLE"
    """REJECTED: the runner is closing or closed. Retry SAFE."""
    RUNNER_DUPLICATE_RUN = "RUNNER_DUPLICATE_RUN"
    """REJECTED: a run with the same `exec_id` is in flight. Retry NEVER."""
    RUNNER_CANCELLED = "RUNNER_CANCELLED"
    """CANCELLED: the run raised `WorkloadCancelled`. The error has `cancel_reason`;
    see `WorkloadCancelled` for its retry class."""
    RUNNER_UNHANDLED_ERROR = "RUNNER_UNHANDLED_ERROR"
    """FAILED: `run` raised an exception that is not a `WorkloadException`.
    Retry IF_IDEMPOTENT. The message is the exception's `str()`, not truncated and
    not masked: a host masks it before it stores or shows it."""
    RUNNER_INVALID_OUTPUT = "RUNNER_INVALID_OUTPUT"
    """FAILED: `run` returned something that is not a `WorkloadOutput`, or raised a
    reserved code (see above). Retry NEVER."""


class CancelReason(StrEnum):
    """Values of `WorkloadContext.cancel_reason` and `WorkloadError.cancel_reason`."""

    REQUESTED = "REQUESTED"
    """`WorkloadRunner.cancel` was called for the run, e.g. for a user's KILL."""
    SHUTDOWN = "SHUTDOWN"
    """`WorkloadRunner.cancel_all` was called, e.g. because the host is stopping."""


class WorkloadRequest(BaseModel):
    """One run of one task. Unknown fields are rejected (see the module docstring)."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, hide_input_in_errors=not get_debug()
    )

    task: str = Field(
        min_length=1, description="The operation to run; one of `WorkloadInfo.tasks`."
    )
    exec_id: str = Field(
        min_length=1,
        description="Identifies the run; unique among the runs in flight.",
    )
    executor_id: str = Field(
        default="default",
        description="The executor the request was sent to, as in `ExecutionRequest.executor_id`.",
    )
    args: JsonDict = Field(default_factory=dict)
    attempt: int = Field(
        default=1, ge=1, description="1 for the first attempt of this run."
    )
    nominal_time_ms: Optional[int] = Field(
        default=None,
        description="The scheduled time this run stands for, in epoch milliseconds, if any.",
    )

    @classmethod
    def from_execution_request(
        cls, request: ExecutionRequest, *, attempt: int = 1
    ) -> Self:
        """Build a request from an `ExecutionRequest`: `name` becomes `task`.

        A request without an `exec_id` gets a new random one. `progress_callback` and
        `start_time` are not carried over.
        """
        return cls(
            task=request.name,
            exec_id=request.exec_id
            if request.exec_id is not None
            else str(uuid.uuid4()),
            executor_id=request.executor_id,
            args=request.args,
            attempt=attempt,
        )

    def to_execution_request(self) -> ExecutionRequest:
        """The `ExecutionRequest` for code that takes one: `task` becomes `name`.

        `attempt` and `nominal_time_ms` are not carried over.
        """
        return ExecutionRequest(
            executor_id=self.executor_id,
            exec_id=self.exec_id,
            name=self.task,
            args=dict(self.args),
        )


class WorkloadError(BaseModel):
    """A classified failure. Match on `code`, never on `message`."""

    model_config = ConfigDict(
        extra="ignore", frozen=True, hide_input_in_errors=not get_debug()
    )

    code: str = Field(
        min_length=1,
        description="A code for what went wrong, for code to read. Never masked, so "
        "it must hold no secret.",
    )
    message: str = Field(
        description="What went wrong, for people to read. A host masks secrets in it "
        "before it stores or shows it."
    )
    retry: str = Field(
        min_length=1,
        description="A `RetryClass` value: whether the same request may run again. "
        "Never masked.",
    )
    cancel_reason: Optional[str] = Field(
        default=None,
        min_length=1,
        description="A `CancelReason` value; set only on the error of a cancelled run. "
        "Never masked.",
    )
    details: JsonDict = Field(
        default_factory=dict,
        description="Values for code to read, set by the workload, or by the runner for "
        "a `RUNNER_` code. Never masked, so they must hold no secret.",
    )


class WorkloadOutput(BaseModel):
    """What a successful `Workload.run` returns. In-process only; unknown fields are rejected."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, hide_input_in_errors=not get_debug()
    )

    outcome: Optional[str] = Field(
        default=None,
        description="A label the workload chooses for what happened, such as a "
        "domain-level result. Never masked, so it must hold no secret.",
    )
    report: Optional[JsonDict] = Field(
        default=None,
        description="The run's structured report, for people to read. A host masks "
        "secrets in its text values before it stores or shows it; its keys are left as "
        "they are.",
    )
    logs: Optional[str] = Field(
        default=None,
        description="The run's log text, for people to read. A host masks secrets in "
        "it before it stores or shows it.",
    )
    details: JsonDict = Field(
        default_factory=dict,
        description="Other values for code to read, under keys the workload documents. "
        "Never masked, so they must hold no secret.",
    )


_NOT_SUCCEEDED: Final = frozenset(
    {WorkloadStatus.FAILED, WorkloadStatus.REJECTED, WorkloadStatus.CANCELLED}
)


class WorkloadResult(BaseModel):
    """What `WorkloadRunner` reports for one run.

    For the known statuses, `error` is set exactly when the run did not succeed.
    `outcome` and `details` come from a successful run's `WorkloadOutput`; `report`
    and `logs` come from it or from the `WorkloadException` that ended the run.
    Unknown fields are ignored. Which fields a host masks is described under "Secrets"
    in this module.
    """

    model_config = ConfigDict(
        extra="ignore", frozen=True, hide_input_in_errors=not get_debug()
    )

    exec_id: str = Field(min_length=1)
    task: str = Field(min_length=1)
    attempt: int = Field(ge=1)
    status: str = Field(description="A `WorkloadStatus` value.")
    outcome: Optional[str] = None
    error: Optional[WorkloadError] = None
    report: Optional[JsonDict] = None
    logs: Optional[str] = None
    details: JsonDict = Field(default_factory=dict)
    workload_version: str
    duration_ms: int

    @model_validator(mode="after")
    def _error_iff_not_succeeded(self) -> Self:
        if self.status == WorkloadStatus.SUCCEEDED and self.error is not None:
            raise ValueError("a SUCCEEDED result cannot have an error")
        if self.status in _NOT_SUCCEEDED and self.error is None:
            raise ValueError(f"a {self.status} result needs an error")
        return self

    @property
    def succeeded(self) -> bool:
        return self.status == WorkloadStatus.SUCCEEDED


class WorkloadException(Exception):
    """Raise from `Workload.run` or `Workload.create` to fail with a classified error.

    `rejected=True` means the request was refused before any work started; the run
    is then REJECTED instead of FAILED. `report` and `logs` go on the run's result, as
    a successful output's do. Raises pydantic's `ValidationError` if the fields do not
    make a valid `WorkloadError`, or if `report` or `logs` is not valid. `code`,
    `message`, `retry` and `details` read from `error`. `code` must not start with
    `RUNNER_` (see `ErrorCode`). `details` is never masked, so pass a traceback as
    `logs`, not in `details`.
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        retry: str,
        details: Optional[Mapping[str, Any]] = None,
        rejected: bool = False,
        report: Optional[Mapping[str, Any]] = None,
        logs: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.error = WorkloadError(
            code=code,
            message=message,
            retry=retry,
            details=dict(details or {}),
        )
        self.rejected = rejected
        checked = _ReportAndLogs(report=report, logs=logs)
        self.report = checked.report
        self.logs = checked.logs

    def __reduce__(self) -> Tuple[Any, ...]:
        return _new_exception, (type(self), self.args), self.__dict__

    @property
    def code(self) -> str:
        return self.error.code

    @property
    def message(self) -> str:
        return self.error.message

    @property
    def retry(self) -> str:
        return self.error.retry

    @property
    def details(self) -> JsonDict:
        return self.error.details


class _ReportAndLogs(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, hide_input_in_errors=not get_debug()
    )

    report: Optional[JsonDict] = None
    logs: Optional[str] = None


def _new_exception(cls: Type[Exception], args: Tuple[Any, ...]) -> Exception:
    """An exception of type `cls` with `args`, built without calling `__init__`."""
    return cls.__new__(cls, *args)


_CANCEL_RETRY: Final[Mapping[str, str]] = {
    CancelReason.REQUESTED: RetryClass.NEVER,
    CancelReason.SHUTDOWN: RetryClass.IF_IDEMPOTENT,
}


class WorkloadCancelled(WorkloadException):
    """Raise to stop a run because it was cancelled; the run is then CANCELLED.

    `reason` is the run's `WorkloadContext.cancel_reason`, which
    `WorkloadContext.raise_if_cancelled` passes; it goes on the error as
    `cancel_reason`. `retry` says whether the run may run again, given what it has
    written. Without it, a REQUESTED cancel is NEVER, a SHUTDOWN cancel IF_IDEMPOTENT,
    and any other reason NEVER. It takes no `details`: put what the run reached in
    `report`.
    """

    def __init__(
        self,
        message: str = "cancelled",
        *,
        reason: str,
        retry: Optional[str] = None,
        report: Optional[Mapping[str, Any]] = None,
        logs: Optional[str] = None,
    ) -> None:
        if retry is None:
            retry = _CANCEL_RETRY.get(reason, RetryClass.NEVER)
        super().__init__(
            ErrorCode.RUNNER_CANCELLED,
            message,
            retry=retry,
            report=report,
            logs=logs,
        )
        self.error = WorkloadError.model_validate(
            {**self.error.model_dump(), "cancel_reason": reason}
        )


class WorkloadContext:
    """What a run can read and do while it runs: its identity, progress and cancel.

    Not constructed directly: a runner builds it, with a `ContextControl` to cancel
    it; tests use `datahub.testing.workload_conformance.make_context`. Every method can be
    called from any thread. Cancellation is cooperative: a run that wants to stop early
    checks `is_cancelled`, calls `raise_if_cancelled` or waits in `wait_cancelled` at
    points where stopping is safe.
    """

    def __init__(
        self,
        request: WorkloadRequest,
        *,
        on_progress: Optional[Callable[[str], None]] = None,
    ) -> None:
        self._request = request
        self._on_progress = on_progress
        self._progress_lock = threading.RLock()
        self._ended = False
        self._lock = threading.Lock()
        self._cancelled = threading.Event()
        self._cancel_reason: Optional[str] = None

    @property
    def exec_id(self) -> str:
        return self._request.exec_id

    @property
    def task(self) -> str:
        return self._request.task

    @property
    def attempt(self) -> int:
        return self._request.attempt

    def report_progress(self, text: str) -> None:
        """Pass `text` to the host's progress callback, or drop it if there is none.

        Best effort; never raises. The callback runs on the calling thread. Text that
        is not a `str`, and a callback that raises, are logged at WARNING. Text
        reported after `run` has returned is dropped. Calls are serialized, so a slow
        callback delays other progress calls and the end of the run: a callback must
        not block, and must not call the runner's `close`. The text is passed as is: a
        host masks it before it stores or shows it.
        """
        with self._progress_lock:
            if self._on_progress is None or self._ended:
                return
            try:
                if not isinstance(text, str):
                    raise TypeError(
                        f"progress must be a str, not {type(text).__name__}"
                    )
                self._on_progress(text)
            except Exception:
                logger.warning(
                    "run %s: progress was dropped", self.exec_id, exc_info=True
                )

    def is_cancelled(self) -> bool:
        return self._cancelled.is_set()

    def wait_cancelled(self, timeout: Optional[float] = None) -> bool:
        """Block until the run is cancelled or `timeout` seconds pass.

        Returns True once the run is cancelled, False on timeout.
        """
        return self._cancelled.wait(timeout)

    @property
    def cancel_reason(self) -> Optional[str]:
        """A `CancelReason` value once cancelled, else None.

        The first reason stays, except that REQUESTED replaces SHUTDOWN.
        """
        return self._cancel_reason

    def raise_if_cancelled(self) -> None:
        """Raise `WorkloadCancelled` with the cancel reason if the run was cancelled."""
        if self._cancelled.is_set():
            reason = self._cancel_reason
            assert reason is not None
            raise WorkloadCancelled(f"cancelled ({reason})", reason=reason)

    def _end(self) -> None:
        with self._progress_lock:
            self._ended = True

    def _cancel(self, reason: str) -> None:
        with self._lock:
            if not self._cancelled.is_set() or (
                reason == CancelReason.REQUESTED
                and self._cancel_reason == CancelReason.SHUTDOWN
            ):
                self._cancel_reason = reason
                self._cancelled.set()


class ContextControl:
    """Cancels and ends a `WorkloadContext`. A runner keeps it; the workload sees the
    context."""

    def __init__(self, ctx: WorkloadContext) -> None:
        self._ctx = ctx

    def cancel(self, reason: str = CancelReason.REQUESTED) -> None:
        """Flag the context as cancelled; see `WorkloadContext.cancel_reason`.

        Raises ValueError if `reason` is empty.
        """
        if not reason:
            raise ValueError("a cancel reason must not be empty")
        self._ctx._cancel(reason)

    def end(self) -> None:
        """Mark the run as ended: progress it reports later is dropped."""
        self._ctx._end()


class WorkloadConfig(BaseModel):
    """What a host decides for a workload instance. JSON-safe; unknown fields are rejected."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, hide_input_in_errors=not get_debug()
    )

    executor_id: str = Field(description="The host's own id.")
    options: JsonDict = Field(
        default_factory=dict,
        description="Workload-specific settings; the workload validates them.",
    )


@dataclass(frozen=True, kw_only=True)
class WorkloadResources:
    """What the process gives a workload instance that never crosses a process.

    The GMS connection settings the workload builds its client from, and the secret
    stores.
    """

    gms: Optional["DatahubClientConfig"] = field(default=None, repr=False)
    """How to connect to DataHub, if the workload needs it."""
    secret_stores: Sequence["SecretStore"] = field(default=(), repr=False)


class WorkloadInfo(BaseModel):
    """What a workload instance runs. Unknown fields are ignored."""

    model_config = ConfigDict(
        extra="ignore", frozen=True, hide_input_in_errors=not get_debug()
    )

    name: str
    version: str
    tasks: FrozenSet[str] = Field(
        description="The tasks this instance runs; `InProcessWorkloadRunner` rejects any other."
    )
    idempotent_tasks: FrozenSet[str] = Field(
        default=frozenset(),
        description="The tasks that are safe to run again; a subset of `tasks`. Any "
        "other task is not idempotent.",
    )
    details: JsonDict = Field(default_factory=dict)

    @model_validator(mode="after")
    def _idempotent_tasks_are_tasks(self) -> Self:
        unknown = self.idempotent_tasks - self.tasks
        if unknown:
            raise ValueError(f"idempotent_tasks not in tasks: {sorted(unknown)}")
        return self


class Workload(ABC):
    """A unit of work, usually built once per process and run many times.

    Thread-safety: hosts call `run` from as many threads at once as they choose; a
    workload that is not thread-safe guards itself, e.g. with a lock. `create`,
    `describe` and `close` are never called concurrently with each other, and `close`
    is called at most once, after every run has returned. A workload must never call
    back into the runner that runs it.
    """

    @classmethod
    @abstractmethod
    def create(cls, config: WorkloadConfig, resources: WorkloadResources) -> Self:
        """Build an instance. Do heavy setup here or lazily on first run, never at import.

        Raise `WorkloadException` to classify a failure, e.g. bad credentials with
        retry NEVER. Close whatever was already built before raising.
        """

    @abstractmethod
    def describe(self) -> WorkloadInfo:
        """Return this instance's info. Must be cheap and do no I/O."""

    @abstractmethod
    def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        """Run one request. Return a `WorkloadOutput` on success; raise on failure.

        The runner logs an exception that is not a `WorkloadException` once, at ERROR
        with its traceback. It does not log a `WorkloadException` (unless its code is
        reserved, see `ErrorCode`): log what you need before raising one.
        """

    def close(self) -> None:  # noqa: B027
        """Release what `create` built. The default does nothing."""
