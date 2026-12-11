"""Runners: they run a `Workload` for a host and report each run as a `WorkloadResult`.

`WorkloadRunner` is the role a host codes against. `InProcessWorkloadRunner` runs the
workload in this process. Provisional, as `datahub.executor.workload.contract` is.
"""

import asyncio
import contextvars
import inspect
import logging
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple, Union

from datahub.executor.workload.contract import (
    CancelReason,
    ContextControl,
    ErrorCode,
    RetryClass,
    Workload,
    WorkloadCancelled,
    WorkloadContext,
    WorkloadError,
    WorkloadException,
    WorkloadInfo,
    WorkloadOutput,
    WorkloadRequest,
    WorkloadResult,
    WorkloadStatus,
)

logger = logging.getLogger(__name__)


class WorkloadRunner(ABC):
    """Runs requests for one workload and reports each run as a `WorkloadResult`.

    The role a host codes against; an implementation decides where the workload runs,
    for example in this process or in another one. Every `run_sync` call returns one
    result, also when the run is rejected, fails or is cancelled, or the runner is
    closing. A request whose `exec_id` is already in flight is REJECTED with
    RUNNER_DUPLICATE_RUN, so one `exec_id` names one run. A result's retry class is
    NEVER or SAFE: the runner resolves IF_IDEMPOTENT to SAFE if the request's task is
    one of `info.idempotent_tasks`, else NEVER, and reports any other value as NEVER,
    logged at WARNING. A call raises instead when the workload raises a
    `BaseException` that is not an `Exception` (other than `asyncio.CancelledError`,
    which is FAILED), when a logging handler raises, or when it is made on a thread
    that runs an asyncio event loop.

    `cancel`, `cancel_all` and `close` are best effort: a run stops only once
    the workload acts on the cancel, and a close can time out while runs are still in
    flight. An exception from `Workload.run` that is not a `WorkloadException`,
    including one that is re-raised, or one with a reserved code, is logged once, at
    ERROR with its traceback; any other `WorkloadException` is not logged. All methods
    are thread-safe. Hosts call `run_sync` and `close` only on a thread that
    runs no event loop.

    A runner does not mask secrets: a host that calls it directly masks
    `error.message`, `logs`, `report` and progress text before it stores or shows
    them. `datahub.executor.workload.executor.WorkloadExecutor` does that for its
    host.
    """

    @property
    @abstractmethod
    def info(self) -> WorkloadInfo:
        """What the workload runs, as its `describe()` reports it."""

    @abstractmethod
    def run_sync(
        self,
        request: WorkloadRequest,
        *,
        on_progress: Optional[Callable[[str], None]] = None,
    ) -> WorkloadResult:
        """Run `request`, blocking the calling thread, and return its result.

        `on_progress` receives the text the run passes to
        `WorkloadContext.report_progress` until `run` returns; without it, progress is
        dropped. Progress calls are serialized, and `run_sync` returns only after a
        callback in flight has finished: a callback must not block, and must not call
        `close`.
        """

    @abstractmethod
    def cancel(self, exec_id: str, reason: str = CancelReason.REQUESTED) -> bool:
        """Ask the run in flight with this `exec_id` to stop.

        Returns whether such a run was in flight.
        """

    @abstractmethod
    def cancel_all(self, reason: str = CancelReason.SHUTDOWN) -> int:
        """Ask every run in flight to stop. Returns how many runs were asked."""

    @abstractmethod
    def close(self, timeout: Optional[float] = None) -> bool:
        """Stop admitting runs, then close the workload once the runs in flight end.

        Returns False if runs were still in flight after `timeout` seconds.
        """


@dataclass(eq=False)
class _Run:
    request: WorkloadRequest
    ctx: WorkloadContext
    control: ContextControl
    unexpected: Optional[BaseException] = None


class InProcessWorkloadRunner(WorkloadRunner):
    """Runs one `Workload` instance in this process.

    `run_sync` runs the workload on the calling thread, with a copy of the caller's
    context variables.

    Admission: a run on a closing or closed runner, for a task the workload does not
    list, or with an `exec_id` already in flight is REJECTED at once and never reaches
    the workload. The runner does not limit how many runs are in flight: a host calls
    `run_sync` from as many threads as it chooses.

    Cancellation is cooperative: `cancel` and `cancel_all` set the run's context flag
    and the workload decides when to stop.

    `run` returning a `WorkloadOutput` is SUCCEEDED. Raising `WorkloadCancelled` is
    CANCELLED, `WorkloadException` is REJECTED or FAILED; both put their error, report
    and logs on the result. A `WorkloadException` with a reserved code (see
    `ErrorCode`) is FAILED with RUNNER_INVALID_OUTPUT. Any other exception (including `asyncio.CancelledError`) is FAILED with
    RUNNER_UNHANDLED_ERROR and logged at ERROR with its traceback, and returning
    anything else is FAILED with RUNNER_INVALID_OUTPUT. A `BaseException` that is not
    an `Exception` (e.g. `KeyboardInterrupt`) is logged at ERROR with its traceback and
    re-raised once the run is no longer in flight.

    The runner takes ownership of the workload and closes it in `close`. All methods
    are thread-safe.
    """

    def __init__(self, workload: Workload, *, name: Optional[str] = None) -> None:
        """Take ownership of `workload`. `name` labels log lines; it defaults to
        `describe().name`.

        Raises TypeError if `workload` is not a `Workload`. Closes the workload and
        re-raises if its `run` is a coroutine function (TypeError), or `describe()`
        raises or does not return a `WorkloadInfo` (TypeError).
        """
        if not isinstance(workload, Workload):
            raise TypeError(f"expected a Workload, got {_type_name(workload)}")
        try:
            if inspect.iscoroutinefunction(type(workload).run):
                raise TypeError(
                    f"{type(workload).__qualname__}.run must be a sync function"
                )
            info = workload.describe()
            if not isinstance(info, WorkloadInfo):
                raise TypeError(f"describe() returned {_type_name(info)}")
        except BaseException:
            _close_workload(workload, name or type(workload).__qualname__)
            raise
        self._workload = workload
        self._info = info
        self._name = name or info.name
        self._cond = threading.Condition()
        self._accepting = True
        self._closed = False
        self._closer: Optional[int] = None
        self._runs: Dict[str, _Run] = {}

    @property
    def info(self) -> WorkloadInfo:
        """The workload's `describe()`, read once when the runner was built."""
        return self._info

    @property
    def in_flight(self) -> int:
        """Runs admitted and not yet released."""
        return len(self._runs)

    def run_sync(
        self,
        request: WorkloadRequest,
        *,
        on_progress: Optional[Callable[[str], None]] = None,
    ) -> WorkloadResult:
        """Run `request` on the calling thread and return its result.

        Raises RuntimeError if the calling thread runs an asyncio event loop.
        """
        _refuse_in_event_loop("run_sync")
        admitted: Union[_Run, WorkloadResult, None] = None
        try:
            admitted = self._admit(request, on_progress)
            if isinstance(admitted, WorkloadResult):
                return admitted
            return contextvars.copy_context().run(self._call, admitted)
        finally:
            if isinstance(admitted, _Run):
                try:
                    admitted.control.end()
                finally:
                    try:
                        _log_unexpected(self._name, admitted)
                    finally:
                        self._release(admitted)

    def cancel(self, exec_id: str, reason: str = CancelReason.REQUESTED) -> bool:
        with self._cond:
            run = self._runs.get(exec_id)
            if run is not None:
                run.control.cancel(reason)
            return run is not None

    def cancel_all(self, reason: str = CancelReason.SHUTDOWN) -> int:
        with self._cond:
            return _flag(list(self._runs.values()), reason)

    def close(self, timeout: Optional[float] = None) -> bool:
        """Stop admitting runs, wait for runs in flight, then close the workload once.

        Does not cancel: call `cancel_all` first to ask runs to stop. Returns False if
        runs are still in flight, or another `close` is still closing the workload,
        after `timeout` seconds, logged at WARNING (at DEBUG when `timeout` is 0); the
        runner then stays closing and a later `close` can finish. `timeout` bounds only
        the wait, not the workload's `close`. A `close` on the thread that is already
        closing the workload (e.g. from a signal handler) returns False at once.
        Returns True once the workload is closed. A workload `close` that raises is
        logged. Raises RuntimeError if the calling thread runs an asyncio event loop.
        """
        _refuse_in_event_loop("close")
        with self._cond:
            self._accepting = False
            if self._closer == threading.get_ident():
                return False
            ready = self._cond.wait_for(
                lambda: not self._runs and self._closer is None, timeout
            )
            pending = sorted(self._runs)
            close_workload = ready and not self._closed
            if close_workload:
                self._closed = True
                self._closer = threading.get_ident()
        if not ready:
            level = logging.DEBUG if timeout == 0 else logging.WARNING
            if pending:
                logger.log(
                    level,
                    "%s: close timed out with runs in flight: %s",
                    self._name,
                    pending,
                )
            else:
                logger.log(
                    level,
                    "%s: close timed out while another close closes the workload",
                    self._name,
                )
            return False
        if close_workload:
            try:
                _close_workload(self._workload, self._name)
            finally:
                with self._cond:
                    self._closer = None
                    self._cond.notify_all()
        return True

    def _admit(
        self,
        request: WorkloadRequest,
        on_progress: Optional[Callable[[str], None]],
    ) -> Union[_Run, WorkloadResult]:
        with self._cond:
            if not self._accepting:
                error = _error(
                    ErrorCode.RUNNER_UNAVAILABLE, "the runner is closing or closed"
                )
            elif request.task not in self._info.tasks:
                error = _error(
                    ErrorCode.RUNNER_INVALID_REQUEST, f"unknown task {request.task!r}"
                )
            elif request.exec_id in self._runs:
                error = _error(
                    ErrorCode.RUNNER_DUPLICATE_RUN,
                    f"a run with exec_id {request.exec_id!r} is already in flight",
                )
            else:
                ctx = WorkloadContext(request, on_progress=on_progress)
                run = _Run(request, ctx, ContextControl(ctx))
                self._runs[request.exec_id] = run
                return run
        if error.code == ErrorCode.RUNNER_DUPLICATE_RUN:
            logger.warning(
                "%s: run %s (%s) rejected: a run with this exec_id is in flight",
                self._name,
                request.exec_id,
                request.task,
            )
        return self._result(request, 0, WorkloadStatus.REJECTED, error, None)

    def _call(self, run: _Run) -> WorkloadResult:
        request = run.request
        logger.debug(
            "%s: run %s (%s) started", self._name, request.exec_id, request.task
        )
        started = time.monotonic()
        try:
            output: object = self._workload.run(request, run.ctx)
        except (Exception, asyncio.CancelledError) as e:
            if not isinstance(e, WorkloadException) or _has_reserved_code(e):
                run.unexpected = e
            result = self._finish(request, started, None, e)
        except BaseException as e:
            run.unexpected = e
            raise
        else:
            result = self._finish(request, started, output, None)
        logger.debug(
            "%s: run %s (%s) ended %s in %d ms",
            self._name,
            request.exec_id,
            request.task,
            result.status
            if result.error is None
            else f"{result.status} {result.error.code}",
            result.duration_ms,
        )
        return result

    def _release(self, run: _Run) -> None:
        with self._cond:
            del self._runs[run.request.exec_id]
            self._cond.notify_all()

    def _finish(
        self,
        request: WorkloadRequest,
        started: float,
        output: object,
        exc: Optional[BaseException],
    ) -> WorkloadResult:
        duration_ms = int((time.monotonic() - started) * 1000)
        try:
            return self._result(request, duration_ms, *_classify(output, exc))
        except Exception as e:
            if isinstance(exc, WorkloadException):
                logger.error(
                    "%s: run %s (%s): could not build the result of its %s; dropped "
                    "its report and logs",
                    self._name,
                    request.exec_id,
                    request.task,
                    _type_name(exc),
                    exc_info=True,
                )
                try:
                    status, error, _ = _classify(None, exc)
                    return self._result(request, duration_ms, status, error, None)
                except Exception:
                    pass
            error = _error(
                ErrorCode.RUNNER_UNHANDLED_ERROR,
                f"could not build the result: {_type_name(e)}",
            )
            return self._result(
                request, duration_ms, WorkloadStatus.FAILED, error, None
            )

    def _result(
        self,
        request: WorkloadRequest,
        duration_ms: int,
        status: str,
        error: Optional[WorkloadError],
        source: Union[WorkloadOutput, WorkloadException, None],
    ) -> WorkloadResult:
        output = source if isinstance(source, WorkloadOutput) else None
        if error is not None and error.retry not in (RetryClass.NEVER, RetryClass.SAFE):
            safe = False
            if error.retry == RetryClass.IF_IDEMPOTENT:
                safe = request.task in self._info.idempotent_tasks
            else:
                logger.warning(
                    "%s: run %s (%s) raised the unknown retry class %r; reported as NEVER",
                    self._name,
                    request.exec_id,
                    request.task,
                    error.retry,
                )
            retry = RetryClass.SAFE if safe else RetryClass.NEVER
            error = error.model_copy(update={"retry": retry.value})
        return WorkloadResult(
            exec_id=request.exec_id,
            task=request.task,
            attempt=request.attempt,
            status=status,
            outcome=output.outcome if output else None,
            error=error,
            report=source.report if source is not None else None,
            logs=source.logs if source is not None else None,
            details=output.details if output else {},
            workload_version=self._info.version,
            duration_ms=duration_ms,
        )


def _classify(
    output: object, exc: Optional[BaseException]
) -> Tuple[
    str, Optional[WorkloadError], Union[WorkloadOutput, WorkloadException, None]
]:
    if isinstance(exc, WorkloadCancelled):
        return WorkloadStatus.CANCELLED, exc.error, exc
    if isinstance(exc, WorkloadException):
        if _has_reserved_code(exc):
            error = _error(
                ErrorCode.RUNNER_INVALID_OUTPUT,
                f"run raised the reserved code {exc.code!r}: {exc.message}",
            )
            return WorkloadStatus.FAILED, error, exc
        status = WorkloadStatus.REJECTED if exc.rejected else WorkloadStatus.FAILED
        return status, exc.error, exc
    if exc is not None:
        error = _error(
            ErrorCode.RUNNER_UNHANDLED_ERROR, str(exc), exception_type=_type_name(exc)
        )
        return WorkloadStatus.FAILED, error, None
    if isinstance(output, WorkloadOutput):
        return WorkloadStatus.SUCCEEDED, None, output
    if inspect.iscoroutine(output):
        output.close()
    returned_type = _type_name(output)
    error = _error(
        ErrorCode.RUNNER_INVALID_OUTPUT,
        f"run returned {returned_type}, not a WorkloadOutput",
        returned_type=returned_type,
    )
    return WorkloadStatus.FAILED, error, None


_RETRY: Dict[str, str] = {
    ErrorCode.RUNNER_INVALID_REQUEST: RetryClass.NEVER,
    ErrorCode.RUNNER_UNAVAILABLE: RetryClass.SAFE,
    ErrorCode.RUNNER_DUPLICATE_RUN: RetryClass.NEVER,
    ErrorCode.RUNNER_UNHANDLED_ERROR: RetryClass.IF_IDEMPOTENT,
    ErrorCode.RUNNER_INVALID_OUTPUT: RetryClass.NEVER,
}


def _error(code: str, message: str, **details: str) -> WorkloadError:
    return WorkloadError(
        code=code, message=message, retry=_RETRY[code], details=details
    )


def _has_reserved_code(exc: WorkloadException) -> bool:
    error = getattr(exc, "error", None)
    return (
        not isinstance(exc, WorkloadCancelled)
        and isinstance(error, WorkloadError)
        and error.code.startswith("RUNNER_")
    )


def _flag(runs: List[_Run], reason: str) -> int:
    for run in runs:
        run.control.cancel(reason)
    return len(runs)


def _type_name(value: object) -> str:
    return f"{type(value).__module__}.{type(value).__qualname__}"


def _refuse_in_event_loop(method: str) -> None:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RuntimeError(
        f"WorkloadRunner.{method} would block the running event loop; "
        "call it from a thread that runs no event loop"
    )


def _close_workload(workload: Workload, name: str) -> None:
    try:
        workload.close()
    except Exception:
        logger.exception("%s: closing the workload failed", name)


def _log_unexpected(name: str, run: _Run) -> None:
    if run.unexpected is not None:
        logger.error(
            "%s: run %s (%s) raised an unexpected exception",
            name,
            run.request.exec_id,
            run.request.task,
            exc_info=run.unexpected,
        )
