"""Runners: they run a `Workload` for a host and report each run as a `WorkloadResult`.

`WorkloadRunner` is the role a host codes against. `InProcessWorkloadRunner` runs the
workload in this process, in a sync or an async host.
"""

import asyncio
import contextvars
import inspect
import logging
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    List,
    Optional,
    Tuple,
    TypeVar,
    Union,
)

import anyio
import anyio.lowlevel
import anyio.to_thread

from datahub.executor.workload.contract import (
    CancelReason,
    ContextControl,
    ErrorCode,
    ErrorLayer,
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

_W = TypeVar("_W", bound=Workload)
_T = TypeVar("_T")


class WorkloadRunner(ABC):
    """Runs requests for one workload and reports each run as a `WorkloadResult`.

    The role a host codes against; an implementation decides where the workload runs,
    for example in this process or in another one. Every `run_sync` and `run_async`
    call returns one result, also when the run is rejected, fails or is cancelled, or
    the runner is closing. A call raises instead when its caller is cancelled, when the
    workload raises a `BaseException` that is not an `Exception`, or when the call
    cannot start: `run_sync` or `close` on a thread that runs an asyncio event loop,
    or a worker thread that fails to start.

    `cancel`, `cancel_all`, `close` and `aclose` are best effort: a run stops only once
    the workload acts on the cancel, and a close can time out while runs are still in
    flight. An exception from `Workload.run` that is not a `WorkloadException` is
    logged once, at ERROR with its traceback; a `WorkloadException` is not logged. All
    methods are thread-safe. Hosts call `run_sync` and `close` only on a thread that
    runs no event loop.
    """

    @abstractmethod
    def run_sync(self, request: WorkloadRequest) -> WorkloadResult:
        """Run `request`, blocking the calling thread, and return its result."""

    @abstractmethod
    async def run_async(self, request: WorkloadRequest) -> WorkloadResult:
        """Run `request` without blocking the event loop and return its result."""

    @abstractmethod
    def cancel(self, exec_id: str, reason: str = CancelReason.REQUESTED) -> int:
        """Ask every run in flight with this `exec_id` to stop.

        Returns how many runs were asked.
        """

    @abstractmethod
    def cancel_all(self, reason: str = CancelReason.SHUTDOWN) -> int:
        """Ask every run in flight to stop. Returns how many runs were asked."""

    @abstractmethod
    def close(self, timeout: Optional[float] = None) -> bool:
        """Stop admitting runs, then close the workload once the runs in flight end.

        Returns False if runs were still in flight after `timeout` seconds.
        """

    @abstractmethod
    async def aclose(self, timeout: Optional[float] = None) -> bool:
        """`close` for async hosts."""


@dataclass(eq=False)
class _Run:
    request: WorkloadRequest
    ctx: WorkloadContext
    control: ContextControl
    started: bool = False
    given_up: bool = False
    finished: bool = False
    abandoned: bool = False
    unexpected: Optional[BaseException] = None


class InProcessWorkloadRunner(WorkloadRunner, Generic[_W]):
    """Runs one `Workload` instance in this process.

    Sync hosts call `run_sync`, which runs the workload on the calling thread. Async
    hosts call `run_async`, which runs it on an anyio worker thread while the event
    loop keeps going, never through anyio's shared default thread limiter; they build
    the runner with `astart` and close it with `aclose`.

    Admission: a run on a closing or closed runner, a task the workload does not
    list, or a run beyond `info.max_concurrency` runs in flight is REJECTED at once,
    never queued, and never reaches the workload. A slot is held until the workload's
    `run` call returns.

    Cancellation is cooperative: `cancel` and `cancel_all` set the run's context flag
    and the workload decides when to stop. When the caller of `run_async` is
    cancelled, the cancel propagates at once. A run that has not started then never
    starts and frees its slot. A run that has started is abandoned: it is flagged with
    `CancelReason.ABANDONED`, logged at WARNING, and keeps its thread and its slot
    until `run` returns. `abandoned` counts such runs. Abandoned runs that ignore the
    flag can hold every slot, so that every new run is RUNTIME_BUSY, and they delay a
    normal interpreter exit, because Python waits for the threads. A host that
    abandons runs should restart the process or exit with `os._exit` while
    `abandoned` is non-zero. anyio 4.15 and earlier also keep one idle worker thread,
    until the event loop ends, for each call cancelled just after its hand-off.

    `run` returning a `WorkloadOutput` is SUCCEEDED. Raising `WorkloadCancelled` is
    CANCELLED, `WorkloadException` is REJECTED or FAILED with its error, any other
    exception (including `asyncio.CancelledError`) is FAILED with UNHANDLED_ERROR and
    logged at ERROR with its traceback, and returning anything else is FAILED with
    INVALID_OUTPUT. A `BaseException` that is not an `Exception` (e.g.
    `KeyboardInterrupt`) is re-raised after the slot is released, or, if the run was
    abandoned, logged at ERROR with its traceback.

    The runner takes ownership of the workload and closes it in `close`. All methods
    are thread-safe.
    """

    def __init__(self, workload: _W, *, name: Optional[str] = None) -> None:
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
        self._abandoned = 0
        self._runs: List[_Run] = []

    @classmethod
    async def astart(
        cls, factory: Callable[[], _W], *, name: Optional[str] = None
    ) -> "InProcessWorkloadRunner[_W]":
        """Build the workload with `factory()`, and then the runner, on a worker thread.

        For async hosts: the event loop keeps running while the workload builds.
        Exceptions from `factory` and from the constructor propagate unchanged. If the
        caller is cancelled first, the cancel propagates at once and the workload is
        closed on another thread as soon as it is built. The workload is never closed
        on the event loop's thread.
        """
        lock = threading.Lock()
        built: List[InProcessWorkloadRunner[_W]] = []
        given_up = False

        def build() -> Union["InProcessWorkloadRunner[_W]", Exception]:
            try:
                runner = cls(factory(), name=name)
            except Exception as e:
                return e
            with lock:
                if not given_up:
                    built.append(runner)
                    return runner
            _close_unclaimed(runner)
            return runner

        try:
            built_or_error = await _in_worker_thread(build)
        except BaseException:
            with lock:
                given_up = True
                unclaimed = built.pop() if built else None
            if unclaimed is not None:
                try:
                    threading.Thread(
                        target=_close_unclaimed, args=(unclaimed,), daemon=False
                    ).start()
                except Exception:
                    logger.exception(
                        "%s: could not start a thread to close the workload",
                        unclaimed._name,
                    )
            raise
        if isinstance(built_or_error, Exception):
            raise built_or_error
        return built_or_error

    @property
    def workload(self) -> _W:
        return self._workload

    @property
    def info(self) -> WorkloadInfo:
        """The workload's `describe()`, read once when the runner was built."""
        return self._info

    @property
    def in_flight(self) -> int:
        """Runs holding a slot, including abandoned ones."""
        return len(self._runs)

    @property
    def abandoned(self) -> int:
        """Abandoned runs whose `run` call has not returned yet."""
        return self._abandoned

    def run_sync(self, request: WorkloadRequest) -> WorkloadResult:
        """Run `request` on the calling thread and return its result.

        Raises RuntimeError if the calling thread runs an asyncio event loop: use
        `run_async`.
        """
        _refuse_in_event_loop("run_sync", "run_async")
        admitted: Union[_Run, WorkloadResult, None] = None
        try:
            admitted = self._admit(request)
            if isinstance(admitted, WorkloadResult):
                return admitted
            return contextvars.copy_context().run(self._call, admitted)
        finally:
            if isinstance(admitted, _Run):
                try:
                    _log_unexpected(self._name, admitted)
                finally:
                    self._release(admitted)

    async def run_async(self, request: WorkloadRequest) -> WorkloadResult:
        """Run `request` on a worker thread and return its result.

        Every call yields to the event loop at least once, also when the run is
        REJECTED. If the caller is cancelled, the cancel propagates at once and a run
        that has started is abandoned (see the class docstring).
        """
        admitted: Union[_Run, WorkloadResult, None] = None
        try:
            admitted = self._admit(request)
            if isinstance(admitted, WorkloadResult):
                await anyio.lowlevel.checkpoint()
                return admitted
            result = await _in_worker_thread(self._call_in_thread, admitted)
        except BaseException as e:
            if isinstance(admitted, _Run):
                try:
                    self._give_up(admitted)
                except Exception:
                    # Raises the caller's exception, not the failed log call's.
                    raise e  # noqa: B904
            raise
        assert result is not None
        return result

    def cancel(self, exec_id: str, reason: str = CancelReason.REQUESTED) -> int:
        with self._cond:
            runs = [run for run in self._runs if run.request.exec_id == exec_id]
            return _flag(runs, reason)

    def cancel_all(self, reason: str = CancelReason.SHUTDOWN) -> int:
        with self._cond:
            return _flag(self._runs, reason)

    def close(self, timeout: Optional[float] = None) -> bool:
        """Stop admitting runs, wait for runs in flight, then close the workload once.

        Does not cancel: call `cancel_all` first to ask runs to stop. Returns False if
        runs are still in flight, or another `close` is still closing the workload,
        after `timeout` seconds; the runner then stays closing and a later `close`
        can finish. `timeout` bounds only the wait, not the workload's `close`. A
        `close` on the thread that is already closing the workload (from
        `Workload.close` or a signal handler) returns False at once. Returns True once
        the workload is closed. A workload `close` that raises is logged. Raises
        RuntimeError if the calling thread runs an asyncio event loop: use `aclose`.
        """
        _refuse_in_event_loop("close", "aclose")
        with self._cond:
            self._accepting = False
            if self._closer == threading.get_ident():
                return False
            ready = self._cond.wait_for(
                lambda: not self._runs and self._closer is None, timeout
            )
            pending = sorted(run.request.exec_id for run in self._runs)
            close_workload = ready and not self._closed
            if close_workload:
                self._closed = True
                self._closer = threading.get_ident()
        if not ready:
            if pending:
                logger.warning(
                    "%s: close timed out with runs in flight: %s", self._name, pending
                )
            else:
                logger.warning(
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

    async def aclose(self, timeout: Optional[float] = None) -> bool:
        """`close` for async hosts: waits on a worker thread, not on the event loop.

        Admission stops before the first await. Bound the wait with `timeout`: if the
        caller is cancelled, the cancel propagates at once, and a close that has
        started keeps waiting on its thread. One cancelled before it started leaves
        the workload open: call `aclose` again, or `close`.
        """
        with self._cond:
            self._accepting = False
        return await _in_worker_thread(self.close, timeout)

    def _admit(self, request: WorkloadRequest) -> Union[_Run, WorkloadResult]:
        with self._cond:
            if not self._accepting:
                error = _error(
                    ErrorCode.RUNTIME_UNAVAILABLE, "the runner is closing or closed"
                )
            elif request.task not in self._info.tasks:
                error = _error(
                    ErrorCode.INVALID_REQUEST, f"unknown task {request.task!r}"
                )
            elif len(self._runs) >= self._info.max_concurrency:
                error = _error(
                    ErrorCode.RUNTIME_BUSY,
                    f"all {self._info.max_concurrency} slots are in use, "
                    f"{self._abandoned} by abandoned runs",
                )
            else:
                ctx = WorkloadContext(request)
                run = _Run(request, ctx, ContextControl(ctx))
                self._runs.append(run)
                return run
        if error.code == ErrorCode.RUNTIME_BUSY:
            logger.warning(
                "%s: run %s rejected, %s", self._name, request.exec_id, error.message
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
            if not isinstance(e, WorkloadException):
                run.unexpected = e
            result = self._finish(request, started, None, e)
        else:
            result = self._finish(request, started, output, None)
        logger.debug(
            "%s: run %s (%s) ended %s in %d ms",
            self._name,
            request.exec_id,
            request.task,
            result.status,
            result.duration_ms,
        )
        return result

    def _call_in_thread(self, run: _Run) -> Optional[WorkloadResult]:
        with self._cond:
            if run.given_up:
                return None
            run.started = True
        result: Optional[WorkloadResult] = None
        try:
            result = self._call(run)
            return result
        except BaseException as e:
            with self._cond:
                run.finished = True
                if not run.abandoned:
                    raise
            if run.unexpected is None:
                run.unexpected = e
            return None
        finally:
            with self._cond:
                run.finished = True
            try:
                if run.abandoned:
                    _log_abandoned_end(self._name, run, result)
                else:
                    _log_unexpected(self._name, run)
            finally:
                self._release(run)

    def _give_up(self, run: _Run) -> None:
        with self._cond:
            if run.finished:
                return
            if not run.started:
                run.given_up = True
                self._free_slot(run)
                return
            run.abandoned = True
            self._abandoned += 1
            run.control.cancel(CancelReason.ABANDONED)
        logger.warning(
            "%s: run %s abandoned, its caller went away; it keeps its slot until it "
            "returns",
            self._name,
            run.request.exec_id,
        )

    def _release(self, run: _Run) -> None:
        with self._cond:
            run.finished = True
            self._free_slot(run)
            if run.abandoned:
                self._abandoned -= 1

    def _free_slot(self, run: _Run) -> None:
        self._runs.remove(run)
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
            error = _error(
                ErrorCode.UNHANDLED_ERROR,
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
        output: Optional[WorkloadOutput],
    ) -> WorkloadResult:
        return WorkloadResult(
            exec_id=request.exec_id,
            task=request.task,
            attempt=request.attempt,
            status=status,
            outcome=output.outcome if output else None,
            error=error,
            report=output.report if output else None,
            details=output.details if output else {},
            workload_version=self._info.version,
            duration_ms=duration_ms,
        )


def _classify(
    output: object, exc: Optional[BaseException]
) -> Tuple[str, Optional[WorkloadError], Optional[WorkloadOutput]]:
    if isinstance(exc, WorkloadCancelled):
        return WorkloadStatus.CANCELLED, exc.error, None
    if isinstance(exc, WorkloadException):
        status = WorkloadStatus.REJECTED if exc.rejected else WorkloadStatus.FAILED
        return status, exc.error, None
    if exc is not None:
        error = _error(
            ErrorCode.UNHANDLED_ERROR, str(exc), exception_type=_type_name(exc)
        )
        return WorkloadStatus.FAILED, error, None
    if isinstance(output, WorkloadOutput):
        return WorkloadStatus.SUCCEEDED, None, output
    if inspect.iscoroutine(output):
        output.close()
    returned_type = _type_name(output)
    error = _error(
        ErrorCode.INVALID_OUTPUT,
        f"run returned {returned_type}, not a WorkloadOutput",
        returned_type=returned_type,
    )
    return WorkloadStatus.FAILED, error, None


_LAYER_AND_RETRY: Dict[str, Tuple[str, str]] = {
    ErrorCode.INVALID_REQUEST: (ErrorLayer.REQUEST, RetryClass.NEVER),
    ErrorCode.RUNTIME_BUSY: (ErrorLayer.PLATFORM, RetryClass.SAFE),
    ErrorCode.RUNTIME_UNAVAILABLE: (ErrorLayer.PLATFORM, RetryClass.SAFE),
    ErrorCode.UNHANDLED_ERROR: (ErrorLayer.WORKLOAD, RetryClass.IF_IDEMPOTENT),
    ErrorCode.INVALID_OUTPUT: (ErrorLayer.WORKLOAD, RetryClass.NEVER),
}


def _error(code: str, message: str, **details: str) -> WorkloadError:
    layer, retry = _LAYER_AND_RETRY[code]
    return WorkloadError(
        code=code, message=message, layer=layer, retry=retry, details=details
    )


def _flag(runs: List[_Run], reason: str) -> int:
    for run in runs:
        run.control.cancel(reason)
    return len(runs)


async def _in_worker_thread(fn: Callable[..., _T], *args: object) -> _T:
    # A shared limiter can wait forever when one runner is used from two event loops.
    return await anyio.to_thread.run_sync(
        fn, *args, abandon_on_cancel=True, limiter=anyio.CapacityLimiter(1)
    )


def _type_name(value: object) -> str:
    return f"{type(value).__module__}.{type(value).__qualname__}"


def _refuse_in_event_loop(method: str, alternative: str) -> None:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RuntimeError(
        f"WorkloadRunner.{method} would block the running event loop; "
        f"await {alternative} instead"
    )


def _close_workload(workload: Workload, name: str) -> None:
    try:
        workload.close()
    except Exception:
        logger.exception("%s: closing the workload failed", name)


def _close_unclaimed(runner: "InProcessWorkloadRunner[Any]") -> None:
    logger.info("%s: closing the workload, its start was cancelled", runner._name)
    _close_workload(runner.workload, runner._name)


def _log_unexpected(name: str, run: _Run) -> None:
    if run.unexpected is not None:
        logger.error(
            "%s: run %s (%s) raised an unexpected exception",
            name,
            run.request.exec_id,
            run.request.task,
            exc_info=run.unexpected,
        )


def _log_abandoned_end(name: str, run: _Run, result: Optional[WorkloadResult]) -> None:
    if result is None:
        level, ended = logging.WARNING, "by raising"
    elif result.error is None:
        level, ended = logging.DEBUG, result.status
    else:
        level, ended = logging.WARNING, f"{result.status} {result.error.code}"
    if run.unexpected is not None:
        level = logging.ERROR
    logger.log(
        level,
        "%s: abandoned run %s ended %s",
        name,
        run.request.exec_id,
        ended,
        exc_info=run.unexpected,
    )
