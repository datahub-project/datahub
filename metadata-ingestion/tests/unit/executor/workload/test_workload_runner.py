import asyncio
import contextvars
import gc
import inspect
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Coroutine, Dict, Iterator, List, NoReturn, Optional

import anyio
import anyio.to_thread
import pytest
from typing_extensions import Self

from datahub.executor.workload import runner as runner_module
from datahub.executor.workload.contract import (
    CancelReason,
    ErrorCode,
    ErrorLayer,
    RetryClass,
    Workload,
    WorkloadCancelled,
    WorkloadConfig,
    WorkloadContext,
    WorkloadException,
    WorkloadInfo,
    WorkloadOutput,
    WorkloadRequest,
    WorkloadResources,
    WorkloadResult,
    WorkloadStatus,
)
from datahub.executor.workload.runner import InProcessWorkloadRunner, WorkloadRunner

TIMEOUT = 30.0
HOSTS = ["sync", "async"]
Behaviour = Callable[[WorkloadRequest, WorkloadContext], Any]


def _ok(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
    return WorkloadOutput(outcome="done", report={"rows": 1}, details={"k": "v"})


def _ok_unless_cancelled(
    request: WorkloadRequest, ctx: WorkloadContext
) -> WorkloadOutput:
    ctx.raise_if_cancelled()
    return _ok(request, ctx)


def _raises(exc: BaseException) -> Behaviour:
    def behaviour(request: WorkloadRequest, ctx: WorkloadContext) -> NoReturn:
        raise exc

    return behaviour


class _Workload(Workload):
    def __init__(self, behaviour: Behaviour = _ok, *, slots: int = 1) -> None:
        self._behaviour = behaviour
        self._slots = slots
        self.calls = 0
        self.closes = 0
        self.closed = threading.Event()
        self.closed_on: Optional[threading.Thread] = None

    @classmethod
    def create(cls, config: WorkloadConfig, resources: WorkloadResources) -> Self:
        return cls(slots=config.max_concurrency)

    def describe(self) -> WorkloadInfo:
        return WorkloadInfo(
            name="probe",
            version="1.0",
            tasks=frozenset({"task"}),
            max_concurrency=self._slots,
        )

    def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        self.calls += 1
        return self._behaviour(request, ctx)

    def close(self) -> None:
        self.closes += 1
        self.closed_on = threading.current_thread()
        self.closed.set()


class _Gate:
    """Holds runs until released; `entered` lets the test wait until they all arrive."""

    def __init__(self, runs: int = 1, then: Behaviour = _ok_unless_cancelled) -> None:
        self.entered = threading.Barrier(runs + 1)
        self.release = threading.Event()
        self._then = then

    def __call__(self, request: WorkloadRequest, ctx: WorkloadContext) -> Any:
        self.entered.wait(TIMEOUT)
        assert self.release.wait(TIMEOUT)
        return self._then(request, ctx)


def _cancel_reason(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
    return WorkloadOutput(outcome=ctx.cancel_reason)


def _request(exec_id: str = "exec-1", task: str = "task") -> WorkloadRequest:
    return WorkloadRequest(task=task, exec_id=exec_id, attempt=2)


def _run(runner: WorkloadRunner, request: WorkloadRequest, host: str) -> WorkloadResult:
    if host == "sync":
        return runner.run_sync(request)
    return asyncio.run(runner.run_async(request))


def _error(code: str, layer: str, retry: str, **fields: object) -> Dict[str, object]:
    return {"code": code, "layer": layer, "retry": retry, **fields}


async def _off_loop(wait: Callable[[float], object]) -> None:
    await anyio.to_thread.run_sync(wait, TIMEOUT)


def _runner_logs(caplog: pytest.LogCaptureFixture) -> List[logging.LogRecord]:
    return [r for r in caplog.records if r.name == runner_module.logger.name]


class _Abort(BaseException):
    pass


class _Rejected(Exception):
    pass


class _Unprintable(Exception):
    def __str__(self) -> str:
        raise ValueError("no text")


class _FilterFailed(Exception):
    pass


@pytest.fixture
def raising_log_filter() -> Iterator[None]:
    """Makes every runner log call at WARNING or above raise `_FilterFailed`."""

    def raise_from_warning(record: logging.LogRecord) -> bool:
        if record.levelno >= logging.WARNING:
            raise _FilterFailed()
        return True

    runner_module.logger.addFilter(raise_from_warning)
    try:
        yield
    finally:
        runner_module.logger.removeFilter(raise_from_warning)


UNHANDLED = (ErrorCode.UNHANDLED_ERROR, ErrorLayer.WORKLOAD, RetryClass.IF_IDEMPOTENT)
ROWS = [
    pytest.param(_ok, WorkloadStatus.SUCCEEDED, None, id="output"),
    pytest.param(
        lambda r, c: "text",
        WorkloadStatus.FAILED,
        _error(
            ErrorCode.INVALID_OUTPUT,
            ErrorLayer.WORKLOAD,
            RetryClass.NEVER,
            details={"returned_type": "builtins.str"},
        ),
        id="not-an-output",
    ),
    pytest.param(
        _raises(WorkloadCancelled()),
        WorkloadStatus.CANCELLED,
        WorkloadCancelled().error.model_dump(),
        id="cancelled",
    ),
    pytest.param(
        _raises(
            WorkloadException(
                "BAD_ARGS", "bad", layer="request", retry="never", rejected=True
            )
        ),
        WorkloadStatus.REJECTED,
        _error("BAD_ARGS", "request", "never", message="bad", details={}),
        id="rejected",
    ),
    pytest.param(
        _raises(WorkloadException("DOWN", "down", layer="workload", retry="safe")),
        WorkloadStatus.FAILED,
        _error("DOWN", "workload", "safe", message="down", details={}),
        id="workload-exception",
    ),
    pytest.param(
        _raises(ValueError("boom")),
        WorkloadStatus.FAILED,
        _error(
            *UNHANDLED,
            message="boom",
            details={"exception_type": "builtins.ValueError"},
        ),
        id="exception",
    ),
    pytest.param(
        _raises(asyncio.CancelledError("from a library")),
        WorkloadStatus.FAILED,
        _error(
            *UNHANDLED,
            message="from a library",
            details={"exception_type": "asyncio.exceptions.CancelledError"},
        ),
        id="cancelled-error-from-run",
    ),
    pytest.param(
        _raises(_Unprintable()),
        WorkloadStatus.FAILED,
        _error(*UNHANDLED),
        id="result-cannot-be-built",
    ),
]


@pytest.mark.parametrize("host", HOSTS)
@pytest.mark.parametrize("behaviour, status, error", ROWS)
def test_how_a_run_ends_maps_to_one_result(
    host: str, behaviour: Behaviour, status: str, error: Optional[Dict[str, object]]
) -> None:
    runner = InProcessWorkloadRunner(_Workload(behaviour))

    result = _run(runner, _request(), host)

    assert result.status == status
    if error is None:
        assert result.error is None
    else:
        assert result.error is not None
        assert result.error.model_dump(include=set(error)) == error
    assert (result.exec_id, result.task, result.attempt) == ("exec-1", "task", 2)
    assert result.workload_version == "1.0"
    if status == WorkloadStatus.SUCCEEDED:
        assert (result.outcome, result.report, result.details) == (
            "done",
            {"rows": 1},
            {"k": "v"},
        )
    assert runner.in_flight == 0


@pytest.mark.parametrize("host", HOSTS)
def test_a_returned_coroutine_is_closed(host: str) -> None:
    returned: List[Coroutine[Any, Any, None]] = []

    async def forgotten_await() -> None:
        pass

    def behaviour(request: WorkloadRequest, ctx: WorkloadContext) -> object:
        returned.append(forgotten_await())
        return returned[0]

    result = _run(InProcessWorkloadRunner(_Workload(behaviour)), _request(), host)

    assert result.error is not None
    assert result.error.code == ErrorCode.INVALID_OUTPUT
    assert inspect.getcoroutinestate(returned[0]) == inspect.CORO_CLOSED


@pytest.mark.parametrize("host", HOSTS)
def test_base_exception_propagates_with_the_slot_released(host: str) -> None:
    runner = InProcessWorkloadRunner(_Workload(_raises(_Abort())))

    with pytest.raises(_Abort):
        _run(runner, _request(), host)

    assert (runner.in_flight, runner.abandoned) == (0, 0)


@pytest.mark.parametrize("host", HOSTS)
@pytest.mark.parametrize(
    "exc, logged",
    [
        (ValueError("boom"), True),
        (_Unprintable(), True),
        (WorkloadException("DOWN", "down", layer="workload", retry="safe"), False),
        (WorkloadCancelled(), False),
    ],
)
def test_only_an_unexpected_exception_is_logged_once_with_its_traceback(
    host: str, exc: Exception, logged: bool, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=runner_module.logger.name)

    _run(InProcessWorkloadRunner(_Workload(_raises(exc))), _request(), host)

    records = [r for r in _runner_logs(caplog) if r.levelno > logging.DEBUG]
    assert [(r.levelno, r.exc_info[1] if r.exc_info else None) for r in records] == (
        [(logging.ERROR, exc)] if logged else []
    )


@pytest.mark.parametrize("host", HOSTS)
@pytest.mark.usefixtures("raising_log_filter")
def test_a_log_call_that_raises_still_frees_the_slot(host: str) -> None:
    def fail_first(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        if request.exec_id == "exec-1":
            raise ValueError("boom")
        return _ok(request, ctx)

    workload = _Workload(fail_first)
    runner = InProcessWorkloadRunner(workload)

    with pytest.raises(_FilterFailed):
        _run(runner, _request("exec-1"), host)

    assert runner.in_flight == 0
    assert _run(runner, _request("exec-2"), host).succeeded
    assert runner.close(TIMEOUT)
    assert workload.closes == 1


@pytest.mark.usefixtures("raising_log_filter")
async def test_a_log_call_that_raises_keeps_the_callers_cancel() -> None:
    gate = _Gate(then=_raises(ValueError("late")))
    workload = _Workload(gate)
    runner = InProcessWorkloadRunner(workload)

    await _cancel_task(lambda: runner.run_async(_request()), gate.entered.wait)
    gate.release.set()

    assert await runner.aclose(TIMEOUT)
    assert (runner.in_flight, runner.abandoned, workload.closes) == (0, 0, 1)


async def test_an_abandoned_run_logs_the_workloads_error_when_a_log_call_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def raise_on_run_ended(record: logging.LogRecord) -> bool:
        if record.msg == "%s: run %s (%s) ended %s in %d ms":
            raise _FilterFailed()
        return True

    gate = _Gate(then=_raises(ValueError("late")))
    runner = InProcessWorkloadRunner(_Workload(gate))
    runner_module.logger.addFilter(raise_on_run_ended)
    try:
        with caplog.at_level(logging.DEBUG, logger=runner_module.logger.name):
            await _cancel_task(lambda: runner.run_async(_request()), gate.entered.wait)
            gate.release.set()
            assert await runner.aclose(TIMEOUT)
    finally:
        runner_module.logger.removeFilter(raise_on_run_ended)

    (record,) = [r for r in caplog.records if "abandoned run" in r.getMessage()]
    assert record.levelno == logging.ERROR
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], ValueError)


@pytest.mark.parametrize("host", HOSTS)
def test_admission_rejects_without_calling_the_workload(host: str) -> None:
    workload = _Workload()
    runner = InProcessWorkloadRunner(workload)

    unknown = _run(runner, _request(task="other"), host)
    assert runner.close()
    closed = _run(runner, _request(task="other"), host)

    assert unknown.status == closed.status == WorkloadStatus.REJECTED
    assert unknown.error is not None and closed.error is not None
    assert (unknown.error.code, unknown.error.layer, unknown.error.retry) == (
        ErrorCode.INVALID_REQUEST,
        ErrorLayer.REQUEST,
        RetryClass.NEVER,
    )
    assert (closed.error.code, closed.error.layer, closed.error.retry) == (
        ErrorCode.RUNTIME_UNAVAILABLE,
        ErrorLayer.PLATFORM,
        RetryClass.SAFE,
    )
    assert workload.calls == 0


@pytest.mark.parametrize("host", HOSTS)
def test_full_runner_rejects_at_once(host: str) -> None:
    gate = _Gate()
    runner = InProcessWorkloadRunner(_Workload(gate))

    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(_run, runner, _request("first"), host)
        gate.entered.wait(TIMEOUT)
        second = _run(runner, _request("second"), host)
        gate.release.set()

        assert first.result(TIMEOUT).succeeded
    assert second.status == WorkloadStatus.REJECTED
    assert second.error is not None
    assert (second.error.code, second.error.retry) == (
        ErrorCode.RUNTIME_BUSY,
        RetryClass.SAFE,
    )


async def test_blocking_calls_are_refused_inside_a_running_loop() -> None:
    runner = InProcessWorkloadRunner(_Workload())

    with pytest.raises(RuntimeError):
        runner.run_sync(_request())
    with pytest.raises(RuntimeError):
        runner.close()

    assert runner.in_flight == 0
    assert await runner.aclose()


class _AsyncRun(_Workload):
    async def run(  # type: ignore[override]
        self, request: WorkloadRequest, ctx: WorkloadContext
    ) -> WorkloadOutput:
        return _ok(request, ctx)


class _BrokenDescribe(_Workload):
    def describe(self) -> WorkloadInfo:
        raise ValueError("broken")


class _AbortingDescribe(_Workload):
    def describe(self) -> WorkloadInfo:
        raise _Abort()


class _NotAnInfo(_Workload):
    def describe(self) -> WorkloadInfo:
        return {"name": "probe"}  # type: ignore[return-value]


@pytest.mark.parametrize(
    "workload, error",
    [
        (_AsyncRun(), TypeError),
        (_BrokenDescribe(), ValueError),
        (_AbortingDescribe(), _Abort),
        (_NotAnInfo(), TypeError),
    ],
)
def test_a_failed_runner_init_closes_the_workload(
    workload: _Workload, error: type
) -> None:
    with pytest.raises(error):
        InProcessWorkloadRunner(workload)

    assert workload.closes == 1


def test_a_workload_class_instead_of_an_instance_is_refused() -> None:
    with pytest.raises(TypeError):
        InProcessWorkloadRunner(_Workload)  # type: ignore[type-var]


_VAR: contextvars.ContextVar[str] = contextvars.ContextVar("_VAR", default="unset")


def _swap_var(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
    seen = _VAR.get()
    _VAR.set("set by run")
    return WorkloadOutput(outcome=seen)


def test_context_vars_are_copied_into_a_sync_run() -> None:
    token = _VAR.set("host")
    try:
        result = InProcessWorkloadRunner(_Workload(_swap_var)).run_sync(_request())

        assert (result.outcome, _VAR.get()) == ("host", "host")
    finally:
        _VAR.reset(token)


async def test_runs_do_not_use_anyios_default_limiter() -> None:
    gate = _Gate()
    runner = InProcessWorkloadRunner(_Workload(gate))
    run = asyncio.create_task(runner.run_async(_request()))
    await _off_loop(gate.entered.wait)

    assert anyio.to_thread.current_default_thread_limiter().borrowed_tokens == 0
    gate.release.set()
    assert (await run).succeeded
    assert await runner.aclose()


def test_a_run_never_waits_for_another_loops_run_to_hand_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner = InProcessWorkloadRunner(_Workload())
    released, proceed = threading.Event(), threading.Event()
    release = runner._release

    def release_then_hold(run: runner_module._Run) -> None:
        release(run)
        if run.request.exec_id == "first":
            released.set()
            assert proceed.wait(TIMEOUT)

    monkeypatch.setattr(runner, "_release", release_then_hold)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(_run, runner, _request("first"), "async")
        assert released.wait(TIMEOUT)
        try:
            second = asyncio.run(
                asyncio.wait_for(runner.run_async(_request("second")), TIMEOUT)
            )
        finally:
            proceed.set()

        assert second.succeeded
        assert first.result(TIMEOUT).succeeded


async def test_a_rejected_run_yields_to_the_loop() -> None:
    runner = InProcessWorkloadRunner(_Workload())
    assert await runner.aclose()
    other_callback_ran = asyncio.Event()
    asyncio.get_running_loop().call_soon(other_callback_ran.set)

    result = await runner.run_async(_request())

    assert result.status == WorkloadStatus.REJECTED
    assert other_callback_ran.is_set()


Call = Callable[[], Coroutine[Any, Any, object]]
Leave = Callable[[Call, Callable[[float], object]], Coroutine[Any, Any, None]]


async def _cancel_task(call: Call, started: Callable[[float], object]) -> None:
    task = asyncio.create_task(call())
    await _off_loop(started)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def _cancel_anyio_scope(call: Call, started: Callable[[float], object]) -> None:
    scope = anyio.CancelScope()

    async def caller() -> None:
        with scope:
            await call()

    task = asyncio.create_task(caller())
    await _off_loop(started)
    scope.cancel()
    await asyncio.wait_for(task, TIMEOUT)
    assert scope.cancelled_caught


async def _close_the_coroutine(call: Call, started: Callable[[float], object]) -> None:
    coro = call()
    # Relies on the first Future anyio yields being the worker thread's result.
    while not isinstance(coro.send(None), asyncio.Future):
        pass
    await _off_loop(started)
    coro.close()


LEAVE = [_cancel_task, _cancel_anyio_scope, _close_the_coroutine]


@pytest.mark.parametrize("leave", LEAVE)
async def test_a_caller_that_goes_away_abandons_the_run(
    leave: Leave, caplog: pytest.LogCaptureFixture
) -> None:
    reasons: List[Optional[str]] = []

    def record_reason(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        reasons.append(ctx.cancel_reason)
        return _ok(request, ctx)

    gate = _Gate(then=record_reason)
    runner = InProcessWorkloadRunner(_Workload(gate))

    await leave(lambda: runner.run_async(_request()), gate.entered.wait)

    assert (runner.in_flight, runner.abandoned) == (1, 1)
    gate.release.set()
    assert await runner.aclose(TIMEOUT)
    assert (runner.in_flight, runner.abandoned) == (0, 0)
    assert reasons == [CancelReason.ABANDONED]
    gc.collect()
    assert not [
        r for r in caplog.records if r.name == "asyncio" and r.levelno >= logging.ERROR
    ]


@pytest.mark.parametrize("leave", LEAVE)
@pytest.mark.parametrize(
    "error", [ValueError("late"), _Abort()], ids=["exception", "base-exception"]
)
async def test_an_abandoned_run_that_raises_logs_its_traceback_once(
    leave: Leave, error: BaseException, caplog: pytest.LogCaptureFixture
) -> None:
    gate = _Gate(then=_raises(error))
    runner = InProcessWorkloadRunner(_Workload(gate))

    await leave(lambda: runner.run_async(_request()), gate.entered.wait)
    gate.release.set()
    assert await runner.aclose(TIMEOUT)

    traced = [r for r in _runner_logs(caplog) if r.exc_info]
    assert [(r.levelno, r.exc_info[1] if r.exc_info else None) for r in traced] == [
        (logging.ERROR, error)
    ]
    gc.collect()
    assert not [
        r for r in caplog.records if r.name == "asyncio" and r.levelno >= logging.ERROR
    ]


async def test_a_caller_cancelled_before_the_handoff_frees_the_slot() -> None:
    workload = _Workload()
    runner = InProcessWorkloadRunner(workload)

    with anyio.CancelScope() as scope:
        scope.cancel()
        await runner.run_async(_request())

    assert scope.cancelled_caught
    assert (runner.in_flight, runner.abandoned, workload.calls) == (0, 0, 0)
    assert await runner.aclose()


async def test_a_failed_handoff_frees_the_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    async def no_thread(*args: object, **kwargs: object) -> NoReturn:
        raise RuntimeError("can't start new thread")

    workload = _Workload()
    runner = InProcessWorkloadRunner(workload)
    monkeypatch.setattr(anyio.to_thread, "run_sync", no_thread)

    with pytest.raises(RuntimeError):
        await runner.run_async(_request())

    assert (runner.in_flight, workload.calls) == (0, 0)


async def test_a_thread_that_starts_after_the_caller_left_skips_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handed_off: List[Callable[[], object]] = []
    waiting = asyncio.Event()

    async def never_starts(
        func: Callable[[Any], object], arg: object, **kwargs: object
    ) -> NoReturn:
        handed_off.append(lambda: func(arg))
        waiting.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    workload = _Workload()
    runner = InProcessWorkloadRunner(workload)
    monkeypatch.setattr(anyio.to_thread, "run_sync", never_starts)
    run = asyncio.create_task(runner.run_async(_request()))
    await asyncio.wait_for(waiting.wait(), TIMEOUT)

    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert runner.in_flight == 0
    assert handed_off[0]() is None
    assert (runner.in_flight, workload.calls) == (0, 0)


def test_close_never_closes_the_workload_under_an_admitted_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_run_sync = anyio.to_thread.run_sync
    handed_off, go = threading.Event(), threading.Event()

    async def slow_handoff(*args: Any, **kwargs: Any) -> Any:
        handed_off.set()
        await real_run_sync(go.wait, TIMEOUT)
        return await real_run_sync(*args, **kwargs)

    def report_closed(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        return WorkloadOutput(outcome=f"closed={workload.closed.is_set()}")

    workload = _Workload(report_closed)
    runner = InProcessWorkloadRunner(workload)
    monkeypatch.setattr(anyio.to_thread, "run_sync", slow_handoff)

    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(_run, runner, _request(), "async")
        assert handed_off.wait(TIMEOUT)
        assert not runner.close(timeout=0)
        go.set()
        result = pending.result(TIMEOUT)

    assert result.outcome == "closed=False"
    assert runner.close(TIMEOUT)
    assert workload.closes == 1


class _WaitSignal(threading.Condition):
    """A condition that reports when a thread starts waiting on it."""

    def __init__(self) -> None:
        super().__init__()
        self.waiting = threading.Event()

    def wait(self, timeout: Optional[float] = None) -> bool:
        self.waiting.set()
        return super().wait(timeout)


def test_close_waits_for_runs_then_closes_the_workload_once() -> None:
    gate = _Gate()
    workload = _Workload(gate)
    runner = InProcessWorkloadRunner(workload)
    runner._cond = cond = _WaitSignal()
    closed: List[bool] = []
    closer = threading.Thread(target=lambda: closed.append(runner.close()), daemon=True)

    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(runner.run_sync, _request())
        gate.entered.wait(TIMEOUT)
        assert not runner.close(timeout=0)
        late = runner.run_sync(_request("late"))
        cond.waiting.clear()
        closer.start()
        assert cond.waiting.wait(TIMEOUT)
        assert workload.closes == 0
        gate.release.set()
        assert pending.result(TIMEOUT).succeeded
        closer.join(TIMEOUT)

    assert late.error is not None
    assert late.error.code == ErrorCode.RUNTIME_UNAVAILABLE
    assert closed == [True]
    assert runner.close(TIMEOUT)
    assert workload.closes == 1


def test_a_second_close_returns_once_the_first_has_closed_the_workload() -> None:
    entered, release = threading.Event(), threading.Event()

    class _SlowClose(_Workload):
        def close(self) -> None:
            entered.set()
            assert release.wait(TIMEOUT)
            super().close()

    workload = _SlowClose()
    runner = InProcessWorkloadRunner(workload)
    runner._cond = cond = _WaitSignal()
    second: List[bool] = []
    waiter = threading.Thread(target=lambda: second.append(runner.close()), daemon=True)

    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(runner.close)
        assert entered.wait(TIMEOUT)
        assert not runner.close(timeout=0)
        cond.waiting.clear()
        waiter.start()
        assert cond.waiting.wait(TIMEOUT)
        release.set()
        waiter.join(TIMEOUT)
        assert first.result(TIMEOUT)

    assert (second, workload.closes) == ([True], 1)


def test_a_close_reentered_on_the_closing_thread_does_not_wait_for_itself() -> None:
    inner: List[bool] = []

    class _ClosesItsRunner(_Workload):
        def close(self) -> None:
            inner.append(runner.close())
            super().close()

    workload = _ClosesItsRunner()
    runner = InProcessWorkloadRunner(workload)
    outer: List[bool] = []
    thread = threading.Thread(target=lambda: outer.append(runner.close()), daemon=True)

    thread.start()
    thread.join(TIMEOUT)

    assert (outer, inner, workload.closes) == ([True], [False], 1)


def test_a_failing_workload_close_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    class _FailingClose(_Workload):
        def close(self) -> None:
            raise ValueError("close failed")

    assert InProcessWorkloadRunner(_FailingClose()).close()

    assert [r.levelno for r in _runner_logs(caplog)] == [logging.ERROR]


@pytest.mark.parametrize("leave", LEAVE)
async def test_a_cancelled_aclose_leaves_at_once_and_the_close_carries_on(
    leave: Leave, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = _Gate()
    workload = _Workload(gate)
    runner = InProcessWorkloadRunner(workload)
    run = asyncio.create_task(runner.run_async(_request()))
    await _off_loop(gate.entered.wait)
    closing = threading.Event()
    close = runner.close

    def signal_then_close(timeout: Optional[float] = None) -> bool:
        closing.set()
        return close(timeout)

    monkeypatch.setattr(runner, "close", signal_then_close)

    await leave(lambda: runner.aclose(TIMEOUT), closing.wait)

    assert workload.closes == 0
    gate.release.set()
    assert (await run).succeeded
    await _off_loop(workload.closed.wait)
    assert workload.closes == 1


async def test_aclose_cancelled_before_it_starts_still_stops_admission() -> None:
    workload = _Workload()
    runner = InProcessWorkloadRunner(workload)

    with anyio.CancelScope() as scope:
        scope.cancel()
        await runner.aclose()

    assert scope.cancelled_caught
    result = await runner.run_async(_request())
    assert result.error is not None
    assert result.error.code == ErrorCode.RUNTIME_UNAVAILABLE
    assert (workload.calls, workload.closes) == (0, 0)
    assert await runner.aclose()
    assert workload.closes == 1


async def test_aclose_times_out_while_every_slot_is_held() -> None:
    gate = _Gate(runs=2)
    runner = InProcessWorkloadRunner(_Workload(gate, slots=2))
    runs = [
        asyncio.create_task(runner.run_async(_request(f"exec-{i}"))) for i in range(2)
    ]
    await _off_loop(gate.entered.wait)

    assert not await runner.aclose(timeout=0)
    gate.release.set()
    assert all(r.succeeded for r in await asyncio.gather(*runs))
    assert await runner.aclose()


def test_cancel_flags_every_run_with_the_exec_id() -> None:
    gate = _Gate(runs=3, then=_cancel_reason)
    runner = InProcessWorkloadRunner(_Workload(gate, slots=3))

    with ThreadPoolExecutor(3) as pool:
        runs = [
            pool.submit(runner.run_sync, _request(exec_id))
            for exec_id in ("dup", "dup", "other")
        ]
        gate.entered.wait(TIMEOUT)
        assert runner.cancel("dup") == 2
        assert runner.cancel_all() == 3
        gate.release.set()
        outcomes = [run.result(TIMEOUT).outcome for run in runs]

    assert outcomes == [
        CancelReason.REQUESTED,
        CancelReason.REQUESTED,
        CancelReason.SHUTDOWN,
    ]
    assert (runner.cancel("dup"), runner.cancel_all()) == (0, 0)


async def test_astart_builds_the_workload_off_the_loop() -> None:
    built_on: List[threading.Thread] = []

    def factory() -> Workload:
        built_on.append(threading.current_thread())
        return _Workload()

    runner = await InProcessWorkloadRunner.astart(factory)

    [thread] = built_on
    assert thread is not threading.current_thread()
    assert (await runner.run_async(_request())).succeeded
    assert await runner.aclose()


async def test_astart_propagates_factory_errors() -> None:
    def factory() -> Workload:
        raise _Rejected()

    with pytest.raises(_Rejected):
        await InProcessWorkloadRunner.astart(factory)


@pytest.mark.parametrize("leave", LEAVE)
async def test_astart_cancelled_mid_build_closes_the_workload(leave: Leave) -> None:
    building, release = threading.Event(), threading.Event()
    workload = _Workload()

    def factory() -> _Workload:
        building.set()
        assert release.wait(TIMEOUT)
        return workload

    await leave(lambda: InProcessWorkloadRunner.astart(factory), building.wait)

    release.set()
    await _off_loop(workload.closed.wait)
    await asyncio.sleep(0.2)
    assert workload.closes == 1
    assert workload.closed_on is not threading.current_thread()


async def test_astart_closes_a_workload_built_after_its_caller_left(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workload = _Workload()

    async def built_then_cancelled(
        func: Callable[[], object], **kwargs: object
    ) -> NoReturn:
        func()
        raise asyncio.CancelledError()

    monkeypatch.setattr(anyio.to_thread, "run_sync", built_then_cancelled)
    with pytest.raises(asyncio.CancelledError):
        await InProcessWorkloadRunner.astart(lambda: workload)
    monkeypatch.undo()

    await _off_loop(workload.closed.wait)
    assert workload.closes == 1
    assert workload.closed_on is not threading.current_thread()


async def test_astart_keeps_the_callers_cancel_when_no_close_thread_can_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def built_then_cancelled(
        func: Callable[[], object], **kwargs: object
    ) -> NoReturn:
        func()
        raise asyncio.CancelledError()

    def no_thread(self: threading.Thread) -> NoReturn:
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(anyio.to_thread, "run_sync", built_then_cancelled)
    monkeypatch.setattr(threading.Thread, "start", no_thread)

    with pytest.raises(asyncio.CancelledError):
        await InProcessWorkloadRunner.astart(_Workload)


async def test_astart_left_by_a_closed_coroutine_leaves_no_unretrieved_exception(
    caplog: pytest.LogCaptureFixture,
) -> None:
    building, release, raised = threading.Event(), threading.Event(), threading.Event()

    def factory() -> _Workload:
        building.set()
        try:
            assert release.wait(TIMEOUT)
            raise _Rejected()
        finally:
            raised.set()

    await _close_the_coroutine(
        lambda: InProcessWorkloadRunner.astart(factory), building.wait
    )
    release.set()
    await _off_loop(raised.wait)
    await asyncio.sleep(0.1)
    gc.collect()

    assert not [
        r for r in caplog.records if r.name == "asyncio" and r.levelno >= logging.ERROR
    ]


async def test_astart_closes_a_refused_workload_off_the_loop() -> None:
    workload = _AsyncRun()

    with pytest.raises(TypeError):
        await InProcessWorkloadRunner.astart(lambda: workload)

    assert workload.closes == 1
    assert workload.closed_on is not threading.current_thread()
