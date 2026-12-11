import asyncio
import contextvars
import inspect
import logging
import signal
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Coroutine, Dict, Iterator, List, NoReturn, Optional

import pytest
from typing_extensions import Self

from datahub.executor.workload import runner as runner_module
from datahub.executor.workload.contract import (
    CancelReason,
    ContextControl,
    ErrorCode,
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
    WorkloadStatus,
)
from datahub.executor.workload.runner import InProcessWorkloadRunner, WorkloadRunner

TIMEOUT = 30.0
Behaviour = Callable[[WorkloadRequest, WorkloadContext], Any]


def _ok(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
    return WorkloadOutput(
        outcome="done", report={"rows": 1}, logs="log", details={"k": "v"}
    )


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
    def __init__(self, behaviour: Behaviour = _ok) -> None:
        self._behaviour = behaviour
        self.calls = 0
        self.closes = 0
        self.closed = threading.Event()
        self.closed_on: Optional[threading.Thread] = None

    @classmethod
    def create(cls, config: WorkloadConfig, resources: WorkloadResources) -> Self:
        return cls()

    def describe(self) -> WorkloadInfo:
        return WorkloadInfo(
            name="probe",
            version="1.0",
            tasks=frozenset({"task", "idempotent"}),
            idempotent_tasks=frozenset({"idempotent"}),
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


def _report_progress(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
    ctx.report_progress("one")
    ctx.report_progress("two")
    return _ok(request, ctx)


def _request(exec_id: str = "exec-1", task: str = "task") -> WorkloadRequest:
    return WorkloadRequest(task=task, exec_id=exec_id, attempt=2)


def _error(code: str, retry: str, **fields: object) -> Dict[str, object]:
    return {"code": code, "retry": retry, **fields}


def _runner_logs(caplog: pytest.LogCaptureFixture) -> List[logging.LogRecord]:
    return [r for r in caplog.records if r.name == runner_module.logger.name]


class _Abort(BaseException):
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


UNHANDLED = (ErrorCode.RUNNER_UNHANDLED_ERROR, RetryClass.NEVER)
ROWS = [
    pytest.param(_ok, WorkloadStatus.SUCCEEDED, None, id="output"),
    pytest.param(
        lambda r, c: "text",
        WorkloadStatus.FAILED,
        _error(
            ErrorCode.RUNNER_INVALID_OUTPUT,
            RetryClass.NEVER,
            details={"returned_type": "builtins.str"},
        ),
        id="not-an-output",
    ),
    pytest.param(
        _raises(WorkloadCancelled(reason=CancelReason.REQUESTED)),
        WorkloadStatus.CANCELLED,
        _error(
            ErrorCode.RUNNER_CANCELLED,
            RetryClass.NEVER,
            cancel_reason=CancelReason.REQUESTED,
        ),
        id="cancelled",
    ),
    pytest.param(
        _raises(WorkloadException("BAD_ARGS", "bad", retry="NEVER", rejected=True)),
        WorkloadStatus.REJECTED,
        _error("BAD_ARGS", "NEVER", message="bad", details={}),
        id="rejected",
    ),
    pytest.param(
        _raises(WorkloadException("DOWN", "down", retry="SAFE")),
        WorkloadStatus.FAILED,
        _error("DOWN", "SAFE", message="down", details={}),
        id="workload-exception",
    ),
    pytest.param(
        _raises(WorkloadException(ErrorCode.RUNNER_CANCELLED, "x", retry="SAFE")),
        WorkloadStatus.FAILED,
        _error(ErrorCode.RUNNER_INVALID_OUTPUT, RetryClass.NEVER),
        id="reserved-code",
    ),
    pytest.param(
        _raises(WorkloadException("RUNNER_X", "x", retry="SAFE", rejected=True)),
        WorkloadStatus.FAILED,
        _error(ErrorCode.RUNNER_INVALID_OUTPUT, RetryClass.NEVER),
        id="reserved-code-not-in-error-code-rejected",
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


@pytest.mark.parametrize("behaviour, status, error", ROWS)
def test_how_a_run_ends_maps_to_one_result(
    behaviour: Behaviour, status: str, error: Optional[Dict[str, object]]
) -> None:
    runner = InProcessWorkloadRunner(_Workload(behaviour))

    result = runner.run_sync(_request())

    assert result.status == status
    if error is None:
        assert result.error is None
    else:
        assert result.error is not None
        assert result.error.model_dump(include=set(error)) == error
    assert (result.exec_id, result.task, result.attempt) == ("exec-1", "task", 2)
    assert result.workload_version == "1.0"
    if status == WorkloadStatus.SUCCEEDED:
        assert (result.outcome, result.report, result.logs, result.details) == (
            "done",
            {"rows": 1},
            "log",
            {"k": "v"},
        )
    else:
        assert (result.outcome, result.report, result.logs, result.details) == (
            None,
            None,
            None,
            {},
        )
    assert runner.in_flight == 0


@pytest.mark.parametrize(
    "exc, status",
    [
        (
            WorkloadException(
                "DOWN",
                "down",
                retry="SAFE",
                details={"host": "db"},
                report={"rows": 3},
                logs="line 1",
            ),
            WorkloadStatus.FAILED,
        ),
        (
            WorkloadCancelled(
                reason=CancelReason.REQUESTED, report={"rows": 3}, logs="line 1"
            ),
            WorkloadStatus.CANCELLED,
        ),
        (
            WorkloadException(
                "BAD_ARGS",
                "bad",
                retry="NEVER",
                rejected=True,
                report={"rows": 3},
                logs="line 1",
            ),
            WorkloadStatus.REJECTED,
        ),
    ],
    ids=["failed", "cancelled", "rejected"],
)
def test_a_raised_workload_exception_puts_its_report_and_logs_on_the_result(
    exc: WorkloadException, status: str
) -> None:
    result = InProcessWorkloadRunner(_Workload(_raises(exc))).run_sync(_request())

    assert (result.status, result.error) == (status, exc.error)
    assert (result.report, result.logs) == ({"rows": 3}, "line 1")
    assert (result.outcome, result.details) == (None, {})


@pytest.mark.parametrize(
    "exc",
    [
        ValueError("boom"),
        WorkloadException("DOWN", "down", retry=RetryClass.IF_IDEMPOTENT),
        WorkloadCancelled(reason=CancelReason.SHUTDOWN),
    ],
    ids=["unhandled", "workload-exception", "shutdown-cancel"],
)
@pytest.mark.parametrize(
    "task, retry", [("idempotent", RetryClass.SAFE), ("task", RetryClass.NEVER)]
)
def test_if_idempotent_resolves_by_the_tasks_the_workload_declares(
    exc: Exception, task: str, retry: str
) -> None:
    result = InProcessWorkloadRunner(_Workload(_raises(exc))).run_sync(
        _request(task=task)
    )

    assert result.error is not None
    assert result.error.retry == retry
    if isinstance(exc, WorkloadException):
        assert result.error == exc.error.model_copy(update={"retry": retry})


class _NoIdempotentTasks(_Workload):
    def describe(self) -> WorkloadInfo:
        return WorkloadInfo(name="probe", version="1.0", tasks=frozenset({"task"}))


def test_if_idempotent_is_never_for_a_workload_that_declares_no_idempotent_task() -> (
    None
):
    runner = InProcessWorkloadRunner(_NoIdempotentTasks(_raises(ValueError("boom"))))

    result = runner.run_sync(_request())

    assert result.error is not None
    assert result.error.retry == RetryClass.NEVER


def test_a_reserved_code_keeps_the_workloads_message_report_and_logs() -> None:
    exc = WorkloadException(
        "RUNNER_X", "query timed out", retry="SAFE", report={"rows": 3}, logs="line 1"
    )

    result = InProcessWorkloadRunner(_Workload(_raises(exc))).run_sync(_request())

    assert result.error is not None
    assert result.error.code == ErrorCode.RUNNER_INVALID_OUTPUT
    assert "RUNNER_X" in result.error.message
    assert "query timed out" in result.error.message
    assert (result.report, result.logs) == ({"rows": 3}, "line 1")


def test_an_unknown_retry_class_is_reported_as_never_with_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    exc = WorkloadException("DOWN", "down", retry="safe")

    result = InProcessWorkloadRunner(_Workload(_raises(exc))).run_sync(
        _request(task="idempotent")
    )

    assert result.error is not None
    assert result.error.retry == RetryClass.NEVER
    records = [r for r in _runner_logs(caplog) if r.levelno > logging.DEBUG]
    assert [r.levelno for r in records] == [logging.WARNING]


def test_a_report_the_result_cannot_hold_is_dropped_and_the_error_kept(
    caplog: pytest.LogCaptureFixture,
) -> None:
    exc = WorkloadException("DOWN", "down", retry="NEVER")
    exc.report = {1: "x"}  # type: ignore[dict-item]

    result = InProcessWorkloadRunner(_Workload(_raises(exc))).run_sync(_request())

    assert (result.status, result.error, result.report) == (
        WorkloadStatus.FAILED,
        exc.error,
        None,
    )
    records = [r for r in _runner_logs(caplog) if r.levelno > logging.DEBUG]
    assert [(r.levelno, r.exc_info is not None) for r in records] == [
        (logging.ERROR, True)
    ]


def test_a_workload_exception_without_its_fields_fails_as_unhandled(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class _Bare(WorkloadException):
        def __init__(self) -> None:
            Exception.__init__(self, "bare")

    result = InProcessWorkloadRunner(_Workload(_raises(_Bare()))).run_sync(_request())

    assert result.status == WorkloadStatus.FAILED
    assert result.error is not None
    assert result.error.code == ErrorCode.RUNNER_UNHANDLED_ERROR
    records = [r for r in _runner_logs(caplog) if r.levelno > logging.DEBUG]
    assert [r.levelno for r in records] == [logging.ERROR]


def test_the_end_of_a_failed_run_is_logged_at_debug_with_its_code(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=runner_module.logger.name)
    exc = WorkloadException("DOWN", "down", retry="NEVER")

    InProcessWorkloadRunner(_Workload(_raises(exc))).run_sync(_request())

    (ended,) = [r for r in _runner_logs(caplog) if "ended" in r.getMessage()]
    assert "DOWN" in ended.getMessage()


def test_progress_reaches_the_callback_in_order() -> None:
    texts: List[str] = []
    runner = InProcessWorkloadRunner(_Workload(_report_progress))

    result = runner.run_sync(_request(), on_progress=texts.append)

    assert result.succeeded
    assert texts == ["one", "two"]


def test_progress_without_a_callback_is_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    runner = InProcessWorkloadRunner(_Workload(_report_progress))

    assert runner.run_sync(_request()).succeeded
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_progress_that_is_not_text_is_dropped_with_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def report(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        ctx.report_progress({"rows": 1})  # type: ignore[arg-type]
        ctx.report_progress("two")
        return _ok(request, ctx)

    texts: List[str] = []

    InProcessWorkloadRunner(_Workload(report)).run_sync(
        _request(), on_progress=texts.append
    )

    assert texts == ["two"]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert [type(r.exc_info[1]) if r.exc_info else None for r in warnings] == [
        TypeError
    ]


def test_progress_after_the_run_returned_is_dropped() -> None:
    contexts: List[WorkloadContext] = []

    def keep_context(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        contexts.append(ctx)
        return _ok(request, ctx)

    texts: List[str] = []
    runner = InProcessWorkloadRunner(_Workload(keep_context))

    runner.run_sync(_request(), on_progress=texts.append)
    contexts[0].report_progress("late")

    assert texts == []


def test_a_progress_callback_that_raises_is_logged_and_the_run_goes_on(
    caplog: pytest.LogCaptureFixture,
) -> None:
    texts: List[str] = []

    def broken(text: str) -> None:
        texts.append(text)
        raise ValueError("sink down")

    runner = InProcessWorkloadRunner(_Workload(_report_progress))

    result = runner.run_sync(_request(), on_progress=broken)

    assert result.succeeded
    assert texts == ["one", "two"]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert [type(r.exc_info[1]) if r.exc_info else None for r in warnings] == [
        ValueError,
        ValueError,
    ]


def test_a_returned_coroutine_is_closed() -> None:
    returned: List[Coroutine[Any, Any, None]] = []

    async def forgotten_await() -> None:
        pass

    def behaviour(request: WorkloadRequest, ctx: WorkloadContext) -> object:
        returned.append(forgotten_await())
        return returned[0]

    result = InProcessWorkloadRunner(_Workload(behaviour)).run_sync(_request())

    assert result.error is not None
    assert result.error.code == ErrorCode.RUNNER_INVALID_OUTPUT
    assert inspect.getcoroutinestate(returned[0]) == inspect.CORO_CLOSED


def test_base_exception_is_logged_and_propagates_and_the_run_ends(
    caplog: pytest.LogCaptureFixture,
) -> None:
    runner = InProcessWorkloadRunner(_Workload(_raises(_Abort())))

    with pytest.raises(_Abort):
        runner.run_sync(_request())

    assert runner.in_flight == 0
    records = [r for r in _runner_logs(caplog) if r.levelno > logging.DEBUG]
    assert [
        (r.levelno, type(r.exc_info[1]) if r.exc_info else None) for r in records
    ] == [(logging.ERROR, _Abort)]


@pytest.mark.parametrize(
    "exc, logged",
    [
        (ValueError("boom"), True),
        (_Unprintable(), True),
        (WorkloadException("DOWN", "down", retry="SAFE"), False),
        (WorkloadException("RUNNER_X", "x", retry="SAFE"), True),
        (WorkloadCancelled(reason=CancelReason.REQUESTED), False),
    ],
)
def test_only_an_unexpected_exception_is_logged_once_with_its_traceback(
    exc: Exception, logged: bool, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=runner_module.logger.name)

    InProcessWorkloadRunner(_Workload(_raises(exc))).run_sync(_request())

    records = [r for r in _runner_logs(caplog) if r.levelno > logging.DEBUG]
    assert [(r.levelno, r.exc_info[1] if r.exc_info else None) for r in records] == (
        [(logging.ERROR, exc)] if logged else []
    )


@pytest.mark.usefixtures("raising_log_filter")
def test_a_log_call_that_raises_still_ends_the_run() -> None:
    def fail_first(request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        if request.exec_id == "exec-1":
            raise ValueError("boom")
        return _ok(request, ctx)

    workload = _Workload(fail_first)
    runner = InProcessWorkloadRunner(workload)

    with pytest.raises(_FilterFailed):
        runner.run_sync(_request("exec-1"))

    assert runner.in_flight == 0
    assert runner.run_sync(_request("exec-2")).succeeded
    assert runner.close(TIMEOUT)
    assert workload.closes == 1


def test_admission_rejects_without_calling_the_workload() -> None:
    workload = _Workload()
    runner = InProcessWorkloadRunner(workload)

    unknown = runner.run_sync(_request(task="other"))
    assert runner.close()
    closed = runner.run_sync(_request(task="other"))

    assert unknown.status == closed.status == WorkloadStatus.REJECTED
    assert unknown.error is not None and closed.error is not None
    assert (unknown.error.code, unknown.error.retry) == (
        ErrorCode.RUNNER_INVALID_REQUEST,
        RetryClass.NEVER,
    )
    assert (closed.error.code, closed.error.retry) == (
        ErrorCode.RUNNER_UNAVAILABLE,
        RetryClass.SAFE,
    )
    assert workload.calls == 0


def test_a_host_reads_the_workloads_info_through_the_runner_role() -> None:
    workload = _Workload()
    runner: WorkloadRunner = InProcessWorkloadRunner(workload)

    assert runner.info == workload.describe()


async def test_blocking_calls_are_refused_inside_a_running_loop() -> None:
    runner = InProcessWorkloadRunner(_Workload())

    with pytest.raises(RuntimeError):
        runner.run_sync(_request())
    with pytest.raises(RuntimeError):
        runner.close()

    assert runner.in_flight == 0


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
        InProcessWorkloadRunner(_Workload)  # type: ignore[arg-type]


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


class _WaitSignal(threading.Condition):
    """A condition that reports when a thread starts waiting on it."""

    def __init__(self) -> None:
        super().__init__()
        self.waiting = threading.Event()

    def wait(self, timeout: Optional[float] = None) -> bool:
        self.waiting.set()
        return super().wait(timeout)


def test_a_run_is_released_even_if_ending_its_context_is_interrupted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def interrupted(self: ContextControl) -> NoReturn:
        raise _Abort()

    monkeypatch.setattr(ContextControl, "end", interrupted)
    workload = _Workload()
    runner = InProcessWorkloadRunner(workload)

    with pytest.raises(_Abort):
        runner.run_sync(_request())

    assert runner.in_flight == 0
    assert runner.close(TIMEOUT)
    assert workload.closes == 1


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
    assert late.error.code == ErrorCode.RUNNER_UNAVAILABLE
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


@pytest.mark.skipif(not hasattr(signal, "SIGUSR1"), reason="needs SIGUSR1")
def test_a_close_from_a_signal_handler_during_close_does_not_wait_for_itself() -> None:
    inner: List[bool] = []

    class _SignalledWhileClosing(_Workload):
        def close(self) -> None:
            signal.raise_signal(signal.SIGUSR1)
            super().close()

    workload = _SignalledWhileClosing()
    runner = InProcessWorkloadRunner(workload)
    previous = signal.signal(
        signal.SIGUSR1, lambda signum, frame: inner.append(runner.close())
    )
    try:
        outer = runner.close()
    finally:
        signal.signal(signal.SIGUSR1, previous)

    assert (outer, inner, workload.closes) == (True, [False], 1)


def test_a_failing_workload_close_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    class _FailingClose(_Workload):
        def close(self) -> None:
            raise ValueError("close failed")

    assert InProcessWorkloadRunner(_FailingClose()).close()

    assert [r.levelno for r in _runner_logs(caplog)] == [logging.ERROR]


def test_a_run_whose_exec_id_is_in_flight_is_rejected_until_that_run_ends(
    caplog: pytest.LogCaptureFixture,
) -> None:
    gate = _Gate()
    workload = _Workload(gate)
    runner = InProcessWorkloadRunner(workload)

    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(runner.run_sync, _request("exec-1"))
        gate.entered.wait(TIMEOUT)
        assert runner.cancel("exec-1")
        duplicate = runner.run_sync(_request("exec-1", task="idempotent"))
        assert runner.in_flight == 1
        gate.release.set()
        assert first.result(TIMEOUT).status == WorkloadStatus.CANCELLED
        again = pool.submit(runner.run_sync, _request("exec-1"))
        gate.entered.wait(TIMEOUT)
        assert again.result(TIMEOUT).succeeded

    assert duplicate.status == WorkloadStatus.REJECTED
    assert duplicate.error is not None
    assert (duplicate.error.code, duplicate.error.retry) == (
        ErrorCode.RUNNER_DUPLICATE_RUN,
        RetryClass.NEVER,
    )
    assert workload.calls == 2
    records = [r for r in _runner_logs(caplog) if r.levelno > logging.DEBUG]
    assert [r.levelno for r in records] == [logging.WARNING]


@pytest.mark.parametrize(
    "closing, task", [(False, "other"), (True, "task")], ids=["unknown-task", "closing"]
)
def test_a_duplicate_is_rejected_as_a_duplicate_before_the_other_admission_checks(
    closing: bool, task: str
) -> None:
    gate = _Gate()
    runner = InProcessWorkloadRunner(_Workload(gate))

    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(runner.run_sync, _request("exec-1"))
        gate.entered.wait(TIMEOUT)
        if closing:
            assert not runner.close(timeout=0)
        duplicate = runner.run_sync(_request("exec-1", task=task))
        gate.release.set()
        assert first.result(TIMEOUT).succeeded

    assert duplicate.error is not None
    assert (duplicate.error.code, duplicate.error.retry) == (
        ErrorCode.RUNNER_DUPLICATE_RUN,
        RetryClass.NEVER,
    )


def test_cancel_flags_the_run_with_the_exec_id_and_cancel_all_every_run() -> None:
    gate = _Gate(runs=2)
    runner = InProcessWorkloadRunner(_Workload(gate))

    with ThreadPoolExecutor(2) as pool:
        runs = [
            pool.submit(runner.run_sync, _request(exec_id))
            for exec_id in ("exec-1", "exec-2")
        ]
        gate.entered.wait(TIMEOUT)
        assert runner.cancel("exec-1") is True
        assert runner.cancel_all() == 2
        gate.release.set()
        errors = [run.result(TIMEOUT).error for run in runs]

    assert [e.cancel_reason if e else None for e in errors] == [
        CancelReason.REQUESTED,
        CancelReason.SHUTDOWN,
    ]
    assert runner.cancel("exec-1") is False
    assert runner.cancel_all() == 0
