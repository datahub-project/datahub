import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime
from typing import Callable, Dict, List, Optional, Tuple

import pytest
from typing_extensions import Self

from datahub.executor.request.execution_request import ExecutionRequest
from datahub.executor.request.signal_request import SignalRequest
from datahub.executor.result.execution_result import Type
from datahub.executor.workload import executor as executor_module
from datahub.executor.workload.contract import (
    CancelReason,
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
    WorkloadResult,
    WorkloadStatus,
)
from datahub.executor.workload.executor import WorkloadExecutor, WorkloadReporter
from datahub.executor.workload.runner import InProcessWorkloadRunner
from datahub.masking.secret_registry import SecretRegistry, task_secret_scope

TIMEOUT = 30.0
SECRET = "s3cret-of-this-run"


class _Workload(Workload):
    """Ends each run the way its task names. `args["text"]`, when given, goes into
    the progress, message, report and logs, into `outcome` and `details` on a
    successful return, and into `error.details` on "fail"."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()
        self.closed = threading.Event()

    @classmethod
    def create(cls, config: WorkloadConfig, resources: WorkloadResources) -> Self:
        return cls()

    def describe(self) -> WorkloadInfo:
        return WorkloadInfo(
            name="probe",
            version="1.0",
            tasks=frozenset(
                {"ok", "fail", "cancelled", "block", "deaf", "deaf_abort"}
                | {"threads", "odd", "drain"}
            ),
        )

    def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        text = request.args.get("text")
        suffix = "" if text is None else f" {text}"
        note = {} if text is None else {"note": text}
        ctx.report_progress(f"working{suffix}")
        if request.task == "fail":
            raise WorkloadException(
                "DOWN",
                f"down{suffix}",
                retry="SAFE",
                details=note,
                report={"rows": 3, **note},
                logs=f"failed{suffix}",
            )
        if request.task == "cancelled":
            raise WorkloadCancelled(
                f"stopped{suffix}",
                reason=CancelReason.REQUESTED,
                report={"rows": 2, **note},
                logs=f"stopped{suffix}",
            )
        if request.task == "block":
            self.started.set()
            ctx.wait_cancelled(TIMEOUT)
            ctx.raise_if_cancelled()
        if request.task in ("deaf", "deaf_abort"):
            self.started.set()
            self.release.wait(TIMEOUT)
            if request.task == "deaf_abort":
                raise _Abort()
        if request.task == "drain":
            self.started.set()
            self.release.wait(TIMEOUT)
            ctx.raise_if_cancelled()
        if request.task == "odd":
            return WorkloadOutput(
                report={
                    "at": datetime(2026, 1, 1),
                    "obj": object(),
                    "words": {text or "plain"},
                }
            )
        if request.task == "threads":
            thread = threading.Thread(
                target=ctx.report_progress, args=(f"raw{suffix}",)
            )
            thread.start()
            thread.join(TIMEOUT)
            with ThreadPoolExecutor(1) as pool:
                pool.submit(ctx.report_progress, f"pool{suffix}").result(TIMEOUT)
        return WorkloadOutput(
            outcome=f"done{suffix}",
            report={"rows": 1, **note},
            logs=f"log{suffix}",
            details=note,
        )

    def close(self) -> None:
        self.closed.set()


class _Abort(BaseException):
    pass


class _Recorder(WorkloadReporter):
    def __init__(self) -> None:
        self.events: List[Tuple[str, str, Optional[WorkloadResult]]] = []

    def started(self, request: WorkloadRequest) -> None:
        self.events.append(("started", request.exec_id, None))

    def finished(self, request: WorkloadRequest, result: WorkloadResult) -> None:
        self.events.append(("finished", request.exec_id, result))


def _executor(
    workload: Optional[_Workload] = None, reporter: Optional[WorkloadReporter] = None
) -> WorkloadExecutor:
    runner = InProcessWorkloadRunner(workload or _Workload())
    return WorkloadExecutor("pool-a", runner, reporter=reporter)


def _execution_request(task: str, exec_id: str = "exec-1") -> ExecutionRequest:
    return ExecutionRequest(executor_id="pool-a", exec_id=exec_id, name=task, args={})


def _executor_logs(caplog: pytest.LogCaptureFixture) -> List[logging.LogRecord]:
    return [r for r in caplog.records if r.name == executor_module.logger.name]


@pytest.mark.parametrize(
    "task, result_type",
    [
        ("ok", Type.SUCCESS),
        ("fail", Type.FAILURE),
        ("cancelled", Type.CANCELLED),
        ("not_a_task", Type.FAILURE),
    ],
)
def test_execute_maps_each_status_to_a_result_type(
    task: str, result_type: Type
) -> None:
    executor = _executor()

    result = executor.execute(_execution_request(task))

    assert result.type == result_type
    assert result.context.get_execution_id() == "exec-1"
    assert result.end_time is not None
    assert executor.get_id() == "pool-a"


class _NewerRunner(InProcessWorkloadRunner):
    def run_sync(
        self,
        request: WorkloadRequest,
        *,
        on_progress: Optional[Callable[[str], None]] = None,
    ) -> WorkloadResult:
        result = super().run_sync(request, on_progress=on_progress)
        return result.model_copy(update={"status": "ADDED_LATER"})


def test_execute_maps_an_unknown_status_to_failure() -> None:
    executor = WorkloadExecutor("pool-a", _NewerRunner(_Workload()))

    assert executor.execute(_execution_request("ok")).type == Type.FAILURE


@pytest.mark.parametrize(
    "task, report, logs",
    [
        ("ok", {"rows": 1}, "log"),
        ("fail", {"rows": 3}, "failed"),
        ("cancelled", {"rows": 2}, "stopped"),
        ("not_a_task", None, ""),
    ],
)
def test_execute_puts_the_report_and_logs_on_the_execution_report(
    task: str, report: Optional[Dict[str, int]], logs: str
) -> None:
    result = _executor().execute(_execution_request(task))

    structured = result.get_structured_report()
    if report is None:
        assert structured is None
    else:
        assert structured is not None and json.loads(structured) == report
    assert result.context.get_report().get_logs() == logs


def test_execute_stores_a_report_that_plain_json_cannot_encode() -> None:
    result = _executor().execute(_execution_request("odd"))

    structured = result.get_structured_report()
    assert result.type == Type.SUCCESS and structured is not None
    stored = json.loads(structured)
    assert (stored["at"], stored["words"]) == ("2026-01-01T00:00:00", ["plain"])
    assert isinstance(stored["obj"], str)


@pytest.mark.parametrize("task", ["ok", "fail", "not_a_task"])
def test_execute_reports_the_error_with_its_code_and_message(task: str) -> None:
    reporter = _Recorder()

    result = _executor(reporter=reporter).execute(_execution_request(task))

    finished = reporter.events[-1][2]
    assert finished is not None
    lines = result.context.get_report().errors
    if finished.error is None:
        assert lines == []
    else:
        (line,) = lines
        assert finished.error.code in line and finished.error.message in line


def test_execute_gives_a_request_without_an_exec_id_one_id_on_both_sides() -> None:
    reporter = _Recorder()
    request = ExecutionRequest(executor_id="pool-a", name="ok", args={})

    result = _executor(reporter=reporter).execute(request)

    assert {exec_id for _, exec_id, _ in reporter.events} == {
        result.context.get_execution_id()
    }


def test_the_reporter_hears_started_then_finished_and_progress_reaches_the_host() -> (
    None
):
    reporter = _Recorder()
    texts: List[str] = []
    request = ExecutionRequest(
        executor_id="pool-a",
        exec_id="exec-1",
        name="ok",
        args={"text": "a"},
        progress_callback=texts.append,
    )

    _executor(reporter=reporter).execute(request)

    assert [kind for kind, _, _ in reporter.events] == ["started", "finished"]
    finished = reporter.events[1][2]
    assert finished is not None and finished.succeeded
    assert texts == ["working a"]


def test_a_reporter_whose_started_raises_stops_the_run() -> None:
    class _Refuses(WorkloadReporter):
        def started(self, request: WorkloadRequest) -> None:
            raise ConnectionError("store down")

    workload = _Workload()
    executor = _executor(workload, _Refuses())

    with pytest.raises(ConnectionError):
        executor.run(WorkloadRequest(task="block", exec_id="exec-1"))

    assert not workload.started.is_set()


def test_a_reporter_whose_finished_raises_is_logged_and_the_result_returned(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class _Broken(WorkloadReporter):
        def finished(self, request: WorkloadRequest, result: WorkloadResult) -> None:
            raise ConnectionError("store down")

    result = _executor(reporter=_Broken()).execute(_execution_request("fail"))

    assert result.type == Type.FAILURE
    (record,) = [r for r in _executor_logs(caplog) if r.levelno == logging.ERROR]
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], ConnectionError)
    assert "exec-1" in record.getMessage()


@pytest.mark.parametrize(
    "task, unmasked",
    [
        ("ok", (f"done {SECRET}", {"note": SECRET}, None)),
        ("fail", (None, {}, {"note": SECRET})),
        ("cancelled", (None, {}, {})),
    ],
)
def test_run_masks_the_message_logs_report_and_progress_and_nothing_else(
    task: str,
    unmasked: Tuple[Optional[str], Dict[str, str], Optional[Dict[str, str]]],
) -> None:
    reporter = _Recorder()
    texts: List[str] = []

    with task_secret_scope():
        SecretRegistry.get_instance().register_secrets_batch({"MY_PASSWORD": SECRET})
        result = _executor(reporter=reporter).run(
            WorkloadRequest(task=task, exec_id="exec-1", args={"text": SECRET}),
            on_progress=texts.append,
        )

    shown: List[object] = [result.logs, json.dumps(result.report), *texts]
    if result.error is not None:
        shown.append(result.error.message)
    assert len(shown) == (3 if task == "ok" else 4)
    assert all(isinstance(text, str) and SECRET not in text for text in shown)
    assert all("MY_PASSWORD" in str(text) for text in shown)
    error_details = None if result.error is None else result.error.details
    assert (result.outcome, result.details, error_details) == unmasked
    assert reporter.events[-1][2] == result


def test_a_secret_inside_a_set_in_the_report_is_masked() -> None:
    with task_secret_scope():
        SecretRegistry.get_instance().register_secrets_batch({"MY_PASSWORD": SECRET})
        result = _executor().run(
            WorkloadRequest(task="odd", exec_id="exec-1", args={"text": SECRET})
        )

    stored = json.dumps(result.report)
    assert SECRET not in stored and "MY_PASSWORD" in stored


def test_a_secret_inside_a_report_key_keeps_the_key_and_masks_the_value() -> None:
    with task_secret_scope():
        SecretRegistry.get_instance().register_secrets_batch({"MY_PASSWORD": "rows"})
        result = _executor().run(
            WorkloadRequest(task="ok", exec_id="exec-1", args={"text": "rows"})
        )

    assert result.report is not None
    assert result.report["rows"] == 1
    assert result.report["note"] != "rows" and "MY_PASSWORD" in result.report["note"]


def test_progress_from_the_workloads_own_threads_is_masked() -> None:
    texts: List[str] = []

    with task_secret_scope():
        SecretRegistry.get_instance().register_secrets_batch({"MY_PASSWORD": SECRET})
        _executor().run(
            WorkloadRequest(task="threads", exec_id="exec-1", args={"text": SECRET}),
            on_progress=texts.append,
        )

    assert len(texts) == 3
    assert all(SECRET not in text and "MY_PASSWORD" in text for text in texts)


def test_signal_kill_cancels_the_run_and_other_signals_are_ignored() -> None:
    workload = _Workload()
    reporter = _Recorder()
    executor = _executor(workload, reporter)

    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(executor.execute, _execution_request("block"))
        assert workload.started.wait(TIMEOUT)
        executor.signal(SignalRequest(exec_id="exec-1", signal="STOP"))
        assert not wait([pending], timeout=0.2).done
        executor.signal(SignalRequest(exec_id="exec-1", signal="KILL"))

        assert pending.result(TIMEOUT).type == Type.CANCELLED
    finished = reporter.events[-1][2]
    assert finished is not None and finished.error is not None
    assert (finished.error.cancel_reason, finished.error.retry) == (
        CancelReason.REQUESTED,
        RetryClass.NEVER,
    )


def test_a_kill_during_a_shutdown_drain_comes_back_requested_and_never() -> None:
    workload = _Workload()
    executor = _executor(workload)

    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(
            executor.run, WorkloadRequest(task="drain", exec_id="exec-1")
        )
        assert workload.started.wait(TIMEOUT)
        executor.shutdown()
        executor.signal(SignalRequest(exec_id="exec-1", signal="KILL"))
        workload.release.set()
        result = pending.result(TIMEOUT)

    assert result.error is not None
    assert (result.status, result.error.cancel_reason, result.error.retry) == (
        WorkloadStatus.CANCELLED,
        CancelReason.REQUESTED,
        RetryClass.NEVER,
    )


def test_a_kill_with_no_run_in_flight_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    _executor().signal(SignalRequest(exec_id="exec-1", signal="KILL"))

    assert [r.levelno for r in _executor_logs(caplog)] == [logging.WARNING]


def test_shutdown_cancels_every_run_and_the_last_run_closes_the_workload() -> None:
    workload = _Workload()
    reporter = _Recorder()
    executor = _executor(workload, reporter)

    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(executor.execute, _execution_request("block"))
        assert workload.started.wait(TIMEOUT)
        executor.shutdown()

        assert pending.result(TIMEOUT).type == Type.CANCELLED
    finished = reporter.events[-1][2]
    assert finished is not None and finished.error is not None
    assert finished.error.cancel_reason == CancelReason.SHUTDOWN
    assert workload.closed.is_set()
    late = executor.run(WorkloadRequest(task="ok", exec_id="exec-2"))
    assert late.status == WorkloadStatus.REJECTED
    assert late.error is not None
    assert late.error.code == ErrorCode.RUNNER_UNAVAILABLE


def test_shutdown_does_not_wait_for_a_run_that_ignores_the_cancel(
    caplog: pytest.LogCaptureFixture,
) -> None:
    workload = _Workload()
    executor = _executor(workload)

    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(executor.run, WorkloadRequest(task="deaf", exec_id="e1"))
        assert workload.started.wait(TIMEOUT)
        stopping = threading.Thread(target=executor.shutdown, daemon=True)
        stopping.start()
        stopping.join(10)
        returned = not stopping.is_alive()
        closed_early = workload.closed.is_set()
        workload.release.set()

        assert pending.result(TIMEOUT).succeeded
    assert returned and not closed_early
    assert workload.closed.is_set()
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_after_shutdown_a_run_that_raises_still_closes_the_workload() -> None:
    workload = _Workload()
    executor = _executor(workload)

    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(
            executor.run, WorkloadRequest(task="deaf_abort", exec_id="e1")
        )
        assert workload.started.wait(TIMEOUT)
        executor.shutdown()
        workload.release.set()

        with pytest.raises(_Abort):
            pending.result(TIMEOUT)
    assert workload.closed.is_set()


class _CallOrder(InProcessWorkloadRunner):
    def __init__(self, workload: Workload, calls: List[str]) -> None:
        super().__init__(workload)
        self.calls = calls

    def close(self, timeout: Optional[float] = None) -> bool:
        self.calls.append("close")
        return super().close(timeout)

    def cancel(self, exec_id: str, reason: str = "UNSET") -> bool:
        self.calls.append(f"cancel {reason}")
        return super().cancel(exec_id, reason)

    def cancel_all(self, reason: str = "UNSET") -> int:
        self.calls.append(f"cancel_all {reason}")
        return super().cancel_all(reason)


def test_shutdown_stops_admitting_then_cancels_for_a_shutdown() -> None:
    calls: List[str] = []

    WorkloadExecutor("pool-a", _CallOrder(_Workload(), calls)).shutdown()

    assert calls == ["close", f"cancel_all {CancelReason.SHUTDOWN}"]


def test_a_kill_cancels_with_the_requested_reason() -> None:
    calls: List[str] = []
    executor = WorkloadExecutor("pool-a", _CallOrder(_Workload(), calls))

    executor.signal(SignalRequest(exec_id="exec-1", signal="KILL"))

    assert calls == [f"cancel {CancelReason.REQUESTED}"]
