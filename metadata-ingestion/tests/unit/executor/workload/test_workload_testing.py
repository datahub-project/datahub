import threading
import unittest
from datetime import datetime
from typing import ClassVar, List, Optional

import pytest
from typing_extensions import Self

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
)
from datahub.testing import workload_conformance
from datahub.testing.workload_conformance import (
    WorkloadConformance,
    make_context,
    run_in_sync_host,
)


class _Abort(BaseException):
    pass


_TASKS = {"ok", "fail", "block", "not_json", "second_fails", "progress"} | {
    "block_then_wrong_reason",
    "fail_reserved",
    "fail_not_json",
    "fail_report_not_json",
    "report_not_plain_json",
    "block_then_report_not_json",
    "cancelled",
    "block_then_fail",
    "abort",
}


class _OneInstanceWorkload(Workload):
    """Allows one live instance per process, so a suite that leaks one fails.

    The tasks ok, progress, fail and block are right; each other task is wrong in
    one way.
    """

    _lock: ClassVar[threading.Lock] = threading.Lock()
    _live: ClassVar[bool] = False

    @classmethod
    def create(cls, config: WorkloadConfig, resources: WorkloadResources) -> Self:
        with cls._lock:
            if cls._live:
                raise RuntimeError("an instance is already live")
            cls._live = True
        return cls()

    def __init__(self) -> None:
        self._runs = 0

    def describe(self) -> WorkloadInfo:
        return WorkloadInfo(
            name="one-instance",
            version="1.0",
            tasks=frozenset(_TASKS),
        )

    def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        task = request.task
        if task == "fail":
            raise WorkloadException(
                "BAD_INPUT",
                "bad input",
                retry=RetryClass.NEVER,
            )
        if task == "fail_reserved":
            raise WorkloadException(
                ErrorCode.RUNNER_INVALID_REQUEST,
                "bad input",
                retry=RetryClass.NEVER,
                rejected=True,
            )
        if task == "fail_not_json":
            raise WorkloadException(
                "BAD_INPUT",
                "bad input",
                retry=RetryClass.NEVER,
                details={"value": object()},
            )
        if task == "fail_report_not_json":
            raise WorkloadException(
                "BAD_INPUT",
                "bad input",
                retry=RetryClass.NEVER,
                report={"value": object()},
            )
        if task == "cancelled":
            raise WorkloadCancelled(reason=CancelReason.REQUESTED)
        if task == "abort":
            raise _Abort()
        if task == "block":
            ctx.wait_cancelled(30)
            ctx.raise_if_cancelled()
        if task in (
            "block_then_fail",
            "block_then_report_not_json",
            "block_then_wrong_reason",
        ):
            poll = threading.Event()
            while not ctx.is_cancelled():
                poll.wait(0.01)
            if task == "block_then_report_not_json":
                raise WorkloadCancelled(
                    reason=CancelReason.REQUESTED, report={"value": object()}
                )
            if task == "block_then_wrong_reason":
                wrong = (
                    CancelReason.SHUTDOWN
                    if ctx.cancel_reason == CancelReason.REQUESTED
                    else CancelReason.REQUESTED
                )
                raise WorkloadCancelled(reason=wrong)
            raise WorkloadException("STOPPED", "stopped", retry="NEVER")
        if task == "second_fails":
            with self._lock:
                self._runs += 1
                if self._runs > 1:
                    raise RuntimeError("only one run per instance")
        if task == "not_json":
            return WorkloadOutput(details={"value": object()})
        if task == "report_not_plain_json":
            return WorkloadOutput(report={"at": datetime(2026, 1, 1)})
        if task == "progress":
            ctx.report_progress("working")
        return WorkloadOutput(outcome=task)

    def close(self) -> None:
        with self._lock:
            type(self)._live = False


def _make() -> Workload:
    return _OneInstanceWorkload.create(
        WorkloadConfig(executor_id="test"), WorkloadResources()
    )


class _MinimalConformance(WorkloadConformance):
    def make_workload(self) -> Workload:
        return _make()

    def ok_request(self) -> WorkloadRequest:
        return WorkloadRequest(task="ok", exec_id="exec-ok")


class TestOneInstanceWorkload(_MinimalConformance):
    def failing_request(self) -> Optional[WorkloadRequest]:
        return WorkloadRequest(task="fail", exec_id="exec-fail")

    def blocking_request(self) -> Optional[WorkloadRequest]:
        return WorkloadRequest(task="block", exec_id="exec-block")


@pytest.mark.parametrize(
    "case",
    [
        "test_failing_request_fails",
        "test_cancel_during_run",
        "test_cancel_all_during_run",
    ],
)
def test_optional_cases_are_skipped_without_their_request(case: str) -> None:
    with pytest.raises(unittest.SkipTest):
        getattr(_MinimalConformance(), case)()


@pytest.mark.parametrize(
    "method, task, case",
    [
        ("ok_request", "fail", "test_ok_request_succeeds"),
        ("ok_request", "not_json", "test_ok_request_succeeds"),
        ("ok_request", "abort", "test_ok_request_succeeds"),
        ("ok_request", "report_not_plain_json", "test_ok_request_succeeds"),
        ("ok_request", "second_fails", "test_concurrent_ok_requests"),
        ("failing_request", "ok", "test_failing_request_fails"),
        ("failing_request", "not_a_task", "test_failing_request_fails"),
        ("failing_request", "fail_not_json", "test_failing_request_fails"),
        ("failing_request", "fail_report_not_json", "test_failing_request_fails"),
        ("failing_request", "cancelled", "test_failing_request_fails"),
        ("failing_request", "fail_reserved", "test_failing_request_fails"),
        ("blocking_request", "ok", "test_cancel_during_run"),
        ("blocking_request", "block_then_fail", "test_cancel_during_run"),
        ("blocking_request", "block_then_report_not_json", "test_cancel_during_run"),
        ("blocking_request", "block_then_wrong_reason", "test_cancel_during_run"),
        ("blocking_request", "block_then_wrong_reason", "test_cancel_all_during_run"),
    ],
)
def test_a_wrong_workload_fails_the_case_and_is_closed(
    method: str, task: str, case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workload_conformance, "_TIMEOUT_SECONDS", 2.0)
    suite = _MinimalConformance()
    setattr(suite, method, lambda: WorkloadRequest(task=task, exec_id=f"exec-{task}"))

    with pytest.raises((AssertionError, ValueError, _Abort)):
        getattr(suite, case)()

    assert not _OneInstanceWorkload._live


@pytest.mark.parametrize("task", ["ok", "progress"])
def test_progress_is_optional(task: str) -> None:
    class _Suite(_MinimalConformance):
        def ok_request(self) -> WorkloadRequest:
            return WorkloadRequest(task=task, exec_id="exec-1")

    suite = _Suite()

    suite.test_ok_request_succeeds()
    suite.test_ok_request_with_a_progress_callback()


def test_info_that_is_not_json_fails_the_case_and_is_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    describe = _OneInstanceWorkload.describe
    monkeypatch.setattr(
        _OneInstanceWorkload,
        "describe",
        lambda self: describe(self).model_copy(update={"details": {"v": object()}}),
    )

    with pytest.raises(ValueError):
        _MinimalConformance().test_ok_request_succeeds()

    assert not _OneInstanceWorkload._live


class _UncopyableRequest(_MinimalConformance):
    def ok_request(self) -> WorkloadRequest:
        return WorkloadRequest(
            task="ok", exec_id="exec-ok", args={"lock": threading.Lock()}
        )


def test_a_request_that_cannot_be_copied_fails_the_case_without_a_workload() -> None:
    with pytest.raises(TypeError):
        _UncopyableRequest().test_ok_request_succeeds()

    assert not _OneInstanceWorkload._live


class _HangingWorkload(Workload):
    def __init__(self) -> None:
        self.release = threading.Event()
        self.closed = threading.Event()

    @classmethod
    def create(cls, config: WorkloadConfig, resources: WorkloadResources) -> Self:
        return cls()

    def describe(self) -> WorkloadInfo:
        return WorkloadInfo(
            name="hang",
            version="1.0",
            tasks=frozenset({"hang"}),
        )

    def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        self.release.wait(30)
        return WorkloadOutput()

    def close(self) -> None:
        self.closed.set()


class _OkRequestHangs(WorkloadConformance):
    def __init__(self) -> None:
        self.workloads: List[_HangingWorkload] = []

    def make_workload(self) -> Workload:
        self.workloads.append(_HangingWorkload())
        return self.workloads[-1]

    def ok_request(self) -> WorkloadRequest:
        return WorkloadRequest(task="hang", exec_id="exec-ok")


@pytest.mark.parametrize(
    "case", ["test_ok_request_succeeds", "test_concurrent_ok_requests"]
)
def test_a_run_that_does_not_return_fails_the_case_and_its_workload_closes_later(
    case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workload_conformance, "_TIMEOUT_SECONDS", 0.1)
    suite = _OkRequestHangs()
    try:
        with pytest.raises(AssertionError):
            getattr(suite, case)()
        assert not suite.workloads[-1].closed.is_set()
    finally:
        for workload in suite.workloads:
            workload.release.set()

    assert [workload.closed.wait(10) for workload in suite.workloads] == [True]


async def test_the_run_helper_works_from_a_running_loop() -> None:
    result = run_in_sync_host(_make(), WorkloadRequest(task="ok", exec_id="exec-1"))

    assert result.succeeded
    assert not _OneInstanceWorkload._live


def test_the_run_helper_passes_progress_to_the_host() -> None:
    texts: List[str] = []

    result = run_in_sync_host(
        _make(),
        WorkloadRequest(task="progress", exec_id="exec-1"),
        on_progress=texts.append,
    )

    assert result.succeeded and texts == ["working"]


def test_make_context_without_a_request_gives_a_new_run_and_its_control() -> None:
    (ctx, control), (other, _) = make_context(), make_context()

    control.cancel()

    assert (ctx.task, other.task) == ("test", "test")
    assert ctx.exec_id != other.exec_id
    assert ctx.is_cancelled() and not other.is_cancelled()
