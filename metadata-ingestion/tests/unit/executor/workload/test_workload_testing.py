import threading
import unittest
from typing import Callable, ClassVar, List, Optional

import anyio.from_thread
import pytest
from typing_extensions import Self

from datahub.executor.workload.contract import (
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
)
from datahub.testing import workload_conformance
from datahub.testing.workload_conformance import (
    WorkloadConformance,
    make_context,
    run_in_async_host,
    run_in_sync_host,
)

HOSTS = ("sync", "async")


class _Abort(BaseException):
    pass


def _host() -> str:
    try:
        anyio.from_thread.check_cancelled()
    except RuntimeError:
        return "sync"
    return "async"


_TASKS = {"ok", "fail", "block", "host", "not_json", "second_fails"} | {
    "fail_by_host",
    "fail_not_json",
    "cancelled",
    "block_then_fail",
    "abort",
}


class _OneInstanceWorkload(Workload):
    """Allows one live instance per process, so a suite that leaks one fails.

    The tasks ok, fail and block are right; each other task is wrong in one way.
    `<task>@sync` and `<task>@async` are wrong only in that host.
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
            tasks=frozenset(
                _TASKS | {f"{task}@{host}" for task in _TASKS for host in HOSTS}
            ),
            max_concurrency=2,
        )

    def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        task, _, only_in = request.task.partition("@")
        if only_in and only_in != _host():
            task = "block" if task.startswith("block") else "ok"
        if task in ("fail", "fail_by_host"):
            code = "BAD_INPUT" if task == "fail" else f"BAD_INPUT_{_host()}"
            raise WorkloadException(
                code, "bad input", layer=ErrorLayer.REQUEST, retry=RetryClass.NEVER
            )
        if task == "fail_not_json":
            raise WorkloadException(
                "BAD_INPUT",
                "bad input",
                layer=ErrorLayer.REQUEST,
                retry=RetryClass.NEVER,
                details={"value": object()},
            )
        if task == "cancelled":
            raise WorkloadCancelled()
        if task == "abort":
            raise _Abort()
        if task in ("block", "block_then_fail"):
            poll = threading.Event()
            while not ctx.is_cancelled():
                poll.wait(0.01)
            if task == "block_then_fail":
                raise WorkloadException(
                    "STOPPED", "stopped", layer=ErrorLayer.WORKLOAD, retry="never"
                )
            ctx.raise_if_cancelled()
        if task == "second_fails":
            with self._lock:
                self._runs += 1
                if self._runs > 1:
                    raise RuntimeError("only one run per instance")
        if task == "not_json":
            return WorkloadOutput(details={"value": object()})
        return WorkloadOutput(outcome=_host() if task == "host" else task)

    def close(self) -> None:
        with self._lock:
            type(self)._live = False


def _make() -> Workload:
    return _OneInstanceWorkload.create(
        WorkloadConfig(executor_id="test", max_concurrency=2), WorkloadResources()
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
    "case", ["test_failure_matches_in_both_hosts", "test_cancel_during_run"]
)
def test_optional_cases_are_skipped_without_their_request(case: str) -> None:
    with pytest.raises(unittest.SkipTest):
        getattr(_MinimalConformance(), case)()


@pytest.mark.parametrize(
    "method, task, case",
    [
        ("ok_request", "fail", "test_ok_request_succeeds_in_both_hosts"),
        ("ok_request", "host", "test_ok_request_succeeds_in_both_hosts"),
        ("ok_request", "not_json", "test_ok_request_succeeds_in_both_hosts"),
        ("ok_request", "abort", "test_ok_request_succeeds_in_both_hosts"),
        ("ok_request", "abort@async", "test_ok_request_succeeds_in_both_hosts"),
        ("ok_request", "second_fails", "test_concurrent_ok_requests"),
        ("failing_request", "ok", "test_failure_matches_in_both_hosts"),
        ("failing_request", "fail_by_host", "test_failure_matches_in_both_hosts"),
        ("failing_request", "not_a_task", "test_failure_matches_in_both_hosts"),
        ("failing_request", "fail_not_json", "test_failure_matches_in_both_hosts"),
        ("failing_request", "cancelled", "test_failure_matches_in_both_hosts"),
        ("blocking_request", "ok", "test_cancel_during_run"),
        ("blocking_request", "block_then_fail", "test_cancel_during_run"),
        ("blocking_request", "block_then_fail@sync", "test_cancel_during_run"),
        ("blocking_request", "block_then_fail@async", "test_cancel_during_run"),
        ("ok_request", "second_fails@sync", "test_concurrent_ok_requests"),
        ("ok_request", "second_fails@async", "test_concurrent_ok_requests"),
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
        _MinimalConformance().test_ok_request_succeeds_in_both_hosts()

    assert not _OneInstanceWorkload._live


class _UncopyableRequest(_MinimalConformance):
    def ok_request(self) -> WorkloadRequest:
        return WorkloadRequest(
            task="ok", exec_id="exec-ok", args={"lock": threading.Lock()}
        )


def test_a_request_that_cannot_be_copied_fails_the_case_without_a_workload() -> None:
    with pytest.raises(TypeError):
        _UncopyableRequest().test_ok_request_succeeds_in_both_hosts()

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
            tasks=frozenset({"hang", "hang@async"}),
            max_concurrency=1,
        )

    def run(self, request: WorkloadRequest, ctx: WorkloadContext) -> WorkloadOutput:
        if request.task == "hang" or _host() == "async":
            self.release.wait(30)
        return WorkloadOutput()

    def close(self) -> None:
        self.closed.set()


class _OkRequestHangs(WorkloadConformance):
    def __init__(self, task: str) -> None:
        self.task = task
        self.workloads: List[_HangingWorkload] = []

    def make_workload(self) -> Workload:
        self.workloads.append(_HangingWorkload())
        return self.workloads[-1]

    def ok_request(self) -> WorkloadRequest:
        return WorkloadRequest(task=self.task, exec_id="exec-ok")


@pytest.mark.parametrize("task, workloads", [("hang", 1), ("hang@async", 2)])
@pytest.mark.parametrize(
    "case", ["test_ok_request_succeeds_in_both_hosts", "test_concurrent_ok_requests"]
)
def test_a_run_that_does_not_return_fails_the_case_and_its_workload_closes_later(
    case: str, task: str, workloads: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workload_conformance, "_TIMEOUT_SECONDS", 0.1)
    suite = _OkRequestHangs(task)
    try:
        with pytest.raises(AssertionError):
            getattr(suite, case)()
        assert not suite.workloads[-1].closed.is_set()
    finally:
        for workload in suite.workloads:
            workload.release.set()

    assert [workload.closed.wait(10) for workload in suite.workloads] == [
        True
    ] * workloads


@pytest.mark.parametrize("run_in_host", [run_in_sync_host, run_in_async_host])
async def test_the_run_helpers_work_from_a_running_loop(
    run_in_host: Callable[[Workload, WorkloadRequest], WorkloadResult],
) -> None:
    result = run_in_host(_make(), WorkloadRequest(task="ok", exec_id="exec-1"))

    assert result.succeeded
    assert not _OneInstanceWorkload._live


def test_make_context_without_a_request_gives_a_new_run_and_its_control() -> None:
    (ctx, control), (other, _) = make_context(), make_context()

    control.cancel()

    assert (ctx.task, other.task) == ("test", "test")
    assert ctx.exec_id != other.exec_id
    assert ctx.is_cancelled() and not other.is_cancelled()
