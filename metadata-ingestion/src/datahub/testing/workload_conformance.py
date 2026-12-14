"""Helpers for testing a `Workload`, provided for workload authors.

- `make_context` gives a real `WorkloadContext` for calling `Workload.run` directly.
- `run_in_sync_host` runs one request through a real `InProcessWorkloadRunner`.
- `WorkloadConformance` is a suite of tests that every workload should pass.

This module does not import pytest, so it loads from the base install. Run
`WorkloadConformance` with pytest; plain `unittest` collects no tests. It is
provisional and may change in minor releases.
"""

import functools
import threading
import time
import unittest
import uuid
from concurrent.futures import Future
from typing import Callable, Generic, List, Optional, Sequence, Tuple, TypeVar

from datahub.executor.workload.contract import (
    CancelReason,
    ContextControl,
    ErrorCode,
    Workload,
    WorkloadContext,
    WorkloadInfo,
    WorkloadRequest,
    WorkloadResult,
    WorkloadStatus,
)
from datahub.executor.workload.runner import InProcessWorkloadRunner, WorkloadRunner

_TIMEOUT_SECONDS = 30.0
_CONCURRENT_RUNS = 2
_T = TypeVar("_T")


def make_context(
    request: Optional[WorkloadRequest] = None,
) -> Tuple[WorkloadContext, ContextControl]:
    """A context for calling `Workload.run` directly in a unit test, and its control.

    Without a request, the context is for task "test" with a random `exec_id`.
    """
    ctx = WorkloadContext(
        request or WorkloadRequest(task="test", exec_id=str(uuid.uuid4()))
    )
    return ctx, ContextControl(ctx)


def run_in_sync_host(
    workload: Workload,
    request: WorkloadRequest,
    *,
    on_progress: Optional[Callable[[str], None]] = None,
) -> WorkloadResult:
    """Run `request` with `InProcessWorkloadRunner.run_sync`, then close the runner.

    The run gets a new thread, so this works from any thread. Closing the runner
    closes `workload`. `on_progress` receives the run's progress.
    """

    def host() -> WorkloadResult:
        runner = InProcessWorkloadRunner(workload)
        try:
            return runner.run_sync(request, on_progress=on_progress)
        finally:
            runner.close()

    return _Thread(host).result(None)


class WorkloadConformance:
    """Tests a `Workload` through a real `InProcessWorkloadRunner`.

    Subclass it in a test module; pytest collects the inherited `test_*` methods::

        class TestMyWorkload(WorkloadConformance):
            def make_workload(self) -> Workload:
                config = WorkloadConfig(executor_id="test")
                return MyWorkload.create(config, WorkloadResources())

            def ok_request(self) -> WorkloadRequest:
                return WorkloadRequest(task="my_task", exec_id="exec-1")

    Implement `failing_request` and `blocking_request` to enable the optional cases;
    without them those cases are reported as skipped. A case that waits on a run fails
    after 30 seconds. Every workload a case makes is closed, also
    when the case fails, so a workload that allows one live instance per process can
    use the suite; a run that outlives a failed case keeps its workload open until it
    returns. The ok and failure cases also check that the request's task is one of
    `describe().tasks` and that the info serializes to JSON. The ok, failure and
    cancel cases check that the result, with its report and logs, comes back
    unchanged from a JSON round trip.
    """

    def make_workload(self) -> Workload:
        """A new instance on every call."""
        raise NotImplementedError

    def ok_request(self) -> WorkloadRequest:
        """A request that succeeds without external I/O (use fakes)."""
        raise NotImplementedError

    def failing_request(self) -> Optional[WorkloadRequest]:
        """A request for one of the workload's tasks whose run raises. None skips the
        failure case."""
        return None

    def blocking_request(self) -> Optional[WorkloadRequest]:
        """A request whose run keeps going until it is cancelled, then raises
        `WorkloadCancelled` with the context's reason, e.g. through
        `raise_if_cancelled`. The cancel cases stop it with `cancel` and with
        `cancel_all`. The run may poll `is_cancelled` or wait in `wait_cancelled`.
        None skips the cancel cases."""
        return None

    def test_ok_request_succeeds(self) -> None:
        result = self._run_in_host(self.ok_request())
        _expect(result.succeeded, f"ok_request did not succeed: {result}")

    def test_ok_request_with_a_progress_callback(self) -> None:
        texts: List[str] = []
        result = self._run_in_host(self.ok_request(), on_progress=texts.append)
        _expect(
            result.succeeded,
            f"ok_request did not succeed with a progress callback: {result}",
        )

    def test_failing_request_fails(self) -> None:
        request = self.failing_request()
        if request is None:
            raise unittest.SkipTest("failing_request() returned None")
        result = self._run_in_host(request)
        _expect(
            result.status in (WorkloadStatus.FAILED, WorkloadStatus.REJECTED),
            f"failing_request did not fail: {result}",
        )
        _expect(
            result.error is not None
            and result.error.code != ErrorCode.RUNNER_INVALID_OUTPUT,
            "failing_request raised a reserved code or returned something that is not "
            f"a WorkloadOutput: {result}",
        )

    def test_cancel_during_run(self) -> None:
        self._cancel_during_run(
            lambda runner, exec_id: runner.cancel(exec_id, CancelReason.REQUESTED),
            CancelReason.REQUESTED,
        )

    def test_cancel_all_during_run(self) -> None:
        self._cancel_during_run(
            lambda runner, exec_id: runner.cancel_all(CancelReason.SHUTDOWN),
            CancelReason.SHUTDOWN,
        )

    def _cancel_during_run(
        self, cancel: Callable[[WorkloadRunner, str], object], reason: str
    ) -> None:
        request = self.blocking_request()
        if request is None:
            raise unittest.SkipTest("blocking_request() returned None")
        runner = InProcessWorkloadRunner(self.make_workload())
        try:
            pending = _Thread(
                functools.partial(_run_all, runner, [request.model_copy(deep=True)])
            )
            deadline = time.monotonic() + _TIMEOUT_SECONDS
            while not (runner.in_flight or pending.done()):
                _expect(time.monotonic() < deadline, "blocking_request never ran")
                time.sleep(0.001)
            if not cancel(runner, request.exec_id):
                raise AssertionError(
                    "blocking_request ended before it was cancelled: "
                    f"{pending.result(_TIMEOUT_SECONDS)}"
                )
            [result] = pending.result(_TIMEOUT_SECONDS)
        finally:
            _close(runner)
        _expect(
            result.status == WorkloadStatus.CANCELLED,
            f"blocking_request was not cancelled: {result}",
        )
        _expect(
            result.error is not None and result.error.cancel_reason == reason,
            f"blocking_request did not pass the cancel reason on: {result}",
        )
        _expect_unchanged_by_json(result)

    def test_concurrent_ok_requests(self) -> None:
        """Runs two copies of `ok_request` on one instance from two threads.

        They overlap only if `run` takes a while.
        """
        request = self.ok_request()
        runner = InProcessWorkloadRunner(self.make_workload())
        try:
            requests = [
                request.model_copy(
                    update={"exec_id": f"{request.exec_id}-{i}"}, deep=True
                )
                for i in range(_CONCURRENT_RUNS)
            ]
            results = _Thread(functools.partial(_run_all, runner, requests)).result(
                _TIMEOUT_SECONDS
            )
        finally:
            _close(runner)
        for result in results:
            _expect(
                result.succeeded,
                f"concurrent ok_request did not succeed: {result}",
            )

    def _run_in_host(
        self,
        request: WorkloadRequest,
        on_progress: Optional[Callable[[str], None]] = None,
    ) -> WorkloadResult:
        copy = request.model_copy(deep=True)
        workload = self.make_workload()
        try:
            info = workload.describe()
            WorkloadInfo.model_validate_json(info.model_dump_json())
            _expect(
                copy.task in info.tasks,
                f"task {copy.task!r} is not one of {sorted(info.tasks)}",
            )
        except BaseException:
            workload.close()
            raise
        result = _Thread(
            functools.partial(run_in_sync_host, workload, copy, on_progress=on_progress)
        ).result(_TIMEOUT_SECONDS)
        _expect_unchanged_by_json(result)
        return result


class _Thread(Generic[_T]):
    """Calls `fn` on a new daemon thread, so that a caller can stop waiting for it."""

    def __init__(self, fn: Callable[[], _T]) -> None:
        self._future: "Future[_T]" = Future()
        self._thread = threading.Thread(target=self._target, args=(fn,), daemon=True)
        self._thread.start()

    def _target(self, fn: Callable[[], _T]) -> None:
        try:
            self._future.set_result(fn())
        except BaseException as e:
            self._future.set_exception(e)

    def done(self) -> bool:
        return not self._thread.is_alive()

    def result(self, timeout: Optional[float]) -> _T:
        self._thread.join(timeout)
        _expect(not self._thread.is_alive(), f"still running after {timeout} s")
        return self._future.result()


def _run_all(
    runner: WorkloadRunner, requests: Sequence[WorkloadRequest]
) -> List[WorkloadResult]:
    calls = [_Thread(functools.partial(runner.run_sync, r)) for r in requests]
    return [call.result(_TIMEOUT_SECONDS) for call in calls]


def _close(runner: WorkloadRunner) -> None:
    """Close the runner now, or, while a run is still in flight, once it returns."""
    if not runner.close(0):
        _Thread(runner.close)


def _expect_unchanged_by_json(result: WorkloadResult) -> None:
    back = WorkloadResult.model_validate_json(result.model_dump_json())
    _expect(back == result, f"result changes in a JSON round trip: {back}")


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
