"""Helpers for testing a `Workload`, provided for workload authors.

- `make_context` gives a real `WorkloadContext` for calling `Workload.run` directly.
- `run_in_sync_host` and `run_in_async_host` run one request through a real
  `InProcessWorkloadRunner` in each kind of host.
- `WorkloadConformance` is a suite of tests that every workload should pass.

This module does not import pytest, so it loads from the base install. Run
`WorkloadConformance` with pytest; plain `unittest` collects no tests. It is
provisional and may change in minor releases.
"""

import asyncio
import functools
import threading
import time
import unittest
import uuid
from concurrent.futures import Future
from typing import Callable, Generic, List, Optional, Sequence, Tuple, TypeVar

from datahub.executor.workload.contract import (
    ContextControl,
    Workload,
    WorkloadContext,
    WorkloadError,
    WorkloadInfo,
    WorkloadRequest,
    WorkloadResult,
    WorkloadStatus,
)
from datahub.executor.workload.runner import InProcessWorkloadRunner, WorkloadRunner

_TIMEOUT_SECONDS = 30.0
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


def run_in_sync_host(workload: Workload, request: WorkloadRequest) -> WorkloadResult:
    """Run `request` with `InProcessWorkloadRunner.run_sync`, then close the runner.

    The run gets a new thread, so this works from any thread. Closing the runner
    closes `workload`.
    """

    def host() -> WorkloadResult:
        runner = InProcessWorkloadRunner(workload)
        try:
            return runner.run_sync(request)
        finally:
            runner.close()

    return _Thread(host).result(None)


def run_in_async_host(workload: Workload, request: WorkloadRequest) -> WorkloadResult:
    """Run `request` with `InProcessWorkloadRunner.run_async`, then close the runner.

    The run gets its own event loop on a new thread, so this works from any thread.
    Closing the runner closes `workload`.
    """

    async def host() -> WorkloadResult:
        runner = InProcessWorkloadRunner(workload)
        try:
            return await runner.run_async(request)
        finally:
            await runner.aclose()

    return _Thread(lambda: asyncio.run(host())).result(None)


class WorkloadConformance:
    """Tests a `Workload` in a sync and an async host.

    Subclass it in a test module; pytest collects the inherited `test_*` methods::

        class TestMyWorkload(WorkloadConformance):
            def make_workload(self) -> Workload:
                config = WorkloadConfig(executor_id="test", max_concurrency=2)
                return MyWorkload.create(config, WorkloadResources())

            def ok_request(self) -> WorkloadRequest:
                return WorkloadRequest(task="my_task", exec_id="exec-1")

    Implement `failing_request` and `blocking_request` to enable the optional cases;
    without them those cases are reported as skipped. A case that waits on a run fails
    after 30 seconds; in the async host the run's worker thread still delays
    interpreter exit until the run returns. Every workload a case makes is closed, also
    when the case fails, so a workload that allows one live instance per process can
    use the suite; a run that outlives a failed case keeps its workload open until it
    returns. The ok and failure cases also check that the request's task is one of
    `describe().tasks`, and that the info and each result survive a JSON round trip.
    """

    def make_workload(self) -> Workload:
        """A new instance on every call. Keep `max_concurrency` small: one case runs
        that many requests at once."""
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
        `WorkloadCancelled`. None skips the cancel case."""
        return None

    def test_ok_request_succeeds_in_both_hosts(self) -> None:
        results = self._run_in_both_hosts(self.ok_request())
        for result in results:
            _expect(result.succeeded, f"ok_request did not succeed: {result}")
        _expect(
            results[0].outcome == results[1].outcome,
            f"outcomes differ between hosts: {[r.outcome for r in results]}",
        )

    def test_failure_matches_in_both_hosts(self) -> None:
        request = self.failing_request()
        if request is None:
            raise unittest.SkipTest("failing_request() returned None")
        ends = []
        for result in self._run_in_both_hosts(request):
            _expect(
                result.status in (WorkloadStatus.FAILED, WorkloadStatus.REJECTED),
                f"failing_request did not fail: {result}",
            )
            error = _error_of(result)
            ends.append((result.status, error.code, error.layer, error.retry))
        _expect(ends[0] == ends[1], f"failures differ between hosts: {ends}")

    def test_cancel_during_run(self) -> None:
        request = self.blocking_request()
        if request is None:
            raise unittest.SkipTest("blocking_request() returned None")
        for in_async_host in (False, True):
            runner = InProcessWorkloadRunner(self.make_workload())
            try:
                pending = _Thread(
                    functools.partial(
                        _run_all,
                        runner,
                        [request.model_copy(deep=True)],
                        in_async_host,
                    )
                )
                deadline = time.monotonic() + _TIMEOUT_SECONDS
                while not (runner.in_flight or pending.done()):
                    _expect(time.monotonic() < deadline, "blocking_request never ran")
                    time.sleep(0.001)
                if not runner.cancel(request.exec_id):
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

    def test_concurrent_ok_requests(self) -> None:
        request = self.ok_request()
        for in_async_host in (False, True):
            runner = InProcessWorkloadRunner(self.make_workload())
            try:
                requests = [
                    request.model_copy(
                        update={"exec_id": f"{request.exec_id}-{i}"}, deep=True
                    )
                    for i in range(runner.info.max_concurrency)
                ]
                results = _Thread(
                    functools.partial(_run_all, runner, requests, in_async_host)
                ).result(_TIMEOUT_SECONDS)
            finally:
                _close(runner)
            for result in results:
                _expect(
                    result.succeeded,
                    f"concurrent ok_request did not succeed: {result}",
                )

    def _run_in_both_hosts(self, request: WorkloadRequest) -> List[WorkloadResult]:
        results = []
        for run in (run_in_sync_host, run_in_async_host):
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
            result = _Thread(functools.partial(run, workload, copy)).result(
                _TIMEOUT_SECONDS
            )
            WorkloadResult.model_validate_json(result.model_dump_json())
            results.append(result)
        return results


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
    runner: WorkloadRunner,
    requests: Sequence[WorkloadRequest],
    in_async_host: bool,
) -> List[WorkloadResult]:
    if in_async_host:

        async def host() -> List[WorkloadResult]:
            return list(await asyncio.gather(*map(runner.run_async, requests)))

        return asyncio.run(host())
    calls = [_Thread(functools.partial(runner.run_sync, r)) for r in requests]
    return [call.result(_TIMEOUT_SECONDS) for call in calls]


def _close(runner: WorkloadRunner) -> None:
    """Close the runner now, or, while a run is still in flight, once it returns."""
    if not runner.close(0):
        _Thread(runner.close)


def _error_of(result: WorkloadResult) -> WorkloadError:
    if result.error is None:
        raise AssertionError(f"result has no error: {result}")
    return result.error


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
