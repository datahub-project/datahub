"""`WorkloadExecutor`: an `Executor` that runs a workload through a `WorkloadRunner`.

Provisional, as `datahub.executor.workload.contract` is.
"""

import logging
from datetime import datetime, timezone
from typing import Callable, Dict, Optional

import pydantic_core

from datahub.executor.context.execution_context import ExecutionContext
from datahub.executor.execution.executor import Executor
from datahub.executor.request.execution_request import ExecutionRequest
from datahub.executor.request.signal_request import SignalRequest
from datahub.executor.result.execution_result import ExecutionResult, Type
from datahub.executor.workload.contract import (
    CancelReason,
    WorkloadRequest,
    WorkloadResult,
    WorkloadStatus,
)
from datahub.executor.workload.runner import WorkloadRunner
from datahub.masking.masking_filter import SecretMaskingFilter
from datahub.masking.secret_registry import SecretRegistry

logger = logging.getLogger(__name__)

_RESULT_TYPES: Dict[str, Type] = {
    WorkloadStatus.SUCCEEDED.value: Type.SUCCESS,
    WorkloadStatus.FAILED.value: Type.FAILURE,
    WorkloadStatus.CANCELLED.value: Type.CANCELLED,
    WorkloadStatus.REJECTED.value: Type.FAILURE,
}


class WorkloadReporter:
    """What `WorkloadExecutor` tells its host about each run. Both methods do nothing.

    A host subclasses it to record runs. The executor calls it on the thread that
    calls `run`, so an implementation must be thread-safe. `finished` is not called
    when `run` raises: on a thread that runs an asyncio event loop, or for a workload
    `BaseException`.
    """

    def started(self, request: WorkloadRequest) -> None:
        """Before the run. If this raises, the run does not start and `run` raises."""

    def finished(self, request: WorkloadRequest, result: WorkloadResult) -> None:
        """With the masked result. If this raises, it is logged at ERROR and `run`
        still returns the result.

        A REJECTED RUNNER_DUPLICATE_RUN result is for a second request while the run
        with that `exec_id` is still in flight: do not record it as that run's status.
        """


class WorkloadExecutor(Executor):
    """An `Executor` that runs each request through a `WorkloadRunner`.

    `run` takes a `WorkloadRequest` and returns the full `WorkloadResult`; `execute`
    takes an `ExecutionRequest`, whose `name` is the task, and returns an
    `ExecutionResult`. Both mask the result's `error.message`, `logs` and `report`,
    and each progress text, against the secrets of the thread that calls `run`, also
    for progress the workload reports from its own threads. The report is converted
    to JSON-safe values first (a set becomes a list, a value JSON can't hold its
    `str`), so a set or such a value no longer stops it from encoding; then every
    string value in it is masked, and its keys are kept as they are. `outcome`,
    `details` and `error.details` are passed on as the workload gave them, and the
    runner's own log lines are masked only where the process installs the masking
    filter. The executor owns the runner. Thread-safe when the reporter is.
    """

    def __init__(
        self,
        executor_id: str,
        runner: WorkloadRunner,
        *,
        reporter: Optional[WorkloadReporter] = None,
    ) -> None:
        self._executor_id = executor_id
        self._runner = runner
        self._reporter = reporter or WorkloadReporter()
        self._shut_down = False

    def run(
        self,
        request: WorkloadRequest,
        *,
        on_progress: Optional[Callable[[str], None]] = None,
    ) -> WorkloadResult:
        """Run `request` and return its masked result.

        Calls the reporter's `started` before the run and `finished` with the result.
        `on_progress` receives each progress text, masked. Raises what `started` and
        `WorkloadRunner.run_sync` raise.
        """
        masking = SecretMaskingFilter(SecretRegistry.get_instance())
        self._reporter.started(request)

        def progress(text: str) -> None:
            if on_progress is not None:
                on_progress(masking.mask_text(text))

        try:
            result = _masked(
                self._runner.run_sync(request, on_progress=progress), masking
            )
            try:
                self._reporter.finished(request, result)
            except Exception:
                logger.error(
                    "%s: run %s ended %s; the reporter's finished raised",
                    self._executor_id,
                    request.exec_id,
                    result.status,
                    exc_info=True,
                )
            return result
        finally:
            if self._shut_down:
                self._runner.close(timeout=0)

    def execute(self, request: ExecutionRequest) -> ExecutionResult:
        """Run `request` with `run`, passing `request.progress_callback` as `on_progress`.

        SUCCEEDED is SUCCESS and CANCELLED is CANCELLED. FAILED, REJECTED and any
        other status are FAILURE. The result's report becomes the `ExecutionReport`'s
        structured report, as JSON, its logs the report's logs, and its error an error
        line, which `ExecutionReport` also prints to stdout. The `ExecutionResult`
        has no field for `outcome`, `details`, `error.details`, the retry class or the
        cancel reason: a host that acts on them calls `run`. Raises instead of
        returning when the reporter's `started` raises, when it is called on a thread
        that runs an asyncio event loop, or when the workload raises a `BaseException`
        that is not an `Exception`.
        """
        context = ExecutionContext(request)
        result = self.run(
            WorkloadRequest.from_execution_request(
                request.model_copy(update={"exec_id": context.get_execution_id()})
            ),
            on_progress=request.progress_callback,
        )
        report = context.get_report()
        if result.report is not None:
            report.set_structured_report(pydantic_core.to_json(result.report).decode())
        if result.logs is not None:
            report.set_logs(result.logs)
        if result.error is not None:
            report.report_error(f"{result.error.code}: {result.error.message}")
        execution_result = ExecutionResult(
            context, _RESULT_TYPES.get(result.status, Type.FAILURE)
        )
        execution_result.end_time = datetime.now(timezone.utc)
        return execution_result

    def signal(self, request: SignalRequest) -> None:
        """KILL asks the run with `request.exec_id` to stop; other signals are ignored.

        A KILL is not remembered: one that comes before the run is admitted, e.g. while
        the reporter's `started` runs, finds no run and is only logged at WARNING, and
        the run then starts. A host sends KILL again until the run has ended.
        """
        if request.signal == "KILL" and not self._runner.cancel(
            request.exec_id, CancelReason.REQUESTED
        ):
            logger.warning(
                "KILL for %s: no run in flight, not admitted yet or already ended",
                request.exec_id,
            )

    def shutdown(self) -> None:
        """Stop admitting runs and ask every run in flight to stop, without waiting.

        The workload is closed now if no run is in flight, otherwise when the last one
        returns. Raises RuntimeError on a thread that runs an asyncio event loop.
        """
        self._shut_down = True
        self._runner.close(timeout=0)
        self._runner.cancel_all(CancelReason.SHUTDOWN)

    def get_id(self) -> str:
        return self._executor_id


def _masked(result: WorkloadResult, masking: SecretMaskingFilter) -> WorkloadResult:
    update: Dict[str, object] = {}
    if result.error is not None:
        update["error"] = result.error.model_copy(
            update={"message": masking.mask_text(result.error.message)}
        )
    if result.logs is not None:
        update["logs"] = masking.mask_text(result.logs)
    if result.report is not None:
        update["report"] = _mask_values(
            pydantic_core.to_jsonable_python(result.report, serialize_unknown=True),
            masking,
        )
    return result.model_copy(update=update)


def _mask_values(value: object, masking: SecretMaskingFilter) -> object:
    if isinstance(value, str):
        return masking.mask_text(value)
    if isinstance(value, dict):
        return {key: _mask_values(item, masking) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_mask_values(item, masking) for item in value]
    return value
