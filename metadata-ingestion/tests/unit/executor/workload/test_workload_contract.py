import copy
import json
import os
import pickle
import subprocess
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor, wait
from typing import Any, Callable, Dict, Optional, Type

import pytest
from pydantic import BaseModel, ValidationError

from datahub.executor.request.execution_request import ExecutionRequest
from datahub.executor.workload.contract import (
    CancelReason,
    ContextControl,
    ErrorCode,
    RetryClass,
    WorkloadCancelled,
    WorkloadConfig,
    WorkloadContext,
    WorkloadError,
    WorkloadException,
    WorkloadInfo,
    WorkloadOutput,
    WorkloadRequest,
    WorkloadResult,
    WorkloadStatus,
)
from datahub.utilities.str_enum import StrEnum

V1_ERROR: Dict[str, Any] = {
    "code": "RUNNER_UNHANDLED_ERROR",
    "message": "boom",
    "retry": "NEVER",
    "details": {"exception_type": "builtins.ValueError"},
}
V1_PAYLOADS: Dict[Type[BaseModel], Dict[str, Any]] = {
    WorkloadRequest: {
        "task": "my_task",
        "exec_id": "exec-1",
        "executor_id": "default",
        "args": {"key": "value"},
        "attempt": 1,
        "nominal_time_ms": 1700000000000,
    },
    WorkloadResult: {
        "exec_id": "exec-1",
        "task": "my_task",
        "attempt": 1,
        "status": "FAILED",
        "outcome": None,
        "error": V1_ERROR,
        "report": {"rows": 3},
        "logs": "line 1\n",
        "details": {},
        "workload_version": "1.0.0",
        "duration_ms": 12,
    },
    WorkloadError: V1_ERROR,
    WorkloadInfo: {
        "name": "my_workload",
        "version": "1.0.0",
        "tasks": ["my_task"],
        "idempotent_tasks": ["my_task"],
        "details": {},
    },
    WorkloadConfig: {"executor_id": "default", "options": {"key": "value"}},
}
WIRE_STRINGS: Dict[Type[StrEnum], Dict[str, str]] = {
    WorkloadStatus: {
        "SUCCEEDED": "SUCCEEDED",
        "FAILED": "FAILED",
        "REJECTED": "REJECTED",
        "CANCELLED": "CANCELLED",
    },
    RetryClass: {"NEVER": "NEVER", "SAFE": "SAFE", "IF_IDEMPOTENT": "IF_IDEMPOTENT"},
    ErrorCode: {
        "RUNNER_INVALID_REQUEST": "RUNNER_INVALID_REQUEST",
        "RUNNER_UNAVAILABLE": "RUNNER_UNAVAILABLE",
        "RUNNER_DUPLICATE_RUN": "RUNNER_DUPLICATE_RUN",
        "RUNNER_CANCELLED": "RUNNER_CANCELLED",
        "RUNNER_UNHANDLED_ERROR": "RUNNER_UNHANDLED_ERROR",
        "RUNNER_INVALID_OUTPUT": "RUNNER_INVALID_OUTPUT",
    },
    CancelReason: {"REQUESTED": "REQUESTED", "SHUTDOWN": "SHUTDOWN"},
}


@pytest.mark.parametrize("values", WIRE_STRINGS, ids=lambda values: values.__name__)
def test_wire_strings_are_unchanged(values: Type[StrEnum]) -> None:
    public = {member.name: member.value for member in values}

    assert public == WIRE_STRINGS[values]


def test_execution_request_round_trip() -> None:
    request = ExecutionRequest(
        executor_id="pool-a",
        exec_id="exec-1",
        name="my_task",
        args={"a": 1},
        progress_callback=print,
    )

    converted = WorkloadRequest.from_execution_request(request, attempt=2)

    assert converted == WorkloadRequest(
        task="my_task", exec_id="exec-1", executor_id="pool-a", args={"a": 1}, attempt=2
    )
    assert converted.to_execution_request() == ExecutionRequest(
        executor_id="pool-a", exec_id="exec-1", name="my_task", args={"a": 1}
    )


def test_missing_exec_id_is_filled_with_a_new_uuid() -> None:
    request = ExecutionRequest(name="my_task", args={})

    first = WorkloadRequest.from_execution_request(request).exec_id
    second = WorkloadRequest.from_execution_request(request).exec_id

    assert first != second
    assert str(uuid.UUID(first)) == first


@pytest.mark.parametrize(
    "model, field, value",
    [
        (WorkloadRequest, "task", ""),
        (WorkloadRequest, "exec_id", ""),
        (WorkloadRequest, "attempt", 0),
        (WorkloadError, "code", ""),
        (WorkloadError, "retry", ""),
        (WorkloadError, "cancel_reason", ""),
        (WorkloadResult, "exec_id", ""),
        (WorkloadResult, "task", ""),
        (WorkloadResult, "attempt", 0),
        (WorkloadInfo, "idempotent_tasks", ["other_task"]),
    ],
)
def test_out_of_range_values_are_rejected(
    model: Type[BaseModel], field: str, value: object
) -> None:
    with pytest.raises(ValidationError):
        model.model_validate({**V1_PAYLOADS[model], field: value})


_SHOWS_INPUT = """
import sys
from pydantic import ValidationError
from datahub.executor.workload import contract as c

value = sys.argv[1]
builds = [
    lambda: c.WorkloadRequest(task="t", exec_id="e", attempt=value),
    lambda: c.WorkloadError(code="X", message="x", retry="r", details=value),
    lambda: c.WorkloadOutput(details=value),
    lambda: c.WorkloadResult(
        exec_id="e", task="t", attempt=value, status="FAILED",
        workload_version="1", duration_ms=0,
    ),
    lambda: c.WorkloadConfig(executor_id="d", options=value),
    lambda: c.WorkloadInfo(name="n", version="1", tasks=["t"], details=value),
    lambda: c.WorkloadException("X", "x", retry="r", logs=[value]),
]
for build in builds:
    try:
        build()
    except ValidationError as e:
        print(value in str(e))
"""


def test_validation_errors_do_not_show_the_input_outside_debug_mode() -> None:
    env = {k: v for k, v in os.environ.items() if k != "DATAHUB_DEBUG"}

    shown = subprocess.run(
        [sys.executable, "-c", _SHOWS_INPUT, "s3cret-input-value"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()

    assert shown == ["False"] * 7


@pytest.mark.parametrize("model", [WorkloadRequest, WorkloadOutput, WorkloadConfig])
def test_inputs_reject_unknown_fields(model: Type[BaseModel]) -> None:
    with pytest.raises(ValidationError):
        model.model_validate({**V1_PAYLOADS.get(model, {}), "added_later": 1})


@pytest.mark.parametrize("model", V1_PAYLOADS, ids=lambda model: model.__name__)
def test_v1_payloads_still_parse(model: Type[BaseModel]) -> None:
    model.model_validate_json(json.dumps(V1_PAYLOADS[model]))


@pytest.mark.parametrize("model", [WorkloadResult, WorkloadError, WorkloadInfo])
def test_outputs_ignore_unknown_fields(model: Type[BaseModel]) -> None:
    model.model_validate({**V1_PAYLOADS[model], "added_later": 1})


def test_unknown_status_reads_as_not_succeeded() -> None:
    payload = {**V1_PAYLOADS[WorkloadResult], "status": "ADDED_LATER"}

    assert not WorkloadResult.model_validate(payload).succeeded


def test_result_has_an_error_iff_it_did_not_succeed() -> None:
    payload = V1_PAYLOADS[WorkloadResult]
    error = WorkloadError(code="X", message="x", retry="NEVER")

    with pytest.raises(ValidationError):
        WorkloadResult.model_validate(
            {**payload, "status": WorkloadStatus.SUCCEEDED, "error": error}
        )
    for status in (
        WorkloadStatus.FAILED,
        WorkloadStatus.REJECTED,
        WorkloadStatus.CANCELLED,
    ):
        with pytest.raises(ValidationError):
            WorkloadResult.model_validate({**payload, "status": status, "error": None})


def test_workload_exception_validates_its_error_when_raised() -> None:
    with pytest.raises(ValidationError):
        WorkloadException(404, "not found", retry="NEVER")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "fields",
    [{"report": {1: "x"}}, {"logs": ["line 1"]}],
    ids=["report", "logs"],
)
def test_a_report_or_logs_that_is_not_valid_is_refused_where_it_is_raised(
    fields: Dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        WorkloadException("DOWN", "down", retry="SAFE", **fields)
    with pytest.raises(ValidationError):
        WorkloadCancelled(reason=CancelReason.REQUESTED, **fields)


def test_workload_exception_carries_its_error() -> None:
    exc = WorkloadException(
        "BAD_CREDENTIALS",
        "token expired",
        retry=RetryClass.NEVER,
        details={"source": "gms"},
        rejected=True,
        report={"rows": 3},
        logs="line 1",
    )

    assert str(exc) == "token expired"
    assert exc.rejected
    assert (exc.report, exc.logs) == ({"rows": 3}, "line 1")
    assert (exc.code, exc.details) == ("BAD_CREDENTIALS", {"source": "gms"})
    assert exc.error == WorkloadError(
        code="BAD_CREDENTIALS",
        message="token expired",
        retry=RetryClass.NEVER,
        details={"source": "gms"},
    )
    assert WorkloadCancelled(reason=CancelReason.REQUESTED).error == WorkloadError(
        code=ErrorCode.RUNNER_CANCELLED,
        message="cancelled",
        retry=RetryClass.NEVER,
        cancel_reason=CancelReason.REQUESTED,
    )


@pytest.mark.parametrize(
    "reason, retry, expected",
    [
        (CancelReason.REQUESTED, None, RetryClass.NEVER),
        (CancelReason.SHUTDOWN, None, RetryClass.IF_IDEMPOTENT),
        ("ADDED_LATER", None, RetryClass.NEVER),
        (CancelReason.SHUTDOWN, RetryClass.NEVER, RetryClass.NEVER),
    ],
)
def test_a_cancel_carries_its_reason_and_a_retry_class_from_it_unless_given(
    reason: str, retry: Optional[str], expected: str
) -> None:
    error = WorkloadCancelled(reason=reason, retry=retry).error

    assert (error.cancel_reason, error.retry) == (reason, expected)


@pytest.mark.parametrize(
    "copy_exception",
    [copy.copy, copy.deepcopy, lambda exc: pickle.loads(pickle.dumps(exc))],
    ids=["copy", "deepcopy", "pickle"],
)
@pytest.mark.parametrize(
    "exc",
    [
        WorkloadException(
            "BAD_CREDENTIALS",
            "token expired",
            retry=RetryClass.NEVER,
            details={"source": "gms"},
            rejected=True,
            report={"rows": 3},
            logs="line 1",
        ),
        WorkloadCancelled(
            "cancelled (SHUTDOWN)",
            reason=CancelReason.SHUTDOWN,
            report={"rows": 3},
            logs="line 1",
        ),
    ],
    ids=["exception", "cancelled"],
)
def test_workload_exception_survives_copy_and_pickle(
    exc: WorkloadException,
    copy_exception: Callable[[WorkloadException], WorkloadException],
) -> None:
    copied = copy_exception(exc)

    assert type(copied) is type(exc)
    assert (copied.error, copied.rejected, copied.args) == (
        exc.error,
        exc.rejected,
        exc.args,
    )
    assert (copied.report, copied.logs) == ({"rows": 3}, "line 1")


@pytest.mark.parametrize(
    "first, then",
    [
        (CancelReason.REQUESTED, CancelReason.SHUTDOWN),
        (CancelReason.SHUTDOWN, CancelReason.REQUESTED),
    ],
    ids=["first-reason-stays", "request-replaces-shutdown"],
)
def test_context_reports_its_run_and_a_request_outranks_a_shutdown(
    first: str, then: str
) -> None:
    ctx = WorkloadContext(WorkloadRequest(task="t", exec_id="exec-1", attempt=3))
    control = ContextControl(ctx)
    assert (ctx.exec_id, ctx.task, ctx.attempt) == ("exec-1", "t", 3)
    assert not ctx.is_cancelled()
    ctx.raise_if_cancelled()

    control.cancel(first)
    control.cancel(then)

    assert ctx.is_cancelled()
    assert ctx.cancel_reason == CancelReason.REQUESTED
    with pytest.raises(WorkloadCancelled) as raised:
        ctx.raise_if_cancelled()
    assert (raised.value.error.cancel_reason, raised.value.error.retry) == (
        CancelReason.REQUESTED,
        RetryClass.NEVER,
    )


def test_an_empty_cancel_reason_is_refused() -> None:
    ctx = WorkloadContext(WorkloadRequest(task="t", exec_id="exec-1"))

    with pytest.raises(ValueError):
        ContextControl(ctx).cancel("")

    assert not ctx.is_cancelled()


def test_wait_cancelled_returns_once_the_run_is_cancelled() -> None:
    ctx = WorkloadContext(WorkloadRequest(task="t", exec_id="exec-1"))
    assert not ctx.wait_cancelled(0.01)

    with ThreadPoolExecutor(1) as pool:
        waited = pool.submit(ctx.wait_cancelled, 30)
        assert not wait([waited], timeout=0.1).done
        ContextControl(ctx).cancel()

        assert waited.result(30)
    assert ctx.wait_cancelled(0)
