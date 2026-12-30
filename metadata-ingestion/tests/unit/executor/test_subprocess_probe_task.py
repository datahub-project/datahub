import json
import os
import stat
import sys
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List
from unittest.mock import Mock, patch

import pytest
from pydantic import ValidationError

from datahub.executor.context.execution_context import ExecutionContext
from datahub.executor.context.executor_context import ExecutorContext
from datahub.executor.execution.sub_process_probe_task import (
    SubProcessProbeTask,
    SubProcessProbeTaskArgs,
    SubProcessProbeTaskConfig,
)
from datahub.executor.execution.task import TaskError
from datahub.masking.secret_registry import task_secret_scope

# Stands in for the venv's `datahub`: records how it was called, then acts out
# whatever the test wrote to behaviour.py.
FAKE_CLI = """#!{python}
import json, sys
from pathlib import Path
here = Path({here!r})
argv = sys.argv[1:]
report = Path(argv[argv.index("--report-to") + 1])
(here / "call.json").write_text(json.dumps({{
    "argv": argv,
    "stdin": "" if (here / "ignore_stdin").exists() else sys.stdin.read(),
    "dir_mode": report.parent.stat().st_mode,
    "dir": str(report.parent),
}}))
exec((here / "behaviour.py").read_text())
"""


class FakeCli:
    def __init__(self, here: Path):
        self.here = here
        self.path = here / "datahub"
        self.path.write_text(FAKE_CLI.format(python=sys.executable, here=str(here)))
        self.path.chmod(0o755)

    def behaves(self, code: str) -> None:
        (self.here / "behaviour.py").write_text(code)

    def reports(self, report: Dict[str, Any], exit_code: int = 0) -> None:
        self.behaves(
            f"report.write_text({json.dumps(report)!r}); sys.exit({exit_code})"
        )

    @property
    def call(self) -> Dict[str, Any]:
        return json.loads((self.here / "call.json").read_text())


@pytest.fixture
def cli(tmp_path: Path) -> Iterator[FakeCli]:
    fake = FakeCli(tmp_path)
    venv_ref = Mock(venv_loc=str(tmp_path))
    venv_ref.command.return_value = str(fake.path)
    with patch(
        "datahub.executor.execution.sub_process_task_common.setup_venv",
        return_value=venv_ref,
    ):
        yield fake


@pytest.fixture
def exec_ctx() -> ExecutionContext:
    ctx = Mock(spec=ExecutionContext, exec_id="exec-123")
    ctx.get_report.return_value = Mock()
    return ctx


async def _run(
    tmp_path: Path,
    exec_ctx: ExecutionContext,
    timeout_seconds: float = 30,
    **args: Any,
) -> None:
    executor_ctx = Mock(spec=ExecutorContext)
    executor_ctx.get_secret_stores.return_value = []
    task = SubProcessProbeTask(
        SubProcessProbeTaskConfig(
            tmp_dir=str(tmp_path / "runs"), timeout_seconds=timeout_seconds
        ),
        executor_ctx,
    )
    recipe = {"source": {"type": "kafka", "config": {}}}
    await task.execute(
        {"recipe": json.dumps(recipe), "command": "topics", **args}, exec_ctx
    )


def _report(exec_ctx: ExecutionContext) -> Dict[str, Any]:
    set_report: Any = exec_ctx.get_report().set_structured_report
    set_report.assert_called_once()
    return json.loads(set_report.call_args[0][0])


async def test_reports_what_the_probe_found(
    tmp_path: Path, cli: FakeCli, exec_ctx: ExecutionContext
) -> None:
    items = [{"id": "a", "name": "A"}]
    cli.reports({"result": items, "truncated": False, "failures": []})

    await _run(tmp_path, exec_ctx, params='{"limit": "5"}')

    assert _report(exec_ctx) == {
        "supported": True,
        "result": items,
        "truncated": False,
        "failures": [],
    }
    # The recipe travels on stdin, and the listing sits in a private directory
    # that is gone afterwards.
    assert "kafka" in json.loads(cli.call["stdin"])["__recipe_yaml__"]
    assert not any("kafka" in arg for arg in cli.call["argv"])
    assert stat.S_IMODE(cli.call["dir_mode"]) == 0o700
    assert not Path(cli.call["dir"]).exists()


async def test_a_param_value_cannot_become_an_option(
    tmp_path: Path, cli: FakeCli, exec_ctx: ExecutionContext
) -> None:
    cli.reports({"result": []})
    await _run(tmp_path, exec_ctx, params={"schema": "--recipe=/other"})

    argv: List[str] = cli.call["argv"]
    assert argv[argv.index("--") + 1 :] == ["--schema=--recipe=/other"]


async def test_a_partial_listing_is_kept_with_its_failures(
    tmp_path: Path, cli: FakeCli, exec_ctx: ExecutionContext
) -> None:
    cli.reports({"result": ["a"], "failures": ["db2: access denied"]}, exit_code=3)
    await _run(tmp_path, exec_ctx)
    assert _report(exec_ctx)["result"] == ["a"]
    assert _report(exec_ctx)["failures"] == ["db2: access denied"]


async def test_cutting_the_listing_is_reported(
    tmp_path: Path, cli: FakeCli, exec_ctx: ExecutionContext
) -> None:
    cli.reports({"result": ["a", "b", "c"], "truncated": False})
    await _run(tmp_path, exec_ctx, limit="2")
    assert _report(exec_ctx)["result"] == ["a", "b"]
    assert _report(exec_ctx)["truncated"] is True


async def test_a_failed_probe_says_why(
    tmp_path: Path, cli: FakeCli, exec_ctx: ExecutionContext
) -> None:
    cli.behaves("""print('{"error": "could not connect"}'); sys.exit(3)""")
    with pytest.raises(TaskError, match="could not connect"):
        await _run(tmp_path, exec_ctx)
    assert _report(exec_ctx) == {"supported": True, "error": "could not connect"}


async def test_a_cli_without_the_probe_is_unsupported_not_failed(
    tmp_path: Path, cli: FakeCli, exec_ctx: ExecutionContext
) -> None:
    # As click does, it exits without reading the recipe it is sent.
    (tmp_path / "ignore_stdin").touch()
    cli.behaves("""print("Error: No such command 'recipe'."); sys.exit(2)""")
    await _run(tmp_path, exec_ctx)
    assert _report(exec_ctx)["supported"] is False


async def test_a_hanging_probe_is_stopped(
    tmp_path: Path, cli: FakeCli, exec_ctx: ExecutionContext
) -> None:
    cli.behaves(
        "import os, time; (here / 'pid').write_text(str(os.getpid())); time.sleep(60)"
    )
    start = time.monotonic()
    with pytest.raises(TaskError, match="did not finish"):
        await _run(tmp_path, exec_ctx, timeout_seconds=3)
    assert time.monotonic() - start < 20
    with pytest.raises(ProcessLookupError):
        os.kill(int((tmp_path / "pid").read_text()), 0)
    assert list((tmp_path / "runs").iterdir()) == []
    assert _report(exec_ctx) == {
        "supported": True,
        "error": "it did not finish within 3 seconds and was stopped",
    }


async def test_a_failed_setup_gives_its_reason_in_the_report(
    tmp_path: Path, exec_ctx: ExecutionContext
) -> None:
    with (
        patch(
            "datahub.executor.execution.sub_process_task_common.setup_venv",
            side_effect=TaskError("no such version"),
        ),
        pytest.raises(TaskError, match="no such version"),
    ):
        await _run(tmp_path, exec_ctx)
    assert "no such version" in _report(exec_ctx)["error"]
    assert list((tmp_path / "runs").iterdir()) == []


async def test_a_failed_setup_does_not_leak_a_secret(
    tmp_path: Path, exec_ctx: ExecutionContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "index-pa55word-value"
    monkeypatch.setenv("PROBE_TEST_INDEX_PASSWORD", secret)
    recipe = {
        "source": {
            "type": "kafka",
            "config": {"password": "${PROBE_TEST_INDEX_PASSWORD}"},
        }
    }
    with (
        task_secret_scope(),
        patch(
            "datahub.executor.execution.sub_process_task_common.setup_venv",
            side_effect=TaskError(f"cannot reach https://user:{secret}@index/simple"),
        ),
        pytest.raises(TaskError) as raised,
    ):
        await _run(tmp_path, exec_ctx, recipe=json.dumps(recipe))

    report_error: Any = exec_ctx.get_report().report_error
    report_error.assert_called_once()
    assert "cannot reach" in str(raised.value)
    assert secret not in str(raised.value)
    assert secret not in report_error.call_args[0][0]
    assert secret not in _report(exec_ctx)["error"]


@pytest.mark.parametrize(
    "bad_args",
    [
        {"command": "--help"},
        {"params": {"--recipe": "x"}},
        {"params": {"a=b": "x"}},
        {"limit": 0},
        {"limit": 1001},
    ],
)
def test_arguments_that_are_not_a_probe_call_are_refused(
    bad_args: Dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        SubProcessProbeTaskArgs.model_validate(
            {"recipe": "{}", "command": "topics", **bad_args}
        )
