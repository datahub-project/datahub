import asyncio
import json
import logging
import os
import re
import signal
import sys
import tempfile
from collections import deque
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional

import pydantic

from datahub.executor.common.config import ConfigModel
from datahub.executor.context.execution_context import ExecutionContext
from datahub.executor.context.executor_context import ExecutorContext
from datahub.executor.execution.sub_process_task_common import (
    PreparedRun,
    SubProcessRecipeTaskArgs,
    SubProcessTaskUtil,
)
from datahub.executor.execution.task import Task, TaskError
from datahub.masking.masking_filter import SecretMaskingFilter

logger = logging.getLogger(__name__)

DEFAULT_LIMIT = 200
MAX_LIMIT = 1000

# Nothing else bounds a probe: the executor's own ceiling is a day, long after
# whoever asked for the listing stopped waiting for it.
DEFAULT_TIMEOUT_SECONDS = 150.0
TERMINATE_GRACE_SECONDS = 10

_COMMAND_NAME = re.compile(r"[a-z][a-z0-9_]*")
_PARAM_NAME = re.compile(r"[a-z][a-z0-9_-]*")

# What click prints when the CLI predates the probe. A command the connector does
# not have reads differently ("unknown probe method"), and is the caller's mistake.
_NO_PROBE_IN_CLI = re.compile(r"No such command '(recipe|probe|run)'")

_UNSUPPORTED_REASON = (
    "This version of datahub does not have the 'recipe probe' command. "
    "You are likely running an old version."
)


class SubProcessProbeTaskConfig(ConfigModel):
    tmp_dir: str = "/tmp/datahub/ingest"
    timeout_seconds: float = pydantic.Field(default=DEFAULT_TIMEOUT_SECONDS, gt=0)


class SubProcessProbeTaskArgs(SubProcessRecipeTaskArgs):
    # One of the commands `datahub recipe probe methods` lists for the source.
    command: str
    params: Dict[str, str] = {}
    # Bounded here as well as in GraphQL: the execution request can also be
    # written through the OpenAPI and Rest.li endpoints.
    limit: int = pydantic.Field(default=DEFAULT_LIMIT, ge=1, le=MAX_LIMIT)

    @pydantic.field_validator("params", mode="before")
    @classmethod
    def _parse_params(cls, value: Any) -> Any:
        # Execution request arguments are a map of strings, so it arrives encoded.
        if isinstance(value, str):
            return json.loads(value) if value.strip() else {}
        return value

    @pydantic.field_validator("params", mode="after")
    @classmethod
    def _check_param_names(cls, value: Dict[str, str]) -> Dict[str, str]:
        for name in value:
            if not _PARAM_NAME.fullmatch(name):
                raise ValueError(f"{name!r} is not a valid probe parameter name")
        return value

    @pydantic.field_validator("command", mode="after")
    @classmethod
    def _check_command(cls, value: str) -> str:
        if not _COMMAND_NAME.fullmatch(value):
            raise ValueError(f"{value!r} is not a valid probe command name")
        return value


class SubProcessProbeTask(Task):
    """Run one read-only `datahub recipe probe` command against a recipe's source.

    The structured report is what `probe run` reports (`result`, `truncated`,
    `warnings`, `failures`, ...) plus `supported`, which is false when the CLI is
    too old to probe. When the probe gave no answer, `error` says why and the
    task fails.
    """

    config: SubProcessProbeTaskConfig
    tmp_dir: str
    ctx: ExecutorContext

    @classmethod
    def create(cls, config: dict, ctx: ExecutorContext) -> "Task":
        return cls(SubProcessProbeTaskConfig.model_validate(config), ctx)

    def __init__(self, config: SubProcessProbeTaskConfig, ctx: ExecutorContext):
        self.config = config
        self.tmp_dir = config.tmp_dir
        self.ctx = ctx

    async def execute(self, args: dict, ctx: ExecutionContext) -> None:
        validated_args = SubProcessProbeTaskArgs.model_validate(args)

        # mkdtemp because it is readable by this user only: the report in it
        # names real objects of the source.
        os.makedirs(self.tmp_dir, exist_ok=True)
        exec_out_dir = tempfile.mkdtemp(prefix=f"{ctx.exec_id}-", dir=self.tmp_dir)
        cli_report_file = Path(exec_out_dir) / "probe_run.json"
        report_out_file = Path(exec_out_dir) / "probe_report.json"
        log_lines: Deque[str] = deque(maxlen=SubProcessTaskUtil.MAX_LOG_LINES)
        masking_filter: Optional[SecretMaskingFilter] = None
        error: Optional[str] = None

        try:
            try:
                prepared = await SubProcessTaskUtil.prepare_recipe_run(
                    validated_args,
                    execution_ctx=ctx,
                    executor_ctx=self.ctx,
                    exec_out_dir=exec_out_dir,
                )
                masking_filter = SecretMaskingFilter()
                return_code = await self._run_probe(
                    prepared, validated_args, cli_report_file, log_lines, masking_filter
                )
                report = self._build_report(
                    self._read_cli_report(cli_report_file),
                    return_code,
                    log_lines,
                    validated_args.limit,
                )
            except Exception as e:
                # Whoever asked reads the reason from the report, not from the logs.
                logger.warning("The probe could not be run", exc_info=True)
                report = {"supported": True, "error": str(e) or type(e).__name__}
            if report.get("error") is not None:
                # finalize_task_output masks only the report. This text also goes to
                # report_error and the TaskError, and a failed setup can quote a
                # credential, such as one in a package index URL.
                error = SecretMaskingFilter().mask_text(report["error"])
                report["error"] = error
            report_out_file.write_text(json.dumps(report))
        finally:
            SubProcessTaskUtil.finalize_task_output(
                str(report_out_file),
                exec_out_dir,
                log_lines,
                ctx,
                masking_filter=masking_filter,
            )

        if error is not None:
            message = f"Failed to execute 'datahub recipe probe': {error}"
            ctx.get_report().report_error(message)
            raise TaskError(message)
        ctx.get_report().report_info("Successfully executed 'datahub recipe probe'")

    async def _run_probe(
        self,
        prepared: PreparedRun,
        args: SubProcessProbeTaskArgs,
        cli_report_file: Path,
        log_lines: Deque[str],
        masking_filter: SecretMaskingFilter,
    ) -> int:
        process = await asyncio.create_subprocess_exec(
            prepared.venv_ref.command("datahub"),
            "recipe",
            "probe",
            "run",
            args.command,
            "--recipe",
            "-",
            "--report-to",
            str(cli_report_file),
            # Everything after this is a parameter of the command, so no value can
            # be read as --recipe or --report-to.
            "--",
            *(f"--{name}={value}" for name, value in args.params.items()),
            env=prepared.subprocess_env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            limit=SubProcessTaskUtil.SUBPROCESS_BUFFER_SIZE,
            # Its own process group, so stopping it also stops what it started.
            start_new_session=True,
        )
        try:
            return await asyncio.wait_for(
                self._communicate(
                    process, prepared.stdin_envelope, log_lines, masking_filter
                ),
                timeout=self.config.timeout_seconds,
            )
        except asyncio.TimeoutError as e:
            raise TaskError(
                "it did not finish within "
                f"{self.config.timeout_seconds:g} seconds and was stopped"
            ) from e
        finally:
            await self._stop(process)

    @staticmethod
    async def _communicate(
        process: asyncio.subprocess.Process,
        stdin_envelope: str,
        log_lines: Deque[str],
        masking_filter: SecretMaskingFilter,
    ) -> int:
        assert process.stdin is not None and process.stdout is not None
        try:
            process.stdin.write(stdin_envelope.encode())
            await process.stdin.drain()
            process.stdin.close()
        except (BrokenPipeError, ConnectionResetError):
            # An old CLI exits on the unknown command without reading its input.
            # Its output says so, and is read below.
            logger.debug("The probe exited before reading its recipe")

        async for raw_line in process.stdout:
            line = masking_filter.mask_text(raw_line.decode(errors="replace"))
            sys.stdout.write(line)
            log_lines.append(line)
        return await process.wait()

    @staticmethod
    async def _stop(process: asyncio.subprocess.Process) -> None:
        if process.returncode is not None:
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(process.wait(), timeout=TERMINATE_GRACE_SECONDS)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    @staticmethod
    def _read_cli_report(cli_report_file: Path) -> Optional[Dict[str, Any]]:
        try:
            report = json.loads(cli_report_file.read_text())
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as e:
            logger.warning("Could not read the probe's report: %s", e)
            return None
        return report if isinstance(report, dict) else None

    @staticmethod
    def _build_report(
        cli_report: Optional[Dict[str, Any]],
        return_code: int,
        log_lines: Deque[str],
        limit: int,
    ) -> Dict[str, Any]:
        if cli_report is None:
            if any(_NO_PROBE_IN_CLI.search(line) for line in log_lines):
                return {"supported": False, "unsupported_reason": _UNSUPPORTED_REASON}
            return {
                "supported": True,
                "error": _cli_error(log_lines)
                or f"it exited with code {return_code} and no result",
            }

        # A non-zero exit with a report is a partial listing: the CLI writes what it
        # read, and its `failures` say what is missing.
        report = {"supported": True, **cli_report}
        result = report.get("result")
        if isinstance(result, list) and len(result) > limit:
            report["result"] = result[:limit]
            report["truncated"] = True
        return report

    def close(self) -> None:
        pass


def _cli_error(log_lines: Deque[str]) -> Optional[str]:
    """The reason the CLI gave for failing, which it prints as {"error": ...}."""
    lines: List[str] = list(log_lines)
    for line in reversed(lines):
        try:
            parsed = json.loads(line)
        except ValueError:
            continue
        if isinstance(parsed, dict) and isinstance(parsed.get("error"), str):
            return parsed["error"]
    return None
