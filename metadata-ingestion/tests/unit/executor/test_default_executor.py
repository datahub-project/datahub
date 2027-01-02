from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional
from unittest.mock import AsyncMock, Mock

import pytest

from datahub.executor.context.execution_context import ExecutionContext
from datahub.executor.context.executor_context import ExecutorContext
from datahub.executor.execution.default_executor import (
    DefaultExecutor,
    DefaultExecutorConfig,
)
from datahub.executor.execution.task import Task, TaskConfig
from datahub.executor.request.execution_request import ExecutionRequest
from datahub.executor.result.execution_result import Type
from datahub.secret.environment_secret_store import EnvironmentSecretStore
from datahub.secret.secret_store import SecretStore, SecretStoreConfig


class TestDefaultExecutorConfig:
    def test_default_executor_config_defaults(self) -> None:
        """Test that DefaultExecutorConfig properly handles default values."""
        config = DefaultExecutorConfig(
            id="test-executor",
            task_configs=[TaskConfig(name="test-task", type="test-type", configs={})],
        )

        assert config.id == "test-executor"
        assert len(config.task_configs) == 1
        assert config.secret_stores == []
        assert config.executor_instance_id is None
        assert config.executor_version is None


class DummySecretStore(SecretStore):
    """A stand-in for an operator's own secret store class, referenced by import path."""

    @classmethod
    def create(cls, configs: dict) -> "DummySecretStore":
        return cls()

    def get_secret_values(self, secret_names: List[str]) -> Dict[str, Optional[str]]:
        return {name: None for name in secret_names}

    def get_id(self) -> str:
        return "dummy"

    def close(self) -> None:
        pass


_DUMMY_PATH = "tests.unit.executor.test_default_executor.DummySecretStore"


def _build_store(store_type: str) -> SecretStore:
    config = DefaultExecutorConfig(
        id="test-executor",
        task_configs=[],
        secret_stores=[SecretStoreConfig(type=store_type, config={})],
    )
    return DefaultExecutor(config).secret_stores[0]


class TestSecretStoreResolution:
    """`SecretStoreConfig.type` accepts a built-in short name or an import path."""

    def test_builtin_short_name_resolves_via_the_registry(self) -> None:
        assert isinstance(_build_store("env"), EnvironmentSecretStore)

    @pytest.mark.parametrize("separator", [".", ":"])
    def test_import_path_resolves_to_the_class(self, separator: str) -> None:
        module, _, name = _DUMMY_PATH.rpartition(".")
        assert isinstance(_build_store(f"{module}{separator}{name}"), DummySecretStore)

    def test_unknown_short_name_reports_that_no_class_is_registered(self) -> None:
        with pytest.raises(KeyError, match="Did not find a registered class"):
            _build_store("no-such-store")

    def test_import_path_to_a_non_secret_store_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="must be derived from"):
            _build_store(
                "tests.unit.executor.test_default_executor.TestSecretStoreResolution"
            )


class TestRunningContexts:
    def test_a_run_context_is_reachable_by_exec_id_only_while_it_runs(self) -> None:
        executor = DefaultExecutor(DefaultExecutorConfig(id="test", task_configs=[]))
        found_while_running: List[bool] = []

        def run(_args: dict, ctx: ExecutionContext) -> None:
            found_while_running.append(
                executor.task_contexts.get(ctx.get_execution_id()) is ctx
            )

        task = Mock()
        task.execute = AsyncMock(side_effect=run)
        executor.task_instances["PROBE"] = task

        # Run it on its own thread, as the dispatcher does. execute() sets a new
        # event loop on the calling thread and closes it, so on pytest's thread it
        # would leave a closed loop behind for every test that runs after this one.
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(
                executor.execute,
                ExecutionRequest(exec_id="exec-1", name="PROBE", args={}),
            ).result()

        assert result.type == Type.SUCCESS
        assert found_while_running == [True]
        assert "exec-1" not in executor.task_contexts


class RecordingTask(Task):
    """Records the executor it was created for, its runs and whether it was closed."""

    def __init__(self, ctx: ExecutorContext) -> None:
        self.ctx = ctx
        self.exec_ids: List[str] = []
        self.closed = False

    @classmethod
    def create(cls, config: dict, ctx: ExecutorContext) -> "RecordingTask":
        return cls(ctx)

    async def execute(self, args: dict, ctx: ExecutionContext) -> None:
        self.exec_ids.append(ctx.get_execution_id())

    def close(self) -> None:
        self.closed = True


def _build_recording_executor(executor_id: str) -> DefaultExecutor:
    return DefaultExecutor(
        DefaultExecutorConfig(
            id=executor_id,
            task_configs=[
                TaskConfig(
                    name="RECORD",
                    type="tests.unit.executor.test_default_executor.RecordingTask",
                    configs={},
                )
            ],
            secret_stores=[SecretStoreConfig(type="env", config={})],
        )
    )


def _recording_task(executor: DefaultExecutor) -> RecordingTask:
    task = executor.task_instances["RECORD"]
    assert isinstance(task, RecordingTask)
    return task


class TestTwoExecutorsInOneProcess:
    def test_each_runs_its_own_task_with_its_own_secret_stores(self) -> None:
        first = _build_recording_executor("first")
        second = _build_recording_executor("second")

        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(
                first.execute,
                ExecutionRequest(exec_id="exec-1", name="RECORD", args={}),
            ).result()

        assert result.type == Type.SUCCESS
        assert _recording_task(first).exec_ids == ["exec-1"]
        assert _recording_task(first).ctx.executor_id == "first"
        assert _recording_task(first).ctx.get_secret_stores() is first.secret_stores
        assert _recording_task(second).exec_ids == []

    def test_shutdown_closes_only_its_own_tasks(self) -> None:
        first = _build_recording_executor("first")
        second = _build_recording_executor("second")

        second.shutdown()

        assert _recording_task(second).closed
        assert not _recording_task(first).closed
