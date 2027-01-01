import sys
from typing import Iterator
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.source.kafka_connect import java_regex
from datahub.ingestion.source.kafka_connect.java_regex import (
    JavaRegexUnavailableError,
    java_pattern_class,
    load_java_pattern_class,
)


@pytest.fixture(autouse=True)
def _fresh_loader_cache() -> Iterator[None]:
    # The loader caches its result for the process; isolate these cases from the
    # JVM the rest of the suite starts.
    load_java_pattern_class.cache_clear()
    yield
    load_java_pattern_class.cache_clear()


def _jpype_without_a_jvm(error: Exception) -> MagicMock:
    jpype_stub = MagicMock()
    jpype_stub.isJVMStarted.return_value = False
    jpype_stub.startJVM.side_effect = error
    return jpype_stub


@pytest.mark.parametrize(
    "error",
    [
        # jpype's JVMNotFoundException and JVMNotSupportedException subclass ValueError.
        ValueError("No JVM shared library file (libjvm.so) found"),
        RuntimeError("JVM failed to start"),
    ],
)
def test_no_startable_jvm_degrades_to_unavailable(error: Exception) -> None:
    jpype_stub = _jpype_without_a_jvm(error)
    with (
        patch.dict(sys.modules, {"jpype": jpype_stub}),
        patch.object(java_regex, "prepare_jvm_settings", return_value=()),
    ):
        assert load_java_pattern_class() is None
        with pytest.raises(JavaRegexUnavailableError):
            java_pattern_class()
    jpype_stub.JClass.assert_not_called()


def test_missing_jpype_degrades_to_unavailable() -> None:
    # A None entry in sys.modules makes `import jpype` raise ImportError.
    with patch.dict(sys.modules, {"jpype": None}):
        assert load_java_pattern_class() is None
        with pytest.raises(ImportError):
            java_pattern_class()


def test_failed_start_is_attempted_once_per_process() -> None:
    jpype_stub = _jpype_without_a_jvm(RuntimeError("JVM failed to start"))
    with (
        patch.dict(sys.modules, {"jpype": jpype_stub}),
        patch.object(java_regex, "prepare_jvm_settings", return_value=()),
    ):
        load_java_pattern_class()
        load_java_pattern_class()
    jpype_stub.startJVM.assert_called_once()
