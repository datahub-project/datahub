import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

from datahub.emitter.response_helper import TraceData

# Shared with TraceIdGeneratorTest (Java) and otelTraceIdGenerator.test.ts (web UI).
_VECTORS_PATH = (
    Path(__file__).parents[5]
    / "metadata-operation-context"
    / "src"
    / "test"
    / "resources"
    / "trace-id-vectors.json"
)
_VECTORS: Dict[str, List[Dict[str, Any]]] = json.loads(_VECTORS_PATH.read_text())


@pytest.mark.parametrize("vector", _VECTORS["fixed"], ids=lambda v: v["name"])
def test_extract_timestamp_fixed_vectors(vector: Dict[str, Any]) -> None:
    expected_millis: Optional[int] = vector["epochMillis"]

    timestamp = TraceData(trace_id=vector["traceId"], data={}).extract_timestamp()

    if expected_millis is None:
        assert timestamp is None
    else:
        assert timestamp == datetime.fromtimestamp(
            expected_millis / 1000, tz=timezone.utc
        )


@pytest.mark.parametrize("vector", _VECTORS["relative"], ids=lambda v: v["name"])
def test_extract_timestamp_relative_vectors(vector: Dict[str, Any]) -> None:
    epoch_millis = int(time.time() * 1000) + vector["offsetMillis"]
    trace_id = f"{epoch_millis * 1000:016x}0123456789abcdef"

    timestamp = TraceData(trace_id=trace_id, data={}).extract_timestamp()

    assert (timestamp is not None) == vector["carriesTimestamp"]
