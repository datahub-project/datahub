"""Time-shift utility for rebasing temporal metadata in data pack files.

All DataHub timestamps are epoch milliseconds UTC. When loading a data pack
captured in the past, this module shifts temporal fields so the pack appears
"fresh" relative to the current time (or a user-specified anchor).
"""

import json
import time
from typing import Any, Dict, Optional, Set

# Fields that are always epoch millis and should be shifted
TIMESTAMP_FIELDS: Set[str] = {
    "lastObserved",
    "timestampMillis",
    "lastUpdatedTimestamp",
}

# Fields that are epoch millis only when they appear alongside "actor" (AuditStamp pattern)
AUDIT_STAMP_TIME_FIELD = "time"
AUDIT_STAMP_MARKER_FIELD = "actor"

# Generic aspects carry their payload as a JSON string under "value".
SERIALIZED_VALUE_FIELD = "value"
SERIALIZED_CONTENT_TYPE_FIELD = "contentType"
JSON_CONTENT_TYPE = "application/json"


def _shift_value(value: int, delta_ms: int) -> int:
    """Shift a timestamp value, clamping to non-negative."""
    shifted = value + delta_ms
    return max(0, shifted)


def _shift_serialized_json(
    value: str,
    delta_ms: int,
    extra_fields: Optional[Set[str]],
) -> str:
    """Shift timestamps inside a JSON-encoded aspect payload.

    The original string is returned unchanged when nothing needs shifting, so
    records without timestamps keep their exact bytes.
    """
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError:
        return value
    shifted = _walk_and_shift(decoded, delta_ms, extra_fields)
    if shifted == decoded:
        return value
    # Default separators match how the Python emitter serializes aspect values.
    return json.dumps(shifted)


def _walk_and_shift(
    obj: Any,
    delta_ms: int,
    extra_fields: Optional[Set[str]] = None,
) -> Any:
    """Recursively walk a JSON-like structure and shift timestamp fields.

    Args:
        obj: JSON-deserialized object (dict, list, or scalar)
        delta_ms: Milliseconds to add to each timestamp
        extra_fields: Additional field names to treat as timestamps
    """
    shift_fields = TIMESTAMP_FIELDS | (extra_fields or set())

    if isinstance(obj, dict):
        result: Dict[str, object] = {}
        # Detect AuditStamp pattern: dict with both "time" and "actor" keys
        is_audit_stamp = (
            AUDIT_STAMP_TIME_FIELD in obj and AUDIT_STAMP_MARKER_FIELD in obj
        )
        is_serialized_json = obj.get(SERIALIZED_CONTENT_TYPE_FIELD) == JSON_CONTENT_TYPE

        for key, value in obj.items():
            if (
                key in shift_fields
                and isinstance(value, (int, float))
                or (
                    is_audit_stamp
                    and key == AUDIT_STAMP_TIME_FIELD
                    and isinstance(value, (int, float))
                )
            ):
                result[key] = _shift_value(int(value), delta_ms)
            elif (
                is_serialized_json
                and key == SERIALIZED_VALUE_FIELD
                and isinstance(value, str)
            ):
                result[key] = _shift_serialized_json(value, delta_ms, extra_fields)
            else:
                result[key] = _walk_and_shift(value, delta_ms, extra_fields)
        return result
    elif isinstance(obj, list):
        return [_walk_and_shift(item, delta_ms, extra_fields) for item in obj]
    else:
        return obj


def compute_delta_ms(
    reference_timestamp: int, target_timestamp: Optional[int] = None
) -> int:
    """Milliseconds to add to pack timestamps; the target defaults to now."""
    if target_timestamp is None:
        target_timestamp = int(time.time() * 1000)
    return target_timestamp - reference_timestamp


def shift_timestamps(
    data: object, delta_ms: int, extra_fields: Optional[Set[str]] = None
) -> object:
    """A copy of parsed pack data with every timestamp moved by delta_ms."""
    return _walk_and_shift(data, delta_ms, extra_fields)
