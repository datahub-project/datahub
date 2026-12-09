"""Time-shift utility for rebasing temporal metadata in data pack files.

All DataHub timestamps are epoch milliseconds UTC. When loading a data pack
captured in the past, this module shifts temporal fields so the pack appears
"fresh" relative to the current time (or a user-specified anchor).
"""

import json
import time
from typing import Any, Dict, Iterator, Mapping, Optional, Set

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


def _is_shifted_field(
    key: str, value: object, shift_fields: Set[str], is_audit_stamp: bool
) -> bool:
    """Whether the shifter moves this dict entry.

    bool is an int subclass, so booleans under a timestamp key count too; the
    exporter shares this rule so its reference timestamp matches the loader.
    """
    if not isinstance(value, (int, float)):
        return False
    return key in shift_fields or (is_audit_stamp and key == AUDIT_STAMP_TIME_FIELD)


def _is_audit_stamp(obj: Mapping[str, object]) -> bool:
    return AUDIT_STAMP_TIME_FIELD in obj and AUDIT_STAMP_MARKER_FIELD in obj


def _is_serialized_value(obj: Mapping[str, object], key: str, value: object) -> bool:
    return (
        obj.get(SERIALIZED_CONTENT_TYPE_FIELD) == JSON_CONTENT_TYPE
        and key == SERIALIZED_VALUE_FIELD
        and isinstance(value, str)
    )


def iter_shifted_timestamps(
    obj: object, extra_fields: Optional[Set[str]] = None
) -> Iterator[int]:
    """Every value shift_timestamps would move, before shifting."""
    shift_fields = TIMESTAMP_FIELDS | (extra_fields or set())
    if isinstance(obj, dict):
        is_audit_stamp = _is_audit_stamp(obj)
        for key, value in obj.items():
            # The two checks below already narrowed value to a number or str.
            if _is_shifted_field(key, value, shift_fields, is_audit_stamp):
                yield int(value)
            elif _is_serialized_value(obj, key, value):
                try:
                    decoded = json.loads(value)
                except json.JSONDecodeError:
                    continue
                yield from iter_shifted_timestamps(decoded, extra_fields)
            else:
                yield from iter_shifted_timestamps(value, extra_fields)
    elif isinstance(obj, list):
        for item in obj:
            yield from iter_shifted_timestamps(item, extra_fields)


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
        is_audit_stamp = _is_audit_stamp(obj)

        for key, value in obj.items():
            if _is_shifted_field(key, value, shift_fields, is_audit_stamp):
                result[key] = _shift_value(int(value), delta_ms)
            elif _is_serialized_value(obj, key, value):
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
