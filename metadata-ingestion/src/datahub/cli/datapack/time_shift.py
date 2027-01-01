"""Time-shift utility for rebasing temporal metadata in data pack files.

All DataHub timestamps are epoch milliseconds UTC. When loading a data pack
captured in the past, this module shifts temporal fields so the pack appears
"fresh" relative to the current time (or a user-specified anchor).
"""

import json
import re
import time
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterator,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

from datahub.metadata.schema_classes import ASPECT_NAME_MAP

# Fields that are always epoch millis and should be shifted
TIMESTAMP_FIELDS: Set[str] = {
    "lastObserved",
    "timestampMillis",
    "lastUpdatedTimestamp",
}

# Fields that are epoch millis only when they appear alongside "actor" (AuditStamp pattern)
AUDIT_STAMP_TIME_FIELD = "time"
AUDIT_STAMP_MARKER_FIELD = "actor"

# Epoch-millisecond instants the name rules above miss, as dotted field paths
# inside an aspect's payload (list levels are skipped). A name alone is not
# enough: "createdAt" or "created" is an instant in some aspects and absent or
# different in others, and look-alikes such as durationMillis or
# windowStartOffsetMs are lengths of time that must not move.
_TIMESERIES_PARTITION_START = "partitionSpec.timePartition.startTimeMillis"
_TIMESTAMP_CREATED_MODIFIED = frozenset({"created.time", "lastModified.time"})
ASPECT_TIMESTAMP_PATHS: Dict[str, FrozenSet[str]] = {
    # Derived from assertionRunEvent; must move with the run events.
    "assertionRunSummary": frozenset(
        {
            "lastPassedAtMillis",
            "lastFailedAtMillis",
            "lastErroredAtMillis",
            "lastInitializedAtMillis",
        }
    ),
    "incidentInfo": frozenset({"startedAt"}),
    "incidentsSummary": frozenset(
        {
            "activeIncidentDetails.createdAt",
            "activeIncidentDetails.resolvedAt",
            "resolvedIncidentDetails.createdAt",
            "resolvedIncidentDetails.resolvedAt",
        }
    ),
    "incidentExternalLinks": frozenset({"links.lastSyncTimeMillis"}),
    # Forward-looking: see _FORWARD_LOOKING_PATHS.
    "deprecation": frozenset({"decommissionTime"}),
    "datasetDeprecation": frozenset({"decommissionTime"}),
    "chartInfo": frozenset({"lastRefreshed"}),
    "dashboardInfo": frozenset({"lastRefreshed"}),
    "dashboardUsageStatistics": frozenset({"lastViewedAt"}),
    "documentUsageStatistics": frozenset({"lastViewedAt"}),
    "queryUsageStatistics": frozenset({"lastExecutedAt"}),
    "usageFeatures": frozenset({"lastOperationTimestampMs"}),
    "partitionsSummary": frozenset(
        {
            "minPartition.createdTime",
            "minPartition.lastModifiedTime",
            "maxPartition.createdTime",
            "maxPartition.lastModifiedTime",
        }
    ),
    "postInfo": frozenset({"created", "lastModified"}),
    # TimeStamp records, whose actor is optional, so the AuditStamp rule
    # misses them when a source sets only the time.
    "containerProperties": _TIMESTAMP_CREATED_MODIFIED,
    "dataFlowInfo": _TIMESTAMP_CREATED_MODIFIED,
    "dataJobInfo": _TIMESTAMP_CREATED_MODIFIED,
    "datasetProperties": _TIMESTAMP_CREATED_MODIFIED,
    "mlModelGroupProperties": _TIMESTAMP_CREATED_MODIFIED | {"createdAt"},
    "mlModelProperties": _TIMESTAMP_CREATED_MODIFIED
    | {
        "date",
        "hyperParams.createdAt",
        "trainingMetrics.createdAt",
        "onlineMetrics.createdAt",
    },
    "mlModelDeploymentProperties": frozenset({"createdAt"}),
    "mlHyperParam": frozenset({"createdAt"}),
    "mlMetric": frozenset({"createdAt"}),
    "mlTrainingRunProperties": frozenset(
        {"hyperParams.createdAt", "trainingMetrics.createdAt"}
    ),
}

# Planned dates, usually in the future. They move with the pack so they keep
# their offset from the other timestamps, but they do not count toward the
# reference timestamp: a future one would move every load into the past.
_FORWARD_LOOKING_PATHS: Dict[str, FrozenSet[str]] = {
    "deprecation": frozenset({"decommissionTime"}),
    "datasetDeprecation": frozenset({"decommissionTime"}),
}

# Extra timestamp paths a pack declares in its index, for fields this CLI's
# table does not know: {"<aspectName>": ["dotted.path", ...]}, with the same
# grammar as ASPECT_TIMESTAMP_PATHS (field names joined by dots, list levels
# skipped). The loader applies them on top of the built-in rules and the
# exporter counts them when it derives reference_timestamp.
TIME_SHIFT_PATHS_FIELD = "time_shift_paths"
AspectPaths = Mapping[str, FrozenSet[str]]
_PATH_SEGMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


@dataclass(frozen=True)
class ParsedTimeShiftPaths:
    paths: Dict[str, FrozenSet[str]]
    # Human-readable problems with entries that were ignored.
    problems: List[str]


def parse_time_shift_path(value: str) -> Tuple[str, str]:
    """Split "<aspectName>:<dotted.path>"; ValueError if malformed."""
    aspect, sep, path = value.partition(":")
    if not sep or not is_valid_aspect_path(aspect, path):
        raise ValueError(
            f"{value!r} is not <aspectName>:<dotted.path>, e.g. "
            "exampleAspect:result.example.createdAt"
        )
    return aspect, path


def is_valid_aspect_path(aspect: object, path: object) -> bool:
    return (
        isinstance(aspect, str)
        and _PATH_SEGMENT.fullmatch(aspect) is not None
        and isinstance(path, str)
        and all(_PATH_SEGMENT.fullmatch(part) for part in path.split("."))
    )


def parse_time_shift_paths(value: object) -> ParsedTimeShiftPaths:
    """Validate an index's time_shift_paths; invalid entries are left out and listed."""
    if value is None:
        return ParsedTimeShiftPaths({}, [])
    if not isinstance(value, dict):
        return ParsedTimeShiftPaths(
            {}, [f"{TIME_SHIFT_PATHS_FIELD} must be an object, got {value!r}"]
        )
    paths: Dict[str, FrozenSet[str]] = {}
    problems: List[str] = []
    for aspect, items in value.items():
        if not isinstance(items, list):
            problems.append(f"{aspect}: expected a list of paths, got {items!r}")
            continue
        good = set()
        for path in items:
            if is_valid_aspect_path(aspect, path):
                good.add(path)
            else:
                problems.append(f"{aspect}: invalid path {path!r}")
        if good:
            paths[aspect] = frozenset(good)
    return ParsedTimeShiftPaths(paths, problems)


# MCP records name their aspect; MCE snapshots key each aspect by its record
# class (com.linkedin.pegasus2avro.<namespace>.<Name>), so map the class name.
# Only aspects with built-in paths are mapped, so a pack's time_shift_paths
# reach MCE snapshots for those aspects only.
_MCP_ASPECT_NAME_FIELD = "aspectName"
_MCP_ASPECT_FIELD = "aspect"
_MCP_JSON_FIELD = "json"
_MCE_CLASS_PREFIX = "com.linkedin."
# Every timeseries aspect inherits partitionSpec from TimeseriesAspectBase.
_TIMESERIES_ASPECTS: FrozenSet[str] = frozenset(
    name
    for name, aspect_class in ASPECT_NAME_MAP.items()
    if getattr(aspect_class, "ASPECT_TYPE", None) == "timeseries"
)
_ASPECT_NAME_BY_CLASS_NAME: Dict[str, str] = {
    ASPECT_NAME_MAP[name].RECORD_SCHEMA.name: name
    for name in ASPECT_TIMESTAMP_PATHS.keys() | _TIMESERIES_ASPECTS
}

# Generic aspects carry their payload as a JSON string under "value".
SERIALIZED_VALUE_FIELD = "value"
SERIALIZED_CONTENT_TYPE_FIELD = "contentType"
JSON_CONTENT_TYPE = "application/json"


@dataclass(frozen=True)
class _AspectScope:
    """Position inside an aspect payload, for the per-aspect path rules."""

    paths: FrozenSet[str]
    path: str = ""
    forward_looking: FrozenSet[str] = frozenset()

    def child(self, key: str) -> "_AspectScope":
        return _AspectScope(
            self.paths,
            f"{self.path}.{key}" if self.path else key,
            self.forward_looking,
        )


def _scope_for(
    aspect_name: str, aspect_paths: Optional[AspectPaths] = None
) -> _AspectScope:
    paths = ASPECT_TIMESTAMP_PATHS.get(aspect_name, frozenset())
    extra = (aspect_paths or {}).get(aspect_name, frozenset())
    paths = paths | extra
    # An aspect this CLI does not know, such as a DataHub Cloud timeseries
    # aspect, cannot be ruled out, so its partition start moves too.
    if aspect_name in _TIMESERIES_ASPECTS or aspect_name not in ASPECT_NAME_MAP:
        paths = paths | {_TIMESERIES_PARTITION_START}
    return _AspectScope(
        paths, forward_looking=_FORWARD_LOOKING_PATHS.get(aspect_name, frozenset())
    )


# Called with each timestamp and whether it is forward-looking.
_Visit = Callable[[int, bool], object]


def _shift_value(value: int, delta_ms: int) -> int:
    """Shift a timestamp value, clamping to non-negative."""
    shifted = value + delta_ms
    return max(0, shifted)


def _is_shifted_field(
    key: str,
    value: object,
    shift_fields: Set[str],
    is_audit_stamp: bool,
    scope: Optional[_AspectScope],
) -> bool:
    """Whether the shifter moves this dict entry.

    bool is an int subclass, so booleans under a timestamp key count too; the
    exporter shares this rule so its reference timestamp matches the loader.
    """
    if not isinstance(value, (int, float)):
        return False
    return (
        key in shift_fields
        or (is_audit_stamp and key == AUDIT_STAMP_TIME_FIELD)
        or (scope is not None and scope.child(key).path in scope.paths)
    )


def _is_audit_stamp(obj: Mapping[str, object]) -> bool:
    return AUDIT_STAMP_TIME_FIELD in obj and AUDIT_STAMP_MARKER_FIELD in obj


def _is_serialized_value(obj: Mapping[str, object], key: str, value: object) -> bool:
    return (
        obj.get(SERIALIZED_CONTENT_TYPE_FIELD) == JSON_CONTENT_TYPE
        and key == SERIALIZED_VALUE_FIELD
        and isinstance(value, str)
    )


def _mce_aspect_scope(
    key: str, aspect_paths: Optional[AspectPaths] = None
) -> Optional[_AspectScope]:
    if not key.startswith(_MCE_CLASS_PREFIX):
        return None
    aspect_name = _ASPECT_NAME_BY_CLASS_NAME.get(key.rsplit(".", 1)[-1])
    return _scope_for(aspect_name, aspect_paths) if aspect_name is not None else None


def _walk_serialized_json(
    value: str,
    visit: _Visit,
    shift_fields: Set[str],
    scope: Optional[_AspectScope],
    aspect_paths: Optional[AspectPaths] = None,
) -> str:
    """Walk a JSON-encoded aspect payload.

    The original string is returned unchanged when nothing needs shifting, so
    records without timestamps keep their exact bytes.
    """
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError:
        return value
    shifted = _walk(decoded, visit, shift_fields, scope, aspect_paths)
    if shifted == decoded:
        return value
    # Default separators match how the Python emitter serializes aspect values.
    return json.dumps(shifted)


def _walk_mcp_aspect(
    envelope: Mapping[str, object],
    visit: _Visit,
    shift_fields: Set[str],
    aspect_name: str,
    aspect_paths: Optional[AspectPaths] = None,
) -> Dict[str, object]:
    """Walk an MCP's aspect, whose payload sits under json or a JSON string."""
    scope = _scope_for(aspect_name, aspect_paths)
    result: Dict[str, object] = {}
    for key, value in envelope.items():
        if key == _MCP_JSON_FIELD:
            result[key] = _walk(value, visit, shift_fields, scope, aspect_paths)
        elif _is_serialized_value(envelope, key, value):
            assert isinstance(value, str)
            result[key] = _walk_serialized_json(
                value, visit, shift_fields, scope, aspect_paths
            )
        else:
            result[key] = _walk(value, visit, shift_fields, None, aspect_paths)
    return result


def _walk(
    obj: object,
    visit: _Visit,
    shift_fields: Set[str],
    scope: Optional[_AspectScope],
    aspect_paths: Optional[AspectPaths] = None,
) -> object:
    """A copy of a JSON-like structure with visit applied to every timestamp.

    The loader shifts with it and the exporter collects with it, so both agree
    on which fields are timestamps.
    """
    if isinstance(obj, list):
        return [_walk(item, visit, shift_fields, scope, aspect_paths) for item in obj]
    if not isinstance(obj, dict):
        return obj

    result: Dict[str, object] = {}
    is_audit_stamp = _is_audit_stamp(obj)
    aspect_name = obj.get(_MCP_ASPECT_NAME_FIELD)
    for key, value in obj.items():
        if _is_shifted_field(key, value, shift_fields, is_audit_stamp, scope):
            assert isinstance(value, (int, float))
            forward_looking = (
                scope is not None and scope.child(key).path in scope.forward_looking
            )
            result[key] = visit(int(value), forward_looking)
        elif _is_serialized_value(obj, key, value):
            assert isinstance(value, str)
            result[key] = _walk_serialized_json(
                value, visit, shift_fields, scope, aspect_paths
            )
        elif (
            key == _MCP_ASPECT_FIELD
            and isinstance(aspect_name, str)
            and isinstance(value, dict)
        ):
            result[key] = _walk_mcp_aspect(
                value, visit, shift_fields, aspect_name, aspect_paths
            )
        else:
            child_scope = (
                scope.child(key)
                if scope is not None
                else _mce_aspect_scope(key, aspect_paths)
            )
            result[key] = _walk(value, visit, shift_fields, child_scope, aspect_paths)
    return result


def map_shifted_timestamps(
    obj: object,
    visit: Callable[[int], object],
    extra_fields: Optional[Set[str]] = None,
    aspect_paths: Optional[AspectPaths] = None,
) -> object:
    """A copy of obj with visit applied to every value shift_timestamps would move."""
    return _walk(
        obj,
        lambda value, _forward_looking: visit(value),
        TIMESTAMP_FIELDS | (extra_fields or set()),
        None,
        aspect_paths,
    )


def iter_shifted_timestamps(
    obj: object,
    extra_fields: Optional[Set[str]] = None,
    aspect_paths: Optional[AspectPaths] = None,
) -> Iterator[int]:
    """Every value shift_timestamps would move, before shifting.

    Forward-looking values, such as a planned decommission time, are moved but
    not listed, so they cannot become the reference timestamp.
    """
    found: List[int] = []

    def collect(value: int, forward_looking: bool) -> int:
        if not forward_looking:
            found.append(value)
        return value

    _walk(obj, collect, TIMESTAMP_FIELDS | (extra_fields or set()), None, aspect_paths)
    return iter(found)


def _walk_and_shift(
    obj: Any,
    delta_ms: int,
    extra_fields: Optional[Set[str]] = None,
    aspect_paths: Optional[AspectPaths] = None,
) -> Any:
    """Recursively walk a JSON-like structure and shift timestamp fields.

    Args:
        obj: JSON-deserialized object (dict, list, or scalar)
        delta_ms: Milliseconds to add to each timestamp
        extra_fields: Additional field names to treat as timestamps
    """
    return _walk(
        obj,
        lambda value, _forward_looking: _shift_value(value, delta_ms),
        TIMESTAMP_FIELDS | (extra_fields or set()),
        None,
        aspect_paths,
    )


def compute_delta_ms(
    reference_timestamp: int, target_timestamp: Optional[int] = None
) -> int:
    """Milliseconds to add to pack timestamps; the target defaults to now."""
    if target_timestamp is None:
        target_timestamp = int(time.time() * 1000)
    return target_timestamp - reference_timestamp


def shift_timestamps(
    data: object,
    delta_ms: int,
    extra_fields: Optional[Set[str]] = None,
    aspect_paths: Optional[AspectPaths] = None,
) -> object:
    """A copy of parsed pack data with every timestamp moved by delta_ms.

    aspect_paths adds per-aspect timestamp paths (a pack's time_shift_paths).
    """
    return _walk_and_shift(data, delta_ms, extra_fields, aspect_paths)
