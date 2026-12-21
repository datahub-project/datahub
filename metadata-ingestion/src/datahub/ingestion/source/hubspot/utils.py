import json
import time
from typing import Iterator, List, Optional, Set

from pydantic import JsonValue

from datahub.ingestion.source.hubspot.constants import (
    ACCOUNT_KEY_SCHEME_SEPARATOR,
    FILTER_BRANCH_TYPE_KEY,
    FORMULA_IDENTIFIER_PATTERN,
    FORMULA_STRING_LITERAL_PATTERN,
    MILLIS_PER_SECOND,
    NAME_DELIMITER,
    URL_PATH_SEPARATOR,
    JsonKey,
    WorkflowValueType,
)
from datahub.ingestion.source.hubspot.models import JsonObject
from datahub.metadata.schema_classes import (
    DatasetProfileClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
)


def qualified_name(*parts: str) -> str:
    return NAME_DELIMITER.join(parts)


def now_millis() -> int:
    return int(time.time() * MILLIS_PER_SECOND)


def record_count_profile(row_count: int, column_count: int) -> DatasetProfileClass:
    return DatasetProfileClass(
        timestampMillis=now_millis(), rowCount=row_count, columnCount=column_count
    )


def field_lineage(
    upstreams: List[str],
    downstreams: List[str],
    downstream_type: str = FineGrainedLineageDownstreamTypeClass.FIELD,
    transform_operation: Optional[str] = None,
) -> FineGrainedLineageClass:
    return FineGrainedLineageClass(
        upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
        upstreams=upstreams,
        downstreamType=downstream_type,
        downstreams=downstreams,
        transformOperation=transform_operation,
    )


def data_sync_account_key(value: str) -> str:
    # Account identifiers are org URLs or hosts; recipes write them with or without a
    # scheme, trailing slash or capitals.
    host = value.strip().lower().rpartition(ACCOUNT_KEY_SCHEME_SEPARATOR)[2]
    return host.rstrip(URL_PATH_SEPARATOR)


def formula_property_names(formula: str) -> Set[str]:
    # Keywords such as if and then are also returned; callers keep only names that
    # are properties of the object.
    without_literals = FORMULA_STRING_LITERAL_PATTERN.sub(" ", formula)
    return set(FORMULA_IDENTIFIER_PATTERN.findall(without_literals))


def as_object(value: JsonValue) -> Optional[JsonObject]:
    return value if isinstance(value, dict) else None


def as_id(value: JsonValue) -> Optional[str]:
    # HubSpot returns ids as strings in some APIs and integers in others.
    if isinstance(value, (str, int)) and not isinstance(value, bool) and value != "":
        return str(value)
    return None


def walk_json_objects(node: JsonValue) -> Iterator[JsonObject]:
    # Filter trees are yielded whole and not descended into: their property filters
    # belong to the object type of the enclosing branch, which only the filter
    # walker in lineage.py tracks.
    if isinstance(node, dict):
        yield node
        if FILTER_BRANCH_TYPE_KEY in node:
            return
        for value in node.values():
            yield from walk_json_objects(value)
    elif isinstance(node, list):
        for item in node:
            yield from walk_json_objects(item)


def static_string(value: JsonValue) -> Optional[str]:
    # The documented shape nests the input value under "value"; accept the flat
    # variants too, since the beta spec and examples disagree.
    if isinstance(value, str):
        return value
    if not isinstance(value, dict):
        return None
    if value.get(JsonKey.TYPE) == WorkflowValueType.STATIC_VALUE:
        static = value.get(JsonKey.STATIC_VALUE, value.get(JsonKey.VALUE))
        return static if isinstance(static, str) else None
    if JsonKey.VALUE in value:
        return static_string(value[JsonKey.VALUE])
    return None


def render_json(value: Optional[JsonObject]) -> Optional[str]:
    if not value:
        return None
    return json.dumps(value, indent=2, sort_keys=True)


def normalise_email(email: str) -> str:
    # User URNs are keyed by email, so every source of an email must agree on case
    # and whitespace or one person splits into several users.
    return email.strip().lower()
