import threading
from typing import Callable, List
from unittest.mock import MagicMock

import pytest

from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
)
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import SchemaResolver


class _LockCheckingCache:
    """Wraps one of the resolver's caches and records any access made without the
    resolver lock held. A race only shows up when threads happen to collide; this
    check is deterministic. Violations are recorded, not raised, because
    resolve_table catches AssertionError around the GMS fetch."""

    def __init__(
        self, cache: object, lock: object, accesses: List[str], violations: List[str]
    ) -> None:
        self._cache = cache
        self._lock = lock
        self._accesses = accesses
        self._violations = violations

    def _check(self, what: str) -> None:
        held_elsewhere: List[bool] = []
        # A non-blocking acquire from another thread fails only while the lock is held.
        probe = threading.Thread(
            target=lambda: held_elsewhere.append(
                not self._lock.acquire(blocking=False)  # type: ignore[attr-defined]
                or self._lock.release()  # type: ignore[attr-defined]
            )
        )
        probe.start()
        probe.join()
        if held_elsewhere != [True]:
            self._violations.append(what)
        self._accesses.append(what)

    def __getattr__(self, name: str) -> object:
        if name not in ("closed", "tablename", "close"):
            self._check(name)
        return getattr(self._cache, name)

    def __contains__(self, key: str) -> bool:
        self._check("contains")
        return key in self._cache  # type: ignore[operator]

    def __getitem__(self, key: str) -> object:
        self._check("getitem")
        return self._cache[key]  # type: ignore[index]

    def __setitem__(self, key: str, value: object) -> None:
        self._check("setitem")
        self._cache[key] = value  # type: ignore[index]

    def __delitem__(self, key: str) -> None:
        self._check("delitem")
        del self._cache[key]  # type: ignore[attr-defined]

    def __len__(self) -> int:
        self._check("len")
        return len(self._cache)  # type: ignore[arg-type]


def _urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:snowflake,{name},PROD)"


def _schema_metadata(column: str) -> SchemaMetadataClass:
    return SchemaMetadataClass(
        schemaName="t",
        platform="urn:li:dataPlatform:snowflake",
        version=0,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=""),
        fields=[
            SchemaFieldClass(
                fieldPath=column,
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="INT",
            )
        ],
    )


def test_every_cache_access_holds_the_resolver_lock() -> None:
    graph = MagicMock(spec=DataHubGraph)
    graph.get_entities.return_value = {
        _urn("db.s.orders"): {"schemaMetadata": (_schema_metadata("a"), None)}
    }
    graph.get_aspect.return_value = None
    resolver = SchemaResolver(platform="snowflake", graph=graph)
    accesses: List[str] = []
    violations: List[str] = []
    for name in ("_schema_cache", "_original_field_paths"):
        setattr(
            resolver,
            name,
            _LockCheckingCache(
                getattr(resolver, name), resolver._lock, accesses, violations
            ),
        )

    resolver.add_raw_schema_info(_urn("db.s.raw"), {"col_a": "int"})
    resolver.add_schema_metadata(_urn("db.s.meta"), _schema_metadata("b"))
    resolver.add_graphql_schema_metadata(
        _urn("db.s.gql"), {"fields": [{"fieldPath": "c", "nativeDataType": "INT"}]}
    )
    resolved = {
        name: resolver.resolve_table(
            _TableName(database="db", db_schema="s", table=name)
        )[1]
        for name in ("Orders", "missing", "RAW")
    }
    resolver.resolve_urn(_urn("db.s.other"))
    resolver.has_urn(_urn("db.s.raw"))
    resolver.get_original_field_paths(_urn("db.s.raw"))
    resolver.get_urns()
    resolver.schema_count()

    assert not violations
    assert {"get", "setitem"} <= set(accesses)
    assert resolved == {
        "Orders": {"a": "INT"},
        "missing": None,
        "RAW": {"col_a": "int"},
    }


def _register_during(
    resolver: SchemaResolver, urn: str, result: Callable[[], object]
) -> Callable[..., object]:
    def fetch(*args: object, **kwargs: object) -> object:
        resolver.add_raw_schema_info(urn, {"col_a": "int"})
        return result()

    return fetch


def _raise_connection_error() -> object:
    raise ConnectionError("GMS unavailable")


@pytest.mark.parametrize(
    "fetch_method, result",
    [
        ("get_entities", dict),
        ("get_entities", _raise_connection_error),
        ("get_aspect", lambda: None),
    ],
    ids=["batch_not_found", "batch_failed", "single_not_found"],
)
def test_schema_registered_during_a_fetch_is_kept(
    fetch_method: str, result: Callable[[], object]
) -> None:
    graph = MagicMock(spec=DataHubGraph)
    resolver = SchemaResolver(platform="snowflake", graph=graph)
    urn = _urn("db.s.orders")
    getattr(graph, fetch_method).side_effect = _register_during(resolver, urn, result)

    if fetch_method == "get_aspect":
        resolver.resolve_urn(urn)
    else:
        resolver.resolve_table(_TableName(database="db", db_schema="s", table="orders"))

    assert getattr(graph, fetch_method).called
    assert resolver.resolve_urn(urn) == (urn, {"col_a": "int"})
