"""Unit tests for DataHubGraph: offset pagination and entity aspect specs fetch."""

import dataclasses
import json
import pathlib
import pickle
from typing import Any, Callable, Dict, List, Optional, Tuple, Union
from unittest.mock import MagicMock

import pytest
import requests
import requests_mock as requests_mock_lib
from requests.exceptions import HTTPError, Timeout

from datahub.configuration.common import (
    GraphError,
    GraphQLErrorDetail,
    GraphQLQueryError,
    OperationalError,
)
from datahub.emitter.emit_mode import EmitMode
from datahub.ingestion.connection_registry.claims import ConnectionClaim
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    make_connection_key,
)
from datahub.ingestion.graph.client import _APPEND_MAX_ATTEMPTS, DataHubGraph
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DatasetProfileClass,
    MetadataAttributionClass,
    MetadataChangeProposalClass,
    StatusClass,
    StructuredPropertiesClass,
    StructuredPropertyValueAssignmentClass,
)


def _page(elements: List[dict], total: int, count: int) -> MagicMock:
    resp = MagicMock()
    resp.json.return_value = {"elements": elements, "total": total, "count": count}
    resp.raise_for_status.return_value = None
    return resp


def _graph(session: Union[MagicMock, requests.Session]) -> DataHubGraph:
    """A DataHubGraph wired with only the attrs these methods touch."""
    graph = DataHubGraph.__new__(DataHubGraph)
    graph._session = session
    graph._gms_server = "http://localhost:8080"
    graph._entity_aspect_specs = None
    return graph


class TestNonJsonResponse:
    """A server URL without /api/gms gets the frontend's HTML page with a 200."""

    URN = "urn:li:dataset:(urn:li:dataPlatform:hive,my_table,PROD)"

    @pytest.mark.parametrize(
        "read",
        [
            pytest.param(lambda g, urn: g.get_entity_raw(urn), id="get_entity_raw"),
            pytest.param(
                lambda g, urn: g.get_aspect(urn, StatusClass), id="get_aspect"
            ),
            pytest.param(
                lambda g, urn: g._get_generic(f"{g._gms_server}/relationships"),
                id="get_generic",
            ),
        ],
    )
    def test_reports_the_wrong_server_url(
        self, requests_mock: Any, read: Callable[[DataHubGraph, str], Any]
    ) -> None:
        requests_mock.get(
            requests_mock_lib.ANY,
            text="<!doctype html><html></html>",
            headers={"Content-Type": "text/html"},
        )
        with (
            requests.Session() as session,
            pytest.raises(GraphError, match="/api/gms") as exc_info,
        ):
            read(_graph(session), self.URN)

        # Handlers of OperationalError expect a request that failed.
        assert not isinstance(exc_info.value, OperationalError)
        message = str(exc_info.value)
        assert "http://localhost:8080/" in message
        assert "status 200" in message
        assert "text/html" in message

    def test_leaves_credentials_and_query_out_of_the_message(
        self, requests_mock: Any
    ) -> None:
        requests_mock.get(requests_mock_lib.ANY, text="<html></html>")
        with (
            requests.Session() as session,
            pytest.raises(GraphError) as exc_info,
        ):
            _graph(session)._get_generic(
                "http://user:secret@localhost:8080/relationships",
                params={"token": "hidden"},
            )

        message = str(exc_info.value)
        assert "http://localhost:8080/relationships" in message
        assert "secret" not in message
        assert "hidden" not in message


class TestPaginateOffset:
    def test_walks_all_pages(self) -> None:
        session = MagicMock()
        session.request.side_effect = [
            _page([{"i": 0}, {"i": 1}], total=3, count=2),
            _page([{"i": 2}], total=3, count=1),
        ]
        elements = list(_graph(session)._paginate_offset("http://x/list", page_size=2))
        assert elements == [{"i": 0}, {"i": 1}, {"i": 2}]
        assert session.request.call_count == 2

    def test_empty_page_terminates(self) -> None:
        session = MagicMock()
        session.request.return_value = _page([], total=0, count=0)
        assert list(_graph(session)._paginate_offset("http://x/list")) == []
        assert session.request.call_count == 1


class TestGetEntityAspectSpecs:
    def test_fetches_and_memoizes(self) -> None:
        session = MagicMock()
        session.request.side_effect = [
            _page(
                [
                    {
                        "name": "dataset",
                        "aspectSpecs": [{"aspectAnnotation": {"name": "status"}}],
                    }
                ],
                total=1,
                count=1,
            ),
        ]
        graph = _graph(session)

        specs = graph.get_entity_aspect_specs()
        assert specs is not None
        assert specs.supports("dataset", "status")

        # Second call is served from the in-memory memo, not re-fetched.
        assert graph.get_entity_aspect_specs() is specs
        assert session.request.call_count == 1

    def test_fetch_failure_returns_none_and_allows_retry(self) -> None:
        session = MagicMock()
        session.request.side_effect = Exception("boom")
        graph = _graph(session)

        assert graph.get_entity_aspect_specs() is None
        # Memo stays unset so a later call can retry.
        assert graph._entity_aspect_specs is None

    def test_memo_invalidated_on_commit_hash_change(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A long-running client must re-fetch specs when the server's commit
        # hash changes (i.e. the server was upgraded), not keep serving the
        # in-memory memo built against the old version.
        import datahub.ingestion.graph.client as client_module

        monkeypatch.setattr(client_module._ENTITY_SPECS_CACHE, "_dir", tmp_path)
        hashes = iter(["commit-old", "commit-new"])
        monkeypatch.setattr(
            DataHubGraph,
            "server_config",
            property(lambda self: MagicMock(commit_hash=next(hashes))),
        )
        session = MagicMock()
        session.request.side_effect = [
            _page(
                [
                    {
                        "name": "dataset",
                        "aspectSpecs": [{"aspectAnnotation": {"name": "status"}}],
                    }
                ],
                total=1,
                count=1,
            ),
            _page(
                [
                    {
                        "name": "dataset",
                        "aspectSpecs": [{"aspectAnnotation": {"name": "domains"}}],
                    }
                ],
                total=1,
                count=1,
            ),
        ]
        graph = _graph(session)

        first = graph.get_entity_aspect_specs()
        assert first is not None and first.supports("dataset", "status")

        second = graph.get_entity_aspect_specs()
        assert second is not None and second.supports("dataset", "domains")
        assert second is not first
        assert session.request.call_count == 2

    def test_disk_cache_shared_across_clients(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import datahub.ingestion.graph.client as client_module

        monkeypatch.setattr(client_module._ENTITY_SPECS_CACHE, "_dir", tmp_path)
        # server_config is a read-only property; stub it to advertise a commit hash.
        monkeypatch.setattr(
            DataHubGraph,
            "server_config",
            property(lambda self: MagicMock(commit_hash="commit-abc")),
        )
        page = _page(
            [
                {
                    "name": "dataset",
                    "aspectSpecs": [{"aspectAnnotation": {"name": "status"}}],
                }
            ],
            total=1,
            count=1,
        )

        # First client fetches over the wire and writes to disk.
        session1 = MagicMock()
        session1.request.return_value = page
        specs1 = _graph(session1).get_entity_aspect_specs()
        assert specs1 is not None and specs1.supports("dataset", "status")
        assert session1.request.call_count == 1

        # A second client with an empty memo reads from disk — no HTTP call.
        session2 = MagicMock()
        specs2 = _graph(session2).get_entity_aspect_specs()
        assert specs2 is not None and specs2.supports("dataset", "status")
        assert session2.request.call_count == 0


def _json_response(payload: dict) -> MagicMock:
    resp = MagicMock()
    resp.json.return_value = payload
    resp.raise_for_status.return_value = None
    return resp


def _http_error_response(status_code: int) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = {"error": "not found"}
    error = HTTPError(response=resp)
    resp.raise_for_status.side_effect = error
    return resp


def _offsets_graph(session: MagicMock) -> DataHubGraph:
    graph = _graph(session)
    graph.config = MagicMock()
    graph.config.server = "http://localhost:8080"
    return graph


class TestGetKafkaConsumerOffsets:
    def test_uses_messaging_endpoints(self) -> None:
        session = MagicMock()
        session.request.return_value = _json_response(
            {"transport": "kafka", "consumerGroups": {}, "errors": ["partial data"]}
        )
        result = _offsets_graph(session).get_kafka_consumer_offsets()

        assert set(result.keys()) == {"mcp", "mcl", "mcl-timeseries"}
        urls = [call.args[1] for call in session.request.call_args_list]
        assert all("/openapi/operations/messaging/" in url for url in urls)
        assert all(url.endswith("/consumer/lag") for url in urls)

    def test_falls_back_to_kafka_endpoints_on_404(self) -> None:
        session = MagicMock()
        legacy_payload: Dict[str, Any] = {
            "my-group": {"my-topic": {"partitions": {}, "metrics": {}}}
        }
        session.request.side_effect = [
            _http_error_response(404),
            _json_response(legacy_payload),
        ] * 3
        result = _offsets_graph(session).get_kafka_consumer_offsets()

        assert result == {
            "mcp": legacy_payload,
            "mcl": legacy_payload,
            "mcl-timeseries": legacy_payload,
        }
        urls = [call.args[1] for call in session.request.call_args_list]
        assert sum("/openapi/operations/messaging/" in url for url in urls) == 3
        assert sum("/openapi/operations/kafka/" in url for url in urls) == 3

    def test_non_404_error_is_raised(self) -> None:
        session = MagicMock()
        session.request.return_value = _http_error_response(500)
        with pytest.raises(OperationalError):
            _offsets_graph(session).get_kafka_consumer_offsets()


class TestAddStructuredPropertyValues:
    _ENTITY = "urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)"
    _PROP = "urn:li:structuredProperty:io.test.owners"
    _PROPAGATION = "urn:li:dataHubAction:propagation"

    @staticmethod
    def _graph_with(
        current: Optional[StructuredPropertiesClass],
        version: str = "3",
        exists: bool = True,
        emit_side_effect: Optional[List[Optional[Exception]]] = None,
    ) -> DataHubGraph:
        graph = DataHubGraph.__new__(DataHubGraph)
        graph._get_structured_properties_with_version = MagicMock(  # type: ignore[method-assign]
            return_value=(current, version)
        )
        graph.exists = MagicMock(return_value=exists)  # type: ignore[method-assign]
        graph.emit_mcp = MagicMock(side_effect=emit_side_effect)  # type: ignore[method-assign]
        return graph

    @staticmethod
    def _emitted(graph: DataHubGraph) -> List[MetadataChangeProposalClass]:
        emit = graph.emit_mcp
        assert isinstance(emit, MagicMock)
        return [c.args[0] for c in emit.call_args_list]

    def _written(self, graph: DataHubGraph) -> List[Dict[str, Any]]:
        (mcp,) = self._emitted(graph)
        self._assert_emitted_synchronously(graph)
        assert mcp.aspectName == "structuredProperties"
        assert mcp.headers == {"If-Version-Match": "3"}
        assert mcp.aspect is not None
        return json.loads(mcp.aspect.value)["patch"]

    @staticmethod
    def _assert_emitted_synchronously(graph: DataHubGraph) -> None:
        """A conditional write must not inherit an async emit mode.

        Under EmitMode.ASYNC the server queues the proposal and returns before the
        If-Version-Match precondition is evaluated, so a conflict would be raised to
        nobody and the retry loop below would never see it.
        """
        emit = graph.emit_mcp
        assert isinstance(emit, MagicMock)
        for call in emit.call_args_list:
            assert call.kwargs["emit_mode"] == EmitMode.SYNC_PRIMARY

    def _assignment(
        self,
        values: List[Union[str, float]],
        source: Optional[str] = None,
        created_time: Optional[int] = None,
    ) -> StructuredPropertyValueAssignmentClass:
        return StructuredPropertyValueAssignmentClass(
            propertyUrn=self._PROP,
            values=values,
            created=AuditStampClass(
                time=created_time, actor=f"urn:li:corpuser:user{created_time}"
            )
            if created_time is not None
            else None,
            attribution=MetadataAttributionClass(
                time=0, actor="urn:li:corpuser:datahub", source=source
            )
            if source
            else None,
        )

    def test_appends_missing_values_and_keeps_existing(self) -> None:
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment(["a", "b"])])
        )

        assert graph.add_structured_property_values(
            self._ENTITY, self._PROP, ["b", "c"]
        )

        (add,) = self._written(graph)
        assert add["op"] == "add"
        assert add["path"] == f"/properties/{self._PROP}"
        assert add["value"]["values"] == [
            {"string": "a"},
            {"string": "b"},
            {"string": "c"},
        ]

    def test_single_string_is_one_value_and_bare_name_is_accepted(self) -> None:
        graph = self._graph_with(None, version="-1")

        graph.add_structured_property_values(self._ENTITY, "io.test.owners", "team-a")

        (mcp,) = self._emitted(graph)
        assert mcp.headers == {"If-Version-Match": "-1"}
        assert mcp.aspect is not None
        (add,) = json.loads(mcp.aspect.value)["patch"]
        assert add["value"]["propertyUrn"] == self._PROP
        assert add["value"]["values"] == [{"string": "team-a"}]

    def test_attributed_entry_becomes_a_manual_edit(self) -> None:
        graph = self._graph_with(
            StructuredPropertiesClass(
                properties=[self._assignment(["a"], source=self._PROPAGATION)]
            )
        )

        graph.add_structured_property_values(self._ENTITY, self._PROP, ["c"])

        # The add replaces the attributed entry, so no remove goes with it.
        (add,) = self._written(graph)
        assert add["op"] == "add"
        assert "attribution" not in add["value"]
        assert add["value"]["values"] == [{"string": "a"}, {"string": "c"}]

    def test_keeps_the_earliest_created_stamp(self) -> None:
        graph = self._graph_with(
            StructuredPropertiesClass(
                properties=[
                    self._assignment(["a"], created_time=200),
                    self._assignment(["b"], source=self._PROPAGATION, created_time=100),
                ]
            )
        )

        graph.add_structured_property_values(self._ENTITY, self._PROP, ["c"])

        (add,) = self._written(graph)
        assert add["value"]["created"] == {
            "time": 100,
            "actor": "urn:li:corpuser:user100",
        }
        assert add["value"]["lastModified"]["actor"] == "urn:li:corpuser:__ingestion"
        assert add["value"]["lastModified"]["time"] > 100

    def test_stamps_created_now_when_none_was_stored(self) -> None:
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment(["a"])])
        )

        graph.add_structured_property_values(self._ENTITY, self._PROP, ["c"])

        (add,) = self._written(graph)
        assert add["value"]["created"]["actor"] == "urn:li:corpuser:__ingestion"
        assert add["value"]["created"]["time"] > 0
        assert add["value"]["lastModified"] == add["value"]["created"]

    def test_merges_values_from_every_entry_for_the_property(self) -> None:
        graph = self._graph_with(
            StructuredPropertiesClass(
                properties=[
                    self._assignment(["a"], source=self._PROPAGATION),
                    self._assignment(["b", "a"]),
                ]
            )
        )

        graph.add_structured_property_values(self._ENTITY, self._PROP, ["c"])

        (add,) = self._written(graph)
        assert add["value"]["values"] == [
            {"string": "a"},
            {"string": "b"},
            {"string": "c"},
        ]

    def test_no_write_when_all_values_present(self) -> None:
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment([1.0, 2.0])])
        )

        assert not graph.add_structured_property_values(self._ENTITY, self._PROP, [2.0])
        assert self._emitted(graph) == []

    def test_missing_entity_raises(self) -> None:
        graph = self._graph_with(None, version="-1", exists=False)

        with pytest.raises(ValueError):
            graph.add_structured_property_values(self._ENTITY, self._PROP, ["a"])

    def test_version_conflict_rereads_and_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("datahub.ingestion.graph.client.time.sleep", lambda _: None)
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment(["a"])]),
            emit_side_effect=[
                OperationalError("Expected version 3, actual version 4"),
                None,
            ],
        )

        assert graph.add_structured_property_values(self._ENTITY, self._PROP, ["b"])

        read = graph._get_structured_properties_with_version
        assert isinstance(read, MagicMock)
        assert read.call_count == 2
        assert len(self._emitted(graph)) == 2

    def test_conflict_is_recognised_by_status_not_by_message(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Rewording the server's message must not turn a retryable conflict into a failure."""
        monkeypatch.setattr("datahub.ingestion.graph.client.time.sleep", lambda _: None)
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment(["a"])]),
            emit_side_effect=[
                OperationalError("rejected by the server", {"status": 412}),
                None,
            ],
        )

        assert graph.add_structured_property_values(self._ENTITY, self._PROP, ["b"])
        assert len(self._emitted(graph)) == 2

    def test_openapi_precondition_error_is_a_conflict(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("datahub.ingestion.graph.client.time.sleep", lambda _: None)
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment(["a"])]),
            emit_side_effect=[
                OperationalError("nope", {"error": "Precondition Error"}),
                None,
            ],
        )

        assert graph.add_structured_property_values(self._ENTITY, self._PROP, ["b"])
        assert len(self._emitted(graph)) == 2

    def test_restli_reports_a_conflict_as_422_with_the_version_message(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The restli ingest path uses 422 for every rejected write, so the message decides."""
        monkeypatch.setattr("datahub.ingestion.graph.client.time.sleep", lambda _: None)
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment(["a"])]),
            emit_side_effect=[
                OperationalError(
                    "Expected version 3, actual version 4",
                    {"status": 422, "message": "Expected version 3, actual version 4"},
                ),
                None,
            ],
        )

        assert graph.add_structured_property_values(self._ENTITY, self._PROP, ["b"])
        assert len(self._emitted(graph)) == 2

    def test_other_422_rejections_are_not_retried(self) -> None:
        """A 422 that is not a precondition failure must fail immediately, not retry eight times."""
        graph = self._graph_with(
            None,
            version="-1",
            emit_side_effect=[
                OperationalError("has cardinality 1", {"status": 422}),
            ],
        )

        with pytest.raises(OperationalError):
            graph.add_structured_property_values(self._ENTITY, self._PROP, ["a"])
        assert len(self._emitted(graph)) == 1

    def test_conflicts_stop_after_the_attempt_limit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A contended entity gives up and raises rather than retrying without bound."""
        monkeypatch.setattr("datahub.ingestion.graph.client.time.sleep", lambda _: None)
        graph = self._graph_with(
            StructuredPropertiesClass(properties=[self._assignment(["a"])]),
            emit_side_effect=[
                OperationalError("Expected version 3, actual version 4")
                for _ in range(_APPEND_MAX_ATTEMPTS)
            ],
        )

        with pytest.raises(OperationalError):
            graph.add_structured_property_values(self._ENTITY, self._PROP, ["b"])

        read = graph._get_structured_properties_with_version
        assert isinstance(read, MagicMock)
        assert read.call_count == _APPEND_MAX_ATTEMPTS
        assert len(self._emitted(graph)) == _APPEND_MAX_ATTEMPTS

    def test_other_write_errors_are_not_retried(self) -> None:
        graph = self._graph_with(
            None,
            version="-1",
            emit_side_effect=[OperationalError("has cardinality 1")],
        )

        with pytest.raises(OperationalError):
            graph.add_structured_property_values(self._ENTITY, self._PROP, ["a"])
        assert len(self._emitted(graph)) == 1


class TestGetStructuredPropertiesWithVersion:
    """The version sent as If-Version-Match must match what the server compares it to.

    The server's ConditionalWriteValidator.resolveAspectVersion reads
    systemMetadata.version when it is stamped and falls back to max(1, aspect version).
    "-1" means "this aspect does not exist", so returning it for an aspect that does
    exist makes every conditional write conflict until the retries run out.
    """

    _ENTITY = "urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)"

    @staticmethod
    def _graph_returning(payload: Any) -> DataHubGraph:
        graph = DataHubGraph.__new__(DataHubGraph)
        graph.get_entity_raw = MagicMock(return_value=payload)  # type: ignore[method-assign]
        return graph

    @staticmethod
    def _envelope(
        system_metadata: Optional[Dict[str, Any]], version: Optional[int]
    ) -> Dict[str, Any]:
        envelope: Dict[str, Any] = {"value": {"properties": []}}
        if system_metadata is not None:
            envelope["systemMetadata"] = system_metadata
        if version is not None:
            envelope["version"] = version
        return {"aspects": {"structuredProperties": envelope}}

    def test_stamped_system_metadata_version_is_used(self) -> None:
        graph = self._graph_returning(self._envelope({"version": "7"}, version=2))

        _, version = graph._get_structured_properties_with_version(self._ENTITY)

        assert version == "7"

    def test_unstamped_aspect_falls_back_to_the_row_version(self) -> None:
        graph = self._graph_returning(self._envelope({"runId": "x"}, version=4))

        aspect, version = graph._get_structured_properties_with_version(self._ENTITY)

        assert version == "4"
        assert aspect is not None

    def test_unstamped_version_zero_floors_at_one(self) -> None:
        graph = self._graph_returning(self._envelope(None, version=0))

        _, version = graph._get_structured_properties_with_version(self._ENTITY)

        assert version == "1"

    def test_absent_aspect_asserts_no_aspect_exists(self) -> None:
        graph = self._graph_returning({"aspects": {}})

        aspect, version = graph._get_structured_properties_with_version(self._ENTITY)

        assert aspect is None
        assert version == "-1"

    def test_missing_entity_asserts_no_aspect_exists(self) -> None:
        graph = DataHubGraph.__new__(DataHubGraph)
        response = MagicMock()
        response.status_code = 404
        graph.get_entity_raw = MagicMock(  # type: ignore[method-assign]
            side_effect=HTTPError(response=response)
        )

        assert graph._get_structured_properties_with_version(self._ENTITY) == (
            None,
            "-1",
        )

    def test_other_http_errors_propagate(self) -> None:
        graph = DataHubGraph.__new__(DataHubGraph)
        response = MagicMock()
        response.status_code = 500
        graph.get_entity_raw = MagicMock(  # type: ignore[method-assign]
            side_effect=HTTPError(response=response)
        )

        with pytest.raises(HTTPError):
            graph._get_structured_properties_with_version(self._ENTITY)

    def test_timeseries_aspect_is_rejected(self) -> None:
        graph = self._graph_returning({"aspects": {}})

        with pytest.raises(TypeError):
            graph.get_aspect_with_version(self._ENTITY, DatasetProfileClass)
        graph.get_entity_raw.assert_not_called()  # type: ignore[attr-defined]


_GMS_ERRORS: List[Dict[str, object]] = [
    {
        "message": "Unauthorized to perform this action.",
        "locations": [{"line": 1, "column": 12}],
        "path": ["updateDataset"],
        "extensions": {"code": 403, "type": "UNAUTHORIZED"},
    },
    {
        "message": "Validation error (FieldUndefined@[nope])",
        "locations": [{"line": 1, "column": 3}],
        "extensions": {"classification": "ValidationError"},
    },
    {"message": "An unknown error occurred."},
]


def _graphql_graph(answer: Dict[str, object]) -> DataHubGraph:
    session = MagicMock()
    session.request.return_value = _json_response(answer)
    return _graph(session)


class TestExecuteGraphqlErrors:
    @pytest.mark.parametrize(
        "format_exception, expected_args",
        [
            (True, (f"Error executing graphql query: {_GMS_ERRORS}",)),
            (False, (_GMS_ERRORS,)),
        ],
    )
    def test_errors_answer_raises_query_error_with_unchanged_args(
        self, format_exception: bool, expected_args: Tuple[object, ...]
    ) -> None:
        graph = _graphql_graph({"data": None, "errors": _GMS_ERRORS})

        with pytest.raises(GraphError) as excinfo:
            graph.execute_graphql("query { me }", format_exception=format_exception)

        error = excinfo.value
        assert isinstance(error, GraphQLQueryError)
        assert error.args == expected_args
        assert error.errors == (
            GraphQLErrorDetail(
                message="Unauthorized to perform this action.",
                extensions={"code": 403, "type": "UNAUTHORIZED"},
            ),
            GraphQLErrorDetail(
                message="Validation error (FieldUndefined@[nope])",
                extensions={"classification": "ValidationError"},
            ),
            GraphQLErrorDetail(message="An unknown error occurred."),
        )
        assert [e.code for e in error.errors] == [403, None, None]

    def test_errors_answer_that_is_not_a_list_raises_query_error_without_errors(
        self,
    ) -> None:
        graph = _graphql_graph({"errors": "failed"})

        with pytest.raises(GraphQLQueryError) as excinfo:
            graph.execute_graphql("query { me }")

        assert excinfo.value.args == ("Error executing graphql query: failed",)
        assert excinfo.value.errors == ()

    def test_entries_not_in_the_standard_form_are_left_out(self) -> None:
        graph = _graphql_graph(
            {
                "errors": [
                    {"extensions": {"code": 500}},
                    {"message": "failed", "extensions": "500"},
                    {"message": "denied", "extensions": {"code": 403}},
                ]
            }
        )

        with pytest.raises(GraphQLQueryError) as excinfo:
            graph.execute_graphql("query { me }")

        assert excinfo.value.errors == (
            GraphQLErrorDetail(message="denied", extensions={"code": 403}),
        )

    def test_null_extensions_is_kept_as_empty(self) -> None:
        graph = _graphql_graph({"errors": [{"message": "failed", "extensions": None}]})

        with pytest.raises(GraphQLQueryError) as excinfo:
            graph.execute_graphql("query { me }")

        (detail,) = excinfo.value.errors
        assert detail == GraphQLErrorDetail(message="failed", extensions={})
        assert detail.code is None

    def test_code_is_none_for_a_bool(self) -> None:
        detail = GraphQLErrorDetail(message="denied", extensions={"code": True})

        assert detail.code is None

    def test_error_detail_is_frozen_and_hashable(self) -> None:
        detail = GraphQLErrorDetail(message="denied", extensions={"code": 403})

        with pytest.raises(dataclasses.FrozenInstanceError):
            detail.message = "allowed"  # type: ignore[misc]
        assert hash(detail) == hash(
            GraphQLErrorDetail(message="denied", extensions={"code": 403})
        )

    def test_http_error_status_raises_operational_error(self) -> None:
        session = MagicMock()
        session.request.return_value = _http_error_response(503)

        with pytest.raises(OperationalError) as excinfo:
            _graph(session).execute_graphql("query { me }")

        assert not isinstance(excinfo.value, GraphQLQueryError)

    def test_timeout_propagates_unchanged(self) -> None:
        timeout = Timeout("read timed out")
        session = MagicMock()
        session.request.side_effect = timeout

        with pytest.raises(Timeout) as excinfo:
            _graph(session).execute_graphql("query { me }")

        assert excinfo.value is timeout

    def test_query_error_survives_pickle(self) -> None:
        error = GraphQLQueryError(
            "Error executing graphql query: [...]",
            [GraphQLErrorDetail(message="denied", extensions={"code": 403})],
        )
        error.hint = "retry later"  # type: ignore[attr-defined]

        restored = pickle.loads(pickle.dumps(error))

        assert isinstance(restored, GraphQLQueryError)
        assert restored.args == error.args
        assert vars(restored) == {"errors": error.errors, "hint": "retry later"}


class TestPlatformInstanceClaims:
    @staticmethod
    def _claim() -> ConnectionClaim:
        key = make_connection_key("pg.internal", platform="postgres")
        assert key is not None
        return ConnectionClaim(
            key=key, instance="pg_a", env="PROD", fingerprints=("postgres:sysid:1",)
        )

    @staticmethod
    def _response(status: int, body: Optional[Dict[str, Any]] = None) -> MagicMock:
        response = MagicMock()
        response.status_code = status
        response.json.return_value = body or {}
        return response

    def test_a_run_is_posted_with_what_each_claim_says(self) -> None:
        session = MagicMock()
        session.post.return_value = self._response(200, {"claims": []})

        result = _graph(session).report_platform_instance_claims(
            "pg_recipe", [self._claim()], complete=False
        )

        assert result == {"claims": []}
        url = session.post.call_args.args[0]
        assert url == "http://localhost:8080/openapi/v3/platform-instances/runs"
        assert session.post.call_args.kwargs["json"] == {
            "pipeline": "pg_recipe",
            "complete": False,
            "platforms": None,
            "normalizerVersion": NORMALIZER_VERSION,
            "claims": [
                {
                    "platform": "postgres",
                    "namespace": "postgres://pg.internal:5432",
                    "instance": "pg_a",
                    "env": "PROD",
                    "fingerprints": ["postgres:sysid:1"],
                }
            ],
        }

    def test_a_bad_request_raises_with_the_servers_reason(self) -> None:
        session = MagicMock()
        response = self._response(400, {"error": "needs a pipeline name"})
        response.raise_for_status.side_effect = HTTPError(response=response)
        session.post.return_value = response

        with pytest.raises(HTTPError, match="needs a pipeline name"):
            _graph(session).report_platform_instance_claims("p", [], complete=True)

    def test_the_claim_listing_is_read_with_its_filters(self) -> None:
        session = MagicMock()
        listing = {"claims": [], "normalizerVersion": 1, "complete": True}
        session.get.return_value = self._response(200, listing)

        result = _graph(session).list_platform_instance_claims(
            pipeline="pg_recipe",
            platforms=["postgres"],
            connection="urn:li:dataPlatformConnection:abc",
            include_removed=True,
        )

        assert result == listing
        assert session.get.call_args.args[0].endswith("/platform-instances/claims")
        assert session.get.call_args.kwargs["params"] == {
            "pipeline": "pg_recipe",
            "platforms": "postgres",
            "connection": "urn:li:dataPlatformConnection:abc",
            "includeRemoved": "true",
        }

    def test_a_server_without_the_run_endpoint_answers_none(self) -> None:
        session = MagicMock()
        session.post.return_value = self._response(404)

        assert (
            _graph(session).report_platform_instance_claims("p", [], complete=True)
            is None
        )

    def test_a_manual_claim_is_posted(self) -> None:
        session = MagicMock()
        change = {
            "outcome": {"status": "WRITTEN"},
            "claim": {"instance": "pg_a", "resolution": "RESOLVES"},
        }
        session.post.return_value = self._response(200, change)

        result = _graph(session).claim_platform_instance_manually(self._claim())

        assert result == change
        assert session.post.call_args.args[0].endswith(
            "/platform-instances/claims/manual"
        )
        assert session.post.call_args.kwargs["json"]["instance"] == "pg_a"

    def test_unclaim_is_posted_with_the_connection(self) -> None:
        session = MagicMock()
        session.post.return_value = self._response(200, {"status": "WRITTEN"})

        _graph(session).unclaim_platform_instance("urn:li:dataPlatformConnection:abc")

        assert session.post.call_args.args[0].endswith("/claims/unclaim")
        assert session.post.call_args.kwargs["json"] == {
            "connection": "urn:li:dataPlatformConnection:abc"
        }
