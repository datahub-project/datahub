"""Sensitivity label id lookup, Graph resolution, and tag or glossary emission."""

from unittest.mock import MagicMock, patch

import pytest
import requests
from pydantic import ValidationError

from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.azure.azure_auth import AzureCredentialConfig
from datahub.ingestion.source.fabric.common.auth import GRAPH_API_SCOPE
from datahub.ingestion.source.fabric.common.models import (
    FabricWorkspace,
    sensitivity_label_id,
)
from datahub.ingestion.source.fabric.common.sensitivity import (
    GRAPH_MAX_CONSECUTIVE_TRANSIENT_FAILURES,
    GRAPH_SENSITIVITY_LABELS_URL,
    SensitivityLabel,
    SensitivityLabelEmitter,
    SensitivityLabelResolver,
    sensitivity_label_filter,
)
from datahub.ingestion.source.fabric.data_factory.config import (
    FabricDataFactorySourceConfig,
)
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.config import FabricOneLakeSourceConfig
from datahub.ingestion.source.fabric.onelake.models import FabricLakehouse
from datahub.ingestion.source.fabric.onelake.source import FabricOneLakeSource
from datahub.metadata.schema_classes import GlossaryTermInfoClass
from datahub.sdk.container import Container
from datahub.sdk.dataset import Dataset
from datahub.sdk.glossary_term import GlossaryTerm
from datahub.sdk.tag import Tag


def _json_response(payload: dict) -> MagicMock:
    response = MagicMock()
    response.json.return_value = payload
    return response


def test_sensitivity_label_id_reads_guid() -> None:
    assert (
        sensitivity_label_id({"sensitivityLabel": {"id": "label-guid"}}) == "label-guid"
    )
    assert sensitivity_label_id({}) is None
    assert sensitivity_label_id({"sensitivityLabel": {}}) is None


def test_sensitivity_label_filter_escapes_quotes() -> None:
    assert sensitivity_label_filter("label-guid") == "id in ('label-guid')"
    assert sensitivity_label_filter("o'brien") == "id in ('o''brien')"


def test_resolver_requests_graph_filter_and_caches() -> None:
    auth = MagicMock()
    auth.get_authorization_header.return_value = "Bearer token"
    resolver = SensitivityLabelResolver(auth, timeout=30)
    response = _json_response(
        {
            "value": [
                {
                    "id": "label-guid",
                    "name": "Confidential",
                    "description": "Secret data",
                }
            ]
        }
    )

    with patch.object(
        requests.Session,
        "get",
        return_value=response,
    ) as get:
        first = resolver.resolve("label-guid")
        second = resolver.resolve("label-guid")

    assert first == second
    assert first is not None
    assert first.name == "Confidential"
    assert first.description == "Secret data"
    assert get.call_count == 1
    assert get.call_args.args[0] == GRAPH_SENSITIVITY_LABELS_URL
    assert get.call_args.kwargs["params"] == {"$filter": "id in ('label-guid')"}
    assert get.call_args.kwargs["headers"]["Authorization"] == "Bearer token"
    auth.get_authorization_header.assert_called_once_with(scope=GRAPH_API_SCOPE)


def test_failed_graph_lookup_is_reported() -> None:
    report = SourceReport()
    resolver = SensitivityLabelResolver(MagicMock(), timeout=30, report=report)

    with patch.object(
        requests.Session,
        "get",
        side_effect=requests.ConnectionError("graph down"),
    ):
        assert resolver.resolve("label-guid") is None

    assert [w.title for w in report.warnings] == ["Sensitivity Label Lookup Failed"]


def _http_error(status: int) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(response=response)


def test_permanent_graph_failure_is_not_retried_for_every_item() -> None:
    resolver = SensitivityLabelResolver(MagicMock(), timeout=30, report=SourceReport())

    with patch.object(
        requests.Session,
        "get",
        side_effect=_http_error(403),
    ) as get:
        assert resolver.resolve("label-guid") is None
        assert resolver.resolve("label-guid") is None

    assert get.call_count == 1


def test_transient_graph_failure_is_retried_for_the_next_item() -> None:
    resolver = SensitivityLabelResolver(MagicMock(), timeout=30, report=SourceReport())

    with patch.object(
        requests.Session,
        "get",
        side_effect=[
            _http_error(429),
            _json_response({"value": [{"id": "label-guid", "name": "Confidential"}]}),
        ],
    ) as get:
        assert resolver.resolve("label-guid") is None
        label = resolver.resolve("label-guid")

    assert label is not None
    assert label.name == "Confidential"
    assert get.call_count == 2


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"value": []}, id="label_not_found"),
        pytest.param({}, id="no_value"),
        pytest.param({"value": [{"id": "label-guid"}]}, id="label_without_name"),
    ],
)
def test_label_graph_cannot_name_is_cached_and_not_attached(payload: dict) -> None:
    emitter = SensitivityLabelEmitter(
        enabled=True, output="tag", auth_helper=MagicMock(), timeout=30
    )
    entity = MagicMock(spec=Dataset)

    with patch.object(
        requests.Session,
        "get",
        return_value=_json_response(payload),
    ) as get:
        assert emitter.attach(entity, "label-guid") == []
        assert emitter.attach(entity, "label-guid") == []

    assert get.call_count == 1
    entity.add_tag.assert_not_called()


def test_emitter_glossary_term_uses_label_description() -> None:
    emitter = SensitivityLabelEmitter(
        enabled=True,
        output="glossary_term",
        auth_helper=MagicMock(),
        timeout=30,
    )
    emitter._resolver.resolve = lambda label_id: SensitivityLabel(  # type: ignore[method-assign,union-attr]
        id=label_id,
        name="Confidential",
        description="Secret data",
    )
    entity = MagicMock(spec=Dataset)

    created = emitter.attach(entity, "label-guid")
    again = emitter.attach(entity, "label-guid")

    assert len(created) == 1
    term = created[0]
    assert isinstance(term, GlossaryTerm)
    assert term.id == "label-guid"
    assert term.display_name == "Confidential"
    assert term.definition == "Secret data"
    assert again == []
    assert entity.add_term.call_count == 2
    entity.add_term.assert_called_with(term.urn)


def test_emitter_tag_uses_label_name_and_description() -> None:
    emitter = SensitivityLabelEmitter(
        enabled=True,
        output="tag",
        auth_helper=MagicMock(),
        timeout=30,
    )
    emitter._resolver.resolve = lambda label_id: SensitivityLabel(  # type: ignore[method-assign,union-attr]
        id=label_id,
        name="Highly Confidential",
        description="Restricted",
    )
    entity = MagicMock(spec=Dataset)

    created = emitter.attach(entity, "label-guid")

    assert len(created) == 1
    tag = created[0]
    assert isinstance(tag, Tag)
    assert tag.name == "Highly Confidential"
    assert tag.description == "Restricted"
    entity.add_tag.assert_called_once_with(tag.urn)


def test_emitter_disabled_does_not_resolve() -> None:
    emitter = SensitivityLabelEmitter(
        enabled=False,
        output="glossary_term",
        auth_helper=MagicMock(),
        timeout=30,
    )

    assert emitter.attach(MagicMock(), "label-guid") == []
    assert emitter._resolver is None


def test_extract_sensitivity_label_config() -> None:
    for config_cls in (FabricOneLakeSourceConfig, FabricDataFactorySourceConfig):
        config = config_cls(
            credential=AzureCredentialConfig(),
            extract_sensitivity_label={"enabled": True, "output": "glossary_term"},
        )
        assert config.extract_sensitivity_label.enabled is True
        assert config.extract_sensitivity_label.output == "glossary_term"

        default = config_cls(credential=AzureCredentialConfig())
        assert default.extract_sensitivity_label.enabled is False
        assert default.extract_sensitivity_label.output == "tag"

        with pytest.raises(ValidationError):
            config_cls(
                credential=AzureCredentialConfig(),
                extract_sensitivity_label={"output": "owner"},
            )


def test_list_lakehouses_reads_sensitivity_label_from_items_get() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    client.include_owners = False
    client.include_sensitivity_labels = True
    called: list[tuple[str, object]] = []

    def get(endpoint: str, params: object = None) -> MagicMock:
        called.append((endpoint, params))
        if endpoint == "workspaces/ws-1/lakehouses":
            return _json_response({"value": [{"id": "lh-1", "displayName": "Sales"}]})
        assert endpoint == "workspaces/ws-1/items/lh-1"
        assert params is None
        return _json_response({"sensitivityLabel": {"id": "label-guid"}})

    client.get = get  # type: ignore[method-assign]

    lakehouses = list(client.list_lakehouses("ws-1"))

    assert lakehouses[0].sensitivity_label_id == "label-guid"
    assert called == [
        ("workspaces/ws-1/lakehouses", None),
        ("workspaces/ws-1/items/lh-1", None),
    ]


def test_warehouse_without_label_uses_items_get() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    client.include_owners = True
    client.include_sensitivity_labels = True

    def get(endpoint: str, params: object = None) -> MagicMock:
        if endpoint == "workspaces/ws-1/warehouses":
            return _json_response({"value": [{"id": "wh-1", "displayName": "Sales"}]})
        if endpoint == "workspaces/ws-1/warehouses/wh-1":
            assert params is None
            return _json_response(
                {
                    "defaultIdentity": {
                        "userDetails": {"userPrincipalName": "jane.doe@contoso.com"}
                    }
                }
            )
        assert endpoint == "workspaces/ws-1/items/wh-1"
        assert params is None
        return _json_response({"sensitivityLabel": {"id": "label-guid"}})

    client.get = get  # type: ignore[method-assign]

    warehouses = list(client.list_warehouses("ws-1"))

    assert warehouses[0].owner_user_principal_name == "jane.doe@contoso.com"
    assert warehouses[0].sensitivity_label_id == "label-guid"


def test_lakehouse_glossary_term_description_comes_from_the_label() -> None:
    source = FabricOneLakeSource.__new__(FabricOneLakeSource)
    source.config = MagicMock()
    source.config.platform_instance = None
    source.config.env = "PROD"
    source.config.extract_owners.enabled = False
    source.config.extract_views = False
    source._create_schema_client = MagicMock(return_value=None)  # type: ignore[method-assign]
    source._fetch_schema_map = MagicMock(return_value={})  # type: ignore[method-assign]
    source._process_item_tables = MagicMock(return_value=iter(()))  # type: ignore[method-assign]
    source._load_lakehouse_shortcuts = MagicMock(return_value={})  # type: ignore[method-assign]
    source._extract_item_usage = MagicMock()  # type: ignore[method-assign]
    source._profile_item = MagicMock(return_value=iter(()))  # type: ignore[method-assign]
    emitter = SensitivityLabelEmitter(
        enabled=True,
        output="glossary_term",
        auth_helper=MagicMock(),
        timeout=30,
    )
    emitter._resolver.resolve = lambda label_id: SensitivityLabel(  # type: ignore[method-assign,union-attr]
        id=label_id,
        name="Confidential",
        description="Secret data",
    )
    source._labels = emitter  # type: ignore[attr-defined]

    emitted = list(
        source._process_lakehouse(
            FabricWorkspace(id="ws-1", name="Sales"),
            FabricLakehouse(
                id="lh-1",
                name="Sales",
                type="Lakehouse",
                workspace_id="ws-1",
                sensitivity_label_id="label-guid",
            ),
        )
    )

    term_workunits = [e for e in emitted if isinstance(e, MetadataWorkUnit)]
    [container] = [e for e in emitted if isinstance(e, Container)]
    assert {wu.get_urn() for wu in term_workunits} == {"urn:li:glossaryTerm:label-guid"}
    # Non-primary keeps the shared term out of the stale-entity state, so a
    # run that misses the label cannot soft-delete it.
    assert all(not wu.is_primary_source for wu in term_workunits)
    [info] = [
        wu.get_aspect_of_type(GlossaryTermInfoClass)
        for wu in term_workunits
        if wu.get_aspect_of_type(GlossaryTermInfoClass)
    ]
    assert info is not None
    assert info.definition == "Secret data"
    assert info.name == "Confidential"
    assert container.terms is not None
    assert container.terms[0].urn == "urn:li:glossaryTerm:label-guid"


def test_graph_lookups_stop_after_repeated_transient_failures() -> None:
    report = SourceReport()
    resolver = SensitivityLabelResolver(MagicMock(), timeout=30, report=report)

    with patch.object(
        requests.Session, "get", side_effect=requests.Timeout("slow")
    ) as get:
        for i in range(GRAPH_MAX_CONSECUTIVE_TRANSIENT_FAILURES + 5):
            assert resolver.resolve(f"label-{i}") is None

    # Each call was already retried by the session; once Graph looks down the
    # remaining items skip it instead of each waiting out a timeout.
    assert get.call_count == GRAPH_MAX_CONSECUTIVE_TRANSIENT_FAILURES
    assert resolver.graph_unavailable
    assert "Sensitivity Label Lookup Stopped" in [w.title for w in report.warnings]
