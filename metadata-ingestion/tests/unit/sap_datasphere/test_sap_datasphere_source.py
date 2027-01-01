import json
import re
from pathlib import Path
from typing import Dict, Iterable, List, Optional, cast
from unittest.mock import patch

import pytest
import requests
import requests_mock as rm
from pydantic import ValidationError

from datahub.emitter.mce_builder import (
    make_dataset_urn_with_platform_instance,
    make_schema_field_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import SourceCapability
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.sap_common.models import EdmxParseResult
from datahub.ingestion.source.sap_datasphere import source as source_module
from datahub.ingestion.source.sap_datasphere.client import SapDatasphereClient
from datahub.ingestion.source.sap_datasphere.config import SapDatasphereConfig
from datahub.ingestion.source.sap_datasphere.models import (
    ColumnLineageContext,
    ColumnLineagePair,
    FlowEndpoint,
    JsonDict,
    ResolvedPlatform,
    UpstreamColRef,
    UpstreamRef,
)
from datahub.ingestion.source.sap_datasphere.platform_mapping import (
    PlatformMappingResolver,
)
from datahub.ingestion.source.sap_datasphere.report import (
    ApiCallStats,
    SapDatasphereReport,
)
from datahub.ingestion.source.sap_datasphere.source import SapDatasphereSource, _chunked
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    ContainerClass,
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    EditableDatasetPropertiesClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    GlobalTagsClass,
    MetadataChangeProposalClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StringTypeClass,
    SubTypesClass,
    UpstreamClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)
from datahub.utilities.lossy_collections import LossyList
from tests.unit.sap_datasphere.sap_datasphere_test_helpers import (
    aspect_as,
    aspect_of,
    entity_urn_of,
)


@pytest.fixture(autouse=True)
def _default_csn_endpoint_404(requests_mock):
    """Default empty design-time lists + 404 CSN fallback; tests override."""
    requests_mock.get(
        re.compile(
            r"https://[^/]+/dwaas-core/api/v1/spaces/[^/]+/(views|analyticmodels)(\?.*)?$"
        ),
        json=[],
    )
    requests_mock.get(
        re.compile(
            r"https://[^/]+/dwaas-core/api/v1/spaces/[^/]+/(views|analyticmodels)/"
        ),
        status_code=404,
    )


def test_get_workunits_emits_container_for_space(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-run")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    # Must have at least: containerProperties + dataPlatformInstance for S1
    aspect_types = [aspect_of(wu).__class__.__name__ for wu in workunits]
    assert "ContainerPropertiesClass" in aspect_types
    assert "DataPlatformInstanceClass" in aspect_types


def test_schema_emitted_for_exposed_asset(requests_mock):
    fixture_xml = (
        Path(__file__).parent / "fixtures" / "sap_datasphere_dimension_day.xml"
    ).read_text()

    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-schema")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "label": "Day",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/DIM_DAY/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/DIM_DAY/$metadata",
        text=fixture_xml,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    aspect_types = {aspect_of(wu).__class__.__name__ for wu in workunits}
    assert "SchemaMetadataClass" in aspect_types

    schema_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SchemaMetadataClass"
    )
    fields = aspect_as(schema_wu, SchemaMetadataClass).fields
    assert len(fields) == 7
    field_names = {f.fieldPath for f in fields}
    assert "DATE_SQL" in field_names


def test_expose_for_consumption_only_skips_null_url(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "expose_for_consumption_only": True,
        }
    )
    ctx = PipelineContext(run_id="test-expose")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "UNEXPOSED",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    aspect_types = {aspect_of(wu).__class__.__name__ for wu in workunits}
    assert "DatasetPropertiesClass" not in aspect_types
    assert source.report.assets_filtered == 1


def test_schema_failure_appends_to_lossy_list_and_warns(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-schema-failure")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "BROKEN",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/BROKEN/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/BROKEN/$metadata",
        status_code=500,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    assert isinstance(source.report.assets_schema_failed, LossyList)
    assert "BROKEN" in list(source.report.assets_schema_failed)
    warning_texts = [
        f"{w.title} {w.message} {' '.join(w.context)}" for w in source.report.warnings
    ]
    assert any("BROKEN" in t for t in warning_texts), (
        f"Expected a warning mentioning BROKEN, got: {warning_texts}"
    )


def test_config_rejects_when_no_credentials_present():
    with pytest.raises(ValidationError) as excinfo:
        SapDatasphereConfig.model_validate(
            {"base_url": "https://myco.eu10.hcs.cloud.sap"}
        )
    assert (
        "credential" in str(excinfo.value).lower()
        or "token" in str(excinfo.value).lower()
    )


def test_config_accepts_raw_token():
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    assert cfg.token is not None
    assert cfg.token.get_secret_value() == "tok"


def test_config_accepts_refresh_token_with_client_id():
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "refresh_token": "rt",
            "client_id": "cid",
            "xsuaa_url": "https://myco.authentication.eu10.hana.ondemand.com/oauth/token",
        }
    )
    assert cfg.refresh_token is not None
    assert cfg.refresh_token.get_secret_value() == "rt"


def test_config_accepts_client_credentials():
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "client_id": "cid",
            "client_secret": "cs",
            "xsuaa_url": "https://myco.authentication.eu10.hana.ondemand.com/oauth/token",
        }
    )
    assert cfg.client_id == "cid"


def test_all_config_fields_have_descriptions():
    missing = []
    for field_name, field_info in SapDatasphereConfig.model_fields.items():
        if field_info.description is None and not field_name.startswith("_"):
            missing.append(field_name)
    # Fields inherited from mixins (env, platform_instance, stateful_ingestion) are allowed to have no description
    inherited_ok = {"env", "platform_instance", "stateful_ingestion"}
    missing_local = [f for f in missing if f not in inherited_ok]
    assert not missing_local, f"Fields missing descriptions: {missing_local}"


def test_assets_endpoint_failure_continues_to_next_space(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-asset-failure")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={
            "value": [
                {"name": "GOOD", "label": "Good Space"},
                {"name": "BAD", "label": "Bad Space"},
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('GOOD')/assets",
        json={"value": []},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('BAD')/assets",
        status_code=500,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/GOOD/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/BAD/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())  # should NOT raise

    container_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "ContainerPropertiesClass"
    }
    assert len(container_urns) == 2  # Both space containers should still emit

    warning_messages = [w.message for w in source.report.warnings]
    assert any("BAD" in m for m in warning_messages), (
        f"Expected a warning mentioning BAD space, got: {warning_messages}"
    )


def test_spaces_endpoint_failure_emits_failure(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-spaces-failure")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        status_code=503,
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())  # should NOT raise

    # A failed root spaces listing must record a failure (not a warning) so the
    # run is marked failed rather than a silent empty success.
    failure_messages = [f.message for f in source.report.failures]
    assert any("space" in m.lower() for m in failure_messages)


def test_paginate_concatenates_pages(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )

    # page_size=2: the full first page (2 items) continues pagination; the
    # partial second page (1 item) stops it.
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        [
            {"json": {"value": [{"name": "S1"}, {"name": "S2"}]}},
            {"json": {"value": [{"name": "S3"}]}},
        ],
    )

    client = SapDatasphereClient(cfg)
    url = f"{cfg.base_url}/api/v1/datasphere/consumption/catalog/spaces"
    items = list(client._paginate(url, page_size=2))
    names = [s["name"] for s in items]
    assert names == ["S1", "S2", "S3"]


def test_client_raises_value_error_on_missing_access_token(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "refresh_token": "rt",
            "client_id": "cid",
            "xsuaa_url": "https://myco.authentication.eu10.hana.ondemand.com",
        }
    )

    # OAuth endpoint returns 200 but no access_token field
    requests_mock.post(
        "https://myco.authentication.eu10.hana.ondemand.com/oauth/token",
        json={"error": "invalid_grant", "error_description": "refresh token expired"},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": []},
    )

    # Token is fetched lazily — the ValueError surfaces on first request, not __init__
    client = SapDatasphereClient(cfg)
    with pytest.raises(ValueError) as excinfo:
        list(client.list_spaces())

    assert "access_token" in str(excinfo.value).lower()
    # The error should mention the OAuth server's response so the user can diagnose
    assert (
        "invalid_grant" in str(excinfo.value)
        or "refresh token expired" in str(excinfo.value)
        or "response" in str(excinfo.value).lower()
    )


def test_client_does_not_fetch_token_in_init():
    """Constructing the client with a raw token should not make a network call."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "raw_tok"}
    )
    # Should not raise even though we haven't mocked any HTTP calls
    client = SapDatasphereClient(cfg)
    # The key requirement: construction raises no network exception (raw-token
    # configs may set the Authorization header eagerly, with no network call).
    assert client is not None


@pytest.mark.parametrize(
    ("edmx_label", "expected_description"),
    [
        ("Monthly Revenue", "Monthly Revenue"),
        ("   ", "Revenue from CSN"),
        ("", "Revenue from CSN"),
        (" Revenue ", None),
    ],
)
def test_dataset_picks_up_custom_props_from_edmx(
    requests_mock: rm.Mocker, edmx_label: str, expected_description: Optional[str]
) -> None:
    edmx_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx"
            xmlns="http://docs.oasis-open.org/odata/ns/edm" Version="4.0">
  <edmx:DataServices>
    <Schema Namespace="ns">
      <EntityType Name="REVENUE">
        <Property Name="ID" Type="Edm.Int32"/>
      </EntityType>
      <Annotations Target="ns.REVENUE">
        <Annotation Term="Common.Label" String="{edmx_label}"/>
        <Annotation Term="Analytics.dimensionType" EnumMember="Analytics.DimensionType/Time"/>
        <Annotation Term="Analytics.Measure"/>
      </Annotations>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-entity-label")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "REVENUE",
                    "label": "Revenue",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/REVENUE/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/REVENUE/$metadata", text=edmx_xml
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/REVENUE",
        json={"definitions": {"REVENUE": {"@EndUserText.label": "Revenue from CSN"}}},
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    props_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass"
    )
    props = aspect_as(props_wu, DatasetPropertiesClass)
    assert props.customProperties.get("sap_dimension_type") == "Time"
    assert props.customProperties.get("sap_is_measure") == "true"
    # Catalog label is the display name; the distinct EDMX Common.Label is the
    # dataset's visible description (it carries text beyond the display name).
    assert props.name == "Revenue"
    descriptions = [
        aspect.description
        for wu in workunits
        for aspect in [aspect_of(wu)]
        if isinstance(aspect, (DatasetPropertiesClass, EditableDatasetPropertiesClass))
        and aspect.description
    ]
    if expected_description is None:
        assert not descriptions
    else:
        assert set(descriptions) == {expected_description}


def test_client_fetches_refresh_token_lazily(requests_mock):
    """Refresh-token client should NOT call XSUAA in __init__; only on first request."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "refresh_token": "rt",
            "client_id": "cid",
            "xsuaa_url": "https://myco.authentication.eu10.hana.ondemand.com",
        }
    )

    # No mock for XSUAA yet — construction must NOT call it
    client = SapDatasphereClient(cfg)
    xsuaa_calls_during_init = [
        h for h in requests_mock.request_history if "authentication" in h.url
    ]
    assert len(xsuaa_calls_during_init) == 0, (
        f"Token fetched during __init__: {[h.url for h in xsuaa_calls_during_init]}"
    )

    requests_mock.post(
        "https://myco.authentication.eu10.hana.ondemand.com/oauth/token",
        json={"access_token": "fresh_token"},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": []},
    )

    list(client.list_spaces())

    token_calls = [
        h for h in requests_mock.request_history if "authentication" in h.url
    ]
    assert len(token_calls) >= 1, "Expected at least 1 token fetch after first request"


def test_emits_dataplatforminstance_for_dataset(requests_mock):
    """SDK V2 should automatically emit dataPlatformInstance — verify it lands."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-dpi")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "T1",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    aspect_types = [aspect_of(wu).__class__.__name__ for wu in workunits]
    assert aspect_types.count("DataPlatformInstanceClass") >= 2, (
        f"Expected ≥2 DataPlatformInstanceClass aspects (one per entity), got: {aspect_types}"
    )
    assert "SubTypesClass" in aspect_types
    subtypes_lists = [
        aspect_as(wu, SubTypesClass).typeNames
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SubTypesClass"
    ]
    flat_subtypes = [t for sub in subtypes_lists for t in sub]
    assert "Space" in flat_subtypes
    assert "View" in flat_subtypes  # T1 is not analytical → subtype "View"


def test_asset_pattern_deny_filters_emitted_datasets(requests_mock):
    """asset_pattern.deny prevents dataset emission for matching assets and bumps
    assets_filtered without emitting the dataset URN."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "asset_pattern": {"deny": ["^TMP_.*"]},
        }
    )
    ctx = PipelineContext(run_id="test-asset-filter")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "KEEP_ME",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                },
                {
                    "name": "TMP_DROP",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                },
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
    }
    # URNs are lowercased by default.
    assert any("keep_me" in u for u in dataset_urns), (
        f"Expected KEEP_ME dataset URN; got: {dataset_urns}"
    )
    assert not any("tmp_drop" in u for u in dataset_urns), (
        f"TMP_DROP should be filtered out; got: {dataset_urns}"
    )
    assert source.report.assets_scanned == 2
    assert source.report.assets_filtered == 1


def test_space_pattern_actually_filters_emitted_containers(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "space_pattern": {"deny": ["^BLOCKED.*"]},
        }
    )
    ctx = PipelineContext(run_id="test-space-filter")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={
            "value": [
                {"name": "ALLOWED", "label": "Allowed Space"},
                {"name": "BLOCKED_HR", "label": "Blocked Space"},
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('ALLOWED')/assets",
        json={"value": []},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/ALLOWED/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    # Container URNs are opaque hashes; use customProperties['space'] to identify
    emitted_spaces = {
        aspect_as(wu, ContainerPropertiesClass).customProperties["space"]
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "ContainerPropertiesClass"
    }
    # The container key's `space` segment is lowercased (convert_urns_to_lowercase
    # default True).
    assert "allowed" in emitted_spaces
    assert "blocked_hr" not in emitted_spaces
    assert source.report.spaces_scanned == 2
    assert source.report.spaces_filtered == 1
    # The `assets` endpoint for BLOCKED_HR must NEVER be called
    requested_urls = [h.url for h in requests_mock.request_history]
    assert not any("'BLOCKED_HR'" in u for u in requested_urls)


def test_dataset_urn_includes_space_and_asset_and_platform_instance(requests_mock):
    """Dataset URNs encode platform, <space>.<asset>, and the top-level
    platform_instance; a ``_managed`` entry's own platform/instance fields are
    ignored."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "platform_instance": "tenant_a",
            "env": "PROD",
        }
    )
    ctx = PipelineContext(run_id="test-urn")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "FINANCE", "label": "Finance"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('FINANCE')/assets",
        json={
            "value": [
                {
                    "name": "GL_BALANCE",
                    "spaceName": "FINANCE",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/FINANCE/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert len(dataset_urns) >= 1
    sample_urn = next(iter(dataset_urns))
    assert "urn:li:dataPlatform:sap-datasphere" in sample_urn
    assert "finance.gl_balance" in sample_urn
    assert "tenant_a" in sample_urn
    assert ",PROD)" in sample_urn


def test_malformed_edmx_emits_warning_and_appends_to_failed_list(requests_mock):
    """When EDMX XML is malformed, the source should warn AND track in assets_schema_failed."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-malformed-edmx")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "BAD",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/BAD/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    # Server returns 200 but the body is not valid XML
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/BAD/$metadata",
        text="<not-valid-edmx>oops",
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    assert "BAD" in list(source.report.assets_schema_failed), (
        "Asset name should be tracked in assets_schema_failed even on parse error"
    )
    warning_texts = [
        f"{w.title} {w.message} {' '.join(w.context)}" for w in source.report.warnings
    ]
    assert any("BAD" in t for t in warning_texts), (
        f"Expected a warning mentioning BAD asset, got: {warning_texts}"
    )


def test_edmx_404_skips_quietly_without_warning(requests_mock):
    """A 404 from EDMX is benign (asset not OData-exposed): no 'EDMX schema fetch
    failed' warning and not tracked in assets_schema_failed."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-edmx-404")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "GONE",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/GONE/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/GONE/$metadata",
        status_code=404,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    assert "GONE" not in list(source.report.assets_schema_failed), (
        "A benign 404 must not be tracked as a schema failure"
    )
    titles = [w.title or "" for w in source.report.warnings]
    assert "EDMX schema fetch failed" not in titles, (
        f"A benign 404 must not emit an EDMX-schema-fetch warning; got: {titles}"
    )


def test_edmx_403_not_double_warned_by_parse_schema(requests_mock):
    """A 403 is already warned by the client, so _parse_schema must not double-warn
    it, though the asset is still tracked in assets_schema_failed."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-edmx-403")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DENIED",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/DENIED/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/DENIED/$metadata",
        status_code=403,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    assert "DENIED" in list(source.report.assets_schema_failed)
    titles = [w.title or "" for w in source.report.warnings]
    assert "EDMX schema fetch failed" not in titles, (
        f"A 403 must not be double-warned by _parse_schema; got: {titles}"
    )
    assert any("forbidden" in t.lower() for t in titles), (
        f"Expected the client's 403/forbidden warning to be present; got: {titles}"
    )


def test_edmx_network_error_emits_fetch_failed_warning(requests_mock):
    """A genuine network error (RequestException) must still surface the
    'EDMX schema fetch failed' warning and track the asset."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-edmx-error")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "FLAKY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/FLAKY/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/FLAKY/$metadata",
        exc=requests.exceptions.ConnectionError,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    assert "FLAKY" in list(source.report.assets_schema_failed)
    titles = [w.title or "" for w in source.report.warnings]
    assert "EDMX schema fetch failed" in titles, (
        f"A genuine fetch error must emit the EDMX-schema-fetch warning; got: {titles}"
    )


def test_edmx_with_no_entity_type_emits_warning(requests_mock):
    """When EDMX has no EntityType element, the source should warn and skip the schema."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-no-entitytype")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "EMPTY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/EMPTY/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    # Server returns 200 with valid XML but no EntityType
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/EMPTY/$metadata",
        text='<?xml version="1.0"?>'
        '<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx" '
        'xmlns="http://docs.oasis-open.org/odata/ns/edm" Version="4.0">'
        '<edmx:DataServices><Schema Namespace="ns"/></edmx:DataServices>'
        "</edmx:Edmx>",
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    assert "EMPTY" in list(source.report.assets_schema_failed)
    warning_texts = [
        f"{w.title} {w.message} {' '.join(w.context)}" for w in source.report.warnings
    ]
    assert any("EMPTY" in t for t in warning_texts)


def test_subtype_is_analytical_model_when_supportsanalyticalqueries(requests_mock):
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-subtype")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "AM",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": True,
                    "hasParameters": False,
                },
                {
                    "name": "VIEW1",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                },
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    subtypes_per_urn: Dict[str, List[str]] = {}
    for wu in workunits:
        if aspect_of(wu).__class__.__name__ == "SubTypesClass":
            subtypes_per_urn.setdefault(entity_urn_of(wu), []).extend(
                aspect_as(wu, SubTypesClass).typeNames
            )

    am_urn = next(u for u in subtypes_per_urn if "s1.am" in u)
    view_urn = next(u for u in subtypes_per_urn if "s1.view1" in u)
    assert "Analytic Model" in subtypes_per_urn[am_urn]
    assert "View" in subtypes_per_urn[view_urn]


def test_analytic_model_csn_200_but_unparseable_is_reported(requests_mock):
    """A 200 whose CSN definitions map has no entry for the asset must be recorded
    in assets_csn_unparseable with a warning, not emitted as a silent stub."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-csn-unparseable")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "AM",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": True,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    # 200 OK, but the definitions map is for a different object than "AM".
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/analyticmodels/AM",
        json={"definitions": {"SOMETHING_ELSE": {"kind": "entity"}}},
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    assert "S1.AM" in list(source.report.assets_csn_unparseable)
    assert any(w.title == "Unparseable asset CSN" for w in source.report.warnings)
    # The dataset is still emitted (a stub), just without CSN schema/lineage.
    assert any(
        aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass" for wu in workunits
    )


def test_analytic_model_csn_200_non_dict_definitions_does_not_crash(requests_mock):
    """A 200 whose ``definitions`` is null/non-dict must route to the unparseable
    path, not raise AttributeError."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-csn-nondict-defs")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "AM",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": True,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/analyticmodels/AM",
        json={"definitions": None},
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())  # must not raise AttributeError

    assert "S1.AM" in list(source.report.assets_csn_unparseable)


def test_get_resolver_softens_transport_error_but_propagates_auth(monkeypatch):
    """_get_resolver softens a transport error to a warning + empty resolver, but
    lets a credentials-rejected ValueError propagate so a total auth outage aborts
    rather than silently resolving every asset to unknown_connection."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )

    transport_source = SapDatasphereSource(PipelineContext(run_id="t-transport"), cfg)

    def _raise_transport(space: str) -> None:
        raise requests.ConnectionError("network down")

    monkeypatch.setattr(transport_source._client, "list_connections", _raise_transport)
    resolver = transport_source._get_resolver("S1")  # must NOT raise
    assert resolver is not None
    assert any(
        "connections" in f"{w.title} {w.message}".lower()
        for w in transport_source.report.warnings
    )

    auth_source = SapDatasphereSource(PipelineContext(run_id="t-auth"), cfg)

    def _raise_auth(space: str) -> None:
        raise ValueError("the credentials appear invalid")

    monkeypatch.setattr(auth_source._client, "list_connections", _raise_auth)
    with pytest.raises(ValueError):
        auth_source._get_resolver("S1")


def test_business_layer_failure_degrades_to_no_lineage_not_dropped(
    requests_mock, monkeypatch
):
    """If _apply_business_layer raises, the analytic-model dataset must still be
    emitted (with pre-business-layer lineage) and a degradation warning recorded,
    not dropped by the per-asset isolation handler."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-bl-degrade")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "AM",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": True,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)

    def _boom(*args, **kwargs):
        raise ValueError("simulated star-schema lineage assembly failure")

    monkeypatch.setattr(source, "_apply_business_layer", _boom)

    workunits = list(source.get_workunits())

    # A subtype workunit is sufficient evidence the dataset was not dropped.
    am_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SubTypesClass"
        and "s1.am" in (entity_urn_of(wu) or "")
    }
    assert am_urns, "Analytic-model dataset was dropped instead of degrading"

    titles = [w.title or "" for w in source.report.warnings]
    assert any("business layer" in (t or "").lower() for t in titles), (
        f"Expected a business-layer degradation warning; got: {titles}"
    )
    # It must NOT have been routed through the drop-the-whole-asset handler.
    assert not any(t == "Failed to emit Datasphere asset" for t in titles), (
        f"Asset was dropped by per-asset isolation; got titles: {titles}"
    )


def test_managed_asset_urn_uses_sap_datasphere_platform_by_default(requests_mock):
    """A local/managed asset (no @remote.source) emits under sap-datasphere —
    managed assets belong to the Datasphere tenant identity, not the underlying
    HANA storage."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-managed-urn")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert len(dataset_urns) >= 1
    for urn in dataset_urns:
        assert "urn:li:dataPlatform:sap-datasphere" in urn, (
            f"Expected sap-datasphere platform URN, got: {urn}"
        )
    sample = next(iter(dataset_urns))
    assert "s1.dim_day" in sample


def test_managed_asset_respects_platform_instance_override(requests_mock):
    """Managed assets inherit the top-level platform_instance; the synthetic
    ``_managed`` key only honors ``enabled`` (its platform/platform_instance are
    ignored)."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "platform_instance": "prod_datasphere_tenant",
        }
    )
    ctx = PipelineContext(run_id="test-managed-instance")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert any("prod_datasphere_tenant" in urn for urn in dataset_urns), (
        f"Expected platform_instance prod_datasphere_tenant in URNs, got: {dataset_urns}"
    )


def test_managed_disabled_skips_assets(requests_mock):
    """Setting enabled=False on _managed should skip all managed datasets."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "connection_to_platform_map": {
                "_managed": {"platform": "hana", "enabled": False},
            },
        }
    )
    ctx = PipelineContext(run_id="test-managed-disabled")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert dataset_urns == set(), (
        f"Expected no datasets when _managed.enabled=False, got: {dataset_urns}"
    )
    assert len(list(source.report.assets_skipped_disabled)) >= 1


def test_space_container_data_platform_instance_aspect_uses_sap_datasphere(
    requests_mock,
):
    """Containers (Spaces) are Datasphere-only abstractions and stay under the
    sap-datasphere platform even after the storage-platform refactor."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
        }
    )
    ctx = PipelineContext(run_id="test-space-platform")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dpi_urns = []
    for wu in workunits:
        if (
            aspect_of(wu).__class__.__name__ == "DataPlatformInstanceClass"
            and "urn:li:container:" in entity_urn_of(wu)
        ):
            platform_urn = aspect_as(wu, DataPlatformInstanceClass).platform
            dpi_urns.append(platform_urn)

    assert any("urn:li:dataPlatform:sap-datasphere" in p for p in dpi_urns), (
        f"Expected container's dataPlatformInstance.platform to reference "
        f"sap-datasphere, got: {dpi_urns}"
    )


def test_table_lineage_emitted_from_csn_query_from_ref(requests_mock):
    """When include_lineage=True, a view's CSN query.SELECT.from.ref becomes an
    UpstreamLineage MCP under the resolved platform."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_lineage": True,
        }
    )
    ctx = PipelineContext(run_id="test-csn-lineage")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "VIEW_X",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/VIEW_X",
        json={
            "definitions": {
                "VIEW_X": {
                    "kind": "entity",
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["TABLE_Y"], "as": "Y"},
                            "columns": [{"ref": ["COL1"]}],
                        }
                    },
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    lineage_wus = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(lineage_wus) >= 1, (
        f"Expected at least one UpstreamLineageClass aspect; got aspects: "
        f"{[aspect_of(wu).__class__.__name__ for wu in workunits]}"
    )
    upstreams = aspect_as(lineage_wus[0], UpstreamLineageClass).upstreams
    upstream_urns = [u.dataset for u in upstreams]
    assert any("sap-datasphere" in u and "s1.table_y" in u for u in upstream_urns), (
        f"Expected upstream URN pointing at sap-datasphere:S1.TABLE_Y, got: {upstream_urns}"
    )


def test_association_lineage_emitted_from_csn_elements(requests_mock):
    """A view referencing another entity via a CDS association (not a SELECT FROM)
    surfaces the association target as an upstream edge, with a fine-grained edge
    for the projected association field."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_lineage": True,
        }
    )
    ctx = PipelineContext(run_id="test-assoc-lineage")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "SALES_V",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/SALES_V",
        json={
            "definitions": {
                "SALES_V": {
                    "kind": "entity",
                    "elements": {
                        "AMOUNT": {"type": "cds.Decimal"},
                        "_CUST": {"type": "cds.Association", "target": "CUSTOMERS"},
                    },
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["SALES"], "as": "SALES"},
                            "columns": [
                                {"ref": ["AMOUNT"]},
                                {"ref": ["_CUST", "NAME"], "as": "CUSTOMER_NAME"},
                            ],
                        }
                    },
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    lineage_wus = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(lineage_wus) >= 1
    lineage = aspect_as(lineage_wus[0], UpstreamLineageClass)
    upstream_urns = [u.dataset for u in lineage.upstreams]
    # The association target is a table-level upstream alongside the FROM source.
    assert any("s1.customers" in u for u in upstream_urns), (
        f"Expected association target upstream sap-datasphere:S1.CUSTOMERS, "
        f"got: {upstream_urns}"
    )
    assert lineage.fineGrainedLineages
    assert any(
        any(
            "s1.customers" in up and "name" in up.lower()
            for up in (fgl.upstreams or [])
        )
        for fgl in lineage.fineGrainedLineages
    ), "Expected fine-grained edge from CUSTOMERS.NAME"
    assert source.report.association_upstreams_emitted >= 1


def test_lineage_not_fetched_when_include_lineage_false(requests_mock):
    """EDMX-backed assets skip CSN when lineage and view definitions are off."""
    fixture_xml = (
        Path(__file__).parent / "fixtures" / "sap_datasphere_dimension_day.xml"
    ).read_text()
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_view_definitions": False,
        }
    )
    ctx = PipelineContext(run_id="test-no-csn")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "VIEW_X",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": (
                        "https://myco.eu10.hcs.cloud.sap/edmx/VIEW_X/$metadata"
                    ),
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/VIEW_X/$metadata",
        text=fixture_xml,
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    csn_calls = [
        h
        for h in requests_mock.request_history
        if "/dwaas-core/api/v1/spaces/" in h.url
        and ("/views/" in h.url or "/analyticmodels/" in h.url)
    ]
    assert len(csn_calls) == 0, (
        f"CSN should NOT be fetched when include_lineage=False for an "
        f"EDMX-backed catalog asset; got {len(csn_calls)} per-object-type "
        f"calls: {[h.url for h in csn_calls]}"
    )


def test_unknown_connection_typeid_counts_as_assets_skipped_unknown_typeid(
    requests_mock,
):
    """Assets routed to an unknown-typeId connection land in
    assets_skipped_unknown_typeid, not lumped into assets_filtered."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_lineage": True,
        }
    )
    ctx = PipelineContext(run_id="test-unknown-typeid")

    # A connection with a typeId we don't have a built-in default for (SNOWFLAKE).
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[{"name": "SF_PROD", "typeId": "SNOWFLAKE"}],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "FED_TABLE",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    # CSN routes this asset to the unknown SF_PROD connection
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/FED_TABLE",
        json={
            "definitions": {
                "FED_TABLE": {
                    "kind": "entity",
                    "@remote.source": "SF_PROD",
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert dataset_urns == set(), (
        f"Expected no dataset URNs for unknown-typeId asset; got: {dataset_urns}"
    )
    # assets_filtered must NOT increment for this — the dedicated counter does.
    assert source.report.assets_skipped_unknown_typeid is not None
    skipped = list(source.report.assets_skipped_unknown_typeid)
    assert any("FED_TABLE" in s or "SF_PROD" in s for s in skipped), (
        f"Expected FED_TABLE in assets_skipped_unknown_typeid, got: {skipped}"
    )


def test_keyerror_in_asset_record_does_not_crash_ingestion(requests_mock):
    """A malformed asset record (missing 'name') must not abort the space — other
    assets still ingest."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-keyerror")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    # First asset is malformed (no 'name' key); second is valid.
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    # missing "name" key — _emit_asset guards this instead of
                    # raising KeyError
                    "label": "Malformed",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                },
                {
                    "name": "GOOD_ASSET",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                },
            ]
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())  # must NOT raise

    # GOOD_ASSET should still be emitted despite the prior malformed record
    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert any("good_asset" in urn for urn in dataset_urns), (
        f"Expected GOOD_ASSET to still ingest after malformed record; got: {dataset_urns}"
    )
    # A specific malformed-record warning, not the generic isolation catch-all.
    warning_titles = [w.title or "" for w in source.report.warnings]
    assert any("malformed Datasphere asset record" in t for t in warning_titles), (
        f"Expected a specific malformed-asset-record warning; got: {warning_titles}"
    )


def test_keyerror_in_space_record_does_not_crash_ingestion(requests_mock):
    """A malformed space record (missing 'name') must not abort the run — other
    spaces still process."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-space-keyerror")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/GOOD_SPACE/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={
            "value": [
                {"label": "Malformed Space"},  # missing 'name'
                {"name": "GOOD_SPACE", "label": "Good Space"},
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('GOOD_SPACE')/assets",
        json={"value": []},
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())  # must NOT raise

    container_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if "urn:li:container:" in entity_urn_of(wu)
    }
    # GOOD_SPACE container should still be emitted
    assert len(container_urns) >= 1, (
        f"Expected GOOD_SPACE container despite malformed sibling; got: {container_urns}"
    )


def test_lowercase_urn_lowercases_emitted_dataset_name(requests_mock):
    """The dataset name portion of the URN is lowercased by default, including for
    federated assets routed through an external connection (e.g. Snowflake)."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_lineage": True,
            "connection_to_platform_map": {
                "SNOWFLAKE_PROD": {
                    "platform": "snowflake",
                    "platform_instance": "acct_xyz",
                    "convert_urns_to_lowercase": True,
                },
            },
        }
    )
    ctx = PipelineContext(run_id="test-lowercase")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[{"name": "SNOWFLAKE_PROD", "typeId": "SNOWFLAKE"}],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    # CSN routes the view through SNOWFLAKE_PROD via @remote.source
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/DIM_DAY",
        json={
            "definitions": {
                "DIM_DAY": {
                    "kind": "entity",
                    "@remote.source": "SNOWFLAKE_PROD",
                    "@DataWarehouse.external.schema": "PUBLIC",
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert len(dataset_urns) >= 1
    for urn in dataset_urns:
        # URN shape: urn:li:dataset:(urn:li:dataPlatform:snowflake,<instance>.<name>,<env>)
        assert "s1.dim_day" in urn, (
            f"Expected lowercased dataset name 's1.dim_day' in URN, got: {urn}"
        )
        assert "DIM_DAY" not in urn, (
            f"Expected uppercase 'DIM_DAY' NOT to appear; got: {urn}"
        )


def test_federated_asset_routes_to_remote_source_platform(requests_mock):
    """With @remote.source pointing at a configured external connection, the
    dataset URN is under the federated storage platform (e.g. Snowflake), not
    sap-datasphere."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_lineage": True,
            "platform_type_defaults": {
                "SNOWFLAKE": {
                    "platform": "snowflake",
                    "convert_urns_to_lowercase": True,
                },
            },
        }
    )
    ctx = PipelineContext(run_id="test-federated")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[{"name": "SNOWFLAKE_PROD", "typeId": "SNOWFLAKE"}],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "FED_CUSTOMERS",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/FED_CUSTOMERS",
        json={
            "definitions": {
                "FED_CUSTOMERS": {
                    "kind": "entity",
                    "@remote.source": "SNOWFLAKE_PROD",
                    "@DataWarehouse.external.schema": "PUBLIC",
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert len(dataset_urns) >= 1, (
        f"Expected at least one dataset URN; got none. Workunits: "
        f"{[type(aspect_of(wu)).__name__ for wu in workunits]}"
    )
    for urn in dataset_urns:
        assert "urn:li:dataPlatform:snowflake" in urn, (
            f"Expected snowflake platform URN for federated asset; got: {urn}"
        )
        assert "urn:li:dataPlatform:sap-datasphere" not in urn, (
            f"Federated asset should NOT be under sap-datasphere; got: {urn}"
        )
        assert "urn:li:dataPlatform:hana" not in urn, (
            f"Federated asset should NOT be under hana; got: {urn}"
        )
        assert "s1.fed_customers" in urn, (
            f"Expected lowercased 's1.fed_customers' in URN, got: {urn}"
        )


def test_federated_remote_table_still_emits_on_storage_platform(requests_mock):
    """Routing managed assets to sap-datasphere must not break federated routing:
    a view federating via @remote.source to a configured Snowflake connection
    emits under snowflake, not sap-datasphere."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_lineage": True,
            "platform_instance": "datasphere_tenant",
            "connection_to_platform_map": {
                "SNOWFLAKE_PROD": {
                    "platform": "snowflake",
                    "platform_instance": "snow_acct",
                },
            },
        }
    )
    ctx = PipelineContext(run_id="test-federated-storage-platform")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[{"name": "SNOWFLAKE_PROD", "typeId": "SNOWFLAKE"}],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "FED_SNOWFLAKE_CUST",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/FED_SNOWFLAKE_CUST",
        json={
            "definitions": {
                "FED_SNOWFLAKE_CUST": {
                    "kind": "entity",
                    "@remote.source": "SNOWFLAKE_PROD",
                    "@DataWarehouse.external.schema": "PUBLIC",
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if "urn:li:dataset:" in (entity_urn_of(wu) or "")
    }
    assert len(dataset_urns) >= 1, (
        f"Expected at least one dataset URN; got none. Workunits: "
        f"{[type(aspect_of(wu)).__name__ for wu in workunits]}"
    )
    fed_urns = [u for u in dataset_urns if "fed_snowflake_cust" in u]
    assert fed_urns, f"Expected dataset URN for FED_SNOWFLAKE_CUST; got: {dataset_urns}"
    for urn in fed_urns:
        assert "urn:li:dataPlatform:snowflake" in urn, (
            f"Federated asset must be emitted on snowflake; got: {urn}"
        )
        assert "urn:li:dataPlatform:sap-datasphere" not in urn, (
            f"Federated asset must NOT be on sap-datasphere; got: {urn}"
        )
        assert "snow_acct" in urn, (
            f"Federated asset must use the federated connection's "
            f"platform_instance 'snow_acct'; got: {urn}"
        )


def test_remote_table_emits_one_to_one_column_lineage_with_case_preserved():
    """A federated Remote Table mirrors its source 1:1, emitting a table-level
    COPY edge and per-field FineGrainedLineage. With convert_urns_to_lowercase=false
    (BigQuery) both the dataset and upstream column names keep case so they stitch
    to the native connector's URNs."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "connection_to_platform_map": {
                "BQ": {"platform": "bigquery", "convert_urns_to_lowercase": False},
            },
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="rt-cll"), cfg)
    resolver = PlatformMappingResolver(
        cfg,
        connections_by_name={"BQ": {"name": "BQ", "typeId": "BIGQUERY"}},
        report=source.report,
    )
    # \x7f is SAP's remote-entity path delimiter (REMOTE_ENTITY_DELIMITER).
    definition = {
        "kind": "entity",
        "@DataWarehouse.remote.connection": "BQ",
        "@DataWarehouse.remote.entity": "proj\x7fdataset\x7fMyTable",
        "elements": {
            "Id": {"type": "cds.String"},
            "MixedCol": {"type": "cds.String"},
        },
    }
    schema_fields = source._remote_table_schema("S1", "RT_MYTABLE", definition)
    assert schema_fields is not None
    downstream_urn = make_dataset_urn_with_platform_instance(
        platform="sap-datasphere",
        name="s1.rt_mytable",
        platform_instance=None,
        env="PROD",
    )

    aspect = source._remote_table_upstream(
        "S1", "RT_MYTABLE", definition, resolver, schema_fields, downstream_urn
    )
    assert aspect is not None

    # Table-level COPY edge to BigQuery, case preserved.
    upstream_urn = make_dataset_urn_with_platform_instance(
        platform="bigquery",
        name="proj.dataset.MyTable",
        platform_instance=None,
        env="PROD",
    )
    assert [u.dataset for u in aspect.upstreams] == [upstream_urn]

    # 1:1 column lineage, upstream column case preserved (BigQuery), one per field.
    fgl = aspect.fineGrainedLineages or []
    edges = {(tuple(f.upstreams or []), tuple(f.downstreams or [])) for f in fgl}
    assert edges == {
        (
            (make_schema_field_urn(upstream_urn, "Id"),),
            (make_schema_field_urn(downstream_urn, "Id"),),
        ),
        (
            (make_schema_field_urn(upstream_urn, "MixedCol"),),
            (make_schema_field_urn(downstream_urn, "MixedCol"),),
        ),
    }


_EDMX_WITH_UNKNOWN_TYPE = """<?xml version="1.0" encoding="UTF-8"?>
<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx"
            xmlns="http://docs.oasis-open.org/odata/ns/edm" Version="4.0">
  <edmx:DataServices>
    <Schema Namespace="ns">
      <EntityType Name="WEIRD">
        <Key><PropertyRef Name="K"/></Key>
        <Property Name="K" Type="Edm.String" Nullable="false"/>
        <Property Name="BLOB_COL" Type="Edm.Stream"/>
      </EntityType>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""


def test_unknown_edm_type_surfaces_to_report(requests_mock):
    """An unknown Edm.* type still emits the dataset (NullType for that column)
    plus a report entry and warning so operators can spot assets needing type-map
    extensions."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-unknown-edm-type")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "WEIRD",
                    "label": "Weird Asset",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/WEIRD/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/WEIRD/$metadata",
        text=_EDMX_WITH_UNKNOWN_TYPE,
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    # Dataset is still emitted despite the unknown EDMX type.
    assert any("weird" in u for u in dataset_urns), (
        f"Expected WEIRD dataset to be emitted; got: {dataset_urns}"
    )

    warning_titles = [w.title or "" for w in source.report.warnings]
    assert any("Unknown EDMX field type" in t for t in warning_titles), (
        f"Expected an 'Unknown EDMX field type(s)' warning; got: {warning_titles}"
    )
    assert "S1.WEIRD" in list(source.report.assets_with_unknown_edm_types)


def test_lineage_extraction_failure_emits_dataset_without_upstream(
    requests_mock, monkeypatch
):
    """When ``extract_upstream_refs`` raises, the dataset must still be emitted
    (without upstreamLineage) and the report must surface a structured warning."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_lineage": True,
        }
    )
    ctx = PipelineContext(run_id="test-lineage-failure")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/dwaas-core/api/v1/spaces/S1/views/DIM_DAY",
        json={
            "definitions": {
                "DIM_DAY": {
                    "kind": "entity",
                    "query": {"SELECT": {"from": {"ref": ["UPSTREAM_TABLE"]}}},
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)

    def _boom(_csn_def):
        raise RuntimeError("simulated CSN walk failure")

    monkeypatch.setattr(source._lineage_extractor, "extract_upstream_refs", _boom)

    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert any("dim_day" in u for u in dataset_urns), (
        f"Dataset should still be emitted even when lineage extraction fails; "
        f"got: {dataset_urns}"
    )

    upstream_lineage_workunits = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert upstream_lineage_workunits == [], (
        "No UpstreamLineageClass should be emitted when the extractor raises"
    )

    warning_titles = [w.title or "" for w in source.report.warnings]
    assert any("Failed to extract CSN lineage" in t for t in warning_titles), (
        f"Expected lineage failure warning; got: {warning_titles}"
    )


# --- FIX 1: max_workers_assets ---------------------------------------------


def _make_multi_asset_mocks(requests_mock: rm.Mocker, n_assets: int) -> None:
    """Wire up requests_mock for a single space ``S1`` with ``n_assets`` distinct
    assets, each with no metadata URL (so no EDMX fetch needed)."""
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": f"ASSET_{i:03d}",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
                for i in range(n_assets)
            ]
        },
    )


def test_max_workers_assets_serial_path_unchanged(requests_mock):
    """With ``max_workers_assets=1`` the serial loop should emit the same URNs as
    the existing (pre-threading) tests do."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "max_workers_assets": 1,
        }
    )
    ctx = PipelineContext(run_id="test-serial")
    _make_multi_asset_mocks(requests_mock, n_assets=5)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert len(dataset_urns) == 5
    for i in range(5):
        assert any(f"s1.asset_{i:03d}" in u for u in dataset_urns), (
            f"Expected ASSET_{i:03d} URN; got: {dataset_urns}"
        )


def test_max_workers_assets_parallel_path_emits_same_workunits(requests_mock):
    """With ``max_workers_assets=4`` the set of emitted URNs must match the
    serial path; ordering may differ."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "max_workers_assets": 4,
        }
    )
    ctx = PipelineContext(run_id="test-parallel")
    _make_multi_asset_mocks(requests_mock, n_assets=12)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert len(dataset_urns) == 12
    for i in range(12):
        assert any(f"s1.asset_{i:03d}" in u for u in dataset_urns), (
            f"Expected ASSET_{i:03d} URN; got: {dataset_urns}"
        )


# --- asset_batch_size chunking ---------------------------------------------


def test_chunked_helper_exact_and_remainder_sizes():
    """``_chunked`` lazily yields lists of up to ``size`` items, including a
    trailing partial chunk."""

    # `_chunked` is element-type agnostic; integers exercise the chunk boundaries
    # most readably even though the source signature annotates Iterable[Dict].
    def chunk(items: Iterable[object], size: int) -> List[List[object]]:
        return cast(
            List[List[object]], list(_chunked(cast(Iterable[Dict], items), size))
        )

    # Remainder: final chunk shorter than `size` (classic off-by-one).
    assert chunk([1, 2, 3, 4, 5], 2) == [[1, 2], [3, 4], [5]]
    assert chunk([1, 2, 3, 4, 5, 6, 7], 3) == [[1, 2, 3], [4, 5, 6], [7]]
    assert chunk([1, 2, 3, 4], 2) == [[1, 2], [3, 4]]
    assert chunk([1], 5) == [[1]]
    assert chunk([], 3) == []
    # Works on an exhaustible iterator (generator), not just a list.
    assert chunk((x for x in range(5)), 2) == [[0, 1], [2, 3], [4]]


def test_asset_batching_emits_all_assets(requests_mock):
    """With ``asset_batch_size`` smaller than the number of assets in a space,
    every asset must still be emitted exactly once (chunking must not drop or
    duplicate)."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "max_workers_assets": 4,
            "asset_batch_size": 2,
        }
    )
    ctx = PipelineContext(run_id="test-batch-all")
    _make_multi_asset_mocks(requests_mock, n_assets=5)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert len(dataset_urns) == 5
    for i in range(5):
        assert any(f"s1.asset_{i:03d}" in u for u in dataset_urns), (
            f"Expected ASSET_{i:03d} URN; got: {dataset_urns}"
        )


def test_asset_batching_processes_in_chunks(requests_mock, monkeypatch):
    """``ThreadedIteratorExecutor.process`` must be invoked ``ceil(n/batch)``
    times — proving the asset stream is fed to the executor in bounded chunks
    rather than all at once (5 assets, batch_size=2 -> 3 invocations)."""

    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "max_workers_assets": 4,
            "asset_batch_size": 2,
        }
    )
    ctx = PipelineContext(run_id="test-batch-chunks")
    _make_multi_asset_mocks(requests_mock, n_assets=5)

    real_process = source_module.ThreadedIteratorExecutor.process
    call_args_list = []

    def _spy_process(*, worker_func, args_list, max_workers):
        # Materialize args_list so we can both count the chunk and forward it.
        chunk = list(args_list)
        call_args_list.append(chunk)
        yield from real_process(
            worker_func=worker_func,
            args_list=iter(chunk),
            max_workers=max_workers,
        )

    monkeypatch.setattr(
        source_module.ThreadedIteratorExecutor, "process", staticmethod(_spy_process)
    )

    source = SapDatasphereSource(ctx, cfg)
    list(source.get_workunits())

    # ceil(5 / 2) == 3 invocations, with chunk sizes 2, 2, 1.
    assert len(call_args_list) == 3, (
        f"Expected 3 executor invocations for 5 assets at batch_size=2; "
        f"got {len(call_args_list)} (sizes {[len(c) for c in call_args_list]})"
    )
    assert sorted(len(c) for c in call_args_list) == [1, 2, 2]


# --- FIX 3: TestableSource.test_connection ---------------------------------


def test_test_connection_succeeds_with_valid_credentials(requests_mock):
    """When credentials work and spaces endpoint returns 200, both
    ``basic_connectivity`` and the CONTAINERS capability should be capable."""

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )

    report = SapDatasphereSource.test_connection(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )

    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is True
    assert report.capability_report is not None
    containers_cap = report.capability_report.get(SourceCapability.CONTAINERS)
    assert containers_cap is not None and containers_cap.capable is True


def test_test_connection_fails_on_auth_error(requests_mock):
    """When XSUAA returns 401 to the token endpoint, ``basic_connectivity``
    must surface ``capable=False`` with an auth-related ``failure_reason``."""
    requests_mock.post(
        "https://myco.authentication.eu10.hana.ondemand.com/oauth/token",
        status_code=401,
        json={"error": "unauthorized"},
    )

    report = SapDatasphereSource.test_connection(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "client_id": "cid",
            "client_secret": "csec",
            "xsuaa_url": "https://myco.authentication.eu10.hana.ondemand.com",
        }
    )

    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is False
    assert report.basic_connectivity.failure_reason is not None
    assert "auth" in report.basic_connectivity.failure_reason.lower()


# --- FIX 4: scaling-ceiling warning ----------------------------------------


def test_scale_warning_emitted_above_threshold(requests_mock):
    """Crossing the 50K-emitted-datasets threshold with stateful_ingestion
    enabled should fire a single ``Approaching stateful-ingestion scaling
    ceiling`` warning."""
    # Construct with stateful disabled (so we don't need a real state provider),
    # then flip the flag on the loaded config to satisfy the warning condition.
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "stateful_ingestion": {"enabled": False},
        }
    )
    ctx = PipelineContext(run_id="test-scale-warning")
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": []},
    )

    source = SapDatasphereSource(ctx, cfg)
    # Flip the flag now that the source is initialized — _check_scale_warning
    # reads it dynamically.
    assert source.config.stateful_ingestion is not None
    source.config.stateful_ingestion.enabled = True

    source._datasets_emitted = 49999
    source._check_scale_warning()
    titles_before = [w.title or "" for w in source.report.warnings]
    assert not any("scaling ceiling" in t for t in titles_before), (
        f"Premature warning: {titles_before}"
    )

    source._datasets_emitted = 50000
    source._check_scale_warning()
    source._datasets_emitted = 50001
    source._check_scale_warning()  # idempotent — should NOT emit a second time.

    titles_after = [w.title or "" for w in source.report.warnings]
    scale_titles = [t for t in titles_after if "scaling ceiling" in t]
    assert len(scale_titles) == 1, (
        f"Expected exactly one scaling-ceiling warning, got: {scale_titles}"
    )


def test_scale_warning_not_emitted_when_stateful_ingestion_disabled(requests_mock):
    """If stateful_ingestion isn't enabled the warning must not fire — operators
    using non-stateful ingestion don't hit the checkpoint payload ceiling."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-scale-no-stateful")
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": []},
    )

    source = SapDatasphereSource(ctx, cfg)
    source._datasets_emitted = 100_000
    source._check_scale_warning()

    titles = [w.title or "" for w in source.report.warnings]
    assert not any("scaling ceiling" in t for t in titles), (
        f"Warning should not fire without stateful_ingestion enabled: {titles}"
    )


def test_column_pattern_filters_columns_and_increments_report(requests_mock):
    """A column matching column_pattern.deny must NOT appear in SchemaFieldClass
    output and report.columns_filtered must increment by the dropped count."""
    fixture_xml = (
        Path(__file__).parent / "fixtures" / "sap_datasphere_dimension_day.xml"
    ).read_text()

    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "column_pattern": {"deny": ["^DATE_SQL$"]},
        }
    )
    ctx = PipelineContext(run_id="test-column-pattern")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/DIM_DAY/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/DIM_DAY/$metadata",
        text=fixture_xml,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    schema_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SchemaMetadataClass"
    )
    field_names = {
        f.fieldPath for f in aspect_as(schema_wu, SchemaMetadataClass).fields
    }
    assert "DATE_SQL" not in field_names, (
        f"DATE_SQL should be filtered by column_pattern deny; got: {field_names}"
    )
    assert source.report.columns_filtered == 1, (
        f"Expected exactly 1 filtered column; got: {source.report.columns_filtered}"
    )


def test_s3_builtin_default_without_instance_warns_once(requests_mock):
    """When multiple assets route through the built-in S3 default with no
    platform_instance, the warning must fire exactly once per platform."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
        }
    )
    ctx = PipelineContext(run_id="test-builtin-warning")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": f"ASSET_{i}",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
                for i in range(3)
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[
            {"name": "MY_S3_CONN", "typeId": "S3"},
        ],
    )

    source = SapDatasphereSource(ctx, cfg)
    # include_lineage=False here, so assets go to the _managed path; call the
    # warning helper directly to exercise the S3 built-in path.
    resolved_s3 = ResolvedPlatform(
        platform="s3",
        platform_instance=None,
        env="PROD",
    )
    for _ in range(5):
        source._maybe_warn_builtin_defaults_missing_instance(resolved_s3)

    s3_warnings = [
        w for w in source.report.warnings if "S3 default mapping" in (w.title or "")
    ]
    assert len(s3_warnings) == 1, (
        f"Expected exactly one S3 built-in defaults warning; got {len(s3_warnings)}: "
        f"{[w.title for w in source.report.warnings]}"
    )


def test_s3_builtin_default_with_instance_does_not_warn():
    """If platform_instance is set on the S3 default, no warning is emitted."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-builtin-warning-suppressed")
    source = SapDatasphereSource(ctx, cfg)

    resolved = ResolvedPlatform(
        platform="s3",
        platform_instance="my_s3_account",
        env="PROD",
    )
    source._maybe_warn_builtin_defaults_missing_instance(resolved)
    titles = [w.title or "" for w in source.report.warnings]
    assert not any("S3" in t for t in titles), (
        f"Expected no S3 warning when platform_instance is set; got: {titles}"
    )


def _mixed_case_space_and_assets(requests_mock: rm.Mocker) -> None:
    """Wire a mixed-case space with a View and Analytic Model. Asset names use
    mixed case so tests can assert URN lowercasing independently of
    display/property case preservation."""
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "MySpace", "label": "My Space"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('MySpace')/assets",
        json={
            "value": [
                {
                    "name": "SAP.TIME.VIEW_DIMENSION_DAY",
                    "label": "Day Dimension",
                    "spaceName": "MySpace",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                },
                {
                    "name": "SAP.TIME.M_TIME_DIMENSION",
                    "label": "Time Model",
                    "spaceName": "MySpace",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": True,
                    "hasParameters": False,
                },
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/MySpace/connections",
        json=[],
    )


def test_datasets_parent_directly_to_space_no_folders(requests_mock):
    """Datasets are parented directly to the Space container; no folder containers
    are emitted."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-2tier")
    _mixed_case_space_and_assets(requests_mock)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    space_container_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SubTypesClass"
        and "urn:li:container:" in (entity_urn_of(wu) or "")
        and "Space" in aspect_as(wu, SubTypesClass).typeNames
    }
    assert len(space_container_urns) == 1, (
        f"Expected exactly 1 Space container; got: {space_container_urns}"
    )

    # NO container may carry the "Folder" subtype.
    folder_subtype_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SubTypesClass"
        and "Folder" in aspect_as(wu, SubTypesClass).typeNames
    }
    assert not folder_subtype_urns, (
        f"Expected no Folder-subtype containers; got: {folder_subtype_urns}"
    )

    dataset_parents = {
        entity_urn_of(wu): aspect_as(wu, ContainerClass).container
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "ContainerClass"
        and "urn:li:dataset:" in (entity_urn_of(wu) or "")
    }
    assert dataset_parents, "Expected ContainerClass aspects on datasets"
    space_urn = next(iter(space_container_urns))
    for dataset_urn, parent in dataset_parents.items():
        assert parent == space_urn, (
            f"Dataset {dataset_urn} parented to {parent}; "
            f"expected the Space container {space_urn}"
        )


def test_urns_lowercased_by_default_display_preserves_case(requests_mock):
    """convert_urns_to_lowercase defaults True. The dataset URN is lowercased,
    but display_name and customProperties keep the original SAP case."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    assert cfg.convert_urns_to_lowercase is True
    ctx = PipelineContext(run_id="test-lower-default")
    _mixed_case_space_and_assets(requests_mock)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
    }
    assert any("sap.time.view_dimension_day" in urn for urn in dataset_urns), (
        f"Expected a lowercased dataset URN name segment; got: {dataset_urns}"
    )
    assert not any("SAP.TIME.VIEW_DIMENSION_DAY" in urn for urn in dataset_urns), (
        f"URN name segments must be lowercased; got: {dataset_urns}"
    )

    # datasetProperties.name (display) must retain original case.
    display_names = {
        aspect_as(wu, DatasetPropertiesClass).name
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass"
    }
    assert "Day Dimension" in display_names, (
        f"Expected display name to retain original case; got: {display_names}"
    )

    # customProperties sap_datasphere_asset must retain original SAP case.
    custom_props = [
        aspect_as(wu, DatasetPropertiesClass).customProperties
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass"
    ]
    asset_props = {
        cp.get("sap_datasphere_asset") for cp in custom_props if cp is not None
    }
    assert "SAP.TIME.VIEW_DIMENSION_DAY" in asset_props, (
        f"Expected customProperties to retain original SAP case; got: {asset_props}"
    )


def test_convert_urns_to_lowercase_false_keeps_case(requests_mock):
    """When explicitly set False, URNs keep original case."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "convert_urns_to_lowercase": False,
        }
    )
    assert cfg.convert_urns_to_lowercase is False
    ctx = PipelineContext(run_id="test-lower-false")
    _mixed_case_space_and_assets(requests_mock)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
    }
    assert any("SAP.TIME.VIEW_DIMENSION_DAY" in urn for urn in dataset_urns), (
        f"Expected original-case dataset URN when lowercasing disabled; got: {dataset_urns}"
    )


def test_two_connection_lowercase_divergence_in_one_run():
    """Two connections in one space resolve with divergent convert_urns_to_lowercase
    (BigQuery preserves case, Snowflake lowercases): the flag is per-platform, not
    global."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "connection_to_platform_map": {
                "BQ": {
                    "platform": "bigquery",
                    "convert_urns_to_lowercase": False,
                    "database": "Proj",
                },
                "SF": {"platform": "snowflake", "convert_urns_to_lowercase": True},
            },
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="two-conn-case"), cfg)
    # Pre-seed the space resolver so no connections API call is made; the explicit
    # per-connection map drives resolve_external.
    source._resolvers["S1"] = PlatformMappingResolver(cfg, {}, report=source.report)

    def _endpoint(connection: str, connection_type: str) -> FlowEndpoint:
        return FlowEndpoint(
            object_name="MixedTable",
            is_local=False,
            connection=connection,
            connection_type=connection_type,
            container="/DataSet",
        )

    bq_urn = source._resolve_flow_endpoint_urn("S1", _endpoint("BQ", "BIGQUERY"))
    sf_urn = source._resolve_flow_endpoint_urn("S1", _endpoint("SF", "SNOWFLAKE"))
    assert bq_urn is not None and sf_urn is not None
    # BigQuery: database + schema + table, all case-preserved.
    assert "urn:li:dataPlatform:bigquery" in bq_urn
    assert "Proj.DataSet.MixedTable" in bq_urn
    # Snowflake in the same run: schema + table, lowercased.
    assert "urn:li:dataPlatform:snowflake" in sf_urn
    assert "dataset.mixedtable" in sf_urn


def test_report_has_column_lineage_unresolved_counter():
    """The report should expose a LossyList for column-lineage refs we couldn't resolve."""
    report = SapDatasphereReport()
    assert isinstance(report.column_lineage_unresolved, LossyList)
    report.column_lineage_unresolved.append("S1.VIEW.col1 -> MISSING_TABLE.x")
    assert len(report.column_lineage_unresolved) == 1


def test_include_lineage_emits_fine_grained_column_lineage(requests_mock):
    """When include_lineage=True and the asset's CSN has structured columns,
    the emitted UpstreamLineageClass aspect MUST include `fineGrainedLineages`
    with one entry per resolvable downstream column."""
    tenant = "https://t.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "MID_VIEW",
                    "label": "MID_VIEW",
                    "metadataUrl": f"{tenant}/edmx/S1/MID_VIEW/$metadata",
                    "supportsAnalyticalQueries": False,
                }
            ]
        },
    )
    requests_mock.get(
        f"{tenant}/edmx/S1/MID_VIEW/$metadata",
        text="""<?xml version="1.0"?>
<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx" Version="4.0">
  <edmx:DataServices>
    <Schema xmlns="http://docs.oasis-open.org/odata/ns/edm" Namespace="S1">
      <EntityType Name="MID_VIEW">
        <Key><PropertyRef Name="ID"/></Key>
        <Property Name="ID" Type="Edm.Int64" Nullable="false"/>
        <Property Name="total" Type="Edm.Decimal" Nullable="true"/>
      </EntityType>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>""",
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/MID_VIEW",
        json={
            "definitions": {
                "MID_VIEW": {
                    "kind": "entity",
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["BASE_TABLE"]},
                            "columns": [
                                {"ref": ["ID"]},
                                {
                                    "func": "SUM",
                                    "args": [{"ref": ["AMOUNT"]}],
                                    "as": "total",
                                },
                            ],
                        }
                    },
                }
            }
        },
    )

    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        include_lineage=True,
        env="PROD",
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    upstream_aspects = [
        a for wu in workunits if isinstance((a := aspect_of(wu)), UpstreamLineageClass)
    ]
    assert len(upstream_aspects) == 1, (
        f"Expected one UpstreamLineageClass aspect, got {len(upstream_aspects)}"
    )
    aspect = upstream_aspects[0]
    assert aspect.fineGrainedLineages, "Missing fineGrainedLineages on UpstreamLineage"
    assert len(aspect.fineGrainedLineages) == 2, (
        f"Expected 2 column pairs (ID, total), got {len(aspect.fineGrainedLineages)}"
    )
    # The "total" pair carries the AGGREGATE transformOperation
    total_pair = [
        fg
        for fg in aspect.fineGrainedLineages
        if any("total" in d for d in (fg.downstreams or []))
    ][0]
    assert total_pair.transformOperation == "AGGREGATE"
    assert total_pair.upstreams is not None
    assert total_pair.downstreams is not None
    assert len(total_pair.upstreams) == 1
    assert "urn:li:dataPlatform:sap-datasphere" in total_pair.upstreams[0]
    assert "urn:li:dataPlatform:sap-datasphere" in total_pair.downstreams[0]
    assert "urn:li:schemaField:" in total_pair.upstreams[0]
    assert ",AMOUNT)" in total_pair.upstreams[0]
    assert ",total)" in total_pair.downstreams[0]


def test_unresolved_column_refs_populate_report_counter(requests_mock):
    """When the CSN walker can't resolve a column ref (e.g. 3-segment ref),
    the source surfaces it via `report.column_lineage_unresolved` so operators
    can debug silent drops rather than being blind to them."""
    tenant = "https://t.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "MID_VIEW",
                    "label": "MID_VIEW",
                    "metadataUrl": f"{tenant}/edmx/S1/MID_VIEW/$metadata",
                    "supportsAnalyticalQueries": False,
                }
            ]
        },
    )
    requests_mock.get(
        f"{tenant}/edmx/S1/MID_VIEW/$metadata",
        text="""<?xml version="1.0"?>
<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx" Version="4.0">
  <edmx:DataServices>
    <Schema xmlns="http://docs.oasis-open.org/odata/ns/edm" Namespace="S1">
      <EntityType Name="MID_VIEW">
        <Key><PropertyRef Name="ID"/></Key>
        <Property Name="ID" Type="Edm.Int64" Nullable="false"/>
      </EntityType>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>""",
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    # CSN with a 3-segment ref — unresolvable by the walker.
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/MID_VIEW",
        json={
            "definitions": {
                "MID_VIEW": {
                    "kind": "entity",
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["BASE_TABLE"]},
                            "columns": [
                                {
                                    "ref": ["DB", "SCHEMA", "TABLE"],
                                    "as": "bad",
                                }
                            ],
                        }
                    },
                }
            }
        },
    )

    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        include_lineage=True,
        env="PROD",
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    list(source.get_workunits())

    assert len(source.report.column_lineage_unresolved) >= 1, (
        f"Expected report.column_lineage_unresolved to record the 3-segment ref; "
        f"got: {list(source.report.column_lineage_unresolved)}"
    )
    # Each entry must include the full downstream dataset URN so the same
    # entry from different runs/spaces/connectors is globally addressable.
    entries = list(source.report.column_lineage_unresolved)
    assert all("urn:li:dataset:" in entry for entry in entries), (
        f"Expected each entry to contain the downstream dataset URN; got: {entries}"
    )


def test_malformed_csn_populates_column_lineage_unresolved_counter(requests_mock):
    """When the per-object-type endpoint returns CSN with a structurally broken
    ``query`` field (string instead of dict), the dataset still emits but the
    ``<malformed>`` marker reaches ``report.column_lineage_unresolved`` so
    operators can distinguish a corrupt CSN from a legitimate base table."""
    tenant = "https://t.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "BROKEN_VIEW",
                    "label": "BROKEN_VIEW",
                    "metadataUrl": f"{tenant}/edmx/S1/BROKEN_VIEW/$metadata",
                    "supportsAnalyticalQueries": False,
                }
            ]
        },
    )
    requests_mock.get(
        f"{tenant}/edmx/S1/BROKEN_VIEW/$metadata",
        text="""<?xml version="1.0"?>
<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx" Version="4.0">
  <edmx:DataServices>
    <Schema xmlns="http://docs.oasis-open.org/odata/ns/edm" Namespace="S1">
      <EntityType Name="BROKEN_VIEW">
        <Key><PropertyRef Name="ID"/></Key>
        <Property Name="ID" Type="Edm.Int64" Nullable="false"/>
      </EntityType>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>""",
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    # CSN with a structurally broken ``query`` field (string, not dict).
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/BROKEN_VIEW",
        json={
            "definitions": {
                "BROKEN_VIEW": {
                    "kind": "entity",
                    "query": "this-is-not-a-dict",
                }
            }
        },
    )

    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        include_lineage=True,
        env="PROD",
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    # The dataset still emits despite the malformed CSN.
    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if entity_urn_of(wu) and "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert any("broken_view" in u for u in dataset_urns), (
        f"Dataset should still emit even when CSN is malformed; got URNs: {dataset_urns}"
    )

    unresolved_entries = list(source.report.column_lineage_unresolved)
    assert any("<malformed>" in entry for entry in unresolved_entries), (
        f"Expected <malformed> marker in column_lineage_unresolved. "
        f"Got: {unresolved_entries}"
    )


def test_lineage_aspect_assembly_failure_emits_dataset_without_lineage(
    requests_mock, monkeypatch
):
    """If non-walker steps in lineage aspect assembly raise (URN construction,
    _build_upstream_lineage, etc.), the dataset must still emit with a warning —
    a single bad asset must not crash the per-asset emit path."""
    tenant = "https://t.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "MID_VIEW",
                    "label": "MID_VIEW",
                    "metadataUrl": None,
                    "supportsAnalyticalQueries": False,
                }
            ]
        },
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/MID_VIEW",
        json={
            "definitions": {
                "MID_VIEW": {
                    "kind": "entity",
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["BASE_TABLE"]},
                            "columns": [{"ref": ["ID"]}],
                        }
                    },
                }
            }
        },
    )

    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        include_lineage=True,
        env="PROD",
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)

    # Make _build_upstream_lineage raise — simulating a non-walker failure
    # (e.g. URN-construction blowing up on a weird platform value).
    def _boom(*args, **kwargs):
        raise RuntimeError("simulated assembly failure")

    monkeypatch.setattr(source, "_build_upstream_lineage", _boom)

    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert any("mid_view" in u for u in dataset_urns), (
        f"Dataset should still be emitted even when assembly fails; got: {dataset_urns}"
    )

    upstream_lineage_workunits = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert upstream_lineage_workunits == [], (
        "No UpstreamLineageClass should be emitted when assembly raises"
    )

    warning_titles = [w.title or "" for w in source.report.warnings]
    assert any("Failed to build lineage aspect" in t for t in warning_titles), (
        f"Expected assembly failure warning; got: {warning_titles}"
    )


def test_csn_fetch_500_emits_dataset_without_lineage_and_warns(requests_mock):
    """A 500 from the CSN endpoint with include_lineage=True still emits the
    dataset (no UpstreamLineage), records assets_csn_fetch_failed, and surfaces a
    warning."""
    tenant = "https://t.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "MID_VIEW",
                    "label": "MID_VIEW",
                    "metadataUrl": None,
                    "supportsAnalyticalQueries": False,
                }
            ]
        },
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/MID_VIEW",
        status_code=500,
        text="internal server error",
    )

    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        include_lineage=True,
        env="PROD",
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert any("mid_view" in u for u in dataset_urns), (
        f"Dataset should still be emitted when CSN fetch fails; got: {dataset_urns}"
    )

    # No CSN means no lineage to extract.
    upstream_lineage_workunits = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert upstream_lineage_workunits == [], (
        "No UpstreamLineageClass should be emitted when CSN fetch returns 500"
    )

    assert "S1.MID_VIEW" in list(source.report.assets_csn_fetch_failed), (
        f"Expected S1.MID_VIEW in assets_csn_fetch_failed; "
        f"got: {list(source.report.assets_csn_fetch_failed)}"
    )

    warning_titles = [w.title or "" for w in source.report.warnings]
    assert any("Failed to fetch object definition" in t for t in warning_titles), (
        f"Expected object-definition fetch warning; got: {warning_titles}"
    )


def test_build_fine_grained_lineages_reports_wildcard_missing_qname_and_unresolved(
    requests_mock: rm.Mocker,
) -> None:
    """Given mixed column-lineage pairs, _build_fine_grained_lineages emits an FGL
    only for the resolvable pair and reports the rest."""

    config = SapDatasphereConfig(
        base_url="https://test.eu10.hcs.cloud.sap",
        token="t",
        env="PROD",
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)

    upstream_urn_by_name = {
        "BASE": "urn:li:dataset:(urn:li:dataPlatform:hana,SCHEMA.BASE,PROD)",
    }

    column_lineage = ColumnLineageContext(
        pairs=[
            # Normal pair — should produce FineGrainedLineage entry
            ColumnLineagePair(
                downstream_col="id",
                upstream_refs=[UpstreamColRef(qname="BASE", col="ID")],
                transform_op="IDENTITY",
            ),
            # Wildcard upstream — should report, no entry
            ColumnLineagePair(
                downstream_col="all_data",
                upstream_refs=[UpstreamColRef(qname="BASE", col="*")],
                transform_op="IDENTITY",
            ),
            # Missing upstream qname — should report, no entry
            ColumnLineagePair(
                downstream_col="orphan",
                upstream_refs=[UpstreamColRef(qname="UNKNOWN_TABLE", col="x")],
                transform_op="IDENTITY",
            ),
            # Walker-unresolved — should report, no entry
            ColumnLineagePair(
                downstream_col="weird",
                upstream_refs=[],
                unresolved_refs=["<some walker diagnostic>"],
            ),
        ],
        downstream_dataset_urn=(
            "urn:li:dataset:(urn:li:dataPlatform:hana,SCHEMA.VIEW,PROD)"
        ),
    )

    fine_grained = source._build_fine_grained_lineages(
        column_lineage, upstream_urn_by_name
    )

    # Only the normal pair survives
    assert len(fine_grained) == 1
    assert fine_grained[0].downstreams is not None
    assert fine_grained[0].downstreams[0].endswith("id)")

    # Three diagnostic entries in the report
    entries = list(source.report.column_lineage_unresolved)
    assert len(entries) == 3, f"Expected 3 entries; got {len(entries)}: {entries}"
    assert any("all_data" in e and "wildcard" in e.lower() for e in entries), entries
    assert any("orphan" in e and "missing upstream" in e.lower() for e in entries), (
        entries
    )
    assert any("weird" in e and "some walker diagnostic" in e for e in entries), entries


def test_include_lineage_does_not_emit_kba_warning():
    """Lineage now uses the supported /dwaas-core/ per-object-type API, so the
    runtime KBA #3517441 disclosure warning must not fire."""
    config = SapDatasphereConfig(
        base_url="https://test.eu10.hcs.cloud.sap",
        token="t",
        env="PROD",
        include_lineage=True,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    assert not any(
        "3517441" in str(w.context or "") or "3517441" in str(w.message or "")
        for w in source.report.warnings
    ), (
        f"include_lineage=True should not emit the KBA warning; "
        f"got warnings: {[(w.title, w.context) for w in source.report.warnings]}"
    )


def test_include_local_tables_emits_dataset_stubs(requests_mock):
    """End-to-end: include_local_tables=True discovers Local Tables via the
    supported /dwaas-core/ endpoint and emits Dataset stubs under a 'Local
    Tables' folder, with managed-asset URNs under the sap-datasphere platform."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},  # No exposed views in this test
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables",
        json=[
            {"technicalName": "SAP.TIME.M_TIME_DIMENSION"},
            {"technicalName": "BASE_FACTS"},
        ],
    )
    # Per-table CSN fetch — column metadata for the schema= aspect on stubs.
    for lt_name in ("SAP.TIME.M_TIME_DIMENSION", "BASE_FACTS"):
        requests_mock.get(
            f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables/{lt_name}",
            json={
                "definitions": {
                    lt_name: {
                        "kind": "entity",
                        "elements": {
                            "COL_A": {"type": "cds.String", "length": 10},
                            "COL_B": {"type": "cds.hana.TINYINT"},
                        },
                    }
                }
            },
        )
    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        env="PROD",
        platform_instance="test_tenant",
        include_local_tables=True,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
    }
    assert any(
        "m_time_dimension" in u and "sap-datasphere" in u for u in dataset_urns
    ), (
        f"Expected sap-datasphere-platform Dataset URN for M_TIME_DIMENSION; got: {dataset_urns}"
    )
    assert any("base_facts" in u and "sap-datasphere" in u for u in dataset_urns), (
        f"Expected sap-datasphere-platform Dataset URN for BASE_FACTS; got: {dataset_urns}"
    )
    assert source.report.local_tables_emitted == 2

    # Local Tables carry schemaMetadata from the per-table CSN fetch, which lets
    # DataHub render column-level lineage between Views and referenced Local Tables.
    schema_aspects = [
        wu.metadata
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
        and getattr(getattr(wu.metadata, "aspect", None), "ASPECT_NAME", None)
        == "schemaMetadata"
    ]
    assert len(schema_aspects) >= 2, (
        f"Expected ≥2 schemaMetadata aspects on local-table stubs; got {len(schema_aspects)}"
    )


def test_local_table_unknown_cds_type_is_reported(requests_mock):
    """A Local Table column whose CDS type isn't in the parser's _TYPE_MAP must
    still emit (as NullType) but be surfaced via the report + a warning, so the
    parser's unknown-type return is actually consumed end-to-end by the source."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables",
        json=[{"technicalName": "WEIRD_TABLE"}],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables/WEIRD_TABLE",
        json={
            "definitions": {
                "WEIRD_TABLE": {
                    "kind": "entity",
                    "elements": {
                        "OK_COL": {"type": "cds.String", "length": 4},
                        "WEIRD_COL": {"type": "cds.SomethingExotic"},
                    },
                }
            }
        },
    )
    config = SapDatasphereConfig(base_url=tenant, token="t", include_local_tables=True)
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    list(source.get_workunits())

    assert "S1.WEIRD_TABLE" in source.report.assets_with_unknown_cds_types
    titles = [w.title or "" for w in source.report.warnings]
    assert "Unknown CDS field type(s)" in titles


def test_local_table_unparseable_csn_is_reported(requests_mock):
    """A Local Table CSN fetched with HTTP 200 but an unexpected shape (no
    parseable elements map) must still emit the table and be recorded in
    assets_csn_unparseable, distinguishing a parse miss from a genuine
    no-schema base table."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables",
        json=[{"technicalName": "ODD_TABLE"}],
    )
    # 200 OK, but definitions[name] has no `elements` map.
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables/ODD_TABLE",
        json={"definitions": {"ODD_TABLE": {"kind": "entity"}}},
    )
    config = SapDatasphereConfig(base_url=tenant, token="t", include_local_tables=True)
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    # The table is still emitted (as a no-schema stub)...
    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
    }
    assert any("odd_table" in u for u in dataset_urns)
    # ...and the parse miss is recorded distinctly from a genuine no-schema table.
    assert "S1.ODD_TABLE" in source.report.assets_csn_unparseable
    titles = [w.title or "" for w in source.report.warnings]
    assert "Unparseable Local Table CSN" in titles


def test_include_local_tables_off_by_default(requests_mock):
    """Default behavior is unchanged — no Local Tables endpoint hit."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": []},
    )
    config = SapDatasphereConfig(base_url=tenant, token="t", env="PROD")
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    list(source.get_workunits())
    # If the localtables endpoint were called, requests_mock would raise
    # NoMockAddress — silent pass means the endpoint wasn't hit.
    assert source.report.local_tables_emitted == 0


def test_discover_unexposed_views_emits_missing_catalog_views(requests_mock):
    """discover_unexposed_views emits design-time Views missing from the catalog."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DOWNSTREAM_VIEW",
                    "label": "Downstream View",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views",
        json=[
            {"technicalName": "DOWNSTREAM_VIEW"},
            {"technicalName": "UNEXPOSED_UPSTREAM"},
        ],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/DOWNSTREAM_VIEW",
        json={
            "definitions": {
                "DOWNSTREAM_VIEW": {
                    "kind": "entity",
                    "elements": {"COL_A": {"type": "cds.String", "length": 10}},
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["UNEXPOSED_UPSTREAM"]},
                            "columns": [{"ref": ["COL_A"]}],
                        }
                    },
                }
            }
        },
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/UNEXPOSED_UPSTREAM",
        json={
            "definitions": {
                "UNEXPOSED_UPSTREAM": {
                    "kind": "entity",
                    "elements": {
                        "COL_A": {"type": "cds.String", "length": 10},
                        "COL_B": {"type": "cds.Integer"},
                    },
                }
            }
        },
    )
    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        include_lineage=True,
        discover_unexposed_views=True,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
    }
    assert any("unexposed_upstream" in u for u in dataset_urns), (
        f"Expected design-time-only upstream view; got: {dataset_urns}"
    )
    assert any("downstream_view" in u for u in dataset_urns)
    assert source.report.non_consumption_views_emitted == 1

    # The point of discovery: the downstream view's lineage edge lands on the
    # emitted design-time upstream, not a dangling URN.
    upstream_urn = next(u for u in dataset_urns if "unexposed_upstream" in u)
    downstream_lineage = [
        aspect_as(wu, UpstreamLineageClass)
        for wu in workunits
        if "downstream_view" in (entity_urn_of(wu) or "")
        and isinstance(aspect_of(wu), UpstreamLineageClass)
    ]
    assert downstream_lineage
    assert upstream_urn in {u.dataset for u in downstream_lineage[0].upstreams}

    schema_paths_by_urn: Dict[str, set] = {}
    for wu in workunits:
        urn = entity_urn_of(wu) or ""
        if not urn.startswith("urn:li:dataset:"):
            continue
        if aspect_of(wu).__class__.__name__ != "SchemaMetadataClass":
            continue
        schema_paths_by_urn[urn] = {
            f.fieldPath for f in aspect_as(wu, SchemaMetadataClass).fields
        }
    upstream_schemas = [
        fields
        for urn, fields in schema_paths_by_urn.items()
        if "unexposed_upstream" in urn
    ]
    assert upstream_schemas and "COL_A" in upstream_schemas[0]
    assert "COL_B" in upstream_schemas[0]


def test_discover_unexposed_views_use_csn_label_as_description_not_name(requests_mock):
    """An unexposed view keeps its technical name as the display name; the CSN
    @EndUserText.label becomes the visible description."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views",
        json=[{"technicalName": "UNEXPOSED_VIEW"}],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/UNEXPOSED_VIEW",
        json={
            "definitions": {
                "UNEXPOSED_VIEW": {
                    "kind": "entity",
                    "@EndUserText.label": "Monthly Revenue by Region",
                    "elements": {"COL_A": {"type": "cds.String", "length": 10}},
                }
            }
        },
    )
    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        include_lineage=True,
        discover_unexposed_views=True,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    props = [
        aspect_as(wu, DatasetPropertiesClass)
        for wu in workunits
        if "unexposed_view" in (entity_urn_of(wu) or "")
        and aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass"
    ]
    assert props, "Expected the unexposed view to be emitted with DatasetProperties"
    # The technical name stays the display name; the label is not promoted to the title.
    assert props[0].name == "UNEXPOSED_VIEW"

    # The label is surfaced as the dataset's description instead.
    descriptions = [
        aspect.description
        for wu in workunits
        if "unexposed_view" in (entity_urn_of(wu) or "")
        for aspect in [aspect_of(wu)]
        if isinstance(aspect, (DatasetPropertiesClass, EditableDatasetPropertiesClass))
        and aspect.description
    ]
    assert "Monthly Revenue by Region" in descriptions


def test_discover_unexposed_views_emits_analytic_model(requests_mock):
    """Design-time Analytic Models get the Analytic Model subtype."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(f"{tenant}/dwaas-core/api/v1/spaces/S1/views", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels",
        json=[{"technicalName": "HIDDEN_AM"}],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels/HIDDEN_AM",
        json={
            "definitions": {
                "HIDDEN_AM": {
                    "kind": "entity",
                    "elements": {"M1": {"type": "cds.Integer"}},
                }
            }
        },
    )
    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        discover_unexposed_views=True,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    assert source.report.non_consumption_views_emitted == 1
    subtype_aspects = [
        aspect_as(wu, SubTypesClass)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SubTypesClass"
        and "hidden_am" in (entity_urn_of(wu) or "")
    ]
    assert subtype_aspects, "Expected SubTypes on the design-time Analytic Model"
    assert DatasetSubTypes.SAP_ANALYTICAL_MODEL in subtype_aspects[0].typeNames


def test_discover_unexposed_views_skips_catalog_duplicates(requests_mock):
    """Catalog names are not re-emitted from the design-time list."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "ALREADY_EXPOSED",
                    "label": "Already Exposed",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views",
        json=[{"technicalName": "ALREADY_EXPOSED"}],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/ALREADY_EXPOSED",
        json={
            "definitions": {
                "ALREADY_EXPOSED": {
                    "kind": "entity",
                    "elements": {"X": {"type": "cds.String"}},
                }
            }
        },
    )
    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        discover_unexposed_views=True,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    dataset_props = [
        wu
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
        and aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass"
        and "already_exposed" in (entity_urn_of(wu) or "")
    ]
    assert len(dataset_props) == 1
    assert source.report.non_consumption_views_emitted == 0


def test_discover_unexposed_views_noop_when_expose_only(requests_mock):
    """expose_for_consumption_only=true makes discover_unexposed_views a no-op."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views",
        status_code=500,
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels",
        status_code=500,
    )
    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        discover_unexposed_views=True,
        expose_for_consumption_only=True,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    list(source.get_workunits())
    assert source.report.non_consumption_views_emitted == 0
    assert not any(
        "Failed to list" in (w.title or "") for w in source.report.warnings
    ), "design-time list endpoints must not be called when expose-only"


def test_discover_unexposed_views_on_by_default(requests_mock):
    """Default recipes list design-time Views / Analytic Models."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views",
        json=[{"technicalName": "HIDDEN_VIEW"}],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/HIDDEN_VIEW",
        json={
            "definitions": {
                "HIDDEN_VIEW": {
                    "kind": "entity",
                    "elements": {"X": {"type": "cds.String"}},
                }
            }
        },
    )
    config = SapDatasphereConfig(base_url=tenant, token="t")
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    list(source.get_workunits())
    assert config.discover_unexposed_views is True
    assert source.report.non_consumption_views_emitted == 1


def test_discover_unexposed_views_false_skips_design_time_listing(requests_mock):
    """discover_unexposed_views=false keeps catalog-only discovery."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views",
        status_code=500,
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels",
        status_code=500,
    )
    config = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        discover_unexposed_views=False,
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    list(source.get_workunits())
    assert source.report.non_consumption_views_emitted == 0
    assert not any("Failed to list" in (w.title or "") for w in source.report.warnings)


def test_discover_unexposed_views_routes_per_object_when_managed_disabled(
    requests_mock,
):
    """A disabled _managed skips only managed objects; federated ones still route."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "discover_unexposed_views": True,
            "connection_to_platform_map": {
                "_managed": {"platform": "hana", "enabled": False},
                "SNOW_CONN": {"platform": "snowflake"},
            },
        }
    )
    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/spaces/S1/connections",
        json=[{"name": "SNOW_CONN", "typeId": "SNOWFLAKE"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/views",
        json=[{"technicalName": "MANAGED_VIEW"}, {"technicalName": "FED_VIEW"}],
    )
    requests_mock.get(f"{base}/dwaas-core/api/v1/spaces/S1/analyticmodels", json=[])
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/views/MANAGED_VIEW",
        json={"definitions": {"MANAGED_VIEW": {"kind": "entity"}}},
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/views/FED_VIEW",
        json={
            "definitions": {
                "FED_VIEW": {"kind": "entity", "@remote.source": "SNOW_CONN"}
            }
        },
    )

    source = SapDatasphereSource(PipelineContext(run_id="ncv-managed"), cfg)
    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if (entity_urn_of(wu) or "").startswith("urn:li:dataset:")
    }
    assert any("snowflake" in u and "fed_view" in u for u in dataset_urns)
    assert not any("managed_view" in u for u in dataset_urns)
    assert any("MANAGED_VIEW" in s for s in source.report.assets_skipped_disabled)
    assert source.report.non_consumption_views_emitted == 1


def test_discover_unexposed_views_listing_failure_is_reported_and_continues(
    requests_mock,
):
    """A failed design-time listing records a failure (suppressing stale-entity removal)
    and leaves the catalog emit intact."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(f"{tenant}/dwaas-core/api/v1/spaces/S1/views", status_code=500)
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels", status_code=500
    )
    config = SapDatasphereConfig(
        base_url=tenant, token="t", discover_unexposed_views=True
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    workunits = list(source.get_workunits())

    failures = [(f.title or "", f.message) for f in source.report.failures]
    assert any(
        title == "Incomplete SAP Datasphere object listing" and "views" in message
        for title, message in failures
    ), f"Expected an incomplete-listing failure for views; got: {failures}"
    assert any(
        title == "Incomplete SAP Datasphere object listing"
        and "analyticmodels" in message
        for title, message in failures
    ), f"Expected an incomplete-listing failure for analyticmodels; got: {failures}"
    assert source.report.non_consumption_views_emitted == 0
    # The space container still emits; the failure stays scoped to discovery.
    assert any(isinstance(aspect_of(wu), ContainerPropertiesClass) for wu in workunits)


def test_discover_unexposed_views_matches_catalog_case_insensitively(
    requests_mock,
):
    """Catalog and design-time names that lower to one URN are one asset."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "Sales_View",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                }
            ]
        },
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views",
        json=[{"technicalName": "SALES_VIEW"}],
    )
    requests_mock.get(f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels", json=[])
    requests_mock.get(
        re.compile(rf"{re.escape(tenant)}/dwaas-core/api/v1/spaces/S1/views/.*"),
        json={"definitions": {}},
    )
    config = SapDatasphereConfig(
        base_url=tenant, token="t", discover_unexposed_views=True
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), config)
    list(source.get_workunits())

    assert source.report.non_consumption_views_emitted == 0


_EDMX_FOR_TAGS = """<?xml version="1.0" encoding="UTF-8"?>
<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx"
            xmlns="http://docs.oasis-open.org/odata/ns/edm" Version="4.0">
  <edmx:DataServices>
    <Schema Namespace="ns">
      <EntityType Name="REVENUE">
        <Key><PropertyRef Name="ID"/></Key>
        <Property Name="ID" Type="Edm.Int32" Nullable="false"/>
        <Property Name="YEAR_VAL" Type="Edm.Int32"/>
        <Property Name="AMOUNT_USD" Type="Edm.Decimal" Precision="18" Scale="2"/>
        <Property Name="UNIT_CODE" Type="Edm.String"/>
      </EntityType>
      <Annotations Target="ns.REVENUE">
        <Annotation Term="Common.Label" String="Revenue"/>
        <Annotation Term="Analytics.Measure"/>
        <Annotation Term="Analytics.dimensionType" EnumMember="Analytics.DimensionType/Time"/>
      </Annotations>
      <Annotations Target="ns.REVENUE/YEAR_VAL">
        <Annotation Term="Common.IsCalendarYear"/>
      </Annotations>
      <Annotations Target="ns.REVENUE/AMOUNT_USD">
        <Annotation Term="Common.IsCurrency"/>
      </Annotations>
      <Annotations Target="ns.REVENUE/UNIT_CODE">
        <Annotation Term="Common.IsUnit"/>
      </Annotations>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""


def _wire_revenue_asset(requests_mock: rm.Mocker) -> None:
    """Mock endpoints for a single REVENUE asset with the EDMX above."""
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "REVENUE",
                    "label": "Revenue",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/REVENUE/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/REVENUE/$metadata",
        text=_EDMX_FOR_TAGS,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )


def test_emit_sap_semantics_as_tags_default_true_emits_field_tags(requests_mock):
    """Field-level CDS semantic annotations surface as DataHub tags on
    ``SchemaField.globalTags``."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-field-tags")
    _wire_revenue_asset(requests_mock)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    schema_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SchemaMetadataClass"
    )
    fields_by_name = {
        f.fieldPath: f for f in aspect_as(schema_wu, SchemaMetadataClass).fields
    }

    year = fields_by_name["YEAR_VAL"]
    assert year.globalTags is not None, "YEAR_VAL should have a globalTags aspect"
    assert {t.tag for t in year.globalTags.tags} == {"urn:li:tag:sap:calendar:year"}

    amount = fields_by_name["AMOUNT_USD"]
    assert amount.globalTags is not None
    assert {t.tag for t in amount.globalTags.tags} == {
        "urn:li:tag:sap:semantic:currency"
    }

    unit = fields_by_name["UNIT_CODE"]
    assert unit.globalTags is not None
    assert {t.tag for t in unit.globalTags.tags} == {"urn:li:tag:sap:semantic:unit"}

    # Plain ID field has no semantic annotation → no globalTags.
    assert fields_by_name["ID"].globalTags is None

    # The annotation is surfaced only as a tag now — not injected into the
    # field description (which stays the SAP-sourced label, if any).
    assert not (year.description or "").endswith("]"), (
        "field description should not carry a synthesized annotation suffix"
    )


def test_emit_sap_semantics_as_tags_false_suppresses_tags(requests_mock):
    """When ``emit_sap_semantics_as_tags=False``, schema fields have no
    ``globalTags`` and no dataset-level globalTags aspect is emitted."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "emit_sap_semantics_as_tags": False,
        }
    )
    ctx = PipelineContext(run_id="test-tags-off")
    _wire_revenue_asset(requests_mock)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    schema_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SchemaMetadataClass"
    )
    for f in aspect_as(schema_wu, SchemaMetadataClass).fields:
        assert f.globalTags is None, (
            f"Field {f.fieldPath} should have no globalTags when emission is off; "
            f"got {f.globalTags}"
        )

    # No dataset-level globalTags MCPs either.
    assert not [
        wu for wu in workunits if aspect_of(wu).__class__.__name__ == "GlobalTagsClass"
    ], "No GlobalTags aspects should be emitted when emission is off"

    # And no standalone TagProperties MCPs.
    assert not [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "TagPropertiesClass"
    ], "No TagProperties MCPs should be emitted when emission is off"

    # Field descriptions never carry a synthesized annotation suffix, regardless
    # of the tag-emission flag.
    year = next(
        f
        for f in aspect_as(schema_wu, SchemaMetadataClass).fields
        if f.fieldPath == "YEAR_VAL"
    )
    assert not (year.description or "").endswith("]"), (
        "field description should not carry a synthesized annotation suffix"
    )


def test_predefined_tag_entities_emitted_once_per_run(requests_mock):
    """Standalone ``TagPropertiesClass`` MCPs are emitted once per run, not
    once per asset. With 10 predefined tag URNs we expect exactly 10
    TagProperties MCPs even when N assets share the same tag URNs."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-tag-entities-once")

    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": f"A{i}",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": "https://myco.eu10.hcs.cloud.sap/edmx/REVENUE/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
                for i in range(3)
            ]
        },
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/edmx/REVENUE/$metadata",
        text=_EDMX_FOR_TAGS,
    )
    requests_mock.get(
        "https://myco.eu10.hcs.cloud.sap/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    tag_property_urns = [
        entity_urn_of(wu)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "TagPropertiesClass"
    ]
    # The set covers the 10 predefined SAP tag URNs (Dimension, Measure, the 6
    # calendar tags, currency, unit). Each is emitted exactly once.
    assert len(tag_property_urns) == len(set(tag_property_urns)), (
        f"Expected distinct TagProperties URNs; got duplicates: "
        f"{[u for u in tag_property_urns if tag_property_urns.count(u) > 1]}"
    )
    expected_urns = {
        "urn:li:tag:Dimension",
        "urn:li:tag:Measure",
        "urn:li:tag:sap:semantic:currency",
        "urn:li:tag:sap:semantic:unit",
        "urn:li:tag:sap:calendar:year",
        "urn:li:tag:sap:calendar:month",
        "urn:li:tag:sap:calendar:quarter",
        "urn:li:tag:sap:calendar:week",
        "urn:li:tag:sap:calendar:date",
        "urn:li:tag:sap:calendar:yearmonth",
    }
    assert set(tag_property_urns) == expected_urns, (
        f"Expected exactly the 10 predefined SAP tag URNs; got: {tag_property_urns}"
    )


def test_analytics_dimension_type_emits_entity_level_tag(requests_mock):
    """An entity with ``@Analytics.DimensionType='Time'`` gets a
    ``sap:dimension_type:Time`` tag at the Dataset level, not the field level.
    Likewise, the entity-level ``@Analytics.Measure`` annotation surfaces as a
    flat ``urn:li:tag:Measure`` on the Dataset."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    ctx = PipelineContext(run_id="test-entity-tag")
    _wire_revenue_asset(requests_mock)

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    dataset_tag_aspects = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "GlobalTagsClass"
        and "urn:li:dataset:" in (entity_urn_of(wu) or "")
        and "revenue" in (entity_urn_of(wu) or "")
    ]
    assert len(dataset_tag_aspects) == 1, (
        f"Expected exactly one dataset-level GlobalTagsClass for REVENUE; "
        f"got {len(dataset_tag_aspects)}"
    )
    tag_urns = {t.tag for t in aspect_as(dataset_tag_aspects[0], GlobalTagsClass).tags}
    assert tag_urns == {
        "urn:li:tag:Measure",
        "urn:li:tag:sap:dimension_type:Time",
    }, f"Unexpected dataset-level tags for REVENUE: {tag_urns}"


def _setup_view_with_csn_query(
    requests_mock: rm.Mocker, *, analytic: bool = False, sql: Optional[str] = None
) -> str:
    """Wire a Space with one View (or Analytic Model) whose CSN carries a
    ``query`` dict; when ``sql`` is given, the CSN also carries
    @DataWarehouse.sqlEditor.query (marking an SQL view)."""
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "VIEW_X",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": analytic,
                    "hasParameters": False,
                }
            ]
        },
    )
    object_type = "analyticmodels" if analytic else "views"
    view_def = {
        "kind": "entity",
        "query": {
            "SELECT": {
                "from": {"ref": ["TABLE_Y"], "as": "Y"},
                "columns": [{"ref": ["COL1"]}],
                "distinct": False,
            }
        },
    }
    if sql is not None:
        view_def["@DataWarehouse.sqlEditor.query"] = sql
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/{object_type}/VIEW_X",
        json={"definitions": {"VIEW_X": view_def}},
    )
    return tenant


def _view_properties_aspects(
    workunits: Iterable[MetadataWorkUnit],
) -> List[ViewPropertiesClass]:
    return [
        aspect_as(wu, ViewPropertiesClass)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "ViewPropertiesClass"
    ]


def test_view_definition_emitted_as_csn_viewproperties(requests_mock):
    """Views emit a viewProperties aspect carrying the CSN query as viewLogic
    with viewLanguage 'CSN' and materialized False."""
    _setup_view_with_csn_query(requests_mock)
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            # include_view_definitions defaults to True
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-view-def"), cfg)
    workunits = list(source.get_workunits())

    vps = _view_properties_aspects(workunits)
    assert len(vps) == 1, (
        f"Expected exactly one ViewPropertiesClass aspect; got {len(vps)}: "
        f"{[aspect_of(wu).__class__.__name__ for wu in workunits]}"
    )
    vp = vps[0]
    assert vp.viewLanguage == "CSN"
    assert vp.materialized is False
    assert vp.viewLogic and "SELECT" in vp.viewLogic, (
        f"viewLogic should be the serialized CSN query containing 'SELECT'; "
        f"got: {vp.viewLogic!r}"
    )


def test_sql_view_definition_emitted_as_sql():
    """A view whose CSN carries @DataWarehouse.sqlEditor.query (SQL view) emits
    viewProperties with viewLanguage 'SQL' and the raw SQL as viewLogic —
    NOT the CSN JSON."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-sql-view"), cfg)
    raw_sql = 'SELECT "A" FROM "X"'
    csn_def = {
        "kind": "entity",
        "@DataWarehouse.sqlEditor.query": raw_sql,
        # SQL views ALSO carry a parsed query CQN; the raw SQL must win.
        "query": {"SELECT": {"from": {"ref": ["X"]}, "columns": [{"ref": ["A"]}]}},
    }
    vp = source._build_view_properties(csn_def)
    assert vp is not None
    assert vp.viewLanguage == "SQL"
    assert vp.viewLogic == raw_sql
    assert vp.materialized is False


def test_sql_view_definition_emitted_as_sql_end_to_end(requests_mock):
    """End-to-end: a View asset whose fetched CSN carries the sqlEditor
    annotation emits viewProperties with viewLanguage 'SQL'."""
    raw_sql = 'SELECT "YEAR", "MONTH" FROM "SAP.TIME.M_TIME_DIMENSION"'
    _setup_view_with_csn_query(requests_mock, sql=raw_sql)
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-sql-e2e"), cfg)
    workunits = list(source.get_workunits())

    vps = _view_properties_aspects(workunits)
    assert len(vps) == 1
    assert vps[0].viewLanguage == "SQL"
    assert vps[0].viewLogic == raw_sql
    assert vps[0].materialized is False


def test_graphical_view_still_emitted_as_csn():
    """A view with only `query` (no sqlEditor annotation) still emits CSN."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-graphical-view"), cfg)
    query = {"SELECT": {"from": {"ref": ["X"]}, "columns": [{"ref": ["A"]}]}}
    csn_def = {"kind": "entity", "query": query}
    vp = source._build_view_properties(csn_def)
    assert vp is not None
    assert vp.viewLanguage == "CSN"
    assert vp.viewLogic == json.dumps(query, indent=2, sort_keys=False)
    assert vp.materialized is False


def test_analytic_model_emits_view_definition(requests_mock):
    """Analytic Models (supportsAnalyticalQueries) also emit viewProperties."""
    _setup_view_with_csn_query(requests_mock, analytic=True)
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-am-def"), cfg)
    workunits = list(source.get_workunits())

    vps = _view_properties_aspects(workunits)
    assert len(vps) == 1
    assert vps[0].viewLanguage == "CSN"


def test_local_table_has_no_view_definition(requests_mock):
    """Local Tables are base tables — they must NOT get a viewProperties aspect."""
    tenant = "https://test.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},  # no exposed views
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables",
        json=[{"technicalName": "BASE_FACTS"}],
    )
    # Local Table CSN: only `elements`, no `query`.
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/localtables/BASE_FACTS",
        json={
            "definitions": {
                "BASE_FACTS": {
                    "kind": "entity",
                    "elements": {"COL_A": {"type": "cds.String", "length": 10}},
                }
            }
        },
    )
    cfg = SapDatasphereConfig(
        base_url=tenant,
        token="t",
        env="PROD",
        include_local_tables=True,
        # include_view_definitions defaults True; must still not touch local tables
    )
    source = SapDatasphereSource(PipelineContext(run_id="t"), cfg)
    workunits = list(source.get_workunits())

    vps = _view_properties_aspects(workunits)
    assert len(vps) == 0, (
        f"Local Tables must not emit viewProperties; got {len(vps)} aspects"
    )


def test_view_definitions_disabled_emits_no_viewproperties(requests_mock):
    """include_view_definitions False → no viewProperties aspect emitted."""
    _setup_view_with_csn_query(requests_mock)
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_view_definitions": False,
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-no-view-def"), cfg)
    workunits = list(source.get_workunits())

    vps = _view_properties_aspects(workunits)
    assert len(vps) == 0, (
        f"Expected no ViewPropertiesClass aspects when disabled; got {len(vps)}"
    )


# Analytic-model business layer is reachable only through the catalog discovery
# path: `_emit_asset` fetches each model's CSN (routed via
# supportsAnalyticalQueries) and runs it through `_apply_business_layer`.

_AM_EDMX = """<?xml version="1.0" encoding="utf-8"?>
<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">
  <edmx:DataServices>
    <Schema Namespace="AM" xmlns="http://docs.oasis-open.org/odata/ns/edm">
      <EntityType Name="AM">
        <Key><PropertyRef Name="BusinessPartner"/></Key>
        <Property Name="BW_ORDERVALUE" Type="Edm.Decimal" Precision="17" Scale="2"/>
        <Property Name="BusinessPartner" Type="Edm.String" MaxLength="10"/>
      </EntityType>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""


def _wire_business_layer_analytic_model(requests_mock: rm.Mocker) -> str:
    """Wire S1 with an analytic model AM (via the consumption catalog) whose CSN
    carries a businessLayerDefinitions block. The fact source lives in a DIFFERENT
    space (FINANCE_DATA), so its upstream URN must be built from the qualified key
    directly, not re-prefixed with S1."""
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "AM",
                    "label": "AM",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": f"{tenant}/edmx/AM/$metadata",
                    "supportsAnalyticalQueries": True,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(f"{tenant}/edmx/AM/$metadata", text=_AM_EDMX)
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/analyticmodels/AM",
        json={
            "definitions": {
                "AM": {
                    "kind": "entity",
                    "@EndUserText.label": "AM",
                    "@ObjectModel.modelingPattern": {"#": "ANALYTICAL_CUBE"},
                    "elements": {
                        "BW_ORDERVALUE": {"type": "cds.Decimal"},
                        "BusinessPartner": {"type": "cds.String"},
                    },
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["FINANCE_DATA.SALES_ALL_GE"]},
                            "columns": [
                                {"ref": ["BW_ORDERVALUE"]},
                                {"ref": ["BusinessPartner"]},
                            ],
                        }
                    },
                }
            },
            "businessLayerDefinitions": {
                "AM": {
                    "sourceModel": {
                        "factSources": {
                            "F": {"dataEntity": {"key": "FINANCE_DATA.SALES_ALL_GE"}}
                        },
                        "dimensionSources": {
                            "_BP": {
                                "dataEntity": {
                                    "key": "FINANCE_DATA.BusinessPartner_DIM_GE"
                                }
                            }
                        },
                    },
                    "measures": {"BW_ORDERVALUE": {"isAuxiliary": False}},
                    "attributes": {"BusinessPartner": {}},
                    "variables": {"P_DATE": {}},
                }
            },
        },
    )
    return tenant


def test_analytic_model_emits_fact_and_dimension_lineage(requests_mock):
    tenant = _wire_business_layer_analytic_model(requests_mock)
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": tenant,
            "token": "tok",
            "include_lineage": True,
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-bl-lineage"), cfg)
    workunits = list(source.get_workunits())

    lineage_wus = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(lineage_wus) >= 1, "Expected an UpstreamLineage aspect"
    upstream_urns = [
        u.dataset for u in aspect_as(lineage_wus[0], UpstreamLineageClass).upstreams
    ]
    # Fact + dimension, both built from the cross-space qualified key
    # (finance_data, NOT s1), lowercase.
    assert any("finance_data.sales_all_ge" in u for u in upstream_urns), (
        f"Expected fact upstream finance_data.sales_all_ge; got {upstream_urns}"
    )
    assert any("finance_data.businesspartner_dim_ge" in u for u in upstream_urns), (
        f"Expected dimension upstream finance_data.businesspartner_dim_ge; got {upstream_urns}"
    )
    # The fact must NOT be double-prefixed with the connector's own space.
    assert not any("s1.finance_data" in u for u in upstream_urns), (
        f"Fact must not be double-prefixed with S1; got {upstream_urns}"
    )


def test_analytic_model_tags_measures_and_dimensions(requests_mock):
    tenant = _wire_business_layer_analytic_model(requests_mock)
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": tenant,
            "token": "tok",
            "include_lineage": True,
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-bl-tags"), cfg)
    workunits = list(source.get_workunits())

    schema_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SchemaMetadataClass"
    )
    fields_by_name = {
        f.fieldPath: f for f in aspect_as(schema_wu, SchemaMetadataClass).fields
    }
    measure = fields_by_name["BW_ORDERVALUE"]
    dim = fields_by_name["BusinessPartner"]
    assert measure.globalTags is not None
    assert "urn:li:tag:Measure" in {t.tag for t in measure.globalTags.tags}, (
        f"BW_ORDERVALUE should carry the Measure tag; got "
        f"{[t.tag for t in measure.globalTags.tags]}"
    )
    assert dim.globalTags is not None
    assert "urn:li:tag:Dimension" in {t.tag for t in dim.globalTags.tags}, (
        f"BusinessPartner should carry the Dimension tag; got "
        f"{[t.tag for t in dim.globalTags.tags]}"
    )


def test_analytic_model_variables_custom_property(requests_mock):
    tenant = _wire_business_layer_analytic_model(requests_mock)
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": tenant,
            "token": "tok",
            "include_lineage": True,
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-bl-vars"), cfg)
    workunits = list(source.get_workunits())

    props_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass"
        and "am" in (entity_urn_of(wu) or "")
    )
    assert (
        aspect_as(props_wu, DatasetPropertiesClass).customProperties.get(
            "sap_variables"
        )
        == "P_DATE"
    )


def test_plain_view_unaffected(requests_mock):
    """A regular view (no businessLayerDefinitions) emits exactly as before — no
    sap_variables custom property, and lineage still derives from the query
    FROM ref (prefixed with the connector's own space)."""
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "V_DAY",
                    "label": "Day Dimension",
                    "spaceName": "S1",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/V_DAY",
        json={
            "definitions": {
                "V_DAY": {
                    "kind": "entity",
                    "@EndUserText.label": "Day Dimension",
                    "elements": {
                        "CALDAY": {"type": "cds.String", "length": 8},
                        "AMOUNT": {"type": "cds.Decimal"},
                    },
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["M_TIME_DIMENSION"], "as": "T"},
                            "columns": [{"ref": ["CALDAY"]}, {"ref": ["AMOUNT"]}],
                        }
                    },
                }
            }
        },
    )
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": tenant,
            "token": "tok",
            "include_lineage": True,
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-bl-plain"), cfg)
    workunits = list(source.get_workunits())

    props_wus = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "DatasetPropertiesClass"
    ]
    for wu in props_wus:
        assert (
            "sap_variables"
            not in aspect_as(wu, DatasetPropertiesClass).customProperties
        ), "Plain views must not get a sap_variables custom property"

    lineage_wus = [
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(lineage_wus) >= 1
    upstream_urns = [
        u.dataset for u in aspect_as(lineage_wus[0], UpstreamLineageClass).upstreams
    ]
    assert any("s1.m_time_dimension" in u for u in upstream_urns), (
        f"Plain view lineage should still come from query FROM; got {upstream_urns}"
    )


def test_catalog_mode_unchanged(requests_mock):
    """The catalog discovery path discovers views via the consumption catalog
    and sources schema from EDMX."""
    fixture_xml = (
        Path(__file__).parent / "fixtures" / "sap_datasphere_dimension_day.xml"
    ).read_text()
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "DIM_DAY",
                    "label": "Day",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": f"{tenant}/edmx/DIM_DAY/$metadata",
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(f"{tenant}/edmx/DIM_DAY/$metadata", text=fixture_xml)
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )

    cfg = SapDatasphereConfig.model_validate({"base_url": tenant, "token": "tok"})
    source = SapDatasphereSource(PipelineContext(run_id="test-catalog"), cfg)
    workunits = list(source.get_workunits())

    catalog_asset_calls = [
        h
        for h in requests_mock.request_history
        if "/consumption/catalog/spaces('S1')/assets" in h.url
    ]
    assert len(catalog_asset_calls) >= 1, "Catalog mode must hit the catalog assets API"

    # EDMX-sourced schema still emitted.
    schema_wu = next(
        wu
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "SchemaMetadataClass"
    )
    assert "DATE_SQL" in {
        f.fieldPath for f in aspect_as(schema_wu, SchemaMetadataClass).fields
    }


def test_qualified_upstream_urn_uses_key_directly_lowercased():
    """A fully-qualified <space>.<object> key builds a sap-datasphere URN using
    the key as the URN name directly (lowercased by default), NOT re-prefixed
    with the connector's current space."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "platform_instance": "demo_trial",
        }
    )
    src = SapDatasphereSource(PipelineContext(run_id="test-qualified-urn"), cfg)
    urn = src._qualified_upstream_urn("FINANCE_DATA.SALES_ALL_GE")
    assert urn == (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "demo_trial.finance_data.sales_all_ge,PROD)"
    )


def test_qualified_upstream_urn_respects_lowercase_false():
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "platform_instance": "demo_trial",
            "convert_urns_to_lowercase": False,
        }
    )
    src = SapDatasphereSource(PipelineContext(run_id="test-qualified-urn-case"), cfg)
    urn = src._qualified_upstream_urn("FINANCE_DATA.SALES_ALL_GE")
    assert "FINANCE_DATA.SALES_ALL_GE" in urn  # original case preserved


def _bl_source(run_id: str) -> SapDatasphereSource:
    """A minimal source for direct ``_apply_business_layer`` unit tests:
    no platform_instance, env=PROD, default lowercasing. With these settings
    ``_qualified_upstream_urn("finance.sales")`` ->
    ``urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.sales,PROD)``.
    """
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "env": "PROD",
        }
    )
    return SapDatasphereSource(PipelineContext(run_id=run_id), cfg)


def _business_layer_csn(model_name: str, *, fact_key: str, dim_key: str) -> dict:
    """A CSN ``businessLayerDefinitions`` block with one fact + one dimension
    source, shaped the way ``parse_business_layer`` consumes it."""
    return {
        "businessLayerDefinitions": {
            model_name: {
                "sourceModel": {
                    "factSources": {"F": {"dataEntity": {"key": fact_key}}},
                    "dimensionSources": {"D": {"dataEntity": {"key": dim_key}}},
                },
                "measures": {},
                "attributes": {},
                "variables": {},
            }
        }
    }


def test_business_layer_keeps_fgl_when_upstreams_match():
    """When every query-derived fine-grained-lineage upstream's parent dataset
    URN is in the business-layer upstream-URN set, the FGL is RETAINED on the
    returned (business-layer-authoritative) UpstreamLineage."""

    src = _bl_source("bl-keep")

    # Business-layer fact + dimension keys -> these become the authoritative
    # table-level upstreams (and define the allowed FGL-parent URN set).
    fact_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.sales,PROD)"
    dim_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.region,PROD)"
    model_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.am,PROD)"

    # Query FGL whose upstream schemaField parents are exactly the BL fact/dim.
    fgl = FineGrainedLineageClass(
        upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
        downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
        upstreams=[
            f"urn:li:schemaField:({fact_urn},total)",
            f"urn:li:schemaField:({dim_urn},region)",
        ],
        downstreams=[f"urn:li:schemaField:({model_urn},total)"],
    )
    query_upstreams = UpstreamLineageClass(
        upstreams=[
            UpstreamClass(
                dataset=(
                    "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
                    "finance.am.finance.sales,PROD)"  # double-prefixed query FROM
                ),
                type=DatasetLineageTypeClass.VIEW,
            )
        ],
        fineGrainedLineages=[fgl],
    )

    csn = _business_layer_csn("am", fact_key="finance.sales", dim_key="finance.region")
    result = src._apply_business_layer(
        csn,
        "am",
        schema_fields=[],
        custom_properties={},
        query_upstreams=query_upstreams,
        space_name="finance",
    )

    assert result is not None
    # Table-level upstreams are now the business-layer fact + dimension (the
    # double-prefixed query-FROM upstream is gone).
    upstream_datasets = {u.dataset for u in result.upstreams}
    assert upstream_datasets == {fact_urn, dim_urn}
    # FGL is RETAINED because both upstream parents are in the BL set.
    assert result.fineGrainedLineages, "fineGrainedLineages should be kept"
    assert len(result.fineGrainedLineages) == 1
    assert result.fineGrainedLineages[0] is fgl


def test_business_layer_drops_fgl_when_upstreams_mismatch():
    """When a query-derived FGL upstream's parent dataset URN is NOT in the
    business-layer upstream set (e.g. the double-prefixed fact URN), the FGL is
    DROPPED and only the business-layer table-level upstreams remain."""

    src = _bl_source("bl-drop")

    fact_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.sales,PROD)"
    dim_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.region,PROD)"
    model_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.am,PROD)"
    # The query-FROM walker produced a DOUBLE-PREFIXED fact URN; its FGL dangles
    # off this wrong URN, which is NOT in the business-layer set.
    double_prefixed_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "finance.am.finance.sales,PROD)"
    )

    fgl = FineGrainedLineageClass(
        upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
        downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
        upstreams=[f"urn:li:schemaField:({double_prefixed_urn},total)"],
        downstreams=[f"urn:li:schemaField:({model_urn},total)"],
    )
    query_upstreams = UpstreamLineageClass(
        upstreams=[
            UpstreamClass(
                dataset=double_prefixed_urn,
                type=DatasetLineageTypeClass.VIEW,
            )
        ],
        fineGrainedLineages=[fgl],
    )

    csn = _business_layer_csn("am", fact_key="finance.sales", dim_key="finance.region")
    result = src._apply_business_layer(
        csn,
        "am",
        schema_fields=[],
        custom_properties={},
        query_upstreams=query_upstreams,
        space_name="finance",
    )

    assert result is not None
    upstream_datasets = {u.dataset for u in result.upstreams}
    assert upstream_datasets == {fact_urn, dim_urn}
    # FGL DROPPED: its upstream parent is the double-prefixed fact, not in the
    # business-layer set -> set to None (not an empty list).
    assert result.fineGrainedLineages is None


def test_business_layer_prefixes_bare_same_space_keys():
    # Same-space BL keys are bare names; without a space prefix they become
    # ghost lineage URNs that only show as hidden edges.
    src = _bl_source("bl-bare-same-space")
    csn = _business_layer_csn(
        "am_orders",
        fact_key="v_fact_orders",
        dim_key="v_dim_region",
    )
    result = src._apply_business_layer(
        csn,
        "am_orders",
        schema_fields=[],
        custom_properties={},
        query_upstreams=None,
        space_name="MY_SPACE",
    )
    assert result is not None
    assert {u.dataset for u in result.upstreams} == {
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.v_fact_orders,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.v_dim_region,PROD)",
    }


def test_business_layer_passthrough_qualified_cross_space_keys():
    src = _bl_source("bl-qualified-passthrough")
    assert src._business_layer_upstream_urn("MY_SPACE", "OTHER_SPACE.BASE_TABLE") == (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "other_space.base_table,PROD)"
    )


def test_business_layer_mixed_bare_and_qualified_keys():
    # Realistic star schema: same-space fact/dim plus a generated time dimension,
    # which lives in the model's space despite its dotted name.
    src = _bl_source("bl-mixed-keys")
    csn = _business_layer_csn(
        "am_orders",
        fact_key="v_fact_orders",
        dim_key="SAP.TIME.M_TIME_DIMENSION",
    )
    result = src._apply_business_layer(
        csn,
        "am_orders",
        schema_fields=[],
        custom_properties={},
        query_upstreams=None,
        space_name="MY_SPACE",
    )
    assert result is not None
    assert {u.dataset for u in result.upstreams} == {
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.v_fact_orders,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.sap.time.m_time_dimension,PROD)",
    }


def test_query_lineage_resolves_dotted_upstreams():
    src = _bl_source("query-lineage-dotted")
    lineage = src._build_upstream_lineage(
        ResolvedPlatform(platform="sap-datasphere", platform_instance=None, env="PROD"),
        "MY_SPACE",
        [
            UpstreamRef(name="SAP.TIME.M_TIME_DIMENSION"),
            UpstreamRef(name="FINANCE.V_SALES"),
            UpstreamRef(name="V_LOCAL"),
        ],
    )

    assert lineage is not None
    assert [u.dataset for u in lineage.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.sap.time.m_time_dimension,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,finance.v_sales,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,my_space.v_local,PROD)",
    ]


def test_query_lineage_reports_sap_refs_outside_generated_prefixes():
    src = _bl_source("query-lineage-sap-space")
    lineage = src._build_upstream_lineage(
        ResolvedPlatform(platform="sap-datasphere", platform_instance=None, env="PROD"),
        "MY_SPACE",
        [
            UpstreamRef(name="SAP.V_SALES"),
            UpstreamRef(name="SAP.TIME.M_TIME_DIMENSION"),
        ],
    )
    src._locate("SAP.V_SALES", "OTHER_SPACE")

    assert lineage is not None
    assert [u.dataset for u in lineage.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,sap.v_sales,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.sap.time.m_time_dimension,PROD)",
    ]
    assert list(src.report.sap_refs_outside_generated_prefixes) == ["SAP.V_SALES"]


def test_query_column_lineage_through_generated_time_object():
    src = _bl_source("query-col-lineage-sap-time")
    time_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.sap.time.m_time_dimension,PROD)"
    )
    view_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,my_space.v,PROD)"
    lineage = src._build_upstream_lineage(
        ResolvedPlatform(platform="sap-datasphere", platform_instance=None, env="PROD"),
        "MY_SPACE",
        [UpstreamRef(name="SAP.TIME.M_TIME_DIMENSION")],
        ColumnLineageContext(
            pairs=[
                ColumnLineagePair(
                    downstream_col="year",
                    upstream_refs=[
                        UpstreamColRef(qname="SAP.TIME.M_TIME_DIMENSION", col="YEAR")
                    ],
                    transform_op="IDENTITY",
                )
            ],
            downstream_dataset_urn=view_urn,
        ),
    )

    assert lineage is not None
    assert lineage.fineGrainedLineages is not None
    assert lineage.fineGrainedLineages[0].upstreams == [
        f"urn:li:schemaField:({time_urn},YEAR)"
    ]
    assert not list(src.report.column_lineage_unresolved)


def test_business_layer_keeps_fgl_for_bare_same_space_keys():
    # Before space-prefixing bare BL keys, query FGL parents were already
    # space-prefixed while BL upstreams were not — retention always failed.
    src = _bl_source("bl-bare-fgl-keep")
    fact_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,"
        "my_space.v_fact_orders,PROD)"
    )
    dim_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,my_space.v_dim_region,PROD)"
    )
    model_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,my_space.am_orders,PROD)"
    )
    fgl = FineGrainedLineageClass(
        upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
        downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
        upstreams=[
            f"urn:li:schemaField:({fact_urn},total)",
            f"urn:li:schemaField:({dim_urn},region)",
        ],
        downstreams=[f"urn:li:schemaField:({model_urn},total)"],
    )
    query_upstreams = UpstreamLineageClass(
        upstreams=[
            UpstreamClass(dataset=fact_urn, type=DatasetLineageTypeClass.VIEW),
        ],
        fineGrainedLineages=[fgl],
    )
    csn = _business_layer_csn(
        "am_orders",
        fact_key="v_fact_orders",
        dim_key="v_dim_region",
    )
    result = src._apply_business_layer(
        csn,
        "am_orders",
        schema_fields=[],
        custom_properties={},
        query_upstreams=query_upstreams,
        space_name="MY_SPACE",
    )
    assert result is not None
    assert {u.dataset for u in result.upstreams} == {fact_urn, dim_urn}
    assert result.fineGrainedLineages, "fineGrainedLineages should be kept"
    assert len(result.fineGrainedLineages) == 1
    assert result.fineGrainedLineages[0] is fgl


def test_business_layer_dedups_qualified_and_bare_same_object():
    # Qualified MY_SPACE.V_FACT and bare V_FACT resolve to the same URN after
    # space-prefixing; emit once.
    src = _bl_source("bl-dedup-keys")
    csn = _business_layer_csn(
        "am_orders",
        fact_key="MY_SPACE.V_FACT",
        dim_key="V_FACT",
    )
    result = src._apply_business_layer(
        csn,
        "am_orders",
        schema_fields=[],
        custom_properties={},
        query_upstreams=None,
        space_name="MY_SPACE",
    )
    assert result is not None
    assert len(result.upstreams) == 1
    assert result.upstreams[0].dataset == (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,my_space.v_fact,PROD)"
    )


def test_schema_field_parent_extracts_dataset_urn():
    """``_schema_field_parent`` returns the inner dataset URN of a schemaField
    URN, and returns non-schemaField input unchanged (the current contract)."""
    src = _bl_source("schema-field-parent")

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,inst.space.obj,PROD)"
    )
    schema_field_urn = f"urn:li:schemaField:({dataset_urn},COL)"
    assert src._schema_field_parent(schema_field_urn) == dataset_urn

    # Edge case: a non-schemaField URN is returned unchanged.
    assert src._schema_field_parent(dataset_urn) == dataset_urn
    assert src._schema_field_parent("not-a-urn") == "not-a-urn"


def test_report_api_call_aggregates_per_endpoint():
    """report_api_call must accumulate count/total/avg/max per operation."""
    report = SapDatasphereReport()
    report.report_api_call("csn_fetch", 0.05)
    report.report_api_call("csn_fetch", 0.05)
    report.report_api_call("csn_fetch", 0.20)

    stats = report.api_timings["csn_fetch"]
    assert stats.count == 3
    assert stats.total_seconds == pytest.approx(0.30)
    assert stats.max_seconds == pytest.approx(0.20)
    assert stats.avg_seconds == pytest.approx(0.10)


def test_report_api_call_avg_seconds_zero_when_no_calls():
    """avg_seconds must not divide by zero for an unused stats bucket."""

    assert ApiCallStats().avg_seconds == 0.0


def test_report_slowest_api_calls_keeps_largest_and_caps_at_ten():
    """The slowest-N tracker keeps only the 10 largest individual calls and drops
    the smallest once full."""
    report = SapDatasphereReport()
    for i in range(1, 16):
        report.report_api_call("csn_fetch", i * 0.01, url=f"http://x/{i}")

    # Capped at 10.
    assert len(report.slowest_api_calls) == 10
    assert len(report._slowest_api_calls_heap) == 10

    # The smallest retained call corresponds to the 6th-fastest (0.06s); the four
    # fastest (0.01..0.05) were dropped.
    retained_seconds = sorted(s for s, _op, _u in report._slowest_api_calls_heap)
    assert retained_seconds[0] == pytest.approx(0.06)
    assert retained_seconds[-1] == pytest.approx(0.15)

    # Human-readable list is sorted slowest-first.
    assert report.slowest_api_calls[0].startswith("csn_fetch: 150ms")


def test_report_api_timings_excluded_from_as_obj_underscore_fields():
    """The underscore-prefixed heap field must not leak into the serialized report;
    the public api_timings / slowest_api_calls must render."""
    report = SapDatasphereReport()
    report.report_api_call("edmx_fetch", 0.03, url="http://x/$metadata")
    obj = report.as_obj()
    assert "_slowest_api_calls_heap" not in obj
    assert "_SLOWEST_N" not in obj
    assert "api_timings" in obj
    assert "slowest_api_calls" in obj


def test_schema_fields_from_csn_recovers_analytic_model_schema():
    """Analytic models expose no OData ``$metadata`` URL, so the EDMX path yields
    nothing. Their schema is recovered from the CSN ``elements`` map instead —
    measures/attributes become schema fields. Mirrors the analytic-model CSN shape
    observed on the live tenant (elements present, no relational metadata URL)."""
    src = _bl_source("csn-schema-am")
    csn_def = {
        "kind": "entity",
        "elements": {
            "revenue": {"type": "cds.Decimal", "@EndUserText.label": "Revenue"},
            "region": {"type": "cds.String", "length": 20},
        },
    }
    fields = src._schema_fields_from_csn("S1", "AM_X", csn_def)
    assert fields is not None
    assert {f.fieldPath for f in fields} == {"revenue", "region"}
    assert src.report.assets_schema_from_csn == 1


def test_schema_fields_from_csn_returns_none_for_base_table_shape():
    """A CSN definition with no ``elements`` map (query-only view / degenerate
    shape) yields no fields and does not bump the CSN-schema counter."""
    src = _bl_source("csn-schema-none")
    assert src._schema_fields_from_csn("S1", "V_X", {"kind": "entity"}) is None
    assert src.report.assets_schema_from_csn == 0


def test_schema_fields_from_csn_applies_column_pattern():
    """``column_pattern`` filtering is applied on the CSN path for parity with the
    EDMX ``_decorate_fields`` path."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "column_pattern": {"deny": ["^secret_.*"]},
        }
    )
    src = SapDatasphereSource(PipelineContext(run_id="csn-schema-colfilter"), cfg)
    csn_def = {
        "elements": {
            "keep_me": {"type": "cds.String"},
            "secret_ssn": {"type": "cds.String"},
        },
    }
    fields = src._schema_fields_from_csn("S1", "AM_X", csn_def)
    assert fields is not None
    assert {f.fieldPath for f in fields} == {"keep_me"}
    assert src.report.columns_filtered == 1


def test_data_flow_skips_lineage_on_unscanned_datasphere_target(
    requests_mock,
):
    """A Data Flow whose target is a Datasphere-platform object we never scanned
    must NOT get a dataset-level UpstreamLineage: writing that aspect keyed on the
    target *materializes* it (is_primary_source=False only suppresses Status, not
    creation/search-visibility), leaving a bare phantom dataset under the space.
    The DataJob IO still carries the source->job->target lineage, and the skip is
    recorded in the report."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_data_flows": True,
        }
    )
    ctx = PipelineContext(run_id="test-flow-downstream-lineage")

    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows",
        json=[{"technicalName": "MY_DATA_FLOW"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows/MY_DATA_FLOW",
        json={
            "dataflows": {
                "MY_DATA_FLOW": {
                    "contents": {
                        "processes": {
                            "p1": {
                                "component": "com.sap.dataflow.table.consumer",
                                "metadata": {
                                    "config": {
                                        "dwcEntity": "SRC_TABLE",
                                        "hanaConnection": {"connectionID": "$DWC"},
                                    }
                                },
                            },
                            "p2": {
                                "component": "com.sap.dataflow.table.producer",
                                "metadata": {
                                    "config": {
                                        "dwcEntity": "TGT_TABLE",
                                        "hanaConnection": {"connectionID": "$DWC"},
                                        "attributeMappings": [
                                            {
                                                "target": "OUT_COL",
                                                "expression": '"IN_COL"',
                                            }
                                        ],
                                    }
                                },
                            },
                        }
                    }
                }
            }
        },
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    tgt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.tgt_table,PROD)"

    # (1) The flow itself is still emitted as a DataJob with its IO — the
    # pipeline lineage source->job->target is preserved via the job's inlets/
    # outlets, which reference the target without materializing it.
    assert any(
        aspect_of(wu).__class__.__name__ == "DataJobInputOutputClass"
        for wu in workunits
    ), "Expected a DataJobInputOutput aspect for the data flow"

    # (2) No dataset-level aspect (UpstreamLineage or Status) is written onto the
    # unscanned Datasphere target, so it is never materialized as a phantom.
    assert not [
        wu
        for wu in workunits
        if entity_urn_of(wu) == tgt_urn
        and aspect_of(wu).__class__.__name__ in ("UpstreamLineageClass", "StatusClass")
    ], "Unscanned Datasphere flow target must not be materialized"

    # (3) The skip is surfaced in the report for operator visibility.
    assert tgt_urn in list(source.report.flow_targets_skipped_unscanned)


def test_data_flow_emits_downstream_lineage_for_scanned_target(requests_mock):
    """The mirror of the skip case: when the flow target *is* a Datasphere object
    we scan this run (a Local Table here), it is a real catalog entity, so its
    dataset-level UpstreamLineage is emitted — as a secondary edge so we don't
    re-own an entity the Local-Table path already owns."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_data_flows": True,
            "include_local_tables": True,
        }
    )
    ctx = PipelineContext(run_id="test-flow-scanned-target")
    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{base}/api/v1/datasphere/spaces/S1/connections", json=[])
    # The flow target TGT_TABLE is also discovered + emitted as a Local Table,
    # so it becomes a scanned, first-class dataset the flow lineage can land on.
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/localtables",
        json=[{"technicalName": "TGT_TABLE"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/localtables/TGT_TABLE",
        json={
            "definitions": {
                "TGT_TABLE": {
                    "kind": "entity",
                    "elements": {"OUT_COL": {"type": "cds.String", "length": 10}},
                }
            }
        },
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows",
        json=[{"technicalName": "MY_DATA_FLOW"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows/MY_DATA_FLOW",
        json=_data_flow_payload("MY_DATA_FLOW", "SRC_TABLE"),
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    tgt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.tgt_table,PROD)"
    src_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.src_table,PROD)"

    downstream_wus = [
        wu
        for wu in workunits
        if entity_urn_of(wu) == tgt_urn
        and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(downstream_wus) == 1, (
        "A scanned flow target must get its dataset-level UpstreamLineage; "
        f"got {len(downstream_wus)}"
    )
    lineage = aspect_as(downstream_wus[0], UpstreamLineageClass)
    assert [u.dataset for u in lineage.upstreams] == [src_urn]
    # Secondary, so the Local-Table path stays the owner of the target entity.
    assert downstream_wus[0].is_primary_source is False
    assert tgt_urn not in list(source.report.flow_targets_skipped_unscanned)


def _data_flow_payload(name: str, src_object: str) -> dict:
    """A minimal data flow reading src_object -> TGT_TABLE with one column map."""
    return {
        "dataflows": {
            name: {
                "contents": {
                    "processes": {
                        "p1": {
                            "component": "com.sap.dataflow.table.consumer",
                            "metadata": {
                                "config": {
                                    "dwcEntity": src_object,
                                    "hanaConnection": {"connectionID": "$DWC"},
                                }
                            },
                        },
                        "p2": {
                            "component": "com.sap.dataflow.table.producer",
                            "metadata": {
                                "config": {
                                    "dwcEntity": "TGT_TABLE",
                                    "hanaConnection": {"connectionID": "$DWC"},
                                    "attributeMappings": [
                                        {
                                            "target": "OUT_COL",
                                            "expression": f'"{src_object}_COL"',
                                        }
                                    ],
                                }
                            },
                        },
                    }
                }
            }
        }
    }


def test_multiple_flows_to_same_target_merge_into_one_lineage(requests_mock):
    """Two data flows writing to the same target must merge into one
    UpstreamLineage: each emits a full aspect on the shared target, so without
    aggregation the second would overwrite the first and drop its edges."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_data_flows": True,
            "include_local_tables": True,
        }
    )
    ctx = PipelineContext(run_id="test-flow-merge")

    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/spaces/S1/connections",
        json=[],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/localtables",
        json=[{"technicalName": "TGT_TABLE"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/localtables/TGT_TABLE",
        json={
            "definitions": {
                "TGT_TABLE": {
                    "kind": "entity",
                    "elements": {"OUT_COL": {"type": "cds.String", "length": 10}},
                }
            }
        },
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows",
        json=[{"technicalName": "FLOW_A"}, {"technicalName": "FLOW_B"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows/FLOW_A",
        json=_data_flow_payload("FLOW_A", "SRC_A"),
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows/FLOW_B",
        json=_data_flow_payload("FLOW_B", "SRC_B"),
    )

    source = SapDatasphereSource(ctx, cfg)
    workunits = list(source.get_workunits())

    tgt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.tgt_table,PROD)"
    src_a = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.src_a,PROD)"
    src_b = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.src_b,PROD)"

    downstream_wus = [
        wu
        for wu in workunits
        if entity_urn_of(wu) == tgt_urn
        and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(downstream_wus) == 1, (
        "Both flows must merge into a single UpstreamLineage on the shared target; "
        f"got {len(downstream_wus)}"
    )
    lineage = aspect_as(downstream_wus[0], UpstreamLineageClass)
    assert {u.dataset for u in lineage.upstreams} == {src_a, src_b}
    assert downstream_wus[0].is_primary_source is False
    # Column edges from both flows survive the merge (one per source).
    assert lineage.fineGrainedLineages is not None
    assert len(lineage.fineGrainedLineages) == 2


def _flow_source(cfg_overrides: Optional[Dict] = None) -> SapDatasphereSource:
    cfg_dict: Dict = {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    cfg_dict.update(cfg_overrides or {})
    cfg = SapDatasphereConfig.model_validate(cfg_dict)
    source = SapDatasphereSource(PipelineContext(run_id="test-flow-urn"), cfg)
    # Pre-seed the per-space resolver so no live connections call is made.
    source._resolvers["SAP_BW"] = PlatformMappingResolver(cfg, connections_by_name={})
    return source


def test_resolve_flow_endpoint_urn_external_bigquery_qualified_and_case_preserved():
    """An external BigQuery replication-flow target must be qualified as
    `project.dataset.table` (project from the per-connection `database`, dataset
    from the flow's container) and keep its source case so it stitches to the
    BigQuery connector."""
    source = _flow_source(
        {
            "connection_to_platform_map": {
                "BQ_CONN": {
                    "platform": "bigquery",
                    "convert_urns_to_lowercase": False,
                    "database": "my-gcp-project",
                }
            }
        }
    )
    endpoint = FlowEndpoint(
        object_name="MY_TABLE",
        is_local=False,
        connection="BQ_CONN",
        connection_type="BIGQUERY",
        container="/staging",
    )
    urn = source._resolve_flow_endpoint_urn("SAP_BW", endpoint)
    assert urn == (
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,"
        "my-gcp-project.staging.MY_TABLE,PROD)"
    )


def test_resolve_flow_endpoint_urn_local_target_routes_to_sap_datasphere():
    """A $DWC (managed) endpoint is emitted on the sap-datasphere platform,
    space-qualified and lowercased per the top-level flag — not treated as an
    external HANA table."""
    source = _flow_source()
    endpoint = FlowEndpoint(object_name="MY_TABLE_CS", is_local=True)
    urn = source._resolve_flow_endpoint_urn("SAP_BW", endpoint)
    assert urn == (
        "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,sap_bw.my_table_cs,PROD)"
    )


def test_source_excludes_global_lowercase_processor():
    """The connector applies casing per-platform, so the framework's global
    AutoLowercaseUrnsProcessor (which would flatten every URN and defeat the
    per-platform override) must be excluded."""
    source = _flow_source()
    excluded = source.get_excluded_workunit_processors()
    assert source_module.AutoLowercaseUrnsProcessor in excluded


def test_resolve_flow_endpoint_urn_unresolved_endpoint_increments_counter():
    """An external flow endpoint whose connection can't be mapped yields no URN
    and is recorded on the report so operators see the dropped edge."""
    source = _flow_source()
    endpoint = FlowEndpoint(
        object_name="ORPHAN",
        is_local=False,
        connection="MYSTERY_CONN",
        connection_type="SNOWFLAKE",
    )
    assert source._resolve_flow_endpoint_urn("SAP_BW", endpoint) is None
    assert len(source.report.flow_endpoints_unresolved) == 1


class _FakeGraph:
    def __init__(self, urns: List[str]) -> None:
        self._urns = urns

    def get_urns_by_filter(self, **kwargs: object) -> List[str]:
        return list(self._urns)


def test_resolve_flow_endpoint_urn_graph_rewrites_to_physical_case():
    """With graph resolution on, an external target whose logical (lower-cased)
    leaf doesn't match the physical BigQuery table is rewritten to the real URN
    so the edge stitches, and the fix is counted on the report."""
    source = _flow_source(
        {
            "resolve_external_urns_via_graph": True,
            "connection_to_platform_map": {
                "BQ_CONN": {
                    "platform": "bigquery",
                    "convert_urns_to_lowercase": False,
                    "database": "my-gcp-project",
                }
            },
        }
    )
    source.ctx.graph = cast(
        DataHubGraph,
        _FakeGraph(
            [
                "urn:li:dataset:(urn:li:dataPlatform:bigquery,"
                "my-gcp-project.staging.ZC_FND_MDM_ZMBEW,PROD)"
            ]
        ),
    )
    endpoint = FlowEndpoint(
        object_name="zc_fnd_mdm_zmbew",
        is_local=False,
        connection="BQ_CONN",
        connection_type="BIGQUERY",
        container="/staging",
    )
    urn = source._resolve_flow_endpoint_urn("SAP_BW", endpoint)
    assert urn == (
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,"
        "my-gcp-project.staging.ZC_FND_MDM_ZMBEW,PROD)"
    )
    assert source.report.external_lineage_graph_resolved == 1


def test_resolve_flow_endpoint_urn_graph_enabled_but_no_graph_warns():
    """The feature is a no-op (and warns once) when enabled without a graph; the
    endpoint keeps its raw candidate URN."""
    source = _flow_source(
        {
            "resolve_external_urns_via_graph": True,
            "connection_to_platform_map": {
                "BQ_CONN": {
                    "platform": "bigquery",
                    "convert_urns_to_lowercase": False,
                    "database": "my-gcp-project",
                }
            },
        }
    )
    assert source.ctx.graph is None
    endpoint = FlowEndpoint(
        object_name="zc_fnd_mdm_zmbew",
        is_local=False,
        connection="BQ_CONN",
        connection_type="BIGQUERY",
        container="/staging",
    )
    urn = source._resolve_flow_endpoint_urn("SAP_BW", endpoint)
    assert urn == (
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,"
        "my-gcp-project.staging.zc_fnd_mdm_zmbew,PROD)"
    )
    assert source.report.external_lineage_graph_resolved == 0


def test_remote_table_upstream_unresolved_connection_increments_counter():
    """A remote table whose @DataWarehouse.remote connection isn't mapped emits
    no upstream lineage aspect, but the miss is counted (the dataset itself still
    emits — asserted in the end-to-end test below)."""
    source = _flow_source()
    resolver = source._resolvers["SAP_BW"]
    definition = {
        "@DataWarehouse.remote.connection": "MYSTERY_CONN",
        "@DataWarehouse.remote.entity": "SCHEMA\x7fTABLE",
    }
    aspect = source._remote_table_upstream(
        "SAP_BW", "RT_X", definition, resolver, None, "urn:li:dataset:(x,y,PROD)"
    )
    assert aspect is None
    assert len(source.report.remote_table_source_unresolved) == 1


def _replication_flow_definition() -> Dict:
    # Two independent 1:1 copy tasks (no attributeMappings). Source system is an
    # ABAP connection, target an external BigQuery project — the case the unit
    # parser tests can't exercise (URN assembly + casing happen in the source).
    return {
        "replicationflows": {
            "MY_REPL": {
                "contents": {
                    "sourceSystem": [
                        {
                            "connectionId": "SRC_CONN",
                            "connectionType": "ABAP",
                            "container": "/CDS",
                        }
                    ],
                    "targetSystem": [
                        {
                            "connectionId": "BQ_CONN",
                            "connectionType": "BIGQUERY",
                            "container": "/staging",
                        }
                    ],
                    "replicationTasks": [
                        {
                            "sourceObject": {"name": "SRC1"},
                            "targetObject": {"name": "TGT1"},
                        },
                        {
                            "sourceObject": {"name": "SRC2"},
                            "targetObject": {"name": "TGT2"},
                        },
                    ],
                }
            }
        }
    }


def test_replication_flow_pairs_targets_and_qualifies_external_urns(requests_mock):
    """End-to-end: a replication flow with two independent copy tasks must
    attribute each target only to its own source (not the flow-wide cross
    product), and assemble external URNs as [database.]container.object with the
    per-platform casing so they stitch to the sibling connectors."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_replication_flows": True,
            "connection_to_platform_map": {
                # ABAP source: lowercased (connector default) so it merges with
                # the ABAP connector's case-insensitive URNs.
                "SRC_CONN": {"platform": "abap"},
                # BigQuery target: case preserved + a manual project id the API
                # omits, so the URN is project.dataset.table.
                "BQ_CONN": {
                    "platform": "bigquery",
                    "convert_urns_to_lowercase": False,
                    "database": "my-gcp-project",
                },
            },
        }
    )
    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{base}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/replicationflows",
        json=[{"technicalName": "MY_REPL"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/replicationflows/MY_REPL",
        json=_replication_flow_definition(),
    )

    source = SapDatasphereSource(PipelineContext(run_id="repl-e2e"), cfg)
    workunits = list(source.get_workunits())

    tgt1 = (
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my-gcp-project.staging.TGT1,PROD)"
    )
    tgt2 = (
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my-gcp-project.staging.TGT2,PROD)"
    )
    src1 = "urn:li:dataset:(urn:li:dataPlatform:abap,cds.src1,PROD)"
    src2 = "urn:li:dataset:(urn:li:dataPlatform:abap,cds.src2,PROD)"

    def _upstreams_of(target_urn: str) -> set:
        wus = [
            wu
            for wu in workunits
            if entity_urn_of(wu) == target_urn
            and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
        ]
        assert len(wus) == 1, f"expected one UpstreamLineage on {target_urn}"
        return {u.dataset for u in aspect_as(wus[0], UpstreamLineageClass).upstreams}

    # Each target is paired with its own source only, not the flow-wide cross product.
    assert _upstreams_of(tgt1) == {src1}
    assert _upstreams_of(tgt2) == {src2}

    assert any(
        aspect_of(wu).__class__.__name__ == "DataJobInputOutputClass"
        for wu in workunits
    )

    # Per-task split: each replication task becomes its own DataJob named after
    # the target it produces (never after the flow), so the flow's DataFlow node
    # holds one task per pair instead of a single job duplicating the flow name.
    flow_urn = "urn:li:dataFlow:(sap-datasphere,s1.my_repl,PROD)"
    job_urns = {
        entity_urn_of(wu)
        for wu in workunits
        if aspect_of(wu).__class__.__name__ == "DataJobInputOutputClass"
    }
    assert job_urns == {
        f"urn:li:dataJob:({flow_urn},tgt1)",
        f"urn:li:dataJob:({flow_urn},tgt2)",
    }
    assert f"urn:li:dataJob:({flow_urn},my_repl)" not in job_urns
    # Each task carries only its own paired target as its single outlet.
    for wu in workunits:
        if aspect_of(wu).__class__.__name__ != "DataJobInputOutputClass":
            continue
        io = aspect_of(wu)
        assert len(io.outputDatasets) == 1  # type: ignore[attr-defined]


def _same_name_replication_flow_definition() -> Dict:
    # The common real-world shape: a task replicates an object to a same-named
    # target (CUSTOMER -> CUSTOMER). Source and target share the object name, so
    # a single name->urn map would clobber the input URN with the output's and
    # drop the target's downstream lineage.
    return {
        "replicationflows": {
            "MY_REPL": {
                "contents": {
                    "sourceSystem": [
                        {
                            "connectionId": "SRC_CONN",
                            "connectionType": "ABAP",
                            "container": "/CDS",
                        }
                    ],
                    "targetSystem": [
                        {
                            "connectionId": "BQ_CONN",
                            "connectionType": "BIGQUERY",
                            "container": "/staging",
                        }
                    ],
                    "replicationTasks": [
                        {
                            "sourceObject": {"name": "CUSTOMER"},
                            "targetObject": {"name": "CUSTOMER"},
                        },
                    ],
                }
            }
        }
    }


def test_replication_flow_same_named_target_keeps_downstream_lineage(requests_mock):
    """Regression: when a task's source and target share an object name, the
    target's paired-source lookup must still resolve to the (different-platform)
    source URN and emit downstream lineage — not collapse to a self-edge and get
    dropped by the self-edge guard."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_replication_flows": True,
            "connection_to_platform_map": {
                "SRC_CONN": {"platform": "abap"},
                "BQ_CONN": {
                    "platform": "bigquery",
                    "convert_urns_to_lowercase": False,
                    "database": "my-gcp-project",
                },
            },
        }
    )
    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{base}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/replicationflows",
        json=[{"technicalName": "MY_REPL"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/replicationflows/MY_REPL",
        json=_same_name_replication_flow_definition(),
    )

    source = SapDatasphereSource(PipelineContext(run_id="repl-samename"), cfg)
    workunits = list(source.get_workunits())

    target = (
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,"
        "my-gcp-project.staging.CUSTOMER,PROD)"
    )
    src = "urn:li:dataset:(urn:li:dataPlatform:abap,cds.customer,PROD)"
    wus = [
        wu
        for wu in workunits
        if entity_urn_of(wu) == target
        and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(wus) == 1, "same-named target must still get downstream lineage"
    assert {u.dataset for u in aspect_as(wus[0], UpstreamLineageClass).upstreams} == {
        src
    }


def _remote_table_csn(connection: str) -> Dict:
    return {
        "definitions": {
            "RT1": {
                "kind": "entity",
                "@DataWarehouse.remote.connection": connection,
                "@DataWarehouse.remote.entity": "MYSCHEMA\x7fMYTABLE",
                "elements": {
                    "COL_A": {"type": "cds.String", "length": 10},
                    "COL_B": {"type": "cds.hana.TINYINT"},
                },
            }
        }
    }


def _mock_remote_table_space(requests_mock: rm.Mocker, connection: str) -> str:
    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{base}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables",
        json=[{"technicalName": "RT1"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables/RT1",
        json=_remote_table_csn(connection),
    )
    return base


def test_remote_table_end_to_end_emits_subtype_and_copy_edge(requests_mock):
    """The remote-table orchestration must emit the proxy Dataset on
    sap-datasphere with the Remote Table subtype and a COPY upstream to the
    mapped external table (case preserved for HANA), incrementing the counters."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_remote_tables": True,
            "connection_to_platform_map": {
                "HANA_CONN": {"platform": "hana", "convert_urns_to_lowercase": False},
            },
        }
    )
    _mock_remote_table_space(requests_mock, connection="HANA_CONN")

    source = SapDatasphereSource(PipelineContext(run_id="rt-e2e"), cfg)
    workunits = list(source.get_workunits())

    rt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.rt1,PROD)"
    upstream = "urn:li:dataset:(urn:li:dataPlatform:hana,MYSCHEMA.MYTABLE,PROD)"

    subtypes = [
        aspect_as(wu, SubTypesClass).typeNames
        for wu in workunits
        if entity_urn_of(wu) == rt_urn
        and aspect_of(wu).__class__.__name__ == "SubTypesClass"
    ]
    assert subtypes and "Remote Table" in subtypes[0]

    lineage_wus = [
        wu
        for wu in workunits
        if entity_urn_of(wu) == rt_urn
        and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert len(lineage_wus) == 1
    lineage = aspect_as(lineage_wus[0], UpstreamLineageClass)
    assert [u.dataset for u in lineage.upstreams] == [upstream]
    assert lineage.upstreams[0].type == DatasetLineageTypeClass.COPY

    assert source.report.remote_tables_scanned == 1
    assert source.report.remote_tables_emitted == 1


def test_remote_table_end_to_end_unmapped_connection_still_emits_dataset(
    requests_mock,
):
    """When the external connection can't be mapped the proxy Dataset must still
    emit (so the entity isn't lost), but with no upstream lineage aspect and the
    unresolved-source counter incremented."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_remote_tables": True,
        }
    )
    _mock_remote_table_space(requests_mock, connection="UNMAPPED_CONN")

    source = SapDatasphereSource(PipelineContext(run_id="rt-e2e-degraded"), cfg)
    workunits = list(source.get_workunits())

    rt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.rt1,PROD)"
    assert any(
        entity_urn_of(wu) == rt_urn
        and aspect_of(wu).__class__.__name__ == "SubTypesClass"
        for wu in workunits
    )
    assert not [
        wu
        for wu in workunits
        if entity_urn_of(wu) == rt_urn
        and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]
    assert source.report.remote_tables_emitted == 1
    assert len(source.report.remote_table_source_unresolved) == 1


def _mock_flow_space_base(requests_mock: rm.Mocker) -> str:
    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "Space 1"}]},
    )
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={"value": []},
    )
    requests_mock.get(f"{base}/api/v1/datasphere/spaces/S1/connections", json=[])
    return base


def test_flow_non_object_body_is_reported_and_does_not_abort_remaining_flows(
    requests_mock,
):
    """A flow whose fetch returns a valid-JSON-but-non-object body (e.g. a list)
    must be routed to flows_unparseable, not raise AttributeError and abort the
    rest of the space. A following well-formed flow must still be emitted."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_data_flows": True,
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows",
        json=[{"technicalName": "BAD_FLOW"}, {"technicalName": "GOOD_FLOW"}],
    )
    # 200 with a JSON array body — not the expected {"dataflows": {...}} object.
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows/BAD_FLOW",
        json=[1, 2, 3],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows/GOOD_FLOW",
        json=_data_flow_payload("GOOD_FLOW", "SRC_TABLE"),
    )

    source = SapDatasphereSource(PipelineContext(run_id="flow-unparseable"), cfg)
    workunits = list(source.get_workunits())

    assert "S1.dataflows.BAD_FLOW" in list(source.report.flows_unparseable)
    assert source.report.data_flows_scanned == 2
    assert source.report.data_flows_emitted == 1
    assert any(
        aspect_of(wu).__class__.__name__ == "DataJobInputOutputClass"
        for wu in workunits
    ), "The well-formed flow after the bad one must still emit a DataJob"


def test_flow_list_request_exception_is_reported_and_degrades(requests_mock):
    """A transport error listing a flow type must be recorded as a failure (so
    stale-entity removal is suppressed) and let ingestion continue, not crash the run."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_data_flows": True,
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows",
        exc=requests.exceptions.ConnectionError,
    )

    source = SapDatasphereSource(PipelineContext(run_id="flow-list-fail"), cfg)
    list(source.get_workunits())

    failures = [(f.title or "", f.message) for f in source.report.failures]
    assert any(
        title == "Incomplete SAP Datasphere object listing" and "dataflows" in message
        for title, message in failures
    ), f"Expected an incomplete-listing failure for dataflows; got: {failures}"


def test_remote_table_list_request_exception_is_reported_and_degrades(requests_mock):
    """A transport error listing Remote Tables must be recorded as a failure, so stale-
    entity removal is suppressed rather than soft-deleting the unlisted tables."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_remote_tables": True,
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables",
        exc=requests.exceptions.ConnectionError,
    )

    source = SapDatasphereSource(PipelineContext(run_id="rt-list-fail"), cfg)
    list(source.get_workunits())

    failures = [(f.title or "", f.message) for f in source.report.failures]
    assert any(
        title == "Incomplete SAP Datasphere object listing"
        and "remotetables" in message
        for title, message in failures
    ), f"Expected an incomplete-listing failure for remotetables; got: {failures}"


def test_remote_table_managed_connection_unresolvable_skips_space(requests_mock):
    """When the _managed connection is disabled, Remote Tables can't be emitted
    (their proxy lives in managed HANA); the space is skipped with a warning and
    no per-table CSN fetch happens."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_remote_tables": True,
            "connection_to_platform_map": {
                "_managed": {"platform": "hana", "enabled": False},
            },
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables",
        json=[{"technicalName": "RT1"}],
    )

    source = SapDatasphereSource(PipelineContext(run_id="rt-managed-unresolved"), cfg)
    workunits = list(source.get_workunits())

    titles = [w.title or "" for w in source.report.warnings]
    assert "Cannot emit Remote Tables — _managed connection unresolvable" in titles
    assert source.report.remote_tables_emitted == 0
    assert not any(
        aspect_of(wu).__class__.__name__ == "SubTypesClass"
        and "Remote Table" in aspect_as(wu, SubTypesClass).typeNames
        for wu in workunits
    )


def test_asset_pattern_filters_flows_and_remote_tables(requests_mock):
    """asset_pattern.deny must drop matching flow objects and remote tables before
    their definitions are fetched (a denied entry's detail endpoint is never hit,
    which requests_mock would flag as an unmocked call), leaving only allowed
    objects scanned/emitted."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_data_flows": True,
            "include_remote_tables": True,
            "asset_pattern": {"deny": ["^SKIP_.*"]},
            "connection_to_platform_map": {
                "HANA_CONN": {"platform": "hana", "convert_urns_to_lowercase": False},
            },
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows",
        json=[{"technicalName": "SKIP_FLOW"}, {"technicalName": "KEEP_FLOW"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/dataflows/KEEP_FLOW",
        json=_data_flow_payload("KEEP_FLOW", "SRC_TABLE"),
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables",
        json=[{"technicalName": "SKIP_RT"}, {"technicalName": "RT1"}],
    )
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables/RT1",
        json=_remote_table_csn("HANA_CONN"),
    )

    source = SapDatasphereSource(PipelineContext(run_id="pattern-filter"), cfg)
    list(source.get_workunits())

    # Only the allowed entries are scanned; the denied ones never reach fetch.
    assert source.report.data_flows_scanned == 1
    assert source.report.data_flows_emitted == 1
    assert source.report.remote_tables_scanned == 1
    assert source.report.remote_tables_emitted == 1


def test_list_spaces_transport_error_is_reported_and_emits_no_entities(requests_mock):
    """A transport error enumerating spaces (the root listing) must be recorded
    as a failure and yield zero spaces — never a silent empty 'success' that
    would both mask a broken run and let stateful ingestion soft-delete every
    prior entity."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    base = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{base}/api/v1/datasphere/consumption/catalog/spaces",
        exc=requests.exceptions.ConnectionError,
    )

    source = SapDatasphereSource(PipelineContext(run_id="spaces-list-fail"), cfg)
    list(source.get_workunits())

    titles = [f.title or "" for f in source.report.failures]
    assert "Failed to list spaces" in titles
    assert source.report.spaces_scanned == 0


def test_local_table_list_request_exception_is_reported_and_degrades(requests_mock):
    """A transport error listing Local Tables must be recorded as a failure (so stale-
    entity removal is suppressed) and let ingestion continue (mirrors flows / remote
    tables)."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_local_tables": True,
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/localtables",
        exc=requests.exceptions.ConnectionError,
    )

    source = SapDatasphereSource(PipelineContext(run_id="lt-list-fail"), cfg)
    list(source.get_workunits())

    failures = [(f.title or "", f.message) for f in source.report.failures]
    assert any(
        title == "Incomplete SAP Datasphere object listing" and "localtables" in message
        for title, message in failures
    ), f"Expected an incomplete-listing failure for localtables; got: {failures}"


def test_local_table_managed_connection_unresolvable_skips_space(requests_mock):
    """When the _managed connection is disabled, Local Tables can't be emitted
    (they live in managed HANA); the space is skipped with a warning and no
    per-table CSN fetch happens (the LT1 detail endpoint is intentionally
    unmocked, so a fetch would surface as an unmocked-call error)."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_local_tables": True,
            "connection_to_platform_map": {
                "_managed": {"platform": "hana", "enabled": False},
            },
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/localtables",
        json=[{"technicalName": "LT1"}],
    )

    source = SapDatasphereSource(PipelineContext(run_id="lt-managed-unresolved"), cfg)
    list(source.get_workunits())

    titles = [w.title or "" for w in source.report.warnings]
    assert "Cannot emit Local Tables — _managed connection unresolvable" in titles
    assert source.report.local_tables_emitted == 0


def test_remote_table_200_without_definition_is_reported_not_silent(requests_mock):
    """A Remote Table whose CSN fetch returns 200 but carries no definition for
    the table must be recorded (counter + warning) rather than emitting a silent
    bare stub — federated lineage is the whole point of a remote table. The
    proxy Dataset still emits, but with no upstream lineage."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_remote_tables": True,
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables",
        json=[{"technicalName": "RT1"}],
    )
    # 200 OK but the CSN has no definition for RT1.
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables/RT1",
        json={"definitions": {}},
    )

    source = SapDatasphereSource(PipelineContext(run_id="rt-no-def"), cfg)
    workunits = list(source.get_workunits())

    titles = [w.title or "" for w in source.report.warnings]
    assert "Remote Table emitted without schema or lineage" in titles
    assert "S1.RT1" in list(source.report.remote_tables_csn_unparseable)
    assert source.report.remote_tables_emitted == 1

    rt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.rt1,PROD)"
    assert not [
        wu
        for wu in workunits
        if entity_urn_of(wu) == rt_urn
        and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]


def test_remote_table_parseable_csn_no_remote_annotation_is_reported(requests_mock):
    """A Remote Table whose CSN parses but carries no @DataWarehouse.remote.*
    annotations must be recorded on remote_tables_missing_remote_annotation with a
    warning, not silently emit a lineage-less stub."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_remote_tables": True,
        }
    )
    base = _mock_flow_space_base(requests_mock)
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables",
        json=[{"technicalName": "RT1"}],
    )
    # 200 OK, definition present with columns, but NO @DataWarehouse.remote.*
    # annotations — so parse_remote_table_source yields no federated origin.
    requests_mock.get(
        f"{base}/dwaas-core/api/v1/spaces/S1/remotetables/RT1",
        json={
            "definitions": {
                "RT1": {
                    "kind": "entity",
                    "elements": {"COL_A": {"type": "cds.String", "length": 10}},
                }
            }
        },
    )

    source = SapDatasphereSource(PipelineContext(run_id="rt-no-annotation"), cfg)
    workunits = list(source.get_workunits())

    assert "S1.RT1" in list(source.report.remote_tables_missing_remote_annotation)
    titles = [w.title or "" for w in source.report.warnings]
    assert "Remote Table has no federated source annotation" in titles
    assert source.report.remote_tables_emitted == 1

    rt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.rt1,PROD)"
    assert not [
        wu
        for wu in workunits
        if entity_urn_of(wu) == rt_urn
        and aspect_of(wu).__class__.__name__ == "UpstreamLineageClass"
    ]


def test_incremental_lineage_emits_upstream_as_patch(requests_mock):
    """With incremental_lineage=True the UpstreamLineageClass MCP must become a
    PATCH so it merges with (not overwrites) a sibling connector's lineage. It's
    wired via the base get_workunit_processors, so the connector must not override
    get_workunits."""
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": "https://myco.eu10.hcs.cloud.sap",
            "token": "tok",
            "include_remote_tables": True,
            "incremental_lineage": True,
            "connection_to_platform_map": {
                "HANA_CONN": {"platform": "hana", "convert_urns_to_lowercase": False},
            },
        }
    )
    _mock_remote_table_space(requests_mock, connection="HANA_CONN")

    source = SapDatasphereSource(PipelineContext(run_id="rt-incremental"), cfg)
    workunits = list(source.get_workunits())

    rt_urn = "urn:li:dataset:(urn:li:dataPlatform:sap-datasphere,s1.rt1,PROD)"
    patch_wus = [
        wu
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.entityUrn == rt_urn
        and wu.metadata.aspectName == "upstreamLineage"
        and wu.metadata.changeType == ChangeTypeClass.PATCH
    ]
    assert patch_wus, (
        "Expected upstreamLineage emitted as a PATCH when incremental_lineage=True"
    )
    # And it must NOT also emit a full (overwriting) UpstreamLineageClass MCPW.
    assert not [
        wu
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.entityUrn == rt_urn
        and isinstance(wu.metadata.aspect, UpstreamLineageClass)
    ]


def test_source_does_not_override_get_workunits():
    """Regression guard for the incremental_lineage wiring: the connector must
    emit via get_workunits_internal so the base get_workunits threads emissions
    through get_workunit_processors() (auto_incremental_lineage, stale-entity
    removal). Overriding get_workunits directly would silently disable them."""
    defining_class = next(
        cls for cls in SapDatasphereSource.__mro__ if "get_workunits" in cls.__dict__
    )
    assert defining_class is not SapDatasphereSource


def _am_source(run_id: str) -> SapDatasphereSource:
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id=run_id), cfg)
    return source


def _stub_view_fetch(
    source: SapDatasphereSource, elements_by_view: Dict[str, JsonDict]
) -> List[str]:
    # Serves `elements_by_view[technical_name]` as a view's CSN and records each
    # fetch as "space/technical_name".
    calls: List[str] = []

    def _fetch(
        space: str,
        object_type: str,
        technical_name: str,
        _try_alternate: bool = True,
    ) -> Optional[JsonDict]:
        calls.append(f"{space}/{technical_name}")
        elements = elements_by_view.get(technical_name)
        if elements is None:
            return None
        return {"definitions": {technical_name: {"elements": elements}}}

    source._client.fetch_object_definition = _fetch  # type: ignore[method-assign]
    return calls


def test_analytic_model_types_resolved_from_source_and_measure_heuristic():
    # Analytic-model elements carry no inline type: an attribute and a measure are
    # recovered from the projection's source view, a derived measure is inferred
    # numeric, and a non-measure with no source column stays NullType + is reported.
    source = _am_source("test-am-types")
    _stub_view_fetch(
        source,
        {
            "v_src": {
                "dim_a": {"type": "cds.String", "length": 10},
                "meas_x": {"type": "cds.Decimal", "precision": 10, "scale": 2},
            }
        },
    )

    am_csn_def = {
        "elements": {
            "dim_a": {"@EndUserText.label": "A"},
            "meas_x": {"@AnalyticsDetails.measureType": {"#": "BASE"}},
            "cc_derived": {"@Aggregation.default": {"#": "SUM"}},
            "mystery": {"@EndUserText.label": "M"},
        },
        "query": {
            "SELECT": {
                "from": {"ref": ["SRCSPACE.v_src"]},
                "columns": [
                    {"ref": ["SRCSPACE.v_src", "dim_a"], "as": "dim_a"},
                    {"ref": ["SRCSPACE.v_src", "meas_x"], "as": "meas_x"},
                    {"xpr": [{"val": 1}], "as": "cc_derived"},
                    {"xpr": [{"val": 2}], "as": "mystery"},
                ],
            }
        },
    }

    fields = source._schema_fields_from_csn("AMSPACE", "am_x", am_csn_def)
    assert fields is not None
    by_path = {f.fieldPath: type(f.type.type).__name__ for f in fields}

    assert by_path["dim_a"] == "StringTypeClass"  # from source cds.String
    assert by_path["meas_x"] == "NumberTypeClass"  # from source cds.Decimal
    assert by_path["cc_derived"] == "NumberTypeClass"  # measure heuristic
    assert by_path["mystery"] == "NullTypeClass"  # unresolved, stays NullType

    assert source.report.analytic_model_columns_typed_from_source == 2
    assert source.report.analytic_model_columns_typed_by_measure_heuristic == 1
    # only the genuinely unresolvable column is reported as missing
    assert "AMSPACE.am_x" in list(source.report.assets_with_missing_cds_types)


def test_analytic_model_source_field_types_cached_across_lookups():
    # The source object's CSN is fetched once per space and reused, so multiple
    # analytic models sharing a fact source don't refetch it.
    source = _am_source("test-am-cache")
    calls = _stub_view_fetch(source, {"v_src": {"c": {"type": "cds.String"}}})

    first = source._source_object_field_types("AMSPACE", "SRCSPACE.v_src")
    second = source._source_object_field_types("AMSPACE", "SRCSPACE.v_src")
    assert "c" in first and first is second

    # A bare name resolves against the model's space; a qualified ref to the
    # same space is a cache hit.
    source._source_object_field_types("SPACE_A", "v_src")
    source._source_object_field_types("SPACE_B", "v_src")
    source._source_object_field_types("SPACE_A", "SPACE_A.v_src")
    assert calls == ["SRCSPACE/v_src", "SPACE_A/v_src", "SPACE_B/v_src"]


def test_analytic_model_dotted_source_names():
    # Generated objects such as `SAP.TIME.*` live in the model's own space; any
    # other dotted prefix, including `SAP.`, is a space.
    source = _am_source("test-am-dotted")
    calls = _stub_view_fetch(
        source,
        {
            "SAP.TIME.VIEW_DIMENSION_DAY": {"DATE_SQL": {"type": "cds.Date"}},
            "v_src": {"c": {"type": "cds.String"}},
        },
    )

    assert source._source_object_field_types("AMSPACE", "SAP.TIME.VIEW_DIMENSION_DAY")
    assert source._source_object_field_types("AMSPACE", "UNLISTED.v_src")
    assert source._source_object_field_types("AMSPACE", "SAP.v_src")

    assert calls == [
        "AMSPACE/SAP.TIME.VIEW_DIMENSION_DAY",
        "UNLISTED/v_src",
        "SAP/v_src",
    ]


def test_analytic_model_projection_parse_error_is_reported():
    source = _am_source("test-am-parse-error")
    am_csn_def = {
        "elements": {"dim_a": {"@EndUserText.label": "A"}},
        "query": {"SELECT": {"from": {"ref": ["v_src"]}, "columns": []}},
    }

    with patch(
        "datahub.ingestion.source.sap_datasphere.source.extract_projection_source_columns",
        side_effect=TypeError("boom"),
    ):
        fields = source._schema_fields_from_csn("AMSPACE", "am_x", am_csn_def)

    assert fields is not None
    assert [type(f.type.type).__name__ for f in fields] == ["NullTypeClass"]
    assert list(source.report.assets_with_missing_cds_types) == ["AMSPACE.am_x"]
    assert any(
        ctx.startswith("AMSPACE.am_x")
        for w in source.report.warnings
        for ctx in w.context
    )


def test_projection_types_copied_from_a_filtered_space(requests_mock):
    # A projection source in a space excluded by space_pattern still supplies
    # column types.
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={
            "value": [
                {"name": "AM", "label": "AM"},
                {"name": "SAP", "label": "SAP"},
                {"name": "", "label": "blank"},
                {"label": "no-name"},
            ]
        },
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/AM/connections", json=[])
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('AM')/assets",
        json={
            "value": [
                {
                    "name": "AM_X",
                    "spaceName": "AM",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": True,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/AM/analyticmodels/AM_X",
        json={
            "definitions": {
                "AM_X": {
                    "kind": "entity",
                    "elements": {"dim_a": {"@EndUserText.label": "A"}},
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["SAP.v_src"], "as": "s"},
                            "columns": [{"ref": ["s", "dim_a"]}],
                        }
                    },
                }
            }
        },
    )
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/SAP/views/v_src",
        json={
            "definitions": {
                "v_src": {"elements": {"dim_a": {"type": "cds.String", "length": 5}}}
            }
        },
    )
    cfg = SapDatasphereConfig.model_validate(
        {
            "base_url": tenant,
            "token": "tok",
            "space_pattern": {"allow": ["^AM$"]},
            "discover_unexposed_views": False,
        }
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-known-spaces"), cfg)

    workunits = list(source.get_workunits())

    schemas = [
        aspect_as(wu, SchemaMetadataClass)
        for wu in workunits
        if isinstance(aspect_of(wu), SchemaMetadataClass)
    ]
    assert [type(f.type.type).__name__ for s in schemas for f in s.fields] == [
        "StringTypeClass"
    ]
    assert source.report.spaces_filtered == 1


def test_connections_auth_valueerror_aborts_run(requests_mock, monkeypatch):
    # A connections-endpoint auth/config failure raises ValueError from the
    # client. The resolver warm-up runs outside the per-space handler, so that
    # ValueError must propagate and abort the run instead of being swallowed
    # (which would resolve every asset to unknown_connection and let stateful
    # ingestion soft-delete prior entities on a pure auth outage).
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    cfg = SapDatasphereConfig.model_validate({"base_url": tenant, "token": "tok"})
    source = SapDatasphereSource(PipelineContext(run_id="test-auth-abort"), cfg)

    def _auth_boom(space: str) -> List[Dict]:
        raise ValueError("XSUAA token exchange failed: invalid_client")

    monkeypatch.setattr(source._client, "list_connections", _auth_boom)

    with pytest.raises(ValueError, match="XSUAA token exchange failed"):
        list(source.get_workunits())


def test_remote_source_read_failure_defaults_to_managed_and_warns(
    requests_mock, monkeypatch
):
    # If reading @remote.source from a parseable CSN raises, the asset must fall
    # back to the managed HANA connection (sap-datasphere) and warn, instead of
    # crashing or silently mis-routing to the wrong platform.
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "V1",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/V1",
        json={"definitions": {"V1": {"kind": "entity"}}},
    )

    cfg = SapDatasphereConfig.model_validate(
        {"base_url": tenant, "token": "tok", "include_lineage": True}
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-remote-boom"), cfg)

    def _boom(csn_def: Dict) -> Optional[str]:
        raise ValueError("bad @remote.source shape")

    monkeypatch.setattr(source._lineage_extractor, "remote_source", _boom)

    workunits = list(source.get_workunits())

    dataset_urns = {
        entity_urn_of(wu) for wu in workunits if "urn:li:dataset:" in entity_urn_of(wu)
    }
    assert dataset_urns, "asset should still be emitted after a remote_source failure"
    assert all("urn:li:dataPlatform:sap-datasphere" in u for u in dataset_urns), (
        f"asset must default to the managed sap-datasphere platform; got {dataset_urns}"
    )
    assert any(
        (w.title or "") == "Failed to read CSN @remote.source"
        for w in source.report.warnings
    ), (
        f"expected the remote-source read-failure warning; got "
        f"{[w.title for w in source.report.warnings]}"
    )


def test_column_lineage_extractor_failure_preserves_table_level(
    requests_mock, monkeypatch
):
    # The three CSN lineage extractors are guarded independently: if column-level
    # extraction raises, the table-level upstream must still be emitted (and the
    # failure surfaced as a warning), not lost alongside it.
    tenant = "https://myco.eu10.hcs.cloud.sap"
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces",
        json={"value": [{"name": "S1", "label": "S1"}]},
    )
    requests_mock.get(
        f"{tenant}/api/v1/datasphere/consumption/catalog/spaces('S1')/assets",
        json={
            "value": [
                {
                    "name": "MID_VIEW",
                    "spaceName": "S1",
                    "assetRelationalMetadataUrl": None,
                    "supportsAnalyticalQueries": False,
                    "hasParameters": False,
                }
            ]
        },
    )
    requests_mock.get(f"{tenant}/api/v1/datasphere/spaces/S1/connections", json=[])
    requests_mock.get(
        f"{tenant}/dwaas-core/api/v1/spaces/S1/views/MID_VIEW",
        json={
            "definitions": {
                "MID_VIEW": {
                    "kind": "entity",
                    "query": {
                        "SELECT": {
                            "from": {"ref": ["BASE_TABLE"]},
                            "columns": [{"ref": ["ID"]}],
                        }
                    },
                }
            }
        },
    )

    cfg = SapDatasphereConfig.model_validate(
        {"base_url": tenant, "token": "tok", "include_lineage": True}
    )
    source = SapDatasphereSource(PipelineContext(run_id="test-col-guard"), cfg)

    def _boom(csn_def: Dict) -> List[ColumnLineagePair]:
        raise RuntimeError("column walker exploded")

    monkeypatch.setattr(source._lineage_extractor, "extract_column_lineage", _boom)

    workunits = list(source.get_workunits())

    upstream_aspects = [
        a for wu in workunits if isinstance((a := aspect_of(wu)), UpstreamLineageClass)
    ]
    assert len(upstream_aspects) == 1, "table-level lineage should survive"
    assert upstream_aspects[0].upstreams, "expected a surviving table-level upstream"
    assert not upstream_aspects[0].fineGrainedLineages, (
        "column-level lineage should be absent after the extractor failure"
    )
    assert any(
        (w.title or "") == "Failed to extract CSN column lineage"
        for w in source.report.warnings
    ), (
        f"expected the column-lineage failure warning; got "
        f"{[w.title for w in source.report.warnings]}"
    )


def test_schema_fields_from_csn_appends_calculated_formula():
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="calc-formula"), cfg)
    csn_def = {
        "elements": {
            "QTY": {"type": "cds.Decimal", "@EndUserText.label": "Quantity"},
            "TOTAL": {"type": "cds.Decimal", "@EndUserText.label": "Total"},
        },
        "query": {
            "SELECT": {
                "from": {"ref": ["BASE"]},
                "columns": [
                    {"ref": ["QTY"]},
                    {"xpr": [{"ref": ["PRICE"]}, "*", {"ref": ["QTY"]}], "as": "TOTAL"},
                ],
            }
        },
    }

    fields = source._resolve_asset_schema_fields("S1", "MY_VIEW", None, csn_def)
    assert fields is not None
    by_path = {f.fieldPath: f for f in fields}
    # "Total" only repeats TOTAL (case-insensitive), so it is suppressed and the field
    # carries just the formula. "Quantity" is genuine text and becomes the description.
    assert by_path["TOTAL"].description == "formula: PRICE * QTY"
    assert by_path["QTY"].description == "Quantity"
    # The suppressed "Total" label leaves the label slot empty; "Quantity" populates it
    # (the label slot backs the fieldLabels search index).
    assert by_path["TOTAL"].label is None
    assert by_path["QTY"].label == "Quantity"
    assert source.report.calculated_column_formulas_emitted == 1


def _string_field(field_path: str, description: Optional[str]) -> SchemaFieldClass:
    return SchemaFieldClass(
        fieldPath=field_path,
        type=SchemaFieldDataTypeClass(type=StringTypeClass()),
        nativeDataType="cds.String",
        description=description,
    )


def test_edmx_schema_path_appends_calculated_formula():
    """Formulas live only in the CSN, so they must decorate the EDMX field list
    too, not just the CSN fallback path."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="edmx-calc-formula"), cfg)
    parse_result = EdmxParseResult(
        fields=[
            _string_field("QTY", "Quantity"),
            _string_field("TOTAL", "Total"),
        ]
    )
    csn_def = {
        "query": {
            "SELECT": {
                "from": {"ref": ["BASE"]},
                "columns": [
                    {"ref": ["QTY"]},
                    {"xpr": [{"ref": ["PRICE"]}, "*", {"ref": ["QTY"]}], "as": "TOTAL"},
                ],
            }
        },
    }

    fields = source._resolve_asset_schema_fields("S1", "MY_VIEW", parse_result, csn_def)
    assert fields is not None
    by_path = {f.fieldPath: f for f in fields}
    assert by_path["TOTAL"].description == "Total\n\nformula: PRICE * QTY"
    assert by_path["QTY"].description == "Quantity"
    assert source.report.calculated_column_formulas_emitted == 1


def test_sql_editor_view_skips_formula_decoration():
    """A SQL-editor view's body is raw SQL, not a CQN tree, so formulas from any
    incidental ``query`` block must not be applied."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="sql-editor-skip"), cfg)
    parse_result = EdmxParseResult(fields=[_string_field("TOTAL", "Total")])
    csn_def = {
        "@DataWarehouse.sqlEditor.query": "SELECT price * qty AS total FROM base",
        "query": {
            "SELECT": {
                "from": {"ref": ["BASE"]},
                "columns": [
                    {"xpr": [{"ref": ["PRICE"]}, "*", {"ref": ["QTY"]}], "as": "TOTAL"},
                ],
            }
        },
    }

    fields = source._resolve_asset_schema_fields(
        "S1", "SQL_VIEW", parse_result, csn_def
    )
    assert fields is not None
    assert {f.fieldPath: f.description for f in fields} == {"TOTAL": "Total"}
    assert source.report.calculated_column_formulas_emitted == 0


def test_formula_extraction_exception_degrades_gracefully(monkeypatch):
    """A renderer bug must not corrupt the schema: fields stay unchanged, the
    counter stays 0, and the failure is surfaced (not swallowed)."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="formula-exc"), cfg)

    def _boom(_csn_def):
        raise ValueError("renderer blew up")

    monkeypatch.setattr(source_module, "extract_calculated_column_formulas", _boom)

    fields = [_string_field("TOTAL", "Total")]
    source._apply_calculated_column_formulas("S1", "MY_VIEW", {"query": {}}, fields)

    assert fields[0].description == "Total"
    assert source.report.calculated_column_formulas_emitted == 0
    assert "S1.MY_VIEW" in list(source.report.assets_formula_extraction_failed)
    assert any(
        w.title == "Failed to extract calculated-column formulas"
        for w in source.report.warnings
    )


def test_formula_counter_increments_per_column():
    """The emitted counter must count every decorated column, not just the asset —
    a regression hoisting the increment out of the loop would go undetected with a
    single-column fixture."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="formula-per-col"), cfg)
    fields = [
        _string_field("TOTAL", "Total"),
        _string_field("MARGIN", "Margin"),
    ]
    csn_def = {
        "query": {
            "SELECT": {
                "from": {"ref": ["BASE"]},
                "columns": [
                    {"xpr": [{"ref": ["PRICE"]}, "*", {"ref": ["QTY"]}], "as": "TOTAL"},
                    {"xpr": [{"ref": ["REV"]}, "-", {"ref": ["COST"]}], "as": "MARGIN"},
                ],
            }
        },
    }

    source._apply_calculated_column_formulas("S1", "MY_VIEW", csn_def, fields)

    assert fields[0].description == "Total\n\nformula: PRICE * QTY"
    assert fields[1].description == "Margin\n\nformula: REV - COST"
    assert source.report.calculated_column_formulas_emitted == 2


def test_formula_for_pattern_filtered_column_is_reported_unmatched():
    """A formula whose output column was dropped by column_pattern (absent from the
    field list) is recorded on the report, not silently discarded."""
    cfg = SapDatasphereConfig.model_validate(
        {"base_url": "https://myco.eu10.hcs.cloud.sap", "token": "tok"}
    )
    source = SapDatasphereSource(PipelineContext(run_id="formula-unmatched"), cfg)
    fields = [_string_field("KEPT", "Kept")]
    csn_def = {
        "query": {
            "SELECT": {
                "from": {"ref": ["BASE"]},
                "columns": [
                    {"xpr": [{"ref": ["A"]}, "+", {"ref": ["B"]}], "as": "DROPPED"},
                ],
            }
        },
    }

    source._apply_calculated_column_formulas("S1", "MY_VIEW", csn_def, fields)

    assert fields[0].description == "Kept"
    assert source.report.calculated_column_formulas_emitted == 0
    assert "S1.MY_VIEW.DROPPED" in list(source.report.formula_columns_unmatched)
