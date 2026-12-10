import json
import pathlib
import random
import re
import time
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple, TypeVar
from unittest.mock import patch

import pytest
from click.testing import CliRunner, Result

from datahub.cli.datapack.datapack_cli import datapack
from datahub.cli.datapack.exporter import (
    CLOUD_DEFINITIONS_FILE,
    CLOUD_FILE,
    CLOUD_PREREQUISITES_FILE,
    DATA_FILE,
    DEFINITIONS_FILE,
    INDEX_FILE,
    PREREQUISITES_FILE,
    REGISTRY_ENTRY_FILE,
    SKIP_BOOTSTRAPPED,
    SKIP_DERIVED_SCHEMA_FIELD,
    SKIP_NOT_FOUND,
    SKIP_UNMODELED_TYPE,
    TIMESERIES_FILE,
    ExportOptions,
    ExportReport,
    ExportResult,
    JsonDict,
    SearchFilters,
    VersionRequirement,
    _cloud_files,
    _prune_group_membership,
    _replace_actors,
    build_index,
    build_pack,
    default_entity_types,
    derive_reference_timestamp,
    find_missing_refs,
    needs_cloud,
    order_records,
    serialize_raw_aspect,
    source_version_requirement,
    unmodeled_entity_types,
    write_pack,
)
from datahub.cli.datapack.loader import _file_url_path
from datahub.cli.datapack.models import DataPackInfo
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.serialization_helper import pre_json_transform
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs
from datahub.ingestion.graph.filters import RawSearchFilter
from datahub.ingestion.graph.openapi import ScrollResult
from datahub.metadata.schema_classes import (
    KEY_ASPECTS,
    AuditStampClass,
    CorpGroupInfoClass,
    CorpUserAppearanceSettingsClass,
    CorpUserCredentialsClass,
    CorpUserInfoClass,
    CorpUserSettingsClass,
    DataHubRoleInfoClass,
    DataPlatformInfoClass,
    DatasetProfileClass,
    DatasetPropertiesClass,
    DomainPropertiesClass,
    GlobalTagsClass,
    GlossaryNodeInfoClass,
    NativeGroupMembershipClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    OwnershipTypeInfoClass,
    RoleMembershipClass,
    StatusClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
    StructuredPropertySettingsClass,
    StructuredPropertyValueAssignmentClass,
    SystemMetadataClass,
    TagAssociationClass,
    TagKeyClass,
    TagPropertiesClass,
    _Aspect,
)
from datahub.metadata.urns import Urn
from datahub.utilities.urns._urn_base import _SpecificUrn
from datahub.utilities.urns.urn import guess_entity_type
from tests.unit.json_test_helpers import json_at

AspectT = TypeVar("AspectT", bound=_Aspect)
ItemT = TypeVar("ItemT")

HIVE = "urn:li:dataPlatform:hive"
CUSTOM_PLATFORM = "urn:li:dataPlatform:pkcustom"
DS = "urn:li:dataset:(urn:li:dataPlatform:hive,pk.events,PROD)"
DS_CUSTOM = f"urn:li:dataset:({CUSTOM_PLATFORM},pk.custom,PROD)"
DS_DELETED = "urn:li:dataset:(urn:li:dataPlatform:hive,pk.gone,PROD)"
DS_STALE = "urn:li:dataset:(urn:li:dataPlatform:hive,pk.stale,PROD)"
DS_OTHER = "urn:li:dataset:(urn:li:dataPlatform:hive,other.events,PROD)"
FIELD = f"urn:li:schemaField:({DS},id)"
TAG = "urn:li:tag:pk.pii"
TAG_KEY_ONLY = "urn:li:tag:pk.bare"
PROP = "urn:li:structuredProperty:pk.tier"
OTYPE = "urn:li:ownershipType:pk.steward"
OTYPE_SYSTEM = "urn:li:ownershipType:__system__technical_owner"
USER = "urn:li:corpuser:pk.alice"
GROUP = "urn:li:corpGroup:pk.analysts"
OUTSIDE_GROUP = "urn:li:corpGroup:admins"
DOMAIN_CHILD = "urn:li:domain:pk.child"
DOMAIN_ROOT = "urn:li:domain:pk.root"
NODE_CHILD = "urn:li:glossaryNode:pk.a_child"
NODE_ROOT = "urn:li:glossaryNode:pk.z_root"
SERVICE = "urn:li:service:pk.mcp"
STAMP_TIME = 1_700_000_000_000
PROFILE_TIME = 1_700_000_500_000
RUN = "run-1"
BOOTSTRAP_RUN = "bootstrap-data-platforms-v1"


def _mcp(urn: str, aspect: _Aspect, run_id: str = RUN) -> MetadataChangeProposalWrapper:
    return MetadataChangeProposalWrapper(
        entityUrn=urn,
        aspect=aspect,
        systemMetadata=SystemMetadataClass(
            lastObserved=1_800_000_000_000, runId=run_id
        ),
    )


def _entities() -> Dict[str, List[MetadataChangeProposalWrapper]]:
    stamp = AuditStampClass(time=STAMP_TIME, actor="urn:li:corpuser:pk.editor")
    return {
        HIVE: [_mcp(HIVE, DataPlatformInfoClass("hive", "OTHERS", "."), BOOTSTRAP_RUN)],
        CUSTOM_PLATFORM: [
            _mcp(CUSTOM_PLATFORM, DataPlatformInfoClass("pkcustom", "OTHERS", "."))
        ],
        DS: [
            _mcp(DS, DatasetPropertiesClass(name="events")),
            _mcp(DS, GlobalTagsClass(tags=[TagAssociationClass(tag=TAG)])),
            _mcp(DS, StatusClass(removed=False)),
            _mcp(
                DS,
                StructuredPropertiesClass(
                    properties=[
                        StructuredPropertyValueAssignmentClass(
                            propertyUrn=PROP, values=["gold"]
                        )
                    ]
                ),
            ),
            _mcp(
                DS,
                OwnershipClass(
                    owners=[
                        OwnerClass(
                            USER, OwnershipTypeClass.CUSTOM, typeUrn=OTYPE_SYSTEM
                        )
                    ],
                    lastModified=stamp,
                ),
            ),
        ],
        DS_CUSTOM: [_mcp(DS_CUSTOM, DatasetPropertiesClass(name="custom"))],
        DS_DELETED: [_mcp(DS_DELETED, StatusClass(removed=True))],
        DS_OTHER: [_mcp(DS_OTHER, DatasetPropertiesClass(name="other"))],
        FIELD: [_mcp(FIELD, StatusClass(removed=False))],
        TAG: [
            _mcp(TAG, TagKeyClass(name="pk.pii")),
            _mcp(TAG, TagPropertiesClass(name="PII")),
        ],
        TAG_KEY_ONLY: [_mcp(TAG_KEY_ONLY, TagKeyClass(name="pk.bare"))],
        PROP: [
            _mcp(
                PROP,
                StructuredPropertyDefinitionClass(
                    qualifiedName="pk.tier",
                    valueType="urn:li:dataType:datahub.string",
                    entityTypes=["urn:li:entityType:datahub.dataset"],
                ),
            )
        ],
        OTYPE: [
            _mcp(
                OTYPE,
                OwnershipTypeInfoClass(
                    name="Steward", created=stamp, lastModified=stamp
                ),
            )
        ],
        OTYPE_SYSTEM: [
            _mcp(
                OTYPE_SYSTEM,
                OwnershipTypeInfoClass(
                    name="Technical", created=stamp, lastModified=stamp
                ),
                "bootstrap-ownership-types-v1",
            )
        ],
        USER: [
            _mcp(USER, CorpUserInfoClass(active=True, displayName="Alice")),
            _mcp(USER, CorpUserCredentialsClass(salt="s", hashedPassword="h")),
            _mcp(
                USER,
                CorpUserSettingsClass(appearance=CorpUserAppearanceSettingsClass()),
            ),
            _mcp(USER, RoleMembershipClass(roles=["urn:li:dataHubRole:Admin"])),
            _mcp(
                USER,
                NativeGroupMembershipClass(nativeGroups=[GROUP, OUTSIDE_GROUP]),
            ),
        ],
        GROUP: [
            _mcp(GROUP, CorpGroupInfoClass(admins=[], members=[], groups=[])),
            _mcp(GROUP, RoleMembershipClass(roles=["urn:li:dataHubRole:Admin"])),
        ],
        DOMAIN_CHILD: [
            _mcp(
                DOMAIN_CHILD,
                DomainPropertiesClass(name="Child", parentDomain=DOMAIN_ROOT),
            )
        ],
        DOMAIN_ROOT: [_mcp(DOMAIN_ROOT, DomainPropertiesClass(name="Root"))],
        NODE_CHILD: [
            _mcp(
                NODE_CHILD,
                GlossaryNodeInfoClass(
                    definition="c", name="Child", parentNode=NODE_ROOT
                ),
            )
        ],
        NODE_ROOT: [
            _mcp(NODE_ROOT, GlossaryNodeInfoClass(definition="r", name="Root"))
        ],
        SERVICE: [_mcp(SERVICE, StatusClass(removed=False))],
    }


@dataclass
class _ServerConfig:
    service_version: Optional[str] = "v1.9.0rc1"
    is_datahub_cloud: bool = False


class FakeGraph:
    """Behaves like DataHubGraph where the exporter depends on it.

    Unknown URNs read back as a synthesized key aspect, scrolls can return an
    empty page that still carries a scroll id, and the search index can hold
    hits for entities that no longer exist.
    """

    def __init__(
        self,
        seed: int = 0,
        fail_scroll: Optional[Tuple[str, int]] = None,
        repeat_scroll_id: bool = False,
    ) -> None:
        self.entities = _entities()
        self.rng = random.Random(seed)
        self.fail_scroll = fail_scroll
        self.repeat_scroll_id = repeat_scroll_id
        self.scrolled_types: List[str] = []
        self.server_config = _ServerConfig()
        # Aspect name -> fields the server returns beyond this SDK's model;
        # an aspect not in the entity yet is returned as given.
        self.raw_extras: Dict[str, Dict[str, JsonDict]] = {}
        self.raw_timeseries_extra: JsonDict = {}
        self.profiles = [
            DatasetProfileClass(timestampMillis=PROFILE_TIME, rowCount=2),
            DatasetProfileClass(timestampMillis=PROFILE_TIME - 1000, rowCount=1),
        ]

    def _shuffled(self, items: Sequence[ItemT]) -> List[ItemT]:
        result = list(items)
        self.rng.shuffle(result)
        return result

    def get_entity_aspect_specs(self) -> Optional[EntityAspectSpecs]:
        types = {guess_entity_type(u) for u in self.entities} | {"dataHubSecret"}
        aspects = {t: {KEY_ASPECTS[t].ASPECT_NAME} for t in types if t in KEY_ASPECTS}
        aspects["dataset"].add("datasetProfile")
        aspects["dataHubSecret"] = {"dataHubSecretValue"}
        return EntityAspectSpecs(entity_aspects=aspects)

    def scroll_entities(
        self,
        *,
        entity_names: Optional[List[str]] = None,
        count: Optional[int] = None,
        query: Optional[str] = None,
        scroll_id: Optional[str] = None,
        filter: Optional[RawSearchFilter] = None,
    ) -> ScrollResult:
        assert entity_names is not None and len(entity_names) == 1
        entity_type = entity_names[0]
        if scroll_id is None:
            self.scrolled_types.append(entity_type)
        indexed = [
            u
            for u in sorted(self.entities)
            if guess_entity_type(u) == entity_type and u != DS_DELETED
        ]
        if entity_type == "dataset":
            indexed.append(DS_STALE)
        # One URN per page, with an empty page after the first.
        pages: List[List[str]] = [[u] for u in indexed]
        if pages:
            pages.insert(1, [])
        page = int(scroll_id.rsplit(":", 1)[1]) if scroll_id else 0
        if self.fail_scroll == (entity_type, page):
            raise RuntimeError("search unavailable")
        if self.repeat_scroll_id:
            next_id: Optional[str] = f"{entity_type}:0"
        else:
            next_id = f"{entity_type}:{page + 1}" if page + 1 < len(pages) else None
        batch = pages[page] if page < len(pages) else []
        return ScrollResult(
            scroll_id=next_id, entities={u: {} for u in batch}, total_count=len(indexed)
        )

    def get_entity_as_mcps(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> List[MetadataChangeProposalWrapper]:
        if entity_urn in self.entities:
            return self._shuffled(self.entities[entity_urn])
        # The server synthesizes the key aspect for an unknown URN.
        urn = Urn.from_string(entity_urn)
        assert isinstance(urn, _SpecificUrn)
        return [
            MetadataChangeProposalWrapper(
                entityUrn=entity_urn, aspect=urn.to_key_aspect()
            )
        ]

    def get_entity_raw(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> JsonDict:
        """The entitiesV2 response: Rest.li JSON per aspect, plus raw extras."""
        body: Dict[str, JsonDict] = {}
        for mcp in self.get_entity_as_mcps(entity_urn):
            assert mcp.aspect is not None and mcp.aspectName is not None
            body[mcp.aspectName] = {
                "name": mcp.aspectName,
                "value": pre_json_transform(mcp.aspect.to_obj()),
                "systemMetadata": mcp.systemMetadata.to_obj()
                if mcp.systemMetadata
                else None,
            }
        for aspect_name, extra in self.raw_extras.get(entity_urn, {}).items():
            entry = body.setdefault(aspect_name, {"name": aspect_name, "value": {}})
            value = entry["value"]
            assert isinstance(value, dict)
            value.update(extra)
        return {"urn": entity_urn, "aspects": body}

    def get_timeseries_values_raw(
        self,
        entity_urn: str,
        aspect_name: str,
        filter: Mapping[str, object],
        limit: int = 10,
    ) -> List[JsonDict]:
        if entity_urn != DS or aspect_name != DatasetProfileClass.ASPECT_NAME:
            return []
        return [
            {**p.to_obj(), **self.raw_timeseries_extra}
            for p in self._shuffled(self.profiles)
        ][:limit]

    def exists(self, entity_urn: str) -> bool:
        return entity_urn in self.entities


def _keys(result: ExportResult, path: str) -> List[str]:
    for pack_file in result.files:
        if pack_file.path == path:
            return [f"{r['entityUrn']}#{r['aspectName']}" for r in pack_file.records]
    return []


def _records(result: ExportResult) -> List[JsonDict]:
    return [r for f in result.files for r in f.records]


def test_unfiltered_export_layout_and_load_order() -> None:
    graph = FakeGraph()
    result = build_pack(graph, ExportOptions(include_timeseries=True))
    report = result.report

    assert "dataHubSecret" not in graph.scrolled_types
    assert "service" not in graph.scrolled_types
    assert "dataPlatform" not in graph.scrolled_types
    assert [(f.path, f.wait_for_completion) for f in result.files] == [
        (PREREQUISITES_FILE, True),
        (DEFINITIONS_FILE, True),
        (DATA_FILE, False),
        (TIMESERIES_FILE, False),
    ]
    # The custom platform a dataset sits on is added; hive is bootstrapped.
    assert _keys(result, PREREQUISITES_FILE) == [f"{CUSTOM_PLATFORM}#dataPlatformInfo"]
    assert report.auto_included == [CUSTOM_PLATFORM]
    # Definitions the server validates assignments against load before them;
    # the bootstrapped ownership type is not exported.
    assert _keys(result, DEFINITIONS_FILE) == [
        f"{PROP}#propertyDefinition",
        f"{OTYPE}#ownershipTypeInfo",
    ]
    data = _keys(result, DATA_FILE)
    # Reference types first, glossary/domain parents before children.
    assert data[:5] == [
        f"{TAG_KEY_ONLY}#tagKey",
        f"{TAG}#tagProperties",
        f"{NODE_ROOT}#glossaryNodeInfo",
        f"{NODE_CHILD}#glossaryNodeInfo",
        f"{DOMAIN_ROOT}#domainProperties",
    ]
    assert f"{DS}#structuredProperties" in data
    assert not any(k.startswith(DS_STALE) or k.startswith(FIELD) for k in data)
    # Oldest first, whatever the server's order.
    ts = next(f for f in result.files if f.path == TIMESERIES_FILE)
    assert [json_at(r, "aspect", "json", "rowCount") for r in ts.records] == [1, 2]
    assert report.skipped == {
        SKIP_NOT_FOUND: 1,
        SKIP_BOOTSTRAPPED: 1,
        SKIP_DERIVED_SCHEMA_FIELD: 1,
    }
    # Pages after an empty one were still read.
    assert result.entity_counts["dataset"] == 3
    assert not report.errors
    # Actors, the bootstrapped ownership type and hive are not "missing".
    assert result.missing_refs == {}


def test_credentials_settings_and_role_grants_are_never_exported() -> None:
    result = build_pack(FakeGraph(), ExportOptions(explicit_urns=[USER, GROUP]))
    by_key = {f"{r['entityUrn']}#{r['aspectName']}": r for r in _records(result)}

    assert sorted(by_key) == [
        f"{GROUP}#corpGroupInfo",
        f"{USER}#corpUserInfo",
        f"{USER}#nativeGroupMembership",
    ]
    assert result.report.dropped_aspects == {
        "corpUserCredentials": 1,
        "corpUserSettings": 1,
        "roleMembership": 2,
    }
    # Membership in the pack's own group stays; the outside group is dropped.
    membership = json_at(by_key[f"{USER}#nativeGroupMembership"], "aspect", "json")
    assert membership == {"nativeGroups": [GROUP]}
    assert result.report.pruned_memberships == 1


def test_nested_groups_outside_the_pack_are_pruned_but_group_info_kept() -> None:
    record = MetadataChangeProposalWrapper(
        entityUrn=GROUP,
        aspect=CorpGroupInfoClass(admins=[], members=[], groups=[OUTSIDE_GROUP]),
    ).to_obj(simplified_structure=True)
    report = ExportReport()

    kept = _prune_group_membership([record], {GROUP}, report)

    assert len(kept) == 1
    assert json_at(kept[0], "aspect", "json", "groups") == []
    assert report.pruned_memberships == 1


def test_field_refs_are_missing_only_when_their_dataset_is() -> None:
    doc: JsonDict = {
        "entityUrn": DS_OTHER,
        "aspectName": "upstreamLineage",
        "aspect": {"json": {"fineGrainedLineages": [{"upstreams": [FIELD]}]}},
    }

    assert find_missing_refs([doc], present={HIVE}) == {DS: {DS_OTHER}}
    assert find_missing_refs([doc], present={HIVE, DS}) == {}


def test_exported_field_does_not_stand_in_for_its_dataset() -> None:
    field_doc: JsonDict = {
        "entityUrn": FIELD,
        "aspectName": "documentation",
        "aspect": {"json": {"documentations": []}},
    }
    doc: JsonDict = {
        "entityUrn": DS_OTHER,
        "aspectName": "upstreamLineage",
        "aspect": {"json": {"fineGrainedLineages": [{"upstreams": [FIELD]}]}},
    }

    assert find_missing_refs([doc, field_doc], present={HIVE}) == {DS: {DS_OTHER}}


def test_default_types_leave_out_types_the_cli_does_not_model() -> None:
    specs = EntityAspectSpecs(
        entity_aspects={
            "dataset": {"datasetKey"},
            "exampleCloudOnlyType": {"exampleCloudOnlyTypeKey"},
            "dataHubSecret": {"dataHubSecretValue"},
        }
    )

    assert default_entity_types(specs) == ["dataset"]
    assert unmodeled_entity_types(specs) == ["exampleCloudOnlyType"]


def test_explicit_urns_report_skips_and_keep_key_only_entities() -> None:
    graph = FakeGraph()
    missing_tag = "urn:li:tag:pk.nope"
    result = build_pack(
        graph,
        ExportOptions(
            explicit_urns=[DS, TAG_KEY_ONLY, DS_DELETED, missing_tag, DS_OTHER],
            urn_pattern=re.compile(r"pk\."),
        ),
    )

    assert graph.scrolled_types == []
    # The structured property the dataset references is added with it.
    assert result.entity_counts == {"dataset": 1, "tag": 1, "structuredProperty": 1}
    assert PROP in result.report.auto_included
    assert f"{TAG_KEY_ONLY}#tagKey" in _keys(result, DATA_FILE)
    assert all("systemMetadata" not in r for r in _records(result))
    assert len(result.report.warnings) == 2
    assert any(DS_DELETED in w for w in result.report.warnings)
    assert any(missing_tag in w for w in result.report.warnings)
    assert set(result.missing_refs) == {TAG, USER}


def test_auto_included_property_brings_its_allowed_platforms() -> None:
    other_platform = "urn:li:dataPlatform:pkother"
    graph = FakeGraph()
    graph.entities[other_platform] = [
        _mcp(other_platform, DataPlatformInfoClass("pkother", "OTHERS", "."))
    ]
    graph.entities[PROP] = [
        _mcp(
            PROP,
            StructuredPropertyDefinitionClass(
                qualifiedName="pk.tier",
                valueType="urn:li:dataType:datahub.string",
                entityTypes=["urn:li:entityType:datahub.dataset"],
                allowedPlatforms=[CUSTOM_PLATFORM, other_platform],
            ),
        )
    ]

    # Only the property references the second platform.
    result = build_pack(graph, ExportOptions(explicit_urns=[DS]))

    assert PROP in result.report.auto_included
    assert other_platform in result.report.auto_included
    assert f"{other_platform}#dataPlatformInfo" in _keys(result, PREREQUISITES_FILE)
    assert other_platform not in result.missing_refs


def test_entity_of_an_unmodeled_type_is_skipped_even_with_shared_aspects() -> None:
    unmodeled = "urn:li:exampleCloudOnlyType:pk.check"
    graph = FakeGraph()
    # The client keeps the shared aspects it models and drops the type's own.
    graph.entities[unmodeled] = [_mcp(unmodeled, StatusClass(removed=False))]

    result = build_pack(graph, ExportOptions(explicit_urns=[unmodeled]))

    assert _records(result) == []
    assert result.report.skipped == {SKIP_UNMODELED_TYPE: 1}


def test_partial_export_gets_its_own_version(tmp_path: pathlib.Path) -> None:
    result = build_pack(FakeGraph(), ExportOptions(explicit_urns=[DS]))

    def version(out: str, partial: bool) -> str:
        return write_pack(
            result,
            tmp_path / out,
            name="pk",
            pack_version=None,
            reference_timestamp=PROFILE_TIME,
            description=None,
            tags=[],
            versions=VersionRequirement(),
            partial=partial,
        ).version

    assert version("a", partial=False) != version("b", partial=True)


@pytest.mark.parametrize(
    "graph",
    [
        pytest.param(FakeGraph(fail_scroll=("dataset", 2)), id="fails_mid_type"),
        pytest.param(FakeGraph(repeat_scroll_id=True), id="repeated_scroll_id"),
    ],
)
def test_enumeration_failures_are_errors(graph: FakeGraph) -> None:
    result = build_pack(graph, ExportOptions(search=SearchFilters(["dataset"])))
    assert len(result.report.errors) == 1
    assert "dataset" in result.report.errors[0]


def test_reference_timestamp_uses_the_loaders_shift_rules() -> None:
    records: List[JsonDict] = [
        {
            "aspect": {
                "json": {
                    "created": {"time": 5, "actor": "urn:li:corpuser:a"},
                    # A bare "time" without "actor" is not shifted by the loader.
                    "window": {"time": 99},
                    "lastUpdatedTimestamp": 7,
                }
            }
        },
        {
            "aspect": {
                "contentType": "application/json",
                "value": json.dumps({"timestampMillis": 9}),
            }
        },
    ]
    assert derive_reference_timestamp(records) == 9
    assert derive_reference_timestamp([{"aspect": {"json": {"name": "x"}}}]) is None

    # A newest timestamp held only by an aspect-scoped field still counts, or
    # the loader would shift that field past the target time.
    summary: Dict[str, object] = {
        "aspectName": "assertionRunSummary",
        "aspect": {"json": {"lastPassedAtMillis": 11}},
    }
    assert derive_reference_timestamp([*records, summary]) == 11


def test_future_decommission_time_does_not_drive_the_reference() -> None:
    now = int(time.time() * 1000)
    year_ahead = now + 365 * 24 * 60 * 60 * 1000
    deprecation: Dict[str, object] = {
        "aspectName": "deprecation",
        "aspect": {
            "json": {
                "deprecated": True,
                "note": "",
                "actor": "urn:li:corpuser:a",
                "decommissionTime": year_ahead,
            }
        },
        "systemMetadata": {"lastObserved": now},
    }

    assert derive_reference_timestamp([deprecation]) == now


def _write(
    result: ExportResult, out: pathlib.Path, version: Optional[str] = None
) -> str:
    return write_pack(
        result,
        out,
        name="pk",
        pack_version=version,
        reference_timestamp=PROFILE_TIME,
        description=None,
        tags=["demo"],
        versions=VersionRequirement(min_server_version="1.9.0"),
    ).version


def test_written_pack_is_deterministic_and_versioned_by_content(
    tmp_path: pathlib.Path,
) -> None:
    options = ExportOptions(include_timeseries=True)
    first = build_pack(FakeGraph(seed=1), options)
    second = build_pack(FakeGraph(seed=2), options)
    version_a = _write(first, tmp_path / "a")
    version_b = _write(second, tmp_path / "b")

    assert version_a == version_b
    for path in (tmp_path / "a").iterdir():
        assert path.read_bytes() == (tmp_path / "b" / path.name).read_bytes()

    index = json.loads((tmp_path / "a" / INDEX_FILE).read_text())
    assert index["files"][0] == {
        "path": PREREQUISITES_FILE,
        "wait_for_completion": True,
    }
    entry = json.loads((tmp_path / "a" / REGISTRY_ENTRY_FILE).read_text())
    assert DataPackInfo.model_validate(entry).min_server_version == "1.9.0"
    assert "sha256" not in entry

    changed = FakeGraph()
    changed.entities[TAG][1] = _mcp(TAG, TagPropertiesClass(name="PII v2"))
    assert _write(build_pack(changed, options), tmp_path / "c") != version_a
    assert _write(first, tmp_path / "d", version="7") == "7"


@pytest.mark.parametrize("include_unmodeled", [False, True])
def test_fields_and_aspects_the_sdk_does_not_model_are_kept(
    include_unmodeled: bool,
) -> None:
    graph = FakeGraph()
    graph.raw_extras[DS] = {
        "datasetProperties": {"exampleNewField": {"nested": [1, 2]}},
        "exampleNewAspect": {"score": 3},
    }
    graph.raw_timeseries_extra = {"exampleNewMetric": 0.5}
    result = build_pack(
        graph,
        ExportOptions(
            explicit_urns=[DS],
            include_timeseries=True,
            include_unmodeled_aspects=include_unmodeled,
        ),
    )

    by_key = {f"{r['entityUrn']}#{r['aspectName']}": r for r in _records(result)}
    properties = by_key[f"{DS}#datasetProperties"]
    assert json_at(properties, "aspect", "json", "name") == "events"
    assert json_at(properties, "aspect", "json", "exampleNewField") == {
        "nested": [1, 2]
    }
    ts_records = next(f for f in result.files if f.path == TIMESERIES_FILE).records
    assert all(
        json_at(r, "aspect", "json", "exampleNewMetric") == 0.5 for r in ts_records
    )
    assert result.report.unmodeled_aspects == {"exampleNewAspect": 1}
    assert result.report.unmodeled_fields["datasetProperties"] == 1
    unknown = by_key.get(f"{DS}#exampleNewAspect")
    if include_unmodeled:
        assert unknown is not None
        assert json_at(unknown, "aspect", "json") == {"score": 3}
        assert unknown["entityType"] == "dataset"
    else:
        assert unknown is None


def test_cloud_entity_types_go_to_a_cloud_only_file(tmp_path: pathlib.Path) -> None:
    # "tag" stands in for an entity type only DataHub Cloud registers.
    result = build_pack(
        FakeGraph(), ExportOptions(cloud_entity_types=frozenset({"tag"}))
    )

    cloud = next(f for f in result.files if f.path == CLOUD_FILE)
    assert result.files[-1] is cloud
    assert cloud.requires_cloud and cloud.wait_for_completion
    cloud_keys = _keys(result, CLOUD_FILE)
    # The type's own records first, then the records that reference it.
    assert cloud_keys[:2] == [f"{TAG_KEY_ONLY}#tagKey", f"{TAG}#tagProperties"]
    assert f"{DS}#globalTags" in cloud_keys
    base = [
        k for f in result.files if not f.requires_cloud for k in _keys(result, f.path)
    ]
    assert f"{DS}#datasetProperties" in base
    assert not any(
        k.startswith("urn:li:tag:") or k.endswith("#globalTags") for k in base
    )

    _write(result, tmp_path / "pk")
    index = json.loads((tmp_path / "pk" / INDEX_FILE).read_text())
    assert CLOUD_FILE not in [e["path"] for e in index["files"]]
    assert index["cloud_files"] == [{"path": CLOUD_FILE, "wait_for_completion": True}]


def test_cloud_records_keep_the_load_tiers() -> None:
    def record(urn: str, aspect: str) -> Dict[str, object]:
        return {
            "entityType": guess_entity_type(urn),
            "entityUrn": urn,
            "changeType": "UPSERT",
            "aspectName": aspect,
            "aspect": {"json": {}},
        }

    files = _cloud_files(
        [
            record(DS, "structuredProperties"),
            record(PROP, "propertyDefinition"),
            record(CUSTOM_PLATFORM, "dataPlatformInfo"),
            record(TAG, "tagProperties"),
        ],
        [],
        frozenset({"tag"}),
    )

    # A definition and its assignments must not share an async file.
    assert [(f.path, [r["entityUrn"] for r in f.records]) for f in files] == [
        (CLOUD_PREREQUISITES_FILE, [CUSTOM_PLATFORM]),
        (CLOUD_DEFINITIONS_FILE, [PROP]),
        (CLOUD_FILE, [TAG, DS]),
    ]
    assert all(f.wait_for_completion and f.requires_cloud for f in files)


def test_property_allowed_on_a_cloud_type_and_its_assignments_are_cloud_only() -> None:
    graph = FakeGraph()
    graph.entities[PROP] = [
        _mcp(
            PROP,
            StructuredPropertyDefinitionClass(
                qualifiedName="pk.tier",
                valueType="urn:li:dataType:datahub.string",
                entityTypes=[
                    "urn:li:entityType:datahub.dataset",
                    "urn:li:entityType:datahub.exampleCloudType",
                ],
            ),
        ),
        _mcp(PROP, StructuredPropertySettingsClass(isHidden=False)),
        _mcp(PROP, StatusClass(removed=False)),
    ]
    result = build_pack(
        graph,
        ExportOptions(
            explicit_urns=[DS, PROP],
            cloud_entity_types=frozenset({"exampleCloudType"}),
        ),
    )

    # The property moves whole: settings or status left in the base pack would
    # keep its assignments there, which open source rejects without the
    # definition.
    assert _keys(result, CLOUD_DEFINITIONS_FILE) == [
        f"{PROP}#propertyDefinition",
        f"{PROP}#status",
        f"{PROP}#structuredPropertySettings",
    ]
    assert f"{DS}#structuredProperties" in _keys(result, CLOUD_FILE)
    base = [
        k for f in result.files if not f.requires_cloud for k in _keys(result, f.path)
    ]
    assert not any(
        k.startswith(PROP) or k.endswith("#structuredProperties") for k in base
    )
    assert f"{DS}#datasetProperties" in _keys(result, DATA_FILE)


@pytest.mark.parametrize(
    "service_version, is_cloud, expected",
    [
        ("v1.9.0rc1", False, VersionRequirement(min_server_version="1.9.0")),
        ("v0.3.11", True, VersionRequirement(min_cloud_version="0.3.11")),
        (None, False, VersionRequirement()),
    ],
)
def test_source_version_requirement(
    service_version: Optional[str], is_cloud: bool, expected: VersionRequirement
) -> None:
    assert source_version_requirement(service_version, is_cloud) == expected


def _publish(
    graph: FakeGraph, args: List[str], user_input: Optional[str] = None
) -> Result:
    with patch(
        "datahub.cli.datapack.datapack_cli.get_default_graph", return_value=graph
    ):
        return CliRunner().invoke(datapack, ["publish", *args], input=user_input)


def test_publish_writes_pack_and_try_it_command(tmp_path: pathlib.Path) -> None:
    out = tmp_path / "my pack"
    result = _publish(FakeGraph(), ["pk", "--output-dir", str(out), "--yes"])

    assert result.exit_code == 0, result.output
    assert {p.name for p in out.iterdir()} == {
        INDEX_FILE,
        PREREQUISITES_FILE,
        DEFINITIONS_FILE,
        DATA_FILE,
        REGISTRY_ENTRY_FILE,
    }
    index_url = (out.resolve() / INDEX_FILE).as_uri()
    assert f"--url {index_url}" in result.output
    # The printed URL is percent-encoded and the loader decodes it back.
    assert "%20" in index_url
    assert _file_url_path(index_url) == out.resolve() / INDEX_FILE
    assert "--no-cache" in result.output
    assert "Dropped sensitive aspects" in result.output
    entry = json.loads((out / REGISTRY_ENTRY_FILE).read_text())
    assert entry["min_server_version"] == "1.9.0"


def test_publish_with_an_empty_urn_file_exports_nothing(tmp_path: pathlib.Path) -> None:
    urn_file = tmp_path / "urns.txt"
    urn_file.write_text("\n")
    out = tmp_path / "pk"

    result = _publish(
        FakeGraph(), ["pk", "--urn-file", str(urn_file), "--output-dir", str(out)]
    )

    assert result.exit_code == 2
    assert "lists no URNs" in result.output
    assert not out.exists()


def test_publish_exports_the_urns_in_a_urn_file(tmp_path: pathlib.Path) -> None:
    urn_file = tmp_path / "urns.txt"
    urn_file.write_text(f"# datasets\n  {DS}  \n\n{TAG}\n")
    out = tmp_path / "pk"

    result = _publish(
        FakeGraph(), ["pk", "--urn-file", str(urn_file), "--output-dir", str(out)]
    )

    assert result.exit_code == 0, result.output
    urns = {r["entityUrn"] for r in json.loads((out / DATA_FILE).read_text())}
    assert {DS, TAG} <= urns


def test_publish_fails_without_writing_unless_allow_partial(
    tmp_path: pathlib.Path,
) -> None:
    out = tmp_path / "pk"
    args = ["pk", "--output-dir", str(out), "--entity-type", "dataset"]
    failing = _publish(FakeGraph(fail_scroll=("dataset", 2)), args)
    assert failing.exit_code == 1
    assert not out.exists()

    partial = _publish(
        FakeGraph(fail_scroll=("dataset", 2)), [*args, "--allow-partial"]
    )
    assert partial.exit_code == 0, partial.output
    assert json.loads((out / INDEX_FILE).read_text())["partial"]


def test_publish_output_dir_must_be_empty_unless_force(tmp_path: pathlib.Path) -> None:
    out = tmp_path / "pk"
    out.mkdir()
    (out / TIMESERIES_FILE).write_text("[]")
    (out / "notes.txt").write_text("mine")
    args = ["pk", "--output-dir", str(out), "--urn", TAG]

    refused = _publish(FakeGraph(), args)
    assert refused.exit_code == 1
    assert "not empty" in refused.output

    forced = _publish(FakeGraph(), [*args, "--force"])
    assert forced.exit_code == 0, forced.output
    assert not (out / TIMESERIES_FILE).exists()
    assert (out / "notes.txt").exists()
    assert "notes.txt" in forced.output


@pytest.mark.parametrize(
    "args",
    [
        pytest.param(["pk", "--urn", TAG, "--platform", "hive"], id="urn_with_search"),
        pytest.param(["pk", "--urn-pattern", "("], id="invalid_regex"),
        pytest.param(["../pk", "--urn", TAG], id="path_in_name"),
        pytest.param(["pk", "--urn", TAG, "--min-server-version", "v1"], id="version"),
        pytest.param(
            ["pk", "--urn", TAG, "--replace-actor", "urn:li:corpuser:a"],
            id="replace_actor_without_target",
        ),
        pytest.param(
            ["pk", "--urn", TAG, "--time-shift-path", "noAspectSeparator"],
            id="time_shift_path_without_aspect",
        ),
    ],
)
def test_publish_rejects_invalid_flags(args: List[str]) -> None:
    graph = FakeGraph()
    result = _publish(graph, args)
    assert result.exit_code == 2
    assert graph.scrolled_types == []


def test_publish_wires_the_export_control_flags(tmp_path: pathlib.Path) -> None:
    out = tmp_path / "pk"
    graph = FakeGraph()
    graph.raw_extras[DS] = {"exampleNewAspect": {"score": 3}}
    result = _publish(
        graph,
        [
            "pk",
            "--urn",
            DS,
            "--urn",
            TAG,
            "--output-dir",
            str(out),
            "--exclude-aspect",
            "status",
            "--replace-actor",
            "urn:li:corpuser:pk.editor=urn:li:corpuser:pk.author",
            "--time-shift-path",
            "exampleRunEvent:result.example.atMs",
            "--cloud-entity-type",
            "tag",
            "--include-unmodeled-aspects",
        ],
    )

    assert result.exit_code == 0, result.output
    index = json.loads((out / INDEX_FILE).read_text())
    assert index["time_shift_paths"] == {"exampleRunEvent": ["result.example.atMs"]}
    cloud_paths = [f["path"] for f in index["cloud_files"]]
    cloud_records = [
        r for path in cloud_paths for r in json.loads((out / path).read_text())
    ]
    assert {r["entityUrn"] for r in cloud_records} >= {TAG}
    every_record = cloud_records + [
        r for f in index["files"] for r in json.loads((out / f["path"]).read_text())
    ]
    assert all(r["aspectName"] != "status" for r in every_record)
    assert any(r["aspectName"] == "exampleNewAspect" for r in every_record)
    ownership = next(r for r in every_record if r["aspectName"] == "ownership")
    assert (
        json_at(ownership, "aspect", "json", "lastModified", "actor")
        == "urn:li:corpuser:pk.author"
    )


def test_publish_confirms_unfiltered_export(tmp_path: pathlib.Path) -> None:
    graph = FakeGraph()
    result = _publish(graph, ["pk", "--output-dir", str(tmp_path / "pk")], "n\n")

    assert result.exit_code == 0
    assert "Aborted." in result.output
    assert "service" in result.output and "corpUserCredentials" in result.output
    assert graph.scrolled_types == []


def test_publish_reports_no_results(tmp_path: pathlib.Path) -> None:
    out = tmp_path / "pk"
    result = _publish(
        FakeGraph(), ["pk", "--output-dir", str(out), "--urn-pattern", "nomatch"]
    )
    assert result.exit_code == 0
    assert "No entities found" in result.output
    assert not out.exists()


def test_publish_reports_entities_found_but_all_skipped(
    tmp_path: pathlib.Path,
) -> None:
    out = tmp_path / "pk"
    result = _publish(
        FakeGraph(), ["pk", "--output-dir", str(out), "--urn", DS_DELETED]
    )

    assert result.exit_code == 0, result.output
    assert "No entities found" not in result.output
    assert "none were exported" in result.output
    assert "Skipped 1 entities: soft-deleted" in result.output
    assert not out.exists()


def test_record_the_model_cannot_interpret_is_exported_to_the_cloud_only_file(
    tmp_path: pathlib.Path,
) -> None:
    graph = FakeGraph()
    # An enum value only a newer server defines.
    graph.raw_extras[DS] = {
        "ownership": {"owners": [{"owner": USER, "type": "EXAMPLE_NEW_TYPE"}]}
    }
    result = build_pack(graph, ExportOptions(explicit_urns=[DS]))

    assert not result.report.errors
    assert result.report.uninterpretable == [(DS, "ownership")]
    assert _keys(result, CLOUD_FILE) == [f"{DS}#ownership"]
    record = next(f for f in result.files if f.path == CLOUD_FILE).records[0]
    assert json_at(record, "aspect", "json", "owners", 0, "type") == "EXAMPLE_NEW_TYPE"
    assert all(len(r) == 5 for r in _records(result))  # no internal marker left
    assert f"{DS}#datasetProperties" in _keys(result, DATA_FILE)
    _write(result, tmp_path / "pk")
    index = json.loads((tmp_path / "pk" / INDEX_FILE).read_text())
    assert index["cloud_files"] == [{"path": CLOUD_FILE, "wait_for_completion": True}]


def test_uninterpretable_record_moves_after_its_actor_is_replaced() -> None:
    graph = FakeGraph()
    graph.raw_extras[DS] = {
        "ownership": {
            "owners": [{"owner": USER, "type": "EXAMPLE_NEW_TYPE"}],
            "lastModified": {"time": 1, "actor": USER},
        }
    }
    replacement = "urn:li:corpuser:pk.replacement"

    result = build_pack(
        graph,
        ExportOptions(explicit_urns=[DS], replace_actors={USER: replacement}),
    )

    assert _keys(result, CLOUD_FILE) == [f"{DS}#ownership"]
    assert f"{DS}#ownership" not in _keys(result, DATA_FILE)
    record = next(f for f in result.files if f.path == CLOUD_FILE).records[0]
    assert json_at(record, "aspect", "json", "lastModified", "actor") == replacement


def test_one_uninterpretable_timeseries_value_moves_alone() -> None:
    graph = FakeGraph()
    good = DatasetProfileClass(timestampMillis=PROFILE_TIME, rowCount=2).to_obj()
    # A partition type only a newer server defines.
    bad = {
        **DatasetProfileClass(timestampMillis=PROFILE_TIME - 1000, rowCount=1).to_obj(),
        "partitionSpec": {"partition": "p", "type": "EXAMPLE_NEW_TYPE"},
    }
    graph.get_timeseries_values_raw = (  # type: ignore[method-assign]
        lambda entity_urn, aspect_name, filter, limit=10: (
            [good, bad]
            if entity_urn == DS and aspect_name == DatasetProfileClass.ASPECT_NAME
            else []
        )
    )

    result = build_pack(
        graph, ExportOptions(explicit_urns=[DS], include_timeseries=True)
    )

    assert result.report.uninterpretable == [(DS, "datasetProfile")]
    base = next(f for f in result.files if f.path == TIMESERIES_FILE).records
    assert [json_at(r, "aspect", "json", "timestampMillis") for r in base] == [
        PROFILE_TIME
    ]
    moved = [
        r
        for f in result.files
        if f.path != TIMESERIES_FILE
        for r in f.records
        if r["aspectName"] == "datasetProfile"
    ]
    assert [json_at(r, "aspect", "json", "timestampMillis") for r in moved] == [
        PROFILE_TIME - 1000
    ]


@pytest.mark.parametrize("source_is_cloud", [True, False])
def test_publish_warns_when_uninterpretable_records_come_from_open_source(
    tmp_path: pathlib.Path, source_is_cloud: bool
) -> None:
    graph = FakeGraph()
    graph.server_config.is_datahub_cloud = source_is_cloud
    graph.raw_extras[DS] = {
        "ownership": {"owners": [{"owner": USER, "type": "EXAMPLE_NEW_TYPE"}]}
    }
    result = _publish(graph, ["pk", "--output-dir", str(tmp_path / "pk"), "--urn", DS])

    assert result.exit_code == 0, result.output
    assert f"{DS} ownership" in result.output
    assert ("source is not DataHub Cloud" in result.output) != source_is_cloud


def test_excluded_aspects_are_never_exported() -> None:
    graph = FakeGraph()
    graph.raw_extras[DS] = {"exampleNewAspect": {"score": 3}}
    result = build_pack(
        graph,
        ExportOptions(
            explicit_urns=[DS],
            include_timeseries=True,
            include_unmodeled_aspects=True,
            exclude_aspects=frozenset(
                {"exampleNewAspect", "globalTags", "datasetProfile"}
            ),
        ),
    )
    names = {r["aspectName"] for r in _records(result)}
    assert not names & {"exampleNewAspect", "globalTags", "datasetProfile"}
    assert "datasetProperties" in names
    assert result.report.excluded_aspects == {"exampleNewAspect": 1, "globalTags": 1}
    assert result.report.excluded_timeseries == {"datasetProfile": 1}


def test_excluded_key_aspect_is_not_restored_for_a_key_only_entity() -> None:
    result = build_pack(
        FakeGraph(),
        ExportOptions(
            explicit_urns=[TAG_KEY_ONLY], exclude_aspects=frozenset({"tagKey"})
        ),
    )
    assert _records(result) == []
    assert result.report.excluded_aspects == {"tagKey": 1}


def test_union_arms_from_the_server_are_not_duplicated() -> None:
    # The server writes union arms with Rest.li names (com.linkedin.X).
    value: JsonDict = {
        "schemaName": "events",
        "platform": HIVE,
        "version": 0,
        "hash": "",
        "platformSchema": {"com.linkedin.schema.MySqlDDL": {"tableSchema": ""}},
        "fields": [],
    }
    report = ExportReport()

    record = serialize_raw_aspect(DS, "schemaMetadata", value, report)

    platform_schema = json_at(record, "aspect", "json", "platformSchema")
    assert isinstance(platform_schema, dict)
    assert list(platform_schema) == ["com.linkedin.schema.MySqlDDL"]
    assert not report.unmodeled_fields


def test_replace_actor_rewrites_impersonators_too() -> None:
    stamp: JsonDict = {
        "time": 1,
        "actor": "urn:li:corpuser:a",
        "impersonator": "urn:li:corpuser:a",
    }
    report = ExportReport()

    _replace_actors(stamp, {"urn:li:corpuser:a": "urn:li:corpuser:b"}, report)

    assert stamp["actor"] == stamp["impersonator"] == "urn:li:corpuser:b"


def test_dataset_on_a_cloud_only_platform_needs_cloud() -> None:
    record: JsonDict = {
        "entityType": "dataset",
        "entityUrn": DS_CUSTOM,
        "aspectName": "datasetProperties",
        "aspect": {"json": {"name": "custom"}},
    }
    assert needs_cloud(record, frozenset({"dataPlatform"}))
    assert not needs_cloud(record, frozenset({"exampleCloudType"}))


def test_type_order_matches_entity_types_case_insensitively() -> None:
    def record(entity_type: str, urn: str) -> JsonDict:
        return {
            "entityType": entity_type,
            "entityUrn": urn,
            "aspectName": "status",
            "aspect": {"json": {"removed": False}},
        }

    user = record("corpUser", "urn:li:corpUser:pk.zed")
    dataset = record("dataset", DS)

    ordered = order_records([dataset, user], type_order=("corpuser", "dataset"))

    assert ordered == [user, dataset]


def test_unlisted_types_sort_after_a_type_order_with_case_variants() -> None:
    def record(entity_type: str, urn: str) -> JsonDict:
        return {
            "entityType": entity_type,
            "entityUrn": urn,
            "aspectName": "status",
            "aspect": {"json": {"removed": False}},
        }

    dataset = record("dataset", DS)
    chart = record("chart", "urn:li:chart:(looker,pk.c)")

    ordered = order_records(
        [chart, dataset], type_order=("corpuser", "corpUser", "dataset")
    )

    assert ordered == [dataset, chart]


def test_cloud_entity_types_match_case_insensitively() -> None:
    # GMS resolves entity types regardless of case, so a pack may spell them
    # either way.
    record: JsonDict = {
        "entityType": "corpUser",
        "entityUrn": "urn:li:corpUser:pk.alice",
        "aspectName": "corpUserInfo",
        "aspect": {"json": {"active": True}},
    }
    assert needs_cloud(record, frozenset({"corpuser"}))
    assert needs_cloud({**record, "entityType": "corpuser"}, frozenset({"corpUser"}))


def test_excluded_aspects_apply_to_auto_included_prerequisites() -> None:
    graph = FakeGraph()
    graph.raw_extras[DS_CUSTOM] = {"exampleNewAspect": {"score": 3}}
    graph.raw_extras[CUSTOM_PLATFORM] = {"exampleNewAspect": {"score": 3}}
    result = build_pack(
        graph,
        ExportOptions(
            explicit_urns=[DS_CUSTOM],
            include_unmodeled_aspects=True,
            exclude_aspects=frozenset({"exampleNewAspect"}),
        ),
    )

    assert CUSTOM_PLATFORM in result.report.auto_included
    assert result.report.excluded_aspects == {"exampleNewAspect": 2}
    keys = {f"{r['entityUrn']}#{r['aspectName']}" for r in _records(result)}
    assert f"{CUSTOM_PLATFORM}#dataPlatformInfo" in keys
    assert not any(k.endswith("#exampleNewAspect") for k in keys)


def test_replace_actor_rewrites_audit_stamps_only() -> None:
    editor = "urn:li:corpuser:pk.editor"
    result = build_pack(
        FakeGraph(),
        ExportOptions(
            explicit_urns=[DS],
            replace_actors={editor: "urn:li:corpuser:pk.author"},
        ),
    )
    ownership = next(r for r in _records(result) if r["aspectName"] == "ownership")
    assert json_at(ownership, "aspect", "json", "lastModified", "actor") == (
        "urn:li:corpuser:pk.author"
    )
    assert json_at(ownership, "aspect", "json", "owners", 0, "owner") == USER
    assert result.report.replaced_actors == {editor: 1}


def test_time_shift_paths_go_to_the_index_and_count_for_the_reference() -> None:
    record: Dict[str, object] = {
        "aspectName": "exampleRunEvent",
        "aspect": {"json": {"timestampMillis": 5, "result": {"example": {"atMs": 50}}}},
    }
    paths = {"exampleRunEvent": frozenset({"result.example.atMs"})}
    assert derive_reference_timestamp([record]) == 5
    assert derive_reference_timestamp([record], paths) == 50

    result = build_pack(
        FakeGraph(), ExportOptions(explicit_urns=[DS], time_shift_paths=paths)
    )
    index = build_index(result.files, "1", 5, time_shift_paths=result.time_shift_paths)
    assert index["time_shift_paths"] == {"exampleRunEvent": ["result.example.atMs"]}
    assert "time_shift_paths" not in build_index(result.files, "1", 5)


def test_built_in_roles_are_not_missing_but_unknown_roles_are() -> None:
    admin = "urn:li:dataHubRole:Admin"
    editor = "urn:li:dataHubRole:Editor"
    unknown = "urn:li:dataHubRole:pk.unknown"
    graph = FakeGraph()
    graph.entities[admin] = [
        _mcp(
            admin,
            DataHubRoleInfoClass(name="Admin", description="a"),
            "bootstrap-roles-v1",
        )
    ]
    # Edited on the source after bootstrap: still built in on every server.
    graph.entities[editor] = [
        _mcp(editor, DataHubRoleInfoClass(name="Editor", description="edited"))
    ]
    graph.raw_extras[DS] = {
        "datasetProperties": {"exampleRoles": [admin, editor, unknown]}
    }

    result = build_pack(graph, ExportOptions(explicit_urns=[DS, TAG, PROP, USER]))

    assert result.missing_refs == {unknown: {DS}}
    assert not any(r["entityUrn"] in (admin, editor) for r in _records(result))


def _recent_reference_warnings(result: ExportResult) -> List[str]:
    return [w for w in result.report.warnings if "--reference-timestamp" in w]


def test_reference_stamped_near_the_export_is_reported_with_its_path() -> None:
    recent = int(time.time() * 1000) - 60 * 60 * 1000
    graph = FakeGraph()
    graph.raw_extras[DS] = {
        "ownership": {
            # An equal number in a field the time shift does not move comes
            # first; the warning must still name the timestamp field.
            "owners": [
                {
                    "owner": USER,
                    "type": "CUSTOM",
                    "typeUrn": OTYPE_SYSTEM,
                    "exampleSequence": recent,
                }
            ],
            "lastModified": {"time": recent, "actor": USER},
        }
    }

    result = build_pack(graph, ExportOptions(explicit_urns=[DS]))

    assert result.reference_timestamp == recent
    [warning] = _recent_reference_warnings(result)
    assert DS in warning
    assert "ownership" in warning
    assert "lastModified.time" in warning
    assert "exampleSequence" not in warning


def test_old_reference_is_not_reported() -> None:
    result = build_pack(FakeGraph(), ExportOptions(explicit_urns=[DS]))
    assert result.reference_timestamp == STAMP_TIME
    assert _recent_reference_warnings(result) == []


def test_reference_far_after_the_export_is_reported() -> None:
    future = int(time.time() * 1000) + 3 * 24 * 60 * 60 * 1000
    graph = FakeGraph()
    graph.raw_extras[DS] = {
        "ownership": {
            "owners": [{"owner": USER, "type": "CUSTOM", "typeUrn": OTYPE_SYSTEM}],
            "lastModified": {"time": future, "actor": USER},
        }
    }

    result = build_pack(graph, ExportOptions(explicit_urns=[DS]))

    [warning] = _recent_reference_warnings(result)
    assert "lastModified.time" in warning
    assert "past" in warning


def test_reference_warning_survives_non_finite_numbers() -> None:
    recent = int(time.time() * 1000) - 60 * 60 * 1000
    graph = FakeGraph()
    graph.raw_extras[DS] = {
        "ownership": {
            "owners": [
                {
                    "owner": USER,
                    "type": "CUSTOM",
                    "typeUrn": OTYPE_SYSTEM,
                    "exampleScore": float("nan"),
                    "exampleLimit": float("inf"),
                }
            ],
            "lastModified": {"time": recent, "actor": USER},
        }
    }

    result = build_pack(graph, ExportOptions(explicit_urns=[DS]))

    [warning] = _recent_reference_warnings(result)
    assert "lastModified.time" in warning
