import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Collection, Dict, Iterable, List, Optional, Set, Union

from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    BrowsePathsV2Class,
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
)
from datahub.utilities.urns.urn import guess_entity_type


@dataclass
class _Entity:
    platform_instance: Optional[DataPlatformInstanceClass] = None
    browse_path: Optional[BrowsePathsV2Class] = None
    container_instance: Optional[str] = None
    assertee: Optional[str] = None
    aspects: Set[str] = field(default_factory=set)


def load_proposals(path: Union[str, Path]) -> List[MetadataChangeProposalWrapper]:
    with open(path) as f:
        return [
            MetadataChangeProposalWrapper.from_obj_require_wrapper(obj)
            for obj in json.load(f)
        ]


def proposals_of(
    workunits: Iterable[MetadataWorkUnit],
) -> List[MetadataChangeProposalWrapper]:
    return [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
    ]


def assert_platform_instance_honoured(
    proposals: Iterable[MetadataChangeProposalWrapper],
    *,
    platform: str,
    instance: str,
    entity_types: Collection[str],
    urn_without_instance: Collection[str] = (),
    hashed_urn: Collection[str] = (),
    without_browse_path: Collection[str] = (),
) -> None:
    """Assert that every entity of `entity_types` carries the platform instance.

    - URN: a dataset-like URN embeds it; a container's key records it; an
      assertion's asserted entity embeds it. Types in `urn_without_instance`
      must not embed it. Types in `hashed_urn` (a guid of the key) are not
      checked here; the caller checks their key.
    - dataPlatformInstance is `platform` + `instance`.
    - The browse path starts with the instance, exactly once (unless the type
      is in `without_browse_path`, e.g. entities with no browse paths).
    """
    instance_urn = make_dataplatform_instance_urn(platform, instance)
    platform_urn = f"{make_data_platform_urn(platform)},"
    entities: Dict[str, _Entity] = {}
    for proposal in proposals:
        urn = proposal.entityUrn
        if urn is None or guess_entity_type(urn) not in entity_types:
            continue
        if "urn:li:dataPlatform:" in urn and platform_urn not in urn:
            continue  # e.g. a sibling on another platform
        entity = entities.setdefault(urn, _Entity())
        aspect = proposal.aspect
        if aspect is None:
            continue
        entity.aspects.add(aspect.get_aspect_name())
        if isinstance(aspect, DataPlatformInstanceClass):
            entity.platform_instance = aspect
        elif isinstance(aspect, BrowsePathsV2Class):
            entity.browse_path = aspect
        elif isinstance(aspect, ContainerPropertiesClass):
            entity.container_instance = (aspect.customProperties or {}).get("instance")
        elif isinstance(aspect, AssertionInfoClass):
            entity.assertee = _asserted_entity(aspect)

    seen_types = {guess_entity_type(urn) for urn in entities}
    assert seen_types == set(entity_types), (
        f"expected {sorted(entity_types)}, saw {sorted(seen_types)}"
    )
    for urn, entity in entities.items():
        entity_type = guess_entity_type(urn)
        if entity_type in hashed_urn:
            pass
        elif entity_type in urn_without_instance:
            assert instance not in urn, urn
        elif entity_type == "container":
            assert entity.container_instance == instance, urn
        elif entity_type == "assertion":
            assert entity.assertee and f"{instance}." in entity.assertee, urn
        else:
            assert f"{instance}." in urn, urn

        assert entity.platform_instance is not None, f"{urn} has no instance aspect"
        assert entity.platform_instance.instance == instance_urn, urn

        if entity_type in without_browse_path:
            continue
        assert entity.browse_path is not None, f"{urn} has no browse path"
        path_urns = [entry.urn for entry in entity.browse_path.path]
        assert path_urns[:1] == [instance_urn], (urn, path_urns)
        assert path_urns.count(instance_urn) == 1, (urn, path_urns)


def _asserted_entity(info: AssertionInfoClass) -> Optional[str]:
    for assertion in (
        info.customAssertion,
        info.datasetAssertion,
        info.freshnessAssertion,
        info.volumeAssertion,
        info.fieldAssertion,
        info.schemaAssertion,
        info.sqlAssertion,
    ):
        if assertion is not None:
            entity = getattr(assertion, "entity", None) or getattr(
                assertion, "dataset", None
            )
            if entity:
                return entity
    return None
