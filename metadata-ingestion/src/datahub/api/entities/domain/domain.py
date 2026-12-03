import logging
import time
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple, Union

from pydantic import field_validator, model_validator
from requests import HTTPError
from ruamel.yaml import YAML

import datahub.emitter.mce_builder as builder
from datahub.api.entities.dataproduct.dataproduct import (
    InstitutionMemory,
    InstitutionMemoryElement,
    Ownership,
)
from datahub.configuration.common import ConfigModel
from datahub.emitter.generic_emitter import Emitter
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.emitter.serialization_helper import post_json_transform
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.filters import RawSearchFilterRule
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DomainPropertiesClass,
    InstitutionalMemoryClass,
    InstitutionalMemoryMetadataClass,
    KafkaAuditHeaderClass,
    MetadataChangeProposalClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    SystemMetadataClass,
)
from datahub.specific.domain import DomainPatchBuilder
from datahub.utilities.urns.urn import Urn

logger = logging.getLogger(__name__)


def _parse_domain_urn(value: str, field: str) -> str:
    try:
        urn = Urn.from_string(value)
    except Exception as e:
        # Re-raise as ValueError; pydantic only wraps
        # ValueError/TypeError/AssertionError into ValidationError.
        raise ValueError(f"{field} {value!r} is not a valid URN: {e}") from e
    if urn.entity_type != "domain":
        raise ValueError(f"{field} {value!r} is not a domain URN")
    return urn.urn()


def find_domain_urns(
    graph: DataHubGraph,
    *,
    name: Optional[str] = None,
    parent_domain_urn: Optional[str] = None,
) -> List[str]:
    """Domains with the given display name and/or direct parent."""
    filters: List[RawSearchFilterRule] = []
    if name is not None:
        filters.append({"field": "name", "condition": "EQUAL", "values": [name]})
    if parent_domain_urn is not None:
        # Same criteria as GMS DomainUtils: parentDomain is an analyzed URN
        # field, so exact matches go through its keyword subfield.
        filters.append(
            {"field": "hasParentDomain", "condition": "EQUAL", "values": ["true"]}
        )
        filters.append(
            {
                "field": "parentDomain.keyword",
                "condition": "EQUAL",
                "values": [parent_domain_urn],
            }
        )
    return list(graph.get_urns_by_filter(entity_types=["domain"], extraFilters=filters))


def _domains_named(graph: DataHubGraph, name: str) -> Dict[str, DomainPropertiesClass]:
    # EQUAL on the analyzed ``name`` field can also return near matches, so
    # each hit is checked against its stored name, as GMS
    # DomainUtils.hasNameConflict does.
    found: Dict[str, DomainPropertiesClass] = {}
    for urn in find_domain_urns(graph, name=name):
        properties = graph.get_aspect(urn, DomainPropertiesClass)
        if properties is not None and properties.name == name:
            found[urn] = properties
    return found


def assert_unique_sibling_name(
    graph: DataHubGraph, urn: str, name: str, parent_urn: Optional[str]
) -> None:
    """Refuse a display name another Domain already uses under the same parent.

    GraphQL ``createDomain``, ``moveDomain`` and ``updateName`` reject such a
    name, and a duplicate would make name lookups of the parent ambiguous.
    """
    conflicts = sorted(
        other
        for other, properties in _domains_named(graph, name).items()
        if other != urn and (properties.parentDomain or None) == parent_urn
    )
    if conflicts:
        location = f"under {parent_urn}" if parent_urn else "at the top level"
        raise ValueError(
            f"A domain named {name!r} already exists {location} "
            f"({', '.join(conflicts)}); pick a unique name."
        )


def _resolve_parent_domain_name(name: str, graph: DataHubGraph) -> str:
    # Same order as DomainRegistry: an existing domain id first, then a
    # display-name lookup. Unlike DomainRegistry, ids shaped like UUIDs are
    # not passed through unresolved.
    candidate = builder.make_domain_urn(name)
    if graph.get_aspect(candidate, DomainPropertiesClass):
        return candidate
    # Names only need to be unique among siblings, so a name can match several
    # domains; picking one would attach the domain to an arbitrary parent.
    matches = sorted(_domains_named(graph, name))
    if not matches:
        raise ValueError(f"Parent domain {name!r} was not found in DataHub.")
    if len(matches) > 1:
        raise ValueError(
            f"Parent domain name {name!r} matches several domains "
            f"({', '.join(matches)}); use the parent's URN instead."
        )
    return matches[0]


def assert_parent_is_not_descendant(
    graph: DataHubGraph, child_urn: str, parent_urn: str
) -> None:
    """Refuse to nest a Domain under itself or one of its descendants.

    GMS only rejects a self-parent. GraphQL ``moveDomain`` walks the parent
    chain, so the SDK does too, or it could persist a cycle in the hierarchy.
    """
    seen: Set[str] = set()
    current: Optional[str] = parent_urn
    while current and current not in seen:
        if current == child_urn:
            raise ValueError(
                f"Cannot nest {child_urn} under {parent_urn}: it is the domain "
                "itself or one of its descendants."
            )
        seen.add(current)
        properties = graph.get_aspect(current, DomainPropertiesClass)
        current = properties.parentDomain if properties else None


def validate_parent_domain(
    graph: DataHubGraph, child_urn: str, parent_urn: str
) -> None:
    """The checks GraphQL ``createDomain`` / ``moveDomain`` make on a parent:
    it must exist, and it must not be the domain or one of its descendants."""
    if not graph.exists(parent_urn):
        raise ValueError(f"Parent domain {parent_urn} does not exist.")
    assert_parent_is_not_descendant(graph, child_urn, parent_urn)


def get_domain_properties_with_version(
    graph: DataHubGraph, urn: str
) -> Tuple[Optional[DomainPropertiesClass], str]:
    """The stored ``domainProperties`` and the version to send as ``If-Version-Match``.

    A full write of an aspect read moments earlier would otherwise overwrite a
    change another writer made in between. The version follows the server's
    ``ConditionalWriteValidator``, as ``DataHubGraph.add_structured_property_values``
    does; ``"-1"`` asserts that the aspect does not exist yet.
    """
    aspect_name = DomainPropertiesClass.ASPECT_NAME
    try:
        raw = graph.get_entity_raw(urn, aspects=[aspect_name])
    except HTTPError as e:
        if e.response is not None and e.response.status_code == 404:
            return None, "-1"
        raise
    envelope = raw.get("aspects", {}).get(aspect_name)
    if not envelope:
        return None, "-1"
    version = (envelope.get("systemMetadata") or {}).get("version")
    if version is None:
        version = str(max(1, envelope.get("version") or 0))
    properties = DomainPropertiesClass.from_obj(post_json_transform(envelope["value"]))
    return properties, version


class Domain(ConfigModel):
    """A DataHub Domain that can be round-tripped to and from YAML.

    ``parent_domain`` accepts a display name, a domain id or a
    fully-qualified URN. Names and ids are resolved against DataHub in
    :meth:`from_yaml`, so the MCP stream always emits canonical URNs.
    """

    id: str
    display_name: Optional[str] = None
    description: Optional[str] = None
    parent_domain: Optional[str] = None
    owners: Optional[List[Union[str, Ownership]]] = None
    institutional_memory: Optional[InstitutionMemory] = None
    _resolved_parent_domain_urn: Optional[str] = None
    # The parent from_yaml already checked against a graph, so emit doesn't repeat it.
    _validated_parent_domain_urn: Optional[str] = None

    @field_validator("id", mode="after")
    @classmethod
    def id_must_be_valid(cls, v: str) -> str:
        if not v:
            raise ValueError("id cannot be empty")
        if v.startswith("urn:li:"):
            _parse_domain_urn(v, "id")
        return v

    @property
    def urn(self) -> str:
        return builder.make_domain_urn(self.id)

    @property
    def resolved_parent_domain_urn(self) -> Optional[str]:
        """``parent_domain`` as a URN, once it is one or ``from_yaml`` resolved it."""
        return self._resolved_parent_domain_urn

    @model_validator(mode="after")
    def _resolve_urn_parent_domain(self) -> "Domain":
        if self.parent_domain and self.parent_domain.startswith("urn:li:"):
            self._resolved_parent_domain_urn = _parse_domain_urn(
                self.parent_domain, "parent_domain"
            )
        return self

    def _mint_auditstamp(self, message: str) -> AuditStampClass:
        return AuditStampClass(
            time=int(time.time() * 1000.0),
            actor="urn:li:corpuser:datahub",
            message=message,
        )

    def _mint_owner(self, owner: Union[str, Ownership]) -> OwnerClass:
        if isinstance(owner, str):
            return OwnerClass(
                owner=builder.make_user_urn(owner),
                type=OwnershipTypeClass.TECHNICAL_OWNER,
            )
        assert isinstance(owner, Ownership)
        ownership_type, ownership_type_urn = builder.validate_ownership_type(owner.type)
        return OwnerClass(
            owner=builder.make_user_urn(owner.id),
            type=ownership_type,
            typeUrn=ownership_type_urn,
        )

    def generate_mcp(
        self,
        upsert: bool,
        existing: Optional[DomainPropertiesClass] = None,
        existing_links: Optional[InstitutionalMemoryClass] = None,
    ) -> Iterable[Union[MetadataChangeProposalWrapper, MetadataChangeProposalClass]]:
        """Emit the MCP stream that materializes this Domain in DataHub.

        ``upsert=True`` only changes the name, description and parent the YAML
        sets. With the stored aspect as ``existing`` it writes the merged
        ``domainProperties``; without it, it writes a patch, which needs a
        ``display_name`` (``name`` is required for a new domain) and a server
        recent enough to have the ``domainProperties`` patch template.
        ``upsert=False`` writes the full aspect, keeping the ``created`` stamp,
        custom properties and, without a ``display_name``, the name of
        ``existing``. Owners and links the YAML sets replace the stored ones in
        both modes; links whose URL is already in ``existing_links`` keep their
        stored ``createStamp``. :meth:`emit` to a :class:`DataHubGraph` reads
        both for you.
        """
        if self.parent_domain and self._resolved_parent_domain_urn is None:
            raise ValueError(
                f"Unable to generate MCPs because parent domain "
                f"{self.parent_domain!r} was not resolved to a URN. "
                "Pass a DataHubGraph to from_yaml() or supply a "
                "fully-qualified urn:li:domain:... id."
            )
        # The descendant check needs a graph (see from_yaml and emit); a
        # self-parent can be rejected offline.
        if self._resolved_parent_domain_urn == self.urn:
            raise ValueError(f"Domain {self.urn} cannot be its own parent.")

        if upsert and existing is None:
            if self.display_name is None:
                raise ValueError(
                    f"Cannot upsert {self.urn} without a display_name unless the "
                    "stored domainProperties is passed as existing: a patch can't "
                    "create the domain without its required name. Set display_name "
                    "or emit through a DataHubGraph."
                )
            patch = DomainPatchBuilder(self.urn)
            # Only patch the name when the YAML sets one, so an upsert never
            # renames an existing Domain to its raw id.
            if self.display_name is not None:
                patch.set_name(self.display_name)
            if self.description is not None:
                patch.set_description(self.description)
            if self._resolved_parent_domain_urn is not None:
                patch.set_parent_domain(self._resolved_parent_domain_urn)
            yield from patch.build()
        elif upsert and existing is not None:
            # A merged full write rather than a patch, so older servers without
            # the domainProperties patch template accept it.
            yield MetadataChangeProposalWrapper(
                entityUrn=self.urn,
                aspect=DomainPropertiesClass(
                    name=self._effective_name(existing),
                    description=(
                        self.description
                        if self.description is not None
                        else existing.description
                    ),
                    parentDomain=(
                        self._resolved_parent_domain_urn or existing.parentDomain
                    ),
                    created=existing.created,
                    customProperties=existing.customProperties,
                ),
            )
        else:
            yield MetadataChangeProposalWrapper(
                entityUrn=self.urn,
                aspect=DomainPropertiesClass(
                    name=self._effective_name(existing),
                    description=self.description,
                    parentDomain=self._resolved_parent_domain_urn,
                    # The YAML can't express these, so a full replace keeps them.
                    created=existing.created if existing else None,
                    customProperties=existing.customProperties if existing else {},
                ),
            )

        if self.owners is not None:
            yield MetadataChangeProposalWrapper(
                entityUrn=self.urn,
                aspect=OwnershipClass(
                    owners=[self._mint_owner(o) for o in self.owners]
                ),
            )

        if (
            self.institutional_memory is not None
            and self.institutional_memory.elements is not None
        ):
            create_stamp = self._mint_auditstamp("yaml")
            stored_stamps = {
                link.url: link.createStamp
                for link in (
                    existing_links.elements
                    if existing_links and existing_links.elements
                    else []
                )
            }
            yield MetadataChangeProposalWrapper(
                entityUrn=self.urn,
                aspect=InstitutionalMemoryClass(
                    elements=[
                        InstitutionalMemoryMetadataClass(
                            url=element.url,
                            description=element.description,
                            createStamp=stored_stamps.get(element.url, create_stamp),
                        )
                        for element in self.institutional_memory.elements or []
                    ]
                ),
            )

    def _effective_name(self, existing: Optional[DomainPropertiesClass]) -> str:
        # Without a display_name, never rename an existing domain to its raw id.
        if self.display_name is not None:
            return self.display_name
        return existing.name if existing is not None else self.id

    def emit(
        self,
        emitter: Emitter,
        upsert: bool,
        callback: Optional[Callable[[Exception, str], None]] = None,
    ) -> None:
        """Emit this Domain.

        When ``emitter`` is a :class:`DataHubGraph`, the parent (it must exist
        and must not be the domain or one of its descendants) and the name's
        uniqueness under it are checked first, and the stored
        ``domainProperties`` and links are read so that no patch is needed
        (see :meth:`generate_mcp`). The ``domainProperties`` write is
        conditional on the version read, so it fails rather than overwrite a
        change made in between.
        """
        existing: Optional[DomainPropertiesClass] = None
        existing_links: Optional[InstitutionalMemoryClass] = None
        version: Optional[str] = None
        if isinstance(emitter, DataHubGraph):
            existing, version = get_domain_properties_with_version(emitter, self.urn)
            if self.institutional_memory is not None:
                existing_links = emitter.get_aspect(self.urn, InstitutionalMemoryClass)
            if upsert and existing is None:
                logger.info(f"Domain {self.urn} does not exist, will create.")
                upsert = False
            parent = self._resolved_parent_domain_urn
            if parent and parent != self._validated_parent_domain_urn:
                validate_parent_domain(emitter, self.urn, parent)
            elif upsert and existing is not None:
                parent = existing.parentDomain
            assert_unique_sibling_name(
                emitter, self.urn, self._effective_name(existing), parent
            )
        for mcp in self.generate_mcp(
            upsert=upsert, existing=existing, existing_links=existing_links
        ):
            if (
                isinstance(emitter, DataHubGraph)
                and version is not None
                and isinstance(mcp, MetadataChangeProposalWrapper)
                and isinstance(mcp.aspect, DomainPropertiesClass)
            ):
                mcp.headers = {"If-Version-Match": version}
                # Synchronous, so a failed version check is reported here.
                emitter.emit(mcp, callback, emit_mode=EmitMode.SYNC_PRIMARY)
            else:
                emitter.emit(mcp, callback)

    @classmethod
    def from_yaml(
        cls,
        file: Path,
        graph: Optional[DataHubGraph] = None,
    ) -> "Domain":
        """Load a Domain from a YAML file.

        ``graph`` is required when ``parent_domain`` is a name or id rather
        than a URN. When a graph is given, the parent must exist and must not
        be the domain or one of its descendants.
        """
        with open(file) as fp:
            parsed_domain = cls.parse_obj_allow_extras(YAML(typ="rt").load(fp))

        if parsed_domain.parent_domain and not parsed_domain.parent_domain.startswith(
            "urn:li:"
        ):
            if graph is None:
                raise ValueError(
                    f"Domain {parsed_domain.id!r} references parent domain "
                    f"{parsed_domain.parent_domain!r} by name, but no DataHubGraph "
                    "was provided to resolve it. Pass a graph or use a fully-"
                    "qualified urn:li:domain:... value."
                )
            parsed_domain._resolved_parent_domain_urn = _resolve_parent_domain_name(
                parsed_domain.parent_domain, graph
            )
        parent = parsed_domain._resolved_parent_domain_urn
        if graph is not None and parent:
            validate_parent_domain(graph, parsed_domain.urn, parent)
            parsed_domain._validated_parent_domain_urn = parent
        return parsed_domain

    @classmethod
    def from_datahub(cls, graph: DataHubGraph, id: str) -> "Domain":
        """Materialize a :class:`Domain` from a live DataHub instance."""
        properties = graph.get_aspect(id, DomainPropertiesClass)
        if not properties:
            raise ValueError(f"Domain {id} has no domainProperties aspect.")

        owners_aspect: Optional[OwnershipClass] = graph.get_aspect(id, OwnershipClass)
        yaml_owners: Optional[List[Union[str, Ownership]]] = None
        if owners_aspect:
            yaml_owners = []
            for o in owners_aspect.owners:
                if o.type == OwnershipTypeClass.TECHNICAL_OWNER:
                    yaml_owners.append(o.owner)
                elif o.type == OwnershipTypeClass.CUSTOM:
                    yaml_owners.append(
                        Ownership(
                            id=o.owner, type=o.typeUrn or OwnershipTypeClass.CUSTOM
                        )
                    )
                else:
                    yaml_owners.append(Ownership(id=o.owner, type=str(o.type)))

        memory_aspect: Optional[InstitutionalMemoryClass] = graph.get_aspect(
            id, InstitutionalMemoryClass
        )
        institutional_memory = (
            InstitutionMemory(
                elements=[
                    InstitutionMemoryElement(
                        url=element.url, description=element.description
                    )
                    for element in memory_aspect.elements
                ]
            )
            if memory_aspect and memory_aspect.elements
            else None
        )

        return cls(
            id=id,
            display_name=properties.name,
            description=properties.description,
            parent_domain=properties.parentDomain,
            owners=yaml_owners,
            institutional_memory=institutional_memory,
        )

    def to_yaml(self, file: Path) -> None:
        with open(file, "w") as fp:
            yaml = YAML(typ="rt")
            yaml.indent(mapping=2, sequence=4, offset=2)
            yaml.default_flow_style = False
            yaml.dump(self.model_dump(exclude_unset=True, exclude_none=True), fp)

    @staticmethod
    def get_patch_builder(
        urn: str,
        system_metadata: Optional[SystemMetadataClass] = None,
        audit_header: Optional[KafkaAuditHeaderClass] = None,
    ) -> DomainPatchBuilder:
        return DomainPatchBuilder(
            urn=urn, system_metadata=system_metadata, audit_header=audit_header
        )
