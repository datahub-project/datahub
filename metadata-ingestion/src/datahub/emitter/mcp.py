import dataclasses
import json
import warnings
from typing import (
    TYPE_CHECKING,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from datahub.emitter.aspect import (
    ASPECT_MAP,
    JSON_CONTENT_TYPE,
    JSON_PATCH_CONTENT_TYPE,
)
from datahub.emitter.serialization_helper import post_json_transform, pre_json_transform
from datahub.emitter.transform_operation import cap_transform_operation
from datahub.errors import DataHubDeprecationWarning
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    DictWrapper,
    GenericAspectClass,
    KafkaAuditHeaderClass,
    MetadataChangeEventClass,
    MetadataChangeLogClass,
    MetadataChangeProposalClass,
    StatusClass,
    SystemMetadataClass,
    _Aspect,
)
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.urn import Urn, guess_entity_type

if TYPE_CHECKING:
    from datahub.ingestion.api.workunit import MetadataWorkUnit

_ENTITY_TYPE_UNSET = "ENTITY_TYPE_UNSET"


def validate_emitted_urn(urn: Optional[str]) -> None:
    """Reject an urn that DataHub would store but could never read back.

    GMS only rejects reserved characters inside urn components when
    STRICT_URN_VALIDATION_ENABLED is set, and that defaults to false. Without
    this guard such an urn is accepted, persisted, and then fails every typed-urn
    read of that entity forever, with nothing surfaced at write time.
    See https://github.com/datahub-project/datahub/issues/19086.

    Parsing with Urn.from_string keeps the guard exactly as permissive as a
    reader, so it can only reject urns that were already unreadable.
    """
    if urn is None:
        return
    try:
        Urn.from_string(urn)
    except InvalidUrnError as e:
        # The generated urn classes name the offending field but not its value,
        # which is undiagnosable when emitting in bulk.
        raise InvalidUrnError(f"Cannot emit {urn}: {e}") from e


def removed_set_by_patch(aspect: GenericAspectClass) -> Optional[bool]:
    """The value a status patch sets ``removed`` to, or None if the payload is
    malformed or does anything else."""
    if aspect.contentType != JSON_PATCH_CONTENT_TYPE:
        return None
    try:
        operations = json.loads(aspect.value)
    except ValueError:
        return None
    for removed in (True, False):
        if operations == [{"op": "add", "path": "/removed", "value": removed}]:
            return removed
    return None


def _is_soft_delete(
    mcp: Union[MetadataChangeProposalClass, "MetadataChangeProposalWrapper"],
) -> bool:
    if mcp.aspectName != "status":
        return False
    if isinstance(mcp.aspect, StatusClass):
        return mcp.aspect.removed
    if isinstance(mcp.aspect, GenericAspectClass):
        if removed_set_by_patch(mcp.aspect):
            return True
        try:
            return json.loads(mcp.aspect.value).get("removed") is True
        except (ValueError, AttributeError):
            return False
    return False


def validate_emitted_mcp(
    mcp: Union[MetadataChangeProposalClass, "MetadataChangeProposalWrapper"],
) -> None:
    """validate_emitted_urn, except that a soft delete is always let through.

    `datahub delete` and stateful ingestion's stale-entity removal write
    Status(removed=True). Rejecting it would leave an urn stored before this
    guard existed with no way out but a hard delete.
    """
    if not _is_soft_delete(mcp):
        validate_emitted_urn(mcp.entityUrn)


def validate_emitted_mce(mce: MetadataChangeEventClass) -> None:
    """validate_emitted_mcp for a whole snapshot, run before any aspect is sent.

    A snapshot of only soft deletes is let through. Otherwise the urn is checked
    once, so a soft-delete aspect is never sent ahead of a sibling that fails.
    """
    aspects = mce.proposedSnapshot.aspects
    if aspects and all(isinstance(a, StatusClass) and a.removed for a in aspects):
        return
    validate_emitted_urn(mce.proposedSnapshot.urn)


def _make_generic_aspect(codegen_obj: DictWrapper) -> GenericAspectClass:
    obj = codegen_obj.to_obj()
    # Cut the to_obj() copy so the caller's aspect keeps its full text.
    for fine_grained in obj.get("fineGrainedLineages") or []:
        if fine_grained.get("transformOperation"):
            fine_grained["transformOperation"] = cap_transform_operation(
                fine_grained["transformOperation"]
            )
    serialized = json.dumps(pre_json_transform(obj))
    return GenericAspectClass(
        value=serialized.encode(),
        contentType=JSON_CONTENT_TYPE,
    )


def _try_from_generic_aspect(
    aspectName: Optional[str],
    aspect: Optional[GenericAspectClass],
) -> Tuple[bool, Optional[_Aspect]]:
    # The first value in the tuple indicates the success of the conversion,
    # while the second value is the deserialized aspect.

    if aspect is None:
        return True, None
    assert aspectName is not None, "aspectName must be set if aspect is set"

    if aspect.contentType != JSON_CONTENT_TYPE:
        return False, None

    if aspectName not in ASPECT_MAP:
        return False, None

    aspect_cls = ASPECT_MAP[aspectName]

    serialized = aspect.value.decode()
    obj = post_json_transform(json.loads(serialized))

    return True, aspect_cls.from_obj(obj)


@dataclasses.dataclass
class MetadataChangeProposalWrapper:
    # TODO: remove manually set aspectName from the codebase
    # TODO: (after) remove aspectName field from this class
    # TODO: remove manually set entityType from the codebase

    entityType: str = _ENTITY_TYPE_UNSET
    changeType: Union[str, ChangeTypeClass] = ChangeTypeClass.UPSERT
    entityUrn: Union[None, str] = None
    entityKeyAspect: Union[None, _Aspect] = None
    auditHeader: Union[None, KafkaAuditHeaderClass] = None
    aspectName: Union[None, str] = None
    aspect: Union[None, _Aspect] = None
    systemMetadata: Union[None, SystemMetadataClass] = None
    headers: Union[None, Dict[str, str]] = None

    def __post_init__(self) -> None:
        if self.entityUrn and self.entityType == _ENTITY_TYPE_UNSET:
            self.entityType = guess_entity_type(self.entityUrn)
        elif self.entityUrn and self.entityType:
            guessed_entity_type = guess_entity_type(self.entityUrn)
            if self.entityType.lower() != guessed_entity_type.lower():
                # If they aren't a case-ignored match, raise an error.
                raise ValueError(
                    f"entityType {self.entityType} does not match the entity type {guessed_entity_type} from entityUrn {self.entityUrn}",
                )
            elif self.entityType != guessed_entity_type:
                # If they only differ in case, normalize and print a warning.
                self.entityType = guessed_entity_type
                warnings.warn(
                    f"The passed entityType {self.entityType} differs in case from the expected entity type {guessed_entity_type}. "
                    "This will be automatically corrected for now, but will become an error in a future release. "
                    "Note that the entityType field is optional and will be automatically inferred from the entityUrn.",
                    DataHubDeprecationWarning,
                    stacklevel=3,
                )
        elif self.entityType == _ENTITY_TYPE_UNSET:
            raise ValueError("entityType must be set if entityUrn is not set")

        if not self.entityUrn and not self.entityKeyAspect:
            raise ValueError("entityUrn or entityKeyAspect must be set")

        if not self.aspectName and self.aspect:
            self.aspectName = self.aspect.get_aspect_name()
        elif (
            self.aspectName
            and self.aspect
            and self.aspectName != self.aspect.get_aspect_name()
        ):
            raise ValueError(
                f"aspectName {self.aspectName} does not match aspect type {type(self.aspect)} with name {self.aspect.get_aspect_name()}"
            )

    @classmethod
    def construct_many(
        cls, entityUrn: str, aspects: Sequence[Optional[_Aspect]]
    ) -> List["MetadataChangeProposalWrapper"]:
        return [cls(entityUrn=entityUrn, aspect=aspect) for aspect in aspects if aspect]

    def _make_mcp_without_aspects(self) -> MetadataChangeProposalClass:
        return MetadataChangeProposalClass(
            entityType=self.entityType,
            entityUrn=self.entityUrn,
            changeType=self.changeType,
            auditHeader=self.auditHeader,
            aspectName=self.aspectName,
            systemMetadata=self.systemMetadata,
            headers=self.headers,
        )

    def make_mcp(self) -> MetadataChangeProposalClass:
        serializedEntityKeyAspect: Union[None, GenericAspectClass] = None
        if isinstance(self.entityKeyAspect, DictWrapper):
            serializedEntityKeyAspect = _make_generic_aspect(self.entityKeyAspect)

        serializedAspect = None
        if self.aspect is not None:
            serializedAspect = _make_generic_aspect(self.aspect)

        mcp = self._make_mcp_without_aspects()
        mcp.entityKeyAspect = serializedEntityKeyAspect
        mcp.aspect = serializedAspect
        return mcp

    def validate(self) -> bool:
        if self.entityUrn is None and self.entityKeyAspect is None:
            return False
        if self.entityUrn is not None and self.entityKeyAspect is not None:
            return False
        if self.entityKeyAspect is not None and not self.entityKeyAspect.validate():
            return False
        if self.aspect and not self.aspect.validate():
            return False
        if not self._make_mcp_without_aspects().validate():
            # PERF: Because we've already validated the aspects above, we can skip
            # re-validating them by using _make_mcp_without_aspects() instead of
            # make_mcp(). This way, we avoid doing unnecessary JSON serialization.
            return False
        return True

    def to_obj(self, tuples: bool = False, simplified_structure: bool = False) -> dict:
        # The simplified_structure parameter is used to make the output
        # not contain nested JSON strings. Instead, it unpacks the JSON
        # string into an object.

        obj = self.make_mcp().to_obj(tuples=tuples)
        if simplified_structure:
            # Undo the double JSON serialization that happens in the MCP aspect.
            if (
                obj.get("aspect")
                and obj["aspect"].get("contentType") == JSON_CONTENT_TYPE
            ):
                obj["aspect"] = {"json": json.loads(obj["aspect"]["value"])}
        return obj

    @classmethod
    def from_obj(
        cls, obj: dict, tuples: bool = False
    ) -> Union["MetadataChangeProposalWrapper", MetadataChangeProposalClass]:
        """
        Attempt to deserialize into an MCPW, but fall back
        to a standard MCP if we're missing codegen'd classes for the
        entity key or aspect.
        """

        # Redo the double JSON serialization so that the rest of deserialization
        # routine works.
        if obj.get("aspect") and obj["aspect"].get("json"):
            obj["aspect"] = {
                "contentType": JSON_CONTENT_TYPE,
                "value": json.dumps(obj["aspect"]["json"]),
            }

        mcpc = MetadataChangeProposalClass.from_obj(obj, tuples=tuples)

        # We don't know how to deserialize the entity key aspects yet.
        if mcpc.entityKeyAspect is not None:
            return mcpc

        # Try to deserialize the aspect.
        return cls.try_from_mcpc(mcpc) or mcpc

    @classmethod
    def try_from_mcpc(
        cls, mcpc: MetadataChangeProposalClass
    ) -> Optional["MetadataChangeProposalWrapper"]:
        """Attempts to create a MetadataChangeProposalWrapper from a MetadataChangeProposalClass.
        Neatly handles unsupported, expected cases, such as unknown aspect types or non-json content type.

        Raises:
            Exception if the generic aspect is invalid, e.g. contains invalid json.
        """

        if mcpc.changeType != ChangeTypeClass.UPSERT:
            # We can only generate MCPWs for upserts.
            return None

        converted, aspect = _try_from_generic_aspect(mcpc.aspectName, mcpc.aspect)
        if converted:
            return cls(
                entityType=mcpc.entityType,
                entityUrn=mcpc.entityUrn,
                changeType=mcpc.changeType,
                auditHeader=mcpc.auditHeader,
                aspectName=mcpc.aspectName,
                aspect=aspect,
                systemMetadata=mcpc.systemMetadata,
                headers=mcpc.headers,
            )
        else:
            return None

    @classmethod
    def try_from_mcl(
        cls, mcl: MetadataChangeLogClass
    ) -> Union["MetadataChangeProposalWrapper", MetadataChangeProposalClass]:
        mcpc = MetadataChangeProposalClass(
            entityUrn=mcl.entityUrn,
            entityType=mcl.entityType,
            entityKeyAspect=mcl.entityKeyAspect,
            aspect=mcl.aspect,
            aspectName=mcl.aspectName,
            changeType=mcl.changeType,
            auditHeader=mcl.auditHeader,
            systemMetadata=mcl.systemMetadata,
            headers=mcl.headers,
        )
        return cls.try_from_mcpc(mcpc) or mcpc

    @classmethod
    def from_obj_require_wrapper(
        cls, obj: dict, tuples: bool = False
    ) -> "MetadataChangeProposalWrapper":
        mcp = cls.from_obj(obj, tuples=tuples)
        assert isinstance(mcp, cls)
        return mcp

    def as_workunit(
        self, *, treat_errors_as_warnings: bool = False, is_primary_source: bool = True
    ) -> "MetadataWorkUnit":
        from datahub.ingestion.api.workunit import MetadataWorkUnit

        id = MetadataWorkUnit.generate_workunit_id(self)
        return MetadataWorkUnit(
            id=id,
            mcp=self,
            treat_errors_as_warnings=treat_errors_as_warnings,
            is_primary_source=is_primary_source,
        )


def mcps_from_mce(
    mce: MetadataChangeEventClass,
) -> Iterable[MetadataChangeProposalWrapper]:
    for aspect in mce.proposedSnapshot.aspects:
        yield MetadataChangeProposalWrapper(
            entityUrn=mce.proposedSnapshot.urn,
            auditHeader=mce.auditHeader,
            aspect=aspect,
            systemMetadata=mce.systemMetadata,
        )
