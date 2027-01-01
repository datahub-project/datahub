import logging
from dataclasses import dataclass
from typing import Iterable, Optional, Type, TypeVar, Union, overload

from datahub.emitter.aspect import JSON_PATCH_CONTENT_TYPE, TIMESERIES_ASPECT_MAP
from datahub.emitter.mcp import (
    MetadataChangeProposalWrapper,
    _make_generic_aspect,
    mcps_from_mce,
)
from datahub.ingestion.api.common import WorkUnit
from datahub.metadata.com.linkedin.pegasus2avro.mxe import (
    MetadataChangeEvent,
    MetadataChangeProposal,
)
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    GenericAspectClass,
    _Aspect,
)
from datahub.utilities.deprecation import warn_deprecated_once

logger = logging.getLogger(__name__)

_MCE_WORKUNIT_DEPRECATION_MESSAGE = (
    "Building a MetadataWorkUnit from a MetadataChangeEvent (MetadataWorkUnit(mce=...), "
    "MetadataWorkUnit.from_metadata or auto_workunit) is deprecated and will be removed "
    "no earlier than June 2027. Use MetadataChangeProposalWrapper(...).as_workunit() instead."
)

T_Aspect = TypeVar("T_Aspect", bound=_Aspect)


@dataclass
class MetadataWorkUnit(WorkUnit):
    metadata: Union[
        MetadataChangeEvent, MetadataChangeProposal, MetadataChangeProposalWrapper
    ]

    # A workunit creator can determine if this workunit is allowed to fail.
    # TODO: This flag was initially added during the rollout of the subType aspect
    # to improve backwards compatibility, but is not really needed anymore and so
    # should be removed.
    treat_errors_as_warnings: bool = False

    # When this is set to false, this MWU will be ignored by automatic helpers
    # like auto_status_aspect and auto_stale_entity_removal.
    is_primary_source: bool = True

    @overload
    def __init__(
        self, id: str, mce: MetadataChangeEvent, *, is_primary_source: bool = True
    ):
        # TODO: Force `mce` to be a keyword-only argument.
        ...

    @overload
    def __init__(
        self,
        id: str,
        *,
        mcp_raw: MetadataChangeProposal,
        treat_errors_as_warnings: bool = False,
        is_primary_source: bool = True,
    ):
        # We force `mcp_raw` to be a keyword-only argument.
        ...

    @overload
    def __init__(
        self,
        id: str,
        *,
        mcp: MetadataChangeProposalWrapper,
        treat_errors_as_warnings: bool = False,
        is_primary_source: bool = True,
    ):
        # We force `mcp` to be a keyword-only argument.
        ...

    def __init__(
        self,
        id: str,
        mce: Optional[MetadataChangeEvent] = None,
        mcp: Optional[MetadataChangeProposalWrapper] = None,
        mcp_raw: Optional[MetadataChangeProposal] = None,
        treat_errors_as_warnings: bool = False,
        is_primary_source: bool = True,
    ):
        super().__init__(id)
        self.treat_errors_as_warnings = treat_errors_as_warnings
        self.is_primary_source = is_primary_source

        if sum(1 if v else 0 for v in [mce, mcp, mcp_raw]) != 1:
            raise ValueError("exactly one of mce, mcp, or mcp_raw must be provided")

        if mcp_raw:
            assert not (mce or mcp)
            self.metadata = mcp_raw
        elif mce and not mcp:
            warn_deprecated_once(_MCE_WORKUNIT_DEPRECATION_MESSAGE)
            self.metadata = mce
        elif mcp and not mce:
            self.metadata = mcp

    def as_workunit(self, mcp: MetadataChangeProposal) -> "MetadataWorkUnit":
        """A new workunit for ``mcp`` carrying this workunit's flags.

        Rebuilding a workunit by hand (e.g. when a processor converts an
        aspect to a patch) drops ``is_primary_source`` and
        ``treat_errors_as_warnings`` unless every call site remembers to
        copy them; building from the original keeps them by construction.
        """
        return MetadataWorkUnit(
            id=self.generate_workunit_id(mcp),
            mcp_raw=mcp,
            treat_errors_as_warnings=self.treat_errors_as_warnings,
            is_primary_source=self.is_primary_source,
        )

    def get_metadata(self) -> dict:
        return {"metadata": self.metadata}

    def get_urn(self) -> str:
        if isinstance(self.metadata, MetadataChangeEvent):
            return self.metadata.proposedSnapshot.urn
        else:
            assert self.metadata.entityUrn
            return self.metadata.entityUrn

    @classmethod
    def generate_workunit_id(
        cls,
        item: Union[
            MetadataChangeEvent, MetadataChangeProposal, MetadataChangeProposalWrapper
        ],
    ) -> str:
        if isinstance(item, MetadataChangeEvent):
            return f"{item.proposedSnapshot.urn}/mce"
        elif isinstance(item, (MetadataChangeProposalWrapper, MetadataChangeProposal)):
            if item.aspect and item.aspectName in TIMESERIES_ASPECT_MAP:
                # TODO: Make this a cleaner interface.
                ts = getattr(item.aspect, "timestampMillis", None)
                assert ts is not None

                # If the aspect is a timeseries aspect, include the timestampMillis in the ID.
                return f"{item.entityUrn}-{item.aspectName}-{ts}"

            return f"{item.entityUrn}-{item.aspectName}"
        else:
            raise ValueError(f"Unexpected type {type(item)}")

    def get_aspect_of_type(self, aspect_cls: Type[T_Aspect]) -> Optional[T_Aspect]:
        aspects: list
        if isinstance(self.metadata, MetadataChangeEvent):
            aspects = self.metadata.proposedSnapshot.aspects
        elif isinstance(self.metadata, MetadataChangeProposalWrapper):
            aspects = [self.metadata.aspect]
        elif isinstance(self.metadata, MetadataChangeProposal):
            aspects = []
            # Best effort attempt to deserialize MetadataChangeProposalClass
            if self.metadata.aspectName == aspect_cls.ASPECT_NAME:
                try:
                    mcp = MetadataChangeProposalWrapper.try_from_mcpc(self.metadata)
                    if mcp:
                        aspects = [mcp.aspect]
                except Exception:
                    pass
        else:
            raise ValueError(f"Unexpected type {type(self.metadata)}")

        aspects = [a for a in aspects if isinstance(a, aspect_cls)]
        if len(aspects) > 1:
            logger.warning(f"Found multiple aspects of type {aspect_cls} in MCE {self}")
        return aspects[-1] if aspects else None

    def write_back_aspect(self, aspect: _Aspect) -> None:
        """Persist a mutated aspect back into this workunit, if needed.

        ``get_aspect_of_type`` returns the live aspect for MCE and
        MetadataChangeProposalWrapper workunits, so in-place mutations are
        already reflected in what gets emitted and this is a no-op for them.
        A raw MetadataChangeProposal (e.g. workunits from the file source)
        instead hands back a throwaway deserialized copy, so the mutation
        would be silently dropped unless it is re-serialized into the
        proposal's generic aspect. Callers should invoke this only when a
        mutation actually happened, so an unchanged raw MCP is never
        re-serialized. Note that re-serialization is lossy for fields this
        client's schema does not know: unknown JSON fields in the original
        aspect are dropped (and Avro defaults are filled in) when the
        mutated aspect is written back.

        For a raw MCP the aspect must be a full upsert of the proposal's
        ``aspectName``; anything else would corrupt the proposal (e.g.
        replacing JSON-patch content with full aspect JSON while
        ``changeType`` stays PATCH), so it raises ``ValueError``.
        """
        if not isinstance(self.metadata, MetadataChangeProposal):
            return
        if self.metadata.changeType != ChangeTypeClass.UPSERT:
            raise ValueError(
                "write_back_aspect only supports raw UPSERT proposals, "
                f"got changeType={self.metadata.changeType!r}"
            )
        if self.metadata.aspectName != aspect.get_aspect_name():
            raise ValueError(
                "write_back_aspect aspect type does not match the proposal: "
                f"aspectName={self.metadata.aspectName!r}, "
                f"aspect={aspect.get_aspect_name()!r}"
            )
        self.metadata.aspect = _make_generic_aspect(aspect)

    def get_json_patch_aspect(
        self, aspect_cls: Type[_Aspect]
    ) -> Optional[GenericAspectClass]:
        """Return the raw JSON patch payload if this is a PATCH of the given aspect."""
        mcp = self.metadata
        if (
            isinstance(mcp, MetadataChangeProposal)
            and mcp.changeType == ChangeTypeClass.PATCH
            and mcp.aspectName == aspect_cls.ASPECT_NAME
            and mcp.aspect is not None
            and mcp.aspect.contentType == JSON_PATCH_CONTENT_TYPE
        ):
            return mcp.aspect
        return None

    def decompose_mce_into_mcps(self) -> Iterable["MetadataWorkUnit"]:
        assert isinstance(self.metadata, MetadataChangeEvent)

        yield from [
            MetadataWorkUnit(
                id=self.id,
                mcp=mcpw,
                treat_errors_as_warnings=self.treat_errors_as_warnings,
                is_primary_source=self.is_primary_source,
            )
            for mcpw in mcps_from_mce(self.metadata)
        ]

    @classmethod
    def from_metadata(
        cls,
        metadata: Union[
            MetadataChangeEvent, MetadataChangeProposal, MetadataChangeProposalWrapper
        ],
        id: Optional[str] = None,
    ) -> "MetadataWorkUnit":
        workunit_id = id or cls.generate_workunit_id(metadata)

        if isinstance(metadata, MetadataChangeEvent):
            return MetadataWorkUnit(id=workunit_id, mce=metadata)
        elif isinstance(metadata, (MetadataChangeProposal)):
            return MetadataWorkUnit(id=workunit_id, mcp_raw=metadata)
        elif isinstance(metadata, MetadataChangeProposalWrapper):
            return MetadataWorkUnit(id=workunit_id, mcp=metadata)
        else:
            raise ValueError(f"Unexpected metadata type {type(metadata)}")
