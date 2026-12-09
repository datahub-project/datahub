import json
import logging
from abc import ABCMeta, abstractmethod
from typing import ClassVar, List, Optional, Sequence, Set, cast

from datahub.configuration.common import (
    TransformerSemantics,
    TransformerSemanticsConfigModel,
)
from datahub.emitter.mce_builder import Aspect
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.transformer.base_transformer import (
    BaseTransformer,
    SingleAspectTransformer,
    SourcePatchAwareTransformer,
)
from datahub.metadata.schema_classes import (
    GenericAspectClass,
    GlobalTagsClass,
    GlossaryTermAssociationClass,
    MetadataChangeProposalClass,
)
from datahub.specific.aspect_helpers.terms import HasTermsPatch
from datahub.utilities.dedup_list import deduplicate_list

log = logging.getLogger(__name__)


def _term_urns_in_patches(patches: Sequence[MetadataChangeProposalClass]) -> Set[str]:
    """Term URNs that glossaryTerms PATCHes add, as built by HasTermsPatch."""
    urns: Set[str] = set()
    for patch in patches:
        if not isinstance(patch.aspect, GenericAspectClass):
            continue
        try:
            payload = json.loads(patch.aspect.value)
        except ValueError:
            log.debug(f"Could not parse glossaryTerms PATCH for {patch.entityUrn}")
            continue
        ops = payload.get("patch") if isinstance(payload, dict) else payload
        if not isinstance(ops, list):
            continue
        # A malformed op is left for the sink to reject; it must not stop the run.
        for op in ops:
            if not isinstance(op, dict):
                continue
            value = op.get("value") if op.get("op") == "add" else None
            if not isinstance(value, dict):
                continue
            # One term at /terms/<urn>/<source>, or a source's group of terms at
            # /terms/<source>.
            items = [value] if "urn" in value else list(value.values())
            urns.update(
                item["urn"]
                for item in items
                if isinstance(item, dict) and isinstance(item.get("urn"), str)
            )
    return urns


class AddsTermsByPatch(SourcePatchAwareTransformer, metaclass=ABCMeta):
    """Adds a transformer's terms by PATCH to an entity whose source patched its
    glossaryTerms, so the source's terms are kept.

    Settings that remove existing terms, replace_existing and semantics: OVERWRITE,
    do not apply to such an entity: there is no incoming term list to replace,
    and the source's patch sets the source's own terms. When a recipe sets them
    explicitly, a warning says so once per run.
    """

    config: TransformerSemanticsConfigModel
    _warned_settings_ignored: bool = False
    # Whether this transformer reads replace_existing at all; it is only
    # "skipped" for patched entities if it applies to the others.
    uses_replace_existing: ClassVar[bool] = False

    def _warn_if_settings_ignored(self) -> None:
        if self._warned_settings_ignored:
            return
        ignored = []
        if self.uses_replace_existing and self.config.replace_existing:
            ignored.append("replace_existing: true")
        if (
            "semantics" in self.config.model_fields_set
            and self.config.semantics == TransformerSemantics.OVERWRITE
        ):
            ignored.append("semantics: OVERWRITE")
        if ignored:
            log.warning(
                f"{type(self).__name__}: {' and '.join(ignored)} do not apply to "
                "entities whose source sent its glossary terms as a patch. This "
                "transformer adds its terms to them and keeps the source's terms."
            )
            self._warned_settings_ignored = True

    @abstractmethod
    def terms_to_add(self, entity_urn: str) -> List[GlossaryTermAssociationClass]:
        """The terms this transformer adds to the entity. Existing terms are not
        checked. Called once per entity, so implementations may change the server,
        as tags_to_term does when it removes the tags it maps."""

    def patch_for_patched_entity(
        self,
        entity_urn: str,
        source_patches: Sequence[MetadataChangeProposalClass],
    ) -> Optional[MetadataChangeProposalClass]:
        self._warn_if_settings_ignored()
        # A term the source also sets would otherwise be stored twice: once under
        # the source's attribution and once unattributed.
        set_by_source = _term_urns_in_patches(source_patches)
        terms = [
            term
            for term in self.terms_to_add(entity_urn)
            if term.urn not in set_by_source
        ]
        if not terms:
            return None
        patch = HasTermsPatch(entity_urn)
        for term in terms:
            patch.add_term(term)
        (mcp,) = patch.build()
        return mcp


class DatasetTransformer(BaseTransformer, SingleAspectTransformer, metaclass=ABCMeta):
    """Transformer that does transform sequentially on each dataset."""

    def __init__(self):
        super().__init__()

    def entity_types(self) -> List[str]:
        return ["dataset"]


class OwnershipTransformer(
    DatasetTransformer, SingleAspectTransformer, metaclass=ABCMeta
):
    def aspect_name(self) -> str:
        return "ownership"

    def entity_types(self) -> List[str]:
        return [
            "dataset",
            "dataJob",
            "dataFlow",
            "chart",
            "dashboard",
        ]


class TagTransformer(BaseTransformer, SingleAspectTransformer, metaclass=ABCMeta):
    """Transformer that does transform sequentially on each tag."""

    def __init__(self):
        super().__init__()

    def entity_types(self) -> List[str]:
        return ["dataset", "container"]


class ContainerTransformer(BaseTransformer, SingleAspectTransformer, metaclass=ABCMeta):
    """Transformer that does transform sequentially on each dataset."""

    def __init__(self):
        super().__init__()

    def entity_types(self) -> List[str]:
        return ["container"]


class DatasetDomainTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "domains"


class DatasetStatusTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "status"


class DatasetTagsTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "globalTags"

    @staticmethod
    def merge_with_server_global_tags(
        graph: DataHubGraph, urn: str, global_tags_aspect: Optional[GlobalTagsClass]
    ) -> Optional[GlobalTagsClass]:
        if not global_tags_aspect or not global_tags_aspect.tags:
            # nothing to add, no need to consult server
            return None

        # Merge the transformed tags with existing server tags.
        # The transformed tags takes precedence, which may change the tag context.
        server_global_tags_aspect = graph.get_tags(entity_urn=urn)
        if server_global_tags_aspect:
            global_tags_aspect.tags = list(
                {
                    **{tag.tag: tag for tag in server_global_tags_aspect.tags},
                    **{tag.tag: tag for tag in global_tags_aspect.tags},
                }.values()
            )

        return global_tags_aspect

    @staticmethod
    def update_if_keep_existing(
        config: TransformerSemanticsConfigModel,
        in_global_tags_aspect: GlobalTagsClass,
        out_global_tags_aspect: GlobalTagsClass,
    ) -> None:
        """Check if user want to keep existing tags"""
        if in_global_tags_aspect is not None and config.replace_existing is False:
            out_global_tags_aspect.tags.extend(in_global_tags_aspect.tags)

    @staticmethod
    def get_result_semantics(
        config: TransformerSemanticsConfigModel,
        graph: Optional[DataHubGraph],
        urn: str,
        out_global_tags_aspect: Optional[GlobalTagsClass],
    ) -> Optional[Aspect]:
        if out_global_tags_aspect is not None:
            out_global_tags_aspect.tags = deduplicate_list(
                out_global_tags_aspect.tags, key=lambda tag: tag.tag, keep="last"
            )

        if config.semantics == TransformerSemantics.PATCH:
            assert graph
            return cast(
                Optional[Aspect],
                DatasetTagsTransformer.merge_with_server_global_tags(
                    graph, urn, out_global_tags_aspect
                ),
            )

        return cast(Aspect, out_global_tags_aspect)


class DatasetTermsTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "glossaryTerms"


class DatasetPropertiesTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "datasetProperties"


class DatasetBrowsePathsTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "browsePaths"


class DatasetSchemaMetadataTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "schemaMetadata"


class DatasetDataproductTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "dataProductProperties"


class DatasetUsageStatisticsTransformer(DatasetTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "datasetUsageStatistics"


class TagsToTermTransformer(TagTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "glossaryTerms"


class ContainerPropertiesTransformer(ContainerTransformer, metaclass=ABCMeta):
    def aspect_name(self) -> str:
        return "containerProperties"
