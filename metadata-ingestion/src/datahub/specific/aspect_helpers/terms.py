from typing import Dict, Iterable, List, Optional, Union

from typing_extensions import Self

from datahub.emitter.mcp_patch_builder import (
    UNIT_SEPARATOR,
    MetadataPatchProposal,
    determine_array_primary_keys,
)
from datahub.metadata.schema_classes import (
    GlossaryTermAssociationClass as Term,
    GlossaryTermsClass,
    MetadataAttributionClass,
)
from datahub.metadata.urns import GlossaryTermUrn, Urn
from datahub.utilities.dedup_list import deduplicate_list
from datahub.utilities.urns.error import InvalidUrnError

DEFAULT_TERMS_KEY_FIELDS = ["urn", f"attribution{UNIT_SEPARATOR}source"]
_TERMS_APK = {"terms": DEFAULT_TERMS_KEY_FIELDS}

# Source first, so a single op at /terms/<source> addresses that source's whole group.
_SOURCE_SCOPED_TERMS_APK = {"terms": [f"attribution{UNIT_SEPARATOR}source", "urn"]}
_UNATTRIBUTED_SOURCE = ""


class HasTermsPatch(MetadataPatchProposal):
    def add_term(self, term: Term) -> Self:
        """Adds a glossary term to the entity.

        Uses compound-key semantics keyed by ``(urn, attribution.source)``.
        Unattributed terms use ``source=""``; attributed terms use the actual source.

        Args:
            term: The Term object representing the glossary term to be added.

        Returns:
            The patch builder instance.
        """
        source = (
            term.attribution.source
            if (term.attribution and term.attribution.source)
            else ""
        )
        self._add_patch(
            GlossaryTermsClass.ASPECT_NAME,
            "add",
            path=("terms", term.urn, source),
            value=term,
            array_primary_keys=_TERMS_APK,
        )
        return self

    def remove_term(
        self,
        term: Union[str, Urn],
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Removes a glossary term from the entity.

        Args:
            term: The term to remove, specified as a string or Urn object.
            attribution_source: When set, only that source's entry is removed.
                When omitted, all entries for this term URN are removed.

        Returns:
            The patch builder instance.
        """
        if isinstance(term, str) and not term.startswith("urn:li:glossaryTerm:"):
            term = GlossaryTermUrn(term)
        source = str(attribution_source) if attribution_source is not None else None
        path, array_primary_keys = determine_array_primary_keys(
            field_name="terms",
            default_key_fields=DEFAULT_TERMS_KEY_FIELDS,
            path=[str(term), source],
        )
        self._add_patch(
            GlossaryTermsClass.ASPECT_NAME,
            "remove",
            path=("terms", *path),
            value={},
            array_primary_keys=array_primary_keys,
        )
        return self

    def set_terms_for_source(
        self,
        term_urns: Iterable[Union[str, GlossaryTermUrn]],
        attribution_source: Union[str, Urn],
        *,
        actor: Union[str, Urn] = "urn:li:corpuser:datahub",
        attribution_time: int = 0,
        source_detail: Optional[Dict[str, str]] = None,
        remove_unattributed: bool = False,
    ) -> Self:
        """Sets the entity's glossary terms for one source only.

        Use this instead of emitting a full ``glossaryTerms`` aspect. A full aspect
        replaces every term on the entity, including terms a user added in the UI
        and terms written by other sources. This replaces only the terms
        attributed to ``attribution_source``: terms the source no longer reports
        are removed, and everything else is left alone. Works for any entity
        type: use ``HasTermsPatch(urn)`` for one that has no patch builder.

        These ops use different array keys from ``add_term`` and ``remove_term``,
        so ``build()`` emits them as a separate MCP.

        Args:
            term_urns: Every term the source currently reports for the entity. An
                empty list removes all of this source's terms.
            attribution_source: URN identifying the writer. It must be unique
                among everything that writes terms to this entity, because each
                call replaces all terms under it. The data platform URN works when
                one recipe per platform writes to the entity. If several recipes
                of the same platform can write to the same entity, use a URN that
                also identifies the recipe, such as one built from the platform
                instance.
            actor: Actor recorded in the attribution.
            attribution_time: Time recorded in the attribution. Keep it stable
                across runs: a changing value rewrites the aspect on every run
                even when the terms are unchanged.
            source_detail: Optional details recorded in the attribution.
            remove_unattributed: Also remove unattributed entries for the same
                terms. Set this for a source that used to emit the full aspect: it
                left its terms unattributed, and without this they show twice once
                the source switches to patching. The trade-off is that a term a
                user added in the UI that the source also reports is then owned by
                the source, and is removed when the source stops reporting it.

        Returns:
            The patch builder instance.
        """
        try:
            source = str(Urn.from_string(str(attribution_source)))
        except InvalidUrnError as e:
            raise ValueError(
                f"attribution_source must be a URN, got {attribution_source!r}"
            ) from e
        try:
            actor_urn = str(Urn.from_string(str(actor)))
        except InvalidUrnError as e:
            raise ValueError(f"actor must be a URN, got {actor!r}") from e
        terms: List[str] = []
        for term in term_urns:
            try:
                terms.append(str(GlossaryTermUrn.from_string(str(term))))
            except InvalidUrnError as e:
                raise ValueError(f"Not a glossary term URN: {term!r}") from e
        terms = deduplicate_list(terms)

        attribution = MetadataAttributionClass(
            time=attribution_time,
            actor=actor_urn,
            source=source,
            sourceDetail=source_detail,
        )
        if remove_unattributed:
            for term in terms:
                # Removing an entry that is not there is a no-op on the server.
                self._add_patch(
                    GlossaryTermsClass.ASPECT_NAME,
                    "remove",
                    path=("terms", _UNATTRIBUTED_SOURCE, term),
                    value={},
                    array_primary_keys=_SOURCE_SCOPED_TERMS_APK,
                )
        self._add_patch(
            GlossaryTermsClass.ASPECT_NAME,
            "add",
            path=("terms", source),
            value={
                term: Term(urn=term, attribution=attribution).to_obj() for term in terms
            },
            array_primary_keys=_SOURCE_SCOPED_TERMS_APK,
        )
        return self
