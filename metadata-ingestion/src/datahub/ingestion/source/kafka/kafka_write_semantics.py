from typing import Dict, List, Optional, Tuple

from datahub.emitter.mce_builder import make_tag_urn
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    GlossaryTermsClass,
    OwnerClass,
    OwnershipClass,
)


# Same merge rules as the dbt source's PATCH write semantics, so the two behave alike.
def merge_tags(
    graph: DataHubGraph, entity_urn: str, new_tag_urns: List[str], tag_prefix: str
) -> List[str]:
    """New tags plus the existing ones, minus existing tags carrying `tag_prefix` (ours)."""
    merged = dict.fromkeys(new_tag_urns)
    existing = graph.get_tags(entity_urn)
    if existing and existing.tags:
        prefix_urn = make_tag_urn(tag_prefix) if tag_prefix else None
        for association in existing.tags:
            if prefix_urn and association.tag.startswith(prefix_urn):
                continue
            merged.setdefault(association.tag)
    return list(merged)


def merge_owners(
    graph: DataHubGraph,
    entity_urn: str,
    new_owners: OwnershipClass,
    source_type: str,
) -> OwnershipClass:
    """New owners plus existing owners that this source (`source_type`) did not add."""
    owners: List[OwnerClass] = list(new_owners.owners)
    existing = graph.get_ownership(entity_urn)
    if existing and existing.owners:
        new_urns = {owner.owner for owner in new_owners.owners}
        for owner in existing.owners:
            if owner.owner in new_urns:
                continue
            if not owner.source or owner.source.type != source_type:
                owners.append(owner)
    # Provenance is part of the identity (as in dbt): owners kept because another
    # source added them must not collapse into this source's entry.
    deduped: Dict[Tuple[str, str, str, str], OwnerClass] = {}
    for owner in owners:
        source = str(owner.source.type) if owner.source and owner.source.type else ""
        deduped.setdefault(
            (owner.owner, str(owner.type), str(owner.typeUrn), source), owner
        )
    return OwnershipClass(
        owners=list(deduped.values()), lastModified=new_owners.lastModified
    )


def drop_source_owners(
    graph: DataHubGraph, entity_urn: str, source_type: str
) -> Optional[OwnershipClass]:
    """Existing owners without the ones `source_type` added; None if it added none.

    For PATCH runs where the schema and catalog name no owners: owners an earlier
    run wrote must still go, but an entity with none of them needn't be written.
    """
    existing = graph.get_ownership(entity_urn)
    if not existing or not existing.owners:
        return None
    kept = [
        owner
        for owner in existing.owners
        if not owner.source or owner.source.type != source_type
    ]
    if len(kept) == len(existing.owners):
        return None
    return OwnershipClass(owners=kept, lastModified=existing.lastModified)


def drop_prefixed_tags(
    graph: DataHubGraph, entity_urn: str, tag_prefix: str
) -> Optional[List[str]]:
    """Existing tags without the ones carrying `tag_prefix`; None if none carry it."""
    existing = graph.get_tags(entity_urn)
    if not tag_prefix or not existing or not existing.tags:
        return None
    prefix_urn = make_tag_urn(tag_prefix)
    kept = [a.tag for a in existing.tags if not a.tag.startswith(prefix_urn)]
    if len(kept) == len(existing.tags):
        return None
    return kept


def merge_terms(
    graph: DataHubGraph, entity_urn: str, new_terms: GlossaryTermsClass
) -> GlossaryTermsClass:
    existing: Optional[GlossaryTermsClass] = graph.get_glossary_terms(entity_urn)
    if existing and existing.terms:
        known = {term.urn for term in new_terms.terms}
        new_terms.terms = new_terms.terms + [
            term for term in existing.terms if term.urn not in known
        ]
    return new_terms
