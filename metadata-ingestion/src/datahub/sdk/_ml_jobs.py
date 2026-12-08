from __future__ import annotations

from typing import Collection, List, Optional

from datahub.metadata.schema_classes import EdgeClass


def merge_jobs(
    urns: Optional[List[str]], edges: Optional[List[EdgeClass]]
) -> Optional[List[str]]:
    """Ingestion writes an ML model's jobs to the deprecated URN lists and the UI writes
    them as edges, so a reader needs both."""
    if urns is None and edges is None:
        return None
    return list(
        dict.fromkeys([*(urns or []), *(edge.destinationUrn for edge in edges or [])])
    )


def edges_without(
    edges: Optional[List[EdgeClass]], jobs: Collection[str]
) -> Optional[List[EdgeClass]]:
    if edges is None:
        return None
    return [edge for edge in edges if edge.destinationUrn not in jobs]


def edges_within(
    edges: Optional[List[EdgeClass]], jobs: Collection[str]
) -> Optional[List[EdgeClass]]:
    if edges is None:
        return None
    return [edge for edge in edges if edge.destinationUrn in jobs]
