from __future__ import annotations

from typing import List, Sequence, Union

from typing_extensions import TypeAlias

from datahub.errors import InvalidUpstreamUrnError
from datahub.metadata.schema_classes import EdgeClass, UpstreamMetricsClass
from datahub.metadata.urns import MetricUrn
from datahub.sdk._semantic_shared import as_input_list
from datahub.sdk._utils import add_list_unique
from datahub.sdk.entity import Entity
from datahub.sdk.metric import Metric
from datahub.utilities.urns.error import InvalidUrnError

MetricInputType: TypeAlias = Union[str, MetricUrn, Metric]
UpstreamMetricsInputType: TypeAlias = Sequence[MetricInputType]


def _metric_urn_from_input(value: MetricInputType) -> MetricUrn:
    if isinstance(value, Metric):
        return value.urn
    if isinstance(value, MetricUrn):
        return value
    try:
        return MetricUrn.from_string(value)
    except InvalidUrnError as e:
        raise InvalidUpstreamUrnError(
            f"upstream_metrics entry is not a metric URN: {value!r}."
        ) from e


def _edge_key(edge: EdgeClass) -> str:
    return edge.destinationUrn


class HasUpstreamMetrics(Entity):
    """Metrics this entity reads, written on its ``upstreamMetrics`` aspect.

    The edge is owned by the consumer (chart, dashboard or dataset); the
    metric's downstream lineage is derived from it by the server.

    ``upstreamMetrics`` is a snapshot: whatever is set is written in full. If
    nothing is set, the aspect is not emitted and the server copy is left
    alone. Setting ``[]`` emits an empty aspect, which clears the edges.
    """

    __slots__ = ()

    @property
    def upstream_metrics(self) -> List[MetricUrn]:
        aspect = self._get_aspect(UpstreamMetricsClass)
        if aspect is None:
            return []
        return [MetricUrn.from_string(edge.destinationUrn) for edge in aspect.metrics]

    def _ensure_upstream_metrics(self) -> List[EdgeClass]:
        return self._setdefault_aspect(UpstreamMetricsClass(metrics=[])).metrics

    def set_upstream_metrics(self, metrics: UpstreamMetricsInputType) -> None:
        # Reuse the existing edge for a metric that stays, so a graph-hydrated
        # entity does not lose the edge's created/properties on re-emit.
        current = self._get_aspect(UpstreamMetricsClass)
        existing = {e.destinationUrn: e for e in (current.metrics if current else [])}
        edges: List[EdgeClass] = []
        for metric in as_input_list(metrics):
            urn = str(_metric_urn_from_input(metric))
            add_list_unique(
                edges,
                key=_edge_key,
                item=existing.get(urn) or EdgeClass(destinationUrn=urn),
            )
        self._set_aspect(UpstreamMetricsClass(metrics=edges))

    def add_upstream_metric(self, metric: MetricInputType) -> None:
        urn = str(_metric_urn_from_input(metric))
        edges = self._ensure_upstream_metrics()
        # Keep the existing edge (and its stamps/properties) if already present.
        if all(edge.destinationUrn != urn for edge in edges):
            edges.append(EdgeClass(destinationUrn=urn))

    def remove_upstream_metric(self, metric: MetricInputType) -> None:
        urn = str(_metric_urn_from_input(metric))
        aspect = self._get_aspect(UpstreamMetricsClass)
        # Nothing set locally: don't materialize an empty snapshot, which an
        # upsert would write and so clear every server-side edge.
        if aspect is None:
            return
        aspect.metrics = [edge for edge in aspect.metrics if edge.destinationUrn != urn]
