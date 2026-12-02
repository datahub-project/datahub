from typing import Union

from typing_extensions import Self

from datahub.emitter.mcp_patch_builder import MetadataPatchProposal
from datahub.metadata.schema_classes import (
    EdgeClass as Edge,
    UpstreamMetricsClass as UpstreamMetrics,
)
from datahub.metadata.urns import MetricUrn, Urn

# upstreamMetrics has no server-side template, so it is patched generically:
# the array is keyed by destinationUrn, which makes an add idempotent.
_METRICS_APK = {"metrics": ["destinationUrn"]}


class HasUpstreamMetricsPatch(MetadataPatchProposal):
    def add_upstream_metric(self, metric: Union[Edge, MetricUrn, str]) -> Self:
        """Adds a metric this entity reads to the ``upstreamMetrics`` aspect.

        Other metric edges are kept. Adding a metric that is already there
        replaces its edge.

        Args:
            metric: The metric URN, or an Edge pointing at one. A URN is added
                without audit stamps.

        Returns:
            The patch builder instance.
        """
        edge = metric if isinstance(metric, Edge) else Edge(destinationUrn=str(metric))
        # Raises on a non-metric URN instead of writing an edge the server rejects.
        MetricUrn.from_string(edge.destinationUrn)
        self._add_patch(
            UpstreamMetrics.ASPECT_NAME,
            "add",
            path=("metrics", edge.destinationUrn),
            value=edge,
            array_primary_keys=_METRICS_APK,
        )
        return self

    def remove_upstream_metric(self, metric: Union[MetricUrn, Urn, str]) -> Self:
        """Removes a metric from the ``upstreamMetrics`` aspect.

        Args:
            metric: The metric URN to remove.

        Returns:
            The patch builder instance.
        """
        # Raises on a non-metric URN, as add_upstream_metric does.
        urn = MetricUrn.from_string(metric)
        self._add_patch(
            UpstreamMetrics.ASPECT_NAME,
            "remove",
            path=("metrics", str(urn)),
            value={},
            array_primary_keys=_METRICS_APK,
        )
        return self
