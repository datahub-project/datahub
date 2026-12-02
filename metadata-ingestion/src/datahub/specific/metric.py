from typing import Optional, Union

from datahub.emitter.mcp_patch_builder import MetadataPatchProposal
from datahub.metadata.schema_classes import (
    DerivedMetricInputClass as DerivedMetricInput,
    EdgeClass as Edge,
    KafkaAuditHeaderClass,
    MetricRelationshipsClass as MetricRelationships,
    MetricUpstreamsClass as MetricUpstreams,
    SystemMetadataClass,
)
from datahub.metadata.urns import DatasetUrn, MetricUrn, SchemaFieldUrn

# These aspects have no server-side template, so they are patched generically:
# each array is keyed by destinationUrn, which makes an add idempotent.
_DATASET_UPSTREAMS_APK = {"datasetUpstreams": ["destinationUrn"]}
# A column edge and its parent dataset edge must land in one proposal: the
# server validates each proposal on its own and rejects a column whose parent
# dataset is not in datasetUpstreams.
_FIELD_UPSTREAMS_APK = {
    "datasetUpstreams": ["destinationUrn"],
    "fieldUpstreams": ["destinationUrn"],
}
_DERIVED_FROM_APK = {"derivedFrom": ["destinationUrn"]}


class MetricPatchBuilder(MetadataPatchProposal):
    def __init__(
        self,
        urn: str,
        system_metadata: Optional[SystemMetadataClass] = None,
        audit_header: Optional[KafkaAuditHeaderClass] = None,
    ) -> None:
        """
        Initializes a MetricPatchBuilder instance.

        Args:
            urn: The URN of the metric.
            system_metadata: The system metadata of the metric (optional).
            audit_header: The Kafka audit header of the metric (optional).
        """
        super().__init__(
            urn, system_metadata=system_metadata, audit_header=audit_header
        )

    def add_upstream_dataset(
        self, dataset: Union[Edge, DatasetUrn, str]
    ) -> "MetricPatchBuilder":
        """Adds a dataset the metric reads to ``metricUpstreams.datasetUpstreams``.

        Other edges are kept. Adding a dataset that is already there replaces
        its edge.

        Args:
            dataset: The dataset URN, or an Edge pointing at one. A URN is added
                without audit stamps.

        Returns:
            The MetricPatchBuilder instance.
        """
        edge = _to_edge(dataset)
        DatasetUrn.from_string(edge.destinationUrn)
        self._add_patch(
            MetricUpstreams.ASPECT_NAME,
            "add",
            path=("datasetUpstreams", edge.destinationUrn),
            value=edge,
            array_primary_keys=_DATASET_UPSTREAMS_APK,
        )
        return self

    def add_upstream_field(
        self,
        field: Union[Edge, SchemaFieldUrn, str],
        dataset_edge: Optional[Edge] = None,
    ) -> "MetricPatchBuilder":
        """Adds a column the metric reads to ``metricUpstreams.fieldUpstreams``.

        The column's parent dataset is added to ``datasetUpstreams`` in the
        same proposal, because the server requires it there. Other edges are
        kept; adding an edge that is already there replaces it. That includes
        the parent dataset edge: if the metric already reads that dataset, its
        edge is replaced by ``dataset_edge``, so pass one to set its stamps.

        Args:
            field: The schema field URN, or an Edge pointing at one. A URN is
                added without audit stamps.
            dataset_edge: The edge to write for the parent dataset. Defaults to
                one without audit stamps, which replaces any stamps the existing
                edge had.

        Returns:
            The MetricPatchBuilder instance.
        """
        edge = _to_edge(field)
        parent_urn = str(
            DatasetUrn.from_string(
                SchemaFieldUrn.from_string(edge.destinationUrn).parent
            )
        )
        if dataset_edge is None:
            dataset_edge = Edge(destinationUrn=parent_urn)
        elif dataset_edge.destinationUrn != parent_urn:
            raise ValueError(
                f"dataset_edge {dataset_edge.destinationUrn} is not the parent of {edge.destinationUrn}"
            )
        self._add_patch(
            MetricUpstreams.ASPECT_NAME,
            "add",
            path=("datasetUpstreams", parent_urn),
            value=dataset_edge,
            array_primary_keys=_FIELD_UPSTREAMS_APK,
        )
        self._add_patch(
            MetricUpstreams.ASPECT_NAME,
            "add",
            path=("fieldUpstreams", edge.destinationUrn),
            value=edge,
            array_primary_keys=_FIELD_UPSTREAMS_APK,
        )
        return self

    def add_derived_from(
        self, metric: Union[DerivedMetricInput, MetricUrn, str]
    ) -> "MetricPatchBuilder":
        """Adds a metric this metric is derived from to ``metricRelationships.derivedFrom``.

        Other entries and the rest of the aspect are kept. Adding a metric that
        is already there replaces its entry.

        Args:
            metric: The metric URN, or a DerivedMetricInput pointing at one. A
                URN is added without audit stamps.

        Returns:
            The MetricPatchBuilder instance.
        """
        entry = (
            metric
            if isinstance(metric, DerivedMetricInput)
            else DerivedMetricInput(destinationUrn=str(metric))
        )
        MetricUrn.from_string(entry.destinationUrn)
        self._add_patch(
            MetricRelationships.ASPECT_NAME,
            "add",
            path=("derivedFrom", entry.destinationUrn),
            value=entry,
            array_primary_keys=_DERIVED_FROM_APK,
        )
        return self


def _to_edge(value: Union[Edge, DatasetUrn, SchemaFieldUrn, str]) -> Edge:
    return value if isinstance(value, Edge) else Edge(destinationUrn=str(value))
