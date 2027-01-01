import logging
from dataclasses import dataclass
from typing import Any, Callable, List, Optional

from pydantic.fields import Field
from typing_extensions import deprecated

from datahub.configuration.common import ConfigModel
from datahub.emitter.mce_builder import datahub_guid
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.metadata.schema_classes import (
    ChartInfoClass,
    DashboardInfoClass,
    DataJobInputOutputClass,
    EdgeClass,
    FineGrainedLineageClass,
    MetadataChangeProposalClass,
    SystemMetadataClass,
    UpstreamLineageClass,
)
from datahub.specific.chart import ChartPatchBuilder
from datahub.specific.dashboard import DashboardPatchBuilder
from datahub.specific.datajob import DataJobPatchBuilder
from datahub.specific.dataset import DatasetPatchBuilder
from datahub.utilities.urns.error import InvalidUrnError

logger = logging.getLogger(__name__)


@dataclass
class UpstreamLineagePatchBuilder:
    """A patch builder for an upstreamLineage aspect, plus whatever could
    not be expressed.

    `skipped` is returned rather than reported here so the helper stays free
    of any report object: a partial conversion is invisible to an operator
    unless the caller surfaces it, and only the caller has somewhere to put
    it.
    """

    builder: DatasetPatchBuilder
    skipped: List[str]


@dataclass
class UpstreamLineagePatchMcp:
    """The MCP form of ``UpstreamLineagePatchBuilder``, for callers that
    build the workunit from the original workunit so its flags are
    preserved. ``mcp`` is None when nothing in the aspect could be
    expressed as a patch."""

    mcp: Optional[MetadataChangeProposalClass]
    skipped: List[str]


def upstream_lineage_patch_builder(
    urn: str,
    aspect: UpstreamLineageClass,
    system_metadata: Optional[SystemMetadataClass],
) -> UpstreamLineagePatchBuilder:
    """A patch adding the aspect's lineage, for callers that emit it as
    workunits themselves (``builder.as_workunits``) rather than building
    from an original workunit."""
    patch_builder = DatasetPatchBuilder(urn, system_metadata)
    skipped: List[str] = []
    for upstream in aspect.upstreams:
        patch_builder.add_upstream_lineage(upstream)
    for fine_upstream in aspect.fineGrainedLineages or []:
        try:
            patch_builder.add_fine_grained_lineage(fine_upstream)
        except TypeError:
            # The patch path keys on a single downstream, so an entry with
            # zero or several downstreams can't be expressed. Drop it rather
            # than lose the whole aspect, and let the caller report the loss.
            logger.warning(
                "Skipping column lineage for %s: a patch needs exactly one downstream, got %d",
                urn,
                len(fine_upstream.downstreams or []),
            )
            skipped.append(
                f"column lineage with {len(fine_upstream.downstreams or [])} downstreams"
            )
    return UpstreamLineagePatchBuilder(builder=patch_builder, skipped=skipped)


def convert_upstream_lineage_to_patch_mcp(
    urn: str,
    aspect: UpstreamLineageClass,
    system_metadata: Optional[SystemMetadataClass],
) -> UpstreamLineagePatchMcp:
    patch = upstream_lineage_patch_builder(urn, aspect, system_metadata)
    # One aspect, no array primary keys, so build() yields at most one MCP.
    # It yields none when nothing was patchable, e.g. every fine-grained
    # entry was skipped.
    mcps = patch.builder.build()
    return UpstreamLineagePatchMcp(
        mcp=mcps[0] if mcps else None,
        skipped=patch.skipped,
    )


@deprecated(
    "Use convert_upstream_lineage_to_patch_mcp instead, and build the "
    "workunit from the original with MetadataWorkUnit.as_workunit so its "
    "flags are preserved."
)
def convert_upstream_lineage_to_patch(
    urn: str,
    aspect: UpstreamLineageClass,
    system_metadata: Optional[SystemMetadataClass],
) -> Optional[MetadataWorkUnit]:
    patch = convert_upstream_lineage_to_patch_mcp(urn, aspect, system_metadata)
    if patch.mcp is None:
        return None
    return MetadataWorkUnit(
        id=MetadataWorkUnit.generate_workunit_id(patch.mcp), mcp_raw=patch.mcp
    )


def datajob_lineage_is_empty(aspect: DataJobInputOutputClass) -> bool:
    """True when the aspect carries no lineage in any of its fields.

    Keep in step with the converter below: an aspect judged non-empty here must
    produce a patch there.
    """
    return not any(
        (
            aspect.inputDatasets,
            aspect.outputDatasets,
            aspect.inputDatajobs,
            aspect.inputDatasetEdges,
            aspect.outputDatasetEdges,
            aspect.inputDatajobEdges,
            aspect.inputDatasetFields,
            aspect.outputDatasetFields,
            aspect.fineGrainedLineages,
        )
    )


@dataclass
class DataJobLineagePatch:
    """Patches for a dataJobInputOutput aspect, plus whatever could not be expressed.

    `skipped` is returned rather than reported here so the helper stays free of any
    report object: a partial conversion is invisible to an operator unless the
    caller surfaces it, and only the caller has somewhere to put it.
    """

    workunits: List[MetadataWorkUnit]
    skipped: List[str]


@dataclass
class DataJobLineagePatchMcps:
    """The MCP form of ``DataJobLineagePatch``, for callers that build the
    workunits from the original workunit so its flags are preserved."""

    mcps: List[MetadataChangeProposalClass]
    skipped: List[str]


def convert_datajob_input_output_to_patch_mcps(
    urn: str,
    aspect: DataJobInputOutputClass,
    system_metadata: Optional[SystemMetadataClass],
) -> DataJobLineagePatchMcps:
    """Convert a full dataJobInputOutput aspect into additive patches.

    An upsert replaces the `*Edges` fields, which is where DataHub stores lineage
    added by hand, so re-stating the aspect deletes the user's edges.

    The patch writes those `*Edges` fields; an upsert writes the plain arrays. The
    server-side template does not cover the deprecated plain arrays, so entries left
    there by earlier non-patch runs persist.

    Usually one MCP, but `build()` also groups by array primary key, so
    callers must not assume it.
    """
    patch_builder = DataJobPatchBuilder(urn, system_metadata)
    skipped: List[str] = []

    def _add(add: Callable[[Any], object], edge: Any, kind: str) -> None:
        try:
            add(edge)
        except (ValueError, InvalidUrnError):
            # A bad URN costs its own edge, not the aspect. Both types are needed:
            # InvalidUrnError does not subclass ValueError.
            logger.warning("Skipping %s edge %s on %s", kind, edge, urn)
            # The destination alone, not the whole Edge: the report line names every
            # skipped edge, and an Edge repr carries audit stamps nobody reads there.
            target = edge.destinationUrn if isinstance(edge, EdgeClass) else edge
            skipped.append(f"{kind} {target}")

    for dataset_urn in aspect.inputDatasets or []:
        _add(patch_builder.add_input_dataset, dataset_urn, "input dataset")
    for dataset_urn in aspect.outputDatasets or []:
        _add(patch_builder.add_output_dataset, dataset_urn, "output dataset")
    for datajob_urn in aspect.inputDatajobs or []:
        _add(patch_builder.add_input_datajob, datajob_urn, "input datajob")
    # The builder takes an Edge directly, so a caller that already populates these
    # keeps its lineage and its audit stamps.
    for edge in aspect.inputDatasetEdges or []:
        _add(patch_builder.add_input_dataset, edge, "input dataset")
    for edge in aspect.outputDatasetEdges or []:
        _add(patch_builder.add_output_dataset, edge, "output dataset")
    for edge in aspect.inputDatajobEdges or []:
        _add(patch_builder.add_input_datajob, edge, "input datajob")
    for field_urn in aspect.inputDatasetFields or []:
        _add(patch_builder.add_input_dataset_field, field_urn, "input dataset field")
    for field_urn in aspect.outputDatasetFields or []:
        _add(patch_builder.add_output_dataset_field, field_urn, "output dataset field")
    for fine_upstream in aspect.fineGrainedLineages or []:
        try:
            patch_builder.add_fine_grained_lineage(fine_upstream)
        except TypeError:
            # The patch path keys on a single downstream, so a multi-downstream entry
            # can't be expressed. Drop it rather than lose the whole aspect.
            logger.warning(
                "Skipping column lineage for %s: a patch needs exactly one downstream, got %d",
                urn,
                len(fine_upstream.downstreams or []),
            )
            skipped.append(
                f"column lineage with {len(fine_upstream.downstreams or [])} downstreams"
            )

    return DataJobLineagePatchMcps(mcps=patch_builder.build(), skipped=skipped)


@deprecated(
    "Use convert_datajob_input_output_to_patch_mcps instead, and build the "
    "workunits from the original with MetadataWorkUnit.as_workunit so its "
    "flags are preserved."
)
def convert_datajob_input_output_to_patch(
    urn: str,
    aspect: DataJobInputOutputClass,
    system_metadata: Optional[SystemMetadataClass],
) -> DataJobLineagePatch:
    patch = convert_datajob_input_output_to_patch_mcps(urn, aspect, system_metadata)
    return DataJobLineagePatch(
        workunits=[
            MetadataWorkUnit(id=MetadataWorkUnit.generate_workunit_id(mcp), mcp_raw=mcp)
            for mcp in patch.mcps
        ],
        skipped=patch.skipped,
    )


def convert_chart_info_to_patch_mcp(
    urn: str,
    aspect: ChartInfoClass,
    system_metadata: Optional[SystemMetadataClass],
) -> Optional[MetadataChangeProposalClass]:
    patch_builder = ChartPatchBuilder(urn, system_metadata)

    if aspect.customProperties:
        for key in aspect.customProperties:
            patch_builder.add_custom_property(
                key, str(aspect.customProperties.get(key))
            )

    if aspect.inputEdges:
        for inputEdge in aspect.inputEdges:
            patch_builder.add_input_edge(inputEdge)

    patch_builder.set_chart_url(aspect.chartUrl).set_external_url(
        aspect.externalUrl
    ).set_type(aspect.type).set_title(aspect.title).set_access(
        aspect.access
    ).set_last_modified(aspect.lastModified).set_last_refreshed(
        aspect.lastRefreshed
    ).set_description(aspect.description).add_inputs(aspect.inputs)

    values = patch_builder.build()
    if values:
        return next(iter(values))
    return None


@deprecated(
    "Use convert_chart_info_to_patch_mcp instead, and build the workunit "
    "from the original with MetadataWorkUnit.as_workunit so its flags are "
    "preserved."
)
def convert_chart_info_to_patch(
    urn: str, aspect: ChartInfoClass, system_metadata: Optional[SystemMetadataClass]
) -> Optional[MetadataWorkUnit]:
    mcp = convert_chart_info_to_patch_mcp(urn, aspect, system_metadata)
    if mcp is None:
        return None
    return MetadataWorkUnit(id=MetadataWorkUnit.generate_workunit_id(mcp), mcp_raw=mcp)


def dashboard_info_patch_builder(
    urn: str, aspect: DashboardInfoClass, system_metadata: Optional[SystemMetadataClass]
) -> DashboardPatchBuilder:
    """A patch that adds the aspect's edges and sets its fields, which a caller
    can add further operations to before building it."""
    patch_builder = DashboardPatchBuilder(urn, system_metadata)

    if aspect.customProperties:
        for key in aspect.customProperties:
            patch_builder.add_custom_property(
                key, str(aspect.customProperties.get(key))
            )

    if aspect.datasetEdges:
        for datasetEdge in aspect.datasetEdges:
            patch_builder.add_dataset_edge(datasetEdge)

    if aspect.chartEdges:
        for chartEdge in aspect.chartEdges:
            patch_builder.add_chart_edge(chartEdge)

    if aspect.title:
        patch_builder.set_title(aspect.title)

    if aspect.description:
        patch_builder.set_description(aspect.description)

    if aspect.charts:
        patch_builder.add_charts(aspect.charts)

    if aspect.dashboardUrl:
        patch_builder.set_dashboard_url(aspect.dashboardUrl)

    if aspect.datasets:
        patch_builder.add_datasets(aspect.datasets)

    if aspect.dashboards:
        for dashboard in aspect.dashboards:
            patch_builder.add_dashboard(dashboard)

    if aspect.access:
        patch_builder.set_access(aspect.access)

    if aspect.lastRefreshed:
        patch_builder.set_last_refreshed(aspect.lastRefreshed)

    if aspect.lastModified:
        patch_builder.set_last_modified(last_modified=aspect.lastModified)

    return patch_builder


def convert_dashboard_info_to_patch_mcp(
    urn: str,
    aspect: DashboardInfoClass,
    system_metadata: Optional[SystemMetadataClass],
) -> Optional[MetadataChangeProposalClass]:
    values = dashboard_info_patch_builder(urn, aspect, system_metadata).build()

    if values:
        logger.debug(f"Generating patch DashboardInfo MCP for dashboard {aspect.title}")
        return next(iter(values))
    return None


@deprecated(
    "Use convert_dashboard_info_to_patch_mcp instead, and build the "
    "workunit from the original with MetadataWorkUnit.as_workunit so its "
    "flags are preserved."
)
def convert_dashboard_info_to_patch(
    urn: str, aspect: DashboardInfoClass, system_metadata: Optional[SystemMetadataClass]
) -> Optional[MetadataWorkUnit]:
    mcp = convert_dashboard_info_to_patch_mcp(urn, aspect, system_metadata)
    if mcp is None:
        return None
    return MetadataWorkUnit(id=MetadataWorkUnit.generate_workunit_id(mcp), mcp_raw=mcp)


def get_fine_grained_lineage_key(fine_upstream: FineGrainedLineageClass) -> str:
    return datahub_guid(
        {
            "upstreams": sorted(fine_upstream.upstreams or []),
            "downstreams": sorted(fine_upstream.downstreams or []),
            "transformOperation": fine_upstream.transformOperation,
        }
    )


class IncrementalLineageConfigMixin(ConfigModel):
    incremental_lineage: bool = Field(
        default=False,
        description="When enabled, emits lineage as incremental to existing lineage already in DataHub. When disabled, re-states lineage on each run.",
    )
