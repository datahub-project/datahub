from typing import Dict, Iterable, List

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DataFlowSubTypes, DataJobSubTypes
from datahub.ingestion.source.hubspot.constants import (
    PLATFORM,
    UI_WORKFLOW_URL,
    UNKNOWN_ACTION_KIND,
    HubSpotFolder,
)
from datahub.ingestion.source.hubspot.context import HubSpotRunContext
from datahub.ingestion.source.hubspot.lineage import (
    enrolling_steps,
    parse_workflow,
    previous_job_ids,
)
from datahub.ingestion.source.hubspot.models import (
    StepRef,
    Workflow,
    WorkflowCustomProperties,
    WorkflowLineage,
    WorkflowStepCustomProperties,
    WorkflowStepLineage,
)
from datahub.ingestion.source.hubspot.utils import field_lineage
from datahub.metadata.schema_classes import (
    DataJobInputOutputClass,
    FineGrainedLineageDownstreamTypeClass,
)
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob


class WorkflowExtractor:
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from self.ctx.folder_container(HubSpotFolder.WORKFLOWS).as_workunits()
        ctx = self.ctx
        workflows: List[Workflow] = []
        for workflow in ctx.client.get_workflows():
            ctx.report.num_workflows_scanned += 1
            label = workflow.name or workflow.id
            if not ctx.config.workflow_pattern.allowed(label):
                ctx.report.report_workflow_filtered(label)
                continue
            workflows.append(workflow)

        parsed = {workflow.id: parse_workflow(workflow) for workflow in workflows}
        enrolling = enrolling_steps(parsed)
        for workflow in sorted(workflows, key=lambda workflow: workflow.id):
            yield from self._workflow_workunits(
                workflow, parsed[workflow.id], enrolling.get(workflow.id, [])
            )

    def _workflow_workunits(
        self,
        workflow: Workflow,
        lineage: WorkflowLineage,
        enrolled_by: List[StepRef],
    ) -> Iterable[MetadataWorkUnit]:
        ctx = self.ctx
        ctx.report.num_workflow_actions_without_id += lineage.num_actions_without_id
        flow = DataFlow(
            parent_container=self.ctx.folder(HubSpotFolder.WORKFLOWS),
            platform=PLATFORM,
            name=workflow.id,
            display_name=workflow.name,
            platform_instance=ctx.config.platform_instance,
            env=ctx.config.env,
            description=workflow.description,
            external_url=ctx.ui_url(UI_WORKFLOW_URL, workflow_id=workflow.id),
            custom_properties=WorkflowCustomProperties(
                workflow_id=workflow.id,
                enabled=workflow.is_enabled,
                object_type_id=workflow.object_type_id,
                flow_type=workflow.flow_type,
                revision_id=workflow.revision_id,
            ).as_dict(),
            created=workflow.created_at,
            last_modified=workflow.updated_at,
            subtype=DataFlowSubTypes.HUBSPOT_WORKFLOW,
        )
        yield from flow.as_workunits()

        previous: Dict[str, List[str]] = {
            step_id: sorted(ctx.urns.job(workflow.id, job_id) for job_id in job_ids)
            for step_id, job_ids in previous_job_ids(lineage).items()
        }
        trigger_inputs = sorted(
            {ctx.urns.job(ref.workflow_id, ref.job_id) for ref in enrolled_by}
        )
        yield from self._workflow_job(
            flow,
            lineage.trigger,
            DataJobSubTypes.HUBSPOT_WORKFLOW_TRIGGER,
            trigger_inputs,
        ).as_workunits()
        for action in lineage.actions:
            ctx.report.num_workflow_actions_scanned += 1
            if not action.has_lineage_model:
                ctx.report.num_workflow_actions_without_lineage += 1
                ctx.report.unknown_workflow_action_types.append(
                    action.kind or UNKNOWN_ACTION_KIND
                )
            yield from self._workflow_job(
                flow,
                action,
                DataJobSubTypes.HUBSPOT_WORKFLOW_ACTION,
                previous.get(action.step_id, []) if action.step_id else [],
            ).as_workunits()

    def _workflow_job(
        self,
        flow: DataFlow,
        step: WorkflowStepLineage,
        subtype: str,
        input_jobs: List[str],
    ) -> DataJob:
        ctx = self.ctx
        reads = ctx.resolve_properties(step.reads.properties)
        writes = ctx.resolve_properties(step.writes)
        read_datasets = reads.dataset_urns | ctx.form_and_list_urns(step.reads)
        # A write of a static value has no column it derives from, so it only shows
        # as an outlet.
        fine_grained = (
            [
                field_lineage(
                    reads.field_urns,
                    writes.field_urns,
                    downstream_type=FineGrainedLineageDownstreamTypeClass.FIELD_SET,
                )
            ]
            if reads.field_urns and writes.field_urns
            else None
        )
        return DataJob(
            name=step.job_id,
            flow=flow,
            display_name=step.name,
            custom_properties={
                **step.properties,
                **WorkflowStepCustomProperties(
                    action_id=step.step_id,
                    enrolls_workflow_id=step.enrolls_workflow_id,
                ).as_dict(),
            },
            subtype=subtype,
            inlets=sorted(read_datasets),
            outlets=sorted(writes.dataset_urns),
            fine_grained_lineages=fine_grained,
            # The SDK DataJob takes no upstream jobs, so the step order is set on the
            # input/output aspect directly.
            extra_aspects=[
                DataJobInputOutputClass(
                    inputDatasets=[],
                    outputDatasets=[],
                    inputDatajobs=input_jobs or None,
                )
            ],
        )
