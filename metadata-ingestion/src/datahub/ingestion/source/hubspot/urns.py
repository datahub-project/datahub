from typing import Optional

from pydantic import BaseModel, ConfigDict

from datahub.emitter.mce_builder import make_group_urn, make_schema_field_urn
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.source.hubspot.constants import (
    FORMS_NAME_PREFIX,
    HUBDB_NAME_PREFIX,
    PLATFORM,
    SEGMENTS_NAME_PREFIX,
    TEAM_GROUP_PREFIX,
    HubSpotFolder,
)
from datahub.ingestion.source.hubspot.utils import qualified_name
from datahub.metadata.urns import ChartUrn, DataFlowUrn, DataJobUrn, DatasetUrn


class HubSpotAccountKey(ContainerKey):
    # One account per platform instance, so the key needs no portal id: a failed
    # account read must not move every entity to another container.
    pass


class HubSpotFolderKey(HubSpotAccountKey):
    folder: str


class HubSpotUrns(BaseModel):
    # Built the way the SDK entities build their own URNs, so a reference always names
    # the entity this source emits.
    model_config = ConfigDict(frozen=True)

    platform_instance: Optional[str] = None
    env: str

    def dataset(self, name: str) -> str:
        return DatasetUrn.create_from_ids(
            platform_id=PLATFORM,
            table_name=name,
            env=self.env,
            platform_instance=self.platform_instance,
        ).urn()

    def form_name(self, form_id: str) -> str:
        return qualified_name(FORMS_NAME_PREFIX, form_id)

    def segment_name(self, list_id: str) -> str:
        return qualified_name(SEGMENTS_NAME_PREFIX, list_id)

    def hubdb_name(self, table_name: str) -> str:
        return qualified_name(HUBDB_NAME_PREFIX, table_name)

    def form(self, form_id: str) -> str:
        return self.dataset(self.form_name(form_id))

    def segment(self, list_id: str) -> str:
        return self.dataset(self.segment_name(list_id))

    def hubdb_table(self, table_name: str) -> str:
        return self.dataset(self.hubdb_name(table_name))

    def field(self, dataset_urn: str, field_path: str) -> str:
        return make_schema_field_urn(dataset_urn, field_path)

    def flow(self, workflow_id: str) -> str:
        return DataFlowUrn.create_from_ids(
            orchestrator=PLATFORM,
            flow_id=workflow_id,
            env=self.env,
            platform_instance=self.platform_instance,
        ).urn()

    def job(self, workflow_id: str, job_id: str) -> str:
        return DataJobUrn.create_from_ids(
            data_flow_urn=self.flow(workflow_id), job_id=job_id
        ).urn()

    def chart(self, report_id: str) -> str:
        return ChartUrn.create_from_ids(
            platform=PLATFORM,
            name=report_id,
            platform_instance=self.platform_instance,
        ).urn()

    def team(self, team_id: str) -> str:
        parts = [PLATFORM]
        if self.platform_instance:
            parts.append(self.platform_instance)
        return make_group_urn(qualified_name(*parts, TEAM_GROUP_PREFIX, team_id))

    def account_key(self) -> HubSpotAccountKey:
        return HubSpotAccountKey(
            platform=PLATFORM, instance=self.platform_instance, env=self.env
        )

    def folder_key(self, folder: HubSpotFolder) -> HubSpotFolderKey:
        return HubSpotFolderKey(
            platform=PLATFORM,
            instance=self.platform_instance,
            env=self.env,
            folder=folder.value,
        )
