from typing import Callable, Generator, Iterable, List

from pydantic import ValidationError
from typing_extensions import Self

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    SourceCapability,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import SourceCapabilityModifier
from datahub.ingestion.source.hubspot.client import HubSpotAuthError, HubSpotClient
from datahub.ingestion.source.hubspot.config import HubSpotSourceConfig
from datahub.ingestion.source.hubspot.constants import (
    ACCOUNT_NOT_READ,
    AUTH_FAILED,
    DATA_SYNC_NOT_READ,
    FORMS_NOT_READ,
    HUBDB_NOT_READ,
    PLATFORM,
    REPORTS_NOT_READ,
    SCOPE_CUSTOM_SCHEMAS,
    SCOPE_DATA_SYNC,
    SCOPE_FORMS,
    SCOPE_OBJECTS,
    SCOPE_USERS,
    SEGMENTS_NOT_READ,
    STAGE_ACCOUNT,
    STAGE_DATA_SYNC,
    STAGE_EMIT_OBJECTS,
    STAGE_FORMS,
    STAGE_HUBDB,
    STAGE_LOAD_OBJECTS,
    STAGE_REPORTS,
    STAGE_SEGMENTS,
    STAGE_USERS_AND_TEAMS,
    STAGE_WORKFLOWS,
    STANDARD_OBJECTS,
    TEST_CAPABILITY_MITIGATION,
    TEST_CONNECTIVITY_FAILED,
    TEST_CONNECTIVITY_MITIGATION,
    TEST_INVALID_CONFIG,
    WORKFLOWS_NOT_READ,
    DataSensitivity,
    ReportEntry,
    ReportSeverity,
)
from datahub.ingestion.source.hubspot.context import FAMILY_ERRORS, HubSpotRunContext
from datahub.ingestion.source.hubspot.datasync import DataSyncExtractor
from datahub.ingestion.source.hubspot.forms import FormExtractor
from datahub.ingestion.source.hubspot.hubdb import HubDbExtractor
from datahub.ingestion.source.hubspot.models import CapabilityProbe
from datahub.ingestion.source.hubspot.objects import ObjectExtractor
from datahub.ingestion.source.hubspot.report import HubSpotSourceReport
from datahub.ingestion.source.hubspot.reporting import ReportingExtractor
from datahub.ingestion.source.hubspot.segments import SegmentExtractor
from datahub.ingestion.source.hubspot.users import UserExtractor
from datahub.ingestion.source.hubspot.workflows import WorkflowExtractor
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)


@platform_name("HubSpot", id="hubspot")
@config_class(HubSpotSourceConfig)
@support_status(SupportStatus.ALPHA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(
    SourceCapability.CONTAINERS,
    "Enabled by default, one per account with a folder per family",
)
@capability(SourceCapability.DOMAINS, "Supported via the `domain` config field")
@capability(SourceCapability.DESCRIPTIONS, "Enabled by default")
@capability(
    SourceCapability.SCHEMA_METADATA,
    "Properties of CRM objects, form fields and HubDB columns",
    subtype_modifier=[
        SourceCapabilityModifier.HUBSPOT_OBJECT,
        SourceCapabilityModifier.HUBSPOT_CUSTOM_OBJECT,
        SourceCapabilityModifier.HUBSPOT_FORM,
        SourceCapabilityModifier.HUBSPOT_HUBDB_TABLE,
    ],
)
@capability(
    SourceCapability.DATA_PROFILING,
    "Record counts, enabled via `profiling.enabled`",
    subtype_modifier=[
        SourceCapabilityModifier.HUBSPOT_OBJECT,
        SourceCapabilityModifier.HUBSPOT_CUSTOM_OBJECT,
        SourceCapabilityModifier.HUBSPOT_HUBDB_TABLE,
    ],
)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Forms to objects, segments to objects, forms and segments, workflows to objects, "
    "data sync between objects and connected apps",
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Form fields to properties, filter properties to segments, workflow property reads "
    "and writes, calculation formulas, data sync field mappings",
)
@capability(SourceCapability.OWNERSHIP, "Enabled by default via `include_ownership`")
@capability(
    SourceCapability.TAGS, "Property groups and data sensitivity, via `ingest_tags`"
)
@capability(SourceCapability.DELETION_DETECTION, "Enabled via stateful ingestion")
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
class HubSpotSource(StatefulIngestionSourceBase, TestableSource):
    platform = PLATFORM

    def __init__(self, config: HubSpotSourceConfig, ctx: PipelineContext) -> None:
        super().__init__(config, ctx)
        self.config = config
        self.report: HubSpotSourceReport = HubSpotSourceReport()
        self.client = HubSpotClient(config)
        self.run = HubSpotRunContext(config, self.report, self.client, ctx.graph)

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> Self:
        config = HubSpotSourceConfig.model_validate(config_dict)
        return cls(config, ctx)

    def get_report(self) -> HubSpotSourceReport:
        return self.report

    def close(self) -> None:
        self.client.close()
        super().close()

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        report = TestConnectionReport()
        try:
            config = HubSpotSourceConfig.model_validate(config_dict)
        except (ValueError, ValidationError) as e:
            report.basic_connectivity = CapabilityReport(
                capable=False, failure_reason=TEST_INVALID_CONFIG.format(error=e)
            )
            return report

        client = HubSpotClient(config)
        try:
            client.get_properties(
                STANDARD_OBJECTS[0].object_type_id,
                DataSensitivity.NON_SENSITIVE,
                False,
            )
        except FAMILY_ERRORS as e:
            report.basic_connectivity = CapabilityReport(
                capable=False,
                failure_reason=TEST_CONNECTIVITY_FAILED.format(error=e),
                mitigation_message=TEST_CONNECTIVITY_MITIGATION,
            )
            client.close()
            return report

        try:
            report.basic_connectivity = CapabilityReport(capable=True)
            report.capability_report = {
                probe.capability: _probe_capability(probe)
                for probe in _capability_probes(config, client)
                if probe.enabled
            }
        finally:
            client.close()
        return report

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        run = self.run
        config = self.config
        try:
            with self.report.new_stage(STAGE_ACCOUNT):
                run.account = run.read_or_report(
                    self.client.get_account_details,
                    ACCOUNT_NOT_READ,
                    ReportSeverity.WARNING,
                )
                if run.account is not None:
                    self.report.portal_id = run.account.portal_id
                    self.report.data_hosting_location = (
                        run.account.data_hosting_location
                    )
                yield from run.account_workunits()

            if config.include_ownership or config.include_users_and_teams:
                with self.report.new_stage(STAGE_USERS_AND_TEAMS):
                    yield from UserExtractor(run).workunits()

            objects = ObjectExtractor(run)
            with self.report.new_stage(STAGE_LOAD_OBJECTS):
                objects.load()

            if config.include_forms:
                run.form_lineage_complete = yield from self._family(
                    STAGE_FORMS, FormExtractor(run).workunits, FORMS_NOT_READ
                )
            if config.include_data_sync:
                data_sync = DataSyncExtractor(run)
                read = yield from self._family(
                    STAGE_DATA_SYNC, data_sync.workunits, DATA_SYNC_NOT_READ
                )
                run.data_sync_lineage_complete = read and data_sync.complete

            with self.report.new_stage(STAGE_EMIT_OBJECTS):
                yield from objects.workunits()

            if config.include_lists:
                yield from self._family(
                    STAGE_SEGMENTS, SegmentExtractor(run).workunits, SEGMENTS_NOT_READ
                )
            if config.include_workflows:
                yield from self._family(
                    STAGE_WORKFLOWS,
                    WorkflowExtractor(run).workunits,
                    WORKFLOWS_NOT_READ,
                )
            if config.include_hubdb:
                yield from self._family(
                    STAGE_HUBDB, HubDbExtractor(run).workunits, HUBDB_NOT_READ
                )
            if config.include_reports:
                yield from self._family(
                    STAGE_REPORTS, ReportingExtractor(run).workunits, REPORTS_NOT_READ
                )
        except HubSpotAuthError as e:
            self.report.failure(
                title=AUTH_FAILED.title, message=AUTH_FAILED.message, exc=e
            )
        finally:
            self.report.api_requests = self.client.request_count

    def _family(
        self,
        stage: str,
        generate: Callable[[], Iterable[MetadataWorkUnit]],
        failure: ReportEntry,
    ) -> Generator[MetadataWorkUnit, None, bool]:
        with self.report.new_stage(stage):
            try:
                yield from generate()
            except HubSpotAuthError:
                raise
            except FAMILY_ERRORS as e:
                self.run.report_entry(failure, ReportSeverity.FAILURE, e)
                return False
        return True


def _capability_probes(
    config: HubSpotSourceConfig, client: HubSpotClient
) -> List[CapabilityProbe]:
    return [
        CapabilityProbe(
            capability=SourceCapability.SCHEMA_METADATA,
            enabled=config.include_custom_objects,
            probe=client.get_custom_object_schemas,
            scope=SCOPE_CUSTOM_SCHEMAS,
        ),
        CapabilityProbe(
            capability=SourceCapability.DATA_PROFILING,
            enabled=config.profiling.enabled,
            probe=client.get_record_limits,
            scope=SCOPE_OBJECTS,
        ),
        CapabilityProbe(
            capability=SourceCapability.OWNERSHIP,
            enabled=config.include_ownership or config.include_users_and_teams,
            probe=client.get_users,
            scope=SCOPE_USERS,
        ),
        CapabilityProbe(
            capability=SourceCapability.LINEAGE_COARSE,
            enabled=config.include_forms,
            probe=lambda: next(iter(client.get_forms()), None),
            scope=SCOPE_FORMS,
        ),
        CapabilityProbe(
            capability=SourceCapability.LINEAGE_FINE,
            enabled=config.include_data_sync,
            probe=lambda: next(iter(client.get_data_sync_accounts()), None),
            scope=SCOPE_DATA_SYNC,
        ),
    ]


def _probe_capability(probe: CapabilityProbe) -> CapabilityReport:
    try:
        probe.probe()
    except FAMILY_ERRORS as e:
        return CapabilityReport(
            capable=False,
            failure_reason=str(e),
            mitigation_message=TEST_CAPABILITY_MITIGATION.format(scope=probe.scope),
        )
    return CapabilityReport(capable=True)
