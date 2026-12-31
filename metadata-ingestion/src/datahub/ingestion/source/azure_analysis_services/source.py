import logging
from typing import Iterable

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.lineage import AasLineageExtractor
from datahub.ingestion.source.azure_analysis_services.mapper import AasMapper
from datahub.ingestion.source.azure_analysis_services.models import AasCatalog
from datahub.ingestion.source.azure_analysis_services.report import (
    AzureAnalysisServicesReport,
)
from datahub.ingestion.source.azure_analysis_services.xmla_client import (
    XmlaClient,
    XmlaClientError,
)
from datahub.ingestion.source.common.subtypes import SourceCapabilityModifier
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)

logger = logging.getLogger(__name__)

_STAGE_DISCOVER_MODELS = "Discover tabular models"
_STAGE_EXTRACT_MODEL = "Extract tabular model"


@platform_name("Azure Analysis Services", id="azure-analysis-services")
@config_class(AzureAnalysisServicesConfig)
@support_status(SupportStatus.ALPHA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(
    SourceCapability.CONTAINERS,
    "Enabled by default",
    subtype_modifier=[
        SourceCapabilityModifier.ANALYSIS_SERVICES_SERVER,
        SourceCapabilityModifier.SEMANTIC_MODEL,
    ],
)
@capability(SourceCapability.SCHEMA_METADATA, "Enabled by default")
@capability(SourceCapability.DESCRIPTIONS, "Enabled by default")
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Enabled by default, configure using `extract_lineage`",
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Enabled by default, configure using `extract_column_level_lineage`",
)
@capability(
    SourceCapability.DELETION_DETECTION,
    "Enabled by default via stateful ingestion",
    supported=True,
)
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
class AzureAnalysisServicesSource(StatefulIngestionSourceBase, TestableSource):
    config: AzureAnalysisServicesConfig
    report: AzureAnalysisServicesReport

    def __init__(
        self, config: AzureAnalysisServicesConfig, ctx: PipelineContext
    ) -> None:
        super().__init__(config, ctx)
        self.config = config
        self.ctx = ctx
        self.report = AzureAnalysisServicesReport()
        self.client = XmlaClient(self.config, self.report)
        self.lineage_extractor = AasLineageExtractor(self.config, self.report, ctx)
        self.mapper = AasMapper(
            config=self.config,
            report=self.report,
            ctx=ctx,
            server_name=self.client.server_display_name,
            lineage_extractor=self.lineage_extractor,
        )

    @classmethod
    def create(
        cls, config_dict: dict, ctx: PipelineContext
    ) -> "AzureAnalysisServicesSource":
        config = AzureAnalysisServicesConfig.model_validate(config_dict)
        return cls(config, ctx)

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        test_report = TestConnectionReport()
        try:
            config = AzureAnalysisServicesConfig.model_validate(config_dict)
            client = XmlaClient(config, AzureAnalysisServicesReport())
            try:
                client.test_connection()
            finally:
                client.close()
            test_report.basic_connectivity = CapabilityReport(capable=True)
        except Exception as e:
            test_report.basic_connectivity = CapabilityReport(
                capable=False, failure_reason=str(e)
            )
        return test_report

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        with self.report.new_stage(_STAGE_DISCOVER_MODELS):
            try:
                catalogs = self.client.discover_databases()
            except XmlaClientError as e:
                self.report.failure(
                    title=constants.TITLE_MODEL_DISCOVERY_FAILED,
                    message=constants.MESSAGE_MODEL_DISCOVERY_FAILED,
                    context=f"server={self.config.server}",
                    exc=e,
                )
                return

        for catalog in catalogs:
            if not self.config.database_pattern.allowed(catalog.name):
                self.report.report_database_filtered(catalog.name)
                continue
            with self.report.new_stage(f"{_STAGE_EXTRACT_MODEL}: {catalog.name}"):
                yield from self._process_catalog(catalog)

    def _process_catalog(self, catalog: AasCatalog) -> Iterable[MetadataWorkUnit]:
        try:
            model = self.client.fetch_tabular_model(catalog)
        except XmlaClientError as e:
            # A required structural DMV failed. Report a failure (not a warning) so
            # stateful ingestion treats the run as incomplete and does not
            # soft-delete this catalog's tables; the catalog is skipped rather than
            # emitted as a partial model.
            self.report.failure(
                title=constants.TITLE_MODEL_EXTRACTION_FAILED,
                message=constants.MESSAGE_MODEL_EXTRACTION_FAILED,
                context=f"catalog={catalog.name}",
                exc=e,
            )
            return
        if not model.tables:
            # A new or emptied model is legitimate; failing it would block
            # stale-entity removal for every other catalog in the run.
            self.report.empty_models += 1
            self.report.info(
                title=constants.TITLE_EMPTY_MODEL,
                message=constants.MESSAGE_EMPTY_MODEL,
                context=f"catalog={catalog.name}",
                log=False,
            )
        self.report.databases_scanned += 1
        self.report.relationships_scanned += len(model.relationships)
        self.report.roles_scanned += len(model.roles)
        yield from self.mapper.map_model(model)

    def get_report(self) -> AzureAnalysisServicesReport:
        return self.report

    def close(self) -> None:
        # super().close() commits the stateful-ingestion checkpoint; it must run
        # even if XMLA session teardown raises, otherwise the next run can reuse
        # stale checkpoint state or miss soft-deletes.
        try:
            self.client.close()
        finally:
            super().close()
