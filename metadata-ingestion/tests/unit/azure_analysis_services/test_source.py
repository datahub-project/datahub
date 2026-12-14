from unittest import mock

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.models import (
    AasCatalog,
    AasTabularModel,
)
from datahub.ingestion.source.azure_analysis_services.source import (
    AzureAnalysisServicesSource,
)


def _source() -> AzureAnalysisServicesSource:
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": "asazure://westeurope.asazure.windows.net/myserver",
            "tenant_id": "t",
            "client_id": "c",
            "client_secret": "s",
        }
    )
    return AzureAnalysisServicesSource(config, PipelineContext(run_id="t"))


def test_empty_model_is_reported_and_does_not_fail_the_run() -> None:
    source = _source()
    catalog = AasCatalog(name="EmptyModel", database_id="EmptyModel")
    with (
        mock.patch.object(source.client, "discover_databases", return_value=[catalog]),
        mock.patch.object(
            source.client,
            "fetch_tabular_model",
            return_value=AasTabularModel(catalog="EmptyModel", name="Model"),
        ),
    ):
        urns = {wu.get_urn() for wu in source.get_workunits_internal()}
    source.close()

    assert not source.report.failures
    assert [i.title for i in source.report.infos] == [constants.TITLE_EMPTY_MODEL]
    assert source.report.empty_models == 1
    assert source.mapper._cube_dataset_urn("EmptyModel") in urns
