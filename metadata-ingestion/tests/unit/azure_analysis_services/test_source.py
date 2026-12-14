from typing import Any, Dict
from unittest import mock

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.models import (
    AasCatalog,
    AasTable,
    AasTabularModel,
)
from datahub.ingestion.source.azure_analysis_services.source import (
    AzureAnalysisServicesSource,
)
from datahub.ingestion.source.azure_analysis_services.xmla_client import (
    XmlaClientError,
)


def _source(**overrides: Any) -> AzureAnalysisServicesSource:
    payload: Dict[str, Any] = {
        "server": "asazure://westeurope.asazure.windows.net/myserver",
        "tenant_id": "t",
        "client_id": "c",
        "client_secret": "s",
    }
    payload.update(overrides)
    config = AzureAnalysisServicesConfig.model_validate(payload)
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
    assert source.mapper._dataset_urn("EmptyModel") in urns


def _model_for(catalog: AasCatalog) -> AasTabularModel:
    if catalog.name == "model_b":
        raise XmlaClientError("TMSCHEMA_MEASURES failed")
    return AasTabularModel(
        catalog=catalog.name, name="Model", tables=[AasTable(name="table_a")]
    )


def test_run_loop_skips_failed_and_filtered_catalogs_but_emits_the_rest() -> None:
    source = _source(database_pattern={"deny": ["model_c"]})
    catalogs = [
        AasCatalog(name=name, database_id=name)
        for name in ("model_a", "model_b", "model_c", "model_d")
    ]
    with (
        mock.patch.object(source.client, "discover_databases", return_value=catalogs),
        mock.patch.object(
            source.client, "fetch_tabular_model", side_effect=_model_for
        ) as fetch,
    ):
        urns = {wu.get_urn() for wu in source.get_workunits_internal()}
    source.close()

    # The filtered catalog is never fetched; the failing one does not stop the
    # catalogs after it.
    assert [c.args[0].name for c in fetch.call_args_list] == [
        "model_a",
        "model_b",
        "model_d",
    ]
    assert source.mapper._table_dataset_urn("model_a", "table_a") in urns
    assert source.mapper._table_dataset_urn("model_d", "table_a") in urns
    assert source.mapper._table_dataset_urn("model_b", "table_a") not in urns
    assert source.mapper._table_dataset_urn("model_c", "table_a") not in urns
    # A failure, not a warning, so stale-entity removal skips this run.
    assert [f.title for f in source.report.failures] == [
        constants.TITLE_MODEL_EXTRACTION_FAILED
    ]
    assert source.report.databases_scanned == 2
    assert list(source.report.filtered_databases) == ["model_c"]


def test_discovery_failure_is_a_failure_and_emits_nothing() -> None:
    source = _source()
    with mock.patch.object(
        source.client,
        "discover_databases",
        side_effect=XmlaClientError("DBSCHEMA_CATALOGS failed"),
    ):
        workunits = list(source.get_workunits_internal())
    source.close()

    assert workunits == []
    assert [f.title for f in source.report.failures] == [
        constants.TITLE_MODEL_DISCOVERY_FAILED
    ]
