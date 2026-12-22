import json
import pathlib
from typing import Any, Dict, List, Optional, Set
from unittest import mock

import time_machine

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.models import (
    AasCatalog,
    AasTable,
    AasTabularModel,
)
from datahub.ingestion.source.azure_analysis_services.xmla_client import (
    XmlaClient,
    XmlaClientError,
)
from tests.test_helpers.state_helpers import (
    run_and_get_pipeline,
    validate_all_providers_have_committed_successfully,
)

FROZEN_TIME = "2024-01-01 00:00:00"
GMS_SERVER = "http://localhost:8080"
_CATALOG = AasCatalog(name="my_model", database_id="my_model")
_OTHER_CATALOG = AasCatalog(name="other_model", database_id="other_model")
_PLATFORM = "azure-analysis-services"


def _dataset_urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{_PLATFORM},{name},PROD)"


def _stateful_config(sink: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "run_id": "aas-stateful",
        "pipeline_name": "aas-stateful",
        "source": {
            "type": _PLATFORM,
            "config": {
                "server": "asazure://westus.asazure.windows.net/myserver",
                "tenant_id": "t",
                "client_id": "c",
                "client_secret": "s",
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "fail_safe_threshold": 100.0,
                    "state_provider": {
                        "type": "datahub",
                        "config": {"datahub_api": {"server": GMS_SERVER}},
                    },
                },
            },
        },
        "sink": sink,
    }


def _xmla(table_names: List[str], failing_catalog: Optional[str] = None) -> Any:
    # The XMLA transport is the boundary: the source, mapper and the stale
    # entity removal handler all run for real on top of it. The other catalog
    # keeps most entities seen, so the fail-safe threshold never masks the
    # behaviour under test.
    def fetch(catalog: AasCatalog) -> AasTabularModel:
        if catalog.name == failing_catalog:
            raise XmlaClientError("TMSCHEMA_MEASURES failed")
        names = table_names if catalog is _CATALOG else ["table_x", "table_y"]
        return AasTabularModel(
            catalog=catalog.name,
            name="Model",
            tables=[AasTable(name=name) for name in names],
        )

    return mock.patch.multiple(
        XmlaClient,
        discover_databases=mock.Mock(return_value=[_CATALOG, _OTHER_CATALOG]),
        fetch_tabular_model=mock.Mock(side_effect=fetch),
    )


def _soft_deleted_urns(output_path: pathlib.Path) -> Set[str]:
    return {
        record["entityUrn"]
        for record in json.loads(output_path.read_text())
        if record.get("aspectName") == "status"
        and record["aspect"]["json"].get("removed")
    }


@time_machine.travel(FROZEN_TIME, tick=False)
def test_table_dropped_from_the_model_is_soft_deleted(
    tmp_path: pathlib.Path, mock_datahub_graph: Any
) -> None:
    output_path = tmp_path / "aas_stateful.json"
    with mock.patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph

        with _xmla(["table_a", "table_b"]):
            pipeline_run1 = run_and_get_pipeline(_stateful_config({"type": "console"}))
        with _xmla(["table_a"]):
            pipeline_run2 = run_and_get_pipeline(
                _stateful_config(
                    {"type": "file", "config": {"filename": str(output_path)}}
                )
            )

        validate_all_providers_have_committed_successfully(
            pipeline=pipeline_run1, expected_providers=1
        )
        validate_all_providers_have_committed_successfully(
            pipeline=pipeline_run2, expected_providers=1
        )

    assert _soft_deleted_urns(output_path) == {_dataset_urn("my_model.table_b")}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_required_dmv_failure_soft_deletes_nothing(
    tmp_path: pathlib.Path, mock_datahub_graph: Any
) -> None:
    output_path = tmp_path / "aas_stateful_failed.json"
    with mock.patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph

        with _xmla(["table_a", "table_b"]):
            run_and_get_pipeline(_stateful_config({"type": "console"}))
        # A required DMV (here TMSCHEMA_MEASURES) fails, so the catalog is
        # skipped and every one of its entities goes unseen this run.
        with _xmla(["table_a", "table_b"], failing_catalog=_CATALOG.name):
            pipeline = Pipeline.create(
                _stateful_config(
                    {"type": "file", "config": {"filename": str(output_path)}}
                )
            )
            pipeline.run()

    assert _soft_deleted_urns(output_path) == set()
    assert [f.title for f in pipeline.source.get_report().failures] == [
        constants.TITLE_MODEL_EXTRACTION_FAILED
    ]
