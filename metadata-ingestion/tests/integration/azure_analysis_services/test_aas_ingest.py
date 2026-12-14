import pathlib
from typing import Any, Dict, Optional
from unittest import mock

import pytest

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.azure_analysis_services.xmla_client import XmlaClient
from datahub.testing import mce_helpers

FROZEN_TIME = "2024-01-01 00:00:00"

_SETUP_DIR = pathlib.Path(__file__).parent / "setup"

# Route an XMLA request to the captured rowset fixture that answers it. The
# order matters: the more specific Discover request types are matched before
# the generic DMV SELECTs (dict preserves insertion order).
_ROUTES: Dict[str, str] = {
    "DISCOVER_XML_METADATA": "metadata.xml",
    "DISCOVER_CALC_DEPENDENCY": "calc_dependency.xml",
    "DBSCHEMA_CATALOGS": "catalogs.xml",
    "TMSCHEMA_MODEL": "model.xml",
    "TMSCHEMA_TABLES": "tables.xml",
    "TMSCHEMA_COLUMNS": "columns.xml",
    "TMSCHEMA_MEASURES": "measures.xml",
    "TMSCHEMA_PARTITIONS": "partitions.xml",
    "TMSCHEMA_RELATIONSHIPS": "relationships.xml",
    "TMSCHEMA_ROLES": "roles.xml",
    "TMSCHEMA_DATA_SOURCES": "data_sources.xml",
}


_POWERBI_SERVER = "powerbi://api.powerbi.com/v1.0/myorg/salesws"
_ASAZURE_SERVER = "asazure://westus.asazure.windows.net/myserver"
# clusterResolve answers with the concrete cluster host the SOAP requests go to;
# it must sit under the cloud's domain or the client refuses to send the token.
_ASAZURE_CLUSTER_FQDN = "westus-01.asazure.windows.net"


class _FakeResponse:
    def __init__(self, text: str = "", payload: Optional[Dict[str, Any]] = None):
        self.text = text
        self.status_code = 200
        self.ok = True
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> Optional[Dict[str, Any]]:
        return self._payload


def _fixture(name: str) -> str:
    return (_SETUP_DIR / name).read_text(encoding="utf-8")


def _post_side_effect(
    url: str,
    data: Optional[bytes] = None,
    headers: Optional[dict] = None,
    timeout: Optional[int] = None,
    verify: Optional[bool] = None,
    **kwargs: object,
) -> _FakeResponse:
    if url.endswith("/webapi/clusterResolve"):
        return _FakeResponse(payload={"clusterFQDN": _ASAZURE_CLUSTER_FQDN})
    body = data.decode("utf-8") if isinstance(data, bytes) else str(data)
    for token, filename in _ROUTES.items():
        if token in body:
            return _FakeResponse(_fixture(filename))
    raise AssertionError(f"No fixture matched request body: {body[:200]}")


def _run_pipeline(
    output_path: pathlib.Path,
    extract_lineage: bool,
    server: str = _POWERBI_SERVER,
    **config_overrides: Any,
) -> None:
    with (
        mock.patch.object(XmlaClient, "_bearer_token", return_value="test-token"),
        mock.patch("requests.Session.post", side_effect=_post_side_effect),
    ):
        pipeline = Pipeline.create(
            {
                "run_id": "aas-test",
                "source": {
                    "type": "azure-analysis-services",
                    "config": {
                        "server": server,
                        "auth_type": "service_principal",
                        "tenant_id": "test-tenant",
                        "client_id": "test-client",
                        "client_secret": "test-secret",
                        "extract_lineage": extract_lineage,
                        "extract_column_level_lineage": True,
                        "extract_model_definition": True,
                        **config_overrides,
                    },
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": str(output_path)},
                },
            }
        )
        pipeline.run()
        pipeline.raise_from_status()


@pytest.mark.integration
def test_azure_analysis_services_ingest(pytestconfig, tmp_path):
    output_path = tmp_path / "aas_mces.json"
    golden_path = (
        pytestconfig.rootpath
        / "tests/integration/azure_analysis_services/golden/aas_mces_golden.json"
    )

    _run_pipeline(output_path, extract_lineage=False)

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=str(output_path),
        golden_path=str(golden_path),
    )


@pytest.mark.integration
def test_azure_analysis_services_ingest_with_lineage(pytestconfig, tmp_path):
    # extract_lineage=True drives the real M-Query engine over the SalesRemote
    # partition's Sql.Database(...) expression, pinning coarse upstream lineage
    # (and upstream CLL) to the backing SQL table.
    output_path = tmp_path / "aas_mces_lineage.json"
    golden_path = (
        pytestconfig.rootpath
        / "tests/integration/azure_analysis_services/golden/aas_mces_with_lineage_golden.json"
    )

    _run_pipeline(output_path, extract_lineage=True)

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=str(output_path),
        golden_path=str(golden_path),
    )


@pytest.mark.integration
def test_azure_analysis_services_asazure_semantic_model(pytestconfig, tmp_path):
    # The asazure:// path goes through clusterResolve before any SOAP request.
    # platform_instance must reach every URN and browse path, the Databricks
    # data source must turn the legacy SQL partition into Databricks lineage,
    # and emit_semantic_model adds the semantic model, its metrics and the
    # per-table membership and dimension aspects.
    output_path = tmp_path / "aas_mces_asazure.json"
    golden_path = (
        pytestconfig.rootpath
        / "tests/integration/azure_analysis_services/golden/aas_mces_asazure_semantic_model_golden.json"
    )

    _run_pipeline(
        output_path,
        extract_lineage=True,
        server=_ASAZURE_SERVER,
        platform_instance="my_instance",
        emit_semantic_model={"enabled": True},
    )

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=str(output_path),
        golden_path=str(golden_path),
    )
