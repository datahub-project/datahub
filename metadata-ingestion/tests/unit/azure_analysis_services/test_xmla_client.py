from typing import Dict, List, Optional, Set
from unittest import mock

import pytest
from azure.identity import ManagedIdentityCredential
from requests.adapters import HTTPAdapter

from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.models import (
    AasCatalog,
    AasRelationshipRow,
    AasTableRow,
)
from datahub.ingestion.source.azure_analysis_services.report import (
    AzureAnalysisServicesReport,
)
from datahub.ingestion.source.azure_analysis_services.xmla_client import (
    XmlaClient,
    XmlaClientError,
)

_POWERBI_SERVER = "powerbi://api.powerbi.com/v1.0/myorg/salesws"


def _powerbi_client() -> XmlaClient:
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": _POWERBI_SERVER,
            "tenant_id": "t",
            "client_id": "c",
            "client_secret": "s",
        }
    )
    return XmlaClient(config, AzureAnalysisServicesReport())


_ROWSET = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <ExecuteResponse xmlns="urn:schemas-microsoft-com:xml-analysis">
      <return>
        <root xmlns="urn:schemas-microsoft-com:xml-analysis:rowset">
          <row><ID>1</ID><Name>Sales</Name></row>
          <row><ID>2</ID><Name>Product</Name></row>
        </root>
      </return>
    </ExecuteResponse>
  </soap:Body>
</soap:Envelope>"""

_FAULT = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultstring>Access denied</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>"""

_METADATA = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <DiscoverResponse xmlns="urn:schemas-microsoft-com:xml-analysis">
      <return>
        <root xmlns="urn:schemas-microsoft-com:xml-analysis:rowset">
          <row><METADATA>{"name":"Sales Model"}</METADATA></row>
        </root>
      </return>
    </DiscoverResponse>
  </soap:Body>
</soap:Envelope>"""


@pytest.fixture
def client() -> XmlaClient:
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": "asazure://westeurope.asazure.windows.net/myserver",
            "tenant_id": "t",
            "client_id": "c",
            "client_secret": "s",
        }
    )
    return XmlaClient(config, AzureAnalysisServicesReport())


def test_parse_rowset(client: XmlaClient) -> None:
    rows = client._parse_rowset(_ROWSET)
    assert rows == [{"ID": "1", "Name": "Sales"}, {"ID": "2", "Name": "Product"}]


def test_soap_fault_raises(client: XmlaClient) -> None:
    with pytest.raises(XmlaClientError, match="Access denied"):
        client._parse_rowset(_FAULT)


_PARTIAL_WITH_ERROR = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <ExecuteResponse xmlns="urn:schemas-microsoft-com:xml-analysis">
      <return>
        <root xmlns="urn:schemas-microsoft-com:xml-analysis:rowset">
          <row><ID>1</ID><Name>Sales</Name></row>
          <Exception xmlns="urn:schemas-microsoft-com:xml-analysis:exception" />
          <Messages xmlns="urn:schemas-microsoft-com:xml-analysis:exception">
            <Error ErrorCode="1" Description="The operation was cancelled." />
          </Messages>
        </root>
      </return>
    </ExecuteResponse>
  </soap:Body>
</soap:Envelope>"""


def test_inband_error_after_rows_raises(client: XmlaClient) -> None:
    # A truncated rowset must not pass for the whole model.
    with pytest.raises(XmlaClientError, match="cancelled"):
        client._parse_rowset(_PARTIAL_WITH_ERROR)


def test_malformed_xml_raises(client: XmlaClient) -> None:
    # A truncated/invalid response is rejected as XmlaClientError (not a bare
    # parse error) so _fetch_rows can downgrade it to a warning and continue.
    with pytest.raises(XmlaClientError, match="Failed to parse"):
        client._parse_rowset("<not-valid-xml")


def test_dtd_response_raises(client: XmlaClient) -> None:
    dtd = "<!DOCTYPE x [<!ATTLIST soap:Envelope a CDATA #IMPLIED>]>\n<soap:Envelope "
    with pytest.raises(XmlaClientError, match="DTDForbidden"):
        client._parse_rowset(_ROWSET.replace("<soap:Envelope ", dtd, 1))


def test_extract_metadata_definition(client: XmlaClient) -> None:
    assert client._extract_metadata_definition(_METADATA) == '{"name":"Sales Model"}'


def test_fetch_tabular_model_assembly(client: XmlaClient) -> None:
    rows_by_dmv: Dict[str, List[Dict[str, str]]] = {
        constants.DMV_MODEL: [
            {"ID": "1", "Name": "Sales Model", "Description": "d", "Culture": "en-US"}
        ],
        constants.DMV_TABLES: [
            {"ID": "10", "Name": "Sales"},
            {"ID": "11", "Name": "Product"},
            {"ID": "12", "Name": "SalesSummary"},
        ],
        constants.DMV_COLUMNS: [
            {
                "ID": "100",
                "TableID": "10",
                "ExplicitName": "Amount",
                "ExplicitDataType": "8",
                "Type": "1",
            },
            {
                "ID": "101",
                "TableID": "10",
                "ExplicitName": "ProductKey",
                "ExplicitDataType": "6",
                "Type": "1",
            },
            {"ID": "102", "TableID": "10", "InferredName": "RowNo", "Type": "3"},
            {
                "ID": "110",
                "TableID": "11",
                "ExplicitName": "ProductKey",
                "ExplicitDataType": "6",
                "Type": "1",
            },
        ],
        constants.DMV_MEASURES: [
            {
                "ID": "200",
                "TableID": "10",
                "Name": "Total Sales",
                "Expression": "SUM(Sales[Amount])",
            },
        ],
        constants.DMV_PARTITIONS: [
            {
                "ID": "300",
                "TableID": "10",
                "Name": "p",
                "Type": "4",
                "QueryDefinition": "let Source = 1 in Source",
            },
            {
                "ID": "302",
                "TableID": "12",
                "Name": "c",
                "Type": "2",
                "QueryDefinition": "SUMMARIZE(Sales)",
            },
        ],
        constants.DMV_RELATIONSHIPS: [
            {
                "ID": "400",
                "IsActive": "true",
                "FromTableID": "10",
                "FromColumnID": "101",
                "ToTableID": "11",
                "ToColumnID": "110",
            },
        ],
        constants.DMV_ROLES: [
            {"ID": "500", "Name": "Reader", "ModelPermission": "1"},
        ],
        constants.DMV_DATA_SOURCES: [
            {"ID": "600", "Name": "SalesDB", "ConnectionString": "cs"},
        ],
        constants.DMV_CALC_DEPENDENCY: [],
    }

    def fake_query_dmv(dmv: str, catalog: Optional[str] = None) -> List[Dict[str, str]]:
        return rows_by_dmv.get(dmv, [])

    client._query_dmv = fake_query_dmv  # type: ignore[method-assign]
    client.get_model_definition = lambda catalog: "{}"  # type: ignore[method-assign]

    model = client.fetch_tabular_model(
        AasCatalog(name="SalesModel", database_id="SalesModel")
    )

    assert model.name == "Sales Model"
    tables = {t.name: t for t in model.tables}
    assert set(tables) == {"Sales", "Product", "SalesSummary"}

    # Row-number column is dropped; only Amount and ProductKey survive.
    assert [c.name for c in tables["Sales"].columns] == ["Amount", "ProductKey"]
    assert [m.name for m in tables["Sales"].measures] == ["Total Sales"]

    # A type-2 (Calculated / DAX) partition marks the table as calculated.
    assert tables["SalesSummary"].is_calculated is True
    assert tables["Sales"].is_calculated is False

    # Relationship foreign keys are resolved back to table/column names.
    assert len(model.relationships) == 1
    rel = model.relationships[0]
    assert (rel.from_table, rel.from_column) == ("Sales", "ProductKey")
    assert (rel.to_table, rel.to_column) == ("Product", "ProductKey")
    assert model.definition == "{}"
    # The connection string is parsed for catalog/schema and then dropped.
    assert model.data_sources[0].id == 600
    assert model.data_sources[0].platform is None
    assert "connection_string" not in model.data_sources[0].model_dump()


def test_fetch_rows_required_malformed_row_skips_the_catalog(
    client: XmlaClient,
) -> None:
    # A dropped row in a required DMV would leave a table, column, measure or
    # partition out of whole aspects written from the rest. The catalog is
    # skipped instead, like a failed query, and the row is reported.
    client._query_dmv = lambda dmv, catalog=None: [  # type: ignore[method-assign,assignment]
        {"ID": "1", "Name": "Good"},
        {"garbage": "x"},
    ]
    with pytest.raises(XmlaClientError):
        client._fetch_rows(
            constants.DMV_TABLES, AasTableRow, "cat", set(), required=True
        )
    assert [f.title for f in client.report.failures] == [
        constants.TITLE_MALFORMED_DMV_ROW
    ]
    assert client.report.dmv_rows_skipped == 1


def test_fetch_rows_required_empty_is_an_empty_model(client: XmlaClient) -> None:
    # An empty model is legitimate and must not fail the run.
    client._query_dmv = lambda dmv, catalog=None: []  # type: ignore[method-assign,assignment]
    rows = client._fetch_rows(
        constants.DMV_TABLES, AasTableRow, "cat", set(), required=True
    )
    assert rows == []
    assert not client.report.failures


@pytest.mark.parametrize(
    "failing_dmv", [constants.DMV_MEASURES, constants.DMV_PARTITIONS]
)
def test_fetch_tabular_model_fails_when_measures_or_partitions_fail(
    client: XmlaClient, failing_dmv: str
) -> None:
    # Measures become metrics and schema fields; partitions drive subtypes and
    # lineage. A failed query must fail the catalog rather than emit a model
    # without them, which stale removal would turn into soft-deletes.
    def query(dmv: str, catalog: Optional[str] = None) -> List[Dict[str, str]]:
        if dmv == failing_dmv:
            raise XmlaClientError("boom")
        if dmv == constants.DMV_TABLES:
            return [{"ID": "1", "Name": "Sales"}]
        return []

    client._query_dmv = query  # type: ignore[method-assign]
    with pytest.raises(XmlaClientError):
        client.fetch_tabular_model(AasCatalog(name="cat", database_id="cat"))


@pytest.mark.parametrize(
    "failing_dmv",
    [
        constants.DMV_RELATIONSHIPS,
        constants.DMV_DATA_SOURCES,
        constants.DMV_CALC_DEPENDENCY,
    ],
)
def test_optional_dmv_failure_still_emits_but_blocks_stale_removal(
    client: XmlaClient, failing_dmv: str
) -> None:
    # Foreign keys and lineage are rewritten whole each run, so losing these
    # views is a partial read: the model still emits, as a failure.
    def query(dmv: str, catalog: Optional[str] = None) -> List[Dict[str, str]]:
        if dmv == failing_dmv:
            raise XmlaClientError("boom")
        if dmv == constants.DMV_TABLES:
            return [{"ID": "1", "Name": "Sales"}]
        return []

    client._query_dmv = query  # type: ignore[method-assign]
    client.get_model_definition = lambda catalog: "{}"  # type: ignore[method-assign]
    model = client.fetch_tabular_model(AasCatalog(name="cat", database_id="cat"))
    assert [t.name for t in model.tables] == ["Sales"]
    assert [f.title for f in client.report.failures] == [
        constants.TITLE_DMV_QUERY_FAILED
    ]
    assert model.incomplete_reads == {failing_dmv}


def test_fetch_rows_optional_all_invalid_returns_empty(client: XmlaClient) -> None:
    # An optional DMV yields an empty list so the rest of the model still
    # emits, but as a failure: the partial read must keep stale removal off.
    client._query_dmv = lambda dmv, catalog=None: [{"garbage": "x"}]  # type: ignore[method-assign,assignment]
    incomplete: Set[str] = set()
    rows = client._fetch_rows(constants.DMV_ROLES, AasTableRow, "cat", incomplete)
    assert rows == []
    assert client.report.failures
    assert incomplete == {constants.DMV_ROLES}


# --- Endpoint resolution --------------------------------------------------


def test_resolve_endpoint_asazure(client: XmlaClient) -> None:
    assert client._is_powerbi is False
    assert client._region == "westeurope"
    assert client._server_name == "myserver"
    assert "westeurope" in client._scope
    # asazure needs a cluster-resolve round-trip, so the URL is not known yet.
    assert client._xmla_url is None


def test_resolve_endpoint_powerbi() -> None:
    pbi = _powerbi_client()
    assert pbi._is_powerbi is True
    assert pbi._server_name == "salesws"
    assert pbi._scope == constants.POWERBI_CLOUDS["api.powerbi.com"].scope
    assert pbi._xmla_url == "https://api.powerbi.com/v1.0/myorg/salesws"


def test_resolve_endpoint_rejects_garbage_server() -> None:
    # model_construct bypasses config validation, exercising the client's own
    # safety net for an endpoint that does not match either scheme.
    config = AzureAnalysisServicesConfig.model_construct(server="ftp://nope")
    with pytest.raises(XmlaClientError, match="server must be"):
        XmlaClient(config, AzureAnalysisServicesReport())


# --- Headers --------------------------------------------------------------


def test_headers_asazure_include_gateway_headers(client: XmlaClient) -> None:
    with mock.patch.object(client, "_bearer_token", return_value="t"):
        headers = client._headers(constants.SOAP_ACTION_EXECUTE)
    assert headers[constants.HEADER_XMLA_SERVER] == "myserver"
    assert headers[constants.HEADER_XMLA_NEGOTIATION_FLAGS] == (
        constants.XMLA_NEGOTIATION_FLAGS
    )


def test_headers_powerbi_omit_gateway_headers() -> None:
    pbi = _powerbi_client()
    with mock.patch.object(pbi, "_bearer_token", return_value="t"):
        headers = pbi._headers(constants.SOAP_ACTION_EXECUTE)
    assert constants.HEADER_XMLA_SERVER not in headers
    assert constants.HEADER_XMLA_NEGOTIATION_FLAGS not in headers


# --- Auth / cluster-resolve error handling --------------------------------


def test_bearer_token_failure_wrapped(client: XmlaClient) -> None:
    with mock.patch.object(client, "_build_credential") as build_credential:
        build_credential.return_value.get_token.side_effect = RuntimeError("auth down")
        with pytest.raises(XmlaClientError, match="Failed to acquire bearer token"):
            client._bearer_token()


def test_cluster_resolve_success(client: XmlaClient) -> None:
    fqdn = "cluster.westeurope.asazure.windows.net"
    resp = mock.Mock()
    resp.json.return_value = {constants.ASAZURE_CLUSTER_FQDN_KEY: fqdn}
    resp.raise_for_status.return_value = None
    with (
        mock.patch.object(client, "_bearer_token", return_value="t"),
        mock.patch.object(client._session, "post", return_value=resp),
    ):
        url = client._get_xmla_url()
    assert url == constants.ASAZURE_XMLA_URL.format(fqdn=fqdn)


def test_cluster_resolve_missing_fqdn_raises(client: XmlaClient) -> None:
    resp = mock.Mock()
    resp.json.return_value = {}
    resp.raise_for_status.return_value = None
    with (
        mock.patch.object(client, "_bearer_token", return_value="t"),
        mock.patch.object(client._session, "post", return_value=resp),
    ):
        with pytest.raises(XmlaClientError, match=constants.ASAZURE_CLUSTER_FQDN_KEY):
            client._get_xmla_url()


def test_cluster_resolve_non_dict_payload_raises(client: XmlaClient) -> None:
    # A non-object JSON body must raise XmlaClientError, not AttributeError.
    resp = mock.Mock()
    resp.json.return_value = ["unexpected"]
    resp.raise_for_status.return_value = None
    with (
        mock.patch.object(client, "_bearer_token", return_value="t"),
        mock.patch.object(client._session, "post", return_value=resp),
    ):
        with pytest.raises(XmlaClientError, match="non-object JSON"):
            client._get_xmla_url()


# --- Fault variants + rootless response -----------------------------------

_FAULT_DESCRIPTION = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <detail><Error Description="Database not found"/></detail>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>"""

_UNKNOWN_FAULT = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault></soap:Fault>
  </soap:Body>
</soap:Envelope>"""

_ROOTLESS = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <ExecuteResponse xmlns="urn:schemas-microsoft-com:xml-analysis">
      <return/>
    </ExecuteResponse>
  </soap:Body>
</soap:Envelope>"""

_METADATA_NESTED = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <DiscoverResponse xmlns="urn:schemas-microsoft-com:xml-analysis">
      <return>
        <root xmlns="urn:schemas-microsoft-com:xml-analysis:rowset">
          <row><METADATA><Model name="Sales"><Table name="T"/></Model></METADATA></row>
        </root>
      </return>
    </DiscoverResponse>
  </soap:Body>
</soap:Envelope>"""


def test_soap_fault_description_variant(client: XmlaClient) -> None:
    with pytest.raises(XmlaClientError, match="Database not found"):
        client._parse_rowset(_FAULT_DESCRIPTION)


def test_soap_fault_without_message(client: XmlaClient) -> None:
    with pytest.raises(XmlaClientError, match="unknown fault"):
        client._parse_rowset(_UNKNOWN_FAULT)


def test_rootless_response_raises(client: XmlaClient) -> None:
    # A fault-free but rootless response is an endpoint failure, not empty data.
    with pytest.raises(XmlaClientError, match="no rowset"):
        client._parse_rowset(_ROOTLESS, dmv=constants.DMV_TABLES, catalog="cat")


def test_extract_metadata_definition_nested_element(client: XmlaClient) -> None:
    definition = client._extract_metadata_definition(_METADATA_NESTED)
    assert definition is not None
    # The nested element is serialized back to XML (namespace prefixes and all).
    assert "Model" in definition
    assert 'name="Sales"' in definition


# --- Escaping -------------------------------------------------------------


def test_properties_xml_escapes_catalog() -> None:
    xml = XmlaClient._properties_xml("A & B")
    assert "A &amp; B" in xml
    assert "A & B" not in xml


def test_query_dmv_escapes_catalog(client: XmlaClient) -> None:
    captured: Dict[str, str] = {}

    def fake_post(soap_action: str, inner_body: str) -> str:
        captured["inner"] = inner_body
        return _ROWSET

    client._post_soap = fake_post  # type: ignore[method-assign]
    client._query_dmv(constants.DMV_TABLES, "A & B")
    assert "A &amp; B" in captured["inner"]


# --- _fetch_rows degradation ----------------------------------------------


def test_fetch_rows_dmv_failure_degrades(client: XmlaClient) -> None:
    def raising(dmv: str, catalog: Optional[str] = None) -> List[Dict[str, str]]:
        raise XmlaClientError("boom")

    client._query_dmv = raising  # type: ignore[method-assign]
    rows = client._fetch_rows(constants.DMV_TABLES, AasTableRow, "cat", set())
    assert rows == []
    assert len(client.report.failures) == 1


def test_fetch_rows_required_dmv_failure_propagates(client: XmlaClient) -> None:
    # A required structural DMV must not be downgraded to a warning: it propagates
    # so the catalog is skipped instead of emitting a partial (soft-deleting) model.
    def raising(dmv: str, catalog: Optional[str] = None) -> List[Dict[str, str]]:
        raise XmlaClientError("boom")

    client._query_dmv = raising  # type: ignore[method-assign]
    with pytest.raises(XmlaClientError):
        client._fetch_rows(
            constants.DMV_TABLES, AasTableRow, "cat", set(), required=True
        )


def test_fetch_rows_skips_malformed_row(client: XmlaClient) -> None:
    def rows_fn(dmv: str, catalog: Optional[str] = None) -> List[Dict[str, str]]:
        # Second row is missing the required ID and must be skipped, not fatal.
        return [{"ID": "1", "Name": "Good"}, {"Name": "NoId"}]

    client._query_dmv = rows_fn  # type: ignore[method-assign]
    incomplete: Set[str] = set()
    rows = client._fetch_rows(
        constants.DMV_RELATIONSHIPS, AasTableRow, "cat", incomplete
    )
    assert [r.name for r in rows] == ["Good"]
    assert len(client.report.failures) == 1
    assert incomplete == {constants.DMV_RELATIONSHIPS}


@pytest.mark.parametrize("raises", [True, False])
def test_failed_model_definition_is_recorded_as_incomplete(
    client: XmlaClient, raises: bool
) -> None:
    # A raised error and an answer with no definition are both a miss.
    def failing_definition(catalog: AasCatalog) -> Optional[str]:
        if raises:
            raise XmlaClientError("boom")
        return None

    def query(dmv: str, catalog: Optional[str] = None) -> List[Dict[str, str]]:
        return [{"ID": "1", "Name": "Sales"}] if dmv == constants.DMV_TABLES else []

    client._query_dmv = query  # type: ignore[method-assign]
    client.get_model_definition = failing_definition  # type: ignore[method-assign]
    model = client.fetch_tabular_model(AasCatalog(name="cat", database_id="cat"))
    assert model.definition is None
    assert model.incomplete_reads == {constants.DISCOVER_XML_METADATA_REQUEST_TYPE}


# --- Relationship resolution failure --------------------------------------


def test_build_relationships_drops_unresolvable(client: XmlaClient) -> None:
    rel = AasRelationshipRow(
        id=1,
        from_table_id=10,
        from_column_id=100,
        to_table_id=999,
        to_column_id=110,
    )
    relationships = client._build_relationships(
        [rel],
        {10: "Sales", 11: "Product"},
        {100: "ProductKey", 110: "ProductKey"},
        "cat",
    )
    assert relationships == []
    assert len(client.report.warnings) == 1


def test_http_error_surfaces_soap_fault(client: XmlaClient) -> None:
    resp = mock.Mock(ok=False, status_code=500, reason="Internal Server Error")
    resp.text = _FAULT_DESCRIPTION
    with (
        mock.patch.object(
            client,
            "_get_xmla_url",
            return_value="https://cluster.asazure.windows.net/webapi/xmla",
        ),
        mock.patch.object(client, "_bearer_token", return_value="t"),
        mock.patch.object(client._session, "post", return_value=resp),
    ):
        with pytest.raises(XmlaClientError, match="HTTP 500.*Database not found"):
            client._post_soap(constants.SOAP_ACTION_EXECUTE, "<x/>")


def test_model_definition_redacts_credentials(client: XmlaClient) -> None:
    response = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <DiscoverResponse xmlns="urn:schemas-microsoft-com:xml-analysis">
      <return><root><row><METADATA><Database>
        <DataSourceImpersonationInfo><Password>hunter2</Password></DataSourceImpersonationInfo>
        <ConnectionString>Data Source=db;User ID=u;Password=hun&amp;ter&lt;2;</ConnectionString>
      </Database></METADATA></row></root></return>
    </DiscoverResponse>
  </soap:Body>
</soap:Envelope>"""
    definition = client._extract_metadata_definition(response)
    assert definition is not None
    assert "hunter2" not in definition
    assert "ter" not in definition
    assert "User ID=u" in definition


# --- Token destination safety ---------------------------------------------


@pytest.mark.parametrize(
    "fqdn",
    [
        "127.0.0.1",
        "attacker.example",
        "evil.example/x.asazure.windows.net",
        "cluster.asazure.windows.net:8443",
        "user@cluster.asazure.windows.net",
    ],
)
def test_cluster_resolve_rejects_host_outside_azure_domain(
    client: XmlaClient, fqdn: str
) -> None:
    resp = mock.Mock()
    resp.json.return_value = {constants.ASAZURE_CLUSTER_FQDN_KEY: fqdn}
    resp.raise_for_status.return_value = None
    with (
        mock.patch.object(client, "_bearer_token", return_value="t"),
        mock.patch.object(client._session, "post", return_value=resp) as post,
    ):
        with pytest.raises(XmlaClientError):
            client._post_soap(constants.SOAP_ACTION_EXECUTE, "<x/>")
    # Only the clusterResolve call went out; the XMLA request (and the token
    # with it) never reached the returned host.
    assert post.call_count == 1


def test_post_soap_refuses_url_outside_endpoint_domain(client: XmlaClient) -> None:
    with (
        mock.patch.object(client, "_get_xmla_url", return_value="https://x.example"),
        mock.patch.object(client, "_bearer_token", return_value="t"),
        mock.patch.object(client._session, "post") as post,
    ):
        with pytest.raises(XmlaClientError):
            client._post_soap(constants.SOAP_ACTION_EXECUTE, "<x/>")
    post.assert_not_called()


def test_powerbi_gcc_uses_its_scope() -> None:
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": "powerbi://api.powerbigov.us/v1.0/myorg/salesws",
            "tenant_id": "t",
            "client_id": "c",
            "client_secret": "s",
        }
    )
    gcc = XmlaClient(config, AzureAnalysisServicesReport())
    assert gcc._scope == "https://analysis.usgovcloudapi.net/powerbi/api/.default"


def test_session_retries_transient_errors_only(client: XmlaClient) -> None:
    adapter = client._session.get_adapter(constants.HTTPS_PREFIX)
    assert isinstance(adapter, HTTPAdapter)
    retry = adapter.max_retries
    assert retry.total == constants.HTTP_RETRY_TOTAL
    assert retry.is_retry("POST", 429)
    assert retry.is_retry("POST", 503)
    assert not retry.is_retry("POST", 401)
    assert not retry.is_retry("POST", 404)


# --- Model definition by database id --------------------------------------


def test_discover_databases_keeps_database_id(client: XmlaClient) -> None:
    client._query_dmv = lambda dmv, catalog=None: [  # type: ignore[method-assign,assignment]
        {
            constants.ROW_KEY_CATALOG_NAME: "Sales Model",
            constants.ROW_KEY_DATABASE_ID: "11111111-1111-1111-1111-111111111111",
        },
        {constants.ROW_KEY_CATALOG_NAME: "Legacy"},
    ]
    assert client.discover_databases() == [
        AasCatalog(
            name="Sales Model", database_id="11111111-1111-1111-1111-111111111111"
        ),
        AasCatalog(name="Legacy", database_id="Legacy"),
    ]


def test_model_definition_requested_by_database_id(client: XmlaClient) -> None:
    captured: Dict[str, str] = {}

    def fake_post(soap_action: str, inner_body: str) -> str:
        captured["inner"] = inner_body
        return _METADATA

    client._post_soap = fake_post  # type: ignore[method-assign]
    client.get_model_definition(AasCatalog(name="Sales Model", database_id="db-guid"))
    assert (
        f"<{constants.DATABASE_ID_RESTRICTION}>db-guid</"
        f"{constants.DATABASE_ID_RESTRICTION}>"
    ) in captured["inner"]


# --- Relationship cardinality ---------------------------------------------


def test_build_relationships_reads_cardinality(client: XmlaClient) -> None:
    rel = AasRelationshipRow.model_validate(
        {
            "ID": "1",
            "FromTableID": "10",
            "FromColumnID": "100",
            "FromCardinality": "1",
            "ToTableID": "11",
            "ToColumnID": "110",
            "ToCardinality": "1",
        }
    )
    [relationship] = client._build_relationships(
        [rel], {10: "Sales", 11: "Product"}, {100: "Key", 110: "Key"}, "cat"
    )
    assert relationship.from_cardinality == constants.RelationshipEndCardinality.ONE
    assert relationship.to_cardinality == constants.RelationshipEndCardinality.ONE


def test_model_definition_redacts_json_credentials(client: XmlaClient) -> None:
    response = _METADATA.replace(
        '{"name":"Sales Model"}',
        '{"dataSources":[{"connectionString":"Data Source=db;Pwd={ab;c}",'
        '"credential":{"Username":"u","Password":"hunter2"}}]}',
    )
    definition = client._extract_metadata_definition(response)
    assert definition is not None
    assert "hunter2" not in definition
    assert "ab;c" not in definition
    assert '"Username":"u"' in definition


def test_shared_credential_is_used_for_the_bearer_token() -> None:
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": _POWERBI_SERVER,
            "credential": {"authentication_method": "managed_identity"},
        }
    )
    client = XmlaClient(config, AzureAnalysisServicesReport())
    assert isinstance(client._build_credential(), ManagedIdentityCredential)
