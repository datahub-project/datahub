import logging
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Type, TypeVar
from xml.etree.ElementTree import (  # nosec B405 - only the Element / ParseError types and tostring (serialization) are imported; all parsing goes through defusedxml
    Element,
    ParseError,
    tostring,
)
from xml.sax.saxutils import escape

import defusedxml.ElementTree as DET
import requests
from azure.core.credentials import AccessToken, TokenCredential
from azure.identity import (
    ClientSecretCredential,
    DeviceCodeCredential,
    InteractiveBrowserCredential,
    UsernamePasswordCredential,
)
from defusedxml.common import DefusedXmlException
from pydantic import ValidationError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AasAuthType,
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.connection_string import (
    PLATFORM_DATABRICKS,
    PLATFORM_TRINO,
    redact_credentials,
    resolve_connection_target,
)
from datahub.ingestion.source.azure_analysis_services.endpoint import (
    XmlaEndpoint,
    parse_endpoint,
)
from datahub.ingestion.source.azure_analysis_services.models import (
    AasCalcDependency,
    AasCalcDependencyRow,
    AasCatalog,
    AasColumn,
    AasColumnRow,
    AasDataSource,
    AasDataSourceRow,
    AasMeasure,
    AasMeasureRow,
    AasModelRow,
    AasPartition,
    AasPartitionRow,
    AasRelationship,
    AasRelationshipRow,
    AasRole,
    AasRoleRow,
    AasRow,
    AasTable,
    AasTableRow,
    AasTabularModel,
    tom_data_type_to_datahub,
)
from datahub.ingestion.source.azure_analysis_services.report import (
    AzureAnalysisServicesReport,
)

_RowT = TypeVar("_RowT", bound=AasRow)

logger = logging.getLogger(__name__)

# Refresh the bearer token this many seconds before its stated expiry to avoid
# racing a mid-request expiry on long DMV pulls.
_TOKEN_REFRESH_SKEW_SECONDS = 120


class XmlaClientError(Exception):
    pass


@dataclass
class _ColumnBuild:
    # Columns grouped by their owning table plus an id->name index used to
    # resolve relationship foreign keys.
    by_table: Dict[int, List[AasColumn]]
    name_by_id: Dict[int, str]


def _strip_ns(tag: str) -> str:
    # ElementTree qualifies tags as ``{namespace}local``; the rowset namespace
    # varies by engine version, so we match on the local name only.
    return tag.rsplit("}", 1)[-1]


def _parse_xml(response_text: str) -> Element:
    # All untrusted XML is parsed through defusedxml so entity-expansion and
    # external-entity attacks are rejected; malformed or malicious payloads are
    # surfaced as XmlaClientError so callers can degrade gracefully.
    try:
        return DET.fromstring(response_text, forbid_dtd=True)
    except (ParseError, DefusedXmlException) as e:
        raise XmlaClientError(f"Failed to parse XMLA response: {e}") from e


_SQL_PLATFORMS_NEEDING_SCHEMA = (PLATFORM_DATABRICKS, PLATFORM_TRINO)


class XmlaClient:
    def __init__(
        self,
        config: AzureAnalysisServicesConfig,
        report: AzureAnalysisServicesReport,
    ) -> None:
        self.config = config
        self.report = report
        self._token: Optional[AccessToken] = None
        self._credential: Optional[TokenCredential] = None

        self._endpoint = self._resolve_endpoint()
        self._is_powerbi = self._endpoint.is_powerbi
        self._region = self._endpoint.region
        self._server_name = self._endpoint.server_name
        self._scope = self._endpoint.scope
        self._xmla_url = self._endpoint.xmla_url
        self._session = requests.Session()
        # XMLA calls are read-only, so every method is retried: throttling
        # (429), gateway errors and connection resets are transient. Auth
        # failures and 404s are not in the list, so they fail at once.
        self._session.mount(
            constants.HTTPS_PREFIX,
            HTTPAdapter(
                max_retries=Retry(
                    total=constants.HTTP_RETRY_TOTAL,
                    backoff_factor=constants.HTTP_RETRY_BACKOFF_FACTOR,
                    allowed_methods=None,
                    status_forcelist=constants.HTTP_RETRY_STATUS_CODES,
                    # Hand the final error response back so its SOAP fault
                    # is reported rather than a bare retry-exhausted error.
                    raise_on_status=False,
                )
            ),
        )

        if not self.config.verify_ssl:
            self.report.warning(
                title=constants.TITLE_SSL_DISABLED,
                message=constants.MESSAGE_SSL_DISABLED,
            )

    # Endpoint / auth

    @property
    def server_display_name(self) -> str:
        # The logical server/workspace name drives container URNs; fall back to
        # the raw endpoint if the regex somehow did not populate it.
        return self._server_name or self.config.server

    def _resolve_endpoint(self) -> XmlaEndpoint:
        try:
            return parse_endpoint(self.config.server)
        except ValueError as e:
            raise XmlaClientError(str(e)) from e

    def _ensure_allowed_url(self, url: str) -> None:
        # Defence in depth behind the config regex: the bearer token is only
        # ever sent to the configured Power BI host or a host in the Azure AS
        # cloud's own domain, whatever clusterResolve answers.
        if not self._endpoint.is_allowed_url(url):
            raise XmlaClientError(
                f"Refusing to send credentials to a host outside the endpoint's "
                f"Azure domain: {url}"
            )

    def _build_credential(self) -> TokenCredential:
        if self.config.credential is not None:
            # The shared credential always signs in through the public
            # authority, so it cannot serve an endpoint in another cloud.
            if self._endpoint.authority != constants.AUTHORITY_PUBLIC:
                raise XmlaClientError(
                    "credential supports only endpoints that sign in through "
                    f"{constants.AUTHORITY_PUBLIC}; use auth_type for this server"
                )
            try:
                return self.config.credential.get_credential()
            except Exception as e:
                raise XmlaClientError(f"Failed to build Azure credential: {e}") from e
        auth = self.config.auth_type
        if auth == AasAuthType.SERVICE_PRINCIPAL:
            # tenant/client/secret presence is enforced by config validation.
            return ClientSecretCredential(
                authority=self._endpoint.authority,
                tenant_id=self.config.tenant_id or "",
                client_id=self.config.client_id or "",
                client_secret=(
                    self.config.client_secret.get_secret_value()
                    if self.config.client_secret
                    else ""
                ),
            )
        if auth == AasAuthType.USERNAME_PASSWORD:
            return UsernamePasswordCredential(
                authority=self._endpoint.authority,
                client_id=self.config.client_id or "",
                username=self.config.username or "",
                password=(
                    self.config.password.get_secret_value()
                    if self.config.password
                    else ""
                ),
                tenant_id=self.config.tenant_id,
            )
        if auth == AasAuthType.DEVICE_CODE:
            return DeviceCodeCredential(
                authority=self._endpoint.authority,
                client_id=self.config.client_id or "",
                tenant_id=self.config.tenant_id,
            )
        return InteractiveBrowserCredential(
            authority=self._endpoint.authority,
            client_id=self.config.client_id or "",
            tenant_id=self.config.tenant_id,
        )

    def _bearer_token(self) -> str:
        now = time.time()
        if self._token is not None and self._token.expires_on - now > (
            _TOKEN_REFRESH_SKEW_SECONDS
        ):
            return self._token.token
        if self._credential is None:
            self._credential = self._build_credential()
        try:
            self._token = self._credential.get_token(self._scope)
        except Exception as e:
            # azure-identity raises its own exception hierarchy (auth failed,
            # credential unavailable, ...). Route it through XmlaClientError so
            # an expired/rotated secret degrades to a report failure instead of
            # crashing the pipeline with a stack trace.
            raise XmlaClientError(f"Failed to acquire bearer token: {e}") from e
        logger.debug(
            "Acquired bearer token for scope %s (len=%d, expires_on=%s)",
            self._scope,
            len(self._token.token),
            self._token.expires_on,
        )
        return self._token.token

    def _cluster_resolve(self) -> str:
        # Azure AS routes raw SOAP through a per-tenant cluster; the logical
        # region host redirects to the concrete cluster FQDN.
        url = self._endpoint.cluster_resolve_url
        if url is None:
            raise XmlaClientError("clusterResolve only applies to Azure AS endpoints")
        self._ensure_allowed_url(url)
        try:
            resp = self._session.post(
                url,
                json={constants.ASAZURE_SERVER_NAME_KEY: self._server_name},
                headers={
                    constants.HEADER_AUTHORIZATION: constants.BEARER_PREFIX
                    + self._bearer_token(),
                },
                timeout=self.config.request_timeout,
                verify=self.config.verify_ssl,
            )
            resp.raise_for_status()
            payload = resp.json()
        except requests.RequestException as e:
            raise XmlaClientError(f"clusterResolve request failed: {e}") from e
        except ValueError as e:
            raise XmlaClientError(f"clusterResolve returned invalid JSON: {e}") from e
        if not isinstance(payload, dict):
            raise XmlaClientError(
                f"clusterResolve returned a non-object JSON body: {type(payload).__name__}"
            )
        fqdn = payload.get(constants.ASAZURE_CLUSTER_FQDN_KEY)
        if not fqdn:
            raise XmlaClientError(
                f"clusterResolve did not return {constants.ASAZURE_CLUSTER_FQDN_KEY}"
            )
        if not isinstance(fqdn, str) or not constants.HOSTNAME_RE.fullmatch(fqdn):
            raise XmlaClientError(
                f"clusterResolve returned an invalid {constants.ASAZURE_CLUSTER_FQDN_KEY}"
            )
        xmla_url = constants.ASAZURE_XMLA_URL.format(fqdn=fqdn)
        self._ensure_allowed_url(xmla_url)
        return xmla_url

    def _get_xmla_url(self) -> str:
        if self._xmla_url is None:
            self._xmla_url = self._cluster_resolve()
        return self._xmla_url

    # SOAP transport

    def _headers(self, soap_action: str) -> Dict[str, str]:
        headers = {
            constants.HEADER_CONTENT_TYPE: constants.CONTENT_TYPE_XML,
            constants.HEADER_SOAP_ACTION: soap_action,
            constants.HEADER_USER_AGENT: constants.USER_AGENT,
            constants.HEADER_AUTHORIZATION: constants.BEARER_PREFIX
            + self._bearer_token(),
        }
        if not self._is_powerbi:
            headers[constants.HEADER_XMLA_SERVER] = self._server_name or ""
            headers[constants.HEADER_XMLA_NEGOTIATION_FLAGS] = (
                constants.XMLA_NEGOTIATION_FLAGS
            )
        return headers

    def _post_soap(self, soap_action: str, inner_body: str) -> str:
        envelope = constants.SOAP_ENVELOPE_TEMPLATE.format(
            namespace=constants.SOAP_ENVELOPE_NAMESPACE, body=inner_body
        )
        try:
            # Resolving the cluster URL and minting the token both hit the
            # network; keep them inside the try so their failures surface as
            # XmlaClientError alongside the request itself.
            url = self._get_xmla_url()
            self._ensure_allowed_url(url)
            resp = self._session.post(
                url,
                data=envelope.encode("utf-8"),
                headers=self._headers(soap_action),
                timeout=self.config.request_timeout,
                verify=self.config.verify_ssl,
            )
        except requests.RequestException as e:
            raise XmlaClientError(f"XMLA request failed: {e}") from e
        if not resp.ok:
            # Analysis Services returns a SOAP fault with the real reason on
            # HTTP errors too, so surface it rather than just the status line.
            try:
                fault_envelope: Optional[Element] = _parse_xml(resp.text)
            except XmlaClientError:
                fault_envelope = None  # Not XML, e.g. a gateway error page.
            if fault_envelope is not None:
                try:
                    self._raise_on_soap_fault(fault_envelope)
                except XmlaClientError as fault:
                    raise XmlaClientError(
                        f"XMLA request failed with HTTP {resp.status_code}: {fault}"
                    ) from fault
            raise XmlaClientError(
                f"XMLA request failed with HTTP {resp.status_code}: {resp.reason}"
            )
        return resp.text

    @staticmethod
    def _properties_xml(catalog: Optional[str], content: Optional[str] = None) -> str:
        parts: List[str] = []
        if catalog:
            parts.append(
                constants.XML_ELEMENT_TEMPLATE.format(
                    tag=constants.PROPERTY_CATALOG, value=escape(catalog)
                )
            )
        parts.append(
            constants.XML_ELEMENT_TEMPLATE.format(
                tag=constants.PROPERTY_FORMAT, value=constants.FORMAT_TABULAR
            )
        )
        if content:
            parts.append(
                constants.XML_ELEMENT_TEMPLATE.format(
                    tag=constants.PROPERTY_CONTENT, value=content
                )
            )
        return constants.PROPERTY_LIST_TEMPLATE.format(properties="".join(parts))

    # Public API

    def _query_dmv(
        self, dmv: str, catalog: Optional[str] = None
    ) -> List[Dict[str, str]]:
        statement = constants.SELECT_ALL_TEMPLATE.format(dmv=dmv)
        inner = constants.EXECUTE_REQUEST_TEMPLATE.format(
            namespace=constants.XMLA_NAMESPACE,
            statement=escape(statement),
            properties=self._properties_xml(catalog),
        )
        response_text = self._post_soap(constants.SOAP_ACTION_EXECUTE, inner)
        return self._parse_rowset(response_text, dmv=dmv, catalog=catalog)

    def discover_databases(self) -> List[AasCatalog]:
        rows = self._query_dmv(constants.DMV_CATALOGS)
        catalogs: List[AasCatalog] = []
        for row in rows:
            name = row.get(constants.ROW_KEY_CATALOG_NAME) or row.get(
                constants.ROW_KEY_NAME
            )
            if name:
                # Older engines omit DATABASE_ID; there the name is the id.
                database_id = row.get(constants.ROW_KEY_DATABASE_ID) or name
                catalogs.append(AasCatalog(name=name, database_id=database_id))
        return catalogs

    def get_model_definition(self, catalog: AasCatalog) -> Optional[str]:
        inner = constants.DISCOVER_METADATA_REQUEST_TEMPLATE.format(
            namespace=constants.XMLA_NAMESPACE,
            request_type=constants.DISCOVER_XML_METADATA_REQUEST_TYPE,
            database_id_tag=constants.DATABASE_ID_RESTRICTION,
            database_id=escape(catalog.database_id),
            expansion_tag=constants.OBJECT_EXPANSION_RESTRICTION,
            expansion=constants.OBJECT_EXPANSION_EXPAND_FULL,
            properties=self._properties_xml(catalog.name),
        )
        response_text = self._post_soap(constants.SOAP_ACTION_DISCOVER, inner)
        return self._extract_metadata_definition(response_text)

    # Response parsing

    @staticmethod
    def _find_root_element(envelope: Element) -> Optional[Element]:
        # Walk to the ``root`` element holding the rowset regardless of the
        # SOAP/response namespaces, which differ between Execute and Discover.
        for element in envelope.iter():
            if _strip_ns(element.tag) == constants.ELEMENT_ROOT:
                return element
        return None

    @staticmethod
    def _raise_on_soap_fault(envelope: Element) -> None:
        for element in envelope.iter():
            if _strip_ns(element.tag) != constants.ELEMENT_FAULT:
                continue
            fault_strings: List[str] = []
            for child in element.iter():
                if (
                    _strip_ns(child.tag)
                    in (
                        constants.ELEMENT_FAULT_STRING,
                        constants.ELEMENT_FAULT_DESCRIPTION,
                    )
                    and child.text
                ):
                    fault_strings.append(child.text)
                # Analysis Services Discover faults carry the human-readable
                # message as an ``Error@Description`` attribute rather than text.
                description_attr = child.get(constants.ELEMENT_FAULT_DESCRIPTION)
                if description_attr:
                    fault_strings.append(description_attr)
            raise XmlaClientError(
                "XMLA endpoint returned a SOAP fault: "
                + "; ".join(fault_strings or ["unknown fault"])
            )

    @staticmethod
    def _raise_on_inband_error(envelope: Element) -> None:
        # A partial rowset followed by an in-band error (timeout, memory,
        # cancellation) must not pass for complete data: stale-entity removal
        # would soft-delete whatever the truncated result left out.
        if not any(
            _strip_ns(element.tag) == constants.ELEMENT_XMLA_EXCEPTION
            for element in envelope.iter()
        ):
            return
        descriptions = [
            element.get(constants.ELEMENT_FAULT_DESCRIPTION) or ""
            for element in envelope.iter()
            if _strip_ns(element.tag) == constants.ELEMENT_XMLA_ERROR
        ]
        raise XmlaClientError(
            "XMLA endpoint returned an error inside the response: "
            + redact_credentials(
                "; ".join(d for d in descriptions if d) or "unknown error"
            )
        )

    def _parse_rowset(
        self,
        response_text: str,
        dmv: Optional[str] = None,
        catalog: Optional[str] = None,
    ) -> List[Dict[str, str]]:
        # Parse the response once and share the tree between the fault check and
        # the rowset walk.
        envelope = _parse_xml(response_text)
        self._raise_on_soap_fault(envelope)
        self._raise_on_inband_error(envelope)
        root = self._find_root_element(envelope)
        if root is None:
            # A fault-free 200 that carries no rowset (gateway HTML, redirect,
            # empty <return/>) is an endpoint failure, not empty data. Raising it
            # here keeps a rootless model-discovery response from masquerading as a
            # successful zero-model ingestion; callers that can tolerate a missing
            # optional view (_fetch_rows for non-required DMVs) downgrade it to a
            # warning, while required views and discovery propagate it as a failure.
            raise XmlaClientError(
                f"XMLA response contained no rowset (dmv={dmv}, catalog={catalog}): "
                f"{response_text[: constants.ROOTLESS_SNIPPET_LEN]}"
            )
        rows: List[Dict[str, str]] = []
        for element in root:
            if _strip_ns(element.tag) != constants.ELEMENT_ROW:
                continue
            row: Dict[str, str] = {}
            for cell in element:
                row[_strip_ns(cell.tag)] = cell.text or ""
            rows.append(row)
        return rows

    def _extract_metadata_definition(self, response_text: str) -> Optional[str]:
        envelope = _parse_xml(response_text)
        self._raise_on_soap_fault(envelope)
        self._raise_on_inband_error(envelope)
        root = self._find_root_element(envelope)
        if root is None:
            return None
        # DISCOVER_XML_METADATA returns a single row whose METADATA cell holds
        # the serialized TMSL/ASSL definition — either as inline text or, more
        # commonly, as a nested XML element.
        for element in root.iter():
            if _strip_ns(element.tag) in (
                constants.ELEMENT_METADATA,
                constants.ELEMENT_METADATA_ALT,
            ):
                if len(element):
                    return redact_credentials(tostring(element[0], encoding="unicode"))
                return redact_credentials(element.text) if element.text else None
        return None

    # Typed fetch + assembly

    def _fetch_rows(
        self,
        dmv: str,
        model_cls: Type[_RowT],
        catalog: str,
        incomplete_reads: Set[str],
        required: bool = False,
    ) -> List[_RowT]:
        # Every DMV feeds something this run writes: tables, schema fields and
        # metrics, or the foreign keys, lineage and properties written whole on
        # them. Under stateful ingestion a partial read must therefore be a
        # failure, the only report entry that keeps stale removal off. A
        # required DMV is one the model cannot be built without, so a query
        # failure or a dropped row propagates and the catalog is skipped rather
        # than emitted short. An optional one lets the rest of the model emit
        # and is recorded in incomplete_reads, so the mapper leaves out the
        # aspects it feeds instead of rewriting them from partial rows. An
        # empty rowset is not an error: an empty model is legitimate.
        try:
            raw_rows = self._query_dmv(dmv, catalog)
        except XmlaClientError as e:
            if required:
                raise
            self.report.failure(
                title=constants.TITLE_DMV_QUERY_FAILED,
                message=constants.MESSAGE_DMV_QUERY_FAILED,
                context=f"dmv={dmv}, catalog={catalog}",
                exc=e,
            )
            incomplete_reads.add(dmv)
            return []

        parsed: List[_RowT] = []
        for raw in raw_rows:
            try:
                parsed.append(model_cls.model_validate(raw))
            except ValidationError as e:
                self.report.dmv_rows_skipped += 1
                self.report.failure(
                    title=constants.TITLE_MALFORMED_DMV_ROW,
                    message=constants.MESSAGE_MALFORMED_DMV_ROW,
                    context=f"dmv={dmv}, catalog={catalog}",
                    exc=e,
                )
                incomplete_reads.add(dmv)
        if required and dmv in incomplete_reads:
            raise XmlaClientError(
                f"{constants.MESSAGE_REQUIRED_DMV_ROWS_MALFORMED} (dmv={dmv})"
            )
        return parsed

    def _build_columns(self, column_rows: List[AasColumnRow]) -> _ColumnBuild:
        by_table: Dict[int, List[AasColumn]] = {}
        name_by_id: Dict[int, str] = {}
        for col in column_rows:
            if col.column_type == constants.ColumnType.ROW_NUMBER:
                continue
            name = col.resolved_name
            if not name:
                continue
            name_by_id[col.id] = name
            by_table.setdefault(col.table_id, []).append(
                AasColumn(
                    name=name,
                    data_type=col.resolved_data_type,
                    datahub_data_type=tom_data_type_to_datahub(col.resolved_data_type),
                    is_calculated=col.column_type == constants.ColumnType.CALCULATED,
                    # Calculated-table columns carry a DAX reference here
                    # ("Product[ProductName]"), not a source column name.
                    source_column=col.source_column
                    if col.column_type == constants.ColumnType.DATA
                    else None,
                    expression=col.expression,
                    description=col.description,
                    is_hidden=col.is_hidden,
                    display_folder=col.display_folder,
                )
            )
        return _ColumnBuild(by_table=by_table, name_by_id=name_by_id)

    @staticmethod
    def _build_measures(
        measure_rows: List[AasMeasureRow],
    ) -> Dict[int, List[AasMeasure]]:
        by_table: Dict[int, List[AasMeasure]] = {}
        for measure in measure_rows:
            by_table.setdefault(measure.table_id, []).append(
                AasMeasure(
                    name=measure.name,
                    expression=measure.expression,
                    description=measure.description,
                    format_string=measure.format_string,
                    display_folder=measure.display_folder,
                    is_hidden=measure.is_hidden,
                )
            )
        return by_table

    @staticmethod
    def _build_partitions(
        partition_rows: List[AasPartitionRow],
    ) -> Dict[int, List[AasPartition]]:
        by_table: Dict[int, List[AasPartition]] = {}
        for partition in partition_rows:
            by_table.setdefault(partition.table_id, []).append(
                AasPartition(
                    name=partition.name,
                    query_definition=partition.query_definition,
                    partition_type=partition.partition_type,
                    data_source_id=partition.data_source_id,
                )
            )
        return by_table

    def _build_data_sources(self, rows: List[AasDataSourceRow]) -> List[AasDataSource]:
        # Resolve what each connection points at, then drop the connection
        # string. It is not stored on the model and must not be logged: it
        # can hold a secret.
        sources: List[AasDataSource] = []
        for row in rows:
            target = resolve_connection_target(
                row.connection_string, self.config.dsn_to_platform_name
            )
            if target.platform in _SQL_PLATFORMS_NEEDING_SCHEMA and (
                not target.database or not target.schema_name
            ):
                self.report.warning(
                    title=constants.TITLE_DATA_SOURCE_INCOMPLETE,
                    message=constants.MESSAGE_DATA_SOURCE_INCOMPLETE,
                    context=f"data_source={row.name}",
                )
            sources.append(
                AasDataSource(
                    id=row.id,
                    name=row.name,
                    platform=target.platform,
                    server=target.server,
                    database=target.database,
                    schema_name=target.schema_name,
                )
            )
        return sources

    @staticmethod
    def _attach_data_sources(
        tables: List[AasTable], data_sources: List[AasDataSource]
    ) -> None:
        by_id = {source.id: source for source in data_sources}
        for table in tables:
            for partition in table.partitions:
                if partition.data_source_id is not None:
                    partition.data_source = by_id.get(partition.data_source_id)

    @staticmethod
    def _build_tables(
        table_rows: List[AasTableRow],
        columns_by_table: Dict[int, List[AasColumn]],
        measures_by_table: Dict[int, List[AasMeasure]],
        partitions_by_table: Dict[int, List[AasPartition]],
    ) -> List[AasTable]:
        tables: List[AasTable] = []
        for table_row in table_rows:
            partitions = partitions_by_table.get(table_row.id, [])
            is_calculated = any(
                p.partition_type == constants.PartitionType.CALCULATED
                for p in partitions
            )
            tables.append(
                AasTable(
                    name=table_row.name,
                    description=table_row.description,
                    is_hidden=table_row.is_hidden,
                    is_calculated=is_calculated,
                    columns=columns_by_table.get(table_row.id, []),
                    measures=measures_by_table.get(table_row.id, []),
                    partitions=partitions,
                )
            )
        return tables

    def _build_relationships(
        self,
        relationship_rows: List[AasRelationshipRow],
        table_name_by_id: Dict[int, str],
        column_name_by_id: Dict[int, str],
        catalog: str,
    ) -> List[AasRelationship]:
        relationships: List[AasRelationship] = []
        for rel in relationship_rows:
            from_table = table_name_by_id.get(rel.from_table_id)
            to_table = table_name_by_id.get(rel.to_table_id)
            from_column = column_name_by_id.get(rel.from_column_id)
            to_column = column_name_by_id.get(rel.to_column_id)
            if from_table and to_table and from_column and to_column:
                relationships.append(
                    AasRelationship(
                        from_table=from_table,
                        from_column=from_column,
                        to_table=to_table,
                        to_column=to_column,
                        is_active=rel.is_active,
                        from_cardinality=(
                            rel.from_cardinality
                            if rel.from_cardinality is not None
                            else constants.RelationshipEndCardinality.MANY
                        ),
                        to_cardinality=(
                            rel.to_cardinality
                            if rel.to_cardinality is not None
                            else constants.RelationshipEndCardinality.ONE
                        ),
                    )
                )
            else:
                self.report.warning(
                    title=constants.TITLE_UNRESOLVABLE_RELATIONSHIP,
                    message=constants.MESSAGE_UNRESOLVABLE_RELATIONSHIP,
                    context=f"catalog={catalog}, relationship_id={rel.id}",
                )
        return relationships

    def _build_calc_dependencies(
        self, catalog: str, incomplete_reads: Set[str]
    ) -> List[AasCalcDependency]:
        if not self.config.extract_column_level_lineage:
            return []
        rows = self._fetch_rows(
            constants.DMV_CALC_DEPENDENCY,
            AasCalcDependencyRow,
            catalog,
            incomplete_reads,
        )
        dependencies: List[AasCalcDependency] = []
        for row in rows:
            # Only rows with a complete object/reference pair carry a usable
            # edge; incomplete rows (e.g. table-level dependencies) are dropped.
            if not (row.object_type and row.table and row.object_name):
                continue
            if not (
                row.referenced_object_type
                and row.referenced_table
                and row.referenced_object
            ):
                continue
            # Skip AS internal row-number columns on either endpoint; they are not
            # emitted as schema fields, so an edge to them would dangle.
            if row.object_name.startswith(
                constants.ROW_NUMBER_COLUMN_PREFIX
            ) or row.referenced_object.startswith(constants.ROW_NUMBER_COLUMN_PREFIX):
                continue
            dependencies.append(
                AasCalcDependency(
                    object_type=row.object_type,
                    table=row.table,
                    object_name=row.object_name,
                    referenced_object_type=row.referenced_object_type,
                    referenced_table=row.referenced_table,
                    referenced_object=row.referenced_object,
                )
            )
        return dependencies

    def _fetch_model_definition(
        self, catalog: AasCatalog, incomplete_reads: Set[str]
    ) -> Optional[str]:
        if not self.config.extract_model_definition:
            return None
        # A warning, not a failure: no entity depends on the definition, so
        # stale removal is safe. Recording the miss keeps the mapper from
        # clearing the definition stored by an earlier run. Every database has
        # a definition, so an answer without one is a miss as well.
        error: Optional[XmlaClientError] = None
        try:
            definition = self.get_model_definition(catalog)
        except XmlaClientError as e:
            definition, error = None, e
        if definition:
            return definition
        incomplete_reads.add(constants.DISCOVER_XML_METADATA_REQUEST_TYPE)
        self.report.model_definition_failures += 1
        self.report.warning(
            title=constants.TITLE_MODEL_DEFINITION_UNAVAILABLE,
            message=constants.MESSAGE_MODEL_DEFINITION_UNAVAILABLE,
            context=f"catalog={catalog.name}",
            exc=error,
        )
        return None

    def fetch_tabular_model(self, aas_catalog: AasCatalog) -> AasTabularModel:
        catalog = aas_catalog.name
        incomplete_reads: Set[str] = set()
        model_rows = self._fetch_rows(
            constants.DMV_MODEL, AasModelRow, catalog, incomplete_reads
        )
        model_row = model_rows[0] if model_rows else None

        table_rows = self._fetch_rows(
            constants.DMV_TABLES, AasTableRow, catalog, incomplete_reads, required=True
        )
        column_build = self._build_columns(
            self._fetch_rows(
                constants.DMV_COLUMNS,
                AasColumnRow,
                catalog,
                incomplete_reads,
                required=True,
            )
        )
        # Measures become schema fields and metrics, and partitions decide a
        # table's subtype and lineage: losing either would drop emitted metadata.
        measures_by_table = self._build_measures(
            self._fetch_rows(
                constants.DMV_MEASURES,
                AasMeasureRow,
                catalog,
                incomplete_reads,
                required=True,
            )
        )
        partitions_by_table = self._build_partitions(
            self._fetch_rows(
                constants.DMV_PARTITIONS,
                AasPartitionRow,
                catalog,
                incomplete_reads,
                required=True,
            )
        )
        relationship_rows = self._fetch_rows(
            constants.DMV_RELATIONSHIPS, AasRelationshipRow, catalog, incomplete_reads
        )

        table_name_by_id: Dict[int, str] = {t.id: t.name for t in table_rows}
        tables = self._build_tables(
            table_rows, column_build.by_table, measures_by_table, partitions_by_table
        )
        relationships = self._build_relationships(
            relationship_rows, table_name_by_id, column_build.name_by_id, catalog
        )

        roles = (
            [
                AasRole(
                    name=r.name,
                    description=r.description,
                    model_permission=r.model_permission,
                )
                for r in self._fetch_rows(
                    constants.DMV_ROLES, AasRoleRow, catalog, incomplete_reads
                )
            ]
            if self.config.extract_roles
            else []
        )
        data_sources = self._build_data_sources(
            self._fetch_rows(
                constants.DMV_DATA_SOURCES, AasDataSourceRow, catalog, incomplete_reads
            )
        )
        self._attach_data_sources(tables, data_sources)

        return AasTabularModel(
            catalog=catalog,
            name=model_row.name if model_row else catalog,
            description=model_row.description if model_row else None,
            culture=model_row.culture if model_row else None,
            tables=tables,
            relationships=relationships,
            roles=roles,
            data_sources=data_sources,
            calc_dependencies=self._build_calc_dependencies(catalog, incomplete_reads),
            definition=self._fetch_model_definition(aas_catalog, incomplete_reads),
            incomplete_reads=incomplete_reads,
        )

    def test_connection(self) -> None:
        self.discover_databases()

    def close(self) -> None:
        self._session.close()
