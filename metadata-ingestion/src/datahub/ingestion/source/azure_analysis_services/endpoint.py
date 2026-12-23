from dataclasses import dataclass
from typing import FrozenSet, Optional
from urllib.parse import quote, unquote, urlsplit

from datahub.ingestion.source.azure_analysis_services import constants

_HTTPS_SCHEME = "https"


@dataclass(frozen=True)
class XmlaEndpoint:
    # The one parsed form of the ``server`` config value. Config validation and
    # the XMLA client both read it, so they can never disagree on what a
    # server string means or which hosts may receive the bearer token.
    is_powerbi: bool
    # The Azure AS logical server, or the decoded Power BI workspace name. It
    # names containers and, in Power BI-aligned mode, URN prefixes.
    server_name: str
    scope: str
    authority: str
    # Hosts allowed to receive the bearer token: an exact Power BI host, or
    # any host under the Azure AS cloud suffix (clusterResolve returns one).
    allowed_hosts: FrozenSet[str]
    allowed_host_suffix: Optional[str] = None
    region: Optional[str] = None
    cluster_resolve_url: Optional[str] = None
    # Known up front for Power BI; Azure AS learns it from clusterResolve.
    xmla_url: Optional[str] = None

    def is_allowed_url(self, url: str) -> bool:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower()
        if (
            parts.scheme != _HTTPS_SCHEME
            or parts.port is not None
            or parts.username is not None
            or parts.password is not None
            or not constants.HOSTNAME_RE.fullmatch(host)
        ):
            return False
        if host in self.allowed_hosts:
            return True
        return bool(
            self.allowed_host_suffix and host.endswith(f".{self.allowed_host_suffix}")
        )


def normalize_server(server: str) -> str:
    # Recipes copy the endpoint from the portal, often with padding or a
    # trailing slash; neither changes which server is meant.
    server = server.strip().rstrip("/")
    scheme, sep, rest = server.partition("://")
    return f"{scheme.lower()}{sep}{rest}"


def parse_endpoint(server: str) -> XmlaEndpoint:
    server = normalize_server(server)
    asazure = constants.ASAZURE_ENDPOINT_RE.fullmatch(server)
    if asazure:
        region = asazure.group("region").lower()
        suffix = asazure.group("suffix").lower()
        return XmlaEndpoint(
            is_powerbi=False,
            server_name=asazure.group("server"),
            scope=constants.ASAZURE_DEFAULT_SCOPE.format(region=region, suffix=suffix),
            authority=constants.ASAZURE_CLOUDS[suffix],
            allowed_hosts=frozenset({f"{region}.{suffix}"}),
            allowed_host_suffix=suffix,
            region=region,
            cluster_resolve_url=constants.ASAZURE_CLUSTER_RESOLVE_URL.format(
                region=region, suffix=suffix
            ),
        )

    powerbi = constants.POWERBI_ENDPOINT_RE.fullmatch(server)
    if powerbi:
        host = powerbi.group("host").lower()
        cloud = constants.POWERBI_CLOUDS[host]
        # The portal shows the workspace name unencoded, but a pasted URL can
        # carry %20; decode so container and Power BI-aligned URNs use the
        # name the Power BI connector uses, and re-encode only on the wire.
        workspace = unquote(powerbi.group("workspace"))
        return XmlaEndpoint(
            is_powerbi=True,
            server_name=workspace,
            scope=cloud.scope,
            authority=cloud.authority,
            allowed_hosts=frozenset({host}),
            xmla_url=constants.POWERBI_XMLA_URL.format(
                host=host,
                tenant=powerbi.group("tenant"),
                workspace=quote(workspace, safe=""),
            ),
        )

    raise ValueError(f"{constants.SERVER_FORMAT_HINT}; got: {server}")
