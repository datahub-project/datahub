"""Recognising Microsoft Fabric SQL analytics endpoint hosts in M-Query
connection arguments and Fabric ``connectionString`` properties."""

import re
from typing import Any, Optional

# Standard host suffix of Fabric SQL analytics endpoints (lakehouse, warehouse).
FABRIC_SQL_ENDPOINT_HOST_SUFFIX = ".datawarehouse.fabric.microsoft.com"
# Regional and environment-prefixed endpoints put the environment in front of
# the label: ``<host>.<env>-datawarehouse.fabric.microsoft.com``.
_FABRIC_SQL_ENDPOINT_HOST_RE = re.compile(
    r"[a-z0-9_-]+(?:\.[a-z0-9_-]+)*\.(?:[a-z0-9-]+-)?datawarehouse\.fabric\.microsoft\.com"
)
# ADO.NET / ODBC keys that name the server in a key=value connection string.
_CONNECTION_STRING_SERVER_KEYS = frozenset(
    {"server", "data source", "addr", "address", "network address"}
)
_TCP_PREFIX = "tcp:"


def fabric_sql_endpoint_host(server: Optional[str]) -> Optional[str]:
    """The lowercased endpoint host when `server` names a Fabric SQL
    analytics endpoint, in any form a connection takes (bare host,
    ``tcp:<host>,1433``, ``<host>:1433``); None otherwise, including for an
    unresolved server parameter (None / empty), so such a query falls
    through to the generic MSSQL handling unannounced."""
    host = endpoint_host_from_connection_string(server)
    if host is None:
        return None
    host = host.lower()
    return host if _FABRIC_SQL_ENDPOINT_HOST_RE.fullmatch(host) else None


def is_fabric_sql_endpoint_host(server: Optional[str]) -> bool:
    return fabric_sql_endpoint_host(server) is not None


def endpoint_host_from_connection_string(raw: Any) -> Optional[str]:
    """The host of a Fabric ``connectionString`` property, which is either a
    bare host or an ADO.NET / ODBC ``Server=tcp:<host>,1433;...`` string."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    host = raw.strip()
    if "=" in host:
        server: Optional[str] = None
        for part in host.split(";"):
            key, sep, value = part.partition("=")
            if sep and key.strip().lower() in _CONNECTION_STRING_SERVER_KEYS:
                server = value.strip()
                break
        if not server:
            return None
        host = server
    if host.lower().startswith(_TCP_PREFIX):
        host = host[len(_TCP_PREFIX) :]
    host = host.split(",", 1)[0].split(":", 1)[0].strip()
    return host or None
