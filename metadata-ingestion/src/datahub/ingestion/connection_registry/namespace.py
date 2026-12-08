"""Connection keys: the string a producer claims and a consumer looks up.

A key is ``{datahub platform}://{authority}``, optionally narrowed by a scope (the first
segment of the dataset names, usually the database). The authority follows the
OpenLineage naming spec where it defines one, but the scheme is always the DataHub
platform id. Every client must build the same key from whatever it has (a Tableau
hostname, a Looker connection, an OpenLineage namespace, a recipe's ``account_id``),
so all normalization lives here and is pinned by ``namespace_test_vectors.json``.
"""

import hashlib
import re
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from datahub.emitter.mce_builder import make_data_platform_urn

# Bump when a rule below changes the key built for some input: GMS reports the version
# it expects in the snapshot, and a mismatched client warns instead of missing silently.
NORMALIZER_VERSION = 1

CONNECTION_ENTITY_TYPE = "dataPlatformConnection"

# OpenLineage and URL schemes that are not DataHub platform ids.
_SCHEME_TO_PLATFORM: Dict[str, str] = {
    "awsathena": "athena",
    "sqlserver": "mssql",
    "postgresql": "postgres",
    "unitycatalog": "databricks",
    "gs": "gcs",
    "s3a": "s3",
    "s3n": "s3",
    "mariadb": "mysql",
    # Same mapping as the Java converter's HdfsPlatform: every Azure storage scheme is abs.
    "abfs": "abs",
    "abfss": "abs",
    "wasb": "abs",
    "wasbs": "abs",
}

# Schemes that say how to reach a host but not what platform it is; the caller's
# platform decides.
_TRANSPORT_SCHEMES = frozenset({"http", "https", "tcp", "jdbc"})

_DEFAULT_PORTS: Dict[str, int] = {
    "postgres": 5432,
    "mysql": 3306,
    "oracle": 1521,
    "mssql": 1433,
    "redshift": 5439,
    "kafka": 9092,
    "hive": 10000,
    "trino": 8080,
    "presto": 8080,
    "clickhouse": 8123,
    "teradata": 1025,
    "vertica": 5433,
    "db2": 50000,
    "cassandra": 9042,
    "milvus": 19530,
    "oceanbase": 2881,
    "hdfs": 8020,
    "fabric-warehouse": 1433,
    "cockroachdb": 26257,
    "timescaledb": 5432,
    "tidb": 4000,
    "starrocks": 9030,
    "doris": 9030,
    "druid": 8082,
    # crate:// is CrateDB's HTTP client scheme; its PostgreSQL wire port comes as postgres.
    "crate": 4200,
}

# Platforms that get no key. BigQuery and Pub/Sub put the project in the dataset name and
# in-memory datasets have no connection, so none of them needs an instance. Box, FileNet
# and SharePoint name the tenant in the path of a shared host: a host-only key would map
# every tenant to one instance.
_NO_KEY_PLATFORMS = frozenset(
    {"bigquery", "pubsub", "inmemory", "box", "filenet", "mssharepoint"}
)

# Platforms keyed by host alone: the port is not part of their identity.
_HOST_ONLY_PLATFORMS = frozenset({"snowflake", "databricks", "athena", "s3", "gcs"})

_GLUE_ARN = re.compile(r"^(?:arn:)?aws:glue:([^:]+):(\d+)", re.IGNORECASE)
# A Glue catalog is one per account and region, so a key needs both. A bare account id gets
# no key: as an alias it would map every region of the account to one instance.
_GLUE_AUTHORITY = re.compile(r"^[a-z0-9-]+:\d{12}$")
_REDSHIFT_ENDPOINT = re.compile(
    r"^([^.]+)\.[^.]+\.([^.]+)\.redshift(?:-serverless)?\.amazonaws\.com$"
)
_SNOWFLAKE_DOMAIN = re.compile(r"\.snowflakecomputing\.(?:com|cn)$")
# Oracle's thin driver URL, jdbc:oracle:thin:..., has no :// before the address.
_ORACLE_THIN_PREFIX = "oracle:thin:"
_ORACLE_THIN_HOST_PORT = re.compile(r"([^:/?#;@]+)(?::(\d+))?")


@dataclass(frozen=True)
class ConnectionKey:
    """A normalized connection key, optionally scoped to one database."""

    platform: str
    namespace: str
    scope: Optional[str] = None

    @property
    def id(self) -> str:
        """The connection entity id, and the snapshot key: lowercase hex SHA-256 of
        ``platform|namespace`` plus ``|scope`` when scoped. GMS computes the same value
        in ``DataPlatformConnectionClaimValidator.connectionId``."""
        raw = f"{self.platform}|{self.namespace}"
        if self.scope is not None:
            raw = f"{raw}|{self.scope}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @property
    def urn(self) -> str:
        return f"urn:li:{CONNECTION_ENTITY_TYPE}:{self.id}"

    @property
    def platform_urn(self) -> str:
        return make_data_platform_urn(self.platform)

    def scoped(self, scope: Optional[str]) -> "ConnectionKey":
        return ConnectionKey(self.platform, self.namespace, normalize_scope(scope))

    def unscoped(self) -> "ConnectionKey":
        return ConnectionKey(self.platform, self.namespace, None)


def normalize_scope(scope: Optional[str]) -> Optional[str]:
    """Scopes compare case-insensitively: consumers often see a database name in a
    different case than the producer emits it, and a missed key costs more than the
    rare database pair that differs only by case."""
    if scope is None:
        return None
    scope = scope.strip().strip('"`[]').lower()
    return scope or None


def make_connection_key(
    raw: str, platform: Optional[str] = None, scope: Optional[str] = None
) -> Optional[ConnectionKey]:
    """Builds the key for a connection, or None when there is nothing to key on.

    ``raw`` is what the client has: an OpenLineage namespace (``snowflake://acme``,
    ``arn:aws:glue:us-east-1:123456789012``), a URL, or a bare host or host:port.
    ``platform`` is the DataHub platform when the caller knows it; a bare host needs it.
    """
    namespace = normalize_namespace(raw, platform)
    if namespace is None:
        return None
    key_platform = namespace.split("://", 1)[0]
    return ConnectionKey(key_platform, namespace, normalize_scope(scope))


def normalize_namespace(raw: str, platform: Optional[str] = None) -> Optional[str]:
    """Returns ``{platform}://{authority}`` in canonical form, or None."""
    raw = (raw or "").strip()
    if not raw:
        return None
    hint = _platform_id(platform) if platform else None

    glue = _GLUE_ARN.match(raw)
    if glue:
        return f"glue://{glue.group(1).lower()}:{glue.group(2)}"

    if raw.lower().startswith("jdbc:"):
        raw = raw[len("jdbc:") :]

    if raw.lower().startswith(_ORACLE_THIN_PREFIX):
        resolved_oracle = hint or "oracle"
        authority = _oracle_thin_authority(raw[len(_ORACLE_THIN_PREFIX) :])
        authority = _normalize_authority(resolved_oracle, authority)
        return f"{resolved_oracle}://{authority}" if authority else None

    scheme_platform: Optional[str] = None
    rest = raw
    if "://" in raw:
        scheme, rest = raw.split("://", 1)
        scheme = scheme.lower()
        if scheme not in _TRANSPORT_SCHEMES:
            scheme_platform = _platform_id(scheme)

    resolved = hint or scheme_platform
    if resolved is None or resolved in _NO_KEY_PLATFORMS:
        return None

    if resolved != "abs":
        # Azure storage writes {container}@{account}; elsewhere @ ends user:password.
        rest = _strip_userinfo(rest)
    authority = re.split(r"[/?#;]", rest, maxsplit=1)[0]
    authority = _normalize_authority(resolved, authority)
    if not authority:
        return None
    return f"{resolved}://{authority}"


def _strip_userinfo(rest: str) -> str:
    """Drops ``user[:password]@`` from the front of an address. The userinfo ends at the
    last ``@`` before any query or parameters, not at the first ``/``: passwords written
    unencoded often contain ``/``, and cutting there would keep part of them."""
    head = re.split(r"[?#;]", rest, maxsplit=1)[0]
    return rest[head.rfind("@") + 1 :]


def _oracle_thin_authority(rest: str) -> str:
    """The host and port of an Oracle thin URL body, which has no ``://``:
    ``[user/password]@host:port:SID`` or ``[user/password]@//host[:port]/service``.
    A TNS descriptor (``@(DESCRIPTION=...)``) can list several addresses, so it gets no
    key rather than one picked at random."""
    rest = _strip_userinfo(rest).removeprefix("//")
    if rest.startswith("("):
        return ""
    match = _ORACLE_THIN_HOST_PORT.match(rest)
    if not match:
        return ""
    host, port = match.groups()
    return f"{host}:{port}" if port else host


def _platform_id(name: str) -> str:
    name = name.strip().lower()
    if name.startswith("urn:li:dataplatform:"):
        name = name[len("urn:li:dataplatform:") :]
    return _SCHEME_TO_PLATFORM.get(name, name)


def _split_host_port(authority: str) -> Tuple[str, Optional[int]]:
    host, _, port = authority.rpartition(":")
    if host and port.isdigit():
        return host, int(port)
    return authority, None


_SNOWFLAKE_CLOUDS = ("aws", "gcp", "azure")


def _normalize_snowflake_account(account: str) -> str:
    """Canonical Snowflake account identifier, per Snowflake's own addressing rules.

    A dotted identifier is the account locator form,
    ``{locator}[.{compliance}].{region}[.{cloud}]``
    (https://docs.snowflake.com/en/user-guide/admin-account-identifier). Snowflake
    omits the cloud for AWS and omits region and cloud for AWS us-west-2, so
    ``xy12345.us-east-1`` becomes ``xy12345.us-east-1.aws`` (the OpenLineage spelling)
    and ``xy12345.us-west-2.aws`` becomes ``xy12345``. A repeated region and cloud,
    which Snowflake tolerates, is dropped; no other segment is.

    An undotted identifier is a bare us-west-2 locator or ``{org}-{account}``. URLs
    spell underscores in account names as hyphens, so ``ACME_PROD`` matches
    ``acme-prod``. SQL writes the same account as ``{org}.{account}``: two segments
    whose second has no hyphen, which no locator form has, since every region id has one.
    """
    locator, *rest = account.split(".")
    if not rest:
        return account.replace("_", "-")
    if len(rest) == 1 and "-" not in rest[0]:
        return f"{locator}-{rest[0]}".replace("_", "-")
    while len(rest) >= 4 and rest[-2:] == rest[-4:-2]:
        rest = rest[:-2]
    if rest[-1] not in _SNOWFLAKE_CLOUDS:
        rest.append("aws")
    if rest == ["us-west-2", "aws"]:
        return locator
    return ".".join([locator, *rest])


def _normalize_authority(platform: str, authority: str) -> str:
    authority = authority.strip().lower().rstrip(".")
    if not authority:
        return ""

    if platform == "abs":
        # The key is the storage account, the part the abs source leaves out of dataset
        # names. The container is the names' first segment, so it is the scope, as a
        # database is for Postgres. abfss, wasbs and https reach one account through
        # the dfs and blob endpoints.
        host = authority.rpartition("@")[2]
        return host.split(".", 1)[0]

    if platform == "snowflake":
        host, _ = _split_host_port(authority)
        host = _SNOWFLAKE_DOMAIN.sub("", host)
        host = host.removesuffix(".privatelink")
        return _normalize_snowflake_account(host)

    if platform == "glue":
        return authority if _GLUE_AUTHORITY.match(authority) else ""

    host, port = _split_host_port(authority)

    if platform == "redshift":
        match = _REDSHIFT_ENDPOINT.match(host)
        if match:
            host = f"{match.group(1)}.{match.group(2)}"

    if platform in _HOST_ONLY_PLATFORMS:
        return host

    if port is None:
        port = _DEFAULT_PORTS.get(platform)
    return f"{host}:{port}" if port is not None else host
