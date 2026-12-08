"""Connection keys: the string a producer claims and a consumer looks up.

A key is ``{datahub platform}://{authority}``: the server, cluster or account, never a
database on it, since a platform instance is the whole server. The authority follows the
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
_AUTHORITY_END = re.compile(r"[/?#;]")
# A key is only ever a plain host[:port] list: host names (international ones too), IPv4,
# bracketed IPv6, and an MSSQL named instance. Anything else is an address this module did
# not take apart as intended (a driver's key-value host syntax, an unencoded password) and
# could carry credentials, so it gets no key. URL syntax characters are what rule it out.
_HOST_CHARS = r"[^\s@/?#;=()%&,:\[\]\\'\"<>{}|^`*+!$~]+"
_HOST = rf"(?:{_HOST_CHARS}(?:\\{_HOST_CHARS})?|\[[0-9a-f:.]+\])"
_PLAIN_AUTHORITY = re.compile(rf"{_HOST}(?::[0-9]+)?(?:,{_HOST}(?::[0-9]+)?)*")
# Spanner's OpenLineage namespace is {project}:{instance}; no port follows the colon. Both
# follow GCP's id syntax, which also keeps a user:password pair from passing for one.
_SPANNER_AUTHORITY = re.compile(
    r"[a-z][a-z0-9-]{4,28}[a-z0-9]:[a-z](?:[a-z0-9-]{0,62}[a-z0-9])?"
)
_PORT = re.compile(r":([0-9]+)(?=,|$)")
# Azure storage account names: 3 to 24 lowercase letters and digits.
_ABS_ACCOUNT = re.compile(r"[a-z0-9]{3,24}")
# A parameter whose value legitimately holds an @: a user name that is an email address,
# or a Kerberos principal (principal=hive/_HOST@REALM). Only these keys explain an @ after
# the host; any other could be an unencoded password that happens to hold "=".
_PARAM_VALUE_AT = re.compile(
    r"(?:^|[?&;,(/#])\s*(?:user|username|uid|userid|principal|krbprincipal|kerberosprincipal)"
    r"\s*=[^?&;,(#@]*@",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ConnectionKey:
    """A normalized connection key: one server, cluster or account. It names a whole
    platform instance, so every database on the server shares it; dataset names
    already tell those databases apart."""

    platform: str
    namespace: str

    @property
    def id(self) -> str:
        """The connection entity id, and the snapshot key: lowercase hex SHA-256 of
        ``platform|namespace``. GMS computes the same value in
        ``DataPlatformConnectionClaimValidator``."""
        raw = f"{self.platform}|{self.namespace}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @property
    def urn(self) -> str:
        return f"urn:li:{CONNECTION_ENTITY_TYPE}:{self.id}"

    @property
    def platform_urn(self) -> str:
        return make_data_platform_urn(self.platform)


def make_connection_key(
    raw: str, platform: Optional[str] = None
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
    return ConnectionKey(key_platform, namespace)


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
        if not authority or not _is_plain_authority(resolved_oracle, authority):
            return None
        return f"{resolved_oracle}://{authority}"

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

    stripped = False
    if resolved != "abs":
        # Azure storage writes {container}@{account}; elsewhere @ ends user:password.
        cut = _userinfo_end(rest)
        stripped = cut > 0
        rest = rest[cut:]
    end = _AUTHORITY_END.search(rest)
    authority = rest[: end.start()] if end else rest
    if end and _unexplained_at(rest[end.start() :], stripped):
        return None
    authority = _normalize_authority(resolved, authority)
    if not authority or not _is_plain_authority(resolved, authority):
        return None
    return f"{resolved}://{authority}"


def _is_plain_authority(platform: str, authority: str) -> bool:
    if platform == "spanner":
        return bool(_SPANNER_AUTHORITY.fullmatch(authority))
    if platform == "glue":
        # {region}:{account id}: the twelve digits are an account, not a port.
        return bool(_GLUE_AUTHORITY.fullmatch(authority))
    if not _PLAIN_AUTHORITY.fullmatch(authority):
        return False
    return all(int(port) <= 65535 for port in _PORT.findall(authority))


def _userinfo_end(rest: str) -> int:
    """Where ``user[:password]@`` at the front of an address ends, or 0. The userinfo
    ends at the last ``@`` before any query or parameters, not at the first ``/``:
    passwords written unencoded often contain ``/``, and cutting there would keep part
    of them."""
    head = re.split(r"[?#;]", rest, maxsplit=1)[0]
    return head.rfind("@") + 1


def _unexplained_at(tail: str, stripped: bool) -> bool:
    """Whether an ``@`` after the authority means the address was cut in the wrong place,
    as with a password holding ``@`` and then ``?``, ``#`` or ``;`` unencoded. The part
    taken for the host would then be a piece of the password, so the address gets no
    key. Without userinfo, an ``@`` in a parameter value (``user=me@corp.com``) is
    expected; after userinfo, any further ``@`` is ambiguous. So is one in a query that
    starts right after the host, where ``user:1234?k=v@host`` would otherwise pass for a
    host and port; JDBC properties (``;user=me@corp.com``) and queries after a path keep
    their ``@``."""
    if "@" not in tail:
        return False
    if stripped or tail[0] in "?#":
        return True
    return tail.count("@") != len(_PARAM_VALUE_AT.findall(tail))


def _oracle_thin_authority(rest: str) -> str:
    """The host and port of an Oracle thin URL body, which has no ``://``:
    ``[user/password]@host:port:SID`` or ``[user/password]@//host[:port]/service``.
    A TNS descriptor (``@(DESCRIPTION=...)``) can list several addresses, so it gets no
    key rather than one picked at random. The driver requires the ``@`` before the host;
    without one ahead of any parameters the body may be just ``user/password``, so it
    gets no key. The userinfo is cut as for any other address."""
    cut = _userinfo_end(rest)
    if cut == 0:
        return ""
    rest = rest[cut:].removeprefix("//")
    if rest.startswith("("):
        return ""
    match = _ORACLE_THIN_HOST_PORT.match(rest)
    if not match or _unexplained_at(rest[match.end() :], stripped=cut > 1):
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
        # names. The container is the names' first segment, as a database is for
        # Postgres. abfss, wasbs and https reach one account through the dfs and blob
        # endpoints.
        host = authority.rpartition("@")[2]
        account = host.split(".", 1)[0]
        return account if _ABS_ACCOUNT.fullmatch(account) else ""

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
