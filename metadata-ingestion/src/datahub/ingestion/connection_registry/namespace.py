"""Connection keys: the string a producer claims and a consumer looks up.

A key is ``{datahub platform}://{authority}``: the server, cluster or account, never a
database on it, since a platform instance is the whole server. The authority follows the
OpenLineage naming spec where it defines one, but the scheme is always the DataHub
platform id. Every client must build the same key from whatever it has (a Tableau
hostname, a Looker connection, an OpenLineage namespace, a recipe's ``account_id``),
so all normalization lives here and is pinned by ``namespace_test_vectors.json``.
The Java clients (Spark, the GMS OpenLineage endpoint) use a port of these rules,
li-utils' ``ConnectionKeys``, tested against the same vectors: change both together.
"""

import hashlib
import importlib.resources
import ipaddress
import json
import re
from dataclasses import dataclass
from typing import Callable, Dict, FrozenSet, List, Optional, Tuple

from datahub.emitter.mce_builder import make_data_platform_urn
from datahub.ingestion.connection_registry.address_grammar import (
    ORACLE_THIN_PREFIX,
    SPACE,
    Server,
    UnreadableAddress,
    abs_authority,
    ascii_lower,
    colon_port,
    oracle_thin_authority,
    scheme_authority,
    server_list,
    split_scheme,
    strip_jdbc,
)

CONNECTION_ENTITY_TYPE = "dataPlatformConnection"


@dataclass(frozen=True)
class _PlatformData:
    """Per-platform facts from ``connection_platforms.json``, which the Java normalizer
    reads too. Only the algorithms below are code."""

    normalizer_version: int
    scheme_aliases: Dict[str, str]
    transport_schemes: FrozenSet[str]
    default_ports: Dict[str, int]
    host_only_platforms: FrozenSet[str]
    comma_port_platforms: FrozenSet[str]
    no_key_platforms: FrozenSet[str]
    authority_kinds: Dict[str, str]
    arn_platforms: Tuple[str, ...]


def _load_platform_data() -> _PlatformData:
    raw = json.loads(
        importlib.resources.files(__package__)
        .joinpath("connection_platforms.json")
        .read_text(encoding="utf-8")
    )
    return _PlatformData(
        normalizer_version=int(raw["normalizerVersion"]),
        scheme_aliases={
            str(k): str(v) for k, v in raw["schemeAliases"]["values"].items()
        },
        transport_schemes=frozenset(raw["transportSchemes"]["values"]),
        default_ports={
            str(k): int(v) for k, v in raw["defaultPorts"]["values"].items()
        },
        host_only_platforms=frozenset(raw["hostOnlyPlatforms"]["values"]),
        comma_port_platforms=frozenset(raw["commaPortPlatforms"]["values"]),
        no_key_platforms=frozenset(raw["noKeyPlatforms"]["values"]),
        authority_kinds={
            str(k): str(v) for k, v in raw["authorityKinds"]["values"].items()
        },
        arn_platforms=tuple(raw["arnPlatforms"]["values"]),
    )


_PLATFORMS = _load_platform_data()

# Bumped in connection_platforms.json when a rule changes the key built for some input:
# GMS reports the version it expects in the snapshot, and a mismatched client warns
# instead of missing silently.
NORMALIZER_VERSION = _PLATFORMS.normalizer_version

# Every pattern spells out its characters: Python's \d, \s, IGNORECASE and str.strip()
# take in Unicode digits, spaces and case folds that Java's do not, and the Java normalizer
# must build the same key for every input. How an address is taken apart is
# address_grammar's; what follows is how each platform's key is spelled.
# Any AWS partition (aws, aws-cn, aws-us-gov): the region already tells them apart, so the
# key leaves the partition out.
_ARN = re.compile(
    r"^(?:arn:)?aws(?:-[a-z]+)*:([a-z0-9-]+):([^:]+):([0-9]+)", re.IGNORECASE | re.ASCII
)
# A Glue catalog, like Athena, is one per account and region, so a key needs both. A bare
# account id gets no key: as an alias it would map every region of the account to one
# instance. Athena's endpoint, athena.{region}.amazonaws.com, names only the region; it
# keeps a host key, which every account in the region shares.
_AWS_REGION_ACCOUNT = re.compile(r"^[a-z0-9-]+:[0-9]{12}$")
# {cluster}.{account-unique id}.{region}.redshift[-serverless].amazonaws.com. The key keeps
# the whole endpoint, since the cluster name alone is unique only within an account.
_REDSHIFT_ENDPOINT = re.compile(
    r"^([^.]+)\.[^.]+\.([^.]+)\.redshift(?:-serverless)?\.amazonaws\.com:([0-9]+)$"
)
_SNOWFLAKE_DOMAIN = re.compile(r"\.snowflakecomputing\.(?:com|cn)$")
# Spanner's OpenLineage namespace is {project}:{instance}; no port follows the colon. Both
# follow GCP's id syntax, which also keeps a user:password pair from passing for one.
_SPANNER_AUTHORITY = re.compile(
    r"[a-z][a-z0-9-]{4,28}[a-z0-9]:[a-z](?:[a-z0-9-]{0,62}[a-z0-9])?"
)
# Azure storage account names: 3 to 24 lowercase letters and digits.
_ABS_ACCOUNT = re.compile(r"[a-z0-9]{3,24}")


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


def is_keyed_platform(platform: str) -> bool:
    """Whether a connection on this platform can have a key at all. A platform with
    none (no server in its addresses, such as BigQuery) is never claimed, so a lookup
    for it is not a miss."""
    return _platform_id(platform) not in _PLATFORMS.no_key_platforms


def normalize_namespace(raw: str, platform: Optional[str] = None) -> Optional[str]:
    """Returns ``{platform}://{authority}`` in canonical form, or None."""
    raw = (raw or "").strip(SPACE)
    if not raw:
        return None
    hint = _platform_id(platform) if platform else None

    arn = _ARN.match(raw)
    if arn and ascii_lower(arn.group(1)) in _PLATFORMS.arn_platforms:
        # An ARN gets the same region and account check as glue://region:account.
        authority = f"{ascii_lower(arn.group(2))}:{arn.group(3)}"
        if not _AWS_REGION_ACCOUNT.fullmatch(authority):
            return None
        return f"{ascii_lower(arn.group(1))}://{authority}"

    raw = strip_jdbc(raw)

    if ascii_lower(raw).startswith(ORACLE_THIN_PREFIX):
        resolved_oracle = hint or "oracle"
        authority = oracle_thin_authority(raw[len(ORACLE_THIN_PREFIX) :])
        authority = _normalize_authority(resolved_oracle, authority)
        if not authority or not _is_plain_authority(resolved_oracle, authority):
            return None
        return f"{resolved_oracle}://{authority}"

    try:
        scheme, rest = split_scheme(raw)
    except UnreadableAddress:
        return None
    scheme_platform: Optional[str] = None
    if scheme is not None and scheme not in _PLATFORMS.transport_schemes:
        scheme_platform = _platform_id(scheme)

    resolved = hint or scheme_platform
    if resolved is None or resolved in _PLATFORMS.no_key_platforms:
        return None

    read: Optional[str]
    if _authority_kind(resolved) == "azureStorageAccount":
        # Azure storage writes {container}@{account}; elsewhere @ ends user:password.
        read = abs_authority(rest)
    else:
        try:
            read = scheme_authority(scheme, rest)
        except UnreadableAddress:
            read = None
    if read is None:
        return None
    authority = _normalize_authority(resolved, read)
    if not authority or not _is_plain_authority(resolved, authority):
        return None
    return f"{resolved}://{authority}"


def key_platform(platform: str) -> str:
    """The platform a connection key is built under for this platform name: the
    DataHub platform id, with URL scheme aliases folded."""
    return _platform_id(platform)


def _platform_id(name: str) -> str:
    name = ascii_lower(name.strip(SPACE))
    if name.startswith("urn:li:dataplatform:"):
        name = name[len("urn:li:dataplatform:") :]
    return _PLATFORMS.scheme_aliases.get(name, name)


def _authority_kind(platform: str) -> str:
    return _PLATFORMS.authority_kinds.get(platform, "servers")


def _servers(authority: str) -> Optional[List[Server]]:
    """``authority`` read as a server list, or None when it is not one."""
    servers = server_list(authority)
    if servers is None or any(s.port is not None and s.port > 65535 for s in servers):
        return None
    return servers


def _is_server_list(authority: str) -> bool:
    return _servers(authority) is not None


def _is_plain_authority(platform: str, authority: str) -> bool:
    return _PLAIN_AUTHORITY[_authority_kind(platform)](authority)


def _split_host_port(authority: str) -> Tuple[str, Optional[int]]:
    host, _, port = authority.rpartition(":")
    if host and re.fullmatch("[0-9]{1,5}", port):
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


def _normalize_abs_account(authority: str) -> str:
    # The key is the storage account, the part the abs source leaves out of dataset
    # names. The container is the names' first segment, as a database is for Postgres.
    # abfss, wasbs and https reach one account through the dfs and blob endpoints.
    host = authority.rpartition("@")[2]
    account = host.split(".", 1)[0]
    return account if _ABS_ACCOUNT.fullmatch(account) else ""


def _normalize_snowflake_host(authority: str) -> str:
    host, _ = _split_host_port(authority)
    host = _SNOWFLAKE_DOMAIN.sub("", host)
    host = host.removesuffix(".privatelink")
    return _normalize_snowflake_account(host)


def _normalize_servers(platform: str, authority: str) -> str:
    """The canonical server list, or "" when ``authority`` is not one. A multi-host
    address names one cluster whichever order its hosts are listed in."""
    if platform in _PLATFORMS.comma_port_platforms:
        authority = colon_port(authority)
    servers = _servers(authority)
    if servers is None:
        return ""
    entries = set()
    for server in servers:
        name = server.host
        if server.instance is not None:
            name = f"{name}\\{server.instance}"
        name = _canonical_host(name)
        port = server.port
        if platform in _PLATFORMS.host_only_platforms:
            port = None
        elif port is None:
            port = _PLATFORMS.default_ports.get(platform)
        entries.add(f"{name}:{port}" if port is not None else name)
    return ",".join(sorted(entries))


def _normalize_authority(platform: str, authority: str) -> str:
    authority = ascii_lower(authority.strip(SPACE)).rstrip(".")
    if not authority:
        return ""
    kind = _authority_kind(platform)
    if kind == "awsRegionAccount":
        return authority if _AWS_REGION_ACCOUNT.match(authority) else ""
    if kind == "awsRegionAccountOrServer" and _AWS_REGION_ACCOUNT.fullmatch(authority):
        return authority
    if kind == "azureStorageAccount":
        return _normalize_abs_account(authority)
    if kind == "snowflakeAccount":
        return _normalize_snowflake_host(authority)
    if kind == "gcpProjectInstance":
        return authority if _SPANNER_AUTHORITY.fullmatch(authority) else ""
    return _normalize_servers(platform, authority)


def _canonical_host(host: str) -> str:
    """A fully qualified name's trailing dot dropped, and an IPv6 literal in its RFC 5952
    form, so ``[2001:DB8:0::1]`` and ``[2001:db8::1]`` build one key. An IPv4-mapped
    address keeps its spelling: platforms disagree on how to print it."""
    host = host.rstrip(".")
    if host.startswith("[") and host.endswith("]"):
        try:
            ip = ipaddress.IPv6Address(host[1:-1])
        except ValueError:
            return host
        if ip.ipv4_mapped is None:
            return f"[{ip.compressed}]"
    return host


# Whether a normalized authority is one the kind can name. glue's twelve digits are an
# account, not a port; Spanner's colon separates project and instance. A server list
# is checked as it is read, in _normalize_servers.
_PLAIN_AUTHORITY: Dict[str, Callable[[str], bool]] = {
    "servers": lambda a: True,
    "awsRegionAccount": lambda a: bool(_AWS_REGION_ACCOUNT.fullmatch(a)),
    "awsRegionAccountOrServer": lambda a: (
        bool(_AWS_REGION_ACCOUNT.fullmatch(a)) or _is_server_list(a)
    ),
    "azureStorageAccount": _is_server_list,
    "snowflakeAccount": _is_server_list,
    "gcpProjectInstance": lambda a: bool(_SPANNER_AUTHORITY.fullmatch(a)),
}
_unknown_kinds = set(_PLATFORMS.authority_kinds.values()) - set(_PLAIN_AUTHORITY)
assert not _unknown_kinds, (
    f"connection_platforms.json names unknown kinds {_unknown_kinds}"
)


def redshift_openlineage_namespace(namespace: str) -> Optional[str]:
    """The OpenLineage spelling of a Redshift endpoint key, ``redshift://{cluster}.{region}:{port}``,
    which leaves out the account-unique part of the host. A Redshift producer claims it as an
    alias, so jobs that report OpenLineage namespaces resolve too."""
    scheme, _, authority = namespace.partition("://")
    match = _REDSHIFT_ENDPOINT.match(authority) if scheme == "redshift" else None
    if not match:
        return None
    return f"redshift://{match.group(1)}.{match.group(2)}:{match.group(3)}"
