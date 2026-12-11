"""Connection keys: the string a producer claims and a consumer looks up.

A key is ``{datahub platform}://{authority}``: the server, cluster or account, never a
database on it, since a platform instance is the whole server. The authority follows the
OpenLineage naming spec where it defines one, but the scheme is always the DataHub
platform id. Every client must build the same key from whatever it has (a Tableau
hostname, a Looker connection, an OpenLineage namespace, a recipe's ``account_id``),
so all normalization lives here and is pinned by ``namespace_test_vectors.json``.
"""

import hashlib
import importlib.resources
import ipaddress
import json
import re
from dataclasses import dataclass
from typing import Dict, FrozenSet, Optional, Tuple

from datahub.emitter.mce_builder import make_data_platform_urn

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
    no_key_platforms: FrozenSet[str]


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
        no_key_platforms=frozenset(raw["noKeyPlatforms"]["values"]),
    )


_PLATFORMS = _load_platform_data()

# Bumped in connection_platforms.json when a rule changes the key built for some input:
# GMS reports the version it expects in the snapshot, and a mismatched client warns
# instead of missing silently.
NORMALIZER_VERSION = _PLATFORMS.normalizer_version

# Every pattern spells out its characters: Python's \d, \s, IGNORECASE and str.strip()
# take in Unicode digits, spaces and case folds that Java's do not, and the Java normalizer
# must build the same key for every input.
_GLUE_ARN = re.compile(r"^(?:arn:)?aws:glue:([^:]+):([0-9]+)", re.IGNORECASE | re.ASCII)
# A Glue catalog is one per account and region, so a key needs both. A bare account id gets
# no key: as an alias it would map every region of the account to one instance.
_GLUE_AUTHORITY = re.compile(r"^[a-z0-9-]+:[0-9]{12}$")
# {cluster}.{account-unique id}.{region}.redshift[-serverless].amazonaws.com. The key keeps
# the whole endpoint, since the cluster name alone is unique only within an account.
_REDSHIFT_ENDPOINT = re.compile(
    r"^([^.]+)\.[^.]+\.([^.]+)\.redshift(?:-serverless)?\.amazonaws\.com:([0-9]+)$"
)
_SNOWFLAKE_DOMAIN = re.compile(r"\.snowflakecomputing\.(?:com|cn)$")
# Oracle's thin driver URL, jdbc:oracle:thin:..., has no :// before the address.
ORACLE_THIN_PREFIX = "oracle:thin:"
_ORACLE_THIN_HOST_PORT = re.compile(r"([^:/?#;@]+)(?::([0-9]+))?")
AUTHORITY_END = re.compile(r"[/?#;]")
# Taken off the ends of an address, and allowed around a property name.
_SPACE = " \t\n\r\x0b\x0c"
# Never part of a host: controls, and every Unicode space.
_NOT_HOST = r"\x00-\x20\x7f-\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
# A scheme as RFC 3986 writes one. Anything else before a :// is part of the address, such
# as a password or a query value (host?next=http://...) that holds ://.
_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*")
# A key is only ever a plain host[:port] list: host names (international ones too), IPv4,
# bracketed IPv6, and an MSSQL named instance. Anything else is an address this module did
# not take apart as intended (a driver's key-value host syntax, an unencoded password) and
# could carry credentials, so it gets no key. URL syntax characters are what rule it out.
_HOST_CHARS = rf"[^{_NOT_HOST}@/?#;=()%&,:\[\]\\'\"<>{{}}|^`*+!$~]+"
_HOST = rf"(?:{_HOST_CHARS}(?:\\{_HOST_CHARS})?|\[[0-9a-f:.]+\])"
_PLAIN_AUTHORITY = re.compile(
    rf"{_HOST}(?::[0-9]{{1,5}})?(?:,{_HOST}(?::[0-9]{{1,5}})?)*"
)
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
    rf"(?:^|[?&;,(/#])[{_SPACE}]*(?:user|username|uid|userid|principal|krbprincipal|kerberosprincipal)"
    rf"[{_SPACE}]*=[^?&;,(#@]*@",
    re.IGNORECASE | re.ASCII,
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


def is_keyed_platform(platform: str) -> bool:
    """Whether a connection on this platform can have a key at all. A platform with
    none (no server in its addresses, such as BigQuery) is never claimed, so a lookup
    for it is not a miss."""
    return _platform_id(platform) not in _PLATFORMS.no_key_platforms


def normalize_namespace(raw: str, platform: Optional[str] = None) -> Optional[str]:
    """Returns ``{platform}://{authority}`` in canonical form, or None."""
    raw = (raw or "").strip(_SPACE)
    if not raw:
        return None
    hint = _platform_id(platform) if platform else None

    glue = _GLUE_ARN.match(raw)
    if glue:
        return f"glue://{glue.group(1).lower()}:{glue.group(2)}"

    if raw.lower().startswith("jdbc:"):
        raw = raw[len("jdbc:") :]

    if raw.lower().startswith(ORACLE_THIN_PREFIX):
        resolved_oracle = hint or "oracle"
        authority = oracle_thin_authority(raw[len(ORACLE_THIN_PREFIX) :])
        authority = _normalize_authority(resolved_oracle, authority)
        if not authority or not _is_plain_authority(resolved_oracle, authority):
            return None
        return f"{resolved_oracle}://{authority}"

    try:
        scheme, rest = _split_scheme(raw)
    except UnreadableAddress:
        return None
    scheme_platform: Optional[str] = None
    if scheme is not None and scheme not in _PLATFORMS.transport_schemes:
        scheme_platform = _platform_id(scheme)

    resolved = hint or scheme_platform
    if resolved is None or resolved in _PLATFORMS.no_key_platforms:
        return None

    if resolved == "abs":
        # Azure storage writes {container}@{account}; elsewhere @ ends user:password.
        end = AUTHORITY_END.search(rest)
        authority = rest[: end.start()] if end else rest
        if end and unexplained_at(rest[end.start() :], stripped=False):
            return None
    else:
        try:
            authority = _authority(scheme, rest)
        except UnreadableAddress:
            return None
    authority = _normalize_authority(resolved, authority)
    if not authority or not _is_plain_authority(resolved, authority):
        return None
    return f"{resolved}://{authority}"


class UnreadableAddress(ValueError):
    """An address whose server cannot be read: malformed, or written so that user info
    and host cannot be told apart. Never put the address in the message: it can carry
    credentials."""


def read_authority(raw: str) -> str:
    """The server an address names, as ``host[:port]`` (a host list for a multi-host
    address), with any user info taken off. ``raw`` is a URL, a JDBC URL or a bare
    ``host[:port]``. Every client that reads a server address reads it here, so a
    lookup and a claim build the same key. Raises ``UnreadableAddress``."""
    body = raw.strip(_SPACE)
    if body.lower().startswith("jdbc:"):
        body = body[len("jdbc:") :]
    if body.lower().startswith(ORACLE_THIN_PREFIX):
        authority = oracle_thin_authority(body[len(ORACLE_THIN_PREFIX) :])
        if not authority:
            raise UnreadableAddress("no single host in an Oracle thin address")
        return authority
    scheme, rest = _split_scheme(body)
    return _authority(scheme, rest)


def _split_scheme(text: str) -> Tuple[Optional[str], str]:
    """The scheme, lowercased, and what follows its ``://``; no scheme when the part
    before the first ``://`` is not one. jTDS's ``jtds:sqlserver`` is the one scheme
    with a colon left here: ``jdbc:`` and ``oracle:thin:`` are taken off before."""
    prefix, sep, rest = text.partition("://")
    if not sep:
        return None, text
    if not prefix:
        raise UnreadableAddress("an address with an empty scheme")
    if _SCHEME.fullmatch(prefix) or prefix.lower() == "jtds:sqlserver":
        return prefix.lower(), rest
    return None, text


def _authority(scheme: Optional[str], rest: str) -> str:
    if scheme in SQL_SERVER_SCHEMES:
        return _sql_server_authority(scheme == "jtds:sqlserver", rest)
    cut = userinfo_end(rest)
    after = rest[cut:]
    end = AUTHORITY_END.search(after)
    authority, tail = (
        (after[: end.start()], after[end.start() :]) if end else (after, "")
    )
    if unexplained_at(tail, stripped=cut > 0):
        raise UnreadableAddress("ambiguous user info in an address")
    if "@" in rest:
        # A URL parser ends the server at the first /, ? or # and the user info at the
        # last @ before it; the cut above ends the user info at the last @ before ?, #
        # or ;. Both must name one host. An @ after a / is part of an unencoded
        # password (admin:pa/ss@host) or of the path (host/tenant@archive), and
        # nothing tells them apart, so neither reading is used. Without a scheme, ;
        # starts the properties (host:port;user=me@corp.com), which a URL parser would
        # not know.
        second = _url_hostname(rest if scheme is not None else rest.split(";", 1)[0])
        if second is not None and second != _host_of_authority(authority):
            raise UnreadableAddress("user info and host cannot be told apart")
    return authority


def _url_hostname(rest: str) -> Optional[str]:
    """The host a URL parser reads from the part of a URL after ``//``, lowercased;
    None when there is none, or when the port it would read is not a number. Written
    out rather than taken from a parser so the Java normalizer reads it the same way."""
    netloc = re.split(r"[/?#]", rest, maxsplit=1)[0]
    host = netloc.rpartition("@")[2]
    if host.startswith("["):
        close = host.find("]")
        host, port = (host[1:close], host[close + 1 :]) if close != -1 else ("", "")
        port = port[1:] if port.startswith(":") else port
    else:
        host, _, port = host.partition(":")
    if port and not re.fullmatch("[0-9]+", port):
        # Not a server a driver could reach (etl_user:pa/ss@host reads as host etl_user,
        # port pa), so it is no second reading of the address.
        return None
    return host.lower() or None


def could_name_a_server(text: str) -> bool:
    """Whether ``text`` could name a server under any address grammar a key accepts: a
    host with an optional port, a SQL Server ``host\\instance``, a host list, or an
    IPv6 literal with or without its brackets."""
    return _is_ipv6(text) or _PLAIN_AUTHORITY.fullmatch(text) is not None


def _host_of_authority(authority: str) -> str:
    if authority.startswith("["):
        return authority[1 : authority.find("]")].lower()
    if authority.count(":") > 1:
        return authority.lower()
    return authority.partition(":")[0].lower()


# JDBC URLs whose properties follow the server after a ;, as Microsoft's grammar has it.
SQL_SERVER_SCHEMES = ("sqlserver", "jtds:sqlserver")
# A property name is an identifier; its value may be braced to hold a ;, as in
# password={a;b}, with a } inside the braces written }}.
_PROPERTY_NAME = rf"[{_SPACE}]*[A-Za-z][A-Za-z0-9_.]*[{_SPACE}]*"
_PROPERTY = rf";{_PROPERTY_NAME}=(?:\{{(?:[^}}]|\}}\}})*\}}|[^;{{}}]*)"
_SQL_SERVER_TAIL = re.compile(rf"(?:{_PROPERTY})*;?")
_JTDS_TAIL = re.compile(rf"(?:/[^;/?#@]*)?(?:{_PROPERTY})*;?")
_PROPERTY_PAIR = re.compile(rf";({_PROPERTY_NAME})=(\{{(?:[^}}]|\}}\}})*\}}|[^;{{}}]*)")
_SQL_SERVER_NAME = re.compile(
    r"(?P<host>\[[^\]]*\]|[^:\\\[\]]+)(?:\\(?P<instance>[^:\\]+))?(?::(?P<port>[0-9]+))?"
)


def _sql_server_authority(jtds: bool, rest: str) -> str:
    """The server of a SQL Server JDBC URL, as Microsoft's grammar writes it:
    ``sqlserver://[serverName[\\instanceName][:portNumber]][;property=value]...``,
    and jTDS's ``jtds:sqlserver://server[:port][/database][;property=value]...``.
    Neither has user info, so an @ before the properties is malformed, and anything
    after the server must be ;key=value properties (an @ in a value, as in
    user=me@corp.com or serverSpn=MSSQLSvc/host@REALM, is ordinary).

    The driver connects to the instance and port the properties name when the server
    leaves them out, so ``instanceName`` (jTDS ``instance``), ``portNumber`` and, for an
    empty server, ``serverName`` are folded in, giving the form a named instance is
    claimed by: ``host\\instance:port``."""
    end = re.search("[;/]" if jtds else ";", rest)
    authority, tail = (rest[: end.start()], rest[end.start() :]) if end else (rest, "")
    if re.search(rf"[@?#/{_NOT_HOST}]", authority):
        # The grammar has no user info, query or fragment, and a server name holds
        # none of these.
        raise UnreadableAddress("malformed server in a SQL Server address")
    if not (_JTDS_TAIL if jtds else _SQL_SERVER_TAIL).fullmatch(tail):
        # Such as user:1234;password: the part taken for host and port can be
        # credentials.
        raise UnreadableAddress("malformed properties in a SQL Server address")
    properties = {
        key.strip(_SPACE).lower(): _unbrace(value)
        for key, value in _PROPERTY_PAIR.findall(tail)
    }
    if not authority:
        authority = properties.get("servername") or properties.get("server") or ""
        if not authority:
            raise UnreadableAddress("no server in a SQL Server address")
    instance_property = properties.get("instancename") or properties.get("instance")
    if _is_ipv6(authority):
        authority = f"[{authority}]"
    match = _SQL_SERVER_NAME.fullmatch(authority)
    if not match:
        raise UnreadableAddress("malformed server in a SQL Server address")
    instance = match["instance"] or instance_property
    if instance and match["host"].startswith("["):
        # An IPv6 server with a named instance has no key; dropping the instance would
        # name another server.
        raise UnreadableAddress("named instance on an IPv6 server")
    port = match["port"] or properties.get("portnumber") or properties.get("port")
    authority = (
        match["host"]
        + (f"\\{instance}" if instance else "")
        + (f":{port}" if port else "")
    )
    if re.search(rf"[@?#/{_NOT_HOST};{{}}]", authority):
        raise UnreadableAddress("malformed server in a SQL Server address")
    return authority


def _unbrace(value: str) -> str:
    """A property value as the driver reads it: braces taken off, }} read as }."""
    if value.startswith("{") and value.endswith("}"):
        return value[1:-1].replace("}}", "}")
    return value


def _is_ipv6(text: str) -> bool:
    try:
        ipaddress.IPv6Address(text)
    except ValueError:
        return False
    return True


def _is_plain_authority(platform: str, authority: str) -> bool:
    if platform == "spanner":
        return bool(_SPANNER_AUTHORITY.fullmatch(authority))
    if platform == "glue":
        # {region}:{account id}: the twelve digits are an account, not a port.
        return bool(_GLUE_AUTHORITY.fullmatch(authority))
    if not _PLAIN_AUTHORITY.fullmatch(authority):
        return False
    return all(int(port) <= 65535 for port in _PORT.findall(authority))


def userinfo_end(rest: str) -> int:
    """Where ``user[:password]@`` at the front of an address ends, or 0. The userinfo
    ends at the last ``@`` before any query or parameters, not at the first ``/``:
    passwords written unencoded often contain ``/``, and cutting there would keep part
    of them."""
    head = re.split(r"[?#;]", rest, maxsplit=1)[0]
    return head.rfind("@") + 1


def unexplained_at(tail: str, stripped: bool) -> bool:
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


def oracle_thin_authority(rest: str) -> str:
    """The host and port of an Oracle thin URL body, which has no ``://``:
    ``[user/password]@host:port:SID`` or ``[user/password]@//host[:port]/service``.
    A TNS descriptor (``@(DESCRIPTION=...)``) can list several addresses, so it gets no
    key rather than one picked at random. The driver requires the ``@`` before the host;
    without one ahead of any parameters the body may be just ``user/password``, so it
    gets no key. The userinfo is cut as for any other address."""
    cut = userinfo_end(rest)
    if cut == 0:
        return ""
    rest = rest[cut:].removeprefix("//")
    if rest.startswith("("):
        return ""
    match = _ORACLE_THIN_HOST_PORT.match(rest)
    if not match or unexplained_at(rest[match.end() :], stripped=cut > 1):
        return ""
    host, port = match.groups()
    return f"{host}:{port}" if port else host


def _platform_id(name: str) -> str:
    name = name.strip(_SPACE).lower()
    if name.startswith("urn:li:dataplatform:"):
        name = name[len("urn:li:dataplatform:") :]
    return _PLATFORMS.scheme_aliases.get(name, name)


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


def _normalize_authority(platform: str, authority: str) -> str:
    authority = authority.strip(_SPACE).lower().rstrip(".")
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

    # A multi-host address names one cluster whichever order its hosts are listed in.
    entries = set()
    for entry in authority.split(","):
        host, port = _split_host_port(entry)
        host = _canonical_host(host)
        if platform in _PLATFORMS.host_only_platforms:
            entries.add(host)
            continue
        if port is None:
            port = _PLATFORMS.default_ports.get(platform)
        entries.add(f"{host}:{port}" if port is not None else host)
    return ",".join(sorted(entries))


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


def redshift_openlineage_namespace(namespace: str) -> Optional[str]:
    """The OpenLineage spelling of a Redshift endpoint key, ``redshift://{cluster}.{region}:{port}``,
    which leaves out the account-unique part of the host. A Redshift producer claims it as an
    alias, so jobs that report OpenLineage namespaces resolve too."""
    scheme, _, authority = namespace.partition("://")
    match = _REDSHIFT_ENDPOINT.match(authority) if scheme == "redshift" else None
    if not match:
        return None
    return f"redshift://{match.group(1)}.{match.group(2)}:{match.group(3)}"
