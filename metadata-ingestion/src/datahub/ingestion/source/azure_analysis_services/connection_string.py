import re
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Pattern, Tuple

from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.common.m_query.odbc import (
    normalize_dsn_key,
    normalize_platform_name,
)

# DataHub platform names a provider data source can resolve to.
PLATFORM_DATABRICKS = "databricks"
PLATFORM_TRINO = "trino"
PLATFORM_SNOWFLAKE = "snowflake"
PLATFORM_MSSQL = "mssql"
PLATFORM_ORACLE = "oracle"
PLATFORM_POSTGRES = "postgres"
PLATFORM_MYSQL = "mysql"
PLATFORM_REDSHIFT = "redshift"

_KEY_PROVIDER = "provider"
_KEY_DRIVER = "driver"
_KEY_DSN = "dsn"
_KEY_HTTP_PATH = "httppath"
_KEY_CATALOG = "catalog"
_KEY_INITIAL_CATALOG = "initial catalog"
_KEY_DATABASE = "database"
_KEY_DB = "db"
_KEY_SCHEMA = "schema"
_SERVER_KEYS = ("host", "server", "data source", "address", "addr")

# Detection runs in order and needs a product signal (provider, driver, host
# or DSN name). Catalog plus Schema alone is not one: Trino, Starburst and
# Databricks ODBC strings all have that shape.
_PLATFORM_SIGNALS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    (PLATFORM_DATABRICKS, ("databricks", "simba spark")),
    (PLATFORM_TRINO, ("trino", "starburst")),
    (PLATFORM_SNOWFLAKE, ("snowflake",)),
    (PLATFORM_REDSHIFT, ("redshift",)),
    (
        PLATFORM_MSSQL,
        (
            "sqlncli",
            "msoledbsql",
            "sqloledb",
            "sql server",
            ".database.windows.net",
            ".sql.azuresynapse.net",
        ),
    ),
    (PLATFORM_ORACLE, ("oraoledb", "msdaora", "oracle")),
    (PLATFORM_POSTGRES, ("postgres", "npgsql")),
    (PLATFORM_MYSQL, ("mysql",)),
)


@dataclass(frozen=True)
class ConnectionTarget:
    platform: Optional[str]
    server: Optional[str]
    database: Optional[str]
    schema_name: Optional[str]


def connection_pairs(connection_string: str) -> Dict[str, str]:
    # ODBC/OLE DB pairs split on ';', except inside braces or quotes, where a
    # secret value may itself contain a semicolon.
    pairs: Dict[str, str] = {}
    current: List[str] = []
    depth = 0
    quote: Optional[str] = None
    for char in connection_string:
        if quote:
            current.append(char)
            if char == quote:
                quote = None
            continue
        # A quote only delimits a whole value (right after '='); one inside a
        # value, as in Password=ab'c, is a literal character.
        if char in ("'", '"') and "".join(current).rstrip().endswith("="):
            quote = char
            current.append(char)
            continue
        if char == "{":
            depth += 1
            current.append(char)
            continue
        if char == "}" and depth:
            depth -= 1
            current.append(char)
            continue
        if char == ";" and depth == 0:
            _store_connection_pair(pairs, "".join(current))
            current = []
            continue
        current.append(char)
    _store_connection_pair(pairs, "".join(current))
    return pairs


def _store_connection_pair(pairs: Dict[str, str], item: str) -> None:
    item = item.strip()
    if "=" not in item:
        return
    key, value = item.split("=", 1)
    key = key.strip().lower()
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        value = value[1:-1]
    if value.startswith("{") and value.endswith("}"):
        value = value[1:-1]
    if key and value:
        pairs[key] = value


def _detect_platform(
    pairs: Mapping[str, str], dsn_to_platform_name: Mapping[str, str]
) -> Optional[str]:
    dsn = pairs.get(_KEY_DSN)
    if dsn:
        # The recipe's dsn_to_platform_name is an explicit statement about the
        # source, so it beats any guess from driver or host names. Values are
        # normalised like Power BI's ("SQL Server" -> mssql).
        wanted = normalize_dsn_key(dsn)
        for key, platform in dsn_to_platform_name.items():
            if normalize_dsn_key(key) == wanted:
                normalized, _ = normalize_platform_name(platform)
                return normalized or platform.lower()
    server = next((pairs[key] for key in _SERVER_KEYS if key in pairs), "")
    haystack = " ".join(
        value.lower()
        for value in (
            pairs.get(_KEY_PROVIDER, ""),
            pairs.get(_KEY_DRIVER, ""),
            pairs.get(_KEY_DSN, ""),
            server,
        )
    )
    for platform, signals in _PLATFORM_SIGNALS:
        if any(signal in haystack for signal in signals):
            return platform
    if _KEY_HTTP_PATH in pairs:
        # HTTPPath is the Databricks/Spark ODBC driver's warehouse route.
        return PLATFORM_DATABRICKS
    return None


def resolve_connection_target(
    connection_string: Optional[str],
    dsn_to_platform_name: Mapping[str, str],
) -> ConnectionTarget:
    if not connection_string:
        return ConnectionTarget(None, None, None, None)
    pairs = connection_pairs(connection_string)
    platform = _detect_platform(pairs, dsn_to_platform_name)
    # The DSN stands in for the server: the shared resolver already keys
    # server_to_platform_instance by DSN for Power BI ODBC sources.
    server = next(
        (pairs[key] for key in _SERVER_KEYS if key in pairs), pairs.get(_KEY_DSN)
    )
    database: Optional[str]
    schema_name: Optional[str] = pairs.get(_KEY_SCHEMA)
    if platform in (PLATFORM_DATABRICKS, PLATFORM_TRINO):
        database = pairs.get(_KEY_CATALOG)
        if schema_name is None and platform == PLATFORM_DATABRICKS:
            # Some Databricks drivers spell the schema "Database".
            schema_name = pairs.get(_KEY_DATABASE)
    else:
        database = (
            pairs.get(_KEY_INITIAL_CATALOG)
            or pairs.get(_KEY_DATABASE)
            or pairs.get(_KEY_DB)
        )
    return ConnectionTarget(
        platform=platform, server=server, database=database, schema_name=schema_name
    )


# Credential redaction

# Connection-string keys whose value is a credential. A key also matches with
# any prefix (Databricks ``Auth_AccessToken``, ``ProxyPwd``): redacting a
# harmless value is cheap, leaking a secret is not.
_SECRET_CONNECTION_KEYS = (
    "password",
    "pwd",
    "accountkey",
    "sharedaccesskey",
    "sharedaccesssignature",
    "sig",
    "clientsecret",
    "client secret",
    "secret",
    "token",
    "accesstoken",
    "sastoken",
    "apikey",
    "api key",
    "api_key",
    "api-key",
    "authorization",
)
_CONNECTION_SECRET_KEY_RE: Pattern[str] = re.compile(
    r"(?<![A-Za-z0-9_])[A-Za-z0-9_]*?(?:"
    + "|".join(re.escape(key) for key in _SECRET_CONNECTION_KEYS)
    + r")\s*=\s*",
    re.IGNORECASE,
)
# JSON (TMSL) properties whose string value is a credential, e.g. a data
# source credential's ``"Password"`` or ``"Key"``.
_JSON_SECRET_PROPERTY_RE: Pattern[str] = re.compile(
    r'("(?:key|pwd|sig|[A-Za-z0-9_-]*(?:password|secret|token|accountkey|'
    r'accesskey|apikey|api_key|api-key|authorization|signature))"\s*:\s*)"(?:[^"\\]|\\.)*"',
    re.IGNORECASE,
)
# ASSL elements that hold a credential, e.g. ImpersonationInfo/Password.
_XML_SECRET_ELEMENT_RE: Pattern[str] = re.compile(
    r"(<(?:[\w-]+:)?(?P<tag>Password|Pwd|AccountKey|ClientSecret|Secret)"
    r"(?:\s[^>]*)?>)[^<]*(</(?:[\w-]+:)?(?P=tag)>)",
    re.IGNORECASE,
)
_XML_ENTITY_RE: Pattern[str] = re.compile(r"&(?:[A-Za-z]+|#\d+|#x[0-9A-Fa-f]+);")
# Quoted-value delimiters, longest first: a JSON-escaped or XML-escaped quote
# is how a quoted value looks once the definition is serialized.
_VALUE_QUOTES = ('\\"', "&quot;", "&apos;", '"', "'")
# Double-quote forms, longest first: XML-escaped, JSON-escaped and raw.
_DOUBLE_QUOTES = ("&quot;", '\\"', '"')


def _quoted_value_end(text: str, start: int, quote: str) -> int:
    # The connection-string grammar escapes the delimiter by doubling it.
    index = start + len(quote)
    while True:
        close = text.find(quote, index)
        if close < 0:
            return _bare_value_end(text, start)
        if text.startswith(quote, close + len(quote)):
            index = close + 2 * len(quote)
            continue
        return close + len(quote)


def _braced_value_end(text: str, start: int) -> int:
    # ODBC escapes a literal ``}`` inside braces as ``}}``.
    index = start + 1
    while True:
        close = text.find("}", index)
        if close < 0:
            return _bare_value_end(text, start)
        if text.startswith("}", close + 1):
            index = close + 2
            continue
        return close + 1


def _bare_value_end(text: str, start: int) -> int:
    index = start
    while index < len(text):
        char = text[index]
        if char == "&" and not text.startswith("&quot;", index):
            entity = _XML_ENTITY_RE.match(text, index)
            if entity:
                if entity.group(0) == "&apos;":
                    return index
                index = entity.end()
                continue
        if char in ";<\r\n":
            return index
        # A JSON- or XML-escaped quote is a raw quote once the definition is
        # serialized, so it follows the same rule; doubled, it is the M or
        # connection-string escape for a literal quote inside the value.
        for quote in _DOUBLE_QUOTES:
            if not text.startswith(quote, index):
                continue
            if text.startswith(quote * 2, index):
                index += 2 * len(quote)
                break
            # A quote ends the value only where it closes the enclosing
            # JSON/M string or XML attribute; inside a value it is literal.
            following = text[index + len(quote) : index + len(quote) + 1]
            if not following or not (following.isalnum() or following in "_-"):
                return index
            index += len(quote)
            break
        else:
            index += 1
    return index


def _value_end(text: str, start: int) -> int:
    if text.startswith("{", start):
        return _braced_value_end(text, start)
    # Inside an M string a quoted value's quotes are doubled (""abc""), so a
    # doubled quote followed by more of the value is the delimiter itself;
    # read as a quote pair it would end the value before the secret.
    for quote in _DOUBLE_QUOTES:
        doubled = quote * 2
        after = text[start + len(doubled) : start + len(doubled) + 1]
        if text.startswith(doubled, start) and after and after not in ";\r\n":
            return _quoted_value_end(text, start, doubled)
    for quote in _VALUE_QUOTES:
        if text.startswith(quote, start):
            return _quoted_value_end(text, start, quote)
    return _bare_value_end(text, start)


def _redact_connection_secrets(text: str) -> str:
    parts: List[str] = []
    position = 0
    for match in _CONNECTION_SECRET_KEY_RE.finditer(text):
        if match.start() < position:
            continue
        end = _value_end(text, match.end())
        parts.append(text[position : match.end()])
        parts.append(constants.REDACTED)
        position = end
    parts.append(text[position:])
    return "".join(parts)


def redact_credentials(text: str) -> str:
    # Analysis Services normally scripts secrets out of a model definition,
    # but a data source's impersonation password, a key in its connection
    # string or an inline credential in an M expression must never be
    # emitted as view logic or a native definition.
    text = _XML_SECRET_ELEMENT_RE.sub(r"\1\3", text)
    text = _JSON_SECRET_PROPERTY_RE.sub(rf'\1"{constants.REDACTED}"', text)
    return _redact_connection_secrets(text)
