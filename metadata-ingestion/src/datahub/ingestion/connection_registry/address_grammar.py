"""The grammar of the connection addresses the registry reads, and its parser.

Every client that names a server (a recipe's ``host_port``, a SQLAlchemy URI, a JDBC
URL, a Tableau ``hostName``, an OpenLineage namespace) writes it in one of these
dialects. Each production below has one parser function of the same name, so a rule is
changed in one place. li-utils' ``AddressGrammar`` is the Java port: change both
together; ``namespace_test_vectors.json`` pins them to each other.

Dialects, after an optional ``jdbc:`` prefix::

    address       = oracle-thin / sql-server / uri / bare
    uri           = scheme "://" body
    bare          = body                        ; no scheme: host[:port] and a tail
    scheme        = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )   ; RFC 3986
    body          = [ user-info "@" ] authority tail
    authority     = *( not-delimiter )          ; ends at the first / ? # ;
    tail          = [ ( "/" / "?" / "#" / ";" ) *CHAR ]

    sql-server    = ( "sqlserver" / "jtds:sqlserver" ) "://" [ server-name ]
                    [ "/" database ]            ; jTDS only
                    *( ";" property ) [ ";" ]
    server-name   = host [ "\\" instance ] [ ":" port ]
    property      = *SP name *SP "=" ( braced / plain )
    name          = ALPHA *( ALPHA / DIGIT / "_" / "." )
    braced        = "{" *( not-"}" / "}}" ) "}"  ; "}}" is a literal "}"
    plain         = *( not-";{}" )

    oracle-thin   = "oracle:thin:" [ user-info ] "@"
                    ( "(" descriptor / [ "//" ] host [ ":" port ] *CHAR )

The parts a key is built from::

    server-list   = server *( "," server )
    server        = host [ ":" port ]
    host          = name-chars [ "\\" name-chars ] / "[" ipv6-chars "]"
    port          = 1*5DIGIT
    comma-port    = host "," port               ; SQL Server's spelling of one server

User info is the one part the grammars cannot delimit. Drivers end it at the last
``@`` before the query or properties; a URL parser ends it at the last ``@`` before the
first ``/``; a password written with an unencoded ``@`` was meant to end at yet another.
The part one reading takes for the host is then a piece of another's password. So each
place user info could end is a reading (``user_info_ends``), and an address names a
server only when every reading that names a host names the same one. After the host,
an ``@`` that the parsed parameters place in an identity parameter's value
(``user=me@corp.com``, ``principal=hive/_HOST@REALM``) is the parameter's; any other
could end user info, so the address names no server.

Nothing here puts an address into a message: an address can carry credentials.
"""

import ipaddress
from dataclasses import dataclass
from typing import Dict, FrozenSet, List, Optional, Tuple, Union

# Taken off the ends of an address, and allowed around a property or parameter name.
# Spelled out: Python's str.strip() and \s take in Unicode spaces Java's do not.
SPACE = " \t\n\r\x0b\x0c"
JDBC_PREFIX = "jdbc:"
ORACLE_THIN_PREFIX = "oracle:thin:"
SQL_SERVER_SCHEMES = ("sqlserver", "jtds:sqlserver")
_JTDS_SCHEME = "jtds:sqlserver"

# Never part of a host: controls, and every Unicode space.
_NOT_HOST = frozenset(
    [chr(c) for c in range(0x00, 0x21)]
    + [chr(c) for c in range(0x7F, 0xA1)]
    + [chr(c) for c in (0x1680, *range(0x2000, 0x200B), 0x2028, 0x2029)]
    + [chr(c) for c in (0x202F, 0x205F, 0x3000, 0xFEFF)]
)
# URL and connection-string syntax: a host holding one is an address this module did not
# take apart as intended, and could carry credentials.
_HOST_SYNTAX = frozenset("@/?#;=()%&,:[]\\'\"<>{}|^`*+!$~")
_IPV6_CHARS = frozenset("0123456789abcdef:.")
_DIGITS = frozenset("0123456789")
_ALPHA = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")
_SCHEME_CHARS = _ALPHA | _DIGITS | frozenset("+-.")
_PROPERTY_NAME_CHARS = _ALPHA | _DIGITS | frozenset("_.")
# Host and instance names compare without case in ASCII only: DNS and SQL Server fold
# no further, and full Unicode folding differs between Python and Java versions.
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def ascii_lower(text: str) -> str:
    """``text`` with A-Z lowercased and every other character kept. Keys fold case with
    this, never ``str.lower``: Python's and Java's Unicode case tables differ between
    versions, and both normalizers must build the same key."""
    return text.translate(_ASCII_LOWER)


_AUTHORITY_END = frozenset("/?#;")
_QUERY_START = frozenset("?#;")
_URL_NETLOC_END = frozenset("/?#")
# Where a parameter starts, in a query, a path or JDBC properties.
_PARAMETER_START = frozenset("?&;,(/#")
# Ends an identity parameter's value.
_PARAMETER_VALUE_END = frozenset("?&;,(#@")
# Parameters whose value legitimately holds an @: a user name that is an email address,
# or a Kerberos principal (principal=hive/_HOST@REALM). Any other could be an unencoded
# password that holds "=".
_IDENTITY_PARAMETERS = frozenset(
    {
        "user",
        "username",
        "uid",
        "userid",
        "principal",
        "krbprincipal",
        "kerberosprincipal",
    }
)
_ORACLE_HOST_END = frozenset(":/?#;@")


class UnreadableAddress(ValueError):
    """An address whose server cannot be read: malformed, or written so that user info
    and host cannot be told apart. Never put the address in the message: it can carry
    credentials."""


@dataclass(frozen=True)
class Server:
    """One ``server`` of a ``server-list``. ``instance`` is a SQL Server named
    instance, written ``host\\instance``."""

    host: str
    instance: Optional[str]
    port: Optional[int]


@dataclass(frozen=True)
class Reading:
    """One way to split ``body`` into user info, authority and tail."""

    user_info_end: int  # where the authority starts; 0 when there is no user info
    authority: str
    tail: str

    @property
    def has_user_info(self) -> bool:
        return self.user_info_end > 0


# --- server-list --------------------------------------------------------------------


def _name_end(text: str, start: int) -> int:
    """The end of the ``name-chars`` run at ``start``."""
    i = start
    while i < len(text) and text[i] not in _NOT_HOST and text[i] not in _HOST_SYNTAX:
        i += 1
    return i


def _host_end(text: str, start: int) -> int:
    """The end of the ``host`` at ``start``, or -1 when none starts there."""
    if start < len(text) and text[start] == "[":
        i = start + 1
        while i < len(text) and text[i] in _IPV6_CHARS:
            i += 1
        if i == start + 1 or i >= len(text) or text[i] != "]":
            return -1
        return i + 1
    end = _name_end(text, start)
    if end == start:
        return -1
    if end < len(text) and text[end] == "\\":
        instance_end = _name_end(text, end + 1)
        if instance_end > end + 1:
            return instance_end
    return end


def server_list(text: str) -> Optional[List[Server]]:
    """``text`` read as a ``server-list``, or None when it is not one."""
    servers: List[Server] = []
    i = 0
    while True:
        host_end = _host_end(text, i)
        if host_end == -1:
            return None
        port: Optional[int] = None
        j = host_end
        if j < len(text) and text[j] == ":":
            k = j + 1
            while k < len(text) and text[k] in _DIGITS and k - j <= 5:
                k += 1
            if k == j + 1 or k - j > 6:
                return None
            port = int(text[j + 1 : k])
            j = k
        host, backslash, instance = text[i:host_end].partition("\\")
        servers.append(Server(host, instance if backslash else None, port))
        if j == len(text):
            return servers
        if text[j] != ",":
            return None
        i = j + 1


def colon_port(authority: str) -> str:
    """SQL Server's ``host,port`` spelled ``host:port``; anything else as it is. Only for
    a server known to be SQL Server's: elsewhere ``host,port`` is a list of two."""
    host, _, port = authority.partition(",")
    if not (0 < len(port) <= 5 and all(c in _DIGITS for c in port)):
        return authority
    if ":" in (host.rpartition("]")[2] if host.startswith("[") else host):
        return authority
    return f"{host}:{port}"


def is_ipv6(text: str) -> bool:
    """An IPv6 literal, with or without a %zone suffix."""
    try:
        ipaddress.IPv6Address(text)
    except ValueError:
        return False
    return True


# --- scheme -------------------------------------------------------------------------


def server_address(host: str, port: Union[int, str, None] = None) -> Optional[str]:
    """``host:port`` for a registry lookup from a host and a port reported apart, as
    BI tools report a database server. ``port`` is used only when ``host`` carries none,
    and only when it is a positive number: Tableau reports a missing port as -1, Looker
    as 0 or -1. An IPv6 host is bracketed, since the registry key reads a bare one's
    last group as a port."""
    host = host.strip(SPACE)
    if not host:
        return None
    if is_ipv6(host):
        host = f"[{host}]"
    own_port = ":" in (host.rpartition("]")[2] if host.startswith("[") else host)
    text = str(port).strip(SPACE) if port is not None else ""
    if own_port or not (text.isascii() and text.isdigit() and int(text) > 0):
        return host
    return f"{host}:{int(text)}"


def split_scheme(text: str) -> Tuple[Optional[str], str]:
    """The ``scheme``, lowercased, and what follows its ``://``; no scheme when the part
    before the first ``://`` is not one (a password or a query value that holds
    ``://``). jTDS's ``jtds:sqlserver`` is the one scheme with a colon left here:
    ``jdbc:`` and ``oracle:thin:`` are taken off before."""
    sep = text.find("://")
    if sep == -1:
        return None, text
    prefix, rest = text[:sep], text[sep + 3 :]
    if not prefix:
        raise UnreadableAddress("an address with an empty scheme")
    if (prefix[0] in _ALPHA and all(c in _SCHEME_CHARS for c in prefix)) or (
        ascii_lower(prefix) == _JTDS_SCHEME
    ):
        return ascii_lower(prefix), rest
    return None, text


# --- body ---------------------------------------------------------------------------


def _first_of(text: str, chars: frozenset, start: int = 0) -> int:
    for i in range(start, len(text)):
        if text[i] in chars:
            return i
    return len(text)


def driver_reading(body: str) -> Reading:
    """The reading drivers use: user info ends at the last ``@`` before the query or
    properties (``?``, ``#`` or ``;``), not at the first ``/``: passwords written
    unencoded often hold ``/``."""
    head_end = _first_of(body, _QUERY_START)
    user_info_end = body.rfind("@", 0, head_end) + 1
    authority_end = _first_of(body, _AUTHORITY_END, user_info_end)
    return Reading(
        user_info_end, body[user_info_end:authority_end], body[authority_end:]
    )


def user_info_ends(body: str, netloc_end: FrozenSet[str]) -> List[int]:
    """Every place user info could end, as the position the rest starts at: none at
    all, and after each ``@`` before the query or properties (where drivers stop) or
    before the first ``netloc_end`` character (where a URL parser stops)."""
    head_end = max(_first_of(body, _QUERY_START), _first_of(body, netloc_end))
    return [0] + [i + 1 for i in range(head_end) if body[i] == "@"]


def listed_server(text: str) -> Optional[Tuple[str, Optional[str]]]:
    """One entry of a comma-separated host list as host and port, the host lowercased
    in ASCII and the port None when absent. None when its port is not a number, as in
    the ``user:password`` a list entry can also be; an empty host stays empty."""
    if text.startswith("["):
        close = text.find("]")
        if close == -1:
            return None
        host, port = text[1:close], text[close + 1 :]
        port = port[1:] if port.startswith(":") else port
    else:
        host, _, port = text.partition(":")
    if port and not all(c in _DIGITS for c in port):
        return None
    return host.translate(_ASCII_LOWER), port or None


def identity_parameter_ats(tail: str) -> FrozenSet[int]:
    """Positions in ``tail`` of each ``@`` that is part of an identity parameter's
    value: a ``name = value`` that starts at a parameter delimiter (or at the start),
    whose name is an identity parameter, and whose value runs to that ``@``."""
    # Where each value would end, found once: a value scanned from every start would
    # make "/user=/user=...@" quadratic.
    value_end = [len(tail)] * (len(tail) + 1)
    for k in range(len(tail) - 1, -1, -1):
        value_end[k] = k if tail[k] in _PARAMETER_VALUE_END else value_end[k + 1]
    ats = set()
    for start in [-1] + [i for i, c in enumerate(tail) if c in _PARAMETER_START]:
        i = start + 1
        while i < len(tail) and tail[i] in SPACE:
            i += 1
        name_start = i
        while i < len(tail) and tail[i] in _ALPHA:
            i += 1
        if ascii_lower(tail[name_start:i]) not in _IDENTITY_PARAMETERS:
            continue
        while i < len(tail) and tail[i] in SPACE:
            i += 1
        if i >= len(tail) or tail[i] != "=":
            continue
        i = value_end[i + 1]
        if i < len(tail) and tail[i] == "@":
            ats.add(i)
    return frozenset(ats)


def tail_names_another_server(tail: str, after_user_info: bool) -> bool:
    """Whether an ``@`` in ``tail``, what follows the authority, could end user info,
    making the host a piece of it: a password that holds ``?``, ``#`` or ``;`` and then
    ``@`` unencoded. After user info any further ``@`` could. So could one in a query
    that starts right after the host, where ``user:1234?k=v@host`` would otherwise pass
    for a host and port. Otherwise an ``@`` the parse places in an identity parameter's
    value (``user=me@corp.com``, ``principal=hive/_HOST@REALM``) is the parameter's."""
    if "@" not in tail:
        return False
    if after_user_info or tail[0] in "?#":
        return True
    explained = identity_parameter_ats(tail)
    return any(c == "@" and i not in explained for i, c in enumerate(tail))


def host_of_authority(authority: str) -> str:
    """The host of an authority ``read_authority`` returned, lowercased and without the
    brackets of an IPv6 literal."""
    if authority.startswith("["):
        return ascii_lower(authority[1 : authority.find("]")])
    if authority.count(":") > 1:
        return ascii_lower(authority)
    return ascii_lower(authority.partition(":")[0])


def uri_authority(scheme: Optional[str], body: str) -> str:
    """The authority of a ``uri`` or ``bare`` address, the server the driver reading
    names, once no other reading names another.

    Each place user info could end is a reading. A driver ends user info at the last
    ``@`` before the query; a URL parser at the last ``@`` before the first ``/`` (and,
    with a scheme, does not stop at ``;``); a password written with an unencoded ``@``
    was meant to end at another ``@`` still. So every reading that names a server must
    name the driver reading's, port and every listed host included. An ``@`` after the
    host is read by
    ``tail_names_another_server``."""
    reading = driver_reading(body)
    if "@" not in body:
        return reading.authority
    if tail_names_another_server(reading.tail, reading.has_user_info):
        raise UnreadableAddress("an @ after the host in an address")
    servers = [listed_server(entry) for entry in reading.authority.split(",")]
    # Without a scheme, ; starts the properties (host:port;user=me@corp.com), which a
    # URL parser would not know.
    end_chars = _URL_NETLOC_END if scheme is not None else _AUTHORITY_END
    # Each scan stops at the next @ too, so the readings take one pass in all.
    scan_end = end_chars | {"@"}
    for start in user_info_ends(body, end_chars):
        end = _first_of(body, scan_end, start)
        named = [listed_server(entry) for entry in body[start:end].split(",")]
        if end < len(body) and body[end] == "@":
            # User info runs on to a later @: that is another reading. The hosts listed
            # before it still name servers here: libpq ends user info at the first @
            # and connects to h1 in user:pw@h1,x@h2. Each must be the one server the
            # driver reading names.
            if any(s is not None and [s] != servers for s in named[:-1]):
                raise UnreadableAddress("user info and host cannot be told apart")
        elif any(s is not None for s in named) and named != servers:
            # Host and port both count, and a list is one server only as a whole:
            # h1:5432 and h1:6432 are two, and an empty host is the driver's default.
            raise UnreadableAddress("user info and host cannot be told apart")
    return reading.authority


def abs_authority(body: str) -> Optional[str]:
    """The authority of an Azure storage address, ``container@account.host``: there the
    ``@`` is part of the authority, not the end of user info. None when an ``@`` after
    it could end user info instead."""
    end = _first_of(body, _AUTHORITY_END)
    if tail_names_another_server(body[end:], after_user_info=False):
        return None
    return body[:end]


# --- sql-server ---------------------------------------------------------------------


def _braced_end(text: str, start: int) -> int:
    """The end of the ``braced`` value at ``start`` (a ``{``), or -1."""
    i = start + 1
    while True:
        while i < len(text) and text[i] != "}":
            i += 1
        if i + 1 < len(text) and text[i + 1] == "}":
            i += 2
            continue
        return i + 1 if i < len(text) else -1


def _properties(text: str, start: int) -> Optional[Dict[str, str]]:
    """``*( ";" property ) [ ";" ]`` from ``start`` to the end of ``text``, by name
    lowercased (a later one wins, as for the driver); None when ``text`` is not that."""
    properties: Dict[str, str] = {}
    i = start
    while i < len(text):
        if text[i] != ";":
            return None
        i += 1
        if i == len(text):
            return properties
        j = i
        while j < len(text) and text[j] in SPACE:
            j += 1
        if j >= len(text) or text[j] not in _ALPHA:
            return None
        while j < len(text) and text[j] in _PROPERTY_NAME_CHARS:
            j += 1
        while j < len(text) and text[j] in SPACE:
            j += 1
        if j >= len(text) or text[j] != "=":
            return None
        name = text[i:j].strip(SPACE)
        j += 1
        if j < len(text) and text[j] == "{":
            end = _braced_end(text, j)
            if end == -1:
                return None
            value = text[j + 1 : end - 1].replace("}}", "}")
        else:
            end = _first_of(text, frozenset(";{}"), j)
            if end < len(text) and text[end] != ";":
                return None
            value = text[j:end]
        properties[ascii_lower(name)] = value
        i = end
    return properties


def sql_server_authority(jtds: bool, body: str) -> str:
    """The server of a ``sql-server`` address, with the instance and port its
    properties name folded in, the form a named instance is claimed by:
    ``host\\instance:port``. Properties that name another server, instance or port
    than the URL does make the address unreadable. Neither grammar has user info, so
    an ``@`` before the properties is malformed; one in a property value
    (``user=me@corp.com``, ``serverSpn=MSSQLSvc/host@REALM``) is ordinary."""
    server_end = _first_of(body, frozenset(";/") if jtds else frozenset(";"))
    server = body[:server_end]
    if any(c in "@?#/" or c in _NOT_HOST for c in server):
        raise UnreadableAddress("malformed server in a SQL Server address")
    properties_start = server_end
    if jtds and server_end < len(body) and body[server_end] == "/":
        # [ "/" database ]
        properties_start = _first_of(body, frozenset(";/?#@"), server_end + 1)
    properties = _properties(body, properties_start)
    if properties is None:
        # Such as user:1234;password: the part taken for host and port can be
        # credentials.
        raise UnreadableAddress("malformed properties in a SQL Server address")
    # Each setting can be spelled several ways. A spelling the driver reads names the
    # server it connects to; one it ignores must agree with that, or the address
    # names something it does not connect to.
    reads = _SQL_SERVER_PROPERTIES_READ[jtds]
    servers: List[Tuple[Tuple[str, Optional[str], Optional[str]], bool]] = [
        (_server_name(f"[{text}]" if is_ipv6(text) else text), read)
        for text, read in [(server, True)]
        + [(properties.get(n), n in reads) for n in ("servername", "server")]
        if text
    ]
    if not servers:
        raise UnreadableAddress("no server in a SQL Server address")
    if jtds and any(i for (_, i, _), _ in servers):
        # jTDS takes host\instance for a host name: it reads only the instance property.
        raise UnreadableAddress("a jTDS server name with an instance")
    host = _setting("server", [(h, read) for (h, _, _), read in servers]) or ""
    instance = _setting(
        "instance",
        [(i, read) for (_, i, _), read in servers]
        + [(properties.get(n), n in reads) for n in ("instancename", "instance")],
    )
    if instance and host.startswith("["):
        # Dropping the instance would name another server.
        raise UnreadableAddress("named instance on an IPv6 server")
    port = _setting(
        "port",
        [(p, read) for (_, _, p), read in servers]
        + [(properties.get(n), n in reads) for n in ("portnumber", "port")],
    )
    authority = (
        host + (f"\\{instance}" if instance else "") + (f":{port}" if port else "")
    )
    if any(c in "@?#/;{}" or c in _NOT_HOST for c in authority):
        raise UnreadableAddress("malformed server in a SQL Server address")
    return authority


# The server, instance and port properties each driver reads. The Microsoft driver
# takes server and port as synonyms of serverName and portNumber; jTDS upper-cases a
# name and knows only SERVERNAME, PORTNUMBER and INSTANCE.
_SQL_SERVER_PROPERTIES_READ = {
    False: frozenset({"servername", "server", "instancename", "portnumber", "port"}),
    True: frozenset({"servername", "portnumber", "instance"}),
}


def _setting(name: str, spellings: List[Tuple[Optional[str], bool]]) -> Optional[str]:
    """The value the driver uses for one setting, from its spellings as (value, whether
    the driver reads it). None when none it reads is set. Raises when two disagree, or
    when one it ignores names another value than it uses."""
    used: Optional[str] = None
    for value, read in sorted(spellings, key=lambda spelling: not spelling[1]):
        if not value:
            continue
        if used is None and read:
            used = value
        elif used is None:
            raise UnreadableAddress(
                f"the SQL Server driver ignores this {name} property"
            )
        elif used.translate(_ASCII_LOWER) != value.translate(_ASCII_LOWER):
            raise UnreadableAddress(f"conflicting {name} in a SQL Server address")
    return used


def _server_name(text: str) -> Tuple[str, Optional[str], Optional[str]]:
    """``server-name`` read as host, instance and port."""
    if text.startswith("["):
        close = text.find("]")
        if close == -1:
            raise UnreadableAddress("malformed server in a SQL Server address")
        host_end = close + 1
    else:
        host_end = _first_of(text, frozenset(":\\[]"))
        if host_end == 0:
            raise UnreadableAddress("malformed server in a SQL Server address")
    host, rest = text[:host_end], text[host_end:]
    instance: Optional[str] = None
    if rest.startswith("\\"):
        instance_end = _first_of(rest, frozenset(":\\"), 1)
        instance = rest[1:instance_end]
        if not instance:
            raise UnreadableAddress("malformed server in a SQL Server address")
        rest = rest[instance_end:]
    port: Optional[str] = None
    if rest.startswith(":"):
        port = rest[1:]
        if not port or not all(c in _DIGITS for c in port):
            raise UnreadableAddress("malformed server in a SQL Server address")
        rest = ""
    if rest:
        raise UnreadableAddress("malformed server in a SQL Server address")
    return host, instance, port


# --- oracle-thin --------------------------------------------------------------------


def _oracle_server(body: str, start: int) -> Optional[Tuple[str, Optional[str], int]]:
    """The ``[ "//" ] host [ ":" port ]`` at ``start`` as host, port and the position
    after them; None when none starts there, or when its host runs into another ``@``,
    which is another reading's."""
    i = start + 2 if body.startswith("//", start) else start
    host_end = _first_of(body, _ORACLE_HOST_END, i)
    if host_end == i or body.startswith("(", i):
        return None
    if host_end < len(body) and body[host_end] == "@":
        return None
    end, port = host_end, None
    if end < len(body) and body[end] == ":":
        k = end + 1
        while k < len(body) and body[k] in _DIGITS:
            k += 1
        if k > end + 1:
            port, end = body[end + 1 : k], k
    return body[i:host_end], port, end


def oracle_thin_authority(body: str) -> str:
    """The host and port of an ``oracle-thin`` body: ``[user/password]@host:port:SID``
    or ``[user/password]@//host[:port]/service``. A TNS descriptor can list several
    addresses, so it gets none rather than one picked at random. The driver requires the
    ``@`` before the host; without one ahead of any parameters the body may be just
    ``user/password``, so it gets none. As for any address, every ``@`` before the
    driver's is another place the user info could end, and must name the same host; an
    ``@`` after the host is read as for any address. Empty when there is none."""
    reading = driver_reading(body)
    if not reading.has_user_info:
        return ""
    server = _oracle_server(body, reading.user_info_end)
    if server is None:
        return ""
    host, port, end = server
    # A non-empty user info is followed by the host; an @ alone is no user info.
    if tail_names_another_server(body[end:], reading.user_info_end > 1):
        return ""
    for start in user_info_ends(body, _QUERY_START)[1:-1]:
        other = _oracle_server(body, start)
        if other is not None and ascii_lower(other[0]) != ascii_lower(host):
            return ""
    return f"{host}:{port}" if port else host


# --- address ------------------------------------------------------------------------


def strip_jdbc(text: str) -> str:
    return (
        text[len(JDBC_PREFIX) :] if ascii_lower(text).startswith(JDBC_PREFIX) else text
    )


def read_authority(raw: str) -> str:
    """The server an address names, as ``host[:port]`` (a host list for a multi-host
    address), with any user info taken off. Every client that reads a server address
    reads it here, so a lookup and a claim build the same key. Raises
    ``UnreadableAddress``."""
    body = strip_jdbc(raw.strip(SPACE))
    if ascii_lower(body).startswith(ORACLE_THIN_PREFIX):
        authority = oracle_thin_authority(body[len(ORACLE_THIN_PREFIX) :])
        if not authority:
            raise UnreadableAddress("no single host in an Oracle thin address")
        return authority
    scheme, rest = split_scheme(body)
    return scheme_authority(scheme, rest)


def scheme_authority(scheme: Optional[str], rest: str) -> str:
    if scheme in SQL_SERVER_SCHEMES:
        return sql_server_authority(scheme == _JTDS_SCHEME, rest)
    return uri_authority(scheme, rest)
