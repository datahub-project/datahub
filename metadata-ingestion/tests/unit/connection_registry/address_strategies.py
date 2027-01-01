"""Hypothesis strategies for connection addresses whose user info is known.

Every reader of a connection address (the registry key, a source's claim, a consumer's
lookup and log line) must hold two properties:

- Safety: nothing it returns, reports or logs contains a piece of the user name or
  password. The generator writes user info only from marker tokens, so a marker in
  any output is a leak.
- Completeness: an address whose user info holds no character a parser could split
  on reads as exactly its host.

Readers disagree on where user info ends when a password holds an unencoded ``@``,
``/``, ``?``, ``#``, ``;`` or a bracket, which is where every leak so far came from.
"""

from dataclasses import dataclass
from typing import List, Optional, Sequence

from hypothesis import strategies as st

USER_MARKER = "uq7"
PASSWORD_MARKERS = ("zq", "9876")
MARKERS = (USER_MARKER, *PASSWORD_MARKERS)

# Characters that end or split an authority in at least one reader.
SPLITTERS = "@/:;?#[]"

HOSTS = (
    "db.example.com",
    "DB.Example.COM",
    "db-1.corp.example.org",
    "10.1.2.3",
    "[2001:db8::1]",
)
PORTS = (None, 1433, 3306, 5432)
# What follows the host. None of it is user info, so an @ here is a database name's,
# a query value's or a JDBC property's.
TAILS = (
    "",
    "/app",
    "/tenant@archive",
    "?sslmode=require",
    "?user=me@corp.com",
    ";databaseName=app",
    ";user=me@corp.com",
    "/app?owner=me@corp.com",
)


@dataclass(frozen=True)
class Address:
    text: str
    scheme: str
    host: str
    port: Optional[int]
    tail: str
    user_info: Optional[str]

    @property
    def plain_user_info(self) -> bool:
        """No user info, or user info no reader can split in the wrong place: no
        splitter but the one ``:`` between user and password."""
        if self.user_info is None:
            return True
        return not any(ch in SPLITTERS for ch in self.user_info.replace(":", "", 1))

    @property
    def expected_host(self) -> str:
        return self.host.lower()


_user = st.lists(st.sampled_from([USER_MARKER, "_", ".", *SPLITTERS]), max_size=3).map(
    lambda parts: USER_MARKER + "".join(parts)
)
_password = st.lists(
    st.sampled_from([*PASSWORD_MARKERS, *SPLITTERS, "%", "!"]), min_size=1, max_size=5
).map("".join)
_user_info = st.one_of(
    st.none(), _user, st.tuples(_user, _password).map(lambda up: ":".join(up))
)


@st.composite
def addresses(
    draw: st.DrawFn,
    schemes: Sequence[str],
    tails: Sequence[str] = TAILS,
) -> Address:
    scheme = draw(st.sampled_from(schemes))
    user_info = draw(_user_info)
    host = draw(st.sampled_from(HOSTS))
    port = draw(st.sampled_from(PORTS))
    tail = draw(st.sampled_from(tails))
    text = (
        scheme
        + (f"{user_info}@" if user_info is not None else "")
        + host
        + (f":{port}" if port is not None else "")
        + tail
    )
    return Address(text, scheme, host, port, tail, user_info)


def leaked_markers(*outputs: object) -> List[str]:
    """The markers found in any output, compared without case: readers lower-case
    hosts."""
    text = " ".join(str(o) for o in outputs).lower()
    return [m for m in MARKERS if m in text]
