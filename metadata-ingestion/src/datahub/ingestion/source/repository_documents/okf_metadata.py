import re
from datetime import date, datetime, timezone
from typing import Dict, List, Optional, Tuple

from datahub.ingestion.source.repository_documents.report import (
    RepositoryDocumentsSourceReport,
)
from datahub.metadata.schema_classes import OkfStampClass

# OKF timestamps are RFC 3339 date-times with an offset, or dates only.
_DATE_ONLY = re.compile(r"\d{4}-\d{2}-\d{2}")
# RFC 3339 date-time; fromisoformat alone also accepts other ISO 8601 forms,
# and which ones depends on the Python version.
_DATE_TIME = re.compile(
    r"(?P<date>\d{4}-\d{2}-\d{2})[Tt ](?P<time>\d{2}:\d{2}:\d{2})"
    r"(?:\.(?P<fraction>\d+))?(?P<offset>[Zz]|[+-]\d{2}:\d{2})"
)


def is_empty(value: object) -> bool:
    """Whether OKF reads the value as an absent key: null, an empty or blank
    string, or an empty list."""
    return (
        value is None
        or (isinstance(value, str) and not value.strip())
        or (isinstance(value, list) and not value)
    )


def _invalid(key: str, path: str, report: RepositoryDocumentsSourceReport) -> None:
    report.okf_invalid_values += 1
    report.warning(
        title="Invalid OKF metadata value",
        message=("The value remains in raw YAML but could not be typed."),
        context=f"path={path}, key={key}",
    )


def read_timestamp(value: object) -> Optional[int]:
    """Milliseconds since epoch for an OKF timestamp, or None when it cannot be read.

    A date-only value is the start of that day in UTC. A date-time must have
    an offset.
    """
    if not isinstance(value, str):
        return None
    text = value.strip()
    try:
        if _DATE_ONLY.fullmatch(text):
            day = date.fromisoformat(text)
            return int(
                datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()
                * 1000
            )
        match = _DATE_TIME.fullmatch(text)
        if match is None:
            return None
        offset = match["offset"].upper().replace("Z", "+00:00")
        # Python 3.10's fromisoformat takes only 3 or 6 fractional digits.
        fraction = (match["fraction"] or "").ljust(6, "0")[:6]
        timestamp = datetime.fromisoformat(
            f"{match['date']}T{match['time']}.{fraction}{offset}"
        )
        return int(timestamp.timestamp() * 1000)
    except (ValueError, OverflowError):
        pass
    return None


def parse_timestamp(
    value: object, *, key: str, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[int]:
    """Like ``read_timestamp``, and warns about a value that cannot be read.

    An empty value is absent and does not warn.
    """
    if is_empty(value):
        return None
    timestamp = read_timestamp(value)
    if timestamp is None:
        _invalid(key, path, report)
    return timestamp


def parse_stale_after(
    values: Dict[str, object], *, path: str, report: RepositoryDocumentsSourceReport
) -> Tuple[Optional[int], Optional[bool]]:
    """``(staleAfter, staleAfterInvalid)`` for the frontmatter.

    OKF says a ``stale_after`` that cannot be read must never count as fresh,
    so it is flagged rather than left to read as "no review date".
    """
    stale_after = parse_timestamp(
        values.get("stale_after"), key="stale_after", path=path, report=report
    )
    if stale_after is None and not is_empty(values.get("stale_after")):
        return None, True
    return stale_after, None


def parse_status(
    values: Dict[str, object], *, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[str]:
    value = values.get("status")
    if is_empty(value):
        return None
    if isinstance(value, str):
        return value
    _invalid("status", path, report)
    return None


def _actor(value: Dict[object, object]) -> Optional[str]:
    actor = value.get("by")
    return actor if isinstance(actor, str) and actor.strip() else None


def parse_stamp(
    value: object, *, key: str, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[OkfStampClass]:
    """A stamp with a required ``by`` and an optional ``at``, as ``generated`` is."""
    actor = _actor(value) if isinstance(value, dict) else None
    if actor is None:
        _invalid(key, path, report)
        return None
    assert isinstance(value, dict)
    return OkfStampClass(
        by=actor,
        at=parse_timestamp(value.get("at"), key=f"{key}.at", path=path, report=report),
    )


def parse_generated(
    values: Dict[str, object], *, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[OkfStampClass]:
    value = values.get("generated")
    if is_empty(value):
        return None
    return parse_stamp(value, key="generated", path=path, report=report)


def parse_verified(
    values: Dict[str, object], *, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[List[OkfStampClass]]:
    """The verification events that have both ``by`` and a readable ``at``.

    OKF requires both keys in an event: an event missing either, or whose
    ``at`` cannot be read, cannot be ordered against ``generated.at`` and is
    dropped with a warning. The file keeps it in ``raw``.
    """
    value = values.get("verified")
    if is_empty(value):
        return None
    if not isinstance(value, (dict, list)):
        _invalid("verified", path, report)
        return None
    entries = value if isinstance(value, list) else [value]
    stamps: List[OkfStampClass] = []
    for entry in entries:
        if is_empty(entry):
            continue
        actor = _actor(entry) if isinstance(entry, dict) else None
        at = read_timestamp(entry.get("at")) if isinstance(entry, dict) else None
        if actor is None or at is None:
            report.okf_incomplete_verified_events += 1
            report.warning(
                title="Incomplete OKF verification event",
                message=(
                    "A verified event needs both `by` and a readable `at`; "
                    "this one is ignored and remains in raw YAML."
                ),
                context=f"path={path}, key=verified",
            )
            continue
        stamps.append(OkfStampClass(by=actor, at=at))
    return stamps or None
