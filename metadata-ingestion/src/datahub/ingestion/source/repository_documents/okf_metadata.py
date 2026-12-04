import json
from datetime import datetime
from typing import AbstractSet, Dict, List, Optional, Tuple

from datahub.ingestion.source.repository_documents.report import (
    RepositoryDocumentsSourceReport,
)
from datahub.metadata.schema_classes import OkfStampClass


def _invalid(key: str, path: str, report: RepositoryDocumentsSourceReport) -> None:
    report.okf_invalid_values += 1
    report.warning(
        title="Invalid OKF metadata value",
        message=("The value remains in raw YAML but could not be typed."),
        context=f"path={path}, key={key}",
    )


def parse_timestamp(
    value: object, *, key: str, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[int]:
    if isinstance(value, str):
        try:
            # Python 3.10 does not accept Z in fromisoformat.
            timestamp = datetime.fromisoformat(
                value[:-1] + "+00:00" if value.endswith("Z") else value
            )
            if timestamp.utcoffset() is not None:
                return int(timestamp.timestamp() * 1000)
        except (ValueError, OverflowError):
            pass
    _invalid(key, path, report)
    return None


def parse_status(
    values: Dict[str, object], *, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[str]:
    if "status" not in values:
        return None
    value = values["status"]
    if isinstance(value, str):
        return value
    _invalid("status", path, report)
    return None


def parse_stamp(
    value: object, *, key: str, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[OkfStampClass]:
    if not isinstance(value, dict):
        _invalid(key, path, report)
        return None
    actor: object = value.get("by")
    if not isinstance(actor, str) or not actor.strip():
        _invalid(key, path, report)
        return None
    return OkfStampClass(
        by=actor,
        at=parse_timestamp(value["at"], key=f"{key}.at", path=path, report=report)
        if "at" in value
        else None,
    )


def parse_verified(
    values: Dict[str, object], *, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[List[OkfStampClass]]:
    if "verified" not in values:
        return None
    value = values["verified"]
    if not isinstance(value, (dict, list)):
        _invalid("verified", path, report)
        return None
    entries = value if isinstance(value, list) else [value]
    stamps: List[OkfStampClass] = []
    for entry in entries:
        stamp = parse_stamp(entry, key="verified", path=path, report=report)
        if stamp is not None:
            stamps.append(stamp)
    return stamps or None


# Caps on okfProperties.extensions, which is indexed for search. They keep a
# document's search entry small; anything left out stays in raw.
MAX_EXTENSION_KEYS = 50
# Key segments kept when nested objects are flattened: x-team.lead.email.
MAX_EXTENSION_DEPTH = 3
MAX_EXTENSION_KEY_LENGTH = 100
MAX_EXTENSION_VALUE_LENGTH = 1000
EXTENSION_LIST_SEPARATOR = ", "


def _scalar_text(value: object) -> Optional[str]:
    """A scalar frontmatter value as text, or None when it is not a scalar."""
    if isinstance(value, str):
        return value
    # bool before int: bool is a subclass of int. JSON spells it true/false.
    if isinstance(value, (bool, int, float)):
        return json.dumps(value)
    return None


def _extension_text(value: object) -> Optional[str]:
    """The indexed text of a scalar, or of a list of scalars joined with
    ``EXTENSION_LIST_SEPARATOR``. None for nulls, objects, lists with an
    object, list or null item, and empty values: empty counts as absent."""
    text: Optional[str]
    if isinstance(value, list):
        items = [_scalar_text(item) for item in value]
        if any(item is None for item in items):
            return None
        text = EXTENSION_LIST_SEPARATOR.join(
            item for item in items if item and item.strip()
        )
    else:
        text = _scalar_text(value)
    return text if text and text.strip() else None


def _has_value(value: object) -> bool:
    """Whether a value too deep to index holds anything that would be indexed."""
    if isinstance(value, dict):
        return any(_has_value(child) for child in value.values())
    return _extension_text(value) is not None


def _flatten_extension(
    key: str,
    value: object,
    depth: int,
    entries: List[Tuple[str, str]],
    dropped: List[str],
) -> None:
    """Append ``(dotted key, text)`` for a value, descending into nested
    objects up to ``MAX_EXTENSION_DEPTH`` key segments."""
    if isinstance(value, dict):
        for child_key, child in value.items():
            if depth >= MAX_EXTENSION_DEPTH:
                if _has_value(child):
                    dropped.append(f"{key}.{child_key}")
            else:
                _flatten_extension(
                    f"{key}.{child_key}", child, depth + 1, entries, dropped
                )
        return
    text = _extension_text(value)
    if text is not None:
        entries.append((key, text))


def parse_extensions(
    values: Dict[str, object],
    *,
    mapped_keys: AbstractSet[str],
    path: str,
    report: RepositoryDocumentsSourceReport,
) -> Optional[Dict[str, str]]:
    """The frontmatter keys that ``mapped_keys`` does not cover, as strings for
    okfProperties.extensions, or None when there are none.

    Keys are kept as written, including an ``x-`` prefix. Nested objects are
    flattened into dotted keys (``x-team.lead``) up to ``MAX_EXTENSION_DEPTH``
    segments. Nulls, empty values and lists that hold objects, lists or nulls
    are left out silently: they remain in raw and in the GraphQL frontmatter.
    Entries nested too deeply or over the caps, and keys containing ``=``
    (search indexes each entry as ``key=value``), are left out with one warning
    per file.
    """
    entries: List[Tuple[str, str]] = []
    dropped: List[str] = []
    for key, value in values.items():
        if key not in mapped_keys:
            _flatten_extension(key, value, 1, entries, dropped)
    extensions: Dict[str, str] = {}
    for key, text in entries:
        if key in extensions:
            # A literal dotted key and a flattened one can coincide; the first
            # wins and the other is reported.
            dropped.append(key)
            continue
        if (
            len(extensions) >= MAX_EXTENSION_KEYS
            or "=" in key
            or not key.strip()
            or len(key) > MAX_EXTENSION_KEY_LENGTH
            or len(text) > MAX_EXTENSION_VALUE_LENGTH
        ):
            dropped.append(key)
            continue
        extensions[key] = text
    if dropped:
        report.okf_extensions_dropped += len(dropped)
        report.warning(
            title="OKF extension keys not indexed",
            message=(
                "Some frontmatter keys exceed the limits for searchable OKF "
                f"extensions (at most {MAX_EXTENSION_KEYS} keys, nested up to "
                f"{MAX_EXTENSION_DEPTH} levels, keys up to "
                f"{MAX_EXTENSION_KEY_LENGTH} characters without '=', values up "
                f"to {MAX_EXTENSION_VALUE_LENGTH} characters). They remain in "
                "okfProperties.raw but are not searchable."
            ),
            context=f"path={path}, keys={', '.join(dropped)}",
        )
    return extensions or None
