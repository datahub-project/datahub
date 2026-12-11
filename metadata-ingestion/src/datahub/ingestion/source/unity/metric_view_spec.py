import copy
import json
from dataclasses import dataclass, field
from typing import Any, Dict, FrozenSet, List, Optional, Set, Tuple

from datahub.ingestion.source.unity.proxy_types import Table
from datahub.ingestion.source.unity.report import UnityCatalogReport

# Databricks names the metric view's top-level `source` table `source` in join
# predicates, and unqualified columns in dimension/measure expressions resolve
# against it too, so no join may take that name.
SOURCE_ALIAS = "source"
SOURCE_KEY = ""

_FIELDS_KEY = "fields"
_DIMENSIONS_KEY = "dimensions"
_MEASURES_KEY = "measures"
_JOINS_KEY = "joins"
_NAME_KEY = "name"

DISPLAY_NAME_MAX_LEN = 255
SYNONYMS_MAX_COUNT = 10
SYNONYM_MAX_LEN = 255

# Keys of a metric view column's type_json `metadata`: Unity Catalog keeps a
# field's metadata there rather than in the YAML it returns.
_TYPE_JSON_METADATA = "metadata"
_COLUMN_COMMENT = "comment"
_COLUMN_SEMANTIC_METADATA = "semantic_metadata"
_COLUMN_WINDOW = "metric_view.window"
_TABLE_FILTER_PROPERTY = "metric_view.where"
_FORMAT_TYPE = "type"

FIELD_PROPERTY_PREFIX = "metric_view.field."
JOIN_PROPERTY_PREFIX = "metric_view.join."
_JOIN_RELY = "rely"

# Known format subkeys per type, from the agent-metadata spec
_FORMAT_NUMERIC_SUBKEYS = frozenset(
    {"decimal_places", "hide_group_separator", "abbreviation", "currency_code"}
)
_FORMAT_DATE_SUBKEYS = frozenset({"date_format", "leading_zeros"})
_FORMAT_DATETIME_SUBKEYS = frozenset({"date_format", "time_format", "leading_zeros"})
_FORMAT_DECIMAL_PLACES_SUBKEYS = frozenset({"type", "places"})
_FORMAT_KNOWN_SUBKEYS: Dict[str, FrozenSet[str]] = {
    "number": _FORMAT_NUMERIC_SUBKEYS,
    "currency": _FORMAT_NUMERIC_SUBKEYS,
    "percentage": frozenset({"decimal_places", "hide_group_separator"}),
    "byte": frozenset({"decimal_places", "hide_group_separator"}),
    "date": _FORMAT_DATE_SUBKEYS,
    "date_time": _FORMAT_DATETIME_SUBKEYS,
}


@dataclass(frozen=True)
class MetricViewJoin:
    name: str
    key: str
    parent_key: str
    raw_source: Optional[str]
    on: Optional[str]
    using: Optional[Tuple[str, ...]]
    cardinality: Optional[str]
    raw: Dict[str, Any]


@dataclass
class MetricViewCustomProperties:
    """`metric_view.*` custom properties read from a metric view's YAML."""

    # Filter, version, joins and materialization.
    spec_level: Dict[str, str] = field(default_factory=dict)
    # Lowercase field name -> its display_name, synonyms, format and window keys.
    per_field: Dict[str, Dict[str, str]] = field(default_factory=dict)

    def flattened(self) -> Dict[str, str]:
        props = dict(self.spec_level)
        for field_props in self.per_field.values():
            props.update(field_props)
        return props


@dataclass
class MetricViewSpec:
    # The YAML this spec was parsed from, after column metadata is merged in.
    # Parsing does not rewrite it, so custom properties built from it (e.g. the
    # materialization's own `dimensions`) keep the names the author wrote.
    raw: Dict[str, Any]
    source: Optional[str]
    joins: List[MetricViewJoin] = field(default_factory=list)
    dimensions: List[Dict[str, Any]] = field(default_factory=list)
    measures: List[Dict[str, Any]] = field(default_factory=list)
    filter: Optional[str] = None
    comment: Optional[str] = None
    shape_issues: List[str] = field(default_factory=list)
    # Join entries left out of `joins`: not a mapping, no name, or a repeated
    # name, plus every join nested under one of them.
    skipped_joins: int = 0
    duplicate_field_names: List[str] = field(default_factory=list)
    duplicate_measure_names: List[str] = field(default_factory=list)
    # Dimension and measure entries with no usable name, non-mappings included.
    unnamed_entries: int = 0
    # Built by parse_metric_view_spec, so both emission paths share one set and
    # its report counters are bumped once per view.
    custom_properties: MetricViewCustomProperties = field(
        default_factory=MetricViewCustomProperties
    )


def parse_metric_view_spec(
    raw: Dict[str, Any], report: UnityCatalogReport
) -> MetricViewSpec:
    """Parse a metric view's YAML, building its `metric_view.*` properties too.

    The property caps (display name, synonyms, format subkeys) are counted on
    ``report``.
    """
    raw_source = raw.get("source")
    source = raw_source if isinstance(raw_source, str) else None
    filter_expr = raw.get("filter")
    comment = raw.get("comment")
    spec = MetricViewSpec(
        raw=raw,
        source=source,
        filter=filter_expr if isinstance(filter_expr, str) else None,
        comment=comment if isinstance(comment, str) else None,
    )
    for key, value in (
        ("source", raw_source),
        ("filter", filter_expr),
        ("comment", comment),
    ):
        if value is not None and not isinstance(value, str):
            spec.shape_issues.append(f"`{key}` is {type(value).__name__}, expected str")
    _collect_joins(raw.get(_JOINS_KEY), SOURCE_KEY, spec, {SOURCE_ALIAS})

    # The reference documents `fields` as the preferred name and accepts
    # `dimensions` as its synonym, so a view may declare both.
    spec.dimensions = _first_by_name(
        _named_entries(raw.get(_FIELDS_KEY), spec, _FIELDS_KEY)
        + _named_entries(raw.get(_DIMENSIONS_KEY), spec, _DIMENSIONS_KEY),
        spec.duplicate_field_names,
    )
    spec.measures = _first_by_name(
        _named_entries(raw.get(_MEASURES_KEY), spec, _MEASURES_KEY),
        spec.duplicate_measure_names,
    )
    spec.custom_properties = _custom_properties(spec, report)
    return spec


def _first_by_name(
    entries: List[Dict[str, Any]], duplicates: List[str]
) -> List[Dict[str, Any]]:
    """Keep the first entry per case-insensitive name; record the others."""
    seen: Set[str] = set()
    kept: List[Dict[str, Any]] = []
    for entry in entries:
        key = entry[_NAME_KEY].lower()
        if key in seen:
            duplicates.append(entry[_NAME_KEY])
            continue
        seen.add(key)
        kept.append(entry)
    return kept


def _nested_join_count(join: Dict[str, Any]) -> int:
    nested = join.get(_JOINS_KEY)
    if not isinstance(nested, list):
        return 0
    return sum(
        1 + (_nested_join_count(child) if isinstance(child, dict) else 0)
        for child in nested
    )


def _collect_joins(
    raw_joins: object, parent_key: str, spec: MetricViewSpec, seen: Set[str]
) -> None:
    if raw_joins is None:
        return
    if not isinstance(raw_joins, list):
        spec.shape_issues.append(
            f"`joins` is {type(raw_joins).__name__}, expected list"
        )
        return
    for join in raw_joins:
        if not isinstance(join, dict):
            spec.shape_issues.append("join entry is not a mapping")
            spec.skipped_joins += 1
            continue
        name = join.get(_NAME_KEY)
        if not isinstance(name, str) or not name:
            spec.shape_issues.append("join has no name")
            spec.skipped_joins += 1 + _nested_join_count(join)
            continue
        key = name.lower()
        if key in seen:
            # A repeated name would merge two tables onto one alias.
            spec.shape_issues.append(f"join name {name!r} is used twice")
            spec.skipped_joins += 1 + _nested_join_count(join)
            continue
        seen.add(key)

        raw_source = join.get("source")
        if raw_source is not None and not isinstance(raw_source, str):
            spec.shape_issues.append(
                f"join {name!r} `source` is {type(raw_source).__name__}, expected str"
            )
        on = join.get("on")
        if on is not None and not isinstance(on, str):
            spec.shape_issues.append(
                f"join {name!r} `on` is {type(on).__name__}, expected str"
            )
        using = join.get("using")
        cardinality = join.get("cardinality")
        spec.joins.append(
            MetricViewJoin(
                name=name,
                key=key,
                parent_key=parent_key,
                raw_source=raw_source if isinstance(raw_source, str) else None,
                on=on if isinstance(on, str) else None,
                using=_using_columns(name, using, spec),
                cardinality=None if cardinality is None else str(cardinality),
                raw=join,
            )
        )
        _collect_joins(join.get(_JOINS_KEY), key, spec, seen)


def _using_columns(
    join_name: str, using: object, spec: MetricViewSpec
) -> Optional[Tuple[str, ...]]:
    if not isinstance(using, list) or not using:
        return None
    if all(isinstance(column, str) and column for column in using):
        return tuple(using)
    spec.shape_issues.append(f"join {join_name!r} `using` has non-string entries")
    return None


def _named_entries(
    entries: object, spec: MetricViewSpec, section: str
) -> List[Dict[str, Any]]:
    if entries is None:
        return []
    if not isinstance(entries, list):
        spec.shape_issues.append(
            f"`{section}` is {type(entries).__name__}, expected list"
        )
        return []
    named: List[Dict[str, Any]] = []
    for entry in entries:
        if (
            isinstance(entry, dict)
            and isinstance(entry.get(_NAME_KEY), str)
            and entry[_NAME_KEY]
        ):
            named.append(entry)
        else:
            spec.unnamed_entries += 1
    return named


@dataclass(frozen=True)
class _ParsedMetadata:
    values: Dict[str, Any] = field(default_factory=dict)
    # False when the JSON could not be read, as opposed to being absent.
    valid: bool = True


@dataclass
class MetricViewColumnMetadataMerge:
    spec: Dict[str, Any]
    # Columns whose type_json or semantic_metadata could not be parsed.
    invalid_columns: List[str] = field(default_factory=list)


def merge_column_metadata(
    spec: Dict[str, Any], table: Table
) -> MetricViewColumnMetadataMerge:
    """Fill a metric view's YAML with the field metadata Unity Catalog keeps on columns.

    Unity Catalog normalizes the YAML it returns in ``view_definition``: a field's
    ``comment``, ``display_name``, ``synonyms`` and ``format`` may be dropped from
    it and kept on the matching column instead (``comment`` and
    ``type_json.metadata``, where ``semantic_metadata`` is a JSON string and
    ``format`` is shaped ``{<type>: {...}}``). The top-level ``filter`` is kept as
    the ``metric_view.where`` table property. A value in the YAML wins; the column
    only fills in what the YAML lacks. The input spec is not modified.
    """
    merged = copy.deepcopy(spec)
    result = MetricViewColumnMetadataMerge(spec=merged)
    filter_property = (table.properties or {}).get(_TABLE_FILTER_PROPERTY)
    if "filter" not in merged and filter_property:
        merged["filter"] = filter_property

    columns_by_name = {c.name.lower(): c for c in table.columns}
    for section in (_FIELDS_KEY, _DIMENSIONS_KEY, _MEASURES_KEY):
        entries = merged.get(section)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get(_NAME_KEY), str):
                continue
            column = columns_by_name.get(entry[_NAME_KEY].lower())
            if column is None:
                continue
            column_metadata = _column_metadata(column.type_json)
            metadata = column_metadata.values
            semantic_metadata = _semantic_metadata(
                metadata.get(_COLUMN_SEMANTIC_METADATA)
            )
            semantic = semantic_metadata.values
            if not (
                column_metadata.valid and semantic_metadata.valid
            ) and column.name not in (result.invalid_columns):
                result.invalid_columns.append(column.name)
            comment = column.comment or metadata.get(_COLUMN_COMMENT)
            if (
                not entry.get("comment")
                and not entry.get("description")
                and isinstance(comment, str)
                and comment.strip()
            ):
                entry["comment"] = comment
            for attr in ("display_name", "synonyms"):
                if attr not in entry and semantic.get(attr) is not None:
                    entry[attr] = semantic[attr]
            fmt = _normalize_format(semantic.get("format"))
            if "format" not in entry and fmt is not None:
                entry["format"] = fmt
            window = metadata.get(_COLUMN_WINDOW)
            if section == _MEASURES_KEY and "window" not in entry and window:
                entry["window"] = window
    return result


def _column_metadata(type_json: Optional[str]) -> _ParsedMetadata:
    if not type_json:
        return _ParsedMetadata()
    try:
        parsed = json.loads(type_json)
    except ValueError:
        return _ParsedMetadata(valid=False)
    metadata = parsed.get(_TYPE_JSON_METADATA) if isinstance(parsed, dict) else None
    if metadata is None:
        return _ParsedMetadata()
    if isinstance(metadata, dict):
        return _ParsedMetadata(values=metadata)
    return _ParsedMetadata(valid=False)


def _semantic_metadata(raw: object) -> _ParsedMetadata:
    if raw is None:
        return _ParsedMetadata()
    if isinstance(raw, dict):
        return _ParsedMetadata(values=raw)
    if not isinstance(raw, str):
        return _ParsedMetadata(valid=False)
    try:
        parsed = json.loads(raw)
    except ValueError:
        return _ParsedMetadata(valid=False)
    if isinstance(parsed, dict):
        return _ParsedMetadata(values=parsed)
    return _ParsedMetadata(valid=False)


def _normalize_format(fmt: object) -> Optional[Dict[str, Any]]:
    """`{"currency": {"currency_code": "USD"}}` -> `{"type": "currency", ...}`."""
    if not isinstance(fmt, dict) or not fmt:
        return None
    if _FORMAT_TYPE in fmt:
        return fmt
    if len(fmt) == 1:
        ((fmt_type, options),) = fmt.items()
        if isinstance(options, dict):
            return {_FORMAT_TYPE: fmt_type, **options}
        if options is None:
            return {_FORMAT_TYPE: fmt_type}
    return None


def capped_display_name(
    raw: object, report: Optional[UnityCatalogReport]
) -> Optional[str]:
    if not isinstance(raw, str) or not raw.strip():
        return None
    if len(raw) > DISPLAY_NAME_MAX_LEN and report is not None:
        report.num_metric_view_display_name_truncated += 1
    return raw[:DISPLAY_NAME_MAX_LEN]


def capped_synonyms(raw: object, report: Optional[UnityCatalogReport]) -> List[str]:
    """Synonyms within the caps. Pass no report where the view is already counted."""
    if not isinstance(raw, list):
        return []
    cleaned: List[str] = []
    for synonym in raw:
        if not isinstance(synonym, str) or not synonym.strip():
            if report is not None:
                report.num_metric_view_synonyms_dropped_invalid += 1
            continue
        if len(synonym) > SYNONYM_MAX_LEN and report is not None:
            report.num_metric_view_synonyms_truncated += 1
        cleaned.append(synonym[:SYNONYM_MAX_LEN])
    if len(cleaned) > SYNONYMS_MAX_COUNT:
        if report is not None:
            report.num_metric_view_synonyms_overflow += 1
        cleaned = cleaned[:SYNONYMS_MAX_COUNT]
    return cleaned


def _custom_properties(
    spec: MetricViewSpec, report: UnityCatalogReport
) -> MetricViewCustomProperties:
    props = MetricViewCustomProperties()
    spec_level = props.spec_level
    if spec.filter is not None and spec.filter.strip():
        spec_level["metric_view.filter"] = spec.filter

    version = spec.raw.get("version")
    if version is not None:
        spec_level["metric_view.spec_version"] = str(version)

    joins = spec.raw.get(_JOINS_KEY)
    if isinstance(joins, list) and joins:
        spec_level["metric_view.joins"] = json.dumps(
            joins, separators=(",", ":"), default=str
        )
    for join in spec.joins:
        prefix = f"{JOIN_PROPERTY_PREFIX}{join.key}"
        if join.cardinality is not None:
            spec_level[f"{prefix}.cardinality"] = join.cardinality
        rely = join.raw.get(_JOIN_RELY)
        if isinstance(rely, dict):
            for key, value in rely.items():
                spec_level[f"{prefix}.{_JOIN_RELY}.{key}"] = str(value).lower()

    mat = spec.raw.get("materialization")
    if isinstance(mat, dict):
        if isinstance(mat.get("schedule"), str):
            spec_level["metric_view.materialization.schedule"] = mat["schedule"]
        if isinstance(mat.get("mode"), str):
            spec_level["metric_view.materialization.mode"] = mat["mode"]
        mvs = mat.get("materialized_views")
        if isinstance(mvs, list):
            spec_level["metric_view.materialization.materialized_views"] = json.dumps(
                mvs, separators=(",", ":"), default=str
            )

    for entries, is_measure in ((spec.dimensions, False), (spec.measures, True)):
        for entry in entries:
            # Lowercase keeps keys consistent with the case-insensitive field lookup.
            key = entry[_NAME_KEY].lower()
            prefix = f"{FIELD_PROPERTY_PREFIX}{key}"
            field_props = props.per_field.setdefault(key, {})
            display_name = capped_display_name(entry.get("display_name"), report)
            if display_name is not None:
                field_props[f"{prefix}.display_name"] = display_name
            synonyms = capped_synonyms(entry.get("synonyms"), report)
            if synonyms:
                field_props[f"{prefix}.synonyms"] = ",".join(synonyms)
            _add_format_props(entry, prefix, field_props, report)
            if is_measure:
                _add_window_props(entry, prefix, field_props)
            if not field_props:
                del props.per_field[key]
    return props


def _add_format_props(
    entry: Dict[str, Any],
    prefix: str,
    props: Dict[str, str],
    report: UnityCatalogReport,
) -> None:
    fmt = entry.get("format")
    if not isinstance(fmt, dict):
        return
    fmt_type = fmt.get(_FORMAT_TYPE)
    if not isinstance(fmt_type, str):
        return
    props[f"{prefix}.format.type"] = fmt_type
    known = _FORMAT_KNOWN_SUBKEYS.get(fmt_type.lower(), frozenset())
    for subkey, val in fmt.items():
        if subkey == _FORMAT_TYPE:
            continue
        if subkey not in known:
            report.num_metric_view_format_unknown_subkeys += 1
            continue
        if subkey == "decimal_places" and isinstance(val, dict):
            for dp_key, dp_val in val.items():
                if dp_key in _FORMAT_DECIMAL_PLACES_SUBKEYS:
                    props[f"{prefix}.format.decimal_places.{dp_key}"] = str(dp_val)
                else:
                    report.num_metric_view_format_unknown_subkeys += 1
        else:
            props[f"{prefix}.format.{subkey}"] = str(val)


def _add_window_props(
    entry: Dict[str, Any], prefix: str, props: Dict[str, str]
) -> None:
    window = entry.get("window")
    if not isinstance(window, list) or not window:
        return
    if len(window) == 1 and isinstance(window[0], dict):
        w = window[0]
        for wk in ("order", "range", "semiadditive"):
            wv = w.get(wk)
            if wv is not None:
                props[f"{prefix}.window.{wk}"] = str(wv)
    else:
        props[f"{prefix}.window"] = json.dumps(
            window, separators=(",", ":"), default=str
        )
