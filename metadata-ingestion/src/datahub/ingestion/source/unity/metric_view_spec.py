from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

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


@dataclass(frozen=True)
class MetricViewJoin:
    name: str
    key: str
    parent_key: str
    raw_source: Optional[str]
    on: Optional[str]
    using: Optional[List[str]]
    cardinality: Optional[str]
    raw: Dict[str, Any]


@dataclass
class MetricViewSpec:
    # The YAML as loaded. Never modified, so its custom properties (e.g. the
    # materialization's own `dimensions`) keep the names the author wrote.
    raw: Dict[str, Any]
    source: Optional[str]
    joins: List[MetricViewJoin] = field(default_factory=list)
    dimensions: List[Dict[str, Any]] = field(default_factory=list)
    measures: List[Dict[str, Any]] = field(default_factory=list)
    filter: Optional[str] = None
    comment: Optional[str] = None
    shape_issues: List[str] = field(default_factory=list)
    # Join entries left out of `joins`: not a mapping, no name, or a repeated name.
    skipped_joins: int = 0
    duplicate_field_names: List[str] = field(default_factory=list)
    # Dimension and measure entries with no usable name, non-mappings included.
    unnamed_entries: int = 0


def parse_metric_view_spec(raw: Dict[str, Any]) -> MetricViewSpec:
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
    if raw_source is not None and source is None:
        spec.shape_issues.append(
            f"`source` is {type(raw_source).__name__}, expected str"
        )
    _collect_joins(raw.get(_JOINS_KEY), SOURCE_KEY, spec, {SOURCE_ALIAS})

    # The reference documents `fields` as the preferred name and accepts
    # `dimensions` as its synonym, so a view may declare both.
    seen: Set[str] = set()
    for section in (_FIELDS_KEY, _DIMENSIONS_KEY):
        for entry in _named_entries(raw.get(section), spec):
            key = entry[_NAME_KEY].lower()
            if key in seen:
                spec.duplicate_field_names.append(entry[_NAME_KEY])
                continue
            seen.add(key)
            spec.dimensions.append(entry)
    spec.measures = _named_entries(raw.get(_MEASURES_KEY), spec)
    return spec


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
            spec.skipped_joins += 1
            continue
        key = name.lower()
        if key in seen:
            # A repeated name would merge two tables onto one alias.
            spec.shape_issues.append(f"join name {name!r} is used twice")
            spec.skipped_joins += 1
            continue
        seen.add(key)

        raw_source = join.get("source")
        if raw_source is not None and not isinstance(raw_source, str):
            spec.shape_issues.append(
                f"join {name!r} `source` is {type(raw_source).__name__}, expected str"
            )
        on = join.get("on")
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
                cardinality=cardinality if isinstance(cardinality, str) else None,
                raw=join,
            )
        )
        _collect_joins(join.get(_JOINS_KEY), key, spec, seen)


def _using_columns(
    join_name: str, using: object, spec: MetricViewSpec
) -> Optional[List[str]]:
    if not isinstance(using, list) or not using:
        return None
    if all(isinstance(column, str) and column for column in using):
        return list(using)
    spec.shape_issues.append(f"join {join_name!r} `using` has non-string entries")
    return None


def _named_entries(entries: object, spec: MetricViewSpec) -> List[Dict[str, Any]]:
    if not isinstance(entries, list):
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
