import random
from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Dict, Iterator, List, Literal, Optional
from weakref import WeakKeyDictionary

from datahub.configuration.env_vars import LookupVersion
from datahub.ingestion.api.report import Report
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.stats_collections import TopKDict

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

# This module must not import sqlglot: every pipeline imports it, and a base install
# has no SQL parser.

CasingRule = Literal[
    "exact_casing_with_schema",
    "only_casing",
    "only_casing_with_schema",
    "lowercase_casing",
    "no_casing_chosen",
]


@dataclass
class SchemaResolverReport(Report):
    """Report class for tracking SchemaResolver cache performance."""

    num_schema_cache_hits: int = 0
    num_schema_cache_misses: int = 0
    # v1 batch fetches by URN that failed; their URNs stay cached without a schema.
    num_v1_fetch_failures: int = 0

    lookup_version: LookupVersion = "v1"
    # How each v2 answer was decided, by rule name (see `_AliasLookup._pick`).
    v2_rule_counts: TopKDict[CasingRule, int] = field(
        default_factory=lambda: TopKDict(int)
    )
    num_v2_searches: int = 0
    num_v2_search_failures: int = 0
    # Shadow mode only: v2 errors, which v1's answer survives.
    num_v2_errors: int = 0

    # The counters below count each table once, as the SQL spells it, on its first
    # lookup that completes in a resolver; a resolver rebuilt for the same tables
    # counts them again.
    # Shadow only: tables compared, and where v2's answer differs from v1's: one
    # found a schema and the other did not, or both did on different URNs. Two
    # answers without a schema are no difference, whatever their URNs. Samples read
    # "v1_urn -> v2_urn (rule)". A table whose v1 fetch or v2 search failed is not
    # compared but counted in num_v2_comparisons_skipped.
    num_v2_comparisons: int = 0
    num_v2_found_v1_missed: int = 0
    v2_found_v1_missed: LossyList[str] = field(default_factory=LossyList)
    num_v1_found_v2_missed: int = 0
    v1_found_v2_missed: LossyList[str] = field(default_factory=LossyList)
    num_v2_picked_other_dataset: int = 0
    v2_picked_other_dataset: LossyList[str] = field(default_factory=LossyList)
    num_v2_comparisons_skipped: int = 0
    # Shadow and v2: v2 picked a casing without a schema while another casing
    # had one, also after a failed search. Samples read "sql_urn -> v2_urn (rule)".
    num_v2_picked_schemaless_over_schema: int = 0
    v2_picked_schemaless_over_schema: LossyList[str] = field(default_factory=LossyList)


# The reports of the resolvers built for each graph, by id: resolvers can share one.
_reports_by_graph: "WeakKeyDictionary[DataHubGraph, Dict[int, SchemaResolverReport]]" = WeakKeyDictionary()


def record_schema_resolver_report(
    graph: "DataHubGraph", report: SchemaResolverReport
) -> None:
    _reports_by_graph.setdefault(graph, {})[id(report)] = report


def collect_schema_resolver_report(
    graph: Optional["DataHubGraph"], *, shown_in: Optional[Report] = None
) -> Optional[SchemaResolverReport]:
    """The merged counters of the resolvers built for `graph`, or None without any.

    Leaves out the reports that `shown_in` already contains."""
    if graph is None:
        return None
    shown = {id(report) for report in _resolver_reports_in(shown_in)}
    reports = [
        report
        for report_id, report in list(_reports_by_graph.get(graph, {}).items())
        if report_id not in shown
    ]
    if not reports:
        return None
    return _merge(reports)


def _merge(reports: List[SchemaResolverReport]) -> SchemaResolverReport:
    # The graph decides the version, so all its resolvers run the same one.
    merged = SchemaResolverReport(lookup_version=reports[0].lookup_version)
    for name in (f.name for f in fields(merged) if f.name != "lookup_version"):
        total = getattr(merged, name)
        values = [getattr(report, name) for report in reports]
        if type(total) is int:
            setattr(merged, name, sum(values))
        elif isinstance(total, TopKDict):
            for counts in values:
                for key, count in list(counts.items()):
                    total[key] += count
        elif isinstance(total, LossyList):
            # Drawn from all resolvers at once, so that the first does not fill the list.
            samples = [sample for value in values for sample in value]
            total.extend(random.sample(samples, min(len(samples), total.max_elements)))
            total.set_total(sum(len(value) for value in values))
        else:
            raise TypeError(f"Cannot merge {name} of type {type(total).__name__}")
    return merged


def _resolver_reports_in(value: object) -> Iterator[SchemaResolverReport]:
    """The resolver reports `Report.as_obj` prints for `value`."""
    if isinstance(value, SchemaResolverReport):
        yield value
    elif isinstance(value, Report):
        for name, attribute in vars(value).items():
            if not name.startswith("_"):
                yield from _resolver_reports_in(attribute)
