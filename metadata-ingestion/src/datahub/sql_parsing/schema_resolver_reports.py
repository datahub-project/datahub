from collections import Counter
from typing import TYPE_CHECKING, Dict, List, Optional, Tuple
from weakref import WeakKeyDictionary

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph
    from datahub.sql_parsing.schema_resolver import SchemaResolver, SchemaResolverReport

_MAX_PRINTED_RESOLVERS = 10

# For each graph, by the report's id because resolvers can share one: the report and
# the names of the resolvers that count into it.
_reports_by_graph: "WeakKeyDictionary[DataHubGraph, Dict[int, Tuple[SchemaResolverReport, List[str]]]]" = WeakKeyDictionary()


def record_schema_resolver(graph: "DataHubGraph", resolver: "SchemaResolver") -> None:
    instance = f", {resolver.platform_instance}" if resolver.platform_instance else ""
    name = f"{resolver.platform}{instance} ({resolver.env})"
    _, names = _reports_by_graph.setdefault(graph, {}).setdefault(
        id(resolver.report), (resolver.report, [])
    )
    if name not in names:
        names.append(name)


def collect_schema_resolver_reports(
    graph: Optional["DataHubGraph"],
) -> Dict[str, "SchemaResolverReport"]:
    """The reports of the resolvers `make_schema_resolver` built for `graph`, by name.

    Most table lookups first."""
    if graph is None:
        return {}
    reports: Dict[str, "SchemaResolverReport"] = {}
    seen: Counter[str] = Counter()
    # A copy: a parse still running in another thread can record a resolver.
    for report, names in list(_reports_by_graph.get(graph, {}).values()):
        name = " + ".join(names)
        seen[name] += 1
        reports[name if seen[name] == 1 else f"{name} #{seen[name]}"] = report
    return dict(
        sorted(
            reports.items(), key=lambda item: item[1].num_table_lookups, reverse=True
        )
    )


def printable_schema_resolver_reports(
    graph: Optional["DataHubGraph"],
) -> Dict[str, object]:
    """The first reports of `collect_schema_resolver_reports`, and how many are left out."""
    reports = list(collect_schema_resolver_reports(graph).items())
    printable: Dict[str, object] = {
        name: report.as_obj() for name, report in reports[:_MAX_PRINTED_RESOLVERS]
    }
    if len(reports) > _MAX_PRINTED_RESOLVERS:
        printable["not shown"] = f"{len(reports) - _MAX_PRINTED_RESOLVERS} more"
    return printable
