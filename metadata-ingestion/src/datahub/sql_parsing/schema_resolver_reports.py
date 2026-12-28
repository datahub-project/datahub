from collections import Counter
from typing import TYPE_CHECKING, Dict, List, Optional, Tuple
from weakref import WeakKeyDictionary

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph
    from datahub.sql_parsing.schema_resolver import SchemaResolver, SchemaResolverReport

# This module must not import sqlglot at runtime, and so not schema_resolver: every
# pipeline imports it, and a base install has no SQL parser.

_MAX_PRINTED_RESOLVERS = 10

# For each graph, by id: a report and the names of the resolvers that count into it.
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
    """The report of every resolver built for `graph`, by name, most table lookups first."""
    if graph is None:
        return {}
    reports: Dict[str, "SchemaResolverReport"] = {}
    seen: Counter[str] = Counter()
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
    """The first reports of `collect_schema_resolver_reports`, without zeros and empty lists."""
    reports = list(collect_schema_resolver_reports(graph).items())
    printable: Dict[str, object] = {
        name: {key: value for key, value in report.as_obj().items() if value}
        for name, report in reports[:_MAX_PRINTED_RESOLVERS]
    }
    if len(reports) > _MAX_PRINTED_RESOLVERS:
        printable["not shown"] = f"{len(reports) - _MAX_PRINTED_RESOLVERS} more"
    return printable
