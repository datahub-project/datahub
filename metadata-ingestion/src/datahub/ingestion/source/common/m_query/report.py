from dataclasses import dataclass, field
from typing import Iterable, List, Sequence, Set, Tuple, TypeVar

from datahub.ingestion.api.source import SourceReport
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.perf_timer import PerfTimer

_OverrideT = TypeVar("_OverrideT")


@dataclass
class MQueryLineageReport(SourceReport):
    # The engine's reporter type: the counters below plus SourceReport's
    # warning/info. Deriving from SourceReport (rather than pairing a counter
    # mixin with a Protocol that re-declares every counter) gives one source of
    # truth for the counters. A connector report inherits this alongside its
    # usual base (e.g. StaleEntityRemovalSourceReport); both share SourceReport
    # so the MRO stays linear.
    m_query_parse_timer: PerfTimer = field(default_factory=PerfTimer)
    m_query_parse_attempts: int = 0
    m_query_parse_successes: int = 0
    m_query_parse_timeouts: int = 0
    m_query_native_query_skipped: int = 0
    # Expressions that reached the parser but are not M-Query at all
    # (e.g. DAX computed-table expressions, empty strings, label rows).
    # These fail with MQueryParseError but are expected and logged at INFO.
    m_query_non_mquery_expressions: int = 0
    # Genuine M-Query expressions that the parser could not handle.
    m_query_parse_unknown_errors: int = 0
    m_query_resolver_errors: int = 0
    m_query_resolver_no_lineage: int = 0
    m_query_resolver_successes: int = 0
    # Per EXTERNAL_QUERY connection (not per upstream table URN).
    m_query_external_query_connections_resolved: int = 0
    m_query_external_query_connections_unmapped: int = 0
    m_query_external_query_failures: int = 0
    # Indexes into athena_table_platform_override of overrides that matched at
    # least one upstream (whether or not a higher-priority entry won); used to warn
    # once per run about overrides that never matched.
    # The leading underscore keeps these meaningless indexes out of the report.
    _athena_table_platform_overrides_matched: Set[int] = field(default_factory=set)
    # Native-SQL column lineage whose output column is not a source column of
    # the model table (a calculated column, or a column the model dropped).
    cll_dropped_not_a_source_column: int = 0
    cll_dropped_columns: LossyList[str] = field(default_factory=LossyList)
    # PowerPlatform.Dataflows / PowerBI.Dataflows navigations without a
    # literal dataflowId or entity step.
    dataflow_references_unresolved: int = 0
    # Fabric endpoint queries in a shape not mapped to OneLake (Sql.Databases
    # navigation, a navigation without Item, an unqualified native-query
    # table); per table.
    fabric_endpoint_m_shapes_unsupported: int = 0
    # (table, server, reason) shapes already counted: a model mapped from its
    # workspace, a report and a tile is parsed once per mapping.
    _fabric_endpoint_m_shapes_seen: Set[Tuple[str, str, str]] = field(
        default_factory=set
    )

    def report_fabric_endpoint_m_shape_unsupported(
        self, table: str, server: str, reason: str, message: str
    ) -> None:
        key = (table, server, reason)
        if key in self._fabric_endpoint_m_shapes_seen:
            return
        self._fabric_endpoint_m_shapes_seen.add(key)
        self.fabric_endpoint_m_shapes_unsupported += 1
        self.warning(
            title="Fabric Endpoint M Shape Unsupported",
            message=message,
            context=f"table={table}, server={server}, reason={reason}",
        )

    def report_athena_overrides_matched(self, indexes: Iterable[int]) -> None:
        self._athena_table_platform_overrides_matched.update(indexes)

    def unmatched_athena_overrides(
        self, overrides: Sequence[_OverrideT]
    ) -> List[_OverrideT]:
        return [
            override
            for index, override in enumerate(overrides)
            if index not in self._athena_table_platform_overrides_matched
        ]
