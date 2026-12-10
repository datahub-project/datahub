from datetime import datetime, timezone
from typing import Any, Dict, List, Sequence, Set, Union

from datahub.ingestion.source.snowflake.stored_proc_lineage import (
    StoredProcCall,
    StoredProcLineageTracker,
)
from datahub.metadata.schema_classes import (
    QueryPropertiesClass,
    QuerySubjectsClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import CorpUserUrn
from datahub.sql_parsing.sql_parsing_aggregator import (
    PreparsedQuery,
    SqlParsingAggregator,
)

# Reused test constants
_PLATFORM = "snowflake"
_ROOT_QUERY_ID = "sp_root_123"

_STORED_PROC_CALL = StoredProcCall(
    snowflake_root_query_id=_ROOT_QUERY_ID,
    query_text="CALL analytics.user_analysis_proc();",
    timestamp=datetime(2023, 1, 1, 12, 0, 0),
    user=CorpUserUrn("analyst"),
    default_db="ANALYTICS_DB",
    default_schema="PUBLIC",
)

_RELATED_QUERY = PreparsedQuery(
    query_id="query_456",
    query_text="SELECT * FROM users",
    upstreams=["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.users,PROD)"],
    downstream="urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.results,PROD)",
    query_count=1,
    user=CorpUserUrn("analyst"),
    timestamp=datetime(2023, 1, 1, 12, 0, 0),
    extra_info={"snowflake_root_query_id": _ROOT_QUERY_ID},
)


def test_stored_procedure_call_tracking_increments_counter() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        tracker.add_stored_proc_call(_STORED_PROC_CALL)

        assert tracker.report.num_stored_proc_calls == 1
        assert _ROOT_QUERY_ID in tracker._stored_proc_execution_lineage


def test_related_query_with_matching_root_id_links_successfully() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        tracker.add_stored_proc_call(_STORED_PROC_CALL)

        result = tracker.add_related_query(_RELATED_QUERY)

        assert result is True
        execution = tracker._stored_proc_execution_lineage[_ROOT_QUERY_ID]
        assert execution.inputs == _RELATED_QUERY.upstreams
        assert execution.outputs == [_RELATED_QUERY.downstream]


def test_unrelated_query_returns_false() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        result = tracker.add_related_query(_RELATED_QUERY)
        assert result is False


def test_query_without_extra_info_returns_false() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        tracker.add_stored_proc_call(_STORED_PROC_CALL)

        query = PreparsedQuery(
            query_id="query_789",
            query_text="SELECT 1",
            upstreams=[],
            downstream=None,
            query_count=1,
            user=CorpUserUrn("test"),
            timestamp=datetime(2023, 1, 1, 12, 0, 0),
            extra_info=None,
        )

        result = tracker.add_related_query(query)
        assert result is False


def test_lineage_entries_built_with_correct_attributes() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        tracker.add_stored_proc_call(_STORED_PROC_CALL)
        tracker.add_related_query(_RELATED_QUERY)

        entries = list(tracker.build_merged_lineage_entries())

        assert len(entries) == 1
        entry = entries[0]
        assert entry.query_text == _STORED_PROC_CALL.query_text
        assert entry.upstreams == _RELATED_QUERY.upstreams
        assert entry.downstream == _RELATED_QUERY.downstream


def test_stored_procedure_without_inputs_skipped() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        tracker.add_stored_proc_call(_STORED_PROC_CALL)

        entries = list(tracker.build_merged_lineage_entries())

        assert len(entries) == 0
        assert tracker.report.num_stored_proc_calls_with_no_inputs == 1


def test_stored_procedure_without_outputs_skipped() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        tracker.add_stored_proc_call(_STORED_PROC_CALL)

        query = PreparsedQuery(
            query_id="query_no_output",
            query_text="SELECT * FROM source",
            upstreams=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.source,PROD)"
            ],
            downstream=None,
            query_count=1,
            user=CorpUserUrn("test"),
            timestamp=datetime(2023, 1, 1, 12, 0, 0),
            extra_info={"snowflake_root_query_id": _ROOT_QUERY_ID},
        )

        tracker.add_related_query(query)
        entries = list(tracker.build_merged_lineage_entries())

        assert len(entries) == 0
        assert tracker.report.num_stored_proc_calls_with_no_outputs == 1


# --- Lineage correctness for multi-statement procedures -----------------------
#
# These helpers replay a procedure's audit-log rows the way
# SnowflakeQueriesExtractor.get_workunits_internal does: the CALL goes to the
# tracker only, every child query goes to both the tracker and the aggregator,
# and the tracker's merged entries are added to the aggregator last.

_TS = datetime(2023, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.{name},PROD)"


def _proc_call(
    root_id: str, query_text: str = "CALL db.schema.etl_proc();"
) -> StoredProcCall:
    return StoredProcCall(
        snowflake_root_query_id=root_id,
        query_text=query_text,
        timestamp=_TS,
        user=CorpUserUrn("etl_user"),
        default_db="DB",
        default_schema="SCHEMA",
    )


def _child_query(
    root_id: str, upstreams: List[str], downstream: str, query_id: str
) -> PreparsedQuery:
    return PreparsedQuery(
        query_id=query_id,
        query_text=f"INSERT INTO {downstream} SELECT * FROM {', '.join(upstreams)}",
        upstreams=upstreams,
        downstream=downstream,
        query_count=1,
        user=CorpUserUrn("etl_user"),
        timestamp=_TS,
        extra_info={"snowflake_root_query_id": root_id},
    )


def _make_aggregator() -> SqlParsingAggregator:
    # Mirrors the lineage-relevant flags SnowflakeQueriesExtractor passes.
    return SqlParsingAggregator(
        platform=_PLATFORM,
        generate_lineage=True,
        generate_queries=True,
        generate_usage_statistics=False,
        generate_query_usage_statistics=False,
        generate_operations=False,
        format_queries=False,
    )


def _replay(
    tracker: StoredProcLineageTracker,
    aggregator: SqlParsingAggregator,
    events: Sequence[Union[StoredProcCall, PreparsedQuery]],
) -> None:
    for event in events:
        if isinstance(event, StoredProcCall):
            tracker.add_stored_proc_call(event)
            continue
        tracker.add_related_query(event)
        aggregator.add(event)
    for entry in tracker.build_merged_lineage_entries():
        aggregator.add(entry)


def _emitted_upstreams(aggregator: SqlParsingAggregator) -> Dict[str, Set[str]]:
    result: Dict[str, Set[str]] = {}
    for mcp in aggregator.gen_metadata():
        if isinstance(mcp.aspect, UpstreamLineageClass):
            assert mcp.entityUrn is not None
            result.setdefault(mcp.entityUrn, set()).update(
                u.dataset for u in mcp.aspect.upstreams
            )
    return result


_ROOT_A = "sp_root_a"
_MULTI_STATEMENT_PROC: List[Union[StoredProcCall, PreparsedQuery]] = [
    _proc_call(_ROOT_A),
    _child_query(_ROOT_A, [_urn("raw_a")], _urn("stage_a"), "q_stage_a"),
    _child_query(_ROOT_A, [_urn("stage_a")], _urn("final_b"), "q_final_b"),
    _child_query(_ROOT_A, [_urn("control_tbl")], _urn("audit_log"), "q_audit_log"),
]


def test_proc_lineage_entry_has_only_upstreams_of_statements_writing_that_output() -> (
    None
):
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        for event in _MULTI_STATEMENT_PROC:
            if isinstance(event, StoredProcCall):
                tracker.add_stored_proc_call(event)
            else:
                tracker.add_related_query(event)

        upstreams_by_output: Dict[str, Set[str]] = {}
        for entry in tracker.build_merged_lineage_entries():
            assert entry.downstream is not None
            upstreams_by_output.setdefault(entry.downstream, set()).update(
                entry.upstreams
            )

    assert upstreams_by_output == {
        _urn("stage_a"): {_urn("raw_a")},
        _urn("final_b"): {_urn("stage_a")},
        _urn("audit_log"): {_urn("control_tbl")},
    }


def test_proc_lineage_does_not_make_table_its_own_upstream() -> None:
    with (
        StoredProcLineageTracker(platform=_PLATFORM) as tracker,
        _make_aggregator() as aggregator,
    ):
        _replay(tracker, aggregator, _MULTI_STATEMENT_PROC)
        emitted = _emitted_upstreams(aggregator)

    assert _urn("stage_a") not in emitted[_urn("stage_a")]
    assert emitted[_urn("audit_log")] == {_urn("control_tbl")}


def test_repeated_statement_in_one_execution_is_not_duplicated() -> None:
    sources = [_urn("src_1"), _urn("src_2"), _urn("src_3")]
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        tracker.add_stored_proc_call(_proc_call(_ROOT_A))
        for i in range(50):
            tracker.add_related_query(
                _child_query(_ROOT_A, sources, _urn("target"), f"q_loop_{i}")
            )
        entries = list(tracker.build_merged_lineage_entries())

    # One distinct statement shape -> one lineage entry with three upstreams.
    assert len(entries) == 1
    assert sorted(entries[0].upstreams) == sorted(sources)


def test_proc_lineage_work_is_linear_in_repeated_statements() -> None:
    def upstream_refs_handed_to_aggregator(iterations: int) -> int:
        with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
            tracker.add_stored_proc_call(_proc_call(_ROOT_A))
            for i in range(iterations):
                tracker.add_related_query(
                    _child_query(
                        _ROOT_A,
                        [_urn("src_1"), _urn("src_2"), _urn("src_3")],
                        _urn("target"),
                        f"q_loop_{i}",
                    )
                )
            return sum(len(e.upstreams) for e in tracker.build_merged_lineage_entries())

    # Doubling the loop count must not grow the output; on the buggy path it
    # grows quadratically (x4).
    assert upstream_refs_handed_to_aggregator(50) == upstream_refs_handed_to_aggregator(
        100
    )


def test_interleaved_executions_do_not_reserialize_execution_per_child_query() -> None:
    num_executions = 1000  # more than the FileBackedDict's default cache (900)
    statements_per_execution = 6

    def serialised_bytes_per_round(tracker: StoredProcLineageTracker) -> List[int]:
        lineage_dict = tracker._stored_proc_execution_lineage
        original = lineage_dict.serializer
        counter = {"bytes": 0, "calls": 0}

        def counting_serializer(value: Any) -> bytes:
            out = original(value)
            assert isinstance(out, bytes)
            counter["bytes"] += len(out)
            counter["calls"] += 1
            return out

        lineage_dict.serializer = counting_serializer

        for e in range(num_executions):
            tracker.add_stored_proc_call(_proc_call(f"root_{e}"))

        # The audit log is ordered by start time, so statements of concurrent
        # executions arrive round-robin.
        per_round: List[int] = []
        for stmt in range(statements_per_execution):
            before = counter["bytes"]
            for e in range(num_executions):
                tracker.add_related_query(
                    _child_query(
                        f"root_{e}",
                        [_urn(f"src_{e}_{stmt}_{k}") for k in range(5)],
                        _urn(f"tgt_{e}_{stmt}"),
                        f"q_{e}_{stmt}",
                    )
                )
            per_round.append((counter["bytes"] - before) // num_executions)
        return per_round

    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        per_round = serialised_bytes_per_round(tracker)

    # Tracking a child query should not cost a full re-pickle of an ever-growing
    # execution record.
    assert per_round[-1] <= per_round[0], per_round


def test_single_cached_execution_is_never_serialised() -> None:
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        lineage_dict = tracker._stored_proc_execution_lineage
        original = lineage_dict.serializer
        calls = []

        def counting_serializer(value: Any) -> Any:
            calls.append(1)
            return original(value)

        lineage_dict.serializer = counting_serializer
        tracker.add_stored_proc_call(_proc_call(_ROOT_A))
        for i in range(200):
            tracker.add_related_query(
                _child_query(_ROOT_A, [_urn(f"s{i}")], _urn(f"t{i}"), f"q{i}")
            )
        assert calls == []


def test_repeated_executions_of_same_proc_keep_each_executions_lineage() -> None:
    call_text = "CALL db.schema.load_proc();"
    events: List[Union[StoredProcCall, PreparsedQuery]] = [
        _proc_call("exec_1", call_text),
        _proc_call("exec_2", call_text),
    ]
    with StoredProcLineageTracker(platform=_PLATFORM) as tracker:
        for event in events:
            assert isinstance(event, StoredProcCall)
            tracker.add_stored_proc_call(event)
        tracker.add_related_query(
            _child_query("exec_1", [_urn("day_1")], _urn("target"), "q_exec_1")
        )
        tracker.add_related_query(
            _child_query("exec_2", [_urn("day_2")], _urn("target"), "q_exec_2")
        )
        entries = list(tracker.build_merged_lineage_entries())

    # Two executions -> two lineage entries the aggregator can tell apart.
    assert len({e.query_id for e in entries}) == 2


def test_repeated_executions_of_same_proc_keep_each_executions_query_subjects() -> None:
    # Dataset-level lineage survives a collision because each child query also
    # reaches the aggregator; what is lost is the CALL's Query entity, which
    # only lists the last execution's inputs.
    call_text = "CALL db.schema.load_proc();"
    events: List[Union[StoredProcCall, PreparsedQuery]] = [
        _proc_call("exec_1", call_text),
        _child_query("exec_1", [_urn("day_1")], _urn("target"), "q_exec_1"),
        _proc_call("exec_2", call_text),
        _child_query("exec_2", [_urn("day_2")], _urn("target"), "q_exec_2"),
    ]
    with (
        StoredProcLineageTracker(platform=_PLATFORM) as tracker,
        _make_aggregator() as aggregator,
    ):
        _replay(tracker, aggregator, events)
        mcps = list(aggregator.gen_metadata())

    call_query_urns = {
        mcp.entityUrn
        for mcp in mcps
        if isinstance(mcp.aspect, QueryPropertiesClass)
        and mcp.aspect.statement.value == call_text
    }
    call_query_subjects = {
        subject.entity
        for mcp in mcps
        if mcp.entityUrn in call_query_urns
        and isinstance(mcp.aspect, QuerySubjectsClass)
        for subject in mcp.aspect.subjects
    }
    assert {_urn("day_1"), _urn("day_2")} <= call_query_subjects
