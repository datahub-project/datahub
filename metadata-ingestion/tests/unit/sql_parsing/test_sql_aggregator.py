import contextlib
import functools
import json
import os
import pathlib
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest
import time_machine

from datahub.configuration.datetimes import parse_user_datetime
from datahub.configuration.time_window_config import BucketDuration, get_time_bucket
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.sink.file import write_metadata_file
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig
from datahub.metadata.schema_classes import (
    DatasetUsageStatisticsClass,
    OperationClass,
    QueryPropertiesClass,
    QueryUsageStatisticsClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import CorpUserUrn, DatasetUrn, QueryUrn, SchemaFieldUrn
from datahub.sql_parsing.sql_parsing_aggregator import (
    KnownQueryLineageInfo,
    ObservedQuery,
    PreparsedQuery,
    QueryLogSetting,
    SqlParsingAggregator,
    TableRename,
    TableSwap,
)
from datahub.sql_parsing.sql_parsing_common import QueryType
from datahub.sql_parsing.sqlglot_lineage import (
    ColumnLineageInfo,
    ColumnRef,
    DownstreamColumnRef,
    SqlParsingDebugInfo,
    SqlParsingResult,
)
from datahub.testing import mce_helpers
from datahub.utilities.file_backed_collections import FileBackedCounter
from tests.test_helpers.click_helpers import run_datahub_cmd

RESOURCE_DIR = pathlib.Path(__file__).parent / "aggregator_goldens"
FROZEN_TIME = "2024-02-06T01:23:45Z"

check_goldens_stream = functools.partial(
    mce_helpers.check_goldens_stream, ignore_order=False
)


def _ts(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=timezone.utc)


def make_basic_aggregator(store: bool = False) -> SqlParsingAggregator:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
        query_log=QueryLogSetting.STORE_ALL if store else QueryLogSetting.DISABLED,
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo as select a, b from bar",
            default_db="dev",
            default_schema="public",
        )
    )

    return aggregator


def test_delete_is_not_counted_as_column_lineage_failure() -> None:
    aggregator = make_basic_aggregator()

    aggregator.add_observed_query(
        ObservedQuery(
            query="delete from foo where a = 1",
            default_db="dev",
            default_schema="public",
        )
    )

    assert aggregator.report.num_observed_queries_failed == 0
    assert aggregator.report.num_observed_queries_column_failed == 0


@time_machine.travel(FROZEN_TIME, tick=False)
def test_basic_lineage(pytestconfig: pytest.Config, tmp_path: pathlib.Path) -> None:
    aggregator = make_basic_aggregator()
    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_basic_lineage.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_aggregator_dump(pytestconfig: pytest.Config, tmp_path: pathlib.Path) -> None:
    # Validates the query log storage + extraction functionality.
    aggregator = make_basic_aggregator(store=True)
    aggregator.close()

    query_log_db = aggregator.report.query_log_path
    assert query_log_db is not None

    run_datahub_cmd(["check", "extract-sql-agg-log", query_log_db])

    output_json_dir = pathlib.Path(query_log_db).with_suffix("")
    assert (
        len(list(output_json_dir.glob("*.json"))) > 5
    )  # 5 is arbitrary, but should have at least a couple tables
    query_log_json = output_json_dir / "stored_queries.json"
    mce_helpers.check_golden_file(
        pytestconfig, query_log_json, RESOURCE_DIR / "test_basic_lineage_query_log.json"
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_overlapping_inserts() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="insert into downstream (a, b) select a, b from upstream1",
            default_db="dev",
            default_schema="public",
            timestamp=_ts(20),
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="insert into downstream (a, c) select a, c from upstream2",
            default_db="dev",
            default_schema="public",
            timestamp=_ts(25),
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_overlapping_inserts.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_temp_table() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn("redshift", "dev.public.bar").urn(),
        {"a": "int", "b": "int", "c": "int"},
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo as select a, 2*b as b from bar",
            default_db="dev",
            default_schema="public",
            session_id="session1",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create temp table foo as select a, b+c as c from bar",
            default_db="dev",
            default_schema="public",
            session_id="session2",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo_session2 as select * from foo",
            default_db="dev",
            default_schema="public",
            session_id="session2",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo_session3 as select * from foo",
            default_db="dev",
            default_schema="public",
            session_id="session3",
        )
    )

    # foo_session2 should come from bar (via temp table foo), have columns a and c, and depend on bar.{a,b,c}
    # foo_session3 should come from foo, have columns a and b, and depend on bar.b

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_temp_table.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_multistep_temp_table() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create table #temp1 as select a, 2*b as b from upstream1",
            default_db="dev",
            default_schema="public",
            session_id="session1",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table #temp2 as select b, c from upstream2",
            default_db="dev",
            default_schema="public",
            session_id="session1",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create temp table staging_foo as select up1.a, up1.b, up2.c from #temp1 up1 left join #temp2 up2 on up1.b = up2.b where up1.b > 0",
            default_db="dev",
            default_schema="public",
            session_id="session1",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="insert into table prod_foo\nselect * from staging_foo",
            default_db="dev",
            default_schema="public",
            session_id="session1",
        )
    )

    mcps = list(aggregator.gen_metadata())

    # Extra check to make sure that the report is populated correctly.
    report = aggregator.report
    assert len(report.queries_with_temp_upstreams) == 1
    assert (
        len(
            report.queries_with_temp_upstreams[
                "composite_48c238412066895ccad5d27f9425ce969b2c0633203627eb476d0c9e5357825a"
            ]
        )
        == 4
    )
    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_multistep_temp_table.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_overlapping_inserts_from_temp_tables() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    report = aggregator.report

    # The "all_returns" table is populated from "#stage_in_person_returns" and "#stage_online_returns".
    # #stage_in_person_returns is populated from "in_person_returns" and "customer".
    # #stage_online_returns is populated from "online_returns", "customer", and "online_survey".

    aggregator.add_observed_query(
        ObservedQuery(
            query="create table #stage_in_person_returns as select ipr.customer_id, customer.customer_email, ipr.return_date "
            "from in_person_returns ipr "
            "left join customer on in_person_returns.customer_id = customer.customer_id",
            default_db="dev",
            default_schema="public",
            session_id="1234",
        )
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create table #stage_online_returns as select online_ret.customer_id, customer.customer_email, online_ret.return_date, online_survey.return_reason "
            "from online_returns online_ret "
            "left join customer on online_ret.customer_id = customer.customer_id "
            "left join online_survey on online_ret.customer_id = online_survey.customer_id and online_ret.return_id = online_survey.event_id",
            default_db="dev",
            default_schema="public",
            session_id="2323",
        )
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="insert into all_returns (customer_id, customer_email, return_date) select customer_id, customer_email, return_date from #stage_in_person_returns",
            default_db="dev",
            default_schema="public",
            session_id="1234",
        )
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="insert into all_returns (customer_id, customer_email, return_date, return_reason) select customer_id, customer_email, return_date, return_reason from #stage_online_returns",
            default_db="dev",
            default_schema="public",
            session_id="2323",
        )
    )

    # We only have one create temp table, but the same insert command from multiple sessions.
    # This should get ignored.
    assert len(report.queries_with_non_authoritative_session) == 0
    aggregator.add_observed_query(
        ObservedQuery(
            query="insert into all_returns (customer_id, customer_email, return_date, return_reason) select customer_id, customer_email, return_date, return_reason from #stage_online_returns",
            default_db="dev",
            default_schema="public",
            session_id="5435",
        )
    )
    assert len(report.queries_with_non_authoritative_session) == 1

    mcps = list(aggregator.gen_metadata())
    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_overlapping_inserts_from_temp_tables.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_aggregate_operations() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=False,
        generate_queries=True,
        generate_usage_statistics=False,
        generate_operations=True,
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo as select a, b from bar",
            default_db="dev",
            default_schema="public",
            timestamp=_ts(20),
            user=CorpUserUrn("user1"),
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo as select a, b from bar",
            default_db="dev",
            default_schema="public",
            timestamp=_ts(25),
            user=CorpUserUrn("user2"),
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo as select a, b+1 as b from bar",
            default_db="dev",
            default_schema="public",
            timestamp=_ts(26),
            user=CorpUserUrn("user3"),
        )
    )

    # The first query will basically be ignored, as it's a duplicate of the second one.

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_aggregate_operations.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_view_lineage() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
        query_log=QueryLogSetting.STORE_ALL,
    )

    aggregator.add_view_definition(
        view_urn=DatasetUrn("redshift", "dev.public.foo"),
        view_definition="create view foo as select a, b from bar",
        default_db="dev",
        default_schema="public",
    )

    aggregator._schema_resolver.add_raw_schema_info(
        urn=DatasetUrn("redshift", "dev.public.foo").urn(),
        schema_info={"a": "int", "b": "int"},
    )
    aggregator._schema_resolver.add_raw_schema_info(
        urn=DatasetUrn("redshift", "dev.public.bar").urn(),
        schema_info={"a": "int", "b": "int"},
    )

    # Because we have schema information, despite it being registered after the view definition,
    # the confidence score should be high.

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_view_lineage.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_known_lineage_mapping() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator.add_known_lineage_mapping(
        upstream_urn=DatasetUrn("redshift", "dev.public.bar").urn(),
        downstream_urn=DatasetUrn("redshift", "dev.public.foo").urn(),
    )
    aggregator.add_known_lineage_mapping(
        upstream_urn=DatasetUrn("s3", "bucket1/key1").urn(),
        downstream_urn=DatasetUrn("redshift", "dev.public.bar").urn(),
    )
    aggregator.add_known_lineage_mapping(
        upstream_urn=DatasetUrn("redshift", "dev.public.foo").urn(),
        downstream_urn=DatasetUrn("s3", "bucket2/key2").urn(),
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_known_lineage_mapping.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_column_lineage_deduplication() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="/* query 1 */ insert into foo (a, b, c) select a, b, c from bar",
            default_db="dev",
            default_schema="public",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="/* query 2 */ insert into foo (a, b) select a, b from bar",
            default_db="dev",
            default_schema="public",
        )
    )

    mcps = list(aggregator.gen_metadata())

    # In this case, the lineage for a and b is attributed to query 2, and
    # the lineage for c is attributed to query 1. Note that query 1 does
    # not get any credit for a and b, as they are already covered by query 2,
    # which came later and hence has higher precedence.

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_column_lineage_deduplication.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_add_known_query_lineage() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=True,
    )

    downstream_urn = DatasetUrn("redshift", "dev.public.foo").urn()
    upstream_urn = DatasetUrn("redshift", "dev.public.bar").urn()

    known_query_lineage = KnownQueryLineageInfo(
        query_text="insert into foo (a, b, c) select a, b, c from bar",
        downstream=downstream_urn,
        upstreams=[upstream_urn],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="a"),
                upstreams=[ColumnRef(table=upstream_urn, column="a")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="b"),
                upstreams=[ColumnRef(table=upstream_urn, column="b")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="c"),
                upstreams=[ColumnRef(table=upstream_urn, column="c")],
            ),
        ],
        timestamp=_ts(20),
        query_type=QueryType.INSERT,
    )

    aggregator.add_known_query_lineage(known_query_lineage)

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_add_known_query_lineage.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_table_rename() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn("redshift", "dev.public.foo").urn(),
        {"a": "int", "b": "int", "c": "int"},
    )

    # Register that foo_staging is renamed to foo.
    aggregator.add_table_rename(
        TableRename(
            original_urn=DatasetUrn("redshift", "dev.public.foo_staging").urn(),
            new_urn=DatasetUrn("redshift", "dev.public.foo").urn(),
        )
    )

    # Add an unrelated query.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table bar as select a, b from baz",
            default_db="dev",
            default_schema="public",
        )
    )

    # Add the query that created the staging table.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo_staging as select a, b from foo_dep",
            default_db="dev",
            default_schema="public",
        )
    )

    # Add the query that created the downstream from foo_staging table.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo_downstream as select a, b from foo_staging",
            default_db="dev",
            default_schema="public",
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_table_rename.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_table_rename_with_temp() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
        is_temp_table=lambda x: "staging" in x.lower(),
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn("redshift", "dev.public.foo").urn(),
        {"a": "int", "b": "int", "c": "int"},
    )

    # Register that foo_staging is renamed to foo.
    aggregator.add_table_rename(
        TableRename(
            original_urn=DatasetUrn("redshift", "dev.public.foo_staging").urn(),
            new_urn=DatasetUrn("redshift", "dev.public.foo").urn(),
            query="alter table dev.public.foo_staging rename to dev.public.foo",
        )
    )

    # Add an unrelated query.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table bar as select a, b from baz",
            default_db="dev",
            default_schema="public",
        )
    )

    # Add the query that created the staging table.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo_staging as select a, b from foo_dep",
            default_db="dev",
            default_schema="public",
        )
    )

    # Add the query that created the downstream from foo_staging table.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table foo_downstream as select a, b from foo_staging",
            default_db="dev",
            default_schema="public",
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_table_rename_with_temp.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_table_swap() -> None:
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn("snowflake", "dev.public.person_info").urn(),
        {"a": "int", "b": "int", "c": "int"},
    )

    # Add an unrelated query.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table bar as select a, b from baz",
            default_db="dev",
            default_schema="public",
        )
    )

    # Add the query that created the swap table initially.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="CREATE TABLE person_info_swap CLONE person_info;",
            upstreams=[DatasetUrn("snowflake", "dev.public.person_info").urn()],
            downstream=DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
        )
    )

    # Add the query that created the incremental table.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="CREATE TABLE person_info_incremental AS SELECT * from person_info_dep;",
            upstreams=[
                DatasetUrn("snowflake", "dev.public.person_info_dep").urn(),
            ],
            downstream=DatasetUrn(
                "snowflake", "dev.public.person_info_incremental"
            ).urn(),
        )
    )

    # Add the query that updated the swap table.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="INSERT INTO person_info_swap SELECT * from person_info_incremental;",
            upstreams=[
                DatasetUrn("snowflake", "dev.public.person_info_incremental").urn(),
            ],
            downstream=DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
        )
    )

    aggregator.add_table_swap(
        TableSwap(
            urn1=DatasetUrn("snowflake", "dev.public.person_info").urn(),
            urn2=DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
        )
    )

    # Add the query that is created from swap table.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="create table person_info_backup as select * from person_info_swap",
            upstreams=[
                DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
            ],
            downstream=DatasetUrn("snowflake", "dev.public.person_info_backup").urn(),
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_table_swap.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_table_swap_with_temp() -> None:
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
        is_temp_table=lambda x: "swap" in x.lower() or "incremental" in x.lower(),
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn("snowflake", "dev.public.person_info").urn(),
        {"a": "int", "b": "int", "c": "int"},
    )

    # Add an unrelated query.
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table bar as select a, b from baz",
            default_db="dev",
            default_schema="public",
        )
    )

    # Add the query that created the swap table initially.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="CREATE TABLE person_info_swap CLONE person_info;",
            upstreams=[DatasetUrn("snowflake", "dev.public.person_info").urn()],
            downstream=DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
            session_id="xxx",
            timestamp=_ts(10),
            column_lineage=[
                ColumnLineageInfo(
                    downstream=DownstreamColumnRef(
                        table=DatasetUrn(
                            "snowflake", "dev.public.person_info_swap"
                        ).urn(),
                        column="a",
                    ),
                    upstreams=[
                        ColumnRef(
                            table=DatasetUrn(
                                "snowflake", "dev.public.person_info"
                            ).urn(),
                            column="a",
                        )
                    ],
                )
            ],
        )
    )

    # Add the query that created the incremental table.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="CREATE TABLE person_info_incremental AS SELECT * from person_info_dep;",
            upstreams=[
                DatasetUrn("snowflake", "dev.public.person_info_dep").urn(),
            ],
            downstream=DatasetUrn(
                "snowflake", "dev.public.person_info_incremental"
            ).urn(),
            session_id="xxx",
            timestamp=_ts(20),
            column_lineage=[
                ColumnLineageInfo(
                    downstream=DownstreamColumnRef(
                        table=DatasetUrn(
                            "snowflake", "dev.public.person_info_incremental"
                        ).urn(),
                        column="a",
                    ),
                    upstreams=[
                        ColumnRef(
                            table=DatasetUrn(
                                "snowflake", "dev.public.person_info_dep"
                            ).urn(),
                            column="a",
                        )
                    ],
                )
            ],
        )
    )

    # Add the query that updated the swap table.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="INSERT INTO person_info_swap SELECT * from person_info_incremental;",
            upstreams=[
                DatasetUrn("snowflake", "dev.public.person_info_incremental").urn(),
            ],
            downstream=DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
            session_id="xxx",
            timestamp=_ts(30),
            column_lineage=[
                ColumnLineageInfo(
                    downstream=DownstreamColumnRef(
                        table=DatasetUrn(
                            "snowflake", "dev.public.person_info_swap"
                        ).urn(),
                        column="a",
                    ),
                    upstreams=[
                        ColumnRef(
                            table=DatasetUrn(
                                "snowflake", "dev.public.person_info_incremental"
                            ).urn(),
                            column="a",
                        )
                    ],
                )
            ],
        )
    )

    aggregator.add_table_swap(
        TableSwap(
            urn1=DatasetUrn("snowflake", "dev.public.person_info").urn(),
            urn2=DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
            session_id="xxx",
            timestamp=_ts(40),
        )
    )

    # Add the query that is created from swap table.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="create table person_info_backup as select * from person_info_swap",
            upstreams=[
                DatasetUrn("snowflake", "dev.public.person_info_swap").urn(),
            ],
            downstream=DatasetUrn("snowflake", "dev.public.person_info_backup").urn(),
            session_id="xxx",
            timestamp=_ts(50),
            column_lineage=[
                ColumnLineageInfo(
                    downstream=DownstreamColumnRef(
                        table=DatasetUrn(
                            "snowflake", "dev.public.person_info_backup"
                        ).urn(),
                        column="a",
                    ),
                    upstreams=[
                        ColumnRef(
                            table=DatasetUrn(
                                "snowflake", "dev.public.person_info_swap"
                            ).urn(),
                            column="a",
                        )
                    ],
                )
            ],
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_table_swap_with_temp.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_create_table_query_mcps() -> None:
    aggregator = SqlParsingAggregator(
        platform="bigquery",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=True,
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create or replace table `dataset.foo` (date_utc timestamp, revenue int);",
            default_db="dev",
            default_schema="public",
            timestamp=datetime.now(),
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_create_table_query_mcps.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_table_lineage_via_temp_table_disordered_add() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create table derived_from_foo as select * from foo",
            default_db="dev",
            default_schema="public",
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create temp table foo as select a, b+c as c from bar",
            default_db="dev",
            default_schema="public",
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR
        / "test_table_lineage_via_temp_table_disordered_add.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_basic_usage() -> None:
    frozen_timestamp = parse_user_datetime(FROZEN_TIME)
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=False,
        generate_usage_statistics=True,
        generate_operations=False,
        usage_config=BaseUsageConfig(
            start_time=get_time_bucket(frozen_timestamp, BucketDuration.DAY),
            end_time=frozen_timestamp,
        ),
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn("redshift", "dev.public.foo").urn(),
        {"a": "int", "b": "int", "c": "int"},
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="select * from foo",
            default_db="dev",
            default_schema="public",
            usage_multiplier=5,
            timestamp=frozen_timestamp,
            user=CorpUserUrn("user1"),
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="create table bar as select b+c as c from foo",
            default_db="dev",
            default_schema="public",
            timestamp=frozen_timestamp,
            user=CorpUserUrn("user2"),
        )
    )

    mcps = list(aggregator.gen_metadata())

    check_goldens_stream(
        outputs=mcps,
        golden_path=RESOURCE_DIR / "test_basic_usage.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.parametrize("count_in_usage", [False, True])
def test_count_in_usage_does_not_control_lineage_or_query_entity(
    count_in_usage: bool,
) -> None:
    timestamp = parse_user_datetime(FROZEN_TIME)
    start = get_time_bucket(timestamp, BucketDuration.DAY)
    upstream_urn = DatasetUrn("redshift", "dev.public.src").urn()
    downstream_urn = DatasetUrn("redshift", "dev.public.dst").urn()
    with SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_queries=True,
        generate_usage_statistics=True,
        generate_query_usage_statistics=True,
        generate_operations=False,
        usage_config=BaseUsageConfig(start_time=start, end_time=timestamp),
    ) as aggregator:
        aggregator.add_observed_query(
            ObservedQuery(
                query="insert into dst (a) select a from src",
                default_db="dev",
                default_schema="public",
                timestamp=timestamp,
                usage_multiplier=7,
                count_in_usage=count_in_usage,
            )
        )
        mcps = list(aggregator.gen_metadata())

    assert {
        mcp.entityUrn: [upstream.dataset for upstream in mcp.aspect.upstreams]
        for mcp in mcps
        if isinstance(mcp.aspect, UpstreamLineageClass)
    } == {downstream_urn: [upstream_urn]}
    [(query_urn, last_modified)] = [
        (mcp.entityUrn, mcp.aspect.lastModified.time)
        for mcp in mcps
        if isinstance(mcp.aspect, QueryPropertiesClass)
    ]
    assert query_urn is not None and query_urn.startswith("urn:li:query:")
    assert last_modified == int(timestamp.timestamp() * 1000)
    assert {
        mcp.entityUrn: mcp.aspect.totalSqlQueries
        for mcp in mcps
        if isinstance(mcp.aspect, DatasetUsageStatisticsClass)
    } == ({upstream_urn: 7} if count_in_usage else {})
    assert {
        mcp.entityUrn: mcp.aspect.queryCount
        for mcp in mcps
        if isinstance(mcp.aspect, QueryUsageStatisticsClass)
    } == ({query_urn: 7} if count_in_usage else {})


@time_machine.travel(FROZEN_TIME, tick=False)
def test_preparsed_redacted_query_text_emits_usage_but_no_query_entity() -> None:
    # Sources like Databricks Unity Catalog can lose SQL text to masking
    # (statement_text = "<REDACTED>") while still knowing lineage from
    # system.access.table_lineage. In that case we want table-level usage
    # stats to survive — dropping the query would silently zero out
    # totalSqlQueries — but we don't want a placeholder Query entity for
    # every masked statement. redacted_query_text=True is that opt-in.
    frozen_timestamp = parse_user_datetime(FROZEN_TIME)
    upstream_urn = DatasetUrn("redshift", "dev.public.foo").urn()

    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=False,
        generate_queries=True,
        generate_usage_statistics=True,
        generate_query_usage_statistics=True,
        generate_operations=False,
        usage_config=BaseUsageConfig(
            start_time=get_time_bucket(frozen_timestamp, BucketDuration.DAY),
            end_time=frozen_timestamp,
        ),
    )

    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="<REDACTED>",
            upstreams=[upstream_urn],
            timestamp=frozen_timestamp,
            user=CorpUserUrn("user1"),
            redacted_query_text=True,
        )
    )

    mcps = list(aggregator.gen_metadata())

    dataset_usage_mcps = [
        mcp for mcp in mcps if isinstance(mcp.aspect, DatasetUsageStatisticsClass)
    ]
    assert len(dataset_usage_mcps) == 1, (
        "table-level usage must be emitted so totalSqlQueries isn't silently "
        "zeroed for buckets whose queries are fully redacted"
    )
    usage_aspect = dataset_usage_mcps[0].aspect
    assert isinstance(usage_aspect, DatasetUsageStatisticsClass)
    assert usage_aspect.totalSqlQueries == 1
    assert usage_aspect.uniqueUserCount == 1

    query_mcps = [
        mcp
        for mcp in mcps
        if mcp.entityUrn and mcp.entityUrn.startswith("urn:li:query:")
    ]
    assert query_mcps == [], (
        "redacted_query_text must suppress Query-entity emission to avoid "
        "polluting the catalog with placeholder queries"
    )

    query_usage_mcps = [
        mcp for mcp in mcps if isinstance(mcp.aspect, QueryUsageStatisticsClass)
    ]
    assert query_usage_mcps == [], (
        "redacted_query_text must skip per-Query URN usage counters — those "
        "would reference a Query that was never emitted"
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_preparsed_redacted_query_text_still_emits_operation_and_lineage() -> None:
    # Redacted DML queries (INSERT/CREATE TABLE AS/...) must still populate the
    # downstream table's UpstreamLineage and Operation aspects — the lineage/
    # timestamp/actor come from system.access.table_lineage, not the SQL text.
    # The Query URN references in both aspects must be None to avoid dangling
    # pointers to a Query entity we intentionally didn't emit.
    frozen_timestamp = parse_user_datetime(FROZEN_TIME)
    upstream_urn = DatasetUrn("redshift", "dev.public.foo").urn()
    downstream_urn = DatasetUrn("redshift", "dev.public.bar").urn()

    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_queries=True,
        generate_usage_statistics=False,
        generate_query_usage_statistics=False,
        generate_operations=True,
    )

    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="<REDACTED>",
            upstreams=[upstream_urn],
            downstream=downstream_urn,
            timestamp=frozen_timestamp,
            user=CorpUserUrn("user1"),
            query_type=QueryType.INSERT,
            redacted_query_text=True,
        )
    )

    mcps = list(aggregator.gen_metadata())

    op_mcps = [
        mcp
        for mcp in mcps
        if mcp.entityUrn == downstream_urn and isinstance(mcp.aspect, OperationClass)
    ]
    assert len(op_mcps) == 1, (
        "operation MCP must be emitted for redacted DML so users still see "
        "table-write activity"
    )
    op_aspect = op_mcps[0].aspect
    assert isinstance(op_aspect, OperationClass)
    assert op_aspect.queries is None, (
        "operation must not reference a Query URN that was never emitted"
    )

    upstream_lineage_mcps = [
        mcp
        for mcp in mcps
        if mcp.entityUrn == downstream_urn
        and isinstance(mcp.aspect, UpstreamLineageClass)
    ]
    assert len(upstream_lineage_mcps) == 1
    upstream_aspect = upstream_lineage_mcps[0].aspect
    assert isinstance(upstream_aspect, UpstreamLineageClass)
    assert all(u.query is None for u in upstream_aspect.upstreams), (
        "upstream edges must not reference a Query URN that was never emitted"
    )

    query_entity_mcps = [
        mcp for mcp in mcps if isinstance(mcp.aspect, QueryPropertiesClass)
    ]
    assert query_entity_mcps == [], (
        "Query entity must not be emitted for redacted_query_text queries"
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_query_usage_stats_attributed_to_temp_table_composite_query() -> None:
    # Query usage counts are recorded per raw-statement fingerprint, but a query
    # fed by temp tables is emitted as a Query entity under a *composite*
    # fingerprint. The usage must land on that composite Query URN (the one the
    # lineage edges reference), otherwise per-query popularity is silently dropped
    # for every temp-table-fed target - the common ELT/dbt shape.
    frozen_timestamp = parse_user_datetime(FROZEN_TIME)
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_queries=True,
        generate_query_usage_statistics=True,
        generate_usage_statistics=False,
        generate_operations=False,
        usage_config=BaseUsageConfig(
            start_time=get_time_bucket(frozen_timestamp, BucketDuration.DAY),
            end_time=frozen_timestamp,
        ),
    )

    aggregator.add_observed_query(
        ObservedQuery(
            query="create temp table staging as select a, b from source_table",
            default_db="dev",
            default_schema="public",
            session_id="session1",
            timestamp=frozen_timestamp,
            user=CorpUserUrn("user1"),
        )
    )
    aggregator.add_observed_query(
        ObservedQuery(
            query="insert into prod_target select a, b from staging",
            default_db="dev",
            default_schema="public",
            session_id="session1",
            timestamp=frozen_timestamp,
            user=CorpUserUrn("user1"),
        )
    )

    mcps = list(aggregator.gen_metadata())

    # The temp-table session collapsed into exactly one composite query.
    composite_ids = list(aggregator.report.queries_with_temp_upstreams.keys())
    assert len(composite_ids) == 1
    composite_query_urn = QueryUrn(composite_ids[0]).urn()

    usage_mcps = [
        mcp for mcp in mcps if isinstance(mcp.aspect, QueryUsageStatisticsClass)
    ]

    # Usage lands on the composite Query - and only there. The raw component
    # statements must not surface as separate (orphan) Query entities carrying a
    # duplicate of the same usage.
    assert {mcp.entityUrn for mcp in usage_mcps} == {composite_query_urn}
    # The pipeline ran once, so the count reflects the base statement (not the sum
    # of the merged component statements, which would be > 1).
    usage_aspect = usage_mcps[0].aspect
    assert isinstance(usage_aspect, QueryUsageStatisticsClass)
    assert usage_aspect.queryCount == 1
    assert aggregator.report.num_query_usage_stats_generated == 1

    # The composite is the only Query entity emitted - the raw component statements
    # are subsumed, not emitted as separate (orphan) Query entities.
    query_entity_urns = {
        mcp.entityUrn
        for mcp in mcps
        if mcp.entityUrn and mcp.entityUrn.startswith("urn:li:query:")
    }
    assert query_entity_urns == {composite_query_urn}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_temp_table_composite_query_operations_and_repeated_execution() -> None:
    # With generate_operations=True, the operation aspect must reference the same
    # composite Query as lineage (not a raw component that is never emitted). And
    # when the base statement runs multiple times, queryCount reflects the base
    # execution count, not the sum of all merged component statements.
    frozen_timestamp = parse_user_datetime(FROZEN_TIME)
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_queries=True,
        generate_query_usage_statistics=True,
        generate_operations=True,
        generate_usage_statistics=False,
        usage_config=BaseUsageConfig(
            start_time=get_time_bucket(frozen_timestamp, BucketDuration.DAY),
            end_time=frozen_timestamp,
        ),
    )

    # The same create-temp + insert pipeline runs in two sessions, so the base
    # insert executes twice while the merged statements also each run twice.
    for session in ("session1", "session2"):
        aggregator.add_observed_query(
            ObservedQuery(
                query="create temp table staging as select a, b from source_table",
                default_db="dev",
                default_schema="public",
                session_id=session,
                timestamp=frozen_timestamp,
                user=CorpUserUrn("user1"),
            )
        )
        aggregator.add_observed_query(
            ObservedQuery(
                query="insert into prod_target select a, b from staging",
                default_db="dev",
                default_schema="public",
                session_id=session,
                timestamp=frozen_timestamp,
                user=CorpUserUrn("user1"),
            )
        )

    mcps = list(aggregator.gen_metadata())

    composite_ids = list(aggregator.report.queries_with_temp_upstreams.keys())
    assert len(composite_ids) == 1
    composite_query_urn = QueryUrn(composite_ids[0]).urn()

    # The operation on prod_target references the composite Query (matching
    # lineage), so the reference resolves to an emitted entity.
    prod_urn = DatasetUrn("redshift", "dev.public.prod_target").urn()
    op_queries = [
        mcp.aspect.queries
        for mcp in mcps
        if mcp.entityUrn == prod_urn and isinstance(mcp.aspect, OperationClass)
    ]
    assert op_queries
    assert all(queries == [composite_query_urn] for queries in op_queries)

    # queryCount reflects the base statement executed twice - not the sum of the
    # base plus the merged temp-loading statement (which would be 4).
    usage_mcps = [
        mcp for mcp in mcps if isinstance(mcp.aspect, QueryUsageStatisticsClass)
    ]
    assert {mcp.entityUrn for mcp in usage_mcps} == {composite_query_urn}
    usage_aspect = usage_mcps[0].aspect
    assert isinstance(usage_aspect, QueryUsageStatisticsClass)
    assert usage_aspect.queryCount == 2


def _snowflake_urn(name: str) -> str:
    return DatasetUrn("snowflake", name).urn()


def _preparsed_insert(
    query_text: str,
    downstream: str,
    column_upstreams: Dict[str, List[str]],
    timestamp: datetime,
    session_id: str = "session1",
) -> PreparsedQuery:
    """column_upstreams maps each downstream column to the upstream tables it reads
    the same-named column from."""
    upstreams = list(
        dict.fromkeys(table for tables in column_upstreams.values() for table in tables)
    )
    return PreparsedQuery(
        query_id=None,
        query_text=query_text,
        upstreams=upstreams,
        downstream=downstream,
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream, column=column),
                upstreams=[ColumnRef(table=table, column=column) for table in tables],
            )
            for column, tables in column_upstreams.items()
        ],
        timestamp=timestamp,
        session_id=session_id,
        query_type=QueryType.INSERT,
    )


def _temp_table_aggregator(generate_operations: bool = False) -> SqlParsingAggregator:
    return SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_queries=True,
        generate_usage_statistics=False,
        generate_operations=generate_operations,
        is_temp_table=lambda name: ".tmp." in name,
    )


def test_temp_table_with_overlapping_writers_keeps_upstream_order() -> None:
    tmp = _snowflake_urn("db.tmp.stage")
    src1, src2, src3 = (_snowflake_urn(f"db.src.src{i}") for i in (1, 2, 3))
    target = _snowflake_urn("db.dst.target")

    aggregator = _temp_table_aggregator()
    aggregator.add(
        _preparsed_insert(
            "insert into db.tmp.stage select x from db.src.src1 join db.src.src2",
            tmp,
            {"x": [src1, src2]},
            _ts(1),
        )
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.tmp.stage select x from db.src.src3 join db.src.src1",
            tmp,
            {"x": [src3, src1]},
            _ts(2),
        )
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.dst.target select x from db.tmp.stage",
            target,
            {"x": [tmp]},
            _ts(3),
        )
    )

    [lineage] = [
        mcp.aspect
        for mcp in aggregator.gen_metadata()
        if isinstance(mcp.aspect, UpstreamLineageClass)
    ]
    assert [upstream.dataset for upstream in lineage.upstreams] == [src1, src2, src3]
    assert lineage.fineGrainedLineages is not None
    assert [fgl.upstreams for fgl in lineage.fineGrainedLineages] == [
        [SchemaFieldUrn(src, "x").urn() for src in (src1, src2, src3)]
    ]


def test_self_referencing_temp_writers_resolve_without_duplicates() -> None:
    # Every writer reads the temp table it writes.
    columns = [f"col_{i}" for i in range(2)]
    tmp = _snowflake_urn("db.tmp.work")
    base = _snowflake_urn("db.src.base")
    extras = [_snowflake_urn(f"db.src.extra_{i}") for i in range(12)]
    target = _snowflake_urn("db.dst.target")

    aggregator = _temp_table_aggregator()
    aggregator.add(
        _preparsed_insert(
            "create temp table db.tmp.work as select * from db.src.base",
            tmp,
            {column: [base] for column in columns},
            _ts(0),
        )
    )
    for i, extra in enumerate(extras):
        aggregator.add(
            _preparsed_insert(
                f"insert into db.tmp.work select * from db.tmp.work join db.src.extra_{i}",
                tmp,
                {column: [tmp, extra] for column in columns},
                _ts(i + 1),
            )
        )
    aggregator.add(
        _preparsed_insert(
            "insert into db.dst.target select * from db.tmp.work",
            target,
            {column: [tmp] for column in columns},
            _ts(100),
        )
    )

    # gen_metadata() already dedupes upstreams, so check the resolver directly.
    [query_id] = aggregator._lineage_map[target]
    resolved = aggregator._resolve_query_with_temp_tables(
        aggregator._query_map[query_id]
    )

    sources = [base, *extras]
    assert len(resolved.column_lineage) == len(columns)
    for column_lineage in resolved.column_lineage:
        column = column_lineage.downstream.column
        assert len(column_lineage.upstreams) == len(sources)
        assert set(column_lineage.upstreams) == {
            ColumnRef(table=source, column=column) for source in sources
        }


@time_machine.travel(FROZEN_TIME, tick=False)
def test_temp_table_cycle() -> None:
    # tmp.t is written from tmp.u and tmp.u from tmp.t.
    t, u = _snowflake_urn("db.tmp.t"), _snowflake_urn("db.tmp.u")
    src_a, src_b = _snowflake_urn("db.src.a"), _snowflake_urn("db.src.b")

    aggregator = _temp_table_aggregator(generate_operations=True)
    aggregator.add(
        _preparsed_insert(
            "insert into db.tmp.t select c from db.tmp.u join db.src.a",
            t,
            {"c": [u, src_a]},
            _ts(1),
        )
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.tmp.u select c from db.tmp.t join db.src.b",
            u,
            {"c": [t, src_b]},
            _ts(2),
        )
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.dst.d1 select c from db.tmp.t",
            _snowflake_urn("db.dst.d1"),
            {"c": [t]},
            _ts(3),
        )
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.dst.d2 select c from db.tmp.u",
            _snowflake_urn("db.dst.d2"),
            {"c": [u]},
            _ts(4),
        )
    )

    check_goldens_stream(
        outputs=list(aggregator.gen_metadata()),
        golden_path=RESOURCE_DIR / "test_temp_table_cycle.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_filtered_temp_fed_downstream_emits_only_composite_query() -> None:
    tmp = _snowflake_urn("db.tmp.stage")
    src = _snowflake_urn("db.src.source")
    target = _snowflake_urn("db.dst.target")
    frozen_timestamp = parse_user_datetime(FROZEN_TIME)

    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_queries=True,
        generate_query_usage_statistics=True,
        generate_usage_statistics=False,
        generate_operations=True,
        usage_config=BaseUsageConfig(
            start_time=get_time_bucket(frozen_timestamp, BucketDuration.DAY),
            end_time=frozen_timestamp,
        ),
        is_temp_table=lambda name: ".tmp." in name,
        is_allowed_table=lambda name: not name.startswith("db.dst."),
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.tmp.stage select x from db.src.source",
            tmp,
            {"x": [src]},
            frozen_timestamp,
        )
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.dst.target select x from db.tmp.stage",
            target,
            {"x": [tmp]},
            frozen_timestamp,
        )
    )

    mcps = list(aggregator.gen_metadata())

    assert not any(mcp.entityUrn == target for mcp in mcps)
    query_urns = {
        mcp.entityUrn
        for mcp in mcps
        if mcp.entityUrn and mcp.entityUrn.startswith("urn:li:query:")
    }
    [composite_id] = aggregator.report.queries_with_temp_upstreams.keys()
    assert query_urns == {QueryUrn(composite_id).urn()}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_same_query_in_two_sessions_resolves_with_latest_session() -> None:
    tmp = _snowflake_urn("db.tmp.stage")
    target = _snowflake_urn("db.dst.target")

    aggregator = _temp_table_aggregator(generate_operations=True)
    for i, session_id in enumerate(("session1", "session2")):
        src = _snowflake_urn(f"db.src.source_{session_id}")
        aggregator.add(
            _preparsed_insert(
                f"insert into db.tmp.stage select x from db.src.source_{session_id}",
                tmp,
                {"x": [src]},
                _ts(2 * i),
                session_id=session_id,
            )
        )
        aggregator.add(
            _preparsed_insert(
                "insert into db.dst.target select x from db.tmp.stage",
                target,
                {"x": [tmp]},
                _ts(2 * i + 1),
                session_id=session_id,
            )
        )

    mcps = list(aggregator.gen_metadata())

    [lineage] = [
        mcp.aspect for mcp in mcps if isinstance(mcp.aspect, UpstreamLineageClass)
    ]
    assert [upstream.dataset for upstream in lineage.upstreams] == [
        _snowflake_urn("db.src.source_session2")
    ]
    [operation] = [mcp.aspect for mcp in mcps if isinstance(mcp.aspect, OperationClass)]
    assert operation.queries == [lineage.upstreams[0].query]


def test_slowest_downstreams_report_is_bounded(
    caplog: pytest.LogCaptureFixture,
) -> None:
    aggregator = _temp_table_aggregator()
    slowest = aggregator.report.slowest_downstreams_lineage_seconds

    for seconds in range(1, 16):
        aggregator._track_downstream_resolution_time(
            f"urn_{seconds}", 0, set(), float(seconds), slowest
        )
    aggregator._track_downstream_resolution_time("urn_slow", 0, set(), 61.0, slowest)
    aggregator._track_downstream_resolution_time("urn_slow", 0, set(), 1.0, slowest)

    assert set(slowest) == {"urn_slow", *(f"urn_{s}" for s in range(7, 16))}
    assert slowest["urn_slow"] == 61.0
    assert list(slowest.values()) == sorted(slowest.values(), reverse=True)
    assert aggregator.report.num_slow_downstreams == 1
    assert "urn_slow" in caplog.text


def test_gen_metadata_records_downstream_resolution_times() -> None:
    tmp = _snowflake_urn("db.tmp.stage")
    src = _snowflake_urn("db.src.source")
    target = _snowflake_urn("db.dst.target")

    aggregator = _temp_table_aggregator(generate_operations=True)
    aggregator.add(
        _preparsed_insert(
            "insert into db.tmp.stage select x from db.src.source",
            tmp,
            {"x": [src]},
            _ts(1),
        )
    )
    aggregator.add(
        _preparsed_insert(
            "insert into db.dst.target select x from db.tmp.stage",
            target,
            {"x": [tmp]},
            _ts(2),
        )
    )
    list(aggregator.gen_metadata())

    assert target in aggregator.report.slowest_downstreams_lineage_seconds
    assert target in aggregator.report.slowest_downstreams_operations_seconds


def test_table_swap_id() -> None:
    assert (
        TableSwap(
            urn1=DatasetUrn("snowflake", "dev.public.foo").urn(),
            urn2=DatasetUrn("snowflake", "dev.public.foo_staging").urn(),
        ).id()
        == TableSwap(
            urn1=DatasetUrn("snowflake", "dev.public.foo_staging").urn(),
            urn2=DatasetUrn("snowflake", "dev.public.foo").urn(),
        ).id()
    )


def test_sql_aggreator_close_cleans_tmp(tmp_path):
    frozen_timestamp = parse_user_datetime(FROZEN_TIME)
    with patch("tempfile.tempdir", str(tmp_path)):
        aggregator = SqlParsingAggregator(
            platform="redshift",
            generate_lineage=False,
            generate_usage_statistics=True,
            generate_operations=False,
            usage_config=BaseUsageConfig(
                start_time=get_time_bucket(frozen_timestamp, BucketDuration.DAY),
                end_time=frozen_timestamp,
            ),
            generate_queries=True,
            generate_query_usage_statistics=True,
        )
        assert len(os.listdir(tmp_path)) > 0
        aggregator.close()
        assert len(os.listdir(tmp_path)) == 0


@time_machine.travel(FROZEN_TIME, tick=False)
def test_override_dialect_passed_to_sqlglot_lineage() -> None:
    """Test that override_dialect is correctly passed to sqlglot_lineage"""
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    base_query = ObservedQuery(
        query="create table foo as select a, b from bar",
        default_db="dev",
        default_schema="public",
    )

    with patch(
        "datahub.sql_parsing.sql_parsing_aggregator.sqlglot_lineage"
    ) as mock_sqlglot_lineage:
        mock_sqlglot_lineage.return_value = MagicMock()

        # Test with override_dialect set

        base_query.override_dialect = "snowflake"
        aggregator.add_observed_query(base_query)

        mock_sqlglot_lineage.assert_called_once()
        call_args = mock_sqlglot_lineage.call_args
        assert call_args.kwargs["override_dialect"] == "snowflake"

        # Reset mock
        mock_sqlglot_lineage.reset_mock()

        # Test without override_dialect (should be None)

        base_query.override_dialect = None
        aggregator.add_observed_query(base_query)

        mock_sqlglot_lineage.assert_called_once()
        call_args = mock_sqlglot_lineage.call_args
        assert call_args.kwargs["override_dialect"] is None


@time_machine.travel(FROZEN_TIME, tick=False)
def test_diamond_problem(pytestconfig: pytest.Config, tmp_path: pathlib.Path) -> None:
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
        is_temp_table=lambda x: (
            x.lower()
            in [
                "dummy_test.diamond_problem.t1",
                "dummy_test.diamond_problem.t2",
                "dummy_test.diamond_problem.t3",
                "dummy_test.diamond_problem.t4",
            ]
        ),
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn("snowflake", "dummy_test.diamond_problem.diamond_source1").urn(),
        {"col_a": "int", "col_b": "int", "col_c": "int"},
    )

    aggregator._schema_resolver.add_raw_schema_info(
        DatasetUrn(
            "snowflake",
            "dummy_test.diamond_problem.diamond_destination",
        ).urn(),
        {"col_a": "int", "col_b": "int", "col_c": "int"},
    )

    # Diamond query pattern: source1 -> t1 -> {t2, t3} -> t4 -> destination
    queries = [
        "CREATE TEMPORARY TABLE t1 as select * from diamond_source1;",
        "CREATE TEMPORARY TABLE t2 as select * from t1;",
        "CREATE TEMPORARY TABLE t3 as select * from t1;",
        "CREATE TEMPORARY TABLE t4 as select t2.col_a, t3.col_b, t2.col_c from t2 join t3 on t2.col_a = t3.col_a;",
        "CREATE TABLE diamond_destination as select * from t4;",
    ]

    base_timestamp = datetime(2025, 7, 1, 13, 52, 18, 741000, tzinfo=timezone.utc)

    for i, query in enumerate(queries):
        aggregator.add(
            ObservedQuery(
                query=query,
                default_db="dummy_test",
                default_schema="diamond_problem",
                session_id="14774700499701726",
                timestamp=base_timestamp + timedelta(seconds=i),
            )
        )

    mcpws = [mcp for mcp in aggregator.gen_metadata()]
    lineage_mcpws = [mcpw for mcpw in mcpws if mcpw.aspectName == "upstreamLineage"]
    out_path = tmp_path / "mcpw.json"
    write_metadata_file(out_path, lineage_mcpws)

    mce_helpers.check_golden_file(
        pytestconfig,
        out_path,
        pytestconfig.rootpath
        / "tests/unit/sql_parsing/aggregator_goldens/test_diamond_problem_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_empty_column_in_snowflake_lineage(
    pytestconfig: pytest.Config, tmp_path: pathlib.Path
) -> None:
    """Test that column lineage with empty string column names doesn't cause errors.

    Note: Uses KnownQueryLineageInfo instead of ObservedQuery since empty column names from
    external systems would require mocking _run_sql_parser().
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    downstream_urn = DatasetUrn("snowflake", "dev.public.target_table").urn()
    upstream_urn = DatasetUrn("snowflake", "dev.public.source_table").urn()

    known_query_lineage = KnownQueryLineageInfo(
        query_text="insert into target_table (col_a, col_b, col_c) select col_a, col_b, col_c from source_table",
        downstream=downstream_urn,
        upstreams=[upstream_urn],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="col_a"),
                upstreams=[ColumnRef(table=upstream_urn, column="col_a")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="col_b"),
                upstreams=[
                    ColumnRef(table=upstream_urn, column="col_b"),
                    ColumnRef(table=upstream_urn, column=""),
                ],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="col_c"),
                upstreams=[
                    ColumnRef(table=upstream_urn, column=""),
                ],
            ),
        ],
        timestamp=_ts(20),
        query_type=QueryType.INSERT,
    )

    aggregator.add_known_query_lineage(known_query_lineage)

    mcpws = [mcp for mcp in aggregator.gen_metadata()]
    lineage_mcpws = [mcpw for mcpw in mcpws if mcpw.aspectName == "upstreamLineage"]
    out_path = tmp_path / "mcpw.json"
    write_metadata_file(out_path, lineage_mcpws)

    mce_helpers.check_golden_file(
        pytestconfig,
        out_path,
        RESOURCE_DIR / "test_empty_column_in_snowflake_lineage_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_empty_downstream_column_in_snowflake_lineage(
    pytestconfig: pytest.Config, tmp_path: pathlib.Path
) -> None:
    """Test that column lineage with empty downstream column names doesn't cause errors.

    Note: Uses KnownQueryLineageInfo instead of ObservedQuery since empty column names from
    external systems would require mocking _run_sql_parser().
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    downstream_urn = DatasetUrn("snowflake", "dev.public.target_table").urn()
    upstream_urn = DatasetUrn("snowflake", "dev.public.source_table").urn()

    known_query_lineage = KnownQueryLineageInfo(
        query_text='create table target_table as select $1 as "", $2 as "   " from source_table',
        downstream=downstream_urn,
        upstreams=[upstream_urn],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column=""),
                upstreams=[ColumnRef(table=upstream_urn, column="col_a")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="   "),
                upstreams=[ColumnRef(table=upstream_urn, column="col_b")],
            ),
        ],
        timestamp=_ts(20),
        query_type=QueryType.CREATE_TABLE_AS_SELECT,
    )

    aggregator.add_known_query_lineage(known_query_lineage)

    mcpws = [mcp for mcp in aggregator.gen_metadata()]
    lineage_mcpws = [mcpw for mcpw in mcpws if mcpw.aspectName == "upstreamLineage"]
    out_path = tmp_path / "mcpw.json"
    write_metadata_file(out_path, lineage_mcpws)

    mce_helpers.check_golden_file(
        pytestconfig,
        out_path,
        RESOURCE_DIR / "test_empty_downstream_column_in_snowflake_lineage_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_partial_empty_downstream_column_in_snowflake_lineage(
    pytestconfig: pytest.Config, tmp_path: pathlib.Path
) -> None:
    """Test that column lineage with mix of empty and valid downstream columns works correctly.

    Note: Uses KnownQueryLineageInfo instead of ObservedQuery since empty column names from
    external systems would require mocking _run_sql_parser().
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    downstream_urn = DatasetUrn("snowflake", "dev.public.empty_downstream").urn()
    upstream_urn = DatasetUrn("snowflake", "dev.public.empty_upstream").urn()

    known_query_lineage = KnownQueryLineageInfo(
        query_text='create table empty_downstream as select $1 as "", $2 as "TITLE_DOWNSTREAM" from empty_upstream',
        downstream=downstream_urn,
        upstreams=[upstream_urn],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column=""),
                upstreams=[ColumnRef(table=upstream_urn, column="name")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(
                    table=downstream_urn, column="TITLE_DOWNSTREAM"
                ),
                upstreams=[ColumnRef(table=upstream_urn, column="title")],
            ),
        ],
        timestamp=_ts(20),
        query_type=QueryType.CREATE_TABLE_AS_SELECT,
    )

    aggregator.add_known_query_lineage(known_query_lineage)

    mcpws = [mcp for mcp in aggregator.gen_metadata()]
    lineage_mcpws = [mcpw for mcpw in mcpws if mcpw.aspectName == "upstreamLineage"]
    out_path = tmp_path / "mcpw.json"
    write_metadata_file(out_path, lineage_mcpws)

    mce_helpers.check_golden_file(
        pytestconfig,
        out_path,
        RESOURCE_DIR
        / "test_partial_empty_downstream_column_in_snowflake_lineage_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_empty_column_in_query_subjects(
    pytestconfig: pytest.Config, tmp_path: pathlib.Path
) -> None:
    """Test that QuerySubjects with empty column names doesn't create invalid URNs.

    This simulates a scenario where Snowflake's access_history may contain empty
    column names, which should not result in invalid schemaField URNs.
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
        generate_queries=True,
        generate_query_subject_fields=True,
    )

    downstream_urn = DatasetUrn(
        "snowflake", "production.dca_core.snowplow_user_engagement_mart"
    ).urn()
    upstream_urn = DatasetUrn(
        "snowflake", "production.dca_core.snowplow_user_engagement_mart__dbt_tmp"
    ).urn()

    # Simulate a query where Snowflake's access_history contains empty column names.
    preparsed_query = PreparsedQuery(
        query_id="test-delete-query",
        query_text=(
            "delete from PRODUCTION.DCA_CORE.snowplow_user_engagement_mart "
            "as DBT_INTERNAL_DEST where (unique_key_input) in ("
            "select distinct unique_key_input from "
            "PRODUCTION.DCA_CORE.snowplow_user_engagement_mart__dbt_tmp "
            "as DBT_INTERNAL_SOURCE)"
        ),
        upstreams=[upstream_urn],
        downstream=downstream_urn,
        column_lineage=[
            # This simulates a case where an empty column name might be present in the audit log.
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column=""),
                upstreams=[ColumnRef(table=upstream_urn, column="unique_key_input")],
            ),
        ],
        column_usage={
            upstream_urn: {"unique_key_input", ""},  # Empty column from Snowflake
        },
        query_type=QueryType.DELETE,
        timestamp=_ts(20),
    )

    aggregator.add_preparsed_query(preparsed_query)

    mcpws = [mcp for mcp in aggregator.gen_metadata()]
    query_mcpws = [
        mcpw
        for mcpw in mcpws
        if mcpw.entityUrn and mcpw.entityUrn.startswith("urn:li:query:")
    ]

    out_path = tmp_path / "mcpw.json"
    write_metadata_file(out_path, query_mcpws)

    mce_helpers.check_golden_file(
        pytestconfig,
        out_path,
        RESOURCE_DIR / "test_empty_column_in_query_subjects_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_empty_column_in_query_subjects_only_column_usage(
    pytestconfig: pytest.Config, tmp_path: pathlib.Path
) -> None:
    """Test that QuerySubjects with empty columns ONLY in column_usage doesn't create invalid URNs.

    This simulates the exact customer scenario where:
    - Snowflake returns empty columns in direct_objects_accessed (column_usage)
    - But NO empty columns in objects_modified (column_lineage is empty or valid)

    This is the scenario that would send invalid URNs to GMS rather than crash in Python,
    matching the customer's error: "Provided urn urn:li:schemaField:(...,) is invalid"
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
        generate_queries=True,
        generate_query_subject_fields=True,
        generate_query_usage_statistics=True,
        usage_config=BaseUsageConfig(
            bucket_duration=BucketDuration.DAY,
            start_time=parse_user_datetime("2024-02-06T00:00:00Z"),
            end_time=parse_user_datetime("2024-02-07T00:00:00Z"),
        ),
    )

    # Simulate table name from user: production.dsd_digital_private.gsheets_legacy_views
    upstream_urn = DatasetUrn(
        "snowflake", "production.dsd_digital_private.gsheets_legacy_views"
    ).urn()

    # Simulate a SELECT query (no downstream) where the audit log contains empty column names.
    preparsed_query = PreparsedQuery(
        query_id="test-select-gsheets-view",
        query_text="SELECT * FROM production.dsd_digital_private.gsheets_legacy_views WHERE id = 123",
        upstreams=[upstream_urn],
        downstream=None,  # SELECT query has no downstream
        column_lineage=[],  # No column lineage because no downstream
        column_usage={
            # Simulate a case where an empty column name is present in the audit log.
            upstream_urn: {"id", "name", ""},  # Empty column from Snowflake!
        },
        query_type=QueryType.SELECT,
        timestamp=_ts(20),
    )

    aggregator.add_preparsed_query(preparsed_query)

    mcpws = [mcp for mcp in aggregator.gen_metadata()]
    query_mcpws = [
        mcpw
        for mcpw in mcpws
        if mcpw.entityUrn and mcpw.entityUrn.startswith("urn:li:query:")
    ]

    out_path = tmp_path / "mcpw.json"
    write_metadata_file(out_path, query_mcpws)

    mce_helpers.check_golden_file(
        pytestconfig,
        out_path,
        RESOURCE_DIR
        / "test_empty_column_in_query_subjects_only_column_usage_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_lineage_consistency_fix_tables_added_from_column_lineage() -> None:
    """Test that tables present in column lineage but missing from table lineage are automatically added.

    This tests the consistency fix where:
    - Column lineage references upstream tables
    - Table lineage is missing some of those upstream tables
    - The fix should automatically add the missing tables to table lineage
    - Metrics should be tracked for monitoring
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    downstream_urn = DatasetUrn("snowflake", "dev.public.target_table").urn()
    upstream_urn_1 = DatasetUrn("snowflake", "dev.public.source_table_1").urn()
    upstream_urn_2 = DatasetUrn("snowflake", "dev.public.source_table_2").urn()
    upstream_urn_3 = DatasetUrn("snowflake", "dev.public.source_table_3").urn()

    # Simulate inconsistent lineage: column lineage has 3 tables, but table lineage only has 2
    known_query_lineage = KnownQueryLineageInfo(
        query_text="insert into target_table (a, b, c) select t1.a, t2.b, t3.c from source_table_1 t1, source_table_2 t2, source_table_3 t3",
        downstream=downstream_urn,
        upstreams=[
            upstream_urn_1,
            upstream_urn_2,
            # upstream_urn_3 is MISSING from table lineage (simulating Snowflake metadata issue)
        ],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="a"),
                upstreams=[ColumnRef(table=upstream_urn_1, column="a")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="b"),
                upstreams=[ColumnRef(table=upstream_urn_2, column="b")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="c"),
                upstreams=[
                    ColumnRef(table=upstream_urn_3, column="c")
                ],  # This table is missing from upstreams
            ),
        ],
        timestamp=_ts(20),
        query_type=QueryType.INSERT,
    )

    aggregator.add_known_query_lineage(known_query_lineage)

    mcps = list(aggregator.gen_metadata())

    # Verify the fix worked: all 3 tables should appear in upstreamLineage
    lineage_mcps = [mcp for mcp in mcps if mcp.aspectName == "upstreamLineage"]
    assert len(lineage_mcps) == 1

    lineage_aspect = lineage_mcps[0].aspect
    assert lineage_aspect is not None
    assert hasattr(lineage_aspect, "upstreams")
    upstream_urns = {u.dataset for u in lineage_aspect.upstreams}

    # All 3 tables should be present after the fix
    assert upstream_urn_1 in upstream_urns
    assert upstream_urn_2 in upstream_urns
    assert upstream_urn_3 in upstream_urns  # This was added by the fix

    # Verify metrics were tracked
    assert aggregator.report.num_tables_added_from_column_lineage == 1
    assert aggregator.report.num_queries_with_lineage_inconsistencies_fixed == 1


@time_machine.travel(FROZEN_TIME, tick=False)
def test_lineage_consistency_no_fix_needed() -> None:
    """Test that no fix is applied when lineage is already consistent.

    This tests that:
    - When table lineage already contains all tables from column lineage
    - No tables are added
    - Metrics remain at zero
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    downstream_urn = DatasetUrn("snowflake", "dev.public.target_table").urn()
    upstream_urn_1 = DatasetUrn("snowflake", "dev.public.source_table_1").urn()
    upstream_urn_2 = DatasetUrn("snowflake", "dev.public.source_table_2").urn()

    # Both table and column lineage are consistent
    known_query_lineage = KnownQueryLineageInfo(
        query_text="insert into target_table (a, b) select t1.a, t2.b from source_table_1 t1, source_table_2 t2",
        downstream=downstream_urn,
        upstreams=[
            upstream_urn_1,
            upstream_urn_2,  # Both tables present
        ],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="a"),
                upstreams=[ColumnRef(table=upstream_urn_1, column="a")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="b"),
                upstreams=[ColumnRef(table=upstream_urn_2, column="b")],
            ),
        ],
        timestamp=_ts(20),
        query_type=QueryType.INSERT,
    )

    aggregator.add_known_query_lineage(known_query_lineage)

    mcps = list(aggregator.gen_metadata())

    # Verify no fix was needed
    lineage_mcps = [mcp for mcp in mcps if mcp.aspectName == "upstreamLineage"]
    assert len(lineage_mcps) == 1

    lineage_aspect = lineage_mcps[0].aspect
    assert lineage_aspect is not None
    assert hasattr(lineage_aspect, "upstreams")
    upstream_urns = {u.dataset for u in lineage_aspect.upstreams}

    assert len(upstream_urns) == 2
    assert upstream_urn_1 in upstream_urns
    assert upstream_urn_2 in upstream_urns

    # Verify metrics show no inconsistencies
    assert aggregator.report.num_tables_added_from_column_lineage == 0
    assert aggregator.report.num_queries_with_lineage_inconsistencies_fixed == 0


@time_machine.travel(FROZEN_TIME, tick=False)
def test_lineage_consistency_multiple_missing_tables() -> None:
    """Test that multiple missing tables are all added correctly.

    This tests the fix when:
    - Multiple tables are missing from table lineage
    - All of them are present in column lineage
    - All should be added and metrics should reflect the count
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    downstream_urn = DatasetUrn("snowflake", "dev.public.target_table").urn()
    upstream_urn_1 = DatasetUrn("snowflake", "dev.public.source_table_1").urn()
    upstream_urn_2 = DatasetUrn("snowflake", "dev.public.source_table_2").urn()
    upstream_urn_3 = DatasetUrn("snowflake", "dev.public.source_table_3").urn()
    upstream_urn_4 = DatasetUrn("snowflake", "dev.public.source_table_4").urn()

    # Only 1 table in table lineage, but 4 in column lineage
    known_query_lineage = KnownQueryLineageInfo(
        query_text="insert into target_table (a, b, c, d) select t1.a, t2.b, t3.c, t4.d from source_table_1 t1, source_table_2 t2, source_table_3 t3, source_table_4 t4",
        downstream=downstream_urn,
        upstreams=[
            upstream_urn_1,
            # upstream_urn_2, upstream_urn_3, upstream_urn_4 are all MISSING
        ],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="a"),
                upstreams=[ColumnRef(table=upstream_urn_1, column="a")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="b"),
                upstreams=[ColumnRef(table=upstream_urn_2, column="b")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="c"),
                upstreams=[ColumnRef(table=upstream_urn_3, column="c")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=downstream_urn, column="d"),
                upstreams=[ColumnRef(table=upstream_urn_4, column="d")],
            ),
        ],
        timestamp=_ts(20),
        query_type=QueryType.INSERT,
    )

    aggregator.add_known_query_lineage(known_query_lineage)

    mcps = list(aggregator.gen_metadata())

    # Verify all 4 tables are now present
    lineage_mcps = [mcp for mcp in mcps if mcp.aspectName == "upstreamLineage"]
    assert len(lineage_mcps) == 1

    lineage_aspect = lineage_mcps[0].aspect
    assert lineage_aspect is not None
    assert hasattr(lineage_aspect, "upstreams")
    upstream_urns = {u.dataset for u in lineage_aspect.upstreams}

    assert len(upstream_urns) == 4
    assert upstream_urn_1 in upstream_urns
    assert upstream_urn_2 in upstream_urns  # Added by fix
    assert upstream_urn_3 in upstream_urns  # Added by fix
    assert upstream_urn_4 in upstream_urns  # Added by fix

    # Verify metrics: 3 tables were added (2, 3, 4)
    assert aggregator.report.num_tables_added_from_column_lineage == 3
    assert aggregator.report.num_queries_with_lineage_inconsistencies_fixed == 1


def test_usage_aggregator_uses_shared_connection() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=False,
        generate_usage_statistics=True,
        generate_operations=False,
        usage_config=BaseUsageConfig(),
        query_log=QueryLogSetting.STORE_ALL,
    )
    try:
        assert aggregator._usage_aggregator is not None
        assert aggregator._shared_connection is not None
        # Usage store reuses the shared connection, not a second DB. The default
        # counter backend is a FileBackedCounter; narrow the protocol type to reach _conn.
        counts = aggregator._usage_aggregator._counts
        assert isinstance(counts, FileBackedCounter)
        assert counts._conn is aggregator._shared_connection
        assert (
            aggregator._usage_aggregator._resources._conn
            is aggregator._shared_connection
        )
    finally:
        aggregator.close()


# --- table-level fallback on view-definition parse-failure ---

_UNPARSEABLE_DT_DDL = (
    "create or replace dynamic table db.schema.dt (a int) "
    "target_lag='1 hour' refresh_mode=CUSTOM_INCREMENTAL initialize=ON_CREATE warehouse=w "
    "refresh using (merge into self as t "
    "using (select a from db.schema.src changes(information=>default)) s on t.a=s.a "
    "when matched then update set t.a=s.a when not matched then insert (a) values (s.a))"
)


def _upstream_lineage_aspect(
    mcps: List[MetadataChangeProposalWrapper], downstream_urn: str
) -> Optional[UpstreamLineageClass]:
    for mcp in mcps:
        if mcp.entityUrn == downstream_urn and isinstance(
            mcp.aspect, UpstreamLineageClass
        ):
            return mcp.aspect
    return None


def _skip_query_present(mcps: List[MetadataChangeProposalWrapper]) -> bool:
    return any(
        isinstance(mcp.aspect, QueryPropertiesClass)
        and mcp.aspect.statement.value == "-skip-"
        for mcp in mcps
    )


def test_view_definition_table_level_fallback_on_parse_failure() -> None:
    """An unparseable definition falls back to the supplied table-level upstreams, with no
    column lineage."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    dt = DatasetUrn("snowflake", "db.schema.dt").urn()
    up_a = DatasetUrn("snowflake", "db.schema.src_a").urn()
    up_b = DatasetUrn("snowflake", "db.schema.src_b").urn()
    aggregator.add_view_definition(
        view_urn=dt,
        view_definition=_UNPARSEABLE_DT_DDL,
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[up_a, up_b],
    )
    mcps = list(aggregator.gen_metadata())
    aspect = _upstream_lineage_aspect(mcps, dt)
    assert aspect is not None
    assert sorted(u.dataset for u in aspect.upstreams) == sorted([up_a, up_b])
    assert not aspect.fineGrainedLineages
    # the fallback must not surface a spurious Query entity carrying the "-skip-" placeholder.
    assert not _skip_query_present(mcps)
    assert aggregator.report.num_views_table_level_fallback == 1
    assert aggregator.report.num_views_self_reference_dropped == 0


def _clickhouse_aggregator() -> SqlParsingAggregator:
    return SqlParsingAggregator(
        platform="clickhouse",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )


def _ch_urn(name: str) -> str:
    return DatasetUrn("clickhouse", f"db.{name}").urn()


def test_parse_failures_are_kept_per_defining_object() -> None:
    aggregator = _clickhouse_aggregator()
    target, mv_a, mv_b = _ch_urn("target"), _ch_urn("mv_a"), _ch_urn("mv_b")
    for mv in ("mv_a", "mv_b"):
        sql = f"CREATE MATERIALIZED VIEW db.{mv} TO db.target AS SELECT FROM ((("
        aggregator.add_view_definition(
            view_urn=target, view_definition=sql, defining_urn=_ch_urn(mv)
        )
    # mv_a is also registered under itself, as the ClickHouse source does.
    aggregator.add_view_definition(
        view_urn=mv_a,
        view_definition="CREATE MATERIALIZED VIEW db.mv_a TO db.target AS SELECT FROM (((",
    )
    list(aggregator.gen_metadata())

    assert aggregator.report.num_views_failed == 3
    assert set(aggregator.report.views_parse_failures) == {
        mv_a,
        json.dumps([target, mv_a]),
        json.dumps([target, mv_b]),
    }


def test_definitions_with_defining_urn_keep_column_lineage_of_each() -> None:
    aggregator = _clickhouse_aggregator()
    for n in ("src_a", "src_b", "target"):
        aggregator._schema_resolver.add_raw_schema_info(_ch_urn(n), {"id": "Int32"})
    for mv, src in (("mv_a", "src_a"), ("mv_b", "src_b")):
        aggregator.add_view_definition(
            _ch_urn("target"),
            f"CREATE MATERIALIZED VIEW db.{mv} TO db.target AS SELECT id FROM db.{src}",
            defining_urn=_ch_urn(mv),
        )
    mcps = list(aggregator.gen_metadata())

    target = _upstream_lineage_aspect(mcps, _ch_urn("target"))
    assert target is not None and target.fineGrainedLineages
    assert {
        SchemaFieldUrn.from_string(u).parent
        for f in target.fineGrainedLineages
        for u in f.upstreams or []
    } == {_ch_urn("src_a"), _ch_urn("src_b")}


def test_definitions_with_defining_urn_keep_table_level_fallback_of_each() -> None:
    aggregator = _clickhouse_aggregator()
    for mv, src in (("mv_a", "src_a"), ("mv_b", "src_b")):
        aggregator.add_view_definition(
            _ch_urn("target"),
            "SELECT FROM (((",
            table_level_fallback_upstreams=[_ch_urn(src)],
            defining_urn=_ch_urn(mv),
        )
    mcps = list(aggregator.gen_metadata())

    target = _upstream_lineage_aspect(mcps, _ch_urn("target"))
    assert target is not None
    assert {u.dataset for u in target.upstreams} == {_ch_urn("src_a"), _ch_urn("src_b")}


def test_view_defining_itself_keeps_the_plain_view_query_id() -> None:
    aggregator = _clickhouse_aggregator()
    aggregator.add_view_definition(
        _ch_urn("view_a"),
        "CREATE VIEW db.view_a AS SELECT id FROM db.src_a",
        defining_urn=_ch_urn("view_a"),
    )
    mcps = list(aggregator.gen_metadata())

    view = _upstream_lineage_aspect(mcps, _ch_urn("view_a"))
    assert view is not None
    assert {u.query for u in view.upstreams} == {
        "urn:li:query:view_adeb388ab75fec8a51295558ae63cd25c1c2a8b9a3e0097be8984280be61b8ef"
    }


def test_table_level_fallback_excludes_self() -> None:
    """The table-level fallback path drops the view from its own upstreams, so a caller that includes
    the view in the fallback list can't produce a self-loop."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    dt = DatasetUrn("snowflake", "db.schema.dt").urn()
    up = DatasetUrn("snowflake", "db.schema.src").urn()
    aggregator.add_view_definition(
        view_urn=dt,
        view_definition=_UNPARSEABLE_DT_DDL,
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[dt, up],  # includes the view itself
    )
    aspect = _upstream_lineage_aspect(list(aggregator.gen_metadata()), dt)
    assert aspect is not None
    upstreams = [u.dataset for u in aspect.upstreams]
    assert up in upstreams
    assert dt not in upstreams  # self excluded by the fallback path
    assert aggregator.report.num_views_self_reference_dropped == 1

    # A fallback list of only the view strips to empty, so no upstream lineage is emitted.
    all_self = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    all_self.add_view_definition(
        view_urn=dt,
        view_definition=_UNPARSEABLE_DT_DDL,
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[dt],
    )
    assert _upstream_lineage_aspect(list(all_self.gen_metadata()), dt) is None


def test_view_definition_empty_table_level_fallback_no_aspect() -> None:
    """An unparseable definition with no INPUTS emits no upstreamLineage aspect and no
    spurious Query entity."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    dt = DatasetUrn("snowflake", "db.schema.dt").urn()
    aggregator.add_view_definition(
        view_urn=dt,
        view_definition=_UNPARSEABLE_DT_DDL,
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[],
    )
    mcps = list(aggregator.gen_metadata())
    assert _upstream_lineage_aspect(mcps, dt) is None
    assert aggregator.report.num_views_table_level_fallback == 0
    assert not _skip_query_present(mcps)


def test_parseable_definition_ignores_table_level_fallback() -> None:
    """When the definition parses, the table-level fallback is ignored (no pollution)."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    v = DatasetUrn("snowflake", "db.schema.v").urn()
    real = DatasetUrn("snowflake", "db.schema.bar").urn()
    wrong = DatasetUrn("snowflake", "db.schema.wrong").urn()
    aggregator.add_view_definition(
        view_urn=v,
        view_definition="create view v as select a from db.schema.bar",
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[wrong],
    )
    aspect = _upstream_lineage_aspect(list(aggregator.gen_metadata()), v)
    assert aspect is not None
    upstreams = [u.dataset for u in aspect.upstreams]
    assert real in upstreams
    assert wrong not in upstreams
    assert aggregator.report.num_views_self_reference_dropped == 0


def test_view_definition_self_reference_is_excluded() -> None:
    """A parsed definition that references the view itself must not emit a self-loop or
    self-column-lineage; the parse path applies the same self-exclusion as the fallback path."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    v = DatasetUrn("snowflake", "db.schema.v").urn()
    real = DatasetUrn("snowflake", "db.schema.bar").urn()
    # Mock the parser so it lists the view as its own upstream (a partial parse of a MERGE INTO
    # SELF could do that). The self-exclusion should drop the self-reference and keep the rest.
    parsed = SqlParsingResult(
        in_tables=[v, real],
        out_tables=[v],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=v, column="a"),
                upstreams=[ColumnRef(table=v, column="a")],  # self edge
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=v, column="b"),
                upstreams=[ColumnRef(table=real, column="b")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=v, column="c"),
                upstreams=[
                    ColumnRef(table=v, column="c"),  # self edge, dropped
                    ColumnRef(table=real, column="c"),  # real upstream, kept
                ],
            ),
        ],
        debug_info=SqlParsingDebugInfo(confidence=1.0),
    )
    aggregator.add_view_definition(
        view_urn=v,
        view_definition="create view v as select a, b from db.schema.bar",
        default_db="db",
        default_schema="schema",
    )
    with patch.object(aggregator, "_run_sql_parser", return_value=parsed):
        mcps = list(aggregator.gen_metadata())

    aspect = _upstream_lineage_aspect(mcps, v)
    assert aspect is not None
    upstreams = [u.dataset for u in aspect.upstreams]
    assert real in upstreams
    assert v not in upstreams  # self-loop excluded at the table level
    # the self column-lineage edge is dropped; the real one is kept
    fgl_upstreams = [
        up for fgl in (aspect.fineGrainedLineages or []) for up in (fgl.upstreams or [])
    ]
    assert any(real in up for up in fgl_upstreams)
    assert all(v not in up for up in fgl_upstreams)
    # A mixed entry (self-edge plus a real upstream) keeps the real part instead of being dropped
    # whole: column c should still have its real upstream, not the self one.
    c_upstreams = [
        up
        for fgl in (aspect.fineGrainedLineages or [])
        if any(d.endswith(",c)") for d in (fgl.downstreams or []))
        for up in (fgl.upstreams or [])
    ]
    assert any(real in up for up in c_upstreams)
    assert all(v not in up for up in c_upstreams)
    assert aggregator.report.num_views_self_reference_dropped == 1


def test_view_definition_self_only_with_view_in_fallback_counts_once() -> None:
    """Parse resolves to only the view, and the caller's fallback list also contains the view:
    the self-reference drop must be counted once, not once per path."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    v = DatasetUrn("snowflake", "db.schema.v").urn()
    fb = DatasetUrn("snowflake", "db.schema.src").urn()
    parsed = SqlParsingResult(
        in_tables=[v],
        out_tables=[v],
        column_lineage=None,
        debug_info=SqlParsingDebugInfo(confidence=1.0),
    )
    aggregator.add_view_definition(
        view_urn=v,
        view_definition="create view v as select a from db.schema.v",
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[v, fb],  # includes the view itself
    )
    with patch.object(aggregator, "_run_sql_parser", return_value=parsed):
        mcps = list(aggregator.gen_metadata())

    aspect = _upstream_lineage_aspect(mcps, v)
    assert aspect is not None
    assert [u.dataset for u in aspect.upstreams] == [fb]
    assert aggregator.report.num_views_self_reference_dropped == 1


def test_view_definition_fallback_only_self_still_counts() -> None:
    """Parse finds no self-reference but the caller's fallback list is only the view: the
    fallback strip is the only place the self-loop is caught, so it must still count once."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    v = DatasetUrn("snowflake", "db.schema.v").urn()
    parsed = SqlParsingResult(
        in_tables=[],
        out_tables=[v],
        column_lineage=None,
        debug_info=SqlParsingDebugInfo(confidence=1.0),
    )
    aggregator.add_view_definition(
        view_urn=v,
        view_definition="create view v as select 1",
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[v],  # only the view itself
    )
    with patch.object(aggregator, "_run_sql_parser", return_value=parsed):
        mcps = list(aggregator.gen_metadata())

    assert _upstream_lineage_aspect(mcps, v) is None  # stripped to empty
    assert aggregator.report.num_views_self_reference_dropped == 1


def test_view_definition_parses_to_only_self_falls_back() -> None:
    """A definition that parses but resolves to only the view itself uses the table-level fallback
    instead of emitting empty lineage; the fallback must not depend on the definition hard-failing
    to parse (which is a sqlglot-version detail for MERGE-INTO-SELF DDL)."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    v = DatasetUrn("snowflake", "db.schema.v").urn()
    fb = DatasetUrn("snowflake", "db.schema.src").urn()
    parsed = SqlParsingResult(
        in_tables=[v],  # parses, but the only upstream is the view itself
        out_tables=[v],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=v, column="a"),
                upstreams=[ColumnRef(table=v, column="a")],
            )
        ],
        debug_info=SqlParsingDebugInfo(confidence=1.0),
    )
    aggregator.add_view_definition(
        view_urn=v,
        view_definition="create view v as select a from db.schema.v",
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[fb],
    )
    with patch.object(aggregator, "_run_sql_parser", return_value=parsed):
        mcps = list(aggregator.gen_metadata())

    aspect = _upstream_lineage_aspect(mcps, v)
    assert aspect is not None
    upstreams = [u.dataset for u in aspect.upstreams]
    assert fb in upstreams  # fell back to the supplied upstreams
    assert v not in upstreams
    assert not aspect.fineGrainedLineages  # the all-self column lineage was excluded
    assert not _skip_query_present(mcps)  # fallback emits no placeholder Query entity
    assert aggregator.report.num_views_table_level_fallback == 1
    assert aggregator.report.num_views_self_reference_dropped == 1


def test_view_definition_empty_table_upstreams_keeps_column_lineage() -> None:
    """A parse that yields no table-level upstreams (after self-exclusion) but a real column edge
    must keep the column lineage, not discard it for the table-level fallback."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    v = DatasetUrn("snowflake", "db.schema.v").urn()
    real = DatasetUrn("snowflake", "db.schema.real").urn()
    fb = DatasetUrn("snowflake", "db.schema.fb").urn()
    parsed = SqlParsingResult(
        in_tables=[v],  # only the view itself at the table level
        out_tables=[v],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=v, column="a"),
                upstreams=[
                    ColumnRef(table=real, column="a")
                ],  # real, non-self column edge
            )
        ],
        debug_info=SqlParsingDebugInfo(confidence=1.0),
    )
    aggregator.add_view_definition(
        view_urn=v,
        view_definition="create view v as select a from db.schema.real",
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[fb],
    )
    with patch.object(aggregator, "_run_sql_parser", return_value=parsed):
        mcps = list(aggregator.gen_metadata())

    aspect = _upstream_lineage_aspect(mcps, v)
    assert aspect is not None
    upstreams = [u.dataset for u in aspect.upstreams]
    assert fb not in upstreams  # did NOT fall back
    assert real in upstreams  # the column-lineage upstream is kept
    assert aspect.fineGrainedLineages  # column lineage preserved
    assert aggregator.report.num_views_table_level_fallback == 0


def test_view_definition_column_lineage_without_real_upstreams_falls_back() -> None:
    """Column-lineage entries with no real upstream are not usable lineage, so a definition with no
    table upstreams and only such entries uses the fallback rather than emitting nothing."""
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    v = DatasetUrn("snowflake", "db.schema.v").urn()
    fb = DatasetUrn("snowflake", "db.schema.src").urn()
    parsed = SqlParsingResult(
        in_tables=[],
        out_tables=[v],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=v, column="a"),
                upstreams=[],  # a column with no real upstream
            )
        ],
        debug_info=SqlParsingDebugInfo(confidence=1.0),
    )
    aggregator.add_view_definition(
        view_urn=v,
        view_definition="create view v as select 1 as a",
        default_db="db",
        default_schema="schema",
        table_level_fallback_upstreams=[fb],
    )
    with patch.object(aggregator, "_run_sql_parser", return_value=parsed):
        mcps = list(aggregator.gen_metadata())

    aspect = _upstream_lineage_aspect(mcps, v)
    assert aspect is not None
    upstreams = [u.dataset for u in aspect.upstreams]
    assert fb in upstreams  # fell back: no usable lineage was derived
    assert aggregator.report.num_views_table_level_fallback == 1


@contextlib.contextmanager
def _borrowed_resolver_pair():
    """An owner aggregator and a borrower that shares its schema resolver.

    This is the shape Snowflake builds under `use_queries_v2`: one aggregator
    owns the resolver, a second is handed the same object and never owns it. Both
    are closed on exit so their backing SQLite temp dirs do not leak; close() is
    idempotent, so a test may also close either one itself.
    """
    owner = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_queries=False,
    )
    resolver = owner._schema_resolver
    resolver._schema_cache[
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_schema.events,PROD)"
    ] = {"col_a": "int"}
    borrower = SqlParsingAggregator(
        platform="snowflake",
        schema_resolver=resolver,
        generate_lineage=True,
        generate_queries=False,
    )
    try:
        yield owner, borrower
    finally:
        borrower.close()
        owner.close()


def test_compute_stats_does_not_raise_after_resolver_closed():
    """The guard has to describe the resolver, not the aggregator holding it.

    The borrower never owns the resolver, so its own `_closed` flag says nothing
    about whether the resolver's SQLite connection is still open. Closing the
    owner used to leave the borrower's next report serialization raising
    AttributeError on a None connection.
    """
    with _borrowed_resolver_pair() as (owner, borrower):
        owner.close()

        borrower.report.compute_stats()


def test_aggregator_owned_stats_survive_dead_resolver():
    """Only the resolver is foreign-owned; every other counter must still be set.

    Guards against simplifying the narrow guard into an early return, which stays
    silent because the crash remains fixed and only the counters vanish. Every
    assignment below the guard is asserted, so a partial list cannot let that
    regression through.
    """
    with _borrowed_resolver_pair() as (owner, borrower):
        owner.close()

        borrower.report.compute_stats()

        # aggregator-owned
        assert borrower.report.num_unique_query_fingerprints is not None
        assert borrower.report.num_urns_with_lineage is not None
        assert borrower.report.num_temp_sessions is not None
        assert borrower.report.num_inferred_temp_schemas is not None
        # process-wide caches, unaffected by this aggregator's resolver
        assert borrower.report.sql_parsing_cache_stats is not None
        assert borrower.report.parse_statement_cache_stats is not None
        assert borrower.report.format_query_cache_stats is not None
        # the one thing that is genuinely unreadable, and the flag that says so
        assert borrower.report.schema_resolver_count is None
        assert borrower.report.schema_resolver_unavailable is True


def test_stale_count_not_republished_after_resolver_closes():
    """compute_stats() runs on every render, including the mid-run progress print.

    A count measured while the resolver was alive must not survive into the final
    report once the resolver is gone.
    """
    with _borrowed_resolver_pair() as (owner, borrower):
        borrower.report.compute_stats()
        assert isinstance(borrower.report.schema_resolver_count, int), (
            "setup failed: the count was never populated, so the assertion below "
            "would pass for the wrong reason"
        )

        owner.close()
        borrower.report.compute_stats()

        assert borrower.report.schema_resolver_count is None


def test_no_stats_for_never_populated_closed_resolver():
    """An empty open resolver reads 0; a closed one reads None, not 0.

    The two are different facts: 0 means measured-and-empty, None means could not
    measure. Asserting both is what makes the cleared cache load-bearing.
    """
    with _borrowed_resolver_pair() as (owner, borrower):
        owner._schema_resolver._schema_cache.clear()

        borrower.report.compute_stats()
        # Empty but readable, while the resolver is still open.
        assert borrower.report.schema_resolver_count == 0

        owner.close()
        borrower.report.compute_stats()
        # Absent, not a spurious zero: we could not measure it, so we do not claim it.
        assert borrower.report.schema_resolver_count is None


def test_compute_stats_early_returns_when_aggregator_closed():
    """The pre-existing early return protects more than the resolver line.

    `close()` computes stats once and then closes the exit stack, which takes
    `_query_map` with it. A second `compute_stats()` without the early return
    dies on `len(_query_map)`, the same exception this change fixes elsewhere.
    The two guards therefore cover different cases and neither replaces the
    other, which is what the dead-state assertion below pins.
    """
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_queries=False,
    )
    aggregator.close()
    before = aggregator.report.num_unique_query_fingerprints

    # returns without raising, and without recomputing
    aggregator.report.compute_stats()
    assert aggregator.report.num_unique_query_fingerprints == before

    # and this is what it declined to touch: state that is genuinely gone
    with pytest.raises(AttributeError):
        len(aggregator._query_map)


def test_report_serializes_twice_without_raising():
    """The pipeline serializes the report mid-run for progress and again at the end."""
    with _borrowed_resolver_pair() as (owner, borrower):
        owner.close()

        borrower.report.as_obj()
        borrower.report.as_obj()


_DAG_A_LABELS = {"airflow-dag": "dag_a", "airflow-task": "task_a"}
_DAG_B_LABELS = {"airflow-dag": "dag_b", "airflow-task": "task_b"}


@pytest.mark.parametrize(
    "max_upstream_tables, max_fine_grained_lineages",
    [(2, 100), (100, 3)],
    ids=["table_trim", "fine_grained_trim"],
)
def test_lineage_trim_is_reported_with_original_counts(
    monkeypatch: pytest.MonkeyPatch,
    max_upstream_tables: int,
    max_fine_grained_lineages: int,
) -> None:
    from datahub.sql_parsing import sql_parsing_aggregator as aggregator_module

    monkeypatch.setattr(
        aggregator_module, "MAX_UPSTREAM_TABLES_COUNT", max_upstream_tables
    )
    monkeypatch.setattr(
        aggregator_module, "MAX_FINEGRAINEDLINEAGE_COUNT", max_fine_grained_lineages
    )

    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    downstream = DatasetUrn("snowflake", "dev.public.target").urn()
    sources = [DatasetUrn("snowflake", f"dev.public.src_{i}").urn() for i in range(5)]
    for i, source in enumerate(sources):
        aggregator.add_preparsed_query(
            PreparsedQuery(
                query_id=None,
                query_text=f"INSERT INTO target SELECT col_{i} FROM src_{i}",
                upstreams=[source],
                downstream=downstream,
                column_lineage=[
                    ColumnLineageInfo(
                        downstream=DownstreamColumnRef(
                            table=downstream, column=f"col_{i}"
                        ),
                        upstreams=[ColumnRef(table=source, column=f"col_{i}")],
                    )
                ],
                timestamp=_ts(i),
            )
        )

    lineage = [
        mcp.aspect
        for mcp in aggregator.gen_metadata()
        if mcp.entityUrn == downstream and isinstance(mcp.aspect, UpstreamLineageClass)
    ]
    report = aggregator.report
    assert len(lineage[0].upstreams) == min(5, max_upstream_tables)
    assert len(lineage[0].fineGrainedLineages or []) == min(
        5, max_fine_grained_lineages
    )
    assert report.num_table_lineage_trimmed_due_to_large_size == int(
        max_upstream_tables < 5
    )
    assert report.num_column_lineage_trimmed_due_to_large_size == int(
        max_fine_grained_lineages < 5
    )
    assert report.max_upstream_tables_before_trim_completed_walks == 5
    assert report.max_fine_grained_lineages_before_trim_completed_walks == 5
    assert report.table_lineage_trimmed_downstreams == (
        {downstream: 5} if max_upstream_tables < 5 else {}
    )
    assert report.column_lineage_trimmed_downstreams == (
        {downstream: 5} if max_fine_grained_lineages < 5 else {}
    )


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.parametrize(
    "observed_labels,expected",
    [
        pytest.param([None, _DAG_A_LABELS], _DAG_A_LABELS, id="labels_added"),
        pytest.param(
            [_DAG_A_LABELS, _DAG_B_LABELS], _DAG_B_LABELS, id="latest_labels_win"
        ),
        pytest.param([_DAG_A_LABELS, None], {}, id="unlabeled_run_clears"),
    ],
)
def test_query_custom_properties_from_latest_observation(
    observed_labels: List[Optional[Dict[str, str]]], expected: Dict[str, str]
) -> None:
    aggregator = SqlParsingAggregator(
        platform="bigquery",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    for i, labels in enumerate(observed_labels):
        aggregator.add_observed_query(
            ObservedQuery(
                query="insert into my_db.my_schema.dst select a from my_db.my_schema.src",
                timestamp=_ts(20 + i),
                custom_properties=labels,
            )
        )

    query_properties = [
        mcp.aspect
        for mcp in aggregator.gen_metadata()
        if isinstance(mcp.aspect, QueryPropertiesClass)
    ]
    assert len(query_properties) == 1
    assert query_properties[0].customProperties == expected


@time_machine.travel(FROZEN_TIME, tick=False)
def test_known_query_lineage_keeps_observed_custom_properties() -> None:
    query = "insert into my_db.my_schema.dst select a from my_db.my_schema.src"
    aggregator = SqlParsingAggregator(
        platform="bigquery",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    aggregator.add_observed_query(
        ObservedQuery(query=query, timestamp=_ts(20), custom_properties=_DAG_A_LABELS)
    )
    aggregator.add_known_query_lineage(
        KnownQueryLineageInfo(
            query_text=query,
            downstream=DatasetUrn("bigquery", "my_db.my_schema.dst").urn(),
            upstreams=[DatasetUrn("bigquery", "my_db.my_schema.src").urn()],
        ),
        merge_lineage=True,
    )

    query_properties = [
        mcp.aspect
        for mcp in aggregator.gen_metadata()
        if isinstance(mcp.aspect, QueryPropertiesClass)
    ]
    assert len(query_properties) == 1
    assert query_properties[0].customProperties == _DAG_A_LABELS


def _make_lineage_aggregator() -> SqlParsingAggregator:
    return SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )


def _target_lineage(
    aggregator: SqlParsingAggregator, downstream: str
) -> UpstreamLineageClass:
    lineage = _upstream_lineage_aspect(list(aggregator.gen_metadata()), downstream)
    assert lineage is not None
    return lineage


def test_lineage_queries_per_downstream_opt_in_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datahub.sql_parsing import sql_parsing_aggregator as aggregator_module

    monkeypatch.setattr(aggregator_module, "MAX_QUERIES_PER_DOWNSTREAM", 3)

    aggregator = _make_lineage_aggregator()
    downstream = DatasetUrn("snowflake", "dev.public.target").urn()
    copy_source = DatasetUrn("snowflake", "dev.public.copy_source").urn()
    known_source = DatasetUrn("snowflake", "dev.public.known_source").urn()
    sources = [DatasetUrn("snowflake", f"dev.public.src_{i}").urn() for i in range(10)]

    # Known lineage outranks parsed queries and must survive the cap even though it
    # was registered first.
    aggregator.add_known_lineage_mapping(
        upstream_urn=copy_source, downstream_urn=downstream
    )
    # Known query lineage keeps a fingerprinted id rather than a known_ prefix.
    aggregator.add_known_query_lineage(
        KnownQueryLineageInfo(
            query_text="INSERT INTO target SELECT * FROM known_source",
            downstream=downstream,
            upstreams=[known_source],
            timestamp=_ts(0),
        )
    )
    for i, source in enumerate(sources):
        aggregator.add_preparsed_query(
            PreparsedQuery(
                query_id=None,
                query_text=f"INSERT INTO target SELECT * FROM src_{i}",
                upstreams=[source],
                downstream=downstream,
                timestamp=_ts(i),
            )
        )

    lineage = _target_lineage(aggregator, downstream)
    assert {u.dataset for u in lineage.upstreams} == {
        copy_source,
        known_source,
        *sources[-3:],
    }
    assert aggregator.report.num_downstreams_with_capped_lineage_queries == 1
    assert aggregator.report.capped_lineage_downstreams[downstream] == 12


def test_lineage_uses_every_query_by_default() -> None:
    aggregator = _make_lineage_aggregator()
    downstream = DatasetUrn("snowflake", "dev.public.target").urn()
    sources = [DatasetUrn("snowflake", f"dev.public.src_{i}").urn() for i in range(50)]
    for i, source in enumerate(sources):
        aggregator.add_preparsed_query(
            PreparsedQuery(
                query_id=None,
                query_text=f"INSERT INTO target SELECT * FROM src_{i}",
                upstreams=[source],
                downstream=downstream,
                timestamp=_ts(i),
            )
        )

    lineage = _target_lineage(aggregator, downstream)
    assert {u.dataset for u in lineage.upstreams} == set(sources)
    assert aggregator.report.num_downstreams_with_capped_lineage_queries == 0


def test_lineage_walk_stops_once_output_caps_are_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datahub.sql_parsing import sql_parsing_aggregator as aggregator_module

    monkeypatch.setattr(aggregator_module, "MAX_UPSTREAM_TABLES_COUNT", 2)
    monkeypatch.setattr(aggregator_module, "MAX_FINEGRAINEDLINEAGE_COUNT", 2)

    aggregator = _make_lineage_aggregator()
    downstream = DatasetUrn("snowflake", "dev.public.target").urn()
    sources = [DatasetUrn("snowflake", f"dev.public.src_{i}").urn() for i in range(6)]
    for i, source in enumerate(sources):
        aggregator.add_preparsed_query(
            PreparsedQuery(
                query_id=None,
                query_text=f"INSERT INTO target (col_{i}) SELECT col_{i} FROM src_{i}",
                upstreams=[source],
                downstream=downstream,
                column_lineage=[
                    ColumnLineageInfo(
                        downstream=DownstreamColumnRef(
                            table=downstream, column=f"col_{i}"
                        ),
                        upstreams=[ColumnRef(table=source, column=f"col_{i}")],
                    )
                ],
                timestamp=_ts(i),
            )
        )

    lineage = _target_lineage(aggregator, downstream)
    # Latest timestamp wins, and the walk ends once both caps are satisfied.
    assert [u.dataset for u in lineage.upstreams] == [sources[5], sources[4]]
    assert lineage.fineGrainedLineages is not None
    assert len(lineage.fineGrainedLineages) == 2
    assert aggregator.report.num_downstreams_with_lineage_walk_stopped_early == 1
    assert aggregator.report.lineage_walk_stopped_early_downstreams == {downstream: 6}
    # The last four queries were never read, so the counts are only minimums. They
    # stay out of the completed-walk maxima and trimmed dicts.
    assert aggregator.report.max_upstream_tables_before_trim_completed_walks == 0
    assert aggregator.report.max_fine_grained_lineages_before_trim_completed_walks == 0
    assert aggregator.report.table_lineage_trimmed_downstreams == {}
    assert aggregator.report.column_lineage_trimmed_downstreams == {}


@pytest.mark.parametrize(
    "max_column_edges, expected_columns, expected_created_ts, stopped_early",
    [
        # Both caps full after the newer query: the walk stops, so the older query's
        # second upstream for column `a` is never merged and `b` stays inside the cap.
        (2, [("a", "src_new"), ("b", "src_new")], 2, 1),
        # Only the table cap is full: the walk must go on and merge the older query,
        # whose edge for `a` lands next to `a`'s first edge.
        (3, [("a", "src_new"), ("a", "src_old"), ("b", "src_new")], 1, 0),
    ],
)
def test_lineage_walk_stop_keeps_highest_precedence_column_lineage(
    monkeypatch: pytest.MonkeyPatch,
    max_column_edges: int,
    expected_columns: List[tuple],
    expected_created_ts: int,
    stopped_early: int,
) -> None:
    from datahub.sql_parsing import sql_parsing_aggregator as aggregator_module

    monkeypatch.setattr(aggregator_module, "MAX_UPSTREAM_TABLES_COUNT", 1)
    monkeypatch.setattr(
        aggregator_module, "MAX_FINEGRAINEDLINEAGE_COUNT", max_column_edges
    )

    aggregator = _make_lineage_aggregator()
    downstream = DatasetUrn("snowflake", "dev.public.target").urn()
    sources = {
        name: DatasetUrn("snowflake", f"dev.public.{name}").urn()
        for name in ("src_new", "src_old")
    }

    def _cll(column: str, source: str) -> ColumnLineageInfo:
        return ColumnLineageInfo(
            downstream=DownstreamColumnRef(table=downstream, column=column),
            upstreams=[ColumnRef(table=source, column=column)],
        )

    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="INSERT INTO target (a, b) SELECT a, b FROM src_new",
            upstreams=[sources["src_new"]],
            downstream=downstream,
            column_lineage=[
                _cll("a", sources["src_new"]),
                _cll("b", sources["src_new"]),
            ],
            timestamp=_ts(2),
        )
    )
    # An older query adding a second upstream to an already-seen column.
    aggregator.add_preparsed_query(
        PreparsedQuery(
            query_id=None,
            query_text="INSERT INTO target (a) SELECT a FROM src_old",
            upstreams=[sources["src_old"]],
            downstream=downstream,
            column_lineage=[_cll("a", sources["src_old"])],
            timestamp=_ts(1),
        )
    )

    lineage = _target_lineage(aggregator, downstream)
    assert [u.dataset for u in lineage.upstreams] == [sources["src_new"]]
    created = lineage.upstreams[0].created
    assert created is not None
    assert created.time == expected_created_ts * 1000
    assert lineage.fineGrainedLineages is not None
    assert [(f.downstreams, f.upstreams) for f in lineage.fineGrainedLineages] == [
        (
            [f"urn:li:schemaField:({downstream},{column})"],
            [f"urn:li:schemaField:({sources[source]},{column})"],
        )
        for column, source in expected_columns
    ]
    assert (
        aggregator.report.num_downstreams_with_lineage_walk_stopped_early
        == stopped_early
    )


def test_parse_failures_do_not_quote_sql() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    unparseable = "select a from t where email = 'jane.doe@example.com' and ((("
    view_urn = DatasetUrn("redshift", "dev.public.broken_view")

    aggregator.add_observed_query(
        ObservedQuery(
            query=unparseable,
            default_db="dev",
            default_schema="public",
            query_hash="query_123",
            source_query_id="job_1",
        )
    )
    aggregator.add_view_definition(
        view_urn=view_urn,
        view_definition=unparseable,
        default_db="dev",
        default_schema="public",
    )
    list(aggregator.gen_metadata())

    report = aggregator.report
    shape = "select <name1> from <name2> where <name3> = ? and ( ( ("
    assert list(report.observed_query_parse_failures) == [
        f"ParseError on query query_123, source id job_1: {shape}"
    ]
    assert report.views_parse_failures[view_urn.urn()] == f"ParseError: {shape}"
    assert "jane.doe@example.com" not in str(report.as_obj())


def test_parse_failure_without_query_hash_has_no_query_id() -> None:
    aggregator = SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    )

    # A hash of the raw text would raise on this lone surrogate.
    aggregator.add_observed_query(
        ObservedQuery(
            query="select 'a\ud800' from (((", default_db="dev", default_schema="public"
        )
    )

    assert list(aggregator.report.observed_query_parse_failures) == [
        "ParseError: select ? from ( ( ("
    ]
