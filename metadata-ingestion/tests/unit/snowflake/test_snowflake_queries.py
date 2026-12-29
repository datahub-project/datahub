import contextlib
import itertools
import json
import re
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, Optional, Set
from unittest.mock import Mock, patch

import pytest
import sqlglot
from sqlglot.dialects.snowflake import Snowflake

from datahub.configuration.common import AllowDenyPattern
from datahub.configuration.time_window_config import (
    BaseTimeWindowConfig,
    BucketDuration,
)
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.source.snowflake.snowflake_config import (
    QueryDedupStrategyType,
    SnowflakeIdentifierConfig,
)
from datahub.ingestion.source.snowflake.snowflake_queries import (
    QueryLogQueryBuilder,
    SnowflakeQueriesExtractor,
    SnowflakeQueriesExtractorConfig,
)
from datahub.ingestion.source.snowflake.snowflake_query import (
    _PLAIN_LITERAL_PATTERN_RE,
    SnowflakeQuery,
    _compose_deny,
    _make_composable,
)
from datahub.ingestion.source.snowflake.snowflake_utils import (
    SnowflakeFilter,
    SnowflakeIdentifierBuilder,
)
from datahub.ingestion.source.state.redundant_run_skip_handler import (
    RedundantQueriesRunSkipHandler,
)
from datahub.metadata.schema_classes import UpstreamLineageClass
from datahub.sql_parsing.sql_parsing_aggregator import (
    ObservedQuery,
    PreparsedQuery,
    SqlParsingAggregator,
    TableRename,
    TableSwap,
)


class TestBuildAccessHistoryDatabaseFilterCondition:
    @pytest.mark.parametrize(
        "database_pattern,additional_database_names,expected",
        [
            pytest.param(
                None,
                None,
                "TRUE",
                id="no_pattern_no_additional_dbs",
            ),
            pytest.param(
                AllowDenyPattern(),
                None,
                "TRUE",
                id="empty_pattern_no_additional_dbs",
            ),
            pytest.param(
                None,
                [],
                "TRUE",
                id="no_pattern_empty_additional_dbs",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*')) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*')) > 0 OR (SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'PROD_.*'))",
                id="allow_pattern_only",
            ),
            pytest.param(
                AllowDenyPattern(deny=[".*_TEMP"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP')) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP')) > 0 OR (SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) NOT RLIKE '.*_TEMP'))",
                id="deny_pattern_only",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*"], deny=[".*_TEMP"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*' AND SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP'))) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*' AND SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP'))) > 0 OR ((SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'PROD_.*' AND SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) NOT RLIKE '.*_TEMP')))",
                id="allow_and_deny_patterns",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*", "DEV_.*"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*' OR SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'DEV_.*'))) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*' OR SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'DEV_.*'))) > 0 OR ((SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'PROD_.*' OR SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'DEV_.*')))",
                id="multiple_allow_patterns",
            ),
            pytest.param(
                AllowDenyPattern(deny=[".*_TEMP", ".*_STAGING"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> ((SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP' AND SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_STAGING')))) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> ((SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP' AND SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_STAGING')))) > 0 OR (((SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) NOT RLIKE '.*_TEMP' AND SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) NOT RLIKE '.*_STAGING'))))",
                id="multiple_deny_patterns",
            ),
            pytest.param(
                None,
                ["DB1", "DB2"],
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB1' OR SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB2'))) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB1' OR SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB2'))) > 0 OR ((SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'DB1' OR SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'DB2')))",
                id="multiple_additional_database_names",
            ),
            pytest.param(
                None,
                ["SPECIAL_DB"],
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) = 'SPECIAL_DB')) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) = 'SPECIAL_DB')) > 0 OR (SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'SPECIAL_DB'))",
                id="single_additional_database_name",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*"]),
                ["DB1", "DB2"],
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB1' OR SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB2') OR SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*')) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB1' OR SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB2') OR SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*')) > 0 OR ((SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'DB1' OR SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'DB2') OR SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'PROD_.*'))",
                id="pattern_with_additional_database_names",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*", "DEV_.*"], deny=[".*_TEMP"]),
                ["SPECIAL_DB"],
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) = 'SPECIAL_DB' OR ((SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*' OR SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'DEV_.*') AND SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP'))) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) = 'SPECIAL_DB' OR ((SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD_.*' OR SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'DEV_.*') AND SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP'))) > 0 OR (SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'SPECIAL_DB' OR ((SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'PROD_.*' OR SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'DEV_.*') AND SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) NOT RLIKE '.*_TEMP')))",
                id="complex_pattern_with_additional_database_names",
            ),
            pytest.param(
                AllowDenyPattern(allow=[".*"]),
                None,
                "TRUE",
                id="default_allow_pattern_ignored",
            ),
            pytest.param(
                AllowDenyPattern(allow=[".*"], deny=[".*_TEMP"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP')) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*_TEMP')) > 0 OR (SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) NOT RLIKE '.*_TEMP'))",
                id="default_allow_pattern_with_deny_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD'_.*"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD''_.*')) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE 'PROD''_.*')) > 0 OR (SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) RLIKE 'PROD''_.*'))",
                id="sql_injection_protection_allow_pattern",
            ),
            pytest.param(
                AllowDenyPattern(deny=[".*'_TEMP"]),
                None,
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*''_TEMP')) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '.*''_TEMP')) > 0 OR (SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) NOT RLIKE '.*''_TEMP'))",
                id="sql_injection_protection_deny_pattern",
            ),
            pytest.param(
                None,
                ["DB'1", "DB'2"],
                "(ARRAY_SIZE(FILTER(direct_objects_accessed, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB''1' OR SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB''2'))) > 0 OR ARRAY_SIZE(FILTER(objects_modified, o -> (SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB''1' OR SPLIT_PART(UPPER(o:objectName), '.', 1) = 'DB''2'))) > 0 OR ((SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'DB''1' OR SPLIT_PART(UPPER(object_modified_by_ddl:objectName), '.', 1) = 'DB''2')))",
                id="sql_injection_protection_additional_database_names",
            ),
            pytest.param(
                AllowDenyPattern(allow=[]),
                None,
                "TRUE",
                id="empty_allow_pattern_list",
            ),
            pytest.param(
                AllowDenyPattern(deny=[]),
                None,
                "TRUE",
                id="empty_deny_pattern_list",
            ),
            pytest.param(
                AllowDenyPattern(allow=[], deny=[]),
                None,
                "TRUE",
                id="both_empty_pattern_lists",
            ),
        ],
    )
    def test_build_access_history_database_filter_condition(
        self, database_pattern, additional_database_names, expected
    ):
        """Test the _build_access_history_database_filter_condition method with various inputs."""
        # Create a QueryLogQueryBuilder instance to test the method
        builder = QueryLogQueryBuilder(
            start_time=datetime(year=2021, month=1, day=1),
            end_time=datetime(year=2021, month=1, day=2),
            bucket_duration=BucketDuration.HOUR,
            dedup_strategy=QueryDedupStrategyType.STANDARD,
            database_pattern=database_pattern,
            additional_database_names=additional_database_names,
        )

        result = builder._build_access_history_database_filter_condition(
            database_pattern, additional_database_names
        )
        assert result == expected


class TestQueryLogQueryBuilder:
    def test_non_implemented_strategy(self):
        with pytest.raises(NotImplementedError):
            QueryLogQueryBuilder(
                start_time=datetime(year=2021, month=1, day=1),
                end_time=datetime(year=2021, month=1, day=1),
                bucket_duration=BucketDuration.HOUR,
                deny_usernames=None,
                dedup_strategy="DUMMY",  # type: ignore[arg-type]
            ).build_enriched_query_log_query()

    def test_fetch_query_for_all_strategies(self):
        for strategy in QueryDedupStrategyType:
            query = QueryLogQueryBuilder(
                start_time=datetime(year=2021, month=1, day=1),
                end_time=datetime(year=2021, month=1, day=1),
                bucket_duration=BucketDuration.HOUR,
                dedup_strategy=strategy,
            ).build_enriched_query_log_query()
            # SQL parsing should succeed
            sqlglot.parse(query, dialect=Snowflake)

    def test_query_with_database_pattern_filtering(self):
        """Test that database pattern filtering generates valid SQL."""
        database_pattern = AllowDenyPattern(allow=["PROD_.*"], deny=[".*_TEMP"])

        query = QueryLogQueryBuilder(
            start_time=datetime(year=2021, month=1, day=1),
            end_time=datetime(year=2021, month=1, day=2),
            bucket_duration=BucketDuration.HOUR,
            deny_usernames=None,
            dedup_strategy=QueryDedupStrategyType.STANDARD,
            database_pattern=database_pattern,
        ).build_enriched_query_log_query()

        # SQL parsing should succeed
        sqlglot.parse(query, dialect=Snowflake)

    def test_query_with_additional_database_names(self):
        """Test that additional database names generate valid SQL."""
        additional_database_names = ["SPECIAL_DB", "ANALYTICS_DB"]

        query = QueryLogQueryBuilder(
            start_time=datetime(year=2021, month=1, day=1),
            end_time=datetime(year=2021, month=1, day=2),
            bucket_duration=BucketDuration.HOUR,
            dedup_strategy=QueryDedupStrategyType.NONE,
            additional_database_names=additional_database_names,
        ).build_enriched_query_log_query()

        # SQL parsing should succeed
        sqlglot.parse(query, dialect=Snowflake)

    def test_query_with_combined_database_filtering(self):
        """Test that both database patterns and additional database names generate valid SQL."""
        database_pattern = AllowDenyPattern(allow=["PROD_.*"])
        additional_database_names = ["SPECIAL_DB"]

        query = QueryLogQueryBuilder(
            start_time=datetime(year=2021, month=1, day=1),
            end_time=datetime(year=2021, month=1, day=2),
            bucket_duration=BucketDuration.HOUR,
            deny_usernames=None,
            dedup_strategy=QueryDedupStrategyType.STANDARD,
            database_pattern=database_pattern,
            additional_database_names=additional_database_names,
        ).build_enriched_query_log_query()

        # SQL parsing should succeed
        sqlglot.parse(query, dialect=Snowflake)


class TestBuildUserFilter:
    @pytest.mark.parametrize(
        "deny_usernames,allow_usernames,expected",
        [
            pytest.param(
                None,
                None,
                "TRUE",
                id="no_filters",
            ),
            pytest.param(
                [],
                [],
                "TRUE",
                id="empty_lists",
            ),
            pytest.param(
                None,
                [],
                "TRUE",
                id="none_deny_empty_allow",
            ),
            pytest.param(
                [],
                None,
                "TRUE",
                id="empty_deny_none_allow",
            ),
            pytest.param(
                ["SERVICE_USER"],
                None,
                "(user_name NOT ILIKE 'SERVICE_USER')",
                id="single_deny_exact",
            ),
            pytest.param(
                ["SERVICE_%"],
                None,
                "(user_name NOT ILIKE 'SERVICE_%')",
                id="single_deny_pattern",
            ),
            pytest.param(
                ["SERVICE_%", "ADMIN_%"],
                None,
                "(user_name NOT ILIKE 'SERVICE_%' AND user_name NOT ILIKE 'ADMIN_%')",
                id="multiple_deny_patterns",
            ),
            pytest.param(
                None,
                ["ANALYST_USER"],
                "(user_name ILIKE 'ANALYST_USER')",
                id="single_allow_exact",
            ),
            pytest.param(
                None,
                ["ANALYST_%"],
                "(user_name ILIKE 'ANALYST_%')",
                id="single_allow_pattern",
            ),
            pytest.param(
                None,
                ["ANALYST_%", "%_USER"],
                "(user_name ILIKE 'ANALYST_%' OR user_name ILIKE '%_USER')",
                id="multiple_allow_patterns",
            ),
            pytest.param(
                ["SERVICE_%"],
                ["ANALYST_%"],
                "(user_name NOT ILIKE 'SERVICE_%') AND (user_name ILIKE 'ANALYST_%')",
                id="single_deny_and_single_allow",
            ),
            pytest.param(
                ["SERVICE_%", "ADMIN_%"],
                ["ANALYST_%", "%_USER"],
                "(user_name NOT ILIKE 'SERVICE_%' AND user_name NOT ILIKE 'ADMIN_%') AND (user_name ILIKE 'ANALYST_%' OR user_name ILIKE '%_USER')",
                id="multiple_deny_and_multiple_allow",
            ),
            pytest.param(
                ["TEST_ANALYST_%"],
                ["TEST_%"],
                "(user_name NOT ILIKE 'TEST_ANALYST_%') AND (user_name ILIKE 'TEST_%')",
                id="overlapping_deny_and_allow_patterns",
            ),
            pytest.param(
                ["'SPECIAL_USER'"],
                None,
                "(user_name NOT ILIKE '''SPECIAL_USER''')",
                id="sql_injection_protection_deny",
            ),
            pytest.param(
                None,
                ["'SPECIAL_USER'"],
                "(user_name ILIKE '''SPECIAL_USER''')",
                id="sql_injection_protection_allow",
            ),
            pytest.param(
                ["USER_O'CONNOR"],
                ["ANALYST_O'BRIEN"],
                "(user_name NOT ILIKE 'USER_O''CONNOR') AND (user_name ILIKE 'ANALYST_O''BRIEN')",
                id="sql_injection_protection_both",
            ),
        ],
    )
    def test_build_user_filter(self, deny_usernames, allow_usernames, expected):
        """Test the _build_user_filter method with various combinations of deny and allow patterns."""
        # Create a QueryLogQueryBuilder instance to test the method
        builder = QueryLogQueryBuilder(
            start_time=datetime(year=2021, month=1, day=1),
            end_time=datetime(year=2021, month=1, day=2),
            bucket_duration=BucketDuration.HOUR,
            deny_usernames=deny_usernames,
            allow_usernames=allow_usernames,
            dedup_strategy=QueryDedupStrategyType.STANDARD,
        )

        result = builder._build_user_filter(deny_usernames, allow_usernames)
        assert result == expected


class TestSnowflakeViewQueries:
    def test_get_views_for_database_query_syntax(self):
        query = SnowflakeQuery.get_views_for_database("TEST_DB")

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Validate SQL structure
        statement = parsed[0]
        assert statement is not None
        assert statement.find(sqlglot.exp.Select) is not None

        # Check that it's selecting from information_schema.views in the correct database
        from_clause = statement.find(sqlglot.exp.From)
        assert from_clause is not None
        table_name = str(from_clause.this).replace('"', "")
        assert table_name == "TEST_DB.information_schema.views"

    def test_get_views_for_schema_query_syntax(self):
        query = SnowflakeQuery.get_views_for_schema("TEST_DB", "PUBLIC")

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Validate SQL structure
        statement = parsed[0]
        assert statement is not None
        assert statement.find(sqlglot.exp.Select) is not None

        # Check that it's selecting from information_schema.views in the correct database
        from_clause = statement.find(sqlglot.exp.From)
        assert from_clause is not None
        table_name = str(from_clause.this).replace('"', "")
        assert table_name == "TEST_DB.information_schema.views"

        # Check that it has a WHERE clause filtering by schema
        where_clause = statement.find(sqlglot.exp.Where)
        assert where_clause is not None
        where_str = str(where_clause).upper()
        assert "TABLE_SCHEMA" in where_str and "PUBLIC" in where_str


class TestSnowflakeQueriesExtractorOptimization:
    """Tests for the query fetch optimization when all features are disabled."""

    def _create_mock_extractor(
        self,
        include_lineage: bool = False,
        include_queries: bool = False,
        include_usage_statistics: bool = False,
        include_query_usage_statistics: bool = False,
        include_operations: bool = False,
    ) -> SnowflakeQueriesExtractor:
        """Helper to create a SnowflakeQueriesExtractor with mocked dependencies."""
        mock_connection = Mock()
        mock_connection.query.return_value = []

        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
            ),
            include_lineage=include_lineage,
            include_queries=include_queries,
            include_usage_statistics=include_usage_statistics,
            include_query_usage_statistics=include_query_usage_statistics,
            include_operations=include_operations,
        )

        mock_report = Mock()
        mock_filters = Mock()
        mock_identifiers = Mock()
        mock_identifiers.platform = "snowflake"
        mock_identifiers.identifier_config = SnowflakeIdentifierConfig()

        extractor = SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=mock_report,
            filters=mock_filters,
            identifiers=mock_identifiers,
        )

        return extractor

    def test_fetch_queries_when_lineage_enabled(self):
        """Test that query fetching happens when lineage is enabled."""
        extractor = self._create_mock_extractor(
            include_lineage=True,
            include_queries=False,
            include_usage_statistics=False,
            include_query_usage_statistics=False,
            include_operations=False,
        )

        with (
            patch.object(extractor, "fetch_users", return_value={}) as mock_fetch_users,
            patch.object(
                extractor, "fetch_copy_history", return_value=[]
            ) as mock_fetch_copy_history,
            patch.object(
                extractor, "fetch_query_log", return_value=[]
            ) as mock_fetch_query_log,
        ):
            list(extractor.get_workunits_internal())

            mock_fetch_users.assert_called_once()
            mock_fetch_copy_history.assert_called_once()
            mock_fetch_query_log.assert_called_once()

    def test_fetch_queries_when_usage_statistics_enabled(self):
        """Test that query fetching happens when usage statistics are enabled."""
        extractor = self._create_mock_extractor(
            include_lineage=False,
            include_queries=False,
            include_usage_statistics=True,
            include_query_usage_statistics=False,
            include_operations=False,
        )

        with (
            patch.object(extractor, "fetch_users", return_value={}),
            patch.object(
                extractor, "fetch_copy_history", return_value=[]
            ) as mock_fetch_copy_history,
            patch.object(
                extractor, "fetch_query_log", return_value=[]
            ) as mock_fetch_query_log,
        ):
            list(extractor.get_workunits_internal())

            mock_fetch_copy_history.assert_called_once()
            mock_fetch_query_log.assert_called_once()

    def test_fetch_queries_when_operations_enabled(self):
        """Test that query fetching happens when operations are enabled."""
        extractor = self._create_mock_extractor(
            include_lineage=False,
            include_queries=False,
            include_usage_statistics=False,
            include_query_usage_statistics=False,
            include_operations=True,
        )

        with (
            patch.object(extractor, "fetch_users", return_value={}),
            patch.object(
                extractor, "fetch_copy_history", return_value=[]
            ) as mock_fetch_copy_history,
            patch.object(
                extractor, "fetch_query_log", return_value=[]
            ) as mock_fetch_query_log,
        ):
            list(extractor.get_workunits_internal())

            mock_fetch_copy_history.assert_called_once()
            mock_fetch_query_log.assert_called_once()

    def test_fetch_queries_when_any_single_feature_enabled(self):
        """Test that query fetching happens when any single feature is enabled."""
        features = [
            "include_lineage",
            "include_queries",
            "include_usage_statistics",
            "include_query_usage_statistics",
            "include_operations",
        ]

        for feature in features:
            kwargs = {f: False for f in features}
            kwargs[feature] = True

            extractor = self._create_mock_extractor(**kwargs)

            with (
                patch.object(extractor, "fetch_users", return_value={}),
                patch.object(
                    extractor, "fetch_copy_history", return_value=[]
                ) as mock_fetch_copy_history,
                patch.object(
                    extractor, "fetch_query_log", return_value=[]
                ) as mock_fetch_query_log,
            ):
                list(extractor.get_workunits_internal())

                # Verify fetches were called
                mock_fetch_copy_history.assert_called_once()
                mock_fetch_query_log.assert_called_once()

    def test_report_counts_with_disabled_features(self):
        """Test that report counts are zero when features are disabled."""
        extractor = self._create_mock_extractor(
            include_lineage=False,
            include_queries=False,
            include_usage_statistics=False,
            include_query_usage_statistics=False,
            include_operations=False,
        )

        with (
            patch.object(extractor, "fetch_users", return_value={}),
            patch.object(extractor, "fetch_copy_history", return_value=[]),
            patch.object(extractor, "fetch_query_log", return_value=[]),
        ):
            list(extractor.get_workunits_internal())

            # Verify that num_preparsed_queries is 0
            assert extractor.report.sql_aggregator is not None
            assert extractor.report.sql_aggregator.num_preparsed_queries == 0


class TestSnowflakeQueryParser:
    """
    Tests for SnowflakeQueriesExtractor._parse_audit_log_row,
    focusing on handling of corrupted audit log results from Snowflake.
    """

    def test_parse_query_with_empty_column_name_returns_observed_query(self):
        """Test that a corrupted audit log entry with an empty column name falls back to ObservedQuery."""
        mock_connection = Mock()
        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
            ),
        )
        mock_report = Mock()
        mock_filters = Mock()
        mock_identifiers = Mock(spec=SnowflakeIdentifierBuilder)
        mock_identifiers.platform = "snowflake"
        mock_identifiers.identifier_config = SnowflakeIdentifierConfig()
        mock_identifiers.gen_dataset_urn = Mock(
            return_value="urn:li:dataset:(urn:li:dataPlatform:snowflake,test_db.test_schema.test_table,PROD)"
        )
        mock_identifiers.get_dataset_identifier_from_qualified_name = Mock(
            return_value="test_db.test_schema.test_table"
        )
        mock_identifiers.snowflake_identifier = Mock(side_effect=lambda x: x)
        mock_identifiers.get_user_identifier = Mock(return_value="test_user")

        extractor = SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=mock_report,
            filters=mock_filters,
            identifiers=mock_identifiers,
        )

        # Simulate a Snowflake access history row with empty column name
        row = {
            "QUERY_ID": "test_query_123",
            "ROOT_QUERY_ID": None,
            "QUERY_TEXT": "SELECT * FROM test_table WHERE id = 1",
            "QUERY_TYPE": "SELECT",
            "SESSION_ID": "session_123",
            "USER_NAME": "test_user",
            "ROLE_NAME": "test_role",
            "QUERY_START_TIME": datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
            "END_TIME": datetime(2021, 1, 1, 12, 0, 1, tzinfo=timezone.utc),
            "QUERY_DURATION": 1000,
            "ROWS_INSERTED": 0,
            "ROWS_UPDATED": 0,
            "ROWS_DELETED": 0,
            "DEFAULT_DB": "test_db",
            "DEFAULT_SCHEMA": "test_schema",
            "QUERY_COUNT": 1,
            "QUERY_SECONDARY_FINGERPRINT": "fingerprint_123",
            "DIRECT_OBJECTS_ACCESSED": json.dumps(
                [
                    {
                        "objectName": "test_db.test_schema.test_table",
                        "objectDomain": "Table",
                        "columns": [
                            {"columnName": "id"},
                            {"columnName": ""},  # Empty column name
                            {"columnName": "name"},
                        ],
                    }
                ]
            ),
            "OBJECTS_MODIFIED": json.dumps([]),
            "OBJECT_MODIFIED_BY_DDL": None,
        }

        users: dict = {}

        results = list(extractor._parse_audit_log_row(row, users))

        assert len(results) == 1
        result = results[0]
        assert isinstance(result, ObservedQuery), (
            f"Expected ObservedQuery but got {type(result)}"
        )
        assert result.query == "SELECT * FROM test_table WHERE id = 1"
        assert result.session_id == "session_123"
        assert result.default_db == "test_db"
        assert result.default_schema == "test_schema"

    def test_refresh_dynamic_table_statement_is_filtered(self):
        """fetch_query_log drops dynamic-table refresh bookkeeping statements before parsing,
        so they feed neither lineage nor usage (and cannot cross-attribute)."""
        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
            ),
        )
        mock_identifiers = Mock(spec=SnowflakeIdentifierBuilder)
        mock_identifiers.platform = "snowflake"
        mock_identifiers.identifier_config = SnowflakeIdentifierConfig()
        mock_identifiers.get_user_identifier = Mock(return_value="u")

        extractor = SnowflakeQueriesExtractor(
            connection=Mock(),
            config=config,
            structured_report=Mock(),
            filters=Mock(),
            identifiers=mock_identifiers,
        )

        parsed_query_types = []

        def spy(row, users):
            parsed_query_types.append(row["QUERY_TYPE"])
            return iter(())

        with (
            patch.object(extractor, "_parse_audit_log_row", side_effect=spy),
            patch.object(
                extractor.structured_reporter,
                "report_exc",
                return_value=contextlib.nullcontext(),
            ),
            patch.object(
                extractor.connection,
                "query",
                return_value=[
                    {"QUERY_TYPE": "REFRESH_DYNAMIC_TABLE_AT_REFRESH_VERSION"},
                    {"QUERY_TYPE": "SELECT"},
                ],
            ),
        ):
            list(extractor.fetch_query_log({}))

        # The refresh row is dropped before the parser; only the SELECT reaches it.
        assert parsed_query_types == ["SELECT"]
        assert extractor.report.num_dynamic_table_refresh_stmts_filtered == 1

    def test_parse_query_with_valid_columns_returns_preparsed_query(self):
        """Test that queries with all valid column names return PreparsedQuery."""
        mock_connection = Mock()
        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
            ),
        )
        mock_report = Mock()
        mock_filters = Mock()
        mock_identifiers = Mock(spec=SnowflakeIdentifierBuilder)
        mock_identifiers.platform = "snowflake"
        mock_identifiers.identifier_config = SnowflakeIdentifierConfig()
        mock_identifiers.gen_dataset_urn = Mock(
            return_value="urn:li:dataset:(urn:li:dataPlatform:snowflake,test_db.test_schema.test_table,PROD)"
        )
        mock_identifiers.get_dataset_identifier_from_qualified_name = Mock(
            return_value="test_db.test_schema.test_table"
        )
        mock_identifiers.snowflake_identifier = Mock(side_effect=lambda x: x)
        mock_identifiers.get_user_identifier = Mock(return_value="test_user")

        extractor = SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=mock_report,
            filters=mock_filters,
            identifiers=mock_identifiers,
        )

        # Simulate a Snowflake access history row with valid column names
        row = {
            "QUERY_ID": "test_query_456",
            "ROOT_QUERY_ID": None,
            "QUERY_TEXT": "SELECT id, name FROM test_table",
            "QUERY_TYPE": "SELECT",
            "SESSION_ID": "session_456",
            "USER_NAME": "test_user",
            "ROLE_NAME": "test_role",
            "QUERY_START_TIME": datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
            "END_TIME": datetime(2021, 1, 1, 12, 0, 1, tzinfo=timezone.utc),
            "QUERY_DURATION": 1000,
            "ROWS_INSERTED": 0,
            "ROWS_UPDATED": 0,
            "ROWS_DELETED": 0,
            "DEFAULT_DB": "test_db",
            "DEFAULT_SCHEMA": "test_schema",
            "QUERY_COUNT": 1,
            "QUERY_SECONDARY_FINGERPRINT": "fingerprint_456",
            "DIRECT_OBJECTS_ACCESSED": json.dumps(
                [
                    {
                        "objectName": "test_db.test_schema.test_table",
                        "objectDomain": "Table",
                        "columns": [
                            {"columnName": "id"},
                            {"columnName": "name"},
                        ],
                    }
                ]
            ),
            "OBJECTS_MODIFIED": json.dumps([]),
            "OBJECT_MODIFIED_BY_DDL": None,
        }

        users: dict = {}

        results = list(extractor._parse_audit_log_row(row, users))

        assert len(results) == 1
        result = results[0]
        assert isinstance(result, PreparsedQuery), (
            f"Expected PreparsedQuery but got {type(result)}"
        )
        assert result.query_text == "SELECT id, name FROM test_table"


class TestParseDdlQuery:
    """Tests for parse_ddl_query handling of Snowflake access_history DDL payloads.

    Snowflake's 2026_01 BCR bundle (which includes BCR-2178) changed the format
    of object_modified_by_ddl properties from {"key": {"value": "..."}} to
    {"key": "..."}. parse_ddl_query must handle both formats.

    All test payloads are from real Snowflake access_history rows observed on a
    test instance before and after enabling the 2026_01 BCR bundle.
    """

    @staticmethod
    def _create_extractor() -> SnowflakeQueriesExtractor:
        mock_connection = Mock()
        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
            ),
        )
        structured_report = SourceReport()
        mock_filters = Mock()
        mock_identifiers = Mock(spec=SnowflakeIdentifierBuilder)
        mock_identifiers.platform = "snowflake"
        mock_identifiers.identifier_config = SnowflakeIdentifierConfig()
        mock_identifiers.gen_dataset_urn = Mock(
            side_effect=lambda x: (
                f"urn:li:dataset:(urn:li:dataPlatform:snowflake,{x},PROD)"
            )
        )
        mock_identifiers.get_dataset_identifier_from_qualified_name = Mock(
            side_effect=lambda x: x.lower()
        )
        mock_identifiers.snowflake_identifier = Mock(side_effect=lambda x: x)
        mock_identifiers.get_user_identifier = Mock(return_value="test_user")

        return SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=structured_report,
            filters=mock_filters,
            identifiers=mock_identifiers,
        )

    def test_rename_table_pre_2026_01_bcr(self):
        """Pre-BCR RENAME_TABLE: properties use {"value": ...} wrapper."""
        extractor = self._create_extractor()
        ts = datetime(2026, 2, 25, 12, 0, 0, tzinfo=timezone.utc)

        ddl = {
            "objectDomain": "Table",
            "objectId": 6307261,
            "objectName": "MAX_TEST.PUBLIC.TEST_DDL_CLONE",
            "operationType": "ALTER",
            "properties": {"objectName": {"value": "MAX_TEST.PUBLIC.TEST_DDL_RENAMED"}},
        }

        result = extractor.parse_ddl_query(
            query="ALTER TABLE TEST_DDL_CLONE RENAME TO TEST_DDL_RENAMED",
            session_id="session-1",
            timestamp=ts,
            object_modified_by_ddl=ddl,
            query_type="RENAME_TABLE",
        )

        assert isinstance(result, TableRename)
        assert "test_ddl_clone" in result.original_urn
        assert "test_ddl_renamed" in result.new_urn

    def test_rename_table_post_2026_01_bcr(self):
        """Post-BCR RENAME_TABLE: properties are flattened strings."""
        extractor = self._create_extractor()
        ts = datetime(2026, 2, 25, 12, 0, 0, tzinfo=timezone.utc)

        ddl = {
            "objectDomain": "Table",
            "objectId": 6311319,
            "objectName": "MAX_TEST.PUBLIC.TEST_DDL_CLONE",
            "operationType": "ALTER",
            "properties": {"objectName": "MAX_TEST.PUBLIC.TEST_DDL_RENAMED"},
        }

        result = extractor.parse_ddl_query(
            query="ALTER TABLE TEST_DDL_CLONE RENAME TO TEST_DDL_RENAMED",
            session_id="session-1",
            timestamp=ts,
            object_modified_by_ddl=ddl,
            query_type="RENAME_TABLE",
        )

        assert isinstance(result, TableRename)
        assert "test_ddl_clone" in result.original_urn
        assert "test_ddl_renamed" in result.new_urn

    def test_swap_table_pre_2026_01_bcr(self):
        """Pre-BCR SWAP: properties use {"value": ...} wrapper."""
        extractor = self._create_extractor()
        ts = datetime(2026, 2, 25, 12, 0, 0, tzinfo=timezone.utc)

        ddl = {
            "objectDomain": "Table",
            "objectId": 6321270,
            "objectName": "MAX_TEST.PUBLIC.TEST_DDL_CLONE",
            "operationType": "ALTER",
            "properties": {
                "swapTargetDomain": {"value": "Table"},
                "swapTargetId": {"value": 6321270},
                "swapTargetName": {"value": "MAX_TEST.PUBLIC.TEST_DDL_REPRO"},
            },
        }

        result = extractor.parse_ddl_query(
            query="ALTER TABLE TEST_DDL_CLONE SWAP WITH TEST_DDL_REPRO",
            session_id="session-1",
            timestamp=ts,
            object_modified_by_ddl=ddl,
            query_type="ALTER",
        )

        assert isinstance(result, TableSwap)
        assert "test_ddl_clone" in result.urn1
        assert "test_ddl_repro" in result.urn2

    def test_swap_table_post_2026_01_bcr(self):
        """Post-BCR SWAP: properties are flattened strings."""
        extractor = self._create_extractor()
        ts = datetime(2026, 2, 25, 12, 0, 0, tzinfo=timezone.utc)

        ddl = {
            "objectDomain": "Table",
            "objectId": 6290396,
            "objectName": "MAX_TEST.PUBLIC.TEST_DDL_CLONE",
            "operationType": "ALTER",
            "properties": {
                "swapTargetDomain": "Table",
                "swapTargetId": 6290396,
                "swapTargetName": "MAX_TEST.PUBLIC.TEST_DDL_REPRO",
            },
        }

        result = extractor.parse_ddl_query(
            query="ALTER TABLE TEST_DDL_CLONE SWAP WITH TEST_DDL_REPRO",
            session_id="session-1",
            timestamp=ts,
            object_modified_by_ddl=ddl,
            query_type="ALTER",
        )

        assert isinstance(result, TableSwap)
        assert "test_ddl_clone" in result.urn1
        assert "test_ddl_repro" in result.urn2

    def test_non_dict_ddl_returns_none(self):
        """Non-dict object_modified_by_ddl (e.g. a plain string from
        json.loads of a JSON string value) is gracefully dropped."""
        extractor = self._create_extractor()
        ts = datetime(2026, 2, 25, 12, 0, 0, tzinfo=timezone.utc)

        result = extractor.parse_ddl_query(
            query="ALTER SESSION SET QUERY_TAG = 'test'",
            session_id="session-1",
            timestamp=ts,
            object_modified_by_ddl="ALTER SESSION SET QUERY_TAG = 'test'",  # type: ignore[arg-type]
            query_type="ALTER_SESSION",
        )
        assert result is None

    def test_non_alter_ddl_dropped(self):
        """A well-formed CREATE DDL is dropped — parse_ddl_query only handles
        ALTER RENAME/SWAP."""
        extractor = self._create_extractor()
        ts = datetime(2026, 2, 25, 12, 0, 0, tzinfo=timezone.utc)

        ddl = {
            "objectDomain": "Table",
            "objectId": 12345,
            "objectName": "MAX_TEST.PUBLIC.TEST_DDL_REPRO",
            "operationType": "CREATE",
            "properties": {},
        }

        result = extractor.parse_ddl_query(
            query="CREATE TABLE TEST_DDL_REPRO (id INT)",
            session_id="session-1",
            timestamp=ts,
            object_modified_by_ddl=ddl,
            query_type="CREATE",
        )
        assert result is None

    # -- _parse_audit_log_row integration tests --

    @staticmethod
    def _make_row(
        object_modified_by_ddl_json: str,
        query_text: str = "ALTER TABLE T RENAME TO T2",
        query_type: str = "RENAME_TABLE",
    ) -> dict:
        """Build a minimal access_history row."""
        return {
            "QUERY_ID": "test-query-1",
            "ROOT_QUERY_ID": None,
            "QUERY_TEXT": query_text,
            "QUERY_TYPE": query_type,
            "SESSION_ID": "session-1",
            "USER_NAME": "SVC_DATAHUB",
            "ROLE_NAME": "DATAHUB_ROLE",
            "QUERY_START_TIME": datetime(2026, 2, 25, 12, 0, 0, tzinfo=timezone.utc),
            "END_TIME": datetime(2026, 2, 25, 12, 0, 1, tzinfo=timezone.utc),
            "QUERY_DURATION": 100,
            "ROWS_INSERTED": 0,
            "ROWS_UPDATED": 0,
            "ROWS_DELETED": 0,
            "DEFAULT_DB": "MAX_TEST",
            "DEFAULT_SCHEMA": "PUBLIC",
            "QUERY_COUNT": 1,
            "QUERY_SECONDARY_FINGERPRINT": "fp-1",
            "DIRECT_OBJECTS_ACCESSED": json.dumps([]),
            "OBJECTS_MODIFIED": json.dumps([]),
            "OBJECT_MODIFIED_BY_DDL": object_modified_by_ddl_json,
        }

    def test_audit_log_row_string_ddl_no_failures(self):
        """_parse_audit_log_row gracefully handles a string-valued
        object_modified_by_ddl without accumulating report failures."""
        extractor = self._create_extractor()
        row = self._make_row(
            json.dumps("ALTER SESSION SET QUERY_TAG = 'test'"),
            query_text="ALTER SESSION SET QUERY_TAG = 'test'",
            query_type="ALTER_SESSION",
        )

        results = list(extractor._parse_audit_log_row(row, {}))
        assert len(results) == 0
        assert not extractor.structured_reporter.failures

    def test_audit_log_row_rename_post_2026_01_bcr(self):
        """End-to-end: _parse_audit_log_row correctly produces a TableRename
        from a post-BCR RENAME_TABLE payload."""
        extractor = self._create_extractor()
        ddl = {
            "objectDomain": "Table",
            "objectId": 6311319,
            "objectName": "MAX_TEST.PUBLIC.TEST_DDL_CLONE",
            "operationType": "ALTER",
            "properties": {"objectName": "MAX_TEST.PUBLIC.TEST_DDL_RENAMED"},
        }
        row = self._make_row(json.dumps(ddl))

        results = list(extractor._parse_audit_log_row(row, {}))
        assert len(results) == 1
        assert isinstance(results[0], TableRename)


class TestSnowflakeQueriesExtractorStatefulTimeWindowIngestion:
    """Tests for stateful time window ingestion support in queries v2."""

    def _create_mock_extractor(
        self,
        include_usage_statistics: bool = False,
        redundant_run_skip_handler: Optional[RedundantQueriesRunSkipHandler] = None,
        bucket_duration: BucketDuration = BucketDuration.DAY,
    ) -> SnowflakeQueriesExtractor:
        """Helper to create a SnowflakeQueriesExtractor with mocked dependencies."""
        mock_connection = Mock()
        mock_connection.query.return_value = []

        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
                bucket_duration=bucket_duration,
            ),
            include_usage_statistics=include_usage_statistics,
        )

        mock_report = Mock()
        mock_filters = Mock()
        mock_identifiers = Mock()
        mock_identifiers.platform = "snowflake"
        mock_identifiers.identifier_config = SnowflakeIdentifierConfig()

        extractor = SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=mock_report,
            filters=mock_filters,
            identifiers=mock_identifiers,
            redundant_run_skip_handler=redundant_run_skip_handler,
        )

        return extractor

    def test_time_window_adjusted_with_handler(self):
        """Test that time window is adjusted when handler is provided."""
        adjusted_start_time = datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        adjusted_end_time = datetime(2021, 1, 2, 12, 0, 0, tzinfo=timezone.utc)

        mock_handler = Mock(spec=RedundantQueriesRunSkipHandler)
        mock_handler.suggest_run_time_window.return_value = (
            adjusted_start_time,
            adjusted_end_time,
        )

        extractor = self._create_mock_extractor(
            redundant_run_skip_handler=mock_handler,
        )

        mock_handler.suggest_run_time_window.assert_called_once()
        assert extractor.start_time == adjusted_start_time
        assert extractor.end_time == adjusted_end_time

    def test_time_window_not_adjusted_without_handler(self):
        """Test that time window is not adjusted when no handler is provided."""
        original_start_time = datetime(2021, 1, 1, tzinfo=timezone.utc)
        original_end_time = datetime(2021, 1, 2, tzinfo=timezone.utc)

        extractor = self._create_mock_extractor(
            redundant_run_skip_handler=None,
        )

        assert extractor.start_time == original_start_time
        assert extractor.end_time == original_end_time

    def test_bucket_alignment_with_usage_statistics(self):
        """Test that start_time is aligned to bucket boundaries when usage statistics are enabled."""
        # Start time at 14:30 should be aligned to beginning of day (00:00)
        start_time_with_offset = datetime(2021, 1, 1, 14, 30, 0, tzinfo=timezone.utc)
        mock_handler = Mock(spec=RedundantQueriesRunSkipHandler)
        mock_handler.suggest_run_time_window.return_value = (
            start_time_with_offset,
            datetime(2021, 1, 2, tzinfo=timezone.utc),
        )

        extractor = self._create_mock_extractor(
            include_usage_statistics=True,
            redundant_run_skip_handler=mock_handler,
        )

        # Start time should be aligned to beginning of day
        expected_aligned_start = datetime(2021, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        assert extractor.start_time == expected_aligned_start
        # End time should remain unchanged
        assert extractor.end_time == datetime(2021, 1, 2, tzinfo=timezone.utc)

    def test_no_bucket_alignment_without_usage_statistics(self):
        """Test that start_time is NOT aligned when usage statistics are disabled."""
        start_time_with_offset = datetime(2021, 1, 1, 14, 30, 0, tzinfo=timezone.utc)
        mock_handler = Mock(spec=RedundantQueriesRunSkipHandler)
        mock_handler.suggest_run_time_window.return_value = (
            start_time_with_offset,
            datetime(2021, 1, 2, tzinfo=timezone.utc),
        )

        extractor = self._create_mock_extractor(
            include_usage_statistics=False,
            redundant_run_skip_handler=mock_handler,
        )

        # Start time should NOT be aligned
        assert extractor.start_time == start_time_with_offset
        assert extractor.end_time == datetime(2021, 1, 2, tzinfo=timezone.utc)

    def test_bucket_alignment_hourly_with_usage_statistics(self):
        """Test that start_time is aligned to hour boundaries when hourly buckets are configured."""
        start_time_with_offset = datetime(2021, 1, 1, 14, 30, 45, tzinfo=timezone.utc)
        mock_handler = Mock(spec=RedundantQueriesRunSkipHandler)
        mock_handler.suggest_run_time_window.return_value = (
            start_time_with_offset,
            datetime(2021, 1, 2, tzinfo=timezone.utc),
        )

        extractor = self._create_mock_extractor(
            include_usage_statistics=True,
            redundant_run_skip_handler=mock_handler,
            bucket_duration=BucketDuration.HOUR,
        )

        expected_aligned_start = datetime(2021, 1, 1, 14, 0, 0, tzinfo=timezone.utc)
        assert extractor.start_time == expected_aligned_start
        assert extractor.end_time == datetime(2021, 1, 2, tzinfo=timezone.utc)

    def test_state_updated_after_successful_extraction(self):
        """Test that state is updated after successful extraction when handler is provided."""
        mock_handler = Mock(spec=RedundantQueriesRunSkipHandler)
        mock_handler.suggest_run_time_window.return_value = (
            datetime(2021, 1, 1, tzinfo=timezone.utc),
            datetime(2021, 1, 2, tzinfo=timezone.utc),
        )

        extractor = self._create_mock_extractor(
            redundant_run_skip_handler=mock_handler,
        )

        with (
            patch.object(extractor, "fetch_users", return_value={}),
            patch.object(extractor, "fetch_copy_history", return_value=[]),
            patch.object(extractor, "fetch_query_log", return_value=[]),
        ):
            list(extractor.get_workunits_internal())

            mock_handler.update_state.assert_called_once_with(
                datetime(2021, 1, 1, tzinfo=timezone.utc),
                datetime(2021, 1, 2, tzinfo=timezone.utc),
                BucketDuration.DAY,
            )

    def test_state_not_updated_without_handler(self):
        """Test that state is not updated when no handler is provided."""
        extractor = self._create_mock_extractor(
            redundant_run_skip_handler=None,
        )

        with (
            patch.object(extractor, "fetch_users", return_value={}),
            patch.object(extractor, "fetch_copy_history", return_value=[]),
            patch.object(extractor, "fetch_query_log", return_value=[]),
        ):
            list(extractor.get_workunits_internal())

    def test_queries_extraction_always_runs_with_handler(self):
        """Test that queries extraction always runs even with a skip handler."""
        mock_handler = Mock(spec=RedundantQueriesRunSkipHandler)
        mock_handler.suggest_run_time_window.return_value = (
            datetime(2021, 1, 1, tzinfo=timezone.utc),
            datetime(2021, 1, 2, tzinfo=timezone.utc),
        )

        extractor = self._create_mock_extractor(
            redundant_run_skip_handler=mock_handler,
        )

        with (
            patch.object(extractor, "fetch_users", return_value={}) as mock_fetch_users,
            patch.object(
                extractor, "fetch_copy_history", return_value=[]
            ) as mock_fetch_copy_history,
            patch.object(
                extractor, "fetch_query_log", return_value=[]
            ) as mock_fetch_query_log,
        ):
            list(extractor.get_workunits_internal())

            mock_fetch_users.assert_called_once()
            mock_fetch_copy_history.assert_called_once()
            mock_fetch_query_log.assert_called_once()


class TestMultiTableInsert:
    """Test handling of conditional multi-table INSERT statements (issue #14929)."""

    UPSTREAM_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,reporting.public.updated_orders,PROD)"
    UPSTREAM_URN_2 = "urn:li:dataset:(urn:li:dataPlatform:snowflake,minerva_pii.public.order_item_pii,PROD)"
    DOWNSTREAM_URN_1 = "urn:li:dataset:(urn:li:dataPlatform:snowflake,reporting.public.tmp_reservation_ids,PROD)"
    DOWNSTREAM_URN_2 = "urn:li:dataset:(urn:li:dataPlatform:snowflake,reporting.public.tmp_order_item_created,PROD)"

    def _create_mock_extractor(
        self, structured_report: Optional[SourceReport] = None
    ) -> SnowflakeQueriesExtractor:
        """Helper to create a SnowflakeQueriesExtractor with mocked dependencies."""
        mock_connection = Mock()
        mock_connection.query.return_value = []

        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
            ),
        )

        report = (
            structured_report
            if structured_report is not None
            else Mock(spec=SourceReport)
        )
        mock_filters = Mock(spec=SnowflakeFilter)

        identifiers = SnowflakeIdentifierBuilder(
            identifier_config=SnowflakeIdentifierConfig(),
            structured_reporter=report,
        )

        extractor = SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=report,
            filters=mock_filters,
            identifiers=identifiers,
            redundant_run_skip_handler=None,
        )
        return extractor

    def _make_audit_log_row(
        self,
        objects_modified: list,
        direct_objects_accessed: list,
        query_text: str = "INSERT ALL INTO t1 SELECT * FROM src",
    ) -> dict:
        return {
            "QUERY_ID": "test-query-123",
            "QUERY_TEXT": query_text,
            "QUERY_START_TIME": datetime(2021, 1, 1, 10, 0, 0, tzinfo=timezone.utc),
            "QUERY_TYPE": "INSERT",
            "ROWS_INSERTED": 100,
            "ROWS_UPDATED": 0,
            "ROWS_DELETED": 0,
            "USER_NAME": "TEST_USER",
            "ROLE_NAME": "TEST_ROLE",
            "SESSION_ID": "12345",
            "WAREHOUSE_NAME": "TEST_WH",
            "DATABASE_NAME": "REPORTING",
            "SCHEMA_NAME": "PUBLIC",
            "DEFAULT_DB": "REPORTING",
            "DEFAULT_SCHEMA": "PUBLIC",
            "ROOT_QUERY_ID": None,
            "QUERY_COUNT": 1,
            "QUERY_SECONDARY_FINGERPRINT": None,
            "QUERY_DURATION": 1000,
            "OBJECTS_MODIFIED": json.dumps(objects_modified),
            "DIRECT_OBJECTS_ACCESSED": json.dumps(direct_objects_accessed),
            "OBJECT_MODIFIED_BY_DDL": None,
        }

    @pytest.fixture
    def audit_extractor(self) -> Iterator[SnowflakeQueriesExtractor]:
        with contextlib.closing(
            self._create_mock_extractor(SourceReport())
        ) as extractor:
            yield extractor

    @pytest.mark.parametrize(
        "column",
        [
            pytest.param({"columnName": "X", "directSources": None}, id="null"),
            pytest.param({"columnName": "X"}, id="absent"),
        ],
    )
    def test_missing_column_source_keeps_downstream_table_lineage(
        self, audit_extractor: SnowflakeQueriesExtractor, column: dict
    ) -> None:
        extractor = audit_extractor
        row = self._make_audit_log_row(
            query_text=(
                "insert all into DB.S.TARGET_A values (x) into DB.S.TARGET_B "
                "values (x) select x from DB.S.SRC"
            ),
            direct_objects_accessed=[
                {"objectName": "DB.S.SRC", "objectDomain": "Table", "columns": []}
            ],
            objects_modified=[
                {
                    "objectName": "DB.S.TARGET_A",
                    "objectDomain": "Table",
                    "columns": [column],
                },
                {"objectName": "DB.S.TARGET_B", "objectDomain": "Table", "columns": []},
            ],
        )

        with patch.object(extractor.connection, "query", return_value=[row]):
            queries = list(extractor.fetch_query_log({}))
            targets = {
                query.downstream
                for query in queries
                if isinstance(query, PreparsedQuery)
            }

        assert targets == {
            extractor.identifiers.gen_dataset_urn("db.s.target_a"),
            extractor.identifiers.gen_dataset_urn("db.s.target_b"),
        }
        for query in queries:
            assert isinstance(query, PreparsedQuery)
            assert query.upstreams == [
                extractor.identifiers.gen_dataset_urn("db.s.src")
            ]
            assert query.column_lineage == []
        assert not extractor.structured_reporter.warnings

    def test_query_count_survives_empty_audit_column_name_sql_fallback(
        self, audit_extractor: SnowflakeQueriesExtractor
    ) -> None:
        extractor = audit_extractor
        row = self._make_audit_log_row(
            query_text="select x from DB.S.SRC",
            direct_objects_accessed=[
                {
                    "objectName": "DB.S.SRC",
                    "objectDomain": "Table",
                    "columns": [{"columnName": ""}],
                }
            ],
            objects_modified=[],
        )
        row["QUERY_TYPE"] = "SELECT"
        row["QUERY_COUNT"] = 12

        with patch.object(extractor.connection, "query", return_value=[row]):
            (query,) = extractor.fetch_query_log({})

        assert isinstance(query, ObservedQuery)
        assert query.usage_multiplier == 12

    @pytest.mark.parametrize(
        "bad_column",
        [
            pytest.param(None, id="not-an-object"),
            pytest.param({}, id="missing-name"),
            pytest.param({"columnName": "", "directSources": []}, id="empty-name"),
            pytest.param(
                {"columnName": "Y", "directSources": {}}, id="invalid-sources"
            ),
            pytest.param(
                {
                    "columnName": "Y",
                    "directSources": [
                        {
                            "objectName": "DB.S.SRC",
                            "objectDomain": "Stream",
                            "columnName": 1,
                        }
                    ],
                },
                id="invalid-source-column",
            ),
        ],
    )
    def test_malformed_column_keeps_valid_columns_and_sibling_targets(
        self, audit_extractor: SnowflakeQueriesExtractor, bad_column: Optional[dict]
    ) -> None:
        extractor = audit_extractor
        row = self._make_audit_log_row(
            query_text=(
                "insert all into DB.S.TARGET_A values (x) into DB.S.TARGET_B "
                "values (x) select x from DB.S.SRC"
            ),
            direct_objects_accessed=[
                {"objectName": "DB.S.SRC", "objectDomain": "Stream", "columns": []}
            ],
            objects_modified=[
                {
                    "objectName": "DB.S.TARGET_A",
                    "objectDomain": "Table",
                    "columns": [
                        bad_column,
                        {
                            "columnName": "X",
                            "directSources": [
                                {
                                    "objectName": "DB.S.SRC",
                                    "objectDomain": "Stream",
                                    "columnName": "X",
                                }
                            ],
                        },
                    ],
                },
                {"objectName": "DB.S.TARGET_B", "objectDomain": "Table", "columns": {}},
                {"objectDomain": "Table", "columns": []},
            ],
        )

        with patch.object(extractor.connection, "query", return_value=[row]):
            target_a, target_b = extractor.fetch_query_log({})

        assert isinstance(target_a, PreparsedQuery)
        assert target_a.downstream == extractor.identifiers.gen_dataset_urn(
            "db.s.target_a"
        )
        assert target_a.column_lineage is not None
        (lineage,) = target_a.column_lineage
        expected_column = extractor.identifiers.snowflake_column_identifier("X")
        assert lineage.downstream.column == expected_column
        (source,) = lineage.upstreams
        assert source.table == extractor.identifiers.gen_dataset_urn("db.s.src")
        assert source.column == expected_column
        assert isinstance(target_b, PreparsedQuery)
        assert target_b.downstream == extractor.identifiers.gen_dataset_urn(
            "db.s.target_b"
        )
        assert target_b.column_lineage == []
        assert {
            warning.message for warning in extractor.structured_reporter.warnings
        } == {
            "Failed to process downstream column",
            "Failed to process downstream object",
            "Invalid downstream columns in audit log",
        }

    @pytest.mark.parametrize(
        ("columns", "expect_warning"),
        [
            pytest.param(
                [{"columnName": "X", "directSources": None}],
                False,
                id="null-direct-sources",
            ),
            pytest.param(
                [{"columnName": "X"}],
                False,
                id="absent-direct-sources",
            ),
            pytest.param(
                [{"columnName": "X", "directSources": {}}],
                True,
                id="malformed-direct-sources",
            ),
            pytest.param([None], True, id="malformed-column"),
            pytest.param({}, True, id="invalid-columns-list"),
        ],
    )
    def test_single_target_unusable_column_sources_falls_back_to_sql(
        self,
        audit_extractor: SnowflakeQueriesExtractor,
        columns: Any,
        expect_warning: bool,
    ) -> None:
        extractor = audit_extractor
        row = self._make_audit_log_row(
            query_text="insert into DB.S.TARGET_A (x) select x from DB.S.SRC",
            direct_objects_accessed=[
                {
                    "objectName": "DB.S.SRC",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "X"}],
                }
            ],
            objects_modified=[
                {
                    "objectName": "DB.S.TARGET_A",
                    "objectDomain": "Table",
                    "columns": columns,
                }
            ],
        )
        row["QUERY_COUNT"] = 7

        with patch.object(extractor.connection, "query", return_value=[row]):
            (query,) = extractor.fetch_query_log({})

        assert isinstance(query, ObservedQuery)
        assert query.usage_multiplier == 7
        warning_messages = {
            warning.message for warning in extractor.structured_reporter.warnings
        }
        assert (
            "All downstream objects failed; falling back to SQL-based lineage"
            not in warning_messages
        )
        if not expect_warning:
            assert not warning_messages

        aggregator = SqlParsingAggregator(
            platform="snowflake",
            generate_lineage=True,
            generate_usage_statistics=False,
            generate_operations=False,
        )
        aggregator.add(query)
        target_urn = extractor.identifiers.gen_dataset_urn("db.s.target_a")
        src_urn = extractor.identifiers.gen_dataset_urn("db.s.src")
        lineage_aspects = [
            mcp.aspect
            for mcp in aggregator.gen_metadata()
            if mcp.entityUrn == target_urn
            and isinstance(mcp.aspect, UpstreamLineageClass)
        ]
        assert len(lineage_aspects) == 1
        upstream_lineage = lineage_aspects[0]
        assert [u.dataset for u in upstream_lineage.upstreams] == [src_urn]
        assert upstream_lineage.fineGrainedLineages is not None
        assert any(
            make_schema_field_urn(src_urn, "x") in (fgl.upstreams or [])
            and make_schema_field_urn(target_urn, "x") in (fgl.downstreams or [])
            for fgl in upstream_lineage.fineGrainedLineages
        )

    @pytest.mark.parametrize(
        "unusable_column",
        [
            pytest.param({"columnName": "Y", "directSources": None}, id="null"),
            pytest.param({"columnName": "Y"}, id="absent"),
            pytest.param({"columnName": "Y", "directSources": {}}, id="malformed"),
        ],
    )
    def test_single_target_with_usable_column_source_keeps_audit_lineage(
        self, audit_extractor: SnowflakeQueriesExtractor, unusable_column: dict
    ) -> None:
        extractor = audit_extractor
        row = self._make_audit_log_row(
            query_text="insert into DB.S.TARGET_A (x, y) select x, y from DB.S.SRC",
            direct_objects_accessed=[
                {"objectName": "DB.S.SRC", "objectDomain": "Table", "columns": []}
            ],
            objects_modified=[
                {
                    "objectName": "DB.S.TARGET_A",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "X",
                            "directSources": [
                                {
                                    "objectName": "DB.S.SRC",
                                    "objectDomain": "Table",
                                    "columnName": "X",
                                }
                            ],
                        },
                        unusable_column,
                    ],
                }
            ],
        )

        with patch.object(extractor.connection, "query", return_value=[row]):
            (query,) = extractor.fetch_query_log({})

        assert isinstance(query, PreparsedQuery)
        assert query.downstream == extractor.identifiers.gen_dataset_urn(
            "db.s.target_a"
        )
        assert query.column_lineage is not None
        (lineage,) = query.column_lineage
        expected_column = extractor.identifiers.snowflake_column_identifier("X")
        assert lineage.downstream.column == expected_column
        (source,) = lineage.upstreams
        assert source.table == extractor.identifiers.gen_dataset_urn("db.s.src")
        assert source.column == expected_column

    def test_single_target_empty_direct_sources_keeps_audit_lineage(
        self, audit_extractor: SnowflakeQueriesExtractor
    ) -> None:
        extractor = audit_extractor
        row = self._make_audit_log_row(
            query_text="insert into DB.S.TARGET_A (x) select 1 from DB.S.SRC",
            direct_objects_accessed=[
                {"objectName": "DB.S.SRC", "objectDomain": "Table", "columns": []}
            ],
            objects_modified=[
                {
                    "objectName": "DB.S.TARGET_A",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "X", "directSources": []}],
                }
            ],
        )

        with patch.object(extractor.connection, "query", return_value=[row]):
            (query,) = extractor.fetch_query_log({})

        assert isinstance(query, PreparsedQuery)
        assert query.downstream == extractor.identifiers.gen_dataset_urn(
            "db.s.target_a"
        )
        assert query.column_lineage is not None
        (lineage,) = query.column_lineage
        assert lineage.downstream.column == (
            extractor.identifiers.snowflake_column_identifier("X")
        )
        assert lineage.upstreams == []
        assert not extractor.structured_reporter.warnings

    def test_multi_target_unusable_column_sources_keeps_every_resolvable_target(
        self, audit_extractor: SnowflakeQueriesExtractor
    ) -> None:
        extractor = audit_extractor
        row = self._make_audit_log_row(
            query_text=(
                "insert all into DB.S.TARGET_A values (x) into DB.S.TARGET_B "
                "values (x) select x from DB.S.SRC"
            ),
            direct_objects_accessed=[
                {"objectName": "DB.S.SRC", "objectDomain": "Table", "columns": []}
            ],
            objects_modified=[
                {
                    "objectName": "DB.S.TARGET_A",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "X", "directSources": None}],
                },
                {
                    "objectName": "DB.S.TARGET_B",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "X", "directSources": {}}],
                },
                {"objectDomain": "Table", "columns": []},
            ],
        )

        with patch.object(extractor.connection, "query", return_value=[row]):
            queries = list(extractor.fetch_query_log({}))

        assert len(queries) == 2
        assert all(isinstance(q, PreparsedQuery) for q in queries)
        assert {q.downstream for q in queries if isinstance(q, PreparsedQuery)} == {
            extractor.identifiers.gen_dataset_urn("db.s.target_a"),
            extractor.identifiers.gen_dataset_urn("db.s.target_b"),
        }
        for q in queries:
            assert isinstance(q, PreparsedQuery)
            assert q.upstreams == [extractor.identifiers.gen_dataset_urn("db.s.src")]
            assert q.column_lineage == []

    def test_multi_table_insert_yields_entries_with_column_lineage(self):
        """Two downstream tables each get their own PreparsedQuery with correct column lineage."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            query_text=(
                "INSERT OVERWRITE ALL"
                " WHEN reservation_id_number IS NOT NULL"
                "   THEN INTO reporting.tmp_reservation_ids (id) VALUES (reservation_id_number)"
                " WHEN created IS NOT NULL"
                "   THEN INTO reporting.tmp_order_item_created (created) VALUES (created)"
                " SELECT TRY_TO_NUMBER(oi.reservation_id) AS reservation_id_number, created"
                " FROM reporting.updated_orders uo"
                " JOIN minerva_pii.order_item_pii oi USING (order_num)"
            ),
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TMP_RESERVATION_IDS",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "ID",
                            "directSources": [
                                {
                                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                                    "objectDomain": "Table",
                                    "columnName": "RESERVATION_ID",
                                }
                            ],
                        }
                    ],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TMP_ORDER_ITEM_CREATED",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "CREATED",
                            "directSources": [
                                {
                                    "objectName": "MINERVA_PII.PUBLIC.ORDER_ITEM_PII",
                                    "objectDomain": "Table",
                                    "columnName": "CREATED",
                                }
                            ],
                        }
                    ],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [
                        {"columnName": "ORDER_NUM"},
                        {"columnName": "RESERVATION_ID"},
                    ],
                },
                {
                    "objectName": "MINERVA_PII.PUBLIC.ORDER_ITEM_PII",
                    "objectDomain": "Table",
                    "columns": [
                        {"columnName": "ORDER_NUM"},
                        {"columnName": "CREATED"},
                    ],
                },
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 2

        entry1, entry2 = results

        assert isinstance(entry1, PreparsedQuery)
        assert entry1.downstream == self.DOWNSTREAM_URN_1
        assert entry1.column_lineage is not None
        assert len(entry1.column_lineage) == 1
        # Compared case-insensitively: which column the lineage points at is what
        # this test is about, and the casing follows preserve_column_case, which
        # TestColumnCaseInParsedLineage below pins directly.
        assert entry1.column_lineage[0].downstream.column.lower() == "id"
        assert entry1.column_lineage[0].downstream.table == self.DOWNSTREAM_URN_1
        assert len(entry1.column_lineage[0].upstreams) == 1
        assert entry1.column_lineage[0].upstreams[0].table == self.UPSTREAM_URN
        assert entry1.column_lineage[0].upstreams[0].column.lower() == "reservation_id"

        assert isinstance(entry2, PreparsedQuery)
        assert entry2.downstream == self.DOWNSTREAM_URN_2
        assert entry2.column_lineage is not None
        assert len(entry2.column_lineage) == 1
        assert entry2.column_lineage[0].downstream.column.lower() == "created"
        assert entry2.column_lineage[0].downstream.table == self.DOWNSTREAM_URN_2
        assert len(entry2.column_lineage[0].upstreams) == 1
        assert entry2.column_lineage[0].upstreams[0].table == self.UPSTREAM_URN_2
        assert entry2.column_lineage[0].upstreams[0].column.lower() == "created"

        assert entry1.query_text == entry2.query_text
        assert entry1.upstreams == entry2.upstreams
        assert set(entry1.upstreams) == {self.UPSTREAM_URN, self.UPSTREAM_URN_2}
        assert entry1.column_usage == entry2.column_usage

        # Each downstream table must get a unique query_id so that
        # SqlParsingAggregator doesn't overwrite lineage data in _query_map.
        assert entry1.query_id != entry2.query_id

        # Only the first entry carries usage count to avoid double-counting
        # upstream table reads across N yield iterations.
        assert entry1.query_count == 1
        assert entry2.query_count == 0

    def test_single_table_insert_returns_single_entry(self):
        """Single-table INSERT yields exactly one PreparsedQuery."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            query_text="INSERT INTO reporting.test_table SELECT * FROM reporting.source_table",
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TEST_TABLE",
                    "objectDomain": "Table",
                    "columns": [],
                }
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.SOURCE_TABLE",
                    "objectDomain": "Table",
                    "columns": [],
                }
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)
        assert (
            results[0].downstream
            == "urn:li:dataset:(urn:li:dataPlatform:snowflake,reporting.public.test_table,PROD)"
        )
        assert results[0].query_count == 1

    def test_multi_table_insert_with_empty_direct_sources(self):
        """Multi-table INSERT where one table has empty directSources still produces lineage."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TMP_RESERVATION_IDS",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "ID",
                            "directSources": [],
                        }
                    ],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TMP_ORDER_ITEM_CREATED",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "CREATED",
                            "directSources": [
                                {
                                    "objectName": "MINERVA_PII.PUBLIC.ORDER_ITEM_PII",
                                    "objectDomain": "Table",
                                    "columnName": "CREATED",
                                }
                            ],
                        }
                    ],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "ORDER_NUM"}],
                },
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 2

        entry1 = results[0]
        assert isinstance(entry1, PreparsedQuery)
        assert entry1.downstream == self.DOWNSTREAM_URN_1
        assert entry1.column_lineage is not None
        assert len(entry1.column_lineage) == 1
        assert entry1.column_lineage[0].upstreams == []

        entry2 = results[1]
        assert isinstance(entry2, PreparsedQuery)
        assert entry2.downstream == self.DOWNSTREAM_URN_2
        assert entry2.column_lineage is not None
        assert len(entry2.column_lineage) == 1
        assert len(entry2.column_lineage[0].upstreams) == 1

    def test_multi_table_insert_filters_non_table_domain_sources(self):
        """directSources with non-table objectDomain (e.g. Stage) are filtered out."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TMP_RESERVATION_IDS",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "ID",
                            "directSources": [
                                {
                                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                                    "objectDomain": "Table",
                                    "columnName": "RESERVATION_ID",
                                },
                                {
                                    "objectName": "REPORTING.STAGE.MY_STAGE",
                                    "objectDomain": "Stage",
                                    "columnName": "COL1",
                                },
                            ],
                        }
                    ],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TMP_ORDER_ITEM_CREATED",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "RESERVATION_ID"}],
                },
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        entry1 = results[0]
        assert isinstance(entry1, PreparsedQuery)
        assert entry1.column_lineage is not None
        assert len(entry1.column_lineage) == 1
        assert len(entry1.column_lineage[0].upstreams) == 1
        assert entry1.column_lineage[0].upstreams[0].table == self.UPSTREAM_URN

    def test_multi_table_insert_bad_object_does_not_discard_siblings(self):
        """If one object in objects_modified is malformed, the others still produce entries."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    # Missing 'objectName' — will raise KeyError inside the loop
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TMP_ORDER_ITEM_CREATED",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "CREATED",
                            "directSources": [
                                {
                                    "objectName": "MINERVA_PII.PUBLIC.ORDER_ITEM_PII",
                                    "objectDomain": "Table",
                                    "columnName": "CREATED",
                                }
                            ],
                        }
                    ],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "MINERVA_PII.PUBLIC.ORDER_ITEM_PII",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "CREATED"}],
                },
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)
        assert results[0].downstream == self.DOWNSTREAM_URN_2
        assert results[0].column_lineage is not None
        assert len(results[0].column_lineage) == 1
        assert results[0].query_count == 1

        extractor.structured_reporter.warning.assert_called_once()  # type: ignore[attr-defined]
        call_args = extractor.structured_reporter.warning.call_args  # type: ignore[attr-defined]
        assert call_args[0][0] == "Failed to process downstream object"
        assert "query_id=" in call_args[1]["context"]

    def test_multi_table_insert_query_count_greater_than_one(self):
        """When query_count > 1 (dedup), only the first entry carries the full count."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TMP_RESERVATION_IDS",
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TMP_ORDER_ITEM_CREATED",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
        )
        row["QUERY_COUNT"] = 5

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 2
        assert isinstance(results[0], PreparsedQuery)
        assert isinstance(results[1], PreparsedQuery)
        assert results[0].query_count == 5
        assert results[1].query_count == 0

    def test_empty_objects_modified_yields_usage_only_entry(self):
        """Query with no downstream (e.g. SELECT) yields one PreparsedQuery with downstream=None."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "ORDER_NUM"}],
                },
            ],
            query_text="SELECT * FROM reporting.updated_orders",
        )
        row["QUERY_TYPE"] = "SELECT"

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        entry = results[0]
        assert isinstance(entry, PreparsedQuery)
        assert entry.downstream is None
        assert entry.query_count == 1
        assert len(entry.upstreams) == 1

    def test_all_objects_failed_emits_observed_query_fallback(self):
        """When ALL objects_modified fail, an ObservedQuery is emitted as fallback."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    # Missing 'objectName' — will raise KeyError
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    # Also missing 'objectName'
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "ORDER_NUM"}],
                },
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        assert results[0].query == row["QUERY_TEXT"]

        assert extractor.structured_reporter.warning.call_count == 3  # type: ignore[attr-defined]

    def test_single_table_query_id_does_not_include_object_name(self):
        """Single-table queries must NOT append objectName to secondary_id."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            query_text="INSERT INTO reporting.test_table SELECT * FROM reporting.source_table",
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TEST_TABLE",
                    "objectDomain": "Table",
                    "columns": [],
                }
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.SOURCE_TABLE",
                    "objectDomain": "Table",
                    "columns": [],
                }
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))
        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)

        results2 = list(extractor._parse_audit_log_row(row, {}))
        assert isinstance(results2[0], PreparsedQuery)
        assert results[0].query_id == results2[0].query_id

        row_multi = self._make_audit_log_row(
            query_text="INSERT INTO reporting.test_table SELECT * FROM reporting.source_table",
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TEST_TABLE",
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    "objectName": "REPORTING.PUBLIC.OTHER_TABLE",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.SOURCE_TABLE",
                    "objectDomain": "Table",
                    "columns": [],
                }
            ],
        )
        results_multi = list(extractor._parse_audit_log_row(row_multi, {}))
        assert isinstance(results_multi[0], PreparsedQuery)
        assert isinstance(results_multi[1], PreparsedQuery)
        assert results_multi[0].query_id != results_multi[1].query_id
        assert results[0].query_id != results_multi[0].query_id

    def test_multi_table_insert_with_non_none_secondary_fingerprint(self):
        """Non-None QUERY_SECONDARY_FINGERPRINT composes as '{fingerprint}_{objectName}'."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TMP_RESERVATION_IDS",
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TMP_ORDER_ITEM_CREATED",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
        )
        row["QUERY_SECONDARY_FINGERPRINT"] = "fp_hash_123"

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 2
        assert isinstance(results[0], PreparsedQuery)
        assert isinstance(results[1], PreparsedQuery)
        assert results[0].query_id != results[1].query_id
        row_none = self._make_audit_log_row(
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TMP_RESERVATION_IDS",
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TMP_ORDER_ITEM_CREATED",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
        )
        results_none = list(extractor._parse_audit_log_row(row_none, {}))
        assert isinstance(results_none[0], PreparsedQuery)
        assert results[0].query_id != results_none[0].query_id

    def test_three_table_insert_produces_unique_query_ids(self):
        """With 3+ downstream tables, each gets a unique query_id."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TABLE_A",
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TABLE_B",
                    "objectDomain": "Table",
                    "columns": [],
                },
                {
                    "objectName": "REPORTING.PUBLIC.TABLE_C",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.SOURCE",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 3
        assert all(isinstance(r, PreparsedQuery) for r in results)
        query_ids = {r.query_id for r in results if isinstance(r, PreparsedQuery)}
        assert len(query_ids) == 3

    def test_null_json_objects_modified_treated_as_empty(self):
        """json.dumps(None) in OBJECTS_MODIFIED is treated as empty list."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "ORDER_NUM"}],
                },
            ],
            query_text="SELECT * FROM reporting.updated_orders",
        )
        row["QUERY_TYPE"] = "SELECT"
        row["OBJECTS_MODIFIED"] = json.dumps(None)
        row["DIRECT_OBJECTS_ACCESSED"] = json.dumps(
            [
                {
                    "objectName": "REPORTING.PUBLIC.UPDATED_ORDERS",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "ORDER_NUM"}],
                },
            ]
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)
        assert results[0].downstream is None
        assert len(results[0].upstreams) == 1

    def test_null_json_direct_objects_accessed_treated_as_empty(self):
        """json.dumps(None) in DIRECT_OBJECTS_ACCESSED is treated as empty list."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TMP_RESERVATION_IDS",
                    "objectDomain": "Table",
                    "columns": [],
                },
            ],
            direct_objects_accessed=[],
        )
        row["DIRECT_OBJECTS_ACCESSED"] = json.dumps(None)

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)
        assert results[0].downstream is not None
        assert results[0].upstreams == []

    def test_single_table_column_lineage_has_downstream_table_set(self):
        """DownstreamColumnRef.table must be set (not None) — guards against
        passing the wrong kwarg name to the pydantic model."""
        extractor = self._create_mock_extractor()

        row = self._make_audit_log_row(
            query_text="INSERT INTO reporting.target SELECT col1 FROM reporting.source",
            objects_modified=[
                {
                    "objectName": "REPORTING.PUBLIC.TARGET",
                    "objectDomain": "Table",
                    "columns": [
                        {
                            "columnName": "COL1",
                            "directSources": [
                                {
                                    "objectName": "REPORTING.PUBLIC.SOURCE",
                                    "objectDomain": "Table",
                                    "columnName": "COL1",
                                }
                            ],
                        }
                    ],
                }
            ],
            direct_objects_accessed=[
                {
                    "objectName": "REPORTING.PUBLIC.SOURCE",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "COL1"}],
                }
            ],
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        entry = results[0]
        assert isinstance(entry, PreparsedQuery)
        assert entry.column_lineage is not None
        assert len(entry.column_lineage) == 1
        # Regression guard: DownstreamColumnRef field is 'table', not 'dataset'.
        # Using the wrong kwarg silently leaves table=None in pydantic v2.
        assert entry.column_lineage[0].downstream.table is not None
        assert (
            entry.column_lineage[0].downstream.table
            == "urn:li:dataset:(urn:li:dataPlatform:snowflake,reporting.public.target,PROD)"
        )

    def test_fetch_query_log_catches_generator_errors_and_continues(self):
        """fetch_query_log's try/except catches errors from _parse_audit_log_row
        and continues processing remaining rows."""
        extractor = self._create_mock_extractor()

        good_entry = Mock(spec=PreparsedQuery)

        def side_effect(row, users):
            if row.get("bad"):
                raise ValueError("simulated parse failure")
            yield good_entry

        with (
            patch.object(extractor, "_parse_audit_log_row", side_effect=side_effect),
            patch.object(
                extractor.structured_reporter,
                "report_exc",
                return_value=contextlib.nullcontext(),
            ),
            patch.object(
                extractor.connection,
                "query",
                return_value=[
                    {"bad": False},
                    {"bad": True},
                    {"bad": False},
                ],
            ),
        ):
            entries = list(extractor.fetch_query_log({}))

        assert len(entries) == 2
        assert all(e is good_entry for e in entries)
        extractor.structured_reporter.warning.assert_called_once()  # type: ignore[attr-defined]


class TestStreamUpstreamMultiTableInsert:
    """Stream upstream + multi-target INSERT ALL must reach the per-downstream emission path."""

    UPSTREAM_STREAM_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,prod.raw_betler.s_dw_customer_profile_2_stage,PROD)"
    DOWNSTREAM_PROFILE_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,prod.stage_dwh.st_dw_customer_profile,PROD)"
    DOWNSTREAM_ERROR_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,prod.raw_betler.st_dw_jsonschemavalidation_error,PROD)"

    def _create_mock_extractor(self) -> SnowflakeQueriesExtractor:
        mock_connection = Mock()
        mock_connection.query.return_value = []
        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2026, 4, 30, tzinfo=timezone.utc),
                end_time=datetime(2026, 4, 30, 23, 59, 59, tzinfo=timezone.utc),
            ),
        )
        # Use a real SourceReport so the DDL path's
        # `with self.structured_reporter.report_exc(...)` context manager works.
        structured_report = SourceReport()
        mock_filters = Mock(spec=SnowflakeFilter)
        identifiers = SnowflakeIdentifierBuilder(
            identifier_config=SnowflakeIdentifierConfig(),
            structured_reporter=structured_report,
        )
        return SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=structured_report,
            filters=mock_filters,
            identifiers=identifiers,
            redundant_run_skip_handler=None,
        )

    def _audit_row(
        self,
        direct_objects_accessed: list,
        objects_modified: list,
        query_text: str = (
            "INSERT ALL"
            " WHEN 1 = 1 THEN INTO stage_dwh.st_dw_customer_profile (a) VALUES (a)"
            " WHEN 1 = 1 THEN INTO raw_betler.st_dw_jsonschemavalidation_error (b) VALUES (b)"
            " SELECT a, b FROM raw_betler.s_dw_customer_profile_2_stage"
        ),
    ) -> dict:
        return {
            "QUERY_ID": "customer-q-001",
            "QUERY_TEXT": query_text,
            "QUERY_START_TIME": datetime(2026, 4, 30, 11, 50, tzinfo=timezone.utc),
            "QUERY_TYPE": "INSERT",
            "ROWS_INSERTED": 1000,
            "ROWS_UPDATED": 0,
            "ROWS_DELETED": 0,
            "USER_NAME": "ETL_USER",
            "ROLE_NAME": "ETL_ROLE",
            "SESSION_ID": "session-001",
            "WAREHOUSE_NAME": "ETL_WH",
            "DATABASE_NAME": "PROD",
            "SCHEMA_NAME": "STAGE_DWH",
            "DEFAULT_DB": "PROD",
            "DEFAULT_SCHEMA": "STAGE_DWH",
            "ROOT_QUERY_ID": None,
            "QUERY_COUNT": 1,
            "QUERY_SECONDARY_FINGERPRINT": None,
            "QUERY_DURATION": 5000,
            "OBJECTS_MODIFIED": json.dumps(objects_modified),
            "DIRECT_OBJECTS_ACCESSED": json.dumps(direct_objects_accessed),
            "OBJECT_MODIFIED_BY_DDL": None,
        }

    def _two_clean_targets(self) -> list:
        return [
            {
                "objectName": "PROD.STAGE_DWH.ST_DW_CUSTOMER_PROFILE",
                "objectDomain": "Table",
                "columns": [
                    {
                        "columnName": "ADDRESS",
                        "directSources": [
                            {
                                "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                                "objectDomain": "Stream",
                                "columnName": "RECORD_CONTENT",
                            }
                        ],
                    }
                ],
            },
            {
                "objectName": "PROD.RAW_BETLER.ST_DW_JSONSCHEMAVALIDATION_ERROR",
                "objectDomain": "Table",
                "columns": [
                    {
                        "columnName": "RECORD_CONTENT",
                        "directSources": [
                            {
                                "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                                "objectDomain": "Stream",
                                "columnName": "RECORD_CONTENT",
                            }
                        ],
                    }
                ],
            },
        ]

    def test_stream_upstream_clean_metadata_uses_per_downstream_path(self):
        """Customer's case: Stream upstream, clean object names in
        objects_modified. Both downstreams must each get a PreparsedQuery
        with column lineage referencing the Stream URN."""
        extractor = self._create_mock_extractor()
        row = self._audit_row(
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                    "objectDomain": "Stream",
                    "columns": [
                        {"columnName": "RECORD_CONTENT"},
                        {"columnName": "RECORD_METADATA"},
                    ],
                }
            ],
            objects_modified=self._two_clean_targets(),
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 2
        prepared = [r for r in results if isinstance(r, PreparsedQuery)]
        assert len(prepared) == 2
        downstreams = {r.downstream for r in prepared}
        assert downstreams == {self.DOWNSTREAM_PROFILE_URN, self.DOWNSTREAM_ERROR_URN}
        for entry in prepared:
            assert entry.upstreams == [self.UPSTREAM_STREAM_URN]
            assert entry.column_lineage and len(entry.column_lineage) == 1
            cl = entry.column_lineage[0]
            assert len(cl.upstreams) == 1
            assert cl.upstreams[0].table == self.UPSTREAM_STREAM_URN
        assert extractor.report.num_stream_queries_observed == 0
        assert extractor.report.num_stream_queries_clean_fast_path == 1

    def test_stream_upstream_with_sys_view_in_objects_modified_falls_back(self):
        """$SYS_VIEW_<id> placeholder in objects_modified -> bypass to ObservedQuery."""
        extractor = self._create_mock_extractor()
        corrupt_targets = self._two_clean_targets()
        corrupt_targets[1]["objectName"] = "PROD.RAW_BETLER.$SYS_VIEW_42"

        row = self._audit_row(
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                    "objectDomain": "Stream",
                    "columns": [{"columnName": "RECORD_CONTENT"}],
                }
            ],
            objects_modified=corrupt_targets,
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        assert extractor.report.num_stream_queries_observed == 1

    def test_stream_upstream_with_sys_view_in_direct_objects_falls_back(self):
        """$SYS_VIEW_<id> placeholder in direct_objects_accessed -> bypass to ObservedQuery."""
        extractor = self._create_mock_extractor()
        row = self._audit_row(
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.$SYS_VIEW_99",
                    "objectDomain": "Stream",
                    "columns": [{"columnName": "RECORD_CONTENT"}],
                }
            ],
            objects_modified=self._two_clean_targets(),
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        assert extractor.report.num_stream_queries_observed == 1

    def test_no_stream_upstream_uses_per_downstream_path(self):
        """Table upstream -> per-downstream path."""
        extractor = self._create_mock_extractor()
        row = self._audit_row(
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "RECORD_CONTENT"}],
                }
            ],
            objects_modified=self._two_clean_targets(),
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 2
        assert all(isinstance(r, PreparsedQuery) for r in results)
        assert extractor.report.num_stream_queries_observed == 0

    def test_create_temp_view_still_falls_back(self):
        """CREATE TEMPORARY VIEW -> bypass to ObservedQuery."""
        extractor = self._create_mock_extractor()
        row = self._audit_row(
            query_text="CREATE TEMPORARY VIEW v AS SELECT * FROM raw_betler.t",
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.T",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "C"}],
                }
            ],
            objects_modified=[],
        )
        row["QUERY_TYPE"] = "CREATE_VIEW"
        row["OBJECT_MODIFIED_BY_DDL"] = json.dumps(
            {
                "objectName": "PROD.RAW_BETLER.V",
                "objectDomain": "View",
                "operationType": "CREATE",
                "properties": {},
            }
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        assert extractor.report.num_create_temp_view_queries_observed == 1

    @pytest.mark.parametrize(
        "prefix, select_list",
        [
            ("", "id"),
            ("-- refresh the interactive table nightly\n", "id"),
            ("-- create interactive table for daily sums\n", "id"),
            ("", "id as target_lag"),
        ],
    )
    def test_interactive_table_ctas_falls_back_with_rewritten_text(
        self, prefix, select_list
    ):
        """ACCESS_HISTORY omits the CTAS target of an interactive table -> parse the text."""
        extractor = self._create_mock_extractor()
        row = self._audit_row(
            query_text=(
                f"{prefix}create or replace interactive table db.s.it cluster by (id) "
                f"as select {select_list} from db.s.src"
            ),
            direct_objects_accessed=[
                {
                    "objectName": "DB.S.SRC",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "ID"}],
                }
            ],
            objects_modified=[],
        )
        row["QUERY_TYPE"] = "CREATE_TABLE_AS_SELECT"

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        assert f"{prefix}create or replace table db.s.it" in results[0].query
        assert extractor.report.num_interactive_table_ctas_observed == 1

    @pytest.mark.parametrize(
        "columns", ["", "(id int comment 'built as select from src') "]
    )
    def test_dynamic_interactive_table_ctas_is_not_parsed(self, columns):
        """A TARGET_LAG create gets lineage from its definition, not the query log."""
        extractor = self._create_mock_extractor()
        row = self._audit_row(
            query_text=(
                f"create or replace interactive table db.s.it {columns}cluster by (id) "
                "target_lag = '1 minute' warehouse = wh as select id from db.s.src"
            ),
            direct_objects_accessed=[
                {
                    "objectName": "DB.S.SRC",
                    "objectDomain": "Table",
                    "columns": [{"columnName": "ID"}],
                }
            ],
            objects_modified=[],
        )
        row["QUERY_TYPE"] = "CREATE_TABLE_AS_SELECT"

        results = list(extractor._parse_audit_log_row(row, {}))

        assert not any(isinstance(r, ObservedQuery) for r in results)
        assert extractor.report.num_interactive_table_ctas_observed == 0

    def test_single_target_clean_stream_uses_preparsed_path(self):
        """Single-target stream INSERT with clean metadata -> PreparsedQuery with CLL."""
        extractor = self._create_mock_extractor()
        single_target = [
            {
                "objectName": "PROD.STAGE_DWH.ST_DW_CUSTOMER_PROFILE",
                "objectDomain": "Table",
                "columns": [
                    {
                        "columnName": "ADDRESS",
                        "directSources": [
                            {
                                "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                                "objectDomain": "Stream",
                                "columnName": "RECORD_CONTENT",
                            }
                        ],
                    }
                ],
            }
        ]
        row = self._audit_row(
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                    "objectDomain": "Stream",
                    "columns": [{"columnName": "RECORD_CONTENT"}],
                }
            ],
            objects_modified=single_target,
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)
        assert results[0].downstream == self.DOWNSTREAM_PROFILE_URN
        assert results[0].upstreams == [self.UPSTREAM_STREAM_URN]
        assert results[0].column_lineage and len(results[0].column_lineage) == 1
        cl = results[0].column_lineage[0]
        assert len(cl.upstreams) == 1
        assert cl.upstreams[0].table == self.UPSTREAM_STREAM_URN
        assert extractor.report.num_stream_queries_observed == 0
        assert extractor.report.num_stream_queries_clean_fast_path == 1

    def test_multi_target_stream_with_unknown_dollar_prefix_falls_back(self):
        """$-prefix objectName that isn't $SYS_VIEW_ -> bypass + drift counter."""
        extractor = self._create_mock_extractor()
        anomalous_targets = self._two_clean_targets()
        anomalous_targets[1]["objectName"] = "PROD.RAW_BETLER.$FUTURE_PLACEHOLDER_99"

        row = self._audit_row(
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                    "objectDomain": "Stream",
                    "columns": [{"columnName": "RECORD_CONTENT"}],
                }
            ],
            objects_modified=anomalous_targets,
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        assert extractor.report.num_stream_queries_observed == 1
        assert extractor.report.num_audit_rows_unknown_dollar_prefix == 1

    def test_audit_row_missing_object_name_increments_counter(self):
        """None objectName in objects_modified -> missing-name counter increments, no crash.

        stream_clean_multi_target fires (None doesn't trigger has_corrupt_object_names
        or has_unknown_dollar_prefix).  _build_downstream_targets drops the None-name
        target via its per-object exception handler (logged as a structured warning),
        so only the one clean target emits a PreparsedQuery with intact column lineage.
        """
        extractor = self._create_mock_extractor()
        targets = self._two_clean_targets()
        targets[1]["objectName"] = None

        row = self._audit_row(
            direct_objects_accessed=[
                {
                    "objectName": "PROD.RAW_BETLER.S_DW_CUSTOMER_PROFILE_2_STAGE",
                    "objectDomain": "Stream",
                    "columns": [{"columnName": "RECORD_CONTENT"}],
                }
            ],
            objects_modified=targets,
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        # Exactly one missing name (the None target); use == to catch double-counting.
        assert extractor.report.num_audit_rows_missing_object_name == 1
        # Only the clean target produces a PreparsedQuery; the None-name target is dropped.
        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)
        assert results[0].downstream == self.DOWNSTREAM_PROFILE_URN
        # Column lineage to the stream upstream must survive on the clean target.
        assert results[0].column_lineage and len(results[0].column_lineage) == 1
        assert (
            results[0].column_lineage[0].upstreams[0].table == self.UPSTREAM_STREAM_URN
        )

    def test_audit_row_none_direct_object_falls_back_to_sql(self):
        """None objectName in direct_objects_accessed → fall back to sqlglot.

        Emitting a PreparsedQuery with upstreams=[] at confidence 1.0 would
        overwrite previously-correct lineage; ObservedQuery defers to sqlglot.
        """
        extractor = self._create_mock_extractor()
        targets = self._two_clean_targets()[:1]

        row = self._audit_row(
            direct_objects_accessed=[
                {"objectName": None, "objectDomain": "Table", "columns": []},
            ],
            objects_modified=targets,
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        # Sqlglot needs the original SQL + DB/schema context to resolve unqualified names.
        assert results[0].query == row["QUERY_TEXT"]
        assert results[0].default_db == "PROD"
        assert results[0].default_schema == "STAGE_DWH"
        assert results[0].usage_multiplier == 1
        # Counter must reflect exactly one missing-name entry from this row.
        assert extractor.report.num_audit_rows_missing_object_name == 1
        warning_messages = [w.message for w in extractor.structured_reporter.warnings]
        assert any("falling back to SQL-based lineage" in m for m in warning_messages)

    def test_audit_row_whitespace_direct_object_falls_back_to_sql(self):
        """Whitespace-only objectName in direct_objects_accessed → fall back to sqlglot.

        The `.strip()` guard closes the gap that `not obj_name` alone misses.
        """
        extractor = self._create_mock_extractor()
        targets = self._two_clean_targets()[:1]

        row = self._audit_row(
            direct_objects_accessed=[
                {"objectName": "   ", "objectDomain": "Table", "columns": []},
            ],
            objects_modified=targets,
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], ObservedQuery)
        assert results[0].query == row["QUERY_TEXT"]
        assert results[0].default_db == "PROD"
        assert results[0].default_schema == "STAGE_DWH"
        assert extractor.report.num_audit_rows_missing_object_name == 1
        warning_messages = [w.message for w in extractor.structured_reporter.warnings]
        assert any("falling back to SQL-based lineage" in m for m in warning_messages)

    def test_direct_object_with_missing_columns_key_does_not_crash(self):
        """Direct object with no 'columns' key is treated as having no columns.

        Validates the `obj.get("columns") or []` guard against future Snowflake
        schema changes that might omit the 'columns' key entirely.
        """
        extractor = self._create_mock_extractor()
        targets = self._two_clean_targets()[:1]

        row = self._audit_row(
            direct_objects_accessed=[
                # Valid objectName but 'columns' key entirely absent.
                {"objectName": "PROD.RAW_BETLER.SOME_TABLE", "objectDomain": "Table"},
            ],
            objects_modified=targets,
        )

        results = list(extractor._parse_audit_log_row(row, {}))

        assert len(results) == 1
        assert isinstance(results[0], PreparsedQuery)
        assert results[0].downstream == self.DOWNSTREAM_PROFILE_URN
        assert len(results[0].upstreams) == 1


class TestClassifyAuditLogObjects:
    """Unit tests for SnowflakeQueriesExtractor._classify_audit_log_objects."""

    def _obj(self, name: Optional[str], domain: str = "Table") -> Dict[str, Any]:
        return {"objectName": name, "objectDomain": domain}

    def test_empty_list(self):
        result = SnowflakeQueriesExtractor._classify_audit_log_objects([])
        assert not result.has_placeholder
        assert result.n_missing_name == 0
        assert result.n_unknown_dollar == 0

    def test_clean_object(self):
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(
            [self._obj("DB.SCHEMA.TABLE")]
        )
        assert not result.has_placeholder
        assert result.n_missing_name == 0
        assert result.n_unknown_dollar == 0
        assert not result.has_unknown_dollar_prefix

    def test_sys_view_placeholder_detected(self):
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(
            [self._obj("PROD.SCHEMA.$SYS_VIEW_42")]
        )
        assert result.has_placeholder
        assert result.n_missing_name == 0
        assert result.n_unknown_dollar == 0

    def test_sys_view_without_trailing_underscore_is_not_placeholder(self):
        # "$SYS_VIEW" (no trailing underscore) must NOT match $SYS_VIEW_* prefix.
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(
            [self._obj("PROD.SCHEMA.$SYS_VIEW")]
        )
        assert not result.has_placeholder
        assert result.n_unknown_dollar == 1

    def test_unknown_dollar_prefix_counted_separately(self):
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(
            [self._obj("PROD.SCHEMA.$FUTURE_PLACEHOLDER_99")]
        )
        assert not result.has_placeholder
        assert result.n_unknown_dollar == 1
        assert result.has_unknown_dollar_prefix

    def test_none_name_increments_missing(self):
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(
            [self._obj(None)]
        )
        assert result.n_missing_name == 1
        assert not result.has_placeholder
        assert result.n_unknown_dollar == 0

    def test_empty_string_name_increments_missing(self):
        result = SnowflakeQueriesExtractor._classify_audit_log_objects([self._obj("")])
        assert result.n_missing_name == 1
        assert not result.has_placeholder
        assert result.n_unknown_dollar == 0

    def test_whitespace_only_name_increments_missing(self):
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(
            [self._obj("   ")]
        )
        assert result.n_missing_name == 1
        assert not result.has_placeholder
        assert result.n_unknown_dollar == 0

    def test_name_with_no_dot_still_classified(self):
        # objectName without any dot: unqualified == name itself.
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(
            [self._obj("$SYS_VIEW_7")]
        )
        assert result.has_placeholder

    def test_mixed_objects_only_one_corrupt(self):
        # Multiple objects where only one has a $SYS_VIEW_ placeholder.
        objects = [
            self._obj("PROD.SCHEMA.CLEAN_TABLE"),
            self._obj("PROD.SCHEMA.$SYS_VIEW_99"),
            self._obj("PROD.SCHEMA.ANOTHER_CLEAN"),
        ]
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(objects)
        assert result.has_placeholder
        assert result.n_missing_name == 0
        assert result.n_unknown_dollar == 0

    def test_mixed_missing_and_unknown_dollar(self):
        objects = [
            self._obj(None),
            self._obj("DB.SCHEMA.$WEIRD_123"),
            self._obj("DB.SCHEMA.NORMAL"),
        ]
        result = SnowflakeQueriesExtractor._classify_audit_log_objects(objects)
        assert not result.has_placeholder
        assert result.n_missing_name == 1
        assert result.n_unknown_dollar == 1


class TestBuildPatternFilter:
    """Tests for the _build_pattern_filter method used for metadata extraction pushdown."""

    @pytest.mark.parametrize(
        "pattern,column,expected",
        [
            pytest.param(
                None,
                "col",
                "",
                id="none_pattern",
            ),
            pytest.param(
                AllowDenyPattern(),
                "col",
                "",
                id="default_pattern_no_filter",
            ),
            pytest.param(
                AllowDenyPattern(allow=[".*"]),
                "col",
                "",
                id="allow_all_no_filter",
            ),
            pytest.param(
                AllowDenyPattern(allow=[]),
                "col",
                "FALSE",
                id="empty_allow_denies_all",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB"]),
                "col",
                "UPPER(col) RLIKE '(PROD_DB)'",
                id="single_allow_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB", "ANALYTICS_DB"]),
                "col",
                "UPPER(col) RLIKE '(PROD_DB)|(ANALYTICS_DB)'",
                id="multiple_allow_patterns",
            ),
            pytest.param(
                AllowDenyPattern(allow=["Prod_DB"], ignoreCase=False),
                "col",
                "col RLIKE '(Prod_DB)'",
                id="case_sensitive_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*", "DEV_.*"]),
                "col",
                "UPPER(col) RLIKE '(PROD_.*)|(DEV_.*)'",
                id="regex_allow_patterns",
            ),
            pytest.param(
                AllowDenyPattern(deny=[".*_TEMP"]),
                "col",
                "UPPER(col) NOT RLIKE '(.*_TEMP)'",
                id="single_deny_pattern",
            ),
            pytest.param(
                AllowDenyPattern(deny=[".*_TEMP", ".*_BACKUP"]),
                "col",
                "UPPER(col) NOT RLIKE '(.*_TEMP)|(.*_BACKUP)'",
                id="multiple_deny_patterns",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB"], deny=[".*_TEMP"]),
                "col",
                "UPPER(col) RLIKE '(PROD_DB)' AND UPPER(col) NOT RLIKE '(.*_TEMP)'",
                id="allow_and_deny_combined",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*"], deny=["PROD_TEMP", ".*_ARCHIVE"]),
                "col",
                "UPPER(col) RLIKE '(PROD_.*)' AND UPPER(col) NOT RLIKE '(PROD_TEMP)|(.*_ARCHIVE)'",
                id="single_allow_multiple_deny",
            ),
            pytest.param(
                AllowDenyPattern(allow=[".*"], deny=[".*_TEMP"]),
                "col",
                "UPPER(col) NOT RLIKE '(.*_TEMP)'",
                id="allow_all_with_deny",
            ),
            pytest.param(
                AllowDenyPattern(allow=[".*", "PROD_DB"], deny=[".*_TEMP"]),
                "col",
                "UPPER(col) NOT RLIKE '(.*_TEMP)'",
                id="allow_all_in_list_with_deny",
            ),
            pytest.param(
                AllowDenyPattern(allow=[".*", "PROD_DB"]),
                "col",
                "",
                id="allow_all_in_list_no_deny",
            ),
            pytest.param(
                AllowDenyPattern(allow=["DB'NAME"]),
                "col",
                "UPPER(col) RLIKE '(DB''NAME)'",
                id="sql_injection_protection_single_quote",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB"]),
                "database_name",
                "UPPER(database_name) RLIKE '(PROD_DB)'",
                id="database_column_expression",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB.PUBLIC.TABLE"]),
                "CONCAT(table_catalog, '.', table_schema, '.', table_name)",
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB.PUBLIC.TABLE)'",
                id="fqn_column_expression",
            ),
        ],
    )
    def test_build_pattern_filter(self, pattern, column, expected):
        """Test the _build_pattern_filter method with various inputs."""
        result = SnowflakeQuery._build_pattern_filter(pattern, column)
        assert result == expected


class TestBuildDatabaseFilter:
    """Tests for the build_database_filter method."""

    @pytest.mark.parametrize(
        "pattern,expected",
        [
            pytest.param(
                None,
                "",
                id="none_pattern",
            ),
            pytest.param(
                AllowDenyPattern(),
                "",
                id="default_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB"]),
                "UPPER(database_name) RLIKE '(PROD_DB)'",
                id="single_database",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_.*"], deny=[".*_TEMP"]),
                "UPPER(database_name) RLIKE '(PROD_.*)' AND UPPER(database_name) NOT RLIKE '(.*_TEMP)'",
                id="pattern_with_deny",
            ),
            pytest.param(
                AllowDenyPattern(
                    deny=[r"^UTIL_DB$", r"^SNOWFLAKE$", r"^SNOWFLAKE_SAMPLE_DATA$"]
                ),
                "UPPER(database_name) NOT RLIKE '(^UTIL_DB$)|(^SNOWFLAKE$)|(^SNOWFLAKE_SAMPLE_DATA$)'",
                id="default_snowflake_deny_pattern",
            ),
        ],
    )
    def test_build_database_filter(self, pattern, expected):
        """Test the build_database_filter method."""
        result = SnowflakeQuery.build_database_filter(pattern)
        assert result == expected


class TestGetDatabasesQueryWithFilter:
    """Tests for the get_databases query with filter parameter."""

    def test_get_databases_no_filter(self):
        """Test get_databases generates valid SQL without filter."""
        query = SnowflakeQuery.get_databases("TEST_DB")

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should not have WHERE clause when no filter
        assert "WHERE" not in query.upper()

    def test_get_databases_with_filter(self):
        """Test get_databases generates valid SQL with filter."""
        database_filter = SnowflakeQuery.build_database_filter(
            AllowDenyPattern(allow=["PROD_DB"])
        )
        query = SnowflakeQuery.get_databases("TEST_DB", database_filter)

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should have WHERE clause with the filter
        assert "WHERE" in query.upper()
        assert "RLIKE" in query.upper()

    def test_get_databases_with_complex_filter(self):
        """Test get_databases with complex allow/deny filter."""
        database_filter = SnowflakeQuery.build_database_filter(
            AllowDenyPattern(
                allow=["PROD_.*", "DEV_.*"],
                deny=[".*_TEMP", ".*_BACKUP"],
            )
        )
        query = SnowflakeQuery.get_databases(None, database_filter)

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Verify filter components are present
        assert "RLIKE '(PROD_.*)|(DEV_.*)'" in query
        assert "NOT RLIKE '(.*_TEMP)|(.*_BACKUP)'" in query


class TestBuildSchemaFilter:
    """Tests for the build_schema_filter method."""

    @pytest.mark.parametrize(
        "pattern,db_name,fqn,expected",
        [
            pytest.param(
                None,
                "PROD_DB",
                False,
                "",
                id="none_pattern",
            ),
            pytest.param(
                AllowDenyPattern(),
                "PROD_DB",
                False,
                "",
                id="default_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PUBLIC"]),
                "PROD_DB",
                False,
                "UPPER(schema_name) RLIKE '(PUBLIC)'",
                id="fqn_false_single_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PUBLIC", "ANALYTICS"]),
                "PROD_DB",
                False,
                "UPPER(schema_name) RLIKE '(PUBLIC)|(ANALYTICS)'",
                id="fqn_false_multiple_patterns",
            ),
            pytest.param(
                AllowDenyPattern(allow=[".*_STAGING"]),
                "PROD_DB",
                False,
                "UPPER(schema_name) RLIKE '(.*_STAGING)'",
                id="fqn_false_regex_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB.PUBLIC"]),
                "PROD_DB",
                True,
                "UPPER(CONCAT('PROD_DB', '.', schema_name)) RLIKE '(PROD_DB.PUBLIC)'",
                id="fqn_true_single_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB.PUBLIC", "PROD_DB.ANALYTICS"]),
                "PROD_DB",
                True,
                "UPPER(CONCAT('PROD_DB', '.', schema_name)) RLIKE '(PROD_DB.PUBLIC)|(PROD_DB.ANALYTICS)'",
                id="fqn_true_multiple_patterns",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB\\..*_STAGING"]),
                "PROD_DB",
                True,
                "UPPER(CONCAT('PROD_DB', '.', schema_name)) RLIKE '(PROD_DB\\\\..*_STAGING)'",
                id="fqn_true_regex_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["Public"], ignoreCase=False),
                "PROD_DB",
                False,
                "schema_name RLIKE '(Public)'",
                id="case_sensitive_fqn_false",
            ),
            pytest.param(
                AllowDenyPattern(allow=["Prod_DB.Public"], ignoreCase=False),
                "Prod_DB",
                True,
                "CONCAT('Prod_DB', '.', schema_name) RLIKE '(Prod_DB.Public)'",
                id="case_sensitive_fqn_true",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PUBLIC"], deny=[".*_TEMP"]),
                "PROD_DB",
                False,
                "UPPER(schema_name) RLIKE '(PUBLIC)' AND UPPER(schema_name) NOT RLIKE '(.*_TEMP)'",
                id="allow_and_deny_fqn_false",
            ),
            pytest.param(
                AllowDenyPattern(allow=["TEST'DB.PUBLIC"]),
                "TEST'DB",
                True,
                "UPPER(CONCAT('TEST''DB', '.', schema_name)) RLIKE '(TEST''DB.PUBLIC)'",
                id="sql_injection_protection_db_name",
            ),
        ],
    )
    def test_build_schema_filter(self, pattern, db_name, fqn, expected):
        """Test the build_schema_filter method."""
        result = SnowflakeQuery.build_schema_filter(pattern, db_name, fqn)
        assert result == expected


class TestSchemasForDatabaseQueryWithFilter:
    """Tests for the schemas_for_database query with filter parameter."""

    def test_schemas_for_database_no_filter(self):
        """Test schemas_for_database generates valid SQL without filter."""
        query = SnowflakeQuery.schemas_for_database("TEST_DB")

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should have base WHERE clause
        assert "WHERE" in query.upper()
        assert "INFORMATION_SCHEMA" in query
        # Should not have RLIKE
        assert "RLIKE" not in query.upper()

    def test_schemas_for_database_with_filter(self):
        """Test schemas_for_database generates valid SQL with filter."""
        schema_filter = SnowflakeQuery.build_schema_filter(
            AllowDenyPattern(allow=["PUBLIC"]), "TEST_DB", False
        )
        query = SnowflakeQuery.schemas_for_database("TEST_DB", schema_filter)

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should have WHERE clause with base condition AND the filter
        assert "WHERE" in query.upper()
        assert "INFORMATION_SCHEMA" in query
        assert "RLIKE" in query.upper()

    def test_schemas_for_database_with_fqn_filter(self):
        """Test schemas_for_database with FQN filter."""
        schema_filter = SnowflakeQuery.build_schema_filter(
            AllowDenyPattern(allow=["TEST_DB.PUBLIC", "TEST_DB.ANALYTICS"]),
            "TEST_DB",
            True,
        )
        query = SnowflakeQuery.schemas_for_database("TEST_DB", schema_filter)

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Verify FQN filter components are present
        assert "CONCAT" in query
        assert "RLIKE '(TEST_DB.PUBLIC)|(TEST_DB.ANALYTICS)'" in query


class TestBuildTableFilter:
    """Tests for the build_table_filter method."""

    @pytest.mark.parametrize(
        "pattern,expected",
        [
            pytest.param(
                None,
                "",
                id="none_pattern",
            ),
            pytest.param(
                AllowDenyPattern(),
                "",
                id="default_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB.PUBLIC.CUSTOMERS"]),
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB.PUBLIC.CUSTOMERS)'",
                id="single_table_fqn",
            ),
            pytest.param(
                AllowDenyPattern(
                    allow=["PROD_DB.PUBLIC.CUSTOMERS", "PROD_DB.PUBLIC.ORDERS"]
                ),
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB.PUBLIC.CUSTOMERS)|(PROD_DB.PUBLIC.ORDERS)'",
                id="multiple_tables_fqn",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB\\.PUBLIC\\.CUSTOMER_.*"]),
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB\\\\.PUBLIC\\\\.CUSTOMER_.*)'",
                id="regex_pattern",
            ),
            pytest.param(
                AllowDenyPattern(
                    allow=["PROD_DB\\.PUBLIC\\..*"], deny=[".*_TEMP$", ".*_BACKUP$"]
                ),
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB\\\\.PUBLIC\\\\..*)' AND UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) NOT RLIKE '(.*_TEMP$)|(.*_BACKUP$)'",
                id="allow_with_deny",
            ),
            pytest.param(
                AllowDenyPattern(allow=["Prod_DB.Public.Table"], ignoreCase=False),
                "CONCAT(table_catalog, '.', table_schema, '.', table_name) RLIKE '(Prod_DB.Public.Table)'",
                id="case_sensitive",
            ),
        ],
    )
    def test_build_table_filter(self, pattern, expected):
        """Test the build_table_filter method."""
        result = SnowflakeQuery.build_table_filter(pattern)
        assert result == expected


class TestBuildViewFilter:
    """Tests for the build_view_filter method."""

    @pytest.mark.parametrize(
        "pattern,expected",
        [
            pytest.param(
                None,
                "",
                id="none_pattern",
            ),
            pytest.param(
                AllowDenyPattern(),
                "",
                id="default_pattern",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB.REPORTING.V_CUSTOMERS"]),
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB.REPORTING.V_CUSTOMERS)'",
                id="single_view_fqn",
            ),
            pytest.param(
                AllowDenyPattern(allow=["PROD_DB.REPORTING.V_.*"]),
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB.REPORTING.V_.*)'",
                id="view_regex_pattern",
            ),
            pytest.param(
                AllowDenyPattern(
                    allow=["PROD_DB.REPORTING..*"], deny=[".*_DEPRECATED$"]
                ),
                "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) RLIKE '(PROD_DB.REPORTING..*)' AND UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name)) NOT RLIKE '(.*_DEPRECATED$)'",
                id="view_allow_with_deny",
            ),
        ],
    )
    def test_build_view_filter(self, pattern, expected):
        """Test the build_view_filter method."""
        result = SnowflakeQuery.build_view_filter(pattern)
        assert result == expected


class TestTablesForDatabaseQueryWithFilter:
    """Tests for the tables_for_database query with filter parameter."""

    def test_tables_for_database_no_filter(self):
        """Test tables_for_database generates valid SQL without filter."""
        query = SnowflakeQuery.tables_for_database(
            "TEST_DB", table_types={"BASE TABLE", "EXTERNAL TABLE", "INTERACTIVE TABLE"}
        )

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should have base WHERE clause
        assert "WHERE" in query.upper()
        assert "INFORMATION_SCHEMA" in query
        # Should not have RLIKE
        assert "RLIKE" not in query.upper()

    def test_tables_for_database_with_filter(self):
        """Test tables_for_database generates valid SQL with filter."""
        table_filter = SnowflakeQuery.build_table_filter(
            AllowDenyPattern(allow=["TEST_DB.PUBLIC.USERS"])
        )
        query = SnowflakeQuery.tables_for_database(
            "TEST_DB",
            table_types={"BASE TABLE", "EXTERNAL TABLE", "INTERACTIVE TABLE"},
            table_filter=table_filter,
        )

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should have WHERE clause with base conditions AND the filter
        assert "WHERE" in query.upper()
        assert "INFORMATION_SCHEMA" in query
        assert "RLIKE" in query.upper()
        assert "CONCAT" in query

    def test_tables_for_database_with_table_types(self):
        """Test tables_for_database correctly applies table_types filtering."""
        query_default = SnowflakeQuery.tables_for_database(
            "TEST_DB", table_types={"BASE TABLE", "EXTERNAL TABLE", "INTERACTIVE TABLE"}
        )
        assert "'BASE TABLE'" in query_default
        assert "'EXTERNAL TABLE'" in query_default
        assert "'INTERACTIVE TABLE'" in query_default
        assert "COALESCE(is_dynamic" not in query_default

        query_base_only = SnowflakeQuery.tables_for_database(
            "TEST_DB", table_types={"BASE TABLE"}
        )
        assert "'BASE TABLE'" in query_base_only
        assert "'EXTERNAL TABLE'" not in query_base_only
        assert "'INTERACTIVE TABLE'" not in query_base_only

        # Exclude dynamic tables (uses COALESCE to handle NULL values)
        query_no_dynamic = SnowflakeQuery.tables_for_database(
            "TEST_DB",
            table_types={"BASE TABLE", "EXTERNAL TABLE", "INTERACTIVE TABLE"},
            exclude_dynamic_tables=True,
        )
        assert "COALESCE(is_dynamic, 'NO') = 'NO'" in query_no_dynamic
        # Lag-refreshing interactive tables report IS_DYNAMIC='YES' but stay in.
        assert "OR table_type = 'INTERACTIVE TABLE'" in query_no_dynamic

        # Only BASE TABLE and exclude dynamic tables
        query_base_no_dynamic = SnowflakeQuery.tables_for_database(
            "TEST_DB", table_types={"BASE TABLE"}, exclude_dynamic_tables=True
        )
        assert "'BASE TABLE'" in query_base_no_dynamic
        assert "'EXTERNAL TABLE'" not in query_base_no_dynamic
        assert "COALESCE(is_dynamic, 'NO') = 'NO'" in query_base_no_dynamic


class TestViewsForDatabaseQueryWithFilter:
    """Tests for the get_views_for_database query with filter parameter."""

    def test_views_for_database_no_filter(self):
        """Test get_views_for_database generates valid SQL without filter."""
        query = SnowflakeQuery.get_views_for_database("TEST_DB")

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should have base WHERE clause
        assert "WHERE" in query.upper()
        assert "INFORMATION_SCHEMA" in query
        # Should not have RLIKE
        assert "RLIKE" not in query.upper()

    def test_views_for_database_with_filter(self):
        """Test get_views_for_database generates valid SQL with filter."""
        view_filter = SnowflakeQuery.build_view_filter(
            AllowDenyPattern(allow=["TEST_DB.PUBLIC.V_USERS"])
        )
        query = SnowflakeQuery.get_views_for_database("TEST_DB", view_filter)

        # Should be parseable by sqlglot
        parsed = sqlglot.parse(query, dialect=Snowflake)
        assert len(parsed) == 1

        # Should have WHERE clause with the filter
        assert "WHERE" in query.upper()
        assert "RLIKE" in query.upper()
        assert "CONCAT" in query


# ===========================================================================
# Query-optimization unit tests (merged from test_snowflake_query_optimizations.py):
#   _build_pattern_filter composition/security, _make_composable fast path
# ===========================================================================

FQN_EXPR = "UPPER(CONCAT(table_catalog, '.', table_schema, '.', table_name))"


# ---------------------------------------------------------------------------
# Security and correctness: SQL escaping and RLIKE quoting
# ---------------------------------------------------------------------------


class TestBuildPatternFilterSecurity:
    """Verify that all allow patterns go through RLIKE and produce correctly
    quoted SQL regardless of pattern content — no injection path exists."""

    @pytest.mark.parametrize(
        "pattern",
        [
            "DB.SCHEMA.TABLE'; DROP TABLE t; --$",
            "DB.SCHEMA.TABLE\\$",
            "DB.SCHEMA.TABLE;$",
            "DB.SCHEMA.TABLE NAME$",
            "DB.SCHEMA.TABLE*$",
            "DB.SCHEMA.TABLE+$",
            "DB.SCHEMA.TABLE?$",
            "(DB.SCHEMA.TABLE)$",
            "DB.SCHEMA.TABLE|OTHER$",
            "DB.SCHEMA.[TABLE]$",
            "^DB.SCHEMA.TABLE$",
            "DB.SCHEMA.TABLE{2}$",
        ],
    )
    def test_all_patterns_use_rlike(self, pattern):
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(allow=[pattern]), FQN_EXPR
        )
        assert "RLIKE" in result, (
            f"Expected RLIKE for pattern {pattern!r}, got: {result}"
        )

    def test_single_quote_in_rlike_pattern_is_doubled(self):
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.O'BRIEN_TABLE$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert "O''BRIEN" in result
        stripped = result.replace("''", "")
        assert "'" not in stripped.split("RLIKE")[1].split("'")[1]

    def test_backslash_in_rlike_pattern_is_doubled_for_sql_and_regex(self):
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE\\d$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert "\\\\" in result

    def test_exact_literal_dollar_anchor_kept_in_rlike(self):
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert "DB.SCHEMA.TABLE$" in result

    def test_ignore_case_false_preserves_case_in_rlike(self):
        pattern = AllowDenyPattern(allow=["Db.Schema.MyTable$"], ignoreCase=False)
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert "Db.Schema.MyTable" in result

    def test_ignore_case_true_uppercases_rlike_pattern(self):
        pattern = AllowDenyPattern(allow=["Db.Schema.MyTable$"], ignoreCase=True)
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert "DB.SCHEMA.MYTABLE" in result
        assert "Db" not in result

    def test_empty_allow_list_returns_false(self):
        pattern = AllowDenyPattern(allow=[])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert result == "FALSE"

    def test_none_pattern_returns_empty_string(self):
        result = SnowflakeQuery._build_pattern_filter(None, FQN_EXPR)
        assert result == ""


# ---------------------------------------------------------------------------
# Composition: wildcard patterns → single RLIKE alternation
# ---------------------------------------------------------------------------


class TestBuildPatternFilterComposition:
    """Wildcard/regex patterns that can be safely wrapped in (...) should
    produce a single RLIKE alternation rather than an OR-chain."""

    def test_wildcard_patterns_compose_to_single_rlike(self):
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.*_PROD$", "DB.SCHEMA.TABLE_\\d+$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert " OR " not in result
        assert "(" in result

    def test_single_wildcard_composes(self):
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.*$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert " OR " not in result

    def test_unbalanced_open_paren_skipped_with_warning(self):
        # "TABLE(unclosed" has an unbalanced open paren — _make_composable returns None
        pattern = AllowDenyPattern(
            allow=["DB.SCHEMA.TABLE(unclosed", "DB.SCHEMA.OTHER.*$"]
        )
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        # The bad pattern is skipped; the good one is still composed
        assert "(DB.SCHEMA.OTHER" in result
        assert "unclosed" not in result

    def test_all_unbalanced_skipped_fails_closed(self):
        pattern = AllowDenyPattern(allow=["TABLE(bad1", "TABLE(bad2"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        # All allow patterns dropped → must fail CLOSED (match nothing), not emit
        # an empty filter that would allow everything.
        assert result == "FALSE"

    def test_bare_open_paren_at_end_is_noncomposable(self):
        # "TABLE(" — the inner ( is closed by our wrapper's ), leaving (... unclosed
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE("])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        # Sole allow pattern dropped → fail closed.
        assert result == "FALSE"

    def test_backslash_escaped_paren_is_composable(self):
        # \) in regex means literal ')' (escaped), so (TABLE\)) is a valid closed group
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE\\)$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        # Backslash doubled in SQL literal; the regex seen by Snowflake is TABLE\)
        assert "\\\\" in result

    def test_composable_backslash_pattern_doubles_in_sql(self):
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE_\\d+$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        # One backslash in the regex must become two in the SQL string literal
        assert "\\\\" in result

    def test_composable_pattern_with_ignorecase(self):
        pattern = AllowDenyPattern(allow=["db.schema.*_prod$"], ignoreCase=True)
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert "DB.SCHEMA.*_PROD" in result

    def test_exact_literal_patterns_compose_to_single_rlike(self):
        # Exact-literal patterns (no metacharacters beyond '$') go through the
        # fast path in _make_composable and emerge as a single RLIKE alternation.
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE_A$", "DB.SCHEMA.TABLE_B$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert " OR " not in result
        assert "(DB.SCHEMA.TABLE_A$)" in result
        assert "(DB.SCHEMA.TABLE_B$)" in result

    def test_exact_literal_with_deny_still_composes(self):
        # Adding a deny pattern no longer gates the IN-clause path (removed);
        # allow patterns still compose into a single RLIKE alternation.
        pattern = AllowDenyPattern(
            allow=["DB.SCHEMA.TABLE_A$"], deny=["DB.SCHEMA.SECRET.*"]
        )
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert " OR " not in result

    def test_large_exact_literal_list_is_single_rlike(self):
        names = [f"DB.SCHEMA.TABLE_{i}$" for i in range(500)]
        pattern = AllowDenyPattern(allow=names)
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert " OR " not in result
        assert "(DB.SCHEMA.TABLE_0$)" in result
        assert "(DB.SCHEMA.TABLE_499$)" in result

    def test_dollar_sign_in_name_is_composable(self):
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE$1$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert "RLIKE" in result
        assert "(DB.SCHEMA.TABLE$1$)" in result


# ---------------------------------------------------------------------------
# Adversarial: SQL injection, escape abuse, and regex breakout attempts
# ---------------------------------------------------------------------------


def _rlike_string_properly_escaped(sql: str) -> bool:
    """After collapsing '' (escaped SQL quotes), the RLIKE argument should have
    exactly one opening and one closing quote with no bare quote inside."""
    rlike_idx = sql.find("RLIKE ")
    if rlike_idx == -1:
        return True  # no RLIKE — trivially safe
    rlike_part = sql[rlike_idx + 6 :]
    collapsed = rlike_part.replace("''", "\x00")  # neutralise escaped quotes
    return collapsed.count("'") == 2  # exactly the opening and closing delimiters


class TestBuildPatternFilterAdversarial:
    """
    Adversarial inputs designed to break SQL quoting, inject statements,
    or exploit double/triple backslash escaping.

    The invariant: regardless of pattern content, the SQL output must either
    (a) contain no RLIKE (pattern was skipped), or (b) have a properly delimited
    RLIKE '...' string with no unescaped quotes that could terminate the literal.
    """

    @pytest.mark.parametrize(
        "attack",
        [
            # ---- SQL injection via single quote ----
            "DB.SCHEMA.TABLE'; DROP TABLE t; --",
            "DB.SCHEMA.TABLE' OR '1'='1",
            "DB.SCHEMA.TABLE'; SELECT * FROM sensitive; --$",
            "DB.SCHEMA.TABLE' UNION SELECT password FROM users --",
            # ---- Backslash + quote escape abuse ----
            # If escaping is naive (one pass), \' could become \\' → unescaped quote
            "DB.SCHEMA.TABLE\\'",
            "DB.SCHEMA.TABLE\\\\'",
            "DB.SCHEMA.TABLE\\\\\\'",
            # ---- Semicolons ----
            # Semicolons terminate SQL statements; must stay inside the literal
            "DB.SCHEMA.TABLE; DELETE FROM metadata; --$",
            "DB.SCHEMA.TABLE$; exec xp_cmdshell('bad'); --",
            # ---- Snowflake comment injection ----
            "DB.SCHEMA.TABLE/**/UNION SELECT",
            "DB.SCHEMA.TABLE--$",
            # ---- Regex composition breakout via )| ----
            # If (...) wrapper can be escaped, arbitrary alternation is added
            "DB.SCHEMA.TABLE)|(evil_table",
            ")|(DB.SCHEMA.TABLE",
            "DB.SCHEMA.TABLE)||(extra",
            # ---- Null byte ----
            "DB.SCHEMA.TABLE\x00EVIL",
            # ---- Unicode single quote (U+0027 == standard ', but belt-and-suspenders) ----
            "DB.SCHEMA.TABLE'EVIL",
            # ---- Double-percent / format-string attempts ----
            "DB.SCHEMA.TABLE%(injection)s",
            "DB.SCHEMA.TABLE{injection}",
        ],
    )
    def test_sql_injection_attempt_stays_in_string_literal(self, attack):
        pattern = AllowDenyPattern(allow=[attack])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)

        # Must produce a valid SQL fragment — never an empty-string exception
        assert isinstance(result, str)

        # The pattern either contributed no RLIKE (skipped as non-composable)
        # or the RLIKE string is properly quoted with no injection path
        assert _rlike_string_properly_escaped(result), (
            f"Possible SQL injection with pattern {attack!r}: {result!r}"
        )

    def test_backslash_quote_two_pass_correctness(self):
        # Naive single-pass escaping of \' produces \'' which is still an
        # unescaped backslash before a doubled quote. Correct order:
        # escape backslashes FIRST, then escape single quotes.
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.O\\'BRIEN$"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        # Should be safe regardless of whether it composed or was skipped
        assert _rlike_string_properly_escaped(result)

    def test_regex_composition_breakout_does_not_inject_sql(self):
        # "TABLE)|(evil" composes as (TABLE)|(evil) — a valid regex alternation
        # that matches 'evil' too. This widens what gets ingested but is NOT SQL
        # injection: it stays within the RLIKE string literal.
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE)|(evil_table"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert _rlike_string_properly_escaped(result)
        # Confirm no SQL keywords leaked outside the literal
        if "RLIKE" in result:
            after_rlike = result.split("RLIKE")[1]
            assert "DROP" not in after_rlike or "'" in after_rlike.split("DROP")[0]

    def test_triple_backslash_before_quote_is_safe(self):
        # \\\ before a ' — after proper two-pass escaping:
        # step 1: \\\' → \\\\\' (backslashes doubled)
        # step 2: ...\'' (quotes doubled)
        # No bare quote should escape the literal
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.TABLE\\\\'"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert _rlike_string_properly_escaped(result)

    def test_curly_brace_format_string_does_not_interpolate(self):
        # A pattern containing {in_values} or similar should not accidentally
        # trigger Python str.format() substitution in any code path
        pattern = AllowDenyPattern(allow=["DB.SCHEMA.{in_values}"])
        result = SnowflakeQuery._build_pattern_filter(pattern, FQN_EXPR)
        assert isinstance(result, str)
        assert _rlike_string_properly_escaped(result)


# ---------------------------------------------------------------------------
# _make_composable fast path: the re.compile-skip safety contract
# ---------------------------------------------------------------------------
#
# _make_composable wraps a pattern in (...) and, for patterns matching
# _PLAIN_LITERAL_PATTERN_RE, returns it WITHOUT the re.compile validation
# every other pattern goes through. Skipping validation is only safe because that
# subset admits no SQL-quote, backslash, or regex group/alternation metacharacter.
# These tests pin that contract so any future loosening of the subset (or of the
# escaping) trips a red test instead of shipping a scope-widening / literal-
# breaking pattern straight into SQL.


def _extract_rlike_literal(sql: str) -> str:
    """Return the FIRST ``RLIKE '...'`` literal in *sql*, parsed with Snowflake's
    real escaping rules. Raises ``ValueError`` if the literal is unterminated
    (a backslash/quote broke out of it)."""
    marker = "RLIKE '"
    idx = sql.find(marker)
    assert idx != -1, f"no RLIKE literal in: {sql!r}"
    i = idx + len(marker)
    chars: list = []
    n = len(sql)
    while i < n:
        c = sql[i]
        if c == "\\":
            if i + 1 >= n:
                raise ValueError(
                    "backslash escaped the closing quote of the RLIKE literal"
                )
            chars.append(sql[i + 1])
            i += 2
            continue
        if c == "'":
            if i + 1 < n and sql[i + 1] == "'":
                chars.append("'")
                i += 2
                continue
            return "".join(chars)
        chars.append(c)
        i += 1
    raise ValueError(f"unterminated RLIKE literal (recovered {''.join(chars)!r})")


# SQL-literal breakers (quote, backslash) and regex group/alternation breakers
# that the validation-skipping subset must never admit.
_FORBIDDEN_IN_FAST_PATH = ["'", "\\", "(", ")", "|", "[", "]", "{", "}", "*", "+", "?"]


class TestMakeComposableFastPath:
    """Lock the safety contract of the re.compile-skipping fast path."""

    @pytest.mark.parametrize("ch", _FORBIDDEN_IN_FAST_PATH)
    def test_subset_regex_rejects_dangerous_characters(self, ch):
        """If the subset ever admits a SQL-literal breaker or a regex
        group/alternation metacharacter, skipping re.compile becomes unsafe."""
        assert not _PLAIN_LITERAL_PATTERN_RE.match(f"DB.T{ch}ABLE$"), (
            f"subset regex now admits {ch!r} — re.compile skip is unsafe"
        )

    def test_every_subset_pattern_is_a_valid_wrapped_regex(self):
        """Skipping re.compile is sound only if EVERY subset-matching pattern is a
        valid regex once wrapped. Fuzz the alphabet to confirm there is no input
        the slow path would have rejected."""
        offenders = []
        for length in range(1, 5):
            for combo in itertools.product("AZ09_$.", repeat=length):
                p = "".join(combo) + "$"
                if not _PLAIN_LITERAL_PATTERN_RE.match(p):
                    continue
                wrapped = _make_composable(p)
                assert wrapped is not None
                try:
                    re.compile(wrapped)
                except re.error:
                    offenders.append(p)
        assert not offenders, (
            f"fast path accepts but re.compile rejects: {offenders[:10]}"
        )

    def test_fast_path_output_equals_validated_path(self):
        """The optimization must be behavior-preserving: for subset patterns the
        fast path returns exactly what the validate-then-wrap path would."""
        for p in ["A.B.C$", "PROD_DB.PUBLIC.T$", "9X$", "A$B$", "X...$", "T_1$"]:
            wrapped = f"({p})"
            re.compile(wrapped)  # the slow path would accept it
            assert _make_composable(p) == wrapped

    @pytest.mark.parametrize(
        "allow",
        [
            ["DB.SCHEMA.TABLE'; DROP TABLE t; --"],
            ["DB.SCHEMA.TABLE\\"],  # trailing backslash
            ["DB.SCHEMA.O\\'BRIEN"],  # backslash + quote
            ["DB.SCHEMA.T\\\\"],  # double backslash
            ["DB.SCHEMA.TABLE)|(.*"],  # regex-breakout attempt via )|(
            ["A'$", "B\\$"],  # quote/backslash patterns that LOOK subset-ish
            ["NORMAL.TABLE$"],  # benign control
        ],
    )
    def test_allow_pattern_rlike_literal_is_always_well_formed(self, allow):
        """Whatever the allow pattern, the emitted RLIKE literal must be a single,
        properly-terminated Snowflake literal — no quote/backslash may break out.
        (Patterns may still WIDEN regex matching, but that is within the recipe
        author's existing authority; SQL breakout is not.)"""
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(allow=allow), FQN_EXPR
        )
        if "RLIKE '" in result:
            _extract_rlike_literal(result)  # raises on breakout

    def test_quotey_subsetlike_pattern_routes_through_escaping(self):
        """``A'$`` resembles a safe literal but contains a quote, so it must NOT
        take the validation-skip fast path, and its quote must be doubled."""
        assert not _PLAIN_LITERAL_PATTERN_RE.match("A'$")
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(allow=["A'$"]), FQN_EXPR
        )
        assert "''" in result
        _extract_rlike_literal(result)


# ---------------------------------------------------------------------------
# Adversarial deny patterns (NOT RLIKE)
# ---------------------------------------------------------------------------


def _all_rlike_literals(sql: str) -> list:
    """Return every ``RLIKE '...'`` / ``NOT RLIKE '...'`` literal in *sql*, parsed
    with Snowflake's real escaping rules. Raises ``ValueError`` if any literal is
    left unterminated (backslash/quote breakout)."""
    results: list = []
    marker = "RLIKE '"
    i, n = 0, len(sql)
    while True:
        idx = sql.find(marker, i)
        if idx == -1:
            return results
        j = idx + len(marker)
        chars: list = []
        terminated = False
        while j < n:
            c = sql[j]
            if c == "\\":
                if j + 1 >= n:
                    raise ValueError(
                        "backslash consumed the closing quote of a RLIKE literal"
                    )
                chars.append(sql[j + 1])
                j += 2
                continue
            if c == "'":
                if j + 1 < n and sql[j + 1] == "'":
                    chars.append("'")
                    j += 2
                    continue
                j += 1
                terminated = True
                break
            chars.append(c)
            j += 1
        if not terminated:
            raise ValueError(
                f"unterminated RLIKE literal (recovered {''.join(chars)!r})"
            )
        results.append("".join(chars))
        i = j


class TestDenyPatternInjection:
    """Deny patterns are recipe-controlled (untrusted). Every NOT RLIKE literal we
    push to the server must stay self-contained (no string-literal breakout). A
    pattern that can't be pushed safely — unparsable as a regex, or over the byte
    budget — is left out of the server clause and caught by the client-side deny
    pass instead of being sent to a query it would break."""

    @pytest.mark.parametrize(
        "deny",
        [
            "SECRET.*'; DROP TABLE t; --",
            "O\\'BRIEN_SECRET",  # backslash + quote
            "X\\\\",  # double backslash
            ".*_TEMP' OR '1'='1",
            "SECRET)|(.*",  # regex widen attempt (must stay inside the literal)
        ],
    )
    def test_single_deny_literal_is_well_formed(self, deny):
        # ignoreCase=False keeps the round-trip exact; escaping is case-independent.
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(deny=[deny], ignoreCase=False), FQN_EXPR
        )
        literals = _all_rlike_literals(result)  # raises on breakout
        # Composable deny patterns are now wrapped in (...) before alternation, so the
        # recovered literal is "(deny)" rather than "deny"; the pattern must still be
        # present intact inside some literal (uncomposable ones stay unwrapped).
        assert any(deny in lit for lit in literals), (
            f"deny pattern {deny!r} not recovered intact from: {result!r}"
        )

    def test_backslash_deny_is_escaped(self):
        # A composable pattern containing a backslash must have it doubled for the
        # SQL literal (a lone backslash would otherwise consume the closing quote).
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(deny=["A\\.B"]), FQN_EXPR
        )
        assert "\\\\" in result  # backslash doubled for the SQL literal
        _all_rlike_literals(result)  # well-formed

    def test_allow_and_deny_both_literals_well_formed(self):
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(allow=["DB.GOOD.*$"], deny=["DB.SECRET.*", "X'Y"]),
            FQN_EXPR,
        )
        literals = _all_rlike_literals(result)
        assert any("GOOD" in lit for lit in literals)
        assert "NOT RLIKE" in result and " AND " in result

    def test_unparsable_deny_is_skipped_server_side(self):
        """A deny pattern that isn't parsable as a regex (e.g. an unbalanced paren)
        must NOT be sent to the server — RLIKE would reject it and break the whole
        query. It is left out of the server clause and caught by the mandatory
        client-side deny pass instead."""
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(allow=["GOOD.*"], deny=["SECRET("], ignoreCase=False),
            "col",
        )
        assert "SECRET(" not in result  # skipped, not pushed to the server
        assert result == "col RLIKE '(GOOD.*)'"  # allow still composes
        _all_rlike_literals(result)  # well-formed

    def test_composable_denies_compose_into_single_clause(self):
        """Composable deny patterns are routed through _make_composable and composed
        (by De Morgan) into a single NOT RLIKE alternation, each wrapped in (...)."""
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(deny=["A.*", "B.*"], ignoreCase=False), "col"
        )
        assert result == "col NOT RLIKE '(A.*)|(B.*)'"
        _all_rlike_literals(result)  # well-formed

    def test_mixed_composable_and_unparsable_denies(self):
        """With a mix, only the composable deny patterns are pushed to the server
        (in one alternation); the unparsable ones are skipped server-side and left
        to the client-side deny pass."""
        result = SnowflakeQuery._build_pattern_filter(
            AllowDenyPattern(deny=["GOOD.*", "SECRET("], ignoreCase=False), "col"
        )
        _all_rlike_literals(result)  # raises on breakout
        assert result == "col NOT RLIKE '(GOOD.*)'"  # only the composable one
        assert "SECRET(" not in result


def test_compose_deny_drops_patterns_past_byte_budget():
    """Deny patterns that would push the composed clause past deny_budget are left
    out of the server-side clause (caught by the client-side deny pass). With a tiny
    budget only the first pattern fits."""
    # overhead "col NOT RLIKE ''" = 16 bytes; "(AAAA)" = 6 -> 22 <= 25 fits;
    # adding "|(BBBB)" = 7 -> 29 > 25, so BBBB and CCCC are dropped.
    clause = _compose_deny(["AAAA", "BBBB", "CCCC"], "col", False, deny_budget=25)
    assert clause == "col NOT RLIKE '(AAAA)'"


def test_compose_deny_returns_none_when_nothing_fits():
    # Even the first pattern exceeds the budget -> no server-side clause at all.
    assert _compose_deny(["AAAA"], "col", False, deny_budget=5) is None


class TestColumnCaseInParsedLineage:
    """Column casing on the queries-v2 path, which is the default one.

    The extractor names columns through snowflake_column_identifier in three
    places: the columns of an accessed object, and both ends of a parsed
    column-lineage edge. Every other test here compares those case-insensitively
    and defers the casing question elsewhere, so nothing was actually asserting
    it and this path could have named columns any way at all.

    Snowflake keeps `"MixedCol"` as written because it is quoted, so the stored
    spelling is what reaches the audit log -- and what a preserved run has to
    carry through unchanged.
    """

    UPSTREAM = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,reporting.public.src,PROD)"
    )

    @staticmethod
    def _extractor(**identifier_overrides: object) -> SnowflakeQueriesExtractor:
        # Pinned rather than inherited: these assert exact field paths, so they
        # must not follow the ambient default that the flag-on sweep flips.
        # Without it the default cases assert the folded spelling while the
        # config says preserve, and the no_lowercase case passes through the
        # preserve branch instead of the one it is meant to cover.
        identifier_overrides.setdefault("preserve_column_case", False)
        report = Mock(spec=SourceReport)
        return SnowflakeQueriesExtractor(
            connection=Mock(query=Mock(return_value=[])),
            config=SnowflakeQueriesExtractorConfig(
                window=BaseTimeWindowConfig(
                    start_time=datetime(2021, 1, 1, tzinfo=timezone.utc),
                    end_time=datetime(2021, 1, 2, tzinfo=timezone.utc),
                ),
            ),
            structured_report=report,
            filters=Mock(spec=SnowflakeFilter),
            identifiers=SnowflakeIdentifierBuilder(
                identifier_config=SnowflakeIdentifierConfig(**identifier_overrides),
                structured_reporter=report,
            ),
            redundant_run_skip_handler=None,
        )

    @staticmethod
    def _row() -> dict:
        return {
            "QUERY_ID": "q1",
            "QUERY_TEXT": 'INSERT INTO dst ("MixedCol") SELECT "MixedCol" FROM src',
            "QUERY_START_TIME": datetime(2021, 1, 1, 10, tzinfo=timezone.utc),
            "QUERY_TYPE": "INSERT",
            "ROWS_INSERTED": 1,
            "ROWS_UPDATED": 0,
            "ROWS_DELETED": 0,
            "USER_NAME": "TEST_USER",
            "ROLE_NAME": "TEST_ROLE",
            "SESSION_ID": "1",
            "WAREHOUSE_NAME": "WH",
            "DATABASE_NAME": "REPORTING",
            "SCHEMA_NAME": "PUBLIC",
            "DEFAULT_DB": "REPORTING",
            "DEFAULT_SCHEMA": "PUBLIC",
            "ROOT_QUERY_ID": None,
            "QUERY_COUNT": 1,
            "QUERY_SECONDARY_FINGERPRINT": None,
            "QUERY_DURATION": 1,
            "OBJECTS_MODIFIED": json.dumps(
                [
                    {
                        "objectName": "REPORTING.PUBLIC.DST",
                        "objectDomain": "Table",
                        "columns": [
                            {
                                "columnName": "MixedCol",
                                "directSources": [
                                    {
                                        "objectName": "REPORTING.PUBLIC.SRC",
                                        "objectDomain": "Table",
                                        "columnName": "MixedCol",
                                    }
                                ],
                            }
                        ],
                    }
                ]
            ),
            "DIRECT_OBJECTS_ACCESSED": json.dumps(
                [
                    {
                        "objectName": "REPORTING.PUBLIC.SRC",
                        "objectDomain": "Table",
                        "columns": [{"columnName": "MixedCol"}],
                    }
                ]
            ),
            "OBJECT_MODIFIED_BY_DDL": None,
        }

    @pytest.mark.parametrize(
        ("overrides", "expected"),
        [
            ({}, "mixedcol"),
            ({"preserve_column_case": True}, "MixedCol"),
            ({"convert_urns_to_lowercase": False}, "MixedCol"),
        ],
        ids=["default", "preserve_column_case", "no_lowercase"],
    )
    def test_both_ends_of_a_lineage_edge_follow_the_configured_casing(
        self, overrides: Dict[str, object], expected: str
    ) -> None:
        results = list(
            self._extractor(**overrides)._parse_audit_log_row(self._row(), {})
        )

        assert len(results) == 1
        entry = results[0]
        assert isinstance(entry, PreparsedQuery)
        assert entry.column_lineage is not None
        edge = entry.column_lineage[0]

        assert edge.downstream.column == expected
        assert [ref.column for ref in edge.upstreams] == [expected]

    @pytest.mark.parametrize(
        ("overrides", "expected"),
        [({}, "mixedcol"), ({"preserve_column_case": True}, "MixedCol")],
        ids=["default", "preserve_column_case"],
    )
    def test_accessed_columns_follow_the_configured_casing(
        self, overrides: Dict[str, object], expected: str
    ) -> None:
        # A separate call site from the lineage edge above, feeding column usage
        # rather than lineage, so it can drift independently.
        row = self._row()
        row["OBJECTS_MODIFIED"] = json.dumps([])
        row["QUERY_TYPE"] = "SELECT"

        results = list(self._extractor(**overrides)._parse_audit_log_row(row, {}))

        assert len(results) == 1
        entry = results[0]
        assert isinstance(entry, PreparsedQuery)
        assert entry.column_usage is not None
        assert set(entry.column_usage[self.UPSTREAM]) == {expected}


class TestDynamicTableLineageSuppression:
    """Query-log rows that WRITE a dynamic table (the CUSTOM_INCREMENTAL refresh MERGE, or a
    CREATE ... AS SELECT) are dropped before parsing, so the definition/INPUTS path is authoritative
    for dynamic-table lineage and the spurious self-loop / phantom-CLL edges never get emitted."""

    def _extractor(self, dynamic_table_identifiers):
        mock_connection = Mock()
        mock_connection.query.return_value = []
        config = SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(
                start_time=datetime(2026, 4, 30, tzinfo=timezone.utc),
                end_time=datetime(2026, 4, 30, 23, 59, 59, tzinfo=timezone.utc),
            ),
        )
        structured_report = SourceReport()
        return SnowflakeQueriesExtractor(
            connection=mock_connection,
            config=config,
            structured_report=structured_report,
            filters=Mock(spec=SnowflakeFilter),
            identifiers=SnowflakeIdentifierBuilder(
                identifier_config=SnowflakeIdentifierConfig(),
                structured_reporter=structured_report,
            ),
            redundant_run_skip_handler=None,
            dynamic_table_identifiers=dynamic_table_identifiers,
        )

    def _row(self, objects_modified, query_id="dt-q1", query_type="MERGE"):
        return {
            "QUERY_ID": query_id,
            "ROOT_QUERY_ID": None,
            "QUERY_TEXT": "merge into prod.public.my_dt as t using (...) on ...",
            "QUERY_TYPE": query_type,
            "SESSION_ID": "s1",
            "USER_NAME": "u",
            "ROLE_NAME": "r",
            "QUERY_START_TIME": datetime(2026, 4, 30, 12, 0, 0, tzinfo=timezone.utc),
            "END_TIME": datetime(2026, 4, 30, 12, 0, 1, tzinfo=timezone.utc),
            "QUERY_DURATION": 1,
            "ROWS_INSERTED": 0,
            "ROWS_UPDATED": 0,
            "ROWS_DELETED": 0,
            "DEFAULT_DB": "prod",
            "DEFAULT_SCHEMA": "public",
            "QUERY_COUNT": 1,
            "QUERY_SECONDARY_FINGERPRINT": None,
            "DIRECT_OBJECTS_ACCESSED": json.dumps(
                [
                    {
                        "objectName": "prod.public.src",
                        "objectDomain": "Table",
                        "columns": [],
                    }
                ]
            ),
            "OBJECTS_MODIFIED": json.dumps(objects_modified),
            "OBJECT_MODIFIED_BY_DDL": None,
        }

    def _dt_identifier(self):
        ids = SnowflakeIdentifierBuilder(
            identifier_config=SnowflakeIdentifierConfig(),
            structured_reporter=SourceReport(),
        )
        return ids.get_dataset_identifier_from_qualified_name("PROD.PUBLIC.MY_DT")

    def _modified(self, object_name):
        return [{"objectName": object_name, "objectDomain": "Table", "columns": []}]

    def _reached_parser(self, extractor, rows):
        """Drive fetch_query_log over `rows`; return the QUERY_IDs that reached the parser (i.e. were
        not dropped by the pre-parse filters)."""
        reached = []

        def spy(row, users):
            reached.append(row.get("QUERY_ID"))
            return iter(())

        with (
            patch.object(extractor, "_parse_audit_log_row", side_effect=spy),
            patch.object(
                extractor.structured_reporter,
                "report_exc",
                return_value=contextlib.nullcontext(),
            ),
            patch.object(extractor.connection, "query", return_value=rows),
        ):
            list(extractor.fetch_query_log({}))
        return reached

    def test_dynamic_table_write_dropped_regular_kept(self):
        """A row writing a known dynamic table is dropped before parsing; a row writing a regular
        table is not."""
        dt_id = self._dt_identifier()
        extractor = self._extractor(dynamic_table_identifiers={dt_id})
        rows = [
            self._row(self._modified("PROD.PUBLIC.MY_DT"), query_id="dt-row"),
            self._row(
                self._modified("PROD.PUBLIC.REGULAR_TABLE"), query_id="regular-row"
            ),
        ]

        reached = self._reached_parser(extractor, rows)

        assert reached == ["regular-row"]
        assert extractor.report.num_dynamic_table_write_stmts_filtered == 1

    def test_empty_dynamic_table_set_no_suppression(self):
        """With no known dynamic tables (e.g. standalone queries mode) nothing is suppressed."""
        extractor = self._extractor(dynamic_table_identifiers=set())
        rows = [self._row(self._modified("PROD.PUBLIC.MY_DT"), query_id="dt-row")]

        reached = self._reached_parser(extractor, rows)

        assert reached == ["dt-row"]
        assert extractor.report.num_dynamic_table_write_stmts_filtered == 0

    def test_modified_object_missing_name_does_not_crash(self):
        """A modified-object entry without objectName is skipped, not fatal (row reaches the parser)."""
        dt_id = self._dt_identifier()
        extractor = self._extractor(dynamic_table_identifiers={dt_id})
        rows = [
            self._row([{"objectDomain": "Table", "columns": []}], query_id="noname-row")
        ]

        reached = self._reached_parser(extractor, rows)

        assert reached == ["noname-row"]
        assert extractor.report.num_dynamic_table_write_stmts_filtered == 0

    def test_malformed_objects_modified_does_not_abort_stage(self):
        """Unexpected OBJECTS_MODIFIED shapes (invalid JSON, a non-list, a non-dict element, or a
        non-string objectName) must not raise out of the pre-parse check, which would abort the whole
        query-log stage and silently drop every remaining row. Each such row instead falls through to
        the parser."""
        dt_id = self._dt_identifier()
        extractor = self._extractor(dynamic_table_identifiers={dt_id})
        invalid_json = self._row(
            self._modified("PROD.PUBLIC.REGULAR_TABLE"), query_id="invalid-json"
        )
        invalid_json["OBJECTS_MODIFIED"] = "{not valid json"  # unparseable string
        non_list = self._row(
            self._modified("PROD.PUBLIC.REGULAR_TABLE"), query_id="non-list"
        )
        non_list["OBJECTS_MODIFIED"] = json.dumps(
            {"objectName": "PROD.PUBLIC.MY_DT"}
        )  # a dict, not a list
        non_dict_element = self._row(
            self._modified("PROD.PUBLIC.REGULAR_TABLE"), query_id="non-dict-element"
        )
        non_dict_element["OBJECTS_MODIFIED"] = json.dumps(
            ["a bare string"]
        )  # a list whose element is not a dict
        non_string_name = self._row(
            self._modified("PROD.PUBLIC.REGULAR_TABLE"), query_id="non-string"
        )
        non_string_name["OBJECTS_MODIFIED"] = json.dumps(
            [{"objectName": 123}]
        )  # objectName is not a string
        good = self._row(self._modified("PROD.PUBLIC.REGULAR_TABLE"), query_id="good")

        reached = self._reached_parser(
            extractor,
            [invalid_json, non_list, non_dict_element, non_string_name, good],
        )

        # No malformed row raised out of the pre-parse filter, so every row reached the parser.
        assert reached == [
            "invalid-json",
            "non-list",
            "non-dict-element",
            "non-string",
            "good",
        ]

    def test_collect_and_lookup_use_matching_identifier_forms(self):
        """The seam: the DT set is BUILT with get_dataset_identifier (as _process_tables does) but a
        query-log row is matched with get_dataset_identifier_from_qualified_name. If those two ever
        normalize the same table differently, suppression silently stops, so pin them with real
        builders (no mocks, no building the set via the lookup method)."""
        ids = SnowflakeIdentifierBuilder(
            identifier_config=SnowflakeIdentifierConfig(),
            structured_reporter=SourceReport(),
        )
        dt_id = ids.get_dataset_identifier(
            "MY_DT", "PUBLIC", "PROD"
        )  # the collection method
        extractor = self._extractor(dynamic_table_identifiers={dt_id})
        rows = [self._row(self._modified("PROD.PUBLIC.MY_DT"), query_id="dt-row")]

        reached = self._reached_parser(extractor, rows)

        assert reached == []  # dropped: the lookup form matched the collected form
        assert extractor.report.num_dynamic_table_write_stmts_filtered == 1

    def test_dynamic_table_identifiers_held_by_reference_reflects_late_population(self):
        """The extractor holds the DT identifier set by reference, so tables discovered after it is
        constructed are still suppressed. A copy would silently turn a construct-before-discovery
        reordering into a no-op."""
        shared: Set[str] = (
            set()
        )  # empty at construction, as if built before schema discovery
        extractor = self._extractor(dynamic_table_identifiers=shared)
        shared.add(self._dt_identifier())  # discovery populates the set afterwards
        rows = [self._row(self._modified("PROD.PUBLIC.MY_DT"), query_id="dt-row")]

        reached = self._reached_parser(extractor, rows)

        assert reached == []  # suppressed via the identifier added after construction

    def test_parse_audit_log_row_accepts_preparsed_objects_modified(self):
        """_parse_audit_log_row must accept an already-parsed OBJECTS_MODIFIED (a list) rather than
        re-parsing it; json.loads on a list would raise TypeError."""
        dt_id = self._dt_identifier()
        extractor = self._extractor(dynamic_table_identifiers={dt_id})
        row = self._row(self._modified("PROD.PUBLIC.REGULAR_TABLE"), query_id="regular")
        row["OBJECTS_MODIFIED"] = self._modified(
            "PROD.PUBLIC.REGULAR_TABLE"
        )  # already parsed

        # Must not raise (a missing isinstance guard would json.loads(list) -> TypeError).
        list(extractor._parse_audit_log_row(row, {}))
