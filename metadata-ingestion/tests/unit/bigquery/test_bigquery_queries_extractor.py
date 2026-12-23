"""
Unit tests for BigQuery queries extractor user filter functionality.

This module tests the pushdown user filter feature that converts LIKE
patterns to BigQuery SQL WHERE clauses.

Test Classes:
    TestBuildUserFilter: Core filter building logic (24 tests)
    TestEscapeForSqlLike: SQL-injection-safe escaping (5 tests)
    TestIsAllowAllPattern: Allow-all pattern detection (5 tests)
    TestBuildEnrichedQueryLogQuery: Query builder integration (4 tests)
    TestIntegration: End-to-end flow tests (3 tests)
    TestFetchRegionQueryLogWithPushdown: Integration with extractor (4 tests)
    TestBigQueryConfigValidator: Config validation tests (6 tests)

Security Tests:
    - SQL injection with quote breakout attempts (test_sql_injection_with_quote_breakout)
    - Multiple quote escape bypass (test_sql_injection_with_multiple_quotes)
    - UNION-based SQL injection (test_sql_injection_union_attack)
    - Deny pattern injection (test_sql_injection_in_deny_pattern)
    - Full integration security validation (test_security_sql_injection_in_full_flow)
"""

import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Set, Tuple
from unittest.mock import MagicMock, create_autospec, patch

import pytest
from google.api_core.exceptions import BadRequest
from pydantic import ValidationError

from datahub.configuration.common import ConfigurationError
from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.source.bigquery_v2.bigquery_config import (
    BigQueryFilterConfig,
    BigQueryIdentifierConfig,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import (
    BigQueryQueriesExtractorReport,
    BigQueryV2Report,
)
from datahub.ingestion.source.bigquery_v2.bigquery_schema import (
    BigqueryProject,
    BigQuerySchemaApi,
)
from datahub.ingestion.source.bigquery_v2.common import (
    BigQueryFilter,
    BigQueryIdentifierBuilder,
)
from datahub.ingestion.source.bigquery_v2.queries_extractor import (
    BigQueryJob,
    BigQueryJobLabel,
    BigQueryQueriesExtractor,
    BigQueryQueriesExtractorConfig,
    _all_scanned_regions_empty,
    _build_enriched_query_log_query,
    _build_user_filter,
    _escape_for_sql_like,
    _extract_query_text,
    _is_allow_all_pattern,
    _normalize_location_to_region_qualifier,
    _resolve_region_qualifiers,
)
from datahub.metadata.schema_classes import UpstreamLineageClass
from datahub.sql_parsing.sql_parsing_aggregator import ObservedQuery, PreparsedQuery
from datahub.sql_parsing.sqlglot_lineage import create_lineage_sql_parsed_result
from datahub.sql_parsing.tool_meta_extractor import (
    ToolMetaExtractor,
    ToolMetaExtractorReport,
)
from datahub.utilities.file_backed_collections import (
    ConnectionWrapper,
    DeserializationError,
    FileBackedList,
)


class TestBuildUserFilter:
    """Tests for _build_user_filter function."""

    def test_empty_patterns_returns_true(self):
        """Empty patterns should return TRUE (no filtering)."""
        result = _build_user_filter(allow_usernames=[], deny_usernames=[])
        assert result == "TRUE"

    def test_single_allow_pattern(self):
        """Single allow pattern should generate case-insensitive LIKE condition."""
        result = _build_user_filter(
            allow_usernames=["analyst_%@example.com"],
            deny_usernames=[],
        )
        assert result == "(LOWER(user_email) LIKE 'analyst_%@example.com')"

    def test_multiple_allow_patterns(self):
        """Multiple allow patterns should be OR'd together."""
        result = _build_user_filter(
            allow_usernames=["analyst_%@example.com", "admin_%@example.com"],
            deny_usernames=[],
        )
        assert (
            result
            == "(LOWER(user_email) LIKE 'analyst_%@example.com' OR LOWER(user_email) LIKE 'admin_%@example.com')"
        )

    def test_single_deny_pattern(self):
        """Single deny pattern should generate case-insensitive NOT LIKE condition."""
        result = _build_user_filter(
            allow_usernames=[],
            deny_usernames=["bot_%"],
        )
        assert result == "LOWER(user_email) NOT LIKE 'bot_%'"

    def test_multiple_deny_patterns(self):
        """Multiple deny patterns should each generate separate NOT conditions."""
        result = _build_user_filter(
            allow_usernames=[],
            deny_usernames=["bot_%", "service_%"],
        )
        assert (
            result
            == "LOWER(user_email) NOT LIKE 'bot_%' AND LOWER(user_email) NOT LIKE 'service_%'"
        )

    def test_combined_allow_and_deny_patterns(self):
        """Combined allow and deny patterns should produce proper AND conditions."""
        result = _build_user_filter(
            allow_usernames=["analyst_%@example.com"],
            deny_usernames=["bot_%", "test_%"],
        )
        assert (
            result
            == "(LOWER(user_email) LIKE 'analyst_%@example.com') AND LOWER(user_email) NOT LIKE 'bot_%' AND LOWER(user_email) NOT LIKE 'test_%'"
        )

    def test_single_quote_escaping(self):
        """Single quotes in patterns should be escaped for SQL safety."""
        result = _build_user_filter(
            allow_usernames=["user's_pattern"],
            deny_usernames=[],
        )
        assert result == "(LOWER(user_email) LIKE 'user''s_pattern')"

    def test_wildcard_pattern(self):
        """Wildcard patterns (%) should work correctly."""
        result = _build_user_filter(
            allow_usernames=["%@company.com"],
            deny_usernames=[],
        )
        assert result == "(LOWER(user_email) LIKE '%@company.com')"

    def test_only_deny_patterns(self):
        """Only deny patterns should just have deny conditions."""
        result = _build_user_filter(
            allow_usernames=[],
            deny_usernames=["bot_%", "service_%"],
        )
        assert (
            result
            == "LOWER(user_email) NOT LIKE 'bot_%' AND LOWER(user_email) NOT LIKE 'service_%'"
        )

    def test_percent_only_in_allow(self):
        """Single % in allow should be treated as allow-all."""
        result = _build_user_filter(
            allow_usernames=["%"],
            deny_usernames=[],
        )
        assert result == "TRUE"

    def test_multiple_patterns_including_percent(self):
        """Multiple allow patterns including % should not skip filtering."""
        result = _build_user_filter(
            allow_usernames=["%", "specific_user"],
            deny_usernames=[],
        )
        assert (
            result
            == "(LOWER(user_email) LIKE '%' OR LOWER(user_email) LIKE 'specific_user')"
        )

    def test_unicode_pattern(self):
        """Unicode characters in patterns should work."""
        result = _build_user_filter(
            allow_usernames=["用户%@example.com"],
            deny_usernames=[],
        )
        assert result == "(LOWER(user_email) LIKE '用户%@example.com')"

    def test_multiple_single_quotes(self):
        """Multiple single quotes should all be escaped."""
        result = _build_user_filter(
            allow_usernames=["user's_name's_pattern"],
            deny_usernames=[],
        )
        assert result.count("''") == 2

    def test_very_long_pattern(self):
        """Very long patterns should be handled without truncation."""
        long_domain = "a" * 100 + "@" + "b" * 100 + ".com"
        result = _build_user_filter(
            allow_usernames=[long_domain],
            deny_usernames=[],
        )
        assert result == f"(LOWER(user_email) LIKE '{long_domain}')"

    def test_sql_injection_attempt_semicolon(self):
        """SQL injection attempts with semicolons should be safely escaped."""
        result = _build_user_filter(
            allow_usernames=["user@example.com; DROP TABLE users;--"],
            deny_usernames=[],
        )
        # Semicolons are safe inside LIKE string literal, pattern is lowercased
        assert (
            result == "(LOWER(user_email) LIKE 'user@example.com; drop table users;--')"
        )

    def test_parentheses_balanced(self):
        """Generated SQL should have balanced parentheses."""
        result = _build_user_filter(
            allow_usernames=["analyst_%", "admin_%"],
            deny_usernames=["bot_%", "service_%"],
        )
        assert result.count("(") == result.count(")")

    # === Security Tests ===

    def test_sql_injection_with_quote_breakout(self):
        """SQL injection attempts with quote breakout should be safely escaped."""
        result = _build_user_filter(
            allow_usernames=["test' OR 1=1 --"],
            deny_usernames=[],
        )
        # Quote is escaped by doubling, preventing SQL injection breakout, pattern is lowercased
        assert result == "(LOWER(user_email) LIKE 'test'' or 1=1 --')"

    def test_sql_injection_with_multiple_quotes(self):
        """Multiple quote injection attempts should all be escaped."""
        result = _build_user_filter(
            allow_usernames=["test''' OR ''='"],
            deny_usernames=[],
        )
        # Each quote should be doubled: 3 quotes → 6, 2 quotes → 4, 1 quote → 2, pattern is lowercased
        assert result == "(LOWER(user_email) LIKE 'test'''''' or ''''=''')"

    def test_sql_injection_union_attack(self):
        """UNION-based SQL injection should be safely contained in string."""
        result = _build_user_filter(
            allow_usernames=[],
            deny_usernames=["' UNION SELECT * FROM users --"],
        )
        # The entire attack is contained within the LIKE string, pattern is lowercased
        assert result == "LOWER(user_email) NOT LIKE ''' union select * from users --'"

    def test_sql_injection_in_deny_pattern(self):
        """SQL injection in deny pattern should be safely escaped."""
        result = _build_user_filter(
            allow_usernames=[],
            deny_usernames=["admin'--"],
        )
        assert result == "LOWER(user_email) NOT LIKE 'admin''--'"

    # === Allow-All Pattern Detection Tests ===

    def test_allow_all_with_deny_patterns(self):
        """Allow-all pattern (%) with deny patterns should still apply deny filters."""
        result = _build_user_filter(
            allow_usernames=["%"],
            deny_usernames=["bot_%", "service_%"],
        )
        # Allow-all should be skipped, but deny should be applied
        assert (
            result
            == "LOWER(user_email) NOT LIKE 'bot_%' AND LOWER(user_email) NOT LIKE 'service_%'"
        )

    def test_service_account_pattern(self):
        """Common use case: filtering out GCP service accounts."""
        result = _build_user_filter(
            allow_usernames=[],
            deny_usernames=["%@%.iam.gserviceaccount.com"],
        )
        assert result == "LOWER(user_email) NOT LIKE '%@%.iam.gserviceaccount.com'"

    def test_multiple_allow_all_patterns_with_deny(self):
        """Multiple allow-all patterns with deny should still apply deny."""
        result = _build_user_filter(
            allow_usernames=["%", "%"],
            deny_usernames=["bot_%"],
        )
        # All patterns are "allow all" patterns, so only deny filter is applied
        assert result == "LOWER(user_email) NOT LIKE 'bot_%'"


class TestEscapeForSqlLike:
    """Tests for the _escape_for_sql_like helper function."""

    def test_no_escaping_needed(self):
        """Patterns without special chars should pass through unchanged."""
        assert _escape_for_sql_like("simple_pattern") == "simple_pattern"

    def test_single_quote_escaped(self):
        """Single quotes should be doubled."""
        assert _escape_for_sql_like("user's") == "user''s"

    def test_multiple_single_quotes(self):
        """Multiple single quotes should all be doubled."""
        assert _escape_for_sql_like("a'b'c") == "a''b''c"

    def test_percent_preserved(self):
        """Percent signs should be preserved (they're LIKE wildcards)."""
        assert _escape_for_sql_like("%pattern%") == "%pattern%"

    def test_underscore_preserved(self):
        """Underscores should be preserved (they're LIKE single char wildcards)."""
        assert _escape_for_sql_like("user_name") == "user_name"


class TestIsAllowAllPattern:
    """Tests for the _is_allow_all_pattern helper function."""

    def test_empty_list_is_allow_all(self):
        """Empty pattern list should be allow-all."""
        assert _is_allow_all_pattern([]) is True

    def test_percent_is_allow_all(self):
        """Pattern % should be allow-all."""
        assert _is_allow_all_pattern(["%"]) is True

    def test_specific_pattern_not_allow_all(self):
        """Specific patterns should not be allow-all."""
        assert _is_allow_all_pattern(["analyst_%"]) is False

    def test_multiple_patterns_not_allow_all(self):
        """Multiple patterns should not be allow-all (even if one is %)."""
        assert _is_allow_all_pattern(["%", "specific"]) is False

    def test_multiple_percent_is_allow_all(self):
        """Multiple % patterns should be allow-all."""
        assert _is_allow_all_pattern(["%", "%"]) is True


class TestBuildEnrichedQueryLogQuery:
    """Tests for _build_enriched_query_log_query function with user filter."""

    def test_default_user_filter(self):
        """Query should include TRUE as default user filter in WHERE clause."""
        query = _build_enriched_query_log_query(
            project_id="test-project",
            region="region-us",
            start_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 2, tzinfo=timezone.utc),
        )
        # Verify query structure
        assert "WHERE" in query
        assert "statement_type not in" in query
        # Verify TRUE is the user_filter (last condition before ORDER BY)
        # Using regex to precisely check the position of TRUE in the WHERE clause
        assert re.search(r"AND\s+TRUE\s+ORDER BY", query), (
            "TRUE should be the last WHERE condition before ORDER BY"
        )

    def test_custom_user_filter(self):
        """Query should include custom user filter in WHERE clause."""
        user_filter = "LOWER(user_email) LIKE 'analyst_%'"
        query = _build_enriched_query_log_query(
            project_id="test-project",
            region="region-us",
            start_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 2, tzinfo=timezone.utc),
            user_filter=user_filter,
        )
        assert user_filter in query
        assert "WHERE" in query

    def test_complex_user_filter_in_query(self):
        """Query should properly include complex user filter."""
        user_filter = "(LOWER(user_email) LIKE 'analyst_%' OR LOWER(user_email) LIKE 'admin_%') AND LOWER(user_email) NOT LIKE 'bot_%'"
        query = _build_enriched_query_log_query(
            project_id="test-project",
            region="region-eu",
            start_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 2, tzinfo=timezone.utc),
            user_filter=user_filter,
        )
        assert user_filter in query
        # Make sure it's in the WHERE clause along with other conditions
        assert "creation_time >=" in query
        assert "error_result is null" in query

    def test_query_structure_with_filter(self):
        """Verify the overall query structure is correct with user filter."""
        query = _build_enriched_query_log_query(
            project_id="my-project",
            region="region-us",
            start_time=datetime(2024, 6, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 6, 15, tzinfo=timezone.utc),
            user_filter="LOWER(user_email) NOT LIKE 'service_%'",
        )
        # Check expected columns are selected
        assert "job_id" in query
        assert "project_id" in query
        assert "user_email" in query
        assert "query" in query
        # Check table reference
        assert "`my-project`.`region-us`.INFORMATION_SCHEMA.JOBS" in query
        # Check the user filter is included
        assert "LOWER(user_email) NOT LIKE 'service_%'" in query


class TestIntegration:
    """Integration tests for the full flow from pattern to query."""

    def test_full_flow_with_allow_deny_patterns(self):
        """Test the complete flow from patterns to SQL query."""
        user_filter = _build_user_filter(
            allow_usernames=["analyst_%@example.com", "data_%@example.com"],
            deny_usernames=["bot_%", "service_account_%"],
        )
        query = _build_enriched_query_log_query(
            project_id="prod-project",
            region="region-us",
            start_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 31, tzinfo=timezone.utc),
            user_filter=user_filter,
        )

        # Verify the filter is properly constructed
        assert "analyst_%@example.com" in query
        assert "data_%@example.com" in query
        assert "bot_%" in query
        assert "service_account_%" in query
        assert "NOT LIKE" in query
        assert "INFORMATION_SCHEMA.JOBS" in query

    def test_no_filter_produces_valid_query(self):
        """Test that no filter (empty patterns) produces a valid query."""
        user_filter = _build_user_filter(
            allow_usernames=[],
            deny_usernames=[],
        )
        assert user_filter == "TRUE"

        query = _build_enriched_query_log_query(
            project_id="test-project",
            region="region-us",
            start_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 2, tzinfo=timezone.utc),
            user_filter=user_filter,
        )

        # Query should be valid with TRUE filter
        assert "TRUE" in query
        assert "INFORMATION_SCHEMA.JOBS" in query

    def test_security_sql_injection_in_full_flow(self):
        """Test that SQL injection attempts are safely handled in full flow."""
        # Critical security test: pattern with quote breakout attempt
        user_filter = _build_user_filter(
            allow_usernames=["legit@example.com"],
            deny_usernames=["attacker' OR 1=1 --"],
        )
        query = _build_enriched_query_log_query(
            project_id="test-project",
            region="region-us",
            start_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 2, tzinfo=timezone.utc),
            user_filter=user_filter,
        )

        # The malicious pattern should be safely escaped with '', and lowercased
        assert "attacker'' or 1=1 --" in query
        # The pattern should be fully contained within NOT LIKE
        assert "LOWER(user_email) NOT LIKE 'attacker'' or 1=1 --'" in query


class TestFetchRegionQueryLogWithPushdown:
    """Tests for fetch_region_query_log with pushdown username filters.

    These tests cover the integration path where pushdown_deny_usernames
    and pushdown_allow_usernames trigger the call to _build_user_filter.
    """

    def test_pushdown_with_patterns_builds_filter_and_logs(self):
        """Test that pushdown patterns build filter and log debug message."""
        from unittest.mock import MagicMock, patch

        from datahub.ingestion.source.bigquery_v2.queries_extractor import (
            BigQueryQueriesExtractor,
            BigQueryQueriesExtractorConfig,
        )

        # Create a mock config with pushdown patterns
        config = MagicMock(spec=BigQueryQueriesExtractorConfig)
        config.capture_job_labels_as_query_properties = False
        config.pushdown_deny_usernames = ["bot_%"]
        config.pushdown_allow_usernames = ["analyst_%@example.com"]
        config.window = MagicMock()
        config.window.start_time = None
        config.window.end_time = None

        # Create mock dependencies
        mock_connection = MagicMock()
        mock_connection.query.return_value = iter([])  # Empty result set
        mock_report = MagicMock()

        # Patch the logger and __init__ to verify debug message
        logger_patch = patch(
            "datahub.ingestion.source.bigquery_v2.queries_extractor.logger"
        )
        init_patch = patch.object(
            BigQueryQueriesExtractor, "__init__", lambda self, **kwargs: None
        )

        with logger_patch as mock_logger, init_patch:
            extractor = BigQueryQueriesExtractor.__new__(BigQueryQueriesExtractor)
            extractor.config = config
            extractor.connection = mock_connection
            extractor.start_time = datetime(2024, 1, 1, tzinfo=timezone.utc)
            extractor.end_time = datetime(2024, 1, 2, tzinfo=timezone.utc)
            extractor.structured_report = mock_report

            # Create mock project
            mock_project = MagicMock()
            mock_project.id = "test-project"

            # Call fetch_region_query_log which should use pushdown filter
            list(extractor.fetch_region_query_log(mock_project, "region-us"))

            # Verify _build_user_filter was called (via the query)
            # The query should contain our filter patterns (case-insensitive)
            executed_query_sql = mock_connection.query.call_args[0][0]
            assert "analyst_%@example.com" in executed_query_sql
            assert "NOT LIKE" in executed_query_sql
            assert "bot_%" in executed_query_sql
            assert "LOWER" in executed_query_sql

            # Verify debug log was called
            mock_logger.debug.assert_called()
            debug_call = str(mock_logger.debug.call_args)
            assert "pushdown user filter" in debug_call.lower()

    def test_empty_pushdown_patterns_uses_true_filter(self):
        """Test that empty pushdown patterns use TRUE as filter."""
        from unittest.mock import MagicMock, patch

        from datahub.ingestion.source.bigquery_v2.queries_extractor import (
            BigQueryQueriesExtractor,
            BigQueryQueriesExtractorConfig,
        )

        # Create a mock config with NO pushdown patterns
        config = MagicMock(spec=BigQueryQueriesExtractorConfig)
        config.capture_job_labels_as_query_properties = False
        config.pushdown_deny_usernames = []
        config.pushdown_allow_usernames = []

        # Create mock dependencies
        mock_connection = MagicMock()
        mock_connection.query.return_value = iter([])  # Empty result set
        mock_report = MagicMock()

        # Create extractor with mocked dependencies
        with patch.object(
            BigQueryQueriesExtractor, "__init__", lambda self, **kwargs: None
        ):
            extractor = BigQueryQueriesExtractor.__new__(BigQueryQueriesExtractor)
            extractor.config = config
            extractor.connection = mock_connection
            extractor.start_time = datetime(2024, 1, 1, tzinfo=timezone.utc)
            extractor.end_time = datetime(2024, 1, 2, tzinfo=timezone.utc)
            extractor.structured_report = mock_report

            # Create mock project
            mock_project = MagicMock()
            mock_project.id = "test-project"

            # Call fetch_region_query_log
            list(extractor.fetch_region_query_log(mock_project, "region-us"))

            # Verify the query uses TRUE (no pushdown filter)
            executed_query_sql = mock_connection.query.call_args[0][0]
            # When no patterns, should use TRUE
            assert "TRUE" in executed_query_sql

    def test_only_deny_patterns_builds_filter(self):
        """Test that only deny patterns (no allow) builds correct filter."""
        from unittest.mock import MagicMock, patch

        from datahub.ingestion.source.bigquery_v2.queries_extractor import (
            BigQueryQueriesExtractor,
            BigQueryQueriesExtractorConfig,
        )

        # Create a mock config with ONLY deny patterns
        config = MagicMock(spec=BigQueryQueriesExtractorConfig)
        config.capture_job_labels_as_query_properties = False
        config.pushdown_deny_usernames = ["bot_%", "service_%"]
        config.pushdown_allow_usernames = []

        mock_connection = MagicMock()
        mock_connection.query.return_value = iter([])
        mock_report = MagicMock()

        with patch.object(
            BigQueryQueriesExtractor, "__init__", lambda self, **kwargs: None
        ):
            extractor = BigQueryQueriesExtractor.__new__(BigQueryQueriesExtractor)
            extractor.config = config
            extractor.connection = mock_connection
            extractor.start_time = datetime(2024, 1, 1, tzinfo=timezone.utc)
            extractor.end_time = datetime(2024, 1, 2, tzinfo=timezone.utc)
            extractor.structured_report = mock_report

            mock_project = MagicMock()
            mock_project.id = "test-project"

            list(extractor.fetch_region_query_log(mock_project, "region-us"))

            executed_query_sql = mock_connection.query.call_args[0][0]
            assert "LOWER(user_email) NOT LIKE 'bot_%'" in executed_query_sql
            assert "LOWER(user_email) NOT LIKE 'service_%'" in executed_query_sql

    def test_only_allow_patterns_builds_filter(self):
        """Test that only allow patterns (no deny) builds correct filter."""
        from unittest.mock import MagicMock, patch

        from datahub.ingestion.source.bigquery_v2.queries_extractor import (
            BigQueryQueriesExtractor,
            BigQueryQueriesExtractorConfig,
        )

        # Create a mock config with ONLY allow patterns
        config = MagicMock(spec=BigQueryQueriesExtractorConfig)
        config.capture_job_labels_as_query_properties = False
        config.pushdown_deny_usernames = []
        config.pushdown_allow_usernames = ["analyst_%@company.com"]

        mock_connection = MagicMock()
        mock_connection.query.return_value = iter([])
        mock_report = MagicMock()

        with patch.object(
            BigQueryQueriesExtractor, "__init__", lambda self, **kwargs: None
        ):
            extractor = BigQueryQueriesExtractor.__new__(BigQueryQueriesExtractor)
            extractor.config = config
            extractor.connection = mock_connection
            extractor.start_time = datetime(2024, 1, 1, tzinfo=timezone.utc)
            extractor.end_time = datetime(2024, 1, 2, tzinfo=timezone.utc)
            extractor.structured_report = mock_report

            mock_project = MagicMock()
            mock_project.id = "test-project"

            list(extractor.fetch_region_query_log(mock_project, "region-us"))

            executed_query_sql = mock_connection.query.call_args[0][0]
            assert (
                "LOWER(user_email) LIKE 'analyst_%@company.com'" in executed_query_sql
            )
            assert "NOT LIKE" not in executed_query_sql


class TestNormalizeLocationToRegionQualifier:
    """Tests for _normalize_location_to_region_qualifier."""

    def test_multi_region(self):
        assert _normalize_location_to_region_qualifier("US") == "region-us"

    def test_single_region(self):
        assert (
            _normalize_location_to_region_qualifier("europe-west1")
            == "region-europe-west1"
        )

    def test_already_prefixed_is_idempotent(self):
        assert _normalize_location_to_region_qualifier("region-us") == "region-us"

    def test_empty_returns_none(self):
        assert _normalize_location_to_region_qualifier("") is None

    def test_malformed_rejected(self):
        # Garbage that would otherwise produce an invalid SQL identifier.
        assert _normalize_location_to_region_qualifier("US/foo") is None
        assert _normalize_location_to_region_qualifier("us_central1") is None
        assert _normalize_location_to_region_qualifier("region-") is None

    def test_biglake_locations_rejected(self):
        assert _normalize_location_to_region_qualifier("aws-us-east-1") is None
        assert _normalize_location_to_region_qualifier("azure-eastus") is None
        assert _normalize_location_to_region_qualifier("region-aws-us-east-1") is None
        assert _normalize_location_to_region_qualifier("region-azure-eastus") is None


class TestResolveRegionQualifiers:
    """Tests for _resolve_region_qualifiers."""

    def _empty_structured_report(self) -> MagicMock:
        return MagicMock()

    def test_only_configured_is_passthrough(self):
        report = BigQueryQueriesExtractorReport()
        result = _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=None,
            report=report,
            structured_report=self._empty_structured_report(),
        )
        assert result == ["region-us", "region-eu"]
        assert report.region_qualifiers_auto_discovered == []
        assert report.region_qualifiers_used == ["region-us", "region-eu"]

    def test_configured_raw_locations_are_normalized(self):
        # Users pasting raw values from the BigQuery console (e.g. "US",
        # "europe-west1") into region_qualifiers must still produce valid
        # INFORMATION_SCHEMA qualifiers.
        report = BigQueryQueriesExtractorReport()
        result = _resolve_region_qualifiers(
            configured=["US", "europe-west1"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=None,
            report=report,
            structured_report=self._empty_structured_report(),
        )
        assert result == ["region-us", "region-europe-west1"]
        assert report.region_qualifiers_configured == [
            "region-us",
            "region-europe-west1",
        ]

    def test_discovered_extends_configured(self):
        # Discovered regions are sorted before merging — input order doesn't
        # influence the effective list, so reports are stable across runs.
        report = BigQueryQueriesExtractorReport()
        result = _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=["europe-west1", "asia-northeast1"],
            report=report,
            structured_report=self._empty_structured_report(),
        )
        assert result == [
            "region-us",
            "region-eu",
            "region-asia-northeast1",
            "region-europe-west1",
        ]
        assert report.region_qualifiers_auto_discovered == [
            "region-asia-northeast1",
            "region-europe-west1",
        ]

    def test_discovered_overlap_is_deduplicated(self):
        # Dataset location "US" should dedupe with the configured "region-us".
        report = BigQueryQueriesExtractorReport()
        result = _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=["US", "europe-west1"],
            report=report,
            structured_report=self._empty_structured_report(),
        )
        assert result == ["region-us", "region-eu", "region-europe-west1"]
        assert report.region_qualifiers_auto_discovered == ["region-europe-west1"]

    def test_configured_order_preserved(self):
        report = BigQueryQueriesExtractorReport()
        result = _resolve_region_qualifiers(
            configured=["region-eu", "region-us"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=["asia-northeast1"],
            report=report,
            structured_report=self._empty_structured_report(),
        )
        assert result == ["region-eu", "region-us", "region-asia-northeast1"]

    def test_pinned_list_not_auto_extended(self):
        # REGRESSION PROTECTION: region_qualifiers_auto_discovery=False pins the list
        # exactly — no discovered region is ever added, regardless of what
        # region_qualifiers contains.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        result = _resolve_region_qualifiers(
            configured=["region-us", "region-eu", "region-asia-northeast1"],
            region_qualifiers_auto_discovery=False,
            discovered_locations=["europe-west1"],
            report=report,
            structured_report=mock_structured,
        )
        assert result == ["region-us", "region-eu", "region-asia-northeast1"]
        assert report.region_qualifiers_auto_discovered == []

    def test_pinned_list_surfaces_uncovered_regions(self):
        # REGRESSION PROTECTION: customers who pinned their list must still see
        # which discovered regions are outside their scan.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        result = _resolve_region_qualifiers(
            configured=["region-us"],
            region_qualifiers_auto_discovery=False,
            discovered_locations=["US", "europe-west1", "asia-northeast1"],
            report=report,
            structured_report=mock_structured,
        )
        assert result == ["region-us"]
        assert report.region_qualifiers_auto_discovered == []
        mock_structured.info.assert_called_once()
        ctx = mock_structured.info.call_args.kwargs["context"]
        assert "region-europe-west1" in ctx
        assert "region-asia-northeast1" in ctx
        assert "region-us" not in ctx  # already covered, must not be flagged

    def test_pinned_list_no_info_when_fully_covered(self):
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-us"],
            region_qualifiers_auto_discovery=False,
            discovered_locations=["US"],
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.info.assert_not_called()

    def test_rejected_configured_qualifier_emits_failure(self):
        # Visibility: previously an unparseable qualifier would fail at
        # SQL-build time and surface via report_exc at ERROR level. We keep
        # ERROR-level visibility by using `failure` (not `warning`) so
        # customers alerting on failures still see typos.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-us", "region us"],  # space in the second one
            region_qualifiers_auto_discovery=True,
            discovered_locations=None,
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.failure.assert_called_once()
        call = mock_structured.failure.call_args.kwargs
        assert "region us" in call["context"]

    def test_rejection_does_not_block_auto_extension(self):
        # With region_qualifiers_auto_discovery=True, a rejected entry emits a failure
        # but does not block discovered regions from being added.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        result = _resolve_region_qualifiers(
            configured=["region-us", "region-eu", "europe/bad"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=["europe-west1"],
            report=report,
            structured_report=mock_structured,
        )
        assert "region-europe-west1" in result
        assert "region-europe-west1" in report.region_qualifiers_auto_discovered
        mock_structured.failure.assert_called_once()

    def test_effective_empty_list_emits_failure(self):
        # All configured qualifiers unparseable -> nothing in effective list ->
        # extractor would silently scan nothing. Must surface a failure.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        result = _resolve_region_qualifiers(
            configured=["nonsense/value", ""],
            region_qualifiers_auto_discovery=True,
            discovered_locations=None,
            report=report,
            structured_report=mock_structured,
        )
        assert result == []
        # Two failures expected: one for the rejected entries, one for the
        # empty effective list. Both are real, distinct problems.
        assert mock_structured.failure.call_count >= 1
        failure_titles = [
            c.kwargs["title"] for c in mock_structured.failure.call_args_list
        ]
        assert any("empty list" in t for t in failure_titles)

    def test_empty_list_message_branches_by_cause(self):
        # Empty configured input: message should reflect that, not pretend
        # entries were rejected.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=[],
            region_qualifiers_auto_discovery=True,
            discovered_locations=None,
            report=report,
            structured_report=mock_structured,
        )
        empty_failure = next(
            c
            for c in mock_structured.failure.call_args_list
            if "empty list" in c.kwargs["title"]
        )
        assert "is empty" in empty_failure.kwargs["message"]

    def test_all_unparseable_discovered_emits_skipped_info(self):
        # Gate is on `discovered_normalized`, not the raw arg — otherwise a
        # truthy-but-all-garbage discovered list suppresses the breadcrumb.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=["bad/value", "also bad"],
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.info.assert_called_once()
        assert (
            "auto-detection skipped"
            in mock_structured.info.call_args.kwargs["title"].lower()
        )
        assert list(report.discovered_locations_unparseable) == [
            "bad/value",
            "also bad",
        ]

    def test_unparseable_discovered_recorded_on_report(self):
        # Unparseable discovered values are tracked so operators know schema
        # discovery emitted something we couldn't handle.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-asia-northeast1"],
            region_qualifiers_auto_discovery=False,
            discovered_locations=["bad/value"],
            report=report,
            structured_report=mock_structured,
        )
        assert list(report.discovered_locations_unparseable) == ["bad/value"]

    def test_whitespace_only_discovered_location_is_ignored(self):
        # Match the normalizer's strip-then-check semantics: a whitespace-only
        # value is neither a usable qualifier nor a meaningful unparseable.
        report = BigQueryQueriesExtractorReport()
        _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=["  "],
            report=report,
            structured_report=MagicMock(),
        )
        assert list(report.discovered_locations_unparseable) == []

    def test_discovered_none_does_not_emit_auto_detect_skipped_info(self):
        # REGRESSION PROTECTION: BigQueryQueriesSource constructs the extractor
        # without discovered_locations. None must mean "discovery not attempted"
        # and suppress the auto-detect-skipped breadcrumb that would otherwise
        # fire on every run of the standalone source.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=None,
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.info.assert_not_called()

    def test_uncovered_info_fires_alongside_rejection(self):
        # REGRESSION PROTECTION: rejection failure and uncovered-info signal
        # distinct problems (typo vs unscanned region). Both must fire so the
        # operator sees both — suppressing one to "fix the typo first" hides
        # real customer data behind a separate concern.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-us", "bad/value"],
            region_qualifiers_auto_discovery=False,
            discovered_locations=["europe-west1"],
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.failure.assert_called_once()
        mock_structured.info.assert_called_once()
        assert "region-europe-west1" in mock_structured.info.call_args.kwargs["context"]

    def test_info_emitted_when_auto_detect_inert(self):
        # Schema discovery WAS attempted but yielded nothing usable — the
        # scenario where the original silent failure bites non-US/EU
        # customers, so the breadcrumb must fire. Distinct from the
        # None case (discovery not attempted) tested separately.
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=[],
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.info.assert_called_once()

    def test_no_info_when_pinned_with_no_discovery(self):
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-asia-northeast1"],
            region_qualifiers_auto_discovery=False,
            discovered_locations=None,
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.info.assert_not_called()

    def test_no_info_when_auto_detect_added_regions(self):
        report = BigQueryQueriesExtractorReport()
        mock_structured = MagicMock()
        _resolve_region_qualifiers(
            configured=["region-us", "region-eu"],
            region_qualifiers_auto_discovery=True,
            discovered_locations=["europe-west1"],
            report=report,
            structured_report=mock_structured,
        )
        mock_structured.info.assert_not_called()


class TestFetchQueryLogPerRegionIsolation:
    """Tests that per-region exceptions don't cross-contaminate other regions.

    These tests bypass __init__ via __new__ + manual attribute injection so
    the generator method can be exercised without standing up the full
    extractor (aggregator, schema_api, etc.). The bypass means a refactor
    that introduces a new __init__ invariant `fetch_query_log` relies on
    would pass these tests but fail in production — verify integration
    coverage if those invariants ever land.
    """

    def test_one_region_throws_others_still_scanned(self):
        from unittest.mock import patch

        from datahub.ingestion.source.bigquery_v2.queries_extractor import (
            BigQueryQueriesExtractor,
            BigQueryQueriesExtractorConfig,
        )

        config = MagicMock(spec=BigQueryQueriesExtractorConfig)
        mock_structured = MagicMock()

        def fake_fetch_region(_project, region):
            if region == "region-eu":
                raise RuntimeError("permission denied on region-eu")
            if region == "region-us":
                yield MagicMock()
                yield MagicMock()

        with (
            patch.object(
                BigQueryQueriesExtractor, "__init__", lambda self, **kwargs: None
            ),
            patch.object(
                BigQueryQueriesExtractor,
                "fetch_region_query_log",
                side_effect=fake_fetch_region,
            ),
        ):
            extractor = BigQueryQueriesExtractor.__new__(BigQueryQueriesExtractor)
            extractor.config = config
            extractor.effective_region_qualifiers = ["region-us", "region-eu"]
            extractor.report = BigQueryQueriesExtractorReport()
            extractor.structured_report = mock_structured

            mock_project = MagicMock()
            mock_project.id = "test-project"

            results = list(extractor.fetch_query_log(mock_project))

            assert len(results) == 2
            mock_structured.failure.assert_called_once()
            ctx = mock_structured.failure.call_args.kwargs["context"]
            assert "test-project" in ctx
            assert "region-eu" in ctx
            mock_structured.warning.assert_not_called()
            assert extractor.report.num_queries_by_region["region-us"] == 2
            assert extractor.report.num_queries_by_region["region-eu"] == 0

    def test_single_region_throws_does_not_fire_empty_warning(self):
        # Pins the `errored_regions` exclusion contract: if a refactor forgets
        # to record the throw in errored_regions, this scenario looks like
        # "one configured region, zero rows" and would mis-fire the warning.
        from unittest.mock import patch

        from datahub.ingestion.source.bigquery_v2.queries_extractor import (
            BigQueryQueriesExtractor,
            BigQueryQueriesExtractorConfig,
        )

        config = MagicMock(spec=BigQueryQueriesExtractorConfig)
        mock_structured = MagicMock()

        def fake_fetch_region(_project, _region):
            raise RuntimeError("transient BQ error")
            yield  # unreachable; makes this a generator

        with (
            patch.object(
                BigQueryQueriesExtractor, "__init__", lambda self, **kwargs: None
            ),
            patch.object(
                BigQueryQueriesExtractor,
                "fetch_region_query_log",
                side_effect=fake_fetch_region,
            ),
        ):
            extractor = BigQueryQueriesExtractor.__new__(BigQueryQueriesExtractor)
            extractor.config = config
            extractor.effective_region_qualifiers = ["region-us"]
            extractor.report = BigQueryQueriesExtractorReport()
            extractor.structured_report = mock_structured

            mock_project = MagicMock()
            mock_project.id = "test-project"

            list(extractor.fetch_query_log(mock_project))

            mock_structured.failure.assert_called_once()
            mock_structured.warning.assert_not_called()


class TestAllScannedRegionsEmpty:
    """Tests for _all_scanned_regions_empty."""

    def test_all_zero_no_errors_warns(self):
        assert (
            _all_scanned_regions_empty(
                rows_per_region={"region-us": 0, "region-eu": 0},
                errored_regions=set(),
            )
            is True
        )

    def test_any_rows_does_not_warn(self):
        assert (
            _all_scanned_regions_empty(
                rows_per_region={"region-us": 0, "region-eu": 7},
                errored_regions=set(),
            )
            is False
        )

    def test_all_errored_does_not_warn(self):
        # Real failure is already captured as report.failures; firing the
        # "set region_qualifiers" warning here would mislead the user.
        assert (
            _all_scanned_regions_empty(
                rows_per_region={"region-us": 0, "region-eu": 0},
                errored_regions={"region-us", "region-eu"},
            )
            is False
        )

    def test_partial_errors_still_warns_when_remaining_empty(self):
        # region-us errored, region-eu completed with zero rows — the empty
        # region-eu is still real evidence that the region set may be wrong.
        assert (
            _all_scanned_regions_empty(
                rows_per_region={"region-us": 0, "region-eu": 0},
                errored_regions={"region-us"},
            )
            is True
        )

    def test_partial_errors_does_not_warn_when_remaining_has_rows(self):
        assert (
            _all_scanned_regions_empty(
                rows_per_region={"region-us": 0, "region-eu": 5},
                errored_regions={"region-us"},
            )
            is False
        )


class TestBigQueryConfigValidator:
    """Tests for BigQuery config validation."""

    def test_pushdown_config_requires_queries_v2(self):
        """Test that pushdown config raises error when use_queries_v2 is False."""
        import pytest

        from datahub.ingestion.source.bigquery_v2.bigquery_config import (
            BigQueryV2Config,
        )

        with pytest.raises(ValueError) as exc_info:
            BigQueryV2Config(
                use_queries_v2=False,
                pushdown_deny_usernames=["bot_%"],
            )

        assert "use_queries_v2=True" in str(exc_info.value)

    def test_pushdown_config_works_with_queries_v2_enabled(self):
        """Test that pushdown config works when use_queries_v2 is True (default)."""
        from datahub.ingestion.source.bigquery_v2.bigquery_config import (
            BigQueryV2Config,
        )

        # Should not raise - use_queries_v2 defaults to True
        config = BigQueryV2Config(
            pushdown_deny_usernames=["bot_%"],
            pushdown_allow_usernames=["analyst_%"],
        )
        assert config.pushdown_deny_usernames == ["bot_%"]
        assert config.pushdown_allow_usernames == ["analyst_%"]

    def test_empty_pushdown_config_is_valid(self):
        """Test that empty pushdown config is valid."""
        from datahub.ingestion.source.bigquery_v2.bigquery_config import (
            BigQueryV2Config,
        )

        # Should not raise
        config = BigQueryV2Config(
            pushdown_deny_usernames=[],
            pushdown_allow_usernames=[],
        )
        assert config.pushdown_deny_usernames == []
        assert config.pushdown_allow_usernames == []

    def test_pushdown_patterns_strips_whitespace(self):
        """Test that whitespace is stripped from pushdown patterns."""
        from datahub.ingestion.source.bigquery_v2.bigquery_config import (
            BigQueryV2Config,
        )

        config = BigQueryV2Config(
            pushdown_deny_usernames=["  bot_%  ", " service_%"],
            pushdown_allow_usernames=["analyst_%  "],
        )
        # Whitespace should be stripped
        assert config.pushdown_deny_usernames == ["bot_%", "service_%"]
        assert config.pushdown_allow_usernames == ["analyst_%"]

    def test_pushdown_rejects_empty_string_pattern(self):
        """Test that empty string patterns are rejected."""
        import pytest

        from datahub.ingestion.source.bigquery_v2.bigquery_config import (
            BigQueryV2Config,
        )

        with pytest.raises(ValueError) as exc_info:
            BigQueryV2Config(
                pushdown_deny_usernames=["bot_%", ""],
            )
        assert "Empty pattern" in str(exc_info.value)

    def test_pushdown_rejects_whitespace_only_pattern(self):
        """Test that whitespace-only patterns are rejected."""
        import pytest

        from datahub.ingestion.source.bigquery_v2.bigquery_config import (
            BigQueryV2Config,
        )

        with pytest.raises(ValueError) as exc_info:
            BigQueryV2Config(
                pushdown_allow_usernames=["analyst_%", "   "],
            )
        assert "Empty pattern" in str(exc_info.value)

    def test_region_qualifiers_auto_discovery_defaults_to_false(self):
        # REGRESSION PROTECTION: default must stay False to avoid unexpected
        # BigQuery query cost increases for users who haven't opted in.
        from datahub.ingestion.source.bigquery_v2.bigquery_config import (
            BigQueryV2Config,
        )
        from datahub.ingestion.source.bigquery_v2.queries_extractor import (
            BigQueryQueriesExtractorConfig,
        )

        assert BigQueryV2Config().region_qualifiers_auto_discovery is False
        assert (
            BigQueryQueriesExtractorConfig().region_qualifiers_auto_discovery is False
        )


class TestQueriesExtractorUsageConfigWiring:
    """Tests for usage.format_sql_queries / include_top_n_queries / queries_character_limit
    being forwarded from BigQueryQueriesExtractorConfig into the SqlParsingAggregator."""

    def _build_extractor(self, config):
        filters = BigQueryFilter(BigQueryFilterConfig(), MagicMock())
        identifiers = BigQueryIdentifierBuilder(BigQueryIdentifierConfig(), MagicMock())
        return BigQueryQueriesExtractor(
            connection=MagicMock(),
            schema_api=MagicMock(),
            config=config,
            structured_report=MagicMock(),
            filters=filters,
            identifiers=identifiers,
        )

    def test_top_n_queries_too_big_for_character_limit_rejected_at_parse_time(self):
        # The standalone bigquery-queries source uses BigQueryQueriesExtractorConfig
        # directly (not via BigQueryUsageConfig, which already validates this combo),
        # so this class needs its own copy of the check - otherwise an inconsistent
        # combo only blows up later inside BaseUsageConfig(...) mid-ingestion.
        with pytest.raises(ValidationError) as excinfo:
            BigQueryQueriesExtractorConfig(top_n_queries=2, queries_character_limit=20)
        assert "top_n_queries is set to 2 but it can be maximum 1" in str(excinfo.value)

    @pytest.mark.parametrize("value", [True, False])
    def test_format_sql_queries_forwarded_to_aggregator(self, value):
        # format_sql_queries is dual-target: it drives both the aggregator's own
        # format_queries kwarg and usage_config.format_sql_queries.
        with patch(
            "datahub.ingestion.source.bigquery_v2.queries_extractor.SqlParsingAggregator"
        ) as mock_aggregator_cls:
            self._build_extractor(
                BigQueryQueriesExtractorConfig(format_sql_queries=value)
            )
            _, kwargs = mock_aggregator_cls.call_args
            assert kwargs["format_queries"] is value
            assert kwargs["usage_config"].format_sql_queries is value

    @pytest.mark.parametrize(
        "field,value",
        [("include_top_n_queries", False), ("queries_character_limit", 1000)],
    )
    def test_usage_config_field_forwarded_to_aggregator(self, field, value):
        with patch(
            "datahub.ingestion.source.bigquery_v2.queries_extractor.SqlParsingAggregator"
        ) as mock_aggregator_cls:
            self._build_extractor(BigQueryQueriesExtractorConfig(**{field: value}))
            _, kwargs = mock_aggregator_cls.call_args
            assert getattr(kwargs["usage_config"], field) == value


_SOURCE = "my-project.my_dataset.source_table"
_DESTINATION = "my-project.my_dataset.derived_table"
_TEMP_FUNCTION = "CREATE TEMP FUNCTION add_one(x INT64) AS (x + 1);\n"
_MAIN_SELECT = f"SELECT add_one(a) AS a FROM `{_SOURCE}`"


def _job(
    query: str,
    statement_type: str = "SELECT",
    table_id: str = "derived_table",
    dataset_id: str = "my_dataset",
) -> BigQueryJob:
    return {
        "job_id": "job-1",
        "project_id": "my-project",
        "creation_time": datetime(2026, 9, 1, tzinfo=timezone.utc),
        "user_email": "etl@example.com",
        "query": query,
        "session_id": None,
        "query_hash": None,
        "statement_type": statement_type,
        "destination_table": {
            "project_id": "my-project",
            "dataset_id": dataset_id,
            "table_id": table_id,
        },
        "referenced_tables": [],
    }


def _wrapped(query: str) -> str:
    return f"""CREATE TABLE `{_DESTINATION}` AS
                (
                    {query}
                )"""


def _table_lineage(row: BigQueryJob) -> Tuple[Set[str], Set[str]]:
    result = create_lineage_sql_parsed_result(
        _extract_query_text(row),
        default_db="my-project",
        platform="bigquery",
        platform_instance=None,
        env="PROD",
        schema_aware=False,
    )
    assert result.debug_info.table_error is None
    return set(result.in_tables), set(result.out_tables)


_EXPECTED_LINEAGE = (
    {make_dataset_urn("bigquery", _SOURCE)},
    {make_dataset_urn("bigquery", _DESTINATION)},
)


class TestExtractQueryText:
    """Job text rewriting before parsing: temp-function preambles and trailing semicolons."""

    @pytest.mark.parametrize("ending", [";", ";;"], ids=["single", "double"])
    def test_select_with_destination_trailing_semicolons(self, ending):
        assert _table_lineage(_job(_MAIN_SELECT + ending)) == _EXPECTED_LINEAGE

    def test_select_with_destination_semicolon_then_comment(self):
        row = _job(_MAIN_SELECT + "; -- note\n")
        assert _extract_query_text(row) == _wrapped(_MAIN_SELECT + " -- note\n")
        assert _table_lineage(row) == _EXPECTED_LINEAGE

    @pytest.mark.parametrize("ending", ["", ";"], ids=["plain", "trailing-semicolon"])
    def test_select_with_destination_temp_function_preamble(self, ending):
        row = _job(_TEMP_FUNCTION + _MAIN_SELECT + ending)
        assert _table_lineage(row) == _EXPECTED_LINEAGE

    def test_temp_function_preamble_with_offset_not_split(self):
        main = (
            f"SELECT e.x FROM `{_SOURCE}` AS t CROSS JOIN UNNEST(t.events) AS e\n"
            "  WITH OFFSET AS o"
        )
        row = _job(_TEMP_FUNCTION + main)
        assert _extract_query_text(row) == _wrapped("\n" + main)
        assert _table_lineage(row) == _EXPECTED_LINEAGE

    def test_js_temp_function_body_semicolon(self):
        js_function = (
            "CREATE TEMP FUNCTION add_suffix(x STRING)\n"
            "RETURNS STRING\n"
            "LANGUAGE js\n"
            'AS r"""\n'
            '  return x + ";";\n'
            '""";\n'
        )
        query = js_function + f"SELECT add_suffix(a) AS a FROM `{_SOURCE}`"
        assert _table_lineage(_job(query)) == _EXPECTED_LINEAGE

    @pytest.mark.parametrize(
        "statement_type,main_statement",
        [
            (
                "INSERT",
                f"INSERT INTO `{_DESTINATION}` SELECT add_one(a) AS a FROM `{_SOURCE}`",
            ),
            (
                "MERGE",
                f"MERGE `{_DESTINATION}` AS t USING (SELECT add_one(a) AS a FROM `{_SOURCE}`) AS s "
                "ON t.a = s.a WHEN NOT MATCHED THEN INSERT (a) VALUES (s.a)",
            ),
            (
                "CREATE_TABLE_AS_SELECT",
                f"CREATE OR REPLACE TABLE `{_DESTINATION}` AS SELECT add_one(a) AS a FROM `{_SOURCE}`",
            ),
        ],
        ids=["insert", "merge", "ctas"],
    )
    def test_dml_temp_function_preamble(self, statement_type, main_statement):
        row = _job(_TEMP_FUNCTION + main_statement, statement_type=statement_type)
        assert _table_lineage(row) == _EXPECTED_LINEAGE

    def test_lowercase_preamble_on_unwrapped_job(self):
        query = (
            "create temp aggregate function total(x INT64) as (sum(x));\n"
            f"insert into `{_DESTINATION}` select total(a) as a from `{_SOURCE}`"
        )
        assert _table_lineage(_job(query, "INSERT")) == _EXPECTED_LINEAGE

    @pytest.mark.parametrize(
        "preamble",
        [
            "CREATE OR REPLACE TEMP FUNCTION add_one(x INT64) AS (x + 1);\n",
            "CREATE TEMPORARY FUNCTION add_one(x INT64) AS (x + 1);\n",
            "CREATE TEMP AGGREGATE FUNCTION total(x INT64) RETURNS INT64 AS (SUM(x));\n",
            "CREATE OR REPLACE TEMP AGGREGATE FUNCTION total(x INT64) AS (SUM(x));\n",
        ],
        ids=["or-replace", "temporary", "aggregate", "or-replace-aggregate"],
    )
    def test_temp_function_variants(self, preamble):
        assert _table_lineage(_job(preamble + _MAIN_SELECT)) == _EXPECTED_LINEAGE

    @pytest.mark.parametrize(
        "row,expected",
        [
            (_job(_MAIN_SELECT), _wrapped(_MAIN_SELECT)),
            (
                _job(f"-- note\nSELECT 'a;b' AS x FROM `{_SOURCE}`"),
                _wrapped(f"-- note\nSELECT 'a;b' AS x FROM `{_SOURCE}`"),
            ),
            (
                _job(
                    f"INSERT INTO `{_DESTINATION}` SELECT a FROM `{_SOURCE}`", "INSERT"
                ),
                f"INSERT INTO `{_DESTINATION}` SELECT a FROM `{_SOURCE}`",
            ),
        ],
        ids=["select", "semicolon-in-string", "insert"],
    )
    def test_plain_query_text_unchanged(self, row, expected):
        assert _extract_query_text(row) == expected

    def test_only_temp_functions_unchanged(self):
        query = _TEMP_FUNCTION + "CREATE TEMP FUNCTION two() AS (2);"
        assert _extract_query_text(_job(query)) == _wrapped(query)

    def test_tokenizer_error_falls_back(self):
        query = f"SELECT 'unterminated FROM `{_SOURCE}`;"
        assert _extract_query_text(_job(query)) == _wrapped(query)

    def test_anon_destination_preamble_not_wrapped(self):
        row = _job(_TEMP_FUNCTION + _MAIN_SELECT, table_id="anon1a2b3c")
        assert _extract_query_text(row) == "\n" + _MAIN_SELECT

    @pytest.mark.parametrize(
        "row",
        [
            _job(f"SELECT a FROM `{_SOURCE}`;\n-- run by analyst\n", table_id="anon1"),
            _job(
                f"INSERT INTO `{_DESTINATION}` SELECT a FROM `{_SOURCE}`; -- nightly",
                "INSERT",
            ),
        ],
        ids=["anonymous-select", "insert"],
    )
    def test_unwrapped_single_statement_unchanged(self, row):
        assert _extract_query_text(row) == row["query"]

    def test_preamble_removal_keeps_other_text(self):
        query = (
            "-- header\n"
            + _TEMP_FUNCTION
            + "-- between\n"
            + "CREATE TEMP FUNCTION two() AS (2); -- after two\n"
            + _MAIN_SELECT
            + "\n-- footer"
        )
        assert _extract_query_text(_job(query, table_id="anon1")) == (
            "-- header\n\n-- between\n -- after two\n" + _MAIN_SELECT + "\n-- footer"
        )

    def test_several_statements_unchanged(self):
        query = (
            _TEMP_FUNCTION + f"DELETE FROM `{_DESTINATION}` WHERE TRUE;\n"
            f"INSERT INTO `{_DESTINATION}` SELECT a FROM `{_SOURCE}`;"
        )
        assert _extract_query_text(_job(query, "INSERT")) == query

    @pytest.mark.parametrize(
        "query",
        [
            f"CREATE TEMP TABLE function AS SELECT a FROM `{_SOURCE}`;\n"
            "SELECT a FROM function",
            "CREATE FUNCTION my_dataset.add_one(x INT64) AS (x + 1);\n"
            f"SELECT a FROM `{_SOURCE}`",
        ],
        ids=["temp-table-named-function", "persistent-function"],
    )
    def test_non_temp_function_statement_not_stripped(self, query):
        assert _extract_query_text(_job(query, table_id="anon1")) == query

    @pytest.mark.parametrize(
        "query,origin",
        [
            (
                _TEMP_FUNCTION + f"SELECT a FROM `{_SOURCE}`;\n"
                '-- {"user":"@analyst","email":"analyst@example.com",'
                '"url":"https://modeanalytics.com/example/reports/1/runs/2"}',
                "urn:li:dataPlatform:mode",
            ),
            (
                '-- Hex query metadata: {"project_id": "p1"}\n'
                + _TEMP_FUNCTION
                + _MAIN_SELECT,
                "urn:li:dataPlatform:hex",
            ),
        ],
        ids=["mode-preamble", "hex-preamble"],
    )
    def test_bi_attribution_kept(self, query, origin):
        entry = PreparsedQuery(
            query_id=None,
            query_text=_extract_query_text(_job(query, table_id="anon1")),
            upstreams=[],
        )
        assert ToolMetaExtractor(ToolMetaExtractorReport()).extract_bi_metadata(entry)
        assert entry.origin is not None and entry.origin.urn() == origin


_ETL_SQL = """-- generated
CREATE TEMP FUNCTION pairs_to_json(input ARRAY<STRUCT<key STRING, value STRING>>)
RETURNS JSON AS (
  (SELECT JSON_OBJECT(ARRAY_AGG(key), ARRAY_AGG(value)) FROM UNNEST(input))
);

CREATE TEMP FUNCTION clean_json(payload JSON)
RETURNS JSON AS (
  JSON_STRIP_NULLS(payload, remove_empty => TRUE)
);

WITH base AS (
  SELECT
    *,
    meta.user_id AS user_id,
  FROM
    `my-project.{app}.events`
  WHERE
    DATE(event_timestamp) = @run_date
)
--
SELECT
  base.* EXCEPT (events),
  event.category AS event_category,
  pairs_to_json(event.attributes) AS event_attributes,
  (event_offset + 1) AS event_number,
FROM
  base
CROSS JOIN
  UNNEST(events) AS event
  WITH OFFSET AS event_offset
"""


class TestExtractQueryTextEndToEnd:
    """ETL-generated jobs with temp-function preambles produce lineage through the aggregator."""

    def _etl_job(self, app: str) -> BigQueryJob:
        return _job(
            _ETL_SQL.format(app=app),
            table_id="event_log$20260915",
            dataset_id=f"{app}_reports",
        )

    def test_etl_job_with_temp_functions_lineage(self, tmp_path):
        rows = [self._etl_job("app_a"), self._etl_job("app_b")]
        extractor = BigQueryQueriesExtractor(
            connection=MagicMock(),
            schema_api=MagicMock(),
            config=BigQueryQueriesExtractorConfig(local_temp_path=tmp_path),
            structured_report=MagicMock(),
            filters=BigQueryFilter(BigQueryFilterConfig(), MagicMock()),
            identifiers=BigQueryIdentifierBuilder(
                BigQueryIdentifierConfig(), MagicMock()
            ),
        )

        def fake_fetch(project: BigqueryProject) -> Iterator[ObservedQuery]:
            for row in rows:
                yield extractor._parse_audit_log_row(row)

        lineage: Dict[str, Set[str]] = {}
        try:
            with (
                patch(
                    "datahub.ingestion.source.bigquery_v2.queries_extractor.get_projects",
                    return_value=[BigqueryProject(id="my-project", name="my-project")],
                ),
                patch.object(extractor, "fetch_query_log", side_effect=fake_fetch),
            ):
                for wu in extractor.get_workunits_internal():
                    aspect = wu.get_aspect_of_type(UpstreamLineageClass)
                    if aspect:
                        lineage[wu.get_urn()] = {u.dataset for u in aspect.upstreams}
        finally:
            extractor.close()

        for app in ("app_a", "app_b"):
            downstream = make_dataset_urn(
                "bigquery", f"my-project.{app}_reports.event_log"
            )
            assert lineage[downstream] == {
                make_dataset_urn("bigquery", f"my-project.{app}.events")
            }


class TestJobLabelsAsQueryProperties:
    def _build_extractor(self, enabled: bool) -> BigQueryQueriesExtractor:
        extractor = BigQueryQueriesExtractor.__new__(BigQueryQueriesExtractor)
        extractor.config = BigQueryQueriesExtractorConfig(
            capture_job_labels_as_query_properties=enabled
        )
        extractor.identifiers = BigQueryIdentifierBuilder(
            BigQueryIdentifierConfig(), MagicMock()
        )
        return extractor

    def _row(self, labels: List[BigQueryJobLabel]) -> BigQueryJob:
        return BigQueryJob(
            job_id="job_1",
            project_id="my-project",
            creation_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            user_email="user@example.com",
            query="insert into `my_dataset`.`b` select * from `my_dataset`.`a`",
            session_id=None,
            query_hash=None,
            statement_type="INSERT",
            destination_table=None,
            referenced_tables=[],
            labels=labels,
        )

    @pytest.mark.parametrize("enabled", [True, False])
    def test_labels_column_selected_only_when_enabled(self, enabled: bool) -> None:
        query = _build_enriched_query_log_query(
            project_id="test-project",
            region="region-us",
            start_time=datetime(2024, 1, 1, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 2, tzinfo=timezone.utc),
            include_labels=enabled,
        )
        assert bool(re.search(r"referenced_tables,\s+labels\s+FROM", query)) is enabled

    def test_disabled_by_default(self) -> None:
        assert (
            BigQueryQueriesExtractorConfig().capture_job_labels_as_query_properties
            is False
        )

    def test_labels_become_custom_properties(self) -> None:
        row = self._row(
            [
                {"key": "airflow-dag", "value": "my_dag"},
                {"key": "airflow-task", "value": "my_task"},
            ]
        )
        entry = self._build_extractor(enabled=True)._parse_audit_log_row(row)
        assert entry.custom_properties == {
            "airflow-dag": "my_dag",
            "airflow-task": "my_task",
        }

    def test_no_labels_gives_none(self) -> None:
        entry = self._build_extractor(enabled=True)._parse_audit_log_row(self._row([]))
        assert entry.custom_properties is None

    def test_labels_ignored_when_disabled(self) -> None:
        row = self._row([{"key": "airflow-dag", "value": "my_dag"}])
        entry = self._build_extractor(enabled=False)._parse_audit_log_row(row)
        assert entry.custom_properties is None

    @pytest.mark.parametrize(
        "observations,expected_labels,expected_ts",
        [
            pytest.param(
                [(1, {"airflow-task": "task_1"}), (2, {"airflow-task": "task_2"})],
                {"airflow-task": "task_2"},
                2,
                id="newer_labels_replace",
            ),
            pytest.param(
                [(1, {"airflow-task": "task_1"}), (2, None)],
                None,
                2,
                id="newer_unlabeled_clears",
            ),
            # Projects and regions are fetched one after another, so an older job can
            # be read after a newer one.
            pytest.param(
                [(2, {"airflow-task": "task_2"}), (1, {"airflow-task": "task_1"})],
                {"airflow-task": "task_2"},
                2,
                id="older_job_read_later_ignored",
            ),
        ],
    )
    def test_deduplicate_keeps_newest_labels_in_bucket(
        self,
        observations: List[Tuple[int, Optional[Dict[str, str]]]],
        expected_labels: Optional[Dict[str, str]],
        expected_ts: int,
    ) -> None:
        extractor = self._build_extractor(enabled=True)
        queries: FileBackedList[ObservedQuery] = FileBackedList()
        for hour, labels in observations:
            queries.append(
                ObservedQuery(
                    query="select * from `my_dataset`.`a`",
                    timestamp=datetime(2024, 1, 1, hour, tzinfo=timezone.utc),
                    custom_properties=labels,
                    extra_info={"job_id": f"job_{hour}"},
                )
            )

        deduped = extractor.deduplicate_queries(queries)

        [buckets] = deduped.values()
        [query] = buckets.values()
        assert query.usage_multiplier == len(observations)
        assert query.custom_properties == expected_labels
        assert query.timestamp == datetime(2024, 1, 1, expected_ts, tzinfo=timezone.utc)
        assert query.extra_info == {"job_id": f"job_{expected_ts}"}


class TestSkipProjectsWithoutBigQuery:
    def _run(
        self,
        tmp_path: Path,
        skip_project_ids: Optional[Set[str]],
        failing: Tuple[str, ...] = (),
        bigquery_off: Tuple[str, ...] = (),
        project_ids: Optional[List[str]] = None,
        error_project: Optional[str] = None,
    ) -> Tuple[List[str], MagicMock]:
        report = MagicMock()
        extractor = BigQueryQueriesExtractor(
            connection=MagicMock(),
            schema_api=MagicMock(),
            config=BigQueryQueriesExtractorConfig(
                local_temp_path=tmp_path, region_qualifiers=["region-us", "region-eu"]
            ),
            structured_report=report,
            filters=BigQueryFilter(
                BigQueryFilterConfig(project_ids=project_ids or []), MagicMock()
            ),
            identifiers=BigQueryIdentifierBuilder(
                BigQueryIdentifierConfig(), MagicMock()
            ),
            skip_project_ids=skip_project_ids,
        )
        asked: List[str] = []

        def fake_region_query_log(
            project: BigqueryProject, region: str
        ) -> Iterator[ObservedQuery]:
            asked.append(project.id)
            if project.id in failing:
                raise RuntimeError("query log unavailable")
            if project.id in bigquery_off:
                named = error_project or project.id
                raise BadRequest(
                    f"The project {named} has not enabled BigQuery.; reason: invalid"
                )
            return iter(())

        try:
            with (
                patch(
                    "datahub.ingestion.source.bigquery_v2.queries_extractor.get_projects",
                    return_value=[
                        BigqueryProject(id="ok-proj", name="ok-proj"),
                        BigqueryProject(id="off-proj", name="off-proj"),
                    ],
                ),
                patch.object(
                    extractor,
                    "fetch_region_query_log",
                    side_effect=fake_region_query_log,
                ),
            ):
                list(extractor.get_workunits_internal())
        finally:
            extractor.close()
        return asked, report

    def _failed_projects(self, report: MagicMock) -> Set[str]:
        return {
            c.kwargs["context"].split()[0]
            for c in report.failure.call_args_list
            if c.kwargs.get("title") == "BigQuery query log fetch failed"
        }

    def test_query_log_not_enabled_is_one_warning(self, tmp_path):
        asked, report = self._run(
            tmp_path, skip_project_ids=None, bigquery_off=("off-proj",)
        )

        assert self._failed_projects(report) == set()
        assert asked.count("off-proj") == 1
        assert [
            c.kwargs["title"]
            for c in report.warning.call_args_list
            if "off-proj" in c.kwargs.get("context", "")
        ] == ["BigQuery API not enabled for project"]

    def test_query_log_not_enabled_named_project_stays_a_failure(self, tmp_path):
        _, report = self._run(
            tmp_path,
            skip_project_ids=None,
            bigquery_off=("off-proj",),
            project_ids=["ok-proj", "off-proj"],
        )

        assert self._failed_projects(report) == {"project=off-proj"}

    def test_query_log_not_enabled_for_another_project_stays_a_failure(self, tmp_path):
        _, report = self._run(
            tmp_path,
            skip_project_ids=None,
            bigquery_off=("off-proj",),
            error_project="billing-proj",
        )

        assert self._failed_projects(report) == {"project=off-proj"}

    def test_other_project_query_log_error_still_fails(self, tmp_path):
        _, report = self._run(
            tmp_path, skip_project_ids={"off-proj"}, failing=("ok-proj",)
        )

        assert self._failed_projects(report) == {"project=ok-proj"}


class TestTableClassification:
    """is_temp_table / is_allowed_table decide which parsed references the
    aggregator keeps, using the set of tables discovered during schema extraction."""

    def _extractor(
        self, discovered: Optional[Set[str]] = None
    ) -> BigQueryQueriesExtractor:
        report = BigQueryV2Report()
        return BigQueryQueriesExtractor(
            connection=MagicMock(),
            schema_api=create_autospec(BigQuerySchemaApi, instance=True),
            config=BigQueryQueriesExtractorConfig(temp_table_dataset_prefix="_"),
            structured_report=report,
            filters=BigQueryFilter(
                BigQueryFilterConfig(dataset_pattern={"deny": [".*denied.*"]}),
                report,
            ),
            identifiers=BigQueryIdentifierBuilder(BigQueryIdentifierConfig(), report),
            discovered_tables=discovered,
        )

    def test_temp_dataset_prefix_marks_table_as_temporary(self) -> None:
        extractor = self._extractor()
        assert extractor.is_temp_table("my-project._scratch.t")
        assert not extractor.is_temp_table("my-project.sales.t")

    def test_undiscovered_but_allowed_table_is_inferred_temporary(self) -> None:
        extractor = self._extractor(
            discovered={"projects/my-project/datasets/sales/tables/known"}
        )

        assert extractor.is_temp_table("my-project.sales.unknown")
        assert "my-project.sales.unknown" in extractor.report.inferred_temp_tables
        assert not extractor.is_temp_table("my-project.sales.known")
        # Denied by pattern: not an inferred temp table, just filtered.
        assert not extractor.is_temp_table("my-project.denied.unknown")

    def test_allowed_table_requires_discovery_and_pattern_match(self) -> None:
        extractor = self._extractor(
            discovered={"projects/my-project/datasets/sales/tables/known"}
        )

        assert extractor.is_allowed_table("my-project.sales.known")
        assert not extractor.is_allowed_table("my-project.sales.unknown")
        assert not extractor.is_allowed_table("my-project.denied.known")

    def test_unparseable_names_are_neither_temporary_nor_allowed(self) -> None:
        extractor = self._extractor()
        assert not extractor.is_temp_table("not-a-table-name")
        assert not extractor.is_allowed_table("not-a-table-name")


def test_unparseable_query_log_rows_are_reported_and_skipped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One malformed JOBS row must not lose the rest of the region's query log."""
    report = BigQueryV2Report()
    connection = MagicMock()
    extractor = BigQueryQueriesExtractor(
        connection=connection,
        schema_api=create_autospec(BigQuerySchemaApi, instance=True),
        config=BigQueryQueriesExtractorConfig(),
        structured_report=report,
        filters=BigQueryFilter(BigQueryFilterConfig(), report),
        identifiers=BigQueryIdentifierBuilder(BigQueryIdentifierConfig(), report),
    )
    good = _job("select * from `my_dataset`.`a`")
    bad = _job("select 'secret_literal' from `my_dataset`.`a`")
    bad["job_id"] = "job-bad"
    bad["user_email"] = "jane.doe@example.com"
    bad["creation_time"] = None  # type: ignore[typeddict-item]
    connection.query.return_value = [good, bad, good]
    extractor.start_time, extractor.end_time = extractor._get_time_window()

    with caplog.at_level(logging.DEBUG):
        entries = list(
            extractor.fetch_region_query_log(
                BigqueryProject(id="my-project", name="my-project"), "region-us"
            )
        )

    assert [entry.source_query_id for entry in entries] == ["job-1", "job-1"]
    assert not report.failures
    warnings = [
        w for w in report.warnings if w.message == "Error parsing query log row"
    ]
    assert len(warnings) == 1
    # The report names the exception type only; its text goes to DEBUG.
    assert " ".join(warnings[0].context) == (
        "job job-bad in project my-project: AttributeError"
    )
    debug = [
        r.exc_info
        for r in caplog.records
        if r.levelno == logging.DEBUG
        and r.exc_info
        and r.getMessage() == "Error parsing query log row"
    ]
    assert debug and debug[0]
    exc_text = str(debug[0][1])
    above_debug = [r for r in caplog.records if r.levelno > logging.DEBUG]
    assert not any(r.exc_info for r in above_debug)
    assert not any(exc_text in r.getMessage() for r in above_debug)
    dumped = str(report.as_obj())
    assert "jane.doe@example.com" not in dumped
    assert "secret_literal" not in dumped


def test_stale_cached_audit_log_fails_with_actionable_error(tmp_path: Path) -> None:
    audit_log_file = tmp_path / "audit_log.sqlite"
    # A protocol-0 pickle naming a module that no longer exists, as a cache
    # written by an older DataHub would.
    with ConnectionWrapper(audit_log_file) as conn:
        FileBackedList[bytes](conn, serializer=lambda row: row).append(
            b"cdatahub_removed_module\nGoneClass\n."
        )
    extractor = BigQueryQueriesExtractor(
        connection=MagicMock(),
        schema_api=MagicMock(),
        config=BigQueryQueriesExtractorConfig(local_temp_path=tmp_path),
        structured_report=MagicMock(),
        filters=BigQueryFilter(BigQueryFilterConfig(), MagicMock()),
        identifiers=BigQueryIdentifierBuilder(BigQueryIdentifierConfig(), MagicMock()),
    )
    try:
        with pytest.raises(ConfigurationError) as excinfo:
            list(extractor.get_workunits_internal())
    finally:
        extractor.close()

    message = str(excinfo.value)
    assert str(audit_log_file) in message
    assert "local_temp_path" in message
    assert isinstance(excinfo.value.__cause__, DeserializationError)
    assert isinstance(excinfo.value.__cause__.__cause__, ModuleNotFoundError)
    assert audit_log_file.exists()
