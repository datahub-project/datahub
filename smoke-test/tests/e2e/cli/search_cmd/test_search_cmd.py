"""
Smoke tests for `datahub search` CLI command.

These tests run the CLI end-to-end against a live DataHub instance and prove
that filters, output formats, pagination, and error handling work correctly —
things unit tests can't verify because they mock the graph client.

Test data (search_test_data.json) contains:
  - 2 datasets on snowflake (orders, customers)
  - 1 dataset on bigquery (revenue)
  - 1 chart on looker (revenue_chart)
  - 1 dashboard on looker (sales_dashboard)

All URNs and searchable name/title/description fields use a run-unique
``search_smoke_test-<suffix>`` namespace (see ``materialize_with_unique_name``)
so parallel xdist modules cannot collide and free-text ``ns`` queries match
on both OSS and Acryl search configs.
CorpUser filter tests rely on built-in DataHub system users (always present).

Filter and pagination checks compare only this run's fixture URNs, never totals
of separate global ``*`` searches: other xdist workers create and delete
entities on the same GMS while this module runs, so two searches a second apart
can see different data.
"""

import json
import logging
import time
from dataclasses import dataclass

import pytest

from tests.e2e.utils import (
    delete_urns_from_file,
    get_sleep_info,
    ingest_file_via_rest,
    materialize_with_unique_name,
    run_datahub_cmd,
    wait_for_writes_to_sync,
    with_test_retry,
)
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.INGESTION, Domain.CATALOG)

_TEST_DATA = "tests/e2e/cli/search_cmd/search_test_data.json"


@dataclass(frozen=True)
class SearchTestData:
    """Immutable URNs for one search_cmd module run (unique namespace)."""

    ns: str
    snowflake_dataset_urns: tuple[str, ...]
    bigquery_dataset_urns: tuple[str, ...]
    chart_urns: tuple[str, ...]
    dashboard_urns: tuple[str, ...]

    @property
    def suffix(self) -> str:
        """The run-unique hex part of ``ns``, the only token no other run shares."""
        return self.ns.rsplit("-", 1)[-1]

    @property
    def dataset_urns(self) -> tuple[str, ...]:
        return self.snowflake_dataset_urns + self.bigquery_dataset_urns

    @property
    def all_test_urns(self) -> tuple[str, ...]:
        return (
            self.snowflake_dataset_urns
            + self.bigquery_dataset_urns
            + self.chart_urns
            + self.dashboard_urns
        )

    @classmethod
    def for_namespace(cls, ns: str) -> "SearchTestData":
        return cls(
            ns=ns,
            snowflake_dataset_urns=(
                f"urn:li:dataset:(urn:li:dataPlatform:snowflake,{ns}.orders,PROD)",
                f"urn:li:dataset:(urn:li:dataPlatform:snowflake,{ns}.customers,PROD)",
            ),
            bigquery_dataset_urns=(
                f"urn:li:dataset:(urn:li:dataPlatform:bigquery,{ns}.revenue,PROD)",
            ),
            chart_urns=(f"urn:li:chart:(looker,{ns}.revenue_chart)",),
            dashboard_urns=(f"urn:li:dashboard:(looker,{ns}.sales_dashboard)",),
        )


@pytest.fixture(scope="module", autouse=True)
def search_data(auth_session, graph_client, tmp_path_factory):
    """Ingest run-unique search fixtures; yield immutable SearchTestData."""
    data_file, ns = materialize_with_unique_name(
        _TEST_DATA, "search_smoke_test", tmp_path_factory.mktemp("search_cmd")
    )
    data = SearchTestData.for_namespace(ns)

    logger.info("Ingesting search smoke test data (ns=%s)", ns)
    ingest_file_via_rest(auth_session, data_file)

    yield data

    logger.info("Cleaning up search smoke test data (ns=%s)", ns)
    delete_urns_from_file(graph_client, data_file)
    wait_for_writes_to_sync()


def _run_search(auth_session, args: list) -> tuple:
    """Run `datahub search ...` with auth credentials. Returns (exit_code, stdout, stderr)."""
    result = run_datahub_cmd(
        ["search"] + args,
        env={
            "DATAHUB_GMS_URL": auth_session.gms_url(),
            "DATAHUB_GMS_TOKEN": auth_session.gms_token(),
        },
    )
    return result.exit_code, result.stdout, result.stderr


def _search_json(auth_session, args: list) -> dict:
    """Run `datahub search ...`, assert it succeeded, and return the parsed JSON."""
    exit_code, stdout, stderr = _run_search(auth_session, args)
    assert exit_code == 0, f"datahub search {args} exited {exit_code}: {stderr}"
    return json.loads(stdout)


def _fixture_hits(
    auth_session, search_data: SearchTestData, filter_args: list
) -> set[str]:
    """This run's fixture URNs returned by a search on the run's hex suffix.

    The full ``search_smoke_test-<suffix>`` namespace also splits into the
    search/smoke/test terms, which every other worker's copy of this fixture
    shares, so those copies could push this run's URNs past ``--limit``. Only
    this run's 5 entities carry the suffix token. The filter in
    ``filter_args`` still does the narrowing, and the intersection drops any
    unrelated match.
    """
    data = _search_json(
        auth_session, [search_data.suffix, *filter_args, "--limit", "50"]
    )
    result_urns = {r["entity"]["urn"] for r in data["searchResults"]}
    return result_urns & set(search_data.all_test_urns)


class TestSearchBasic:
    """Core output format and structure tests.e2e."""

    @pytest.mark.p0
    def test_wildcard_returns_json(self, auth_session):
        """Default search returns valid JSON with results."""
        exit_code, stdout, _ = _run_search(auth_session, ["*", "--limit", "5"])

        assert exit_code == 0
        data = json.loads(stdout)
        assert "searchResults" in data
        assert "total" in data
        assert data["total"] > 0

    def test_json_result_structure(self, auth_session):
        """Each result has entity.urn."""
        exit_code, stdout, _ = _run_search(auth_session, ["*", "--limit", "5"])

        assert exit_code == 0
        for result in json.loads(stdout)["searchResults"]:
            assert "entity" in result
            assert result["entity"]["urn"].startswith("urn:li:")

    def test_urns_only_format(self, auth_session):
        """--urns-only returns one valid URN per line."""
        exit_code, stdout, _ = _run_search(
            auth_session, ["*", "--limit", "5", "--urns-only"]
        )

        assert exit_code == 0
        lines = [line for line in stdout.strip().splitlines() if line]
        assert len(lines) > 0
        for urn in lines:
            assert urn.startswith("urn:li:")

    def test_table_format(self, auth_session):
        """--table returns human-readable output."""
        exit_code, stdout, _ = _run_search(
            auth_session, ["*", "--limit", "5", "--table"]
        )

        assert exit_code == 0
        assert "Showing" in stdout

    def test_facets_only(self, auth_session):
        """--facets-only returns facets without searchResults."""
        exit_code, stdout, _ = _run_search(auth_session, ["*", "--facets-only"])

        assert exit_code == 0
        data = json.loads(stdout)
        assert "facets" in data
        assert "searchResults" not in data
        assert len(data["facets"]) > 0

    def test_limit_respected(self, auth_session):
        """--limit controls results returned."""
        _, stdout3, _ = _run_search(auth_session, ["*", "--limit", "3"])
        _, stdout7, _ = _run_search(auth_session, ["*", "--limit", "7"])

        data3 = json.loads(stdout3)
        data7 = json.loads(stdout7)
        assert len(data3["searchResults"]) <= 3
        assert len(data7["searchResults"]) <= 7
        if data7["total"] >= 7:
            assert len(data7["searchResults"]) > len(data3["searchResults"])


class TestSearchFiltersByEntityType:
    """Prove --filter entity_type=X returns only that type from the backend."""

    def test_filter_dataset_returns_only_datasets(self, auth_session):
        exit_code, stdout, _ = _run_search(
            auth_session, ["*", "--filter", "entity_type=dataset", "--limit", "20"]
        )

        assert exit_code == 0
        data = json.loads(stdout)
        assert data["total"] > 0
        for result in data["searchResults"]:
            assert result["entity"]["type"] == "DATASET"

    def test_filter_chart_returns_only_charts(self, auth_session):
        exit_code, stdout, _ = _run_search(
            auth_session, ["*", "--filter", "entity_type=chart", "--limit", "20"]
        )

        assert exit_code == 0
        data = json.loads(stdout)
        assert data["total"] > 0
        for result in data["searchResults"]:
            assert result["entity"]["type"] == "CHART"

    def test_filter_dashboard_returns_only_dashboards(self, auth_session):
        exit_code, stdout, _ = _run_search(
            auth_session, ["*", "--filter", "entity_type=dashboard", "--limit", "20"]
        )

        assert exit_code == 0
        data = json.loads(stdout)
        assert data["total"] > 0
        for result in data["searchResults"]:
            assert result["entity"]["type"] == "DASHBOARD"

    def test_filter_corpuser_returns_only_corpusers(self, auth_session):
        """CorpUser entities are always present (system users), no fixture needed."""
        exit_code, stdout, _ = _run_search(
            auth_session, ["*", "--filter", "entity_type=corpuser", "--limit", "10"]
        )

        assert exit_code == 0
        data = json.loads(stdout)
        assert data["total"] > 0
        for result in data["searchResults"]:
            assert result["entity"]["type"] == "CORP_USER"

    @with_test_retry()
    def test_entity_type_filter_narrows_results(
        self, auth_session, search_data: SearchTestData
    ):
        """Filtering by entity_type drops this run's chart and dashboard."""
        all_hits = _fixture_hits(auth_session, search_data, [])
        dataset_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "entity_type=dataset"]
        )

        assert all_hits == set(search_data.all_test_urns)
        assert dataset_hits == set(search_data.dataset_urns)


class TestSearchFiltersByPlatform:
    """Prove --filter platform=X returns only entities from that platform."""

    @with_test_retry()
    def test_filter_snowflake_returns_snowflake_datasets(
        self, auth_session, search_data: SearchTestData
    ):
        hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=snowflake"]
        )

        assert hits == set(search_data.snowflake_dataset_urns)

    @with_test_retry()
    def test_filter_bigquery_returns_bigquery_datasets(
        self, auth_session, search_data: SearchTestData
    ):
        hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=bigquery"]
        )

        assert hits == set(search_data.bigquery_dataset_urns)

    @with_test_retry()
    def test_filter_snowflake_excludes_bigquery(
        self, auth_session, search_data: SearchTestData
    ):
        hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=snowflake"]
        )

        for urn in search_data.bigquery_dataset_urns:
            assert urn not in hits, f"BigQuery URN leaked into snowflake results: {urn}"


class TestSearchFilterCombinations:
    """Prove AND logic and OR logic work correctly."""

    @with_test_retry()
    def test_multiple_filters_are_anded(
        self, auth_session, search_data: SearchTestData
    ):
        """entity_type=dataset AND platform=snowflake is more restrictive than either alone."""
        type_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "entity_type=dataset"]
        )
        combined_hits = _fixture_hits(
            auth_session,
            search_data,
            ["--filter", "entity_type=dataset", "--filter", "platform=snowflake"],
        )

        assert type_hits == set(search_data.dataset_urns)
        assert combined_hits == set(search_data.snowflake_dataset_urns)

    @with_test_retry()
    def test_comma_or_logic_returns_union(
        self, auth_session, search_data: SearchTestData
    ):
        """platform=snowflake,bigquery returns entities from both platforms."""
        snow_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=snowflake"]
        )
        bq_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=bigquery"]
        )
        or_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=snowflake,bigquery"]
        )

        assert snow_hits == set(search_data.snowflake_dataset_urns)
        assert bq_hits == set(search_data.bigquery_dataset_urns)
        assert or_hits == snow_hits | bq_hits

    @with_test_retry()
    def test_complex_filters_json_and(self, auth_session, search_data: SearchTestData):
        """--filters JSON AND logic returns correct entity type."""
        hits = _fixture_hits(
            auth_session,
            search_data,
            [
                "--filters",
                '{"and": [{"entity_type": ["dataset"]}, {"platform": ["snowflake"]}]}',
            ],
        )

        assert hits == set(search_data.snowflake_dataset_urns)


class TestSearchPagination:
    """Prove --limit + --offset return non-overlapping pages."""

    @with_test_retry()
    def test_offset_returns_different_results(
        self, auth_session, search_data: SearchTestData
    ):
        # Restrict the search to this run's 5 URNs, so entities that other
        # workers create or delete can neither enter the result set nor shift
        # the ranking between the two page fetches.
        own_urns_filter = json.dumps(
            {
                "field": "urn",
                "condition": "EQUAL",
                "values": list(search_data.all_test_urns),
            }
        )
        page1 = _search_json(
            auth_session,
            ["*", "--filters", own_urns_filter, "--limit", "3", "--offset", "0"],
        )
        page2 = _search_json(
            auth_session,
            ["*", "--filters", own_urns_filter, "--limit", "3", "--offset", "3"],
        )

        assert page1["total"] == page2["total"] == len(search_data.all_test_urns)
        urns1 = {r["entity"]["urn"] for r in page1["searchResults"]}
        urns2 = {r["entity"]["urn"] for r in page2["searchResults"]}
        assert len(urns1) == 3 and len(urns2) == 2
        assert not urns1 & urns2, f"Pages should not overlap, shared: {urns1 & urns2}"
        assert urns1 | urns2 == set(search_data.all_test_urns)

    def test_total_is_consistent_across_pages(
        self, auth_session, search_data: SearchTestData
    ):
        # Query with the unique hex suffix only. Free-text on the full
        # ``search_smoke_test-<suffix>`` ns tokenizes into common terms
        # (search/smoke/test) and picks up unrelated concurrent ingest, so
        # ES ``total`` drifts between the two page fetches on slow ARM/CDC.
        # Do not assert exact fixture size — that still races indexing lag.
        #
        # Fast path (typical x64): first pair matches → no sleep.
        # Slow path: re-sample only after a mismatch, using the env-driven
        # DATAHUB_TEST_SLEEP_* budget (same as with_test_retry).
        query = search_data.suffix
        sleep_sec, sleep_times = get_sleep_info()
        last_totals: tuple[int, int] | None = None

        for attempt in range(max(sleep_times, 1)):
            if attempt:
                time.sleep(sleep_sec)

            _, p1, _ = _run_search(
                auth_session, [query, "--limit", "3", "--offset", "0"]
            )
            _, p2, _ = _run_search(
                auth_session, [query, "--limit", "3", "--offset", "3"]
            )
            total1 = json.loads(p1)["total"]
            total2 = json.loads(p2)["total"]
            if total1 == total2:
                return

            last_totals = (total1, total2)
            logger.info(
                "Search total drifted across pages (attempt %s/%s): %s -> %s",
                attempt + 1,
                sleep_times,
                total1,
                total2,
            )

        assert last_totals is not None
        assert last_totals[0] == last_totals[1], (
            f"Search total not consistent across pages after {sleep_times} "
            f"attempt(s): {last_totals[0]} != {last_totals[1]}"
        )


class TestSearchDryRun:
    """--dry-run works offline (no live connection needed)."""

    def test_dry_run_offline(self):
        result = run_datahub_cmd(
            ["search", "*", "--dry-run"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )

        assert result.exit_code == 0
        data = json.loads(result.stdout)
        assert data["operation_name"] == "search"
        assert data["graphql_field"] == "searchAcrossEntities"
        assert "variables" in data

    def test_dry_run_shows_compiled_filter(self):
        result = run_datahub_cmd(
            ["search", "*", "--filter", "entity_type=dataset", "--dry-run"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )

        assert result.exit_code == 0
        data = json.loads(result.stdout)
        assert data["variables"]["orFilters"]

    def test_dry_run_with_projection_shows_query(self):
        result = run_datahub_cmd(
            ["search", "*", "--projection", "urn type", "--dry-run"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )

        assert result.exit_code == 0
        data = json.loads(result.stdout)
        assert "query" in data
        assert "urn type" in data["query"]


class TestSearchErrorHandling:
    """Exit codes for bad inputs — no live connection needed."""

    def test_invalid_limit_exit_code_2(self):
        result = run_datahub_cmd(
            ["search", "*", "--limit", "0"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )
        assert result.exit_code == 2

    def test_invalid_offset_exit_code_2(self):
        result = run_datahub_cmd(
            ["search", "*", "--offset", "-1"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )
        assert result.exit_code == 2

    def test_conflicting_filters_exit_code_2(self):
        result = run_datahub_cmd(
            [
                "search",
                "*",
                "--filter",
                "entity_type=dataset",
                "--filters",
                '{"entity_type": ["dataset"]}',
            ],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )
        assert result.exit_code == 2

    def test_invalid_projection_exit_code_2(self):
        result = run_datahub_cmd(
            ["search", "*", "--projection", "mutation { bad }"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )
        assert result.exit_code == 2

    def test_list_filters_subcommand(self):
        result = run_datahub_cmd(
            ["search", "list-filters"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )
        assert result.exit_code == 0
        assert "Available Filters" in result.stdout

    def test_describe_filter_subcommand(self):
        result = run_datahub_cmd(
            ["search", "describe-filter", "platform"],
            env={"DATAHUB_GMS_URL": "http://localhost:1", "DATAHUB_GMS_TOKEN": "x"},
        )
        assert result.exit_code == 0
        assert "Filter: platform" in result.stdout


class TestSearchProjectionLive:
    """--projection against live backend."""

    def test_minimal_projection_urn_only(self, auth_session):
        """Projection with only urn returns no extra fields."""
        exit_code, stdout, _ = _run_search(
            auth_session,
            [
                "*",
                "--filter",
                "entity_type=dataset",
                "--projection",
                "urn",
                "--limit",
                "3",
            ],
        )

        assert exit_code == 0
        data = json.loads(stdout)
        assert data["total"] > 0
        for result in data["searchResults"]:
            extra = set(result["entity"].keys()) - {"urn", "__typename"}
            assert not extra, f"Unexpected fields in minimal projection: {extra}"

    def test_projection_reduces_payload(self, auth_session):
        """Custom projection produces smaller entity payload than default."""
        _, full_stdout, _ = _run_search(
            auth_session,
            ["*", "--filter", "entity_type=dataset", "--limit", "5"],
        )
        _, minimal_stdout, _ = _run_search(
            auth_session,
            [
                "*",
                "--filter",
                "entity_type=dataset",
                "--projection",
                "urn",
                "--limit",
                "5",
            ],
        )

        full_entities = json.loads(full_stdout)["searchResults"]
        minimal_entities = json.loads(minimal_stdout)["searchResults"]

        if not full_entities:
            pytest.skip("No results")

        assert len(json.dumps(minimal_entities)) < len(json.dumps(full_entities))


class TestSearchWhereFilter:
    """Prove --where SQL-like expressions filter correctly against a live instance."""

    @with_test_retry()
    def test_where_platform_eq(self, auth_session, search_data: SearchTestData):
        """--where 'platform = snowflake' returns only snowflake entities."""
        hits = _fixture_hits(
            auth_session, search_data, ["--where", "platform = snowflake"]
        )

        assert hits == set(search_data.snowflake_dataset_urns)

    @with_test_retry()
    def test_where_and_narrows_results(self, auth_session, search_data: SearchTestData):
        """--where 'entity_type = dataset AND platform = snowflake' is more selective than either alone."""
        type_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "entity_type=dataset"]
        )
        where_hits = _fixture_hits(
            auth_session,
            search_data,
            ["--where", "entity_type = dataset AND platform = snowflake"],
        )

        assert type_hits == set(search_data.dataset_urns)
        assert where_hits == set(search_data.snowflake_dataset_urns)

    @with_test_retry()
    def test_where_in_list(self, auth_session, search_data: SearchTestData):
        """--where 'platform IN (snowflake, bigquery)' returns entities from both platforms."""
        snow_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=snowflake"]
        )
        bq_hits = _fixture_hits(
            auth_session, search_data, ["--filter", "platform=bigquery"]
        )
        where_hits = _fixture_hits(
            auth_session, search_data, ["--where", "platform IN (snowflake, bigquery)"]
        )

        assert snow_hits == set(search_data.snowflake_dataset_urns)
        assert bq_hits == set(search_data.bigquery_dataset_urns)
        assert where_hits == snow_hits | bq_hits


class TestSearchDiagnose:
    """Prove `datahub search diagnose` works against a live instance.

    NOTE: None of these tests assert that semantic search is enabled.
    CI environments typically do not have semantic search configured,
    so any assertion on semantic_enabled/semantic_available would be
    environment-specific and must never be added here.
    """

    def test_diagnose_text_exits_cleanly(self, auth_session):
        """Default (text) format exits 0 and reports connectivity."""
        exit_code, stdout, _ = _run_search(auth_session, ["diagnose"])

        assert exit_code == 0
        assert "Search Diagnostics" in stdout
        assert "Connected to DataHub" in stdout

    def test_diagnose_json_structure(self, auth_session):
        """--format json returns valid JSON with keyword and semantic top-level keys."""
        exit_code, stdout, _ = _run_search(
            auth_session, ["diagnose", "--format", "json"]
        )

        assert exit_code == 0
        data = json.loads(stdout)
        assert "keyword" in data
        assert "semantic" in data

    def test_diagnose_keyword_connected(self, auth_session):
        """keyword section reports connected=True and search works.

        Does NOT check anything about semantic search — keyword search
        must always work regardless of backend configuration.
        """
        _, stdout, _ = _run_search(auth_session, ["diagnose", "--format", "json"])

        kw = json.loads(stdout)["keyword"]
        assert kw["connected"] is True
        assert kw["search_works"] is True
        assert kw["total_entities"] > 0

    def test_diagnose_semantic_section_has_expected_keys(self, auth_session):
        """semantic section always has the right keys, whatever their values.

        Does NOT assert semantic_available or semantic_enabled are True —
        semantic search is optional and may not be configured in CI.
        """
        _, stdout, _ = _run_search(auth_session, ["diagnose", "--format", "json"])

        sem = json.loads(stdout)["semantic"]
        assert "semantic_available" in sem
        assert "semantic_enabled" in sem
        # semantic_error is None when working, a string when not — both are valid
        assert "semantic_error" in sem
