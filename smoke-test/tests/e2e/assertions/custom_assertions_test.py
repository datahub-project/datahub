import logging
import time
from typing import Iterator

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import StatusClass
from tests.e2e.utils import delete_urn, unique_dataset_urn, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.OBSERVE)

DATASET_ASSERTIONS_QUERY = """
    query dataset($datasetUrn: String!) {
        dataset(urn: $datasetUrn) {
            assertions(start: 0, count: 1000) {
                start
                count
                total
                assertions {
                    urn
                    # Fetch the last run of each associated assertion.
                    runEvents(status: COMPLETE, limit: 3) {
                        total
                        failed
                        succeeded
                        runEvents {
                            timestampMillis
                            status
                            result {
                                type
                                externalUrl
                                nativeResults {
                                    key
                                    value
                                }
                            }
                        }
                    }
                    info {
                        type
                        description
                        externalUrl
                        lastUpdated {
                            time
                            actor
                        }
                        customAssertion {
                            type
                            entityUrn
                            field {
                                path
                            }
                            logic
                        }
                        source {
                            type
                            created {
                                time
                                actor
                            }
                        }
                    }
                }
            }
        }
    }
"""


def _get_dataset_assertions(graph_client: DataHubGraph, dataset_urn: str) -> list:
    dataset_assertions = graph_client.execute_graphql(
        query=DATASET_ASSERTIONS_QUERY,
        variables={"datasetUrn": dataset_urn},
    )
    return dataset_assertions["dataset"]["assertions"]["assertions"]


@with_test_retry(max_attempts=15)
def _assert_dataset_has_no_assertions(
    graph_client: DataHubGraph, dataset_urn: str
) -> None:
    assertions = _get_dataset_assertions(graph_client, dataset_urn)
    assert not assertions


@with_test_retry()
def _get_reported_assertion(
    graph_client: DataHubGraph,
    dataset_urn: str,
    assertion_urn: str,
    expected_run_events: int,
) -> dict:
    """Find the assertion by URN once all its reported run events are readable."""
    by_urn = {a["urn"]: a for a in _get_dataset_assertions(graph_client, dataset_urn)}
    assert assertion_urn in by_urn, f"{assertion_urn} not in {list(by_urn)}"
    assertion = by_urn[assertion_urn]
    assert assertion["runEvents"]["total"] == expected_run_events
    return assertion


@pytest.fixture
def dataset_urn(graph_client: DataHubGraph) -> Iterator[str]:
    # Function-scoped and run-unique, so a rerun never sees an assertion that a
    # failed attempt left on the dataset.
    urn = unique_dataset_urn("foo_custom", platform="postgres")
    graph_client.emit(
        MetadataChangeProposalWrapper(entityUrn=urn, aspect=StatusClass(removed=False))
    )
    yield urn
    delete_urn(graph_client, urn)


@pytest.mark.p0
def test_create_update_delete_dataset_custom_assertion(
    dataset_urn: str, graph_client: DataHubGraph
) -> None:
    # Create custom assertion
    resp = graph_client.upsert_custom_assertion(
        urn=None,
        entity_urn=dataset_urn,
        type="My custom category",
        description="Description of custom assertion",
        platform_name="customDQPlatform",
    )

    assert resp.get("urn")
    assertion_urn = resp["urn"]

    try:
        # Update custom assertion
        resp = graph_client.upsert_custom_assertion(
            urn=assertion_urn,
            entity_urn=dataset_urn,
            type="My custom category",
            description="Updated Description of custom assertion",
            platform_name="customDQPlatform",
            external_url="http://some_url",
        )

        wait_for_writes_to_sync(mae_only=True)

        # Report custom assertion result for success
        result_reported = graph_client.report_assertion_result(
            urn=assertion_urn,
            timestamp_millis=0,
            type="SUCCESS",
            external_url="http://some_url/run/1",
        )
        assert result_reported

        # Report custom assertion result for error
        result_reported = graph_client.report_assertion_result(
            urn=assertion_urn,
            timestamp_millis=round(time.time() * 1000),
            type="ERROR",
            external_url="http://some_url/run/2",
            error_type="SOURCE_QUERY_FAILED",
            error_message="Source query failed with error Permission Denied.",
        )
        assert result_reported

        # Report custom assertion result for failure
        result_reported = graph_client.report_assertion_result(
            urn=assertion_urn,
            timestamp_millis=round(time.time() * 1000),
            type="FAILURE",
            external_url="http://some_url/run/3",
        )
        assert result_reported

        wait_for_writes_to_sync()

        # One SUCCESS, one ERROR and one FAILURE result were reported above.
        assertion = _get_reported_assertion(
            graph_client, dataset_urn, assertion_urn, expected_run_events=3
        )
        assert assertion["info"]
        assert assertion["info"]["type"] == "CUSTOM"
        assert assertion["info"]["externalUrl"] == "http://some_url"
        assert (
            assertion["info"]["description"]
            == "Updated Description of custom assertion"
        )
        assert assertion["info"]["customAssertion"]
        assert assertion["info"]["customAssertion"]["type"] == "My custom category"

        assert assertion["runEvents"]["succeeded"] == 1
        assert assertion["runEvents"]["failed"] == 1
        assert assertion["runEvents"]["runEvents"][0]["result"]["externalUrl"]

        graph_client.delete_entity(assertion_urn, True)
        wait_for_writes_to_sync()
        _assert_dataset_has_no_assertions(graph_client, dataset_urn)
    finally:
        try:
            graph_client.delete_entity(assertion_urn, True)
        except Exception:
            logger.warning("cleanup failed for %s", assertion_urn, exc_info=True)
