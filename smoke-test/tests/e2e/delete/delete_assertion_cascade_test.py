"""Hard-deleting a dataset also hard-deletes the assertions whose only asserted
entity it is. Needs DATAHUB_HARD_DELETE_DELETE_DEPENDENTS_ENABLED on (the default).
"""

import logging
import os
import time
import urllib.parse
from typing import List, Optional

import pytest
import tenacity

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionResultClass,
    AssertionResultTypeClass,
    AssertionRunEventClass,
    AssertionRunStatusClass,
    AssertionStdOperatorClass,
    AssertionTypeClass,
    DatasetAssertionInfoClass,
    DatasetAssertionScopeClass,
    DatasetPropertiesClass,
)
from tests.e2e.privileges.utils import create_metadata_policy, remove_policy
from tests.e2e.utils import (
    delete_urn,
    get_gms_url,
    unique_dataset_urn,
    unique_suffix,
    with_test_retry,
)
from utilities.domains import Domain
from utilities.multi_user import cleanup_step_actor_user, make_step_actor_user

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.PLATFORM)

# Disable telemetry
os.environ["DATAHUB_TELEMETRY_ENABLED"] = "false"


def _emit_dataset(graph: DataHubGraph, dataset_urn: str) -> None:
    graph.emit(
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=DatasetPropertiesClass(name=dataset_urn),
        )
    )


def _emit_dbt_style_assertion(
    graph: DataHubGraph, assertion_urn: str, dataset_urn: str, entity_urn: str
) -> None:
    """The shape a dbt column test lands as: a DATASET assertion plus a run event."""
    graph.emit(
        MetadataChangeProposalWrapper(
            entityUrn=assertion_urn,
            aspect=AssertionInfoClass(
                type=AssertionTypeClass.DATASET,
                entityUrn=entity_urn,
                customProperties={
                    "dbt_unique_id": "test.my_project.not_null_events_col_a",
                    "dbt_package_name": "my_project",
                },
                datasetAssertion=DatasetAssertionInfoClass(
                    dataset=dataset_urn,
                    fields=[make_schema_field_urn(dataset_urn, "col_a")],
                    scope=DatasetAssertionScopeClass.DATASET_COLUMN,
                    operator=AssertionStdOperatorClass.NOT_NULL,
                    nativeType="not_null",
                ),
            ),
        )
    )
    graph.emit(
        MetadataChangeProposalWrapper(
            entityUrn=assertion_urn,
            aspect=AssertionRunEventClass(
                timestampMillis=int(time.time() * 1000),
                runId=f"run-{unique_suffix()}",
                asserteeUrn=dataset_urn,
                assertionUrn=assertion_urn,
                status=AssertionRunStatusClass.COMPLETE,
                result=AssertionResultClass(type=AssertionResultTypeClass.SUCCESS),
            ),
        )
    )
    logger.info(f"Emitted assertion {assertion_urn} on {dataset_urn}")


@with_test_retry()
def _wait_for_asserts_edge(
    graph: DataHubGraph, dataset_urn: str, assertion_urn: str
) -> None:
    related_urns = {
        e.urn
        for e in graph.get_related_entities(
            dataset_urn,
            relationship_types=["Asserts"],
            direction=DataHubGraph.RelationshipDirection.INCOMING,
        )
    }
    logger.info(f"Incoming Asserts edges on {dataset_urn}: {related_urns}")
    assert assertion_urn in related_urns


@with_test_retry()
def _wait_until_gone(graph: DataHubGraph, urns: List[str]) -> None:
    # exists() reads the key aspect, which only a hard delete removes.
    remaining = [urn for urn in urns if graph.exists(urn)]
    assert not remaining, f"still present: {remaining}"


def _run_event(
    graph: DataHubGraph, assertion_urn: str
) -> Optional[AssertionRunEventClass]:
    return graph.get_latest_timeseries_value(
        entity_urn=assertion_urn,
        aspect_type=AssertionRunEventClass,
        filter_criteria_map={"status": AssertionRunStatusClass.COMPLETE},
    )


@with_test_retry()
def _wait_for_run_event(graph: DataHubGraph, assertion_urn: str) -> None:
    # Indexed before the delete, so that only the delete can remove it.
    assert _run_event(graph, assertion_urn) is not None


@with_test_retry()
def _wait_until_run_events_gone(graph: DataHubGraph, assertion_urn: str) -> None:
    assert _run_event(graph, assertion_urn) is None, (
        f"run events of {assertion_urn} left behind"
    )


def _is_denied(e: BaseException) -> bool:
    return isinstance(e, OperationalError) and e.info.get("status") in (401, 403)


@with_test_retry(retry=tenacity.retry_if_exception(_is_denied))
def _hard_delete_once_policy_applies(graph: DataHubGraph, urn: str) -> None:
    # Retries only a denial, so a policy cache that has not picked up the new
    # policy yet is not reported as a failure; any other error fails at once.
    rows, timeseries_rows = graph.hard_delete_entity(urn)
    logger.info(f"Hard deleted {urn}: rows={rows} ts={timeseries_rows}")


def _cleanup(graph: DataHubGraph, urns: List[str]) -> None:
    # One by one, so a failed delete does not leave the rest behind.
    for urn in urns:
        try:
            delete_urn(graph, urn)
        except Exception:
            logger.warning(f"Cleanup failed for {urn}", exc_info=True)


@pytest.mark.p0
def test_hard_delete_dataset_deletes_its_dbt_assertion(graph_client):
    """Regression: hard-deleting a dataset left its dbt assertion behind as an
    orphan (or failed the delete), as a CLI `datahub delete --hard` did."""
    dataset_urn = unique_dataset_urn("assertion-cascade-dbt")
    assertion_urn = f"urn:li:assertion:cascade-dbt-{unique_suffix()}"

    try:
        _emit_dataset(graph_client, dataset_urn)
        _emit_dbt_style_assertion(graph_client, assertion_urn, dataset_urn, dataset_urn)
        _wait_for_asserts_edge(graph_client, dataset_urn, assertion_urn)
        _wait_for_run_event(graph_client, assertion_urn)

        rows, timeseries_rows = graph_client.hard_delete_entity(dataset_urn)
        logger.info(f"Hard deleted {dataset_urn}: rows={rows} ts={timeseries_rows}")

        _wait_until_gone(graph_client, [dataset_urn, assertion_urn])
        _wait_until_run_events_gone(graph_client, assertion_urn)
    finally:
        _cleanup(graph_client, [dataset_urn, assertion_urn])


def test_openapi_hard_delete_dataset_deletes_only_its_assertion(
    auth_session, graph_client
):
    """A hard delete through the OpenAPI v3 entity endpoint removes the dataset's
    assertion and leaves the assertion on another dataset alone."""
    dataset_urn = unique_dataset_urn("assertion-cascade-openapi")
    other_dataset_urn = unique_dataset_urn("assertion-cascade-openapi-other")
    assertion_urn = f"urn:li:assertion:cascade-openapi-{unique_suffix()}"
    other_assertion_urn = f"urn:li:assertion:cascade-openapi-other-{unique_suffix()}"

    try:
        for dataset, assertion in (
            (dataset_urn, assertion_urn),
            (other_dataset_urn, other_assertion_urn),
        ):
            _emit_dataset(graph_client, dataset)
            _emit_dbt_style_assertion(graph_client, assertion, dataset, dataset)
            _wait_for_asserts_edge(graph_client, dataset, assertion)

        response = auth_session.delete(
            f"{auth_session.gms_url()}/openapi/v3/entity/dataset/"
            f"{urllib.parse.quote(dataset_urn, safe='')}"
        )
        response.raise_for_status()
        logger.info(f"Hard deleted {dataset_urn} through OpenAPI v3")

        _wait_until_gone(graph_client, [dataset_urn, assertion_urn])
        assert graph_client.exists(other_dataset_urn)
        assert graph_client.exists(other_assertion_urn)
    finally:
        _cleanup(
            graph_client,
            [dataset_urn, assertion_urn, other_dataset_urn, other_assertion_urn],
        )


def test_hard_delete_keeps_assertion_that_targets_another_dataset(graph_client):
    """Regression: the delete removed an assertion whose asserted entity is another
    live dataset (entityUrn B, datasetAssertion.dataset A) when A was deleted.

    Deleting B is not part of the test: entityUrn carries no relationship, so B's
    delete never finds the assertion as a dependent.
    """
    dataset_a = unique_dataset_urn("assertion-cascade-multi-a")
    dataset_b = unique_dataset_urn("assertion-cascade-multi-b")
    assertion_urn = f"urn:li:assertion:cascade-multi-{unique_suffix()}"

    @with_test_retry(max_attempts=3)
    def _a_gone_assertion_kept() -> None:
        # Read A as gone first, so the assertion check sees the finished delete.
        assert not graph_client.exists(dataset_a)
        assert graph_client.exists(assertion_urn)

    try:
        _emit_dataset(graph_client, dataset_a)
        _emit_dataset(graph_client, dataset_b)
        _emit_dbt_style_assertion(graph_client, assertion_urn, dataset_a, dataset_b)
        _wait_for_asserts_edge(graph_client, dataset_a, assertion_urn)

        graph_client.hard_delete_entity(dataset_a)
        _a_gone_assertion_kept()
        # Kept as it was: the delete of A must not strip A from it either.
        info = graph_client.get_aspect(assertion_urn, AssertionInfoClass)
        assert info is not None
        assert info.entityUrn == dataset_b
        assert info.datasetAssertion is not None
        assert info.datasetAssertion.dataset == dataset_a
    finally:
        _cleanup(graph_client, [dataset_a, dataset_b, assertion_urn])


def test_delete_entity_privilege_alone_hard_deletes_dataset_with_assertion(
    auth_session, graph_client
):
    """Regression: a caller with only the Delete Entity privilege on a dataset
    could no longer hard-delete it once it had an assertion."""
    dataset_urn = unique_dataset_urn("assertion-cascade-authz")
    assertion_urn = f"urn:li:assertion:cascade-authz-{unique_suffix()}"
    user_urn: Optional[str] = None
    user_session = None
    policy_urn: Optional[str] = None

    try:
        _emit_dataset(graph_client, dataset_urn)
        _emit_dbt_style_assertion(graph_client, assertion_urn, dataset_urn, dataset_urn)
        _wait_for_asserts_edge(graph_client, dataset_urn, assertion_urn)

        user_urn, user_session = make_step_actor_user(auth_session, "deletecascade")
        policy_urn = create_metadata_policy(
            auth_session,
            name=f"Delete only {unique_suffix()}",
            description="Smoke test policy granting only Delete Entity",
            privileges=["DELETE_ENTITY"],
            user_urn=user_urn,
            resource_urn=dataset_urn,
        )
        user_graph = DataHubGraph(
            DatahubClientConfig(server=get_gms_url(), token=user_session.gms_token())
        )

        _hard_delete_once_policy_applies(user_graph, dataset_urn)

        _wait_until_gone(graph_client, [dataset_urn, assertion_urn])
    finally:
        if policy_urn is not None:
            try:
                remove_policy(policy_urn, auth_session)
            except Exception:
                logger.warning(f"Cleanup failed for {policy_urn}", exc_info=True)
        if user_session is not None:
            try:
                user_session.destroy()
            except Exception:
                logger.warning("Cleanup failed for the user token", exc_info=True)
        if user_urn is not None:
            try:
                cleanup_step_actor_user(auth_session, user_urn)
            except Exception:
                logger.warning(f"Cleanup failed for {user_urn}", exc_info=True)
        _cleanup(graph_client, [dataset_urn, assertion_urn])
