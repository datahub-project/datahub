import logging
from unittest.mock import MagicMock, call

import pytest

from datahub.cli.delete_cli import _delete_one_urn
from datahub.configuration.common import OperationalError
from datahub.ingestion.graph.client import DataHubGraph

ROLE_URN = "urn:li:role:my_role"
FORM_URN = "urn:li:form:my_form"
DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)"


def _graph() -> MagicMock:
    graph = MagicMock(spec=DataHubGraph)
    graph.hard_delete_entity.return_value = (1, 0)
    graph.delete_references_to_urn.return_value = (2, [])
    return graph


def test_hard_delete_removes_references_before_entity() -> None:
    # The server finds references through incoming graph edges, which the hard
    # delete's MCL removes asynchronously, so references must go first.
    graph = _graph()

    result = _delete_one_urn(graph=graph, urn=ROLE_URN)

    assert graph.mock_calls == [
        call.delete_references_to_urn(urn=ROLE_URN, dry_run=False),
        call.hard_delete_entity(urn=ROLE_URN),
    ]
    assert result.num_referenced_entities == 2


def test_hard_delete_skips_references_for_other_types() -> None:
    graph = _graph()

    _delete_one_urn(graph=graph, urn=DATASET_URN)

    assert graph.mock_calls == [call.hard_delete_entity(urn=DATASET_URN)]


def _server_error(status: int) -> OperationalError:
    # The shape DataHubGraph raises for a Rest.li error response.
    return OperationalError(
        "Unable to get metadata from DataHub",
        {
            "exceptionClass": "com.linkedin.restli.server.RestLiServiceException",
            "message": "1 asset(s) kept the form",
            "status": status,
        },
    )


def test_hard_delete_goes_on_when_a_validator_keeps_references(
    caplog: pytest.LogCaptureFixture,
) -> None:
    graph = _graph()
    graph.delete_references_to_urn.side_effect = _server_error(422)

    with caplog.at_level(logging.WARNING, logger="datahub.cli.delete_cli"):
        result = _delete_one_urn(graph=graph, urn=FORM_URN)

    assert graph.mock_calls == [
        call.delete_references_to_urn(urn=FORM_URN, dry_run=False),
        call.hard_delete_entity(urn=FORM_URN),
    ]
    assert result.num_records == 1
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("1 asset(s) kept the form" in w for w in warnings)
    assert any(
        FORM_URN in w and "datahub delete references --urn" in w for w in warnings
    )


@pytest.mark.parametrize("status", [403, 412, 500])
def test_hard_delete_stops_on_other_reference_failures(status: int) -> None:
    graph = _graph()
    graph.delete_references_to_urn.side_effect = _server_error(status)

    with pytest.raises(OperationalError):
        _delete_one_urn(graph=graph, urn=FORM_URN)

    graph.hard_delete_entity.assert_not_called()
