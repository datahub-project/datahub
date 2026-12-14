from unittest.mock import MagicMock, call

import pytest

from datahub.cli.delete_cli import _delete_one_urn
from datahub.ingestion.graph.client import DataHubGraph

ROLE_URN = "urn:li:role:my_role"
GLOSSARY_TERM_URN = "urn:li:glossaryTerm:my_term"
DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)"


def _graph() -> MagicMock:
    graph = MagicMock(spec=DataHubGraph)
    graph.hard_delete_entity.return_value = (1, 0)
    graph.delete_references_to_urn.return_value = (2, [])
    graph.is_version_set_head_with_snapshots.return_value = False
    return graph


def test_hard_delete_removes_references_before_entity() -> None:
    # The server finds references through incoming graph edges, which the hard
    # delete's MCL removes asynchronously, so references must go first.
    graph = _graph()

    result = _delete_one_urn(graph=graph, urn=ROLE_URN)

    assert graph.mock_calls == [
        call.is_version_set_head_with_snapshots(ROLE_URN),
        call.delete_references_to_urn(urn=ROLE_URN, dry_run=False),
        call.hard_delete_entity(urn=ROLE_URN),
    ]
    assert result.num_referenced_entities == 2


def test_hard_delete_skips_references_for_other_types() -> None:
    graph = _graph()

    _delete_one_urn(graph=graph, urn=DATASET_URN)

    assert graph.mock_calls == [call.hard_delete_entity(urn=DATASET_URN)]


def test_hard_delete_refuses_version_set_head_before_removing_references() -> None:
    # The server would refuse the hard delete after the references were already gone.
    graph = _graph()
    graph.is_version_set_head_with_snapshots.return_value = True

    with pytest.raises(ValueError, match="version set"):
        _delete_one_urn(graph=graph, urn=GLOSSARY_TERM_URN)

    graph.delete_references_to_urn.assert_not_called()
    graph.hard_delete_entity.assert_not_called()
