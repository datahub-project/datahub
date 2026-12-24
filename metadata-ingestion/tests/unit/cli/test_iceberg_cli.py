from typing import Callable, Tuple
from unittest.mock import MagicMock

import pytest

from datahub.cli.iceberg_cli import create_iceberg_secrets, update_iceberg_secrets
from datahub.configuration.common import (
    GraphError,
    GraphQLQueryError,
    OperationalError,
)
from datahub.ingestion.graph.client import DataHubGraph

SaveSecrets = Callable[[DataHubGraph, str, str, str], Tuple[str, str]]

save_secrets_functions = pytest.mark.parametrize(
    "save_secrets", [create_iceberg_secrets, update_iceberg_secrets]
)


def _stderr_when_saving_fails(
    save_secrets: SaveSecrets,
    error: GraphError,
    capsys: pytest.CaptureFixture[str],
) -> str:
    client = MagicMock(spec=DataHubGraph)
    client.execute_graphql.side_effect = error

    with pytest.raises(SystemExit):
        save_secrets(client, "my-warehouse", "my-client-id", "my-client-secret")

    return capsys.readouterr().err


@save_secrets_functions
def test_saving_secrets_prints_the_graphql_error_message(
    save_secrets: SaveSecrets,
    graphql_error_with_quote: GraphQLQueryError,
    capsys: pytest.CaptureFixture[str],
) -> None:
    stderr = _stderr_when_saving_fails(save_secrets, graphql_error_with_quote, capsys)

    assert stderr == (
        "Failed to save Iceberg warehouse credentials :"
        "Field 'nope' in type 'Mutation' is undefined\n"
    )


@save_secrets_functions
def test_saving_secrets_prints_the_whole_error_on_an_http_error(
    save_secrets: SaveSecrets,
    http_error: OperationalError,
    capsys: pytest.CaptureFixture[str],
) -> None:
    stderr = _stderr_when_saving_fails(save_secrets, http_error, capsys)

    assert stderr == (
        "Failed to save Iceberg warehouse credentials :\n"
        "('Unable to get metadata from DataHub', {'status': 503})\n"
    )
