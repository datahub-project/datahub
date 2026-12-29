from pathlib import Path
from typing import Dict, Iterator

import pytest

from datahub.cli.config_utils import reset_profile_cache
from datahub.configuration.common import (
    GraphQLErrorDetail,
    GraphQLQueryError,
    OperationalError,
)


@pytest.fixture(autouse=True)
def isolated_cli_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[None]:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("DATAHUB_PROFILE", raising=False)
    reset_profile_cache()
    yield
    reset_profile_cache()


@pytest.fixture
def graphql_error_with_quote() -> GraphQLQueryError:
    """The error execute_graphql raises for one GraphQL error whose message has quotes."""
    message = "Field 'nope' in type 'Mutation' is undefined"
    extensions: Dict[str, object] = {"classification": "ValidationError"}
    server_errors = [{"message": message, "extensions": extensions}]
    return GraphQLQueryError(
        f"Error executing graphql query: {server_errors}",
        [GraphQLErrorDetail(message=message, extensions=extensions)],
    )


@pytest.fixture
def http_error() -> OperationalError:
    """The error raised when the server answers with HTTP status 503."""
    return OperationalError("Unable to get metadata from DataHub", {"status": 503})
