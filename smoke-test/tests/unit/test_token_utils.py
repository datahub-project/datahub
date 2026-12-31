from unittest.mock import MagicMock

import pytest
from requests import HTTPError

from tests.e2e.tokens import token_utils
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.PLATFORM)


@pytest.mark.parametrize("filters", [[], [token_utils.token_name_filter("test")]])
def test_list_token_request(monkeypatch, filters):
    monkeypatch.setattr(token_utils, "get_frontend_url", lambda: "http://frontend")
    session = MagicMock()
    response = session.post.return_value
    result = token_utils.list_access_tokens(session, filters)
    payload = session.post.call_args.kwargs["json"]
    session.post.assert_called_once_with("http://frontend/api/v2/graphql", json=payload)
    expected = {"start": 0, "count": 20}
    if filters:
        expected["filters"] = filters
    assert payload["variables"] == {"input": expected}
    assert "tokens { urn id actorUrn ownerUrn }" in " ".join(payload["query"].split())
    response.raise_for_status.assert_called_once_with()
    assert result is response.json.return_value


def test_revoke_token_request(monkeypatch):
    monkeypatch.setattr(token_utils, "get_frontend_url", lambda: "http://frontend")
    session = MagicMock()
    response = session.post.return_value
    assert (
        token_utils.revoke_access_token(session, "example")
        is response.json.return_value
    )
    payload = session.post.call_args.kwargs["json"]
    assert payload["variables"] == {"tokenId": "example"}
    assert "revokeAccessToken(tokenId: $tokenId)" in payload["query"]
    response.raise_for_status.side_effect = HTTPError()
    with pytest.raises(HTTPError):
        token_utils.revoke_access_token(session, "example")
