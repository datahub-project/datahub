import pytest

from datahub.configuration.common import ConfigurationError
from datahub.emitter.rest_emitter import DataHubRestEmitter
from datahub.emitter.token_provider import StaticTokenProvider, TokenProviderAuth
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import DatahubClientConfig


def test_emitter_installs_session_auth_and_skips_static_header():
    auth = TokenProviderAuth(StaticTokenProvider("tok"), retry_on_401=False)
    emitter = DataHubRestEmitter(gms_server="http://gms", auth=auth)
    assert emitter._session.auth is auth
    # The static Authorization header must NOT be baked in when auth is used.
    assert "Authorization" not in emitter._session.headers


def test_emitter_static_token_still_works():
    emitter = DataHubRestEmitter(gms_server="http://gms", token="tok")
    assert emitter._session.headers.get("Authorization") == "Bearer tok"
    assert emitter._session.auth is None


@pytest.mark.parametrize("token", [None, ""])
def test_emitter_explicit_host_uses_env_oauth(monkeypatch, token):
    # No token/auth + DATAHUB_AUTH_TYPE set -> env OAuth resolves for an explicit
    # host that matches DATAHUB_GMS_URL. token="" counts as no token (a blank
    # Airflow-connection password), same as None.
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    emitter = DataHubRestEmitter(gms_server="http://gms", token=token)
    assert isinstance(emitter._session.auth, TokenProviderAuth)
    assert "Authorization" not in emitter._session.headers


@pytest.mark.parametrize("env_url", [None, "http://other-gms"])
def test_emitter_env_oauth_needs_matching_gms_url(monkeypatch, env_url):
    # Same origin rule as the system client credentials: no OAuth token is
    # minted for a server that is not DATAHUB_GMS_URL.
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")
    if env_url is not None:
        monkeypatch.setenv("DATAHUB_GMS_URL", env_url)
    emitter = DataHubRestEmitter(gms_server="http://gms")
    assert emitter._session.auth is None
    assert "Authorization" not in emitter._session.headers


@pytest.mark.parametrize(
    "server, raises", [("http://gms", True), ("http://other-gms", False)]
)
def test_emitter_malformed_env_oauth_raises_only_when_it_applies(
    monkeypatch, server, raises
):
    # azure_entra without its required vars is malformed. It fails loudly for a
    # client it would authenticate, and is ignored for any other server.
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "azure_entra")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    if raises:
        with pytest.raises(ConfigurationError):
            DataHubRestEmitter(gms_server=server)
    else:
        assert DataHubRestEmitter(gms_server=server)._session.auth is None


def test_emitter_explicit_token_beats_env_oauth(monkeypatch):
    # Caller-supplied token wins: env OAuth must not override explicit creds.
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    emitter = DataHubRestEmitter(gms_server="http://gms", token="tok")
    assert emitter._session.auth is None
    assert emitter._session.headers.get("Authorization") == "Bearer tok"


def test_emitter_no_env_auth_is_unchanged(monkeypatch):
    # No DATAHUB_AUTH_TYPE -> no auth resolved, existing behavior preserved.
    emitter = DataHubRestEmitter(gms_server="http://gms")
    assert emitter._session.auth is None


def test_emitter_resolve_env_auth_false_suppresses_env_oauth(monkeypatch):
    # A caller whose credentials are already settled (e.g. DataHubGraph.from_emitter)
    # passes resolve_env_auth=False; the emitter must NOT re-resolve env OAuth,
    # even with DATAHUB_AUTH_TYPE set.
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    emitter = DataHubRestEmitter(gms_server="http://gms", resolve_env_auth=False)
    assert emitter._session.auth is None


def test_emitter_explicit_host_ignores_static_gms_token(monkeypatch):
    # Invariant: an explicit-host tokenless emitter must NOT read the static
    # DATAHUB_GMS_TOKEN from env (that env token is only for the __from_env__
    # sentinel). With no DATAHUB_AUTH_TYPE it falls through to system auth and
    # must never bake `Bearer <DATAHUB_GMS_TOKEN>`.
    monkeypatch.setenv("DATAHUB_GMS_TOKEN", "static-env-token")
    emitter = DataHubRestEmitter(gms_server="http://gms")
    assert emitter._session.auth is None
    assert emitter._session.headers.get("Authorization") != "Bearer static-env-token"


def test_to_graph_does_not_re_resolve_env_auth(monkeypatch):
    # Regression: an emitter built with auth= has _token None, so the config
    # from_emitter rebuilds looks credential-free. If the graph constructor
    # re-resolved DATAHUB_AUTH_TYPE there, a malformed value in the ambient
    # environment would raise before the verbatim auth copy could run, breaking
    # a to_graph() that has nothing to do with env auth.
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "azure_entra")  # required vars absent
    # Same origin as the emitter, so the malformed config would apply (and raise)
    # if from_emitter let the constructor re-resolve.
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    auth = TokenProviderAuth(StaticTokenProvider("recipe-tok"), retry_on_401=False)
    graph = DataHubRestEmitter("http://gms", auth=auth).to_graph()
    assert graph._session.auth is auth


def test_to_graph_does_not_bake_system_credentials_under_session_auth(monkeypatch):
    # An emitter with session auth skips the system credentials. The graph rebuilt
    # from it has no token, so its constructor would bake the system Basic header;
    # from_emitter must leave the graph's headers matching the emitter's.
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_ID", "sys")
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_SECRET", "sys-secret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    auth = TokenProviderAuth(StaticTokenProvider("recipe-tok"), retry_on_401=False)
    emitter = DataHubRestEmitter("http://gms", auth=auth)
    assert "Authorization" not in emitter._session.headers
    graph = emitter.to_graph()
    assert graph._session.auth is auth
    assert "Authorization" not in graph._session.headers


def test_to_graph_keeps_static_token_header():
    # The sink's graph becomes ctx.graph through to_graph(), so a baked header
    # that did not survive the rebuild would leave every pipeline graph tokenless.
    emitter = DataHubRestEmitter("http://gms", token="tok")
    graph = emitter.to_graph()
    assert graph._session.headers.get("Authorization") == "Bearer tok"


def test_to_graph_keeps_system_credentials_header(monkeypatch):
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_ID", "sys")
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_SECRET", "sys-secret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    emitter = DataHubRestEmitter("http://gms")
    system_header = emitter._session.headers.get("Authorization")
    assert system_header
    graph = emitter.to_graph()
    assert graph._session.headers.get("Authorization") == system_header


@pytest.fixture
def system_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "DATAHUB_GMS_TOKEN",
        "DATAHUB_AUTH_TYPE",
        "DATAHUB_GMS_HOST",
        "DATAHUB_GMS_PORT",
        "DATAHUB_GMS_PROTOCOL",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_ID", "system")
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_SECRET", "secret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms:8080")


@pytest.mark.usefixtures("system_credentials")
@pytest.mark.parametrize(
    "server", ["http://gms:8080", "http://gms:8080/", "http://GMS:8080"]
)
def test_system_credentials_sent_to_configured_server(server: str) -> None:
    emitter = DataHubRestEmitter(gms_server=server)
    assert emitter._session.headers.get("Authorization") == "Basic system:secret"


@pytest.mark.usefixtures("system_credentials")
@pytest.mark.parametrize(
    "server", ["http://other:8080", "http://gms:9090", "https://other.example"]
)
def test_system_credentials_not_sent_to_other_server(server: str) -> None:
    emitter = DataHubRestEmitter(gms_server=server)
    assert "Authorization" not in emitter._session.headers


@pytest.mark.usefixtures("system_credentials")
def test_system_credentials_not_sent_without_configured_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DATAHUB_GMS_URL")
    emitter = DataHubRestEmitter(gms_server="http://gms:8080")
    assert "Authorization" not in emitter._session.headers


@pytest.mark.usefixtures("system_credentials")
def test_explicit_token_sent_to_any_server() -> None:
    emitter = DataHubRestEmitter(gms_server="http://other:8080", token="tok")
    assert emitter._session.headers.get("Authorization") == "Bearer tok"


@pytest.mark.usefixtures("system_credentials")
def test_server_from_env_gets_system_credentials() -> None:
    emitter = DataHubRestEmitter(gms_server="__from_env__")
    assert emitter._session.headers.get("Authorization") == "Basic system:secret"


@pytest.mark.usefixtures("system_credentials")
def test_graph_follows_the_same_rule() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://gms:8080"))
    assert graph._session.headers.get("Authorization") == "Basic system:secret"
    other = DataHubGraph(DatahubClientConfig(server="http://other:8080"))
    assert "Authorization" not in other._session.headers


def test_emitter_env_oauth_wins_over_system_client(monkeypatch):
    # Both DATAHUB_AUTH_TYPE and the system client credentials set, host matches:
    # env OAuth is used and the system Basic header is not sent (same precedence
    # as load_client_config).
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_ID", "sys")
    monkeypatch.setenv("DATAHUB_SYSTEM_CLIENT_SECRET", "sys-secret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms:8080")
    emitter = DataHubRestEmitter(gms_server="http://gms:8080")
    assert isinstance(emitter._session.auth, TokenProviderAuth)
    assert "Authorization" not in emitter._session.headers
