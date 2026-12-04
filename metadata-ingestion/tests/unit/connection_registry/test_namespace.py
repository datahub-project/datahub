import json
import pathlib
from typing import Any, Dict, List

import pytest

from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
    normalize_namespace,
)

_VECTORS = json.loads(
    (pathlib.Path(__file__).parent / "namespace_test_vectors.json").read_text()
)
_NAMESPACES: List[Dict[str, Any]] = _VECTORS["namespaces"]
_KEYS: List[Dict[str, Any]] = _VECTORS["keys"]
_ACCOUNTS: List[Dict[str, Any]] = _VECTORS["accounts"]


def test_vectors_match_normalizer_version() -> None:
    assert _VECTORS["normalizerVersion"] == NORMALIZER_VERSION


@pytest.mark.parametrize(
    "vector",
    _NAMESPACES,
    ids=[f"{v['input']}|{v.get('platform')}" for v in _NAMESPACES],
)
def test_normalize_namespace(vector: Dict[str, Any]) -> None:
    assert (
        normalize_namespace(vector["input"], vector.get("platform"))
        == vector["expected"]
    )


@pytest.mark.parametrize("vector", _KEYS, ids=[v["id"][:8] for v in _KEYS])
def test_key_id_matches_server_hash(vector: Dict[str, Any]) -> None:
    # The same ids are asserted by DataPlatformConnectionClaimValidatorTest in GMS.
    key = ConnectionKey(vector["platform"], vector["namespace"], vector.get("scope"))
    assert key.id == vector["id"]
    assert key.urn == f"urn:li:dataPlatformConnection:{vector['id']}"


@pytest.mark.parametrize("account", _ACCOUNTS, ids=[a["name"] for a in _ACCOUNTS])
def test_every_form_consumers_see_lands_on_a_claim(account: Dict[str, Any]) -> None:
    claims = account["claims"]
    for claim in claims:
        # A claim is already canonical, or two producers would claim one account twice.
        assert normalize_namespace(claim, account["platform"]) == claim
    for seen in account["seen"]:
        assert normalize_namespace(seen, account["platform"]) in claims, seen


def test_every_snowflake_url_form_maps_to_one_key() -> None:
    forms = [
        "ACME_PROD",
        "acme-prod.snowflakecomputing.com",
        "https://acme-prod.privatelink.snowflakecomputing.com/",
        "snowflake://acme-prod",
    ]
    keys = [make_connection_key(form, platform="snowflake") for form in forms]
    assert None not in keys
    assert len({key.id for key in keys if key is not None}) == 1


def test_scope_is_case_insensitive_and_changes_the_key() -> None:
    unscoped = make_connection_key("pg.internal", platform="postgres")
    scoped_upper = make_connection_key("pg.internal", platform="postgres", scope="APP")
    scoped_lower = make_connection_key("pg.internal", platform="postgres", scope="app")
    assert (
        unscoped is not None and scoped_upper is not None and scoped_lower is not None
    )
    assert scoped_upper.id == scoped_lower.id
    assert scoped_upper.id != unscoped.id
    assert scoped_upper.unscoped() == unscoped
