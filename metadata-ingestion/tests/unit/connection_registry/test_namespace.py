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
from tests.unit.connection_registry.normalizer_corpus import build_corpus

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


def test_no_vector_lets_a_credential_into_a_key() -> None:
    # Vectors write credentials as etl_user / etl_pass. A key is stored in clear text on
    # the claim, so no expected key may carry either, whatever the address looks like.
    with_credentials = [
        v for v in _NAMESPACES if "etl_user" in v["input"] or "etl_pass" in v["input"]
    ]
    assert len(with_credentials) >= 10
    for vector in with_credentials:
        key = vector["expected"] or ""
        assert "etl_user" not in key and "etl_pass" not in key, vector


@pytest.mark.parametrize("vector", _KEYS, ids=[v["id"][:8] for v in _KEYS])
def test_key_id_matches_server_hash(vector: Dict[str, Any]) -> None:
    # The same ids are asserted by DataPlatformConnectionClaimValidatorTest in GMS.
    key = ConnectionKey(vector["platform"], vector["namespace"])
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


def test_every_database_on_a_server_shares_its_key() -> None:
    # A platform instance is the server; dataset names already tell its databases apart.
    app = make_connection_key("jdbc:postgresql://pg.internal:5432/app")
    billing = make_connection_key("jdbc:postgresql://pg.internal:5432/billing")
    server = make_connection_key("pg.internal", platform="postgres")
    assert app is not None and app == billing == server


@pytest.mark.parametrize(
    "address",
    [
        "mysql://db.example.com:" + "9" * 5000,
        "sqlserver://db.example.com;portNumber=" + "9" * 5000,
    ],
)
def test_a_port_too_long_to_read_gets_no_key(address: str) -> None:
    assert normalize_namespace(address) is None


def test_the_differential_corpus_is_current() -> None:
    # ConnectionKeysTest holds the Java normalizer to this file, so it must be what
    # the Python normalizer gives for exactly the generator's inputs.
    recorded = json.loads(
        (pathlib.Path(__file__).parent / "normalizer_corpus.json").read_text()
    )
    assert [(v["input"], v["platform"]) for v in recorded] == build_corpus()
    for vector in recorded:
        assert (
            normalize_namespace(vector["input"], vector["platform"])
            == vector["expected"]
        ), vector
