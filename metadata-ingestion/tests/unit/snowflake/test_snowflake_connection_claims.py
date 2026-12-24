import json
import pathlib
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

import pytest
from snowflake.connector.errors import OperationalError, ProgrammingError

from datahub.ingestion.connection_registry.claim_report import (
    ConnectionClaimReport,
)
from datahub.ingestion.source.snowflake.snowflake_connection import (
    SnowflakePermissionError,
)
from datahub.ingestion.source.snowflake.snowflake_connection_claims import (
    build_snowflake_connection_claims,
)
from tests.unit.snowflake.conftest import make_v2_config

# The accounts in the shared normalizer spec carry the connector's inputs and the claims
# it must make; test_namespace.py checks every consumer form against the same claims.
_VECTORS = json.loads(
    (
        pathlib.Path(__file__).parents[1]
        / "connection_registry"
        / "namespace_test_vectors.json"
    ).read_text()
)
_ACCOUNTS: List[Dict[str, Any]] = [a for a in _VECTORS["accounts"] if "snowflake" in a]


def _connection(producer: Dict[str, Any]) -> MagicMock:
    identity = producer["identity"]
    hosts: Optional[List[str]] = producer["hosts"]

    def query(sql: str) -> List[Dict[str, str]]:
        if "ALLOWLIST" in sql:
            if hosts is None:
                raise Exception("Insufficient privileges")
            types = ["SNOWFLAKE_DEPLOYMENT", "SNOWFLAKE_DEPLOYMENT_REGIONLESS"]
            entries = [
                {"host": h, "port": 443, "type": t}
                for h, t in zip(hosts, types, strict=True)
            ]
            entries.append(
                {"host": "ocsp.snowflakecomputing.com", "type": "OCSP_CACHE"}
            )
            return [{"ALLOWLIST": json.dumps(entries)}]
        if identity is None:
            raise Exception("Insufficient privileges")
        return [
            {
                "ORG_NAME": identity["org"],
                "ACCOUNT_NAME": identity["accountName"],
                "ACCOUNT_LOCATOR": identity["locator"],
                "REGION": identity["region"],
            }
        ]

    connection = MagicMock()
    connection.query.side_effect = query
    return connection


@pytest.mark.parametrize("account", _ACCOUNTS, ids=[a["name"] for a in _ACCOUNTS])
def test_connector_claims_the_accounts_claim_set(account: Dict[str, Any]) -> None:
    producer = account["snowflake"]
    config = make_v2_config(account_id=producer["accountId"])

    claims = build_snowflake_connection_claims(
        config, _connection(producer), ConnectionClaimReport()
    )

    assert sorted(c.key.namespace for c in claims) == sorted(account["claims"])


def test_claims_carry_instance_env_and_fingerprints() -> None:
    account = next(a for a in _ACCOUNTS if a["snowflake"]["identity"] is not None)
    producer = account["snowflake"]
    config = make_v2_config(
        account_id=producer["accountId"], platform_instance="prod_a", env="DEV"
    )

    claims = build_snowflake_connection_claims(
        config, _connection(producer), ConnectionClaimReport()
    )

    assert {(c.instance, c.env) for c in claims} == {("prod_a", "DEV")}
    assert claims[0].fingerprints == [
        "snowflake:account:acme.prod",
        "snowflake:locator:xy12345",
    ]


def test_identity_failure_claims_without_fingerprints() -> None:
    config = make_v2_config(account_id="acme_prod")
    producer = {"identity": None, "hosts": None}

    report = ConnectionClaimReport()

    claims = build_snowflake_connection_claims(config, _connection(producer), report)

    assert [c.key.namespace for c in claims] == ["snowflake://acme-prod"]
    assert claims[0].instance is None
    assert claims[0].fingerprints == []
    # The aliases it could not read must not look abandoned to the release step.
    assert report.claims_incomplete is not None


def _failing_identity(error: Exception) -> MagicMock:
    def query(sql: str) -> List[Dict[str, str]]:
        if "ALLOWLIST" in sql:
            return [{"ALLOWLIST": "[]"}]
        raise error

    connection = MagicMock()
    connection.query.side_effect = query
    return connection


@pytest.mark.parametrize(
    "error",
    [
        SnowflakePermissionError("Insufficient privileges to operate on account"),
        ProgrammingError(
            "SQL compilation error: Unknown function CURRENT_ORGANIZATION_NAME",
            errno=2140,
            sqlstate="42601",
        ),
    ],
    ids=["no-privilege", "unknown-function"],
)
def test_an_identity_the_role_can_never_read_leaves_the_run_complete(
    error: Exception,
) -> None:
    # The same error comes back on every run, so marking the run incomplete would stop
    # this recipe from ever releasing an account alias it no longer connects with.
    report = ConnectionClaimReport()

    claims = build_snowflake_connection_claims(
        make_v2_config(account_id="acme_prod"), _failing_identity(error), report
    )

    assert [c.key.namespace for c in claims] == ["snowflake://acme-prod"]
    assert report.claims_incomplete is None


@pytest.mark.parametrize(
    "error",
    [
        OperationalError("connection reset"),
        # The cursor raises ProgrammingError for any failed query, a timeout included.
        ProgrammingError(
            "Statement reached its statement or warehouse timeout",
            errno=630,
            sqlstate="57014",
        ),
    ],
    ids=["connection-reset", "timeout"],
)
def test_an_identity_read_that_may_succeed_next_time_marks_the_run_incomplete(
    error: Exception,
) -> None:
    report = ConnectionClaimReport()

    build_snowflake_connection_claims(
        make_v2_config(account_id="acme_prod"), _failing_identity(error), report
    )

    assert report.claims_incomplete is not None


def test_an_account_without_organization_functions_still_claims_its_locator() -> None:
    def query(sql: str) -> List[Dict[str, str]]:
        if "ALLOWLIST" in sql:
            raise SnowflakePermissionError("Insufficient privileges")
        if "ORGANIZATION" in sql:
            raise ProgrammingError(
                "SQL compilation error: Unknown function CURRENT_ORGANIZATION_NAME",
                errno=2140,
                sqlstate="42601",
            )
        return [{"ACCOUNT_LOCATOR": "XY12345", "REGION": "AWS_US_EAST_1"}]

    connection = MagicMock()
    connection.query.side_effect = query
    report = ConnectionClaimReport()

    claims = build_snowflake_connection_claims(
        make_v2_config(account_id="acme_prod"), connection, report
    )

    # Tableau and Looker may connect by the locator, which only this query names.
    assert "snowflake://xy12345.us-east-1.aws" in [c.key.namespace for c in claims]
    assert claims[0].fingerprints == ["snowflake:locator:xy12345"]
    assert report.claims_incomplete is None
