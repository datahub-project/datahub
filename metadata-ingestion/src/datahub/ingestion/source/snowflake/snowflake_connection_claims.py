import json
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from snowflake.connector.errors import ProgrammingError

from datahub.ingestion.connection_registry.claim_report import (
    ConnectionClaimReport,
)
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    make_fingerprint,
)
from datahub.ingestion.connection_registry.namespace import (
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.source.snowflake.snowflake_config import SnowflakeV2Config
from datahub.ingestion.source.snowflake.snowflake_connection import (
    SnowflakeConnection,
    SnowflakePermissionError,
)

logger = logging.getLogger(__name__)

_PLATFORM = "snowflake"

_ACCOUNT_IDENTITY_QUERY = (
    "select CURRENT_ORGANIZATION_NAME() as ORG_NAME, "
    "CURRENT_ACCOUNT_NAME() as ACCOUNT_NAME"
)
# On its own: an account without the organization functions fails the query above, and
# still has a locator.
_ACCOUNT_LOCATOR_QUERY = (
    "select CURRENT_ACCOUNT() as ACCOUNT_LOCATOR, CURRENT_REGION() as REGION"
)
_ALLOWLIST_QUERY = "select SYSTEM$ALLOWLIST() as ALLOWLIST"
# The account's own URLs: the locator host and the org-account host.
_ALLOWLIST_ACCOUNT_HOST_TYPES = frozenset(
    {"SNOWFLAKE_DEPLOYMENT", "SNOWFLAKE_DEPLOYMENT_REGIONLESS"}
)
_OPENLINEAGE_CLOUDS = ("aws", "gcp", "azure")


@dataclass
class _AccountIdentity:
    org: Optional[str] = None
    account_name: Optional[str] = None
    locator: Optional[str] = None
    region: Optional[str] = None
    hosts: List[str] = field(default_factory=list)


# Snowflake error codes for a function the account does not have and for a missing
# privilege. The cursor raises ProgrammingError for every failed query, a cancelled or
# timed-out one too, so the class alone says nothing about the next run.
_UNKNOWN_FUNCTION = 2140
_INSUFFICIENT_PRIVILEGES = 3001


def _fails_every_run(error: Exception) -> bool:
    """A missing privilege or a function the account does not have fails the same way
    on every run. Such a run is still complete: marking it incomplete would stop the
    recipe from ever releasing an alias it no longer connects with. Anything else, such
    as a dropped connection or a timeout, may succeed next time."""
    if isinstance(error, SnowflakePermissionError):
        return True
    return isinstance(error, ProgrammingError) and error.errno in (
        _UNKNOWN_FUNCTION,
        _INSUFFICIENT_PRIVILEGES,
    )


def _read_account_identity(
    connection: SnowflakeConnection, report: ConnectionClaimReport
) -> _AccountIdentity:
    """A read that fails leaves the claim set short of some account identifiers. Unless
    it fails the same way every run, the run is marked incomplete and retires nothing
    it did not present."""
    identity = _AccountIdentity()
    problems: List[str] = []
    try:
        for row in connection.query(_ACCOUNT_IDENTITY_QUERY):
            identity.org = row["ORG_NAME"]
            identity.account_name = row["ACCOUNT_NAME"]
    except Exception as e:
        # Older accounts and some roles cannot call the organization functions. The
        # claim still goes ahead for the account id the recipe connects with.
        logger.info(f"Could not read the Snowflake account identity: {e}")
        if not _fails_every_run(e):
            problems.append(
                "Could not read the account identity (CURRENT_ORGANIZATION_NAME, "
                f"CURRENT_ACCOUNT_NAME): {e}"
            )
    try:
        for row in connection.query(_ACCOUNT_LOCATOR_QUERY):
            identity.locator = row["ACCOUNT_LOCATOR"]
            identity.region = row["REGION"]
    except Exception as e:
        logger.info(f"Could not read the Snowflake account locator: {e}")
        if not _fails_every_run(e):
            problems.append(
                f"Could not read the account locator (CURRENT_ACCOUNT, CURRENT_REGION): {e}"
            )
    try:
        for row in connection.query(_ALLOWLIST_QUERY):
            entries: List[Dict[str, object]] = json.loads(row["ALLOWLIST"])
            identity.hosts = [
                str(entry["host"])
                for entry in entries
                if entry.get("type") in _ALLOWLIST_ACCOUNT_HOST_TYPES
            ]
    except Exception as e:
        logger.info(f"Could not read the Snowflake account hosts: {e}")
        if not _fails_every_run(e):
            problems.append(f"Could not read SYSTEM$ALLOWLIST: {e}")
    if problems:
        report.claims_incomplete = " ".join(problems)
    return identity


def _locator_identifier(locator: str, region: str) -> Optional[str]:
    """``{locator}.{region}.{cloud}`` from ``CURRENT_REGION()``, for when the
    allowlist is not readable.

    ``AWS_US_EAST_1`` maps to ``us-east-1.aws`` and ``GCP_EUROPE_WEST2`` to
    ``europe-west2.gcp``. Azure region ids are not derivable from the region name
    (``AZURE_EASTUS2`` is ``east-us-2``), so Azure relies on the allowlist.
    """
    # Accounts in a region group report e.g. PUBLIC.AWS_US_EAST_1.
    cloud, _, name = region.rsplit(".", 1)[-1].lower().partition("_")
    if cloud not in ("aws", "gcp") or not name:
        return None
    return f"{locator}.{name.replace('_', '-')}.{cloud}"


def _openlineage_account(account: str) -> Optional[str]:
    """The account as the Airflow OpenLineage provider writes it in a namespace, or
    None when that spelling is not this account's to claim.

    Mirrors ``fix_account_name`` in ``airflow.providers.snowflake.utils.openlineage``,
    quirks included: a name that contains a cloud name is split around it. Events
    carry these spellings, so the account claims them too. The provider also writes a
    bare locator as ``{locator}.us-west-1.aws``, although Snowflake's default region is
    us-west-2. That is not claimed: locators are unique only within a region, so it
    is also the real key of a us-west-1 account with the same locator, and claiming it
    would resolve that account's datasets to this one's instance.
    """
    if not any(c in account for c in "-_"):
        return None
    if "." in account:
        parts = account.split(".")
        if len(parts) == 2:
            return f"{account}.aws"
        # The provider keeps three parts and drops the rest, compliance included.
        return ".".join(parts[:3])
    cloud = next((c for c in _OPENLINEAGE_CLOUDS if c in account), "")
    if not cloud:
        return account
    before, after = account.split(cloud)[:2]
    region = after.strip("-_.").replace("_", "-")
    if not region:
        return account
    return f"{before.strip('-_.')}.{region}.{cloud}"


def build_snowflake_connection_claims(
    config: SnowflakeV2Config,
    connection: SnowflakeConnection,
    report: ConnectionClaimReport,
) -> List[ConnectionClaim]:
    """Claims every form of the account identifier a consumer may see.

    Tableau and Looker see a URL host, which can be the locator or the org-account
    form, and OpenLineage producers write either one in their own spelling. None of
    these match each other as strings, so the account claims each of them.
    """
    identity = _read_account_identity(connection, report)
    fingerprints = []
    if identity.org and identity.account_name:
        fingerprints.append(
            make_fingerprint(
                "snowflake:account", f"{identity.org}.{identity.account_name}"
            )
        )
    if identity.locator:
        fingerprints.append(make_fingerprint("snowflake:locator", identity.locator))

    identifiers = [config.account_id, *identity.hosts]
    if identity.org and identity.account_name:
        identifiers.append(f"{identity.org}-{identity.account_name}")
    if identity.locator and identity.region and not identity.hosts:
        locator_identifier = _locator_identifier(identity.locator, identity.region)
        if locator_identifier:
            identifiers.append(locator_identifier)

    keys: Dict[str, ConnectionKey] = {}
    for identifier in identifiers:
        key = make_connection_key(identifier, platform=_PLATFORM)
        if key is None:
            continue
        keys.setdefault(key.id, key)
        account = key.namespace.split("://", 1)[1]
        ol_account = _openlineage_account(account)
        ol_key = (
            make_connection_key(ol_account, platform=_PLATFORM) if ol_account else None
        )
        if ol_key is not None:
            keys.setdefault(ol_key.id, ol_key)

    return [
        ConnectionClaim(
            key=key,
            instance=config.platform_instance,
            env=config.env,
            fingerprints=fingerprints,
        )
        for key in keys.values()
    ]
