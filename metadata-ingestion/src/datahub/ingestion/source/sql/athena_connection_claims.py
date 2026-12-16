"""Connection claims for Athena: one for the account and region, one for the region's
endpoint.

An Athena ARN (``arn:aws:athena:{region}:{account}:...``) names the account, so a
consumer that has one builds ``athena://{region}:{account}``. A consumer that only has a
JDBC URL or OpenLineage namespace sees ``athena.{region}.amazonaws.com``, which every
account in the region shares. That key is claimed too: when two accounts in a region
use different instances, the conflict rule turns it off rather than resolving to either.
"""

import logging
import re
from typing import Callable, List, Optional

from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key

logger = logging.getLogger(__name__)

_ROLE_ARN_ACCOUNT = re.compile(r"^arn:[^:]+:iam::([0-9]{12}):", re.ASCII)


def read_athena_account(
    read_account_id: Callable[[], Optional[str]], role_arn: Optional[str]
) -> Optional[str]:
    """The account Athena queries run in. ``read_account_id`` asks STS through the
    connection's own session, which carries every credential setting the recipe passed
    (``aws_role_arn``, or a ``role_arn`` or profile in ``options.connect_args``); it
    returns None when there is no session. Only then is the account of ``aws_role_arn``
    used. None when neither is known, or when STS fails: guessing from the recipe could
    name another account than the one the tables are read from."""
    try:
        account = read_account_id()
    except Exception as e:
        logger.info(f"Could not read the AWS account id from STS: {e}")
        return None
    if account:
        return account
    if role_arn:
        match = _ROLE_ARN_ACCOUNT.match(role_arn)
        if match:
            return match.group(1)
    return None


def build_athena_claims(
    *,
    region: str,
    account: Optional[str],
    platform_instance: Optional[str],
    env: str,
    report: ConnectionClaimReport,
) -> List[ConnectionClaim]:
    """Without the account nothing is claimed: a claim on the region endpoint alone could
    not be told apart from another account's. The run is reported as incomplete, not
    empty, so a transient STS failure does not retire an earlier run's claims."""
    if not account:
        report.claims_incomplete = (
            "Could not determine the AWS account Athena runs in (allow "
            "sts:GetCallerIdentity for the credentials the recipe uses): Athena was not "
            "claimed."
        )
        return []
    keys = [
        make_connection_key(f"arn:aws:athena:{region}:{account}"),
        make_connection_key(f"athena.{region}.amazonaws.com", "athena"),
    ]
    fingerprints = (f"aws:account:{account}",)
    return [
        ConnectionClaim(
            key=key, instance=platform_instance, env=env, fingerprints=fingerprints
        )
        for key in keys
        if key is not None
    ]
