"""Connection claims for a Glue Data Catalog: one per account and region."""

import logging
from typing import Callable, List, Optional

from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key

logger = logging.getLogger(__name__)


def build_glue_catalog_claims(
    *,
    region: Optional[str],
    catalog_id: Optional[str],
    read_account_id: Callable[[], Optional[str]],
    arn_partition: Callable[[str], str],
    platform_instance: Optional[str],
    env: str,
    report: ConnectionClaimReport,
) -> List[ConnectionClaim]:
    """Claims ``glue://{region}:{account}``, the key a consumer derives from a Glue ARN
    in an OpenLineage event. The account is ``catalog_id``, else the caller's own
    account from STS; without one nothing is claimed and the report says why.

    A catalog that could not be identified is reported as incomplete, not skipped: the
    failure can be transient (STS), and an empty claim set would otherwise retire the
    claim an earlier run of this pipeline made."""
    account = catalog_id
    if not account:
        try:
            account = read_account_id()
        except Exception as e:
            logger.info(f"Could not read the AWS account id from STS: {e}")
    if not region or not account:
        report.claims_incomplete = (
            "Could not determine the Glue catalog's region and account (set "
            "catalog_id, or allow sts:GetCallerIdentity): it was not claimed."
        )
        return []
    key = make_connection_key(f"glue://{region}:{account}")
    if key is None:
        report.claims_incomplete = (
            f"The Glue catalog in {region} for account {account} has no connection "
            "key: it was not claimed."
        )
        return []
    arn = f"arn:{arn_partition(region)}:glue:{region}:{account}:catalog"
    return [
        ConnectionClaim(
            key=key,
            instance=platform_instance,
            env=env,
            fingerprints=(f"glue:catalog:{arn}".lower(),),
        )
    ]
