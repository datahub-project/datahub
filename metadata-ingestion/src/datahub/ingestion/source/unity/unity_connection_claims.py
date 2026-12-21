"""Connection claims for a Databricks workspace."""

from typing import List, Optional

from datahub.ingestion.connection_registry.claim_report import ConnectionClaimReport
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    make_fingerprint,
    read_fingerprint_or_report,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.source.unity.config import UnityCatalogSourceConfig
from datahub.ingestion.source.unity.proxy import UnityCatalogApiProxy


def build_unity_workspace_claims(
    config: UnityCatalogSourceConfig,
    proxy: UnityCatalogApiProxy,
    report: ConnectionClaimReport,
) -> List[ConnectionClaim]:
    """Claims the workspace host. Several workspaces can share one metastore, and each
    workspace's recipe claims its own host; the metastore id is the fingerprint that
    recognizes the workspace after a URL change."""
    key = make_connection_key(config.workspace_url, platform="databricks")
    if key is None:
        return []

    def read_metastore_id() -> Optional[str]:
        metastore = proxy.assigned_metastore()
        if metastore and metastore.metastore_id:
            return make_fingerprint("databricks:metastore", metastore.metastore_id)
        return None

    return [
        ConnectionClaim(
            key=key,
            instance=config.platform_instance,
            env=config.env,
            fingerprints=read_fingerprint_or_report(
                report, "the assigned metastore", read_metastore_id
            ),
        )
    ]
