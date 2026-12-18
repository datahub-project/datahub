"""Report classes for Fabric clients."""

from dataclasses import dataclass, field

from datahub.ingestion.api.source import SourceReport
from datahub.utilities.lossy_collections import LossyList


@dataclass
class FabricClientReport:
    """Report for Fabric REST API client operations.

    Tracks metrics for API calls, errors, and other client-level operations.
    This can be aggregated into workload-specific source reports.
    """

    request_count: int = 0
    error_count: int = 0
    # The admin item API refused or throttled the caller, so owner lookups
    # stopped using it.
    admin_owner_lookup_denied: bool = False
    api_parse_failures: LossyList[str] = field(default_factory=LossyList)

    def report_request(self) -> None:
        """Track a successful API request."""
        self.request_count += 1

    def report_error(self) -> None:
        """Track an API error."""
        self.error_count += 1

    def report_parse_failure(self, context: str) -> None:
        """Track an API response that couldn't be parsed due to missing/unexpected fields."""
        self.api_parse_failures.append(context)


def report_owner_lookup_gaps(
    source_report: SourceReport, client_report: FabricClientReport
) -> None:
    if client_report.admin_owner_lookup_denied:
        source_report.warning(
            title="Owner Lookup Needs Fabric Admin API Access",
            message=(
                "Items without a default identity have no owner, because the "
                "Fabric admin item API refused or throttled the caller. Reading "
                "their creators needs Tenant.Read.All with Fabric administrator "
                "rights, within the admin API rate limit."
            ),
        )
