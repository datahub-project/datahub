from typing import Optional

from datahub.ingestion.api.source import SourceReport


def report_limit_reached(
    report: SourceReport,
    setting: str,
    limit: int,
    exc: Optional[BaseException] = None,
) -> None:
    # A failure, never a warning: only a failure makes StaleEntityRemovalHandler carry
    # the previous run's URNs forward instead of soft-deleting the documents this run
    # did not see.
    report.failure(
        title="Document limit reached",
        message="The run stopped at a configured limit, so some documents were not "
        "ingested and stale-entity removal is skipped. Raise the limit, or run again "
        "if unchanged documents do not count towards it.",
        context=f"{setting}={limit}",
        exc=exc,
    )
