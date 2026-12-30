from typing import Iterable, Iterator, Optional, TypeVar

from datahub.ingestion.api.source import SourceReport

T = TypeVar("T")

# Everything here ends in report.failure, never a warning: only a failure makes
# StaleEntityRemovalHandler carry the previous run's URNs forward instead of
# soft-deleting the documents this run did not see.


def report_limit_reached(
    report: SourceReport,
    setting: str,
    limit: int,
    exc: Optional[BaseException] = None,
) -> None:
    report.failure(
        title="Document limit reached",
        message="The run stopped at a configured limit, so some documents were not "
        "ingested and stale-entity removal is skipped. Raise the limit, or run again "
        "if unchanged documents do not count towards it.",
        context=f"{setting}={limit}",
        exc=exc,
    )


def guard_listing(
    report: SourceReport, items: Iterable[T], context: str
) -> Iterator[T]:
    """Yield `items`; if listing them raises, report a failure and end the listing.

    Only errors from the listing itself are caught. An error the caller raises while
    handling an item propagates as usual.
    """
    try:
        yield from items
    except Exception as e:
        report.failure(
            title="Listing incomplete",
            message="The source could not be listed completely. Documents that were not "
            "listed were not ingested, and stale-entity removal is skipped for this run.",
            context=context,
            exc=e,
        )


def cap_listing(
    report: SourceReport, items: Iterable[T], limit: int, setting: str
) -> Iterator[T]:
    """Yield at most `limit` items, reporting a failure only if there were more.

    A `limit` of 0 or less disables the cap.
    """
    for count, item in enumerate(items):
        if 0 < limit <= count:
            report_limit_reached(report, setting=setting, limit=limit)
            return
        yield item
