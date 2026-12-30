from typing import Iterator, List

import pytest

from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.source.documents.kit.listing_guard import (
    cap_listing,
    guard_listing,
)


def failing_listing() -> Iterator[int]:
    yield 1
    raise ConnectionError("page 2 unavailable")


def test_failed_listing_keeps_what_was_listed_and_reports_a_failure() -> None:
    report = SourceReport()
    assert list(guard_listing(report, failing_listing(), context="site=a")) == [1]
    assert [f.title for f in report.failures] == ["Listing incomplete"]


def test_error_while_handling_an_item_is_not_a_listing_failure() -> None:
    report = SourceReport()
    with pytest.raises(ValueError):
        for _ in guard_listing(report, iter([1, 2]), context="site=a"):
            raise ValueError("bad item")
    assert not report.failures


@pytest.mark.parametrize(
    "limit,expected,capped",
    [
        (2, [1, 2], True),
        # Exactly at the limit nothing was left out, so stale removal may run.
        (3, [1, 2, 3], False),
        (0, [1, 2, 3], False),
        (-1, [1, 2, 3], False),
    ],
)
def test_cap_fails_only_when_items_were_left_out(
    limit: int, expected: List[int], capped: bool
) -> None:
    report = SourceReport()
    items = cap_listing(report, iter([1, 2, 3]), limit=limit, setting="max_files")
    assert list(items) == expected
    assert bool(report.failures) is capped
