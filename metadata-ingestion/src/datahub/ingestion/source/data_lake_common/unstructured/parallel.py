from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Callable, Deque, Generator, Iterable, TypeVar

T = TypeVar("T")
R = TypeVar("R")


def ordered_parallel_map(
    fn: Callable[[T], R], items: Iterable[T], max_workers: int
) -> Generator[R, None, None]:
    """`map(fn, items)` on `max_workers` threads, yielding in input order. At
    most twice `max_workers` results wait to be consumed, so memory stays
    bounded however many items there are."""
    if max_workers == 1:
        yield from map(fn, items)
        return
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        pending: Deque["Future[R]"] = deque()
        for item in items:
            pending.append(executor.submit(fn, item))
            if len(pending) >= 2 * max_workers:
                yield pending.popleft().result()
        while pending:
            yield pending.popleft().result()
