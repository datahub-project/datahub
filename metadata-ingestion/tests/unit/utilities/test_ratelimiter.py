import logging
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace
from typing import Callable, Dict, Iterator, List, Optional

import pytest
import time_machine

from datahub.utilities import ratelimiter as ratelimiter_module
from datahub.utilities.ratelimiter import (
    DailyCallBudget,
    DailyCallBudgetExceeded,
    RateLimiter,
    TokenBucket,
)


def _make_deterministic_sleep(
    clock: List[float], sleep_calls: List[float]
) -> Callable[[float], None]:
    """Return a ``time.sleep`` replacement that records the requested sleep and
    advances the fake ``clock`` by the same amount, so the wait math is
    exercised without real sleeping."""

    def _sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        clock[0] += seconds

    return _sleep


def test_rate_is_limited():
    MAX_CALLS_PER_SEC = 5
    TOTAL_CALLS = 18
    actual_calls: Dict[float, int] = defaultdict(int)

    ratelimiter = RateLimiter(max_calls=MAX_CALLS_PER_SEC, period=1)
    for _ in range(TOTAL_CALLS):
        with ratelimiter:
            actual_calls[datetime.now().replace(microsecond=0).timestamp()] += 1

    assert len(actual_calls) == round(TOTAL_CALLS / MAX_CALLS_PER_SEC)
    assert all(calls <= MAX_CALLS_PER_SEC for calls in actual_calls.values())
    assert sum(actual_calls.values()) == TOTAL_CALLS


def test_concurrent_calls_stay_within_window() -> None:
    max_calls = 10
    period = 0.5
    total_calls = 40
    limiter = RateLimiter(max_calls=max_calls, period=period)
    arrivals: List[float] = []

    def call(index: int) -> None:
        with limiter:
            # A request can reach the server anywhere inside the call: early for
            # odd calls, late for even ones.
            if index % 2:
                arrivals.append(time.monotonic())
                time.sleep(0.02)
            else:
                time.sleep(0.02)
                arrivals.append(time.monotonic())

    with ThreadPoolExecutor(max_workers=4) as pool:
        for future in [pool.submit(call, i) for i in range(total_calls)]:
            future.result()

    # Exact, no margin: a call's slot is held from its start to a period after
    # its end, so max_calls + 1 arrivals never fit inside one period.
    arrivals.sort()
    assert len(arrivals) == total_calls
    for i in range(total_calls - max_calls):
        assert arrivals[i + max_calls] - arrivals[i] >= period


def _use_fake_time(
    monkeypatch: pytest.MonkeyPatch,
    clock: List[float],
    sleep: Callable[[float], None],
    wall: Optional[List[float]] = None,
) -> None:
    fake_time = SimpleNamespace(monotonic=lambda: clock[0], sleep=sleep)
    if wall is not None:
        fake_time.time = lambda: wall[0]
    monkeypatch.setattr(ratelimiter_module, "time", fake_time)


@contextmanager
def _slot_held_on_another_thread(limiter: RateLimiter) -> Iterator[None]:
    """Hold one slot of the limiter, on a thread of its own, for the block."""
    entered = threading.Event()
    release = threading.Event()

    def hold() -> None:
        with limiter:
            entered.set()
            release.wait(5)

    holder = threading.Thread(target=hold)
    holder.start()
    assert entered.wait(5)
    try:
        yield
    finally:
        release.set()
        holder.join(5)


class _WouldSleep(Exception):
    pass


def test_calls_in_flight_count_against_the_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep_calls: List[float] = []

    def stop_at_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        raise _WouldSleep

    _use_fake_time(monkeypatch, [1000.0], stop_at_sleep)
    limiter = RateLimiter(max_calls=2, period=10)

    # Two calls in flight: neither has exited yet.
    with _slot_held_on_another_thread(limiter), _slot_held_on_another_thread(limiter):
        with pytest.raises(_WouldSleep), limiter:
            pass
    assert sleep_calls == [10]


def test_frozen_clock_sleeps_once_then_proceeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep_calls: List[float] = []

    def sleep_unless_looping(seconds: float) -> None:
        sleep_calls.append(seconds)
        # Fail instead of hanging if a call keeps waiting on a clock that never moves.
        assert len(sleep_calls) < 3

    _use_fake_time(monkeypatch, [1000.0], sleep_unless_looping)
    limiter = RateLimiter(max_calls=1, period=10)

    with limiter:
        pass
    assert sleep_calls == []
    with limiter:
        pass
    assert sleep_calls == [10]


def test_short_wake_waits_again(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    def sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        # The first wake is early: the clock moves, but by half of the request.
        clock[0] += seconds / 2 if len(sleep_calls) == 1 else seconds

    _use_fake_time(monkeypatch, clock, sleep)
    limiter = RateLimiter(max_calls=1, period=10)

    with limiter:
        pass
    with limiter:
        pass
    assert sleep_calls == [10, 5]


def test_wait_lasts_until_the_oldest_call_leaves_the_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    def stop_at_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        raise _WouldSleep

    _use_fake_time(monkeypatch, clock, stop_at_sleep)
    limiter = RateLimiter(max_calls=3, period=10)

    for _ in range(3):
        with limiter:
            pass
        clock[0] += 1
    clock[0] += 2  # now 1005; calls started at 1000, 1001 and 1002
    with pytest.raises(_WouldSleep), limiter:
        pass
    assert sleep_calls == [5]


def test_clock_that_has_not_moved_forward_after_a_sleep_lets_the_call_proceed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    def sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        # Fail instead of hanging if the call keeps waiting.
        assert len(sleep_calls) < 3
        # A clock that went backwards has not moved forward either.
        clock[0] -= 10

    _use_fake_time(monkeypatch, clock, sleep)
    limiter = RateLimiter(max_calls=1, period=10)

    with limiter:
        pass
    with limiter:
        pass
    assert sleep_calls == [10]


def test_window_overfilled_by_a_frozen_clock_drains_once_the_clock_moves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    def sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        assert len(sleep_calls) < 3

    _use_fake_time(monkeypatch, clock, sleep)
    limiter = RateLimiter(max_calls=1, period=10)

    # The second call proceeds after one sleep, so two starts share an instant.
    with limiter:
        pass
    with limiter:
        pass
    assert sleep_calls == [10]

    clock[0] += 20
    with limiter:
        pass
    assert sleep_calls == [10]


def test_lock_is_released_during_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []
    lock_held_during_sleep: List[bool] = []
    advance = _make_deterministic_sleep(clock, sleep_calls)
    limiter = RateLimiter(max_calls=1, period=10)

    def sleep(seconds: float) -> None:
        # The lock is private and there is no other way to observe it.
        lock_held_during_sleep.append(limiter._lock.locked())
        advance(seconds)

    _use_fake_time(monkeypatch, clock, sleep)

    with limiter:
        pass
    with limiter:
        pass
    assert lock_held_during_sleep == [False]


def test_wall_clock_step_back_during_an_early_wake_does_not_end_the_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    wall = [5000.0]
    sleep_calls: List[float] = []

    def sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        if len(sleep_calls) == 1:
            # An early wake while the wall clock jumps back 100 s.
            clock[0] += seconds / 2
            wall[0] -= 100
        else:
            clock[0] += seconds
            wall[0] += seconds

    _use_fake_time(monkeypatch, clock, sleep, wall)
    limiter = RateLimiter(max_calls=1, period=10)

    with limiter:
        pass
    with limiter:
        pass

    # The monotonic clock says 5 s of the window remain after the early wake.
    assert sleep_calls == [10, 5]
    assert list(limiter.calls) == [1010.0]


def test_slow_first_call_keeps_arrivals_within_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    max_calls = 5
    period = 60
    clock = [1000.0]
    sleep_calls: List[float] = []
    arrivals: List[float] = []
    _use_fake_time(monkeypatch, clock, _make_deterministic_sleep(clock, sleep_calls))
    limiter = RateLimiter(max_calls=max_calls, period=period)

    for i in range(12):
        with limiter:
            if i == 0:
                # The slot is taken now, but the request goes out 2 s later.
                clock[0] += 2
            arrivals.append(clock[0])

    assert len(sleep_calls) > 0
    for i in range(len(arrivals) - max_calls):
        assert arrivals[i + max_calls] - arrivals[i] >= period


def test_slot_in_flight_counts_however_long_it_lasts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    def stop_at_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        raise _WouldSleep

    _use_fake_time(monkeypatch, clock, stop_at_sleep)
    limiter = RateLimiter(max_calls=2, period=10)

    with _slot_held_on_another_thread(limiter):
        clock[0] += 25  # this call outlasts a whole period
        with _slot_held_on_another_thread(limiter):
            with pytest.raises(_WouldSleep), limiter:
                pass
    assert sleep_calls == [10]

    # Both calls ended just now; their slots stay taken for one more period.
    with pytest.raises(_WouldSleep), limiter:
        pass
    assert sleep_calls == [10, 10]


def test_nested_use_on_one_thread_takes_its_own_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep_calls: List[float] = []

    def stop_at_sleep(seconds: float) -> None:
        # Stop where the nested enter would wait forever on its own slot.
        sleep_calls.append(seconds)
        raise _WouldSleep

    _use_fake_time(monkeypatch, [1000.0], stop_at_sleep)
    limiter = RateLimiter(max_calls=1, period=60)

    with limiter, pytest.raises(_WouldSleep), limiter:
        pass
    assert sleep_calls == [60]


def test_exit_on_another_thread_releases_the_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    def stop_at_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        raise _WouldSleep

    _use_fake_time(monkeypatch, clock, stop_at_sleep)
    limiter = RateLimiter(max_calls=1, period=10)
    errors: List[Exception] = []

    def close() -> None:
        try:
            limiter.__exit__(None, None, None)
        except Exception as e:
            errors.append(e)

    # A generator that holds the slot across a yield, closed on another thread.
    limiter.__enter__()
    closer = threading.Thread(target=close)
    closer.start()
    closer.join(5)
    assert errors == []

    # The slot ended at 1000, so one period later the window is free again.
    clock[0] += 10
    with limiter:
        pass
    assert sleep_calls == []
    with pytest.raises(_WouldSleep), limiter:
        pass
    assert sleep_calls == [10]


def test_idle_gap_longer_than_period_does_not_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    _use_fake_time(monkeypatch, clock, _make_deterministic_sleep(clock, sleep_calls))
    limiter = RateLimiter(max_calls=3, period=10)

    for _ in range(3):
        with limiter:
            pass
    assert sleep_calls == []

    # Positive control: a call inside the full window sleeps, so the fake clock
    # does drive the limiter.
    clock[0] += 2
    with limiter:
        pass
    assert len(sleep_calls) == 1

    # Refill the window, then stay idle for longer than a period.
    for _ in range(2):
        with limiter:
            pass
    assert len(sleep_calls) == 1
    clock[0] += 25
    with limiter:
        pass
    assert len(sleep_calls) == 1


def test_token_bucket_allows_burst_then_paces_to_rate() -> None:
    bucket = TokenBucket(rate=1000.0, capacity=2)
    start = time.monotonic()
    bucket.acquire()  # burst token 1, instant
    bucket.acquire()  # burst token 2, instant
    burst_elapsed = time.monotonic() - start
    assert burst_elapsed < 0.05

    bucket.acquire()  # bucket empty, must wait ~1/rate = 1ms
    paced_elapsed = time.monotonic() - start
    assert paced_elapsed >= 0.001


def test_token_bucket_wait_duration_matches_deficit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Once the bucket is empty, the wait must be exactly the time needed to
    accumulate the missing token at the configured rate — not a fixed or
    arbitrary backoff."""
    sleep_calls: List[float] = []
    monkeypatch.setattr(time, "sleep", sleep_calls.append)

    bucket = TokenBucket(rate=2.0, capacity=1)
    bucket.acquire()  # consumes the single burst token, no wait
    bucket.acquire()  # empty -> waits (1 - 0) / 2.0 = 0.5s

    assert sleep_calls == [pytest.approx(0.5, abs=0.01)]


def test_token_bucket_rejects_non_positive_params() -> None:
    with pytest.raises(ValueError):
        TokenBucket(rate=0, capacity=1)
    with pytest.raises(ValueError):
        TokenBucket(rate=1, capacity=0)


def test_token_bucket_rejects_sub_unit_capacity() -> None:
    # Each acquire() consumes exactly 1 token and refills are capped at
    # ``capacity``, so a sub-1 capacity can never satisfy a call (the bucket
    # would oscillate around zero and every call would block). Reject it up
    # front with a clear error rather than misbehaving at runtime.
    with pytest.raises(ValueError, match="capacity must be >= 1"):
        TokenBucket(rate=10.0, capacity=0.5)


def test_token_bucket_empty_branch_fires_under_burst(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When calls arrive faster than the refill rate, the bucket drains below 1
    and the wait branch must fire (it is reachable, not dead code). Drains the
    burst capacity, then the next acquire sees tokens < 1 and waits for the
    missing token at the configured rate."""
    sleep_calls: List[float] = []
    # Deterministic clock: advance only when we say so.
    clock = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", _make_deterministic_sleep(clock, sleep_calls))

    bucket = TokenBucket(rate=2.0, capacity=2)
    bucket.acquire()  # tokens 2 -> 1 (burst)
    bucket.acquire()  # tokens 1 -> 0 (burst)
    # Bucket empty; next acquire must enter the < 1 branch and wait for one token.
    bucket.acquire()
    # wait = (1 - 0) / 2.0 = 0.5s for the missing token.
    assert sleep_calls[-1] == pytest.approx(0.5, abs=0.01)


def test_token_bucket_preserves_fractional_leftover_across_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fractional balance carried into the sleep must be preserved on wake,
    not discarded. The post-sleep block must credit ``self._tokens + elapsed*rate``
    (then consume one), not ``elapsed*rate`` (then consume one): the latter drops
    the leftover and drives ``_tokens`` negative, making the next caller over-wait.
    """
    clock = [0.0]
    sleep_calls: List[float] = []
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", _make_deterministic_sleep(clock, sleep_calls))

    bucket = TokenBucket(rate=1.0, capacity=2)
    bucket.acquire()  # tokens 2 -> 1
    clock[0] = 0.5  # partial refill: 1 + 0.5*1.0 = 1.5
    bucket.acquire()  # tokens 1.5 -> 0.5 (fractional leftover carried)
    # Next acquire: tokens=0.5 < 1 -> wait = (1 - 0.5)/1.0 = 0.5s.
    bucket.acquire()
    assert sleep_calls[-1] == pytest.approx(0.5, abs=0.01)
    # On wake, elapsed=0.5 -> refill 0.5*1.0=0.5; tokens = min(2, 0.5 + 0.5) - 1 = 0.0.
    # The buggy version (discarding the leftover) would compute min(2, 0.5) - 1 = -0.5.
    assert bucket._tokens == 0.0


def test_token_bucket_releases_lock_during_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lock must NOT be held while time.sleep runs — holding it serializes
    concurrent callers and defeats the point of a token bucket (bursts would
    serialize rather than pace). Catches the sleep-under-lock regression."""
    clock = [0.0]
    sleep_calls: List[float] = []
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", _make_deterministic_sleep(clock, sleep_calls))

    bucket = TokenBucket(rate=2.0, capacity=1)
    bucket.acquire()  # consume the single burst token

    lock_held_during_sleep = []

    def _checking_sleep(seconds: float) -> None:
        lock_held_during_sleep.append(bucket._lock.locked())
        _make_deterministic_sleep(clock, sleep_calls)(seconds)

    monkeypatch.setattr(time, "sleep", _checking_sleep)
    bucket.acquire()  # empty -> waits 0.5s
    assert sleep_calls[-1] == pytest.approx(0.5, abs=0.01)
    assert lock_held_during_sleep == [False], "lock must be released before sleep"


def test_token_bucket_does_not_overshoot_when_sleep_overruns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If time.sleep takes longer than the computed wait (scheduler latency,
    GC pause, etc.), the bucket must recompute tokens from the ACTUAL elapsed
    time on wake — not credit exactly wait*rate and risk overshooting
    capacity. Catches the overshoot regression where the old code set
    tokens=0.0 unconditionally after sleep."""
    clock = [0.0]
    sleep_calls: List[float] = []

    # Sleep advances the clock by MORE than requested (simulating scheduler lag).
    def _laggy_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        clock[0] += seconds * 3  # 3x the requested wait

    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", _laggy_sleep)

    bucket = TokenBucket(rate=2.0, capacity=2)
    bucket.acquire()  # tokens 2 -> 1
    bucket.acquire()  # tokens 1 -> 0
    # Empty -> wait = (1-0)/2.0 = 0.5s, but sleep advances clock by 1.5s.
    bucket.acquire()
    assert sleep_calls[-1] == pytest.approx(0.5, abs=0.01)
    # On wake, elapsed=1.5s -> refill = 1.5*2.0 = 3.0, capped at capacity=2,
    # then one consumed -> tokens=1.0. The old code set tokens=0.0 (ignoring
    # the overrun), which would under-credit and pace too slowly.
    assert bucket._tokens == 1.0

    assert bucket._tokens == 1.0


def test_token_bucket_resets_token_state_after_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After the wait branch fires, ``_tokens`` is reset to 0.0 (one token refilled
    during the sleep and immediately consumed) and ``_last_refill`` is advanced to
    post-sleep time, so the next acquire does not double-count the wait."""
    clock = [0.0]
    sleep_calls: List[float] = []
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", _make_deterministic_sleep(clock, sleep_calls))

    bucket = TokenBucket(rate=1.0, capacity=1)
    bucket.acquire()  # burst token consumed, tokens -> 0
    assert bucket._tokens == 0.0

    bucket.acquire()  # empty -> waits 1.0s for one token, consumes it
    assert sleep_calls[-1] == pytest.approx(1.0, abs=0.01)
    assert bucket._tokens == 0.0  # refilled to 1 during sleep, then consumed


def test_token_bucket_caps_at_capacity_no_overfill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A long gap between calls cannot refill tokens above ``capacity`` — the
    ``min(capacity, ...)`` cap bounds the bucket, so a burst after idle is at
    most ``capacity`` tokens, not elapsed*rate."""
    clock = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", lambda s: None)

    bucket = TokenBucket(rate=1.0, capacity=2)
    clock[0] = 100.0  # long idle gap; naive refill would be 100 tokens
    bucket.acquire()  # capped at capacity=2, consumes one -> tokens=1
    assert bucket._tokens == 1.0


def test_daily_call_budget_raises_once_exhausted() -> None:
    budget = DailyCallBudget(daily_limit=2)
    budget.acquire()
    budget.acquire()
    with pytest.raises(DailyCallBudgetExceeded, match="call budget"):
        budget.acquire()


def test_daily_call_budget_resets_at_utc_midnight() -> None:
    budget = DailyCallBudget(daily_limit=1)
    with time_machine.travel("2026-06-01 23:59:00 +0000", tick=False):
        budget.acquire()
        with pytest.raises(DailyCallBudgetExceeded):
            budget.acquire()
    with time_machine.travel("2026-06-02 00:01:00 +0000", tick=False):
        budget.acquire()  # new UTC day -> budget replenished


def test_daily_call_budget_warns_once_past_threshold(
    caplog: pytest.LogCaptureFixture,
) -> None:
    daily_limit = 100
    threshold = DailyCallBudget._WARNING_THRESHOLD
    calls_to_cross_threshold = int(daily_limit * threshold) + 1

    budget = DailyCallBudget(daily_limit=daily_limit)
    with caplog.at_level(logging.WARNING):
        for _ in range(calls_to_cross_threshold - 1):
            budget.acquire()
        assert not caplog.records

        budget.acquire()  # this call crosses the threshold
        assert len(caplog.records) == 1
        assert f"{threshold * 100:.0f}%" in caplog.records[0].message

        budget.acquire()
        assert len(caplog.records) == 1  # only warns once per day
