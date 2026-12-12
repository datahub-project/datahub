import collections
import logging
import threading
import time
from contextlib import AbstractContextManager
from datetime import datetime, timezone
from typing import Any, Deque, Optional

logger = logging.getLogger(__name__)


# Modified version of https://github.com/RazerM/ratelimiter/blob/master/ratelimiter/_sync.py
class RateLimiter(AbstractContextManager):
    """Provides rate limiting for an operation with a configurable number of
    requests for a time period.

    A call takes a slot when it starts and keeps it until one period after it
    ends, so no more than max_calls calls start inside any period. Enter the
    limiter once around each request: a nested enter on the same thread takes
    another slot, and waits forever once the nested holders reach max_calls.
    """

    def __init__(self, max_calls: int, period: float = 1.0) -> None:
        """Initialize a RateLimiter object which enforces as much as max_calls
        operations on period (eventually floating) number of seconds.
        """
        if period <= 0:
            raise ValueError("Rate limiting period should be > 0")
        if max_calls <= 0:
            raise ValueError("Rate limiting number of calls should be > 0")

        # End stamps of finished calls, oldest first. A deque gives constant
        # time removal from the front.
        self.calls: Deque[float] = collections.deque()

        self.period = period
        self.max_calls = max_calls
        self._lock = threading.Lock()
        # Calls still running hold a slot however long they last.
        self._running = 0
        # End stamps removed from the front so far, so a waiter can tell
        # whether the stamp it waited for is still the oldest.
        self._retired = 0

    def __enter__(self) -> "RateLimiter":
        slept_from: Optional[float] = None
        waited_for: Optional[int] = None
        while True:
            with self._lock:
                now = time.monotonic()
                while self.calls and now - self.calls[0] >= self.period:
                    self.calls.popleft()
                    self._retired += 1
                # If the clock did not move across the sleep, retire the oldest call
                # this waiter slept for, unless another waiter already retired one.
                clock_stalled = slept_from is not None and now <= slept_from
                if clock_stalled and self.calls and waited_for == self._retired:
                    self.calls.popleft()
                    self._retired += 1
                if len(self.calls) + self._running < self.max_calls:
                    self._running += 1
                    return self
                # With every slot still running there is no end time to wait
                # for. Check again after one period: a call that ends meanwhile
                # frees its slot no sooner than that.
                waited_for = self._retired if self.calls else None
                sleeptime = (
                    self.calls[0] + self.period - now if self.calls else self.period
                )
            slept_from = now
            # Sleep without the lock so other callers are not queued behind
            # this one, then re-check: another caller may take the freed slot.
            time.sleep(sleeptime)

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        with self._lock:
            # The server sees the request somewhere inside the call, so the
            # slot is held until one period after the call ends.
            self._running -= 1
            self.calls.append(time.monotonic())


class TokenBucket:
    """Classic token bucket: ``capacity`` tokens max, refilling continuously at
    ``rate`` tokens/second. ``acquire()`` blocks (sleeps) until a token is
    available rather than raising, since pacing — not rejecting — is the point.

    Complements ``RateLimiter`` (a sliding window over the last N calls): this
    paces to a sustained rate while allowing short bursts up to ``capacity``.
    """

    def __init__(self, rate: float, capacity: float) -> None:
        if rate <= 0:
            raise ValueError("rate must be > 0")
        # Each acquire() consumes exactly 1 token, and refills are capped at
        # ``capacity``, so a sub-1 capacity can never satisfy a call (the
        # bucket would oscillate around zero and every call would block).
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self.rate = rate
        self.capacity = capacity
        self._tokens = capacity
        self._last_refill = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        # Compute the wait under the lock, then sleep outside it: holding the
        # lock across time.sleep serializes concurrent callers and defeats the
        # point of a token bucket (bursts would serialize rather than pace).
        with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_refill
            self._last_refill = now
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
            if self._tokens >= 1:
                self._tokens -= 1
                return
            wait = (1 - self._tokens) / self.rate
        time.sleep(wait)
        # Recompute from the actual wake time so the bucket reflects the real
        # elapsed interval (which may exceed `wait` if the scheduler was late),
        # rather than crediting exactly `wait * rate` and overshooting capacity.
        with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_refill
            self._last_refill = now
            # Preserve the fractional balance carried into the sleep rather than
            # resetting to ``elapsed * rate``: crediting only the post-sleep
            # interval would discard the leftover and drive ``_tokens`` negative,
            # making the next caller over-wait.
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate) - 1


class DailyCallBudgetExceeded(RuntimeError):
    """Raised when DailyCallBudget's ceiling for the current UTC day is
    exhausted. A distinct type (rather than a bare RuntimeError) so callers
    can propagate it unwrapped, distinguishing it from a generic API failure
    or a transient rate-limit (429) error."""


class DailyCallBudget:
    """Tracks calls against a fixed daily ceiling, resetting at UTC midnight.
    Exceeding the budget raises ``DailyCallBudgetExceeded`` rather than sleeping
    until the next day — suited to APIs whose own daily quota resets at UTC
    midnight, where blocking for hours is worse than failing the run.

    This is a **per-process** guardrail, not a true cross-run daily budget: the
    count lives in memory, so it doesn't persist or coordinate across separate
    ingestion runs (e.g. two overlapping scheduled runs of the same recipe each
    get their own independent counter). Treat it as a per-run cap; the source
    API's own server-side daily limit remains the actual cross-run backstop.
    """

    # Warn once per day once usage crosses this fraction of the budget, so
    # operators get a heads-up before the run hard-fails on exhaustion.
    _WARNING_THRESHOLD = 0.25

    def __init__(self, daily_limit: int) -> None:
        if daily_limit <= 0:
            raise ValueError("daily_limit must be > 0")
        self.daily_limit = daily_limit
        self._count = 0
        self._day = datetime.now(timezone.utc).date()
        self._warned = False
        self._lock = threading.Lock()

    def acquire(self) -> None:
        with self._lock:
            today = datetime.now(timezone.utc).date()
            if today != self._day:
                self._day = today
                self._count = 0
                self._warned = False
            if self._count >= self.daily_limit:
                raise DailyCallBudgetExceeded(
                    f"Daily call budget ({self.daily_limit}) exhausted "
                    f"for {today.isoformat()} (UTC)."
                )
            self._count += 1
            if (
                not self._warned
                and self._count > self.daily_limit * self._WARNING_THRESHOLD
            ):
                self._warned = True
                logger.warning(
                    "Daily call budget usage exceeded %.0f%% (%d/%d) for %s (UTC).",
                    self._WARNING_THRESHOLD * 100,
                    self._count,
                    self.daily_limit,
                    today.isoformat(),
                )
