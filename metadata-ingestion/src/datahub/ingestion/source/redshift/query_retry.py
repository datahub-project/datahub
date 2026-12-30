import logging
import time
from dataclasses import dataclass
from typing import Callable, Optional, Tuple, TypeVar

import redshift_connector
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from datahub.ingestion.source.redshift.constants import QUERY_RETRY_MAX_BACKOFF_SECONDS

logger = logging.getLogger(__name__)

T = TypeVar("T")

# Redshift error 1020 ("Insufficient memory to run query") arrives with SQLSTATE
# XX000, Redshift's generic internal error, so it is matched by message. XX000 as a
# whole is not retried: it also covers permanent internal errors. The SQLSTATE
# classes (53 retried; 28, 42 and 57014 never) are the shared ones in
# `datahub.ingestion.agent.error_policy`.
_RETRYABLE_MESSAGE_SUBSTRINGS: Tuple[str, ...] = ("insufficient memory to run query",)

OUT_OF_RESOURCES_TITLE = "Redshift cluster out of resources"

WLM_HINT = (
    "The Redshift cluster did not have the resources to run this query. Give the "
    "DataHub user's queries more memory, for example with wlm_query_slot_count or "
    "automatic WLM, or schedule ingestion when the cluster is less busy."
)

QUERY_RETRIES_SUSPENDED_TITLE = "Redshift query retries turned off for this run"

QUERY_RETRIES_SUSPENDED_MESSAGE = (
    "Several queries failed on every attempt because the Redshift cluster was out "
    "of resources, so the run's remaining queries are run once each, without "
    "retries. Give the DataHub user's queries more memory, for example with "
    "wlm_query_slot_count or automatic WLM, or schedule ingestion when the cluster "
    "is less busy."
)


class RedshiftQueryRetriesExhausted(redshift_connector.error.DatabaseError):
    """A query kept failing with a retryable error until every attempt was used.

    Subclasses the driver's error so callers that handle `redshift_connector.Error`
    keep handling the failure as they did before the retry existed.
    """

    def __init__(
        self, attempts: int, last_error: BaseException, query_id: Optional[str] = None
    ) -> None:
        query = f" [{query_id}]" if query_id is not None else ""
        super().__init__(
            f"Redshift query{query} still failed after {attempts} attempts: "
            f"{last_error}"
        )
        self.attempts = attempts
        self.last_error = last_error
        self.query_id = query_id


def is_retryable_redshift_error(e: BaseException) -> bool:
    """Whether a failed Redshift query may succeed if run again on the same
    connection. A permanent SQLSTATE wins over a matching message."""
    if not isinstance(e, redshift_connector.error.DatabaseError) or isinstance(
        e, RedshiftQueryRetriesExhausted
    ):
        return False
    # Imported on the error path only: ingestion must not load the probe framework
    # these live in (tests/unit/agent/test_sql_import_isolation.py).
    from datahub.ingestion.agent.error_policy import (
        is_insufficient_resources_code,
        is_permanent_sql_code,
    )
    from datahub.ingestion.source.sql.sqlalchemy_probe import driver_error_code

    code = driver_error_code(e)
    if is_permanent_sql_code(code):
        return False
    if is_insufficient_resources_code(code):
        return True
    message = str(e).lower()
    return any(s in message for s in _RETRYABLE_MESSAGE_SUBSTRINGS)


def is_out_of_resources_error(e: BaseException) -> bool:
    """Whether `e` means the cluster was short of resources, retried or not, so a
    report can show `WLM_HINT` instead of a generic failure."""
    return isinstance(e, RedshiftQueryRetriesExhausted) or is_retryable_redshift_error(
        e
    )


def _ignore(*_args: object) -> None:
    pass


def _never() -> bool:
    return False


@dataclass(frozen=True)
class RedshiftQueryRetry:
    """Runs a Redshift statement again when it fails with an error that
    `is_retryable_redshift_error` accepts, waiting `initial_backoff_seconds` and then
    doubling the wait, up to `QUERY_RETRY_MAX_BACKOFF_SECONDS`, before each further
    attempt.

    Re-running a statement on the same connection is only safe because the source
    opens its connections with `autocommit = True`: a failed statement does not leave
    an aborted transaction behind that would make every later statement fail.

    `on_retry` gets the wait before each retry, and `on_exhausted` is called when a
    retryable error outlasts every attempt, so the caller can report both. While
    `retries_suspended` returns True, each statement runs once: a caller uses it to
    stop waiting out a cluster that stays short of resources.
    """

    max_attempts: int
    initial_backoff_seconds: float
    on_retry: Callable[[float], None]
    on_exhausted: Callable[[], None]
    retries_suspended: Callable[[], bool] = _never
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError(
                f"max_attempts must be at least 1, not {self.max_attempts}"
            )
        if self.initial_backoff_seconds < 0:
            raise ValueError(
                "initial_backoff_seconds must not be negative, not "
                f"{self.initial_backoff_seconds}"
            )

    @classmethod
    def disabled(cls) -> "RedshiftQueryRetry":
        """Runs each statement once, for callers outside an ingestion run, such as
        the connection test and the metadata probe."""
        return cls(
            max_attempts=1,
            initial_backoff_seconds=0,
            on_retry=_ignore,
            on_exhausted=_ignore,
        )

    def _before_sleep(
        self, retry_state: RetryCallState, max_attempts: int, query_id: Optional[str]
    ) -> None:
        error = retry_state.outcome.exception() if retry_state.outcome else None
        wait = retry_state.next_action.sleep if retry_state.next_action else 0.0
        self.on_retry(wait)
        # INFO, not WARNING: a query that runs out of attempts is reported anyway.
        query = f" [{query_id}]" if query_id is not None else ""
        logger.info(
            f"Redshift query{query} failed with a retryable error (attempt "
            f"{retry_state.attempt_number} of {max_attempts}); retrying in "
            f"{wait:.0f}s: {error}"
        )

    def call(self, fn: Callable[[], T], query_id: Optional[str] = None) -> T:
        """Runs `fn`, retrying it as described above. `query_id` names the statement
        in the retry log lines and in `RedshiftQueryRetriesExhausted`."""
        max_attempts = 1 if self.retries_suspended() else self.max_attempts
        retrying = Retrying(
            retry=retry_if_exception(is_retryable_redshift_error),
            stop=stop_after_attempt(max_attempts),
            wait=wait_exponential(
                multiplier=self.initial_backoff_seconds,
                max=QUERY_RETRY_MAX_BACKOFF_SECONDS,
            ),
            sleep=self.sleep,
            before_sleep=lambda state: self._before_sleep(
                state, max_attempts, query_id
            ),
            reraise=True,
        )
        try:
            return retrying(fn)
        except Exception as e:
            attempts = retrying.statistics.get("attempt_number", 1)
            if attempts > 1 and is_retryable_redshift_error(e):
                self.on_exhausted()
                raise RedshiftQueryRetriesExhausted(attempts, e, query_id) from e
            raise
