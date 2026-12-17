import logging
import re
import time
from typing import Callable, Optional, Tuple, TypeVar

import redshift_connector
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.redshift.report import RedshiftReport

logger = logging.getLogger(__name__)

T = TypeVar("T")

_QUERY_RETRY_MAX_BACKOFF_SECONDS = 300.0

# Never retried, even when the message also matches an allow-listed signal:
# 28 = invalid authorization, 42 = syntax error or access rule violation
# (permission denied, missing relation), 57014 = query canceled, which is how a
# statement timeout or a WLM query timeout surfaces. Retrying these only repeats the
# failure, and repeating a timeout multiplies the wait.
_NON_RETRYABLE_SQLSTATE_RE = re.compile(r"^(28|42)|^57014$")

# SQLSTATE class 53 is "insufficient resources" (out of memory, disk full, too many
# connections): the cluster may have room again once concurrent load drops.
_RETRYABLE_SQLSTATE_RE = re.compile(r"^53")

# Redshift error 1020 ("Insufficient memory to run query") arrives with SQLSTATE
# XX000, Redshift's generic internal error, so it is matched by message. XX000 as a
# whole is not retried: it also covers permanent internal errors.
_RETRYABLE_MESSAGE_SUBSTRINGS: Tuple[str, ...] = ("insufficient memory to run query",)

_SQLSTATE_IN_MESSAGE_RE = re.compile(r"'C': '([0-9A-Z]{5})'")

WLM_HINT = (
    "The Redshift cluster did not have the resources to run this query. Give the "
    "DataHub user's queries more memory, for example with wlm_query_slot_count or "
    "automatic WLM, or schedule ingestion when the cluster is less busy."
)


def _sqlstate(e: BaseException) -> Optional[str]:
    # redshift_connector raises server errors with the ErrorResponse fields as a
    # dict in args[0]; "C" is the SQLSTATE code.
    if e.args and isinstance(e.args[0], dict):
        code = e.args[0].get("C")
        return code if isinstance(code, str) else None
    match = _SQLSTATE_IN_MESSAGE_RE.search(str(e))
    return match.group(1) if match else None


def is_retryable_redshift_error(e: BaseException) -> bool:
    """Whether a failed Redshift query may succeed if run again on the same
    connection. Deny-listed SQLSTATEs are checked before the allow-list."""
    if not isinstance(e, redshift_connector.error.DatabaseError) or isinstance(
        e, RedshiftQueryRetriesExhausted
    ):
        return False
    sqlstate = _sqlstate(e)
    if sqlstate is not None and _NON_RETRYABLE_SQLSTATE_RE.search(sqlstate):
        return False
    if sqlstate is not None and _RETRYABLE_SQLSTATE_RE.search(sqlstate):
        return True
    message = str(e).lower()
    return any(s in message for s in _RETRYABLE_MESSAGE_SUBSTRINGS)


class RedshiftQueryRetriesExhausted(redshift_connector.error.DatabaseError):
    """A query kept failing with a retryable error until every attempt was used.

    Subclasses the driver's error so callers that handle `redshift_connector.Error`
    keep handling the failure as they did before the retry existed.
    """

    def __init__(self, attempts: int, last_error: BaseException) -> None:
        super().__init__(
            f"Redshift query failed after {attempts} attempts. {WLM_HINT} "
            f"Last error: {last_error}"
        )
        self.attempts = attempts


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


class RedshiftQueryRetry:
    """Runs a Redshift query again when it fails with an error that
    `is_retryable_redshift_error` accepts, waiting `initial_backoff_seconds` and then
    doubling the wait before each further attempt.

    Re-running a query on the same connection is only safe because the source opens
    its connections with `autocommit = True`: a failed statement does not leave an
    aborted transaction behind that would make every later statement fail.
    """

    def __init__(
        self,
        max_attempts: int,
        initial_backoff_seconds: float,
        report: Optional[RedshiftReport] = None,
    ) -> None:
        self.max_attempts = max_attempts
        self.initial_backoff_seconds = initial_backoff_seconds
        self.report = report

    @classmethod
    def from_config(
        cls, config: RedshiftConfig, report: RedshiftReport
    ) -> "RedshiftQueryRetry":
        return cls(
            max_attempts=config.query_retry_max_attempts,
            initial_backoff_seconds=config.query_retry_initial_backoff_seconds,
            report=report,
        )

    def _before_sleep(self, retry_state: RetryCallState) -> None:
        if self.report is not None:
            self.report.num_query_retries += 1
        error = retry_state.outcome.exception() if retry_state.outcome else None
        delay = retry_state.next_action.sleep if retry_state.next_action else 0
        logger.warning(
            f"Redshift query failed with a retryable error (attempt "
            f"{retry_state.attempt_number} of {self.max_attempts}); retrying in "
            f"{delay:.0f}s: {error}"
        )

    def call(self, fn: Callable[[], T]) -> T:
        retrying = Retrying(
            retry=retry_if_exception(is_retryable_redshift_error),
            stop=stop_after_attempt(self.max_attempts),
            wait=wait_exponential(
                multiplier=self.initial_backoff_seconds,
                max=_QUERY_RETRY_MAX_BACKOFF_SECONDS,
            ),
            sleep=_sleep,
            before_sleep=self._before_sleep,
            reraise=True,
        )
        try:
            return retrying(fn)
        except Exception as e:
            attempts = retrying.statistics.get("attempt_number", 1)
            if attempts > 1 and is_retryable_redshift_error(e):
                if self.report is not None:
                    self.report.num_query_retries_exhausted += 1
                raise RedshiftQueryRetriesExhausted(attempts, e) from e
            raise
