import logging
import re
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

from datahub.ingestion.agent.error_policy import sqlstate_code
from datahub.ingestion.source.redshift.constants import QUERY_RETRY_MAX_BACKOFF_SECONDS

logger = logging.getLogger(__name__)

T = TypeVar("T")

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

OUT_OF_RESOURCES_TITLE = "Redshift cluster out of resources"

WLM_HINT = (
    "The Redshift cluster did not have the resources to run this query. Give the "
    "DataHub user's queries more memory, for example with wlm_query_slot_count or "
    "automatic WLM, or schedule ingestion when the cluster is less busy."
)


def redshift_sqlstate(exc: BaseException) -> Optional[str]:
    """The SQLSTATE a redshift_connector error carries, such as `53200`.

    The driver raises server errors with the ErrorResponse fields as one dict in
    `args[0]`, the code under "C". Errors from anything else return None.
    """
    if str(getattr(type(exc), "__module__", "")).split(".")[0] != (
        "redshift_connector"
    ):
        return None
    args = getattr(exc, "args", ())
    fields = args[0] if isinstance(args, tuple) and args else None
    code = fields.get("C") if isinstance(fields, dict) else None
    return code if sqlstate_code(code) is not None else None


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
    connection. Deny-listed SQLSTATEs are checked before the allow-list."""
    if not isinstance(e, redshift_connector.error.DatabaseError) or isinstance(
        e, RedshiftQueryRetriesExhausted
    ):
        return False
    sqlstate = redshift_sqlstate(e)
    if sqlstate is not None and _NON_RETRYABLE_SQLSTATE_RE.search(sqlstate):
        return False
    if sqlstate is not None and _RETRYABLE_SQLSTATE_RE.search(sqlstate):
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
    retryable error outlasts every attempt, so the caller can report both.
    """

    max_attempts: int
    initial_backoff_seconds: float
    on_retry: Callable[[float], None]
    on_exhausted: Callable[[], None]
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
        self, retry_state: RetryCallState, query_id: Optional[str]
    ) -> None:
        error = retry_state.outcome.exception() if retry_state.outcome else None
        wait = retry_state.next_action.sleep if retry_state.next_action else 0.0
        self.on_retry(wait)
        # INFO, not WARNING: a query that runs out of attempts is reported anyway.
        query = f" [{query_id}]" if query_id is not None else ""
        logger.info(
            f"Redshift query{query} failed with a retryable error (attempt "
            f"{retry_state.attempt_number} of {self.max_attempts}); retrying in "
            f"{wait:.0f}s: {error}"
        )

    def call(self, fn: Callable[[], T], query_id: Optional[str] = None) -> T:
        """Runs `fn`, retrying it as described above. `query_id` names the statement
        in the retry log lines and in `RedshiftQueryRetriesExhausted`."""
        retrying = Retrying(
            retry=retry_if_exception(is_retryable_redshift_error),
            stop=stop_after_attempt(self.max_attempts),
            wait=wait_exponential(
                multiplier=self.initial_backoff_seconds,
                max=QUERY_RETRY_MAX_BACKOFF_SECONDS,
            ),
            sleep=self.sleep,
            before_sleep=lambda state: self._before_sleep(state, query_id),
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
