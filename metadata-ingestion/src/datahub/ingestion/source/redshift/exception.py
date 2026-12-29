from typing import Callable, Iterable, Tuple, TypeVar, Union

import redshift_connector
from typing_extensions import ParamSpec

from datahub.ingestion.source.redshift.query_retry import (
    OUT_OF_RESOURCES_TITLE,
    WLM_HINT,
    is_out_of_resources_error,
)
from datahub.ingestion.source.redshift.report import RedshiftReport

T = TypeVar("T")
P = ParamSpec("P")

_METADATA_FAILURE_TITLE = "Failed to extract some metadata"
_METADATA_FAILURE_MESSAGE = "Failed to extract some metadata from Redshift."


def redshift_title_and_message(
    e: BaseException, title: str, message: str
) -> Tuple[str, str]:
    """The report title and message for `e`: the caller's own, unless the cluster
    was out of resources. Then the title says so and the WLM hint follows the
    caller's message, which still says what the failure cost."""
    if is_out_of_resources_error(e):
        return OUT_OF_RESOURCES_TITLE, f"{message} {WLM_HINT}"
    return title, message


def handle_redshift_exceptions(
    report: RedshiftReport,
    func: Callable[P, T],
    *args: P.args,
    **kwargs: P.kwargs,
) -> Union[T, None]:
    try:
        return func(*args, **kwargs)
    except redshift_connector.Error as e:
        report_redshift_failure(report, e)
        return None


def handle_redshift_exceptions_yield(
    report: RedshiftReport,
    func: Callable[P, Iterable[T]],
    *args: P.args,
    **kwargs: P.kwargs,
) -> Iterable[T]:
    try:
        yield from func(*args, **kwargs)
    except redshift_connector.Error as e:
        report_redshift_failure(report, e)


def report_redshift_failure(
    report: RedshiftReport, e: redshift_connector.Error
) -> None:
    error_message = str(e).lower()
    if is_out_of_resources_error(e):
        title, message = redshift_title_and_message(
            e, _METADATA_FAILURE_TITLE, _METADATA_FAILURE_MESSAGE
        )
        report.failure(title=title, message=message, exc=e)
    elif "permission denied" in error_message:
        if "svv_table_info" in error_message:
            report.failure(
                title="Permission denied",
                message="Failed to extract metadata due to insufficient permission to access 'svv_table_info' table. Please ensure the provided database user has access.",
                exc=e,
            )
        elif "svl_user_info" in error_message:
            report.failure(
                title="Permission denied",
                message="Failed to extract metadata due to insufficient permission to access 'svl_user_info' table. Please ensure the provided database user has access.",
                exc=e,
            )
        else:
            report.failure(
                title="Permission denied",
                message="Failed to extract metadata due to insufficient permissions.",
                exc=e,
            )
    elif "could not open relation with oid" in error_message:
        report.failure(
            title="Transient catalog error",
            message="Failed to extract some metadata because a referenced relation was concurrently dropped or recreated on the Redshift cluster (e.g. by a CTAS-and-swap ETL job). This is usually a transient catalog-race condition and may resolve on the next scheduled run.",
            exc=e,
        )
    else:
        report.failure(
            title=_METADATA_FAILURE_TITLE, message=_METADATA_FAILURE_MESSAGE, exc=e
        )
