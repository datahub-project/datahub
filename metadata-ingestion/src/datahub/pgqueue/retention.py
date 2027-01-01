"""pgQueue message retention helpers (aligned with SqlSetup ``*_apply_retention``)."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from psycopg2.extensions import connection as PGConnection

logger = logging.getLogger(__name__)


def sequence_anchor_exclusion_sql(
    *, message_alias: str, qualified_message_table: str
) -> str:
    """SQL fragment: do not delete the per-partition row with MAX(enqueue_seq)."""
    return (
        f" AND {message_alias}.enqueue_seq < ("
        f"SELECT MAX(m_anchor.enqueue_seq) FROM {qualified_message_table} m_anchor "
        f"WHERE m_anchor.topic_id = {message_alias}.topic_id "
        f"AND m_anchor.partition_id = {message_alias}.partition_id)"
    )


def apply_retention(
    conn: PGConnection,
    *,
    qualified_apply_retention: str,
) -> None:
    """Run server-side retention (age / caps / aggressive) including sequence-anchor rules."""
    with conn.cursor() as cur:
        cur.execute(f"SELECT {qualified_apply_retention}()")


def log_maintenance_failure(
    conn: PGConnection,
    *,
    qualified_maintenance_status: str,
) -> None:
    """Log failing partition maintenance, which ``{prefix}_apply_retention`` does not raise."""
    with conn.cursor() as cur:
        # Databases that were set up by an older server do not have the table
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL", (qualified_maintenance_status,)
        )
        row = cur.fetchone()
        if row is None or not row[0]:
            return
        cur.execute(
            f"""
            SELECT consecutive_failures, consecutive_skips,
              CASE WHEN consecutive_failures > 0 THEN ' (SQLSTATE ' || last_failure_sqlstate || ')'
                WHEN consecutive_skips >= 3 THEN ' (SQLSTATE 55P03)' ELSE '' END,
              CASE WHEN consecutive_failures > 0 THEN last_failure_message
                WHEN consecutive_skips >= 3 THEN last_skip_message
                ELSE 'no successful retention run for more than ' || overdue_after END,
              last_success_at
            FROM {qualified_maintenance_status}
            WHERE consecutive_failures > 0 OR consecutive_skips >= 3
              OR COALESCE(last_success_at, created_at) < now() - overdue_after
            """
        )
        failure = cur.fetchone()
    if failure is not None:
        logger.error(
            "pgQueue partition maintenance is failing: %s failures and %s skipped runs in a row, "
            "last error%s: %s. Last success: %s. Expired partitions are not dropped and new ones are not "
            "created (see docs/pgqueue-design.md).",
            *failure,
        )


def qualified_apply_retention_function(schema: str, table_prefix: str) -> str:
    """Qualified name of the SqlSetup ``{prefix}_apply_retention`` function."""
    return f'"{schema}".{table_prefix}_apply_retention'
