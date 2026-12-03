import itertools
import logging
from typing import Any

from datahub.ingestion.agent.sql_gate import INFORMATION_SCHEMA, CatalogScope
from datahub.ingestion.agent.sql_passthrough import (
    PROBE_QUERY_LABEL,
    CatalogRows,
    SqlCatalogPassthrough,
    rows_from_mappings,
)
from datahub.ingestion.source.snowflake.snowflake_connection import (
    SnowflakeConnectionConfig,
)

logger = logging.getLogger(__name__)

# ACCOUNT_USAGE views a probe may read, named individually. Drawn from what the
# Snowflake connector itself reads, so a probe can reproduce ingestion -- minus the
# three that carry more than schema shape:
#
#   query_history                   QUERY_TEXT is the literal SQL a user ran,
#                                   WHERE-clause values and all, and BIND_VALUES
#                                   holds the parameters. This is the hazard the
#                                   whole rule is about.
#   copy_history                    load errors quote the offending row, so a failed
#                                   COPY can surface record data in first_error_message.
#   users                           names and email addresses. Ingestion reads it to
#                                   map ownership; that is personal data, and a probe
#                                   result is read into a model's context.
#
# access_history IS admitted, and the earlier version of this comment was wrong to
# exclude it alongside query_history "the text of user queries ... included". It
# carries no such column. Its fourteen are QUERY_ID, QUERY_START_TIME, USER_NAME
# and arrays of object and policy *names*; the query text lives in query_history,
# which QUERY_ID references and which stays out.
#
# Admitting it matters because its emptiness is this connector's most common
# silent failure. On Standard edition the view is never populated, so lineage and
# usage return nothing while every privilege is present and test_connection
# reports each capability enabled -- the connector-tests fixture says exactly that
# in its own docstring and calls the edition undeducible. Measured against both
# live fixtures, one `SELECT 1 ... LIMIT 1` here is the only difference between
# them, so this is the read that answers "will lineage actually work".
#
# USER_NAME is identity, and so sits against the `users` exclusion above. The
# relation is admitted for its shape and the column is withheld -- but the
# first version of this comment claimed that was settled by
# redact.mask_identity_columns alone, "every row leaving sql_result has it
# replaced with the redaction marker", and that was false. Masking matches the
# DRIVER's output column names, so the caller picked the name and therefore
# picked whether masking applied:
#
#   SELECT USER_NAME AS u        -> unmasked
#   SELECT LOWER(user_name)      -> unmasked
#   SELECT ARRAY_AGG(user_name)  -> unmasked, and that is the whole account's
#                                   user directory in one row -- exactly the
#                                   account_usage.users content excluded above
#
# It takes two layers, and each covers what the other cannot. sql_gate refuses
# a query that NAMES the column, anywhere in the statement, so an alias or a
# wrapper has nothing to hide behind. The masker covers `SELECT *`, which
# names no column for the gate to catch and whose output names are the real
# ones. Both read redact.WITHHELD_COLUMN_NAMES, so they cannot drift.
#
# The emptiness read this relation is admitted for is unaffected: `SELECT 1
# ... LIMIT 1` projects no columns at all.
# `views` is admitted with its VIEW_DEFINITION column, and a reviewer was right
# to ask: that is the stored CREATE VIEW SQL, and a view body can embed
# literals (`... WHERE country = 'DE'`). Admitted anyway, and the reason is
# not that the risk is small -- it is that refusing it would make the probe
# unable to see something ingestion PUBLISHES. snowflake_schema_gen reads
# view_definition, emits it as ViewProperties.viewLogic, and goes out of its
# way to fetch secure view definitions too (fetch_secure_view_definition). A
# probe whose contract is "answer the way ingestion will" cannot withhold what
# ingestion is about to write into the catalog.
#
# The line this branch draws is between DDL and DATA. A view body is how the
# object is defined -- shape, and the thing lineage is derived from.
# query_history's QUERY_TEXT is what somebody ran, with their WHERE values in
# it, and stays out. That distinction is why VIEW_DEFINITION is in and
# QUERY_TEXT is not, rather than both being "SQL text".
# Catalog-qualified on purpose. ACCOUNT_USAGE is a schema inside the SNOWFLAKE
# database, but nothing stops a user creating their own database with a schema of
# that name -- and a two-part entry would match the last two path segments of
# ATTACKER_DB.ACCOUNT_USAGE.TABLES just as happily as the real system view,
# handing back that user's rows. Pinning the catalog is what distinguishes them.
_ACCOUNT_USAGE_RELATIONS = frozenset(
    f"snowflake.account_usage.{view}"
    for view in (
        "databases",
        "schemata",
        "tables",
        "views",
        "columns",
        "table_constraints",
        "referential_constraints",
        "object_dependencies",
        "tag_references",
        "access_history",
    )
)


class SnowflakeMetadataProbe(SqlCatalogPassthrough):
    """Catalog-query surface for Snowflake.

    Snowflake's own connection is reused rather than a second SQLAlchemy engine,
    so a probe query authenticates and retries exactly as ingestion does.
    """

    sql_dialect = "snowflake"

    # information_schema is safe at schema level here, unlike on BigQuery: Snowflake
    # exposes its query history as INFORMATION_SCHEMA.QUERY_HISTORY(), a table
    # function, and the gate already refuses functions in FROM position. ACCOUNT_USAGE
    # is where the text-bearing views are relations rather than functions, so that
    # schema is admitted by named relation only.
    #
    # The two tag functions return one object's tags without the lag of up to two
    # hours on ACCOUNT_USAGE.TAG_REFERENCES, so a tag applied minutes ago can be
    # confirmed. Unlike that view they also return tags inherited from the schema
    # or database: LEVEL and APPLY_METHOD tell an inherited row from a direct one.
    # QUERY_HISTORY() and the schema's other table functions stay refused.
    catalog_scope = CatalogScope(
        schemas=frozenset({INFORMATION_SCHEMA}),
        relations=_ACCOUNT_USAGE_RELATIONS,
        unquoted_case="upper",
        table_functions=frozenset(
            {
                f"{INFORMATION_SCHEMA}.tag_references",
                f"{INFORMATION_SCHEMA}.tag_references_all_columns",
            }
        ),
    )

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    @classmethod
    def for_config(cls, config: SnowflakeConnectionConfig) -> "SnowflakeMetadataProbe":
        """Reuse the connector's own connection builder, so a probe query
        authenticates and retries exactly as ingestion does."""
        connection = config.get_connection()
        # QUERY_TAG rides the session rather than each statement, so it also
        # covers the ALTER SESSION below and anything a later getter adds. The
        # session is the probe's own -- config.get_connection() opens a new one
        # per probe -- so nothing ingestion runs is relabelled.
        #
        # Best-effort, unlike the statement ceiling in execute_catalog_query,
        # which is left to fail loudly. A label is not a safety control, and
        # refusing to probe an account because its query log would have been
        # slightly harder to read is the wrong trade.
        try:
            connection.query(f"ALTER SESSION SET QUERY_TAG = '{PROBE_QUERY_LABEL}'")
        except Exception as exc:
            logger.debug("could not tag the probe session: %s", exc)
        return cls(connection)

    def __exit__(self, *exc: object) -> None:
        self._connection.close()

    def execute_catalog_query(self, query: str, limit: int) -> CatalogRows:
        # Server-side, and set before the query rather than around it: abandoning
        # the cursor client-side would stop us waiting while the warehouse kept
        # running -- and billing -- the statement.
        timeout = self.query_budget.timeout_seconds
        if timeout is not None:
            self._connection.query(
                f"ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = {int(timeout)}"
            )
        # SnowflakeConnection.query uses a DictCursor, so rows arrive as dicts.
        return rows_from_mappings(
            list(itertools.islice(self._connection.query(query), limit))
        )
