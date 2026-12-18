import datetime
import logging
import os
from typing import Annotated, Any, Dict, List, Optional

import pydantic
from pydantic import field_validator, model_validator
from pydantic.fields import Field

from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigModel,
    SupportedSources,
)
from datahub.configuration.validate_field_removal import pydantic_removed_field
from datahub.ingestion.source_config.operation_config import OperationConfig
from datahub.metadata.urns import TagUrn
from datahub.utilities.str_enum import StrEnum

_PROFILING_FLAGS_TO_REPORT = {
    "turn_off_expensive_profiling_metrics",
    "profile_table_level_only",
    "query_combiner_enabled",
    "query_combiner_flatten_enabled",
    # all include_field_ flags are reported.
}

logger = logging.getLogger(__name__)


class ProfilingIsolationLevel(StrEnum):
    AUTOCOMMIT = "AUTOCOMMIT"
    READ_COMMITTED = "READ COMMITTED"
    REPEATABLE_READ = "REPEATABLE READ"
    SERIALIZABLE = "SERIALIZABLE"


class ProfilingMethodConfig(ConfigModel):
    # `method` used to select between the SQLAlchemy and the (now removed) Great
    # Expectations profiler. SQLAlchemy is the only SQL profiler, so the field is
    # gone; recipes that still set it are ignored with a deprecation warning.
    _method_removed = pydantic_removed_field("method", month="August", year=2026)


class ProfilingBaseConfig(ProfilingMethodConfig):
    enabled: bool = Field(
        default=False, description="Whether profiling should be done."
    )
    operation_config: OperationConfig = Field(
        default_factory=OperationConfig,
        description="Experimental feature. To specify operation configs.",
    )
    limit: Annotated[
        Optional[pydantic.PositiveInt],
        SupportedSources(["bigquery", "snowflake"]),
    ] = Field(
        default=None,
        description="Max number of rows to profile, taken in storage order — not a random "
        "sample, use `sample_size` for that. Sampling takes precedence: where "
        "`use_sampling` applies, the table is sampled and this is not applied. Only "
        "BigQuery and Snowflake apply it; wherever it is not applied the run warns and "
        "the profile is labelled from whatever was applied instead. By default, profiles all "
        "rows.",
    )
    offset: Annotated[
        Optional[pydantic.NonNegativeInt],
        SupportedSources(["bigquery", "snowflake"]),
    ] = Field(
        default=None,
        description="Number of rows to skip before the profiled window. Whether it applies "
        "without a `limit` is up to the source: the SQL profiler declines an offset on its "
        "own, because skipping rows without bounding them scans more rather than less. "
        "Only BigQuery and Snowflake apply it; wherever it is not applied the run warns. "
        "By default, uses no offset.",
    )
    profile_table_level_only: bool = Field(
        default=False,
        description="Whether to perform profiling at table-level only, or include column-level profiling as well.",
    )

    include_field_null_count: bool = Field(
        default=True,
        description="Whether to profile for the number of nulls for each column.",
    )
    include_field_distinct_count: bool = Field(
        default=True,
        description="Whether to profile for the number of distinct values for each column.",
    )
    include_field_min_value: bool = Field(
        default=True,
        description="Whether to profile for the min value of numeric columns.",
    )
    include_field_max_value: bool = Field(
        default=True,
        description="Whether to profile for the max value of numeric columns.",
    )
    include_field_mean_value: bool = Field(
        default=True,
        description="Whether to profile for the mean value of numeric columns.",
    )
    include_field_median_value: bool = Field(
        default=True,
        description="Whether to profile for the median value of numeric columns.",
    )
    include_field_stddev_value: bool = Field(
        default=True,
        description="Whether to profile for the standard deviation of numeric columns.",
    )
    include_field_quantiles: bool = Field(
        default=False,
        description="Whether to profile for the quantiles of numeric columns.",
    )
    include_field_distinct_value_frequencies: bool = Field(
        default=False, description="Whether to profile for distinct value frequencies."
    )
    include_field_histogram: bool = Field(
        default=False,
        description="Whether to profile for the histogram for numeric fields.",
    )
    include_field_sample_values: bool = Field(
        default=True,
        description="Whether to profile for the sample values for all columns.",
    )

    # The default of (5 * cpu_count) is adopted from the default max_workers
    # parameter of ThreadPoolExecutor. Given that profiling is often an I/O-bound
    # task, it may make sense to increase this default value in the future.
    # https://docs.python.org/3/library/concurrent.futures.html#concurrent.futures.ThreadPoolExecutor
    max_workers: int = Field(
        default=5 * (os.cpu_count() or 4),
        description="Number of worker threads to use for profiling. Set to 1 to disable.",
    )


class ProfilingConfig(ProfilingBaseConfig):
    """Shared profiling options.

    This layer is deliberately not opinionated: it validates that a value is
    usable on its own (a limit must be positive) and otherwise records the
    request untouched. It does not reconcile options that pull against each
    other -- a limit alongside sampling, an offset with no limit -- because
    whether they conflict depends on the platform, which this object cannot
    see. The adapter decides and reports what it applied; the profiler warns
    about anything the recipe asked for that did not happen.
    """

    report_dropped_profiles: bool = Field(
        default=False,
        description="Whether to report datasets or dataset columns which were not profiled. Set to `True` for debugging purposes.",
    )

    turn_off_expensive_profiling_metrics: bool = Field(
        default=False,
        description="Whether to turn off expensive profiling or not. This turns off profiling for quantiles, distinct_value_frequencies, histogram & sample_values. This also limits maximum number of fields being profiled to 10.",
    )

    field_sample_values_limit: int = Field(
        default=20,
        description="Upper limit for number of sample values to collect for all columns.",
    )

    _allow_deny_patterns: AllowDenyPattern = pydantic.PrivateAttr(
        default=AllowDenyPattern.allow_all(),
    )
    max_number_of_fields_to_profile: Optional[pydantic.PositiveInt] = Field(
        default=None,
        description="A positive integer that specifies the maximum number of columns to profile for "
        "any table. `None` implies all columns. The cost of profiling goes up significantly as the "
        "number of columns to profile goes up.",
    )

    profile_if_updated_since_days: Annotated[
        Optional[pydantic.PositiveFloat],
        SupportedSources(["snowflake", "bigquery", "dremio"]),
    ] = Field(
        default=None,
        description="Profile table only if it has been updated since these many number of days. "
        "If set to `null`, no constraint of last modified time for tables to profile. "
        "Supported in `Snowflake`, `BigQuery`, and `Dremio`. "
        "Note: for Dremio this compares against DataHub's last-profiled timestamp "
        "(Dremio exposes no table modification time), so it controls profile frequency "
        "rather than reacting to upstream change.",
    )

    profile_table_size_limit: Annotated[
        Optional[int],
        SupportedSources(
            ["snowflake", "bigquery", "unity-catalog", "oracle", "teradata"]
        ),
    ] = Field(
        default=5,
        description="Profile tables only if their size is less than specified GBs. If set to `null`, "
        "no limit on the size of tables to profile. Supported in `Snowflake`, `BigQuery`, "
        "`Databricks`, `Oracle`, and `Teradata`. `Oracle` uses calculated size from gathered stats. "
        "`Teradata` uses DBC space accounting.",
    )

    profile_table_row_limit: Annotated[
        Optional[int], SupportedSources(["snowflake", "bigquery", "oracle"])
    ] = Field(
        default=5000000,
        description="Profile tables only if their row count is less than specified count. "
        "If set to `null`, no limit on the row count of tables to profile. Supported only in "
        "`Snowflake`, `BigQuery`. Supported for `Oracle` based on gathered stats.",
    )

    profile_table_row_count_estimate_only: Annotated[
        bool, SupportedSources(["postgres", "alloydb", "mysql", "redshift"])
    ] = Field(
        default=False,
        description="Use an approximate query for row count. This will be much faster but slightly "
        "less accurate. Only supported for Postgres, MySQL and Redshift. ",
    )

    # The query combiner enables us to combine multiple queries into a single query,
    # reducing the number of round-trips to the database and speeding up profiling.
    query_combiner_enabled: bool = Field(
        default=True,
        description="*This feature is still experimental and can be disabled if it causes issues.* Reduces the total number of queries issued and speeds up profiling by dynamically combining SQL queries where possible.",
    )

    # Merges same-table aggregates into one flat SELECT instead of one CTE
    # each, turning N table scans into one. Requires query_combiner_enabled.
    query_combiner_flatten_enabled: bool = Field(
        default=False,
        description="Flattens same-shape aggregate queries into one flat SELECT per FROM group to reduce full table scans on row stores (e.g. MySQL). Requires `query_combiner_enabled`; has no effect on its own. Off by default. COUNT(DISTINCT) columns are capped per statement to bound server memory.",
    )

    # Duplicated from MAX_QUERIES_TO_COMBINE_AT_ONCE for the same reason as
    # max_distinct_per_statement below.
    max_queries_to_combine: pydantic.PositiveInt = Field(
        default=40,
        description="Only used when `query_combiner_enabled` is on. Maximum number of "
        "profiling **queries** merged into one statement -- not columns: a 12-column "
        "numeric table issues 109 queries under default settings, 85 of them "
        "combinable. Raising it cuts round trips, and with "
        "`query_combiner_flatten_enabled` also scans, because a flattened statement is "
        "one aggregate list over one table. Without flattening each merged query is "
        "still its own aggregate, so only round trips fall. Raising it is also bounded "
        "by the database without flattening: the merged statement cross-joins one "
        "subquery per query, and MySQL allows 61 tables in a join, SQLite 64. Past that "
        "every merged statement fails and is retried one query at a time, which is "
        "slower than not combining at all -- measured on a 20-column SQLite table of "
        "101 queued queries, a value of 40 took 3 statements and 100 took 102. The "
        "profiler warns at startup when it can tell the value is above the limit. A "
        "flattened statement does not join, so its normal path is not subject to "
        "that limit -- but a flat statement that fails is re-routed through the "
        "joining path, so above the limit that recovery skips straight to one "
        "query at a time.",
    )

    # Duplicated from DEFAULT_MAX_DISTINCT_PER_STATEMENT rather than imported,
    # because kafka / cassandra / excel configs import this module without
    # sqlalchemy. A drift test keeps the two in lockstep.
    max_distinct_per_statement: pydantic.PositiveInt = Field(
        default=5,
        description="Only used when `query_combiner_flatten_enabled` is on. "
        "Maximum COUNT(DISTINCT) columns allowed in one flattened statement. Each one "
        "builds a distinct-value tree in server memory, so merging too many trades a "
        "scan problem for a memory problem. The default is a starting point, not a "
        "measured optimum — raise it if your server has headroom and unique counts "
        "dominate profiling time, lower it if profiling causes memory pressure.",
    )

    # Hidden option - used for debugging purposes.
    catch_exceptions: bool = Field(default=True, description="")

    # Isolation level applied to the profiling connection. None (the default)
    # sets nothing, so the connection keeps the engine's level: the driver
    # default (one transaction per table profile) on most sources, AUTOCOMMIT on
    # the Postgres-family sources, whose engines default to it (see
    # PostgresSource._get_engine_options). AUTOCOMMIT makes each profiling
    # SELECT self-contained, at the cost of cross-statement snapshot consistency.
    profiling_isolation_level: Annotated[
        Optional[ProfilingIsolationLevel],
        SupportedSources(["mysql", "postgres", "alloydb"]),
    ] = Field(
        default=None,
        description=(
            "Isolation level for the profiling connection. Defaults to unset, so "
            "the connection keeps the source's engine default: on MySQL that is the "
            "driver default, so one transaction spans the whole table profile; the "
            "Postgres-family sources (postgres, timescaledb, cockroachdb, alloydb) already "
            "connect with AUTOCOMMIT unless `options.isolation_level` says "
            "otherwise. Set AUTOCOMMIT if profiling is pinning an InnoDB read view "
            "and growing the undo log on MySQL; each profiling SELECT then runs on "
            "its own. Under AUTOCOMMIT or READ_COMMITTED, metrics come from "
            "different snapshots, so a profile can be internally inconsistent on a "
            "concurrently-written table (e.g. uniqueCount > rowCount). On MySQL "
            "InnoDB, REPEATABLE_READ keeps a consistent snapshot; on Postgres, "
            "READ COMMITTED already takes a fresh snapshot per statement, so "
            "AUTOCOMMIT loses no consistency there."
        ),
    )

    query_timeout_seconds: Annotated[
        Optional[pydantic.PositiveInt],
        SupportedSources(["mysql", "postgres", "alloydb"]),
    ] = Field(
        default=None,
        # Postgres takes statement_timeout in milliseconds as a signed 32-bit
        # int, so a larger value is rejected by the SET itself. MySQL's
        # max_execution_time is unsigned and would accept more; the bound is
        # the lower of the two rather than a per-platform limit.
        le=2147483,
        description=(
            "Server-side time limit for each profiling statement, in seconds. "
            "Defaults to unset, so a statement runs as long as it takes. A single "
            "aggregate over a very large table holds a read view for its whole "
            "duration, growing the InnoDB undo log on MySQL and blocking VACUUM on "
            "Postgres, which a limit here bounds. The limit is set on the profiling "
            "connection and restored when the table is done. Only MySQL "
            "(max_execution_time) and Postgres (statement_timeout) are implemented; "
            "other platforms ignore it. "
            "Pair it with `profiling_isolation_level: AUTOCOMMIT`; the profiler "
            "warns when the connection's isolation level undermines it. On "
            "Postgres a timed-out statement leaves the transaction aborted at "
            "every level below AUTOCOMMIT, so the table loses every per-column "
            "metric that runs after it -- quantiles, histograms, value frequencies "
            "and sample values. On MySQL nothing is lost that way, but REPEATABLE "
            "READ and SERIALIZABLE hold the read view from the first statement to "
            "the commit, so a per-statement limit does not bound the thing this "
            "option exists to bound; AUTOCOMMIT or READ COMMITTED restores it. "
            "Under AUTOCOMMIT it bounds a statement, not a table, and it does not "
            "abandon the table: a statement that exceeds the limit is retried one "
            "query at a time, so the columns whose own query then succeeds are "
            "still profiled and only the slow ones lose their metrics. A table is "
            "left without field profiles only when the row count itself times out. "
            "One whose columns are each slow enough to time out therefore costs "
            "roughly this limit per profiling query, which on a wide table is many "
            "multiples of it."
        ),
    )

    @field_validator("profiling_isolation_level", mode="before")
    @classmethod
    def _normalize_profiling_isolation_level(cls, value: Any) -> Any:
        # Accept case/underscore variants (read_committed → READ COMMITTED) so the
        # enum rejects typos at config-parse time while still matching the SQL
        # standard names with spaces. Empty/whitespace → None (leave unset).
        if value is None or isinstance(value, ProfilingIsolationLevel):
            return value
        if not isinstance(value, str):
            return value
        normalized = value.strip().upper().replace("_", " ")
        return normalized or None

    partition_profiling_enabled: Annotated[
        bool, SupportedSources(["athena", "bigquery"])
    ] = Field(
        default=True,
        description="Whether to profile partitioned tables. Only BigQuery and Aws Athena supports this. "
        "If enabled, latest partition data is used for profiling.",
    )
    partition_datetime: Annotated[
        Optional[datetime.datetime], SupportedSources(["bigquery"])
    ] = Field(
        default=None,
        description="If specified, profile only the partition which matches this datetime. "
        "If not specified, profile the latest partition. Only Bigquery supports this.",
    )
    use_sampling: Annotated[bool, SupportedSources(["bigquery", "snowflake"])] = Field(
        # Defaults to False here and is overridden to True by the two sources that
        # implement sampling, so the flag is never on where it does nothing.
        default=False,
        description="Whether to profile column level stats on a sample of the table rather than all "
        "of it. Only BigQuery and Snowflake implement sampling, and it is on by default there; "
        "on every other source this option has no effect. Smaller tables are not sampled.",
    )

    sample_size: Annotated[
        int, SupportedSources(["bigquery", "kafka", "snowflake"])
    ] = Field(
        default=10000,
        description="Number of rows to be sampled from table for column level profiling. "
        "On BigQuery and Snowflake this applies only when `use_sampling` is on. Kafka "
        "reads it independently of `use_sampling`, as the number of messages to sample, "
        "and chooses between them with its own `sampling_strategy`.",
    )

    profile_external_tables: Annotated[
        bool, SupportedSources(["bigquery", "redshift", "snowflake"])
    ] = Field(
        default=False,
        description="Whether to profile external tables. Only Snowflake, BigQuery and Redshift support this.",
    )

    tags_to_ignore_sampling: Optional[List[str]] = pydantic.Field(
        default=None,
        description=(
            "Fixed list of tags to ignore sampling. Each entry may be a full tag URN"
            " (e.g. `urn:li:tag:my_tag`) or just the tag name (e.g. `my_tag`)."
            " If not specified, tables will be sampled based on `use_sampling`."
            " Resolving these tags queries the DataHub server. When that lookup"
            " fails, the table is treated as tagged rather than untagged: row,"
            " null and distinct counts are still profiled, but column values"
            " (sample values, min/max/mean, stddev, median, histograms,"
            " quantiles and distinct value frequencies) are not, and a warning"
            " is reported."
        ),
    )

    @field_validator("tags_to_ignore_sampling")
    @classmethod
    def _validate_tags_to_ignore_sampling(
        cls, value: Optional[List[str]]
    ) -> Optional[List[str]]:
        # Parsed here so a typo fails the recipe with the offending entry. The
        # profiler parses these again while resolving tags, inside a handler
        # that answers any failure with "treat the table as tagged" -- so an
        # unvalidated typo would silently drop every column value for every
        # table, reported as a DataHub outage. Same call the profiler makes, so
        # parse time and profile time accept exactly the same set.
        for tag in value or []:
            try:
                TagUrn(tag)
            except Exception as e:
                raise ValueError(
                    f"tags_to_ignore_sampling entry {tag!r} is not a valid tag "
                    f"name or tag URN: {e}"
                ) from e
        return value

    profile_nested_fields: bool = Field(
        default=False,
        description="Whether to profile complex types like structs, arrays and maps. ",
    )

    nested_field_max_depth: pydantic.PositiveInt = Field(
        default=10,
        description="Maximum recursion depth when flattening nested JSON structures during profiling. "
        "Lower values prevent recursion errors but may truncate deeply nested data. "
        "Applies to connectors that process dynamic JSON content (e.g., Kafka, MongoDB, Elasticsearch).",
    )

    @model_validator(mode="after")
    def warn_if_flatten_without_query_combiner(self) -> "ProfilingConfig":
        # Warn rather than raise: disabling the combiner is a legitimate way to
        # troubleshoot a profiling run, and that should not start failing just
        # because the flatten flag was left on.
        if self.query_combiner_flatten_enabled and not self.query_combiner_enabled:
            logger.warning(
                "query_combiner_flatten_enabled has no effect while "
                "query_combiner_enabled is false: the combiner short-circuits "
                "before the flatten path runs, so no queries will be flattened."
            )
        return self

    @model_validator(mode="before")
    @classmethod
    def deprecate_bigquery_temp_table_schema(cls, values):
        # TODO: Update docs to remove mention of this field.
        if "bigquery_temp_table_schema" in values:
            logger.warning(
                "The bigquery_temp_table_schema config is no longer required. Please remove it from your config.",
            )
            del values["bigquery_temp_table_schema"]
        return values

    @model_validator(mode="before")
    @classmethod
    def ensure_field_level_settings_are_normalized(
        cls, values: Dict[str, Any]
    ) -> Dict[str, Any]:
        max_num_fields_to_profile_key = "max_number_of_fields_to_profile"
        max_num_fields_to_profile = values.get(max_num_fields_to_profile_key)

        # Disable all field-level metrics.
        if values.get("profile_table_level_only"):
            for field_level_metric in cls.model_fields:
                if field_level_metric.startswith("include_field_"):
                    if values.get(field_level_metric):
                        raise ValueError(
                            "Cannot enable field-level metrics if profile_table_level_only is set"
                        )
                    values[field_level_metric] = False

            assert max_num_fields_to_profile is None, (
                f"{max_num_fields_to_profile_key} should be set to None"
            )

        # Disable expensive queries.
        if values.get("turn_off_expensive_profiling_metrics"):
            expensive_field_level_metrics: List[str] = [
                "include_field_quantiles",
                "include_field_distinct_value_frequencies",
                "include_field_histogram",
                "include_field_sample_values",
            ]
            for expensive_field_metric in expensive_field_level_metrics:
                values.setdefault(expensive_field_metric, False)

            # By default, we profile at most 10 non-filtered columns in this mode.
            values.setdefault(max_num_fields_to_profile_key, 10)

        return values

    def any_field_level_metrics_enabled(self) -> bool:
        return any(
            getattr(self, field_name)
            for field_name in self.__class__.model_fields
            if field_name.startswith("include_field_")
        )

    def config_for_telemetry(self) -> Dict[str, Any]:
        config_dict = self.model_dump()

        return {
            flag: config_dict[flag]
            for flag in config_dict
            if flag in _PROFILING_FLAGS_TO_REPORT or flag.startswith("include_field_")
        }


def coerce_profiling_config_instance(v: object) -> object:
    """Normalize a `profiling` block so a source's own ProfilingConfig subclass can validate it.

    A code caller may pass a ProfilingConfig instance rather than a YAML dict.
    Re-validating it as the subclass runs ProfilingConfig's inherited
    before-validators, which assume a dict and raise on a model instance, so it
    has to be dumped back to plain data first.

    `exclude_unset` is what makes the dump safe: a full dump carries every
    field at *this* class's default, which would pin a field the subclass
    overrides -- `use_sampling`, which BigQuery and Snowflake turn back on --
    to the shared default and silently profile the whole table. Only the fields
    the caller (or a before-validator) actually set survive, so everything else
    falls through to the subclass's own defaults.
    """
    if isinstance(v, ProfilingConfig):
        return v.model_dump(exclude_unset=True)
    return v
