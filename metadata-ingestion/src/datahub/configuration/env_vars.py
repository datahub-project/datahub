# ABOUTME: Central registry for all environment variables used in metadata-ingestion.
# ABOUTME: All environment variable reads should go through this module for discoverability and maintainability.

import functools
import logging
import os
from typing import Literal, Optional

logger = logging.getLogger(__name__)

# Sink types that a no-sink recipe can default to. These match the YAML `sink:`
# type names (datahub-rest / datahub-kafka), not shorthand.
DEFAULT_SINK_REST = "datahub-rest"
DEFAULT_SINK_KAFKA = "datahub-kafka"

# ============================================================================
# Core DataHub Configuration
# ============================================================================


def get_gms_url() -> Optional[str]:
    """Complete GMS URL (takes precedence over separate host/port)."""
    return os.getenv("DATAHUB_GMS_URL")


def get_gms_host() -> Optional[str]:
    """GMS host (fallback for URL, deprecated)."""
    return os.getenv("DATAHUB_GMS_HOST")


def get_gms_port() -> Optional[str]:
    """GMS port number."""
    return os.getenv("DATAHUB_GMS_PORT")


def get_gms_protocol() -> str:
    """Protocol for GMS connection (http/https)."""
    return os.getenv("DATAHUB_GMS_PROTOCOL", "http")


def get_gms_token() -> Optional[str]:
    """Authentication token for GMS."""
    return os.getenv("DATAHUB_GMS_TOKEN")


def get_username() -> Optional[str]:
    """Username for generating access tokens."""
    return os.getenv("DATAHUB_USERNAME")


def get_password() -> Optional[str]:
    """Password for generating access tokens."""
    return os.getenv("DATAHUB_PASSWORD")


def get_system_client_id() -> Optional[str]:
    """System client ID for OAuth/auth."""
    return os.getenv("DATAHUB_SYSTEM_CLIENT_ID")


def get_system_client_secret() -> Optional[str]:
    """System client secret for OAuth/auth."""
    return os.getenv("DATAHUB_SYSTEM_CLIENT_SECRET")


def get_skip_config() -> bool:
    """Skip loading config file (forces env variables)."""
    return os.getenv("DATAHUB_SKIP_CONFIG", "").lower() == "true"


def get_gms_base_path() -> str:
    """Base path for GMS API endpoints."""
    return os.getenv("DATAHUB_GMS_BASE_PATH", "")


# ============================================================================
# Ingestion Sink Configuration
# ============================================================================


def get_ingestion_default_sink() -> str:
    """Sink type for a recipe that does not specify one.

    Returns one of ``datahub-rest`` (the default) or ``datahub-kafka``. An
    unset, blank, or unrecognized ``DATAHUB_INGESTION_DEFAULT_SINK`` resolves to
    ``datahub-rest`` -- unrecognized values also log a warning -- so the historical
    REST behavior is always the safe fallback.
    """
    raw = os.getenv("DATAHUB_INGESTION_DEFAULT_SINK", DEFAULT_SINK_REST).strip().lower()
    if raw not in (DEFAULT_SINK_REST, DEFAULT_SINK_KAFKA):
        logger.warning(
            "Unrecognized DATAHUB_INGESTION_DEFAULT_SINK=%r; falling back to %s. "
            "Accepted values: %s or %s.",
            raw,
            DEFAULT_SINK_REST,
            DEFAULT_SINK_REST,
            DEFAULT_SINK_KAFKA,
        )
        return DEFAULT_SINK_REST
    return raw


def get_kafka_sink_bootstrap() -> Optional[str]:
    """Kafka bootstrap servers for the default Kafka ingestion sink.

    Reuses the DataHub-wide KAFKA_BOOTSTRAP_SERVER convention (same broker GMS /
    consumers use) rather than a sink-specific var, so ingestion targets the
    same cluster as the rest of the platform.
    """
    return os.getenv("KAFKA_BOOTSTRAP_SERVER")


def _get_int_env(var: str, default: int) -> int:
    """Parse an int env var, raising a clear error naming the offending variable.

    Avoids a bare ValueError ("invalid literal for int()...") that operators
    can't trace back to a specific env var / ConfigMap key.
    """
    raw = os.getenv(var)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        raise ValueError(
            f"Environment variable {var}={raw!r} is not a valid integer."
        ) from None


def get_kafka_sink_queue_max_kbytes() -> int:
    """Per-producer local queue size cap (KiB) for the default Kafka ingestion sink.

    Bounds producer buffer memory so backpressure engages before OOM. Peak
    buffer memory ~= num_producers * this value. Default 128 MiB.
    """
    return _get_int_env("DATAHUB_KAFKA_SINK_QUEUE_MAX_KBYTES", 131072)


def get_kafka_sink_queue_max_messages() -> int:
    """Per-producer local queue size cap (msg count) for the default Kafka ingestion sink."""
    return _get_int_env("DATAHUB_KAFKA_SINK_QUEUE_MAX_MESSAGES", 20000)


def get_kafka_sink_linger_ms() -> int:
    """Producer linger.ms (send batching window) for the default Kafka ingestion sink."""
    return _get_int_env("DATAHUB_KAFKA_SINK_LINGER_MS", 100)


def get_kafka_sink_max_message_bytes() -> int:
    """Max serialized message size (bytes) the default Kafka ingestion sink will send.

    librdkafka's own default is ~1 MiB -- stricter than GMS's aspect limit, so
    without this an aspect REST would accept could be rejected over Kafka.
    Defaults to 5 MiB to match DataHub's default MCP topic ``max.message.bytes``.
    Must be <= the broker/topic ``max.message.bytes`` or the broker rejects the
    produce. An oversized aspect degrades to the sink's REST fallback when one is
    configured (parity with the REST sink's ~16 MiB cap); with no fallback it
    fails the record (reported), never silent.
    """
    return _get_int_env("DATAHUB_KAFKA_SINK_MAX_MESSAGE_BYTES", 5242880)


def get_kafka_sink_init_probe_timeout() -> int:
    """Per-check timeout (seconds) for the Kafka ingestion sink's init reachability probe.

    The probe runs whenever the Kafka default sink is selected
    (DATAHUB_INGESTION_DEFAULT_SINK=kafka) -- no separate on/off flag. Bounds
    both the broker metadata fetch and the schema-registry request so a
    misconfigured endpoint dies in seconds at startup. Default 10s.
    """
    return _get_int_env("DATAHUB_KAFKA_SINK_INIT_PROBE_TIMEOUT", 10)


# Env-configured OAuth (DATAHUB_AUTH_TYPE)
# Parsed into an AuthConfig by datahub.ingestion.auth.env.
# ============================================================================


def get_auth_type() -> Optional[str]:
    """Env-configured OAuth provider type (k8s_oidc / azure_entra / oidc_client_credentials)."""
    return os.getenv("DATAHUB_AUTH_TYPE")


def get_auth_token_file() -> Optional[str]:
    """Path to the projected service-account token file (k8s_oidc)."""
    return os.getenv("DATAHUB_AUTH_TOKEN_FILE")


def get_auth_audience() -> Optional[str]:
    """Expected token audience (k8s_oidc, oidc_client_credentials)."""
    return os.getenv("DATAHUB_AUTH_AUDIENCE")


def get_auth_scope() -> Optional[str]:
    """OAuth scope (oidc_client_credentials)."""
    return os.getenv("DATAHUB_AUTH_SCOPE")


def get_auth_token_endpoint() -> Optional[str]:
    """IdP token endpoint URL (oidc_client_credentials)."""
    return os.getenv("DATAHUB_AUTH_TOKEN_ENDPOINT")


def get_auth_client_id() -> Optional[str]:
    """OAuth client id (oidc_client_credentials)."""
    return os.getenv("DATAHUB_AUTH_CLIENT_ID")


def get_auth_client_secret() -> Optional[str]:
    """OAuth client secret (oidc_client_credentials)."""
    return os.getenv("DATAHUB_AUTH_CLIENT_SECRET")


def get_auth_azure_tenant_id() -> Optional[str]:
    """Azure Entra tenant id (azure_entra)."""
    return os.getenv("DATAHUB_AUTH_AZURE_TENANT_ID")


def get_auth_azure_client_id() -> Optional[str]:
    """Azure Entra client id (azure_entra)."""
    return os.getenv("DATAHUB_AUTH_AZURE_CLIENT_ID")


def get_auth_azure_scope() -> Optional[str]:
    """Azure Entra token scope (azure_entra)."""
    return os.getenv("DATAHUB_AUTH_AZURE_SCOPE")


def get_auth_azure_client_secret() -> Optional[str]:
    """Azure Entra client secret; omit for workload identity (azure_entra)."""
    return os.getenv("DATAHUB_AUTH_AZURE_CLIENT_SECRET")


# ============================================================================
# REST Emitter Configuration
# ============================================================================


def get_rest_emitter_default_retry_max_times() -> str:
    """Max retry attempts for failed requests."""
    return os.getenv("DATAHUB_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES", "4")


def get_rest_emitter_429_retry_multiplier() -> int:
    """Multiplier for 429 retry backoff.

    Number of retries will effectively be this value * get_rest_emitter_default_retry_max_times().
    """
    return int(os.getenv("DATAHUB_REST_EMITTER_429_RETRY_MULTIPLIER", "2")) or 1


def get_rest_emitter_default_pool_connections() -> int:
    """Max number of different hosts to cache connection pools for."""
    return int(os.getenv("DATAHUB_REST_EMITTER_DEFAULT_POOL_CONNECTIONS", "100"))


def get_rest_emitter_default_pool_maxsize() -> int:
    """Max connections per host in each connection pool."""
    return int(os.getenv("DATAHUB_REST_EMITTER_DEFAULT_POOL_MAXSIZE", "100"))


def get_rest_emitter_batch_max_payload_bytes() -> int:
    """Maximum payload size in bytes for batch operations."""
    return int(
        os.getenv("DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES", str(15 * 1024 * 1024))
    )


def get_rest_emitter_batch_max_payload_length() -> int:
    """Maximum number of MCPs per batch."""
    return int(os.getenv("DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_LENGTH", "200"))


def get_rest_emitter_fail_on_rejected_proposals() -> bool:
    """Raise, rather than warn, when GMS writes a Rest.li batch without some of its proposals."""
    return (
        os.getenv("DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", "").lower()
        == "true"
    )


def get_emit_mode() -> Optional[str]:
    """Emission mode (SYNC_PRIMARY, SYNC_WAIT, ASYNC, ASYNC_WAIT)."""
    return os.getenv("DATAHUB_EMIT_MODE")


def get_rest_emitter_default_endpoint() -> Optional[str]:
    """REST endpoint type (RESTLI or OPENAPI)."""
    return os.getenv("DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT")


def get_emitter_trace() -> bool:
    """Enable detailed emitter tracing."""
    return os.getenv("DATAHUB_EMITTER_TRACE", "").lower() == "true"


# ============================================================================
# REST Sink Configuration
# ============================================================================


def get_rest_sink_default_max_threads() -> int:
    """Max thread pool size for async operations."""
    return int(os.getenv("DATAHUB_REST_SINK_DEFAULT_MAX_THREADS", "15"))


def get_rest_sink_default_mode() -> Optional[str]:
    """Sink mode (SYNC, ASYNC, ASYNC_BATCH)."""
    return os.getenv("DATAHUB_REST_SINK_DEFAULT_MODE")


def get_rest_sink_default_tcp_keepalive() -> bool:
    """Default value for tcp_keepalive on the REST sink / DataHub client"""
    return os.getenv("DATAHUB_REST_SINK_DEFAULT_TCP_KEEPALIVE", "").lower() == "true"


# ============================================================================
# Telemetry & Monitoring
# ============================================================================


def get_telemetry_timeout() -> str:
    """Telemetry timeout in seconds."""
    return os.getenv("DATAHUB_TELEMETRY_TIMEOUT", "10")


def get_sentry_dsn() -> Optional[str]:
    """Sentry error tracking DSN."""
    return os.getenv("SENTRY_DSN")


def get_sentry_environment() -> str:
    """Sentry environment (dev/prod)."""
    return os.getenv("SENTRY_ENVIRONMENT", "dev")


# ============================================================================
# Report Configuration
# ============================================================================


def get_report_failure_sample_size() -> int:
    """Maximum number of failure entries to include in the report."""
    return int(os.getenv("DATAHUB_REPORT_FAILURE_SAMPLE_SIZE", "10"))


def get_report_warning_sample_size() -> int:
    """Maximum number of warning entries to include in the report."""
    return int(os.getenv("DATAHUB_REPORT_WARNING_SAMPLE_SIZE", "10"))


def get_report_info_sample_size() -> int:
    """Maximum number of info entries to include in the report."""
    return int(os.getenv("DATAHUB_REPORT_INFO_SAMPLE_SIZE", "10"))


def get_progress_report_max_failures() -> int:
    """Maximum number of failure entries in intermediate progress reports."""
    return int(os.getenv("DATAHUB_PROGRESS_REPORT_MAX_FAILURES", "10"))


def get_progress_report_max_warnings() -> int:
    """Maximum number of warning entries in intermediate progress reports."""
    return int(os.getenv("DATAHUB_PROGRESS_REPORT_MAX_WARNINGS", "10"))


def get_progress_report_max_infos() -> int:
    """Maximum number of info entries in intermediate progress reports."""
    return int(os.getenv("DATAHUB_PROGRESS_REPORT_MAX_INFOS", "10"))


# ============================================================================
# Logging & Debug Configuration
# ============================================================================


def get_suppress_logging_manager() -> Optional[str]:
    """Suppress DataHub logging manager initialization."""
    return os.getenv("DATAHUB_SUPPRESS_LOGGING_MANAGER")


def get_no_color() -> bool:
    """Disable colored logging output."""
    return os.getenv("NO_COLOR", "").lower() == "true"


def get_test_mode() -> Optional[str]:
    """Indicates running in test context."""
    return os.getenv("DATAHUB_TEST_MODE")


def get_debug() -> bool:
    """Enable debug mode."""
    return os.getenv("DATAHUB_DEBUG", "").lower() in ("true", "1")


def get_disable_secret_masking() -> bool:
    """
    Disable secret masking for debugging purposes.

    WARNING: Only use this in development/debugging scenarios.
    Disabling secret masking will expose sensitive information in logs.
    """
    return os.getenv("DATAHUB_DISABLE_SECRET_MASKING", "").lower() in ("true", "1")


def get_disable_agent_probe_raw_access() -> bool:
    """
    Refuse the recipe probe's raw passthrough commands (`sql`, `api`).

    For an operator who does not want an agent issuing its own queries or API
    calls against a source at all. It withholds only the commands that take a
    caller-supplied query or path.

    On most connectors the typed listings keep working, so recipe diagnosis
    still functions -- this said so unconditionally and was wrong about the
    two that matter most. Snowflake exposes `sql` as its ONLY probe command, so
    setting this withholds its probe entirely. BigQuery also declares
    `projects`, which takes no caller-supplied query or path, so its probe is
    narrowed rather than withheld: `projects` still authenticates and lists
    what the recipe would consider. The
    refusal message names what is left for the connector in hand rather than
    promising something in general.

    An environment variable rather than a recipe field because the agent authors
    the recipe: a field there would let it grant itself the access. Set it where
    the probe runs (the ingestion executor).
    """
    return os.getenv("DATAHUB_PROBE_DISABLE_RAW_ACCESS", "").lower() in ("true", "1")


def get_probe_disabled() -> bool:
    """Whether the probe may open a connection to the source at all.

    The wider switch. DATAHUB_PROBE_DISABLE_RAW_ACCESS withholds the
    caller-supplied `sql` and `api` passthroughs and leaves every typed
    listing live -- which is the right granularity for "no arbitrary
    queries" and the wrong one for "this agent does not touch my source".
    Those listings still authenticate and still return metadata.

    This refuses every `probe run <command>`, typed listing as much as
    passthrough. Enforced in run_probe_method, the one function every probe
    command funnels through, so it covers commands that do not exist yet.

    SCOPE, stated precisely because a security control that promises more
    than it delivers is worse than none: `recipe test-connection` is NOT
    gated. It opens a connection and authenticates, but it is not a probe
    command -- it predates the probe group and verifying that a recipe's
    credentials work is a different act from reading the source's metadata.
    An earlier version of this docstring listed it as covered, which was
    left behind when the gate on it was removed. If the requirement is
    "this process must not reach the source at all", this switch alone does
    not give you that.

    Deliberately not everything. `recipe describe`, `recipe scaffold`,
    `recipe validate`, `probe methods` and `probe filter` need no
    connection -- they read the connector's own declarations and judge names
    the caller already has. Disabling those too would stop an agent learning
    what a recipe needs or checking one it has written, which is work that
    never reaches the source. The line is the connection, not the feature.

    An environment variable rather than a recipe field, for the same reason
    as the switch above: the agent authors the recipe, so a field there
    would let it grant itself the access. Set it where the probe runs (the
    ingestion executor).
    """
    return os.getenv("DATAHUB_PROBE_DISABLED", "").lower() in ("true", "1")


def get_probe_verbose_logs() -> bool:
    """The local-debugging switch for probes: reused code's logs as logged,
    and the withheld text of its errors.

    Off by default: during a probe, every log record the framework did not
    write is scrubbed and loses its traceback, and a provider's silenced
    loggers are dropped (see agent.log_guard); an error the framework does
    not trust is named by class and code only (see agent.error_policy),
    because both quote connection strings and request URLs. When on, logs
    pass through and each withheld error text is appended to its label,
    still scrubbed. For a person debugging a connector, not for an agent.
    """
    return os.getenv("DATAHUB_PROBE_VERBOSE_LOGS", "").lower() in ("true", "1")


# ============================================================================
# Data Processing Configuration
# ============================================================================


def get_disable_executor_task_secret_scope() -> bool:
    """Turn off per-task secret scopes in the executor (on by default).

    An operational rollback, not a tuning knob. With scopes off, every task's
    secrets go to the one process-global registry, as they did before scopes
    existed: masking then over-masks across tasks -- a later task's output
    redacted against an earlier task's secret, with that task's variable
    name in the marker -- but never under-masks. Read per task, so a
    restart with the variable set is enough to switch.
    """
    return os.getenv("DATAHUB_DISABLE_EXECUTOR_TASK_SECRET_SCOPE", "").lower() in (
        "true",
        "1",
    )


def get_sql_agg_query_log() -> str:
    """SQL aggregator query logging level."""
    return os.getenv("DATAHUB_SQL_AGG_QUERY_LOG", "DISABLED")


# "shadow": v2 runs alongside v1, and v1 answers.
LookupVersion = Literal["v1", "v2", "shadow"]


def get_configured_lookup_version() -> LookupVersion:
    """SchemaResolver lookup version set by DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2; v1 by default."""
    value = os.getenv("DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2", "").strip().lower()
    if value == "true":
        return "v2"
    if value == "shadow":
        return "shadow"
    if value not in ("", "false"):
        _warn_unrecognized_lookup_version(value)
    return "v1"


@functools.lru_cache(maxsize=None)
def _warn_unrecognized_lookup_version(value: str) -> None:
    logger.warning(
        "Unrecognized DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2=%r; running SchemaResolver "
        "lookup v1. Accepted values: true, false, shadow.",
        value,
    )


def get_sql_agg_skip_joins() -> bool:
    """Skip join processing in SQL aggregator (default: False)."""
    return os.getenv("DATAHUB_SQL_AGG_SKIP_JOINS", "").lower() == "true"


def get_sql_agg_max_queries_per_downstream() -> int:
    """Optional cap on the queries considered for one downstream table's lineage.

    0 (the default) means no cap: every query is considered, most recent first.
    Setting it keeps only the newest N parsed queries per downstream, which can drop
    an upstream that only an older query references; use it as a safety valve for
    runtime, not as the default.
    """
    var = "DATAHUB_SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM"
    limit = _get_int_env(var, 0)
    if limit < 0:
        raise ValueError(
            f"Environment variable {var}={limit} must be 0 (no cap) or more."
        )
    return limit


def get_sql_parse_cache_size() -> int:
    """SQL parse result cache size (number of entries)."""
    return int(os.getenv("DATAHUB_SQL_PARSE_CACHE_SIZE", "1000"))


def get_sql_parse_max_nesting_depth() -> int:
    """Deepest nesting (brackets, CASE, chained NOTs, ...) we hand to the SQL parser.

    Queries nested deeper fail to parse with a normal, handled error. Compiled sqlglot
    has no recursion limit of its own, so without this they can overflow the C stack
    and kill the process. 0 turns the check off.
    """
    var = "DATAHUB_SQL_PARSE_MAX_NESTING_DEPTH"
    limit = _get_int_env(var, 200)
    if limit < 0:
        raise ValueError(
            f"Environment variable {var}={limit} must be 0 (no limit) or more."
        )
    return limit


def get_sql_lineage_timeout_seconds() -> int:
    """Budget for generating column-level lineage for one query, in seconds.

    Measured on the wall clock, so a host that stalls under load spends the budget
    without the parser doing any work. Raise it where lineage is being dropped on
    queries that are merely slow to parse rather than pathological.
    """
    return _get_int_env("SQL_LINEAGE_TIMEOUT_SECONDS", 10)


def get_max_transform_operation_length() -> Optional[int]:
    """Characters of transformOperation kept before "..." in fine-grained lineage; None when unset."""
    var = "DATAHUB_MAX_TRANSFORM_OPERATION_LENGTH"
    if not os.getenv(var, "").strip():
        return None
    length = _get_int_env(var, 1)
    if length < 1:
        raise ValueError(f"Environment variable {var}={length} must be at least 1.")
    return length


def get_ingestion_gc_threshold() -> int:
    """Gen0 garbage collection threshold for `datahub ingest run`; 0 keeps Python's own.

    Python's default (700 up to 3.12, 2,000 from 3.13) makes collections a large share
    of the runtime when a source parses a lot of SQL, because syntax trees are made of
    very many small objects. A higher value trades a little peak memory for fewer
    collections.
    """
    var = "DATAHUB_INGESTION_GC_THRESHOLD"
    threshold = _get_int_env(var, 50_000)
    # gc.set_threshold takes a C int.
    if not 0 <= threshold < 2**31:
        raise ValueError(
            f"Environment variable {var}={threshold} must be between 0 (off) and {2**31 - 1}."
        )
    return threshold


def get_dataset_urn_to_lower() -> str:
    """Convert dataset URNs to lowercase."""
    return os.getenv("DATAHUB_DATASET_URN_TO_LOWER", "false")


# ============================================================================
# Integration-Specific Configuration
# ============================================================================


def get_kafka_schema_registry_url() -> Optional[str]:
    """Kafka schema registry URL."""
    return os.getenv("KAFKA_SCHEMAREGISTRY_URL")


def get_kafka_auto_register_schemas() -> bool:
    """Auto-register MCE/MCP schemas with the Kafka Schema Registry (default: True).

    Set to "false" when the ingestion user only has read access to the Schema
    Registry; the schemas must then be pre-registered.
    """
    return os.getenv("DATAHUB_KAFKA_AUTO_REGISTER_SCHEMAS", "true").lower() == "true"


def get_spark_version() -> Optional[str]:
    """Spark version (for S3 source)."""
    return os.getenv("SPARK_VERSION")


def get_vertexai_disable_parallelism() -> bool:
    """Disable parallel resource fetching in Vertex AI connector."""
    return os.getenv("DATAHUB_VERTEXAI_DISABLE_PARALLELISM", "").lower() in (
        "1",
        "true",
    )


def get_bigquery_schema_parallelism() -> int:
    """Parallelism level for BigQuery schema extraction."""
    return int(os.getenv("DATAHUB_BIGQUERY_SCHEMA_PARALLELISM", "20"))


def get_snowflake_schema_parallelism() -> int:
    """Parallelism level for Snowflake schema extraction."""
    return int(os.getenv("DATAHUB_SNOWFLAKE_SCHEMA_PARALLELISM", "20"))


def get_powerbi_m_query_parse_timeout() -> int:
    """Timeout for PowerBI M query parsing."""
    return int(os.getenv("DATAHUB_POWERBI_M_QUERY_PARSE_TIMEOUT", "60"))


def get_trace_powerbi_mquery_parser() -> bool:
    """Enable PowerBI M query parser tracing."""
    return os.getenv("DATAHUB_TRACE_POWERBI_MQUERY_PARSER", "").lower() == "true"


def get_lookml_git_test_ssh_key() -> Optional[str]:
    """SSH key for LookML Git tests."""
    return os.getenv("DATAHUB_LOOKML_GIT_TEST_SSH_KEY")


# ============================================================================
# AWS/Cloud Configuration
# ============================================================================


def get_aws_lambda_function_name() -> Optional[str]:
    """Indicates running in AWS Lambda."""
    return os.getenv("AWS_LAMBDA_FUNCTION_NAME")


def get_aws_execution_env() -> Optional[str]:
    """AWS execution environment."""
    return os.getenv("AWS_EXECUTION_ENV")


def get_aws_web_identity_token_file() -> Optional[str]:
    """OIDC token file path."""
    return os.getenv("AWS_WEB_IDENTITY_TOKEN_FILE")


def get_aws_role_arn() -> Optional[str]:
    """AWS role ARN for OIDC."""
    return os.getenv("AWS_ROLE_ARN")


def get_aws_app_runner_service_id() -> Optional[str]:
    """AWS App Runner service ID."""
    return os.getenv("AWS_APP_RUNNER_SERVICE_ID")


def get_ecs_container_metadata_uri_v4() -> Optional[str]:
    """ECS metadata endpoint v4."""
    return os.getenv("ECS_CONTAINER_METADATA_URI_V4")


def get_ecs_container_metadata_uri() -> Optional[str]:
    """ECS metadata endpoint v3."""
    return os.getenv("ECS_CONTAINER_METADATA_URI")


def get_elastic_beanstalk_environment_name() -> Optional[str]:
    """Elastic Beanstalk environment."""
    return os.getenv("ELASTIC_BEANSTALK_ENVIRONMENT_NAME")


# ============================================================================
# Docker & Local Development
# ============================================================================


def get_compose_project_name() -> str:
    """Docker Compose project name."""
    return os.getenv("DATAHUB_COMPOSE_PROJECT_NAME", "datahub")


def get_skip_quickstart_memory_check() -> bool:
    """Skip the quickstart preflight Docker memory check (run_quickstart_preflight_checks).

    The check exists as a safety net against silently-unstable quickstart runs on
    under-provisioned Docker, not a hard platform requirement. Operators who've already
    tuned per-service JVM heaps to fit a smaller memory ceiling, or are knowingly
    accepting the risk (e.g. a smaller profile, or hardware they've validated themselves),
    currently have no way to bypass it.
    """
    return os.getenv("DATAHUB_QUICKSTART_SKIP_MEMORY_CHECK", "").lower() in ("true", "1")


def get_docker_compose_base() -> Optional[str]:
    """Base path for Docker Compose files."""
    return os.getenv("DOCKER_COMPOSE_BASE")


def get_datahub_version() -> Optional[str]:
    """DataHub version (set during docker init)."""
    return os.getenv("DATAHUB_VERSION")


def get_mapped_mysql_port() -> Optional[str]:
    """MySQL port mapping (set during docker init)."""
    return os.getenv("DATAHUB_MAPPED_MYSQL_PORT")


def get_mapped_kafka_broker_port() -> Optional[str]:
    """Kafka broker port mapping (set during docker init)."""
    return os.getenv("DATAHUB_MAPPED_KAFKA_BROKER_PORT")


def get_mapped_elastic_port() -> Optional[str]:
    """Elasticsearch port mapping (set during docker init)."""
    return os.getenv("DATAHUB_MAPPED_ELASTIC_PORT")


def get_metadata_service_auth_enabled() -> str:
    """Enable/disable auth in Docker."""
    return os.getenv("METADATA_SERVICE_AUTH_ENABLED", "false")


def get_ui_ingestion_default_cli_version() -> Optional[str]:
    """CLI version for UI ingestion (set during init)."""
    return os.getenv("UI_INGESTION_DEFAULT_CLI_VERSION")


# ============================================================================
# Utility & Helper Configuration
# ============================================================================


def get_datahub_component() -> str:
    """Component name for user agent tracking."""
    return os.getenv("DATAHUB_COMPONENT", "datahub")


def get_force_local_quickstart_mapping() -> str:
    """Force local quickstart mapping file."""
    return os.getenv("FORCE_LOCAL_QUICKSTART_MAPPING", "")


def get_dataproduct_external_url() -> Optional[str]:
    """External URL for data products."""
    return os.getenv("DATAHUB_DATAPRODUCT_EXTERNAL_URL")


def get_override_sqlite_version_req() -> str:
    """Override SQLite version requirement."""
    return os.getenv("OVERRIDE_SQLITE_VERSION_REQ", "")


def get_update_entity_registry() -> str:
    """Update entity registry during tests."""
    return os.getenv("UPDATE_ENTITY_REGISTRY", "false")


def get_ci() -> Optional[str]:
    """Indicates running in CI environment."""
    return os.getenv("CI")


def is_ci() -> bool:
    """Check if running in a CI environment.

    Returns True if running in a CI environment.

    Checks multiple indicators:
    - CI environment variable (set by most CI systems like GitHub Actions, GitLab CI, Travis CI, CircleCI, etc.)
    - GITHUB_ACTIONS (GitHub Actions specific, always set even on custom runners)

    This handles various CI value formats (true, 1, yes) and provides fallback
    detection for GitHub Actions workflows using custom runners that might not set
    the standard CI variable.
    """
    # Check standard CI variable (set by most CI systems)
    ci_value = os.getenv("CI", "").lower()
    if ci_value in ("true", "1", "yes"):
        return True

    # Fallback: GitHub Actions always sets GITHUB_ACTIONS=true
    # This handles Depot runners and other custom GitHub Actions runners
    return os.getenv("GITHUB_ACTIONS") == "true"
