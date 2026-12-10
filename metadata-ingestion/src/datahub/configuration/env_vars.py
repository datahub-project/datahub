# ABOUTME: Central registry for all environment variables used in metadata-ingestion.
# ABOUTME: All environment variable reads should go through this module for discoverability and maintainability.

import logging
import os
from typing import Optional

from datahub.configuration.env_var import (
    Doc,
    EnvVarGroup,
    EnvVarTier,
    declare,
)

logger = logging.getLogger(__name__)

# Sink types that a no-sink recipe can default to. These match the YAML `sink:`
# type names (datahub-rest / datahub-kafka), not shorthand.
DEFAULT_SINK_REST = "datahub-rest"
DEFAULT_SINK_KAFKA = "datahub-kafka"

# ============================================================================
# Core DataHub Configuration
# ============================================================================

_GMS_URL = declare(
    "DATAHUB_GMS_URL",
    doc=Doc(
        summary=(
            "Full URL of the GMS instance, including scheme and any port. "
            "`DATAHUB_GMS_PORT` wins over this: when it is set, the URL is rebuilt from "
            "`DATAHUB_GMS_HOST`, `DATAHUB_GMS_PORT` and `DATAHUB_GMS_PROTOCOL` and this "
            "value is ignored. Leave those unset when using this one."
        ),
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
    ),
)


def get_gms_url() -> Optional[str]:
    return _GMS_URL.get()


_GMS_HOST = declare(
    "DATAHUB_GMS_HOST",
    doc=Doc(
        summary=(
            "Host name of the GMS instance, combined with DATAHUB_GMS_PORT and "
            "DATAHUB_GMS_PROTOCOL. Prefer DATAHUB_GMS_URL: setting this without a port "
            "makes the CLI treat it as a URL, which it warns about."
        ),
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
    ),
)


def get_gms_host() -> Optional[str]:
    return _GMS_HOST.get()


_GMS_PORT = declare(
    "DATAHUB_GMS_PORT",
    doc=Doc(
        summary=(
            "Port of the GMS instance, used with DATAHUB_GMS_HOST. Setting it overrides "
            "DATAHUB_GMS_URL entirely, which is rarely what you want."
        ),
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
    ),
)


def get_gms_port() -> Optional[str]:
    return _GMS_PORT.get()


_GMS_PROTOCOL = declare(
    "DATAHUB_GMS_PROTOCOL",
    default="http",
    accepts=("http", "https"),
    doc=Doc(
        summary="Scheme used with DATAHUB_GMS_HOST and DATAHUB_GMS_PORT.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
    ),
)


def get_gms_protocol() -> str:
    return _GMS_PROTOCOL.get_as_str()


_GMS_TOKEN = declare(
    "DATAHUB_GMS_TOKEN",
    doc=Doc(
        summary="Authentication token for GMS.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
        secret=True,
    ),
)


def get_gms_token() -> Optional[str]:
    return _GMS_TOKEN.get()


_USERNAME = declare(
    "DATAHUB_USERNAME",
    doc=Doc(
        summary="Username for generating access tokens.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
    ),
)


def get_username() -> Optional[str]:
    return _USERNAME.get()


_PASSWORD = declare(
    "DATAHUB_PASSWORD",
    doc=Doc(
        summary="Password for generating access tokens.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
        secret=True,
    ),
)


def get_password() -> Optional[str]:
    return _PASSWORD.get()


_SYSTEM_CLIENT_ID = declare(
    "DATAHUB_SYSTEM_CLIENT_ID",
    doc=Doc(
        summary="System client id, for service-to-service authentication against GMS.",
        group=EnvVarGroup.CONNECTION,
    ),
)


def get_system_client_id() -> Optional[str]:
    return _SYSTEM_CLIENT_ID.get()


_SYSTEM_CLIENT_SECRET = declare(
    "DATAHUB_SYSTEM_CLIENT_SECRET",
    doc=Doc(
        summary="System client secret paired with DATAHUB_SYSTEM_CLIENT_ID.",
        group=EnvVarGroup.CONNECTION,
        secret=True,
    ),
)


def get_system_client_secret() -> Optional[str]:
    return _SYSTEM_CLIENT_SECRET.get()


_SKIP_CONFIG = declare(
    "DATAHUB_SKIP_CONFIG",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Skip loading saved connection files, so connection settings come from the "
            "environment only. Cannot be combined with `--profile`, and `DATAHUB_PROFILE` "
            "is ignored when it is set."
        ),
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
        risky=True,
    ),
)


def get_skip_config() -> bool:
    return _SKIP_CONFIG.get_as_bool()


_GMS_BASE_PATH = declare(
    "DATAHUB_GMS_BASE_PATH",
    default="",
    doc=Doc(
        summary=(
            "Path prefix inserted into the derived Kafka schema registry URL, for "
            "deployments served from a sub-path. Its one consumer builds that URL against "
            "localhost:8080, not the configured GMS address, and it does not prefix GMS "
            "API calls at all -- set DATAHUB_GMS_URL to the full path for those."
        ),
        group=EnvVarGroup.CONNECTION,
    ),
)


def get_gms_base_path() -> str:
    return _GMS_BASE_PATH.get_as_str()


# ============================================================================
# Ingestion Sink Configuration
# ============================================================================

DEFAULT_SINK = declare(
    "DATAHUB_INGESTION_DEFAULT_SINK",
    default="datahub-rest",
    accepts=("datahub-rest", "datahub-kafka"),
    doc=Doc(
        summary=(
            "Sink type for a recipe that does not specify one. Returns one of "
            "``datahub-rest`` (the default) or ``datahub-kafka``. An unset, blank, or "
            "unrecognized ``DATAHUB_INGESTION_DEFAULT_SINK`` resolves to ``datahub-rest`` "
            "-- unrecognized values also log a warning -- so the historical REST behavior "
            "is always the safe fallback."
        ),
        group=EnvVarGroup.SINK,
        tier=EnvVarTier.BASIC,
    ),
)


def get_ingestion_default_sink() -> str:
    raw = (DEFAULT_SINK.get() or "").strip().lower()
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


_KAFKA_BOOTSTRAP_SERVER = declare(
    "KAFKA_BOOTSTRAP_SERVER",
    doc=Doc(
        summary=(
            "Kafka bootstrap servers for the default Kafka ingestion sink. Reuses the "
            "DataHub-wide KAFKA_BOOTSTRAP_SERVER convention (same broker GMS / consumers "
            "use) rather than a sink-specific var, so ingestion targets the same cluster "
            "as the rest of the platform."
        ),
        group=EnvVarGroup.SINK,
    ),
)


def get_kafka_sink_bootstrap() -> Optional[str]:
    return _KAFKA_BOOTSTRAP_SERVER.get()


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


_KAFKA_SINK_QUEUE_MAX_KBYTES = declare(
    "DATAHUB_KAFKA_SINK_QUEUE_MAX_KBYTES",
    default="131072",
    doc=Doc(
        summary=(
            "Per-producer local queue size cap (KiB) for the default Kafka ingestion "
            "sink. Bounds producer buffer memory so backpressure engages before OOM. Peak "
            "buffer memory ~= num_producers * this value. Default 128 MiB."
        ),
        group=EnvVarGroup.SINK,
        format="integer",
    ),
)


def get_kafka_sink_queue_max_kbytes() -> int:
    return _KAFKA_SINK_QUEUE_MAX_KBYTES.get_as_int()


_KAFKA_SINK_QUEUE_MAX_MESSAGES = declare(
    "DATAHUB_KAFKA_SINK_QUEUE_MAX_MESSAGES",
    default="20000",
    doc=Doc(
        summary=(
            "Per-producer local queue size cap (msg count) for the default Kafka "
            "ingestion sink."
        ),
        group=EnvVarGroup.SINK,
        format="integer",
    ),
)


def get_kafka_sink_queue_max_messages() -> int:
    return _KAFKA_SINK_QUEUE_MAX_MESSAGES.get_as_int()


_KAFKA_SINK_LINGER_MS = declare(
    "DATAHUB_KAFKA_SINK_LINGER_MS",
    default="100",
    doc=Doc(
        summary=(
            "Producer linger.ms (send batching window) for the default Kafka ingestion "
            "sink."
        ),
        group=EnvVarGroup.SINK,
        format="integer",
    ),
)


def get_kafka_sink_linger_ms() -> int:
    return _KAFKA_SINK_LINGER_MS.get_as_int()


_KAFKA_SINK_MAX_MESSAGE_BYTES = declare(
    "DATAHUB_KAFKA_SINK_MAX_MESSAGE_BYTES",
    default="5242880",
    doc=Doc(
        summary=(
            "Max serialized message size (bytes) the default Kafka ingestion sink will "
            "send. librdkafka's own default is ~1 MiB -- stricter than GMS's aspect "
            "limit, so without this an aspect REST would accept could be rejected over "
            "Kafka. Defaults to 5 MiB to match DataHub's default MCP topic "
            "``max.message.bytes``. Must be <= the broker/topic ``max.message.bytes`` or "
            "the broker rejects the produce. An oversized aspect degrades to the sink's "
            "REST fallback when one is configured (parity with the REST sink's ~16 MiB "
            "cap); with no fallback it fails the record (reported), never silent."
        ),
        group=EnvVarGroup.SINK,
        format="integer",
    ),
)


def get_kafka_sink_max_message_bytes() -> int:
    return _KAFKA_SINK_MAX_MESSAGE_BYTES.get_as_int()


_KAFKA_SINK_INIT_PROBE_TIMEOUT = declare(
    "DATAHUB_KAFKA_SINK_INIT_PROBE_TIMEOUT",
    default="10",
    doc=Doc(
        summary=(
            "Per-check timeout (seconds) for the Kafka ingestion sink's init reachability "
            "probe. The probe runs whenever the Kafka default sink is selected "
            "(DATAHUB_INGESTION_DEFAULT_SINK=datahub-kafka) -- no separate on/off flag. "
            "Bounds both the broker metadata fetch and the schema-registry request so a "
            "misconfigured endpoint dies in seconds at startup. Default 10s."
        ),
        group=EnvVarGroup.SINK,
        format="integer",
    ),
)


def get_kafka_sink_init_probe_timeout() -> int:
    return _KAFKA_SINK_INIT_PROBE_TIMEOUT.get_as_int()


# Env-configured OAuth (DATAHUB_AUTH_TYPE)
# Parsed into an AuthConfig by datahub.ingestion.auth.env.
# ============================================================================

_AUTH_TYPE = declare(
    "DATAHUB_AUTH_TYPE",
    accepts=("k8s_oidc", "azure_entra", "oidc_client_credentials"),
    doc=Doc(
        summary=(
            "Env-configured OAuth provider type (k8s_oidc / azure_entra / "
            "oidc_client_credentials)."
        ),
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_type() -> Optional[str]:
    return _AUTH_TYPE.get()


_AUTH_TOKEN_FILE = declare(
    "DATAHUB_AUTH_TOKEN_FILE",
    doc=Doc(
        summary="Path to the projected service-account token file (k8s_oidc).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_token_file() -> Optional[str]:
    return _AUTH_TOKEN_FILE.get()


_AUTH_AUDIENCE = declare(
    "DATAHUB_AUTH_AUDIENCE",
    doc=Doc(
        summary="Expected token audience (k8s_oidc, oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_audience() -> Optional[str]:
    return _AUTH_AUDIENCE.get()


_AUTH_SCOPE = declare(
    "DATAHUB_AUTH_SCOPE",
    doc=Doc(
        summary="OAuth scope (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_scope() -> Optional[str]:
    return _AUTH_SCOPE.get()


_AUTH_TOKEN_ENDPOINT = declare(
    "DATAHUB_AUTH_TOKEN_ENDPOINT",
    doc=Doc(
        summary="IdP token endpoint URL (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_token_endpoint() -> Optional[str]:
    return _AUTH_TOKEN_ENDPOINT.get()


_AUTH_CLIENT_ID = declare(
    "DATAHUB_AUTH_CLIENT_ID",
    doc=Doc(
        summary="OAuth client id (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_client_id() -> Optional[str]:
    return _AUTH_CLIENT_ID.get()


_AUTH_CLIENT_SECRET = declare(
    "DATAHUB_AUTH_CLIENT_SECRET",
    doc=Doc(
        summary="OAuth client secret (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
        secret=True,
    ),
)


def get_auth_client_secret() -> Optional[str]:
    return _AUTH_CLIENT_SECRET.get()


_AUTH_AZURE_TENANT_ID = declare(
    "DATAHUB_AUTH_AZURE_TENANT_ID",
    doc=Doc(
        summary="Azure Entra tenant id (azure_entra).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_azure_tenant_id() -> Optional[str]:
    return _AUTH_AZURE_TENANT_ID.get()


_AUTH_AZURE_CLIENT_ID = declare(
    "DATAHUB_AUTH_AZURE_CLIENT_ID",
    doc=Doc(
        summary="Azure Entra client id (azure_entra).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_azure_client_id() -> Optional[str]:
    return _AUTH_AZURE_CLIENT_ID.get()


_AUTH_AZURE_SCOPE = declare(
    "DATAHUB_AUTH_AZURE_SCOPE",
    doc=Doc(
        summary="Azure Entra token scope (azure_entra).",
        group=EnvVarGroup.OAUTH,
    ),
)


def get_auth_azure_scope() -> Optional[str]:
    return _AUTH_AZURE_SCOPE.get()


_AUTH_AZURE_CLIENT_SECRET = declare(
    "DATAHUB_AUTH_AZURE_CLIENT_SECRET",
    doc=Doc(
        summary="Azure Entra client secret; omit for workload identity (azure_entra).",
        group=EnvVarGroup.OAUTH,
        secret=True,
    ),
)


def get_auth_azure_client_secret() -> Optional[str]:
    return _AUTH_AZURE_CLIENT_SECRET.get()


# ============================================================================
# REST Emitter Configuration
# ============================================================================

_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES = declare(
    "DATAHUB_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES",
    default="4",
    doc=Doc(
        summary="Times a failed request to GMS is retried before the emit fails.",
        group=EnvVarGroup.EMITTER,
        format="integer",
    ),
)


def get_rest_emitter_default_retry_max_times() -> str:
    return _REST_EMITTER_DEFAULT_RETRY_MAX_TIMES.get_as_str()


REST_EMITTER_429_RETRY_MULTIPLIER = declare(
    "DATAHUB_REST_EMITTER_429_RETRY_MULTIPLIER",
    default="2",
    doc=Doc(
        summary=(
            "Multiplier applied to the retry budget when GMS replies 429 (rate limited). "
            "Effective retries are this value multiplied by "
            "DATAHUB_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES."
        ),
        group=EnvVarGroup.EMITTER,
        format="integer",
    ),
)


def get_rest_emitter_429_retry_multiplier() -> int:
    return int(REST_EMITTER_429_RETRY_MULTIPLIER.get_as_str()) or 1


REST_EMITTER_DEFAULT_POOL_CONNECTIONS = declare(
    "DATAHUB_REST_EMITTER_DEFAULT_POOL_CONNECTIONS",
    default="100",
    doc=Doc(
        summary="Max number of different hosts to cache connection pools for.",
        group=EnvVarGroup.EMITTER,
        format="integer",
    ),
)


def get_rest_emitter_default_pool_connections() -> int:
    return int(REST_EMITTER_DEFAULT_POOL_CONNECTIONS.get_as_str())


REST_EMITTER_DEFAULT_POOL_MAXSIZE = declare(
    "DATAHUB_REST_EMITTER_DEFAULT_POOL_MAXSIZE",
    default="100",
    doc=Doc(
        summary="Max connections per host in each connection pool.",
        group=EnvVarGroup.EMITTER,
        format="integer",
    ),
)


def get_rest_emitter_default_pool_maxsize() -> int:
    return int(REST_EMITTER_DEFAULT_POOL_MAXSIZE.get_as_str())


REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES = declare(
    "DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES",
    default="15728640",
    doc=Doc(
        summary="Maximum payload size in bytes for batch operations.",
        group=EnvVarGroup.EMITTER,
        format="integer",
    ),
)


def get_rest_emitter_batch_max_payload_bytes() -> int:
    return int(REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES.get_as_str())


REST_EMITTER_BATCH_MAX_PAYLOAD_LENGTH = declare(
    "DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_LENGTH",
    default="200",
    doc=Doc(
        summary="Maximum number of MCPs per batch.",
        group=EnvVarGroup.EMITTER,
        format="integer",
    ),
)


def get_rest_emitter_batch_max_payload_length() -> int:
    return int(REST_EMITTER_BATCH_MAX_PAYLOAD_LENGTH.get_as_str())


_EMIT_MODE = declare(
    "DATAHUB_EMIT_MODE",
    accepts=("SYNC_PRIMARY", "SYNC_WAIT", "ASYNC", "ASYNC_WAIT"),
    doc=Doc(
        summary=(
            "How the emitter waits for a write to be durable. Unset means SYNC_PRIMARY, "
            "which returns once the primary store has the change but updates search "
            "asynchronously. SYNC_WAIT also waits for search. ASYNC queues the change and "
            "returns immediately, so a read straight afterwards may not see it; "
            "ASYNC_WAIT queues it but still blocks until it is persisted."
        ),
        group=EnvVarGroup.EMITTER,
    ),
)


def get_emit_mode() -> Optional[str]:
    return _EMIT_MODE.get()


_REST_EMITTER_DEFAULT_ENDPOINT = declare(
    "DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT",
    accepts=("RESTLI", "OPENAPI"),
    doc=Doc(
        summary=(
            "Which REST API the emitter targets. Unset does not simply mean RESTLI: an "
            "SDK client negotiates, using OpenAPI when the server advertises support for "
            "it and RESTLI otherwise. Setting this pins the choice and disables that "
            "negotiation."
        ),
        group=EnvVarGroup.EMITTER,
    ),
)


def get_rest_emitter_default_endpoint() -> Optional[str]:
    return _REST_EMITTER_DEFAULT_ENDPOINT.get()


_EMITTER_TRACE = declare(
    "DATAHUB_EMITTER_TRACE",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary="Enable detailed emitter tracing.",
        group=EnvVarGroup.EMITTER,
    ),
)


def get_emitter_trace() -> bool:
    return _EMITTER_TRACE.get_as_bool()


# ============================================================================
# REST Sink Configuration
# ============================================================================

REST_SINK_DEFAULT_MAX_THREADS = declare(
    "DATAHUB_REST_SINK_DEFAULT_MAX_THREADS",
    default="15",
    doc=Doc(
        summary=(
            "Threads the REST sink uses to emit in parallel. Raise for throughput, lower "
            "to ease load on GMS."
        ),
        group=EnvVarGroup.REST_SINK,
        format="integer",
        recipe_field="sink.config.max_threads",
    ),
)


def get_rest_sink_default_max_threads() -> int:
    return int(REST_SINK_DEFAULT_MAX_THREADS.get_as_str())


_REST_SINK_DEFAULT_MODE = declare(
    "DATAHUB_REST_SINK_DEFAULT_MODE",
    accepts=("SYNC", "ASYNC", "ASYNC_BATCH"),
    doc=Doc(
        summary=(
            "How the REST sink submits records. Unset means ASYNC_BATCH. Any recipe "
            "`mode` takes precedence over this."
        ),
        group=EnvVarGroup.REST_SINK,
        recipe_field="sink.config.mode",
    ),
)


def get_rest_sink_default_mode() -> Optional[str]:
    return _REST_SINK_DEFAULT_MODE.get()


_REST_SINK_DEFAULT_TCP_KEEPALIVE = declare(
    "DATAHUB_REST_SINK_DEFAULT_TCP_KEEPALIVE",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Whether TCP keepalive is on by default. Applies to the REST sink, the "
            "DataHub graph client and the REST emitter, each of which takes it as its "
            "default; a recipe or constructor argument overrides it."
        ),
        group=EnvVarGroup.REST_SINK,
        recipe_field="sink.config.tcp_keepalive",
    ),
)


def get_rest_sink_default_tcp_keepalive() -> bool:
    return _REST_SINK_DEFAULT_TCP_KEEPALIVE.get_as_bool()


# ============================================================================
# Telemetry & Monitoring
# ============================================================================

_TELEMETRY_TIMEOUT = declare(
    "DATAHUB_TELEMETRY_TIMEOUT",
    default="10",
    doc=Doc(
        summary=(
            "Seconds to wait when sending anonymous usage telemetry before giving up."
        ),
        group=EnvVarGroup.TELEMETRY,
        tier=EnvVarTier.BASIC,
        format="integer",
    ),
)


def get_telemetry_timeout() -> str:
    return _TELEMETRY_TIMEOUT.get_as_str()


_SENTRY_DSN = declare(
    "SENTRY_DSN",
    doc=Doc(
        summary="Sentry error tracking DSN.",
        group=EnvVarGroup.TELEMETRY,
        secret=True,
    ),
)


def get_sentry_dsn() -> Optional[str]:
    return _SENTRY_DSN.get()


_SENTRY_ENVIRONMENT = declare(
    "SENTRY_ENVIRONMENT",
    default="dev",
    doc=Doc(
        summary="Sentry environment (dev/prod).",
        group=EnvVarGroup.TELEMETRY,
    ),
)


def get_sentry_environment() -> str:
    return _SENTRY_ENVIRONMENT.get_as_str()


# ============================================================================
# Report Configuration
# ============================================================================

REPORT_FAILURE_SAMPLE_SIZE = declare(
    "DATAHUB_REPORT_FAILURE_SAMPLE_SIZE",
    default="10",
    doc=Doc(
        summary="Maximum number of failure entries to include in the report.",
        group=EnvVarGroup.REPORTING,
        format="integer",
        recipe_field="flags.report_failure_sample_size",
    ),
)


def get_report_failure_sample_size() -> int:
    return int(REPORT_FAILURE_SAMPLE_SIZE.get_as_str())


REPORT_WARNING_SAMPLE_SIZE = declare(
    "DATAHUB_REPORT_WARNING_SAMPLE_SIZE",
    default="10",
    doc=Doc(
        summary="Maximum number of warning entries to include in the report.",
        group=EnvVarGroup.REPORTING,
        format="integer",
        recipe_field="flags.report_warning_sample_size",
    ),
)


def get_report_warning_sample_size() -> int:
    return int(REPORT_WARNING_SAMPLE_SIZE.get_as_str())


REPORT_INFO_SAMPLE_SIZE = declare(
    "DATAHUB_REPORT_INFO_SAMPLE_SIZE",
    default="10",
    doc=Doc(
        summary="Maximum number of info entries to include in the report.",
        group=EnvVarGroup.REPORTING,
        format="integer",
        recipe_field="flags.report_info_sample_size",
    ),
)


def get_report_info_sample_size() -> int:
    return int(REPORT_INFO_SAMPLE_SIZE.get_as_str())


PROGRESS_REPORT_MAX_FAILURES = declare(
    "DATAHUB_PROGRESS_REPORT_MAX_FAILURES",
    default="10",
    doc=Doc(
        summary="Maximum number of failure entries in intermediate progress reports.",
        group=EnvVarGroup.REPORTING,
        format="integer",
        recipe_field="flags.progress_report_max_failures",
    ),
)


def get_progress_report_max_failures() -> int:
    return int(PROGRESS_REPORT_MAX_FAILURES.get_as_str())


PROGRESS_REPORT_MAX_WARNINGS = declare(
    "DATAHUB_PROGRESS_REPORT_MAX_WARNINGS",
    default="10",
    doc=Doc(
        summary="Maximum number of warning entries in intermediate progress reports.",
        group=EnvVarGroup.REPORTING,
        format="integer",
        recipe_field="flags.progress_report_max_warnings",
    ),
)


def get_progress_report_max_warnings() -> int:
    return int(PROGRESS_REPORT_MAX_WARNINGS.get_as_str())


PROGRESS_REPORT_MAX_INFOS = declare(
    "DATAHUB_PROGRESS_REPORT_MAX_INFOS",
    default="10",
    doc=Doc(
        summary="Maximum number of info entries in intermediate progress reports.",
        group=EnvVarGroup.REPORTING,
        format="integer",
        recipe_field="flags.progress_report_max_infos",
    ),
)


def get_progress_report_max_infos() -> int:
    return int(PROGRESS_REPORT_MAX_INFOS.get_as_str())


# ============================================================================
# Logging & Debug Configuration
# ============================================================================

_SUPPRESS_LOGGING_MANAGER = declare(
    "DATAHUB_SUPPRESS_LOGGING_MANAGER",
)


def get_suppress_logging_manager() -> Optional[str]:
    return _SUPPRESS_LOGGING_MANAGER.get()


_NO_COLOR = declare(
    "NO_COLOR",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Disable ANSI colour in CLI output. DataHub reads it as a strict boolean and "
            "accepts only `true`, unlike the no-color.org convention where any non-empty "
            "value disables colour."
        ),
        group=EnvVarGroup.LOGGING,
        tier=EnvVarTier.BASIC,
    ),
)


def get_no_color() -> bool:
    return _NO_COLOR.get_as_bool()


_TEST_MODE = declare(
    "DATAHUB_TEST_MODE",
)


def get_test_mode() -> Optional[str]:
    return _TEST_MODE.get()


_DEBUG = declare(
    "DATAHUB_DEBUG",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Enable debug logging, the same as passing `--debug`. Debug logs expose "
            "sensitive information. Avoid it on production instances, especially with UI "
            "ingestion, where run logs are readable by anyone who can see the run."
        ),
        group=EnvVarGroup.LOGGING,
        tier=EnvVarTier.BASIC,
        risky=True,
    ),
)


def get_debug() -> bool:
    return _DEBUG.get_as_bool()


_DISABLE_SECRET_MASKING = declare(
    "DATAHUB_DISABLE_SECRET_MASKING",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Disable secret masking in logs, for debugging. Credentials then appear in "
            "run output, which is visible to anyone who can see the ingestion run. "
            "Development only."
        ),
        group=EnvVarGroup.LOGGING,
        risky=True,
    ),
)


def get_disable_secret_masking() -> bool:
    return _DISABLE_SECRET_MASKING.get_as_bool()


_PROBE_DISABLE_RAW_ACCESS = declare(
    "DATAHUB_PROBE_DISABLE_RAW_ACCESS",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Refuse the probe's raw passthrough commands, `sql` and `api`, so an agent "
            "cannot run its own queries or API calls against a source. Typed listings "
            "keep working on most connectors, so recipe diagnosis still functions -- but "
            "not everywhere: Snowflake exposes `sql` as its only probe command, so this "
            "withholds its probe entirely, while BigQuery keeps `projects` and is merely "
            "narrowed. Set it on the ingestion executor, not in the recipe: an agent "
            "writes the recipe, so a field there would let it grant itself the access."
        ),
        group=EnvVarGroup.LOGGING,
    ),
)


def get_disable_agent_probe_raw_access() -> bool:
    return _PROBE_DISABLE_RAW_ACCESS.get_as_bool()


_PROBE_DISABLED = declare(
    "DATAHUB_PROBE_DISABLED",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Refuse every `datahub probe run` command, so the probe never opens a "
            "connection to the source. Wider than `DATAHUB_PROBE_DISABLE_RAW_ACCESS`, "
            "which blocks only the caller-supplied `sql` and `api` passthroughs and "
            "leaves the typed listings live. Note what is not covered: `recipe "
            "test-connection` is NOT gated -- it opens a connection and authenticates, "
            "but it verifies credentials rather than reading metadata. Commands that need "
            "no connection (`recipe describe`, `scaffold`, `validate`, `probe methods`, "
            "`probe filter`) keep working. Set it where the probe runs, the ingestion "
            "executor, not in the recipe: an agent writes the recipe, so a field there "
            "would let it grant itself the access."
        ),
        group=EnvVarGroup.LOGGING,
    ),
)


def get_probe_disabled() -> bool:
    return _PROBE_DISABLED.get_as_bool()


_PROBE_VERBOSE_LOGS = declare(
    "DATAHUB_PROBE_VERBOSE_LOGS",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Pass through logs and error text that a probe normally withholds, for "
            "debugging a connector locally. By default a probe scrubs log records the "
            "framework did not write and names untrusted errors by class and code only, "
            "because both can quote connection strings and request URLs. With this on, "
            "those logs pass through and each withheld error text is appended to its "
            "label, still scrubbed. For a person debugging, not for an agent."
        ),
        group=EnvVarGroup.LOGGING,
    ),
)


def get_probe_verbose_logs() -> bool:
    return _PROBE_VERBOSE_LOGS.get_as_bool()


# ============================================================================
# Data Processing Configuration
# ============================================================================

_DISABLE_EXECUTOR_TASK_SECRET_SCOPE = declare(
    "DATAHUB_DISABLE_EXECUTOR_TASK_SECRET_SCOPE",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Turn off per-task secret scopes in the executor, which are on by default. An "
            "operational rollback, not a tuning knob: with scopes off, every task's "
            "secrets go to one process-global registry as they did before scopes existed, "
            "so masking over-masks across tasks -- a later task's output redacted against "
            "an earlier task's secret, with that task's variable name in the marker -- "
            "but never under-masks. Read per task, so a restart with it set is enough to "
            "switch."
        ),
        group=EnvVarGroup.EXECUTOR,
        risky=True,
    ),
)


def get_disable_executor_task_secret_scope() -> bool:
    return _DISABLE_EXECUTOR_TASK_SECRET_SCOPE.get_as_bool()


_SQL_AGG_QUERY_LOG = declare(
    "DATAHUB_SQL_AGG_QUERY_LOG",
    default="DISABLED",
    accepts=("DISABLED", "STORE_ALL", "STORE_FAILED"),
    doc=Doc(
        summary=(
            "Whether the SQL aggregator keeps the queries it parses, for debugging "
            "lineage. STORE_ALL keeps every query, STORE_FAILED only those that failed to "
            "parse. The value is looked up in QueryLogSetting at import, so anything else "
            "fails the run."
        ),
        group=EnvVarGroup.SQL,
    ),
)


def get_sql_agg_query_log() -> str:
    return _SQL_AGG_QUERY_LOG.get_as_str()


_SQL_AGG_SKIP_JOINS = declare(
    "DATAHUB_SQL_AGG_SKIP_JOINS",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary="Skip join processing in SQL aggregator (default: False).",
        group=EnvVarGroup.SQL,
    ),
)


def get_sql_agg_skip_joins() -> bool:
    return _SQL_AGG_SKIP_JOINS.get_as_bool()


SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM = declare(
    "DATAHUB_SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM",
    default="0",
    doc=Doc(
        summary=(
            "Optional cap on the queries considered for one downstream table's lineage. 0 "
            "(the default) means no cap: every query is considered, most recent first. "
            "Setting it keeps only the newest N parsed queries per downstream, which can "
            "drop an upstream that only an older query references; use it as a safety "
            "valve for runtime, not as the default."
        ),
        group=EnvVarGroup.SQL,
        format="integer",
        risky=True,
    ),
)


def get_sql_agg_max_queries_per_downstream() -> int:
    var = "DATAHUB_SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM"
    limit = _get_int_env(var, 0)
    if limit < 0:
        raise ValueError(
            f"Environment variable {var}={limit} must be 0 (no cap) or more."
        )
    return limit


SQL_PARSE_CACHE_SIZE = declare(
    "DATAHUB_SQL_PARSE_CACHE_SIZE",
    default="1000",
    doc=Doc(
        summary="SQL parse result cache size (number of entries).",
        group=EnvVarGroup.SQL,
        format="integer",
    ),
)


def get_sql_parse_cache_size() -> int:
    return int(SQL_PARSE_CACHE_SIZE.get_as_str())


_SQL_LINEAGE_TIMEOUT_SECONDS = declare(
    "SQL_LINEAGE_TIMEOUT_SECONDS",
    default="10",
    doc=Doc(
        summary=(
            "Budget for generating column-level lineage for one query, in seconds. "
            "Measured on the wall clock, so a host that stalls under load spends the "
            "budget without the parser doing any work. Raise it where lineage is being "
            "dropped on queries that are merely slow to parse rather than pathological."
        ),
        group=EnvVarGroup.SQL,
        format="integer",
    ),
)


def get_sql_lineage_timeout_seconds() -> int:
    return _SQL_LINEAGE_TIMEOUT_SECONDS.get_as_int()


MAX_TRANSFORM_OPERATION_LENGTH = declare(
    "DATAHUB_MAX_TRANSFORM_OPERATION_LENGTH",
    doc=Doc(
        summary=(
            "Truncate `transformOperation` in fine-grained lineage to N characters, for "
            "the rare case where column-level lineage aspects grow too large. Set it to "
            "at least 1; a value is kept unchanged when it is at most N + 3 characters, "
            "since truncating would not make it shorter. Unset means no truncation. With "
            "`incremental_lineage`, changing this leaves entries already stored under the "
            "old value in place -- they are only rewritten by a run with "
            "`incremental_lineage: false`."
        ),
        group=EnvVarGroup.SQL,
        format="integer",
        risky=True,
    ),
)


def get_max_transform_operation_length() -> Optional[int]:
    var = "DATAHUB_MAX_TRANSFORM_OPERATION_LENGTH"
    if not (MAX_TRANSFORM_OPERATION_LENGTH.get() or "").strip():
        return None
    length = _get_int_env(var, 1)
    if length < 1:
        raise ValueError(f"Environment variable {var}={length} must be at least 1.")
    return length


_DATASET_URN_TO_LOWER = declare(
    "DATAHUB_DATASET_URN_TO_LOWER",
    default="false",
    accepts=("true", "false"),
    doc=Doc(
        summary=(
            "Lowercase dataset names when building URNs. Changing this on an existing "
            "deployment creates duplicate entities."
        ),
        group=EnvVarGroup.SQL,
        risky=True,
    ),
)


def get_dataset_urn_to_lower() -> str:
    return _DATASET_URN_TO_LOWER.get_as_str()


# ============================================================================
# Integration-Specific Configuration
# ============================================================================

_KAFKA_SCHEMAREGISTRY_URL = declare(
    "KAFKA_SCHEMAREGISTRY_URL",
    doc=Doc(
        summary=(
            "Schema registry the Kafka connector and Kafka sink use when none is set in "
            "the recipe."
        ),
        group=EnvVarGroup.CONNECTORS,
    ),
)


def get_kafka_schema_registry_url() -> Optional[str]:
    return _KAFKA_SCHEMAREGISTRY_URL.get()


_KAFKA_AUTO_REGISTER_SCHEMAS = declare(
    "DATAHUB_KAFKA_AUTO_REGISTER_SCHEMAS",
    default="true",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Auto-register MCE/MCP schemas with the Kafka Schema Registry (default: "
            'True). Set to "false" when the ingestion user only has read access to the '
            "Schema Registry; the schemas must then be pre-registered."
        ),
        group=EnvVarGroup.CONNECTORS,
        risky=True,
    ),
)


def get_kafka_auto_register_schemas() -> bool:
    return _KAFKA_AUTO_REGISTER_SCHEMAS.get_as_bool()


_SPARK_VERSION = declare(
    "SPARK_VERSION",
    doc=Doc(
        summary="Spark version (for S3 source).",
        group=EnvVarGroup.CONNECTORS,
    ),
)


def get_spark_version() -> Optional[str]:
    return _SPARK_VERSION.get()


_VERTEXAI_DISABLE_PARALLELISM = declare(
    "DATAHUB_VERTEXAI_DISABLE_PARALLELISM",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary="Disable parallel resource fetching in Vertex AI connector.",
        group=EnvVarGroup.CONNECTORS,
    ),
)


def get_vertexai_disable_parallelism() -> bool:
    return _VERTEXAI_DISABLE_PARALLELISM.get_as_bool()


BIGQUERY_SCHEMA_PARALLELISM = declare(
    "DATAHUB_BIGQUERY_SCHEMA_PARALLELISM",
    default="20",
    doc=Doc(
        summary="Parallelism level for BigQuery schema extraction.",
        group=EnvVarGroup.CONNECTORS,
        format="integer",
    ),
)


def get_bigquery_schema_parallelism() -> int:
    return int(BIGQUERY_SCHEMA_PARALLELISM.get_as_str())


SNOWFLAKE_SCHEMA_PARALLELISM = declare(
    "DATAHUB_SNOWFLAKE_SCHEMA_PARALLELISM",
    default="20",
    doc=Doc(
        summary="Parallelism level for Snowflake schema extraction.",
        group=EnvVarGroup.CONNECTORS,
        format="integer",
    ),
)


def get_snowflake_schema_parallelism() -> int:
    return int(SNOWFLAKE_SCHEMA_PARALLELISM.get_as_str())


POWERBI_M_QUERY_PARSE_TIMEOUT = declare(
    "DATAHUB_POWERBI_M_QUERY_PARSE_TIMEOUT",
    default="60",
    doc=Doc(
        summary="Timeout for PowerBI M query parsing.",
        group=EnvVarGroup.CONNECTORS,
        format="integer",
    ),
)


def get_powerbi_m_query_parse_timeout() -> int:
    return int(POWERBI_M_QUERY_PARSE_TIMEOUT.get_as_str())


_TRACE_POWERBI_MQUERY_PARSER = declare(
    "DATAHUB_TRACE_POWERBI_MQUERY_PARSER",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary="Enable PowerBI M query parser tracing.",
        group=EnvVarGroup.CONNECTORS,
    ),
)


def get_trace_powerbi_mquery_parser() -> bool:
    return _TRACE_POWERBI_MQUERY_PARSER.get_as_bool()


_LOOKML_GIT_TEST_SSH_KEY = declare(
    "DATAHUB_LOOKML_GIT_TEST_SSH_KEY",
)


def get_lookml_git_test_ssh_key() -> Optional[str]:
    return _LOOKML_GIT_TEST_SSH_KEY.get()


# ============================================================================
# AWS/Cloud Configuration
# ============================================================================

_AWS_LAMBDA_FUNCTION_NAME = declare(
    "AWS_LAMBDA_FUNCTION_NAME",
    doc=Doc(
        summary="Indicates running in AWS Lambda.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_aws_lambda_function_name() -> Optional[str]:
    return _AWS_LAMBDA_FUNCTION_NAME.get()


_AWS_EXECUTION_ENV = declare(
    "AWS_EXECUTION_ENV",
    doc=Doc(
        summary="AWS execution environment.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_aws_execution_env() -> Optional[str]:
    return _AWS_EXECUTION_ENV.get()


_AWS_WEB_IDENTITY_TOKEN_FILE = declare(
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    doc=Doc(
        summary="OIDC token file path.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_aws_web_identity_token_file() -> Optional[str]:
    return _AWS_WEB_IDENTITY_TOKEN_FILE.get()


_AWS_ROLE_ARN = declare(
    "AWS_ROLE_ARN",
    doc=Doc(
        summary="AWS role ARN for OIDC.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_aws_role_arn() -> Optional[str]:
    return _AWS_ROLE_ARN.get()


_AWS_APP_RUNNER_SERVICE_ID = declare(
    "AWS_APP_RUNNER_SERVICE_ID",
    doc=Doc(
        summary="AWS App Runner service ID.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_aws_app_runner_service_id() -> Optional[str]:
    return _AWS_APP_RUNNER_SERVICE_ID.get()


_ECS_CONTAINER_METADATA_URI_V4 = declare(
    "ECS_CONTAINER_METADATA_URI_V4",
    doc=Doc(
        summary="ECS metadata endpoint v4.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_ecs_container_metadata_uri_v4() -> Optional[str]:
    return _ECS_CONTAINER_METADATA_URI_V4.get()


_ECS_CONTAINER_METADATA_URI = declare(
    "ECS_CONTAINER_METADATA_URI",
    doc=Doc(
        summary="ECS metadata endpoint v3.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_ecs_container_metadata_uri() -> Optional[str]:
    return _ECS_CONTAINER_METADATA_URI.get()


_ELASTIC_BEANSTALK_ENVIRONMENT_NAME = declare(
    "ELASTIC_BEANSTALK_ENVIRONMENT_NAME",
    doc=Doc(
        summary="Elastic Beanstalk environment.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


def get_elastic_beanstalk_environment_name() -> Optional[str]:
    return _ELASTIC_BEANSTALK_ENVIRONMENT_NAME.get()


# ============================================================================
# Docker & Local Development
# ============================================================================

_COMPOSE_PROJECT_NAME = declare(
    "DATAHUB_COMPOSE_PROJECT_NAME",
    default="datahub",
    doc=Doc(
        summary="Docker Compose project name.",
        group=EnvVarGroup.DOCKER,
    ),
)


def get_compose_project_name() -> str:
    return _COMPOSE_PROJECT_NAME.get_as_str()


_DOCKER_COMPOSE_BASE = declare(
    "DOCKER_COMPOSE_BASE",
    doc=Doc(
        summary="Base path for Docker Compose files.",
        group=EnvVarGroup.DOCKER,
    ),
)


def get_docker_compose_base() -> Optional[str]:
    return _DOCKER_COMPOSE_BASE.get()


_VERSION = declare(
    "DATAHUB_VERSION",
    doc=Doc(
        summary=(
            "Docker image tag quickstart runs: `quickstart`, a release `v*`, or a commit "
            "pin `sha-<short_sha>`. Unset here; `datahub docker quickstart` resolves it "
            "to `quickstart` and exports it for the compose stack."
        ),
        group=EnvVarGroup.DOCKER,
    ),
)


def get_datahub_version() -> Optional[str]:
    return _VERSION.get()


_MAPPED_MYSQL_PORT = declare(
    "DATAHUB_MAPPED_MYSQL_PORT",
    doc=Doc(
        summary="MySQL port mapping (set during docker init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


def get_mapped_mysql_port() -> Optional[str]:
    return _MAPPED_MYSQL_PORT.get()


_MAPPED_KAFKA_BROKER_PORT = declare(
    "DATAHUB_MAPPED_KAFKA_BROKER_PORT",
    doc=Doc(
        summary="Kafka broker port mapping (set during docker init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


def get_mapped_kafka_broker_port() -> Optional[str]:
    return _MAPPED_KAFKA_BROKER_PORT.get()


_MAPPED_ELASTIC_PORT = declare(
    "DATAHUB_MAPPED_ELASTIC_PORT",
    doc=Doc(
        summary="Elasticsearch port mapping (set during docker init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


def get_mapped_elastic_port() -> Optional[str]:
    return _MAPPED_ELASTIC_PORT.get()


_METADATA_SERVICE_AUTH_ENABLED = declare(
    "METADATA_SERVICE_AUTH_ENABLED",
    default="false",
    accepts=("true", "false"),
    doc=Doc(
        summary=(
            "Whether the Metadata Service requires authentication. `datahub docker "
            "quickstart` overwrites it with false on every run, so setting it has no "
            "effect there -- it matters only for a compose stack you drive yourself."
        ),
        group=EnvVarGroup.DOCKER,
    ),
)


def get_metadata_service_auth_enabled() -> str:
    return _METADATA_SERVICE_AUTH_ENABLED.get_as_str()


_UI_INGESTION_DEFAULT_CLI_VERSION = declare(
    "UI_INGESTION_DEFAULT_CLI_VERSION",
    doc=Doc(
        summary="CLI version for UI ingestion (set during init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


def get_ui_ingestion_default_cli_version() -> Optional[str]:
    return _UI_INGESTION_DEFAULT_CLI_VERSION.get()


# ============================================================================
# Utility & Helper Configuration
# ============================================================================

_COMPONENT = declare(
    "DATAHUB_COMPONENT",
    default="datahub",
    doc=Doc(
        summary=(
            "Component label reported in the User-Agent header, identifying which DataHub "
            "component made the call."
        ),
        detected=True,
        group=EnvVarGroup.MISC,
    ),
)


def get_datahub_component() -> str:
    return _COMPONENT.get_as_str()


_FORCE_LOCAL_QUICKSTART_MAPPING = declare(
    "FORCE_LOCAL_QUICKSTART_MAPPING",
    default="",
)


def get_force_local_quickstart_mapping() -> str:
    return _FORCE_LOCAL_QUICKSTART_MAPPING.get_as_str()


_DATAPRODUCT_EXTERNAL_URL = declare(
    "DATAHUB_DATAPRODUCT_EXTERNAL_URL",
    doc=Doc(
        summary="External URL for data products.",
        group=EnvVarGroup.MISC,
    ),
)


def get_dataproduct_external_url() -> Optional[str]:
    return _DATAPRODUCT_EXTERNAL_URL.get()


_OVERRIDE_SQLITE_VERSION_REQ = declare(
    "OVERRIDE_SQLITE_VERSION_REQ",
    default="",
)


def get_override_sqlite_version_req() -> str:
    return _OVERRIDE_SQLITE_VERSION_REQ.get_as_str()


_UPDATE_ENTITY_REGISTRY = declare(
    "UPDATE_ENTITY_REGISTRY",
    default="false",
)


def get_update_entity_registry() -> str:
    return _UPDATE_ENTITY_REGISTRY.get_as_str()


# Declared here rather than at its read site: _force_pure_python_sqlglot runs at interpreter
# startup from a .pth file, before this package can be imported, so it keeps its own read with
# a noqa. See _force_pure_python_sqlglot._sqlglot_c_disabled.
SQLGLOT_DISABLE_C = declare(
    "DATAHUB_SQLGLOT_DISABLE_C",
    default="",
    accepts=("true", "1", "yes"),
    case_insensitive=True,
    doc=Doc(
        summary=(
            "Force the pure-Python sqlglot tokenizer instead of the compiled extension. A "
            "workaround for platforms where the native tokenizer segfaults or is unavailable; "
            "SQL parsing gets slower."
        ),
        group=EnvVarGroup.SQL,
    ),
)


# Read by is_ci() below, which has no accessor of its own for it.
GITHUB_ACTIONS = declare(
    "GITHUB_ACTIONS",
    doc=Doc(
        summary=(
            "Set to `true` by GitHub Actions. Read as a fallback for CI detection on custom "
            "runners that do not set `CI`."
        ),
        detected=True,
        group=EnvVarGroup.MISC,
    ),
)


_CI = declare(
    "CI",
    doc=Doc(
        summary=(
            "Set by most CI systems. Read to adjust output and to disable telemetry."
        ),
        detected=True,
        group=EnvVarGroup.MISC,
    ),
)


def get_ci() -> Optional[str]:
    return _CI.get()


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
