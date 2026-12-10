# ABOUTME: Central registry for all environment variables used in metadata-ingestion.
# ABOUTME: All environment variable reads should go through this module for discoverability and maintainability.

import logging
import os
from typing import Optional

from typing_extensions import deprecated

from datahub.configuration.env_var import (
    Doc,
    EnvVarGroup,
    EnvVarTier,
    declare_env_var,
)

logger = logging.getLogger(__name__)

# Sink types that a no-sink recipe can default to. These match the YAML `sink:`
# type names (datahub-rest / datahub-kafka), not shorthand.
DEFAULT_SINK_REST = "datahub-rest"
DEFAULT_SINK_KAFKA = "datahub-kafka"

# ============================================================================
# Core DataHub Configuration
# ============================================================================

GMS_URL = declare_env_var(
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


@deprecated("Read GMS_URL directly.")
def get_gms_url() -> Optional[str]:
    return GMS_URL.get()


GMS_HOST = declare_env_var(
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


@deprecated("Read GMS_HOST directly.")
def get_gms_host() -> Optional[str]:
    return GMS_HOST.get()


GMS_PORT = declare_env_var(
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


@deprecated("Read GMS_PORT directly.")
def get_gms_port() -> Optional[str]:
    return GMS_PORT.get()


GMS_PROTOCOL = declare_env_var(
    "DATAHUB_GMS_PROTOCOL",
    default="http",
    accepts=("http", "https"),
    doc=Doc(
        summary="Scheme used with DATAHUB_GMS_HOST and DATAHUB_GMS_PORT.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
    ),
)


@deprecated("Read GMS_PROTOCOL directly.")
def get_gms_protocol() -> str:
    return GMS_PROTOCOL.get_as_str()


GMS_TOKEN = declare_env_var(
    "DATAHUB_GMS_TOKEN",
    doc=Doc(
        summary="Authentication token for GMS.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
        secret=True,
    ),
)


@deprecated("Read GMS_TOKEN directly.")
def get_gms_token() -> Optional[str]:
    return GMS_TOKEN.get()


USERNAME = declare_env_var(
    "DATAHUB_USERNAME",
    doc=Doc(
        summary="Username for generating access tokens.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
    ),
)


@deprecated("Read USERNAME directly.")
def get_username() -> Optional[str]:
    return USERNAME.get()


PASSWORD = declare_env_var(
    "DATAHUB_PASSWORD",
    doc=Doc(
        summary="Password for generating access tokens.",
        group=EnvVarGroup.CONNECTION,
        tier=EnvVarTier.BASIC,
        secret=True,
    ),
)


@deprecated("Read PASSWORD directly.")
def get_password() -> Optional[str]:
    return PASSWORD.get()


SYSTEM_CLIENT_ID = declare_env_var(
    "DATAHUB_SYSTEM_CLIENT_ID",
    doc=Doc(
        summary="System client id, for service-to-service authentication against GMS.",
        group=EnvVarGroup.CONNECTION,
    ),
)


@deprecated("Read SYSTEM_CLIENT_ID directly.")
def get_system_client_id() -> Optional[str]:
    return SYSTEM_CLIENT_ID.get()


SYSTEM_CLIENT_SECRET = declare_env_var(
    "DATAHUB_SYSTEM_CLIENT_SECRET",
    doc=Doc(
        summary="System client secret paired with DATAHUB_SYSTEM_CLIENT_ID.",
        group=EnvVarGroup.CONNECTION,
        secret=True,
    ),
)


@deprecated("Read SYSTEM_CLIENT_SECRET directly.")
def get_system_client_secret() -> Optional[str]:
    return SYSTEM_CLIENT_SECRET.get()


SKIP_CONFIG = declare_env_var(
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


@deprecated("Read SKIP_CONFIG directly.")
def get_skip_config() -> bool:
    return SKIP_CONFIG.get_as_bool()


GMS_BASE_PATH = declare_env_var(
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


@deprecated("Read GMS_BASE_PATH directly.")
def get_gms_base_path() -> str:
    return GMS_BASE_PATH.get_as_str()


# ============================================================================
# Ingestion Sink Configuration
# ============================================================================

DEFAULT_SINK = declare_env_var(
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


KAFKA_BOOTSTRAP_SERVER = declare_env_var(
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


@deprecated("Read KAFKA_BOOTSTRAP_SERVER directly.")
def get_kafka_sink_bootstrap() -> Optional[str]:
    return KAFKA_BOOTSTRAP_SERVER.get()


def _get_int_env(var: str, default: int) -> int:
    """Parse an int env var, raising a clear error naming the offending variable.

    Avoids a bare ValueError ("invalid literal for int()...") that operators
    can't trace back to a specific env var / ConfigMap key.
    """
    raw = os.getenv(var)  # noqa: TID251  # not yet behind an EnvVar
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        raise ValueError(
            f"Environment variable {var}={raw!r} is not a valid integer."
        ) from None


KAFKA_SINK_QUEUE_MAX_KBYTES = declare_env_var(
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


@deprecated("Read KAFKA_SINK_QUEUE_MAX_KBYTES directly.")
def get_kafka_sink_queue_max_kbytes() -> int:
    return KAFKA_SINK_QUEUE_MAX_KBYTES.get_as_int()


KAFKA_SINK_QUEUE_MAX_MESSAGES = declare_env_var(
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


@deprecated("Read KAFKA_SINK_QUEUE_MAX_MESSAGES directly.")
def get_kafka_sink_queue_max_messages() -> int:
    return KAFKA_SINK_QUEUE_MAX_MESSAGES.get_as_int()


KAFKA_SINK_LINGER_MS = declare_env_var(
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


@deprecated("Read KAFKA_SINK_LINGER_MS directly.")
def get_kafka_sink_linger_ms() -> int:
    return KAFKA_SINK_LINGER_MS.get_as_int()


KAFKA_SINK_MAX_MESSAGE_BYTES = declare_env_var(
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


@deprecated("Read KAFKA_SINK_MAX_MESSAGE_BYTES directly.")
def get_kafka_sink_max_message_bytes() -> int:
    return KAFKA_SINK_MAX_MESSAGE_BYTES.get_as_int()


KAFKA_SINK_INIT_PROBE_TIMEOUT = declare_env_var(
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


@deprecated("Read KAFKA_SINK_INIT_PROBE_TIMEOUT directly.")
def get_kafka_sink_init_probe_timeout() -> int:
    return KAFKA_SINK_INIT_PROBE_TIMEOUT.get_as_int()


# Env-configured OAuth (DATAHUB_AUTH_TYPE)
# Parsed into an AuthConfig by datahub.ingestion.auth.env.
# ============================================================================

AUTH_TYPE = declare_env_var(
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


@deprecated("Read AUTH_TYPE directly.")
def get_auth_type() -> Optional[str]:
    return AUTH_TYPE.get()


AUTH_TOKEN_FILE = declare_env_var(
    "DATAHUB_AUTH_TOKEN_FILE",
    doc=Doc(
        summary="Path to the projected service-account token file (k8s_oidc).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_TOKEN_FILE directly.")
def get_auth_token_file() -> Optional[str]:
    return AUTH_TOKEN_FILE.get()


AUTH_AUDIENCE = declare_env_var(
    "DATAHUB_AUTH_AUDIENCE",
    doc=Doc(
        summary="Expected token audience (k8s_oidc, oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_AUDIENCE directly.")
def get_auth_audience() -> Optional[str]:
    return AUTH_AUDIENCE.get()


AUTH_SCOPE = declare_env_var(
    "DATAHUB_AUTH_SCOPE",
    doc=Doc(
        summary="OAuth scope (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_SCOPE directly.")
def get_auth_scope() -> Optional[str]:
    return AUTH_SCOPE.get()


AUTH_TOKEN_ENDPOINT = declare_env_var(
    "DATAHUB_AUTH_TOKEN_ENDPOINT",
    doc=Doc(
        summary="IdP token endpoint URL (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_TOKEN_ENDPOINT directly.")
def get_auth_token_endpoint() -> Optional[str]:
    return AUTH_TOKEN_ENDPOINT.get()


AUTH_CLIENT_ID = declare_env_var(
    "DATAHUB_AUTH_CLIENT_ID",
    doc=Doc(
        summary="OAuth client id (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_CLIENT_ID directly.")
def get_auth_client_id() -> Optional[str]:
    return AUTH_CLIENT_ID.get()


AUTH_CLIENT_SECRET = declare_env_var(
    "DATAHUB_AUTH_CLIENT_SECRET",
    doc=Doc(
        summary="OAuth client secret (oidc_client_credentials).",
        group=EnvVarGroup.OAUTH,
        secret=True,
    ),
)


@deprecated("Read AUTH_CLIENT_SECRET directly.")
def get_auth_client_secret() -> Optional[str]:
    return AUTH_CLIENT_SECRET.get()


AUTH_AZURE_TENANT_ID = declare_env_var(
    "DATAHUB_AUTH_AZURE_TENANT_ID",
    doc=Doc(
        summary="Azure Entra tenant id (azure_entra).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_AZURE_TENANT_ID directly.")
def get_auth_azure_tenant_id() -> Optional[str]:
    return AUTH_AZURE_TENANT_ID.get()


AUTH_AZURE_CLIENT_ID = declare_env_var(
    "DATAHUB_AUTH_AZURE_CLIENT_ID",
    doc=Doc(
        summary="Azure Entra client id (azure_entra).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_AZURE_CLIENT_ID directly.")
def get_auth_azure_client_id() -> Optional[str]:
    return AUTH_AZURE_CLIENT_ID.get()


AUTH_AZURE_SCOPE = declare_env_var(
    "DATAHUB_AUTH_AZURE_SCOPE",
    doc=Doc(
        summary="Azure Entra token scope (azure_entra).",
        group=EnvVarGroup.OAUTH,
    ),
)


@deprecated("Read AUTH_AZURE_SCOPE directly.")
def get_auth_azure_scope() -> Optional[str]:
    return AUTH_AZURE_SCOPE.get()


AUTH_AZURE_CLIENT_SECRET = declare_env_var(
    "DATAHUB_AUTH_AZURE_CLIENT_SECRET",
    doc=Doc(
        summary="Azure Entra client secret; omit for workload identity (azure_entra).",
        group=EnvVarGroup.OAUTH,
        secret=True,
    ),
)


@deprecated("Read AUTH_AZURE_CLIENT_SECRET directly.")
def get_auth_azure_client_secret() -> Optional[str]:
    return AUTH_AZURE_CLIENT_SECRET.get()


# ============================================================================
# REST Emitter Configuration
# ============================================================================

REST_EMITTER_DEFAULT_RETRY_MAX_TIMES = declare_env_var(
    "DATAHUB_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES",
    default="4",
    doc=Doc(
        summary="Times a failed request to GMS is retried before the emit fails.",
        group=EnvVarGroup.EMITTER,
        format="integer",
    ),
)


@deprecated("Read REST_EMITTER_DEFAULT_RETRY_MAX_TIMES directly.")
def get_rest_emitter_default_retry_max_times() -> str:
    return REST_EMITTER_DEFAULT_RETRY_MAX_TIMES.get_as_str()


REST_EMITTER_429_RETRY_MULTIPLIER = declare_env_var(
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


REST_EMITTER_DEFAULT_POOL_CONNECTIONS = declare_env_var(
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


REST_EMITTER_DEFAULT_POOL_MAXSIZE = declare_env_var(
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


REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES = declare_env_var(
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


REST_EMITTER_BATCH_MAX_PAYLOAD_LENGTH = declare_env_var(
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


EMIT_MODE = declare_env_var(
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


@deprecated("Read EMIT_MODE directly.")
def get_emit_mode() -> Optional[str]:
    return EMIT_MODE.get()


REST_EMITTER_DEFAULT_ENDPOINT = declare_env_var(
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


@deprecated("Read REST_EMITTER_DEFAULT_ENDPOINT directly.")
def get_rest_emitter_default_endpoint() -> Optional[str]:
    return REST_EMITTER_DEFAULT_ENDPOINT.get()


EMITTER_TRACE = declare_env_var(
    "DATAHUB_EMITTER_TRACE",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary="Enable detailed emitter tracing.",
        group=EnvVarGroup.EMITTER,
    ),
)


@deprecated("Read EMITTER_TRACE directly.")
def get_emitter_trace() -> bool:
    return EMITTER_TRACE.get_as_bool()


# ============================================================================
# REST Sink Configuration
# ============================================================================

REST_SINK_DEFAULT_MAX_THREADS = declare_env_var(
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


REST_SINK_DEFAULT_MODE = declare_env_var(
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


@deprecated("Read REST_SINK_DEFAULT_MODE directly.")
def get_rest_sink_default_mode() -> Optional[str]:
    return REST_SINK_DEFAULT_MODE.get()


REST_SINK_DEFAULT_TCP_KEEPALIVE = declare_env_var(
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


@deprecated("Read REST_SINK_DEFAULT_TCP_KEEPALIVE directly.")
def get_rest_sink_default_tcp_keepalive() -> bool:
    return REST_SINK_DEFAULT_TCP_KEEPALIVE.get_as_bool()


# ============================================================================
# Telemetry & Monitoring
# ============================================================================

TELEMETRY_TIMEOUT = declare_env_var(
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


@deprecated("Read TELEMETRY_TIMEOUT directly.")
def get_telemetry_timeout() -> str:
    return TELEMETRY_TIMEOUT.get_as_str()


SENTRY_DSN = declare_env_var(
    "SENTRY_DSN",
    doc=Doc(
        summary="Sentry error tracking DSN.",
        group=EnvVarGroup.TELEMETRY,
        secret=True,
    ),
)


@deprecated("Read SENTRY_DSN directly.")
def get_sentry_dsn() -> Optional[str]:
    return SENTRY_DSN.get()


SENTRY_ENVIRONMENT = declare_env_var(
    "SENTRY_ENVIRONMENT",
    default="dev",
    doc=Doc(
        summary="Sentry environment (dev/prod).",
        group=EnvVarGroup.TELEMETRY,
    ),
)


@deprecated("Read SENTRY_ENVIRONMENT directly.")
def get_sentry_environment() -> str:
    return SENTRY_ENVIRONMENT.get_as_str()


# ============================================================================
# Report Configuration
# ============================================================================

REPORT_FAILURE_SAMPLE_SIZE = declare_env_var(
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


REPORT_WARNING_SAMPLE_SIZE = declare_env_var(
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


REPORT_INFO_SAMPLE_SIZE = declare_env_var(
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


PROGRESS_REPORT_MAX_FAILURES = declare_env_var(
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


PROGRESS_REPORT_MAX_WARNINGS = declare_env_var(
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


PROGRESS_REPORT_MAX_INFOS = declare_env_var(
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

SUPPRESS_LOGGING_MANAGER = declare_env_var(
    "DATAHUB_SUPPRESS_LOGGING_MANAGER",
)


@deprecated("Read SUPPRESS_LOGGING_MANAGER directly.")
def get_suppress_logging_manager() -> Optional[str]:
    return SUPPRESS_LOGGING_MANAGER.get()


NO_COLOR = declare_env_var(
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


@deprecated("Read NO_COLOR directly.")
def get_no_color() -> bool:
    return NO_COLOR.get_as_bool()


TEST_MODE = declare_env_var(
    "DATAHUB_TEST_MODE",
)


@deprecated("Read TEST_MODE directly.")
def get_test_mode() -> Optional[str]:
    return TEST_MODE.get()


DEBUG = declare_env_var(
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


@deprecated("Read DEBUG directly.")
def get_debug() -> bool:
    return DEBUG.get_as_bool()


DISABLE_SECRET_MASKING = declare_env_var(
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


@deprecated("Read DISABLE_SECRET_MASKING directly.")
def get_disable_secret_masking() -> bool:
    return DISABLE_SECRET_MASKING.get_as_bool()


PROBE_DISABLE_RAW_ACCESS = declare_env_var(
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


@deprecated("Read PROBE_DISABLE_RAW_ACCESS directly.")
def get_disable_agent_probe_raw_access() -> bool:
    return PROBE_DISABLE_RAW_ACCESS.get_as_bool()


PROBE_DISABLED = declare_env_var(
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


@deprecated("Read PROBE_DISABLED directly.")
def get_probe_disabled() -> bool:
    return PROBE_DISABLED.get_as_bool()


PROBE_VERBOSE_LOGS = declare_env_var(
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


@deprecated("Read PROBE_VERBOSE_LOGS directly.")
def get_probe_verbose_logs() -> bool:
    return PROBE_VERBOSE_LOGS.get_as_bool()


# ============================================================================
# Data Processing Configuration
# ============================================================================

DISABLE_EXECUTOR_TASK_SECRET_SCOPE = declare_env_var(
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


@deprecated("Read DISABLE_EXECUTOR_TASK_SECRET_SCOPE directly.")
def get_disable_executor_task_secret_scope() -> bool:
    return DISABLE_EXECUTOR_TASK_SECRET_SCOPE.get_as_bool()


SQL_AGG_QUERY_LOG = declare_env_var(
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


@deprecated("Read SQL_AGG_QUERY_LOG directly.")
def get_sql_agg_query_log() -> str:
    return SQL_AGG_QUERY_LOG.get_as_str()


SQL_AGG_SKIP_JOINS = declare_env_var(
    "DATAHUB_SQL_AGG_SKIP_JOINS",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary="Skip join processing in SQL aggregator (default: False).",
        group=EnvVarGroup.SQL,
    ),
)


@deprecated("Read SQL_AGG_SKIP_JOINS directly.")
def get_sql_agg_skip_joins() -> bool:
    return SQL_AGG_SKIP_JOINS.get_as_bool()


SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM = declare_env_var(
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


SQL_PARSE_CACHE_SIZE = declare_env_var(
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


SQL_LINEAGE_TIMEOUT_SECONDS = declare_env_var(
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


@deprecated("Read SQL_LINEAGE_TIMEOUT_SECONDS directly.")
def get_sql_lineage_timeout_seconds() -> int:
    return SQL_LINEAGE_TIMEOUT_SECONDS.get_as_int()


MAX_TRANSFORM_OPERATION_LENGTH = declare_env_var(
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


DATASET_URN_TO_LOWER = declare_env_var(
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


@deprecated("Read DATASET_URN_TO_LOWER directly.")
def get_dataset_urn_to_lower() -> str:
    return DATASET_URN_TO_LOWER.get_as_str()


# ============================================================================
# Integration-Specific Configuration
# ============================================================================

KAFKA_SCHEMAREGISTRY_URL = declare_env_var(
    "KAFKA_SCHEMAREGISTRY_URL",
    doc=Doc(
        summary=(
            "Schema registry the Kafka connector and Kafka sink use when none is set in "
            "the recipe."
        ),
        group=EnvVarGroup.CONNECTORS,
    ),
)


@deprecated("Read KAFKA_SCHEMAREGISTRY_URL directly.")
def get_kafka_schema_registry_url() -> Optional[str]:
    return KAFKA_SCHEMAREGISTRY_URL.get()


KAFKA_AUTO_REGISTER_SCHEMAS = declare_env_var(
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


@deprecated("Read KAFKA_AUTO_REGISTER_SCHEMAS directly.")
def get_kafka_auto_register_schemas() -> bool:
    return KAFKA_AUTO_REGISTER_SCHEMAS.get_as_bool()


SPARK_VERSION = declare_env_var(
    "SPARK_VERSION",
    doc=Doc(
        summary="Spark version (for S3 source).",
        group=EnvVarGroup.CONNECTORS,
    ),
)


@deprecated("Read SPARK_VERSION directly.")
def get_spark_version() -> Optional[str]:
    return SPARK_VERSION.get()


VERTEXAI_DISABLE_PARALLELISM = declare_env_var(
    "DATAHUB_VERTEXAI_DISABLE_PARALLELISM",
    default="",
    accepts=("true", "1"),
    case_insensitive=True,
    doc=Doc(
        summary="Disable parallel resource fetching in Vertex AI connector.",
        group=EnvVarGroup.CONNECTORS,
    ),
)


@deprecated("Read VERTEXAI_DISABLE_PARALLELISM directly.")
def get_vertexai_disable_parallelism() -> bool:
    return VERTEXAI_DISABLE_PARALLELISM.get_as_bool()


BIGQUERY_SCHEMA_PARALLELISM = declare_env_var(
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


SNOWFLAKE_SCHEMA_PARALLELISM = declare_env_var(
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


POWERBI_M_QUERY_PARSE_TIMEOUT = declare_env_var(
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


TRACE_POWERBI_MQUERY_PARSER = declare_env_var(
    "DATAHUB_TRACE_POWERBI_MQUERY_PARSER",
    default="",
    accepts=("true",),
    case_insensitive=True,
    doc=Doc(
        summary="Enable PowerBI M query parser tracing.",
        group=EnvVarGroup.CONNECTORS,
    ),
)


@deprecated("Read TRACE_POWERBI_MQUERY_PARSER directly.")
def get_trace_powerbi_mquery_parser() -> bool:
    return TRACE_POWERBI_MQUERY_PARSER.get_as_bool()


LOOKML_GIT_TEST_SSH_KEY = declare_env_var(
    "DATAHUB_LOOKML_GIT_TEST_SSH_KEY",
)


@deprecated("Read LOOKML_GIT_TEST_SSH_KEY directly.")
def get_lookml_git_test_ssh_key() -> Optional[str]:
    return LOOKML_GIT_TEST_SSH_KEY.get()


# ============================================================================
# AWS/Cloud Configuration
# ============================================================================

AWS_LAMBDA_FUNCTION_NAME = declare_env_var(
    "AWS_LAMBDA_FUNCTION_NAME",
    doc=Doc(
        summary="Indicates running in AWS Lambda.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read AWS_LAMBDA_FUNCTION_NAME directly.")
def get_aws_lambda_function_name() -> Optional[str]:
    return AWS_LAMBDA_FUNCTION_NAME.get()


AWS_EXECUTION_ENV = declare_env_var(
    "AWS_EXECUTION_ENV",
    doc=Doc(
        summary="AWS execution environment.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read AWS_EXECUTION_ENV directly.")
def get_aws_execution_env() -> Optional[str]:
    return AWS_EXECUTION_ENV.get()


AWS_WEB_IDENTITY_TOKEN_FILE = declare_env_var(
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    doc=Doc(
        summary="OIDC token file path.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read AWS_WEB_IDENTITY_TOKEN_FILE directly.")
def get_aws_web_identity_token_file() -> Optional[str]:
    return AWS_WEB_IDENTITY_TOKEN_FILE.get()


AWS_ROLE_ARN = declare_env_var(
    "AWS_ROLE_ARN",
    doc=Doc(
        summary="AWS role ARN for OIDC.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read AWS_ROLE_ARN directly.")
def get_aws_role_arn() -> Optional[str]:
    return AWS_ROLE_ARN.get()


AWS_APP_RUNNER_SERVICE_ID = declare_env_var(
    "AWS_APP_RUNNER_SERVICE_ID",
    doc=Doc(
        summary="AWS App Runner service ID.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read AWS_APP_RUNNER_SERVICE_ID directly.")
def get_aws_app_runner_service_id() -> Optional[str]:
    return AWS_APP_RUNNER_SERVICE_ID.get()


ECS_CONTAINER_METADATA_URI_V4 = declare_env_var(
    "ECS_CONTAINER_METADATA_URI_V4",
    doc=Doc(
        summary="ECS metadata endpoint v4.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read ECS_CONTAINER_METADATA_URI_V4 directly.")
def get_ecs_container_metadata_uri_v4() -> Optional[str]:
    return ECS_CONTAINER_METADATA_URI_V4.get()


ECS_CONTAINER_METADATA_URI = declare_env_var(
    "ECS_CONTAINER_METADATA_URI",
    doc=Doc(
        summary="ECS metadata endpoint v3.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read ECS_CONTAINER_METADATA_URI directly.")
def get_ecs_container_metadata_uri() -> Optional[str]:
    return ECS_CONTAINER_METADATA_URI.get()


ELASTIC_BEANSTALK_ENVIRONMENT_NAME = declare_env_var(
    "ELASTIC_BEANSTALK_ENVIRONMENT_NAME",
    doc=Doc(
        summary="Elastic Beanstalk environment.",
        detected=True,
        group=EnvVarGroup.CLOUD,
    ),
)


@deprecated("Read ELASTIC_BEANSTALK_ENVIRONMENT_NAME directly.")
def get_elastic_beanstalk_environment_name() -> Optional[str]:
    return ELASTIC_BEANSTALK_ENVIRONMENT_NAME.get()


# ============================================================================
# Docker & Local Development
# ============================================================================

COMPOSE_PROJECT_NAME = declare_env_var(
    "DATAHUB_COMPOSE_PROJECT_NAME",
    default="datahub",
    doc=Doc(
        summary="Docker Compose project name.",
        group=EnvVarGroup.DOCKER,
    ),
)


@deprecated("Read COMPOSE_PROJECT_NAME directly.")
def get_compose_project_name() -> str:
    return COMPOSE_PROJECT_NAME.get_as_str()


DOCKER_COMPOSE_BASE = declare_env_var(
    "DOCKER_COMPOSE_BASE",
    doc=Doc(
        summary="Base path for Docker Compose files.",
        group=EnvVarGroup.DOCKER,
    ),
)


@deprecated("Read DOCKER_COMPOSE_BASE directly.")
def get_docker_compose_base() -> Optional[str]:
    return DOCKER_COMPOSE_BASE.get()


VERSION = declare_env_var(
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


@deprecated("Read VERSION directly.")
def get_datahub_version() -> Optional[str]:
    return VERSION.get()


MAPPED_MYSQL_PORT = declare_env_var(
    "DATAHUB_MAPPED_MYSQL_PORT",
    doc=Doc(
        summary="MySQL port mapping (set during docker init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


@deprecated("Read MAPPED_MYSQL_PORT directly.")
def get_mapped_mysql_port() -> Optional[str]:
    return MAPPED_MYSQL_PORT.get()


MAPPED_KAFKA_BROKER_PORT = declare_env_var(
    "DATAHUB_MAPPED_KAFKA_BROKER_PORT",
    doc=Doc(
        summary="Kafka broker port mapping (set during docker init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


@deprecated("Read MAPPED_KAFKA_BROKER_PORT directly.")
def get_mapped_kafka_broker_port() -> Optional[str]:
    return MAPPED_KAFKA_BROKER_PORT.get()


MAPPED_ELASTIC_PORT = declare_env_var(
    "DATAHUB_MAPPED_ELASTIC_PORT",
    doc=Doc(
        summary="Elasticsearch port mapping (set during docker init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


@deprecated("Read MAPPED_ELASTIC_PORT directly.")
def get_mapped_elastic_port() -> Optional[str]:
    return MAPPED_ELASTIC_PORT.get()


METADATA_SERVICE_AUTH_ENABLED = declare_env_var(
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


@deprecated("Read METADATA_SERVICE_AUTH_ENABLED directly.")
def get_metadata_service_auth_enabled() -> str:
    return METADATA_SERVICE_AUTH_ENABLED.get_as_str()


UI_INGESTION_DEFAULT_CLI_VERSION = declare_env_var(
    "UI_INGESTION_DEFAULT_CLI_VERSION",
    doc=Doc(
        summary="CLI version for UI ingestion (set during init).",
        detected=True,
        group=EnvVarGroup.DOCKER,
    ),
)


@deprecated("Read UI_INGESTION_DEFAULT_CLI_VERSION directly.")
def get_ui_ingestion_default_cli_version() -> Optional[str]:
    return UI_INGESTION_DEFAULT_CLI_VERSION.get()


# ============================================================================
# Utility & Helper Configuration
# ============================================================================

COMPONENT = declare_env_var(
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


@deprecated("Read COMPONENT directly.")
def get_datahub_component() -> str:
    return COMPONENT.get_as_str()


FORCE_LOCAL_QUICKSTART_MAPPING = declare_env_var(
    "FORCE_LOCAL_QUICKSTART_MAPPING",
    default="",
)


@deprecated("Read FORCE_LOCAL_QUICKSTART_MAPPING directly.")
def get_force_local_quickstart_mapping() -> str:
    return FORCE_LOCAL_QUICKSTART_MAPPING.get_as_str()


DATAPRODUCT_EXTERNAL_URL = declare_env_var(
    "DATAHUB_DATAPRODUCT_EXTERNAL_URL",
    doc=Doc(
        summary="External URL for data products.",
        group=EnvVarGroup.MISC,
    ),
)


@deprecated("Read DATAPRODUCT_EXTERNAL_URL directly.")
def get_dataproduct_external_url() -> Optional[str]:
    return DATAPRODUCT_EXTERNAL_URL.get()


OVERRIDE_SQLITE_VERSION_REQ = declare_env_var(
    "OVERRIDE_SQLITE_VERSION_REQ",
    default="",
)


@deprecated("Read OVERRIDE_SQLITE_VERSION_REQ directly.")
def get_override_sqlite_version_req() -> str:
    return OVERRIDE_SQLITE_VERSION_REQ.get_as_str()


UPDATE_ENTITY_REGISTRY = declare_env_var(
    "UPDATE_ENTITY_REGISTRY",
    default="false",
)


@deprecated("Read UPDATE_ENTITY_REGISTRY directly.")
def get_update_entity_registry() -> str:
    return UPDATE_ENTITY_REGISTRY.get_as_str()


# Declared here rather than at its read site: _force_pure_python_sqlglot runs at interpreter
# startup from a .pth file, before this package can be imported, so it keeps its own read with
# a noqa. See _force_pure_python_sqlglot._sqlglot_c_disabled.
SQLGLOT_DISABLE_C = declare_env_var(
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
GITHUB_ACTIONS = declare_env_var(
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


CI = declare_env_var(
    "CI",
    doc=Doc(
        summary=(
            "Set by most CI systems. Read to adjust output and to disable telemetry."
        ),
        detected=True,
        group=EnvVarGroup.MISC,
    ),
)


@deprecated("Read CI directly.")
def get_ci() -> Optional[str]:
    return CI.get()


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
    ci_value = os.getenv("CI", "").lower()  # noqa: TID251  # not yet behind an EnvVar
    if ci_value in ("true", "1", "yes"):
        return True

    # Fallback: GitHub Actions always sets GITHUB_ACTIONS=true
    # This handles Depot runners and other custom GitHub Actions runners
    return os.getenv("GITHUB_ACTIONS") == "true"  # noqa: TID251  # not yet behind an EnvVar
