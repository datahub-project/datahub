# ABOUTME: Central registry for all environment variables used in metadata-ingestion.
# ABOUTME: All environment variable reads should go through this module for discoverability and maintainability.

import logging
import os
from typing import Optional

from datahub.configuration.env_var_registry import (
    DeclaredOnly,
    EnvVarAudience,
    EnvVarGroup,
    EnvVarSpec,
    EnvVarTier,
    declare_env_var,
    env_var,
    register_env_var,
)

logger = logging.getLogger(__name__)

# Sink types that a no-sink recipe can default to. These match the YAML `sink:`
# type names (datahub-rest / datahub-kafka), not shorthand.
DEFAULT_SINK_REST = "datahub-rest"
DEFAULT_SINK_KAFKA = "datahub-kafka"

# ============================================================================
# Core DataHub Configuration
# ============================================================================

_GMS_URL = declare_env_var(
    name="DATAHUB_GMS_URL",
    group=EnvVarGroup.CONNECTION,
    tier=EnvVarTier.BASIC,
    description=(
        "Full URL of the GMS instance, including scheme and any port. `DATAHUB_GMS_PORT` wins "
        "over this: when it is set, the URL is rebuilt from `DATAHUB_GMS_HOST`, "
        "`DATAHUB_GMS_PORT` and `DATAHUB_GMS_PROTOCOL` and this value is ignored. Leave those "
        "unset when using this one."
    ),
)


def get_gms_url() -> Optional[str]:
    return _GMS_URL.get()


_GMS_HOST = declare_env_var(
    name="DATAHUB_GMS_HOST",
    group=EnvVarGroup.CONNECTION,
    tier=EnvVarTier.BASIC,
    description=(
        "Host name of the GMS instance, combined with DATAHUB_GMS_PORT and "
        "DATAHUB_GMS_PROTOCOL. Prefer DATAHUB_GMS_URL: setting this without a port makes the "
        "CLI treat it as a URL, which it warns about."
    ),
)


def get_gms_host() -> Optional[str]:
    return _GMS_HOST.get()


_GMS_PORT = declare_env_var(
    name="DATAHUB_GMS_PORT",
    group=EnvVarGroup.CONNECTION,
    tier=EnvVarTier.BASIC,
    description=(
        "Port of the GMS instance, used with DATAHUB_GMS_HOST. Setting it overrides "
        "DATAHUB_GMS_URL entirely, which is rarely what you want."
    ),
)


def get_gms_port() -> Optional[str]:
    return _GMS_PORT.get()


_GMS_PROTOCOL = declare_env_var(
    name="DATAHUB_GMS_PROTOCOL",
    group=EnvVarGroup.CONNECTION,
    default="http",
    tier=EnvVarTier.BASIC,
    choices=["http", "https"],
    description="Scheme used with DATAHUB_GMS_HOST and DATAHUB_GMS_PORT.",
)


def get_gms_protocol() -> str:
    return _GMS_PROTOCOL.get_str()


_GMS_TOKEN = declare_env_var(
    name="DATAHUB_GMS_TOKEN",
    group=EnvVarGroup.CONNECTION,
    tier=EnvVarTier.BASIC,
    secret=True,
    description="Authentication token for GMS.",
)


def get_gms_token() -> Optional[str]:
    return _GMS_TOKEN.get()


_USERNAME = declare_env_var(
    name="DATAHUB_USERNAME",
    group=EnvVarGroup.CONNECTION,
    tier=EnvVarTier.BASIC,
    description="Username for generating access tokens.",
)


def get_username() -> Optional[str]:
    return _USERNAME.get()


_PASSWORD = declare_env_var(
    name="DATAHUB_PASSWORD",
    group=EnvVarGroup.CONNECTION,
    tier=EnvVarTier.BASIC,
    secret=True,
    description="Password for generating access tokens.",
)


def get_password() -> Optional[str]:
    return _PASSWORD.get()


_SYSTEM_CLIENT_ID = declare_env_var(
    name="DATAHUB_SYSTEM_CLIENT_ID",
    group=EnvVarGroup.CONNECTION,
    description="System client id, for service-to-service authentication against GMS.",
)


def get_system_client_id() -> Optional[str]:
    return _SYSTEM_CLIENT_ID.get()


_SYSTEM_CLIENT_SECRET = declare_env_var(
    name="DATAHUB_SYSTEM_CLIENT_SECRET",
    group=EnvVarGroup.CONNECTION,
    secret=True,
    description="System client secret paired with DATAHUB_SYSTEM_CLIENT_ID.",
)


def get_system_client_secret() -> Optional[str]:
    return _SYSTEM_CLIENT_SECRET.get()


_SKIP_CONFIG = declare_env_var(
    name="DATAHUB_SKIP_CONFIG",
    choices=["true"],
    case_insensitive=True,
    risky=True,
    group=EnvVarGroup.CONNECTION,
    default=False,
    tier=EnvVarTier.BASIC,
    description=(
        "Skip loading saved connection files, so connection settings come from the "
        "environment only. Cannot be combined with `--profile`, and `DATAHUB_PROFILE` "
        "is ignored when it is set."
    ),
)


def get_skip_config() -> bool:
    return _SKIP_CONFIG.get_bool()


_GMS_BASE_PATH = declare_env_var(
    name="DATAHUB_GMS_BASE_PATH",
    group=EnvVarGroup.CONNECTION,
    default="",
    description=(
        "Path prefix inserted into the derived Kafka schema registry URL, for deployments "
        "served from a sub-path. Its one consumer builds that URL against localhost:8080, not "
        "the configured GMS address, and it does not prefix GMS API calls at all -- set "
        "DATAHUB_GMS_URL to the full path for those."
    ),
)


def get_gms_base_path() -> str:
    return _GMS_BASE_PATH.get_str()


# ============================================================================
# Ingestion Sink Configuration
# ============================================================================


@env_var(
    name="DATAHUB_INGESTION_DEFAULT_SINK",
    group=EnvVarGroup.SINK,
    default=DEFAULT_SINK_REST,
    tier=EnvVarTier.BASIC,
    choices=["datahub-rest", "datahub-kafka"],
    description=(
        "Sink type for a recipe that does not specify one. Returns one of "
        "``datahub-rest`` (the default) or ``datahub-kafka``. An unset, blank, or "
        "unrecognized ``DATAHUB_INGESTION_DEFAULT_SINK`` resolves to ``datahub-rest`` "
        "-- unrecognized values also log a warning -- so the historical REST behavior "
        "is always the safe fallback."
    ),
)
def get_ingestion_default_sink() -> str:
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


_KAFKA_BOOTSTRAP_SERVER = declare_env_var(
    name="KAFKA_BOOTSTRAP_SERVER",
    group=EnvVarGroup.SINK,
    description=(
        "Kafka bootstrap servers for the default Kafka ingestion sink. Reuses the "
        "DataHub-wide KAFKA_BOOTSTRAP_SERVER convention (same broker GMS / consumers "
        "use) rather than a sink-specific var, so ingestion targets the same cluster "
        "as the rest of the platform."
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


_KAFKA_SINK_QUEUE_MAX_KBYTES = declare_env_var(
    name="DATAHUB_KAFKA_SINK_QUEUE_MAX_KBYTES",
    format="integer",
    group=EnvVarGroup.SINK,
    default=131072,
    description=(
        "Per-producer local queue size cap (KiB) for the default Kafka ingestion "
        "sink. Bounds producer buffer memory so backpressure engages before OOM. Peak "
        "buffer memory ~= num_producers * this value. Default 128 MiB."
    ),
)


def get_kafka_sink_queue_max_kbytes() -> int:
    return _KAFKA_SINK_QUEUE_MAX_KBYTES.get_int()


_KAFKA_SINK_QUEUE_MAX_MESSAGES = declare_env_var(
    name="DATAHUB_KAFKA_SINK_QUEUE_MAX_MESSAGES",
    format="integer",
    group=EnvVarGroup.SINK,
    default=20000,
    description=(
        "Per-producer local queue size cap (msg count) for the default Kafka "
        "ingestion sink."
    ),
)


def get_kafka_sink_queue_max_messages() -> int:
    return _KAFKA_SINK_QUEUE_MAX_MESSAGES.get_int()


_KAFKA_SINK_LINGER_MS = declare_env_var(
    name="DATAHUB_KAFKA_SINK_LINGER_MS",
    format="integer",
    group=EnvVarGroup.SINK,
    default=100,
    description=(
        "Producer linger.ms (send batching window) for the default Kafka ingestion "
        "sink."
    ),
)


def get_kafka_sink_linger_ms() -> int:
    return _KAFKA_SINK_LINGER_MS.get_int()


_KAFKA_SINK_MAX_MESSAGE_BYTES = declare_env_var(
    name="DATAHUB_KAFKA_SINK_MAX_MESSAGE_BYTES",
    format="integer",
    group=EnvVarGroup.SINK,
    default=5242880,
    description=(
        "Max serialized message size (bytes) the default Kafka ingestion sink will "
        "send. librdkafka's own default is ~1 MiB -- stricter than GMS's aspect "
        "limit, so without this an aspect REST would accept could be rejected over "
        "Kafka. Defaults to 5 MiB to match DataHub's default MCP topic "
        "``max.message.bytes``. Must be <= the broker/topic ``max.message.bytes`` or "
        "the broker rejects the produce. An oversized aspect degrades to the sink's "
        "REST fallback when one is configured (parity with the REST sink's ~16 MiB "
        "cap); with no fallback it fails the record (reported), never silent."
    ),
)


def get_kafka_sink_max_message_bytes() -> int:
    return _KAFKA_SINK_MAX_MESSAGE_BYTES.get_int()


_KAFKA_SINK_INIT_PROBE_TIMEOUT = declare_env_var(
    name="DATAHUB_KAFKA_SINK_INIT_PROBE_TIMEOUT",
    format="integer",
    group=EnvVarGroup.SINK,
    default=10,
    description=(
        "Per-check timeout (seconds) for the Kafka ingestion sink's init reachability "
        "probe. The probe runs whenever the Kafka default sink is selected "
        "(DATAHUB_INGESTION_DEFAULT_SINK=datahub-kafka) -- no separate on/off flag. Bounds "
        "both the broker metadata fetch and the schema-registry request so a "
        "misconfigured endpoint dies in seconds at startup. Default 10s."
    ),
)


def get_kafka_sink_init_probe_timeout() -> int:
    return _KAFKA_SINK_INIT_PROBE_TIMEOUT.get_int()


# Env-configured OAuth (DATAHUB_AUTH_TYPE)
# Parsed into an AuthConfig by datahub.ingestion.auth.env.
# ============================================================================

_AUTH_TYPE = declare_env_var(
    name="DATAHUB_AUTH_TYPE",
    group=EnvVarGroup.OAUTH,
    choices=["k8s_oidc", "azure_entra", "oidc_client_credentials"],
    description=(
        "Env-configured OAuth provider type (k8s_oidc / azure_entra / "
        "oidc_client_credentials)."
    ),
)


def get_auth_type() -> Optional[str]:
    return _AUTH_TYPE.get()


_AUTH_TOKEN_FILE = declare_env_var(
    name="DATAHUB_AUTH_TOKEN_FILE",
    group=EnvVarGroup.OAUTH,
    description="Path to the projected service-account token file (k8s_oidc).",
)


def get_auth_token_file() -> Optional[str]:
    return _AUTH_TOKEN_FILE.get()


_AUTH_AUDIENCE = declare_env_var(
    name="DATAHUB_AUTH_AUDIENCE",
    group=EnvVarGroup.OAUTH,
    description="Expected token audience (k8s_oidc, oidc_client_credentials).",
)


def get_auth_audience() -> Optional[str]:
    return _AUTH_AUDIENCE.get()


_AUTH_SCOPE = declare_env_var(
    name="DATAHUB_AUTH_SCOPE",
    group=EnvVarGroup.OAUTH,
    description="OAuth scope (oidc_client_credentials).",
)


def get_auth_scope() -> Optional[str]:
    return _AUTH_SCOPE.get()


_AUTH_TOKEN_ENDPOINT = declare_env_var(
    name="DATAHUB_AUTH_TOKEN_ENDPOINT",
    group=EnvVarGroup.OAUTH,
    description="IdP token endpoint URL (oidc_client_credentials).",
)


def get_auth_token_endpoint() -> Optional[str]:
    return _AUTH_TOKEN_ENDPOINT.get()


_AUTH_CLIENT_ID = declare_env_var(
    name="DATAHUB_AUTH_CLIENT_ID",
    group=EnvVarGroup.OAUTH,
    description="OAuth client id (oidc_client_credentials).",
)


def get_auth_client_id() -> Optional[str]:
    return _AUTH_CLIENT_ID.get()


_AUTH_CLIENT_SECRET = declare_env_var(
    name="DATAHUB_AUTH_CLIENT_SECRET",
    group=EnvVarGroup.OAUTH,
    secret=True,
    description="OAuth client secret (oidc_client_credentials).",
)


def get_auth_client_secret() -> Optional[str]:
    return _AUTH_CLIENT_SECRET.get()


_AUTH_AZURE_TENANT_ID = declare_env_var(
    name="DATAHUB_AUTH_AZURE_TENANT_ID",
    group=EnvVarGroup.OAUTH,
    description="Azure Entra tenant id (azure_entra).",
)


def get_auth_azure_tenant_id() -> Optional[str]:
    return _AUTH_AZURE_TENANT_ID.get()


_AUTH_AZURE_CLIENT_ID = declare_env_var(
    name="DATAHUB_AUTH_AZURE_CLIENT_ID",
    group=EnvVarGroup.OAUTH,
    description="Azure Entra client id (azure_entra).",
)


def get_auth_azure_client_id() -> Optional[str]:
    return _AUTH_AZURE_CLIENT_ID.get()


_AUTH_AZURE_SCOPE = declare_env_var(
    name="DATAHUB_AUTH_AZURE_SCOPE",
    group=EnvVarGroup.OAUTH,
    description="Azure Entra token scope (azure_entra).",
)


def get_auth_azure_scope() -> Optional[str]:
    return _AUTH_AZURE_SCOPE.get()


_AUTH_AZURE_CLIENT_SECRET = declare_env_var(
    name="DATAHUB_AUTH_AZURE_CLIENT_SECRET",
    group=EnvVarGroup.OAUTH,
    secret=True,
    description="Azure Entra client secret; omit for workload identity (azure_entra).",
)


def get_auth_azure_client_secret() -> Optional[str]:
    return _AUTH_AZURE_CLIENT_SECRET.get()


# ============================================================================
# REST Emitter Configuration
# ============================================================================

_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES = declare_env_var(
    name="DATAHUB_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES",
    format="integer",
    group=EnvVarGroup.EMITTER,
    default="4",
    description="Times a failed request to GMS is retried before the emit fails.",
)


def get_rest_emitter_default_retry_max_times() -> str:
    return _REST_EMITTER_DEFAULT_RETRY_MAX_TIMES.get_str()


@env_var(
    name="DATAHUB_REST_EMITTER_429_RETRY_MULTIPLIER",
    format="integer",
    group=EnvVarGroup.EMITTER,
    default=2,
    description=(
        "Multiplier applied to the retry budget when GMS replies 429 (rate limited). "
        "Effective retries are this value multiplied by "
        "DATAHUB_REST_EMITTER_DEFAULT_RETRY_MAX_TIMES."
    ),
)
def get_rest_emitter_429_retry_multiplier() -> int:
    return int(os.getenv("DATAHUB_REST_EMITTER_429_RETRY_MULTIPLIER", "2")) or 1


@env_var(
    name="DATAHUB_REST_EMITTER_DEFAULT_POOL_CONNECTIONS",
    format="integer",
    group=EnvVarGroup.EMITTER,
    default=100,
    description="Max number of different hosts to cache connection pools for.",
)
def get_rest_emitter_default_pool_connections() -> int:
    return int(os.getenv("DATAHUB_REST_EMITTER_DEFAULT_POOL_CONNECTIONS", "100"))


@env_var(
    name="DATAHUB_REST_EMITTER_DEFAULT_POOL_MAXSIZE",
    format="integer",
    group=EnvVarGroup.EMITTER,
    default=100,
    description="Max connections per host in each connection pool.",
)
def get_rest_emitter_default_pool_maxsize() -> int:
    return int(os.getenv("DATAHUB_REST_EMITTER_DEFAULT_POOL_MAXSIZE", "100"))


@env_var(
    name="DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES",
    format="integer",
    group=EnvVarGroup.EMITTER,
    default=15 * 1024 * 1024,
    description="Maximum payload size in bytes for batch operations.",
)
def get_rest_emitter_batch_max_payload_bytes() -> int:
    return int(
        os.getenv("DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_BYTES", str(15 * 1024 * 1024))
    )


@env_var(
    name="DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_LENGTH",
    format="integer",
    group=EnvVarGroup.EMITTER,
    default=200,
    description="Maximum number of MCPs per batch.",
)
def get_rest_emitter_batch_max_payload_length() -> int:
    return int(os.getenv("DATAHUB_REST_EMITTER_BATCH_MAX_PAYLOAD_LENGTH", "200"))


_EMIT_MODE = declare_env_var(
    name="DATAHUB_EMIT_MODE",
    group=EnvVarGroup.EMITTER,
    choices=["SYNC_PRIMARY", "SYNC_WAIT", "ASYNC", "ASYNC_WAIT"],
    description=(
        "How the emitter waits for a write to be durable. Unset means SYNC_PRIMARY, which "
        "returns once the primary store has the change but updates search asynchronously. "
        "SYNC_WAIT also waits for search. ASYNC queues the change and returns immediately, so "
        "a read straight afterwards may not see it; ASYNC_WAIT queues it but still blocks "
        "until it is persisted."
    ),
)


def get_emit_mode() -> Optional[str]:
    return _EMIT_MODE.get()


_REST_EMITTER_DEFAULT_ENDPOINT = declare_env_var(
    name="DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT",
    group=EnvVarGroup.EMITTER,
    choices=["RESTLI", "OPENAPI"],
    description=(
        "Which REST API the emitter targets. Unset does not simply mean RESTLI: an SDK client "
        "negotiates, using OpenAPI when the server advertises support for it and RESTLI "
        "otherwise. Setting this pins the choice and disables that negotiation."
    ),
)


def get_rest_emitter_default_endpoint() -> Optional[str]:
    return _REST_EMITTER_DEFAULT_ENDPOINT.get()


_EMITTER_TRACE = declare_env_var(
    name="DATAHUB_EMITTER_TRACE",
    choices=["true"],
    case_insensitive=True,
    group=EnvVarGroup.EMITTER,
    default=False,
    description="Enable detailed emitter tracing.",
)


def get_emitter_trace() -> bool:
    return _EMITTER_TRACE.get_bool()


# ============================================================================
# REST Sink Configuration
# ============================================================================


@env_var(
    name="DATAHUB_REST_SINK_DEFAULT_MAX_THREADS",
    format="integer",
    group=EnvVarGroup.REST_SINK,
    default=15,
    recipe_field="sink.config.max_threads",
    description=(
        "Threads the REST sink uses to emit in parallel. Raise for throughput, lower "
        "to ease load on GMS."
    ),
)
def get_rest_sink_default_max_threads() -> int:
    return int(os.getenv("DATAHUB_REST_SINK_DEFAULT_MAX_THREADS", "15"))


_REST_SINK_DEFAULT_MODE = declare_env_var(
    name="DATAHUB_REST_SINK_DEFAULT_MODE",
    group=EnvVarGroup.REST_SINK,
    choices=["SYNC", "ASYNC", "ASYNC_BATCH"],
    recipe_field="sink.config.mode",
    description=(
        "How the REST sink submits records. Unset means ASYNC_BATCH. Any recipe `mode` takes "
        "precedence over this."
    ),
)


def get_rest_sink_default_mode() -> Optional[str]:
    return _REST_SINK_DEFAULT_MODE.get()


_REST_SINK_DEFAULT_TCP_KEEPALIVE = declare_env_var(
    name="DATAHUB_REST_SINK_DEFAULT_TCP_KEEPALIVE",
    choices=["true"],
    case_insensitive=True,
    group=EnvVarGroup.REST_SINK,
    default=False,
    recipe_field="sink.config.tcp_keepalive",
    description=(
        "Whether TCP keepalive is on by default. Applies to the REST sink, the DataHub graph "
        "client and the REST emitter, each of which takes it as its default; a recipe or "
        "constructor argument overrides it."
    ),
)


def get_rest_sink_default_tcp_keepalive() -> bool:
    return _REST_SINK_DEFAULT_TCP_KEEPALIVE.get_bool()


# ============================================================================
# Telemetry & Monitoring
# ============================================================================

_TELEMETRY_TIMEOUT = declare_env_var(
    name="DATAHUB_TELEMETRY_TIMEOUT",
    format="integer",
    group=EnvVarGroup.TELEMETRY,
    default="10",
    tier=EnvVarTier.BASIC,
    description=(
        "Seconds to wait when sending anonymous usage telemetry before giving up."
    ),
)


def get_telemetry_timeout() -> str:
    return _TELEMETRY_TIMEOUT.get_str()


_SENTRY_DSN = declare_env_var(
    name="SENTRY_DSN",
    group=EnvVarGroup.TELEMETRY,
    secret=True,
    description="Sentry error tracking DSN.",
)


def get_sentry_dsn() -> Optional[str]:
    return _SENTRY_DSN.get()


_SENTRY_ENVIRONMENT = declare_env_var(
    name="SENTRY_ENVIRONMENT",
    group=EnvVarGroup.TELEMETRY,
    default="dev",
    description="Sentry environment (dev/prod).",
)


def get_sentry_environment() -> str:
    return _SENTRY_ENVIRONMENT.get_str()


# ============================================================================
# Report Configuration
# ============================================================================


@env_var(
    name="DATAHUB_REPORT_FAILURE_SAMPLE_SIZE",
    format="integer",
    group=EnvVarGroup.REPORTING,
    default=10,
    recipe_field="flags.report_failure_sample_size",
    description="Maximum number of failure entries to include in the report.",
)
def get_report_failure_sample_size() -> int:
    return int(os.getenv("DATAHUB_REPORT_FAILURE_SAMPLE_SIZE", "10"))


@env_var(
    name="DATAHUB_REPORT_WARNING_SAMPLE_SIZE",
    format="integer",
    group=EnvVarGroup.REPORTING,
    default=10,
    recipe_field="flags.report_warning_sample_size",
    description="Maximum number of warning entries to include in the report.",
)
def get_report_warning_sample_size() -> int:
    return int(os.getenv("DATAHUB_REPORT_WARNING_SAMPLE_SIZE", "10"))


@env_var(
    name="DATAHUB_REPORT_INFO_SAMPLE_SIZE",
    format="integer",
    group=EnvVarGroup.REPORTING,
    default=10,
    recipe_field="flags.report_info_sample_size",
    description="Maximum number of info entries to include in the report.",
)
def get_report_info_sample_size() -> int:
    return int(os.getenv("DATAHUB_REPORT_INFO_SAMPLE_SIZE", "10"))


@env_var(
    name="DATAHUB_PROGRESS_REPORT_MAX_FAILURES",
    format="integer",
    group=EnvVarGroup.REPORTING,
    default=10,
    recipe_field="flags.progress_report_max_failures",
    description="Maximum number of failure entries in intermediate progress reports.",
)
def get_progress_report_max_failures() -> int:
    return int(os.getenv("DATAHUB_PROGRESS_REPORT_MAX_FAILURES", "10"))


@env_var(
    name="DATAHUB_PROGRESS_REPORT_MAX_WARNINGS",
    format="integer",
    group=EnvVarGroup.REPORTING,
    default=10,
    recipe_field="flags.progress_report_max_warnings",
    description="Maximum number of warning entries in intermediate progress reports.",
)
def get_progress_report_max_warnings() -> int:
    return int(os.getenv("DATAHUB_PROGRESS_REPORT_MAX_WARNINGS", "10"))


@env_var(
    name="DATAHUB_PROGRESS_REPORT_MAX_INFOS",
    format="integer",
    group=EnvVarGroup.REPORTING,
    default=10,
    recipe_field="flags.progress_report_max_infos",
    description="Maximum number of info entries in intermediate progress reports.",
)
def get_progress_report_max_infos() -> int:
    return int(os.getenv("DATAHUB_PROGRESS_REPORT_MAX_INFOS", "10"))


# ============================================================================
# Logging & Debug Configuration
# ============================================================================

_SUPPRESS_LOGGING_MANAGER = declare_env_var(
    name="DATAHUB_SUPPRESS_LOGGING_MANAGER",
    group=EnvVarGroup.LOGGING,
    audience=EnvVarAudience.INTERNAL,
    description="Suppress DataHub logging manager initialization.",
)


def get_suppress_logging_manager() -> Optional[str]:
    return _SUPPRESS_LOGGING_MANAGER.get()


_NO_COLOR = declare_env_var(
    name="NO_COLOR",
    choices=["true"],
    case_insensitive=True,
    group=EnvVarGroup.LOGGING,
    default=False,
    tier=EnvVarTier.BASIC,
    description=(
        "Disable ANSI colour in CLI output. DataHub reads it as a strict boolean and accepts "
        "only `true`, unlike the no-color.org convention where any non-empty value disables "
        "colour."
    ),
)


def get_no_color() -> bool:
    return _NO_COLOR.get_bool()


_TEST_MODE = declare_env_var(
    name="DATAHUB_TEST_MODE",
    group=EnvVarGroup.LOGGING,
    audience=EnvVarAudience.INTERNAL,
    description="Indicates running in test context.",
)


def get_test_mode() -> Optional[str]:
    return _TEST_MODE.get()


_DEBUG = declare_env_var(
    name="DATAHUB_DEBUG",
    choices=["true", "1"],
    case_insensitive=True,
    group=EnvVarGroup.LOGGING,
    default=False,
    tier=EnvVarTier.BASIC,
    risky=True,
    description=(
        "Enable debug logging, the same as passing `--debug`. Debug logs expose "
        "sensitive information. Avoid it on production instances, especially with UI "
        "ingestion, where run logs are readable by anyone who can see the run."
    ),
)


def get_debug() -> bool:
    return _DEBUG.get_bool()


_DISABLE_SECRET_MASKING = declare_env_var(
    name="DATAHUB_DISABLE_SECRET_MASKING",
    choices=["true", "1"],
    case_insensitive=True,
    risky=True,
    group=EnvVarGroup.LOGGING,
    default=False,
    description=(
        "Disable secret masking in logs, for debugging. Credentials then appear in run output, "
        "which is visible to anyone who can see the ingestion run. Development only."
    ),
)


def get_disable_secret_masking() -> bool:
    return _DISABLE_SECRET_MASKING.get_bool()


_PROBE_DISABLE_RAW_ACCESS = declare_env_var(
    name="DATAHUB_PROBE_DISABLE_RAW_ACCESS",
    choices=["true", "1"],
    case_insensitive=True,
    group=EnvVarGroup.LOGGING,
    default=False,
    description=(
        "Refuse the probe's raw passthrough commands, `sql` and `api`, so an agent cannot run "
        "its own queries or API calls against a source. Typed listings keep working on most "
        "connectors, so recipe diagnosis still functions -- but not everywhere: Snowflake "
        "exposes `sql` as its only probe command, so this withholds its probe entirely, while "
        "BigQuery keeps `projects` and is merely narrowed. Set it on the ingestion executor, "
        "not in the recipe: an agent writes the recipe, so a field there would let it grant "
        "itself the access."
    ),
)


def get_disable_agent_probe_raw_access() -> bool:
    return _PROBE_DISABLE_RAW_ACCESS.get_bool()


_PROBE_DISABLED = declare_env_var(
    name="DATAHUB_PROBE_DISABLED",
    choices=["true", "1"],
    case_insensitive=True,
    group=EnvVarGroup.LOGGING,
    default=False,
    description=(
        "Refuse every `datahub probe run` command, so the probe never opens a connection to "
        "the source. Wider than `DATAHUB_PROBE_DISABLE_RAW_ACCESS`, which blocks only the "
        "caller-supplied `sql` and `api` passthroughs and leaves the typed listings live. "
        "Note what is not covered: `recipe test-connection` is NOT gated -- it opens a "
        "connection and authenticates, but it verifies credentials rather than reading "
        "metadata. Commands "
        "that need no connection (`recipe describe`, `scaffold`, `validate`, `probe methods`, "
        "`probe filter`) keep working. Set it where the probe runs, the ingestion executor, "
        "not in the recipe: an agent writes the recipe, so a field there would let it grant "
        "itself the access."
    ),
)


def get_probe_disabled() -> bool:
    return _PROBE_DISABLED.get_bool()


_PROBE_VERBOSE_LOGS = declare_env_var(
    name="DATAHUB_PROBE_VERBOSE_LOGS",
    choices=["true", "1"],
    case_insensitive=True,
    group=EnvVarGroup.LOGGING,
    default=False,
    description=(
        "Pass through logs and error text that a probe normally withholds, for debugging a "
        "connector locally. By default a probe scrubs log records the framework did not write "
        "and names untrusted errors by class and code only, because both can quote connection "
        "strings and request URLs. With this on, those logs pass through and each withheld "
        "error text is appended to its label, still scrubbed. For a person debugging, not for "
        "an agent."
    ),
)


def get_probe_verbose_logs() -> bool:
    return _PROBE_VERBOSE_LOGS.get_bool()


# ============================================================================
# Data Processing Configuration
# ============================================================================

_DISABLE_EXECUTOR_TASK_SECRET_SCOPE = declare_env_var(
    name="DATAHUB_DISABLE_EXECUTOR_TASK_SECRET_SCOPE",
    choices=["true", "1"],
    case_insensitive=True,
    group=EnvVarGroup.EXECUTOR,
    default=False,
    risky=True,
    description=(
        "Turn off per-task secret scopes in the executor, which are on by default. An "
        "operational rollback, not a tuning knob: with scopes off, every task's secrets go to "
        "one process-global registry as they did before scopes existed, so masking over-masks "
        "across tasks -- a later task's output redacted against an earlier task's secret, with "
        "that task's variable name in the marker -- but never under-masks. Read per task, so a "
        "restart with it set is enough to switch."
    ),
)


def get_disable_executor_task_secret_scope() -> bool:
    return _DISABLE_EXECUTOR_TASK_SECRET_SCOPE.get_bool()


_SQL_AGG_QUERY_LOG = declare_env_var(
    name="DATAHUB_SQL_AGG_QUERY_LOG",
    group=EnvVarGroup.SQL,
    default="DISABLED",
    choices=["DISABLED", "STORE_ALL", "STORE_FAILED"],
    description=(
        "Whether the SQL aggregator keeps the queries it parses, for debugging lineage. "
        "STORE_ALL keeps every query, STORE_FAILED only those that failed to parse. The "
        "value is looked up in QueryLogSetting at import, so anything else fails the run."
    ),
)


def get_sql_agg_query_log() -> str:
    return _SQL_AGG_QUERY_LOG.get_str()


_SQL_AGG_SKIP_JOINS = declare_env_var(
    name="DATAHUB_SQL_AGG_SKIP_JOINS",
    choices=["true"],
    case_insensitive=True,
    group=EnvVarGroup.SQL,
    default=False,
    description="Skip join processing in SQL aggregator (default: False).",
)


def get_sql_agg_skip_joins() -> bool:
    return _SQL_AGG_SKIP_JOINS.get_bool()


@env_var(
    name="DATAHUB_SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM",
    risky=True,
    format="integer",
    group=EnvVarGroup.SQL,
    default=0,
    description=(
        "Optional cap on the queries considered for one downstream table's lineage. 0 "
        "(the default) means no cap: every query is considered, most recent first. "
        "Setting it keeps only the newest N parsed queries per downstream, which can "
        "drop an upstream that only an older query references; use it as a safety "
        "valve for runtime, not as the default."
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


@env_var(
    name="DATAHUB_SQL_PARSE_CACHE_SIZE",
    format="integer",
    group=EnvVarGroup.SQL,
    default=1000,
    description="SQL parse result cache size (number of entries).",
)
def get_sql_parse_cache_size() -> int:
    return int(os.getenv("DATAHUB_SQL_PARSE_CACHE_SIZE", "1000"))


_SQL_LINEAGE_TIMEOUT_SECONDS = declare_env_var(
    name="SQL_LINEAGE_TIMEOUT_SECONDS",
    format="integer",
    group=EnvVarGroup.SQL,
    default=10,
    description=(
        "Budget for generating column-level lineage for one query, in seconds. "
        "Measured on the wall clock, so a host that stalls under load spends the "
        "budget without the parser doing any work. Raise it where lineage is being "
        "dropped on queries that are merely slow to parse rather than pathological."
    ),
)


def get_sql_lineage_timeout_seconds() -> int:
    return _SQL_LINEAGE_TIMEOUT_SECONDS.get_int()


@env_var(
    name="DATAHUB_MAX_TRANSFORM_OPERATION_LENGTH",
    format="integer",
    group=EnvVarGroup.SQL,
    risky=True,
    description=(
        "Truncate `transformOperation` in fine-grained lineage to N characters, for "
        "the rare case where column-level lineage aspects grow too large. Set it to "
        "at least 1; a value is kept unchanged when it is at most N + 3 characters, "
        "since truncating would not make it shorter. Unset means no truncation. With "
        "`incremental_lineage`, changing this leaves entries already stored under the "
        "old value in place -- they are only rewritten by a run with "
        "`incremental_lineage: false`."
    ),
)
def get_max_transform_operation_length() -> Optional[int]:
    var = "DATAHUB_MAX_TRANSFORM_OPERATION_LENGTH"
    if not os.getenv(var, "").strip():
        return None
    length = _get_int_env(var, 1)
    if length < 1:
        raise ValueError(f"Environment variable {var}={length} must be at least 1.")
    return length


_DATASET_URN_TO_LOWER = declare_env_var(
    name="DATAHUB_DATASET_URN_TO_LOWER",
    risky=True,
    group=EnvVarGroup.SQL,
    default="false",
    choices=["true", "false"],
    description=(
        "Lowercase dataset names when building URNs. Changing this on an existing "
        "deployment creates duplicate entities."
    ),
)


def get_dataset_urn_to_lower() -> str:
    return _DATASET_URN_TO_LOWER.get_str()


# ============================================================================
# Integration-Specific Configuration
# ============================================================================

_KAFKA_SCHEMAREGISTRY_URL = declare_env_var(
    name="KAFKA_SCHEMAREGISTRY_URL",
    group=EnvVarGroup.CONNECTORS,
    description=(
        "Schema registry the Kafka connector and Kafka sink use when none is set in "
        "the recipe."
    ),
)


def get_kafka_schema_registry_url() -> Optional[str]:
    return _KAFKA_SCHEMAREGISTRY_URL.get()


_KAFKA_AUTO_REGISTER_SCHEMAS = declare_env_var(
    name="DATAHUB_KAFKA_AUTO_REGISTER_SCHEMAS",
    choices=["true"],
    case_insensitive=True,
    other_values_disable=True,
    risky=True,
    group=EnvVarGroup.CONNECTORS,
    default=True,
    description=(
        "Auto-register MCE/MCP schemas with the Kafka Schema Registry (default: "
        'True). Set to "false" when the ingestion user only has read access to the '
        "Schema Registry; the schemas must then be pre-registered."
    ),
)


def get_kafka_auto_register_schemas() -> bool:
    return _KAFKA_AUTO_REGISTER_SCHEMAS.get_bool()


_SPARK_VERSION = declare_env_var(
    name="SPARK_VERSION",
    group=EnvVarGroup.CONNECTORS,
    description="Spark version (for S3 source).",
)


def get_spark_version() -> Optional[str]:
    return _SPARK_VERSION.get()


_VERTEXAI_DISABLE_PARALLELISM = declare_env_var(
    name="DATAHUB_VERTEXAI_DISABLE_PARALLELISM",
    choices=["true", "1"],
    case_insensitive=True,
    group=EnvVarGroup.CONNECTORS,
    default=False,
    description="Disable parallel resource fetching in Vertex AI connector.",
)


def get_vertexai_disable_parallelism() -> bool:
    return _VERTEXAI_DISABLE_PARALLELISM.get_bool()


@env_var(
    name="DATAHUB_BIGQUERY_SCHEMA_PARALLELISM",
    format="integer",
    group=EnvVarGroup.CONNECTORS,
    default=20,
    description="Parallelism level for BigQuery schema extraction.",
)
def get_bigquery_schema_parallelism() -> int:
    return int(os.getenv("DATAHUB_BIGQUERY_SCHEMA_PARALLELISM", "20"))


@env_var(
    name="DATAHUB_SNOWFLAKE_SCHEMA_PARALLELISM",
    format="integer",
    group=EnvVarGroup.CONNECTORS,
    default=20,
    description="Parallelism level for Snowflake schema extraction.",
)
def get_snowflake_schema_parallelism() -> int:
    return int(os.getenv("DATAHUB_SNOWFLAKE_SCHEMA_PARALLELISM", "20"))


@env_var(
    name="DATAHUB_POWERBI_M_QUERY_PARSE_TIMEOUT",
    format="integer",
    group=EnvVarGroup.CONNECTORS,
    default=60,
    description="Timeout for PowerBI M query parsing.",
)
def get_powerbi_m_query_parse_timeout() -> int:
    return int(os.getenv("DATAHUB_POWERBI_M_QUERY_PARSE_TIMEOUT", "60"))


_TRACE_POWERBI_MQUERY_PARSER = declare_env_var(
    name="DATAHUB_TRACE_POWERBI_MQUERY_PARSER",
    choices=["true"],
    case_insensitive=True,
    group=EnvVarGroup.CONNECTORS,
    default=False,
    description="Enable PowerBI M query parser tracing.",
)


def get_trace_powerbi_mquery_parser() -> bool:
    return _TRACE_POWERBI_MQUERY_PARSER.get_bool()


_LOOKML_GIT_TEST_SSH_KEY = declare_env_var(
    name="DATAHUB_LOOKML_GIT_TEST_SSH_KEY",
    group=EnvVarGroup.CONNECTORS,
    audience=EnvVarAudience.INTERNAL,
    secret=True,
    description="SSH key for LookML Git tests.",
)


def get_lookml_git_test_ssh_key() -> Optional[str]:
    return _LOOKML_GIT_TEST_SSH_KEY.get()


# ============================================================================
# AWS/Cloud Configuration
# ============================================================================

_AWS_LAMBDA_FUNCTION_NAME = declare_env_var(
    name="AWS_LAMBDA_FUNCTION_NAME",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="Indicates running in AWS Lambda.",
)


def get_aws_lambda_function_name() -> Optional[str]:
    return _AWS_LAMBDA_FUNCTION_NAME.get()


_AWS_EXECUTION_ENV = declare_env_var(
    name="AWS_EXECUTION_ENV",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="AWS execution environment.",
)


def get_aws_execution_env() -> Optional[str]:
    return _AWS_EXECUTION_ENV.get()


_AWS_WEB_IDENTITY_TOKEN_FILE = declare_env_var(
    name="AWS_WEB_IDENTITY_TOKEN_FILE",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="OIDC token file path.",
)


def get_aws_web_identity_token_file() -> Optional[str]:
    return _AWS_WEB_IDENTITY_TOKEN_FILE.get()


_AWS_ROLE_ARN = declare_env_var(
    name="AWS_ROLE_ARN",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="AWS role ARN for OIDC.",
)


def get_aws_role_arn() -> Optional[str]:
    return _AWS_ROLE_ARN.get()


_AWS_APP_RUNNER_SERVICE_ID = declare_env_var(
    name="AWS_APP_RUNNER_SERVICE_ID",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="AWS App Runner service ID.",
)


def get_aws_app_runner_service_id() -> Optional[str]:
    return _AWS_APP_RUNNER_SERVICE_ID.get()


_ECS_CONTAINER_METADATA_URI_V4 = declare_env_var(
    name="ECS_CONTAINER_METADATA_URI_V4",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="ECS metadata endpoint v4.",
)


def get_ecs_container_metadata_uri_v4() -> Optional[str]:
    return _ECS_CONTAINER_METADATA_URI_V4.get()


_ECS_CONTAINER_METADATA_URI = declare_env_var(
    name="ECS_CONTAINER_METADATA_URI",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="ECS metadata endpoint v3.",
)


def get_ecs_container_metadata_uri() -> Optional[str]:
    return _ECS_CONTAINER_METADATA_URI.get()


_ELASTIC_BEANSTALK_ENVIRONMENT_NAME = declare_env_var(
    name="ELASTIC_BEANSTALK_ENVIRONMENT_NAME",
    group=EnvVarGroup.CLOUD,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="Elastic Beanstalk environment.",
)


def get_elastic_beanstalk_environment_name() -> Optional[str]:
    return _ELASTIC_BEANSTALK_ENVIRONMENT_NAME.get()


# ============================================================================
# Docker & Local Development
# ============================================================================

_COMPOSE_PROJECT_NAME = declare_env_var(
    name="DATAHUB_COMPOSE_PROJECT_NAME",
    group=EnvVarGroup.DOCKER,
    default="datahub",
    description="Docker Compose project name.",
)


def get_compose_project_name() -> str:
    return _COMPOSE_PROJECT_NAME.get_str()


_DOCKER_COMPOSE_BASE = declare_env_var(
    name="DOCKER_COMPOSE_BASE",
    group=EnvVarGroup.DOCKER,
    description="Base path for Docker Compose files.",
)


def get_docker_compose_base() -> Optional[str]:
    return _DOCKER_COMPOSE_BASE.get()


_VERSION = declare_env_var(
    name="DATAHUB_VERSION",
    group=EnvVarGroup.DOCKER,
    description=(
        "Docker image tag quickstart runs: `quickstart`, a release `v*`, or a commit pin "
        "`sha-<short_sha>`. Unset here; `datahub docker quickstart` resolves it to `quickstart` "
        "and exports it for the compose stack."
    ),
)


def get_datahub_version() -> Optional[str]:
    return _VERSION.get()


_MAPPED_MYSQL_PORT = declare_env_var(
    name="DATAHUB_MAPPED_MYSQL_PORT",
    group=EnvVarGroup.DOCKER,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="MySQL port mapping (set during docker init).",
)


def get_mapped_mysql_port() -> Optional[str]:
    return _MAPPED_MYSQL_PORT.get()


_MAPPED_KAFKA_BROKER_PORT = declare_env_var(
    name="DATAHUB_MAPPED_KAFKA_BROKER_PORT",
    group=EnvVarGroup.DOCKER,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="Kafka broker port mapping (set during docker init).",
)


def get_mapped_kafka_broker_port() -> Optional[str]:
    return _MAPPED_KAFKA_BROKER_PORT.get()


_MAPPED_ELASTIC_PORT = declare_env_var(
    name="DATAHUB_MAPPED_ELASTIC_PORT",
    group=EnvVarGroup.DOCKER,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="Elasticsearch port mapping (set during docker init).",
)


def get_mapped_elastic_port() -> Optional[str]:
    return _MAPPED_ELASTIC_PORT.get()


_METADATA_SERVICE_AUTH_ENABLED = declare_env_var(
    name="METADATA_SERVICE_AUTH_ENABLED",
    group=EnvVarGroup.DOCKER,
    default="false",
    choices=["true", "false"],
    description=(
        "Whether the Metadata Service requires authentication. `datahub docker quickstart` "
        "overwrites it with false on every run, so setting it has no effect there -- it "
        "matters only for a compose stack you drive yourself."
    ),
)


def get_metadata_service_auth_enabled() -> str:
    return _METADATA_SERVICE_AUTH_ENABLED.get_str()


_UI_INGESTION_DEFAULT_CLI_VERSION = declare_env_var(
    name="UI_INGESTION_DEFAULT_CLI_VERSION",
    group=EnvVarGroup.DOCKER,
    audience=EnvVarAudience.AUTO_DETECTED,
    description="CLI version for UI ingestion (set during init).",
)


def get_ui_ingestion_default_cli_version() -> Optional[str]:
    return _UI_INGESTION_DEFAULT_CLI_VERSION.get()


# ============================================================================
# Utility & Helper Configuration
# ============================================================================

_COMPONENT = declare_env_var(
    name="DATAHUB_COMPONENT",
    group=EnvVarGroup.MISC,
    default="datahub",
    audience=EnvVarAudience.AUTO_DETECTED,
    description=(
        "Component label reported in the User-Agent header, identifying which DataHub "
        "component made the call."
    ),
)


def get_datahub_component() -> str:
    return _COMPONENT.get_str()


_FORCE_LOCAL_QUICKSTART_MAPPING = declare_env_var(
    name="FORCE_LOCAL_QUICKSTART_MAPPING",
    group=EnvVarGroup.MISC,
    default="",
    audience=EnvVarAudience.INTERNAL,
    description="Force local quickstart mapping file.",
)


def get_force_local_quickstart_mapping() -> str:
    return _FORCE_LOCAL_QUICKSTART_MAPPING.get_str()


_DATAPRODUCT_EXTERNAL_URL = declare_env_var(
    name="DATAHUB_DATAPRODUCT_EXTERNAL_URL",
    group=EnvVarGroup.MISC,
    description="External URL for data products.",
)


def get_dataproduct_external_url() -> Optional[str]:
    return _DATAPRODUCT_EXTERNAL_URL.get()


_OVERRIDE_SQLITE_VERSION_REQ = declare_env_var(
    name="OVERRIDE_SQLITE_VERSION_REQ",
    group=EnvVarGroup.MISC,
    default="",
    audience=EnvVarAudience.INTERNAL,
    description="Override SQLite version requirement.",
)


def get_override_sqlite_version_req() -> str:
    return _OVERRIDE_SQLITE_VERSION_REQ.get_str()


_UPDATE_ENTITY_REGISTRY = declare_env_var(
    name="UPDATE_ENTITY_REGISTRY",
    group=EnvVarGroup.MISC,
    default="false",
    audience=EnvVarAudience.INTERNAL,
    description="Update entity registry during tests.",
)


def get_update_entity_registry() -> str:
    return _UPDATE_ENTITY_REGISTRY.get_str()


# Declared here rather than at its read site: _force_pure_python_sqlglot runs at
# interpreter startup from a .pth file, before this package (and pydantic) can be
# imported. See _force_pure_python_sqlglot._sqlglot_c_disabled.
register_env_var(
    EnvVarSpec(
        name="DATAHUB_SQLGLOT_DISABLE_C",
        declared_only=DeclaredOnly.REGISTRY_UNAVAILABLE,
        group=EnvVarGroup.SQL,
        default=False,
        choices=("true", "1", "yes", "false", "0", "no"),
        description=(
            "Force the pure-Python sqlglot tokenizer instead of the compiled extension. "
            "A workaround for platforms where the native tokenizer segfaults or is "
            "unavailable; SQL parsing gets slower."
        ),
    )
)


# Read by is_ci() below, which has no accessor of its own for it.
register_env_var(
    EnvVarSpec(
        name="GITHUB_ACTIONS",
        group=EnvVarGroup.MISC,
        audience=EnvVarAudience.AUTO_DETECTED,
        description=(
            "Set to `true` by GitHub Actions. Read as a fallback for CI detection on custom "
            "runners that do not set `CI`."
        ),
    )
)

_CI = declare_env_var(
    name="CI",
    group=EnvVarGroup.MISC,
    audience=EnvVarAudience.AUTO_DETECTED,
    description=(
        "Set by most CI systems. Read to adjust output and to disable telemetry."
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
