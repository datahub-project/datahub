# ABOUTME: Environment variables the SDK reads or sets that belong to other tools.
# ABOUTME: Declared so they are accounted for; never published, since their owners document them.

"""Variables this package touches but does not own.

Declared rather than allowlisted so there is one mechanism, not two: every variable the scanner
finds is either ours and documented, or declared here with the reason it is not.
``owner=THIRD_PARTY`` keeps them off the reference page, since duplicating another tool's
documentation would eventually contradict it.

They sit here rather than beside each read because the read is not really ours -- we are
acknowledging someone else's variable, not describing our own configuration. That also keeps
registry imports out of connector modules. Each call spells its name as a literal so the
scanner can see it; a helper or a loop would hide them again.
"""

from datahub.configuration.env_var_registry import (
    EnvVarGroup,
    EnvVarOwner,
    declare_env_var,
)

declare_env_var(
    name="PATH",
    description="Standard search path, set for ingestion subprocesses.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="TZ",
    description="Standard timezone variable, manipulated only by test helpers.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="JAVA_HOME",
    description="Standard JVM location, read to find a Java runtime.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="HTTP_PROXY",
    description="Standard proxy setting, read only to report it in debug output.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="HTTPS_PROXY",
    description="Standard proxy setting, read only to report it in debug output.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="http_proxy",
    description="Lower-case form of HTTP_PROXY, which requests also honours.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="https_proxy",
    description="Lower-case form of HTTPS_PROXY, which requests also honours.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="AWS_ACCESS_KEY_ID",
    description="AWS SDK credential, read only for presence detection.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="AWS_PROFILE",
    description="AWS SDK credential profile, read only for presence detection.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="PGCONNECT_TIMEOUT",
    description="libpq connection timeout; DataHub defers to an operator-set value.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="SCARF_NO_ANALYTICS",
    description="Scarf's telemetry opt-out, defaulted off when unstructured is imported.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="UNSTRUCTURED_DISABLE_NOTICE",
    description="unstructured.io's notice switch, defaulted off on import.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="COHERE_API_KEY",
    description="Cohere SDK credential, used by the unstructured embedding provider.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="OPENAI_API_KEY",
    description="OpenAI SDK credential, used by the unstructured embedding provider.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="VERTEX_AI_PROJECT_ID",
    description="Vertex AI project for the unstructured embedding provider.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="LOCAL_EMBEDDING_ENDPOINT",
    description="Endpoint for a self-hosted embedding server.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="ONNX_EMBEDDING_MODEL_DIR",
    description="Local ONNX model directory for the unstructured source.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="ONNX_EMBEDDING_POOLING",
    description="ONNX pooling strategy for the unstructured source.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
declare_env_var(
    name="ONNX_EMBEDDING_QUERY_INSTRUCTION",
    description="ONNX query instruction prefix for the unstructured source.",
    group=EnvVarGroup.MISC,
    owner=EnvVarOwner.THIRD_PARTY,
)
