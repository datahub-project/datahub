import logging
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Optional, Protocol

from typing_extensions import LiteralString

from datahub.configuration.common import GraphError
from datahub.ingestion.api.source import StructuredLogCategory
from datahub.ingestion.graph.client import DataHubGraph
from datahub.utilities.server_config_util import ServiceFeature

logger = logging.getLogger(__name__)


class _MetricsProbe(Enum):
    """Outcome of probing the server's metricsEnabled kill-switch."""

    ENABLED = "enabled"  # metricsEnabled=true
    DISABLED = "disabled"  # metricsEnabled=false -> kill-switch veto
    # Field positively absent (older server without the flag) -> fail open.
    FIELD_ABSENT = "field_absent"
    # Operational failure (auth/transport/unexpected) -> fail closed.
    PROBE_FAILED = "probe_failed"


@dataclass(frozen=True)
class _MetricsProbeResult:
    outcome: _MetricsProbe
    # Why the probe failed, set only for PROBE_FAILED.
    error: Optional[str] = None


_METRICS_ENABLED_OPERATION = "getMetricsEnabled"
_METRICS_ENABLED_QUERY = """
    query getMetricsEnabled {
      appConfig {
        featureFlags {
          metricsEnabled
        }
      }
    }
"""

# A GraphQL error carrying both markers means the server predates the
# metricsEnabled feature flag - a positive "flag absent" signal (fail open). Any
# other error is an operational probe failure (fail closed to legacy), not a veto.
_FIELD_UNDEFINED_MARKER = "FieldUndefined"
_METRICS_ENABLED_FIELD = "metricsEnabled"


@dataclass(frozen=True)
class ResolvedEmitDecision:
    enabled: bool
    reason: str
    is_saas: bool
    version: Optional[str]
    metrics_enabled: Optional[bool]
    # Whether the server can accept semanticModel/metric in a
    # structuredPropertyDefinition's entityTypes permission list. Deliberately
    # recipe- and metricsEnabled-independent so the definition is identical
    # across recipes and feature flips against the same server, and never flaps.
    #
    # On a managed server this is the version check. On OSS there is nothing to
    # interrogate, so it degrades to the recipe value - i.e. "the recipe asked
    # for it", not an observed server capability. Callers that need a real
    # capability signal must not rely on it for the OSS case.
    entity_types_capable: bool
    # True when a managed server reported a version string we could not parse, so
    # the capability check failed closed (feature off) rather than crashing the
    # whole ingestion run. Lets the caller surface it via report.warning even
    # on the auto-enable path, where recipe_value is None.
    version_unparseable: bool = False
    # True when the metricsEnabled kill-switch probe failed operationally
    # (auth/transport/unexpected). We fail closed to legacy rather than enable on
    # an unverified kill-switch; the caller surfaces it via report.warning.
    metrics_probe_failed: bool = False


def _probe_metrics_enabled(graph: DataHubGraph) -> _MetricsProbeResult:
    """Probe the server's metricsEnabled kill-switch.

    Distinguishes a positively-absent field (older server, FIELD_ABSENT -> fail
    open) from an operational failure (auth/transport/unexpected, PROBE_FAILED ->
    fail closed). Only an explicit true/false yields ENABLED/DISABLED. This split
    matters because the resolver auto-enables on a managed server: an operational probe
    failure must not be mistaken for "kill-switch not set" and silently enable the
    feature on an unverified server.
    """
    try:
        response = graph.execute_graphql(
            query=_METRICS_ENABLED_QUERY,
            operation_name=_METRICS_ENABLED_OPERATION,
            strip_unsupported_fields=True,
        )
    except GraphError as e:
        # Older servers reject the query with FieldUndefined for metricsEnabled;
        # that is a positive "flag absent" signal (fail open). Any other GraphError
        # (auth, permission, malformed query) is an operational failure.
        message = str(e)
        if _FIELD_UNDEFINED_MARKER in message and _METRICS_ENABLED_FIELD in message:
            return _MetricsProbeResult(_MetricsProbe.FIELD_ABSENT)
        # The caller reports this as a warning; the traceback goes to debug.
        logger.debug(
            "metricsEnabled probe failed with a GraphQL error; failing closed to "
            "legacy dataset mode.",
            exc_info=True,
        )
        return _MetricsProbeResult(_MetricsProbe.PROBE_FAILED, error=message)
    except Exception as e:
        # Transport/auth/unexpected failure - cannot verify the kill-switch.
        logger.debug(
            "metricsEnabled probe failed; failing closed to legacy dataset mode.",
            exc_info=True,
        )
        return _MetricsProbeResult(
            _MetricsProbe.PROBE_FAILED, error=f"{type(e).__name__}: {e}"
        )

    feature_flags = (response.get("appConfig") or {}).get("featureFlags")
    if not feature_flags:
        # Successful response with the field stripped/absent: older server (allow).
        return _MetricsProbeResult(_MetricsProbe.FIELD_ABSENT)
    value = feature_flags.get(_METRICS_ENABLED_FIELD)
    if value is None:
        return _MetricsProbeResult(_MetricsProbe.FIELD_ABSENT)
    return _MetricsProbeResult(
        _MetricsProbe.ENABLED if value else _MetricsProbe.DISABLED
    )


def resolve_emit_semantic_model_entities(
    graph: Optional[DataHubGraph], recipe_value: Optional[bool]
) -> ResolvedEmitDecision:
    # No graph client: cannot detect the server, so fall back to OSS semantics
    # (recipe must be explicit True). entityTypes capability degrades to the
    # recipe value, as on OSS.
    if graph is None:
        capable = bool(recipe_value)
        if recipe_value:
            return ResolvedEmitDecision(
                enabled=True,
                reason="no graph client; enabled by explicit recipe request",
                is_saas=False,
                version=None,
                metrics_enabled=None,
                entity_types_capable=capable,
            )
        logger.warning(
            "emit_semantic_model_entities auto-enable requires a DataHub graph "
            "client (managed-server detection). Without one, it stays off unless "
            "the recipe explicitly sets it to true."
        )
        return ResolvedEmitDecision(
            enabled=False,
            # Unset and explicit false are different states and lead to
            # different advice, so they must not share a reason: unset would
            # have auto-enabled against a capable managed server.
            reason=(
                "recipe explicitly set to false (force-off)"
                if recipe_value is False
                else "no graph client, so no managed server to follow; emission "
                "stays off unless the recipe sets it to true"
            ),
            is_saas=False,
            version=None,
            metrics_enabled=None,
            entity_types_capable=capable,
        )

    server_config = graph.server_config
    is_saas = server_config.is_datahub_cloud
    version = server_config.service_version

    # Capability for the structuredPropertyDefinition entityTypes permission list.
    # Computed before every early return so it is identical across recipe values
    # against the same server (no definition flap). Managed server: version only;
    # OSS: recipe.
    version_unparseable = False
    version_error: Optional[str] = None
    if is_saas:
        try:
            entity_types_capable = server_config.supports_feature(
                ServiceFeature.SEMANTIC_MODEL_ENTITIES
            )
        except ValueError as e:
            # supports_feature parses service_version, which raises on a non-semver
            # value (git-sha tag, two-part version, unexpected suffix). This resolver
            # runs by default on a managed server, so an unparseable version must not
            # abort the whole ingestion run - fail closed (feature off) instead.
            # The caller reports this as a warning; the traceback goes to debug.
            logger.debug(
                "Could not parse DataHub server version %r for the semanticModel/"
                "metric capability check; treating the server as unsupported and "
                "keeping the feature off.",
                version,
                exc_info=True,
            )
            entity_types_capable = False
            version_unparseable = True
            version_error = str(e)
    else:
        entity_types_capable = bool(recipe_value)

    # OSS / self-hosted: recipe-driven only, no server probing.
    if not is_saas:
        return ResolvedEmitDecision(
            enabled=bool(recipe_value),
            reason=(
                "OSS server; enabled by explicit recipe request"
                if recipe_value
                else "recipe explicitly set to false (force-off)"
                if recipe_value is False
                else "OSS server, so there is no managed server to follow; "
                "emission stays off unless the recipe sets it to true"
            ),
            is_saas=False,
            version=version,
            metrics_enabled=None,
            entity_types_capable=entity_types_capable,
        )

    # Managed server below: recipe force-off wins over any server auto-enable.
    if recipe_value is False:
        return ResolvedEmitDecision(
            enabled=False,
            reason="recipe explicitly set to false (force-off)",
            is_saas=True,
            version=version,
            metrics_enabled=None,
            entity_types_capable=entity_types_capable,
        )

    # Hard veto: server too old (or an unparseable version), even if the recipe
    # requested emission. On the managed-server path entity_types_capable is exactly the
    # version check.
    if not entity_types_capable:
        return ResolvedEmitDecision(
            enabled=False,
            reason=(
                f"DataHub server version {version!r} could not be parsed "
                f"({version_error}); treating the server as not supporting "
                "semanticModel/metric entities"
                if version_unparseable
                else f"DataHub server version {version} does not support "
                "semanticModel/metric entities"
            ),
            is_saas=True,
            version=version,
            metrics_enabled=None,
            entity_types_capable=entity_types_capable,
            version_unparseable=version_unparseable,
        )

    probe_result = _probe_metrics_enabled(graph)
    probe = probe_result.outcome

    # Kill-switch: an explicit metricsEnabled=false vetoes.
    if probe is _MetricsProbe.DISABLED:
        return ResolvedEmitDecision(
            enabled=False,
            reason="Metrics feature is disabled on the server (metricsEnabled=false)",
            is_saas=True,
            version=version,
            metrics_enabled=False,
            entity_types_capable=entity_types_capable,
        )

    # Operational probe failure: we cannot confirm the kill-switch is off, so fail
    # closed to legacy rather than auto-enable on an unverified server. Only a
    # positively-absent field (older server) is treated as "not disabled".
    if probe is _MetricsProbe.PROBE_FAILED:
        return ResolvedEmitDecision(
            enabled=False,
            reason=(
                "Could not verify the server's metricsEnabled kill-switch "
                f"(probe failed: {probe_result.error}); staying in legacy "
                "dataset mode"
            ),
            is_saas=True,
            version=version,
            metrics_enabled=None,
            entity_types_capable=entity_types_capable,
            metrics_probe_failed=True,
        )

    # ENABLED or FIELD_ABSENT: not disabled -> enable.
    metrics_enabled = True if probe is _MetricsProbe.ENABLED else None
    return ResolvedEmitDecision(
        enabled=True,
        reason=(
            "server auto-enabled (version satisfied, Metrics not disabled)"
            if recipe_value is None
            else "enabled by recipe request (version satisfied)"
        ),
        is_saas=True,
        version=version,
        metrics_enabled=metrics_enabled,
        entity_types_capable=entity_types_capable,
    )


@dataclass
class SemanticModelEmissionReport:
    """Report fields for the resolved semantic model emission decision.

    Mixed into the report of every source that runs this gate.
    """

    semantic_model_emission_effective: Optional[bool] = None
    semantic_model_emission_reason: Optional[str] = None
    semantic_model_emission_is_saas: Optional[bool] = None
    semantic_model_emission_metrics_enabled: Optional[bool] = None


class SourceReportWithEmission(Protocol):
    """A SourceReport that also has the SemanticModelEmissionReport fields."""

    semantic_model_emission_effective: Optional[bool]
    semantic_model_emission_reason: Optional[str]
    semantic_model_emission_is_saas: Optional[bool]
    semantic_model_emission_metrics_enabled: Optional[bool]

    def warning(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
        exc: Optional[BaseException] = None,
        log: bool = True,
        log_category: Optional[StructuredLogCategory] = None,
    ) -> None: ...

    def keep_from_stale_removal(
        self, scope: str, matches: Callable[[str], bool]
    ) -> None: ...


def _keep_everything(urn: str) -> bool:
    return True


def resolve_and_report_emission(
    graph: Optional[DataHubGraph],
    recipe_value: Optional[bool],
    report: SourceReportWithEmission,
    *,
    setting_name: str,
    fallback_description: str,
) -> ResolvedEmitDecision:
    """Resolve the decision, record it on the report and warn where it fell back.

    ``setting_name`` names the recipe setting in titles and messages, and
    ``fallback_description`` says what the source emitted instead (e.g. "metric
    views were emitted as datasets").
    """
    decision = resolve_emit_semantic_model_entities(graph, recipe_value)
    report.semantic_model_emission_effective = decision.enabled
    report.semantic_model_emission_reason = decision.reason
    report.semantic_model_emission_is_saas = decision.is_saas
    report.semantic_model_emission_metrics_enabled = decision.metrics_enabled
    logger.info(
        "Resolved %s: effective=%s (recipe=%s, managed_server=%s, version=%s, "
        "metricsEnabled=%s, reason=%s)",
        setting_name,
        decision.enabled,
        recipe_value,
        decision.is_saas,
        decision.version,
        decision.metrics_enabled,
        decision.reason,
    )

    # These two fail closed. On the default managed-server path (recipe_value
    # None) the refused-request warning below cannot fire, so without them the
    # source would drop to its fallback silently.
    if decision.metrics_probe_failed:
        # A probe error is usually transient, and this run's fallback shape would
        # otherwise let stale removal delete the semantic models, metrics,
        # logical datasets and fields earlier runs emitted. Skip it for this run
        # only; a bad version, by contrast, repeats every run.
        report.keep_from_stale_removal(
            "all entities (Metrics probe failed)", _keep_everything
        )
    if decision.version_unparseable:
        report.warning(
            title="Could not parse DataHub server version",
            message="The DataHub server version string could not be parsed, so "
            f"{fallback_description}.",
            context=decision.reason,
        )
    elif decision.metrics_probe_failed:
        report.warning(
            title="Could not verify Metrics kill-switch",
            message="The metricsEnabled feature-flag probe failed, so "
            f"{fallback_description} and stale-entity removal was skipped.",
            context=decision.reason,
        )
    # An unset setting resolving to off is the documented default, so only an
    # explicit request that was refused is a warning, and only once: the two
    # warnings above already say why it was refused.
    elif recipe_value is True and not decision.enabled:
        report.warning(
            title=f"{setting_name} forced off",
            message=f"{setting_name} was requested but could not be enabled, so "
            f"{fallback_description}.",
            context=decision.reason,
        )
    return decision
