import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

import pytest

from datahub.configuration.common import GraphError
from datahub.ingestion.source.common.semantic_model_gate import (
    SemanticModelEmissionReport,
    resolve_and_report_emission,
    resolve_emit_semantic_model_entities,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.server_config_util import RestServiceConfig


def _server_config(is_cloud: bool, version: str) -> RestServiceConfig:
    return RestServiceConfig(
        raw_config={
            "datahub": {"serverEnv": "prod" if is_cloud else "core"},
            "versions": {"acryldata/datahub": {"version": version}},
        }
    )


def _make_graph(
    *,
    is_cloud: bool,
    version: str,
    metrics_flags: Optional[dict] = None,
    metrics_error: Optional[Exception] = None,
) -> MagicMock:
    graph = MagicMock()
    graph.server_config = _server_config(is_cloud, version)
    if metrics_error is not None:
        graph.execute_graphql.side_effect = metrics_error
    else:
        graph.execute_graphql.return_value = {
            "appConfig": {"featureFlags": metrics_flags or {}}
        }
    return graph


def test_saas_metrics_enabled_recipe_none_enables():
    graph = _make_graph(
        is_cloud=True, version="2.1.0", metrics_flags={"metricsEnabled": True}
    )
    decision = resolve_emit_semantic_model_entities(graph, None)
    assert decision.enabled
    assert decision.is_saas
    assert decision.metrics_enabled is True
    assert decision.entity_types_capable


def test_saas_metrics_absent_enables():
    # Empty featureFlags → metricsEnabled treated as "not disabled" → allow.
    graph = _make_graph(is_cloud=True, version="2.3.0", metrics_flags={})
    decision = resolve_emit_semantic_model_entities(graph, None)
    assert decision.enabled
    assert decision.metrics_enabled is None
    assert decision.entity_types_capable


def test_saas_metrics_false_vetoes_but_stays_capable():
    # Metrics off -> legacy emit, but a version-capable server keeps entityTypes
    # at 5 (capable stays True).
    graph = _make_graph(
        is_cloud=True, version="2.1.0", metrics_flags={"metricsEnabled": False}
    )
    decision = resolve_emit_semantic_model_entities(graph, True)
    assert not decision.enabled
    assert decision.metrics_enabled is False
    assert decision.entity_types_capable


def test_saas_old_version_vetoes_recipe_true():
    graph = _make_graph(
        is_cloud=True, version="2.0.9", metrics_flags={"metricsEnabled": True}
    )
    decision = resolve_emit_semantic_model_entities(graph, True)
    assert not decision.enabled
    assert "does not support" in decision.reason
    # Below the minimum -> not capable -> entityTypes stays at 3.
    assert not decision.entity_types_capable


def test_saas_unparseable_version_fails_closed_without_crashing():
    # A non-semver version string (git-sha tag, etc.) makes is_version_at_least
    # raise ValueError. The resolver must not propagate it (that would abort the
    # whole Snowflake source); it fails closed to legacy and flags it.
    graph = _make_graph(
        is_cloud=True, version="nightly-abc123", metrics_flags={"metricsEnabled": True}
    )
    decision = resolve_emit_semantic_model_entities(graph, None)
    assert not decision.enabled
    assert not decision.entity_types_capable
    assert decision.version_unparseable
    assert "could not be parsed" in decision.reason


def test_saas_recipe_false_forces_off_but_stays_capable():
    # Recipe force-off -> legacy emit, but a version-capable server keeps entityTypes
    # at 5 (no flap vs an emit-on recipe).
    graph = _make_graph(
        is_cloud=True, version="2.5.0", metrics_flags={"metricsEnabled": True}
    )
    decision = resolve_emit_semantic_model_entities(graph, False)
    assert not decision.enabled
    assert "force-off" in decision.reason
    assert decision.entity_types_capable


def test_oss_recipe_true_enables():
    graph = _make_graph(is_cloud=False, version="1.2.0")
    decision = resolve_emit_semantic_model_entities(graph, True)
    assert decision.enabled
    assert not decision.is_saas
    assert decision.entity_types_capable


def test_oss_recipe_false_and_none_disabled():
    graph_false = _make_graph(is_cloud=False, version="1.2.0")
    d_false = resolve_emit_semantic_model_entities(graph_false, False)
    assert not d_false.enabled
    assert not d_false.entity_types_capable

    graph_none = _make_graph(is_cloud=False, version="1.2.0")
    d_none = resolve_emit_semantic_model_entities(graph_none, None)
    assert not d_none.enabled
    assert not d_none.entity_types_capable


def test_saas_metrics_field_undefined_treated_as_absent():
    # Fallback path (graphql-core stripper unavailable): the server rejects the
    # unknown field with FieldUndefined → treated as absent → ON.
    error = GraphError(
        "Validation error: FieldUndefined: Field 'metricsEnabled' is undefined"
    )
    graph = _make_graph(is_cloud=True, version="2.1.0", metrics_error=error)
    decision = resolve_emit_semantic_model_entities(graph, None)
    assert decision.enabled


def test_saas_metrics_field_stripped_resolves_on():
    # Primary path: strip_unsupported_fields removes the unknown field and returns
    # an empty featureFlags (no GraphError) → metricsEnabled is None → ON.
    graph = _make_graph(is_cloud=True, version="2.1.0", metrics_flags={})
    decision = resolve_emit_semantic_model_entities(graph, None)
    assert decision.enabled
    assert decision.metrics_enabled is None


def test_saas_metrics_operational_failure_fails_closed():
    # A non-FieldUndefined error (auth/network) means we cannot verify the
    # kill-switch, so the probe fails CLOSED to legacy rather than auto-enabling on
    # an unverified server. metrics_probe_failed flags it for a report.warning.
    error = GraphError("Unauthorized: token expired")
    graph = _make_graph(is_cloud=True, version="2.1.0", metrics_error=error)
    decision = resolve_emit_semantic_model_entities(graph, None)
    assert not decision.enabled
    assert decision.metrics_probe_failed
    assert "probe failed" in decision.reason
    # Version-capable server still keeps entityTypes at 5 (no definition flap).
    assert decision.entity_types_capable


def test_saas_metrics_operational_failure_fails_closed_even_when_recipe_true():
    # Even an explicit recipe request must not enable on an unverified kill-switch.
    error = GraphError("Unauthorized: token expired")
    graph = _make_graph(is_cloud=True, version="2.1.0", metrics_error=error)
    decision = resolve_emit_semantic_model_entities(graph, True)
    assert not decision.enabled
    assert decision.metrics_probe_failed


def test_no_graph_recipe_true_enables_and_none_disabled():
    d_true = resolve_emit_semantic_model_entities(None, True)
    assert d_true.enabled
    assert d_true.entity_types_capable

    d_none = resolve_emit_semantic_model_entities(None, None)
    assert not d_none.enabled
    assert not d_none.entity_types_capable


@dataclass
class _EmissionReport(StaleEntityRemovalSourceReport, SemanticModelEmissionReport):
    pass


def _resolve_and_report(
    graph: MagicMock, recipe_value: Optional[bool]
) -> _EmissionReport:
    report = _EmissionReport()
    resolve_and_report_emission(
        graph,
        recipe_value,
        report,
        setting_name="emit_semantic_model_entities",
        fallback_description="the views were emitted as datasets",
    )
    return report


def _warning_titles(report: _EmissionReport) -> List[str]:
    return [str(w.title) for w in report.warnings]


def test_resolve_and_report_emission_version_unparseable():
    graph = _make_graph(
        is_cloud=True, version="nightly-abc123", metrics_flags={"metricsEnabled": True}
    )
    report = _resolve_and_report(graph, None)
    assert report.semantic_model_emission_effective is False
    assert report.semantic_model_emission_is_saas is True
    assert report.semantic_model_emission_metrics_enabled is None
    assert report.semantic_model_emission_reason is not None
    assert "could not be parsed" in report.semantic_model_emission_reason
    assert _warning_titles(report) == ["Could not parse DataHub server version"]


def test_resolve_and_report_emission_probe_failed():
    error = GraphError("Unauthorized: token expired")
    graph = _make_graph(is_cloud=True, version="2.1.0", metrics_error=error)
    report = _resolve_and_report(graph, None)
    assert report.semantic_model_emission_effective is False
    assert report.semantic_model_emission_is_saas is True
    assert _warning_titles(report) == ["Could not verify Metrics kill-switch"]


def test_resolve_and_report_emission_recipe_true_with_server_veto():
    graph = _make_graph(
        is_cloud=True, version="2.1.0", metrics_flags={"metricsEnabled": False}
    )
    report = _resolve_and_report(graph, True)
    assert report.semantic_model_emission_effective is False
    assert report.semantic_model_emission_metrics_enabled is False
    assert _warning_titles(report) == ["emit_semantic_model_entities forced off"]


def test_resolve_and_report_emission_enabled_has_no_warning():
    graph = _make_graph(
        is_cloud=True, version="2.1.0", metrics_flags={"metricsEnabled": True}
    )
    report = _resolve_and_report(graph, None)
    assert report.semantic_model_emission_effective is True
    assert report.semantic_model_emission_metrics_enabled is True
    assert not report.warnings


_UNPARSEABLE_VERSION = {
    "version": "nightly-abc123",
    "metrics_flags": {"metricsEnabled": True},
}
_PROBE_FAILS: Dict[str, Any] = {
    "version": "2.1.0",
    "metrics_error": GraphError("Unauthorized: token expired"),
}
_KILL_SWITCH_OFF = {"version": "2.1.0", "metrics_flags": {"metricsEnabled": False}}
_SUPPORTED = {"version": "2.1.0", "metrics_flags": {"metricsEnabled": True}}


@pytest.mark.parametrize(
    "recipe_value, server",
    [
        (None, _UNPARSEABLE_VERSION),
        (None, _PROBE_FAILS),
        # With the recipe set to true, the refused-request warning must not
        # repeat a fallback warning that already says why.
        (True, _UNPARSEABLE_VERSION),
        (True, _PROBE_FAILS),
        (True, _KILL_SWITCH_OFF),
    ],
)
def test_each_gate_fallback_logs_one_warning(caplog, recipe_value, server):
    with caplog.at_level(logging.WARNING):
        report = _resolve_and_report(_make_graph(is_cloud=True, **server), recipe_value)
    assert len(report.warnings) == 1
    assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 1


_MODEL_URN = "urn:li:semanticModel:(urn:li:dataPlatform:snowflake,db.schema,view)"
_METRIC_URN = "urn:li:metric:(urn:li:dataPlatform:snowflake,db.schema.view,revenue)"
_TABLE_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"


def test_a_failed_probe_skips_stale_removal_for_the_run():
    # The probe can pass on the next run, so this run's fallback must not
    # delete what earlier runs emitted, and the run itself does not fail.
    report = _resolve_and_report(_make_graph(is_cloud=True, **_PROBE_FAILS), None)
    for urn in (_MODEL_URN, _METRIC_URN, _TABLE_URN):
        assert report.is_kept_from_stale_removal(urn)
    assert not report.failures


@pytest.mark.parametrize("server", [_UNPARSEABLE_VERSION, _KILL_SWITCH_OFF, _SUPPORTED])
def test_a_repeatable_server_answer_keeps_nothing(server):
    report = _resolve_and_report(_make_graph(is_cloud=True, **server), None)
    assert not report.is_kept_from_stale_removal(_MODEL_URN)


def test_probe_failure_cause_is_in_the_reason():
    graph = _make_graph(
        is_cloud=True,
        version="2.1.0",
        metrics_error=GraphError("Unauthorized: token expired"),
    )
    report = _resolve_and_report(graph, None)
    assert report.semantic_model_emission_reason is not None
    assert "token expired" in report.semantic_model_emission_reason
