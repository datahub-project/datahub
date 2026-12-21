import dataclasses
import json
import pathlib
from typing import Dict, List, Optional, Sequence

import pytest
import requests
from requests import HTTPError

from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
)
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.connection_registry.claims import (
    _NOTICES,
    ConnectionClaim,
    ConnectionClaimReport,
    ConnectionClaimsReportMixin,
    _is_authorization_error,
    claim_connections,
    claim_platform_instance_connections,
    is_conflicted,
    is_disputed,
    resolution,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimOutcome,
    PlatformInstanceClaimRelease,
    PlatformInstanceRunResult,
)
from datahub.ingestion.source_report.ingestion_stage import IngestionStageReport
from datahub.metadata.schema_classes import (
    DataPlatformConnectionInfoClass,
    DataPlatformConnectionParticipantClass,
)


@dataclasses.dataclass
class _Run:
    pipeline: str
    claims: List[ConnectionClaim]
    complete: bool
    platforms: Optional[Sequence[str]]


class _FakeGraph:
    """Stands in for GMS's run endpoint: records each report and answers with a canned
    result, by default every claim created."""

    def __init__(
        self,
        result: Optional[PlatformInstanceRunResult] = None,
        *,
        missing: bool = False,
        error: Optional[Exception] = None,
    ) -> None:
        self.result = result
        self.missing = missing
        self.error = error
        self.runs: List[_Run] = []

    def report_platform_instance_claims(
        self,
        pipeline: str,
        claims: Sequence[ConnectionClaim],
        complete: bool,
        platforms: Optional[Sequence[str]] = None,
    ) -> Optional[PlatformInstanceRunResult]:
        if self.error is not None:
            raise self.error
        if self.missing:
            return None
        self.runs.append(_Run(pipeline, list(claims), complete, platforms))
        if self.result is not None:
            return self.result
        return {
            "claims": [
                _outcome(claim.key.namespace, "WRITTEN", "CREATE") for claim in claims
            ],
            "released": [],
            "retired": [],
            "failed": [],
            "unauthorized": [],
        }

    @property
    def reported(self) -> Dict[str, ConnectionClaim]:
        """The claims the last run sent, by namespace."""
        return {claim.key.namespace: claim for claim in self.runs[-1].claims}


def _outcome(
    namespace: str,
    status: str,
    transition: Optional[str] = None,
    **notices: str,
) -> PlatformInstanceClaimOutcome:
    return {
        "namespace": namespace,
        "status": status,
        "transition": transition,
        "notices": [{"kind": kind, "text": text} for kind, text in notices.items()],
    }


def _release(
    namespace: str, reason: Optional[str] = None
) -> PlatformInstanceClaimRelease:
    return {
        "urn": f"urn:li:dataPlatformConnection:{namespace}",
        "namespace": namespace,
        "reason": reason,
    }


def _claim(
    instance: Optional[str], host: str = "xy12345", env: Optional[str] = "PROD"
) -> ConnectionClaim:
    key = make_connection_key(host, platform="snowflake")
    assert key is not None
    return ConnectionClaim(
        key=key,
        instance=instance,
        env=env,
        fingerprints=(f"snowflake:account:{host}",),
    )


def _run(
    graph: _FakeGraph, *claims: ConnectionClaim, pipeline: Optional[str] = "sf-prod"
) -> ConnectionClaimReport:
    report = ConnectionClaimReport()
    claim_connections(graph, list(claims), report, pipeline_name=pipeline)
    return report


def test_a_run_sends_its_claims_once_with_what_the_recipe_says() -> None:
    graph = _FakeGraph()
    claim = _claim("prod_a", env="QA_EU")

    _run(graph, claim, claim)

    assert len(graph.runs) == 1
    run = graph.runs[0]
    assert run.pipeline == "sf-prod"
    assert run.complete is True
    assert run.platforms is None
    assert run.claims == [claim]


def test_a_run_reports_each_outcome() -> None:
    graph = _FakeGraph(
        {
            "claims": [
                _outcome("snowflake://created", "WRITTEN", "CREATE"),
                _outcome("snowflake://moved", "WRITTEN", "MOVE"),
                _outcome("snowflake://same", "UNCHANGED", "AGREE"),
                _outcome("snowflake://withdrawn", "WRITTEN", "WITHDRAW"),
                _outcome(
                    "snowflake://rejected", "SKIPPED", "REJECTED", REJECTED="by hand"
                ),
                _outcome(
                    "snowflake://outranked",
                    "SKIPPED",
                    "OUTRANKED",
                    OUTRANKED="kept PROD",
                ),
                _outcome("snowflake://deleted", "DELETED"),
                _outcome("snowflake://refused", "UNAUTHORIZED"),
                _outcome("snowflake://BAD", "REJECTED_KEY", ERROR="not canonical"),
                _outcome("snowflake://lost", "FAILED", "MOVE", ERROR="see the log"),
                _outcome(
                    "snowflake://noted",
                    "WRITTEN",
                    "CONFLICT",
                    CONFLICTED="a uses b",
                    ENV_CONFLICT="PROD and DEV",
                    SHARED_INSTANCE="two servers",
                ),
            ],
            "released": [_release("snowflake://released")],
            "retired": [_release("snowflake://retired")],
            "failed": [_release("snowflake://broken", "see the log")],
            "unauthorized": [_release("snowflake://not-mine")],
            "notReleased": "A claim could not be written, so no claim was released.",
        }
    )

    report = _run(
        graph,
        _claim("prod_a", host="created"),
        _claim("prod_b", host="moved"),
        _claim("prod_a", host="same"),
    )

    # A run that disagrees is listed on the claim, not given it: it is reported as conflicted.
    assert list(report.claims_written) == [
        "snowflake://created -> prod_a",
        "snowflake://moved -> prod_b",
    ]
    assert report.claims_unchanged == 1
    assert list(report.claims_retired) == [
        "snowflake://withdrawn",
        "snowflake://retired",
    ]
    assert list(report.claims_released) == ["snowflake://released"]
    assert list(report.claims_rejected) == ["by hand"]
    assert list(report.claims_outranked) == ["kept PROD"]
    assert list(report.claims_deleted) == ["snowflake://deleted"]
    assert list(report.claims_conflicted) == ["a uses b"]
    assert list(report.claims_env_conflicts) == ["PROD and DEV"]
    assert list(report.claims_shared_instance) == ["two servers"]
    # Each refusal is reported once, under the heading that says why.
    assert list(report.claims_unauthorized) == [
        "snowflake://refused",
        "snowflake://not-mine",
    ]
    assert list(report.claims_failed) == [
        "snowflake://BAD: not canonical",
        "snowflake://lost: see the log",
        "snowflake://broken: see the log",
    ]
    assert report.claims_incomplete == (
        "A claim could not be written, so no claim was released."
    )


def test_a_source_reports_its_own_platform_so_only_its_claims_are_released() -> None:
    graph = _FakeGraph()

    _claim_from_source(graph, lambda: [])
    _claim_from_source(graph, lambda: [_claim("prod_a")], enabled=False)

    assert [run.platforms for run in graph.runs] == [["snowflake"], ["snowflake"]]


@pytest.mark.parametrize("body", [["not", "an", "object"], "text", 3])
def test_an_unexpected_response_is_recorded_not_raised(body: object) -> None:
    graph = _FakeGraph(body)  # type: ignore[arg-type]

    report = _run(graph, _claim("prod_a"))

    assert len(report.claims_failed) == 1


def test_an_address_without_an_instance_is_reported_and_still_sent() -> None:
    graph = _FakeGraph()

    report = _run(graph, _claim(None))

    # The server lists the recipe as disagreeing, or withdraws the claim it held.
    assert list(graph.reported) == ["snowflake://xy12345"]
    assert list(report.addresses_without_instance) == ["snowflake://xy12345"]
    assert list(report.claims_written) == ["snowflake://xy12345 -> no instance"]


def test_a_run_with_unread_addresses_is_reported_incomplete() -> None:
    graph = _FakeGraph()
    report = ConnectionClaimReport(claims_incomplete="could not read the aliases")

    claim_connections(graph, [_claim("prod_a")], report, pipeline_name="sf-prod")

    assert graph.runs[0].complete is False
    assert report.claims_incomplete == "could not read the aliases"


def test_a_run_that_presents_nothing_is_still_reported() -> None:
    graph = _FakeGraph()

    _run(graph)

    # The server releases this pipeline's claims.
    assert graph.runs[0].claims == []
    assert graph.runs[0].complete is True


@dataclasses.dataclass
class _SourceReport(ConnectionClaimsReportMixin, IngestionStageReport):
    warnings: List[str] = dataclasses.field(default_factory=list)
    infos: List[str] = dataclasses.field(default_factory=list)

    def warning(self, message, context=None, title=None):  # type: ignore[no-untyped-def]
        self.warnings.append(str(title))

    def info(self, message, context=None, title=None):  # type: ignore[no-untyped-def]
        self.infos.append(str(title))


def _claim_from_source(
    graph: _FakeGraph, build: "object", *, enabled: bool = True
) -> _SourceReport:
    ctx = PipelineContext(run_id="t", pipeline_name="sf-prod")
    ctx.graph = graph  # type: ignore[assignment]
    report = _SourceReport()
    claim_platform_instance_connections(
        ctx,
        report,
        build,  # type: ignore[arg-type]
        "snowflake",
        enabled=enabled,
    )
    return report


def test_a_failed_claim_build_reports_an_incomplete_run() -> None:
    graph = _FakeGraph()

    def build() -> List[ConnectionClaim]:
        raise RuntimeError("cannot read the account")

    report = _claim_from_source(graph, build)

    assert graph.runs[0].complete is False
    assert graph.runs[0].claims == []
    assert "Platform instance claim failed" in report.warnings


@pytest.mark.parametrize(
    "notice, warning",
    [
        ("CONFLICTED", False),
        ("OUTRANKED", False),
        ("ENV_CONFLICT", False),
        ("SHARED_INSTANCE", True),
        ("REJECTED", True),
    ],
)
def test_only_a_claim_that_needs_fixing_warns(notice: str, warning: bool) -> None:
    graph = _FakeGraph(
        {"claims": [_outcome("snowflake://xy12345", "SKIPPED", "NOTHING", **{notice: "why"})]}
    )

    report = _claim_from_source(graph, lambda: [_claim("prod_a")])

    assert bool(report.warnings) is warning
    assert bool(report.infos) is not warning


def test_a_deleted_claim_is_not_a_warning() -> None:
    graph = _FakeGraph({"claims": [_outcome("snowflake://xy12345", "DELETED")]})

    report = _claim_from_source(graph, lambda: [_claim("prod_a")])

    assert report.warnings == []


def test_a_server_without_the_endpoint_skips_claiming() -> None:
    graph = _FakeGraph(missing=True)

    report = _claim_from_source(graph, lambda: [_claim("prod_a")])

    assert report.platform_instance_claims.claims_skipped is not None
    assert report.warnings == []


def test_claiming_turned_off_still_releases_the_pipelines_claims() -> None:
    graph = _FakeGraph()

    _claim_from_source(graph, lambda: [_claim("prod_a")], enabled=False)

    assert graph.runs[0].claims == []
    assert graph.runs[0].complete is True


def test_without_graph_nothing_is_claimed() -> None:
    report = ConnectionClaimReport()

    claim_connections(None, [_claim("prod_a")], report, pipeline_name="sf-prod")

    assert report.claims_skipped is not None


def test_connector_without_a_pipeline_name_claims_nothing() -> None:
    graph = _FakeGraph()

    report = _run(graph, _claim("prod_a"), pipeline=None)

    # A claim no pipeline is listed on could never be moved or released.
    assert report.claims_skipped is not None
    assert graph.runs == []


@pytest.mark.parametrize("status, unauthorized", [(503, False), (403, True)])
def test_only_a_refused_report_is_unauthorized(status: int, unauthorized: bool) -> None:
    response = requests.Response()
    response.status_code = status
    graph = _FakeGraph(error=HTTPError(response=response))

    report = _run(graph, _claim("prod_a"))

    assert len(report.claims_failed) == 1
    assert (len(report.claims_unauthorized) == 1) is unauthorized


def test_a_refusal_without_a_json_body_is_still_unauthorized() -> None:
    response = requests.Response()
    response.status_code = 403
    error: Optional[Exception] = None
    try:
        try:
            raise HTTPError(response=response)
        except HTTPError as refused:
            # As the emitter does when a proxy answers 403 with an HTML page.
            raise ValueError("response is not JSON") from refused
    except ValueError as e:
        error = e

    assert error is not None
    assert _is_authorization_error(error)


def test_conflict_rule_matches_the_vectors_shared_with_the_server() -> None:
    vectors = json.loads(
        (pathlib.Path(__file__).parent / "namespace_test_vectors.json").read_text()
    )

    def instance_urn(instance: Optional[str]) -> Optional[str]:
        return (
            make_dataplatform_instance_urn("postgres", instance) if instance else None
        )

    for case in vectors["conflictRule"]:
        info = DataPlatformConnectionInfoClass(
            platform=make_data_platform_urn("postgres"),
            connectionNamespace="postgres://pg.internal:5432",
            instance=instance_urn(case["instance"]),
            origin=case["origin"],
            state=case["state"],
            established=case["established"],
            participants=[
                DataPlatformConnectionParticipantClass(
                    pipeline=f"other_{i}", instance=instance_urn(instance)
                )
                for i, instance in enumerate(case["others"])
            ],
        )

        assert is_disputed(info) == case["disputed"], case["name"]
        assert is_conflicted(info) == case["conflicted"], case["name"]
        assert resolution(info).value == case["resolution"], case["name"]


def test_every_notice_names_a_report_field() -> None:
    fields = {f.name for f in dataclasses.fields(ConnectionClaimReport)}

    assert {notice.field for notice in _NOTICES} <= fields
