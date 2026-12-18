"""Generated sequences of recipe runs and releases on one connection key, checked
against what a claim must say after every step.

Recipes run with an instance (or none) from a server; a release is a run that no
longer presents the key. After each step the stored claim must list every recipe it
has seen exactly once, with the instance and server that recipe last used, and it
must not resolve while a recipe that disagrees reads a server none of its holders
read."""

from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple, Union

from hypothesis import HealthCheck, given, settings, strategies as st

from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
    claim_connections,
    is_conflicted,
)
from datahub.ingestion.connection_registry.namespace import (
    ConnectionKey,
    make_connection_key,
)
from datahub.metadata.schema_classes import DataPlatformConnectionInfoClass
from tests.unit.connection_registry.test_claims import _FakeGraph

# Deterministic, so a CI failure reproduces locally.
_SETTINGS = settings(
    max_examples=1500,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)


def _athena_key() -> ConnectionKey:
    key = make_connection_key("athena.us-east-1.amazonaws.com", platform="athena")
    assert key is not None
    return key


_KEY = _athena_key()

_PIPELINES = ["p1", "p2", "p3", "p4"]
_INSTANCES: List[Optional[str]] = ["marketing", "sales", None]
_SERVERS = ["x", "y", "z"]


@dataclass(frozen=True)
class _Run:
    pipeline: str
    instance: Optional[str]
    server: str


@dataclass(frozen=True)
class _Release:
    pipeline: str


_Step = Union[_Run, _Release]

_steps: st.SearchStrategy[List[_Step]] = st.lists(
    st.one_of(
        st.builds(
            _Run,
            pipeline=st.sampled_from(_PIPELINES),
            instance=st.sampled_from(_INSTANCES),
            server=st.sampled_from(_SERVERS),
        ),
        st.builds(_Release, pipeline=st.sampled_from(_PIPELINES)),
    ),
    min_size=1,
    max_size=12,
)


def _fingerprint(server: str) -> str:
    return f"aws:account:{server}"


def _urn(instance: Optional[str]) -> Optional[str]:
    return make_dataplatform_instance_urn("athena", instance) if instance else None


def _stored(graph: _FakeGraph) -> Optional[DataPlatformConnectionInfoClass]:
    entry = graph.store.get(_KEY.urn)
    return entry[0] if entry else None


def _servers_of(info: DataPlatformConnectionInfoClass) -> Dict[str, Set[str]]:
    return {h.pipeline: set(h.fingerprints) for h in info.holders}


def _apply(
    graph: _FakeGraph, step: _Step
) -> Tuple[ConnectionClaimReport, Optional[DataPlatformConnectionInfoClass]]:
    before = _stored(graph)
    report = ConnectionClaimReport()
    if isinstance(step, _Run):
        claim = ConnectionClaim(
            key=_KEY,
            instance=step.instance,
            env="PROD",
            fingerprints=(_fingerprint(step.server),),
        )
        claim_connections(graph, [claim], report, pipeline_name=step.pipeline)
    else:
        claim_connections(graph, [], report, pipeline_name=step.pipeline)
    return report, before


@_SETTINGS
@given(steps=_steps)
def test_a_claim_reflects_every_recipe_and_never_resolves_for_another_server(
    steps: List[_Step],
) -> None:
    graph = _FakeGraph()
    # What each recipe the claim has seen last ran with: (instance urn, server).
    seen: Dict[str, Tuple[Optional[str], str]] = {}

    for step in steps:
        report, before = _apply(graph, step)
        info = _stored(graph)
        if isinstance(step, _Release):
            seen.pop(step.pipeline, None)
        elif info is not None:
            seen[step.pipeline] = (_urn(step.instance), step.server)
        if info is None:
            # Nothing was claimed yet, and a release or a run with no instance creates
            # nothing.
            assert before is None, (steps, before)
            assert isinstance(step, _Release) or step.instance is None, steps
            continue

        holders = _servers_of(info)
        conflicts = {c.pipeline: c for c in info.conflicts}

        # Every recipe seen is listed once, with what it last used.
        listed = set(info.claimedBy) | set(conflicts)
        assert listed == set(seen), (steps, info)
        assert not set(info.claimedBy) & set(conflicts), (steps, info)
        for pipeline, (instance, server) in seen.items():
            if pipeline in info.claimedBy:
                assert instance == info.instance, (steps, pipeline, info)
                assert holders.get(pipeline) == {_fingerprint(server)}, (steps, info)
            else:
                assert conflicts[pipeline].instance == instance, (steps, info)
                assert set(conflicts[pipeline].fingerprints) == {
                    _fingerprint(server)
                }, (steps, info)

        # The claim's server is what its holders read, and nothing else.
        assert set(holders) <= set(info.claimedBy), (steps, info)
        assert set(info.fingerprints) == set().union(*holders.values()), (steps, info)

        # Never resolve while a recipe that disagrees reads a server no holder reads.
        identity = set(info.fingerprints)
        another_server = any(
            c.instance != info.instance
            and identity
            and c.fingerprints
            and not set(c.fingerprints) & identity
            for c in info.conflicts
        )
        if another_server:
            assert is_conflicted(info), (steps, info)
        if not any(c.instance != info.instance for c in info.conflicts):
            assert not is_conflicted(info), (steps, info)

        # A holder is warned exactly when another holder reads a different server. Only
        # claims for an instance warn: recipes that agree on no instance build the URNs
        # they would without the registry.
        if (
            isinstance(step, _Run)
            and step.instance is not None
            and step.pipeline in info.claimedBy
        ):
            previous = (
                _servers_of(before)
                if before is not None and before.instance == info.instance
                else {}
            )
            others = [
                servers
                for pipeline, servers in previous.items()
                if pipeline != step.pipeline
                and before is not None
                and pipeline in before.claimedBy
            ]
            own = {_fingerprint(step.server)}
            expected = any(not own & servers for servers in others)
            assert bool(report.claims_shared_instance) == expected, (steps, info)
