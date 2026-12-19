"""Generated sequences of recipe runs, releases and manual claims on one connection
key, checked against what the claim must say after every step.

A recipe runs with an instance (or none), an env, and the server it read: one
fingerprint, two overlapping ones, or none when it could not read its server. A
release is a run that no longer presents the key. A manual claim is written by an
operator, with fingerprints stated by hand. After each step the stored claim must
list every recipe it has seen exactly once, with the instance and server that recipe
last reported, and it must never resolve while a recipe that disagrees reads a server
none of its holders read."""

from dataclasses import dataclass
from typing import Dict, FrozenSet, List, Optional, Set, Union

from hypothesis import HealthCheck, example, given, settings, strategies as st

from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
    claim_connections,
    claim_manually,
    is_conflicted,
    is_disputed,
)
from datahub.ingestion.connection_registry.namespace import (
    ConnectionKey,
    make_connection_key,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
)
from tests.unit.connection_registry.test_claims import _FakeGraph

# Deterministic, so a CI failure reproduces locally.
_SETTINGS = settings(
    max_examples=2000,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)

_MANUAL = DataPlatformConnectionClaimOriginClass.MANUAL


def _athena_key() -> ConnectionKey:
    key = make_connection_key("athena.us-east-1.amazonaws.com", platform="athena")
    assert key is not None
    return key


_KEY = _athena_key()

_PIPELINES = ["p1", "p2", "p3", "p4"]
_INSTANCES: List[Optional[str]] = ["marketing", "sales", "finance", None]
# What a run read: one server, two identities of one server, or nothing readable.
_SERVERS: Dict[str, FrozenSet[str]] = {
    "x": frozenset({"aws:account:x"}),
    "y": frozenset({"aws:account:y"}),
    "z": frozenset({"aws:account:z"}),
    "xz": frozenset({"aws:account:x", "aws:account:z"}),
    "unreadable": frozenset(),
}


@dataclass(frozen=True)
class _Run:
    pipeline: str
    instance: Optional[str]
    server: str
    env: str


@dataclass(frozen=True)
class _Release:
    pipeline: str


@dataclass(frozen=True)
class _Manual:
    instance: Optional[str]
    server: str


_Step = Union[_Run, _Release, _Manual]

_steps: st.SearchStrategy[List[_Step]] = st.lists(
    st.one_of(
        st.builds(
            _Run,
            pipeline=st.sampled_from(_PIPELINES),
            instance=st.sampled_from(_INSTANCES),
            server=st.sampled_from(sorted(_SERVERS)),
            env=st.sampled_from(["PROD", "DEV"]),
        ),
        st.builds(_Release, pipeline=st.sampled_from(_PIPELINES)),
        st.builds(
            _Manual,
            instance=st.sampled_from(_INSTANCES),
            server=st.sampled_from(sorted(_SERVERS)),
        ),
    ),
    min_size=1,
    max_size=12,
)


def _urn(instance: Optional[str]) -> Optional[str]:
    return make_dataplatform_instance_urn("athena", instance) if instance else None


def _stored(graph: _FakeGraph) -> Optional[DataPlatformConnectionInfoClass]:
    entry = graph.store.get(_KEY.urn)
    return entry[0] if entry else None


def _servers_of(info: DataPlatformConnectionInfoClass) -> Dict[str, Set[str]]:
    return {h.pipeline: set(h.fingerprints) for h in info.holders}


def _apply(graph: _FakeGraph, step: _Step) -> ConnectionClaimReport:
    report = ConnectionClaimReport()
    if isinstance(step, _Release):
        claim_connections(graph, [], report, pipeline_name=step.pipeline)
        return report
    claim = ConnectionClaim(
        key=_KEY,
        instance=step.instance,
        env=step.env if isinstance(step, _Run) else "PROD",
        fingerprints=tuple(sorted(_SERVERS[step.server])),
    )
    if isinstance(step, _Run):
        claim_connections(graph, [claim], report, pipeline_name=step.pipeline)
    else:
        claim_manually(graph, _KEY, _urn(step.instance), claim.env, claim.fingerprints)
    return report


@dataclass
class _Seen:
    """What one recipe last reported: the claim must say the same."""

    instance: Optional[str]
    servers: FrozenSet[str]
    env: str


@_SETTINGS
@given(steps=_steps)
# Sequences found in review, kept so they run whatever the generator draws.
@example(  # A recipe rejoins with an unreadable server: its last known one is kept.
    steps=[
        _Run("p1", "marketing", "x", "PROD"),
        _Run("p2", "sales", "y", "PROD"),
        _Run("p2", "marketing", "unreadable", "PROD"),
        _Run("p2", "sales", "unreadable", "PROD"),
    ]
)
@example(  # A connector confirms a manual claim: the stated fingerprints stay.
    steps=[_Manual("marketing", "x"), _Run("p1", "marketing", "y", "PROD")]
)
@example(  # The holder moves onto another server's instance: warned on that run.
    steps=[
        _Run("p1", "finance", "x", "PROD"),
        _Run("p2", "marketing", "y", "PROD"),
        _Run("p1", "marketing", "x", "PROD"),
    ]
)
@example(  # Two recipes on each of two servers: every one is warned.
    steps=[
        _Run("p1", "marketing", "x", "PROD"),
        _Run("p2", "marketing", "x", "PROD"),
        _Run("p3", "marketing", "y", "PROD"),
        _Run("p4", "marketing", "y", "PROD"),
        _Run("p1", "marketing", "x", "PROD"),
    ]
)
def test_a_claim_reflects_every_recipe_and_never_resolves_for_another_server(
    steps: List[_Step],
) -> None:
    graph = _FakeGraph()
    seen: Dict[str, _Seen] = {}
    stated: Optional[List[str]] = None

    for step in steps:
        before = _stored(graph)
        report = _apply(graph, step)
        info = _stored(graph)
        if info is None:
            # Nothing was claimed yet, and a release or a run with no instance creates
            # nothing.
            assert before is None, (steps, before)
            assert not isinstance(step, _Manual), steps
            assert isinstance(step, _Release) or step.instance is None, steps
            continue

        manual = info.origin == _MANUAL
        if isinstance(step, _Release):
            seen.pop(step.pipeline, None)
        elif isinstance(step, _Manual):
            # One manual claim never replaces another for a different instance.
            refused = (
                before is not None
                and before.origin == _MANUAL
                and before.instance != _urn(step.instance)
            )
            if not refused:
                stated = sorted(_SERVERS[step.server])
        elif manual and _urn(step.instance) != info.instance:
            # A manual claim outranks the recipe. One that held the claim is released;
            # one already listed as disagreeing keeps its entry until the claim is
            # handed back, since a manual claim resolves either way.
            if before is not None and step.pipeline in before.claimedBy:
                seen.pop(step.pipeline, None)
        elif manual and step.instance is not None and step.env != info.env:
            # Confirming a manual claim on another env would clear the env an operator
            # set: the write is skipped and reported, and the claim is unchanged. A run
            # with no instance only joins a claim that has none; env is not compared.
            pass
        else:
            last = seen.get(step.pipeline)
            servers = _SERVERS[step.server] or (last.servers if last else frozenset())
            seen[step.pipeline] = _Seen(_urn(step.instance), servers, step.env)

        claimed_by = list(info.claimedBy)
        conflicts = {c.pipeline: c for c in info.conflicts}
        holders = _servers_of(info)

        # Every recipe seen is listed exactly once, with what it last reported.
        assert len(claimed_by) == len(set(claimed_by)), (steps, info)
        assert len(conflicts) == len(info.conflicts), (steps, info)
        assert len(holders) == len(info.holders), (steps, info)
        assert not set(claimed_by) & set(conflicts), (steps, info)
        assert set(claimed_by) | set(conflicts) == set(seen), (steps, info)
        for pipeline, last in seen.items():
            if pipeline in claimed_by:
                assert last.instance == info.instance, (steps, pipeline, info)
                assert holders.get(pipeline, set()) == set(last.servers), (steps, info)
            else:
                assert conflicts[pipeline].instance == last.instance, (steps, info)
                assert set(conflicts[pipeline].fingerprints) == set(last.servers), (
                    steps,
                    info,
                )
        assert set(holders) <= set(claimed_by), (steps, info)

        # A connector claim's server is what its holders read; a manual claim keeps
        # what the operator stated.
        identity: Set[str] = set().union(*holders.values())
        if manual:
            assert list(info.fingerprints) == stated, (steps, info)
            assert not is_conflicted(info), (steps, info)
            continue
        assert set(info.fingerprints) == identity, (steps, info)

        # A connector claim keeps an env only while every holder reported it.
        if info.env is not None:
            assert all(seen[p].env == info.env for p in claimed_by), (steps, info)

        # Never resolve while a recipe that disagrees reads a server no holder reads.
        disagreeing = [c for c in info.conflicts if c.instance != info.instance]
        on_another_server = any(
            identity and c.fingerprints and not set(c.fingerprints) & identity
            for c in disagreeing
        )
        if on_another_server:
            assert is_conflicted(info), (steps, info)
        if not disagreeing:
            assert not is_conflicted(info), (steps, info)
        assert is_disputed(info) == bool(disagreeing), (steps, info)

        # And a dispute among recipes on the claim's own servers does not turn off a
        # claim that was resolving: a newcomer cannot take away a working instance.
        if (
            before is not None
            and before.origin != _MANUAL
            and before.instance == info.instance
            and info.state == DataPlatformConnectionClaimStateClass.ACTIVE
            and not is_conflicted(before)
            and not on_another_server
        ):
            assert not is_conflicted(info), (steps, before, info)

        # A holder is warned exactly when another holder reads a different server.
        if (
            isinstance(step, _Run)
            and step.instance is not None
            and step.pipeline in claimed_by
        ):
            own = holders.get(step.pipeline, set())
            expected = bool(own) and any(
                servers and not own & servers
                for pipeline, servers in holders.items()
                if pipeline != step.pipeline
            )
            assert bool(report.claims_shared_instance) == expected, (steps, info)


def test_a_dispute_on_one_of_the_claims_servers_keeps_it_resolving() -> None:
    graph = _FakeGraph()
    for step in [
        _Run("a", "marketing", "x", "PROD"),
        _Run("b", "marketing", "y", "PROD"),
        _Run("c", "sales", "y", "PROD"),
    ]:
        _apply(graph, step)

    info = _stored(graph)
    assert info is not None
    # C reads B's server: an ordinary dispute, and the established claim resolves.
    assert is_disputed(info) and not is_conflicted(info)

    _apply(graph, _Release("b"))

    info = _stored(graph)
    assert info is not None
    # Without B, C reads a server no holder reads: no recipe wins.
    assert is_conflicted(info)
