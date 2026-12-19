import dataclasses
import json
import pathlib
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple, Type

import requests
from requests import HTTPError

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.connection_registry.claims import (
    _NOTICES,
    _PRECEDENCE,
    ConnectionClaim,
    ConnectionClaimReport,
    Transition,
    _is_authorization_error,
    claim_connections,
    claim_manually,
    claimants,
    disagreeing,
    is_conflicted,
    is_disputed,
    plan_connector_claim,
    resolution,
    server_identity,
    settle_claim,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.graph.client import (
    ClaimedConnectionUrns,
    DataHubGraph,
    PlatformInstanceSnapshot,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
    DataPlatformConnectionParticipantClass,
    StatusClass,
)


class _FakeGraph:
    """Stores claims and enforces If-Version-Match the way GMS does."""

    def __init__(self) -> None:
        self.store: Dict[str, Tuple[DataPlatformConnectionInfoClass, int]] = {}
        self.writes: List[MetadataChangeProposalWrapper] = []
        self.conflict_once = False
        self.fail_writes = False
        self.write_failure_status = 503
        self.has_registry = True
        self.soft_deleted: Set[str] = set()
        self.registry_unreachable = False
        self.unreadable: Set[str] = set()
        # Claims the server leaves out of /claims for this token.
        self.hidden: Set[str] = set()

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]:
        if self.registry_unreachable:
            raise ConnectionError("connection refused")
        return {"entries": []} if self.has_registry else None

    def get_claims_listing(
        self, pipeline_name: str, platforms: Optional[Sequence[str]] = None
    ) -> Optional[ClaimedConnectionUrns]:
        if not self.has_registry:
            return None
        urns = [
            urn
            for urn, (aspect, _) in self.store.items()
            if (
                pipeline_name in claimants(aspect)
                or any(c.pipeline == pipeline_name for c in disagreeing(aspect))
            )
            and (
                platforms is None
                or aspect.platform.removeprefix("urn:li:dataPlatform:") in platforms
            )
        ]
        visible = [urn for urn in urns if urn not in self.hidden]
        return ClaimedConnectionUrns(urns=visible, complete=visible == urns)

    def get_aspect_with_version(
        self, entity_urn: str, aspect_type: Type[DataPlatformConnectionInfoClass]
    ) -> Tuple[Optional[DataPlatformConnectionInfoClass], str]:
        if entity_urn in self.unreadable:
            raise ConnectionError("read timed out")
        if entity_urn not in self.store:
            return None, "-1"
        aspect, version = self.store[entity_urn]
        return aspect, str(version)

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[StatusClass]
    ) -> Optional[StatusClass]:
        return StatusClass(removed=True) if entity_urn in self.soft_deleted else None

    def emit_mcp(
        self,
        mcp: MetadataChangeProposalWrapper,
        *,
        emit_mode: Optional[EmitMode] = None,
    ) -> None:
        assert mcp.entityUrn is not None and mcp.headers is not None
        if self.fail_writes:
            raise OperationalError(
                "write failed", {"status": self.write_failure_status}
            )
        if self.conflict_once:
            self.conflict_once = False
            raise OperationalError("conflict", {"status": 412})
        current = self.store.get(mcp.entityUrn)
        expected = mcp.headers["If-Version-Match"]
        actual = str(current[1]) if current else "-1"
        if expected != actual:
            raise OperationalError("conflict", {"status": 412})
        assert isinstance(mcp.aspect, DataPlatformConnectionInfoClass)
        self.store[mcp.entityUrn] = (mcp.aspect, (current[1] if current else 0) + 1)
        self.writes.append(mcp)

    def is_version_conflict(self, error: OperationalError) -> bool:
        return DataHubGraph.is_version_conflict(error)


def _claim(
    instance: Optional[str],
    fingerprints: Tuple[str, ...] = (),
    host: str = "acme-prod.snowflakecomputing.com",
    env: str = "PROD",
) -> ConnectionClaim:
    key = make_connection_key(host, platform="snowflake")
    assert key is not None
    return ConnectionClaim(
        key=key, instance=instance, env=env, fingerprints=fingerprints
    )


def _run(
    graph: _FakeGraph, claim: ConnectionClaim, pipeline: Optional[str] = "sf-prod"
) -> ConnectionClaimReport:
    report = ConnectionClaimReport()
    claim_connections(graph, [claim], report, pipeline_name=pipeline)
    return report


_OLD_HOST = "xy12345.snowflakecomputing.com"


def test_first_claim_is_written_with_the_key_hash_as_id() -> None:
    graph = _FakeGraph()
    claim = _claim("prod_a", ("snowflake:account:acme.prod",))

    report = _run(graph, claim)

    assert len(report.claims_written) == 1
    info, _ = graph.store[claim.key.urn]
    assert info.connectionNamespace == "snowflake://acme-prod"
    assert (
        info.instance
        == "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)"
    )
    assert claimants(info) == ["sf-prod"]
    assert info.origin == DataPlatformConnectionClaimOriginClass.CONNECTOR
    assert info.state == DataPlatformConnectionClaimStateClass.ACTIVE


def test_unchanged_claim_writes_nothing() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))

    report = _run(graph, _claim("prod_a"))

    assert report.claims_unchanged == 1
    assert len(graph.writes) == 1


def test_second_pipeline_joins_claimed_by() -> None:
    graph = _FakeGraph()
    claim = _claim("prod_a")
    _run(graph, claim, pipeline="sf-prod")

    _run(graph, claim, pipeline="sf-prod-usage")

    assert claimants(graph.store[claim.key.urn][0]) == ["sf-prod", "sf-prod-usage"]


def test_recipes_that_disagree_on_env_clear_it() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", env="PROD"), pipeline="sf-prod")

    report = _run(graph, _claim("prod_a", env="DEV"), pipeline="sf-dev")
    again = _run(graph, _claim("prod_a", env="PROD"), pipeline="sf-prod")

    # Whichever ran first must not decide the env consumers apply: neither does.
    assert graph.store[_claim("prod_a").key.urn][0].env is None
    assert len(report.claims_env_conflicts) == 1
    assert len(again.claims_env_conflicts) == 1
    assert again.claims_unchanged == 1
    assert len(graph.writes) == 2


def test_without_an_instance_nothing_is_claimed() -> None:
    graph = _FakeGraph()

    report = _run(graph, _claim(None))

    assert graph.writes == []
    assert list(report.addresses_without_instance) == ["snowflake://acme-prod"]


def test_recipe_that_drops_its_instance_withdraws_its_claim() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))

    report = _run(graph, _claim(None))

    stored = graph.store[_claim("prod_a").key.urn][0]
    # Consumers stop resolving the old instance, and another recipe may now claim it.
    assert stored.instance is None
    assert stored.state == DataPlatformConnectionClaimStateClass.RETIRED
    assert list(report.claims_retired) == ["snowflake://acme-prod"]
    assert _run(graph, _claim(None)).claims_retired == []
    taken = _run(graph, _claim("prod_b"), pipeline="other")
    assert list(taken.claims_rejected) == []
    moved = graph.store[_claim("prod_b").key.urn][0]
    assert moved.state == DataPlatformConnectionClaimStateClass.ACTIVE
    # The withdrawn recipe still ingests this server without an instance, so the takeover
    # keeps it as a conflict rather than resolving its tables to prod_b.
    assert claimants(moved) == ["other"]
    assert [(c.pipeline, c.instance) for c in disagreeing(moved)] == [("sf-prod", None)]
    assert is_conflicted(moved)


def test_recipe_without_an_instance_conflicts_with_a_shared_claim() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_a"), pipeline="sf-prod-usage")

    report = _run(graph, _claim(None), pipeline="sf-prod")

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_a)")
    assert claimants(stored) == ["sf-prod-usage"]
    assert [(c.pipeline, c.instance) for c in disagreeing(stored)] == [
        ("sf-prod", None)
    ]
    assert is_disputed(stored) and not is_conflicted(stored)
    assert len(report.claims_conflicted) == 1


def test_recipe_without_an_instance_conflicts_with_a_claim_it_never_held() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")

    report = _run(graph, _claim(None), pipeline="sf-adhoc")
    again = _run(graph, _claim(None), pipeline="sf-adhoc")

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert claimants(stored) == ["sf-prod"]
    # A one-off recipe cannot take away the instance consumers already resolve.
    assert is_disputed(stored) and not is_conflicted(stored)
    assert len(report.claims_conflicted) == 1
    assert len(again.claims_conflicted) == 1
    assert len(graph.writes) == 2


def test_only_claimant_can_change_the_env() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", env="PROD"))

    report = _run(graph, _claim("prod_a", env="DEV"))

    assert graph.store[_claim("prod_a").key.urn][0].env == "DEV"
    assert list(report.claims_env_conflicts) == []


def test_an_established_claim_keeps_resolving_when_another_recipe_disagrees() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))

    report = _run(graph, _claim("prod_b"), pipeline="other")
    first = _run(graph, _claim("prod_a"))

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_a)")
    assert claimants(stored) == ["sf-prod"]
    assert [c.pipeline for c in disagreeing(stored)] == ["other"]
    assert stored.established
    assert is_disputed(stored) and not is_conflicted(stored)
    assert list(report.claims_rejected) == []
    assert list(report.claims_written) == []
    # Both recipes are told, not only the one that ran second.
    assert len(report.claims_conflicted) == 1
    assert len(first.claims_conflicted) == 1
    assert first.claims_unchanged == 1


def test_recipe_can_move_its_own_claim_to_another_instance() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", ("snowflake:account:acme.prod",)))

    report = _run(graph, _claim("prod_b"))

    assert list(report.claims_rejected) == []
    info = graph.store[_claim("prod_b").key.urn][0]
    assert (
        info.instance
        == "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_b)"
    )
    assert claimants(info) == ["sf-prod"]


def test_connector_cannot_move_a_manual_claim_it_is_listed_on() -> None:
    graph = _FakeGraph()
    report = ConnectionClaimReport()
    _manual_claim(graph, _claim("prod_a"))
    # Confirming the manual claim lists the connector on it and keeps its origin.
    _run(graph, _claim("prod_a"))
    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.origin == DataPlatformConnectionClaimOriginClass.MANUAL
    assert claimants(stored) == ["sf-prod"]

    report = _run(graph, _claim("prod_b"))

    assert len(report.claims_rejected) == 1
    assert list(report.claims_failed) == []
    assert graph.store[_claim("prod_a").key.urn][0].instance == stored.instance


def test_claim_shared_with_another_pipeline_cannot_be_moved() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_a"), pipeline="sf-prod-usage")

    report = _run(graph, _claim("prod_b"), pipeline="sf-prod")

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_a)")
    # It no longer presents prod_a, so it stops holding the claim there.
    assert claimants(stored) == ["sf-prod-usage"]
    assert [c.pipeline for c in disagreeing(stored)] == ["sf-prod"]
    assert len(report.claims_conflicted) == 1


def test_recipes_sharing_a_claim_can_move_it_together() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_a"), pipeline="sf-prod-usage")

    _run(graph, _claim("prod_b"), pipeline="sf-prod")
    moved = _run(graph, _claim("prod_b"), pipeline="sf-prod-usage")
    joined = _run(graph, _claim("prod_b"), pipeline="sf-prod")

    assert list(moved.claims_rejected) == []
    assert list(joined.claims_rejected) == []
    stored = graph.store[_claim("prod_b").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_b)")
    assert claimants(stored) == ["sf-prod", "sf-prod-usage"]


def test_a_conflict_is_recorded_once() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")

    _run(graph, _claim("prod_b"), pipeline="other")
    report = _run(graph, _claim("prod_b"), pipeline="other")

    assert report.claims_unchanged == 1
    assert len(graph.writes) == 2
    assert claimants(graph.store[_claim("prod_a").key.urn][0]) == ["sf-prod"]


def test_conflict_heals_when_the_other_recipe_agrees() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_b"), pipeline="other")

    report = _run(graph, _claim("prod_a"), pipeline="other")

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert claimants(stored) == ["other", "sf-prod"]
    assert disagreeing(stored) == []
    assert list(report.claims_conflicted) == []


def test_conflict_heals_when_the_claimant_moves_to_the_other_instance() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_b"), pipeline="other")

    _run(graph, _claim("prod_b"), pipeline="sf-prod")

    stored = graph.store[_claim("prod_b").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_b)")
    assert claimants(stored) == ["other", "sf-prod"]
    assert disagreeing(stored) == []


def test_moving_claim_clears_an_env_a_joining_recipe_does_not_share() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", env="PROD"), pipeline="sf-prod")
    _run(graph, _claim("prod_b", env="DEV"), pipeline="other")

    _run(graph, _claim("prod_b", env="PROD"), pipeline="sf-prod")

    # "other" joins on DEV: publishing PROD would move its tables until it runs again.
    stored = graph.store[_claim("prod_b").key.urn][0]
    assert claimants(stored) == ["other", "sf-prod"]
    assert stored.env is None


def test_moving_claim_keeps_an_env_a_joining_recipe_shares() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", env="PROD"), pipeline="sf-prod")
    _run(graph, _claim("prod_b", env="PROD"), pipeline="other")

    _run(graph, _claim("prod_b", env="PROD"), pipeline="sf-prod")

    assert graph.store[_claim("prod_b").key.urn][0].env == "PROD"


def test_takeover_keeps_every_recipe_that_dropped_its_instance() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="first")
    _run(graph, _claim("prod_a"), pipeline="second")
    _run(graph, _claim(None), pipeline="first")
    _run(graph, _claim(None), pipeline="second")

    _run(graph, _claim("prod_b"), pipeline="third")
    claim_connections(graph, [], ConnectionClaimReport(), pipeline_name="second")

    # "first" still ingests the server without an instance, so the claim must not
    # resolve to prod_b once "second" leaves.
    stored = graph.store[_claim("prod_b").key.urn][0]
    assert [(c.pipeline, c.instance) for c in disagreeing(stored)] == [("first", None)]
    assert is_conflicted(stored)


def test_a_holder_moving_its_instance_keeps_a_disputed_claim_resolving() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim(None), pipeline="adhoc")

    _run(graph, _claim("prod_b"), pipeline="sf-prod")

    # Its own tables now live under prod_b; switching the server off would turn their
    # edges into ghosts because of a recipe that was already wrong under prod_a.
    stored = graph.store[_claim("prod_b").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_b)")
    assert is_disputed(stored) and not is_conflicted(stored)


def test_a_withdrawn_holder_claiming_a_new_instance_starts_over() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_b"), pipeline="other")
    _run(graph, _claim(None), pipeline="sf-prod")  # withdraws: retired, no instance

    _run(graph, _claim("prod_c"), pipeline="sf-prod")

    # prod_c never resolved while "other" disagreed, so it is not the incumbent.
    stored = graph.store[_claim("prod_c").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_c)")
    assert is_conflicted(stored)


def test_a_recipe_without_an_instance_does_not_inherit_a_withdrawn_claim() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim(None), pipeline="adhoc")  # listed as using no instance
    _run(graph, _claim("prod_b"), pipeline="other")
    _run(graph, _claim(None), pipeline="sf-prod")  # withdraws; adhoc joins the claim

    _run(graph, _claim("prod_x"), pipeline="adhoc")

    # adhoc was a newcomer that disagreed; joining the withdrawn claim must not make
    # it the holder of an established claim.
    stored = graph.store[_claim("prod_x").key.urn][0]
    assert not stored.established


def test_a_different_server_behind_the_same_address_switches_the_claim_off() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", ("snowflake:account:one",)), pipeline="first")

    _run(graph, _claim("prod_b", ("snowflake:account:two",)), pipeline="second")

    # Its fingerprint proves another server: prod_a would be wrong for its tables.
    stored = graph.store[_claim("prod_a").key.urn][0]
    assert is_conflicted(stored)


def test_two_servers_that_end_up_on_one_instance_are_warned_about() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", ("snowflake:account:one",)), pipeline="first")
    _run(graph, _claim("prod_b", ("snowflake:account:two",)), pipeline="second")
    # The holder moves to the other recipe's instance: the names now agree.
    _run(graph, _claim("prod_b", ("snowflake:account:one",)), pipeline="first")

    report = _run(
        graph, _claim("prod_b", ("snowflake:account:two",)), pipeline="second"
    )

    # Both servers' tables already share prod_b, so it still resolves; the run says why
    # that is wrong.
    stored = graph.store[_claim("prod_b").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_b)")
    assert list(report.claims_shared_instance) == [
        f"{_claim('prod_b').key.namespace}: {stored.instance}"
    ]

    # A third recipe on the first server shares the instance with the second server's
    # tables too.
    third = _run(graph, _claim("prod_b", ("snowflake:account:one",)), pipeline="third")
    assert len(third.claims_shared_instance) == 1

    one_server = _FakeGraph()
    _run(one_server, _claim("prod_b", ("snowflake:account:one",)), pipeline="first")
    peer = _run(
        one_server, _claim("prod_b", ("snowflake:account:one",)), pipeline="second"
    )
    assert list(peer.claims_shared_instance) == []


def _converged_on_two_servers() -> _FakeGraph:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", ("snowflake:account:one",)), pipeline="first")
    _run(graph, _claim("prod_b", ("snowflake:account:two",)), pipeline="second")
    _run(graph, _claim("prod_b", ("snowflake:account:one",)), pipeline="first")
    _run(graph, _claim("prod_b", ("snowflake:account:two",)), pipeline="second")
    return graph


def test_the_joining_server_is_warned_on_every_run() -> None:
    graph = _converged_on_two_servers()

    report = _run(
        graph, _claim("prod_b", ("snowflake:account:two",)), pipeline="second"
    )

    assert len(report.claims_shared_instance) == 1
    stored = graph.store[_claim("prod_b").key.urn][0]
    assert {
        p.pipeline: list(p.fingerprints)
        for p in stored.participants
        if p.instance == stored.instance
    } == {
        "first": ["snowflake:account:one"],
        "second": ["snowflake:account:two"],
    }
    assert not is_disputed(stored)


def test_a_server_that_split_off_after_joining_turns_the_claim_off() -> None:
    graph = _converged_on_two_servers()

    _run(graph, _claim("prod_c", ("snowflake:account:two",)), pipeline="second")

    stored = graph.store[_claim("prod_b").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_b)")
    assert is_conflicted(stored)


def test_a_server_that_dropped_its_instance_after_joining_turns_the_claim_off() -> None:
    graph = _converged_on_two_servers()

    _run(graph, _claim(None, ("snowflake:account:two",)), pipeline="second")

    assert is_conflicted(graph.store[_claim("prod_b").key.urn][0])


def test_the_remaining_holder_is_compared_when_the_other_one_leaves() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("marketing", ("aws:account:x",)), pipeline="first")
    _run(graph, _claim("marketing", ("aws:account:x",)), pipeline="second")
    # The second recipe is pointed at another account but keeps the instance.
    _run(graph, _claim("marketing", ("aws:account:y",)), pipeline="second")

    _run(graph, _claim("sales", ("aws:account:x",)), pipeline="first")

    # Only the second recipe holds marketing now, and it reads account y: the first
    # recipe's account x is another server, so no recipe wins.
    stored = graph.store[_claim("marketing").key.urn][0]
    assert list(claimants(stored)) == ["second"]
    assert server_identity(stored) == ["aws:account:y"]
    assert is_conflicted(stored)


def test_a_released_holder_takes_its_server_identity_with_it() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("marketing", ("aws:account:x",)), pipeline="first")
    _run(graph, _claim("marketing", ("aws:account:y",)), pipeline="second")
    claim_connections(graph, [], ConnectionClaimReport(), pipeline_name="first")

    _run(graph, _claim("sales", ("aws:account:y",)), pipeline="third")

    # Both live recipes read account y: an ordinary dispute, and the established claim
    # keeps resolving.
    stored = graph.store[_claim("marketing").key.urn][0]
    assert server_identity(stored) == ["aws:account:y"]
    assert is_disputed(stored) and not is_conflicted(stored)


def test_recipes_on_two_servers_that_agree_resolve_after_a_mismatch() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("marketing", ("aws:account:x",)), pipeline="first")
    _run(graph, _claim("sales", ("aws:account:y",)), pipeline="second")
    assert is_conflicted(graph.store[_claim("marketing").key.urn][0])

    _run(graph, _claim("sales", ("aws:account:x",)), pipeline="first")

    stored = graph.store[_claim("sales").key.urn][0]
    assert sorted(claimants(stored)) == ["first", "second"]
    assert server_identity(stored) == ["aws:account:x", "aws:account:y"]
    assert not is_conflicted(stored)


def test_two_recipes_on_each_of_two_servers_are_all_warned() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("marketing", ("aws:account:x",)), pipeline="a1")
    _run(graph, _claim("marketing", ("aws:account:x",)), pipeline="a2")
    _run(graph, _claim("marketing", ("aws:account:y",)), pipeline="b1")
    _run(graph, _claim("marketing", ("aws:account:y",)), pipeline="b2")

    warned = [
        pipeline
        for pipeline, server in [("a1", "x"), ("a2", "x"), ("b1", "y"), ("b2", "y")]
        if _run(
            graph, _claim("marketing", (f"aws:account:{server}",)), pipeline=pipeline
        ).claims_shared_instance
    ]

    assert warned == ["a1", "a2", "b1", "b2"]


def test_the_only_holder_pointing_at_a_new_server_is_not_warned() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", ("snowflake:account:one",)), pipeline="first")

    report = _run(graph, _claim("prod_a", ("snowflake:account:two",)), pipeline="first")

    assert list(report.claims_shared_instance) == []
    stored = graph.store[_claim("prod_a").key.urn][0]
    assert server_identity(stored) == ["snowflake:account:two"]
    assert not is_disputed(stored)


def test_the_same_server_under_another_instance_keeps_the_claim() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", ("snowflake:account:one",)), pipeline="first")

    _run(graph, _claim("prod_b", ("snowflake:account:one",)), pipeline="second")

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert is_disputed(stored) and not is_conflicted(stored)


def test_a_claim_that_healed_is_established_against_later_newcomers() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="first")
    _run(graph, _claim(None), pipeline="adhoc")
    _run(graph, _claim("prod_c"), pipeline="third")
    claim_connections(graph, [], ConnectionClaimReport(), pipeline_name="first")
    _run(graph, _claim("prod_c"), pipeline="third")
    assert is_conflicted(graph.store[_claim("prod_c").key.urn][0])

    claim_connections(graph, [], ConnectionClaimReport(), pipeline_name="adhoc")
    _run(graph, _claim("prod_d"), pipeline="newcomer")

    stored = graph.store[_claim("prod_c").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_c)")
    assert is_disputed(stored) and not is_conflicted(stored)


def test_conflict_heals_when_the_other_recipe_stops_ingesting_the_server() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_b"), pipeline="other")

    report = ConnectionClaimReport()
    claim_connections(graph, [], report, pipeline_name="other")

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert disagreeing(stored) == []
    assert stored.state == DataPlatformConnectionClaimStateClass.ACTIVE
    assert not is_conflicted(stored)
    assert list(report.claims_released) == ["snowflake://acme-prod"]


def test_conflict_stays_when_the_claimant_stops_until_the_other_takes_over() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_b"), pipeline="other")

    claim_connections(graph, [], ConnectionClaimReport(), pipeline_name="sf-prod")
    retired = graph.store[_claim("prod_a").key.urn][0]
    taken = _run(graph, _claim("prod_b"), pipeline="other")

    # Retired, but other still disagrees: it must not resolve to prod_a meanwhile.
    assert retired.state == DataPlatformConnectionClaimStateClass.RETIRED
    assert is_conflicted(retired)
    stored = graph.store[_claim("prod_b").key.urn][0]
    assert stored.instance is not None and stored.instance.endswith(",prod_b)")
    assert (claimants(stored), disagreeing(stored)) == (["other"], [])
    assert len(taken.claims_written) == 1


def test_recipe_that_drops_its_instance_on_a_claim_it_conflicts_with_agrees() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_b"), pipeline="other")
    _run(graph, _claim(None), pipeline="sf-prod")

    report = _run(graph, _claim(None), pipeline="other")

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.instance is None
    assert disagreeing(stored) == []
    assert list(report.claims_retired) == []
    assert list(report.claims_conflicted) == []


def test_a_manual_claim_resolves_despite_disagreeing_recipes() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"), pipeline="sf-prod")
    _run(graph, _claim("prod_b"), pipeline="other")

    _manual_claim(graph, _claim("prod_a"))

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.origin == DataPlatformConnectionClaimOriginClass.MANUAL
    assert not is_conflicted(stored)


def test_version_conflict_is_retried() -> None:
    graph = _FakeGraph()
    graph.conflict_once = True

    report = _run(graph, _claim("prod_a"))

    assert len(report.claims_written) == 1
    assert graph.store[_claim("prod_a").key.urn][0].instance is not None


def test_a_retried_write_reports_what_it_found_once() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", env="PROD"), pipeline="sf-prod")
    graph.conflict_once = True

    report = _run(graph, _claim("prod_a", env="DEV"), pipeline="sf-dev")

    assert len(report.claims_env_conflicts) == 1


def test_without_graph_nothing_is_claimed() -> None:
    report = ConnectionClaimReport()

    claim_connections(None, [_claim("prod_a")], report, pipeline_name="p")

    assert report.claims_skipped is not None


def test_claim_the_pipeline_no_longer_presents_is_retired() -> None:
    graph = _FakeGraph()
    old = _claim("prod_a", host=_OLD_HOST)
    _run(graph, old)

    report = _run(graph, _claim("prod_a"))

    info = graph.store[old.key.urn][0]
    assert info.state == DataPlatformConnectionClaimStateClass.RETIRED
    assert claimants(info) == []
    assert info.instance is not None
    assert list(report.claims_retired) == ["snowflake://xy12345"]


def test_a_claim_that_cannot_be_read_does_not_stop_retiring_the_rest() -> None:
    graph = _FakeGraph()
    unreadable = _claim("prod_a", host=_OLD_HOST)
    stale = _claim("prod_b", host="other-acct.snowflakecomputing.com")
    claim_connections(
        graph, [unreadable, stale], ConnectionClaimReport(), pipeline_name="sf-prod"
    )
    graph.unreadable.add(unreadable.key.urn)

    report = _run(graph, _claim("prod_a"))

    assert graph.store[stale.key.urn][0].state == (
        DataPlatformConnectionClaimStateClass.RETIRED
    )
    assert graph.store[unreadable.key.urn][0].state == (
        DataPlatformConnectionClaimStateClass.ACTIVE
    )
    assert [f.split(":")[0] for f in report.claims_failed] == ["retiring urn"]


def test_a_claim_hidden_from_the_token_is_kept_and_reported() -> None:
    graph = _FakeGraph()
    hidden = _claim("prod_a", host=_OLD_HOST)
    stale = _claim("prod_b", host="other-acct.snowflakecomputing.com")
    claim_connections(
        graph, [hidden, stale], ConnectionClaimReport(), pipeline_name="sf-prod"
    )
    graph.hidden.add(hidden.key.urn)

    report = _run(graph, _claim("prod_a"))

    assert graph.store[stale.key.urn][0].state == (
        DataPlatformConnectionClaimStateClass.RETIRED
    )
    assert graph.store[hidden.key.urn][0].state == (
        DataPlatformConnectionClaimStateClass.ACTIVE
    )
    assert report.claims_not_readable is not None


def test_claim_another_pipeline_still_presents_stays_active() -> None:
    graph = _FakeGraph()
    old = _claim("prod_a", host=_OLD_HOST)
    _run(graph, old, pipeline="sf-prod")
    _run(graph, old, pipeline="sf-prod-usage")

    report = _run(graph, _claim("prod_a"), pipeline="sf-prod")

    info = graph.store[old.key.urn][0]
    assert info.state == DataPlatformConnectionClaimStateClass.ACTIVE
    assert claimants(info) == ["sf-prod-usage"]
    assert list(report.claims_retired) == []


def test_retired_alias_is_taken_over_by_an_active_claim() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))
    _run(graph, _claim("prod_a", host=_OLD_HOST))

    report = _run(graph, _claim("prod_b"), pipeline="other")

    info = graph.store[_claim("prod_b").key.urn][0]
    assert len(report.claims_written) == 1
    assert info.state == DataPlatformConnectionClaimStateClass.ACTIVE
    assert claimants(info) == ["other"]
    assert info.instance is not None and info.instance.endswith(",prod_b)")


def test_retired_claim_of_higher_precedence_is_not_taken_over() -> None:
    graph = _FakeGraph()
    _manual_claim(graph, _claim("prod_a"))
    stored = graph.store[_claim("prod_a").key.urn][0]
    stored.state = DataPlatformConnectionClaimStateClass.RETIRED

    report = _run(graph, _claim("prod_b"), pipeline="other")

    assert len(report.claims_rejected) == 1
    assert graph.store[_claim("prod_a").key.urn][0].instance == stored.instance


def _manual_claim(graph: _FakeGraph, claim: ConnectionClaim) -> None:
    claim_manually(
        graph,
        claim.key,
        make_dataplatform_instance_urn(claim.key.platform, claim.instance)
        if claim.instance
        else None,
        claim.env,
        claim.fingerprints,
    )


def test_connector_with_another_env_does_not_reactivate_a_retired_manual_claim() -> (
    None
):
    graph = _FakeGraph()
    _manual_claim(graph, _claim("prod_a", env="PROD"))
    stored = graph.store[_claim("prod_a").key.urn][0]
    stored.state = DataPlatformConnectionClaimStateClass.RETIRED
    writes = len(graph.writes)

    report = _run(graph, _claim("prod_a", env="DEV"))

    assert len(graph.writes) == writes
    kept = graph.store[_claim("prod_a").key.urn][0]
    assert (kept.env, kept.state, claimants(kept)) == (
        "PROD",
        DataPlatformConnectionClaimStateClass.RETIRED,
        [],
    )
    assert len(report.claims_outranked) == 1


def test_connector_with_another_env_keeps_an_active_manual_claims_env() -> None:
    graph = _FakeGraph()
    _manual_claim(graph, _claim("prod_a", env="PROD"))

    report = _run(graph, _claim("prod_a", env="DEV"))

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.env == "PROD"
    assert stored.state == DataPlatformConnectionClaimStateClass.ACTIVE
    assert len(report.claims_outranked) == 1
    assert list(report.claims_env_conflicts) == []


def test_an_outranked_recipe_from_another_server_is_warned() -> None:
    graph = _FakeGraph()
    _manual_claim(graph, _claim("prod_a", env="PROD"))
    _run(graph, _claim("prod_a", ("server:x",), env="PROD"), pipeline="a")
    _run(graph, _claim("prod_a", ("server:x",), env="DEV"), pipeline="a")
    writes = len(graph.writes)

    report = _run(graph, _claim("prod_a", ("server:y",), env="DEV"), pipeline="b")

    assert len(report.claims_outranked) == 1
    assert len(report.claims_shared_instance) == 1
    assert len(graph.writes) == writes
    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.env == "PROD"
    assert "b" not in claimants(stored)


def test_a_manual_claim_keeps_its_env_when_it_promotes_a_conflict() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_b", ("server:x",), env="PROD"), pipeline="a")
    _run(graph, _claim("prod_a", ("server:x",), env="DEV"), pipeline="b")

    _manual_claim(graph, _claim("prod_a", env="PROD"))

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.origin == DataPlatformConnectionClaimOriginClass.MANUAL
    assert "b" in claimants(stored)
    assert stored.env == "PROD"


def test_a_manual_claim_without_env_is_not_reported_as_an_env_conflict() -> None:
    graph = _FakeGraph()
    _manual_claim(graph, _claim("prod_a"))
    graph.store[_claim("prod_a").key.urn][0].env = None

    report = _run(graph, _claim("prod_a", env="PROD"))

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.env is None
    assert claimants(stored) == ["sf-prod"]
    assert len(report.claims_outranked) == 1
    assert list(report.claims_env_conflicts) == []


def test_manual_claim_stays_active_when_its_connector_moves_on() -> None:
    graph = _FakeGraph()
    old = _claim("prod_a", host=_OLD_HOST)
    _manual_claim(graph, old)
    _run(graph, old)

    report = _run(graph, _claim("prod_a"))

    info = graph.store[old.key.urn][0]
    assert info.state == DataPlatformConnectionClaimStateClass.ACTIVE
    assert claimants(info) == []
    assert list(report.claims_released) == ["snowflake://xy12345"]
    assert list(report.claims_retired) == []
    # Still active, so another connector cannot take it over.
    taken = _run(graph, _claim("prod_b", host=_OLD_HOST), pipeline="other")
    assert len(taken.claims_rejected) == 1
    assert graph.store[old.key.urn][0].instance == info.instance


def test_soft_deleted_claim_is_reported_and_not_claimed_again() -> None:
    graph = _FakeGraph()
    claim = _claim("prod_a")
    _run(graph, claim)
    graph.soft_deleted.add(claim.key.urn)

    report = _run(graph, claim)

    assert list(report.claims_deleted) == ["snowflake://acme-prod"]
    assert report.claims_unchanged == 0
    assert len(graph.writes) == 1


def test_nothing_is_retired_when_a_claim_could_not_be_written() -> None:
    graph = _FakeGraph()
    old = _claim("prod_a", host=_OLD_HOST)
    _run(graph, old)
    graph.fail_writes = True

    report = _run(graph, _claim("prod_a"))

    assert len(report.claims_failed) == 1
    assert graph.store[old.key.urn][0].state == (
        DataPlatformConnectionClaimStateClass.ACTIVE
    )


def test_only_a_refused_write_is_reported_as_unauthorized() -> None:
    graph = _FakeGraph()
    graph.fail_writes = True

    unavailable = _run(graph, _claim("prod_a"))
    graph.write_failure_status = 403
    refused = _run(graph, _claim("prod_a"))

    assert len(unavailable.claims_failed) == 1
    assert list(unavailable.claims_unauthorized) == []
    assert len(refused.claims_unauthorized) == 1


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


def test_connector_without_a_pipeline_name_claims_nothing() -> None:
    graph = _FakeGraph()
    old = _claim("prod_a", host=_OLD_HOST)
    _run(graph, old)

    report = _run(graph, _claim("prod_a"), pipeline=None)

    # A claim no pipeline is listed on could never be moved or retired.
    assert report.claims_skipped is not None
    assert len(graph.writes) == 1
    assert claimants(graph.store[old.key.urn][0]) == ["sf-prod"]


def test_run_that_presents_nothing_retires_its_claims() -> None:
    graph = _FakeGraph()
    old = _claim("prod_a", host=_OLD_HOST)
    _run(graph, old)

    report = ConnectionClaimReport()
    claim_connections(graph, [], report, pipeline_name="sf-prod")

    assert graph.store[old.key.urn][0].state == (
        DataPlatformConnectionClaimStateClass.RETIRED
    )
    assert list(report.claims_retired) == ["snowflake://xy12345"]


def test_nothing_is_retired_when_the_claim_set_is_incomplete() -> None:
    graph = _FakeGraph()
    old = _claim("prod_a", host=_OLD_HOST)
    _run(graph, old)

    report = ConnectionClaimReport(claims_incomplete="could not read the aliases")
    claim_connections(graph, [_claim("prod_a")], report, pipeline_name="sf-prod")

    assert graph.store[old.key.urn][0].state == (
        DataPlatformConnectionClaimStateClass.ACTIVE
    )


def test_unreachable_registry_is_a_failure() -> None:
    graph = _FakeGraph()
    graph.registry_unreachable = True

    report = _run(graph, _claim("prod_a"))

    assert len(report.claims_failed) == 1
    assert graph.writes == []


def test_server_without_registry_is_not_claimed_against() -> None:
    graph = _FakeGraph()
    graph.has_registry = False

    report = _run(graph, _claim("prod_a"))

    assert report.claims_skipped is not None
    assert graph.writes == []
    assert list(report.claims_failed) == []


def test_precedence_matches_the_vectors_shared_with_the_server() -> None:
    vectors = json.loads(
        (pathlib.Path(__file__).parent / "namespace_test_vectors.json").read_text()
    )

    assert {str(origin): rank for origin, rank in _PRECEDENCE.items()} == vectors[
        "claimPrecedence"
    ]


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


def test_custom_env_is_claimed_as_written() -> None:
    graph = _FakeGraph()

    _run(graph, _claim("prod_a", env="QA_EU"))

    assert graph.store[_claim("prod_a").key.urn][0].env == "QA_EU"


def _plan(
    graph: _FakeGraph, claim: ConnectionClaim, pipeline: str = "sf-prod"
) -> Transition:
    existing, _ = graph.get_aspect_with_version(
        claim.key.urn, DataPlatformConnectionInfoClass
    )
    return plan_connector_claim(claim, existing, pipeline).transition


def test_each_run_is_decided_as_one_transition() -> None:
    graph = _FakeGraph()
    assert _plan(graph, _claim("prod_a")) == Transition.CREATE
    assert _plan(graph, _claim(None)) == Transition.NOTHING
    _run(graph, _claim("prod_a"))
    assert _plan(graph, _claim("prod_a")) == Transition.JOIN
    assert _plan(graph, _claim("prod_b")) == Transition.MOVE
    assert _plan(graph, _claim("prod_b"), pipeline="other") == Transition.CONFLICT
    assert _plan(graph, _claim(None), pipeline="other") == Transition.CONFLICT
    assert _plan(graph, _claim(None)) == Transition.WITHDRAW
    _run(graph, _claim(None))
    assert _plan(graph, _claim(None), pipeline="other") == Transition.AGREE

    pinned = _FakeGraph()
    _manual_claim(pinned, _claim("prod_a", env="DEV"))
    assert _plan(pinned, _claim("prod_b")) == Transition.REJECTED
    assert _plan(pinned, _claim("prod_a")) == Transition.OUTRANKED
    assert _plan(pinned, _claim(None)) == Transition.DROP_OUT


def test_releasing_a_withdrawn_claim_does_not_retire_it_again() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))
    _run(graph, _claim(None))
    _run(graph, _claim(None), pipeline="other")

    report = ConnectionClaimReport()
    claim_connections(graph, [], report, pipeline_name="other")

    assert list(report.claims_released) == ["snowflake://acme-prod"]
    assert list(report.claims_retired) == []


def test_a_manual_claim_keeps_an_established_claim_established() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))
    _run(graph, _claim("prod_b"), pipeline="other")
    _manual_claim(graph, _claim("prod_a"))

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert stored.origin == DataPlatformConnectionClaimOriginClass.MANUAL
    assert stored.established
    assert [c.pipeline for c in disagreeing(stored)] == ["other"]


def test_a_manual_claim_lists_the_recipes_it_moves_off_with_their_env() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a", env="DEV"))
    _manual_claim(graph, _claim("prod_b"))

    stored = graph.store[_claim("prod_a").key.urn][0]
    assert claimants(stored) == []
    assert [(c.pipeline, c.env) for c in disagreeing(stored)] == [("sf-prod", "DEV")]


def test_established_rule_matches_the_vectors_shared_with_the_server() -> None:
    vectors = json.loads(
        (pathlib.Path(__file__).parent / "namespace_test_vectors.json").read_text()
    )

    def instance_urn(instance: Optional[str]) -> Optional[str]:
        return (
            make_dataplatform_instance_urn("postgres", instance) if instance else None
        )

    def info(
        case: Dict[str, Any], established: bool = False
    ) -> DataPlatformConnectionInfoClass:
        return DataPlatformConnectionInfoClass(
            platform=make_data_platform_urn("postgres"),
            connectionNamespace="postgres://pg.internal:5432",
            instance=instance_urn(case["instance"]),
            origin=DataPlatformConnectionClaimOriginClass.CONNECTOR,
            state=case.get("state", DataPlatformConnectionClaimStateClass.ACTIVE),
            established=case.get("established", established),
            participants=[
                DataPlatformConnectionParticipantClass(
                    pipeline=p["pipeline"],
                    instance=instance_urn(p["instance"]),
                    fingerprints=p["fingerprints"],
                )
                for p in case["participants"]
            ],
        )

    for case in vectors["establishedRule"]:
        previous = info(case["previous"]) if case["previous"] else None
        settled = settle_claim(info(case["proposed"]), previous)
        assert settled.established == case["established"], case["name"]


def test_every_notice_names_a_report_field() -> None:
    fields = {f.name for f in dataclasses.fields(ConnectionClaimReport)}

    assert {notice.field for notice in _NOTICES} <= fields
