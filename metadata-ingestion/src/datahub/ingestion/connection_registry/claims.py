"""Write connection claims: "this connection belongs to this platform instance".

Only the connector that ingests a platform claims, or someone by hand. A claim is always a
synchronous, version-checked write through the connector's own DataHub client, never
through the recipe's sink: the connector has to know whether it won before consumers
rely on it, and a Kafka or file sink would hide a rejection.
"""

import ipaddress
import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import (
    Callable,
    Dict,
    List,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
    Type,
    Union,
)
from urllib.parse import urlsplit

from requests import HTTPError
from typing_extensions import LiteralString

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.report import Report
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
)
from datahub.ingestion.connection_registry.resolver import uses
from datahub.ingestion.graph.client import (
    ClaimedConnectionUrns,
    PlatformInstanceSnapshot,
)
from datahub.ingestion.source_report.ingestion_stage import (
    PLATFORM_INSTANCE_CLAIMS,
    IngestionHighStage,
    IngestionStageContext,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
    DataPlatformConnectionParticipantClass,
    StatusClass,
)
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)

ClaimOrigin = Union[str, DataPlatformConnectionClaimOriginClass]

_MAX_ATTEMPTS = 3
_AUTHORIZATION_STATUSES = (401, 403)

# Mirrors DataPlatformConnectionClaimValidator.precedence on the server. Both are checked
# against the claimPrecedence block of namespace_test_vectors.json, so they cannot drift.
_PRECEDENCE: Dict[ClaimOrigin, int] = {
    DataPlatformConnectionClaimOriginClass.MANUAL: 3,
    DataPlatformConnectionClaimOriginClass.CONNECTOR: 2,
}


class ClaimsGraph(Protocol):
    """The part of ``DataHubGraph`` that claiming uses."""

    def get_aspect_with_version(
        self, entity_urn: str, aspect_type: Type[DataPlatformConnectionInfoClass]
    ) -> Tuple[Optional[DataPlatformConnectionInfoClass], str]: ...

    def emit_mcp(
        self,
        mcp: MetadataChangeProposalWrapper,
        *,
        emit_mode: Optional[EmitMode] = None,
    ) -> object: ...

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[StatusClass]
    ) -> Optional[StatusClass]: ...

    def is_version_conflict(self, error: OperationalError) -> bool: ...

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]: ...

    def get_claims_listing(
        self, pipeline_name: str, platforms: Optional[Sequence[str]] = None
    ) -> Optional[ClaimedConnectionUrns]: ...


@dataclass(frozen=True)
class ConnectionClaim:
    key: ConnectionKey
    # None claims the connection with no instance: consumers emit instance-less URNs.
    instance: Optional[str]
    env: Optional[str]
    fingerprints: Sequence[str] = ()


@dataclass
class ConnectionClaimReport(Report):
    claims_written: LossyList[str] = field(default_factory=LossyList)
    claims_unchanged: int = 0
    # Claims a manual (higher-precedence) claim for another instance kept from changing.
    claims_rejected: LossyList[str] = field(default_factory=LossyList)
    # Connections that recipes reach with different platform instances (no instance
    # counts as one). Each entry says whether the claim still resolves: an established
    # claim keeps its instance, one that never resolved stays off until they agree.
    claims_conflicted: LossyList[str] = field(default_factory=LossyList)
    # Claims for the right instance whose recipes disagree on env. The claim's env is
    # cleared, so consumers keep their own env instead of whichever recipe ran first.
    claims_env_conflicts: LossyList[str] = field(default_factory=LossyList)
    # Claims this recipe joined for the same instance although its server fingerprints
    # share none of the claim's: two servers behind one address use one platform
    # instance, so their tables already collide under it.
    claims_shared_instance: LossyList[str] = field(default_factory=LossyList)
    # Addresses this recipe reaches without a platform_instance. A connector never holds
    # a claim with no instance. A claim this pipeline alone held is withdrawn (retired, no
    # instance); on a claim other recipes make, the recipe is listed as a conflict.
    addresses_without_instance: LossyList[str] = field(default_factory=LossyList)
    # Connections an operator soft-deleted. They no longer resolve, and the connector
    # does not claim them again: undoing an operator's removal is the operator's call.
    claims_deleted: LossyList[str] = field(default_factory=LossyList)
    # Claims a higher-precedence origin (usually a person) made for this instance with
    # another env, or retired. This run leaves them as they are: a connector must not
    # undo a decision made by hand.
    claims_outranked: LossyList[str] = field(default_factory=LossyList)
    claims_failed: LossyList[str] = field(default_factory=LossyList)
    # The subset of claims_failed that DataHub refused with 401 or 403.
    claims_unauthorized: LossyList[str] = field(default_factory=LossyList)
    # Why nothing was claimed when that is expected: no DataHub connection, a dry run,
    # a recipe without a pipeline name, a server without the registry.
    claims_skipped: Optional[str] = None
    # Why the claim set may be missing addresses it would normally hold. Nothing is
    # retired on such a run, so a transient read failure cannot retire an alias.
    claims_incomplete: Optional[str] = None
    # Set when the ingestion token may not read every claim (its READ names particular
    # connections or excludes some), so claims of this pipeline it cannot read would be
    # neither released nor retired.
    claims_not_readable: Optional[str] = None
    # Addresses that were not claimed: local ones (localhost, loopback IPs), because
    # every local setup uses them, and ones that are not a host and port to key a claim
    # on. The source's other addresses are still claimed.
    addresses_not_claimed: LossyList[str] = field(default_factory=LossyList)
    # Why the server's own identity could not be read. The claim is still made, without
    # the fingerprint that would let a renamed server be recognized later.
    fingerprint_unavailable: Optional[str] = None
    # Claims this pipeline no longer presents: released while another pipeline still
    # presents them or they were made by hand, retired otherwise.
    claims_released: LossyList[str] = field(default_factory=LossyList)
    claims_retired: LossyList[str] = field(default_factory=LossyList)


@dataclass
class ConnectionClaimsReportMixin:
    """For the report of a source that claims its connections."""

    platform_instance_claims: ConnectionClaimReport = field(
        default_factory=ConnectionClaimReport
    )


class _ClaimingSourceReport(Protocol):
    platform_instance_claims: ConnectionClaimReport

    def warning(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
    ) -> None: ...

    def info(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
    ) -> None: ...

    def new_stage(
        self, stage: str, high_stage: IngestionHighStage = ...
    ) -> IngestionStageContext: ...


def _is_authorization_error(error: Exception) -> bool:
    # The status can sit on a wrapped error: a refusal without a JSON body (from a proxy,
    # say) reaches us as a decode error raised while handling the HTTPError.
    seen: Set[int] = set()
    current: Optional[BaseException] = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        status: object = None
        if isinstance(current, OperationalError):
            status = current.info.get("status")
        elif isinstance(current, HTTPError) and current.response is not None:
            status = current.response.status_code
        if status in _AUTHORIZATION_STATUSES:
            return True
        current = current.__cause__ or current.__context__
    return False


def _record_failure(
    report: ConnectionClaimReport, entry: str, error: Exception
) -> None:
    report.claims_failed.append(entry)
    if _is_authorization_error(error):
        report.claims_unauthorized.append(entry)


def _precedence(origin: ClaimOrigin) -> int:
    return _PRECEDENCE.get(origin, 0)


def claimants(info: DataPlatformConnectionInfoClass) -> List[str]:
    """The pipelines that hold the claim: the participants on its instance."""
    return [p.pipeline for p in info.participants if p.instance == info.instance]


def disagreeing(
    info: DataPlatformConnectionInfoClass,
) -> List[DataPlatformConnectionParticipantClass]:
    """The participants that reach the connection with another instance, or with none."""
    return [p for p in info.participants if p.instance != info.instance]


def _participant(
    info: Optional[DataPlatformConnectionInfoClass], pipeline: str
) -> Optional[DataPlatformConnectionParticipantClass]:
    if info is None:
        return None
    return next((p for p in info.participants if p.pipeline == pipeline), None)


def _identity(info: DataPlatformConnectionInfoClass) -> Set[str]:
    """The claim's server: every identity its holders read."""
    return {
        fp
        for p in info.participants
        if p.instance == info.instance
        for fp in p.fingerprints
    }


def server_identity(info: DataPlatformConnectionInfoClass) -> List[str]:
    """The server a claim names: the fingerprints stated with a manual claim, otherwise
    every identity its holders read."""
    if info.origin == DataPlatformConnectionClaimOriginClass.MANUAL:
        return list(info.fingerprints)
    return sorted(_identity(info))


def _is_only_claimant(existing: DataPlatformConnectionInfoClass, pipeline: str) -> bool:
    """Whether this pipeline is the only one presenting the stored claim. It may then
    move the claim to another instance: that is a recipe whose platform_instance
    changed, not two recipes that disagree."""
    return set(claimants(existing)) == {pipeline}


def _may_replace(
    existing: DataPlatformConnectionInfoClass,
    pipeline: Optional[str],
    origin: ClaimOrigin,
) -> bool:
    """Whether a write of this origin may change what the stored claim says: a higher
    precedence always may; a retired claim may be taken at equal precedence; and at
    equal precedence the only pipeline presenting a claim may move it. The server's
    DataPlatformConnectionClaimValidator enforces the same rule on what it can see."""
    if _precedence(origin) != _precedence(existing.origin):
        return _precedence(origin) > _precedence(existing.origin)
    return existing.state == DataPlatformConnectionClaimStateClass.RETIRED or (
        pipeline is not None and _is_only_claimant(existing, pipeline)
    )


def is_disputed(info: DataPlatformConnectionInfoClass) -> bool:
    """Whether recipes reach this connector claim's connection with a different
    platform instance (no instance counts as one). Every run of those recipes warns;
    whether the claim still resolves is ``is_conflicted``. A manual claim is never
    disputed: it is how an operator pins a server the recipes disagree on."""
    return info.origin != DataPlatformConnectionClaimOriginClass.MANUAL and bool(
        disagreeing(info)
    )


def is_conflicted(info: DataPlatformConnectionInfoClass) -> bool:
    """Whether this claim does not resolve because recipes disagree on its instance.
    An established active claim keeps resolving when a newcomer disagrees: consumers
    already use its instance, and taking it away would turn working lineage into
    ghosts. Mirrors PlatformInstanceRegistryCache on the server, which leaves such a
    claim out of the snapshot and lists it as conflicted instead."""
    return is_disputed(info) and not (
        info.established and info.state == DataPlatformConnectionClaimStateClass.ACTIVE
    )


class Resolution(Enum):
    """What consumers do with a claim. Computed here and by PlatformInstanceRegistryCache
    on the server, both checked against the conflictRule block of
    namespace_test_vectors.json, so every reader agrees."""

    # Consumers use its instance (or no instance) and env.
    RESOLVES = "RESOLVES"
    # As RESOLVES, but a recipe disagrees; consumers say so when they use it.
    RESOLVES_DISPUTED = "RESOLVES_DISPUTED"
    # Recipes disagree and the claim does not resolve: consumers build URNs as with no
    # claim, and can say why.
    CONFLICTED = "CONFLICTED"
    # The recipe that held it dropped its instance: it resolves like no claim.
    WITHDRAWN = "WITHDRAWN"


def resolution(info: DataPlatformConnectionInfoClass) -> Resolution:
    if is_conflicted(info):
        return Resolution.CONFLICTED
    if (
        info.instance is None
        and info.state == DataPlatformConnectionClaimStateClass.RETIRED
    ):
        return Resolution.WITHDRAWN
    if is_disputed(info):
        return Resolution.RESOLVES_DISPUTED
    return Resolution.RESOLVES


def _connector_env(info: DataPlatformConnectionInfoClass) -> Optional[str]:
    """A connector claim's env: the one every holder reported. Recipes that disagree
    on env leave it unset, so consumers keep their own env instead of whichever recipe
    ran first; it comes back once they agree. A claim with no instance was withdrawn
    and carries none."""
    if info.instance is None:
        return None
    envs = {p.env for p in info.participants if p.instance == info.instance}
    return envs.pop() if len(envs) == 1 else None


def settle_claim(
    info: DataPlatformConnectionInfoClass,
    previous: Optional[DataPlatformConnectionInfoClass],
) -> DataPlatformConnectionInfoClass:
    """Brings a claim about to be written into its canonical form, in place, and
    returns it. Every writer calls it, so what decides resolving lives here only:

    - ``participants`` are sorted, one per pipeline, the last entry winning.
    - A connector claim's env is the one its holders agree on, and it states no
      fingerprints: its server is what its holders read. A manual claim keeps the env
      and fingerprints stated with it.
    - ``established``: a claim no recipe disagrees with is established. One that was
      established stays so while a pipeline that held it still does, which lets a holder
      move its own instance without a newcomer's disagreement switching the server off.
      A recipe that disagreed and takes the claim over while another still disagrees
      starts unestablished: its instance never resolved. A recipe that disagrees from a
      different server (no shared fingerprint) leaves no claim established."""
    by_pipeline = {p.pipeline: p for p in info.participants}
    info.participants = [by_pipeline[p] for p in sorted(by_pipeline)]
    if info.origin != DataPlatformConnectionClaimOriginClass.MANUAL:
        info.env = _connector_env(info)
        info.fingerprints = []
    # A holder carries an established claim to a new instance only from an active claim.
    # A withdrawn claim (retired, no instance) lists its recipe and any recipe that used no
    # instance; neither held a resolving instance, so claiming one from there starts over.
    continuing = previous is not None and (
        previous.instance == info.instance
        or (
            previous.state == DataPlatformConnectionClaimStateClass.ACTIVE
            and bool(set(claimants(previous)) & set(claimants(info)))
        )
    )
    others = disagreeing(info)
    info.established = not others or (
        continuing and previous is not None and previous.established
    )
    identity = _identity(info)
    if identity and any(
        p.fingerprints and not set(p.fingerprints) & identity for p in others
    ):
        # A pipeline that disagrees reads a different server behind the same address
        # (one Athena region endpoint for two AWS accounts, say), not the same server
        # under another name: the claim's instance is wrong for its tables, so no
        # recipe wins.
        info.established = False
    return info


def _with_participant(
    existing: Optional[DataPlatformConnectionInfoClass],
    pipeline: str,
    instance_urn: Optional[str],
    env: Optional[str],
    read: Sequence[str],
) -> List[DataPlatformConnectionParticipantClass]:
    """The participants once this pipeline reports ``instance_urn``. A run that could
    not read its server keeps the one it reported before, so a later split is still
    seen."""
    last = _participant(existing, pipeline)
    fingerprints = sorted(read) or (list(last.fingerprints) if last else [])
    others = (
        [p for p in existing.participants if p.pipeline != pipeline] if existing else []
    )
    return others + [
        DataPlatformConnectionParticipantClass(
            pipeline=pipeline,
            instance=instance_urn,
            env=env,
            fingerprints=fingerprints,
        )
    ]


def _instance_urn(claim: ConnectionClaim) -> Optional[str]:
    return (
        make_dataplatform_instance_urn(claim.key.platform, claim.instance)
        if claim.instance
        else None
    )


def _claim_for(
    key: ConnectionKey,
    instance_urn: Optional[str],
    existing: Optional[DataPlatformConnectionInfoClass],
    participants: List[DataPlatformConnectionParticipantClass],
    origin: ClaimOrigin,
    *,
    manual_env: Optional[str] = None,
    stated: Sequence[str] = (),
    state: Union[
        str, DataPlatformConnectionClaimStateClass
    ] = DataPlatformConnectionClaimStateClass.ACTIVE,
) -> DataPlatformConnectionInfoClass:
    """The settled claim that says ``instance_urn`` with these participants. Re-confirming
    a claim never lowers its precedence: a manual claim a connector agrees with stays a
    manual claim, with the env and fingerprints stated with it."""
    same = existing is not None and existing.instance == instance_urn
    env = manual_env
    fingerprints = sorted(stated)
    if (
        existing is not None
        and same
        and _precedence(existing.origin) > _precedence(origin)
    ):
        origin = existing.origin
        env = existing.env
        fingerprints = list(existing.fingerprints)
    return settle_claim(
        DataPlatformConnectionInfoClass(
            platform=key.platform_urn,
            connectionNamespace=key.namespace,
            instance=instance_urn,
            env=env,
            participants=participants,
            origin=origin,
            state=state,
            fingerprints=fingerprints,
            normalizerVersion=NORMALIZER_VERSION,
        ),
        existing,
    )


def _listed_as(
    existing: DataPlatformConnectionInfoClass,
    pipeline: str,
    instance_urn: Optional[str],
    env: Optional[str],
    read: Sequence[str],
) -> DataPlatformConnectionInfoClass:
    """The stored claim with this pipeline reporting ``instance_urn``; what the claim
    says is unchanged. The participant records the server this pipeline read, so a
    different server behind the same address is told apart from the same server under
    another name."""
    listed = DataPlatformConnectionInfoClass.from_obj(existing.to_obj())
    listed.participants = _with_participant(existing, pipeline, instance_urn, env, read)
    return settle_claim(listed, existing)


def without_pipeline(
    existing: DataPlatformConnectionInfoClass, pipeline: str
) -> Optional[DataPlatformConnectionInfoClass]:
    """The claim once ``pipeline`` stops presenting it; None if it is not listed."""
    if _participant(existing, pipeline) is None:
        return None
    released = DataPlatformConnectionInfoClass.from_obj(existing.to_obj())
    released.participants = [p for p in existing.participants if p.pipeline != pipeline]
    # A manual claim stays active when the connectors that confirmed it move on:
    # a retired claim can be taken over at any precedence, which would undo a
    # decision made by hand.
    if (
        not claimants(released)
        and existing.origin != DataPlatformConnectionClaimOriginClass.MANUAL
    ):
        released.state = DataPlatformConnectionClaimStateClass.RETIRED
    return settle_claim(released, existing)


def _describe_conflict(info: DataPlatformConnectionInfoClass) -> str:
    holders = ", ".join(claimants(info)) or "no pipeline"
    others = "; ".join(uses(p.pipeline, p.instance) for p in disagreeing(info))
    outcome = (
        "not resolved"
        if is_conflicted(info)
        else f"still resolves to {info.instance or 'no instance'}"
    )
    return f"{info.connectionNamespace}: {uses(holders, info.instance)}; {others} ({outcome})"


class Transition(Enum):
    """What a write does to the stored claim."""

    # Nothing to do: no claim to act on, or this pipeline is not on it.
    NOTHING = "nothing"
    # A new claim for this run's instance.
    CREATE = "create"
    # This pipeline presents the claim's instance; it may change env or who holds it.
    JOIN = "join"
    # The claim moves to this run's instance: its only claimant moved, a higher
    # precedence wrote it, or it took over a retired claim.
    MOVE = "move"
    # This pipeline is listed as using another instance (or none); the claim stays.
    CONFLICT = "conflict"
    # A higher-precedence claim, or an alias, says another instance; nothing is written.
    REJECTED = "rejected"
    # A higher-precedence claim for this instance has another env or state; it is left
    # as it is.
    OUTRANKED = "outranked"
    # A run without an instance on a claim that has none: this pipeline is listed on it.
    AGREE = "agree"
    # A run without an instance on the claim it alone holds: retired with no instance.
    WITHDRAW = "withdraw"
    # A run without an instance on a manual claim: it stops holding it.
    DROP_OUT = "drop_out"
    # This pipeline no longer presents the claim: taken off it.
    RELEASE = "release"
    # As RELEASE, and no pipeline presents the claim any more: retired.
    RETIRE = "retire"


@dataclass(frozen=True)
class ClaimPlan:
    """What one write does, decided from the stored claim alone. Pure, so a retry after
    a version conflict decides again from scratch, and the decision can be tested
    without a server."""

    transition: Transition
    # The claim to write; None writes nothing.
    write: Optional[DataPlatformConnectionInfoClass] = None
    # The write would change nothing.
    unchanged: bool = False
    # Report entries, each for the report list of the same name.
    rejected: Optional[str] = None
    outranked: Optional[str] = None
    env_conflict: Optional[str] = None
    shared_instance: Optional[str] = None
    # Set when the claim left in place is disputed.
    conflicted: Optional[str] = None
    # This pipeline should then be taken off the claim it no longer presents.
    release_after: bool = False


def _plan(
    transition: Transition,
    existing: Optional[DataPlatformConnectionInfoClass],
    desired: Optional[DataPlatformConnectionInfoClass],
    *,
    outranked: Optional[str] = None,
    env_conflict: Optional[str] = None,
    shared_instance: Optional[str] = None,
) -> ClaimPlan:
    """A plan that writes ``desired`` unless it is what is stored, noting the claim
    left in place when recipes dispute it."""
    write = desired if desired is not None and desired != existing else None
    kept = write if write is not None else existing
    return ClaimPlan(
        transition=transition,
        write=write,
        unchanged=desired is not None and write is None,
        conflicted=(
            _describe_conflict(kept) if kept is not None and is_disputed(kept) else None
        ),
        outranked=outranked,
        env_conflict=env_conflict,
        shared_instance=shared_instance,
    )


def _another_server_on_the_instance(
    claim: ConnectionClaim,
    desired: DataPlatformConnectionInfoClass,
    pipeline: str,
) -> Optional[str]:
    """A report entry when this recipe holds the claim as written with another recipe
    whose server shares no identity with its own. Each other holder is compared on its
    own: with two recipes on each server, every recipe finds its peer in the pooled
    identity. Checked on the claim as written, so the run that moves a claim onto
    another server's instance is warned too. The only holder pointing the address at a
    new server is not a second server."""
    servers = {
        p.pipeline: set(p.fingerprints)
        for p in desired.participants
        if p.instance == desired.instance
    }
    own = servers.get(pipeline, set())
    others = [fps for p, fps in servers.items() if p != pipeline and fps]
    if not own or all(own & other for other in others):
        return None
    return f"{claim.key.namespace}: {desired.instance or 'no instance'}"


def plan_connector_claim(
    claim: ConnectionClaim,
    existing: Optional[DataPlatformConnectionInfoClass],
    pipeline: str,
) -> ClaimPlan:
    """What a connector run that reaches ``claim``'s connection does to its claim."""
    if claim.instance is None:
        return _plan_without_instance(claim, existing, pipeline)
    connector = DataPlatformConnectionClaimOriginClass.CONNECTOR
    instance_urn = _instance_urn(claim)
    if existing is None:
        created = _claim_for(
            claim.key,
            instance_urn,
            None,
            _with_participant(
                None, pipeline, instance_urn, claim.env, claim.fingerprints
            ),
            connector,
        )
        return _plan(Transition.CREATE, None, created)
    if existing.instance != instance_urn and not _may_replace(
        existing, pipeline, connector
    ):
        if _precedence(existing.origin) == _precedence(connector):
            # Another recipe claims this server for another instance. This pipeline is
            # listed as disagreeing and warned. An established claim keeps resolving,
            # since consumers already use its instance; one that never resolved stays
            # off until the recipes agree.
            listed = _listed_as(
                existing, pipeline, instance_urn, claim.env, claim.fingerprints
            )
            return _plan(Transition.CONFLICT, existing, listed)
        # The server would reject it too; deciding first gives a clearer report. This
        # pipeline no longer presents the stored instance, so it stops holding it: when
        # the recipes sharing a server all change instance, the last one still listed is
        # the only claimant and moves the claim.
        return ClaimPlan(
            Transition.REJECTED,
            rejected=f"{claim.key.namespace}: already claimed for "
            f"{existing.instance or 'no instance'} ({existing.origin}); this recipe "
            f"claims {instance_urn or 'no instance'}",
            release_after=pipeline in claimants(existing),
        )
    desired = _claim_for(
        claim.key,
        instance_urn,
        existing,
        _with_participant(
            existing, pipeline, instance_urn, claim.env, claim.fingerprints
        ),
        connector,
    )
    # Resolving is unchanged by a second server: consumers get the instance both recipes
    # emit. The recipes' own tables already collide under it, which only they can fix.
    shared_instance = _another_server_on_the_instance(claim, desired, pipeline)
    outranked: Optional[str] = None
    env_conflict: Optional[str] = None
    if existing.instance == instance_urn and _precedence(existing.origin) > _precedence(
        connector
    ):
        if (
            existing.env is not None and claim.env != existing.env
        ) or existing.state != desired.state:
            # Joining it would list this recipe against an env the operator stated, or
            # reactivate a claim someone retired by hand: it is left as it is.
            return _plan(
                Transition.OUTRANKED,
                existing,
                None,
                outranked=f"{claim.key.namespace}: {existing.origin} claim for "
                f"{existing.instance or 'no instance'} is {existing.state} with env "
                f"{existing.env}; this recipe uses env {claim.env}",
                shared_instance=shared_instance,
            )
        if claim.env != existing.env:
            outranked = (
                f"{claim.key.namespace}: {existing.origin} claim for "
                f"{existing.instance or 'no instance'} has env {existing.env}; this "
                f"recipe uses env {claim.env}"
            )
    elif desired.env != claim.env:
        env_conflict = (
            f"{claim.key.namespace}: env cleared; this recipe uses {claim.env}"
        )
    transition = (
        Transition.JOIN if existing.instance == instance_urn else Transition.MOVE
    )
    return _plan(
        transition,
        existing,
        desired,
        outranked=outranked,
        env_conflict=env_conflict,
        shared_instance=shared_instance,
    )


def _plan_without_instance(
    claim: ConnectionClaim,
    existing: Optional[DataPlatformConnectionInfoClass],
    pipeline: str,
) -> ClaimPlan:
    """For an address this run reaches without a platform instance. A claim this
    pipeline alone presents is retired with no instance: consumers stop resolving the
    old instance, and any recipe may claim the address. On a connector claim other
    recipes make, the pipeline is listed as disagreeing, since no instance is a choice
    too; the claim keeps resolving only if it is established. From a manual claim the
    pipeline only drops out. Nothing is created."""
    if existing is None:
        return ClaimPlan(Transition.NOTHING)
    connector = DataPlatformConnectionClaimOriginClass.CONNECTOR
    participants = _with_participant(
        existing, pipeline, None, claim.env, claim.fingerprints
    )
    if existing.instance is None:
        # The claim already says no instance; this pipeline agrees with it and is listed
        # with it, so a recipe that later takes the claim over lists this one as
        # disagreeing instead of forgetting it.
        agreed = _claim_for(
            claim.key,
            None,
            existing,
            participants,
            connector,
            state=existing.state,
        )
        return _plan(Transition.AGREE, existing, agreed)
    if _precedence(existing.origin) > _precedence(connector):
        return ClaimPlan(
            Transition.DROP_OUT, release_after=pipeline in claimants(existing)
        )
    if _is_only_claimant(existing, pipeline):
        # Pipelines already listed as using no instance agree with the withdrawn claim,
        # so they hold it with this one rather than drop off it.
        withdrawn = _claim_for(
            claim.key,
            None,
            existing,
            participants,
            connector,
            state=DataPlatformConnectionClaimStateClass.RETIRED,
        )
        return _plan(Transition.WITHDRAW, existing, withdrawn)
    listed = _listed_as(existing, pipeline, None, claim.env, claim.fingerprints)
    return _plan(Transition.CONFLICT, existing, listed)


def plan_manual_claim(
    key: ConnectionKey,
    instance_urn: Optional[str],
    env: Optional[str],
    existing: Optional[DataPlatformConnectionInfoClass],
    fingerprints: Sequence[str] = (),
) -> ClaimPlan:
    """What a manual claim of ``key`` for ``instance_urn`` (None: no instance) does.
    The pipelines on a claim it replaces are kept, with what they reported: those that
    use the instance hold it and the others disagree, so the claim can be handed back
    to them. Its fingerprints are those stated with it. An active manual claim is only
    replaced after it is removed."""
    if existing is not None and (
        existing.origin == DataPlatformConnectionClaimOriginClass.MANUAL
        and existing.state == DataPlatformConnectionClaimStateClass.ACTIVE
        and (existing.instance != instance_urn or (env and env != existing.env))
    ):
        return ClaimPlan(
            Transition.REJECTED,
            rejected=f"{key.namespace}: already claimed manually for "
            f"{existing.instance or 'no instance'} (env {existing.env})",
        )
    same = existing is not None and existing.instance == instance_urn
    if existing is not None and same and env is None:
        env = existing.env
    desired = _claim_for(
        key,
        instance_urn,
        existing,
        list(existing.participants) if existing else [],
        DataPlatformConnectionClaimOriginClass.MANUAL,
        manual_env=env,
        stated=fingerprints,
    )
    if existing is None:
        return _plan(Transition.CREATE, None, desired)
    return _plan(Transition.JOIN if same else Transition.MOVE, existing, desired)


def _plan_release(
    existing: Optional[DataPlatformConnectionInfoClass],
    pipeline: str,
    platforms: Optional[Set[str]] = None,
) -> ClaimPlan:
    # The registry cache can lag behind the claim, so what it says is checked again.
    if existing is None or (
        platforms is not None and existing.platform not in platforms
    ):
        return ClaimPlan(Transition.NOTHING)
    released = without_pipeline(existing, pipeline)
    if released is None:
        return ClaimPlan(Transition.NOTHING)
    retiring = (
        released.state == DataPlatformConnectionClaimStateClass.RETIRED
        and existing.state != DataPlatformConnectionClaimStateClass.RETIRED
    )
    return ClaimPlan(
        Transition.RETIRE if retiring else Transition.RELEASE, write=released
    )


def claim_connections(
    graph: Optional[ClaimsGraph],
    claims: Sequence[ConnectionClaim],
    report: ConnectionClaimReport,
    pipeline_name: Optional[str],
) -> None:
    """Writes each claim that changed. Never raises: a claim that cannot be written is
    reported, and ingestion carries on exactly as it would without the registry."""
    if graph is None:
        report.claims_skipped = (
            "No DataHub connection (datahub-rest sink or datahub_api config): "
            "connections were not claimed. Consumers will not resolve this "
            "connector's platform instance automatically."
        )
        return
    if pipeline_name is None:
        # Being a participant is what lets a recipe move its own claim, and what
        # retires the claim once no recipe presents it. Without a pipeline name a
        # claim could be neither.
        report.claims_skipped = (
            "The recipe sets no pipeline_name, so connections were not claimed. Set "
            "pipeline_name to let consumers resolve this connector's platform instance."
        )
        return
    unique = _dedupe(claims)
    if unique and not _server_has_registry(graph, unique, report):
        return
    for claim in unique:
        if claim.instance is None:
            report.addresses_without_instance.append(claim.key.namespace)
        try:
            _claim_one(graph, claim, report, pipeline_name)
        except Exception as e:
            logger.warning(f"Failed to claim {claim.key.namespace}: {e}")
            _record_failure(report, f"{claim.key.namespace}: {e}", e)

    # Retiring is only safe when this run's claim set is complete: after a failed write
    # or a partial read a claim the run still presents could look abandoned. A run that
    # presents nothing at all (claiming turned off, only a local address) releases
    # everything.
    if not report.claims_failed and not report.claims_incomplete:
        try:
            _release_unpresented(graph, unique, report, pipeline_name)
        except Exception as e:
            logger.warning(f"Failed to retire connection claims: {e}")
            _record_failure(report, f"retiring claims: {e}", e)


def claim_platform_instance_connections(
    ctx: PipelineContext,
    report: _ClaimingSourceReport,
    build_claims: Callable[[], Sequence[ConnectionClaim]],
    platform_name: str,
    *,
    enabled: bool,
) -> None:
    """What a source calls to claim its connections. ``enabled`` is the source's
    ``claim_platform_instance_connections`` option. ``build_claims`` may query the
    source system (e.g. for a fingerprint); it is not called without a DataHub
    connection, and a claim it cannot build is reported, never raised. A source with
    claiming turned off still releases the claims an earlier run of its pipeline made."""
    if ctx.dry_run_mode or ctx.preview_mode:
        report.platform_instance_claims.claims_skipped = (
            "Dry run or preview: connections were not claimed or released."
        )
        return
    if not enabled and (ctx.graph is None or ctx.pipeline_name is None):
        return
    with report.new_stage(PLATFORM_INSTANCE_CLAIMS):
        if enabled:
            _claim_and_report(ctx, report, build_claims, platform_name)
        else:
            _release_when_disabled(ctx, report)


def _release_when_disabled(ctx: PipelineContext, report: _ClaimingSourceReport) -> None:
    """Releases the claims an earlier run of this pipeline made. Claiming is often
    turned off because the registry fails, so a failure here is only noted: the
    option must not leave the run with warnings."""
    claims_report = report.platform_instance_claims
    claim_connections(ctx.graph, [], claims_report, pipeline_name=ctx.pipeline_name)
    if claims_report.claims_failed:
        report.info(
            title="Platform instance claims not released",
            message="Claiming is turned off, and the claims an earlier run of this "
            "pipeline made could not be released. They stay until a run releases them "
            "or they are edited by hand.",
            context=str(list(claims_report.claims_failed)),
        )


@dataclass(frozen=True)
class _Notice:
    """One report entry a claiming run raises when a ConnectionClaimReport field is set."""

    field: str
    warning: bool
    title: LiteralString
    message: LiteralString


# In the order the run reports them.
_NOTICES: Tuple[_Notice, ...] = (
    _Notice(
        "claims_failed",
        warning=True,
        title="Platform instance claim failed",
        message=(
            "A connection claim could not be built, written or retired, so "
            "consumers may not resolve this connector's platform instance. The context "
            "has the error for each claim."
        ),
    ),
    _Notice(
        "claims_unauthorized",
        warning=True,
        title="Platform instance claim not authorized",
        message=(
            "DataHub refused a connection claim for lack of permission. Check "
            "that the ingestion token may read and edit dataPlatformConnection entities."
        ),
    ),
    _Notice(
        "claims_not_readable",
        warning=False,
        title="Platform instance claims may not be readable",
        message=(
            "The ingestion token may read only some dataPlatformConnection "
            "entities, so claims of this pipeline that it cannot read are not released "
            "or retired. Grant the token READ on all of them to retire every claim this "
            "pipeline no longer presents."
        ),
    ),
    _Notice(
        "claims_incomplete",
        warning=False,
        title="Platform instance claims incomplete",
        message=(
            "Some addresses could not be read, so this run claimed what it "
            "could and retired nothing."
        ),
    ),
    _Notice(
        "addresses_without_instance",
        warning=False,
        title="Platform instance not claimed without an instance",
        message=(
            "This recipe sets no platform_instance, so its connections were "
            "not claimed: consumers keep building URNs without one. Where another "
            "recipe claims the same server with an instance, this recipe is listed as "
            "disagreeing with that claim."
        ),
    ),
    _Notice(
        "claims_skipped",
        warning=False,
        title="Platform instance claims skipped",
        message=("This run did not claim its connections."),
    ),
    _Notice(
        "claims_conflicted",
        warning=True,
        title="Platform instance differs between recipes",
        message=(
            "Recipes ingest this server with different platform instances (no "
            "instance counts as one). A server should have one platform instance: give "
            "every recipe that ingests it the same one, or pin it with a manual claim. "
            "Until then the claim keeps the instance consumers already resolve it to, "
            "so the other recipe's tables are not matched. If the recipe that claimed "
            "first is the wrong one, fix or remove it; a claim that never resolved "
            "stays off and consumers build URNs as they would without the registry. See "
            "https://docs.datahub.com/docs/platform-instances/"
        ),
    ),
    _Notice(
        "claims_rejected",
        warning=True,
        title="Platform instance claim rejected",
        message=(
            "This connection is claimed by hand for a different platform "
            "instance. Consumers keep resolving to that claim."
        ),
    ),
    _Notice(
        "claims_outranked",
        warning=True,
        title="Platform instance claim left as made by hand",
        message=(
            "This connection is claimed for the same platform instance by hand "
            "(or by a higher-precedence origin) with a different env, or that claim is "
            "retired. This run left its env and state as they are; edit the claim to "
            "change them."
        ),
    ),
    _Notice(
        "claims_env_conflicts",
        warning=True,
        title="Platform instance claim env differs",
        message=(
            "This connection is claimed for the same platform instance by "
            "recipes with different envs, so the claim carries no env and consumers "
            "keep their own."
        ),
    ),
    _Notice(
        "claims_shared_instance",
        warning=True,
        title="Two servers use the same platform instance",
        message=(
            "This connection's claim is held by another recipe whose server has "
            "a different identity, for the same platform instance. Both servers' tables "
            "share that instance, so tables with the same name and env overwrite each "
            "other. "
            "Give each server its own platform_instance. See "
            "https://docs.datahub.com/docs/platform-instances/"
        ),
    ),
    _Notice(
        "claims_deleted",
        warning=True,
        title="Platform instance claim deleted",
        message=(
            "This connection's claim was soft-deleted, so consumers no longer "
            "resolve its platform instance. The connector does not claim it again: "
            "restore it, or hard-delete it so the next run claims it anew."
        ),
    ),
    _Notice(
        "addresses_not_claimed",
        warning=True,
        title="Platform instance claim skipped for an address",
        message=(
            "This connection was not claimed, so consumers do not resolve its "
            "platform instance. A localhost or loopback address means a different "
            "server on every machine; connect through the server's network name to "
            "claim it. Any other address listed could not be read as a host and port."
        ),
    ),
)


def _claim_and_report(
    ctx: PipelineContext,
    report: _ClaimingSourceReport,
    build_claims: Callable[[], Sequence[ConnectionClaim]],
    platform_name: str,
) -> None:
    claims_report = report.platform_instance_claims
    claims: Optional[Sequence[ConnectionClaim]] = []
    if ctx.graph is not None:
        try:
            claims = build_claims()
        except Exception as e:
            logger.info(f"Could not build the {platform_name} connection claims: {e}")
            _record_failure(claims_report, str(e), e)
            # Claiming nothing here would release every claim this pipeline holds.
            claims = None
    if claims is not None:
        claim_connections(
            ctx.graph, claims, claims_report, pipeline_name=ctx.pipeline_name
        )
    for notice in _NOTICES:
        value = getattr(claims_report, notice.field)
        if not value:
            continue
        context = value if isinstance(value, str) else str(list(value))
        raise_notice = report.warning if notice.warning else report.info
        raise_notice(title=notice.title, message=notice.message, context=context)


def is_local_address(namespace: str) -> bool:
    """Whether an address only ever means the machine the client runs on: ``localhost``
    or a loopback IP. Every local setup uses these, so claiming one would point
    unrelated jobs at this recipe's instance. A single-label host (``SQLPROD01``) is
    claimed: on a corporate network it names one server, and a docker-compose service
    name that two recipes share shows up as a conflict."""
    host = urlsplit(namespace).hostname
    if not host:
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return host == "localhost" or host.endswith(".localhost")
    return ip.is_loopback or ip.is_unspecified


def drop_local_addresses(
    claims: Sequence[ConnectionClaim], report: ConnectionClaimReport
) -> List[ConnectionClaim]:
    """The claims for a host-based platform minus local addresses, which are
    reported. Not for platforms keyed on something other than a host."""
    kept: List[ConnectionClaim] = []
    for claim in claims:
        if is_local_address(claim.key.namespace):
            report.addresses_not_claimed.append(claim.key.namespace)
        else:
            kept.append(claim)
    return kept


def make_fingerprint(kind: str, value: object, *, keep_case: bool = False) -> str:
    """A claim fingerprint: the kind of identity and its value, lowercased so the same
    server read twice gives the same string. ``keep_case`` is for identities that are
    case-sensitive, such as a Kafka cluster id."""
    fingerprint = f"{kind}:{value}"
    return fingerprint if keep_case else fingerprint.lower()


def read_fingerprint_or_report(
    report: ConnectionClaimReport,
    kind: str,
    read: Callable[[], Optional[str]],
    hint: str = "",
) -> Tuple[str, ...]:
    """The server's own identity as claim fingerprints. A claim is still made when the
    identity cannot be read; the report says why it has no fingerprint."""
    try:
        fingerprint = read()
    except Exception as e:
        logger.info(f"Could not read the {kind} fingerprint: {e}")
        report.fingerprint_unavailable = " ".join(
            part
            for part in (
                f"Could not read {kind}, so the claim has no fingerprint.",
                hint,
                f"Error: {e}",
            )
            if part
        )
        return ()
    return (fingerprint,) if fingerprint else ()


def _server_has_registry(
    graph: ClaimsGraph,
    claims: Sequence[ConnectionClaim],
    report: ConnectionClaimReport,
) -> bool:
    # A newer CLI against an older server would otherwise fail every claim on every
    # run. The snapshot endpoint ships with the connection entity, and asking for this
    # run's platforms only keeps the probe small.
    try:
        snapshot = graph.get_platform_instance_snapshot(
            sorted({claim.key.platform for claim in claims})
        )
    except Exception as e:
        _record_failure(
            report, f"Could not reach the platform instance registry: {e}", e
        )
        return False
    if snapshot is None:
        report.claims_skipped = (
            "This DataHub server has no platform instance registry: connections "
            "were not claimed."
        )
        return False
    return True


def _dedupe(claims: Sequence[ConnectionClaim]) -> List[ConnectionClaim]:
    seen = set()
    unique = []
    for claim in claims:
        if claim.key.id not in seen:
            seen.add(claim.key.id)
            unique.append(claim)
    return unique


@dataclass(frozen=True)
class ClaimWrite:
    """The outcome of a versioned claim write."""

    # What the last attempt decided.
    plan: ClaimPlan
    # The claim written; None when nothing was.
    written: Optional[DataPlatformConnectionInfoClass] = None
    # What stopped the write.
    error: Optional[OperationalError] = None


def _write_versioned(
    graph: ClaimsGraph,
    urn: str,
    plan: Callable[[Optional[DataPlatformConnectionInfoClass]], ClaimPlan],
) -> ClaimWrite:
    """Reads the claim, writes what ``plan`` decides for it with If-Version-Match, and
    decides again when another writer got in between."""
    attempt = 1
    while True:
        existing, version = graph.get_aspect_with_version(
            urn, DataPlatformConnectionInfoClass
        )
        decided = plan(existing)
        if decided.write is None:
            return ClaimWrite(decided)
        mcp = MetadataChangeProposalWrapper(entityUrn=urn, aspect=decided.write)
        mcp.headers = {"If-Version-Match": version}
        try:
            graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
        except OperationalError as e:
            if graph.is_version_conflict(e) and attempt < _MAX_ATTEMPTS:
                attempt += 1
                continue
            return ClaimWrite(decided, error=e)
        return ClaimWrite(decided, written=decided.write)


def claim_manually(
    graph: ClaimsGraph,
    key: ConnectionKey,
    instance_urn: Optional[str],
    env: Optional[str],
    fingerprints: Sequence[str] = (),
) -> ClaimWrite:
    """Claims ``key`` by hand, as ``plan_manual_claim`` decides. A refused write is
    returned in ``error``; a rejected plan writes nothing."""
    return _write_versioned(
        graph,
        key.urn,
        lambda existing: plan_manual_claim(
            key, instance_urn, env, existing, fingerprints
        ),
    )


_WRITTEN = (Transition.CREATE, Transition.JOIN, Transition.MOVE)


def _claim_one(
    graph: ClaimsGraph,
    claim: ConnectionClaim,
    report: ConnectionClaimReport,
    pipeline: str,
) -> None:
    # A soft-deleted claim drops out of the registry, but writing the claim does not
    # touch its status, so the write would be counted as "unchanged" while the
    # connection no longer resolves.
    status = graph.get_aspect(claim.key.urn, StatusClass)
    if status is not None and status.removed:
        report.claims_deleted.append(claim.key.namespace)
        return
    result = _write_versioned(
        graph,
        claim.key.urn,
        lambda existing: plan_connector_claim(claim, existing, pipeline),
    )
    if result.error is not None:
        _record_failure(report, f"{claim.key.namespace}: {result.error}", result.error)
        return
    plan = result.plan
    for entries, entry in (
        (report.claims_rejected, plan.rejected),
        (report.claims_outranked, plan.outranked),
        (report.claims_env_conflicts, plan.env_conflict),
        (report.claims_shared_instance, plan.shared_instance),
        (report.claims_conflicted, plan.conflicted),
    ):
        if entry is not None:
            entries.append(entry)
    # A run without an instance never counts as an unchanged claim: it holds none.
    if plan.unchanged and claim.instance is not None:
        report.claims_unchanged += 1
    if result.written is not None and plan.transition in _WRITTEN:
        report.claims_written.append(
            f"{claim.key.namespace} -> {claim.instance or 'no instance'}"
        )
    elif result.written is not None and plan.transition == Transition.WITHDRAW:
        report.claims_retired.append(claim.key.namespace)
    if plan.release_after:
        _release_one(graph, claim.key.urn, {claim.key.platform_urn}, report, pipeline)


def _release_unpresented(
    graph: ClaimsGraph,
    presented: Sequence[ConnectionClaim],
    report: ConnectionClaimReport,
    pipeline_name: str,
) -> None:
    """Removes this pipeline from the claims it no longer presents. A claim no pipeline
    presents becomes RETIRED: it still resolves, and an active claim for another
    instance may take it over. Never on a timer, so a paused pipeline keeps its claims.
    Only the platforms this run claimed for are touched; a run that presents nothing
    releases the pipeline's claims on every platform."""
    presented_urns = {claim.key.urn for claim in presented}
    platforms: Optional[Set[str]] = (
        {claim.key.platform_urn for claim in presented} if presented else None
    )
    # GMS answers from its registry cache, not the search index: the connection
    # entity has no GraphQL type to search by.
    candidates = graph.get_claims_listing(
        pipeline_name,
        sorted({claim.key.platform for claim in presented}) if presented else None,
    )
    if candidates is None:
        return
    if not candidates.complete:
        report.claims_not_readable = (
            f"The ingestion token may not read every claim of pipeline {pipeline_name}."
        )
    for urn in candidates.urns:
        if urn in presented_urns:
            continue
        # One claim that cannot be read must not leave the rest active.
        try:
            _release_one(graph, urn, platforms, report, pipeline_name)
        except Exception as e:
            logger.warning(f"Failed to retire {urn}: {e}")
            _record_failure(report, f"retiring {urn}: {e}", e)


def _release_one(
    graph: ClaimsGraph,
    urn: str,
    platforms: Optional[Set[str]],
    report: ConnectionClaimReport,
    pipeline: str,
) -> None:
    result = _write_versioned(
        graph, urn, lambda existing: _plan_release(existing, pipeline, platforms)
    )
    if result.error is not None:
        write = result.plan.write
        namespace = write.connectionNamespace if write is not None else urn
        _record_failure(report, f"{namespace}: {result.error}", result.error)
    elif result.written is not None:
        entries = (
            report.claims_retired
            if result.plan.transition == Transition.RETIRE
            else report.claims_released
        )
        entries.append(result.written.connectionNamespace)
