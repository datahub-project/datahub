"""Operator actions on the platform instance registry: list claims, explain how an
address resolves, take a pipeline off a claim, claim a server by hand, and make another
address of a server an alias of its claim. The `datahub platform-instance` CLI
is a thin layer over these; they return plain results and raise RegistryAdminError
with a message fit to show the operator."""

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from typing import Dict, Iterator, List, Optional, Protocol, Sequence, Type

import requests

from datahub.emitter.mce_builder import Aspect
from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.connection_registry.claims import (
    HAND_BACK_PROPERTY,
    ClaimPlan,
    Resolution as ClaimResolution,
    Transition,
    claim_manually,
    claimants,
    disagreeing,
    resolution as claim_resolution,
    settle_claim,
    write_versioned,
)
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import (
    PlatformInstanceRunResult,
    PlatformInstanceSnapshot,
    PlatformInstanceSnapshotEntry,
    StoredConnectionClaim,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionInfoClass,
    StatusClass,
    SystemMetadataClass,
)
from datahub.metadata.urns import DataPlatformInstanceUrn, DataPlatformUrn

NO_REGISTRY = "This DataHub does not serve the platform instance registry."

# The address is never echoed back: a JDBC URL may carry credentials.
NO_KEY = (
    "No connection key can be built from this address. Pass --platform for a bare host."
)


class AdminGraph(Protocol):
    """The part of ``DataHubGraph`` the registry actions use."""

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[Aspect], version: int = 0
    ) -> Optional[Aspect]: ...

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]: ...

    def get_platform_instance_claims(
        self, include_soft_deleted: bool = False
    ) -> Optional[List[StoredConnectionClaim]]: ...

    def release_platform_instance_pipeline(
        self, pipeline: str, connections: Optional[List[str]] = None
    ) -> Optional[PlatformInstanceRunResult]: ...

    def hard_delete_entity(self, urn: str) -> object: ...


class RegistryAdminError(Exception):
    """An action that cannot be done; the message says why."""


@contextmanager
def _needs_privilege() -> Iterator[None]:
    """GMS answers 401 or 403 before it looks at the request when the token lacks the
    privilege the endpoint needs; say which, instead of a bare HTTP error."""
    try:
        yield
    except requests.HTTPError as e:
        if e.response is not None and e.response.status_code in (401, 403):
            raise RegistryAdminError(
                "DataHub refused this: it needs the Manage Metadata Ingestion privilege."
            ) from e
        raise


@dataclass(frozen=True)
class ClaimRow:
    urn: str
    platform: str
    namespace: str
    instance: Optional[str]
    env: Optional[str]
    state: str
    origin: str
    claimed_by: List[str]
    # The server the claim names: what was stated with a manual claim, otherwise every
    # identity its holders read.
    fingerprints: List[str]
    deleted: bool
    # Pipelines that ingest this server with another instance (None: no instance).
    conflicts: Dict[str, Optional[str]] = field(default_factory=dict)
    # What consumers do with the claim, as GMS decides it for the snapshot.
    resolution: str = ClaimResolution.RESOLVES.value
    # The connection this address is an alias of; it resolves to that claim's instance.
    alias_of: Optional[str] = None

    @property
    def disputed(self) -> bool:
        """Recipes disagree on the instance (no instance counts as one)."""
        return self.resolution in (
            ClaimResolution.RESOLVES_DISPUTED.value,
            ClaimResolution.CONFLICTED.value,
        )

    @property
    def conflicted(self) -> bool:
        """The disagreement keeps consumers from resolving the claim."""
        return self.resolution == ClaimResolution.CONFLICTED.value

    def to_json(self) -> Dict[str, object]:
        return {
            **asdict(self),
            "disputed": self.disputed,
            "conflicted": self.conflicted,
        }


@dataclass(frozen=True)
class AddressResolution:
    # The typed address is not kept: a JDBC URL may carry credentials, and this is printed.
    platform: Optional[str]
    namespace: Optional[str]
    key: Optional[str]
    urn: Optional[str]
    claim: Optional[ClaimRow]
    in_snapshot: bool
    resolved_instance: Optional[str]
    resolved_env: Optional[str]
    verdict: str
    # Set when the server builds keys with other rules than this CLI, so keys may not match.
    server_normalizer_version: Optional[int] = None

    def to_json(self) -> Dict[str, object]:
        claim = self.claim.to_json() if self.claim else None
        return {**asdict(self), "claim": claim}


@dataclass(frozen=True)
class ReleaseResult:
    pipeline: str
    before: ClaimRow
    after: ClaimRow


def instance_id(instance_urn: Optional[str]) -> Optional[str]:
    if not instance_urn:
        return None
    return DataPlatformInstanceUrn.from_string(instance_urn).instance


def claim_row(
    urn: str, info: DataPlatformConnectionInfoClass, deleted: bool
) -> ClaimRow:
    return ClaimRow(
        urn=urn,
        platform=DataPlatformUrn.from_string(info.platform).platform_name,
        namespace=info.connectionNamespace,
        instance=instance_id(info.instance),
        env=str(info.env) if info.env is not None else None,
        state=str(info.state),
        origin=str(info.origin),
        claimed_by=claimants(info),
        fingerprints=_server_fingerprints(info),
        deleted=deleted,
        conflicts={p.pipeline: instance_id(p.instance) for p in disagreeing(info)},
        resolution=claim_resolution(info).value,
        alias_of=info.aliasOf,
    )


def _server_fingerprints(info: DataPlatformConnectionInfoClass) -> List[str]:
    """The server a claim names, for display: the fingerprints stated with a manual
    claim, otherwise every one its holders read."""
    if info.origin == DataPlatformConnectionClaimOriginClass.MANUAL:
        return list(info.fingerprints)
    return sorted(
        {
            fingerprint
            for participant in info.participants
            if participant.instance == info.instance
            for fingerprint in participant.fingerprints
        }
    )


def _stored_claim_row(graph: AdminGraph, urn: str) -> Optional[ClaimRow]:
    info = graph.get_aspect(urn, DataPlatformConnectionInfoClass)
    if info is None:
        return None
    status = graph.get_aspect(urn, StatusClass)
    return claim_row(urn, info, deleted=bool(status and status.removed))


def connection_key(address: str, platform: Optional[str]) -> ConnectionKey:
    key = make_connection_key(address, platform)
    if key is None:
        raise RegistryAdminError(NO_KEY)
    return key


def list_claims(
    graph: AdminGraph,
    platform: Optional[str] = None,
    claimed_by: Optional[str] = None,
    state: Optional[str] = None,
    include_deleted: bool = False,
    conflicted_only: bool = False,
) -> List[ClaimRow]:
    stored = graph.get_platform_instance_claims(include_soft_deleted=include_deleted)
    if stored is None:
        raise RegistryAdminError(NO_REGISTRY)
    by_urn = {claim.urn: claim.info for claim in stored}
    rows = []
    for claim in stored:
        if claim.removed and not include_deleted:
            continue
        row = claim_row(claim.urn, claim.info, deleted=claim.removed)
        target = by_urn.get(row.alias_of) if row.alias_of else None
        if target is not None:
            # An alias has no conflicts of its own; GMS resolves it in its target's state.
            row = replace(row, resolution=claim_resolution(target).value)
        if platform and row.platform != platform.lower():
            continue
        if claimed_by and claimed_by not in row.claimed_by + list(row.conflicts):
            continue
        if conflicted_only and not row.disputed:
            continue
        if state and row.state != state.upper():
            continue
        rows.append(row)
    return sorted(rows, key=lambda r: (r.platform, r.namespace))


def resolve_address(
    graph: AdminGraph, address: str, platform: Optional[str]
) -> AddressResolution:
    """How consumers resolve ADDRESS. An address no key can be built from is a result,
    not an error: its verdict says why."""
    key = make_connection_key(address, platform)
    if key is None:
        return AddressResolution(
            platform=platform,
            namespace=None,
            key=None,
            urn=None,
            claim=None,
            in_snapshot=False,
            resolved_instance=None,
            resolved_env=None,
            verdict=(
                "No connection key can be built from this address. Pass --platform for "
                "a bare host, and note that some platforms (e.g. bigquery) never get one."
            ),
        )
    claim = _stored_claim_row(graph, key.urn)
    snapshot = graph.get_platform_instance_snapshot([key.platform])
    entry = _snapshot_entry(snapshot, key)
    return AddressResolution(
        platform=key.platform,
        namespace=key.namespace,
        key=key.id,
        urn=key.urn,
        claim=claim,
        in_snapshot=entry is not None,
        resolved_instance=entry.get("instance") if entry else None,
        resolved_env=entry.get("env") if entry else None,
        verdict=_verdict(snapshot, entry, claim),
        server_normalizer_version=_normalizer_mismatch(snapshot),
    )


def _snapshot_entry(
    snapshot: Optional[PlatformInstanceSnapshot], key: ConnectionKey
) -> Optional[PlatformInstanceSnapshotEntry]:
    if not snapshot:
        return None
    for entry in snapshot.get("entries", []):
        if entry.get("platform") == key.platform and entry.get("key") == key.id:
            return entry
    return None


def _verdict(
    snapshot: Optional[PlatformInstanceSnapshot],
    entry: Optional[PlatformInstanceSnapshotEntry],
    claim: Optional[ClaimRow],
) -> str:
    if snapshot is None:
        return NO_REGISTRY
    if entry is not None:
        instance = entry.get("instance")
        target = f"instance {instance!r}" if instance else "no platform instance"
        return (
            f"Consumers resolve this address to {target} (env {entry.get('env')}), "
            "unless their own config maps it."
        )
    if claim is not None and claim.conflicted:
        return (
            "Recipes ingest this server with different platform instances, so "
            "consumers do not resolve it and build URNs as they would without the "
            "registry. Give every recipe the same platform_instance, or pin the server "
            "with a manual claim. See https://docs.datahub.com/docs/platform-instances/"
        )
    if claim is not None and claim.resolution == ClaimResolution.WITHDRAWN.value:
        return (
            "The recipe that held this claim dropped its platform instance, so "
            "consumers build URNs without one, as they would with no claim."
        )
    if claim is not None and claim.deleted:
        return (
            "The claim is soft-deleted: consumers ignore it and connectors do not "
            "recreate it. Hard-delete it to let the next run claim the address again."
        )
    if claim is not None and claim.alias_of:
        return (
            f"This address is an alias of {claim.alias_of}, which resolves to nothing: "
            "that claim is missing or soft-deleted, recipes disagree on its platform "
            "instance, or GMS has not refreshed its claim cache yet."
        )
    if claim is not None:
        return (
            "The claim is stored but not in the snapshot yet: GMS refreshes its claim "
            "cache periodically. Check again shortly."
        )
    return (
        "No connector has claimed this address, so consumers leave its platform "
        "instance unset. If a connector ingests this server under another address, "
        "compare with `datahub platform-instance list`."
    )


def _normalizer_mismatch(snapshot: Optional[PlatformInstanceSnapshot]) -> Optional[int]:
    version = snapshot.get("normalizerVersion") if snapshot else None
    return version if version is not None and version != NORMALIZER_VERSION else None


def release_pipeline(
    graph: AdminGraph, address: str, pipeline: str, platform: Optional[str]
) -> ReleaseResult:
    """Takes PIPELINE off the claim at ADDRESS. GMS decides and writes the change, as it
    does when the pipeline's own run stops presenting the connection."""
    key = connection_key(address, platform)
    before = _stored_claim_row(graph, key.urn)
    if before is None:
        raise RegistryAdminError(f"{key.namespace} has no claim.")
    if pipeline not in before.claimed_by and pipeline not in before.conflicts:
        listed = before.claimed_by + sorted(before.conflicts)
        raise RegistryAdminError(
            f"{pipeline} is not on the claim of {key.namespace}. Pipelines on it: "
            f"{', '.join(listed) or 'none'}."
        )
    with _needs_privilege():
        result = graph.release_platform_instance_pipeline(pipeline, [key.urn])
    if result is None:
        raise RegistryAdminError(NO_REGISTRY)
    if result.get("unauthorized"):
        raise RegistryAdminError(
            f"You are not allowed to update the claim of {key.namespace}."
        )
    if result.get("failed"):
        raise RegistryAdminError(
            f"DataHub refused the release: {'; '.join(result['failed'])}"
        )
    if not result.get("released") and not result.get("retired"):
        raise RegistryAdminError(
            f"{pipeline} left the claim of {key.namespace} meanwhile."
        )
    after = _stored_claim_row(graph, key.urn)
    if after is None:
        raise RegistryAdminError(f"The claim of {key.namespace} is gone.")
    return ReleaseResult(pipeline=pipeline, before=before, after=after)


@dataclass(frozen=True)
class AliasAdded:
    namespace: str
    target_namespace: str
    # The target the address was an alias of before, when that changed.
    previous_target: Optional[str] = None
    # False when the address already was an alias of the target.
    changed: bool = True


@dataclass(frozen=True)
class AliasRemoved:
    namespace: str
    target: str


@dataclass(frozen=True)
class ManualClaimMade:
    namespace: str
    instance_urn: Optional[str]
    # The claim as stored after the write.
    claim: DataPlatformConnectionInfoClass
    # The claim a manual claim replaced, when recipes held it until now.
    replaced: Optional[DataPlatformConnectionInfoClass] = None
    # False when the same manual claim already existed.
    changed: bool = True


@dataclass(frozen=True)
class ManualClaimRemoved:
    namespace: str
    # The manual claim that was removed.
    removed: DataPlatformConnectionInfoClass
    # The claim handed back to the recipes on it; None when none held it and it was
    # deleted.
    handed_back: Optional[DataPlatformConnectionInfoClass] = None
    # Aliases of a deleted claim, which resolve to nothing until a recipe claims it.
    orphaned_aliases: int = 0


def _alias_key(address: str, platform: Optional[str]) -> ConnectionKey:
    key = make_connection_key(address, platform)
    if key is None:
        raise RegistryAdminError(
            f"No connection key can be built from {address!r}. Pass --platform for a "
            "bare host."
        )
    return key


def plan_alias(
    key: ConnectionKey,
    target_urn: str,
    existing: Optional[DataPlatformConnectionInfoClass],
) -> ClaimPlan:
    """What making ``key`` an alias of ``target_urn`` does to the stored aspect."""
    if existing is not None and not existing.aliasOf:
        return ClaimPlan(
            Transition.REJECTED,
            rejected=(
                f"{key.namespace} is claimed in its own right, for "
                f"{instance_id(existing.instance) or 'no instance'} by "
                f"{', '.join(claimants(existing)) or existing.origin}. An alias cannot "
                "replace it."
            ),
        )
    if existing is not None and existing.aliasOf == target_urn:
        return ClaimPlan(Transition.NOTHING, unchanged=True)
    alias = DataPlatformConnectionInfoClass(
        platform=key.platform_urn,
        connectionNamespace=key.namespace,
        origin=DataPlatformConnectionClaimOriginClass.MANUAL,
        aliasOf=target_urn,
    )
    return ClaimPlan(
        Transition.CREATE if existing is None else Transition.MOVE, write=alias
    )


def _restore(graph: AdminGraph, urn: str, what: str) -> None:
    try:
        graph.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=StatusClass(removed=False)
            ),
            emit_mode=EmitMode.SYNC_PRIMARY,
        )
    except OperationalError as e:
        raise RegistryAdminError(f"DataHub refused {what}: {e}") from e


def _is_removed(graph: AdminGraph, urn: str) -> bool:
    status = graph.get_aspect(urn, StatusClass)
    return status is not None and status.removed


def add_alias(
    graph: AdminGraph, address: str, target: str, platform: Optional[str]
) -> AliasAdded:
    """Makes ADDRESS resolve to whatever TARGET's claim resolves to."""
    key = _alias_key(address, platform)
    target_key = _alias_key(target, platform or key.platform)
    if target_key.platform != key.platform:
        raise RegistryAdminError(
            f"{key.namespace} and {target_key.namespace} are different platforms."
        )
    if target_key.id == key.id:
        raise RegistryAdminError(f"Both addresses normalize to {key.namespace}.")

    target_info, _ = graph.get_aspect_with_version(
        target_key.urn, DataPlatformConnectionInfoClass
    )
    if target_info is None:
        raise RegistryAdminError(
            f"{target_key.namespace} is not claimed. Name the address a connector "
            "claimed: see `datahub platform-instance list`."
        )
    if target_info.aliasOf:
        raise RegistryAdminError(
            f"{target_key.namespace} is itself an alias of {target_info.aliasOf}; "
            "name that connection instead."
        )
    if _is_removed(graph, target_key.urn):
        raise RegistryAdminError(
            f"The claim of {target_key.namespace} is soft-deleted."
        )

    restoring = _is_removed(graph, key.urn)
    previous: List[Optional[str]] = []

    def plan(existing: Optional[DataPlatformConnectionInfoClass]) -> ClaimPlan:
        previous[:] = [existing.aliasOf if existing is not None else None]
        return plan_alias(key, target_key.urn, existing)

    # Written only if no connector claimed the address since it was read.
    result = write_versioned(graph, key.urn, plan)
    if result.plan.transition == Transition.REJECTED:
        assert result.plan.rejected is not None
        raise RegistryAdminError(result.plan.rejected)
    if result.error is not None:
        raise RegistryAdminError(
            f"DataHub refused the alias: {result.error}"
        ) from result.error
    if restoring:
        _restore(graph, key.urn, "the alias")
    was = previous[0] if previous else None
    if result.plan.unchanged and not restoring:
        return AliasAdded(key.namespace, target_key.namespace, changed=False)
    return AliasAdded(
        key.namespace,
        target_key.namespace,
        previous_target=was if was is not None and was != target_key.urn else None,
    )


def remove_alias(
    graph: AdminGraph, address: str, platform: Optional[str]
) -> AliasRemoved:
    key = _alias_key(address, platform)
    existing, _ = graph.get_aspect_with_version(
        key.urn, DataPlatformConnectionInfoClass
    )
    if existing is None:
        raise RegistryAdminError(f"{key.namespace} has no claim.")
    if not existing.aliasOf:
        raise RegistryAdminError(
            f"{key.namespace} is a claim, not an alias; this command only removes aliases."
        )
    # Hard-deleted, so a connector that later reaches the server here can claim it anew.
    graph.hard_delete_entity(key.urn)
    return AliasRemoved(key.namespace, existing.aliasOf)


def claim_server(
    graph: AdminGraph,
    address: str,
    instance: Optional[str],
    env: Optional[str],
    platform: Optional[str],
) -> ManualClaimMade:
    """Claims ADDRESS manually for INSTANCE (None: no instance)."""
    key = connection_key(address, platform)
    instance_urn = (
        make_dataplatform_instance_urn(key.platform, instance) if instance else None
    )
    env = env.upper() if env else None
    existing, _ = graph.get_aspect_with_version(
        key.urn, DataPlatformConnectionInfoClass
    )
    if existing is not None and existing.aliasOf:
        raise RegistryAdminError(
            f"{key.namespace} is an alias of {existing.aliasOf}. Remove the alias "
            "first with `datahub platform-instance alias remove`."
        )
    restoring = _is_removed(graph, key.urn)
    # Decided by the same planner a recipe's run uses, and written only if no recipe
    # changed the claim since it was read; a version conflict decides again.
    result = claim_manually(graph, key, instance_urn, env)
    plan = result.plan
    if plan.transition == Transition.REJECTED:
        raise RegistryAdminError(
            f"{plan.rejected}. Run `datahub platform-instance unclaim` first."
        )
    if result.error is not None:
        raise RegistryAdminError(
            f"DataHub refused the claim: {result.error}"
        ) from result.error
    claim = result.written or existing
    assert claim is not None
    if plan.unchanged and not restoring:
        return ManualClaimMade(key.namespace, instance_urn, claim, changed=False)
    if restoring:
        _restore(graph, key.urn, "to restore the claim")
    replaced = (
        existing if existing is not None and existing.origin != claim.origin else None
    )
    return ManualClaimMade(key.namespace, instance_urn, claim, replaced=replaced)


def unclaim_server(
    graph: AdminGraph, address: str, platform: Optional[str]
) -> ManualClaimRemoved:
    """Removes the manual claim at ADDRESS: hands it back to the recipes on it, or
    deletes it when none holds it."""
    key = connection_key(address, platform)
    existing, version = graph.get_aspect_with_version(
        key.urn, DataPlatformConnectionInfoClass
    )
    if existing is None:
        raise RegistryAdminError(f"{key.namespace} has no claim.")
    if existing.aliasOf:
        raise RegistryAdminError(
            f"{key.namespace} is an alias; remove it with "
            "`datahub platform-instance alias remove`."
        )
    if existing.origin != DataPlatformConnectionClaimOriginClass.MANUAL:
        raise RegistryAdminError(
            f"{key.namespace} is claimed by "
            f"{', '.join(claimants(existing)) or existing.origin}"
            ", not manually. Use `datahub platform-instance release` to take a pipeline "
            "off it."
        )
    if not claimants(existing):
        # No recipe holds it, so there is nobody to hand it back to. A retired manual
        # claim would block every recipe, so it is deleted.
        graph.hard_delete_entity(key.urn)
        aliases = [
            c.urn
            for c in graph.get_platform_instance_claims(include_soft_deleted=True) or []
            if c.info.aliasOf == key.urn
        ]
        return ManualClaimRemoved(
            key.namespace, existing, orphaned_aliases=len(aliases)
        )

    # Handed back in place: only the origin changes, so the recipes' claim, the
    # conflicts and the servers each recipe read are kept, and established is settled
    # as for any write. DataHub accepts a write that lowers a claim's precedence only
    # when it is marked as this hand-back and changes nothing else.
    handed_back = DataPlatformConnectionInfoClass.from_obj(existing.to_obj())
    handed_back.origin = DataPlatformConnectionClaimOriginClass.CONNECTOR
    settle_claim(handed_back, existing)
    mcp = MetadataChangeProposalWrapper(
        entityUrn=key.urn,
        aspect=handed_back,
        systemMetadata=SystemMetadataClass(properties={HAND_BACK_PROPERTY: "true"}),
    )
    # Refuses the write if a recipe changed the claim since it was read above.
    mcp.headers = {"If-Version-Match": version}
    try:
        graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
    except OperationalError as e:
        raise RegistryAdminError(
            f"DataHub refused to hand the claim of {key.namespace} back to "
            f"{', '.join(claimants(existing))}: {e}. It is still claimed manually; run "
            "unclaim again."
        ) from e
    return ManualClaimRemoved(key.namespace, existing, handed_back=handed_back)
