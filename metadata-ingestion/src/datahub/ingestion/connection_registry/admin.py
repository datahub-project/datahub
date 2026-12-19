"""Operator actions on the platform instance registry: list claims, explain how an
address resolves, take a pipeline off a claim, claim a server by hand, and make another
address of a server an alias of its claim. The `datahub platform-instance` CLI
is a thin layer over these; they return plain results and raise RegistryAdminError
with a message fit to show the operator."""

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from typing import Dict, Iterator, List, Optional, Protocol, Sequence, Type

import requests

from datahub.emitter.mce_builder import Aspect, make_dataplatform_instance_urn
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    Resolution as ClaimResolution,
    claimants,
    disagreeing,
    resolution as claim_resolution,
)
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimOutcome,
    PlatformInstanceRunResult,
    PlatformInstanceSnapshot,
    PlatformInstanceSnapshotEntry,
    StoredConnectionClaim,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionInfoClass,
    StatusClass,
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

    def claim_platform_instance_manually(
        self, claim: ConnectionClaim
    ) -> Optional[PlatformInstanceClaimOutcome]: ...

    def unclaim_platform_instance(
        self, connection_urn: str
    ) -> Optional[PlatformInstanceClaimOutcome]: ...

    def add_platform_instance_alias(
        self, platform: str, namespace: str, alias_of: str
    ) -> Optional[PlatformInstanceClaimOutcome]: ...

    def remove_platform_instance_alias(
        self, connection_urn: str
    ) -> Optional[PlatformInstanceClaimOutcome]: ...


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


def _accepted(
    outcome: Optional[PlatformInstanceClaimOutcome], namespace: str, what: str
) -> PlatformInstanceClaimOutcome:
    """The server's outcome when it did what was asked; otherwise why not, as an error
    for the operator."""
    if outcome is None:
        raise RegistryAdminError(NO_REGISTRY)
    kind = outcome.get("outcome")
    if kind == "UNAUTHORIZED":
        raise RegistryAdminError(f"You are not allowed to update {namespace}.")
    if kind == "REJECTED_KEY":
        raise RegistryAdminError(
            f"DataHub normalizes {namespace} differently; upgrade the CLI to match it."
        )
    if kind == "DELETED":
        raise RegistryAdminError(
            f"DataHub refused {what}: {outcome.get('error') or 'the claim is soft-deleted'}."
        )
    if kind == "FAILED":
        raise RegistryAdminError(f"DataHub refused {what}: {outcome.get('error')}")
    if kind == "REJECTED":
        raise RegistryAdminError(f"{outcome.get('rejected')}.")
    return outcome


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
    before = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    with _needs_privilege():
        response = graph.add_platform_instance_alias(
            key.platform, key.namespace, target_key.urn
        )
    outcome = _accepted(response, key.namespace, "the alias")
    if outcome.get("unchanged"):
        return AliasAdded(key.namespace, target_key.namespace, changed=False)
    previous = before.aliasOf if before is not None else None
    return AliasAdded(
        key.namespace,
        target_key.namespace,
        previous_target=previous if previous and previous != target_key.urn else None,
    )


def remove_alias(
    graph: AdminGraph, address: str, platform: Optional[str]
) -> AliasRemoved:
    key = _alias_key(address, platform)
    before = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    if before is None:
        raise RegistryAdminError(f"{key.namespace} has no claim.")
    if not before.aliasOf:
        raise RegistryAdminError(
            f"{key.namespace} is a claim, not an alias; this command only removes aliases."
        )
    with _needs_privilege():
        response = graph.remove_platform_instance_alias(key.urn)
    _accepted(response, key.namespace, "the removal")
    return AliasRemoved(key.namespace, before.aliasOf)


def claim_server(
    graph: AdminGraph,
    address: str,
    instance: Optional[str],
    env: Optional[str],
    platform: Optional[str],
) -> ManualClaimMade:
    """Claims ADDRESS manually for INSTANCE (None: no instance). GMS decides with the
    planner a recipe's run uses."""
    key = connection_key(address, platform)
    instance_urn = (
        make_dataplatform_instance_urn(key.platform, instance) if instance else None
    )
    before = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    with _needs_privilege():
        response = graph.claim_platform_instance_manually(
            ConnectionClaim(
                key=key, instance=instance, env=env.upper() if env else None
            )
        )
    try:
        outcome = _accepted(response, key.namespace, "the claim")
    except RegistryAdminError as e:
        if before is not None and before.aliasOf:
            raise
        raise RegistryAdminError(
            f"{e} Run `datahub platform-instance unclaim` first if a manual claim is in "
            "the way."
        ) from e
    claim = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    if claim is None:
        raise RegistryAdminError(f"The claim of {key.namespace} is gone.")
    if outcome.get("unchanged"):
        return ManualClaimMade(key.namespace, instance_urn, claim, changed=False)
    replaced = before if before is not None and before.origin != claim.origin else None
    return ManualClaimMade(key.namespace, instance_urn, claim, replaced=replaced)


def unclaim_server(
    graph: AdminGraph, address: str, platform: Optional[str]
) -> ManualClaimRemoved:
    """Removes the manual claim at ADDRESS: GMS hands it back to the recipes on it, or
    withdraws it when none holds it."""
    key = connection_key(address, platform)
    before = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    if before is None:
        raise RegistryAdminError(f"{key.namespace} has no claim.")
    if before.aliasOf:
        raise RegistryAdminError(
            f"{key.namespace} is an alias; remove it with "
            "`datahub platform-instance alias remove`."
        )
    if before.origin != DataPlatformConnectionClaimOriginClass.MANUAL:
        raise RegistryAdminError(
            f"{key.namespace} is claimed by "
            f"{', '.join(claimants(before)) or before.origin}"
            ", not manually. Use `datahub platform-instance release` to take a pipeline "
            "off it."
        )
    with _needs_privilege():
        response = graph.unclaim_platform_instance(key.urn)
    _accepted(response, key.namespace, "the unclaim")
    if claimants(before):
        return ManualClaimRemoved(
            key.namespace,
            before,
            handed_back=graph.get_aspect(key.urn, DataPlatformConnectionInfoClass),
        )
    aliases = [
        c.urn
        for c in graph.get_platform_instance_claims(include_soft_deleted=True) or []
        if c.info.aliasOf == key.urn
    ]
    return ManualClaimRemoved(key.namespace, before, orphaned_aliases=len(aliases))
