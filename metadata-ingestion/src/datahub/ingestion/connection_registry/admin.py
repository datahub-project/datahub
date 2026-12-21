"""Operator actions on the platform instance registry: list claims, explain how an
address resolves, and take a pipeline off a claim. The `datahub platform-instance` CLI
is a thin layer over these; they return plain results and raise RegistryAdminError
with a message fit to show the operator."""

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from typing import Dict, Iterator, List, Optional, Protocol, Sequence

import requests

from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimListing,
    PlatformInstanceListedClaim,
    PlatformInstanceRunResult,
    PlatformInstanceSnapshot,
    PlatformInstanceSnapshotEntry,
)

NO_REGISTRY = "This DataHub does not serve the platform instance registry."

# The address is never echoed back: a JDBC URL may carry credentials.
NO_KEY = (
    "No connection key can be built from this address. Pass --platform for a bare host."
)


class AdminGraph(Protocol):
    """The part of ``DataHubGraph`` the registry actions use."""

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]: ...

    def list_platform_instance_claims(
        self,
        pipeline: Optional[str] = None,
        platforms: Optional[Sequence[str]] = None,
        include_removed: bool = False,
    ) -> Optional[PlatformInstanceClaimListing]: ...

    def release_platform_instance_pipeline(
        self,
        pipeline: str,
        connections: Optional[List[str]] = None,
        dry_run: bool = False,
    ) -> Optional[PlatformInstanceRunResult]: ...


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
    # What consumers do with the claim: RESOLVES, RESOLVES_DISPUTED, CONFLICTED or
    # WITHDRAWN, as GMS decides it. The CLI never decides it itself.
    resolution: str = "RESOLVES"

    @property
    def disputed(self) -> bool:
        """Recipes disagree on the instance (no instance counts as one)."""
        return self.resolution in ("RESOLVES_DISPUTED", "CONFLICTED")

    @property
    def conflicted(self) -> bool:
        """The disagreement keeps consumers from resolving the claim."""
        return self.resolution == "CONFLICTED"

    def to_json(self) -> Dict[str, object]:
        return {
            **asdict(self),
            "disputed": self.disputed,
            "conflicted": self.conflicted,
        }


@dataclass(frozen=True)
class ClaimList:
    rows: List[ClaimRow]
    # False when the token may not read every claim, so rows can be missing.
    complete: bool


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


def claim_row(claim: PlatformInstanceListedClaim) -> ClaimRow:
    return ClaimRow(
        urn=claim["urn"],
        platform=claim["platform"],
        namespace=claim.get("namespace") or "",
        instance=claim.get("instance"),
        env=claim.get("env"),
        state=claim["state"],
        origin=claim["origin"],
        claimed_by=list(claim.get("claimedBy", [])),
        fingerprints=list(claim.get("server", [])),
        deleted=bool(claim.get("removed")),
        conflicts={
            c["pipeline"]: c.get("instance") for c in claim.get("conflicts", [])
        },
        resolution=claim["resolution"],
    )


def _listing(
    graph: AdminGraph,
    pipeline: Optional[str] = None,
    platforms: Optional[Sequence[str]] = None,
    include_removed: bool = False,
) -> PlatformInstanceClaimListing:
    listing = graph.list_platform_instance_claims(
        pipeline=pipeline, platforms=platforms, include_removed=include_removed
    )
    if listing is None:
        raise RegistryAdminError(NO_REGISTRY)
    return listing


def _stored_claim_row(graph: AdminGraph, key: ConnectionKey) -> Optional[ClaimRow]:
    # The listing filters by platform, not by connection: an operator command reads
    # one platform's claims and picks this one.
    for claim in _listing(graph, platforms=[key.platform], include_removed=True)[
        "claims"
    ]:
        if claim["urn"] == key.urn:
            return claim_row(claim)
    return None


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
) -> ClaimList:
    listing = _listing(
        graph,
        pipeline=claimed_by,
        platforms=[platform.lower()] if platform else None,
        include_removed=include_deleted,
    )
    rows = []
    for claim in listing["claims"]:
        row = claim_row(claim)
        if conflicted_only and not row.disputed:
            continue
        if state and row.state != state.upper():
            continue
        rows.append(row)
    return ClaimList(
        rows=sorted(rows, key=lambda r: (r.platform, r.namespace)),
        complete=listing.get("complete", True),
    )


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
    snapshot = graph.get_platform_instance_snapshot([key.platform])
    claim = _stored_claim_row(graph, key) if snapshot is not None else None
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
    if claim is not None and claim.resolution == "WITHDRAWN":
        return (
            "The recipe that held this claim dropped its platform instance, so "
            "consumers build URNs without one, as they would with no claim."
        )
    if claim is not None and claim.deleted:
        return (
            "The claim is soft-deleted: consumers ignore it and connectors do not "
            "recreate it. Hard-delete it to let the next run claim the address again."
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
    before = _stored_claim_row(graph, key)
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
            "DataHub refused the release: "
            + "; ".join(f.get("reason") or "no reason given" for f in result["failed"])
        )
    if not result.get("released") and not result.get("retired"):
        raise RegistryAdminError(
            f"{pipeline} left the claim of {key.namespace} meanwhile."
        )
    after = _stored_claim_row(graph, key)
    if after is None:
        raise RegistryAdminError(f"The claim of {key.namespace} is gone.")
    return ReleaseResult(pipeline=pipeline, before=before, after=after)
