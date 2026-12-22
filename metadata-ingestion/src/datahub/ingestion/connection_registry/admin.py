"""Operator actions on the platform instance registry: list claims, explain how an
address resolves, and take a pipeline off a claim. GMS decides; these ask it, and raise
RegistryAdminError with a message fit to show the operator. The `datahub
platform-instance` CLI prints what they return."""

from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator, List, Optional, Protocol, Sequence

from datahub.ingestion.connection_registry.claim_report import is_authorization_error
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
    "No connection key can be built from this address. Pass --platform for a bare host, "
    "and note that some platforms (e.g. bigquery) never get one."
)

# Resolutions of a claim whose recipes disagree on the instance.
DISPUTED = ("RESOLVES_DISPUTED", "CONFLICTED")


class AdminGraph(Protocol):
    """The part of ``DataHubGraph`` the registry actions use."""

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]: ...

    def list_platform_instance_claims(
        self,
        pipeline: Optional[str] = None,
        platforms: Optional[Sequence[str]] = None,
        connection: Optional[str] = None,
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
    except Exception as e:
        if is_authorization_error(e):
            raise RegistryAdminError(
                "DataHub refused this: it needs the Manage Metadata Ingestion privilege."
            ) from e
        raise


@dataclass(frozen=True)
class AddressResolution:
    # The typed address is not kept: a JDBC URL may carry credentials, and this is printed.
    key: Optional[ConnectionKey]
    claim: Optional[PlatformInstanceListedClaim]
    # What consumers get for the address; None when it resolves to nothing.
    resolved: Optional[PlatformInstanceSnapshotEntry]
    verdict: str
    # Set when the server builds keys with other rules than this CLI, so keys may not match.
    server_normalizer_version: Optional[int] = None


def connection_key(address: str, platform: Optional[str]) -> ConnectionKey:
    key = make_connection_key(address, platform)
    if key is None:
        raise RegistryAdminError(NO_KEY)
    return key


def stored_claim(
    graph: AdminGraph, key: ConnectionKey
) -> Optional[PlatformInstanceListedClaim]:
    """The claim as stored now; None when there is none this token may read, or it is
    soft-deleted."""
    listing = graph.list_platform_instance_claims(connection=key.urn)
    if listing is None:
        raise RegistryAdminError(NO_REGISTRY)
    return next(iter(listing["claims"]), None)


def list_claims(
    graph: AdminGraph,
    platform: Optional[str] = None,
    claimed_by: Optional[str] = None,
    state: Optional[str] = None,
    include_deleted: bool = False,
    conflicted_only: bool = False,
) -> PlatformInstanceClaimListing:
    with _needs_privilege():
        listing = graph.list_platform_instance_claims(
            pipeline=claimed_by,
            platforms=[platform.lower()] if platform else None,
            include_removed=include_deleted,
        )
    if listing is None:
        raise RegistryAdminError(NO_REGISTRY)
    claims = [
        claim
        for claim in listing["claims"]
        if (not conflicted_only or claim["resolution"] in DISPUTED)
        and (not state or claim["state"] == state.upper())
    ]
    claims.sort(key=lambda claim: (claim["platform"], claim.get("namespace") or ""))
    return {**listing, "claims": claims}


def resolve_address(
    graph: AdminGraph, address: str, platform: Optional[str]
) -> AddressResolution:
    """How consumers resolve ADDRESS. An address no key can be built from is a result,
    not an error: its verdict says why."""
    key = make_connection_key(address, platform)
    if key is None:
        return AddressResolution(key=None, claim=None, resolved=None, verdict=NO_KEY)
    # The snapshot is what consumers read. The stored claim only explains it: a retired
    # claim past its TTL, for one, is still stored but no longer served.
    snapshot = graph.get_platform_instance_snapshot([key.platform])
    if snapshot is None:
        return AddressResolution(
            key=key, claim=None, resolved=None, verdict=NO_REGISTRY
        )
    resolved = next(
        (
            entry
            for entry in snapshot.get("entries", [])
            if entry.get("platform") == key.platform and entry.get("key") == key.id
        ),
        None,
    )
    claim = stored_claim(graph, key)
    version = snapshot.get("normalizerVersion")
    return AddressResolution(
        key=key,
        claim=claim,
        resolved=resolved,
        verdict=_verdict(resolved, claim),
        server_normalizer_version=version if version != NORMALIZER_VERSION else None,
    )


def _verdict(
    resolved: Optional[PlatformInstanceSnapshotEntry],
    claim: Optional[PlatformInstanceListedClaim],
) -> str:
    if resolved is not None:
        instance = resolved.get("instance")
        target = f"instance {instance!r}" if instance else "no platform instance"
        return (
            f"Consumers resolve this address to {target} (env {resolved.get('env')}), "
            "unless their own config maps it."
        )
    if claim is None:
        return (
            "No claim for this address, so consumers leave its platform instance unset. "
            "If a connector ingests this server under another address, compare with "
            "`datahub platform-instance list`; add --include-deleted there to see "
            "whether the claim was soft-deleted."
        )
    if claim["resolution"] == "CONFLICTED":
        return (
            "Recipes ingest this server with different platform instances, so "
            "consumers do not resolve it and build URNs as they would without the "
            "registry. Give every recipe the same platform_instance, or pin the server "
            "with a manual claim. See https://docs.datahub.com/docs/platform-instances/"
        )
    if claim["resolution"] == "WITHDRAWN":
        return (
            "No recipe on this claim sets a platform instance, so consumers build URNs "
            "without one, as they would with no claim."
        )
    return (
        "The claim is stored but not in the snapshot consumers read: GMS has not "
        "refreshed its claim cache yet, or no recipe has reported the claim for longer "
        "than GMS keeps retired claims."
    )


def release_pipeline(
    graph: AdminGraph, address: str, pipeline: str, platform: Optional[str]
) -> Optional[PlatformInstanceListedClaim]:
    """Takes PIPELINE off the claim at ADDRESS and returns the claim as it is afterwards.
    GMS decides and writes the change."""
    key = connection_key(address, platform)
    with _needs_privilege():
        result = graph.release_platform_instance_pipeline(pipeline, [key.urn])
    if result is None:
        raise RegistryAdminError(NO_REGISTRY)
    if result.get("unauthorized"):
        reasons = [
            reason for r in result["unauthorized"] if (reason := r.get("reason"))
        ]
        raise RegistryAdminError(
            f"You are not allowed to update the claim of {key.namespace}"
            + (f": {'; '.join(reasons)}." if reasons else ".")
        )
    if result.get("failed"):
        raise RegistryAdminError(
            "DataHub refused the release: "
            + "; ".join(f.get("reason") or "no reason given" for f in result["failed"])
        )
    claim = stored_claim(graph, key)
    if result.get("released") or result.get("retired"):
        return claim
    if claim is None:
        raise RegistryAdminError(f"{key.namespace} has no claim.")
    listed = [p["pipeline"] for p in claim["participants"]]
    raise RegistryAdminError(
        f"{pipeline} is not on the claim of {key.namespace}. Pipelines on it: "
        f"{', '.join(listed) or 'none'}."
    )
