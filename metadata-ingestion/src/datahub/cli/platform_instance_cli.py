"""Inspect the platform instance registry: the connections connectors claimed, and the
instance a consumer (Spark, Tableau, LookML, ...) resolves for an address. Also removes
a pipeline from a claim when its recipe is gone."""

import json
from dataclasses import asdict, dataclass, field
from typing import Dict, List, Optional

import click

from datahub.configuration.common import OperationalError
from datahub.ingestion.connection_registry.claims import (
    Resolution as ClaimResolution,
    claimants,
    disagreeing,
    release_pipeline_claim,
    resolution as claim_resolution,
    server_identity,
)
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import (
    DataHubGraph,
    PlatformInstanceSnapshot,
    PlatformInstanceSnapshotEntry,
    get_default_graph,
)
from datahub.ingestion.graph.config import ClientMode
from datahub.metadata.schema_classes import (
    DataPlatformConnectionInfoClass,
    StatusClass,
)
from datahub.metadata.urns import DataPlatformInstanceUrn, DataPlatformUrn
from datahub.upgrade import upgrade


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


@dataclass(frozen=True)
class Resolution:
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


def _instance_id(instance_urn: Optional[str]) -> Optional[str]:
    if not instance_urn:
        return None
    return DataPlatformInstanceUrn.from_string(instance_urn).instance


def _stored_claim_row(graph: DataHubGraph, urn: str) -> Optional[ClaimRow]:
    info = graph.get_aspect(urn, DataPlatformConnectionInfoClass)
    if info is None:
        return None
    status = graph.get_aspect(urn, StatusClass)
    return _claim_row(urn, info, deleted=bool(status and status.removed))


def _claim_row(
    urn: str, info: DataPlatformConnectionInfoClass, deleted: bool
) -> ClaimRow:
    return ClaimRow(
        urn=urn,
        platform=DataPlatformUrn.from_string(info.platform).platform_name,
        namespace=info.connectionNamespace,
        instance=_instance_id(info.instance),
        env=str(info.env) if info.env is not None else None,
        state=str(info.state),
        origin=str(info.origin),
        claimed_by=claimants(info),
        fingerprints=server_identity(info),
        deleted=deleted,
        conflicts={p.pipeline: _instance_id(p.instance) for p in disagreeing(info)},
        resolution=claim_resolution(info).value,
    )


def _row_json(row: ClaimRow) -> Dict[str, object]:
    return {**asdict(row), "disputed": row.disputed, "conflicted": row.conflicted}


def list_claims(
    graph: DataHubGraph,
    platform: Optional[str] = None,
    claimed_by: Optional[str] = None,
    state: Optional[str] = None,
    include_deleted: bool = False,
    conflicted_only: bool = False,
) -> Optional[List[ClaimRow]]:
    """None when the server does not serve the platform instance registry."""
    stored = graph.get_platform_instance_claims(include_soft_deleted=include_deleted)
    if stored is None:
        return None
    rows = []
    for claim in stored:
        if claim.removed and not include_deleted:
            continue
        row = _claim_row(claim.urn, claim.info, deleted=claim.removed)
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
    graph: DataHubGraph, address: str, platform: Optional[str]
) -> Resolution:
    key = make_connection_key(address, platform)
    if key is None:
        return Resolution(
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
    return Resolution(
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
        return "This DataHub does not serve the platform instance registry."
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


@click.group("platform-instance")
def platform_instance() -> None:
    """Inspect the platform instance registry: which connector claimed which server."""


@platform_instance.command("list")
@click.option("--platform", help="Only claims for this platform, e.g. postgres.")
@click.option("--claimed-by", help="Only claims this pipeline name presents.")
@click.option(
    "--state",
    type=click.Choice(["ACTIVE", "RETIRED"], case_sensitive=False),
    help="Only claims in this state.",
)
@click.option(
    "--include-deleted",
    is_flag=True,
    help="Also list soft-deleted claims, which consumers ignore.",
)
@click.option(
    "--conflicted",
    is_flag=True,
    help="Only servers that recipes ingest with different platform instances, "
    "whether or not they still resolve.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["text", "json"]),
    default="text",
)
@upgrade.check_upgrade
def list_command(
    platform: Optional[str],
    claimed_by: Optional[str],
    state: Optional[str],
    include_deleted: bool,
    conflicted: bool,
    output_format: str,
) -> None:
    """List the connections connectors claimed, with their instance and state."""
    graph = get_default_graph(ClientMode.CLI)
    rows = list_claims(
        graph,
        platform=platform,
        claimed_by=claimed_by,
        state=state,
        include_deleted=include_deleted,
        conflicted_only=conflicted,
    )
    if rows is None:
        click.secho(
            "This DataHub does not serve the platform instance registry.", fg="red"
        )
        raise SystemExit(1)
    if output_format == "json":
        click.echo(json.dumps([_row_json(row) for row in rows], indent=2))
        return
    if not rows:
        click.echo("No claims found.")
        return
    for row in rows:
        _echo_claim(row)
        click.echo()


@platform_instance.command("resolve")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["text", "json"]),
    default="text",
)
@upgrade.check_upgrade
def resolve_command(address: str, platform: Optional[str], output_format: str) -> None:
    """Show the connection key for ADDRESS and the instance consumers resolve it to.

    ADDRESS is what the consumer sees: a host[:port], a URL, a JDBC URL or an
    OpenLineage namespace.
    """
    graph = get_default_graph(ClientMode.CLI)
    resolution = resolve_address(graph, address, platform)
    if output_format == "json":
        claim = _row_json(resolution.claim) if resolution.claim else None
        click.echo(json.dumps({**asdict(resolution), "claim": claim}, indent=2))
    else:
        _echo_resolution(resolution)
    if resolution.key is None:
        raise SystemExit(1)


def _echo_claim(row: ClaimRow) -> None:
    state_color = "green" if row.state == "ACTIVE" else "yellow"
    deleted = click.style("  (soft-deleted)", fg="red") if row.deleted else ""
    click.echo(click.style(row.namespace, bold=True) + deleted)
    click.echo(f"  instance      {row.instance or '-'}   env {row.env or '-'}")
    click.echo(
        f"  state         {click.style(row.state, fg=state_color)}   origin {row.origin}"
    )
    click.echo(f"  claimed by    {', '.join(row.claimed_by) or '-'}")
    for pipeline, instance in sorted(row.conflicts.items()):
        click.echo(f"  conflict      {pipeline} uses {instance or 'no instance'}")
    if row.conflicted:
        click.secho(
            "  not resolved  recipes disagree on the platform instance", fg="red"
        )
    elif row.disputed:
        click.secho(
            "  disputed      recipes disagree; the claim keeps resolving to "
            f"{row.instance or 'no instance'}",
            fg="yellow",
        )
    click.echo(f"  fingerprints  {', '.join(row.fingerprints) or '-'}")
    click.echo(click.style(f"  {row.urn}", dim=True))


def _echo_resolution(resolution: Resolution) -> None:
    if resolution.key is None:
        click.secho(resolution.verdict, fg="red")
        return
    click.echo(f"namespace  {resolution.namespace}")
    click.echo(f"key        {resolution.key}")
    click.echo()
    if resolution.claim is not None:
        _echo_claim(resolution.claim)
    else:
        click.echo("claim      none")
    click.echo()
    color = "green" if resolution.in_snapshot else "yellow"
    click.secho(resolution.verdict, fg=color)
    if resolution.server_normalizer_version is not None:
        click.secho(
            f"Warning: the server builds keys with normalizer version "
            f"{resolution.server_normalizer_version}, this CLI with {NORMALIZER_VERSION}, "
            "so the key above may not match. Use a CLI of the server's version.",
            fg="yellow",
        )


def _normalizer_mismatch(snapshot: Optional[PlatformInstanceSnapshot]) -> Optional[int]:
    version = snapshot.get("normalizerVersion") if snapshot else None
    return version if version is not None and version != NORMALIZER_VERSION else None


class ReleaseError(Exception):
    """A release that cannot be made; the message says why."""


def release_pipeline(
    graph: DataHubGraph, address: str, pipeline: str, platform: Optional[str]
) -> str:
    """Removes PIPELINE from the claim at ADDRESS. Returns what changed."""
    key = make_connection_key(address, platform)
    if key is None:
        # The address is not echoed: a JDBC URL may carry credentials.
        raise ReleaseError(
            "No connection key can be built from this address. Pass --platform for a "
            "bare host."
        )
    existing = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    if existing is None:
        raise ReleaseError(f"{key.namespace} has no claim.")
    before = _claim_row(key.urn, existing, deleted=False)
    if pipeline not in before.claimed_by and pipeline not in before.conflicts:
        listed = before.claimed_by + sorted(before.conflicts)
        raise ReleaseError(
            f"{pipeline} is not on the claim of {key.namespace}. Pipelines on it: "
            f"{', '.join(listed) or 'none'}."
        )
    try:
        released = release_pipeline_claim(graph, key.urn, pipeline)
    except OperationalError as e:
        raise ReleaseError(f"DataHub refused the release: {e}") from e
    if released is None:
        raise ReleaseError(f"{pipeline} left the claim of {key.namespace} meanwhile.")
    return _describe_release(
        pipeline, before, _claim_row(key.urn, released, deleted=False)
    )


def _describe_release(pipeline: str, before: ClaimRow, after: ClaimRow) -> str:
    role = "a conflict on" if pipeline in before.conflicts else "a claimant of"
    lines = [f"Removed {pipeline}, {role} {after.namespace}."]
    if after.state != before.state:
        lines.append(
            "No pipeline holds the claim any more, so it is retired; the next recipe "
            "that reaches the server with an instance claims it."
        )
    if after.disputed:
        others = ", ".join(
            f"{p} uses {i or 'no instance'}" for p, i in sorted(after.conflicts.items())
        )
        outcome = (
            "consumers do not resolve the server"
            if after.conflicted
            else f"the claim keeps resolving to {after.instance or 'no instance'}"
        )
        lines.append(
            f"Recipes still disagree on the platform instance ({others}); {outcome}."
        )
    elif before.conflicted:
        lines.append(
            "Recipes no longer disagree on the platform instance, so consumers resolve "
            "the server again."
        )
    elif before.disputed:
        lines.append("Recipes no longer disagree on the platform instance.")
    lines.append(
        f"If {pipeline} still runs and reaches this server, its next run adds it back."
    )
    return "\n".join(lines)


@platform_instance.command("release")
@click.argument("address")
@click.option(
    "--pipeline",
    required=True,
    help="Pipeline name to remove from the claim, as `list` shows it.",
)
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def release_command(address: str, pipeline: str, platform: Optional[str]) -> None:
    """Remove a pipeline from the claim at ADDRESS.

    A recipe's own run does this when it stops ingesting a server. Use it for a recipe
    that was deleted without a last run: otherwise it stays on the claim, and if it
    disagreed on the platform instance, the server never resolves again.
    """
    graph = get_default_graph(ClientMode.CLI)
    try:
        message = release_pipeline(graph, address, pipeline, platform)
    except ReleaseError as e:
        click.secho(str(e), fg="red")
        raise SystemExit(1) from e
    click.echo(message)
    click.echo(
        "Consumers see the change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )
