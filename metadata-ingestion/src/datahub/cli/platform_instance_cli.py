"""Inspect the platform instance registry: the connections connectors claimed, and the
instance a consumer (Spark, Tableau, LookML, ...) resolves for an address."""

import json
from dataclasses import asdict, dataclass
from typing import Callable, List, Optional

import click

from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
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
    DataPlatformConnectionClaimOriginClass,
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
    fingerprints: List[str]
    deleted: bool
    # The connection this address is an alias of; it resolves to that claim's instance.
    alias_of: Optional[str] = None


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
        claimed_by=list(info.claimedBy),
        fingerprints=list(info.fingerprints),
        deleted=deleted,
        alias_of=info.aliasOf,
    )


def list_claims(
    graph: DataHubGraph,
    platform: Optional[str] = None,
    claimed_by: Optional[str] = None,
    state: Optional[str] = None,
    include_deleted: bool = False,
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
        if claimed_by and claimed_by not in row.claimed_by:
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
    if claim is not None and claim.deleted:
        return (
            "The claim is soft-deleted: consumers ignore it and connectors do not "
            "recreate it. Hard-delete it to let the next run claim the address again."
        )
    if claim is not None and claim.alias_of:
        return (
            f"This address is an alias of {claim.alias_of}, which resolves to nothing: "
            "that claim is missing or soft-deleted, or GMS has not refreshed its claim "
            "cache yet."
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
    )
    if rows is None:
        click.secho(
            "This DataHub does not serve the platform instance registry.", fg="red"
        )
        raise SystemExit(1)
    if output_format == "json":
        click.echo(json.dumps([asdict(row) for row in rows], indent=2))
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
        click.echo(json.dumps(asdict(resolution), indent=2))
    else:
        _echo_resolution(resolution)
    if resolution.key is None:
        raise SystemExit(1)


def _echo_claim(row: ClaimRow) -> None:
    state_color = "green" if row.state == "ACTIVE" else "yellow"
    deleted = click.style("  (soft-deleted)", fg="red") if row.deleted else ""
    click.echo(click.style(row.namespace, bold=True) + deleted)
    if row.alias_of:
        click.echo(f"  alias of      {row.alias_of}")
        click.echo(click.style(f"  {row.urn}", dim=True))
        return
    click.echo(f"  instance      {row.instance or '-'}   env {row.env or '-'}")
    click.echo(
        f"  state         {click.style(row.state, fg=state_color)}   origin {row.origin}"
    )
    click.echo(f"  claimed by    {', '.join(row.claimed_by) or '-'}")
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


class AliasError(Exception):
    """An alias that cannot be added or removed; the message says why."""


def _key_or_raise(address: str, platform: Optional[str]) -> ConnectionKey:
    key = make_connection_key(address, platform)
    if key is None:
        raise AliasError(
            f"No connection key can be built from {address!r}. Pass --platform for a "
            "bare host."
        )
    return key


def add_alias(
    graph: DataHubGraph, address: str, target: str, platform: Optional[str]
) -> str:
    """Makes ADDRESS resolve to whatever TARGET's claim resolves to. Returns what changed."""
    key = _key_or_raise(address, platform)
    target_key = _key_or_raise(target, platform or key.platform)
    if target_key.platform != key.platform:
        raise AliasError(
            f"{key.namespace} and {target_key.namespace} are different platforms."
        )
    if target_key.id == key.id:
        raise AliasError(f"Both addresses normalize to {key.namespace}.")

    target_info = graph.get_aspect(target_key.urn, DataPlatformConnectionInfoClass)
    if target_info is None:
        raise AliasError(
            f"{target_key.namespace} is not claimed. Name the address a connector "
            "claimed: see `datahub platform-instance list`."
        )
    if target_info.aliasOf:
        raise AliasError(
            f"{target_key.namespace} is itself an alias of {target_info.aliasOf}; "
            "name that connection instead."
        )
    target_status = graph.get_aspect(target_key.urn, StatusClass)
    if target_status is not None and target_status.removed:
        raise AliasError(f"The claim of {target_key.namespace} is soft-deleted.")

    existing, version = graph.get_aspect_with_version(
        key.urn, DataPlatformConnectionInfoClass
    )
    if existing is not None and not existing.aliasOf:
        raise AliasError(
            f"{key.namespace} is claimed in its own right, for "
            f"{_instance_id(existing.instance) or 'no instance'} by "
            f"{', '.join(existing.claimedBy) or existing.origin}. An alias cannot "
            "replace it."
        )
    status = graph.get_aspect(key.urn, StatusClass)
    restoring = status is not None and status.removed
    if existing is not None and existing.aliasOf == target_key.urn and not restoring:
        return f"{key.namespace} is already an alias of {target_key.namespace}."

    alias = DataPlatformConnectionInfoClass(
        platform=key.platform_urn,
        connectionNamespace=key.namespace,
        origin=DataPlatformConnectionClaimOriginClass.MANUAL,
        aliasOf=target_key.urn,
    )
    mcp = MetadataChangeProposalWrapper(entityUrn=key.urn, aspect=alias)
    # Refuses the write if a connector claimed the address since it was read above.
    mcp.headers = {"If-Version-Match": version}
    try:
        graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
        if restoring:
            graph.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=key.urn, aspect=StatusClass(removed=False)
                ),
                emit_mode=EmitMode.SYNC_PRIMARY,
            )
    except OperationalError as e:
        raise AliasError(f"DataHub refused the alias: {e}") from e

    if existing is not None and existing.aliasOf != target_key.urn:
        return (
            f"{key.namespace} is now an alias of {target_key.namespace} "
            f"(was {existing.aliasOf})."
        )
    return f"{key.namespace} is now an alias of {target_key.namespace}."


def remove_alias(graph: DataHubGraph, address: str, platform: Optional[str]) -> str:
    key = _key_or_raise(address, platform)
    existing = graph.get_aspect(key.urn, DataPlatformConnectionInfoClass)
    if existing is None:
        raise AliasError(f"{key.namespace} has no claim.")
    if not existing.aliasOf:
        raise AliasError(
            f"{key.namespace} is a claim, not an alias; this command only removes aliases."
        )
    # Hard-deleted, so a connector that later reaches the server here can claim it anew.
    graph.hard_delete_entity(key.urn)
    return f"{key.namespace} is no longer an alias of {existing.aliasOf}."


@platform_instance.group("alias")
def alias() -> None:
    """Make another address of a claimed server resolve to that server's instance.

    For an address a consumer connects through but no recipe uses, such as a load
    balancer or a DNS alias. The alias follows the server's claim: rename the
    instance in the recipe and the alias resolves to the new one.
    """


@alias.command("add")
@click.argument("address")
@click.option(
    "--to",
    "target",
    required=True,
    help="An address of the claimed server, as `list` shows it or as a recipe uses it.",
)
@click.option(
    "--platform",
    help="DataHub platform of the addresses, e.g. postgres. Needed for bare hosts.",
)
@upgrade.check_upgrade
def alias_add_command(address: str, target: str, platform: Optional[str]) -> None:
    """Make ADDRESS an alias of the server claimed at --to."""
    _run_alias(lambda graph: add_alias(graph, address, target, platform))


@alias.command("remove")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def alias_remove_command(address: str, platform: Optional[str]) -> None:
    """Remove the alias at ADDRESS. Claims made by connectors are left alone."""
    _run_alias(lambda graph: remove_alias(graph, address, platform))


def _run_alias(action: Callable[[DataHubGraph], str]) -> None:
    graph = get_default_graph(ClientMode.CLI)
    try:
        message = action(graph)
    except AliasError as e:
        click.secho(str(e), fg="red")
        raise SystemExit(1) from e
    click.echo(message)
    click.echo(
        "Consumers see the change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )
