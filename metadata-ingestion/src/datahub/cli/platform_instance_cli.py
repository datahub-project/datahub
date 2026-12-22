"""Inspect the platform instance registry: the connections connectors claimed, and the
instance a consumer (Spark, Tableau, LookML, ...) resolves for an address. Also removes
a pipeline from a claim when its recipe is gone, and lets an admin claim a server."""

import json
from datetime import datetime, timezone
from typing import Callable, NoReturn, Optional

import click

from datahub.ingestion.connection_registry.admin import (
    AddressResolution,
    AdminGraph,
    RegistryAdminError,
    add_alias,
    claim_server,
    list_claims,
    release_pipeline,
    remove_alias,
    resolve_address,
    unclaim_server,
)
from datahub.ingestion.connection_registry.namespace import NORMALIZER_VERSION
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimChange,
    PlatformInstanceClaimParticipant,
    PlatformInstanceListedClaim,
    get_default_graph,
)
from datahub.ingestion.graph.config import ClientMode
from datahub.upgrade import upgrade


def _fail(error: RegistryAdminError) -> NoReturn:
    click.secho(str(error), fg="red")
    raise SystemExit(1) from error


@click.group("platform-instance")
def platform_instance() -> None:
    """Inspect the platform instance registry: which connector claimed which server."""


@platform_instance.command("list")
@click.option("--platform", help="Only claims for this platform, e.g. postgres.")
@click.option("--claimed-by", help="Only claims this pipeline name presents.")
@click.option(
    "--state",
    type=click.Choice(["ACTIVE", "RETIRED", "WITHDRAWN"], case_sensitive=False),
    help="Only claims in this state.",
)
@click.option(
    "--include-deleted",
    is_flag=True,
    help="Also list soft-deleted claims, which consumers ignore. Needs the Manage "
    "Metadata Ingestion privilege.",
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
    try:
        listing = list_claims(
            graph,
            platform=platform,
            claimed_by=claimed_by,
            state=state,
            include_deleted=include_deleted,
            conflicted_only=conflicted,
        )
    except RegistryAdminError as e:
        _fail(e)
    if not listing.get("complete", True):
        click.secho(
            "This token may not read every claim, so some may be missing.",
            fg="yellow",
            err=True,
        )
    claims = listing["claims"]
    if output_format == "json":
        click.echo(json.dumps(claims, indent=2))
        return
    if not claims:
        click.echo("No claims found.")
        return
    for claim in claims:
        _echo_claim(claim)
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
        key = resolution.key
        click.echo(
            json.dumps(
                {
                    "namespace": key.namespace if key else None,
                    "key": key.id if key else None,
                    "urn": key.urn if key else None,
                    "claim": resolution.claim,
                    "resolved": resolution.resolved,
                    "verdict": resolution.verdict,
                    "serverNormalizerVersion": resolution.server_normalizer_version,
                },
                indent=2,
            )
        )
    else:
        _echo_resolution(resolution)
    if resolution.key is None:
        raise SystemExit(1)


def _participant_detail(participant: PlatformInstanceClaimParticipant) -> str:
    day = datetime.fromtimestamp(participant["lastReportedAt"] / 1000, tz=timezone.utc)
    detail = [f"last reported {day:%Y-%m-%d}"]
    if participant["fingerprints"]:
        detail.append(f"server {', '.join(participant['fingerprints'])}")
    return f" ({', '.join(detail)})"


def _echo_claim(claim: PlatformInstanceListedClaim) -> None:
    instance = claim.get("instance") or "no instance"
    state_color = "green" if claim["state"] == "ACTIVE" else "yellow"
    deleted = click.style("  (soft-deleted)", fg="red") if claim.get("removed") else ""
    click.echo(click.style(claim.get("namespace") or "", bold=True) + deleted)
    if claim.get("aliasOf"):
        click.echo(f"  alias of      {claim['aliasOf']}")
    click.echo(f"  instance      {instance}   env {claim.get('env') or '-'}")
    click.echo(
        f"  state         {click.style(claim['state'], fg=state_color)}   "
        f"origin {claim['origin']}"
    )
    holders = [p for p in claim["participants"] if p["holds"]]
    # Recipes on a claim with no instance reach the server without claiming it.
    label = "claimed by" if claim.get("instance") else "reached by"
    if not holders:
        click.echo(f"  {label}    -")
    for holder in holders:
        click.echo(f"  {label}    {holder['pipeline']}{_participant_detail(holder)}")
    for other in claim["participants"]:
        if not other["holds"]:
            click.echo(
                f"  conflict      {other['pipeline']} uses "
                f"{other.get('instance') or 'no instance'}{_participant_detail(other)}"
            )
    if claim["resolution"] == "CONFLICTED":
        click.secho(
            "  not resolved  recipes disagree on the platform instance", fg="red"
        )
    elif claim["resolution"] == "RESOLVES_DISPUTED":
        click.secho(
            f"  disputed      recipes disagree; the claim keeps resolving to {instance}",
            fg="yellow",
        )
    elif claim["resolution"] == "WITHDRAWN":
        reason = (
            "the connection it is an alias of has no claim that resolves"
            if claim.get("aliasOf")
            else "no recipe on it sets a platform instance"
        )
        click.secho(f"  not resolved  {reason}", fg="yellow")
    click.echo(click.style(f"  {claim['urn']}", dim=True))


def _echo_resolution(resolution: AddressResolution) -> None:
    if resolution.key is None:
        click.secho(resolution.verdict, fg="red")
        return
    click.echo(f"namespace  {resolution.key.namespace}")
    click.echo(f"key        {resolution.key.id}")
    click.echo()
    if resolution.claim is not None:
        _echo_claim(resolution.claim)
    else:
        click.echo("claim      none")
    click.echo()
    color = "green" if resolution.resolved is not None else "yellow"
    click.secho(resolution.verdict, fg=color)
    if resolution.server_normalizer_version is not None:
        click.secho(
            f"Warning: the server builds keys with normalizer version "
            f"{resolution.server_normalizer_version}, this CLI with {NORMALIZER_VERSION}, "
            "so the key above may not match. Use a CLI of the server's version.",
            fg="yellow",
        )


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
    that was deleted without a last run: otherwise it stays on the claim. When it was the
    last recipe holding the claim, recipes that disagreed with it take the claim over if
    they agree with each other.
    """
    graph = get_default_graph(ClientMode.CLI)
    try:
        claim = release_pipeline(graph, address, pipeline, platform)
    except RegistryAdminError as e:
        _fail(e)
    click.echo(
        f"Removed {pipeline}. If it still runs and reaches this server, its next run "
        "adds it back."
    )
    _echo_result(claim)


def _echo_result(claim: Optional[PlatformInstanceListedClaim]) -> None:
    """The claim as a write left it."""
    if claim is not None:
        click.echo("The claim is now:")
        click.echo()
        _echo_claim(claim)
        click.echo()
    click.echo(
        "Consumers see a change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )


def _run_change(action: Callable[[AdminGraph], PlatformInstanceClaimChange]) -> None:
    graph = get_default_graph(ClientMode.CLI)
    try:
        change = action(graph)
    except RegistryAdminError as e:
        _fail(e)
    if change["outcome"].get("status") == "UNCHANGED":
        click.echo("Nothing to change.")
    _echo_result(change["claim"])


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
    _run_change(lambda graph: add_alias(graph, address, target, platform))


@alias.command("remove")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def alias_remove_command(address: str, platform: Optional[str]) -> None:
    """Remove the alias at ADDRESS. Claims made by connectors are left alone."""
    _run_change(lambda graph: remove_alias(graph, address, platform))


@platform_instance.command("claim")
@click.argument("address")
@click.option("--instance", help="Platform instance the server's datasets use.")
@click.option(
    "--no-instance",
    is_flag=True,
    help="State that the server's datasets have no platform instance.",
)
@click.option(
    "--env",
    help="Env for consumers whose env is only a default, e.g. PROD. Optional.",
)
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def claim_command(
    address: str,
    instance: Optional[str],
    no_instance: bool,
    env: Optional[str],
    platform: Optional[str],
) -> None:
    """Claim the server at ADDRESS manually.

    A manual claim wins over what recipes claim and resolves even when recipes disagree
    on the instance. Use it for a server whose connector cannot reach DataHub, or one
    you know is right despite a conflict. `unclaim` removes it.
    """
    if bool(instance) == no_instance:
        raise click.UsageError("Pass exactly one of --instance or --no-instance.")
    _run_change(lambda graph: claim_server(graph, address, instance, env, platform))


@platform_instance.command("unclaim")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def unclaim_command(address: str, platform: Optional[str]) -> None:
    """Remove the manual claim at ADDRESS.

    Recipes that use the claim's instance get it back as their own claim; if none does
    but the recipes on it agree on another instance, it becomes theirs. Otherwise it is
    withdrawn: the address and its aliases resolve to nothing until the next recipe
    claims the server. Claims made by recipes are left alone: see `release`.
    """
    _run_change(lambda graph: unclaim_server(graph, address, platform))
