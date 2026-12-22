"""Inspect the platform instance registry: the connections connectors claimed, and the
instance a consumer (Spark, Tableau, LookML, ...) resolves for an address. Also removes
a pipeline from a claim when its recipe is gone."""

import json
from datetime import datetime, timezone
from typing import NoReturn, Optional

import click

from datahub.ingestion.connection_registry.admin import (
    AddressResolution,
    RegistryAdminError,
    list_claims,
    release_pipeline,
    resolve_address,
)
from datahub.ingestion.connection_registry.namespace import NORMALIZER_VERSION
from datahub.ingestion.graph.client import (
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
        click.secho(
            "  not resolved  no recipe on it sets a platform instance", fg="yellow"
        )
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
        "adds it back. The claim is now:"
    )
    click.echo()
    if claim is not None:
        _echo_claim(claim)
    else:
        click.echo("none")
    click.echo()
    click.echo(
        "Consumers see the change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )
