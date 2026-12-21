"""Inspect the platform instance registry: the connections connectors claimed, and the
instance a consumer (Spark, Tableau, LookML, ...) resolves for an address. Also removes
a pipeline from a claim when its recipe is gone."""

import json
from typing import NoReturn, Optional

import click

from datahub.ingestion.connection_registry.admin import (
    AddressResolution,
    ClaimRow,
    RegistryAdminError,
    ReleaseResult,
    list_claims,
    release_pipeline,
    resolve_address,
)
from datahub.ingestion.connection_registry.namespace import NORMALIZER_VERSION
from datahub.ingestion.graph.client import get_default_graph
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
    try:
        claims = list_claims(
            graph,
            platform=platform,
            claimed_by=claimed_by,
            state=state,
            include_deleted=include_deleted,
            conflicted_only=conflicted,
        )
    except RegistryAdminError as e:
        _fail(e)
    if not claims.complete:
        click.secho(
            "This token may not read every claim, so some may be missing.",
            fg="yellow",
            err=True,
        )
    rows = claims.rows
    if output_format == "json":
        click.echo(json.dumps([row.to_json() for row in rows], indent=2))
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
        click.echo(json.dumps(resolution.to_json(), indent=2))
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


def _echo_resolution(resolution: AddressResolution) -> None:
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


def _describe_release(result: ReleaseResult) -> str:
    pipeline, before, after = result.pipeline, result.before, result.after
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
        result = release_pipeline(graph, address, pipeline, platform)
    except RegistryAdminError as e:
        _fail(e)
    click.echo(_describe_release(result))
    click.echo(
        "Consumers see the change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )
