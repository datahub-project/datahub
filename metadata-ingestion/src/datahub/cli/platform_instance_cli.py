"""Inspect the platform instance registry: the connections connectors claimed, and the
instance a consumer (Spark, Tableau, LookML, ...) resolves for an address. Also removes
a pipeline from a claim when its recipe is gone, and lets an admin claim a server."""

import json
from typing import Callable, NoReturn, Optional

import click

from datahub.ingestion.connection_registry.admin import (
    AddressResolution,
    AdminGraph,
    AliasAdded,
    AliasRemoved,
    ClaimRow,
    ManualClaimMade,
    ManualClaimRemoved,
    RegistryAdminError,
    ReleaseResult,
    add_alias,
    claim_server,
    instance_id,
    list_claims,
    release_pipeline,
    remove_alias,
    resolve_address,
    unclaim_server,
)
from datahub.ingestion.connection_registry.claims import (
    Resolution as ClaimResolution,
    claimants,
    disagreeing,
    resolution as claim_resolution,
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
    try:
        rows = list_claims(
            graph,
            platform=platform,
            claimed_by=claimed_by,
            state=state,
            include_deleted=include_deleted,
            conflicted_only=conflicted,
        )
    except RegistryAdminError as e:
        _fail(e)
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
    if row.alias_of:
        click.echo(f"  alias of      {row.alias_of}")
        click.echo(click.style(f"  {row.urn}", dim=True))
        return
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
    _run_write(
        lambda graph: _describe_alias_added(add_alias(graph, address, target, platform))
    )


@alias.command("remove")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def alias_remove_command(address: str, platform: Optional[str]) -> None:
    """Remove the alias at ADDRESS. Claims made by connectors are left alone."""
    _run_write(
        lambda graph: _describe_alias_removed(remove_alias(graph, address, platform))
    )


def _run_write(action: Callable[[AdminGraph], str]) -> None:
    graph = get_default_graph(ClientMode.CLI)
    try:
        message = action(graph)
    except RegistryAdminError as e:
        _fail(e)
    click.echo(message)
    click.echo(
        "Consumers see the change once GMS refreshes its claim cache; check with "
        "`datahub platform-instance resolve`."
    )


def _describe_alias_added(result: AliasAdded) -> str:
    if not result.changed:
        return f"{result.namespace} is already an alias of {result.target_namespace}."
    if result.previous_target is not None:
        return (
            f"{result.namespace} is now an alias of {result.target_namespace} "
            f"(was {result.previous_target})."
        )
    return f"{result.namespace} is now an alias of {result.target_namespace}."


def _describe_alias_removed(result: AliasRemoved) -> str:
    return f"{result.namespace} is no longer an alias of {result.target}."


def _describe_instance(instance_urn: Optional[str]) -> str:
    return instance_id(instance_urn) or "no instance"


def _describe_claim_made(result: ManualClaimMade) -> str:
    if not result.changed:
        return (
            f"{result.namespace} already has a manual claim for "
            f"{_describe_instance(result.instance_urn)}."
        )
    lines = [
        f"{result.namespace} is now claimed manually for "
        f"{_describe_instance(result.instance_urn)}."
    ]
    replaced = result.replaced
    if replaced is not None:
        lines.append(
            f"It replaces the claim {', '.join(claimants(replaced)) or replaced.origin} "
            f"made for {_describe_instance(replaced.instance)}. Recipes can no longer "
            "change it; `unclaim` hands it back to them."
        )
    if disagreeing(result.claim):
        others = ", ".join(
            f"{c.pipeline} uses {_describe_instance(c.instance)}"
            for c in disagreeing(result.claim)
        )
        lines.append(
            f"Recipes that use another instance: {others}. Consumers resolve the "
            "manual claim anyway."
        )
    return "\n".join(lines)


def _describe_claim_removed(result: ManualClaimRemoved) -> str:
    handed_back = result.handed_back
    if handed_back is None:
        lines = [
            f"Removed the manual claim of {result.namespace}. The next recipe that "
            "reaches the server with an instance claims it."
        ]
        if result.orphaned_aliases:
            lines.append(
                f"{result.orphaned_aliases} alias(es) of it resolve to nothing until "
                "then."
            )
        return "\n".join(lines)
    lines = [
        f"Removed the manual claim of {result.namespace}. It is the claim of "
        f"{', '.join(claimants(result.removed))} again, for "
        f"{_describe_instance(result.removed.instance)}."
    ]
    if claim_resolution(handed_back) == ClaimResolution.CONFLICTED:
        others = ", ".join(
            f"{c.pipeline} uses {_describe_instance(c.instance)}"
            for c in disagreeing(handed_back)
        )
        lines.append(
            f"Recipes disagree on the platform instance ({others}), so consumers do not "
            "resolve the server until they agree."
        )
    return "\n".join(lines)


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
    _run_write(
        lambda graph: _describe_claim_made(
            claim_server(graph, address, instance, env, platform)
        )
    )


@platform_instance.command("unclaim")
@click.argument("address")
@click.option(
    "--platform",
    help="DataHub platform of the address, e.g. postgres. Needed for a bare host.",
)
@upgrade.check_upgrade
def unclaim_command(address: str, platform: Optional[str]) -> None:
    """Remove the manual claim at ADDRESS.

    Recipes that use the claim's instance get it back as their own claim; recipes then
    manage it as usual. If no recipe uses that instance, the claim is removed with the
    recipes listed as disagreeing; the next recipe to run claims the server again.
    Claims made by recipes are left alone: see `release`.
    """
    _run_write(
        lambda graph: _describe_claim_removed(unclaim_server(graph, address, platform))
    )
