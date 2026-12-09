import json
import logging
from pathlib import Path
from typing import Tuple

import click
from click_default_group import DefaultGroup
from ruamel.yaml import YAML

from datahub.api.entities.domain.domain import (
    Domain,
    assert_unique_sibling_name,
    find_domain_urns,
    validate_parent_domain,
)
from datahub.cli.specific.dataproduct_cli import (
    _abort_if_non_existent_urn,
    _get_owner_urn,
)
from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import make_domain_urn, validate_ownership_type
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.graph.client import DataHubGraph, get_default_graph
from datahub.ingestion.graph.config import ClientMode
from datahub.metadata.schema_classes import (
    DomainPropertiesClass,
    OwnerClass,
    OwnershipTypeClass,
)
from datahub.specific.domain import DomainPatchBuilder
from datahub.upgrade import upgrade

logger = logging.getLogger(__name__)


@click.group(cls=DefaultGroup, default="upsert")
def domain() -> None:
    """A group of commands to interact with the Domain entity in DataHub."""


def _mutate(file: Path, upsert: bool) -> None:
    with get_default_graph(ClientMode.CLI) as graph:
        try:
            loaded = Domain.from_yaml(Path(file), graph)
        except ValueError as e:
            raise click.ClickException(str(e)) from e
        try:
            loaded.emit(graph, upsert=upsert)
            click.secho(f"Update succeeded for urn {loaded.urn}.", fg="green")
        except ValueError as e:
            raise click.ClickException(str(e)) from e
        except Exception as e:
            # Exit non-zero so CI/GitOps pipelines see a failed apply.
            raise click.ClickException(
                f"Update failed for id {loaded.id} due to {e}"
            ) from e


@domain.command(name="upsert")
@click.option("-f", "--file", required=True, type=click.Path(exists=True))
@upgrade.check_upgrade
def upsert(file: Path) -> None:
    """Create a Domain, or change only the name, description and parent the YAML
    sets on an existing one. Owners and links in the YAML replace the existing
    ones rather than being merged with them."""
    _mutate(file, upsert=True)


@domain.command(name="update")
@click.option("-f", "--file", required=True, type=click.Path(exists=True))
@upgrade.check_upgrade
def update(file: Path) -> None:
    """Create a Domain, or replace its properties with the YAML's: an omitted
    description or parent is cleared, the name is kept unless the YAML sets
    display_name, and the created stamp and custom properties are kept. Owners
    and links are replaced if the YAML sets them and left as they are otherwise;
    use upsert for partial updates."""
    _mutate(file, upsert=False)


@domain.command(name="get")
@click.option("--urn", required=True, type=str)
@click.option("--to-file", required=False, type=str)
@upgrade.check_upgrade
def get(urn: str, to_file: str) -> None:
    """Print a Domain from DataHub as JSON; optionally write a YAML copy."""
    urn = make_domain_urn(urn)
    with get_default_graph(ClientMode.CLI) as graph:
        if not graph.exists(urn):
            raise click.ClickException(f"Domain {urn} does not exist")
        loaded: Domain = Domain.from_datahub(graph=graph, id=urn)
        click.secho(
            json.dumps(
                loaded.model_dump(exclude_unset=True, exclude_none=True), indent=2
            )
        )
        if to_file:
            loaded.to_yaml(Path(to_file))
            click.secho(f"Domain yaml written to {to_file}", fg="green")


def _error_text(e: Exception) -> str:
    # Rest.li calls such as delete_references_to_urn put a generic text in
    # .message and the server's response body in .info.
    if isinstance(e, OperationalError):
        reason = e.info.get("message") or e.info.get("error")
        return f"{e.message}: {reason}" if reason else e.message
    return str(e)


@domain.command(name="delete")
@click.option(
    "--urn", required=False, type=str, help="The urn for the domain to delete"
)
@click.option(
    "-f",
    "--file",
    required=False,
    type=click.Path(exists=True),
    help="A YAML file describing the domain to delete",
)
@upgrade.check_upgrade
def delete(urn: str, file: Path) -> None:
    """Delete a Domain and remove references to it.

    Always a hard delete: the domain entity has no ``status`` aspect, so it
    cannot be soft-deleted. Like the UI, refuses a domain with child domains.
    """
    if not urn and not file:
        click.secho("Must provide either an urn or a file to delete a domain", fg="red")
        raise click.Abort()

    if urn:
        domain_urn = make_domain_urn(urn)
    else:
        # Only the id is needed, so don't resolve or validate the parent.
        try:
            with open(file) as fp:
                domain_urn = Domain.parse_obj_allow_extras(
                    YAML(typ="safe").load(fp)
                ).urn
        except ValueError as e:
            raise click.ClickException(str(e)) from e

    with get_default_graph(ClientMode.CLI) as graph:
        # A delete whose reference cleanup failed leaves the entity gone but
        # references behind; running it again finishes the cleanup.
        exists = graph.exists(domain_urn)
        if not exists:
            try:
                remaining, _ = graph.delete_references_to_urn(domain_urn, dry_run=True)
            except Exception as e:
                raise click.ClickException(
                    f"Could not check for references to {domain_urn}: "
                    f"{_error_text(e)} Run the command again."
                ) from e
            if not remaining:
                raise click.ClickException(
                    f"Domain {domain_urn} does not exist. Will not delete."
                )
        # Removing the references would otherwise strip parentDomain from the
        # children and silently make them top-level, also when the domain itself
        # is already gone. A domain that lists itself as its parent is not its
        # own child.
        children = [
            child
            for child in find_domain_urns(graph, parent_domain_urn=domain_urn)
            if child != domain_urn
        ]
        if children:
            raise click.ClickException(
                f"Cannot delete {domain_urn}: it has child domains "
                f"({', '.join(sorted(children))}). Move or delete them first."
            )
        # Entity first, then references (as GraphQL deleteDomain does), so a
        # failed delete doesn't leave the domain with its references stripped.
        if exists:
            graph.delete_entity(domain_urn, hard=True)
        try:
            graph.delete_references_to_urn(domain_urn)
        except Exception as e:
            raise click.ClickException(
                f"Domain {domain_urn} is deleted, but removing references to it "
                f"failed: {_error_text(e)} Run the command again to finish removing "
                "them."
            ) from e
        if exists:
            click.secho(f"Domain {domain_urn} deleted")
        else:
            click.secho(
                f"Domain {domain_urn} was already deleted; removed the remaining "
                "references to it."
            )


def _domain_properties(
    graph: DataHubGraph, urn: str
) -> Tuple[DomainPropertiesClass, str]:
    # A full write of the stored aspect rather than a patch, so servers without
    # the domainProperties patch template accept it.
    properties, version = graph.get_aspect_with_version(urn, DomainPropertiesClass)
    if properties is None:
        raise click.ClickException(f"Domain {urn} has no domainProperties aspect.")
    return properties, version


def _write_domain_properties(
    graph: DataHubGraph, urn: str, properties: DomainPropertiesClass, version: str
) -> None:
    # Conditional on the version read, so a change made since then isn't overwritten.
    try:
        graph.emit(
            MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=properties,
                headers={"If-Version-Match": version},
            ),
            emit_mode=EmitMode.SYNC_PRIMARY,
        )
    except OperationalError as e:
        if DataHubGraph.is_version_conflict(e):
            raise click.ClickException(
                f"Could not update {urn}: it was changed since it was read. Run the "
                f"command again. {e.message}"
            ) from e
        raise click.ClickException(f"Could not update {urn}. {e.message}") from e


@domain.command(name="set_description")
@click.option("--urn", required=True, type=str)
@click.option("--description", required=False, type=str)
@click.option(
    "--md-file",
    required=False,
    type=click.Path(exists=True),
    help="Markdown file whose contents become the description",
)
@upgrade.check_upgrade
def set_description(urn: str, description: str, md_file: Path) -> None:
    """Set the description of a Domain."""
    urn = make_domain_urn(urn)
    if description is None and not md_file:
        click.secho(
            "Need one of --description or --md-file to populate description",
            fg="red",
        )
        raise click.Abort()
    if description and md_file:
        click.secho(
            "Provide only one of --description or --md-file. You provided both.",
            fg="red",
        )
        raise click.Abort()
    if md_file:
        logger.info(f"Reading description from {md_file}")
        with open(md_file) as fp:
            description = fp.read()

    with get_default_graph(ClientMode.CLI) as graph:
        _abort_if_non_existent_urn(graph, urn, "set description")
        properties, version = _domain_properties(graph, urn)
        properties.description = description
        _write_domain_properties(graph, urn, properties, version)


@domain.command(name="set_parent")
@click.option("--urn", required=True, type=str)
@click.option(
    "--parent",
    required=False,
    type=str,
    default=None,
    help="Parent domain URN. Omit to make this a top-level domain.",
)
@upgrade.check_upgrade
def set_parent(urn: str, parent: str) -> None:
    """Re-parent a Domain (or promote it to a top-level Domain)."""
    urn = make_domain_urn(urn)
    with get_default_graph(ClientMode.CLI) as graph:
        _abort_if_non_existent_urn(graph, urn, "set parent")
        properties, version = _domain_properties(graph, urn)
        parent_urn = make_domain_urn(parent) if parent else None
        if parent_urn is None and not properties.parentDomain:
            click.secho(f"Domain {urn} is already a top-level domain.")
            return
        try:
            if parent_urn:
                validate_parent_domain(graph, urn, parent_urn)
            assert_unique_sibling_name(graph, urn, properties.name, parent_urn)
        except ValueError as e:
            raise click.ClickException(str(e)) from e
        properties.parentDomain = parent_urn
        _write_domain_properties(graph, urn, properties, version)


@domain.command(name="add_owner", help="Add an owner to a Domain")
@click.option("--urn", required=True, type=str)
@click.option("--owner", required=True, type=str)
@click.option(
    "--owner-type",
    required=False,
    type=click.Choice(
        [
            OwnershipTypeClass.BUSINESS_OWNER,
            OwnershipTypeClass.TECHNICAL_OWNER,
            OwnershipTypeClass.DATA_STEWARD,
        ],
        case_sensitive=False,
    ),
    default=OwnershipTypeClass.TECHNICAL_OWNER,
)
@upgrade.check_upgrade
def add_owner(urn: str, owner: str, owner_type: str) -> None:
    urn = make_domain_urn(urn)
    patch: DomainPatchBuilder = Domain.get_patch_builder(urn)
    type_str, type_urn = validate_ownership_type(owner_type)
    patch.add_owner(
        owner=OwnerClass(owner=_get_owner_urn(owner), type=type_str, typeUrn=type_urn)
    )
    with get_default_graph(ClientMode.CLI) as graph:
        _abort_if_non_existent_urn(graph, urn, "add owners")
        for mcp in patch.build():
            graph.emit(mcp)


@domain.command(name="remove_owner", help="Remove an owner from a Domain")
@click.option("--urn", required=True, type=str)
@click.argument("owner_urn", required=True, type=str)
@upgrade.check_upgrade
def remove_owner(urn: str, owner_urn: str) -> None:
    urn = make_domain_urn(urn)
    patch: DomainPatchBuilder = Domain.get_patch_builder(urn)
    patch.remove_owner(owner=_get_owner_urn(owner_urn))
    with get_default_graph(ClientMode.CLI) as graph:
        _abort_if_non_existent_urn(graph, urn, "remove owners")
        for mcp in patch.build():
            graph.emit(mcp)
