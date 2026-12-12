"""CLI commands for managing DataHub data packs."""

import importlib.resources
import json
import pathlib
import re
import shlex
import sys
import time
from datetime import datetime, timezone
from typing import Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

import click

from datahub.cli.datapack.exporter import (
    EXCLUDED_BY_DEFAULT,
    EXCLUDED_PREFIX,
    INDEX_FILE,
    REGISTRY_ENTRY_FILE,
    SENSITIVE_ASPECTS,
    ExportGraph,
    ExportOptions,
    ExportReport,
    ExportResult,
    SearchFilters,
    VersionRequirement,
    WrittenPack,
    check_output_dir,
    enumerate_urns,
    export_entities,
    read_urn_file,
    resolve_entity_types,
    source_version_requirement,
    unmodeled_entity_types,
    validate_min_version,
    validate_pack_name,
    write_pack,
)
from datahub.cli.datapack.loader import (
    cached_index_items,
    check_trust,
    check_version_compatibility,
    download_pack,
    get_load_record,
    is_cached,
    load_pack_into_datahub,
    unload_pack,
)
from datahub.cli.datapack.models import DataPackInfo, TrustTier
from datahub.cli.datapack.registry import get_pack, list_packs
from datahub.cli.datapack.time_shift import parse_time_shift_path
from datahub.ingestion.graph.client import get_default_graph
from datahub.telemetry import telemetry

_MAX_MISSING_REFS_SHOWN = 20

_EXPERIMENTAL_NOTICE = (
    "Note: 'datahub datapack' is experimental. "
    "Command surface and behavior may change in future releases."
)


class _DatapackGroup(click.Group):
    """Click group that shows experimental notice and agent context."""

    def format_help(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        super().format_help(ctx, formatter)
        formatter.write(f"\n{_EXPERIMENTAL_NOTICE}\n")
        if not sys.stdout.isatty():
            agent_text = self._read_agent_context()
            if agent_text is not None:
                formatter.write("\n")
                formatter.write(agent_text)

    @staticmethod
    def _read_agent_context() -> Optional[str]:
        """Best-effort read of the bundled agent-context doc.

        This resource is optional supplementary text for non-interactive
        callers (CI, scripts, agents) -- if it's missing from the installed
        package (e.g. a packaging gap for a given release), that must not
        break `--help` for exactly the callers who can't handle a crash.
        """
        try:
            return (
                importlib.resources.files("datahub.cli.datapack.resources")
                .joinpath("DATAPACK_AGENT_CONTEXT.md")
                .read_text(encoding="utf-8")
            )
        except (FileNotFoundError, ModuleNotFoundError, OSError):
            logger.debug(
                "DATAPACK_AGENT_CONTEXT.md not found in the installed package; "
                "omitting it from --help output.",
                exc_info=True,
            )
            return None

    def invoke(self, ctx: click.Context) -> object:
        if ctx.invoked_subcommand:
            click.echo(_EXPERIMENTAL_NOTICE, err=True)
        return super().invoke(ctx)


@click.group(cls=_DatapackGroup)
def datapack() -> None:
    """Manage data packs for loading curated metadata into DataHub.

    Data packs are curated collections of metadata (MCPs) that can be loaded
    into DataHub for demos, testing, or bootstrapping. The registry includes
    verified packs maintained by the DataHub project.
    """
    pass


@datapack.command(name="list")
@click.option("--tag", default=None, help="Filter packs by tag.")
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["table", "json"]),
    default="table",
    help="Output format.",
)
@telemetry.with_telemetry()
def list_cmd(tag: Optional[str], output_format: str) -> None:
    """List all available data packs."""
    packs = list_packs()

    if tag:
        packs = {k: v for k, v in packs.items() if tag in v.tags}

    if not packs:
        click.echo("No data packs found.")
        return

    if output_format == "json":
        click.echo(json.dumps({k: v.model_dump() for k, v in packs.items()}, indent=2))
        return

    # Table output
    try:
        from tabulate import tabulate
    except ImportError:
        # Fallback if tabulate not available
        for name, pack in sorted(packs.items()):
            click.echo(f"  {name}: {pack.description} [{pack.trust.value}]")
        return

    rows = []
    for name, pack in sorted(packs.items()):
        rows.append(
            [
                name,
                pack.description[:60] + ("..." if len(pack.description) > 60 else ""),
                pack.size_hint or "?",
                pack.trust.value,
                ", ".join(pack.tags),
            ]
        )

    click.echo(tabulate(rows, headers=["Name", "Description", "Size", "Trust", "Tags"]))


@datapack.command()
@click.argument("name")
@telemetry.with_telemetry()
def info(name: str) -> None:
    """Show detailed information about a data pack."""
    pack = get_pack(name)

    click.echo(f"Name:            {pack.name}")
    click.echo(f"Description:     {pack.description}")
    click.echo(f"URL:             {pack.url}")
    click.echo(f"Size:            {pack.size_hint or 'unknown'}")
    click.echo(f"Trust:           {pack.trust.value}")
    click.echo(f"Tags:            {', '.join(pack.tags)}")
    click.echo(f"SHA256:          {pack.sha256 or 'none'}")
    click.echo(f"Format version:  {pack.pack_format_version}")

    if pack.min_server_version:
        click.echo(f"Min server:      {pack.min_server_version}")
    if pack.min_cloud_version:
        click.echo(f"Min cloud:       {pack.min_cloud_version}")
    if pack.reference_timestamp:
        ref_dt = datetime.fromtimestamp(
            pack.reference_timestamp / 1000, tz=timezone.utc
        )
        click.echo(f"Reference time:  {ref_dt.isoformat()}")

    click.echo(f"Cached:          {'yes' if is_cached(pack) else 'no'}")
    cloud_files = [i.path for i in cached_index_items(pack) or [] if i.requires_cloud]
    if cloud_files:
        click.echo(
            f"Cloud-only files: {', '.join(cloud_files)} (loaded only on DataHub "
            "Cloud; skipped on open-source DataHub)"
        )

    record = get_load_record(name)
    if record:
        click.echo(
            f"Loaded:          yes (run_id={record.run_id}, at {record.loaded_at}, "
            f"status={record.status.value})"
        )
        if record.server:
            click.echo(f"Loaded into:     {record.server}")
        _echo_renamed_properties(record.renamed_properties)
        for run in record.previous_runs:
            click.echo(
                f"Earlier run:     {run.run_id} (status={run.status.value}, "
                f"server={run.server or 'not recorded'})"
            )
            _echo_renamed_properties(run.renamed_properties)
    else:
        click.echo("Loaded:          no")


def _echo_renamed_properties(renamed: Dict[str, str]) -> None:
    for old_urn, new_urn in sorted(renamed.items()):
        click.echo(f"  Renamed:       {old_urn} -> {new_urn}")


@datapack.command()
@click.argument("name")
@click.option(
    "--url", default=None, help="Load from an arbitrary URL instead of the registry."
)
@click.option(
    "--dry-run",
    is_flag=True,
    help="Validate the pack and report what would be loaded, without writing.",
)
@click.option("--no-cache", is_flag=True, help="Force re-download.")
@click.option("--force", is_flag=True, help="Override version compatibility checks.")
@click.option(
    "--as-of",
    default=None,
    type=click.DateTime(),
    help="Target datetime for time-shifting (default: now).",
)
@click.option("--no-time-shift", is_flag=True, help="Load with original timestamps.")
@click.option(
    "--reference-timestamp",
    type=click.IntRange(min=1),
    default=None,
    help="Epoch millis the pack was captured at. Overrides the registry and "
    "index value used as the time-shift anchor.",
)
@click.option("--trust-community", is_flag=True, help="Allow loading community packs.")
@click.option(
    "--trust-custom", is_flag=True, help="Allow loading from unverified URLs."
)
@click.option(
    "--no-rename-colliding-properties",
    is_flag=True,
    help="Fail instead of loading a structured property under a new URN when "
    "its search field survives an earlier delete (see the docs).",
)
@telemetry.with_telemetry(capture_kwargs=["dry_run", "no_time_shift", "no_cache"])
def load(
    name: str,
    url: Optional[str],
    dry_run: bool,
    no_cache: bool,
    force: bool,
    as_of: Optional[datetime],
    no_time_shift: bool,
    trust_community: bool,
    trust_custom: bool,
    reference_timestamp: Optional[int],
    no_rename_colliding_properties: bool,
) -> None:
    """Load a data pack into DataHub."""
    if url:
        # Custom URL -- create an ad-hoc pack info
        pack = DataPackInfo(
            name=name,
            description=f"Custom pack from {url}",
            url=url,
            trust=TrustTier.CUSTOM,
        )
    else:
        pack = get_pack(name)

    if reference_timestamp is not None and no_time_shift:
        click.echo(
            "Warning: --reference-timestamp has no effect with --no-time-shift.",
            err=True,
        )

    # Trust check
    check_trust(pack, trust_community=trust_community, trust_custom=trust_custom)

    # Version compatibility check
    if not dry_run:
        check_version_compatibility(pack, force=force)

    # Download
    file_entries = download_pack(pack, no_cache=no_cache)

    # Load
    load_pack_into_datahub(
        pack=pack,
        file_entries=file_entries,
        dry_run=dry_run,
        no_time_shift=no_time_shift,
        as_of=as_of,
        reference_timestamp=reference_timestamp,
        rename_colliding_properties=not no_rename_colliding_properties,
    )


@datapack.command()
@click.argument("name")
@click.option("--hard", is_flag=True, help="Hard-delete entities (irreversible).")
@click.option("--dry-run", is_flag=True, help="Show what would be deleted.")
@telemetry.with_telemetry(capture_kwargs=["hard", "dry_run"])
def unload(name: str, hard: bool, dry_run: bool) -> None:
    """Remove all entities loaded by a data pack."""
    unload_pack(pack_name=name, hard=hard, dry_run=dry_run)


@datapack.command(hidden=True)
@click.argument("name")
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False),
    default=None,
    help="Output directory (default: ./<name>/). Must be empty unless --force.",
)
@click.option(
    "--force",
    is_flag=True,
    help="Write into a non-empty output directory, replacing this command's "
    "files there (other files are kept).",
)
@click.option("--platform", default=None, help="Filter by data platform.")
@click.option(
    "--entity-type",
    multiple=True,
    help="Entity type to enumerate (repeatable). Default: every type the server "
    "registers except internal, sensitive and high-volume ones (see the docs).",
)
@click.option("--env", default=None, help="Filter by environment (e.g. PROD).")
@click.option(
    "--query",
    default=None,
    help="Search query; matches indexed text, so it can miss entities.",
)
@click.option(
    "--urn",
    "urns",
    multiple=True,
    help="Export this URN (repeatable). Bypasses search.",
)
@click.option(
    "--urn-file",
    type=click.Path(exists=True, dir_okay=False),
    default=None,
    help="File with one URN per line to export. Bypasses search.",
)
@click.option(
    "--urn-pattern",
    default=None,
    help="Regex; keep only URNs it matches (e.g. 'mypack\\.').",
)
@click.option(
    "--include-timeseries",
    is_flag=True,
    help="Also export the latest timeseries aspects (profiles, operations, ...).",
)
@click.option(
    "--timeseries-limit",
    type=click.IntRange(min=1),
    default=10,
    show_default=True,
    help="Max values exported per entity and timeseries aspect.",
)
@click.option(
    "--cloud-entity-type",
    "cloud_entity_types",
    multiple=True,
    help="Entity type that only DataHub Cloud registers (repeatable). Its "
    "records, and every record referencing one, go to a file the index lists "
    "under cloud_files, which loads only on DataHub Cloud (see the docs).",
)
@click.option(
    "--include-unmodeled-aspects",
    is_flag=True,
    help="Also export every aspect this CLI's metadata model does not define, as "
    "the server returns it, including aspects the server computes itself and "
    "per-user or per-group settings. Off by default: they are not checked against "
    "the sensitive-aspect list. Combine with --exclude-aspect for anything that "
    "should not ship. Fields the model lacks inside known aspects are always kept.",
)
@click.option(
    "--exclude-aspect",
    "exclude_aspects",
    multiple=True,
    help="Aspect never to export (repeatable); applies to regular and timeseries "
    "aspects and wins over every other option.",
)
@click.option(
    "--replace-actor",
    "replace_actors",
    multiple=True,
    help="FROM=TO: write actor URN TO wherever an exported audit stamp "
    "({time, actor}) names FROM as its actor or impersonator (repeatable). Keeps a pack's own people in "
    "stamps the server fills with the writing user.",
)
@click.option(
    "--time-shift-path",
    "time_shift_paths",
    multiple=True,
    help="aspectName:dotted.path of an epoch-millisecond field the loader's "
    "built-in rules do not move (repeatable; list levels are skipped). Written "
    "to index.json as time_shift_paths and counted for reference_timestamp.",
)
@click.option(
    "--pack-version",
    default=None,
    help="Version written to index.json (default: a hash of the data files).",
)
@click.option("--description", default=None, help="Pack description.")
@click.option("--tags", default=None, help="Comma-separated tags.")
@click.option(
    "--min-server-version",
    default=None,
    help="Minimum DataHub OSS version (MAJOR.MINOR.PATCH). If neither version "
    "option is given, the source server's version is used for its kind.",
)
@click.option(
    "--min-cloud-version",
    default=None,
    help="Minimum DataHub Cloud version (MAJOR.MINOR.PATCH). If neither version "
    "option is given, the source server's version is used for its kind.",
)
@click.option(
    "--allow-partial",
    is_flag=True,
    help="Write the pack even if some entities could not be enumerated or "
    "exported; index.json is marked partial.",
)
@click.option("--yes", "-y", is_flag=True, help="Skip the export-everything prompt.")
@telemetry.with_telemetry(capture_kwargs=["include_timeseries", "allow_partial"])
def publish(
    name: str,
    output_dir: Optional[str],
    force: bool,
    platform: Optional[str],
    entity_type: Tuple[str, ...],
    env: Optional[str],
    query: Optional[str],
    urns: Tuple[str, ...],
    urn_file: Optional[str],
    urn_pattern: Optional[str],
    include_timeseries: bool,
    timeseries_limit: int,
    cloud_entity_types: Tuple[str, ...],
    include_unmodeled_aspects: bool,
    exclude_aspects: Tuple[str, ...],
    replace_actors: Tuple[str, ...],
    time_shift_paths: Tuple[str, ...],
    pack_version: Optional[str],
    description: Optional[str],
    tags: Optional[str],
    min_server_version: Optional[str],
    min_cloud_version: Optional[str],
    allow_partial: bool,
    yes: bool,
) -> None:
    """Capture metadata from DataHub and package it as a data pack.

    Entities are enumerated through search, one entity type at a time, with
    the server's default search flags: entities in hidden lifecycle stages,
    non-latest versions and restricted entities are not found. Name them with
    --urn/--urn-file to export them.

    Credentials, per-user settings and role grants are never exported.
    """
    actor_map = _parse_replace_actors(replace_actors)
    shift_paths = _parse_time_shift_paths(time_shift_paths)

    try:
        validate_pack_name(name)
    except ValueError as e:
        raise click.BadParameter(str(e), param_hint="NAME") from e
    for value, hint in (
        (min_server_version, "--min-server-version"),
        (min_cloud_version, "--min-cloud-version"),
    ):
        if value:
            try:
                validate_min_version(value)
            except ValueError as e:
                raise click.BadParameter(str(e), param_hint=hint) from e

    search = SearchFilters(
        entity_types=list(entity_type), platform=platform, env=env, query=query
    )
    explicit_urns = _explicit_urns(urns, urn_file)
    if explicit_urns and not search.is_empty():
        raise click.UsageError(
            "--urn/--urn-file cannot be combined with "
            "--platform/--entity-type/--env/--query."
        )
    try:
        pattern = re.compile(urn_pattern) if urn_pattern else None
    except re.error as e:
        raise click.BadParameter(str(e), param_hint="--urn-pattern") from e

    out_path = pathlib.Path(output_dir) if output_dir else pathlib.Path(name)
    try:
        foreign_files = check_output_dir(out_path, force)
    except ValueError as e:
        raise click.ClickException(str(e)) from e

    click.echo("Connecting to DataHub...")
    graph = get_default_graph()

    unfiltered = not explicit_urns and search.is_empty() and pattern is None
    if not explicit_urns:
        search.entity_types = _entity_types_to_enumerate(graph, search)

    if unfiltered and not yes:
        excluded = ", ".join(sorted(EXCLUDED_BY_DEFAULT))
        click.echo(
            f"No filters specified. This exports every entity of these types:\n"
            f"  {', '.join(search.entity_types)}\n"
            f"Excluded unless named with --entity-type: {excluded}, "
            f"and every {EXCLUDED_PREFIX}* type.\n"
            f"Users and groups are included; their "
            f"{', '.join(sorted(SENSITIVE_ASPECTS))} aspects are never exported."
        )
        if not click.confirm("Export all of these entities?", default=False):
            click.echo("Aborted.")
            return

    options = ExportOptions(
        search=search,
        explicit_urns=explicit_urns,
        urn_pattern=pattern,
        include_timeseries=include_timeseries,
        timeseries_limit=timeseries_limit,
        cloud_entity_types=frozenset(cloud_entity_types),
        include_unmodeled_aspects=include_unmodeled_aspects,
        exclude_aspects=frozenset(exclude_aspects),
        replace_actors=actor_map,
        time_shift_paths=shift_paths,
    )
    report = ExportReport()
    if explicit_urns:
        found_urns = enumerate_urns(graph, options, report)
    else:
        with click.progressbar(
            length=len(search.entity_types),
            label="Enumerating entity types",
            file=sys.stderr,
        ) as bar:
            found_urns = enumerate_urns(
                graph, options, report, on_type=lambda _t, _n: bar.update(1)
            )
    with click.progressbar(
        length=len(found_urns), label="Exporting entities", file=sys.stderr
    ) as bar:
        result = export_entities(
            graph, found_urns, options, report, on_entity=lambda _u: bar.update(1)
        )

    for warning in report.warnings:
        click.echo(f"Warning: {warning}", err=True)
    if report.errors:
        for error in report.errors:
            click.echo(f"Error: {error}", err=True)
        if not allow_partial:
            raise click.ClickException(
                f"The export is incomplete ({len(report.errors)} errors), so no "
                "pack was written. Retry, narrow the selection, or pass "
                "--allow-partial to write what was exported."
            )
    if not result.files:
        _echo_nothing_exported(len(found_urns), report)
        return
    _require_base_files(result)

    if min_server_version or min_cloud_version:
        versions = VersionRequirement(
            min_server_version=min_server_version, min_cloud_version=min_cloud_version
        )
    else:
        server_config = graph.server_config
        versions = source_version_requirement(
            server_config.service_version, server_config.is_datahub_cloud
        )

    reference_timestamp = result.reference_timestamp or int(time.time() * 1000)
    written = write_pack(
        result,
        out_path,
        name=name,
        pack_version=pack_version,
        reference_timestamp=reference_timestamp,
        description=description,
        tags=[t.strip() for t in tags.split(",")] if tags else [],
        versions=versions,
        partial=bool(report.errors),
    )
    _print_export_summary(
        result,
        out_path,
        written,
        source_is_cloud=graph.server_config.is_datahub_cloud,
    )
    if foreign_files:
        click.echo(
            f"Warning: {out_path} also holds files this command did not write "
            f"({', '.join(foreign_files)}); do not upload them with the pack.",
            err=True,
        )

    index_url = (out_path.resolve() / INDEX_FILE).as_uri()
    click.echo(
        f"\nTest it on an empty instance:\n"
        f"  datahub datapack load {name} --url {shlex.quote(index_url)}"
        f" --trust-custom --no-cache\n"
        f"\nTo publish:\n"
        f"  1. Upload the files listed above to one public base URL\n"
        f"  2. Set 'url' in {REGISTRY_ENTRY_FILE} to <base URL>/{INDEX_FILE}\n"
        f"  3. Submit a PR adding the entry to "
        f"metadata-ingestion/src/datahub/cli/datapack/resources/registry.json"
    )


def _entity_types_to_enumerate(graph: ExportGraph, search: SearchFilters) -> List[str]:
    """The --entity-type list, or the server's types this CLI can export."""
    default_types = not search.entity_types
    try:
        types = resolve_entity_types(graph, search)
    except ValueError as e:
        raise click.ClickException(str(e)) from e
    specs = graph.get_entity_aspect_specs() if default_types else None
    unmodeled = unmodeled_entity_types(specs) if specs else []
    if unmodeled:
        click.echo(
            "Not exported: types this CLI does not model "
            f"({', '.join(unmodeled)}). To export them, name them with "
            "--entity-type and pass --include-unmodeled-aspects."
        )
    return types


def _explicit_urns(urns: Sequence[str], urn_file: Optional[str]) -> List[str]:
    file_urns = read_urn_file(pathlib.Path(urn_file)) if urn_file else []
    if urn_file and not file_urns and not urns:
        # Falling through would export every entity instead of none.
        raise click.BadParameter(f"{urn_file} lists no URNs.", param_hint="--urn-file")
    return list(urns) + file_urns


def _echo_nothing_exported(found: int, report: ExportReport) -> None:
    if not report.skipped:
        click.echo("No entities found matching the filters.")
        return
    click.echo(f"Found {found} matching entities, but none were exported:")
    for reason, count in sorted(report.skipped.items()):
        click.echo(f"  Skipped {count} entities: {reason}.")


def _parse_replace_actors(items: Tuple[str, ...]) -> Dict[str, str]:
    actor_map: Dict[str, str] = {}
    for item in items:
        old, sep, new = item.partition("=")
        if not sep or not old.startswith("urn:li:") or not new.startswith("urn:li:"):
            raise click.BadParameter(
                f"{item!r} is not FROM=TO with two URNs", param_hint="--replace-actor"
            )
        actor_map[old] = new
    return actor_map


def _parse_time_shift_paths(items: Tuple[str, ...]) -> Dict[str, FrozenSet[str]]:
    paths: Dict[str, Set[str]] = {}
    for item in items:
        try:
            aspect, path = parse_time_shift_path(item)
        except ValueError as e:
            raise click.BadParameter(str(e), param_hint="--time-shift-path") from e
        paths.setdefault(aspect, set()).add(path)
    return {a: frozenset(p) for a, p in paths.items()}


def _require_base_files(result: ExportResult) -> None:
    if all(f.requires_cloud for f in result.files):
        raise click.ClickException(
            "Every exported record is for DataHub Cloud only, so the pack would "
            "load nothing on open-source DataHub. Export at least one entity "
            "that is not of a --cloud-entity-type type."
        )


def _print_export_controls(result: ExportResult, *, source_is_cloud: bool) -> None:
    report = result.report
    excluded = [f"{a} x{n}" for a, n in sorted(report.excluded_aspects.items())]
    excluded += [
        f"{a} (timeseries, {n} entities)"
        for a, n in sorted(report.excluded_timeseries.items())
    ]
    if excluded:
        click.echo(f"Left out by --exclude-aspect: {', '.join(excluded)}.")
    for actor, count in sorted(report.replaced_actors.items()):
        click.echo(f"Replaced actor {actor} in {count} audit stamps.")
    if result.time_shift_paths:
        listed = ", ".join(
            f"{a}:{p}"
            for a, paths in sorted(result.time_shift_paths.items())
            for p in sorted(paths)
        )
        click.echo(f"Declared extra time-shift paths in the index: {listed}.")
    if report.uninterpretable:
        click.echo(
            f"Exported {len(report.uninterpretable)} records as read that this "
            "CLI's model cannot interpret (for example an enum value only a newer "
            "server defines); they go to the file listed under cloud_files, which "
            "open-source DataHub skips. E.g. "
            + ", ".join(
                f"{urn} {aspect}"
                for urn, aspect in report.uninterpretable[:_MAX_MISSING_REFS_SHOWN]
            ),
            err=True,
        )
        if not source_is_cloud:
            # Open source loads none of the Cloud file, so on an open-source
            # source these records only round-trip with a newer CLI.
            click.echo(
                "Warning: the source is not DataHub Cloud, so open-source targets "
                "will not load these records. Upgrade the CLI to the source "
                "server's version and export again to keep them in the base pack.",
                err=True,
            )


def _print_unmodeled(result: ExportResult) -> None:
    report = result.report
    if report.unmodeled_fields:
        kept = ", ".join(
            f"{a} x{n}" for a, n in sorted(report.unmodeled_fields.items())
        )
        click.echo(f"Kept fields this CLI does not model, as read, in: {kept}.")
    if not report.unmodeled_aspects:
        return
    listed = ", ".join(f"{a} x{n}" for a, n in sorted(report.unmodeled_aspects.items()))
    exported = {r.get("aspectName") for f in result.files for r in f.records}
    if exported.issuperset(report.unmodeled_aspects):
        click.echo(f"Exported aspects this CLI does not model: {listed}.")
    else:
        click.echo(
            f"Left out aspects this CLI does not model: {listed}. Pass "
            "--include-unmodeled-aspects to export them, after checking they hold "
            "nothing sensitive.",
            err=True,
        )


def _print_export_summary(
    result: ExportResult,
    out_path: pathlib.Path,
    written: WrittenPack,
    *,
    source_is_cloud: bool,
) -> None:
    report = result.report
    click.echo(f"\nPack written to {out_path}/ (version {written.version})")
    click.echo("Entities by type:")
    for type_name, count in result.entity_counts.items():
        click.echo(f"  {type_name:<24} {count}")
    click.echo("Files:")
    for pack_file in result.files:
        flags = ("  [wait_for_completion]" if pack_file.wait_for_completion else "") + (
            "  [DataHub Cloud only]" if pack_file.requires_cloud else ""
        )
        click.echo(f"  {pack_file.path:<24} {len(pack_file.records)} records{flags}")
    if result.reference_timestamp is None:
        click.echo("No timestamps in the exported data; reference time = export time.")
    elif result.reference_timestamp > time.time() * 1000:
        click.echo(
            "Warning: the newest timestamp in the data is in the future, so a "
            "time-shifted load moves everything back; pass --reference-timestamp "
            "to load if that is wrong.",
            err=True,
        )
    if report.auto_included:
        click.echo(
            f"Added {len(report.auto_included)} referenced custom platforms or "
            "lifecycle stages the target needs first."
        )
    for reason, count in sorted(report.skipped.items()):
        click.echo(f"Skipped {count} entities: {reason}.")
    if report.dropped_aspects:
        dropped = ", ".join(
            f"{a} x{n}" for a, n in sorted(report.dropped_aspects.items())
        )
        click.echo(f"Dropped sensitive aspects: {dropped}.")
    _print_unmodeled(result)
    _print_export_controls(result, source_is_cloud=source_is_cloud)
    if report.pruned_memberships:
        click.echo(
            f"Dropped {report.pruned_memberships} group memberships pointing at "
            "groups outside the pack."
        )
    if report.errors:
        click.echo(
            f"Warning: the pack is partial ({len(report.errors)} errors); "
            'index.json is marked "partial": true.',
            err=True,
        )

    missing = result.missing_refs
    if missing:
        click.echo(
            f"\nWarning: {len(missing)} referenced URNs are not in the export "
            "(load may fail or leave dangling references):",
            err=True,
        )
        for ref in sorted(missing)[:_MAX_MISSING_REFS_SHOWN]:
            click.echo(f"  {ref} (from {len(missing[ref])} entities)", err=True)
        if len(missing) > _MAX_MISSING_REFS_SHOWN:
            click.echo(
                f"  ... and {len(missing) - _MAX_MISSING_REFS_SHOWN} more", err=True
            )
