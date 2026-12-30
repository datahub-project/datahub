import dataclasses
import glob
import json
import logging
import os
import pathlib
import re
import sys
import textwrap
from importlib.metadata import metadata, requires
from typing import Any, Dict, List, Optional

import click
import yaml
from docgen_types import Platform, Plugin
from docs_config_table import gen_md_table_from_pydantic, is_removed_property

from datahub.configuration.common import ConfigModel
from datahub.ingestion.api.decorators import (
    CapabilitySetting,
    SourceCapability,
    SupportStatus,
)
from datahub.ingestion.source.source_registry import source_registry

logger = logging.getLogger(__name__)

DENY_LIST = {
    "snowflake-summary",
    "snowflake-queries",
    "bigquery-queries",
    "datahub-mock-data",
}


def get_snippet(long_string: str, max_length: int = 100) -> str:
    snippet = ""
    if len(long_string) > max_length:
        snippet = long_string[:max_length].strip() + "... "
    else:
        snippet = long_string.strip()

    snippet = snippet.replace("\n", " ")
    snippet = snippet.strip() + " "
    return snippet


def get_support_status_badge(support_status: SupportStatus) -> str:
    if support_status == SupportStatus.GA:
        return "![GA](https://img.shields.io/badge/support%20status-GA-brightgreen)"
    if support_status == SupportStatus.BETA:
        return "![Beta](https://img.shields.io/badge/support%20status-Beta-blue)"
    if support_status == SupportStatus.ALPHA:
        return "![Alpha](https://img.shields.io/badge/support%20status-Alpha-lightgrey)"

    return ""


def get_capability_supported_badge(supported: bool) -> str:
    return "✅" if supported else "❌"


def get_capability_text(src_capability: SourceCapability) -> str:
    """
    Returns markdown format cell text for a capability, hyperlinked to capability feature page if known
    """
    capability_docs_mapping: Dict[SourceCapability, str] = {
        SourceCapability.DELETION_DETECTION: "../../../../metadata-ingestion/docs/dev_guides/stateful.md#stale-entity-removal",
        SourceCapability.DOMAINS: "../../../domains.md",
        SourceCapability.PLATFORM_INSTANCE: "../../../platform-instances.md",
        SourceCapability.DATA_PROFILING: "../../../../metadata-ingestion/docs/dev_guides/sql_profiles.md",
        SourceCapability.OPERATION_CAPTURE: "../../../api/tutorials/operations.md",
        SourceCapability.PROBE: "../../../cli.md#recipe",
    }

    capability_doc = capability_docs_mapping.get(src_capability)
    return (
        src_capability.value
        if not capability_doc
        else f"[{src_capability.value}]({capability_doc})"
    )


def map_capability_name_to_enum(capability_name: str) -> SourceCapability:
    """
    Maps capability names from the JSON file to SourceCapability enum values.
    The JSON file uses enum names (e.g., "DATA_PROFILING") but the enum expects values (e.g., "Data Profiling").
    """
    try:
        return SourceCapability[capability_name]
    except KeyError:
        try:
            return SourceCapability(capability_name)
        except ValueError:
            raise ValueError(f"Unknown capability name: {capability_name}") from None


def does_extra_exist(extra_name: str) -> bool:
    for key, value in metadata("acryl-datahub").items():  # type: ignore[attr-defined]
        if key == "Provides-Extra" and value == extra_name:
            return True
    return False


def get_additional_deps_for_extra(extra_name: str) -> List[str]:
    all_requirements = requires("acryl-datahub") or []
    # filter for base dependencies
    base_deps = set([x.split(";")[0] for x in all_requirements if "extra ==" not in x])
    # filter for dependencies for this extra
    extra_deps = set(
        [x.split(";")[0] for x in all_requirements if f"extra == '{extra_name}'" in x]
    )
    # calculate additional deps that this extra adds
    delta_deps = extra_deps - base_deps
    return list(delta_deps)


def relocate_path(orig_path: str, relative_path: str, relocated_path: str) -> str:
    newPath = os.path.join(os.path.dirname(orig_path), relative_path)
    assert os.path.exists(newPath)

    newRelativePath = os.path.relpath(newPath, os.path.dirname(relocated_path))
    return newRelativePath


def rewrite_markdown(file_contents: str, path: str, relocated_path: str) -> str:
    def new_url(original_url: str, file_path: str) -> str:
        if original_url.startswith(("http://", "https://", "#")):
            return original_url
        import pathlib

        file_ext = pathlib.Path(original_url).suffix
        if file_ext.startswith(".md"):
            return original_url
        elif file_ext in [".png", ".svg", ".gif", ".pdf"]:
            new_url = relocate_path(path, original_url, relocated_path)
            return new_url
        return original_url

    # Look for the [text](url) syntax. Note that this will also capture images.
    #
    # We do a little bit of parenthesis matching here to account for parens in URLs.
    # See https://stackoverflow.com/a/17759264 for explanation of the second capture group.
    new_content = re.sub(
        r"\[(.*?)\]\(((?:[^)(]+|\((?:[^)(]+|\([^)(]*\))*\))*)\)",
        lambda x: f"[{x.group(1)}]({new_url(x.group(2).strip(), path)})",  # type: ignore
        file_contents,
    )

    new_content = re.sub(
        # Also look for the [text]: url syntax.
        r"^\[(.+?)\]\s*:\s*(.+?)\s*$",
        lambda x: f"[{x.group(1)}]: {new_url(x.group(2), path)}",
        new_content,
    )
    return new_content


def _extract_headings(markdown: str) -> List[tuple[int, str, int]]:
    headings: List[tuple[int, str, int]] = []
    in_fence = False
    for idx, line in enumerate(markdown.splitlines(), start=1):
        stripped = line.lstrip()
        if stripped.startswith(("```", "~~~")):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        if m := re.match(r"^(#{1,6})\s+(.*)$", line):
            headings.append((len(m.group(1)), m.group(2).strip(), idx))
    return headings


def _validate_heading_contract(
    file_path: str,
    markdown: str,
    required_level: int,
    required_headings: List[str],
    disallowed_levels: List[int],
) -> None:
    """Validate a strict heading contract for authored markdown content.

    Rules enforced:
    - Any heading level listed in ``disallowed_levels`` is forbidden.
    - At ``required_level``, only headings in ``required_headings`` are allowed.
    - Each required heading must appear exactly once.
    - Required headings must appear in the same order as ``required_headings``.

    This allows deeper nested headings (e.g. H4+) while ensuring the top-level
    section contract for a file remains canonical and predictable.
    """
    headings = _extract_headings(markdown)
    required_set = set(required_headings)

    if invalid := [
        (lvl, title, line)
        for lvl, title, line in headings
        if lvl in set(disallowed_levels)
    ]:
        invalid_str = ", ".join(
            [f"H{lvl} '{title}' (line {line})" for lvl, title, line in invalid]
        )
        raise ValueError(f"{file_path} contains disallowed headings: {invalid_str}")

    level_headings = [title for lvl, title, _ in headings if lvl == required_level]
    if extras := [title for title in level_headings if title not in required_set]:
        raise ValueError(
            f"{file_path} has unsupported H{required_level} headings: {extras}. "
            f"Allowed H{required_level} headings: {required_headings}"
        )

    for heading in required_headings:
        if level_headings.count(heading) != 1:
            raise ValueError(
                f"{file_path} must contain exactly one "
                f"'{'#' * required_level} {heading}' section."
            )

    indices = [level_headings.index(heading) for heading in required_headings]
    if indices != sorted(indices):
        raise ValueError(
            f"{file_path} has required H{required_level} headings out of order. "
            f"Expected order: {required_headings}"
        )


def _validate_platform_readme_contract(file_path: str, markdown: str) -> None:
    _validate_heading_contract(
        file_path=file_path,
        markdown=markdown,
        required_level=2,
        required_headings=["Overview", "Concept Mapping"],
        disallowed_levels=[1],
    )


# The H3 sections a connector's docs/sources/<platform>/<plugin>_<pre|post>.md
# must have, each exactly once and in this order. H1/H2 are reserved for the
# generated page around them; H4+ are free.
SOURCE_DOC_H3_SECTIONS: Dict[str, List[str]] = {
    "pre": ["Overview", "Prerequisites"],
    "post": ["Capabilities", "Limitations", "Troubleshooting"],
}


def validate_source_doc_headings(file_path: str, markdown: str) -> None:
    """Raise ValueError if a docs/sources file breaks its heading contract.

    The single definition docGen and tests/unit/test_source_doc_headings.py
    both call. A name that is neither README nor <plugin>_<pre|post> is not
    judged here; the docGen loop rejects those names itself.
    """
    stem = pathlib.Path(file_path).stem
    if stem == "README":
        _validate_platform_readme_contract(file_path, markdown)
        return
    parts = stem.split("_")
    if len(parts) != 2 or parts[1] not in SOURCE_DOC_H3_SECTIONS:
        return
    _validate_heading_contract(
        file_path=file_path,
        markdown=markdown,
        required_level=3,
        required_headings=SOURCE_DOC_H3_SECTIONS[parts[1]],
        disallowed_levels=[1, 2],
    )


def load_connector_registry(connector_registry_dir: str) -> Dict:
    """Load connector registry data from all package JSON files in directory."""
    registry_dir = pathlib.Path(connector_registry_dir) / "connector_registry"

    merged_data = {
        "generated_by": "metadata-ingestion/scripts/connector_registry.py",
        "plugin_details": {},
    }

    if not registry_dir.exists():
        raise FileNotFoundError(
            f"Connector registry directory not found: {registry_dir}"
        )

    # Load all JSON files from directory
    json_files = sorted(registry_dir.glob("*.json"))
    json_files = [f for f in json_files if f.stem != "manifest"]

    if not json_files:
        raise FileNotFoundError(f"No connector registry files found in {registry_dir}")

    for json_file in json_files:
        try:
            with open(json_file) as f:
                package_data = json.load(f)
                package_name = json_file.stem
                plugin_count = len(package_data.get("plugin_details", {}))
                merged_data["plugin_details"].update(  # type: ignore[attr-defined]
                    package_data.get("plugin_details", {})
                )
                logger.info(
                    f"Loaded {plugin_count} connectors from package '{package_name}'"
                )
        except Exception as e:
            logger.warning(f"Failed to load {json_file}: {e}")

    logger.info(f"Total connectors loaded: {len(merged_data['plugin_details'])}")
    return merged_data


# Connector registries generated before the Alpha/Beta/GA retiering store the old
# tier names. The registry directory is globbed for one JSON file per package, so a
# package built against an older datahub can still be read here.
_LEGACY_STATUS_NAMES = {
    "CERTIFIED": "GA",
    "INCUBATING": "BETA",
    "TESTING": "ALPHA",
}


def create_plugin_from_capability_data(
    plugin_name: str, plugin_data: Dict, out_dir: str
) -> Plugin:
    """Create a Plugin object from capability data."""
    plugin = Plugin(
        name=plugin_name,
        platform_id=plugin_data["platform_id"],
        platform_name=plugin_data["platform_name"],
        classname=plugin_data["classname"],
    )

    # Set support status
    if plugin_data.get("support_status"):
        raw_status = plugin_data["support_status"]
        plugin.support_status = SupportStatus[
            _LEGACY_STATUS_NAMES.get(raw_status, raw_status)
        ]

    # Set capabilities
    if plugin_data.get("capabilities"):
        capabilities = []
        for cap_data in plugin_data["capabilities"]:
            capability = map_capability_name_to_enum(cap_data["capability"])
            capabilities.append(
                CapabilitySetting(
                    capability=capability,
                    supported=cap_data["supported"],
                    description=cap_data["description"],
                    subtype_modifier=cap_data.get("subtype_modifier", None),
                )
            )
        plugin.capabilities = capabilities

    # Load additional plugin information that's not in capability summary
    try:
        # Load source class to get additional metadata
        class_or_exception = source_registry._ensure_not_lazy(plugin_name)
        if isinstance(class_or_exception, Exception):
            raise class_or_exception
        source_type = source_registry.get(plugin_name)

        # Get doc order
        if hasattr(source_type, "get_platform_doc_order"):
            platform_doc_order = source_type.get_platform_doc_order()
            plugin.doc_order = platform_doc_order

        # Get filename
        plugin_file_name = "src/" + "/".join(source_type.__module__.split("."))
        if os.path.exists(plugin_file_name) and os.path.isdir(plugin_file_name):
            plugin_file_name = plugin_file_name + "/__init__.py"
        else:
            plugin_file_name = plugin_file_name + ".py"
        if os.path.exists(plugin_file_name):
            plugin.filename = plugin_file_name
        else:
            logger.info(
                f"Failed to locate filename for {plugin_name}. Guessed {plugin_file_name}, but that doesn't exist"
            )

        # Get docstring
        if hasattr(source_type, "__doc__"):
            plugin.source_docstring = textwrap.dedent(source_type.__doc__ or "")

        # Get extra dependencies
        try:
            extra_plugin = plugin_name if does_extra_exist(plugin_name) else None
            plugin.extra_deps = (
                get_additional_deps_for_extra(extra_plugin) if extra_plugin else []
            )
        except Exception as e:
            logger.info(
                f"Failed to load extras for {plugin_name} due to exception {e}",
                exc_info=e,
            )

        # Get config class
        if hasattr(source_type, "get_config_class"):
            source_config_class: ConfigModel = source_type.get_config_class()

            plugin.config_json_schema = json.dumps(
                source_config_class.model_json_schema(), indent=2
            )
            plugin.config_md = gen_md_table_from_pydantic(
                source_config_class,  # type: ignore[arg-type]
                current_source=plugin_name,
            )

            # Write the config json schema to the out_dir.
            config_dir = pathlib.Path(out_dir) / "config_schemas"
            config_dir.mkdir(parents=True, exist_ok=True)
            (config_dir / f"{plugin_name}_config.json").write_text(
                plugin.config_json_schema
            )

    except Exception as e:
        logger.warning(f"Failed to load additional metadata for {plugin_name}: {e}")

    return plugin


@dataclasses.dataclass
class PluginMetrics:
    discovered: int = 0
    loaded: int = 0
    generated: int = 0
    failed: int = 0


@dataclasses.dataclass
class PlatformMetrics:
    discovered: int = 0
    generated: int = 0
    warnings: List[str] = dataclasses.field(default_factory=list)


CAPABILITY_FEATURE_MAP: Dict[str, str] = {
    "DELETION_DETECTION": "Stateful Ingestion",
    "LINEAGE_FINE": "Column Level Lineage",
    "LINEAGE_COARSE": "Table-Level Lineage",
    "DATA_PROFILING": "Data Profiling",
    "OPERATION_CAPTURE": "Operation Capture",
    "TEST_CONNECTION": "UI Ingestion",
}


def _derive_features(platform: "Platform", meta: Dict[str, Any]) -> List[str]:
    """Derive feature tags from a platform's capabilities + catalog extras."""
    features: List[str] = []
    seen: set = set()
    for plugin in platform.plugins.values():
        if plugin.capabilities:
            for cap in plugin.capabilities:
                if cap.supported:
                    ft = CAPABILITY_FEATURE_MAP.get(cap.capability.name)
                    if ft and ft not in seen:
                        features.append(ft)
                        seen.add(ft)
    for ef in meta.get("extra_features", []):
        if ef not in seen:
            features.append(ef)
            seen.add(ef)
    return features


def _get_support_status_tag(platform: "Platform") -> str:
    """Get the support status tag string from a platform's plugins.

    A platform can bundle several plugins (e.g. snowflake, snowflake-queries,
    snowflake-summary). They share one card on the integrations page, so report
    the highest tier rather than whichever plugin happens to be iterated first.
    """
    statuses = [
        plugin.support_status
        for plugin in platform.plugins.values()
        if plugin.support_status != SupportStatus.UNKNOWN
    ]
    if not statuses:
        return ""
    return max(statuses, key=lambda status: status.value).display_name


def _resolve_platform_type(meta: Dict[str, Any], default: str = "Metadata") -> str:
    """Resolve platform_type from a catalog entry, supporting both string and list."""
    raw = meta.get("platform_type", default)
    if isinstance(raw, list):
        return ", ".join(raw)
    return raw


def _build_variant_entry(
    platform_id: str,
    meta: Dict[str, Any],
    parent: "Platform",
    parent_meta: Dict[str, Any],
) -> Dict[str, Any]:
    """Build an integrations.json entry for a supported_via variant.

    Inherits features, support status, platform_type, and connection_type
    from the parent platform.
    """
    supported_via = meta["supported_via"]
    features = _derive_features(parent, parent_meta)
    support_status_tag = _get_support_status_tag(parent)

    tags: Dict[str, str] = {
        "Platform Type": _resolve_platform_type(
            meta, default=_resolve_platform_type(parent_meta)
        ),
        "Connection Type": meta.get(
            "connection_type", parent_meta.get("connection_type", "Pull")
        ),
        "Features": ", ".join(features),
    }
    if support_status_tag:
        tags["Support Status"] = support_status_tag

    return {
        "Path": meta.get(
            "doc_path_override",
            f"docs/generated/ingestion/sources/{supported_via}",
        ),
        "imgPath": meta.get("img_path", f"img/logos/platforms/{platform_id}.svg"),
        "Title": meta.get("title", platform_id),
        "Description": meta.get("description", ""),
        "tags": tags,
    }


def load_data_platforms_yaml(yaml_path: str) -> Dict[str, str]:
    """Load data-platforms.yaml and return a mapping of platform name → displayName."""
    display_names: Dict[str, str] = {}
    with open(yaml_path) as f:
        platforms_list: List[Dict[str, Any]] = yaml.safe_load(f)
    for entry in platforms_list:
        aspect = entry.get("aspect", {})
        name = aspect.get("name")
        display_name = aspect.get("displayName")
        if name and display_name:
            display_names[name] = display_name
    return display_names


def generate_filter_tag_indexes(
    platforms: Dict[str, Platform],
    catalog_path: str,
    output_path: str,
    data_platforms_yaml_path: Optional[str] = None,
) -> None:
    """Generate integrations.json for the docs-website integrations page.

    Merges auto-derived data from the connector registry with supplemental
    metadata from integrations_catalog.json. Platforms without a catalog entry
    still appear with sensible defaults.
    """
    with open(catalog_path) as f:
        catalog: Dict[str, Any] = json.load(f)

    # Load data-platforms.yaml for title/logo fallback
    dp_display_names: Dict[str, str] = {}
    if data_platforms_yaml_path and os.path.exists(data_platforms_yaml_path):
        dp_display_names = load_data_platforms_yaml(data_platforms_yaml_path)

    entries: List[Dict[str, Any]] = []

    # Sanity check: no registry connector should be marked as api_connector
    mismarked = [pid for pid in platforms if catalog.get(pid, {}).get("api_connector")]
    if mismarked:
        raise ValueError(
            f"Catalog entries marked api_connector=true but present in the source "
            f"registry (native connectors): {', '.join(sorted(mismarked))}. "
            f"Remove api_connector from these entries in integrations_catalog.json."
        )

    # Process registry-based platforms
    for platform_id, platform in platforms.items():
        meta = catalog.get(platform_id, {})

        # Skip if this platform is marked as api_connector in the catalog
        if meta.get("api_connector"):
            continue

        features = _derive_features(platform, meta)
        support_status_tag = _get_support_status_tag(platform)

        title = meta.get("title") or dp_display_names.get(platform_id) or platform.name
        description = meta.get(
            "description", f"{platform.name} integration with DataHub."
        )
        img_path = meta.get("img_path", f"img/logos/platforms/{platform_id}.svg")
        doc_path = meta.get(
            "doc_path_override",
            f"docs/generated/ingestion/sources/{platform_id}",
        )

        tags: Dict[str, str] = {
            "Platform Type": _resolve_platform_type(meta),
            "Connection Type": meta.get("connection_type", "Pull"),
            "Features": ", ".join(features),
        }
        if support_status_tag:
            tags["Support Status"] = support_status_tag

        entries.append(
            {
                "Path": doc_path,
                "imgPath": img_path,
                "Title": title,
                "Description": description,
                "tags": tags,
            }
        )

    # Process external integrations, API-based cards, and supported_via
    # variants from catalog
    for platform_id, meta in catalog.items():
        is_external = meta.get("external", False)
        is_api = meta.get("api_connector", False)
        supported_via = meta.get("supported_via")

        # Skip registry connectors (already processed above)
        if not is_external and not is_api and not supported_via:
            if platform_id in platforms:
                continue

        # Skip external entries that were already in the registry
        if is_external and platform_id in platforms:
            continue

        # For supported_via variants, inherit from the parent platform
        if supported_via and supported_via in platforms:
            entries.append(
                _build_variant_entry(
                    platform_id=platform_id,
                    meta=meta,
                    parent=platforms[supported_via],
                    parent_meta=catalog.get(supported_via, {}),
                )
            )
            continue

        features_list = meta.get("extra_features", [])
        connection_type = "API" if is_api else meta.get("connection_type", "Pull")
        tags = {
            "Platform Type": _resolve_platform_type(meta),
            "Connection Type": connection_type,
            "Features": ", ".join(features_list),
        }
        if meta.get("support_status"):
            tags["Support Status"] = meta["support_status"]

        entry: Dict[str, Any] = {
            "Path": meta.get(
                "doc_path_override",
                "docs/api/datahub-apis" if is_api else "",
            ),
            "imgPath": meta.get(
                "img_path",
                f"img/logos/platforms/{platform_id}.svg",
            ),
            "Title": meta.get("title", platform_id),
            "Description": meta.get("description", ""),
            "tags": tags,
        }

        if is_api:
            entry["isApiConnector"] = True
            if meta.get("requestNativeUrl"):
                entry["requestNativeUrl"] = meta["requestNativeUrl"]

        entries.append(entry)

    # Sort by title
    entries.sort(key=lambda x: x["Title"].lower())

    output = {"ingestionSources": entries}
    with open(output_path, "w") as f:
        json.dump(output, f, indent=2)
        f.write("\n")

    logger.info(
        f"Generated integrations.json with {len(entries)} entries at {output_path}"
    )


@click.command()
@click.option("--out-dir", type=str, required=True)
@click.option(
    "--connector-registry-dir",
    type=str,
    required=True,
    help="Directory containing connector_registry/ with package JSON files",
)
@click.option("--extra-docs", type=str, required=False)
@click.option("--source", type=str, required=False)
@click.option(
    "--integrations-output",
    type=str,
    required=False,
    help="Path to write generated integrations.json",
)
@click.option(
    "--data-platforms-yaml",
    type=str,
    required=False,
    help="Path to data-platforms.yaml for title/logo fallback",
)
def generate(  # noqa: C901
    out_dir: str,
    connector_registry_dir: str,
    extra_docs: Optional[str] = None,
    source: Optional[str] = None,
    integrations_output: Optional[str] = None,
    data_platforms_yaml: Optional[str] = None,
) -> None:
    plugin_metrics = PluginMetrics()
    platform_metrics = PlatformMetrics()

    platforms: Dict[str, Platform] = {}

    # Load connector registry data
    try:
        capability_data = load_connector_registry(connector_registry_dir)
        logger.info(f"Loaded connector registry from {connector_registry_dir}")
    except Exception as e:
        logger.error(f"Failed to load connector registry: {e}")
        sys.exit(1)

    # Use the union of source registry and connector registry so that plugins
    # with uninstalled extras (e.g. rdf) still get docs generated.
    all_plugin_names = sorted(
        set(source_registry.mapping.keys())
        | set(capability_data.get("plugin_details", {}).keys())
    )
    for plugin_name in all_plugin_names:
        logger.info(f"Processing plugin: {plugin_name}")
        if source and source != plugin_name:
            continue

        if plugin_name in DENY_LIST:
            logger.info(f"Skipping {plugin_name} as it is on the deny list")
            continue

        plugin_metrics.discovered += 1
        try:
            if plugin_name in capability_data.get("plugin_details", {}):
                # Use capability data
                plugin_data = capability_data["plugin_details"][plugin_name]
                plugin = create_plugin_from_capability_data(
                    plugin_name, plugin_data, out_dir=out_dir
                )
            else:
                logger.error(f"Plugin {plugin_name} not found in capability data")
                plugin_metrics.failed += 1
                continue
        except Exception as e:
            logger.error(
                f"Failed to load {plugin_name} due to exception {e}", exc_info=e
            )
            plugin_metrics.failed += 1
            continue
        else:
            plugin_metrics.loaded += 1

            # Add to the platform list if not already present.
            platforms.setdefault(
                plugin.platform_id,
                Platform(
                    id=plugin.platform_id,
                    name=plugin.platform_name,
                ),
            ).add_plugin(plugin_name=plugin.name, plugin=plugin)

    if extra_docs:
        for path in glob.glob(f"{extra_docs}/**/*[.md|.yaml|.yml]", recursive=True):
            # glob joins with os.sep, but the patterns below expect "/".
            path = path.replace(os.sep, "/")
            logger.info(f"Processing extra doc: {path}")
            if m := re.search("/docs/sources/(.*)/(.*).md", path):
                platform_name = m.group(1).lower()  # TODO: rename this to platform_id
                file_name = m.group(2)
                destination_md: str = (
                    f"../docs/generated/ingestion/sources/{platform_name}.md"
                )

                with open(path, "r", encoding="utf-8") as doc_file:
                    file_contents = doc_file.read()
                final_markdown = rewrite_markdown(file_contents, path, destination_md)
                validate_source_doc_headings(path, final_markdown)

                if file_name == "README":
                    # README goes as platform level docs
                    # all other docs are assumed to be plugin level
                    platforms[platform_name].custom_docs_pre = final_markdown

                elif "_" in file_name:
                    plugin_doc_parts = file_name.split("_")
                    if len(plugin_doc_parts) != 2:
                        raise ValueError(
                            f"{file_name} needs to be of the form <plugin>_pre.md or <plugin>_post.md"
                        )
                    plugin_name, suffix = plugin_doc_parts
                    if suffix == "pre":
                        platforms[platform_name].plugins[
                            plugin_name
                        ].custom_docs_pre = final_markdown
                    elif suffix == "post":
                        platforms[platform_name].plugins[
                            plugin_name
                        ].custom_docs_post = final_markdown
                    else:
                        raise ValueError(
                            f"{file_name} needs to be of the form <plugin>_pre.md or <plugin>_post.md"
                        )

                else:
                    raise ValueError(
                        f"{file_name} must be README or of the form <plugin>_pre.md / <plugin>_post.md"
                    )
            elif yml_match := re.search("/docs/sources/(.*)/(.*)_recipe.yml", path):
                platform_name = yml_match.group(1).lower()
                plugin_name = yml_match.group(2)
                platforms[platform_name].plugins[
                    plugin_name
                ].starter_recipe = pathlib.Path(path).read_text(encoding="utf-8")

    for platform in platforms.values():
        if not platform.custom_docs_pre:
            raise ValueError(
                f"Missing README.md docs for platform '{platform.id}'. "
                "Each platform must provide README.md with required sections."
            )
        for plugin_name, plugin in platform.plugins.items():
            if not plugin.custom_docs_pre:
                raise ValueError(
                    f"Missing {plugin_name}_pre.md for platform '{platform.id}'. "
                    "Each module must provide a _pre.md file with required sections."
                )
            if not plugin.custom_docs_post:
                raise ValueError(
                    f"Missing {plugin_name}_post.md for platform '{platform.id}'. "
                    "Each module must provide a _post.md file with required sections."
                )

    sources_dir = f"{out_dir}/sources"
    os.makedirs(sources_dir, exist_ok=True)

    # Load integrations catalog once for SEO meta descriptions on platform pages.
    # The catalog already powers the /integrations page; reusing it here ensures
    # the meta description matches the marketing card copy for each connector.
    catalog_descriptions: Dict[str, str] = {}
    if extra_docs:
        catalog_path = os.path.join(extra_docs, "integrations_catalog.json")
        if os.path.exists(catalog_path):
            with open(catalog_path) as cf:
                catalog_for_desc: Dict[str, Any] = json.load(cf)
            for pid, entry in catalog_for_desc.items():
                desc = entry.get("description")
                if desc:
                    catalog_descriptions[pid] = desc

    # Sort platforms by platform name.
    platforms = dict(sorted(platforms.items(), key=lambda x: x[1].name.casefold()))

    i = 0
    for platform_id, platform in platforms.items():
        logger.info(
            f"Generating docs for platform {platform.name} with id {platform_id}"
        )
        if source and platform_id != source:
            continue
        platform_metrics.discovered += 1
        platform_doc_file = f"{sources_dir}/{platform_id}.md"
        # if "name" not in platform_docs:
        #     # We seem to have discovered written docs that corresponds to a platform, but haven't found linkage to it from the source classes
        #     warning_msg = f"Failed to find source classes for platform {platform_id}. Did you remember to annotate your source class with @platform_name({platform_id})?"
        #     logger.error(warning_msg)
        #     metrics["source_platforms"]["warnings"].append(warning_msg)  # type: ignore
        #     continue

        with open(platform_doc_file, "w", encoding="utf-8") as f:
            i += 1
            description = catalog_descriptions.get(platform_id)
            f.write("---\n")
            f.write(f"sidebar_position: {i}\n")
            if description:
                # json.dumps yields a YAML-compatible double-quoted string.
                f.write(f"description: {json.dumps(description)}\n")
            f.write("---\n\n")
            f.write(
                "import Tabs from '@theme/Tabs';\nimport TabItem from '@theme/TabItem';\n\n"
            )
            f.write(f"# {platform.name}\n")

            if len(platform.plugins) > 1:
                # More than one plugin used to provide integration with this platform
                f.write(
                    f"There are {len(platform.plugins)} sources that provide integration with {platform.name}\n"
                )
                f.write("\n")
                f.write("<table>\n")
                f.write("<tr>")
                for col_header in ["Source Module", "Documentation"]:
                    f.write(f"<td>{col_header}</td>")
                f.write("</tr>")

                # Sort plugins in the platform.
                # It's a dict, so we need to recreate it.
                platform.plugins = dict(
                    sorted(
                        platform.plugins.items(),
                        key=lambda x: str(x[1].doc_order) if x[1].doc_order else x[0],
                    )
                )

                #                f.write("| Source Module | Documentation |\n")
                #                f.write("| ------ | ---- |\n")
                for plugin_name, plugin in platform.plugins.items():
                    f.write("<tr>\n")
                    f.write(f"<td>\n\n`{plugin_name}`\n\n</td>\n")
                    f.write(
                        f"<td>\n\n\n{plugin.source_docstring or ''} [Read more...](#module-{plugin_name})\n\n\n</td>\n"
                    )
                    f.write("</tr>\n")
                #                    f.write(
                #                        f"| `{plugin}` | {get_snippet(platform_docs['plugins'][plugin]['source_doc'])}[Read more...](#module-{plugin}) |\n"
                #                    )
                f.write("</table>\n\n")
            # Insert platform-level authored docs from README.md before module docs.
            f.write("\n")
            f.write((platform.custom_docs_pre or "").strip())
            f.write("\n")

            for plugin_name, plugin in platform.plugins.items():
                # Always use ### for all content sections (consistent baseline)
                section_heading = "###"

                # Always show the module name for consistency (single and multi-plugin)
                f.write(f"\n\n## Module `{plugin_name}`\n")
                if plugin.support_status != SupportStatus.UNKNOWN:
                    f.write(get_support_status_badge(plugin.support_status) + "\n\n")
                f.write(f"\n{section_heading} Important Capabilities\n")
                if plugin.capabilities and len(plugin.capabilities):
                    f.write("| Capability | Status | Notes |\n")
                    f.write("| ---------- | ------ | ----- |\n")
                    for cap_setting in plugin.capabilities:
                        description = cap_setting.description
                        if not description.endswith("."):
                            description += "."
                        if cap_setting.subtype_modifier:
                            description += f" Supported for types - {', '.join(cap_setting.subtype_modifier)}."
                        f.write(
                            f"| {get_capability_text(cap_setting.capability)} | {get_capability_supported_badge(cap_setting.supported)} | {description} |\n"
                        )
                else:
                    f.write(
                        "Capability metadata is not explicitly declared for this module. "
                        "Refer to module documentation and configuration sections below.\n"
                    )
                f.write("\n")

                # PRE authored module docs (<module>_pre.md).
                f.write(f"{(plugin.custom_docs_pre or '').strip()}\n\n")

                # Always show Install the Plugin section
                f.write(f"\n{section_heading} Install the Plugin\n")
                f.write("```shell\n")
                f.write(f"pip install 'acryl-datahub[{plugin_name}]'\n")
                f.write("```\n")
                f.write(f"\n{section_heading} Starter Recipe\n")
                if plugin.starter_recipe:
                    f.write(
                        "Check out the following recipe to get started with ingestion! See [below](#config-details) for full configuration options.\n\n\n"
                    )
                    f.write(
                        "For general pointers on writing and running a recipe, see our [main recipe guide](../../../../metadata-ingestion/README.md#recipes).\n"
                    )
                    f.write("```yaml\n")
                    f.write(plugin.starter_recipe)
                    f.write("\n```\n")
                else:
                    f.write(
                        "A starter recipe is not currently available for this module. "
                        "Use the configuration schema below to build a recipe.\n"
                    )

                f.write(f"\n{section_heading} Config Details\n")
                if plugin.config_json_schema:
                    assert plugin.config_md is not None
                    f.write(
                        """<Tabs>
                <TabItem value="options" label="Options" default>\n\n"""
                    )
                    f.write(
                        "Note that a `.` is used to denote nested fields in the YAML recipe.\n\n"
                    )
                    # f.write(
                    #     "\n<details open>\n<summary>View All Configuration Options</summary>\n\n"
                    # )
                    f.write(plugin.config_md)
                    f.write("\n\n")
                    # f.write("\n</details>\n\n")
                    f.write(
                        f"""</TabItem>
<TabItem value="schema" label="Schema">

The [JSONSchema](https://json-schema.org/) for this configuration is inlined below.\n\n
```javascript
{plugin.config_json_schema}
```\n\n
</TabItem>
</Tabs>\n\n"""
                    )
                else:
                    f.write(
                        "Configuration schema is not auto-generated for this module. "
                        "Refer to the source code coordinates and module guidance below.\n\n"
                    )

                # POST authored module docs (<module>_post.md).
                f.write(f"{(plugin.custom_docs_post or '').strip()}\n\n")

                if plugin.classname:
                    f.write(f"\n{section_heading} Code Coordinates\n")
                    f.write(f"- Class Name: `{plugin.classname}`\n")
                    if plugin.filename:
                        f.write(
                            f"- Browse on [GitHub](../../../../metadata-ingestion/{plugin.filename})\n\n"
                        )
                plugin_metrics.generated += 1

            f.write(
                f"\n:::tip Questions?\n\n"
                f"If you've got any questions on configuring ingestion for {platform.name}, feel free to ping us on [our Slack](https://datahub.com/slack).\n"
                f":::\n"
            )
            platform_metrics.generated += 1
    print("Ingestion Documentation Generation Complete")
    print("############################################")
    print(
        json.dumps(
            {
                "plugin_metrics": dataclasses.asdict(plugin_metrics),
                "platform_metrics": dataclasses.asdict(platform_metrics),
            },
            indent=2,
        )
    )
    print("############################################")
    if plugin_metrics.failed > 0:
        sys.exit(1)

    # Create Lineage doc
    generate_lineage_doc(platforms)

    # Generate the SQL/Data Profiling supported-sources table that gets
    # inlined into metadata-ingestion/docs/dev_guides/sql_profiles.md.
    generate_sql_profiling_support_table(platforms)

    # Generate the Operation Capture supported-sources table that gets
    # inlined into docs/api/tutorials/operations.md.
    generate_operation_capture_support_table(platforms)

    # Generate filterTagIndexes.json for the integrations page
    if integrations_output and extra_docs:
        catalog_path = os.path.join(extra_docs, "integrations_catalog.json")
        if os.path.exists(catalog_path):
            generate_filter_tag_indexes(
                platforms=platforms,
                catalog_path=catalog_path,
                output_path=integrations_output,
                data_platforms_yaml_path=data_platforms_yaml,
            )
        else:
            logger.warning(
                f"integrations_catalog.json not found at {catalog_path} — skipping integrations.json generation"
            )


def generate_lineage_doc(platforms: Dict[str, Platform]) -> None:
    source_dir = "../docs/generated/lineage"
    os.makedirs(source_dir, exist_ok=True)
    doc_file = f"{source_dir}/automatic-lineage-extraction.md"
    with open(doc_file, "w+", encoding="utf-8") as f:
        f.write(
            """
# Automatic Lineage Extraction

DataHub supports **[automatic table- and column-level lineage detection](#automatic-lineage-extraction-support)** from BigQuery, Snowflake, dbt, Looker, PowerBI, and 20+ modern data tools. 
For data tools with limited native lineage tracking, [**DataHub's SQL Parser**](../../lineage/sql_parsing.md) generates lineage for 97-99% of queries in our benchmarks (lineage coverage; correctness is tested separately), ensuring teams will have high quality lineage graphs across all corners of their data stack.

## Types of Lineage Connections

Types of lineage connections supported in DataHub and the example codes are as follows.

* [Dataset to Dataset](../../../metadata-ingestion/examples/library/lineage_dataset_add.py)
* [DataJob to DataFlow](../../../metadata-ingestion/examples/library/lineage_job_dataflow.py)
* [DataJob to Dataset](../../../metadata-ingestion/examples/library/lineage_dataset_job_dataset.py)
* [Chart to Dashboard](../../../metadata-ingestion/examples/library/lineage_chart_dashboard.py)
* [Chart to Dataset](../../../metadata-ingestion/examples/library/lineage_dataset_chart.py)

## Automatic Lineage Extraction Support

This is a summary of automatic lineage extraction support in our data source. Please refer to the **Important Capabilities** table in the source documentation. Note that even if the source does not support automatic extraction, you can still add lineage manually using our API & SDKs.\n"""
        )

        f.write(
            "\n| Source | Table-Level Lineage | Column-Level Lineage | Related Configs |\n"
        )
        f.write("| ---------- | ------ | ----- |----- |\n")

        for platform_id, platform in platforms.items():
            for plugin in sorted(
                platform.plugins.values(),
                key=lambda x: str(x.doc_order) if x.doc_order else x.name,
            ):
                if len(platform.plugins) > 1:
                    # We only need to show this if there are multiple modules.
                    platform_plugin_name = f"{platform.name} `{plugin.name}`"
                else:
                    platform_plugin_name = platform.name

                # Initialize variables
                table_level_supported = "❌"
                column_level_supported = "❌"
                config_names = ""

                if plugin.capabilities and len(plugin.capabilities):
                    plugin_capabilities = plugin.capabilities

                    for cap_setting in plugin_capabilities:
                        capability_text = get_capability_text(cap_setting.capability)
                        capability_supported = get_capability_supported_badge(
                            cap_setting.supported
                        )

                        if (
                            capability_text == "Table-Level Lineage"
                            and capability_supported == "✅"
                        ):
                            table_level_supported = "✅"

                        if (
                            capability_text == "Column-level Lineage"
                            and capability_supported == "✅"
                        ):
                            column_level_supported = "✅"

                if not (
                    table_level_supported == "❌" and column_level_supported == "❌"
                ):
                    if plugin.config_json_schema:
                        config_properties = json.loads(plugin.config_json_schema).get(
                            "properties", {}
                        )
                        config_names = "<br />".join(
                            [
                                f"- {property_name}"
                                for property_name, property_schema in (
                                    config_properties.items()
                                )
                                if "lineage" in property_name
                                and not is_removed_property(property_schema)
                            ]
                        )
                lineage_not_applicable_sources = [
                    "azure-ad",
                    "csv",
                    "demo-data",
                    "dynamodb",
                    "iceberg",
                    "json-schema",
                    "ldap",
                    "openapi",
                    "pulsar",
                    "sqlalchemy",
                ]
                if platform_id not in lineage_not_applicable_sources:
                    f.write(
                        f"| [{platform_plugin_name}](../../generated/ingestion/sources/{platform_id}.md) | {table_level_supported} | {column_level_supported} | {config_names}|\n"
                    )

        f.write(
            """
        
## SQL Parser Lineage Extraction

If you're using a different database system for which we don't support column-level lineage out of the box, but you do have a database query log available, 
we have a SQL queries connector that generates column-level lineage and detailed table usage statistics from the query log.

If these does not suit your needs, you can use the new `DataHubGraph.parse_sql_lineage()` method in our SDK. (See the source code [here](https://docs.datahub.com/docs/python-sdk/clients/graph-client))

For more information, refer to the [Extracting Column-Level Lineage from SQL](https://datahub.com/blog/extracting-column-level-lineage-from-sql/) 


:::tip Our Roadmap
We're actively working on expanding lineage support for new data sources.
Visit our [Official Roadmap](https://feature-requests.datahubproject.io/roadmap) for upcoming updates!
:::

## References

- [DataHub Basics: Lineage 101](https://www.youtube.com/watch?v=rONGpsndzRw&t=1s)
- [DataHub November 2022 Town Hall](https://www.youtube.com/watch?v=BlCLhG8lGoY&t=1s) - Including Manual Lineage Demo
- [Data in Context: Lineage Explorer in DataHub](https://blog.datahubproject.io/data-in-context-lineage-explorer-in-datahub-a53a9a476dc4)
- [Harnessing the Power of Data Lineage with DataHub](https://blog.datahubproject.io/harnessing-the-power-of-data-lineage-with-datahub-ad086358dec4)
- [Data Lineage: What It Is And Why It Matters](https://blog.datahubproject.io/data-lineage-what-it-is-and-why-it-matters-1a8d9846f0bd)
                        """
        )

    print("Lineage Documentation Generation Complete")


def generate_sql_profiling_support_table(platforms: Dict[str, Platform]) -> None:
    """Generate a markdown table of all sources that declare DATA_PROFILING support.

    The output is a partial markdown file (just the table, no headings) intended to
    be inlined into ``metadata-ingestion/docs/dev_guides/sql_profiles.md`` via the
    ``{{ inline }}`` directive in ``docs-website/generateDocsDir.ts``.

    The output extension is ``.md.snippet`` (not ``.md``) so that
    ``generateDocsDir.ts`` does not pick it up as a standalone doc page in its
    ``.md`` discovery glob — that would fail title-detection because a table
    fragment has no ``# H1`` header.

    Source links are written relative to the host doc's location
    (``metadata-ingestion/docs/dev_guides/``) since ``markdown_rewrite_urls`` runs
    before inline expansion in the docs-website build pipeline.
    """
    out_dir = "../docs/generated/ingestion"
    os.makedirs(out_dir, exist_ok=True)
    out_file = f"{out_dir}/sql_profiling_support_table.md.snippet"

    rows: List[Dict[str, str]] = []
    for platform_id, platform in platforms.items():
        for plugin in platform.plugins.values():
            if not plugin.capabilities:
                continue
            profiling_cap = next(
                (
                    cap
                    for cap in plugin.capabilities
                    if cap.capability == SourceCapability.DATA_PROFILING
                    and cap.supported
                ),
                None,
            )
            if profiling_cap is None:
                continue

            if len(platform.plugins) > 1:
                display_name = f"{platform.name} `{plugin.name}`"
            else:
                display_name = platform.name

            notes = (profiling_cap.description or "").strip()
            if notes and not notes.endswith("."):
                notes += "."

            rows.append(
                {
                    "name": display_name,
                    "platform_id": platform_id,
                    "notes": notes,
                }
            )

    rows.sort(key=lambda r: r["name"].casefold())

    with open(out_file, "w") as f:
        f.write("| Source | Notes |\n")
        f.write("| ------ | ----- |\n")
        for row in rows:
            link = f"../../../docs/generated/ingestion/sources/{row['platform_id']}.md"
            f.write(f"| [{row['name']}]({link}) | {row['notes']} |\n")

    print(
        f"SQL Profiling Support Table Generation Complete ({len(rows)} sources) -> {out_file}"
    )


def generate_operation_capture_support_table(platforms: Dict[str, Platform]) -> None:
    """Generate a markdown table of all sources that declare OPERATION_CAPTURE support.

    The output is a partial markdown file that gets inlined into
    ``docs/api/tutorials/operations.md`` via the docs build inline directive.

    Source links are written relative to ``docs/api/tutorials/operations.md`` since
    ``markdown_rewrite_urls`` runs before inline expansion in the docs-website
    build pipeline.
    """
    out_dir = "../docs/generated/ingestion"
    os.makedirs(out_dir, exist_ok=True)
    out_file = f"{out_dir}/operation_capture_support_table.md.snippet"

    rows: List[Dict[str, str]] = []
    for platform_id, platform in platforms.items():
        for plugin in platform.plugins.values():
            if not plugin.capabilities:
                continue
            operation_cap = next(
                (
                    cap
                    for cap in plugin.capabilities
                    if cap.capability == SourceCapability.OPERATION_CAPTURE
                    and cap.supported
                ),
                None,
            )
            if operation_cap is None:
                continue

            if len(platform.plugins) > 1:
                display_name = f"{platform.name} `{plugin.name}`"
            else:
                display_name = platform.name

            notes = (operation_cap.description or "").strip()
            if notes and not notes.endswith("."):
                notes += "."

            rows.append(
                {
                    "name": display_name,
                    "platform_id": platform_id,
                    "notes": notes,
                }
            )

    rows.sort(key=lambda r: r["name"].casefold())

    with open(out_file, "w") as f:
        f.write("| Source | Notes |\n")
        f.write("| ------ | ----- |\n")
        for row in rows:
            link = f"../../generated/ingestion/sources/{row['platform_id']}.md"
            f.write(f"| [{row['name']}]({link}) | {row['notes']} |\n")

    print(
        f"Operation Capture Support Table Generation Complete ({len(rows)} sources) -> {out_file}"
    )


if __name__ == "__main__":
    logger.setLevel("INFO")
    generate()
