#!/usr/bin/env python3
"""Validate pinned examples and regenerate standard pages and the context catalog."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from datetime import date
from pathlib import Path
from typing import TypeAlias

import yaml
from jsonschema.exceptions import SchemaError, ValidationError
from jsonschema.validators import validator_for

Json: TypeAlias = "dict[str, Json] | list[Json] | str | int | float | bool | None"
ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent.parent
OVERVIEW = Path("docs/standards/overview.md")
TEXT_LANGUAGES = {
    ".md": "markdown", ".mdx": "markdown", ".txt": "text",
    ".py": "python", ".sh": "bash", ".bash": "bash", ".zsh": "bash",
    ".js": "javascript", ".ts": "typescript", ".rb": "ruby", ".pl": "perl",
    ".ps1": "powershell", ".json": "json", ".yaml": "yaml", ".yml": "yaml",
    ".toml": "toml", ".csv": "csv", ".sql": "sql",
}


def mapping(value: Json) -> dict[str, Json]:
    if not isinstance(value, dict):
        raise ValueError(f"Expected a mapping, got {type(value).__name__}")
    return value


def sequence(value: Json) -> list[Json]:
    if not isinstance(value, list):
        raise ValueError("Expected a list")
    return value


def string(value: Json) -> str:
    if not isinstance(value, str):
        raise ValueError("Expected a string")
    return value


def cell(value: str) -> str:
    return value.replace("|", "&#124;").replace("\n", " ")


def fenced(text: str, language: str) -> str:
    # Prettier rewrites fences to the shortest safe length; match it so formatting and --check agree.
    longest = max((len(run) for run in re.findall(r"`{3,}", text)), default=2)
    fence = "`" * max(3, longest + 1)
    return f"{fence}{language}\n{text}\n{fence}"


def table(headers: list[str], rows: list[list[str]]) -> str:
    escaped = [[cell(item) for item in row] for row in [headers, *rows]]
    widths = [max(3, *(len(row[index]) for row in escaped)) for index in range(len(headers))]
    escaped.insert(1, ["-" * width for width in widths])
    return "\n".join(
        "| " + " | ".join(item.ljust(width) for item, width in zip(row, widths)) + " |"
        for row in escaped
    )


def versions_table(config: dict[str, Json]) -> str:
    if config.get("checker") == "rdf":
        documents = [mapping(item) for item in sequence(config["versions"])]
        tables = [table(["Document", "Publication date", "W3C status", "Use it?"], [
            [f"[{string(item['label'])}]({string(sequence(item['sources'])[0])})",
             string(item["period"]), string(item["status"]), string(item["use"])]
            for item in documents if bool(item.get("collapsed", False)) == collapsed
        ]) for collapsed in (False, True)]
        return (tables[0] + "\n\n<details>\n<summary>More W3C documents</summary>\n\n"
                + tables[1] + "\n\n</details>")
    if config.get("checker") == "odcs":
        versions = [mapping(item) for item in sequence(config["versions"])]
        return table(["Version", "Release date", "Status", "What changed"], [
            [f"[{string(item['label'])}]({string(sequence(item['sources'])[-1])})",
             string(item["period"]), string(item["status"]), string(item["summary"])]
            for item in versions
        ])
    if config.get("checker") == "agent_skills":
        milestones = [mapping(item) for item in sequence(config["versions"])]
        return table(["Date", "Milestone", "What changed"], [
            [string(item["period"]), string(item["label"]),
             f"{string(item['summary'])} [Source]({string(item['source'])})."]
            for item in milestones
        ])
    rows = []
    for entry in sequence(config["versions"]):
        version = mapping(entry)
        rows.append([
            string(version["label"]), string(version["period"]),
            string(version["status"]), string(version["use"]),
        ])
    return table(["Version", "Date or period", "Status", "Use it?"], rows)


def catalog_table() -> str:
    entries: dict[str, dict[str, Json]] = {}
    for item in sequence(yaml.safe_load((ROOT / "catalog.yaml").read_text())):
        entry = mapping(item)
        standard = string(entry["standard"])
        if standard in entries:
            raise ValueError(f"Duplicate catalog entry: {standard}")
        entries[standard] = entry
    for path in sorted((ROOT / "versions").glob("*.yaml")):
        config = mapping(yaml.safe_load(path.read_text()))
        entry = dict(mapping(config["catalog"] if "catalog" in config else entries[path.stem]))
        versions = [mapping(version) for version in sequence(config["versions"])]
        if "current_version" in entry:
            matches = [version for version in versions if version["label"] == entry["current_version"]]
            if len(matches) != 1:
                raise ValueError(f"Catalog current_version must match one version in {path.name}")
            current = matches[0]
        else:
            if not versions:
                raise ValueError(f"{path.name} lists no versions for its catalog row")
            current = versions[-1]
        entry.update(
            spec_url=os.path.relpath(string(config["page"]), OVERVIEW.parent),
            version=current["label"],
            version_date=current["period"],
            sources=list(reversed(sequence(current["sources"]))),
            last_checked=config["last_checked"],
        )
        # A full page replaces its catalog-only entry when the manifest arrives.
        entries[path.stem] = entry
    groups: dict[str, list[list[str]]] = {"format": [], "delivery": []}
    for entry in entries.values():
        group = string(entry["group"])
        if group not in groups:
            raise ValueError(f"Unknown catalog group: {group}")
        sources = [string(source) for source in sequence(entry["sources"])]
        if not sources or any(not source.startswith("https://") for source in sources):
            raise ValueError("Catalog entries need HTTPS sources")
        checked = string(entry["last_checked"])
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", checked):
            raise ValueError(f"last_checked must be YYYY-MM-DD: {checked!r}")
        date.fromisoformat(checked)
        version = string(entry["version"])
        version_date = string(entry["version_date"])
        version_label = f"[{version}]({sources[0]})"
        if version_date:
            version_label += f" ({version_date})"
        groups[group].append([
            f"[{string(entry['name'])}]({string(entry['spec_url'])})",
            string(entry["context"]),
            string(entry["steward"]),
            f"{version_label}: {string(entry['status'])}",
            checked,
        ])
    headers = ["Standard", "Context", "Steward and stage", "Version and status", "Last checked"]
    return "\n\n".join(
        f"### {heading}\n\n" + table(headers, sorted(groups[group]))
        for group, heading in [
            ("format", "What context is written in"),
            ("delivery", "How context reaches agents"),
        ]
    )


def generate_catalog(check: bool) -> bool:
    path = REPO / OVERVIEW
    original = path.read_text()
    generated = replace_block(original, "catalog", catalog_table())
    if generated != original:
        if check:
            print(f"FAIL {OVERVIEW}: generated content is stale", file=sys.stderr)
            return False
        path.write_text(generated)
        print(f"WROTE {OVERVIEW}")
    print(f"PASS overview: catalog {'is current' if check else 'regenerated'}")
    return True


def bundle_blocks(config: dict[str, Json]) -> dict[str, str]:
    from checks.okf import check_bundle

    pins = [mapping(item) for item in sequence(config["rulesets"])]
    ids = {string(pin["id"]) for pin in pins}
    blocks: dict[str, str] = {}
    for item in sequence(config["examples"]):
        entry = mapping(item)
        path = ROOT / string(entry["file"])
        if string(entry["rules"]) not in ids:
            raise ValueError(f"Unknown example rule pin: {entry['rules']}")
        own = check_bundle(path, string(entry["rules"]), require_version=True)
        if own.errors:
            raise ValueError(f"{entry['file']}: {own.errors}")
        if "expected_paths" in entry and own.paths != mapping(entry["expected_paths"]):
            raise ValueError(f"Path resolution differs: {entry['file']}")
        print(f"PASS {entry['file']} against {entry['rules']}")
        if "marker" in entry:
            files = [
                file for file in sorted(path.rglob("*.md"))
                if file.resolve().is_relative_to(path.resolve())
                and not (string(entry["rules"]) == "0.3"
                         and any(part.startswith(".") for part in file.relative_to(path).parts))
            ]
            tree = "bundle/\n" + "\n".join("  " + file.relative_to(path).as_posix() for file in files)
            blocks[string(entry["marker"])] = "```text\n" + tree + "\n```\n\n" + "\n\n".join(
                f"`{file.relative_to(path)}`:\n\n{fenced(file.read_text(encoding='utf-8').rstrip(), 'markdown')}" for file in files)
    return blocks


def skill_blocks(config: dict[str, Json]) -> dict[str, str]:
    from checks.agent_skills import check_skill

    ids = {string(mapping(item)["id"]) for item in sequence(config["rulesets"])}
    blocks: dict[str, str] = {}
    for item in sequence(config["examples"]):
        entry = mapping(item)
        path = ROOT / string(entry["file"])
        pin = string(entry["rules"])
        if pin not in ids:
            raise ValueError(f"Unknown example rule pin: {pin}")
        result = check_skill(path, pin)
        if result.errors:
            raise ValueError(f"{entry['file']}: {result.errors}")
        print(f"PASS {entry['file']} against {pin}")
        if "marker" in entry:
            files = sorted(file for file in path.rglob("*") if file.is_file())
            tree = path.name + "/\n" + "\n".join("  " + file.relative_to(path).as_posix() for file in files)
            rendered = [fenced(tree, "text")]
            for file in files:
                language = TEXT_LANGUAGES.get(file.suffix.lower())
                if language is None:
                    continue
                try:
                    content = file.read_text(encoding="utf-8").rstrip()
                except (OSError, UnicodeError) as error:
                    raise ValueError(f"{file}: {error}") from error
                rendered.append(f"`{file.relative_to(path)}`:\n\n{fenced(content, language)}")
            blocks[string(entry["marker"])] = "\n\n".join(rendered)
    return blocks


def rdf_blocks(config: dict[str, Json]) -> dict[str, str]:
    from checks.rdf import check_equivalent

    examples = [mapping(item) for item in sequence(config["examples"])]
    if len(examples) != 2 or {entry["format"] for entry in examples} != {"turtle", "json-ld"}:
        raise ValueError("RDF examples need one Turtle and one JSON-LD file")
    paths = {string(entry["format"]): ROOT / string(entry["file"]) for entry in examples}
    shapes = mapping(config["shapes"])
    shapes_path = ROOT / string(shapes["file"])
    check_equivalent(paths["turtle"], paths["json-ld"], shapes_path)
    print("PASS RDF examples: Turtle and JSON-LD are isomorphic; S13, S14, S27, language-tag policy, and SHACL conform")
    blocks = {
        string(entry["marker"]): fenced(
            (ROOT / string(entry["file"])).read_text(encoding="utf-8").rstrip(),
            "turtle" if entry["format"] == "turtle" else "json"
        )
        for entry in examples
    }
    blocks[string(shapes["marker"])] = fenced(shapes_path.read_text(encoding="utf-8").rstrip(), "turtle")
    return blocks


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects duplicate mapping keys, so the validated document matches the displayed file."""


def _construct_unique_mapping(loader: yaml.SafeLoader, node: yaml.MappingNode):  # type: ignore[no-untyped-def]
    seen: set = set()
    for key_node, _ in node.value:
        # `<<` merge keys are expanded by SafeLoader; only the mapping's own keys must be unique.
        if key_node.tag == "tag:yaml.org,2002:merge":
            continue
        key = loader.construct_object(key_node, deep=True)
        if key in seen:
            raise ValueError(f"Duplicate key {key!r} at line {key_node.start_mark.line + 1}")
        seen.add(key)
    # Delegate to SafeLoader's two-phase constructor so merges and self-referencing aliases still work.
    yield from yaml.SafeLoader.construct_yaml_map(loader, node)


_UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping)


def _unique_json_object(pairs: list[tuple[str, Json]]) -> dict[str, Json]:
    result: dict[str, Json] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate key {key!r}")
        result[key] = value
    return result


def load_example(source: str, language: str) -> Json:
    if language == "json":
        return json.loads(source, object_pairs_hook=_unique_json_object)
    return yaml.load(source, Loader=_UniqueKeyLoader)  # noqa: S506 - SafeLoader subclass


def replace_block(page: str, name: str, content: str) -> str:
    start = f"<!-- generated:{name} start -->"
    end = f"<!-- generated:{name} end -->"
    if page.count(start) != 1 or page.count(end) != 1 or page.index(start) > page.index(end):
        raise ValueError(f"Expected exactly one ordered marker pair for {name}")
    first, rest = page.split(start)
    _, last = rest.split(end)
    return f"{first}{start}\n\n{content}\n\n{end}{last}"


def odcs_blocks(config: dict[str, Json], schemas: dict[str, dict[str, Json]]) -> dict[str, str]:
    from checks.odcs import check_contract

    blocks: dict[str, str] = {}
    for item in sequence(config["examples"]):
        entry = mapping(item)
        path = ROOT / string(entry["file"])
        expected = None
        if "expected_error" in entry:
            error = mapping(entry["expected_error"])
            expected = (string(error["path"]), string(error["validator"]))
        check_contract(path, schemas[string(entry["schema"])], expected)
        print(f"PASS {entry['file']}: " + (f"rejected at {expected[0]} ({expected[1]})" if expected else "valid"))
        if "marker" in entry:
            blocks[string(entry["marker"])] = fenced(path.read_text().rstrip(), "yaml")
    return blocks


def generate(standard: str, check: bool) -> bool:
    config = mapping(yaml.safe_load((ROOT / "versions" / f"{standard}.yaml").read_text()))
    schemas: dict[str, dict[str, Json]] = {}
    for item in sequence(config["snapshots"]):
        snapshot = mapping(item)
        data = (ROOT / string(snapshot["file"])).read_bytes()
        if hashlib.sha256(data).hexdigest() != snapshot["sha256"]:
            raise ValueError(f"Pinned schema checksum differs: {snapshot['file']}")
        schema = mapping(json.loads(data))
        validator_for(schema).check_schema(schema)
        schemas[string(snapshot["id"])] = schema
    blocks = {"versions": versions_table(config)}
    if config.get("checker") == "okf":
        blocks.update(bundle_blocks(config))
    elif config.get("checker") == "agent_skills":
        blocks.update(skill_blocks(config))
    elif config.get("checker") == "rdf":
        blocks.update(rdf_blocks(config))
    elif config.get("checker") == "odcs":
        blocks.update(odcs_blocks(config, schemas))
    for item in ([] if config.get("checker") in {"okf", "agent_skills", "rdf", "odcs"} else sequence(config["examples"])):
        example = mapping(item)
        source = (ROOT / string(example["file"])).read_text()
        # Reject YAML dates, non-finite numbers and other non-JSON values before validation.
        language = string(example.get("language", "yaml"))
        document: Json = load_example(source, language)
        json.dumps(document, allow_nan=False)
        if "schema" in example:
            schema = schemas[string(example["schema"])]
            validator_for(schema)(schema).validate(document)
            print(f"PASS {example['file']} against {example['schema']}")
        elif "documentation" in example:
            if not string(example["documentation"]).startswith("https://"):
                raise ValueError("Documented examples need an HTTPS source")
            print(f"DOCUMENTED {example['file']}: no matching upstream schema")
        else:
            raise ValueError(f"Example needs a schema or documentation source: {example['file']}")
        if "marker" in example:
            display = source.rstrip()
            if "template" in example:
                template = string(example["template"])
                if template.count("{example}") != 1:
                    raise ValueError("Example template needs exactly one {example} placeholder")
                display = template.replace("{example}", display).rstrip()
            blocks[string(example["marker"])] = fenced(
                display, string(example.get("display_language", language))
            )
    spec_path = {"okf": "SPEC.md", "agent_skills": "docs/specification.mdx", "rdf": "spec/index.html", "odcs": "docs/README.md"}.get(
        string(config.get("checker", "")), "core-spec/spec.md"
    )
    blocks["checked"] = (f"Last checked against the [upstream specification]("
                         f"{config['repository']}/blob/{config['upstream_commit']}/{spec_path})"
                         f": {config['last_checked']}.")
    if config.get("checker") == "rdf":
        blocks["checked"] = (
            f"Last checked against [W3C publications](https://www.w3.org/groups/wg/rdf-star/publications/) "
            f"and the linked Recommendations: {config['last_checked']}."
        )
    path = REPO / string(config["page"])
    original = path.read_text()
    unclaimed = set(re.findall(r"<!-- generated:([\w-]+) start -->", original)) - set(blocks)
    if unclaimed:
        raise ValueError(f"{config['page']}: no generator for marker(s): {', '.join(sorted(unclaimed))}")
    generated = original
    for name, content in blocks.items():
        generated = replace_block(generated, name, content)
    if generated != original:
        if check:
            print(f"FAIL {config['page']}: generated content is stale", file=sys.stderr)
            return False
        path.write_text(generated)
        print(f"WROTE {config['page']}")
    pins = (
        "RDF parse, graph equivalence, selected SKOS checks, and SHACL validation" if config.get("checker") == "rdf"
        else f"{len(sequence(config['rulesets']))} pinned rule sets" if config.get("checker") in {"okf", "agent_skills"}
        else f"{len(schemas)} pinned schemas"
    )
    print(f"PASS {standard}: {pins}; generated blocks "
          f"{'are current' if check else 'regenerated'}")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--standard", help="Name in versions/ or overview (default: every standard and overview)")
    parser.add_argument("--check", action="store_true", help="Fail instead of writing stale blocks")
    args = parser.parse_args()
    if args.standard and not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.standard):
        parser.error("--standard must be a lowercase name")
    standards = (
        ([] if args.standard == "overview" else [args.standard])
        if args.standard
        else sorted(path.stem for path in (ROOT / "versions").glob("*.yaml"))
    )
    if not standards and args.standard != "overview":
        parser.error("No standards found")
    success = True
    for standard in standards:
        try:
            success = generate(standard, args.check) and success
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            yaml.YAMLError,
            SchemaError,
            ValidationError,
        ) as error:
            print(f"FAIL {standard}: {error}", file=sys.stderr)
            success = False
    try:
        success = generate_catalog(args.check) and success
    except (OSError, ValueError, KeyError, TypeError, yaml.YAMLError) as error:
        print(f"FAIL overview: {error}", file=sys.stderr)
        success = False
    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
