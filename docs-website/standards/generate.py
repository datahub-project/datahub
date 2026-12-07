#!/usr/bin/env python3
"""Validate pinned standards examples and regenerate their documentation tables."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import TypeAlias

import yaml
from jsonschema.exceptions import SchemaError, ValidationError
from jsonschema.validators import validator_for

Json: TypeAlias = "dict[str, Json] | list[Json] | str | int | float | bool | None"
ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent.parent
ANNOTATIONS = {"description", "title", "examples", "$comment", "$id", "$schema"}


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


def table(headers: list[str], rows: list[list[str]]) -> str:
    escaped = [[cell(item) for item in row] for row in [headers, *rows]]
    widths = [max(3, *(len(row[index]) for row in escaped)) for index in range(len(headers))]
    escaped.insert(1, ["-" * width for width in widths])
    return "\n".join(
        "| " + " | ".join(item.ljust(width) for item, width in zip(row, widths)) + " |"
        for row in escaped
    )


def constraints(value: Json) -> Json:
    """Retain validation rules, ignoring editorial-only schema changes."""
    if not isinstance(value, dict):
        return value
    maps = {"properties", "patternProperties", "$defs", "definitions", "dependentSchemas"}
    arrays = {"allOf", "anyOf", "oneOf", "prefixItems"}
    nodes = {"items", "additionalProperties", "unevaluatedProperties", "propertyNames",
             "contains", "not", "if", "then", "else", "unevaluatedItems"}
    result: dict[str, Json] = {}
    for key, item in value.items():
        if key in ANNOTATIONS:
            continue
        if key in maps:
            result[key] = {name: constraints(child) for name, child in mapping(item).items()}
        elif key in arrays:
            result[key] = [constraints(child) for child in sequence(item)]
        elif key in nodes:
            result[key] = constraints(item)
        else:
            result[key] = item
    return result


def fields(schema: dict[str, Json], *, whole: bool = False) -> dict[str, Json]:
    result: dict[str, Json] = {}

    def visit(node: Json, path: str) -> None:
        if isinstance(node, dict):
            own = {key: value for key, value in node.items()
                   if key != "$defs" and (whole or key != "properties")}
            result[path] = constraints(own)
            for key, child in mapping(node.get("properties", {})).items():
                visit(child, f"{path}.{key}")
        else:
            result[path] = node

    visit(schema, "Document")
    for name, definition in mapping(schema.get("$defs", {})).items():
        visit(definition, name)
    return result


def describe(value: Json) -> str:
    """Render validation rules without JSON Schema syntax in the visible prose."""
    if not isinstance(value, dict):
        return "any value" if value is True else "no value" if value is False else literal(value)
    node = mapping(constraints(value))
    parts: list[str] = []
    if "$ref" in node:
        parts.append(literal(string(node["$ref"]).removeprefix("#/$defs/").replace("/properties/", "."), quote_strings=False))
    kind = node.get("type")
    names = {"string": "text", "boolean": "true or false", "integer": "whole number",
             "number": "number", "object": "object", "null": "null", "array": "list"}
    if kind == "array":
        item_words = describe(node.get("items", True))
        parts.append("list of " + (f"({item_words})" if ";" in item_words else item_words))
    elif kind is not None and not ({"enum", "const"} & node.keys()):
        kinds = [kind] if isinstance(kind, str) else sequence(kind)
        parts.append(" or ".join(names[string(item)] for item in kinds))
    if "const" in node:
        parts.append("must be " + literal(node["const"]))
    if "enum" in node:
        parts.append("one of " + ", ".join(literal(item, quote_strings=False) for item in sequence(node["enum"])))
    if "minLength" in node:
        parts.append("not empty" if node["minLength"] == 1 else f"at least {node['minLength']} characters")
    if "minItems" in node:
        parts.append(f"at least {node['minItems']} item" + ("" if node["minItems"] == 1 else "s"))
    if node.get("uniqueItems") is True:
        parts.append("no repeats")
    if node.get("required"):
        parts.append("requires " + ", ".join(literal(item, quote_strings=False) for item in sequence(node["required"])))
    if "additionalProperties" in node:
        extra = node["additionalProperties"]
        parts.append("no other keys" if extra is False else "other keys allowed" if extra is True
                     else "other keys: " + describe(extra))
    for keyword in ("anyOf", "oneOf"):
        if keyword not in node:
            continue
        choices = sequence(node[keyword])
        if keyword == "anyOf" and all(set(mapping(item)) == {"required"} for item in choices):
            parts.append("needs " + " or ".join(
                " and ".join(literal(name, quote_strings=False) for name in sequence(mapping(item)["required"]))
                for item in choices))
        else:
            parts.append(("exactly one of: " if keyword == "oneOf" else "at least one of: ")
                         + " or ".join("(" + describe(item) + ")" for item in choices))
    supported = {"$ref", "type", "items", "const", "enum", "minLength", "minItems", "uniqueItems",
                 "required", "additionalProperties", "anyOf", "oneOf", "properties", "$defs"}
    if unknown := node.keys() - supported:
        raise ValueError(f"Add plain-word rendering for schema rules: {sorted(unknown)}")
    return "; ".join(parts).replace("text; not empty", "text, not empty") or "any value"


def literal(value: Json, quote_strings: bool = True) -> str:
    text = json.dumps(value, ensure_ascii=False) if quote_strings or not isinstance(value, str) else value
    return "`" + text.replace("`", "&#96;") + "`"


def narrows(before: Json, after: Json) -> bool:
    """Conservatively flag changed rules that can reject a previously valid value."""
    if before == after or after is True:
        return False
    if before is False:
        return False
    if not isinstance(before, dict) or not isinstance(after, dict):
        return True
    finite = before.get("enum", [before["const"]] if "const" in before else None)
    if isinstance(finite, list) and "$ref" not in after:
        validator = validator_for(after)(after)
        return any(not validator.is_valid(item) for item in finite)
    for key, value in after.items():
        previous = before.get(key)
        if value == previous:
            continue
        if key in {"required", "enum", "type"}:
            current_values = value if isinstance(value, list) else [value]
            old_values = previous if isinstance(previous, list) else [previous]
            if key == "required":
                if any(item not in old_values for item in current_values):
                    return True
            elif previous is None or any(item not in current_values for item in old_values):
                return True
        elif key in {"minLength", "minItems"}:
            if not isinstance(previous, (int, float)) or value > previous:
                return True
        elif key == "uniqueItems":
            if value is True:
                return True
        elif key == "additionalProperties":
            if narrows(True if previous is None else previous, value):
                return True
        elif key in {"anyOf", "oneOf"}:
            if key == "anyOf" and previous is None and any(
                set(mapping(branch)) == {"required"}
                and all(name in sequence(before.get("required", []))
                        for name in sequence(mapping(branch)["required"]))
                for branch in sequence(value)
            ):
                continue
            # Unchanged alternatives plus extra anyOf branches widen the rule.
            if key != "anyOf" or not isinstance(previous, list) or any(
                item not in sequence(value) for item in previous
            ):
                return True
        elif key == "properties":
            old_properties = mapping(previous or {})
            if any(narrows(old_properties.get(name, True), rule) for name, rule in mapping(value).items()):
                return True
        elif key == "items":
            if narrows(True if previous is None else previous, value):
                return True
        else:
            return True
    return False


def change_group(path: str, old: dict[str, Json], new: dict[str, Json]) -> str:
    if path not in new:
        return "Breaking"
    if path not in old:
        parent, _, name = path.rpartition(".")
        required = mapping(new.get(parent, {})).get("required", [])
        # A new key beside a removed key may be a rename. Keep both in Breaking.
        replaced = any(other.rpartition(".")[0] == parent for other in old.keys() - new.keys()) if parent else False
        return "Breaking" if name in sequence(required) or replaced else "Added"
    return "Breaking" if narrows(old[path], new[path]) else "Added"


def renamed_pairs(old: dict[str, Json], new: dict[str, Json], *, definitions: bool = False) -> dict[str, str]:
    """Pair only unambiguous replacements, preferring identical validation rules."""
    result: dict[str, str] = {}
    for exact in (True, False) if definitions else (True,):
        candidates: dict[str, list[str]] = {}
        for before, rule in old.items():
            if before in result:
                continue
            matches = []
            for after, replacement in new.items():
                if after in result.values():
                    continue
                if exact:
                    same = rule == replacement
                else:
                    if not isinstance(rule, dict) or not isinstance(replacement, dict):
                        continue
                    left, right = mapping(rule), mapping(replacement)
                    left_props = mapping(left.get("properties", {}))
                    right_props = mapping(right.get("properties", {}))
                    # A definition can retain its shape while one child rule changes.
                    same = (bool(left_props) and left_props.keys() == right_props.keys()
                            and any(left_props[key] == right_props[key] for key in left_props)
                            and {key: value for key, value in left.items() if key != "properties"}
                            == {key: value for key, value in right.items() if key != "properties"})
                if same:
                    matches.append(after)
            candidates[before] = matches
        for before, matches in candidates.items():
            if len(matches) == 1 and sum(matches[0] in options for options in candidates.values()) == 1:
                result[before] = matches[0]
    return result


def normalize_refs(rule: Json, aliases: dict[str, str]) -> Json:
    if isinstance(rule, list):
        return [normalize_refs(item, aliases) for item in rule]
    if not isinstance(rule, dict):
        return rule
    result: dict[str, Json] = {}
    for key, value in rule.items():
        if key == "$ref":
            parts = string(value).split("/")
            if len(parts) >= 3 and parts[:2] == ["#", "$defs"]:
                parts[2] = aliases.get(parts[2], parts[2])
            result[key] = "/".join(parts)
        else:
            result[key] = value if key in {"const", "enum"} else normalize_refs(value, aliases)
    return result


def versions_table(config: dict[str, Json]) -> str:
    repository = string(config["repository"])
    rows = []
    for entry in sequence(config["versions"]):
        version = mapping(entry)
        commits = sequence(version["commits"])
        sources = " · ".join(
            f"[{string(commit)[:7]}]({repository}/commit/{string(commit)})" for commit in commits
        )
        rows.append([
            string(version["label"]), string(version["period"]),
            string(version["status"]), string(version["reason"]),
            sources,
        ])
    return table(["Version", "Period", "Status", "Why", "Defining commits"], rows)


def diff_tables(config: dict[str, Json], schemas: dict[str, dict[str, Json]]) -> str:
    snapshots = [mapping(item) for item in sequence(config["snapshots"])]
    repository = string(config["repository"])

    def link(snapshot: dict[str, Json]) -> str:
        return (f"[{snapshot['label']} @{string(snapshot['commit'])[:7]}]"
                f"({repository}/blob/{snapshot['commit']}/{snapshot['upstream_path']})")

    def words(value: Json, schema: dict[str, Json]) -> str:
        if isinstance(value, dict) and "/properties/" in string(value.get("$ref", "")):
            return describe(constraints(resolve(value, schema)))
        return describe(value)

    def definition_words(value: Json, schema: dict[str, Json]) -> str:
        text = words(value, schema)
        if isinstance(value, dict) and value.get("properties"):
            text += "; fields: " + ", ".join(
                f"{literal(name, quote_strings=False)}: {definition_words(rule, schema)}"
                for name, rule in mapping(value["properties"]).items())
        return text

    sections = []
    for before, after in zip(snapshots, snapshots[1:]):
        before_schema, after_schema = schemas[string(before["id"])], schemas[string(after["id"])]
        old, new = fields(before_schema), fields(after_schema)
        old_defs = {key: constraints(rule) for key, rule in mapping(before_schema.get("$defs", {})).items()}
        new_defs = {key: constraints(rule) for key, rule in mapping(after_schema.get("$defs", {})).items()}
        removed = old_defs.keys() - new_defs.keys()
        added = new_defs.keys() - old_defs.keys()
        aliases = renamed_pairs({key: old_defs[key] for key in sorted(removed)},
                                {key: new_defs[key] for key in sorted(added)}, definitions=True)
        changes: dict[str, list[list[str]]] = {"Breaking": [], "Added": []}
        for name in sorted(removed):
            replacement = aliases.get(name)
            label = f"Renamed `{name}` → `{replacement}`" if replacement else f"`{name}`"
            changes["Breaking"].append([
                label, definition_words(old_defs[name], before_schema),
                definition_words(new_defs[replacement], after_schema) if replacement else "Absent"])
        for name in sorted(added - set(aliases.values())):
            changes["Added"].append([f"`{name}`", "Absent", definition_words(new_defs[name], after_schema)])

        # A whole-definition row covers all of its children.
        old = {path: rule for path, rule in old.items() if path.split(".")[0] not in removed}
        new = {path: rule for path, rule in new.items() if path.split(".")[0] not in added}
        old_whole, new_whole = fields(before_schema, whole=True), fields(after_schema, whole=True)
        property_renames: dict[str, str] = {}
        parents = {path.rpartition(".")[0] for path in old.keys() - new.keys() if "." in path}

        def comparable(rule: Json, schema: dict[str, Json]) -> Json:
            if isinstance(rule, dict) and "/properties/" in string(rule.get("$ref", "")):
                rule = constraints(resolve(rule, schema))
            return normalize_refs(rule, aliases)

        for parent in sorted(parents):
            if any(parent == path or parent.startswith(path + ".") for path in property_renames):
                continue
            old_siblings = {path: comparable(old_whole[path], before_schema)
                            for path in sorted(old.keys() - new.keys()) if path.rpartition(".")[0] == parent}
            new_siblings = {path: comparable(new_whole[path], after_schema)
                            for path in sorted(new.keys() - old.keys()) if path.rpartition(".")[0] == parent}
            property_renames.update(renamed_pairs(old_siblings, new_siblings))
        for path, replacement in sorted(property_renames.items()):
            changes["Breaking"].append([
                f"Renamed `{path}` → `{replacement}`", definition_words(old_whole[path], before_schema),
                definition_words(new_whole[replacement], after_schema)])
        renamed = property_renames.keys() | set(property_renames.values())
        for path in sorted(old.keys() | new.keys()):
            if (any(path == name or path.startswith(name + ".") for name in renamed)
                    or (path in old and path in new and old[path] == new[path])):
                continue
            changes[change_group(path, old, new)].append([
                f"`{path}`", words(old[path], before_schema) if path in old else "Absent",
                words(new[path], after_schema) if path in new else "Absent"])
        groups = []
        for group in ("Breaking", "Added"):
            rows = changes[group]
            groups.append(f"#### {group}\n\n" + (
                table(["Field or definition", "Before", "After"], rows) if rows else "None."))
        sections.append(f"### {before['id']} → {after['id']}\n\n"
                        f"Schemas: {link(before)} → {link(after)}.\n\n"
                        + "\n\n".join(groups))
    return "\n\n".join(sections)


def resolve(node: Json, schema: dict[str, Json]) -> dict[str, Json]:
    result = mapping(node)
    seen: set[str] = set()
    while "$ref" in result:
        ref = string(result["$ref"])
        if not ref.startswith("#/") or ref in seen:
            raise ValueError(f"Unsupported or cyclic reference: {ref}")
        seen.add(ref)
        target: Json = schema
        for part in ref[2:].split("/"):
            target = mapping(target)[part.replace("~1", "/").replace("~0", "~")]
        result = {**mapping(target), **{key: value for key, value in result.items() if key != "$ref"}}
    return result


def reference_tables(schema: dict[str, Json]) -> str:
    objects = {"Document": schema, **mapping(schema.get("$defs", {}))}
    internal = mapping(objects.get("SemanticModel", {}))
    internal_properties = mapping(internal.get("properties", {}))
    document_properties = mapping(schema.get("properties", {}))
    shared_model = (bool(internal_properties)
                    and internal_properties.keys() == document_properties.keys() - {"version"}
                    and all(constraints(resolve(rule, schema))
                            == constraints(resolve(document_properties[name], schema))
                            for name, rule in internal_properties.items()))
    sections = []
    for name, definition in objects.items():
        if name == "SemanticModel" and shared_model:
            continue
        node = mapping(definition)
        if "oneOf" in node:
            for branch in sequence(node["oneOf"]):
                if mapping(branch).get("type") == "object":
                    node = mapping(branch)
        if node.get("type") != "object":
            continue
        required = sequence(node.get("required", []))
        rows = []
        for field, rule in mapping(node.get("properties", {})).items():
            expanded = resolve(rule, schema)
            kind = expanded.get("type")
            if isinstance(rule, dict) and "$ref" in rule and kind == "object":
                type_words = describe(rule) + " object"
            elif isinstance(rule, dict) and "$ref" in rule and "oneOf" in expanded:
                type_words = describe({"oneOf": [{"type": mapping(branch)["type"]}
                                               for branch in sequence(expanded["oneOf"])]})
            else:
                type_words = describe({key: value for key, value in expanded.items()
                                       if key in {"type", "items"}})
            allowed = {key: value for key, value in expanded.items()
                       if key in {"enum", "const", "minLength", "minItems", "uniqueItems"}}
            rows.append([literal(field, quote_strings=False), "Yes" if field in required else "No",
                         type_words, describe(allowed) if allowed else "—"])
        object_rules = {key: value for key, value in node.items()
                        if key in {"required", "additionalProperties", "anyOf"}}
        intro = describe(object_rules)
        intro = intro[0].upper() + intro[1:] + "."
        if "oneOf" in mapping(definition):
            intro = "May be text or the object below. " + intro
        if name == "Document" and shared_model:
            intro += "\n\nThe schema keeps an internal `SemanticModel` definition for the same model properties."
        sections.append(f"### {name}\n\n{intro}\n\n"
                        + table(["Field", "Required", "Type in plain words", "Allowed values"], rows))
    return "\n\n".join(sections)


def validation_result(document: Json, schema: dict[str, Json]) -> str:
    errors = list(validator_for(schema)(schema).iter_errors(document))
    if not errors:
        return "Pass"
    version_errors = [error for error in errors
                      if error.validator == "const" and list(error.absolute_path) == ["version"]]
    error = next((error for error in errors if error not in version_errors), None)
    if error is None:
        return "Only the version string differs"
    location = ".".join(str(item) for item in error.absolute_path) or "Document"
    if error.validator == "const":
        reason = "must be " + literal(error.validator_value)
    elif error.validator == "required":
        missing = next(name for name in error.validator_value if name not in error.instance)
        reason = "missing " + literal(missing, quote_strings=False)
    elif error.validator == "additionalProperties":
        extra = sorted(set(error.instance) - set(error.schema.get("properties", {})))
        reason = "unknown key " + ", ".join(literal(name, quote_strings=False) for name in extra)
    elif error.validator == "type":
        reason = "needs " + describe({"type": error.validator_value})
    elif error.validator == "anyOf":
        reason = describe({"anyOf": error.validator_value})
    else:
        reason = error.message
    suffix = " (and the version string)" if version_errors else ""
    return f"Fail: {location}: {reason}{suffix}"


def example_matrix(config: dict[str, Json], schemas: dict[str, dict[str, Json]],
                   documents: dict[str, Json]) -> str:
    pins = [string(pin) for pin in sequence(config["matrix_schemas"])]
    repository = string(config["repository"])
    snapshots = {string(mapping(item)["id"]): mapping(item) for item in sequence(config["snapshots"])}
    headers = ["Example file"] + [
        f"[{pin}]({repository}/blob/{snapshots[pin]['commit']}/{snapshots[pin]['upstream_path']})"
        for pin in pins]
    rows = [[literal(Path(file).name, quote_strings=False)]
            + [validation_result(document, schemas[pin]) for pin in pins]
            for file, document in documents.items()]
    return table(headers, rows)


def sources_list(page: str, config: dict[str, Json]) -> str:
    urls = sorted(set(re.findall(r"\]\((https://[^)]+|\.\.?/[^)]+)\)", page)))
    groups: dict[str, list[str]] = {"Specification and schemas": [], "Governance and project pages": [],
                                    "Product documentation": [], "Commits cited": []}
    repository = string(config["repository"])
    metadata = mapping(config["commit_metadata"])
    for url in urls:
        label = url.removeprefix("https://github.com/apache/")
        label = re.sub(r"([0-9a-f]{7})[0-9a-f]{33}", r"\1", label)
        if url.startswith(repository + "/commit/"):
            sha = url.rsplit("/", 1)[1]
            commit = mapping(metadata[sha])
            entry = f"- [{sha[:7]}]({url}) — {commit['date']}: {commit['subject']}. Read {config['last_checked']}."
            group = "Commits cited"
        else:
            if url.startswith(repository + "/blob/") and any(
                token in url for token in ("/core-spec/", "/ontology/", "/validation/", "/docs/spec_changes.md")
            ):
                group = "Specification and schemas"
            elif url.startswith("../") or any(host in url for host in (
                "docs.getdbt.com", "docs.snowflake.com", "cloud.google.com", "cube.dev"
            )) or "/converters/" in url:
                group = "Product documentation"
            else:
                group = "Governance and project pages"
            entry = f"- [{label}]({url}) — read {config['last_checked']}."
        groups[group].append(entry)
    return "\n\n".join(
        ("<details>\n<summary>Commits cited</summary>\n\n" + "\n".join(entries) + "\n\n</details>")
        if group == "Commits cited" else f"### {group}\n\n" + "\n".join(entries)
        for group, entries in groups.items())


def replace_block(page: str, name: str, content: str) -> str:
    start = f"<!-- generated:{name} start -->"
    end = f"<!-- generated:{name} end -->"
    if page.count(start) != 1 or page.count(end) != 1 or page.index(start) > page.index(end):
        raise ValueError(f"Expected exactly one ordered marker pair for {name}")
    first, rest = page.split(start)
    _, last = rest.split(end)
    return f"{first}{start}\n\n{content}\n\n{end}{last}"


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
    blocks = {"versions": versions_table(config), "fields": diff_tables(config, schemas)}
    if "current_schema" in config:
        blocks["reference"] = reference_tables(schemas[string(config["current_schema"])])
    documents: dict[str, Json] = {}
    for item in sequence(config["examples"]):
        example = mapping(item)
        source = (ROOT / string(example["file"])).read_text()
        schema = schemas[string(example["schema"])]
        # Reject YAML dates, non-finite numbers and other non-JSON values before validation.
        document: Json = yaml.safe_load(source)
        json.dumps(document, allow_nan=False)
        documents[string(example["file"])] = document
        validator_for(schema)(schema).validate(document)
        print(f"PASS {example['file']} against {example['schema']}")
        if "marker" in example:
            blocks[string(example["marker"])] = f"```yaml\n{source.rstrip()}\n```"
    if "matrix_schemas" in config:
        blocks["matrix"] = example_matrix(config, schemas, documents)
    blocks["checked"] = (f"Last checked against upstream: {config['last_checked']}, commit "
                         f"[`{config['upstream_commit']}`]({config['repository']}/commit/"
                         f"{config['upstream_commit']}).")
    path = REPO / string(config["page"])
    original = path.read_text()
    generated = original
    for name, content in blocks.items():
        generated = replace_block(generated, name, content)
    without_sources = replace_block(generated, "sources", "")
    generated = replace_block(generated, "sources", sources_list(without_sources, config))
    if generated != original:
        if check:
            print(f"FAIL {config['page']}: generated content is stale", file=sys.stderr)
            return False
        path.write_text(generated)
        print(f"WROTE {config['page']}")
    print(f"PASS {standard}: {len(schemas)} pinned schemas; generated blocks "
          f"{'are current' if check else 'regenerated'}")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--standard", help="Name in versions/ (default: every standard)")
    parser.add_argument("--check", action="store_true", help="Fail instead of writing stale blocks")
    args = parser.parse_args()
    if args.standard and not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.standard):
        parser.error("--standard must be a lowercase name")
    standards = (
        [args.standard]
        if args.standard
        else sorted(path.stem for path in (ROOT / "versions").glob("*.yaml"))
    )
    if not standards:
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
    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
