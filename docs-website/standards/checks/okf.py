"""Mechanical producer checks for pinned OKF texts, without upstream execution.

These checks do not execute computations, attest results, or grade trust. Broken
links and unknown keys remain valid. Requiring a root version is a docs-fixture
policy, not an OKF conformance rule (0.3 SPEC.md L479, L704).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from urllib.parse import unquote, urlsplit

import yaml

PINS = {"0.1", "0.2-original", "0.2-offset", "0.3"}
DATE = r"\d{4}-\d{2}-\d{2}"
DATETIME = DATE + r"[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})"


class CoreLoader(yaml.SafeLoader):
    """Keep dates as text and use YAML 1.2 core scalar resolution."""

    def construct_yaml_int(self, node: yaml.ScalarNode) -> int:
        value = self.construct_scalar(node)
        unsigned = value.lstrip("+-")
        sign = -1 if value.startswith("-") else 1
        return sign * int(unsigned, 8 if unsigned.startswith("0o") else 16 if unsigned.startswith("0x") else 10)

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[object, object]:
        # 0.3 SPEC.md L131-L132: mapping, with no duplicate keys at any level.
        result: dict[object, object] = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            try:
                hash(key)
            except TypeError as error:
                raise ValueError("YAML mapping key is not hashable") from error
            if key in result:
                raise ValueError(f"Duplicate key: {key}")
            result[key] = self.construct_object(value_node, deep=deep)
        return result


# 0.3 SPEC.md L131, L249: YAML 1.2 core; dates must not become YAML 1.1 objects.
CoreLoader.yaml_implicit_resolvers = {
    key: [(tag, pattern) for tag, pattern in resolvers if tag.rsplit(":", 1)[-1] not in {"bool", "int", "float", "timestamp", "merge"}]
    for key, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
CoreLoader.add_constructor("tag:yaml.org,2002:int", CoreLoader.construct_yaml_int)
CoreLoader.add_implicit_resolver("tag:yaml.org,2002:bool", re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"), list("tTfF"))
CoreLoader.add_implicit_resolver("tag:yaml.org,2002:int", re.compile(r"^[-+]?(?:[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+)$"), list("-+0123456789"))
CoreLoader.add_implicit_resolver("tag:yaml.org,2002:float", re.compile(r"^[-+]?(?:(?:[0-9]+\.[0-9]*|\.[0-9]+)(?:[eE][-+]?[0-9]+)?|[0-9]+[eE][-+]?[0-9]+|\.(?:inf|Inf|INF))$|^\.(?:nan|NaN|NAN)$"), list("-+0123456789."))


def frontmatter(text: str, *, require_quoted_version: bool = False) -> dict[str, object] | None:
    # 0.1 L118-L120; 0.3 L129-L131: exact opening/closing delimiters.
    lines = text.splitlines()
    if not lines or lines[0] != "---":
        return None
    try:
        end = lines.index("---", 1)
    except ValueError as error:
        raise ValueError("Unclosed frontmatter") from error
    raw = "\n".join(lines[1:end])
    value: object = yaml.load(raw, Loader=CoreLoader)
    if not isinstance(value, dict):
        raise ValueError("Frontmatter must be a YAML mapping")
    if require_quoted_version and "okf_version" in value:
        node = yaml.compose(raw, Loader=CoreLoader)
        assert isinstance(node, yaml.MappingNode)
        for key, scalar in node.value:
            if key.value == "okf_version" and (not isinstance(scalar, yaml.ScalarNode) or scalar.style not in {"'", '"'}):
                raise ValueError("Docs fixture policy: okf_version must be a quoted string")
    return value


def absent(value: object) -> bool:
    return value is None or value == "" or value == []


def items(value: object) -> list[object]:
    # 0.3 L678-L681: absent/empty and single-item normalization.
    if absent(value):
        return []
    return value if isinstance(value, list) else [value]


def july_date_field(field: str) -> bool:
    # July 0.2 §5.1 and §5.5 use dates; §5.2 uses datetimes without requiring an offset.
    return field == "stale_after" or field.endswith(".last_modified") or field.startswith("usage_window.") or ".usage_window." in field


def timestamp_valid(value: object, pin: str, *, field: str) -> bool:
    if isinstance(value, (datetime, date)):
        value = value.isoformat()
    if not isinstance(value, str):
        return False
    # 0.1 L158; original 0.2 §5.1, §5.2, §5.5; offset 0.2 L284-L285; 0.3 L242-L250.
    date_only = pin == "0.2-original" and july_date_field(field)
    try:
        if (date_only or pin == "0.3") and re.fullmatch(DATE, value):
            date.fromisoformat(value)
            return True
        if date_only:
            return False
        if pin in {"0.1", "0.2-original"} and re.match(DATE + "[Tt]", value):
            datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
            return True
        if re.fullmatch(DATETIME, value):
            datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
            return True
    except ValueError:
        pass
    return False


def resolve_path(root: Path, file: Path, value: str) -> Path | None:
    # 0.3 L377-L385, L404: URI scheme, bundle-root /, then file-relative.
    # None means external; never read a target outside root (also L116).
    parts = urlsplit(value)
    if parts.scheme or parts.netloc:
        return None
    path = unquote(parts.path)
    target = ((root / path.lstrip("/")) if path.startswith("/") else (file.parent / path)).resolve()
    return target if target.is_relative_to(root.resolve()) else None


def timestamps(values: dict[str, object], pin: str) -> list[tuple[str, object]]:
    if pin == "0.1":
        return [("timestamp", values["timestamp"])] if "timestamp" in values else []
    found = [("stale_after", values["stale_after"])] if "stale_after" in values else []
    generated = values.get("generated")
    if isinstance(generated, dict) and "at" in generated:
        found.append(("generated.at", generated["at"]))
    for index, entry in enumerate(items(values.get("verified"))):
        if isinstance(entry, dict) and "at" in entry:
            found.append((f"verified[{index}].at", entry["at"]))
    windows = [("usage_window", values.get("usage_window"))]
    for index, entry in enumerate(items(values.get("sources"))):
        if isinstance(entry, dict):
            if "last_modified" in entry:
                found.append((f"sources[{index}].last_modified", entry["last_modified"]))
            windows.append((f"sources[{index}].usage_window", entry.get("usage_window")))
    for name, window in windows:
        if isinstance(window, dict):
            found.extend((f"{name}.{key}", window[key]) for key in ("from", "to") if key in window)
    return found


@dataclass
class Result:
    errors: list[str] = field(default_factory=list)
    concepts: list[str] = field(default_factory=list)
    paths: dict[str, str] = field(default_factory=dict)


def check_bundle(root: Path, pin: str, *, require_version: bool = False) -> Result:
    if pin not in PINS:
        raise ValueError(f"Unknown OKF rules: {pin}")
    if not root.is_dir():
        raise ValueError(f"Bundle directory does not exist: {root}")
    result = Result()
    has_version = False
    for file in sorted(root.rglob("*.md")):
        relative = file.relative_to(root)
        # 0.3 L115-L116: ignore dot paths and symlinks outside the root.
        if not file.resolve().is_relative_to(root.resolve()) or (pin == "0.3" and any(part.startswith(".") for part in relative.parts)):
            continue
        name = relative.as_posix()
        try:
            values = frontmatter(file.read_text(encoding="utf-8"), require_quoted_version=require_version and name == "index.md")
            if file.name == "index.md":
                # 0.1 L278, L392-L396; original 0.2 L509-L510, L773-L775;
                # 0.3 L444, L461-L479: root exception; nested indexes have none.
                if values is not None:
                    if name != "index.md":
                        raise ValueError("Nested index.md must have no frontmatter")
                    if pin != "0.3" and set(values) - {"okf_version"}:
                        raise ValueError("Root index.md permits only okf_version before 0.3")
                    has_version = isinstance(values.get("okf_version"), str) and bool(values["okf_version"])
                continue
            if file.name == "log.md":
                # 0.3 L498-L500: no frontmatter; old logs L316 / L550 date headings.
                if pin == "0.3" and values is not None:
                    raise ValueError("log.md must have no frontmatter")
                for heading in re.findall(r"^## (.+)$", file.read_text(encoding="utf-8"), re.MULTILINE):
                    if not re.fullmatch(DATE, heading):
                        raise ValueError("Log date heading must be YYYY-MM-DD")
                    date.fromisoformat(heading)
                continue
            # 0.1 L345-L349; original 0.2 L735-L741; 0.3 L112-L113, L654-L659.
            concept_type = values.get("type") if values is not None else None
            if not isinstance(concept_type, str) or not concept_type.strip():
                if pin == "0.3":
                    continue
                raise ValueError("Concept requires frontmatter with non-empty type")
            result.concepts.append(name)
            assert values is not None
            for key, value in timestamps(values, pin):
                if pin == "0.3" and absent(value):
                    continue
                if not timestamp_valid(value, pin, field=key):
                    form = {"0.1": "an ISO 8601 datetime", "0.2-original": "a date (YYYY-MM-DD)" if july_date_field(key) else "an ISO 8601 datetime", "0.2-offset": "an offset datetime", "0.3": "a date or offset datetime"}[pin]
                    result.errors.append(f"{name}: {key} needs {form}")
            if pin == "0.3":
                candidates = [(key, values.get(key)) for key in ("resource", "computation", "superseded_by")]
                for family in ("sources", "executor", "attester"):
                    for index, entry in enumerate(items(values.get(family))):
                        if isinstance(entry, dict):
                            candidates.append((f"{family}[{index}].resource", entry.get("resource")))
                for key, value in candidates:
                    if isinstance(value, str) and value and not (key.startswith("sources[") and " " in value):
                        target = resolve_path(root, file, value)
                        result.paths[f"{name}:{key}"] = target.relative_to(root.resolve()).as_posix() if target else "external"
            # 0.2 L590-L593; 0.3 L520: runtime required for this concept type.
            if pin != "0.1" and concept_type == "Attested Computation" and absent(values.get("runtime")):
                result.errors.append(f"{name}: Attested Computation requires runtime")
        except (ValueError, yaml.YAMLError, UnicodeError) as error:
            result.errors.append(f"{name}: {error}")
    if require_version and not has_version:
        result.errors.append("Docs fixture policy: root index.md must declare quoted okf_version")
    return result
