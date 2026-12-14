"""Mechanical checks for the pinned Agent Skills text, without upstream execution.

Use the portable a-z/0-9 spelling from the spec table despite its ambiguous
"unicode" wording. Rejecting undocumented keys is a docs portability policy,
matching skills-ref; the specification itself does not forbid unknown keys.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

PINS = {"2026-08-03"}


@dataclass
class Result:
    errors: list[str] = field(default_factory=list)


def check_skill(root: Path, pin: str) -> Result:
    if pin not in PINS:
        raise ValueError(f"Unknown Agent Skills rules: {pin}")
    result = Result()
    try:
        # 83021e2 docs/specification.mdx L8-L21: exact filename, YAML then Markdown.
        lines = (root / "SKILL.md").read_text(encoding="utf-8").splitlines()
        if not lines or lines[0] != "---":
            raise ValueError("SKILL.md must start with YAML frontmatter")
        end = lines.index("---", 1)
        values: object = yaml.load("\n".join(lines[1:end]), Loader=yaml.BaseLoader)
        if not isinstance(values, dict):
            raise ValueError("Frontmatter must be a YAML mapping")
    except (OSError, ValueError, UnicodeError, yaml.YAMLError) as error:
        result.errors.append(f"SKILL.md: {error}")
        return result

    # L25-L32 list the six fields. Unknown-key rejection is docs policy (above).
    allowed = {"name", "description", "license", "compatibility", "metadata", "allowed-tools"}
    if set(values) - allowed:
        result.errors.append("Docs portability policy: use only the six documented frontmatter keys")
    # L27-L28, L60-L65, L93-L96: required strings, lengths, and naming rules.
    for key, maximum in (("name", 64), ("description", 1024)):
        value = values.get(key)
        if not isinstance(value, str) or not value.strip() or len(value) > maximum:
            result.errors.append(f"{key} must be a non-empty string of at most {maximum} characters")
    name = values.get("name")
    if isinstance(name, str):
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", name):
            result.errors.append("name needs lowercase a-z, digits, and single internal hyphens")
        if name != root.name:
            result.errors.append("name must match the skill directory name")
    # L29-L32, L112-L114, L125-L128, L165-L167: optional string fields.
    for key in ("license", "compatibility", "allowed-tools"):
        if key in values and not isinstance(values[key], str):
            result.errors.append(f"{key} must be a string")
    compatibility = values.get("compatibility")
    if isinstance(compatibility, str) and not 1 <= len(compatibility) <= 500:
        result.errors.append("compatibility must be 1-500 characters when present")
    # L31, L149-L152: a flat string-to-string map, without scalar coercion.
    if "metadata" in values:
        metadata = values["metadata"]
        if not isinstance(metadata, dict) or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in metadata.items()
        ):
            result.errors.append("metadata must map string keys to string values")
    return result
