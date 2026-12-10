"""Render the declared environment variables into the public reference page.

Output is a ``.md.snippet`` rather than a ``.md``: generateDocsDir.ts discovers pages by
extension, and a table fragment has no H1 for it to title. A hand-authored page pulls it in
with an ``{{ inline }}`` directive.

Written to ``docs/generated/python-sdk/`` and NOT ``docs/generated/ingestion/``, because docGen
starts with ``rm -rf`` on the latter.

Documenting is opt-in, so this reports how many declared variables have no Doc rather than
failing on them. An undocumented variable is a decision someone made; an unnoticed one is not.
"""

import importlib
import pathlib
import re
from typing import Dict, List

import click

from datahub.configuration.env_var import (
    EnvVar,
    EnvVarGroup,
    all_declared,
    conflicts,
    documented,
)

_SOURCE_ROOT = pathlib.Path(__file__).resolve().parent.parent / "src" / "datahub"
_DECLARES = re.compile(r"^\s*\w+\s*=\s*declare_env_var\(", re.M)

_GROUP_BLURBS: Dict[EnvVarGroup, str] = {
    EnvVarGroup.CONNECTION: (
        "Where DataHub is and how to authenticate. A selected profile (`--profile` or "
        "`DATAHUB_PROFILE`) is resolved first and beats these; a token set without a server is "
        "ignored. See Precedence above before combining them."
    ),
    EnvVarGroup.OAUTH: (
        "Set `DATAHUB_AUTH_TYPE` to obtain tokens from an identity provider instead of using a "
        "static `DATAHUB_GMS_TOKEN`. See "
        "[External OAuth providers](../docs/authentication/external-oauth-providers.md) for "
        "the full flow and precedence rules."
    ),
    EnvVarGroup.SINK: (
        "Defaults for a recipe that declares no `sink`. A recipe that declares one is "
        "unaffected."
    ),
    EnvVarGroup.REST_SINK: "Defaults for the `datahub-rest` sink; any recipe field wins over these.",
    EnvVarGroup.EMITTER: (
        "Transport tuning shared by the REST sink and the Python SDK's emitter and graph "
        "clients."
    ),
    EnvVarGroup.REPORTING: (
        "How many entries the ingestion report keeps. Each has an equivalent recipe flag, "
        "which takes precedence."
    ),
    EnvVarGroup.LOGGING: "Verbosity, colour, and the switches that gate what a probe may do.",
    EnvVarGroup.SQL: "Budgets and caches for SQL parsing and column-level lineage.",
    EnvVarGroup.CONNECTORS: "Settings that only affect one connector.",
    EnvVarGroup.RECORDING: "Capturing and replaying an ingestion run for debugging.",
    EnvVarGroup.EXECUTOR: (
        "Read by the ingestion executor rather than the CLI. A recipe's `extra_env_vars` cannot "
        "override connection or `DATAHUB_AUTH_*` variables."
    ),
    EnvVarGroup.TELEMETRY: "Anonymous usage telemetry and error reporting.",
    EnvVarGroup.CLOUD: (
        "Read to recognise the surrounding runtime. The platform sets these; setting them by "
        "hand only misreports where ingestion ran."
    ),
    EnvVarGroup.DOCKER: "Used by `datahub docker quickstart` and local development.",
    EnvVarGroup.MISC: "Everything else.",
}

_BARE_NAME = re.compile(r"(?<![`\w])[A-Z][A-Z0-9_]{3,}(?![`\w])")


def load_declaring_modules() -> List[str]:
    """Import every module containing a declaration, found by a plain text search.

    A text search rather than an AST walk: a declaration is always ``NAME = declare_env_var(``, and the
    reads themselves are policed by ruff's ban on os.getenv, not by scanning.
    """
    failed = []
    for path in sorted(_SOURCE_ROOT.rglob("*.py")):
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        if not _DECLARES.search(text):
            continue
        rel = path.relative_to(_SOURCE_ROOT.parent).with_suffix("")
        module = ".".join(rel.parts).removesuffix(".__init__")
        try:
            importlib.import_module(module)
        except Exception as exc:
            failed.append(f"{module}: {exc}")
    return failed


def format_default(var: EnvVar) -> str:
    """What the reader gets when they set nothing.

    A boolean renders as true/false rather than the raw fallback string: `` `false` `` is what
    an unset switch means, while `_(empty)_` is an implementation detail of os.getenv.
    """
    if var.renders_as_switch:
        return f"`{str(var.boolean_default).lower()}`"
    if var.default is None:
        return "_(unset)_"
    if var.default == "":
        return "_(empty)_"
    return f"`{var.default}`"


def format_accepts(var: EnvVar) -> str:
    """What the reader may type.

    Every environment variable is a string, so a type told them nothing. Where the accepted
    values are enumerable they are listed exactly; otherwise the shape is named.
    """
    if var.accepts:
        values = ", ".join(f"`{value}`" for value in var.accepts)
        return f"{values}<br />_any case_" if var.case_insensitive else values
    return (var.doc.format if var.doc and var.doc.format else None) or "—"


def backtick_known_names(text: str, known: "frozenset[str]") -> str:
    return _BARE_NAME.sub(
        lambda m: f"`{m.group(0)}`" if m.group(0) in known else m.group(0), text
    )


def format_summary(var: EnvVar, known: "frozenset[str]") -> str:
    doc = var.doc
    assert doc is not None
    parts: List[str] = []
    if doc.risky:
        parts.append("⚠️ **Changing this may have side effects.**")
    if doc.deprecated:
        replacement = f" Use `{doc.replaced_by}` instead." if doc.replaced_by else ""
        parts.append(f"**Deprecated.**{replacement}")
    if doc.detected:
        parts.append("**Detected, not set by you.**")
    if doc.secret:
        parts.append("**Secret.**")

    summary = backtick_known_names(doc.summary.strip(), known).replace(" -- ", " — ")
    if summary and summary[-1] not in ".!?:":
        summary += "."
    parts.append(summary.replace("|", "\\|"))

    if var.keeps_enabled:
        parts.append("Any other value disables it.")
    if doc.recipe_field:
        parts.append(f"Recipe field: `{doc.recipe_field}` (takes precedence).")
    return " ".join(parts)


def render(variables: List[EnvVar]) -> str:
    by_group: Dict[EnvVarGroup, List[EnvVar]] = {}
    for var in variables:
        assert var.doc is not None
        by_group.setdefault(var.doc.group, []).append(var)
    for group_vars in by_group.values():
        group_vars.sort(key=lambda v: (v.doc.tier.order, v.name))  # type: ignore[union-attr]

    known = frozenset(var.name for var in variables)
    out: List[str] = []
    for group in sorted(by_group, key=lambda g: g.order):
        out.append(f"### {group.value}\n")
        blurb = _GROUP_BLURBS.get(group)
        if blurb:
            out.append(f"{blurb}\n")
        out.append("<div className='config-table'>\n")
        out.append("| Variable | Accepts | Default | Description |")
        out.append("| --- | --- | --- | --- |")
        for var in by_group[group]:
            assert var.doc is not None
            # Every row states its tier; leaving the commonest one implicit meant a reader
            # had to know that no tag meant advanced.
            out.append(
                f"| `{var.name}`<br />_{var.doc.tier.display_name}_ | {format_accepts(var)} "
                f"| {format_default(var)} "
                f"| {format_summary(var, known)} |"
            )
        out.append("\n</div>\n")
    return "\n".join(out) + "\n"


@click.command()
@click.option("--out-file", type=str, required=True)
def generate(out_file: str) -> None:
    failed = load_declaring_modules()

    clashes = conflicts()
    if clashes:
        raise click.ClickException(
            "The same variable is declared twice with different metadata:\n"
            + "\n".join(f"  {name}" for name in sorted(clashes))
        )

    variables = documented()
    if not variables:
        raise click.ClickException(
            "No documented environment variables; nothing to render."
        )

    path = pathlib.Path(out_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(render(variables))

    undocumented = len(all_declared()) - len(variables)
    click.echo(f"Wrote {len(variables)} environment variables to {path}")
    if undocumented:
        click.echo(f"{undocumented} declared without a Doc, so not published.")
    if failed:
        click.echo(
            f"({len(failed)} declaring module(s) could not be imported)", err=True
        )
        for item in failed:
            click.echo(f"  {item}", err=True)


if __name__ == "__main__":
    generate()
