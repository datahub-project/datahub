"""SQLMesh variables (``@{var}`` / ``@var``) in model names. SQLMesh keeps an
external model's name as written but records the rendered, normalized table in
its dependents' depends_on; render_model_key renders the name the same way
(checked with sqlmesh 0.236.1) so both sides meet."""

import re
from enum import Enum
from string import Template
from typing import TYPE_CHECKING, Dict, List, Mapping, Optional, Tuple

if TYPE_CHECKING:
    from sqlglot import exp


class _NameTemplate(Template):
    # SQLMesh's MacroStrTemplate: @var, @{var}, and @@ for a literal @.
    delimiter = "@"


_REFERENCE = _NameTemplate.pattern
_HELD = re.compile(r"__datahub_sqlmesh_var_(\d+)__")
_KEPT = "The name is used as written and won't match the table its dependents read."


class NameVariableIssue(str, Enum):
    UNDEFINED = "Unresolved SQLMesh variable in a model name"
    UNUSABLE = "SQLMesh variable in a model name has no usable value"
    RENDER_FAILED = "Could not render SQLMesh variables in a model name"
    OUT_OF_SCOPE = "SQLMesh variables in a model name were not resolved"


NAME_VARIABLE_ISSUE_MESSAGES: Dict[NameVariableIssue, str] = {
    NameVariableIssue.UNDEFINED: f"A variable isn't defined. {_KEPT}",
    NameVariableIssue.UNUSABLE: "A variable's value is empty, null, a list or a mapping, holds a dot or a quote, or starts or ends with whitespace (DataHub dataset names separate parts with dots). "
    + _KEPT,
    NameVariableIssue.RENDER_FAILED: f"The name couldn't be rendered, or renders to another model's name. {_KEPT}",
    NameVariableIssue.OUT_OF_SCOPE: f"Variables in model names are only resolved for the selected gateway in a single-repo project. {_KEPT}",
}


def _value_text(value: object) -> Optional[str]:
    """The text SQLMesh substitutes (bools as TRUE / FALSE, numbers as written),
    or None if it can't stand in a dot-separated, quote-stripped DataHub name."""
    if isinstance(value, bool):
        text = "TRUE" if value else "FALSE"
    elif isinstance(value, (int, float, str)):
        text = str(value).replace("@@", "@")
    else:
        return None
    usable = text and text == text.strip() and not any(c in text for c in ".\"`'")
    return text if usable else None


def unresolved_variables(
    name: str, variables: Mapping[str, object]
) -> Tuple[List[str], List[str]]:
    """(undefined, unusable) variable references in a model name."""
    defined = {key.lower(): value for key, value in variables.items()}
    refs = [m.group("named") or m.group("braced") for m in _REFERENCE.finditer(name)]
    names = [ref.lower() for ref in refs if ref]
    undefined = [ref for ref in names if ref not in defined]
    unusable = [r for r in names if r in defined and _value_text(defined[r]) is None]
    return undefined, unusable


def normalize_table_name(
    name: str,
    default_catalog: Optional[str],
    dialect: Optional[str],
    table: Optional["exp.Table"] = None,
) -> str:
    """sqlmesh.core.dialect.normalize_model_name, which builds model keys and
    depends_on entries. sqlglot isn't a base dependency, so it's imported here."""
    from sqlglot import exp
    from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

    table = table or exp.to_table(name, dialect=dialect)
    if default_catalog and not table.catalog and table.db:
        table.set("catalog", exp.parse_identifier(default_catalog))
    return exp.table_name(normalize_identifiers(table, dialect=dialect), identify=True)


def render_model_key(
    name: str,
    variables: Mapping[str, object],
    default_catalog: Optional[str],
    dialect: Optional[str],
) -> str:
    """Render and normalize as SQLMesh does: the dialect splits the name
    (quotes, backticks, brackets; references held as placeholders meanwhile),
    then each part is rendered on its own and stays one identifier."""
    from sqlglot import exp

    values = {key.lower(): _value_text(value) for key, value in variables.items()}
    held: List[str] = []

    def hold(match: "re.Match[str]") -> str:
        held.append(match.group(0))
        return f"__datahub_sqlmesh_var_{len(held) - 1}__"

    def render(match: "re.Match[str]") -> str:
        if match.group("escaped") is not None:
            return "@"
        ref = (match.group("named") or match.group("braced") or "").lower()
        return values.get(ref) or match.group(0)

    table = exp.to_table(_REFERENCE.sub(hold, name), dialect=dialect)
    for identifier in table.find_all(exp.Identifier):
        text = _HELD.sub(lambda m: held[int(m.group(1))], identifier.this)
        identifier.set("this", _REFERENCE.sub(render, text))
    if not table.name or not all(i.this for i in table.find_all(exp.Identifier)):
        raise ValueError(f"Not a table name: {name!r}")
    return normalize_table_name(name, default_catalog, dialect, table=table)
