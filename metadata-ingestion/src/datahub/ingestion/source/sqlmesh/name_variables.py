# SQLMesh variables (@{var} / @var) in model names. SQLMesh keeps an external
# model's name as written but records the rendered, normalized table in its
# dependents' depends_on; render_model_key renders the name the same way
# (checked with sqlmesh 0.236.1) so both sides meet.

import re
from dataclasses import dataclass, field
from string import Template
from typing import TYPE_CHECKING, Dict, List, Mapping, Optional

from datahub.ingestion.source.sqlmesh.constants import (
    SQLMESH_NAME_PLACEHOLDER,
    SQLMESH_NAME_PLACEHOLDER_PATTERN,
    SQLMESH_NAME_PLACEHOLDER_PREFIX,
)
from datahub.utilities.str_enum import StrEnum

if TYPE_CHECKING:
    from sqlglot import exp


class _NameTemplate(Template):
    # SQLMesh's MacroStrTemplate: @var, @{var}, and @@ for a literal @.
    delimiter = "@"


_REFERENCE = _NameTemplate.pattern
_KEPT = "The name is used as written and won't match the table its dependents read."


class NameVariableIssue(StrEnum):
    UNDEFINED = "Unresolved SQLMesh variable in a model name"
    UNUSABLE = "SQLMesh variable in a model name has no usable value"
    NESTED_REFERENCE = "SQLMesh variable value contains another variable reference"
    RENDER_FAILED = "Could not render SQLMesh variables in a model name"
    COLLISION = "SQLMesh model names collide after rendering variables"
    GATEWAY_VARIABLES_UNREADABLE = "Could not read a SQLMesh gateway's variables"


NAME_VARIABLE_ISSUE_MESSAGES: Dict[NameVariableIssue, str] = {
    NameVariableIssue.UNDEFINED: f"A variable isn't defined for the model's gateway. {_KEPT}",
    NameVariableIssue.UNUSABLE: "A variable's value is empty, null, a list or a mapping, holds a dot or a quote, or starts or ends with whitespace (DataHub dataset names separate parts with dots). "
    + _KEPT,
    NameVariableIssue.NESTED_REFERENCE: "A variable's value itself references a variable. SQLMesh doesn't fill that in, so the name keeps the reference and won't match a real table.",
    NameVariableIssue.RENDER_FAILED: f"The name couldn't be rendered. {_KEPT}",
    NameVariableIssue.COLLISION: f"The name renders to another model's name. {_KEPT}",
    NameVariableIssue.GATEWAY_VARIABLES_UNREADABLE: f"The model's gateway variables couldn't be read. {_KEPT}",
}


@dataclass
class ModelVariables:
    """A model's variables (root, its gateway's, the built-in gateway one), its
    gateway name, and the error if that gateway's variables couldn't be read."""

    variables: Dict[object, object]
    gateway: str
    error: Optional[Exception] = None


@dataclass
class NameVariableIssueRecord:
    issue: NameVariableIssue
    detail: Optional[str] = None
    exc: Optional[Exception] = None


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


@dataclass
class UnresolvedVariables:
    undefined: List[str] = field(default_factory=list)
    unusable: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class NameContext:
    """What SQLMesh normalizes a model's names with."""

    default_catalog: Optional[str] = None
    dialect: Optional[str] = None


# Variable mappings come from user config, whose keys aren't guaranteed to be
# strings; they're compared via str(key).lower().
def unresolved_variables(
    name: str, variables: Mapping[object, object]
) -> UnresolvedVariables:
    """Variable references in a model name that are undefined or unusable."""
    defined = {str(key).lower(): value for key, value in variables.items()}
    refs = [m.group("named") or m.group("braced") for m in _REFERENCE.finditer(name)]
    result = UnresolvedVariables()
    for ref in (ref.lower() for ref in refs if ref):
        if ref not in defined:
            result.undefined.append(ref)
        elif _value_text(defined[ref]) is None:
            result.unusable.append(ref)
    return result


def value_references_variable(name: str, variables: Mapping[object, object]) -> bool:
    """Whether a variable the name references has a value that itself holds a
    reference (@var / @{var}; '@@' and a '@' without a name don't count).
    SQLMesh renders in one pass and leaves such a reference literal."""
    values = {str(key).lower(): value for key, value in variables.items()}
    for match in _REFERENCE.finditer(name):
        ref = match.group("named") or match.group("braced")
        value = values.get(ref.lower()) if ref else None
        if isinstance(value, str) and any(
            inner.group("named") or inner.group("braced")
            for inner in _REFERENCE.finditer(value)
        ):
            return True
    return False


def normalize_table_name(
    name: str,
    default_catalog: Optional[str],
    dialect: Optional[str],
    table: Optional["exp.Table"] = None,
) -> str:
    """The steps of sqlmesh.core.dialect.normalize_model_name (which builds
    model keys and depends_on entries): parse for the dialect, add the default
    catalog (parsed without a dialect, as set_default_catalog does), normalize
    identifiers, quote. sqlglot isn't a base dependency, so it's imported here."""
    from sqlglot import exp
    from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

    table = table or exp.to_table(name, dialect=dialect)
    if default_catalog and not table.catalog and table.db:
        table.set("catalog", exp.parse_identifier(default_catalog))
    return exp.table_name(normalize_identifiers(table, dialect=dialect), identify=True)


def render_model_key(
    name: str,
    variables: Mapping[object, object],
    default_catalog: Optional[str],
    dialect: Optional[str],
) -> str:
    """Render and normalize as SQLMesh does: the dialect splits the name
    (quotes, backticks, brackets; references held as placeholders meanwhile),
    then each part is rendered on its own and stays one identifier."""
    from sqlglot import exp

    # A value's '@@' becomes '@' too: sqlmesh 0.236.1 records a value "x@@y"
    # as "x@y" in depends_on.
    values = {str(k).lower(): _value_text(v) for k, v in variables.items()}
    held: List[str] = []
    prefix = SQLMESH_NAME_PLACEHOLDER_PREFIX
    while prefix in name:
        prefix += "_"
    held_pattern = re.compile(
        SQLMESH_NAME_PLACEHOLDER_PATTERN.format(prefix=re.escape(prefix))
    )

    def hold(match: "re.Match[str]") -> str:
        held.append(match.group(0))
        return SQLMESH_NAME_PLACEHOLDER.format(prefix=prefix, index=len(held) - 1)

    def render(match: "re.Match[str]") -> str:
        if match.group("escaped") is not None:
            return "@"
        ref = (match.group("named") or match.group("braced") or "").lower()
        return values.get(ref) or match.group(0)

    table = exp.to_table(_REFERENCE.sub(hold, name), dialect=dialect)
    for identifier in table.find_all(exp.Identifier):
        text = held_pattern.sub(lambda m: held[int(m.group(1))], identifier.this)
        identifier.set("this", _REFERENCE.sub(render, text))
    if not table.name or not all(i.this for i in table.find_all(exp.Identifier)):
        raise ValueError(f"Not a table name: {name!r}")
    return normalize_table_name(name, default_catalog, dialect, table=table)
