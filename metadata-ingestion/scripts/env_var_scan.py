"""Static discovery of environment variable reads and declarations in the datahub package.

Both the drift test and the docs generator rely on this, so that "what the code reads" and
"what the docs describe" are measured the same way. It is deliberately static: the
declarations live wherever the read lives, and importing every such module just to find them
would make discovery depend on which optional extras happen to be installed.
"""

import ast
import pathlib
from dataclasses import dataclass, field
from typing import Dict, List, Set

# Helpers that take the variable name as their first argument. Reads routed through these
# are just as real as a bare os.getenv, and were the ones the registry kept missing.
_READ_HELPERS = {
    "get_boolean_env_variable",
    "parse_bool_env",
    "string_to_bool",
    "_get_int_env",
}

_DECLARATORS = {"env_var", "declare_env_var", "EnvVarSpec"}

# A spec that performs its own read: `_GMS_URL = declare_env_var(name="DATAHUB_GMS_URL", ...)`
# followed by `_GMS_URL.get()`. The read is inside EnvVarSpec, so there is no os.getenv here
# to find -- the binding is what makes it visible.
_SPEC_READ_METHODS = {"get", "get_str", "get_bool", "get_int"}


@dataclass
class ScanResult:
    reads: Dict[str, List[str]] = field(default_factory=dict)
    """Variable name -> "path:line" for every site that reads it."""

    writes: Dict[str, List[str]] = field(default_factory=dict)
    """Variable name -> sites that SET it. Setting a variable for a subprocess is not the SDK
    reading its own configuration, so these are kept apart from reads."""

    declared: Dict[str, str] = field(default_factory=dict)
    """Variable name -> "path:line" of its declaration."""

    declaring_modules: Set[str] = field(default_factory=set)
    """Dotted module names that declare at least one variable."""


def _keyword_str(node: ast.Call, name: str) -> str:
    for kw in node.keywords:
        if kw.arg == name and isinstance(kw.value, ast.Constant):
            value = kw.value.value
            if isinstance(value, str):
                return value
    return ""


def _string_bindings(tree: ast.Module) -> Dict[str, List[str]]:
    """Names bound to string literals anywhere in the file, each to every value it may hold.

    Read sites often pass a name rather than a literal: a module constant
    (``os.environ.get(REGISTRY_URL_ENV)``), a local (``var = "X"`` then ``os.getenv(var)``), or a
    loop variable over a list of names. Matching only literals misses all three.

    Scope is ignored on purpose. This is a conservative over-approximation: a name reused for
    two different variables yields both, which costs a spurious entry rather than a missed read.
    """
    bindings: Dict[str, List[str]] = {}

    def bind(name: str, value: str) -> None:
        bindings.setdefault(name, []).append(value)

    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
            if isinstance(node.value.value, str):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        bind(target.id, node.value.value)
        elif isinstance(node, ast.For) and isinstance(node.target, ast.Name):
            if isinstance(node.iter, (ast.List, ast.Tuple, ast.Set)):
                for element in node.iter.elts:
                    if isinstance(element, ast.Constant) and isinstance(
                        element.value, str
                    ):
                        bind(node.target.id, element.value)
    return bindings


def _env_aliases(tree: ast.Module) -> Dict[str, str]:
    """Names bound by ``from os import getenv, environ``, which hide the ``os.`` prefix."""
    aliases: Dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "os":
            for alias in node.names:
                if alias.name in ("getenv", "environ"):
                    aliases[alias.asname or alias.name] = alias.name
    return aliases


def _spec_bindings(tree: ast.Module) -> Dict[str, str]:
    """Names bound to a declaration, mapped to the variable that declaration names."""
    specs: Dict[str, str] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign) or not isinstance(node.value, ast.Call):
            continue
        call = node.value
        callee = (
            call.func.id
            if isinstance(call.func, ast.Name)
            else getattr(call.func, "attr", "")
        )
        if callee not in _DECLARATORS:
            continue
        declared = _keyword_str(call, "name")
        if not declared:
            continue
        for target in node.targets:
            if isinstance(target, ast.Name):
                specs[target.id] = declared
    return specs


def _names_of(node: ast.expr, bindings: Dict[str, List[str]]) -> List[str]:
    """Every variable name an argument may denote: a literal, or any value its name is bound to."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.Name):
        return list(bindings.get(node.id, []))
    return []


def _is_environ(node: ast.expr, aliases: Dict[str, str]) -> bool:
    """``os.environ``, or a bare ``environ`` imported from os."""
    if isinstance(node, ast.Attribute) and node.attr == "environ":
        return True
    return isinstance(node, ast.Name) and aliases.get(node.id) == "environ"


def _is_env_read(node: ast.Call, aliases: Dict[str, str]) -> bool:
    """Whether this call reads an environment variable named by its first argument."""
    func = node.func
    if isinstance(func, ast.Name):
        # A helper such as get_boolean_env_variable, or a bare getenv imported from os.
        return func.id in _READ_HELPERS or aliases.get(func.id) == "getenv"
    if isinstance(func, ast.Attribute):
        if func.attr in _READ_HELPERS:
            return True
        if func.attr == "getenv":
            return isinstance(func.value, ast.Name) and func.value.id == "os"
        # environ.get/setdefault/pop(...), with or without the os. prefix. pop removes the
        # variable, but it returns the value first, so the code still depends on it.
        if func.attr in ("get", "setdefault", "pop"):
            return _is_environ(func.value, aliases)
    return False


def scan_tree(root: pathlib.Path, package: str = "datahub") -> ScanResult:
    """Walk ``root`` for environment variable reads and declarations."""
    result = ScanResult()

    for path in sorted(root.rglob("*.py")):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except (SyntaxError, UnicodeDecodeError) as exc:
            # Skipping silently would quietly shrink the completeness check: a file that
            # cannot be parsed is a file whose env var reads nobody is checking.
            raise RuntimeError(
                f"Could not parse {path} while scanning for env vars"
            ) from exc

        rel = path.relative_to(root.parent)
        module = ".".join(rel.with_suffix("").parts)
        if module.endswith(".__init__"):
            module = module[: -len(".__init__")]

        # A declaration spells its variable name as a string literal, which would otherwise
        # register as a read of itself. Skip everything inside a declaration call.
        declared_subtrees: Set[int] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                func = node.func
                callee = (
                    func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
                )
                if callee in _DECLARATORS:
                    declared_name = _keyword_str(node, "name")
                    if declared_name:
                        result.declared.setdefault(
                            declared_name, f"{rel}:{node.lineno}"
                        )
                        result.declaring_modules.add(module)
                    declared_subtrees.update(id(child) for child in ast.walk(node))

        bindings = _string_bindings(tree)
        aliases = _env_aliases(tree)
        spec_bindings = _spec_bindings(tree)

        for node in ast.walk(tree):
            names: List[str] = []
            is_write = False
            if id(node) in declared_subtrees:
                continue
            if isinstance(node, ast.Call):
                func = node.func
                if (
                    isinstance(func, ast.Attribute)
                    and func.attr in _SPEC_READ_METHODS
                    and isinstance(func.value, ast.Name)
                    and func.value.id in spec_bindings
                ):
                    names = [spec_bindings[func.value.id]]
                elif _is_env_read(node, aliases) and node.args:
                    names = _names_of(node.args[0], bindings)
            elif isinstance(node, ast.Subscript):
                if _is_environ(node.value, aliases):
                    names = _names_of(node.slice, bindings)
                    # os.environ["X"] = ... sets a variable for a child process; it is not
                    # the SDK reading its own configuration.
                    is_write = isinstance(node.ctx, (ast.Store, ast.Del))
            elif isinstance(node, ast.Compare):
                # "X" in os.environ -- a presence check is a read.
                if any(isinstance(op, (ast.In, ast.NotIn)) for op in node.ops) and any(
                    _is_environ(cmp, aliases) for cmp in node.comparators
                ):
                    names = _names_of(node.left, bindings)

            lineno = getattr(node, "lineno", 0)
            for name in names:
                target = result.writes if is_write else result.reads
                target.setdefault(name, []).append(f"{rel}:{lineno}")

    return result


def default_source_root() -> pathlib.Path:
    """``src/datahub`` relative to this script, however the caller was invoked."""
    return pathlib.Path(__file__).resolve().parent.parent / "src" / "datahub"
