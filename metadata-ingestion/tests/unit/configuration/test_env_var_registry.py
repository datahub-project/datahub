import importlib
import os
import pathlib
import subprocess
import sys
from unittest.mock import patch

import pytest

from datahub.configuration.env_var_registry import (
    EnvVarAudience,
    EnvVarSpec,
    get_accessor,
    get_conflicts,
    get_registry,
)

# Imported late, through sys.path: scripts/ is not a package, but the generator and this test
# must measure "what the code reads" the same way or the docs quietly go stale.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[3] / "scripts"))
from env_var_scan import default_source_root, scan_tree

# Importing the package root is not enough: declarations live next to the reads they describe,
# so every module holding one must be imported before the registry is complete. Importing only
# env_vars left 31 of 130 variables out, and which of them were present depended on what an
# unrelated test had imported first -- so --random-order changed what was actually checked.
import datahub.configuration.env_vars  # noqa: F401  isort:skip


@pytest.fixture(scope="module", autouse=True)
def _load_all_declarations(scan):
    """Import every declaring module, and prove the registry then covers all of them."""
    failed = {}
    for module in sorted(scan.declaring_modules):
        try:
            importlib.import_module(module)
        except Exception as exc:  # pragma: no cover - a declaring module must import
            failed[module] = repr(exc)
    assert not failed, f"Declaring modules failed to import: {failed}"

    present = {spec.name for spec in get_registry(include_undocumented=True)}
    missing = sorted(set(scan.declared) - present)
    assert not missing, (
        "Declared in the source but absent from the registry, so every test in this file "
        f"would have silently skipped them: {missing}"
    )


@pytest.fixture(scope="module")
def scan():
    return scan_tree(default_source_root())


def test_every_env_var_read_is_declared_or_allowlisted(scan):
    """A new environment variable has to be declared before it can ship.

    Without this, the reference page documents whatever happened to be declared and silently
    omits the rest -- which is how roughly 40% of the user-settable variables came to be
    undocumented in the first place.
    """
    undeclared = {
        name: sites for name, sites in scan.reads.items() if name not in scan.declared
    }
    assert not undeclared, (
        "These environment variables are read but not declared:\n"
        + "\n".join(
            f"  {name}  ({sites[0]})" for name, sites in sorted(undeclared.items())
        )
        + "\n\nDeclare each one next to the code that reads it, so it appears in the "
        "environment variable reference. If it belongs to another tool rather than DataHub, "
        "declare it in configuration/third_party_env_vars.py with owner=THIRD_PARTY."
    )


def test_declared_variables_are_read_or_say_why_not(scan):
    """A declaration with no read must state which of the four cases it is.

    Otherwise a variable nobody reads any more sits on the page for ever. The exceptions are
    real -- the compose stack reads some of these, and one is read before this package can be
    imported -- so they are declared as exceptions rather than quietly tolerated.
    """
    unread = []
    for spec in get_registry(include_undocumented=True):
        if spec.name in scan.reads or spec.declared_only is not None:
            continue
        unread.append(spec.name)
    assert not unread, (
        "Declared but never read, and not marked as a declaration-only case:\n"
        + "\n".join(f"  {name}" for name in sorted(unread))
        + "\n\nEither drop the declaration, or set declared_only to the case that applies."
    )


def test_declared_defaults_match_the_code(monkeypatch):
    """The declared default must be what the accessor actually falls back to.

    Scope: this covers the 104 declared with @env_var, which have an accessor to call. The 26
    declared with declare_env_var have no function to invoke, so their defaults are NOT checked
    here -- for nine of those the declared default is a second copy of a literal at the read
    site and could drift unnoticed. Narrowing a default-checking test to the declaration style
    that happens to be testable is a known gap, not a design.
    """
    mismatches = []
    for spec in get_registry(include_undocumented=True):
        accessor = get_accessor(spec.name)
        if accessor is None:
            continue
        with patch.dict(os.environ, {}, clear=True):
            try:
                actual = accessor()
            except Exception as exc:  # pragma: no cover - defensive
                mismatches.append(
                    f"{spec.name}: accessor raised {exc!r} with a cleared environment"
                )
                continue
        if actual != spec.default:
            mismatches.append(
                f"{spec.name}: declared default {spec.default!r}, accessor returned {actual!r}"
            )
    assert not mismatches, "Declared defaults disagree with the code:\n" + "\n".join(
        mismatches
    )


def test_package_imports_under_optimized_python():
    """`python -OO` must not break the SDK.

    -OO strips docstrings. When descriptions were read from them, importing the package under
    -OO raised and took the whole SDK down -- in exactly the slim container and Lambda images
    likely to use it. Descriptions are explicit now; this keeps them that way.
    """
    result = subprocess.run(
        [sys.executable, "-OO", "-c", "import datahub.configuration.env_vars"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, (
        "Importing under python -OO failed:\n" + result.stderr[-2000:]
    )


def test_no_description_is_empty():
    """A declared description must carry text.

    `description` is a required argument, so it cannot be forgotten -- but it can still be
    passed as "" or whitespace, which a required field does not catch. Checked here rather
    than at import, so an authoring mistake fails CI instead of the SDK.
    """
    empty = [
        spec.name
        for spec in get_registry(include_undocumented=True)
        if not spec.description.strip()
    ]
    assert not empty, f"Declared with an empty description: {empty}"


# Values a reader might plausibly try. The probe below asks which of them actually change
# behaviour, so the page states what the code does rather than what we assumed.
_CANDIDATE_VALUES = ("true", "1", "yes", "on", "false", "0", "no", "off")


def _probe_boolean(spec, accessor):
    """Derive, by calling the accessor, which values change it and whether case matters."""
    with patch.dict(os.environ, {}, clear=True):
        baseline = accessor()

    def result(value):
        with patch.dict(os.environ, {spec.name: value}, clear=True):
            try:
                return accessor()
            except (
                Exception
            ) as exc:  # an invalid value that fails the run is its own outcome
                return f"raises:{type(exc).__name__}"

    flips = {v for v in _CANDIDATE_VALUES if result(v) != baseline}
    # A switch that defaults on and compares against one literal is flipped by everything else.
    inverted = result("zzz-unlikely-value") != baseline
    accepted = {v for v in _CANDIDATE_VALUES if v not in flips} if inverted else flips
    case_insensitive = all(result(v) == result(v.upper()) for v in accepted)
    return accepted, case_insensitive, inverted


def test_declared_choices_are_what_the_code_accepts():
    """The accepted values must be derived from the code, not asserted by hand.

    Checking `spec.choices` against itself proves nothing: the regression that matters is the
    accessor changing what it accepts. This calls each one with the values a reader might try
    and compares the result to what we publish.
    """
    problems = []
    for spec in get_registry(include_undocumented=True):
        accessor = get_accessor(spec.name)
        if accessor is None:
            continue
        with patch.dict(os.environ, {}, clear=True):
            if not isinstance(accessor(), bool):
                continue
        accepted, case_insensitive, inverted = _probe_boolean(spec, accessor)
        declared = set(spec.choices or ())
        if declared != accepted:
            problems.append(
                f"{spec.name}: declares {sorted(declared)}, code accepts {sorted(accepted)}"
            )
        if spec.case_insensitive != case_insensitive:
            problems.append(
                f"{spec.name}: case_insensitive={spec.case_insensitive}, code says {case_insensitive}"
            )
        if spec.other_values_disable != inverted:
            problems.append(
                f"{spec.name}: other_values_disable={spec.other_values_disable}, code says {inverted}"
            )
    assert not problems, "Published values disagree with the code:\n" + "\n".join(
        problems
    )


def test_get_bool_reproduces_every_accessor():
    """The spec's own read must match the accessor it will eventually replace.

    This is what makes migrating a variable to `_SPEC.get_bool()` a provable no-op rather than
    a hopeful one: every value a reader might set produces the same answer from both.
    """
    values = [
        "true",
        "True",
        "TRUE",
        "TrUe",
        "1",
        "yes",
        "on",
        "false",
        "False",
        "0",
        "no",
        "off",
        "",
        "zzz-unlikely-value",
    ]
    differences = []
    for spec in get_registry(include_undocumented=True):
        accessor = get_accessor(spec.name)
        if accessor is None:
            continue
        with patch.dict(os.environ, {}, clear=True):
            if not isinstance(accessor(), bool):
                continue
            if accessor() != spec.get_bool():
                differences.append(
                    f"{spec.name} unset: {accessor()} vs {spec.get_bool()}"
                )
        for value in values:
            with patch.dict(os.environ, {spec.name: value}, clear=True):
                try:
                    expected = accessor()
                except Exception:
                    continue
                if expected != spec.get_bool():
                    differences.append(
                        f"{spec.name}={value!r}: accessor {expected}, spec {spec.get_bool()}"
                    )
    assert not differences, "spec.get_bool() diverges from the accessor:\n" + "\n".join(
        differences
    )


def test_get_returns_the_default_when_unset():
    from datahub.configuration.env_var_registry import EnvVarGroup

    spec = EnvVarSpec(
        name="DATAHUB_TEST_GET",
        description="Probe.",
        group=EnvVarGroup.MISC,
        default="fallback",
    )
    with patch.dict(os.environ, {}, clear=True):
        assert spec.get() == "fallback"
    with patch.dict(os.environ, {"DATAHUB_TEST_GET": "set"}, clear=True):
        assert spec.get() == "set"


def test_hidden_specs_are_never_published():
    """`hidden` is the editorial override. Nothing uses it yet, so prove the hatch works."""
    from datahub.configuration.env_var_registry import EnvVarGroup

    spec = EnvVarSpec(
        name="DATAHUB_TEST_HIDDEN",
        description="Deliberately unpublished.",
        group=EnvVarGroup.MISC,
        hidden=True,
    )
    assert not spec.is_documented


def test_enum_backed_choices_match_the_enum():
    """A documented value must be one the code actually accepts.

    These variables are looked up in an enum at import time, so a value that is documented but
    not a member does not degrade -- it raises and takes the run down. Listing `ENABLED` for
    DATAHUB_SQL_AGG_QUERY_LOG, which only has DISABLED / STORE_ALL / STORE_FAILED, did exactly
    that: following the docs crashed ingestion.
    """
    from datahub.emitter.rest_emitter import EmitMode, RestSinkEndpoint
    from datahub.ingestion.sink.datahub_rest import RestSinkMode
    from datahub.sql_parsing.sql_parsing_aggregator import QueryLogSetting

    enum_backed = {
        "DATAHUB_SQL_AGG_QUERY_LOG": QueryLogSetting,
        "DATAHUB_EMIT_MODE": EmitMode,
        "DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT": RestSinkEndpoint,
        "DATAHUB_REST_SINK_DEFAULT_MODE": RestSinkMode,
    }
    registry = {spec.name: spec for spec in get_registry(include_undocumented=True)}

    problems = []
    for name, enum_cls in enum_backed.items():
        spec = registry.get(name)
        if spec is None:
            problems.append(f"{name}: no longer declared")
            continue
        if not spec.choices:
            problems.append(
                f"{name}: backed by {enum_cls.__name__} but declares no choices, so a wrong "
                "value in the description would go unnoticed"
            )
            continue
        members = {member.name for member in enum_cls}
        invented = set(spec.choices) - members
        undocumented = members - set(spec.choices)
        if invented:
            problems.append(
                f"{name}: documents {sorted(invented)}, which {enum_cls.__name__} rejects"
            )
        if undocumented:
            problems.append(f"{name}: omits {sorted(undocumented)} from choices")
    assert not problems, "\n".join(problems)


def test_the_pages_boolean_example_is_still_true():
    """The page names a variable that accepts `true` but not `1`. Keep that example honest.

    It used to name DATAHUB_DEBUG, and master then changed that accessor to accept `1` as
    well, leaving the page asserting something false.
    """
    registry = {spec.name: spec for spec in get_registry(include_undocumented=True)}
    spec = registry["NO_COLOR"]
    assert spec.choices == ("true",), (
        "metadata-ingestion/environment-variables.md says NO_COLOR=1 does not disable colour. "
        f"NO_COLOR now accepts {spec.choices}; update the page's example and this test."
    )


def test_specs_are_internally_consistent():
    registry = {spec.name: spec for spec in get_registry(include_undocumented=True)}
    problems = []
    for spec in registry.values():
        if spec.choices is not None and not spec.choices:
            problems.append(f"{spec.name}: choices is empty; omit it instead")
        if spec.replaced_by and spec.replaced_by not in registry:
            problems.append(
                f"{spec.name}: replaced_by names {spec.replaced_by}, which is not declared"
            )
        if spec.replaced_by and not spec.deprecated:
            problems.append(
                f"{spec.name}: has replaced_by but is not marked deprecated"
            )
        if not spec.description.strip():
            problems.append(f"{spec.name}: empty description")
    assert not problems, "\n".join(problems)


def test_conflicting_declaration_keeps_the_first_without_raising(monkeypatch):
    """A conflict must not break an import.

    Raising here would fail any process importing both declaring modules, over metadata that
    nothing reads at runtime. The first declaration wins and the conflict is recorded.

    The registry dicts are monkeypatched so this leaves nothing behind: a test that has to be
    excused by the assertion it feeds is not a test.
    """
    from datahub.configuration import env_var_registry as registry

    monkeypatch.setattr(registry, "_REGISTRY", {})
    monkeypatch.setattr(registry, "_CONFLICTS", {})

    name = "DATAHUB_TEST_DUPLICATE_DECLARATION"
    first = EnvVarSpec(
        name=name,
        description="First declaration.",
        group=registry.EnvVarGroup.MISC,
    )
    registry.register_env_var(first)
    registry.register_env_var(first)  # identical re-registration is a no-op

    kept = registry.register_env_var(
        EnvVarSpec(
            name=name,
            description="Conflicting declaration.",
            group=registry.EnvVarGroup.MISC,
        )
    )
    assert kept == first, "the first declaration must win"
    assert name in registry.get_conflicts()


def test_no_declaration_conflicts():
    """No two modules may declare the same variable differently."""
    assert not get_conflicts(), (
        f"Conflicting declarations for: {sorted(get_conflicts())}"
    )


def test_internal_variables_are_not_documented():
    documented = {spec.name for spec in get_registry()}
    internal = {
        spec.name
        for spec in get_registry(include_undocumented=True)
        if spec.audience is EnvVarAudience.INTERNAL
    }
    assert internal and not (internal & documented)
