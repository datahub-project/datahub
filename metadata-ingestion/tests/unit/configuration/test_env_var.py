import os
import subprocess
import sys
from unittest.mock import patch

import pytest

from datahub.configuration.env_var import (
    Doc,
    EnvVar,
    EnvVarGroup,
    all_declared,
    conflicts,
    declare_env_var,
    documented,
)

# Importing this pulls in the bulk of the declarations; the generator imports the rest.
import datahub.configuration.env_vars  # noqa: F401  isort:skip


def test_get_falls_back_to_the_default() -> None:
    var = EnvVar("DATAHUB_TEST_GET", default="fallback")
    with patch.dict(os.environ, {}, clear=True):
        assert var.get() == "fallback"
    with patch.dict(os.environ, {"DATAHUB_TEST_GET": "set"}, clear=True):
        assert var.get() == "set"


def test_a_switch_that_defaults_on_needs_no_special_case() -> None:
    """The string default is what makes an on-unless-disabled switch work.

    `default="true"` is literally what os.getenv falls back to, so an unset variable lands on
    an accepted value and reads True without an inverted-flag concept.
    """
    on = EnvVar("DATAHUB_TEST_ON", default="true", accepts=("true",))
    off = EnvVar("DATAHUB_TEST_OFF", default="", accepts=("true",))
    with patch.dict(os.environ, {}, clear=True):
        assert on.get_as_bool() is True
        assert off.get_as_bool() is False
    with patch.dict(os.environ, {"DATAHUB_TEST_ON": "yes"}, clear=True):
        assert on.get_as_bool() is False, "anything but the accepted value disables it"
    assert on.keeps_enabled and not off.keeps_enabled


def test_get_as_int_names_the_variable_in_its_error() -> None:
    """A bare `invalid literal for int()` leaves an operator unable to find the wrong setting."""
    var = EnvVar("DATAHUB_TEST_INT", default="10")
    with patch.dict(os.environ, {}, clear=True):
        assert var.get_as_int() == 10
    with patch.dict(os.environ, {"DATAHUB_TEST_INT": ""}, clear=True):
        assert var.get_as_int() == 10, "blank falls back rather than raising"
    with patch.dict(os.environ, {"DATAHUB_TEST_INT": "abc"}, clear=True):
        with pytest.raises(ValueError, match="DATAHUB_TEST_INT"):
            var.get_as_int()


def test_declared_choices_are_what_the_code_accepts() -> None:
    """The published values must be the ones that actually change behaviour.

    Checking a declaration against itself proves nothing. This sets each documented variable
    to the values a reader might try and compares the result to what the page lists. The same
    probe found all 17 boolean declarations wrong when it was first written.
    """
    candidates = ("true", "1", "yes", "on", "false", "0", "no", "off")
    problems = []
    for var in documented():
        if not var.accepts or not var.is_boolean:
            continue
        with patch.dict(os.environ, {}, clear=True):
            baseline = var.get_as_bool()
        flips = {c for c in candidates if _with(var, c) != baseline}
        inverted = _with(var, "zzz-unlikely") != baseline
        accepted = {c for c in candidates if c not in flips} if inverted else flips
        if accepted != set(var.accepts):
            problems.append(
                f"{var.name}: lists {sorted(var.accepts)}, accepts {sorted(accepted)}"
            )
    assert not problems, "\n".join(problems)


def _with(var: EnvVar, value: str) -> bool:
    with patch.dict(os.environ, {var.name: value}, clear=True):
        return var.get_as_bool()


def test_case_insensitivity_is_declared_where_it_is_real() -> None:
    mismatches = []
    for var in documented():
        if not var.accepts or not var.is_boolean:
            continue
        same = all(_with(var, v) == _with(var, v.upper()) for v in var.accepts)
        if same != var.case_insensitive:
            mismatches.append(
                f"{var.name}: declares {var.case_insensitive}, code says {same}"
            )
    assert not mismatches, "\n".join(mismatches)


def test_documenting_is_opt_in() -> None:
    """A variable without a Doc is declared but unpublished, which is a decision."""
    quiet = EnvVar("DATAHUB_TEST_QUIET")
    assert quiet.doc is None
    assert all(var.doc is not None for var in documented())
    assert len(documented()) <= len(all_declared())


def test_a_conflicting_declaration_keeps_the_first_without_raising(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing reads the registry at runtime, so a conflict must not break an import."""
    from datahub.configuration import env_var as module

    monkeypatch.setattr(module, "_REGISTRY", {})
    monkeypatch.setattr(module, "_CONFLICTS", {})
    first = module.declare_env_var("DATAHUB_TEST_DUP", default="a")
    assert module.declare_env_var("DATAHUB_TEST_DUP", default="b") == first
    assert "DATAHUB_TEST_DUP" in module.conflicts()


def test_no_declaration_conflicts() -> None:
    assert not conflicts(), f"Conflicting declarations for: {sorted(conflicts())}"


def test_package_imports_under_optimized_python() -> None:
    """`python -OO` strips docstrings; nothing on the read path may depend on them."""
    result = subprocess.run(
        [sys.executable, "-OO", "-c", "import datahub.configuration.env_vars"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr[-2000:]


def test_declare_registers_and_returns_the_variable() -> None:
    var = declare_env_var("DATAHUB_TEST_REGISTER", doc=Doc("Probe.", EnvVarGroup.MISC))
    assert var in all_declared()
