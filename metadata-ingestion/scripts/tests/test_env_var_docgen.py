"""Tests for the environment variable page renderer."""

import pathlib
import sys
from typing import Any, Dict

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

from env_var_docgen import format_accepts, format_default, format_summary, render

from datahub.configuration.env_var import Doc, EnvVar, EnvVarGroup, EnvVarTier


def var(**overrides: Any) -> EnvVar:
    kwargs: Dict[str, Any] = {"name": "DATAHUB_EXAMPLE"}
    doc_kwargs = overrides.pop("doc", None)
    kwargs.update(overrides)
    kwargs.setdefault(
        "doc", doc_kwargs or Doc(summary="An example variable.", group=EnvVarGroup.MISC)
    )
    return EnvVar(**kwargs)


def test_default_shows_a_switch_as_true_or_false() -> None:
    """`_(empty)_` is an os.getenv detail; `false` is what an unset switch means."""
    assert format_default(var(default="", accepts=("true",))) == "`false`"
    assert format_default(var(default="true", accepts=("true",))) == "`true`"


def test_default_shows_a_two_valued_variable_literally() -> None:
    """Its default already carries the answer, so interpreting it would invert the meaning."""
    assert format_default(var(default="false", accepts=("true", "false"))) == "`false`"


def test_default_without_a_switch() -> None:
    assert format_default(var()) == "_(unset)_"
    assert format_default(var(default="")) == "_(empty)_"
    assert format_default(var(default="15")) == "`15`"


def test_accepts_lists_values_or_names_the_shape() -> None:
    assert format_accepts(var(accepts=("SYNC", "ASYNC"))) == "`SYNC`, `ASYNC`"
    assert "_any case_" in format_accepts(var(accepts=("true",), case_insensitive=True))
    assert (
        format_accepts(var(doc=Doc("x", EnvVarGroup.MISC, format="integer")))
        == "integer"
    )
    assert format_accepts(var()) == "—"


def test_marks_are_rendered_before_the_summary() -> None:
    risky = format_summary(
        var(doc=Doc("Does a thing.", EnvVarGroup.MISC, risky=True)), frozenset()
    )
    assert risky.startswith("⚠️ **Changing this may have side effects.**")
    assert "**Secret.**" in format_summary(
        var(doc=Doc("x", EnvVarGroup.MISC, secret=True)), frozenset()
    )
    assert "**Detected, not set by you.**" in format_summary(
        var(doc=Doc("x", EnvVarGroup.MISC, detected=True)), frozenset()
    )


def test_a_switch_that_defaults_on_says_what_other_values_do() -> None:
    rendered = format_summary(var(default="true", accepts=("true",)), frozenset())
    assert "Any other value disables it." in rendered


def test_deprecated_names_its_replacement() -> None:
    rendered = format_summary(
        var(
            doc=Doc(
                "x", EnvVarGroup.MISC, deprecated=True, replaced_by="DATAHUB_GMS_URL"
            )
        ),
        frozenset({"DATAHUB_GMS_URL"}),
    )
    assert "**Deprecated.** Use `DATAHUB_GMS_URL` instead." in rendered


def test_rows_are_ordered_basic_then_advanced_then_experimental() -> None:
    out = render(
        [
            var(
                name="DATAHUB_C",
                doc=Doc("x", EnvVarGroup.MISC, tier=EnvVarTier.EXPERIMENTAL),
            ),
            var(
                name="DATAHUB_A",
                doc=Doc("x", EnvVarGroup.MISC, tier=EnvVarTier.ADVANCED),
            ),
            var(
                name="DATAHUB_B", doc=Doc("x", EnvVarGroup.MISC, tier=EnvVarTier.BASIC)
            ),
        ]
    )
    assert out.index("DATAHUB_B") < out.index("DATAHUB_A") < out.index("DATAHUB_C")
    assert "`DATAHUB_A`<br />_Advanced_" in out, (
        "every tier is tagged, not just the uncommon ones"
    )


def test_groups_render_in_declaration_order() -> None:
    out = render(
        [
            var(name="DATAHUB_LATER", doc=Doc("x", EnvVarGroup.MISC)),
            var(name="DATAHUB_FIRST", doc=Doc("x", EnvVarGroup.CONNECTION)),
        ]
    )
    assert out.index(EnvVarGroup.CONNECTION.value) < out.index(EnvVarGroup.MISC.value)
    assert out.count("<div className='config-table'>") == 2


def test_pipes_do_not_break_the_table() -> None:
    assert "\\|" in format_summary(
        var(doc=Doc("Either a | or b.", EnvVarGroup.MISC)), frozenset()
    )
