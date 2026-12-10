import pytest

from datahub_core_mcp_tools.arg_validation import coerce_json_object


def test_a_json_string_becomes_an_object() -> None:
    assert coerce_json_object('{"a": 1}') == {"a": 1}


@pytest.mark.parametrize("value", ["", "  ", "null"])
def test_blank_or_null_means_omitted(value: str) -> None:
    assert coerce_json_object(value) is None


@pytest.mark.parametrize("value", ["{not json", "[1, 2]", '"text"'])
def test_anything_else_is_passed_on_for_the_type_to_reject(value: str) -> None:
    assert coerce_json_object(value) == value
