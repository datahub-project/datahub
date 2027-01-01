import pytest

from datahub.api.entities.datacontract.assertion_operator import (
    BetweenOperator,
    EqualToOperator,
    GreaterThanOperator,
    GreaterThanOrEqualToOperator,
    LessThanOperator,
    LessThanOrEqualToOperator,
    NotNullOperator,
    Operators,
)
from datahub.api.entities.datacontract.data_quality_assertion import (
    DataQualityAssertion,
)
from datahub.metadata.schema_classes import AssertionInfoClass


@pytest.mark.parametrize("value", [0, 0.0])
def test_equal_to_zero(value: float) -> None:
    parameters = EqualToOperator(type="equal_to", value=value).generate_parameters()
    assert parameters.to_obj() == {"value": {"value": str(value), "type": "NUMBER"}}


@pytest.mark.parametrize(
    "operator",
    [
        LessThanOperator(type="less_than", value=0),
        LessThanOrEqualToOperator(type="less_than_or_equal_to", value=0),
        GreaterThanOperator(type="greater_than", value=0),
        GreaterThanOrEqualToOperator(type="greater_than_or_equal_to", value=0),
    ],
)
def test_comparison_with_zero(operator: Operators) -> None:
    assert operator.generate_parameters().to_obj() == {
        "value": {"value": "0", "type": "NUMBER"}
    }


def test_equal_to_empty_string_is_preserved() -> None:
    operator = EqualToOperator(type="equal_to", value="")
    assert operator.generate_parameters().to_obj() == {
        "value": {"value": "", "type": "STRING"}
    }


@pytest.mark.parametrize("lower, upper", [(0, 10), (-10, 0), (0.0, 10.5), (-10.5, 0.0)])
def test_between_with_zero_bound(lower: float, upper: float) -> None:
    parameters = BetweenOperator(
        type="between", min=lower, max=upper
    ).generate_parameters()
    assert parameters.to_obj() == {
        "minValue": {"value": str(lower), "type": "NUMBER"},
        "maxValue": {"value": str(upper), "type": "NUMBER"},
    }


def test_absent_parameters_remain_absent() -> None:
    assert NotNullOperator(type="not_null").generate_parameters().to_obj() == {}


def test_custom_sql_equal_to_zero_keeps_parameter() -> None:
    assertion = DataQualityAssertion.model_validate(
        {
            "type": "custom_sql",
            "sql": "SELECT COUNT(*) FROM my_table",
            "operator": {"type": "equal_to", "value": 0},
        }
    )
    mcps = assertion.generate_mcp("urn:li:assertion:a", "urn:li:dataset:d")
    assert len(mcps) == 1
    aspect = mcps[0].aspect
    assert isinstance(aspect, AssertionInfoClass)
    assert aspect.sqlAssertion is not None
    assert aspect.sqlAssertion.parameters is not None
    assert aspect.sqlAssertion.parameters.to_obj() == {
        "value": {"value": "0", "type": "NUMBER"}
    }
