from typing import Dict, Optional
from unittest.mock import patch

import pandas as pd
import pytest
from feast import FeatureView, Field, FileSource
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float32

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.feast import (
    FeastRepositorySource,
    FeastRepositorySourceConfig,
)
from datahub.metadata.schema_classes import (
    MLFeaturePropertiesClass,
    MLFeatureTablePropertiesClass,
)


@pytest.fixture
def source() -> FeastRepositorySource:
    with patch("datahub.ingestion.source.feast.FeatureStore") as feature_store:
        feature_store.return_value.project = "shop"
        return FeastRepositorySource(
            FeastRepositorySourceConfig(path="unused"),
            PipelineContext(run_id="feast-source-test"),
        )


def _feature_view(field: Field, description: str = "") -> FeatureView:
    return FeatureView(
        name="customer_stats",
        schema=[field],
        source=FileSource(name="stats", path="stats.parquet"),
        description=description,
    )


@pytest.mark.parametrize(
    "description,tags,expected",
    [
        ("Lifetime order value", {}, "Lifetime order value"),
        ("From the field", {"description": "From the tag"}, "From the field"),
        ("", {"description": "From the tag"}, "From the tag"),
        ("", {}, None),
    ],
)
def test_feature_description(
    source: FeastRepositorySource,
    description: str,
    tags: Dict[str, str],
    expected: Optional[str],
) -> None:
    field = Field(
        name="total_amount", dtype=Float32, description=description, tags=tags
    )

    [properties] = [
        aspect
        for wu in source._gen_feature_workunits(_feature_view(field), field)
        if (aspect := wu.get_aspect_of_type(MLFeaturePropertiesClass))
    ]

    assert properties.description == expected


@pytest.mark.parametrize(
    "description,expected", [("Stats per customer", "Stats per customer"), ("", None)]
)
def test_feature_view_description(
    source: FeastRepositorySource, description: str, expected: Optional[str]
) -> None:
    view = _feature_view(Field(name="total_amount", dtype=Float32), description)

    [properties] = [
        aspect
        for wu in source._gen_feature_view_workunits(view)
        if (aspect := wu.get_aspect_of_type(MLFeatureTablePropertiesClass))
    ]

    assert properties.description == expected


def test_on_demand_feature_view_description(source: FeastRepositorySource) -> None:
    field = Field(name="total_amount", dtype=Float32)

    @on_demand_feature_view(  # type: ignore
        sources=[_feature_view(field)],
        schema=[Field(name="doubled", dtype=Float32)],
        description="Doubled amounts",
    )
    def doubled_amount(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"doubled": inputs["total_amount"] * 2})

    [properties] = [
        aspect
        for wu in source._gen_on_demand_feature_view_workunits(doubled_amount)
        if (aspect := wu.get_aspect_of_type(MLFeatureTablePropertiesClass))
    ]

    assert properties.description == "Doubled amounts"
