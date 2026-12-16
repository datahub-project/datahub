from typing import Dict, List, Optional
from unittest.mock import patch

import pytest

from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.unity.proxy_types import (
    Catalog,
    Model,
    ModelVersion,
    Notebook,
    make_schema,
)
from datahub.ingestion.source.unity.source import UnityCatalogSource
from datahub.metadata.schema_classes import DataPlatformInstanceClass
from tests.unit.unity.conftest import final_browse_paths, unity_config

INSTANCE = "my_instance"
INSTANCE_URN = make_dataplatform_instance_urn("databricks", INSTANCE)


def _source(platform_instance: Optional[str]) -> UnityCatalogSource:
    with patch("datahub.ingestion.source.unity.source.create_workspace_client"):
        return UnityCatalogSource(
            ctx=PipelineContext(run_id="test-run"),
            config=unity_config(platform_instance=platform_instance),
        )


@pytest.mark.parametrize(
    "platform_instance, expected",
    [
        (None, ["Users", "a", "etl"]),
        (INSTANCE, [INSTANCE_URN, "Users", "a", "etl"]),
    ],
)
def test_notebook_browse_path_is_its_folder_under_the_instance(
    platform_instance: Optional[str], expected: List[str]
) -> None:
    source = _source(platform_instance)
    notebook = Notebook(
        id=1, path="/Users/a/etl/nb", language=None, created_at=None, modified_at=None
    )

    paths = final_browse_paths(source, source._gen_notebook_workunits(notebook))

    assert [entry.id for entry in paths[source.gen_notebook_urn(notebook)].path] == (
        expected
    )


@pytest.mark.parametrize(
    "platform_instance, expected", [(None, None), (INSTANCE, INSTANCE_URN)]
)
def test_ml_models_report_the_configured_instance_not_their_schema(
    platform_instance: Optional[str], expected: Optional[str]
) -> None:
    source = _source(platform_instance)
    schema = make_schema(
        Catalog(id="c", name="c", comment=None, owner=None, type=None), "s"
    )
    model = Model(
        id="c.s.m",
        name="m",
        schema_name="s",
        catalog_name="c",
        description=None,
        created_at=None,
        updated_at=None,
    )
    version = ModelVersion(
        id="c.s.m_1",
        name="m_1",
        model=model,
        version="1",
        aliases=None,
        description=None,
        created_at=None,
        updated_at=None,
        created_by=None,
        run_details=None,
        signature=None,
    )
    group_urn = source.gen_ml_model_urn(model.id)

    workunits = [
        *source.process_ml_model(model, schema),
        *source.process_ml_model_version(group_urn, version, schema),
    ]

    instances: Dict[str, Optional[str]] = {}
    for wu in workunits:
        aspect = wu.get_aspect_of_type(DataPlatformInstanceClass)
        if aspect is not None:
            instances[wu.get_urn()] = aspect.instance
    assert len(instances) == 2
    assert set(instances.values()) == {expected}
    assert INSTANCE not in group_urn
