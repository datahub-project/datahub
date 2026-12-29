from typing import Dict, List, Optional

import pytest

from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.ingestion.source.unity.proxy_types import (
    Catalog,
    Model,
    ModelVersion,
    Notebook,
    make_schema,
)
from datahub.metadata.schema_classes import DataPlatformInstanceClass
from tests.unit.unity.conftest import final_browse_paths, unity_source

INSTANCE = "my_instance"
INSTANCE_URN = make_dataplatform_instance_urn("databricks", INSTANCE)


@pytest.mark.parametrize(
    "platform_instance, path, expected",
    [
        (None, "/Users/a/etl/nb", ["Users", "a", "etl"]),
        (INSTANCE, "/Users/a/etl/nb", [INSTANCE_URN, "Users", "a", "etl"]),
        (None, "/nb", []),
        (INSTANCE, "/nb", [INSTANCE_URN]),
    ],
)
def test_notebook_browse_path_is_its_folder_under_the_instance(
    platform_instance: Optional[str], path: str, expected: List[str]
) -> None:
    source = unity_source(platform_instance=platform_instance)
    notebook = Notebook(
        id=1, path=path, language=None, created_at=None, modified_at=None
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
    source = unity_source(platform_instance=platform_instance)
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
    group_workunits = list(source.process_ml_model(model, schema))
    group_urns = {
        wu.get_urn()
        for wu in group_workunits
        if wu.get_urn().startswith("urn:li:mlModelGroup:")
    }
    assert len(group_urns) == 1
    workunits = [
        *group_workunits,
        *source.process_ml_model_version(next(iter(group_urns)), version, schema),
    ]

    instances: Dict[str, Optional[str]] = {}
    for wu in workunits:
        aspect = wu.get_aspect_of_type(DataPlatformInstanceClass)
        if aspect is not None:
            instances[wu.get_urn()] = aspect.instance
    emitted = {urn.split(":")[2] for urn in instances}
    assert emitted == {"mlModelGroup", "mlModel"}
    assert set(instances.values()) == {expected}
    assert not any(INSTANCE in urn for urn in instances)
