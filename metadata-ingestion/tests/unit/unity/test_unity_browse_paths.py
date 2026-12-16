from typing import Optional
from unittest.mock import patch

import pytest

from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.unity.proxy_types import Notebook
from datahub.ingestion.source.unity.source import UnityCatalogSource
from tests.unit.unity.conftest import final_browse_paths, unity_config

INSTANCE = "my_instance"
INSTANCE_URN = make_dataplatform_instance_urn("databricks", INSTANCE)


@pytest.mark.parametrize(
    "platform_instance, expected",
    [
        (None, ["Users", "a", "etl"]),
        (INSTANCE, [INSTANCE_URN, "Users", "a", "etl"]),
    ],
)
def test_notebook_browse_path_is_its_folder_under_the_instance(
    platform_instance: Optional[str], expected: list
) -> None:
    with patch("datahub.ingestion.source.unity.source.create_workspace_client"):
        source = UnityCatalogSource(
            ctx=PipelineContext(run_id="test-run"),
            config=unity_config(platform_instance=platform_instance),
        )
    notebook = Notebook(
        id=1, path="/Users/a/etl/nb", language=None, created_at=None, modified_at=None
    )

    paths = final_browse_paths(source, source._gen_notebook_workunits(notebook))

    assert [entry.id for entry in paths[source.gen_notebook_urn(notebook)].path] == (
        expected
    )
