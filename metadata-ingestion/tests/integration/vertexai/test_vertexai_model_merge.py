import contextlib
import json
from pathlib import Path
from typing import Any, List, Type
from unittest.mock import patch

import google.cloud.aiplatform as aiplatform
from pytest import Config

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.sink.file import FileSink
from datahub.metadata.schema_classes import (
    MLModelGroupPropertiesClass,
    MLModelPropertiesClass,
)
from datahub.testing import mce_helpers
from tests.integration.vertexai.mock_vertexai import (
    StoredAspectsGraph,
    gen_mock_model,
)
from tests.integration.vertexai.test_vertexai import (
    _patch_vertexai_apis,
    get_pipeline_config,
)

_MODEL_MODULE = "datahub.ingestion.source.vertexai.vertexai_model_extractor"
_MERGED_ASPECTS = {"mlModelProperties", "mlModelGroupProperties", "mlModelTrainingData"}
_VERSION_URN = "urn:li:mlModel:(urn:li:dataPlatform:vertexai,test-project-id.model.mock_prediction_model_{n}_{n},PROD)"
_GROUP_URN = "urn:li:mlModelGroup:(urn:li:dataPlatform:vertexai,test-project-id.model_group.mock_prediction_model_{n},PROD)"


def _stored_graph() -> StoredAspectsGraph:
    """Model 1 is not listed by Vertex AI but a training job names it, so only a
    lineage-only write can reach it. Model 2 is listed and written whole."""
    return StoredAspectsGraph(
        {
            _VERSION_URN.format(n=1): {
                "mlModelProperties": MLModelPropertiesClass(
                    name="mock_prediction_model_1",
                    description="stored description",
                    trainingJobs=["urn:li:dataProcessInstance:stored-training-job"],
                    downstreamJobs=[
                        "urn:li:dataProcessInstance:test-project-id.pipeline_task_run.stored"
                    ],
                )
            },
            _GROUP_URN.format(n=1): {
                "mlModelGroupProperties": MLModelGroupPropertiesClass(
                    name="mock_prediction_model_1",
                    description="stored description",
                    trainingJobs=["urn:li:dataProcessInstance:stored-training-job"],
                )
            },
            _VERSION_URN.format(n=2): {
                "mlModelProperties": MLModelPropertiesClass(
                    name="stored name, replaced by the write",
                    downstreamJobs=["urn:li:dataProcessInstance:stored-run"],
                )
            },
        }
    )


def test_model_merge_golden(pytestconfig: Config, tmp_path: Path) -> None:
    graph = _stored_graph()
    listed = [gen_mock_model(2)]

    def only_model_2(cls: Type, *_args: Any, **_kw: Any) -> List[Any]:
        return listed if cls is aiplatform.Model else []

    sink_file_path = str(tmp_path / "vertexai_model_merge.json")
    with contextlib.ExitStack() as exit_stack:
        _patch_vertexai_apis(exit_stack)
        exit_stack.enter_context(
            patch(f"{_MODEL_MODULE}.rate_limited_gapic_list", side_effect=only_model_2)
        )
        exit_stack.enter_context(patch.object(FileSink, "to_graph", return_value=graph))
        # Telemetry would read the server config of the in-memory DataHub.
        exit_stack.enter_context(
            patch("datahub.ingestion.run.pipeline.telemetry_instance")
        )

        pipeline = Pipeline.create(get_pipeline_config(sink_file_path))
        pipeline.run()
        pipeline.raise_from_status()

    # The rest of the output is already pinned by vertexai_mcps_golden.json.
    output = Path(sink_file_path)
    records = json.loads(output.read_text())
    output.write_text(
        json.dumps(
            [r for r in records if r.get("aspectName") in _MERGED_ASPECTS], indent=4
        )
    )
    mce_helpers.check_golden_file(
        pytestconfig=pytestconfig,
        output_path=sink_file_path,
        golden_path=pytestconfig.rootpath
        / "tests/integration/vertexai/vertexai_model_merge_golden.json",
    )
