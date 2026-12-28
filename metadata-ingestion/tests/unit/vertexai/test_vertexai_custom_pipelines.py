from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pytest
from google.cloud.aiplatform.base import VertexAiResourceNoun

from datahub.ingestion.source.vertexai.vertexai_constants import TrainingJobTypes
from datahub.ingestion.source.vertexai.vertexai_models import ExecutionMetadata
from tests.unit.vertexai.test_vertexai_job_window import (
    AUTOML_KINDS,
    CONTAINER_POOL,
    CREATED,
    CUSTOM_JOB,
    CUSTOM_TRAINING_KINDS,
    PACKAGE_POOL,
    FakeJobs,
    after,
    job,
    left_out,
    ml_metadata,
    report,
)
from tests.unit.vertexai.test_vertexai_window import PROJECT, REGION, Result

SCRIPT = TrainingJobTypes.CUSTOM_TRAINING_JOB
CONTAINER = TrainingJobTypes.CUSTOM_CONTAINER_TRAINING_JOB
PACKAGE = TrainingJobTypes.CUSTOM_PYTHON_PACKAGE_TRAINING_JOB
OTHER_KINDS = [CUSTOM_JOB, AUTOML_KINDS[0]]
ALL_KINDS = [*CUSTOM_TRAINING_KINDS, *OTHER_KINDS]


def pool_of_module(module: str) -> Dict[str, Any]:
    return {"pythonPackageSpec": {"pythonModule": module}}


SCRIPT_POOL = pool_of_module("aiplatform_custom_trainer_script.task")


def written_types(result: Result) -> List[Tuple[str, str]]:
    """The job and its type, once per write."""
    return [
        (urn.rsplit(".", 1)[-1], properties["customProperties"]["jobType"])
        for urn, properties in result.aspects("dataProcessInstanceProperties")
    ]


@pytest.mark.parametrize(
    "pools, job_type",
    [
        pytest.param([SCRIPT_POOL], SCRIPT, id="script"),
        pytest.param([PACKAGE_POOL], PACKAGE, id="package"),
        pytest.param([CONTAINER_POOL], CONTAINER, id="container"),
        pytest.param(
            [pool_of_module("aiplatform_custom_trainer_script.task_two")],
            PACKAGE,
            id="module_that_starts_like_the_script_module",
        ),
        # The SDK runs a reduction server as a container beside the workers.
        pytest.param([SCRIPT_POOL, CONTAINER_POOL], SCRIPT, id="first_pool_decides"),
        pytest.param([{"replicaCount": 1}], SCRIPT, id="pool_without_a_spec"),
        pytest.param([None], SCRIPT, id="null_pool"),
        pytest.param([], SCRIPT, id="no_pools"),
        pytest.param(None, SCRIPT, id="no_inputs"),
    ],
)
def test_custom_pipeline_written_once_with_its_own_type(
    pools: Optional[Sequence[Optional[Dict[str, Any]]]], job_type: str, tmp_path: Path
) -> None:
    result = after(tmp_path, FakeJobs([job(SCRIPT, "made", CREATED, pools=pools)]))
    assert written_types(result) == [("made", job_type)]


def test_custom_pipeline_looked_up_once_in_ml_metadata(tmp_path: Path) -> None:
    looked_up: List[str] = []

    def executions(listed_job: VertexAiResourceNoun) -> List[ExecutionMetadata]:
        looked_up.append(listed_job.name)
        return []

    after(
        tmp_path,
        FakeJobs([job(CONTAINER, "made", CREATED)]),
        patches=ml_metadata(_read_job_executions=dict(side_effect=executions)),
        use_ml_metadata_for_lineage=True,
    )
    assert looked_up == ["made"]


@pytest.mark.parametrize(
    "pattern, kinds",
    [
        ({"allow": [f"^{CONTAINER}$"]}, CUSTOM_TRAINING_KINDS),
        ({"deny": [f"^{SCRIPT}$"]}, ALL_KINDS),
        ({"deny": [f"^{SCRIPT}$", f"^{PACKAGE}$"]}, ALL_KINDS),
        ({"deny": [f"^{kind}$" for kind in CUSTOM_TRAINING_KINDS]}, OTHER_KINDS),
    ],
    ids=["allow_one", "deny_one", "deny_two", "deny_all"],
)
def test_pattern_that_allows_one_custom_type_reads_all_custom_pipelines(
    pattern: Dict[str, List[str]], kinds: List[str], tmp_path: Path
) -> None:
    result = after(
        tmp_path,
        FakeJobs([job(kind, kind, CREATED) for kind in ALL_KINDS]),
        training_job_type_pattern=pattern,
    )
    assert sorted(written_types(result)) == sorted((kind, kind) for kind in kinds)


def test_limit_counts_all_custom_pipelines_together(tmp_path: Path) -> None:
    jobs = [
        job(kind, f"{kind}-{n}", CREATED)
        for n in range(2)
        for kind in CUSTOM_TRAINING_KINDS
    ]
    result = after(tmp_path, FakeJobs(jobs), max_training_jobs_per_type=4)
    assert result.written_runs == {
        *(f"{kind}-0" for kind in CUSTOM_TRAINING_KINDS),
        f"{SCRIPT}-1",
    }
    assert left_out(result) == [
        f"project={PROJECT}, region={REGION}, "
        "resource=CustomTrainingJob/CustomContainerTrainingJob/CustomPythonPackageTrainingJob"
    ]
    assert report(result).training_jobs_skipped_by_cap == 2
