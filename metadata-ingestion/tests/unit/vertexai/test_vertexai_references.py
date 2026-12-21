from typing import Optional

import pytest

from datahub.ingestion.source.vertexai.vertexai_builder import VertexAIURIParser
from datahub.ingestion.source.vertexai.vertexai_models import (
    ArtifactRef,
    ArtifactRefKind,
    ModelRef,
    VertexDatasetRef,
)

RESOURCE = "projects/123456789012/locations/us-central1/models/4242"
REST_HOST = "https://us-central1-aiplatform.googleapis.com/v1"
REST = f"{REST_HOST}/projects/my-project/locations/us-central1/models/4242"
CONSOLE = (
    "https://console.cloud.google.com/vertex-ai/models/locations/us-central1"
    "/models/4242"
)


def _parse(uri: str) -> ArtifactRef:
    return VertexAIURIParser(env="PROD").parse_artifact_ref(uri)


@pytest.mark.parametrize(
    "uri,project,model_id,version_id,alias",
    [
        (RESOURCE, "123456789012", "4242", None, None),
        (f"{RESOURCE}@2", "123456789012", "4242", "2", None),
        (f"{RESOURCE}@champion", "123456789012", "4242", None, "champion"),
        (
            "projects/my-project/locations/us-central1/models/4242",
            "my-project",
            "4242",
            None,
            None,
        ),
        (f"{REST}@champion", "my-project", "4242", None, "champion"),
        (
            f"{REST_HOST}/projects/123456789012/locations/us-central1/models/4242@2",
            "123456789012",
            "4242",
            "2",
            None,
        ),
        (
            "https://aiplatform.googleapis.com/v1/projects/123456789012"
            "/locations/us-central1/models/4242@2",
            "123456789012",
            "4242",
            "2",
            None,
        ),
        (f"{CONSOLE}?project=my-project", "my-project", "4242", None, None),
        (f"{CONSOLE}/versions/3?project=my-project", "my-project", "4242", "3", None),
        (
            "projects/my-project/locations/us-central1/models/churn-model-a@3",
            "my-project",
            "churn-model-a",
            "3",
            None,
        ),
        (f"{RESOURCE}@123", "123456789012", "4242", "123", None),
    ],
    ids=[
        "test_resource_name_forms_parse_to_model_reference-bare",
        "test_resource_name_forms_parse_to_model_reference-version",
        "test_resource_name_forms_parse_to_model_reference-alias",
        "test_resource_name_forms_parse_to_model_reference-project-id",
        "test_rest_url_forms_parse_to_model_reference-alias",
        "test_rest_url_forms_parse_to_model_reference-version",
        "test_rest_url_forms_parse_to_model_reference-global-host",
        "test_console_link_parses_to_model_reference",
        "test_console_link_with_a_version_parses_to_model_reference",
        "test_user_chosen_model_id_parses",
        "test_numeric_suffix_is_version_not_alias",
    ],
)
def test_model_reference_forms_parse_to_model_reference(
    uri: str,
    project: str,
    model_id: str,
    version_id: Optional[str],
    alias: Optional[str],
) -> None:
    ref = _parse(uri)
    assert ref.kind == ArtifactRefKind.MODEL
    assert ref.model == ModelRef(
        project=project,
        region="us-central1",
        model_id=model_id,
        version_id=version_id,
        alias=alias,
    )


@pytest.mark.parametrize(
    "uri,project",
    [
        ("projects/123456789012/locations/us-central1/datasets/5150", "123456789012"),
        (
            f"{REST_HOST}/projects/my-project/locations/us-central1/datasets/5150",
            "my-project",
        ),
    ],
    ids=["resource_name", "rest_url"],
)
def test_vertex_dataset_reference_parses_to_dataset_reference(
    uri: str, project: str
) -> None:
    ref = _parse(uri)
    assert ref.kind == ArtifactRefKind.VERTEX_DATASET
    assert ref.dataset == VertexDatasetRef(
        project=project, region="us-central1", dataset_id="5150"
    )
    assert ref.model is None


def test_gs_path_with_models_segment_is_not_a_model_reference() -> None:
    ref = _parse("gs://my-bucket/my-projects/x/models/v3/")
    assert ref.kind == ArtifactRefKind.EXTERNAL
    assert ref.model is None


@pytest.mark.parametrize(
    "plain,decorated",
    [
        (f"{REST}@champion", f"{REST}@champion/"),
        (f"{REST}@champion", f"{REST}@champion?foo=bar"),
        (f"{CONSOLE}?project=my-project", f"{CONSOLE}/?project=my-project"),
        (f"{CONSOLE}?project=my-project", f"{CONSOLE}?project=my-project&foo=bar"),
    ],
)
def test_trailing_slash_and_query_are_ignored(plain: str, decorated: str) -> None:
    assert _parse(decorated).model == _parse(plain).model
    assert _parse(decorated).kind == ArtifactRefKind.MODEL


@pytest.mark.parametrize(
    "uri",
    [
        pytest.param("4242", id="test_bare_model_id_is_unparseable"),
        pytest.param(
            "projects//locations/models/",
            id="test_malformed_projects_text_is_unparseable",
        ),
        pytest.param(CONSOLE, id="test_console_link_without_a_project_is_unparseable"),
        f"{RESOURCE}@",
        f"{RESOURCE}@2@3",
        "projects/my-project/locations/us-central1/models/my model",
        f"{REST}@",
        "projects/my-project/locations/us-central1/datasets/5150@",
    ],
)
def test_malformed_model_or_dataset_reference_is_unparseable(uri: str) -> None:
    ref = _parse(uri)
    assert ref.kind == ArtifactRefKind.UNPARSEABLE
    assert ref.model is None
    assert ref.dataset is None


@pytest.mark.parametrize(
    "uri",
    [
        f"{RESOURCE}/evaluations/9",
        f"{REST}/evaluations/9",
        "projects/my-project/locations/us-central1/datasets/5150/dataItems/1",
        pytest.param(
            "projects/123456789012/locations/us-central1/metadataStores/default/artifacts/77",
            id="test_ml_metadata_artifact_name_is_not_a_model",
        ),
    ],
)
def test_sub_resource_of_a_model_or_dataset_is_not_a_model(uri: str) -> None:
    assert _parse(uri).kind == ArtifactRefKind.NOT_A_MODEL
