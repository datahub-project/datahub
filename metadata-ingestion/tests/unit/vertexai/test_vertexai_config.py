from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest
import yaml
from pydantic import ValidationError

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import StructuredLogEntry
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.common.gcp_project_filter import GcpProject
from datahub.ingestion.source.vertexai.vertexai import VertexAIConfig, VertexAISource
from datahub.ingestion.source.vertexai.vertexai_builder import VertexAIURIParser
from datahub.ingestion.source.vertexai.vertexai_constants import (
    INCREMENTAL_LINEAGE_IGNORED_TITLE,
    INCREMENTAL_READS_NO_CONNECTION_TITLE,
    WINDOW_SWITCH_IGNORED_TITLE,
)
from datahub.utilities.ratelimiter import RateLimiter


@patch("datahub.ingestion.source.vertexai.vertexai.resolve_gcp_projects")
def test_multi_project_initialization_with_explicit_ids(
    mock_resolve: MagicMock,
) -> None:
    mock_resolve.return_value = [
        GcpProject(id="project-1", name="Project 1"),
        GcpProject(id="project-2", name="Project 2"),
    ]

    config = VertexAIConfig.model_validate(
        {
            "region": "us-central1",
            "project_ids": ["project-1", "project-2"],
        }
    )
    source = VertexAISource(ctx=PipelineContext(run_id="test"), config=config)

    assert source._projects == ["project-1", "project-2"]
    mock_resolve.assert_called_once()


@patch("datahub.ingestion.source.vertexai.vertexai.ProjectsClient")
@patch("datahub.ingestion.source.vertexai.vertexai.resolve_gcp_projects")
def test_multi_project_initialization_with_labels(
    mock_resolve: MagicMock, mock_projects_client: MagicMock
) -> None:
    mock_resolve.return_value = [
        GcpProject(id="dev-project", name="Development"),
        GcpProject(id="prod-project", name="Production"),
    ]

    config = VertexAIConfig.model_validate(
        {
            "region": "us-central1",
            "project_labels": ["env:prod", "team:ml"],
        }
    )
    source = VertexAISource(ctx=PipelineContext(run_id="test"), config=config)

    assert source._projects == ["dev-project", "prod-project"]


def test_deprecated_project_id_migrates_to_project_ids() -> None:
    """project_id (singular) should be auto-migrated to project_ids list."""
    config = VertexAIConfig.model_validate(
        {"project_id": "my-gcp-project", "region": "us-central1"}
    )

    assert not hasattr(config, "project_id")
    assert config.project_ids == ["my-gcp-project"]


def test_conflicting_project_id_and_project_ids_raises() -> None:
    """Setting project_id and a different project_ids list should fail at config time."""
    with pytest.raises(ValueError, match="Conflicting config"):
        VertexAIConfig.model_validate(
            {
                "project_id": "fallback-project",
                "region": "us-central1",
                "project_ids": ["different-project"],
            }
        )


def test_project_id_already_in_project_ids_is_deduplicated() -> None:
    """project_id that matches an entry in project_ids should be silently ignored."""
    config = VertexAIConfig.model_validate(
        {
            "project_id": "my-gcp-project",
            "region": "us-central1",
            "project_ids": ["my-gcp-project", "other-project"],
        }
    )
    assert not hasattr(config, "project_id")
    assert config.project_ids == ["my-gcp-project", "other-project"]


def test_project_ids_format_validation() -> None:
    """Invalid project ID formats should be rejected."""
    with pytest.raises(ValueError, match="Invalid project_ids format"):
        VertexAIConfig.model_validate(
            {"project_ids": ["UPPERCASE-ID"], "region": "us-central1"}
        )


def test_project_labels_format_validation() -> None:
    """Labels must use key:value format with lowercase chars."""
    with pytest.raises(ValueError, match="Invalid project_labels format"):
        VertexAIConfig.model_validate(
            {"project_labels": ["env=prod"], "region": "us-central1"}
        )

    with pytest.raises(ValueError, match="Invalid project_labels format"):
        VertexAIConfig.model_validate(
            {"project_labels": ["Env:prod"], "region": "us-central1"}
        )


def test_project_labels_empty_string_rejected() -> None:
    with pytest.raises(ValueError, match="Invalid project_labels format"):
        VertexAIConfig.model_validate(
            {"project_labels": ["env:prod", ""], "region": "us-central1"}
        )


def test_project_id_pattern_invalid_regex_rejected() -> None:
    with pytest.raises(ValueError, match="Invalid regex in project_id_pattern"):
        VertexAIConfig.model_validate(
            {
                "project_ids": ["test-project-1"],
                "project_id_pattern": {"allow": ["[invalid"]},
                "region": "us-central1",
            }
        )


def test_project_id_pattern_filters_all_explicit_ids_raises() -> None:
    with pytest.raises(ValueError, match="filtered out"):
        VertexAIConfig.model_validate(
            {
                "project_ids": ["dev-project-1", "dev-project-2"],
                "project_id_pattern": {"allow": ["^prod-.*"]},
                "region": "us-central1",
            }
        )


def test_project_id_pattern_partial_filter_is_valid() -> None:
    """Filtering some (but not all) project_ids should be allowed."""
    config = VertexAIConfig.model_validate(
        {
            "project_ids": ["prod-project-1", "dev-project-1"],
            "project_id_pattern": {"deny": ["^dev-.*"]},
            "region": "us-central1",
        }
    )
    assert "prod-project-1" in config.project_ids
    assert "dev-project-1" in config.project_ids  # filter applied at runtime, not here


def test_ml_metadata_helper_disabled_by_config() -> None:
    config = VertexAIConfig.model_validate(
        {
            "project_id": "test-project",
            "region": "us-central1",
            "use_ml_metadata_for_lineage": False,
        }
    )
    source = VertexAISource(ctx=PipelineContext(run_id="test"), config=config)

    assert source._ml_metadata_helper is None


@patch(
    "datahub.ingestion.source.vertexai.vertexai_ml_metadata_helper.MetadataServiceClient"
)
def test_ml_metadata_helper_handles_init_errors(mock_client: MagicMock) -> None:
    mock_client.side_effect = Exception("Auth error")

    config = VertexAIConfig.model_validate(
        {
            "project_id": "test-project",
            "region": "us-central1",
            "use_ml_metadata_for_lineage": True,
        }
    )
    source = VertexAISource(ctx=PipelineContext(run_id="test"), config=config)

    assert source._ml_metadata_helper is None


def test_rate_limit_disabled_by_default() -> None:
    config = VertexAIConfig.model_validate(
        {"project_id": "test-project", "region": "us-central1"}
    )
    source = VertexAISource(ctx=PipelineContext(run_id="test"), config=config)

    assert not isinstance(source._caller.rate_limiter, RateLimiter)


@pytest.mark.parametrize(
    "incremental_lineage",
    [True, False, None],
    ids=["set_true", "set_false", "left_out"],
)
def test_incremental_lineage_set_in_recipe_gets_a_notice(
    incremental_lineage: Optional[bool],
) -> None:
    recipe: Dict[str, object] = {"project_id": "test-project", "region": "us-central1"}
    if incremental_lineage is not None:
        recipe["incremental_lineage"] = incremental_lineage
    config = VertexAIConfig.model_validate(recipe)
    source = VertexAISource(ctx=PipelineContext(run_id="test"), config=config)

    notices = [
        i for i in source.report.infos if i.title == INCREMENTAL_LINEAGE_IGNORED_TITLE
    ]
    assert len(notices) == (0 if incremental_lineage is None else 1)


BASE: Dict[str, Any] = {"project_id": "test-project", "region": "us-central1"}


def switch_notes(
    *, connected: bool = False, **settings: Any
) -> List[StructuredLogEntry]:
    config = VertexAIConfig.model_validate({**BASE, **settings})
    ctx = PipelineContext(run_id="test", pipeline_name="p")
    if connected:
        ctx.graph = MagicMock(spec=DataHubGraph)
    source = VertexAISource(ctx=ctx, config=config)
    titles = (WINDOW_SWITCH_IGNORED_TITLE, INCREMENTAL_READS_NO_CONNECTION_TITLE)
    return [i for i in source.report.infos if i.title in titles]


@pytest.mark.parametrize("connected", [False, True])
def test_switch_note_when_stateful_ingestion_disabled(connected: bool) -> None:
    notes = switch_notes(
        connected=connected,
        skip_unchanged_runs=True,
        stateful_ingestion={"enabled": False},
    )
    assert [n.title for n in notes] == [WINDOW_SWITCH_IGNORED_TITLE]


def test_no_switch_note_when_datahub_turns_stateful_ingestion_on() -> None:
    # A connection and a pipeline name are enough for that.
    notes = switch_notes(
        connected=True, skip_unchanged_runs=True, stateful_ingestion=None
    )
    assert notes == []


def test_no_note_for_the_lookback_alone_while_the_switch_is_off() -> None:
    assert switch_notes(initial_lookback_days=30) == []


def test_one_note_names_both_settings() -> None:
    notes = switch_notes(skip_unchanged_runs=True, initial_lookback_days=30)
    assert len(notes) == 1
    assert list(notes[0].context) == ["initial_lookback_days, skip_unchanged_runs"]


def test_switch_note_names_the_missing_connection_when_stateful_ingestion_on(
    tmp_path: Path,
) -> None:
    notes = switch_notes(
        skip_unchanged_runs=True,
        initial_lookback_days=30,
        stateful_ingestion={
            "enabled": True,
            "state_provider": {
                "type": "file",
                "config": {"filename": str(tmp_path / "state.json")},
            },
        },
    )
    assert [n.title for n in notes] == [INCREMENTAL_READS_NO_CONNECTION_TITLE]


def test_initial_lookback_days_bounds() -> None:
    for bad in (0, 91):
        with pytest.raises(ValidationError):
            VertexAIConfig.model_validate({**BASE, "initial_lookback_days": bad})


def test_region_validator_accepts_legacy_region() -> None:
    config = VertexAIConfig.model_validate(
        {"project_id": "test-project", "region": "us-central1"}
    )
    assert config.region == "us-central1"


def test_region_validator_accepts_regions_list() -> None:
    config = VertexAIConfig.model_validate(
        {"project_id": "test-project", "regions": ["us-central1", "europe-west1"]}
    )
    assert config.regions == ["us-central1", "europe-west1"]


def test_region_validator_accepts_discover_regions() -> None:
    config = VertexAIConfig.model_validate(
        {"project_id": "test-project", "discover_regions": True}
    )
    assert config.discover_regions is True


def test_region_validator_rejects_no_region_source() -> None:
    with pytest.raises(Exception, match="region"):
        VertexAIConfig.model_validate({"project_id": "test-project"})


def test_rate_limit_creates_shared_rate_limiter() -> None:
    config = VertexAIConfig.model_validate(
        {
            "project_id": "test-project",
            "region": "us-central1",
            "rate_limit": True,
            "requests_per_min": 120,
        }
    )
    source = VertexAISource(ctx=PipelineContext(run_id="test"), config=config)

    assert isinstance(source._caller.rate_limiter, RateLimiter)
    assert source._caller.rate_limiter.max_calls == 120
    # All extractors share the same instance so the budget is enforced globally.
    assert source.model_extractor._caller is source._caller
    assert source.training_extractor._caller is source._caller
    assert source.pipeline_extractor._caller is source._caller
    assert source.experiment_extractor._caller is source._caller


def test_platform_instance_map_refuses_a_malformed_env() -> None:
    with pytest.raises(ValueError, match="env must be one of"):
        VertexAIConfig.model_validate(
            {
                "region": "us-central1",
                "project_ids": ["project-1"],
                "platform_instance_map": {"gcs": {"env": "not-an-env"}},
            }
        )


def test_platform_instance_map_env_reaches_the_dataset_urn_in_any_case() -> None:
    def upstream_urn(env: str) -> str:
        config = VertexAIConfig.model_validate(
            {
                "region": "us-central1",
                "project_ids": ["project-1"],
                "platform_instance_map": {
                    "gcs": {"env": env, "platform_instance": "my-gcs"}
                },
            }
        )
        parser = VertexAIURIParser(
            env=config.env,
            platform="vertexai",
            platform_instance_map=config.platform_instance_map,
        )
        (urn,) = parser.dataset_urns_from_artifact_uri("gs://my-bucket/path/data")
        return urn

    # The map's env, not the recipe's (PROD), names the upstream environment.
    assert upstream_urn("dev") == upstream_urn("DEV")
    assert upstream_urn("dev").endswith(",DEV)")


def test_docs_recipe_validates() -> None:
    recipe_path = (
        Path(__file__).parents[3]
        / "docs"
        / "sources"
        / "vertexai"
        / "vertexai_recipe.yml"
    )
    recipe = yaml.safe_load(recipe_path.read_text())

    VertexAIConfig.model_validate(recipe["source"]["config"])
