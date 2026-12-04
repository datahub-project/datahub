import pathlib
from copy import deepcopy
from typing import Optional
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from datahub.configuration.git import GitInfo
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.looker.looker_config import LookerConnectionDefinition
from datahub.ingestion.source.looker.lookml_config import LookMLSourceConfig
from datahub.ingestion.source.looker.lookml_source import LookMLSource

# ---- GitInfo validator tests ----


def test_git_info_validator_handles_non_dict_input() -> None:
    """GitInfo validator safely handles non-dict inputs without AttributeError."""
    # When GitInfo receives a string during union deserialization, it returns
    # it unchanged rather than trying to access dict keys (AttributeError).
    # Tests the early return in deploy_key_filled_from_deploy_key_file.
    # This is exercised indirectly through the union validation tests below.
    with pytest.raises(ValidationError):
        GitInfo.model_validate("not_a_dict")


def test_git_info_validator_handles_dict_with_deploy_key_file(
    tmp_path: pathlib.Path,
) -> None:
    """GitInfo validator properly processes dict inputs with deploy_key_file."""
    # Create a temporary deploy key file
    key_file = tmp_path / "deploy_key"
    test_key = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABgQC..."
    key_file.write_text(test_key)

    git_info = GitInfo.model_validate(
        {
            "repo": "https://github.com/org/repo",
            "branch": "main",
            "deploy_key_file": str(key_file),
        }
    )

    assert git_info.repo == "https://github.com/org/repo"
    assert git_info.branch == "main"
    assert git_info.deploy_key is not None
    assert git_info.deploy_key.get_secret_value() == test_key


@pytest.fixture
def minimal_lookml_config(tmp_path: pathlib.Path) -> dict:
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    return {
        "base_folder": str(base_dir),
        "connection_to_platform_map": {"my_connection": "postgres"},
        "project_name": "test_project",
    }


def test_project_dependencies_local_path_deserializes_to_directory_path(
    tmp_path: pathlib.Path, minimal_lookml_config: dict
) -> None:
    """String path to existing directory deserializes as DirectoryPath."""
    dep_dir = tmp_path / "dep"
    dep_dir.mkdir()
    minimal_lookml_config["project_dependencies"] = {"dep_name": str(dep_dir)}

    config = LookMLSourceConfig.model_validate(minimal_lookml_config)

    dep_ref = config.project_dependencies["dep_name"]
    assert isinstance(dep_ref, pathlib.Path)
    assert dep_ref.resolve() == dep_dir.resolve()
    assert not isinstance(dep_ref, GitInfo)


def test_project_dependencies_git_info_deserializes_to_git_info(
    minimal_lookml_config: dict,
) -> None:
    """A dict with repo/branch is deserialized as GitInfo."""
    minimal_lookml_config["project_dependencies"] = {
        "dep_name": {
            "repo": "https://github.com/org/repo",
            "branch": "main",
        }
    }

    config = LookMLSourceConfig.model_validate(minimal_lookml_config)

    dep_ref = config.project_dependencies["dep_name"]
    assert isinstance(dep_ref, GitInfo)
    assert dep_ref.repo == "https://github.com/org/repo"
    assert dep_ref.branch == "main"


def test_project_dependencies_nonexistent_path_raises_validation_error(
    tmp_path: pathlib.Path, minimal_lookml_config: dict
) -> None:
    """A string path that does not exist raises ValidationError, not AttributeError."""
    nonexistent = tmp_path / "nonexistent"
    assert not nonexistent.exists()
    minimal_lookml_config["project_dependencies"] = {"dep_name": str(nonexistent)}

    with pytest.raises(ValidationError):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


# ---- connection_to_platform_map (convert_string_to_connection_def) ----


def test_connection_to_platform_map_legacy_string_with_dot_upconverted(
    minimal_lookml_config: dict,
) -> None:
    """Legacy 'platform.default_db' upconverts to LookerConnectionDefinition."""
    minimal_lookml_config["connection_to_platform_map"] = {
        "my_conn": "snowflake.mydb",
    }
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    assert config.connection_to_platform_map is not None
    conn = config.connection_to_platform_map["my_conn"]
    assert isinstance(conn, LookerConnectionDefinition)
    assert conn.platform == "snowflake"
    assert conn.default_db == "mydb"
    assert conn.default_schema == ""


def test_connection_to_platform_map_legacy_string_without_dot_upconverted(
    minimal_lookml_config: dict,
) -> None:
    """Legacy string without dot upconverts with empty default_db."""
    minimal_lookml_config["connection_to_platform_map"] = {
        "my_conn": "postgres",
    }
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    assert config.connection_to_platform_map is not None
    conn = config.connection_to_platform_map["my_conn"]
    assert isinstance(conn, LookerConnectionDefinition)
    assert conn.platform == "postgres"
    assert conn.default_db == ""


def test_connection_to_platform_map_full_dict_preserved(
    minimal_lookml_config: dict,
) -> None:
    """Full LookerConnectionDefinition dict preserves all fields."""
    minimal_lookml_config["connection_to_platform_map"] = {
        "my_conn": {
            "platform": "bigquery",
            "default_db": "analytics",
            "default_schema": "public",
        },
    }
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    assert config.connection_to_platform_map is not None
    conn = config.connection_to_platform_map["my_conn"]
    assert conn.platform == "bigquery"
    assert conn.default_db == "analytics"
    assert conn.default_schema == "public"


# ---- model validators: require connection_map or api ----


def test_missing_connection_map_and_api_raises(tmp_path: pathlib.Path) -> None:
    """Validation fails when neither connection_to_platform_map nor api is provided."""
    base_dir = tmp_path / "base"
    base_dir.mkdir()
    config = {
        "base_folder": str(base_dir),
        "project_name": "p",
        # no connection_to_platform_map, no api
    }
    with pytest.raises(ValidationError, match="connection_to_platform_map|api"):
        LookMLSourceConfig.model_validate(config)


# ---- model validators: require project_name or api ----


def test_missing_project_name_and_api_raises(
    tmp_path: pathlib.Path, minimal_lookml_config: dict
) -> None:
    """Validation fails when neither project_name nor api is provided."""
    conf = deepcopy(minimal_lookml_config)
    conf.pop("project_name", None)
    conf["project_name"] = None
    # ensure no api
    conf.pop("api", None)
    with pytest.raises(ValidationError, match="project_name|api"):
        LookMLSourceConfig.model_validate(conf)


# ---- model validators: use_api_for_view_lineage requires api ----


def test_use_api_for_view_lineage_without_api_raises(
    minimal_lookml_config: dict,
) -> None:
    """Validation fails when use_api_for_view_lineage needs api."""
    minimal_lookml_config["use_api_for_view_lineage"] = True
    minimal_lookml_config.pop("api", None)
    with pytest.raises(ValidationError, match="api|view lineage"):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


# ---- model validators: require base_folder or git_info ----


def test_missing_base_folder_and_git_info_raises(minimal_lookml_config: dict) -> None:
    """Validation fails when neither base_folder nor git_info is provided."""
    conf = deepcopy(minimal_lookml_config)
    conf["base_folder"] = None
    conf.pop("git_info", None)
    with pytest.raises(ValidationError, match="base_folder|git_info"):
        LookMLSourceConfig.model_validate(conf)


# ---- field validator: max_workers_for_parallel_processing ----


def test_max_workers_below_one_raises(minimal_lookml_config: dict) -> None:
    """max_workers_for_parallel_processing must be at least 1."""
    minimal_lookml_config["max_workers_for_parallel_processing"] = 0
    with pytest.raises(ValidationError, match="at least 1"):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


def test_max_workers_above_100_capped_to_100(
    minimal_lookml_config: dict,
) -> None:
    """max_workers_for_parallel_processing above 100 is capped to 100."""
    minimal_lookml_config["max_workers_for_parallel_processing"] = 150
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    assert config.max_workers_for_parallel_processing == 100


# ---- looker_environment literal ----


def test_looker_environment_dev_accepted(minimal_lookml_config: dict) -> None:
    """looker_environment accepts 'dev'."""
    minimal_lookml_config["looker_environment"] = "dev"
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    assert config.looker_environment == "dev"


def test_looker_environment_invalid_raises(minimal_lookml_config: dict) -> None:
    """looker_environment only accepts 'prod' or 'dev'."""
    minimal_lookml_config["looker_environment"] = "staging"
    with pytest.raises(ValidationError):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


# ---- project_dependencies: mixed local path and GitInfo ----


def test_project_dependencies_mixed_local_path_and_git_info(
    tmp_path: pathlib.Path, minimal_lookml_config: dict
) -> None:
    """Config can have both DirectoryPath and GitInfo dependencies."""
    dep_dir = tmp_path / "local_dep"
    dep_dir.mkdir()
    minimal_lookml_config["project_dependencies"] = {
        "local_project": str(dep_dir),
        "remote_project": {
            "repo": "https://github.com/org/other",
            "branch": "main",
        },
    }
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    assert isinstance(config.project_dependencies["local_project"], pathlib.Path)
    assert config.project_dependencies["local_project"].resolve() == dep_dir.resolve()
    assert isinstance(config.project_dependencies["remote_project"], GitInfo)
    assert (
        config.project_dependencies["remote_project"].repo
        == "https://github.com/org/other"
    )


def test_remote_dependency_domain_pattern_defaults_to_allow_all(
    minimal_lookml_config: dict,
) -> None:
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    # Default is allow_all(): everything not in the hard denylist is permitted.
    assert config.remote_dependency_domain_pattern.allowed("github.com")
    assert config.remote_dependency_domain_pattern.allowed("anything.example.com")

    minimal_lookml_config["remote_dependency_domain_pattern"] = {
        "allow": ["^github\\.com$", ".*\\.github\\.com$"],
        "deny": ["^evil\\.example$"],
    }
    config = LookMLSourceConfig.model_validate(minimal_lookml_config)
    assert config.remote_dependency_domain_pattern.allowed("github.com")
    assert config.remote_dependency_domain_pattern.allowed("gist.github.com")
    assert not config.remote_dependency_domain_pattern.allowed("evil.example")
    assert not config.remote_dependency_domain_pattern.allowed("gitlab.com")


def test_unanchored_allow_pattern_rejected(minimal_lookml_config: dict) -> None:
    # An unanchored allow entry (no trailing "$") prefix-matches sub-hosts like
    # github.com.evil.example, defeating the allowlist, so it is rejected.
    minimal_lookml_config["remote_dependency_domain_pattern"] = {
        "allow": ["github.com"]
    }
    with pytest.raises(ValidationError):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


def test_alternation_allow_pattern_rejected(minimal_lookml_config: dict) -> None:
    # "|" hides an unanchored branch behind a trailing "$": the entry below ends
    # in "$" (passing the anchor check) but its first branch matches
    # github.com.evil.example. Alternation is rejected outright.
    minimal_lookml_config["remote_dependency_domain_pattern"] = {
        "allow": ["^github\\.com\\.evil|^github\\.com$"]
    }
    with pytest.raises(ValidationError):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


def test_malformed_regex_allow_pattern_rejected_at_load(
    minimal_lookml_config: dict,
) -> None:
    # A pattern can clear the anchor and alternation checks yet still be an
    # invalid regex (here an unterminated character class). AllowDenyPattern
    # compiles lazily, so without a load-time check this crashes mid-ingestion
    # inside check_remote_dependency_url, where there is no handler.
    minimal_lookml_config["remote_dependency_domain_pattern"] = {
        "allow": ["^github\\.com[$"]
    }
    with pytest.raises(ValidationError):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


def test_malformed_regex_deny_pattern_rejected_at_load(
    minimal_lookml_config: dict,
) -> None:
    # deny is compiled too: AllowDenyPattern.denied() runs first, so a malformed
    # deny is the more likely crash. It must fail at load, not mid-ingestion.
    minimal_lookml_config["remote_dependency_domain_pattern"] = {
        "allow": ["^github\\.com$"],
        "deny": ["^evil\\.com[$"],
    }
    with pytest.raises(ValidationError):
        LookMLSourceConfig.model_validate(minimal_lookml_config)


# ---- LookMLSource.get_workunits_internal: git clone failure ----


def test_git_clone_failure_reports_failure_not_pipeline_crash() -> None:
    """A GitCommandError during the main repo clone is caught and reported as a
    pipeline failure, not an uncaught exception that crashes the whole run."""
    config = MagicMock(spec=LookMLSourceConfig)
    config.base_folder = None
    config.git_info = MagicMock(spec=GitInfo)
    config.git_info.repo = "git@github.com:org/repo.git"
    config.git_info.clone.side_effect = Exception("ssh: not found")
    config.project_dependencies = {}
    config.stateful_ingestion = None
    config.api = None

    ctx = MagicMock(spec=PipelineContext)
    ctx.graph = None  # disables stateful ingestion
    source = LookMLSource(config, ctx)

    # Should not raise — the error is captured by reporter.failure()
    workunits = list(source.get_workunits_internal())

    assert workunits == []
    assert source.reporter.failures, "Expected a failure entry in the reporter"
    assert any("clone" in (f.title or "").lower() for f in source.reporter.failures)


def test_metric_tag_is_rejected_only_when_semantic_models_are_forced_off(
    minimal_lookml_config: dict,
) -> None:
    with pytest.raises(ValidationError):
        LookMLSourceConfig.model_validate(
            {
                **minimal_lookml_config,
                "emit_semantic_model_entities": False,
                "metric_tag": "kpi",
            }
        )

    # Unset can still resolve to on against the server.
    config = LookMLSourceConfig.model_validate(
        {**minimal_lookml_config, "metric_tag": "kpi"}
    )
    assert config.metric_tag == "kpi"


# ---- emit_semantic_model_entities: the shared semantic-model gate ----


def _source_with_graph(config: dict, graph: Optional[MagicMock]) -> LookMLSource:
    ctx = PipelineContext(run_id="test-run-id")
    ctx.graph = graph
    return LookMLSource(LookMLSourceConfig.model_validate(config), ctx)


def _cloud_graph() -> MagicMock:
    graph = MagicMock()
    graph.server_config.is_datahub_cloud = True
    graph.server_config.service_version = "2.5.0"
    graph.server_config.supports_feature.return_value = True
    graph.execute_graphql.return_value = {"appConfig": {"featureFlags": {}}}
    return graph


def test_unset_semantic_models_follow_a_capable_cloud_server(
    minimal_lookml_config: dict,
) -> None:
    source = _source_with_graph(minimal_lookml_config, _cloud_graph())

    assert source._emit_semantic_model_entities()
    assert source.reporter.semantic_model_emission_effective is True
    assert not source.reporter.warnings


def test_a_semantic_model_request_the_server_refuses_is_warned_about(
    minimal_lookml_config: dict,
) -> None:
    graph = _cloud_graph()
    graph.server_config.supports_feature.return_value = False
    source = _source_with_graph(
        {**minimal_lookml_config, "emit_semantic_model_entities": True}, graph
    )

    assert not source._emit_semantic_model_entities()
    assert [w.title for w in source.reporter.warnings] == [
        "emit_semantic_model_entities forced off"
    ]
