from unittest import mock

import pytest
import yaml
from click import ClickException

from datahub.cli.quickstart_versioning import (
    QuickstartExecutionPlan,
    QuickstartVersionMappingConfig,
)

example_version_mapper = QuickstartVersionMappingConfig.model_validate(
    {
        "quickstart_version_map": {
            "default": {
                "composefile_git_ref": "master",
                "docker_tag": "head",
                "mysql_tag": "8.2",
            },
            "v0.9.6": {
                "composefile_git_ref": "v0.9.6.1",
                "docker_tag": "v0.9.6.1",
                "mysql_tag": "5.7",
            },
            "v2.0.0": {
                "composefile_git_ref": "v2.0.1",
                "docker_tag": "v2.0.0",
                "mysql_tag": "8.2",
            },
            "v1.2.0": {
                "composefile_git_ref": "v1.2.0",
                "docker_tag": "v1.2.0",
                "mysql_tag": "8.2",
            },
            "stable": {
                "composefile_git_ref": "v1.2.1",
                "docker_tag": "v1.2.1",
                "mysql_tag": "8.2",
            },
        },
    }
)


def test_quickstart_version_config():
    execution_plan = example_version_mapper.get_quickstart_execution_plan("v1.2.0")
    expected = QuickstartExecutionPlan(
        docker_tag="v1.2.0",
        composefile_git_ref="v1.2.0",
        mysql_tag="8.2",
    )
    assert execution_plan == expected


def test_quickstart_version_config_default():
    execution_plan = example_version_mapper.get_quickstart_execution_plan("v2.0.0")
    expected = QuickstartExecutionPlan(
        docker_tag="v2.0.0",
        composefile_git_ref="v2.0.1",
        mysql_tag="8.2",
    )
    assert execution_plan == expected


def test_quickstart_version_config_stable():
    execution_plan = example_version_mapper.get_quickstart_execution_plan("stable")
    expected = QuickstartExecutionPlan(
        docker_tag="v1.2.1", composefile_git_ref="v1.2.1", mysql_tag="8.2"
    )
    assert execution_plan == expected


def test_quickstart_rejects_version_below_minimum_when_unmapped():
    with pytest.raises(ClickException, match="Minimum supported version not met"):
        example_version_mapper.get_quickstart_execution_plan("v0.13.0")


def test_quickstart_no_version_does_not_prompt():
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        example_version_mapper.get_quickstart_execution_plan(None)
        example_version_mapper.get_quickstart_execution_plan("default")
    mock_confirm.assert_not_called()


def test_quickstart_forced_stable():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                **example_version_mapper.quickstart_version_map,
                "default": {
                    "composefile_git_ref": "v1.2.0",
                    "docker_tag": "head",
                    "mysql_tag": "8.2",
                },
            }
        }
    )
    execution_plan = version_mapper.get_quickstart_execution_plan(None)
    expected = QuickstartExecutionPlan(
        docker_tag="quickstart",
        composefile_git_ref="v1.2.0",
        mysql_tag="8.2",
    )
    assert execution_plan == expected


def test_quickstart_head_maps_to_quickstart_docker_tag():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "head": {
                    "composefile_git_ref": "master",
                    "docker_tag": "quickstart",
                    "mysql_tag": "8.2",
                },
            },
        }
    )
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        execution_plan = version_mapper.get_quickstart_execution_plan("head")
    mock_confirm.assert_not_called()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="quickstart",
        composefile_git_ref="master",
        mysql_tag="8.2",
    )


def test_quickstart_head_missing_from_map_prompts_master_quickstart():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "default": {
                    "composefile_git_ref": "v1.5.0.6",
                    "docker_tag": "v1.5.0.6",
                    "mysql_tag": "8.2",
                },
            },
        }
    )
    with (
        mock.patch(
            "datahub.cli.quickstart_versioning.sys.stdin.isatty", return_value=True
        ),
        mock.patch(
            "datahub.cli.quickstart_versioning.click.confirm", return_value=True
        ) as mock_confirm,
    ):
        execution_plan = version_mapper.get_quickstart_execution_plan("head")
    mock_confirm.assert_called_once()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="quickstart",
        composefile_git_ref="master",
        mysql_tag="8.2",
    )


def test_quickstart_head_missing_from_map_rejected_on_no():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "default": {
                    "composefile_git_ref": "v1.5.0.6",
                    "docker_tag": "v1.5.0.6",
                    "mysql_tag": "8.2",
                },
            },
        }
    )
    with (
        mock.patch(
            "datahub.cli.quickstart_versioning.sys.stdin.isatty", return_value=True
        ),
        mock.patch(
            "datahub.cli.quickstart_versioning.click.confirm", return_value=False
        ),
        pytest.raises(ClickException, match="Aborted"),
    ):
        version_mapper.get_quickstart_execution_plan("head")


def test_quickstart_sha_tag_passthrough():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "default": example_version_mapper.quickstart_version_map["default"]
            }
        }
    )
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        execution_plan = version_mapper.get_quickstart_execution_plan("sha-abc1234")
    mock_confirm.assert_not_called()
    assert execution_plan.docker_tag == "sha-abc1234"
    assert execution_plan.composefile_git_ref == "sha-abc1234"


def test_quickstart_semver_not_in_map_does_not_prompt():
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        execution_plan = example_version_mapper.get_quickstart_execution_plan("v9.9.9")
    mock_confirm.assert_not_called()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="v9.9.9",
        composefile_git_ref="v9.9.9",
        mysql_tag="8.2",
    )


@pytest.mark.parametrize("tag", ["v1.5.0.6", "v1.3.0.1"])
def test_quickstart_four_part_tag_uses_short_compose(tag: str) -> None:
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        execution_plan = example_version_mapper.get_quickstart_execution_plan(tag)
    mock_confirm.assert_not_called()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag=tag,
        composefile_git_ref=".".join(tag.split(".")[:3]),
        mysql_tag="8.2",
    )


def test_quickstart_four_part_tag_keeps_hotfix_docker_tag_not_shorter_mapping():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "default": example_version_mapper.quickstart_version_map["default"],
                "v1.5.0": {
                    "composefile_git_ref": "v1.5.0",
                    "docker_tag": "v1.5.0",
                    "mysql_tag": "8.2",
                },
            },
        }
    )
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        execution_plan = version_mapper.get_quickstart_execution_plan("v1.5.0.6")
    mock_confirm.assert_not_called()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="v1.5.0.6",
        composefile_git_ref="v1.5.0",
        mysql_tag="8.2",
    )


def test_quickstart_four_part_tag_uses_shorter_mapping_compose_and_mysql():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "default": example_version_mapper.quickstart_version_map["default"],
                "v1.4.0": {
                    "composefile_git_ref": "v1.4.0.3",
                    "docker_tag": "v1.4.0.3",
                    "mysql_tag": "8.0",
                },
            },
        }
    )
    execution_plan = version_mapper.get_quickstart_execution_plan("v1.4.0.1")
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="v1.4.0.1",
        composefile_git_ref="v1.4.0.3",
        mysql_tag="8.0",
    )


def test_quickstart_exact_four_part_mapping_key_wins():
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "default": example_version_mapper.quickstart_version_map["default"],
                "v1.3.0.1": {
                    "composefile_git_ref": "mapped-compose",
                    "docker_tag": "mapped-image",
                    "mysql_tag": "8.2",
                },
            },
        }
    )
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        execution_plan = version_mapper.get_quickstart_execution_plan("v1.3.0.1")
    mock_confirm.assert_not_called()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="mapped-image",
        composefile_git_ref="mapped-compose",
        mysql_tag="8.2",
    )


def test_quickstart_four_part_tag_below_minimum_is_rejected():
    with pytest.raises(ClickException, match="Minimum supported version not met"):
        example_version_mapper.get_quickstart_execution_plan("v1.0.0.1")


def test_quickstart_four_part_tag_pre_v1_2_uses_compose_commit_hash():
    execution_plan = example_version_mapper.get_quickstart_execution_plan("v1.1.0.2")
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="v1.1.0.2",
        composefile_git_ref="21726bc3341490f4182b904626c793091ac95edd",
        mysql_tag="8.2",
    )


def test_quickstart_unrecognized_version_prompts_default_on_yes():
    with (
        mock.patch(
            "datahub.cli.quickstart_versioning.sys.stdin.isatty", return_value=True
        ),
        mock.patch(
            "datahub.cli.quickstart_versioning.click.confirm", return_value=True
        ) as mock_confirm,
    ):
        execution_plan = example_version_mapper.get_quickstart_execution_plan(
            "NOT A VERSION"
        )
    mock_confirm.assert_called_once()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="quickstart",
        composefile_git_ref="master",
        mysql_tag="8.2",
    )


def test_quickstart_unrecognized_version_rejected_on_no():
    with (
        mock.patch(
            "datahub.cli.quickstart_versioning.sys.stdin.isatty", return_value=True
        ),
        mock.patch(
            "datahub.cli.quickstart_versioning.click.confirm", return_value=False
        ),
        pytest.raises(ClickException, match="Aborted"),
    ):
        example_version_mapper.get_quickstart_execution_plan("NOT A VERSION")


def test_quickstart_unrecognized_version_accept_flag_skips_prompt():
    with mock.patch("datahub.cli.quickstart_versioning.click.confirm") as mock_confirm:
        execution_plan = example_version_mapper.get_quickstart_execution_plan(
            "NOT A VERSION",
            accept_version_default=True,
        )
    mock_confirm.assert_not_called()
    assert execution_plan == QuickstartExecutionPlan(
        docker_tag="quickstart",
        composefile_git_ref="master",
        mysql_tag="8.2",
    )


def test_quickstart_unrecognized_version_non_interactive_aborts():
    with (
        mock.patch(
            "datahub.cli.quickstart_versioning.sys.stdin.isatty", return_value=False
        ),
        pytest.raises(ClickException, match="non-interactive"),
    ):
        example_version_mapper.get_quickstart_execution_plan("NOT A VERSION")


def test_quickstart_get_older_version():
    with pytest.raises(ClickException, match="Minimum supported version not met"):
        example_version_mapper.get_quickstart_execution_plan("v0.9.6")


def test_quickstart_version_older_than_v1_2_0_uses_commit_hash():
    """
    Test that versions older than v1.2.0 get their composefile_git_ref set to the specific commit hash
    that contains the profiles based resolved compose file.
    """
    version_mapper = QuickstartVersionMappingConfig.model_validate(
        {
            "quickstart_version_map": {
                "v1.1.0": {
                    "composefile_git_ref": "v1.1.0",
                    "docker_tag": "v1.1.0",
                    "mysql_tag": "8.2",
                },
            },
        }
    )

    execution_plan = version_mapper.get_quickstart_execution_plan("v1.1.0")
    expected = QuickstartExecutionPlan(
        docker_tag="v1.1.0",
        composefile_git_ref="21726bc3341490f4182b904626c793091ac95edd",
        mysql_tag="8.2",
    )
    assert execution_plan == expected


@pytest.mark.parametrize(
    "latest_release, expected_ref",
    [
        ("v1.10.0", "master"),
        ("v1.11.0", "v1.11.0"),
    ],
    ids=["mapped-release-reuses-entry", "unmapped-release-uses-tag"],
)
def test_fetch_quickstart_config_stable_follows_latest_release(
    latest_release: str, expected_ref: str
) -> None:
    remote_mapping = yaml.safe_dump(
        {
            "quickstart_version_map": {
                "default": {
                    "composefile_git_ref": "master",
                    "docker_tag": "v1.10.0",
                    "mysql_tag": "8.2",
                },
                "v1.10.0": {
                    "composefile_git_ref": "master",
                    "docker_tag": "v1.10.0",
                    "mysql_tag": "8.2",
                },
            }
        }
    )
    with (
        mock.patch(
            "datahub.cli.quickstart_versioning.requests.get",
            return_value=mock.Mock(text=remote_mapping),
        ),
        mock.patch(
            "datahub.cli.quickstart_versioning.LOCAL_QUICKSTART_MAPPING_FILE",
            None,
        ),
        mock.patch.object(
            QuickstartVersionMappingConfig,
            "_fetch_latest_version",
            return_value=latest_release,
        ),
        mock.patch("datahub.cli.quickstart_versioning.save_quickstart_config"),
    ):
        config = QuickstartVersionMappingConfig.fetch_quickstart_config()

    stable = config.quickstart_version_map["stable"]
    assert stable.composefile_git_ref == expected_ref
    assert stable.docker_tag == latest_release


def test_fetch_quickstart_config_offline_fallback_matches_default() -> None:
    with (
        mock.patch(
            "datahub.cli.quickstart_versioning.requests.get",
            side_effect=OSError("offline"),
        ),
        mock.patch(
            "datahub.cli.quickstart_versioning.LOCAL_QUICKSTART_MAPPING_FILE",
            None,
        ),
        mock.patch(
            "datahub.cli.quickstart_versioning.DEFAULT_LOCAL_CONFIG_PATH",
            "/no/such/quickstart-mapping.yaml",
        ),
    ):
        config = QuickstartVersionMappingConfig.fetch_quickstart_config()

    plan = config.quickstart_version_map["default"]
    assert plan.composefile_git_ref == "master"
    assert plan.docker_tag == "v1.10.0"
