"""Tests for ingest_cli module."""

import gc
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner

from datahub.cli.ingest_cli import _raise_gc_threshold, _setup_recording, ingest
from datahub.configuration.common import GraphQLQueryError, OperationalError
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.recording.recorder import IngestionRecorder


class TestSetupRecording:
    """Tests for _setup_recording function."""

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_basic_setup_with_cli_password(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test basic setup with CLI password."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "postgres"},
            "sink": {"type": "datahub-rest"},
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="cli_password",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert isinstance(recorder, IngestionRecorder)
        assert recorder.run_id is not None
        assert recorder.password == "cli_password"
        assert recorder.source_type == "postgres"
        assert recorder.sink_type == "datahub-rest"
        assert recorder.s3_upload is False
        assert recorder.redact_secrets is True
        mock_check_deps.assert_called_once()

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_env_var_password_fallback(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that env var password is used when CLI password not provided."""
        mock_get_password.return_value = "env_password"

        pipeline_config = {
            "source": {"type": "snowflake"},
            "sink": {"type": "file"},
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password=None,
            record_output_path=None,
            no_s3_upload=False,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.password == "env_password"
        mock_get_password.assert_called_once()

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_recipe_password_when_no_cli_or_env(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that recipe password is used when CLI and env not provided."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "bigquery"},
            "sink": {"type": "datahub-rest"},
            "recording": {
                "password": "recipe_password",
            },
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password=None,
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.password == "recipe_password"

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_cli_password_takes_precedence_over_recipe(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that CLI password takes precedence over recipe password."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "mysql"},
            "recording": {"password": "recipe_password"},
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="cli_password",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.password == "cli_password"

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_cli_output_path_override(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that CLI --record-output-path overrides recipe."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "mysql"},
            "recording": {"output_path": "/recipe/path.zip"},
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="test",
            record_output_path="/cli/path.zip",
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.output_path == "/cli/path.zip"

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_no_s3_upload_flag(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that --no-s3-upload flag disables S3 upload."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "redshift"},
            "recording": {"s3_upload": True},
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="test",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.s3_upload is False

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_no_secret_redaction_flag(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that --no-secret-redaction flag disables redaction."""
        mock_get_password.return_value = None

        pipeline_config = {"source": {"type": "mssql"}}
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="test",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=True,
            raw_config=raw_config,
        )

        assert recorder.redact_secrets is False

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_run_id_from_config(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that run_id from config is used."""
        mock_get_password.return_value = None

        pipeline_config = {
            "run_id": "custom-run-id",
            "source": {"type": "sqlite"},
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="test",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.run_id == "custom-run-id"

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    @patch("datahub.ingestion.run.pipeline_config._generate_run_id")
    def test_run_id_generation(
        self,
        mock_generate_run_id: MagicMock,
        mock_get_password: MagicMock,
        mock_check_deps: MagicMock,
    ) -> None:
        """Test that run_id is generated when not in config."""
        mock_get_password.return_value = None
        mock_generate_run_id.return_value = "generated-run-id"

        pipeline_config = {"source": {"type": "hive"}}
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="test",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.run_id == "generated-run-id"
        mock_generate_run_id.assert_called_once_with("hive")

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    @patch("datahub.ingestion.run.pipeline_config._generate_run_id")
    def test_run_id_generation_with_unknown_source(
        self,
        mock_generate_run_id: MagicMock,
        mock_get_password: MagicMock,
        mock_check_deps: MagicMock,
    ) -> None:
        """Test that run_id generation uses 'unknown' when source type not specified."""
        mock_get_password.return_value = None
        mock_generate_run_id.return_value = "generated-run-id"

        pipeline_config: Dict[str, Any] = {}
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="test",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.run_id == "generated-run-id"
        mock_generate_run_id.assert_called_once_with("unknown")

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_missing_password_error(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that missing password causes sys.exit."""
        mock_get_password.return_value = None

        pipeline_config = {"source": {"type": "postgres"}}
        raw_config = pipeline_config.copy()

        with pytest.raises(SystemExit):
            _setup_recording(
                pipeline_config=pipeline_config,
                record_password=None,
                record_output_path=None,
                no_s3_upload=True,
                no_secret_redaction=False,
                raw_config=raw_config,
            )

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_invalid_config_validation_error(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that invalid config causes sys.exit."""
        mock_get_password.return_value = None

        # Invalid: s3_upload=True but no output_path
        pipeline_config = {
            "source": {"type": "postgres"},
            "recording": {
                "password": "test",
                "s3_upload": True,
                # Missing output_path
            },
        }
        raw_config = pipeline_config.copy()

        with pytest.raises(SystemExit):
            _setup_recording(
                pipeline_config=pipeline_config,
                record_password=None,
                record_output_path=None,
                no_s3_upload=False,
                no_secret_redaction=False,
                raw_config=raw_config,
            )

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_default_sink_type(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that default sink type is 'datahub-rest' when not specified."""
        mock_get_password.return_value = None

        pipeline_config = {"source": {"type": "postgres"}}
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password="test",
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.sink_type == "datahub-rest"

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_enabled_always_set_to_true(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that enabled is always set to True regardless of recipe."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "postgres"},
            "recording": {"enabled": False, "password": "test"},
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password=None,
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        # The function should still work (enabled is set internally)
        assert isinstance(recorder, IngestionRecorder)

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_s3_upload_with_output_path(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that S3 upload works when output_path is provided."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "postgres"},
            "recording": {
                "password": "test",
                "s3_upload": True,
                "output_path": "s3://bucket/recording.zip",
            },
        }
        raw_config = pipeline_config.copy()

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password=None,
            record_output_path=None,
            no_s3_upload=False,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.s3_upload is True
        assert recorder.output_path == "s3://bucket/recording.zip"

    @patch("datahub.ingestion.recording.config.check_recording_dependencies")
    @patch("datahub.ingestion.recording.config.get_recording_password_from_env")
    def test_recipe_config_preserved_in_raw_config(
        self, mock_get_password: MagicMock, mock_check_deps: MagicMock
    ) -> None:
        """Test that raw_config is passed through to IngestionRecorder."""
        mock_get_password.return_value = None

        pipeline_config = {
            "source": {"type": "postgres"},
            "recording": {"password": "test"},
        }
        raw_config = {"source": {"type": "postgres"}, "custom": "value"}

        recorder = _setup_recording(
            pipeline_config=pipeline_config,
            record_password=None,
            record_output_path=None,
            no_s3_upload=True,
            no_secret_redaction=False,
            raw_config=raw_config,
        )

        assert recorder.recipe == raw_config
        assert recorder.recipe.get("custom") == "value"


@pytest.fixture
def deploy_graph() -> Iterator[MagicMock]:
    graph = MagicMock(spec=DataHubGraph)
    with (
        patch("datahub.upgrade.upgrade.check_upgrade_post"),
        patch("datahub.cli.ingest_cli.deploy_source_vars", return_value={}),
        patch("datahub.cli.ingest_cli.get_default_graph", return_value=graph),
    ):
        yield graph


def test_deploy_prints_the_graphql_error_message(
    deploy_graph: MagicMock, graphql_error_with_quote: GraphQLQueryError
) -> None:
    deploy_graph.execute_graphql.side_effect = graphql_error_with_quote

    result = CliRunner().invoke(ingest, ["deploy", "-c", "recipe.yml"])

    assert result.exit_code == 1
    assert result.stderr == "Field 'nope' in type 'Mutation' is undefined\n"


def test_deploy_prints_the_whole_error_on_an_http_error(
    deploy_graph: MagicMock, http_error: OperationalError
) -> None:
    deploy_graph.execute_graphql.side_effect = http_error

    result = CliRunner().invoke(ingest, ["deploy", "-c", "recipe.yml"])

    assert result.exit_code == 1
    assert result.stderr == (
        "Could not create ingestion source:\n"
        "('Unable to get metadata from DataHub', {'status': 503})\n"
    )


class TestGcThreshold:
    @pytest.fixture(autouse=True)
    def _restore_gc_threshold(self) -> Iterator[None]:
        original = gc.get_threshold()
        yield
        gc.set_threshold(*original)

    @pytest.mark.parametrize(
        ("env", "gen0", "expected_gen0"),
        [
            pytest.param(None, 700, 50_000, id="default"),
            pytest.param("9000", 700, 9_000, id="configured"),
            pytest.param("0", 700, 700, id="opted_out"),
            pytest.param(None, 80_000, 80_000, id="never_lowered"),
            pytest.param(None, 0, 0, id="collection_already_off"),
        ],
    )
    def test_threshold(
        self,
        monkeypatch: pytest.MonkeyPatch,
        env: Optional[str],
        gen0: int,
        expected_gen0: int,
    ) -> None:
        monkeypatch.delenv("DATAHUB_INGESTION_GC_THRESHOLD", raising=False)
        if env is not None:
            monkeypatch.setenv("DATAHUB_INGESTION_GC_THRESHOLD", env)
        gc.set_threshold(gen0, 11, 12)

        _raise_gc_threshold()

        assert gc.get_threshold() == (expected_gen0, 11, 12)

    @pytest.mark.parametrize("value", ["-1", str(2**31)])
    def test_out_of_range_value_names_the_variable(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv("DATAHUB_INGESTION_GC_THRESHOLD", value)

        with pytest.raises(ValueError, match="DATAHUB_INGESTION_GC_THRESHOLD"):
            _raise_gc_threshold()

    def test_ingest_run_raises_it_before_creating_the_pipeline(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        monkeypatch.delenv("DATAHUB_INGESTION_GC_THRESHOLD", raising=False)
        gc.set_threshold(700, 10, 10)
        recipe = tmp_path / "recipe.yml"
        recipe.write_text(
            "source: {type: demo-data, config: {}}\nsink: {type: console}\n"
        )
        seen: List[Tuple[int, int, int]] = []

        def _create(*_args: object, **_kwargs: object) -> MagicMock:
            seen.append(gc.get_threshold())
            pipeline = MagicMock()
            pipeline.pretty_print_summary.return_value = 0
            return pipeline

        with patch("datahub.cli.ingest_cli.Pipeline.create", side_effect=_create):
            result = CliRunner().invoke(
                ingest, ["run", "-c", str(recipe), "--no-spinner"]
            )

        assert result.exit_code == 0, result.output
        assert seen == [(50_000, 10, 10)]
