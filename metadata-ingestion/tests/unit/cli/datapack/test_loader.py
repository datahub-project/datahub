"""Tests for the data pack loader."""

import base64
import hashlib
import json
import os
import pathlib
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import (
    BinaryIO,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    Union,
)
from unittest.mock import ANY, MagicMock, patch

import click
import pytest
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from datahub.cli.datapack.loader import (
    EMIT_MODE_ENV,
    IndexFileEntry,
    _attribute_certification_records,
    _build_datapack_sink_config,
    _build_fetch_session,
    _cache_key,
    _cached_path,
    _check_referential_integrity,
    _datapack_emit_mode,
    _DatapackSinkConfig,
    _fetch_url_to_path,
    _FilePreparation,
    _prepare_file,
    _resolve_reference_timestamp,
    _run_pipeline_for_file,
    _ServerProbe,
    _ServerRefCheck,
    _sha256_file,
    _strip_stale_system_metadata,
    actor_urn_from_client,
    actor_urn_from_token,
    check_trust,
    download_pack,
    get_load_record,
    ingest_datapack_file_entries,
    is_cached,
    load_pack_into_datahub,
    remove_load_record,
    save_load_record,
    unload_pack,
)
from datahub.cli.datapack.models import DataPackInfo, LoadStatus, TrustTier
from datahub.cli.datapack.property_renames import (
    PropertyRename,
    UrnRemapper,
    _field_matches,
)
from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs
from datahub.metadata.schema_classes import (
    StatusClass,
    StructuredPropertyDefinitionClass,
    StructuredPropertyKeyClass,
)


class TestFetchSession:
    def test_retries_transient_statuses_with_backoff(self) -> None:
        # Guards the fix for CDN rate-limiting: a transient 429 must be retried
        # instead of silently dropping a datapack file into a broken load.
        session = _build_fetch_session()
        adapter = session.get_adapter("https://raw.githubusercontent.com/x")
        assert isinstance(adapter, HTTPAdapter)
        retry = adapter.max_retries
        assert isinstance(retry, Retry)
        assert {429, 500, 502, 503, 504}.issubset(set(retry.status_forcelist or []))
        assert retry.total is not None and retry.total >= 1
        assert retry.backoff_factor > 0


class TestFetchUrlToPathHttp:
    @staticmethod
    def _mock_session(
        chunks: List[bytes],
        headers: Dict[str, str],
        error: Optional[Exception] = None,
    ) -> MagicMock:
        def iter_content(chunk_size: int) -> Iterator[bytes]:
            yield from chunks
            if error is not None:
                raise error

        response = MagicMock()
        response.headers = headers
        response.iter_content.side_effect = iter_content
        session = MagicMock()
        session.__enter__.return_value = session
        session.get.return_value = response
        return session

    @pytest.mark.parametrize(
        "headers",
        [
            pytest.param({"content-length": "6"}, id="with_content_length"),
            pytest.param({}, id="without_content_length"),
        ],
    )
    def test_replaces_existing_file(
        self, tmp_path: pathlib.Path, headers: Dict[str, str]
    ) -> None:
        dest = tmp_path / "cache" / "data.json"
        dest.parent.mkdir()
        dest.write_bytes(b"old")
        session = self._mock_session([b"abc", b"def"], headers)

        with patch(
            "datahub.cli.datapack.loader._build_fetch_session", return_value=session
        ):
            _fetch_url_to_path("https://example.com/data.json", dest)

        assert dest.read_bytes() == b"abcdef"
        assert list(dest.parent.iterdir()) == [dest]

    def test_failure_mid_stream_keeps_existing_file(
        self, tmp_path: pathlib.Path
    ) -> None:
        dest = tmp_path / "cache" / "data.json"
        dest.parent.mkdir()
        dest.write_bytes(b"old")
        session = self._mock_session(
            [b"ne"], {}, error=requests.ConnectionError("connection reset")
        )

        with (
            patch(
                "datahub.cli.datapack.loader._build_fetch_session",
                return_value=session,
            ),
            pytest.raises(requests.ConnectionError),
        ):
            _fetch_url_to_path("https://example.com/data.json", dest)

        assert dest.read_bytes() == b"old"
        assert list(dest.parent.iterdir()) == [dest]


class TestDatapackSinkConfig:
    def test_build_datapack_sink_config_openapi_async_batch(self) -> None:
        config = DatahubClientConfig(server="http://localhost:8080", token="tok")
        sink = _build_datapack_sink_config(config)
        assert sink == {
            "server": "http://localhost:8080",
            "token": "tok",
            "endpoint": "openapi",
            "mode": "async_batch",
        }

    def test_build_datapack_sink_config_no_token(self) -> None:
        config = DatahubClientConfig(server="http://localhost:8080")
        sink = _build_datapack_sink_config(config)
        assert "token" not in sink
        assert sink["endpoint"] == "openapi"
        assert sink["mode"] == "async_batch"

    def test_datapack_emit_mode_async_wait(self) -> None:
        prior = os.environ.get(EMIT_MODE_ENV)
        try:
            with _datapack_emit_mode(True) as mode:
                assert mode == "async_wait"
                assert os.environ[EMIT_MODE_ENV] == "async_wait"
            assert os.environ.get(EMIT_MODE_ENV) == prior
        finally:
            if prior is None:
                os.environ.pop(EMIT_MODE_ENV, None)
            else:
                os.environ[EMIT_MODE_ENV] = prior

    def test_datapack_emit_mode_async(self) -> None:
        with _datapack_emit_mode(False) as mode:
            assert mode == "async"
            assert os.environ[EMIT_MODE_ENV] == "async"

    def test_datapack_emit_mode_restores_prior_value(self) -> None:
        os.environ[EMIT_MODE_ENV] = "sync"
        try:
            with _datapack_emit_mode(True) as mode:
                assert mode == "async_wait"
                assert os.environ[EMIT_MODE_ENV] == "async_wait"
            assert os.environ[EMIT_MODE_ENV] == "sync"
        finally:
            os.environ.pop(EMIT_MODE_ENV, None)

    @patch("datahub.cli.datapack.loader.Pipeline")
    def test_run_pipeline_for_file_passes_wait_flag(
        self, mock_pipeline_cls: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_pipeline = MagicMock()
        mock_pipeline_cls.create.return_value = mock_pipeline

        sink_config: _DatapackSinkConfig = {
            "server": "http://localhost:8080",
            "endpoint": "openapi",
            "mode": "async_batch",
        }

        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(EMIT_MODE_ENV, None)
            _run_pipeline_for_file(
                data_file, "run-1", sink_config, wait_for_completion=True
            )
            assert os.environ.get(EMIT_MODE_ENV) is None

        mock_pipeline_cls.create.assert_called_once()
        mock_pipeline.run.assert_called_once()
        mock_pipeline.raise_from_status.assert_called_once()

    @patch("datahub.cli.datapack.loader.Pipeline")
    def test_run_pipeline_for_file_disables_cli_reporting(
        self, mock_pipeline_cls: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        # Internal per-file pipelines must not register themselves as standalone
        # "[CLI] file" ingestion sources in the UI. report_to=None disables the
        # DatahubIngestionRunSummaryProvider for these pipelines.
        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_pipeline_cls.create.return_value = MagicMock()

        sink_config: _DatapackSinkConfig = {
            "server": "http://localhost:8080",
            "endpoint": "openapi",
            "mode": "async_batch",
        }
        _run_pipeline_for_file(data_file, "run-1", sink_config)

        # report_to must be passed *explicitly* as None. Its default is "datahub",
        # so simply omitting it would leave CLI reporting enabled.
        _, kwargs = mock_pipeline_cls.create.call_args
        assert "report_to" in kwargs
        assert kwargs["report_to"] is None

    @patch("datahub.cli.datapack.loader.Pipeline")
    def test_run_pipeline_for_file_logs_emit_mode_when_waiting(
        self,
        mock_pipeline_cls: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_pipeline_cls.create.return_value = MagicMock()

        sink_config: _DatapackSinkConfig = {
            "server": "http://localhost:8080",
            "endpoint": "openapi",
            "mode": "async_batch",
        }
        _run_pipeline_for_file(
            data_file, "run-1", sink_config, wait_for_completion=True
        )
        assert "async_wait" in capsys.readouterr().out


class TestIngestDatapackFileEntries:
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_runs_pipeline_per_entry(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        first = tmp_path / "defs.json"
        second = tmp_path / "data.json"
        first.write_text("[]")
        second.write_text("[]")
        pack = DataPackInfo(
            name="test-pack",
            description="test",
            url="https://example.com/index.json",
            trust=TrustTier.VERIFIED,
        )
        entries = [
            IndexFileEntry(first, wait_for_completion=True),
            IndexFileEntry(second),
        ]
        client_config = DatahubClientConfig(server="http://localhost:8080", token="tok")

        ingest_datapack_file_entries(
            pack,
            entries,
            "run-abc",
            client_config=client_config,
            log_progress=False,
        )

        assert mock_run.call_count == 2
        mock_run.assert_any_call(
            first,
            "run-abc",
            {
                "server": "http://localhost:8080",
                "token": "tok",
                "endpoint": "openapi",
                "mode": "async_batch",
            },
            wait_for_completion=True,
            display_name="defs.json",
            confirm_written=ANY,
        )
        # References are checked once, across every file of the pack.
        mock_ref.assert_called_once_with(
            entries, client_config=client_config, specs=None, on_records_dropped=ANY
        )

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_time_shifts_with_as_of(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        record = _mcp("urn:li:tag:pii", "tagKey", {"name": "pii"})
        record["systemMetadata"] = {"lastObserved": 1700000000000}
        data_file = _write_json(tmp_path / "data.json", [record])
        sent = _capture_sent(mock_run)

        pack = DataPackInfo(
            name="test-pack",
            description="test",
            url="https://example.com/data.json",
            trust=TrustTier.VERIFIED,
            reference_timestamp=1700000000000,
        )
        as_of = datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc)

        ingest_datapack_file_entries(
            pack,
            [IndexFileEntry(data_file)],
            "run-abc",
            client_config=DatahubClientConfig(server="http://localhost:8080"),
            no_time_shift=False,
            as_of=as_of,
            log_progress=False,
        )

        assert sent[0][0]["systemMetadata"]["lastObserved"] == int(
            as_of.timestamp() * 1000
        )
        # The rewritten copy is removed once its pipeline has run.
        sent_path = mock_run.call_args.args[0]
        assert sent_path != data_file
        assert not sent_path.exists()

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_logs_progress_when_enabled(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        client_config = DatahubClientConfig(server="http://localhost:8080")

        ingest_datapack_file_entries(
            DataPackInfo(
                name="bootstrap",
                description="test",
                url="https://example.com/bootstrap.json",
                trust=TrustTier.VERIFIED,
            ),
            [IndexFileEntry(data_file)],
            "run-abc",
            client_config=client_config,
            log_progress=True,
        )

        output = capsys.readouterr().out
        assert "File 1/1" in output
        assert "data.json" in output

    @patch("datahub.cli.datapack.loader.load_client_config")
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_loads_client_config_when_omitted(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        mock_load_config: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_load_config.return_value = DatahubClientConfig(
            server="http://gms:8080", token="secret"
        )

        ingest_datapack_file_entries(
            DataPackInfo(
                name="bootstrap",
                description="test",
                url="https://example.com/bootstrap.json",
                trust=TrustTier.VERIFIED,
            ),
            [IndexFileEntry(data_file)],
            "run-xyz",
            log_progress=False,
        )

        mock_load_config.assert_called_once()
        mock_run.assert_called_once()
        assert mock_run.call_args.args[2]["server"] == "http://gms:8080"

    @patch("datahub.cli.datapack.loader.build_auth_config_from_env", return_value=None)
    @patch("datahub.cli.datapack.loader.get_skip_config", return_value=False)
    @patch("datahub.cli.datapack.loader.load_client_config")
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_defaults_localhost_when_client_config_missing(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        mock_load_config: MagicMock,
        mock_skip: MagicMock,
        mock_auth: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        from datahub.cli.config_utils import MissingConfigError

        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_load_config.side_effect = MissingConfigError("No ~/.datahubenv file found")

        ingest_datapack_file_entries(
            DataPackInfo(
                name="bootstrap",
                description="test",
                url="https://example.com/bootstrap.json",
                trust=TrustTier.VERIFIED,
            ),
            [IndexFileEntry(data_file)],
            "run-xyz",
            log_progress=False,
        )

        mock_load_config.assert_called_once()
        mock_run.assert_called_once()
        sink_config = mock_run.call_args.args[2]
        assert sink_config["server"] == "http://localhost:8080"
        assert "token" not in sink_config

    @patch(
        "datahub.cli.datapack.loader.build_auth_config_from_env", return_value=object()
    )
    @patch("datahub.cli.datapack.loader.load_client_config")
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_does_not_fallback_when_oauth_env_is_set(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        mock_load_config: MagicMock,
        mock_auth: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        from datahub.cli.config_utils import MissingConfigError

        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_load_config.side_effect = MissingConfigError(
            "DATAHUB_AUTH_TYPE is set but no GMS server was provided."
        )

        with pytest.raises(MissingConfigError, match="DATAHUB_AUTH_TYPE"):
            ingest_datapack_file_entries(
                DataPackInfo(
                    name="bootstrap",
                    description="test",
                    url="https://example.com/bootstrap.json",
                    trust=TrustTier.VERIFIED,
                ),
                [IndexFileEntry(data_file)],
                "run-xyz",
                log_progress=False,
            )
        mock_run.assert_not_called()

    @patch("datahub.cli.datapack.loader.get_skip_config", return_value=True)
    @patch("datahub.cli.datapack.loader.load_client_config")
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_does_not_fallback_when_skip_config_is_set(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        mock_load_config: MagicMock,
        mock_skip: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        from datahub.cli.config_utils import MissingConfigError

        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_load_config.side_effect = MissingConfigError(
            "You have set the skip config flag"
        )

        with pytest.raises(MissingConfigError, match="skip config"):
            ingest_datapack_file_entries(
                DataPackInfo(
                    name="bootstrap",
                    description="test",
                    url="https://example.com/bootstrap.json",
                    trust=TrustTier.VERIFIED,
                ),
                [IndexFileEntry(data_file)],
                "run-xyz",
                log_progress=False,
            )
        mock_run.assert_not_called()

    @patch("datahub.cli.datapack.loader.build_auth_config_from_env", return_value=None)
    @patch("datahub.cli.datapack.loader.get_skip_config", return_value=False)
    @patch("datahub.cli.datapack.loader.load_client_config")
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    @patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
    @patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
    def test_ingest_applies_token_without_server_on_localhost_fallback(
        self,
        mock_filter: MagicMock,
        mock_ref: MagicMock,
        mock_run: MagicMock,
        mock_load_config: MagicMock,
        mock_skip: MagicMock,
        mock_auth: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        from datahub.cli.config_utils import MissingConfigError

        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        mock_load_config.side_effect = MissingConfigError("No ~/.datahubenv file found")

        ingest_datapack_file_entries(
            DataPackInfo(
                name="bootstrap",
                description="test",
                url="https://example.com/bootstrap.json",
                trust=TrustTier.VERIFIED,
            ),
            [IndexFileEntry(data_file)],
            "run-xyz",
            token="sample-token",
            log_progress=False,
        )

        sink_config = mock_run.call_args.args[2]
        assert sink_config["server"] == "http://localhost:8080"
        assert sink_config["token"] == "sample-token"


class TestLoadPackIntoDatahub:
    @pytest.fixture(autouse=True)
    def _isolate(self, tmp_path: pathlib.Path) -> Iterator[None]:
        with (
            patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path / "loads")),
            patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")),
            patch(
                "datahub.cli.datapack.loader._probe_server",
                return_value=_ServerProbe(reachable=False),
            ),
        ):
            yield

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id", return_value="generated-run")
    @patch("datahub.cli.datapack.loader.load_client_config")
    def test_dry_run_skips_ingest(
        self,
        mock_load_config: MagicMock,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        pack = DataPackInfo(
            name="bootstrap",
            description="test",
            url="https://example.com/bootstrap.json",
            trust=TrustTier.VERIFIED,
        )
        mock_load_config.return_value = DatahubClientConfig(
            server="http://localhost:8080"
        )

        run_id = load_pack_into_datahub(pack, [IndexFileEntry(data_file)], dry_run=True)

        assert run_id == "generated-run"
        mock_ingest.assert_not_called()
        output = capsys.readouterr().out
        assert "Dry run" in output
        assert "data.json" in output
        assert "Would ingest to http://localhost:8080." in output

    @patch("datahub.cli.datapack.loader.build_auth_config_from_env", return_value=None)
    @patch("datahub.cli.datapack.loader.get_skip_config", return_value=False)
    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id", return_value="generated-run")
    @patch("datahub.cli.datapack.loader.load_client_config")
    def test_dry_run_defaults_localhost_when_client_config_missing(
        self,
        mock_load_config: MagicMock,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        mock_skip: MagicMock,
        mock_auth: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        from datahub.cli.config_utils import MissingConfigError

        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        pack = DataPackInfo(
            name="bootstrap",
            description="test",
            url="https://example.com/bootstrap.json",
            trust=TrustTier.VERIFIED,
        )
        mock_load_config.side_effect = MissingConfigError("No ~/.datahubenv file found")

        run_id = load_pack_into_datahub(pack, [IndexFileEntry(data_file)], dry_run=True)

        assert run_id == "generated-run"
        mock_ingest.assert_not_called()
        output = capsys.readouterr().out
        assert "Would ingest to http://localhost:8080." in output

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id", return_value="generated-run")
    @patch("datahub.cli.datapack.loader.load_client_config")
    def test_load_pack_ingests_and_records(
        self,
        mock_load_config: MagicMock,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        pack = DataPackInfo(
            name="bootstrap",
            description="test",
            url="https://example.com/bootstrap.json",
            trust=TrustTier.VERIFIED,
        )
        client_config = DatahubClientConfig(server="http://localhost:8080")
        mock_load_config.return_value = client_config
        entries = [IndexFileEntry(data_file)]

        run_id = load_pack_into_datahub(pack, entries)

        assert run_id == "generated-run"
        mock_ingest.assert_called_once_with(
            pack,
            entries,
            "generated-run",
            client_config=client_config,
            no_time_shift=False,
            as_of=None,
            reference_timestamp=None,
            rename_colliding_properties=True,
            renamed_properties={},
            before_first_write=ANY,
        )
        record = get_load_record("bootstrap")
        assert record is not None
        assert record.run_id == "generated-run"
        assert record.status == LoadStatus.COMPLETE
        assert "loaded successfully" in capsys.readouterr().out

    @patch("datahub.cli.datapack.loader.build_auth_config_from_env", return_value=None)
    @patch("datahub.cli.datapack.loader.get_skip_config", return_value=False)
    @patch("datahub.cli.datapack.loader.save_load_record")
    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id", return_value="generated-run")
    @patch("datahub.cli.datapack.loader.load_client_config")
    def test_load_pack_defaults_localhost_when_client_config_missing(
        self,
        mock_load_config: MagicMock,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        mock_save: MagicMock,
        mock_skip: MagicMock,
        mock_auth: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        from datahub.cli.config_utils import MissingConfigError

        data_file = tmp_path / "data.json"
        data_file.write_text("[]")
        pack = DataPackInfo(
            name="bootstrap",
            description="test",
            url="https://example.com/bootstrap.json",
            trust=TrustTier.VERIFIED,
        )
        mock_load_config.side_effect = MissingConfigError("No ~/.datahubenv file found")
        entries = [IndexFileEntry(data_file)]

        run_id = load_pack_into_datahub(pack, entries)

        assert run_id == "generated-run"
        client_config = mock_ingest.call_args.kwargs["client_config"]
        assert client_config.server == "http://localhost:8080"
        assert client_config.token is None


class TestIsCached:
    def test_is_cached_when_pack_file_exists(self, tmp_path: pathlib.Path) -> None:
        pack = DataPackInfo(
            name="bootstrap",
            description="test",
            url="https://example.com/bootstrap.json",
            trust=TrustTier.VERIFIED,
        )
        cache_dir = tmp_path / "cache"
        cache_dir.mkdir()
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            _cached_path(pack).write_text("[]")
            assert is_cached(pack) is True
            assert (
                is_cached(
                    DataPackInfo(
                        name="other",
                        description="test",
                        url="https://example.com/other.json",
                        trust=TrustTier.VERIFIED,
                    )
                )
                is False
            )


class TestCacheKey:
    def test_deterministic(self) -> None:
        url = "https://example.com/data.json"
        assert _cache_key(url) == _cache_key(url)

    def test_different_urls_different_keys(self) -> None:
        assert _cache_key("https://a.com/1") != _cache_key("https://a.com/2")

    def test_is_sha256_hex(self) -> None:
        key = _cache_key("https://example.com")
        assert len(key) == 64
        int(key, 16)  # Should not raise


class TestSha256File:
    def test_sha256_file(self, tmp_path: pathlib.Path) -> None:
        test_file = tmp_path / "test.json"
        test_file.write_text('{"hello": "world"}')
        expected = hashlib.sha256(b'{"hello": "world"}').hexdigest()
        assert _sha256_file(test_file) == expected


class TestCheckTrust:
    def test_verified_always_passes(self) -> None:
        pack = DataPackInfo(
            name="test", description="d", url="https://x.com", trust=TrustTier.VERIFIED
        )
        check_trust(pack)  # Should not raise

    def test_community_blocked_without_flag(self) -> None:
        pack = DataPackInfo(
            name="test", description="d", url="https://x.com", trust=TrustTier.COMMUNITY
        )
        with pytest.raises(click.ClickException, match="community"):
            check_trust(pack)

    def test_community_allowed_with_flag(self) -> None:
        pack = DataPackInfo(
            name="test", description="d", url="https://x.com", trust=TrustTier.COMMUNITY
        )
        check_trust(pack, trust_community=True)  # Should not raise

    def test_custom_blocked_without_flag(self) -> None:
        pack = DataPackInfo(
            name="test", description="d", url="https://x.com", trust=TrustTier.CUSTOM
        )
        with pytest.raises(click.ClickException, match="unverified"):
            check_trust(pack)

    def test_custom_allowed_with_flag(self) -> None:
        pack = DataPackInfo(
            name="test", description="d", url="https://x.com", trust=TrustTier.CUSTOM
        )
        check_trust(pack, trust_custom=True)  # Should not raise


class TestLoadRecord:
    def test_save_and_get_record(self, tmp_path: pathlib.Path) -> None:
        pack = DataPackInfo(
            name="test-pack",
            description="Test",
            url="https://example.com/data.json",
            sha256="abc123",
        )
        with patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path)):
            save_load_record(pack, run_id="datapack-test-123")
            record = get_load_record("test-pack")

        assert record is not None
        assert record.run_id == "datapack-test-123"
        assert record.pack_name == "test-pack"
        assert record.pack_sha256 == "abc123"

    def test_get_nonexistent_record(self, tmp_path: pathlib.Path) -> None:
        with patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path)):
            record = get_load_record("does-not-exist")
        assert record is None

    def test_remove_record(self, tmp_path: pathlib.Path) -> None:
        pack = DataPackInfo(
            name="test-pack",
            description="Test",
            url="https://example.com/data.json",
        )
        with patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path)):
            save_load_record(pack, run_id="datapack-test-123")
            remove_load_record("test-pack")
            record = get_load_record("test-pack")
        assert record is None

    def test_save_overwrites_previous(self, tmp_path: pathlib.Path) -> None:
        pack = DataPackInfo(
            name="test-pack",
            description="Test",
            url="https://example.com/data.json",
        )
        with patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path)):
            save_load_record(pack, run_id="run-1")
            save_load_record(pack, run_id="run-2")
            record = get_load_record("test-pack")
        assert record is not None
        assert record.run_id == "run-2"

    def test_unreadable_record_is_set_aside_not_overwritten(
        self, tmp_path: pathlib.Path
    ) -> None:
        # E.g. a record a newer CLI wrote: its runs may still be in DataHub.
        unreadable = '{"pack_name": "test-pack", "runs": "from a newer CLI"}'
        (tmp_path / "test-pack.json").write_text(unreadable)
        pack = DataPackInfo(
            name="test-pack", description="Test", url="https://example.com/d.json"
        )
        with patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path)):
            assert get_load_record("test-pack") is None
            save_load_record(pack, run_id="run-1")
            record = get_load_record("test-pack")

        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-1"]
        (set_aside,) = tmp_path.glob("test-pack.json.corrupt-*")
        assert set_aside.read_text() == unreadable

    def test_record_that_cannot_be_opened_is_not_set_aside(
        self, tmp_path: pathlib.Path
    ) -> None:
        pack = DataPackInfo(
            name="test-pack", description="Test", url="https://example.com/d.json"
        )
        with patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path)):
            save_load_record(pack, run_id="run-1")
            with (
                patch("builtins.open", side_effect=PermissionError),
                pytest.raises(PermissionError),
            ):
                save_load_record(pack, run_id="run-2")
            record = get_load_record("test-pack")

        assert record is not None and record.run_id == "run-1"
        assert not list(tmp_path.glob("test-pack.json.corrupt-*"))

    @pytest.mark.parametrize(
        "file_name, message",
        [
            ("test-pack.json", "could not be read"),
            ("test-pack.json.corrupt-20260101T000000000000Z", "moved to"),
        ],
    )
    def test_unload_explains_an_unreadable_record(
        self, tmp_path: pathlib.Path, file_name: str, message: str
    ) -> None:
        (tmp_path / file_name).write_text("{")
        with (
            patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path)),
            pytest.raises(click.ClickException, match=message),
        ):
            unload_pack("test-pack")


class TestDownloadPack:
    def test_file_url_copies_local_file(self, tmp_path: pathlib.Path) -> None:
        # Create a local file
        source = tmp_path / "source.json"
        source.write_text('[{"test": true}]')
        sha = _sha256_file(source)

        pack = DataPackInfo(
            name="local-test",
            description="Test",
            url=f"file://{source}",
            sha256=sha,
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            entries = download_pack(pack)

        assert len(entries) == 1
        assert entries[0].path.exists()
        assert json.loads(entries[0].path.read_text()) == [{"test": True}]

    def test_file_url_missing_file_raises(self, tmp_path: pathlib.Path) -> None:
        pack = DataPackInfo(
            name="missing",
            description="Test",
            url="file:///nonexistent/path.json",
        )
        cache_dir = tmp_path / "cache"
        with (
            patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)),
            pytest.raises(click.ClickException, match="Local file not found"),
        ):
            download_pack(pack)

    def test_sha256_mismatch_raises(self, tmp_path: pathlib.Path) -> None:
        source = tmp_path / "source.json"
        source.write_text("[]")

        pack = DataPackInfo(
            name="bad-hash",
            description="Test",
            url=f"file://{source}",
            sha256="0000000000000000000000000000000000000000000000000000000000000000",
        )
        cache_dir = tmp_path / "cache"
        with (
            patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)),
            pytest.raises(click.ClickException, match="SHA256 mismatch"),
        ):
            download_pack(pack)

    def test_cached_file_reused(self, tmp_path: pathlib.Path) -> None:
        source = tmp_path / "source.json"
        source.write_text("[]")
        sha = _sha256_file(source)

        pack = DataPackInfo(
            name="cached",
            description="Test",
            url=f"file://{source}",
            sha256=sha,
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            entries1 = download_pack(pack)
            # Delete the source -- should still work from cache
            source.unlink()
            entries2 = download_pack(pack)

        assert entries1[0].path == entries2[0].path

    def test_no_cache_forces_redownload(self, tmp_path: pathlib.Path) -> None:
        source = tmp_path / "source.json"
        source.write_text("[]")
        sha = _sha256_file(source)

        pack = DataPackInfo(
            name="nocache",
            description="Test",
            url=f"file://{source}",
            sha256=sha,
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            download_pack(pack)
            # Corrupt the cache
            cached = list(cache_dir.glob("*.json"))[0]
            cached.write_text("corrupted")
            # no_cache=True should re-copy from source
            download_pack(pack, no_cache=True)
            assert json.loads(cached.read_text()) == []


class TestPrepareFile:
    @staticmethod
    def _prepare(
        tmp_path: pathlib.Path,
        records: List[object],
        specs: Optional[EntityAspectSpecs] = None,
        delta_ms: Optional[int] = None,
        writer: Optional[str] = None,
    ) -> pathlib.Path:
        pack_path = _write_json(tmp_path / "data.json", records)
        work_dir = tmp_path / "work"
        work_dir.mkdir(exist_ok=True)
        return _prepare_file(
            IndexFileEntry(pack_path),
            _FilePreparation(specs=specs, delta_ms=delta_ms, writer=writer),
            work_dir,
        )

    def test_filters_incompatible_mcps(self, tmp_path: pathlib.Path) -> None:
        mcps: List[object] = [
            {"entityType": "dataset", "aspectName": "ownership"},
            {"entityType": "dataset", "aspectName": "cloudOnlyAspect"},
            {"entityType": "dataset", "aspectName": "status"},
            {"entityType": "newEntity", "aspectName": "someAspect"},
        ]
        specs = EntityAspectSpecs(entity_aspects={"dataset": {"ownership", "status"}})

        result = self._prepare(tmp_path, mcps, specs=specs)

        filtered = json.loads(result.read_text())
        # GMS rejects a whole request for an entity type it does not register,
        # so those records are dropped like unregistered aspects.
        assert [m["aspectName"] for m in filtered] == ["ownership", "status"]
        assert result.parent == tmp_path / "work"

    def test_returns_original_when_nothing_changes(
        self, tmp_path: pathlib.Path
    ) -> None:
        record = _mcp("urn:li:dataset:a", "status", {"removed": False})
        record["systemMetadata"] = {"properties": {"sampleData": "true"}}
        specs = EntityAspectSpecs(entity_aspects={"dataset": {"status"}})

        result = self._prepare(tmp_path, [record], specs=specs)

        assert result == tmp_path / "data.json"
        assert list((tmp_path / "work").iterdir()) == []

    def test_applies_every_step_in_one_copy(self, tmp_path: pathlib.Path) -> None:
        certification = _mcp(
            "urn:li:dataset:a",
            "certification",
            {"lastModified": {"time": 1_000, "actor": "urn:li:corpuser:datahub"}},
        )
        certification["systemMetadata"] = {"runId": "old", "lastObserved": 1_000}

        result = self._prepare(
            tmp_path, [certification], delta_ms=500, writer="urn:li:corpuser:admin"
        )

        (sent,) = json.loads(result.read_text())
        assert sent["systemMetadata"] == {"lastObserved": 1_500}
        assert sent["aspect"]["json"]["lastModified"] == {
            "time": 1_500,
            "actor": "urn:li:corpuser:admin",
        }
        assert len(list((tmp_path / "work").iterdir())) == 1


class TestIndexFileResolution:
    def test_data_file_passes_through(self, tmp_path: pathlib.Path) -> None:
        from datahub.cli.datapack.loader import _resolve_index_file

        data = [{"entityType": "dataset", "aspectName": "status"}]
        data_file = tmp_path / "data.json"
        data_file.write_text(json.dumps(data))

        pack = DataPackInfo(name="test", description="t", url=f"file://{data_file}")
        entries = _resolve_index_file(data_file, pack, no_cache=False).entries
        assert len(entries) == 1
        assert entries[0].path == data_file
        assert not entries[0].wait_for_completion

    def test_index_file_returns_multiple_entries(self, tmp_path: pathlib.Path) -> None:
        from datahub.cli.datapack.loader import _resolve_index_file

        (tmp_path / "01-users.json").write_text(
            json.dumps([{"entityType": "corpuser", "aspectName": "corpUserKey"}])
        )
        (tmp_path / "02-datasets.json").write_text(
            json.dumps([{"entityType": "dataset", "aspectName": "datasetKey"}])
        )

        index = {"files": ["01-users.json", "02-datasets.json"]}
        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps(index))

        pack = DataPackInfo(name="test", description="t", url=f"file://{index_file}")
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            entries = _resolve_index_file(index_file, pack, no_cache=False).entries

        assert len(entries) == 2
        assert all(e.path.exists() for e in entries)

    @pytest.mark.parametrize("partial", [True, False])
    def test_partial_pack_is_announced(
        self,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
        partial: bool,
    ) -> None:
        from datahub.cli.datapack.loader import _resolve_index_file

        (tmp_path / "data.json").write_text(json.dumps([{"entityType": "dataset"}]))
        index = {"files": ["data.json"], **({"partial": True} if partial else {})}
        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps(index))

        pack = DataPackInfo(name="test", description="t", url=f"file://{index_file}")
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            _resolve_index_file(index_file, pack, no_cache=False)

        assert ("--allow-partial" in capsys.readouterr().out) is partial

    def test_partial_pack_with_no_files_is_announced(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from datahub.cli.datapack.loader import _resolve_index_file

        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps({"files": [], "partial": True}))

        pack = DataPackInfo(name="test", description="t", url=f"file://{index_file}")
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            _resolve_index_file(index_file, pack, no_cache=False)

        assert "--allow-partial" in capsys.readouterr().out

    def test_index_with_wait_for_completion(self, tmp_path: pathlib.Path) -> None:
        from datahub.cli.datapack.loader import _resolve_index_file

        (tmp_path / "defs.json").write_text(
            json.dumps([{"entityType": "structuredProperty"}])
        )
        (tmp_path / "data.json").write_text(json.dumps([{"entityType": "dataset"}]))

        index = {
            "files": [
                {"path": "defs.json", "wait_for_completion": True},
                {"path": "data.json"},
            ]
        }
        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps(index))

        pack = DataPackInfo(name="test", description="t", url=f"file://{index_file}")
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            entries = _resolve_index_file(index_file, pack, no_cache=False).entries

        assert len(entries) == 2
        assert entries[0].wait_for_completion is True
        assert entries[1].wait_for_completion is False

    def test_index_skips_missing_files(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from datahub.cli.datapack.loader import _resolve_index_file

        (tmp_path / "exists.json").write_text(
            json.dumps([{"entityType": "dataset", "aspectName": "status"}])
        )

        index = {"files": ["exists.json", "missing.json"]}
        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps(index))

        pack = DataPackInfo(name="test", description="t", url=f"file://{index_file}")
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            entries = _resolve_index_file(index_file, pack, no_cache=False).entries

        assert len(entries) == 1
        assert "missing.json" in capsys.readouterr().out

    def test_unknown_object_passes_through(self, tmp_path: pathlib.Path) -> None:
        from datahub.cli.datapack.loader import _resolve_index_file

        obj = {"some_key": "some_value"}
        obj_file = tmp_path / "weird.json"
        obj_file.write_text(json.dumps(obj))

        pack = DataPackInfo(name="test", description="t", url=f"file://{obj_file}")
        entries = _resolve_index_file(obj_file, pack, no_cache=False).entries
        assert len(entries) == 1
        assert entries[0].path == obj_file

    def test_cache_hit_returns_same_entries(self, tmp_path: pathlib.Path) -> None:
        """Cache hit returns the same entries on second call."""
        source = tmp_path / "source.json"
        source.write_text("[]")
        sha = _sha256_file(source)

        pack = DataPackInfo(
            name="simple",
            description="Test",
            url=f"file://{source}",
            sha256=sha,
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            entries1 = download_pack(pack)
            entries2 = download_pack(pack)
            assert len(entries1) == 1
            assert len(entries2) == 1
            assert entries1[0].path == entries2[0].path


class TestIndexVersionCache:
    def test_version_match_uses_cache(self, tmp_path: pathlib.Path) -> None:
        """When remote version matches cached version, data files are not re-fetched."""
        from datahub.cli.datapack.loader import (
            _save_index_version,
        )

        # Create data files
        (tmp_path / "data.json").write_text(json.dumps([{"entityType": "dataset"}]))

        # Create index with version
        index = {"version": "1", "files": ["data.json"]}
        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps(index))

        pack = DataPackInfo(
            name="versioned", description="t", url=f"file://{index_file}"
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            # First load — downloads everything
            entries1 = download_pack(pack)
            assert len(entries1) == 1

            # Save version to simulate prior load
            _save_index_version(pack, "1")

            # Second load — should use cache (version matches)
            entries2 = download_pack(pack)
            assert len(entries2) == 1
            assert entries2[0].path == entries1[0].path

    def test_version_mismatch_redownloads(self, tmp_path: pathlib.Path) -> None:
        """When remote version differs from cached, data files are re-downloaded."""
        from datahub.cli.datapack.loader import (
            _save_index_version,
        )

        (tmp_path / "data.json").write_text(json.dumps([{"entityType": "dataset"}]))

        index = {"version": "2", "files": ["data.json"]}
        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps(index))

        pack = DataPackInfo(
            name="versioned", description="t", url=f"file://{index_file}"
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            # First load
            entries1 = download_pack(pack)
            assert len(entries1) == 1

            # Save OLD version
            _save_index_version(pack, "1")

            # Second load — version mismatch, should re-download
            entries2 = download_pack(pack)
            assert len(entries2) == 1

    def test_no_version_field_redownloads(self, tmp_path: pathlib.Path) -> None:
        """Index without version field always re-downloads data files."""
        (tmp_path / "data.json").write_text(json.dumps([{"entityType": "dataset"}]))

        index = {"files": ["data.json"]}  # No version field
        index_file = tmp_path / "index.json"
        index_file.write_text(json.dumps(index))

        pack = DataPackInfo(
            name="unversioned", description="t", url=f"file://{index_file}"
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            entries = download_pack(pack)
            assert len(entries) == 1

    @staticmethod
    def _seed_cache_at_version(
        pack: DataPackInfo, child_url: str, version: str, child_content: str
    ) -> pathlib.Path:
        """Populate the cache as a client that loaded `version` earlier would have it."""
        from datahub.cli.datapack.loader import _save_index_version

        cached_index = _cached_path(pack)
        cached_index.parent.mkdir(parents=True, exist_ok=True)
        cached_index.write_text(
            json.dumps({"version": version, "files": ["04-queries.json"]})
        )
        cached_child = cached_index.parent / f"{_cache_key(child_url)}.json"
        cached_child.write_text(child_content)
        _save_index_version(pack, version)
        return cached_child

    @pytest.mark.parametrize(
        "remote_version, expected_content",
        [
            pytest.param("5", "new", id="version_changed_refetches_child"),
            pytest.param("4", "old", id="version_unchanged_keeps_cached_child"),
        ],
    )
    def test_child_file_fixed_under_same_name(
        self, tmp_path: pathlib.Path, remote_version: str, expected_content: str
    ) -> None:
        """A data file republished under its old name reaches clients only on a version bump."""
        remote = tmp_path / "remote"
        remote.mkdir()
        (remote / "index.json").write_text(
            json.dumps({"version": remote_version, "files": ["04-queries.json"]})
        )
        (remote / "04-queries.json").write_text("new")

        pack = DataPackInfo(
            name="upgraded", description="t", url=f"file://{remote / 'index.json'}"
        )
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            cached_child = self._seed_cache_at_version(
                pack,
                child_url=f"file://{remote / '04-queries.json'}",
                version="4",
                child_content="old",
            )

            entries = download_pack(pack)

        assert [e.path for e in entries] == [cached_child]
        assert cached_child.read_text() == expected_content

    def test_failed_refetch_falls_back_to_cache_and_retries(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A failed refetch loads the intact cached copy, reports it, and is retried next load."""
        from datahub.cli.datapack.loader import _cached_index_version

        remote = tmp_path / "remote"
        remote.mkdir()
        (remote / "index.json").write_text(
            json.dumps({"version": "5", "files": ["01-data.json", "04-queries.json"]})
        )
        (remote / "01-data.json").write_text("data")
        (remote / "04-queries.json").write_text("new")

        pack = DataPackInfo(
            name="upgraded", description="t", url=f"file://{remote / 'index.json'}"
        )
        real_copyfileobj = shutil.copyfileobj

        def fail_on_queries(src: BinaryIO, dst: BinaryIO) -> None:
            if src.name.endswith("04-queries.json"):
                dst.write(b"ne")
                raise OSError("connection reset")
            real_copyfileobj(src, dst)

        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            cached_child = self._seed_cache_at_version(
                pack,
                child_url=f"file://{remote / '04-queries.json'}",
                version="4",
                child_content="old",
            )

            with patch(
                "datahub.cli.datapack.loader.shutil.copyfileobj",
                side_effect=fail_on_queries,
            ):
                entries = download_pack(pack)

            assert cached_child in [e.path for e in entries]
            assert cached_child.read_text() == "old"
            assert "04-queries.json" in capsys.readouterr().out
            assert _cached_index_version(pack) == "4"
            assert not [p for p in cache_dir.iterdir() if p.name.startswith(".")]

            entries = download_pack(pack)

            assert cached_child in [e.path for e in entries]
            assert cached_child.read_text() == "new"
            assert _cached_index_version(pack) == "5"

    def test_non_index_pack_unchanged(self, tmp_path: pathlib.Path) -> None:
        """Non-index packs (direct data files) use existing cache behavior."""
        source = tmp_path / "data.json"
        source.write_text(json.dumps([{"entityType": "dataset"}]))
        sha = _sha256_file(source)

        pack = DataPackInfo(
            name="direct", description="t", url=f"file://{source}", sha256=sha
        )
        cache_dir = tmp_path / "cache"
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(cache_dir)):
            entries1 = download_pack(pack)
            entries2 = download_pack(pack)
            assert len(entries1) == 1
            assert len(entries2) == 1
            assert entries1[0].path == entries2[0].path


class TestCheckVersionCompatibility:
    def test_no_version_required_passes(self) -> None:
        from datahub.cli.datapack.loader import check_version_compatibility

        pack = DataPackInfo(name="t", description="t", url="https://x.com")
        check_version_compatibility(pack)  # Should not raise

    def test_connection_failure_without_force_raises(self) -> None:
        from datahub.cli.datapack.loader import check_version_compatibility

        pack = DataPackInfo(
            name="t", description="t", url="https://x.com", min_server_version="0.14.0"
        )
        with (
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                side_effect=Exception("no config"),
            ),
            pytest.raises(click.ClickException, match="Could not connect"),
        ):
            check_version_compatibility(pack)

    def test_connection_failure_with_force_passes(self) -> None:
        from datahub.cli.datapack.loader import check_version_compatibility

        pack = DataPackInfo(
            name="t", description="t", url="https://x.com", min_server_version="0.14.0"
        )
        with patch(
            "datahub.cli.datapack.loader.load_client_config",
            side_effect=Exception("no config"),
        ):
            check_version_compatibility(pack, force=True)  # Should not raise

    def test_missing_config_uses_quickstart_fallback(self) -> None:
        from datahub.cli.config_utils import MissingConfigError
        from datahub.cli.datapack.loader import check_version_compatibility

        pack = DataPackInfo(
            name="t", description="t", url="https://x.com", min_server_version="0.14.0"
        )
        mock_graph = MagicMock()
        mock_graph.server_config.is_datahub_cloud = False
        mock_graph.server_config.is_version_at_least.return_value = True

        with (
            patch(
                "datahub.cli.datapack.loader.build_auth_config_from_env",
                return_value=None,
            ),
            patch("datahub.cli.datapack.loader.get_skip_config", return_value=False),
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                side_effect=MissingConfigError("No ~/.datahubenv file found"),
            ),
            patch(
                "datahub.cli.datapack.loader.DataHubGraph", return_value=mock_graph
            ) as mock_graph_cls,
        ):
            check_version_compatibility(pack)

        client_config = mock_graph_cls.call_args.args[0]
        assert client_config.server == "http://localhost:8080"
        assert client_config.token is None


class TestReferentialIntegrity:
    def test_detects_dangling_references(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from datahub.cli.datapack.loader import _check_referential_integrity

        mcps = [
            {
                "entityType": "domain",
                "changeType": "UPSERT",
                "entityUrn": "urn:li:domain:child",
                "aspectName": "domainProperties",
                "aspect": {
                    "json": {
                        "name": "Child",
                        "parentDomain": "urn:li:domain:missing-parent",
                    }
                },
            },
            {
                "entityType": "domain",
                "changeType": "UPSERT",
                "entityUrn": "urn:li:domain:child",
                "aspectName": "domainKey",
                "aspect": {"json": {"id": "child"}},
            },
        ]
        pack_path = tmp_path / "data.json"
        pack_path.write_text(json.dumps(mcps))

        _check_referential_integrity([IndexFileEntry(pack_path)])
        captured = capsys.readouterr()
        assert "dangling URN references" in captured.out
        assert "urn:li:domain:missing-parent" in captured.out

    def test_no_warning_when_all_refs_present(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from datahub.cli.datapack.loader import _check_referential_integrity

        mcps = [
            {
                "entityType": "domain",
                "changeType": "UPSERT",
                "entityUrn": "urn:li:domain:parent",
                "aspectName": "domainKey",
                "aspect": {"json": {"id": "parent"}},
            },
            {
                "entityType": "domain",
                "changeType": "UPSERT",
                "entityUrn": "urn:li:domain:child",
                "aspectName": "domainProperties",
                "aspect": {
                    "json": {
                        "name": "Child",
                        "parentDomain": "urn:li:domain:parent",
                    }
                },
            },
        ]
        pack_path = tmp_path / "data.json"
        pack_path.write_text(json.dumps(mcps))

        _check_referential_integrity([IndexFileEntry(pack_path)])
        captured = capsys.readouterr()
        assert "dangling" not in captured.out

    def test_self_reference_not_flagged(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from datahub.cli.datapack.loader import _check_referential_integrity

        mcps = [
            {
                "entityType": "dataset",
                "entityUrn": "urn:li:dataset:self",
                "changeType": "UPSERT",
                "aspectName": "upstreamLineage",
                "aspect": {
                    "json": {
                        "upstreams": [
                            {"dataset": "urn:li:dataset:self", "type": "TRANSFORMED"}
                        ]
                    }
                },
            },
        ]
        pack_path = tmp_path / "data.json"
        pack_path.write_text(json.dumps(mcps))

        _check_referential_integrity([IndexFileEntry(pack_path)])
        captured = capsys.readouterr()
        assert "dangling" not in captured.out


def _unsigned_jwt(claims: dict[str, object]) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"none"}').decode().rstrip("=")
    payload = (
        base64.urlsafe_b64encode(json.dumps(claims, separators=(",", ":")).encode())
        .decode()
        .rstrip("=")
    )
    return f"{header}.{payload}.sig"


class TestCertificationAttribution:
    def test_actor_urn_from_token(self) -> None:
        assert actor_urn_from_token(None) is None
        assert actor_urn_from_token("tok") is None
        assert actor_urn_from_token(_unsigned_jwt({})) is None
        assert actor_urn_from_token(_unsigned_jwt({"actorId": "bad urn"})) is None
        assert (
            actor_urn_from_token(_unsigned_jwt({"actorId": "admin"}))
            == "urn:li:corpuser:admin"
        )
        assert (
            actor_urn_from_token(
                _unsigned_jwt({"iss": "https://login.example.com", "sub": "app-1"})
            )
            == "urn:li:corpuser:__oauth_login_example_com_app-1"
        )
        assert (
            actor_urn_from_token(
                _unsigned_jwt(
                    {
                        "actorId": "admin",
                        "iss": "https://login.example.com",
                        "sub": "app-1",
                    }
                )
            )
            == "urn:li:corpuser:admin"
        )

    def test_oauth_subject_keeps_characters_gms_allows(self) -> None:
        k8s_actor = actor_urn_from_token(
            _unsigned_jwt(
                {
                    "iss": "https://kubernetes.default.svc",
                    "sub": "system:serviceaccount:ns:sa",
                }
            )
        )
        assert k8s_actor == (
            "urn:li:corpuser:__oauth_kubernetes_default_svc_system:serviceaccount:ns:sa"
        )
        auth0_actor = actor_urn_from_token(
            _unsigned_jwt({"iss": "https://login.example.com", "sub": "auth0|abc"})
        )
        assert auth0_actor == "urn:li:corpuser:__oauth_login_example_com_auth0|abc"

    def test_actor_urn_from_client_reads_auth_provider(self) -> None:
        from datahub.ingestion.auth.registry import AuthConfig
        from datahub.ingestion.graph.config import DatahubClientConfig

        token = _unsigned_jwt({"actorId": "admin"})
        config = DatahubClientConfig(
            server="http://localhost:8080",
            auth=AuthConfig(type="static", config={"token": token}),
        )
        assert actor_urn_from_client(config) == "urn:li:corpuser:admin"

    def test_rewrites_only_certification_stamps(self) -> None:
        data: List[object] = [
            _mcp(
                "urn:li:dataset:a",
                "certification",
                {
                    "current": {
                        "certified": {"time": 0, "actor": "urn:li:corpuser:datahub"}
                    },
                    "lastModified": {"time": 0, "actor": "urn:li:corpuser:datahub"},
                },
            ),
            _mcp(
                "urn:li:dataset:a",
                "datasetProperties",
                {"name": "kept", "actor": "urn:li:corpuser:datahub"},
            ),
        ]

        assert _attribute_certification_records(data, "urn:li:corpuser:admin")

        certification, properties = data
        assert isinstance(certification, dict) and isinstance(properties, dict)
        body = certification["aspect"]["json"]
        assert body["lastModified"]["actor"] == "urn:li:corpuser:admin"
        assert body["current"]["certified"]["actor"] == "urn:li:corpuser:admin"
        assert properties["aspect"]["json"]["actor"] == "urn:li:corpuser:datahub"
        assert not _attribute_certification_records(data, "urn:li:corpuser:admin")

    def test_rewrites_certification_stamps_in_json_strings(self) -> None:
        body = {
            "current": {"certified": {"time": 0, "actor": "urn:li:corpuser:datahub"}},
            "lastModified": {"time": 0, "actor": "urn:li:corpuser:datahub"},
        }
        record: Dict[str, object] = {
            "entityType": "dataset",
            "entityUrn": "urn:li:dataset:a",
            "changeType": "UPSERT",
            "aspectName": "certification",
            "aspect": {"value": json.dumps(body), "contentType": "application/json"},
        }

        assert _attribute_certification_records([record], "urn:li:corpuser:admin")

        aspect = record["aspect"]
        assert isinstance(aspect, dict)
        rewritten = json.loads(aspect["value"])
        assert rewritten["lastModified"]["actor"] == "urn:li:corpuser:admin"
        assert rewritten["current"]["certified"]["actor"] == "urn:li:corpuser:admin"


def _mcp(urn: str, aspect_name: str, body: Dict[str, object]) -> Dict[str, object]:
    return {
        "entityType": urn.split(":")[2],
        "entityUrn": urn,
        "changeType": "UPSERT",
        "aspectName": aspect_name,
        "aspect": {"json": body},
    }


def _write_json(path: pathlib.Path, content: object) -> pathlib.Path:
    path.write_text(json.dumps(content))
    return path


def _capture_sent(mock_run: MagicMock) -> List[List[Dict[str, Dict[str, object]]]]:
    """Record what each pipeline run reads; rewritten copies are deleted after."""
    sent: List[List[Dict[str, Dict[str, object]]]] = []

    def _run(path: pathlib.Path, *args: object, **kwargs: object) -> None:
        sent.append(json.loads(path.read_text()))

    mock_run.side_effect = _run
    return sent


@pytest.fixture
def offline_graph() -> Iterator[MagicMock]:
    """A DataHubGraph that never touches the network and has no schema."""
    with patch("datahub.cli.datapack.loader.DataHubGraph") as graph_cls:
        graph_cls.return_value.get_entity_aspect_specs.return_value = None
        graph_cls.return_value.exists.return_value = False
        yield graph_cls


class TestPackWideReferentialIntegrity:
    def test_reference_defined_in_another_file_is_not_dangling(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        parent = _write_json(
            tmp_path / "domains.json",
            [_mcp("urn:li:domain:parent", "domainKey", {"id": "parent"})],
        )
        child = _write_json(
            tmp_path / "children.json",
            [
                _mcp(
                    "urn:li:domain:child",
                    "domainProperties",
                    {"name": "Child", "parentDomain": "urn:li:domain:parent"},
                )
            ],
        )

        _check_referential_integrity([IndexFileEntry(parent), IndexFileEntry(child)])

        assert "dangling" not in capsys.readouterr().out

    def test_missing_reference_in_earlier_file_is_reported(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        first = _write_json(
            tmp_path / "first.json",
            [
                _mcp(
                    "urn:li:domain:child",
                    "domainProperties",
                    {"name": "Child", "parentDomain": "urn:li:domain:missing"},
                )
            ],
        )
        last = _write_json(
            tmp_path / "last.json",
            [_mcp("urn:li:domain:other", "domainKey", {"id": "other"})],
        )

        _check_referential_integrity([IndexFileEntry(first), IndexFileEntry(last)])

        assert "urn:li:domain:missing" in capsys.readouterr().out

    def test_reference_inside_serialized_aspect_is_checked(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        record = {
            "entityType": "dataProduct",
            "entityUrn": "urn:li:dataProduct:orders",
            "changeType": "UPSERT",
            "aspectName": "ownership",
            "aspect": {
                "value": json.dumps(
                    {"owners": [{"owner": "urn:li:corpuser:nobody", "type": "NONE"}]}
                ),
                "contentType": "application/json",
            },
        }
        path = _write_json(tmp_path / "data.json", [record])

        _check_referential_integrity([IndexFileEntry(path)])

        assert "urn:li:corpuser:nobody" in capsys.readouterr().out

    def test_invalid_json_names_the_file(self, tmp_path: pathlib.Path) -> None:
        bad = tmp_path / "abc123.json"
        bad.write_text("[{not json")

        with pytest.raises(click.ClickException) as exc_info:
            _check_referential_integrity(
                [IndexFileEntry(bad, source_name="02-datasets.json")]
            )

        assert "02-datasets.json" in exc_info.value.message


def _mce(
    urn: str, aspects: List[object], system_metadata: Optional[Dict[str, object]] = None
) -> Dict[str, object]:
    record: Dict[str, object] = {
        "proposedSnapshot": {
            "com.linkedin.pegasus2avro.metadata.snapshot.DatasetSnapshot": {
                "urn": urn,
                "aspects": aspects,
            }
        }
    }
    if system_metadata is not None:
        record["systemMetadata"] = system_metadata
    return record


DATASET_A = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)"
DATASET_B = "urn:li:dataset:(urn:li:dataPlatform:hive,b,PROD)"


class TestMceRecords:
    def _ownership(self, owner: str) -> Dict[str, object]:
        return {
            "com.linkedin.pegasus2avro.common.Ownership": {
                "owners": [{"owner": owner, "type": "DATAOWNER"}]
            }
        }

    def test_reference_check_reads_snapshots(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        mces = _write_json(
            tmp_path / "mce.json",
            [
                _mce(DATASET_A, [self._ownership("urn:li:corpuser:nobody")]),
                _mce("urn:li:corpuser:jdoe", []),
            ],
        )
        # An MCP file that references an entity only the MCE file defines.
        mcps = _write_json(
            tmp_path / "mcp.json",
            [
                _mcp(
                    DATASET_B,
                    "upstreamLineage",
                    {"upstreams": [{"dataset": DATASET_A, "type": "TRANSFORMED"}]},
                )
            ],
        )

        _check_referential_integrity([IndexFileEntry(mces), IndexFileEntry(mcps)])

        output = capsys.readouterr().out
        assert "urn:li:corpuser:nobody" in output
        assert DATASET_A not in output

    def test_stale_system_metadata_is_removed(self, tmp_path: pathlib.Path) -> None:
        path = _write_json(
            tmp_path / "mce.json",
            [_mce(DATASET_A, [], {"runId": "old", "lastObserved": 5})],
        )
        work_dir = tmp_path / "work"
        work_dir.mkdir()

        result = _prepare_file(
            IndexFileEntry(path),
            _FilePreparation(specs=None, delta_ms=None, writer=None),
            work_dir,
        )

        assert json.loads(result.read_text())[0]["systemMetadata"] == {
            "lastObserved": 5
        }

    @patch(
        "datahub.cli.datapack.loader._probe_server",
        return_value=_ServerProbe(reachable=False),
    )
    def test_dry_run_counts_snapshot_entities(
        self,
        mock_probe: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        path = _write_json(
            tmp_path / "mce.json",
            [
                _mce(DATASET_A, [], {"runId": "old"}),
                _mce(DATASET_B, []),
                _mce("urn:li:corpuser:jdoe", []),
            ],
        )
        with (
            # The dry run looks up the pack's load record.
            patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path / "loads")),
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server="http://localhost:8080"),
            ),
        ):
            load_pack_into_datahub(
                DataPackInfo(name="mce", description="t", url="https://x/mce.json"),
                [IndexFileEntry(path)],
                dry_run=True,
            )

        output = capsys.readouterr().out
        assert "dataset: 2 entities" in output
        assert "corpuser: 1 entities" in output
        assert "1 records carry stale systemMetadata" in output


@pytest.mark.usefixtures("offline_graph")
class TestSanitizeSystemMetadata:
    def test_strips_server_bookkeeping_and_keeps_pack_fields(self) -> None:
        record = _mcp("urn:li:tag:pii", "tagKey", {"name": "pii"})
        record["systemMetadata"] = {
            "lastObserved": 1700000000000,
            "runId": "old-run",
            "lastRunId": "older-run",
            "version": "7",
            "properties": {
                "sampleData": "true",
                "telemetryTraceId": "00000000000000000000000000000001",
                "telemetryQueueSpanId": "0000000000000001",
                "isNoOp": "false",
                "clientId": "example-client",
            },
        }

        assert _strip_stale_system_metadata(record)
        assert record["systemMetadata"] == {
            "lastObserved": 1700000000000,
            "properties": {"sampleData": "true"},
        }

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_ingest_sends_sanitized_records(
        self, mock_run: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        record = _mcp("urn:li:tag:pii", "tagKey", {"name": "pii"})
        record["systemMetadata"] = {
            "properties": {"telemetryTraceId": "abc", "sampleData": "true"}
        }
        path = _write_json(tmp_path / "data.json", [record])
        sent = _capture_sent(mock_run)

        ingest_datapack_file_entries(
            DataPackInfo(name="p", description="t", url="https://example.com/x.json"),
            [IndexFileEntry(path, wait_for_completion=True)],
            "run-1",
            client_config=DatahubClientConfig(server="http://localhost:8080"),
            log_progress=False,
        )

        assert sent[0][0]["systemMetadata"] == {"properties": {"sampleData": "true"}}


class TestReferenceTimestampResolution:
    def _index_pack(
        self,
        tmp_path: pathlib.Path,
        index_reference: object,
        registry_reference: Optional[int] = None,
    ) -> tuple[DataPackInfo, List[IndexFileEntry]]:
        _write_json(
            tmp_path / "data.json",
            [_mcp("urn:li:tag:pii", "tagKey", {"name": "pii"})],
        )
        index: Dict[str, object] = {"version": "1", "files": ["data.json"]}
        if index_reference is not None:
            index["reference_timestamp"] = index_reference
        index_file = _write_json(tmp_path / "index.json", index)
        pack = DataPackInfo(
            name="adhoc",
            description="t",
            url=f"file://{index_file}",
            reference_timestamp=registry_reference,
        )
        return pack, download_pack(pack)

    @pytest.mark.parametrize(
        "registry_reference, override, expected",
        [
            pytest.param(None, None, 1_000, id="index"),
            pytest.param(2_000, None, 2_000, id="registry-wins-over-index"),
            pytest.param(2_000, 3_000, 3_000, id="flag-wins"),
            # 0 is not a capture time; shifting from it would move data decades.
            pytest.param(0, None, 1_000, id="registry-zero-is-unset"),
        ],
    )
    def test_reference_precedence(
        self,
        registry_reference: Optional[int],
        override: Optional[int],
        expected: int,
        tmp_path: pathlib.Path,
    ) -> None:
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            pack, entries = self._index_pack(tmp_path, 1_000, registry_reference)
            assert _resolve_reference_timestamp(pack, entries, override) == expected

    def test_non_integer_index_value_warns(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            pack, entries = self._index_pack(tmp_path, "2025-01-01")
            assert _resolve_reference_timestamp(pack, entries) is None

        assert "ignoring reference_timestamp='2025-01-01'" in capsys.readouterr().out

    @pytest.mark.usefixtures("offline_graph")
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_as_of_without_reference_warns(
        self,
        mock_run: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            pack, entries = self._index_pack(tmp_path, index_reference=None)
            ingest_datapack_file_entries(
                pack,
                entries,
                "run-1",
                client_config=DatahubClientConfig(server="http://localhost:8080"),
                as_of=datetime(2024, 6, 1, tzinfo=timezone.utc),
                log_progress=False,
            )

        assert "Warning: the as-of time is ignored" in capsys.readouterr().out
        # Nothing to rewrite, so the cached file itself is ingested.
        mock_run.assert_called_once()
        assert mock_run.call_args.args[0] == entries[0].path


class TestNumericIndexVersion:
    def test_numeric_version_is_cached_and_matched(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _write_json(tmp_path / "data.json", [{"entityType": "dataset"}])
        index_file = _write_json(
            tmp_path / "index.json", {"version": 3, "files": ["data.json"]}
        )
        pack = DataPackInfo(name="numeric", description="t", url=f"file://{index_file}")

        with patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")):
            download_pack(pack)
            capsys.readouterr()
            download_pack(pack)

        assert "Using cached pack (version 3)" in capsys.readouterr().out


SERVER_A = "http://gms-a:8080"
SERVER_B = "http://gms-b:8080"


def _rollback_response(status_code: int, body: Dict[str, object]) -> MagicMock:
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = body
    return response


class TestFailedLoadRecord:
    @pytest.fixture(autouse=True)
    def _isolate(self, tmp_path: pathlib.Path) -> Iterator[None]:
        with (
            patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path / "loads")),
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server=SERVER_A),
            ),
        ):
            yield

    def _pack(self) -> DataPackInfo:
        return DataPackInfo(
            name="demo", description="t", url="https://example.com/data.json"
        )

    def _graph(self, server: str) -> MagicMock:
        graph = MagicMock()
        graph.config.server = server
        return graph

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(RuntimeError("trace verification failed"), id="error"),
            pytest.param(KeyboardInterrupt(), id="interrupted"),
        ],
    )
    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id")
    def test_failed_reload_stays_unloadable(
        self,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        error: BaseException,
        tmp_path: pathlib.Path,
    ) -> None:
        entries = [IndexFileEntry(_write_json(tmp_path / "data.json", []))]
        mock_run_id.return_value = "run-1"
        load_pack_into_datahub(self._pack(), entries)

        mock_run_id.return_value = "run-2"

        def _fail_after_first_write(
            *args: object, before_first_write: Callable[[], None], **kwargs: object
        ) -> None:
            before_first_write()
            raise error

        mock_ingest.side_effect = _fail_after_first_write
        with pytest.raises(type(error)):
            load_pack_into_datahub(self._pack(), entries)

        record = get_load_record("demo")
        assert record is not None
        assert record.status == LoadStatus.FAILED
        assert [run.run_id for run in record.all_runs] == ["run-1"]
        assert record.server == SERVER_A

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id")
    def test_reload_reuses_the_run_of_its_server(
        self,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        # GMS restamps unchanged rows with a new run ID without updating the
        # index rollback reads, so a second run ID would make both loads
        # impossible to roll back.
        entries = [IndexFileEntry(_write_json(tmp_path / "d.json", []))]
        for run_id, server in (
            ("run-a", SERVER_A),
            ("run-b", SERVER_B),
            ("run-a2", SERVER_A),
        ):
            mock_run_id.return_value = run_id
            with patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server=server),
            ):
                load_pack_into_datahub(self._pack(), entries)

        assert [c.args[2] for c in mock_ingest.call_args_list] == [
            "run-a",
            "run-b",
            "run-a",
        ]
        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-a", "run-b"]
        assert record.server == SERVER_A
        assert record.status == LoadStatus.COMPLETE

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    def test_soft_unload_keeps_the_run_for_hard_unload_and_reload(
        self, mock_ingest: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        save_load_record(self._pack(), "run-1", server=SERVER_A)
        with (
            patch(
                "datahub.cli.datapack.loader.DataHubGraph",
                return_value=self._graph(SERVER_A),
            ),
            patch(
                "datahub.cli.cli_utils.post_rollback_endpoint",
                return_value=([], 1, 1, 1, 0, []),
            ) as mock_rollback,
        ):
            unload_pack("demo")
            record = get_load_record("demo")
            assert record is not None
            assert record.status == LoadStatus.SOFT_UNLOADED

            # Keys of soft-deleted entities still carry run-1.
            load_pack_into_datahub(
                self._pack(), [IndexFileEntry(_write_json(tmp_path / "d.json", []))]
            )
            assert mock_ingest.call_args.args[2] == "run-1"

            unload_pack("demo", hard=True)

        assert [c.args[2] for c in mock_rollback.call_args_list] == [
            {"runId": "run-1", "dryRun": False, "safe": True},
            {"runId": "run-1", "dryRun": False, "safe": False},
        ]
        assert get_load_record("demo") is None

    def test_hard_unload_keeps_a_run_whose_entities_were_kept(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        save_load_record(self._pack(), "run-1", server=SERVER_A)
        kept = "urn:li:corpuser:shared"
        with (
            patch(
                "datahub.cli.datapack.loader.DataHubGraph",
                return_value=self._graph(SERVER_A),
            ),
            patch(
                "datahub.cli.cli_utils.post_rollback_endpoint",
                # GMS caps the list it returns, so the count can exceed it.
                return_value=([], 2, 3, 1, 12, [{"urn": kept}] * 11),
            ),
            pytest.raises(click.ClickException, match="partly unloaded"),
        ):
            unload_pack("demo", hard=True)

        # The kept entity's key still carries run-1; without the record a
        # later hard unload could not find it.
        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-1"]
        out = capsys.readouterr().out
        assert kept in out
        assert "and 2 more" in out

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id", return_value="run-1")
    def test_record_exists_while_ingest_runs(
        self,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        seen: List[Optional[LoadStatus]] = []

        def _ingest(
            *args: object, before_first_write: Callable[[], None], **kwargs: object
        ) -> None:
            seen.append(_status())
            before_first_write()
            seen.append(_status())

        def _status() -> Optional[LoadStatus]:
            record = get_load_record("demo")
            return record.status if record else None

        mock_ingest.side_effect = _ingest
        load_pack_into_datahub(
            self._pack(), [IndexFileEntry(_write_json(tmp_path / "d.json", []))]
        )

        # Recorded once the pre-flight passes, before the first write.
        assert seen == [None, LoadStatus.IN_PROGRESS]

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id", return_value="run-1")
    def test_concurrent_load_keeps_the_other_run(
        self,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        def _ingest(*args: object, **kwargs: object) -> None:
            # Another load of the same pack records its run meanwhile.
            save_load_record(self._pack(), "run-other", server=SERVER_A)

        mock_ingest.side_effect = _ingest
        load_pack_into_datahub(
            self._pack(), [IndexFileEntry(_write_json(tmp_path / "d.json", []))]
        )

        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-1", "run-other"]

    def test_unload_rolls_back_every_recorded_run(self) -> None:
        save_load_record(self._pack(), "run-1", server=SERVER_A)
        save_load_record(
            self._pack(), "run-2", status=LoadStatus.FAILED, server=SERVER_A
        )
        with (
            patch(
                "datahub.cli.datapack.loader.DataHubGraph",
                return_value=self._graph(SERVER_A),
            ),
            patch(
                "datahub.cli.cli_utils.post_rollback_endpoint",
                return_value=([], 1, 1, 1, 0, []),
            ) as mock_rollback,
        ):
            unload_pack("demo", hard=True)

        rolled_back = [c.args[2]["runId"] for c in mock_rollback.call_args_list]
        assert rolled_back == ["run-2", "run-1"]
        assert get_load_record("demo") is None

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id")
    def test_unload_only_rolls_back_runs_of_its_server(
        self,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        entries = [IndexFileEntry(_write_json(tmp_path / "d.json", []))]
        for run_id, server in (("run-a", SERVER_A), ("run-b", SERVER_B)):
            mock_run_id.return_value = run_id
            with patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server=server),
            ):
                load_pack_into_datahub(self._pack(), entries)

        with (
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server=SERVER_B),
            ),
            patch(
                "datahub.cli.datapack.loader.DataHubGraph",
                return_value=self._graph(SERVER_B),
            ),
            patch(
                "datahub.cli.cli_utils.post_rollback_endpoint",
                return_value=([], 1, 1, 1, 0, []),
            ) as mock_rollback,
        ):
            unload_pack("demo", hard=True)

        assert [c.args[2]["runId"] for c in mock_rollback.call_args_list] == ["run-b"]
        assert "Skipping 1 run(s) loaded into another server: run-a" in (
            capsys.readouterr().out
        )
        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-a"]
        assert record.server == SERVER_A

    def test_unload_warns_about_a_load_in_progress(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        save_load_record(
            self._pack(), "run-1", status=LoadStatus.IN_PROGRESS, server=SERVER_A
        )

        unload_pack("demo", dry_run=True)

        output = capsys.readouterr().out
        assert "recorded as in progress" in output
        assert "would rollback run_id=run-1" in output

    def test_failed_rollback_fails_the_command_and_keeps_remaining_runs(
        self,
    ) -> None:
        save_load_record(self._pack(), "run-1", server=SERVER_A)
        save_load_record(self._pack(), "run-2", server=SERVER_A)
        graph = self._graph(SERVER_A)
        # The real failure path: parse_run_restli_response calls exit().
        graph._session.post.side_effect = [
            _rollback_response(200, {"value": {"aspectRowSummaries": []}}),
            _rollback_response(500, {"message": "gms down"}),
        ]
        with (
            patch("datahub.cli.datapack.loader.DataHubGraph", return_value=graph),
            pytest.raises(click.ClickException, match="run-1"),
        ):
            unload_pack("demo", hard=True)

        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-1"]

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    @patch("datahub.cli.datapack.loader._generate_run_id")
    def test_reload_does_not_adopt_a_run_without_a_server(
        self,
        mock_run_id: MagicMock,
        mock_ingest: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        # A run from an older CLI may belong to any server; reusing it would
        # relabel it and hide it from an unload of the server it loaded into.
        record_path = tmp_path / "loads" / "demo.json"
        record_path.parent.mkdir(parents=True)
        _write_json(
            record_path,
            {
                "pack_name": "demo",
                "run_id": "run-legacy",
                "loaded_at": "2026-01-01T00:00:00+00:00",
                "pack_url": "https://example.com/data.json",
            },
        )
        mock_run_id.return_value = "run-a"

        load_pack_into_datahub(
            self._pack(), [IndexFileEntry(_write_json(tmp_path / "d.json", []))]
        )

        assert mock_ingest.call_args.args[2] == "run-a"
        record = get_load_record("demo")
        assert record is not None
        assert [(run.run_id, run.server) for run in record.all_runs] == [
            ("run-a", SERVER_A),
            ("run-legacy", None),
        ]

    def test_unload_keeps_a_run_recorded_during_the_rollback(self) -> None:
        save_load_record(self._pack(), "run-1", server=SERVER_A)

        def _rollback_while_another_load_starts(*args: object) -> object:
            save_load_record(self._pack(), "run-b", server=SERVER_B)
            return ([], 1, 1, 1, 0, [])

        with (
            patch(
                "datahub.cli.datapack.loader.DataHubGraph",
                return_value=self._graph(SERVER_A),
            ),
            patch(
                "datahub.cli.cli_utils.post_rollback_endpoint",
                side_effect=_rollback_while_another_load_starts,
            ),
        ):
            unload_pack("demo", hard=True)

        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-b"]

    def test_unload_keeps_a_reload_recorded_during_the_rollback(self) -> None:
        save_load_record(
            self._pack(), "run-1", server=SERVER_A, loaded_at="2026-01-01T00:00:00"
        )

        def _rollback_while_the_pack_reloads(*args: object) -> object:
            # A reload of the same server reuses the run ID.
            save_load_record(
                self._pack(),
                "run-1",
                status=LoadStatus.IN_PROGRESS,
                server=SERVER_A,
                loaded_at="2026-01-02T00:00:00",
            )
            return ([], 1, 1, 1, 0, [])

        with (
            patch(
                "datahub.cli.datapack.loader.DataHubGraph",
                return_value=self._graph(SERVER_A),
            ),
            patch(
                "datahub.cli.cli_utils.post_rollback_endpoint",
                side_effect=_rollback_while_the_pack_reloads,
            ),
        ):
            unload_pack("demo", hard=True)

        record = get_load_record("demo")
        assert record is not None
        [run] = record.all_runs
        assert run.run_id == "run-1"
        assert run.status == LoadStatus.IN_PROGRESS

    def test_concurrent_saves_keep_every_run(self) -> None:
        run_ids = [f"run-{i}" for i in range(20)]
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(
                pool.map(
                    lambda run_id: save_load_record(
                        self._pack(), run_id, server=SERVER_A
                    ),
                    run_ids,
                )
            )

        record = get_load_record("demo")
        assert record is not None
        assert sorted(run.run_id for run in record.all_runs) == sorted(run_ids)

    def test_record_from_a_newer_cli_is_copied_before_rewrite(
        self, tmp_path: pathlib.Path
    ) -> None:
        loads = tmp_path / "loads"
        loads.mkdir()
        newer = {
            "pack_name": "demo",
            "run_id": "run-1",
            "loaded_at": "2026-01-01T00:00:00+00:00",
            "pack_url": "https://example.com/data.json",
            "server": SERVER_A,
            "status": "paused",
            "checkpoint": {"file": 3},
        }
        _write_json(loads / "demo.json", newer)

        save_load_record(self._pack(), "run-2", server=SERVER_A)

        copies = list(loads.glob("demo.json.newer-*"))
        assert len(copies) == 1
        assert json.loads(copies[0].read_text()) == newer
        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-2", "run-1"]

        save_load_record(self._pack(), "run-3", server=SERVER_A)
        assert len(list(loads.glob("demo.json.newer-*"))) == 1


class TestDryRun:
    @pytest.fixture(autouse=True)
    def _isolate(self, tmp_path: pathlib.Path) -> Iterator[None]:
        with (
            patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path / "loads")),
            patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")),
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server="http://localhost:8080"),
            ),
        ):
            yield

    def _pack(self, reference_timestamp: Optional[int] = None) -> DataPackInfo:
        return DataPackInfo(
            name="demo",
            description="t",
            url="https://example.com/data.json",
            reference_timestamp=reference_timestamp,
        )

    @patch("datahub.cli.datapack.loader._probe_server")
    def test_reports_counts_drops_and_shift_without_writing(
        self,
        mock_probe: MagicMock,
        offline_graph: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        mock_probe.return_value = _ServerProbe(
            reachable=True,
            specs=EntityAspectSpecs(entity_aspects={"dataset": {"status"}}),
        )
        path = _write_json(
            tmp_path / "data.json",
            [
                _mcp("urn:li:dataset:a", "status", {"removed": False}),
                _mcp("urn:li:dataset:b", "status", {"removed": False}),
                _mcp("urn:li:dataset:b", "cloudOnly", {}),
            ],
        )
        before = path.read_text()

        with (
            patch("datahub.cli.datapack.loader._resolve_refs_on_server") as refs,
            patch("datahub.cli.datapack.loader._run_pipeline_for_file") as mock_run,
            patch("datahub.ingestion.run.pipeline.Pipeline.create") as mock_pipeline,
            patch("datahub.cli.datapack.loader._write_load_record") as mock_record,
        ):
            refs.return_value = _ServerRefCheck(dangling={}, resolved=0)
            load_pack_into_datahub(
                self._pack(reference_timestamp=1_000),
                [IndexFileEntry(path)],
                dry_run=True,
                as_of=datetime(1970, 1, 2, tzinfo=timezone.utc),
            )

        output = capsys.readouterr().out
        assert "3 records" in output
        assert "dataset: 2 entities" in output
        assert "dataset/cloudOnly: 1" in output
        assert f"delta={86_400_000 - 1_000} ms" in output
        # No write of any kind: no pipeline, no direct emit, no load record,
        # and the pack file is untouched.
        mock_run.assert_not_called()
        mock_pipeline.assert_not_called()
        mock_record.assert_not_called()
        graph = offline_graph.return_value
        for write in ("emit", "emit_mcp", "emit_mcps", "emit_mce"):
            getattr(graph, write).assert_not_called()
        assert path.read_text() == before
        assert get_load_record("demo") is None

    @patch("datahub.cli.datapack.loader._resolve_refs_on_server")
    @patch(
        "datahub.cli.datapack.loader._probe_server",
        return_value=_ServerProbe(reachable=False),
    )
    def test_unreachable_server_still_runs_local_checks(
        self,
        mock_probe: MagicMock,
        mock_server_refs: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        path = _write_json(
            tmp_path / "data.json",
            [
                _mcp(
                    "urn:li:domain:child",
                    "domainProperties",
                    {"name": "c", "parentDomain": "urn:li:domain:missing"},
                )
            ],
        )

        load_pack_into_datahub(self._pack(), [IndexFileEntry(path)], dry_run=True)

        output = capsys.readouterr().out
        assert "unreachable" in output
        assert "urn:li:domain:missing" in output
        mock_server_refs.assert_not_called()

    @patch(
        "datahub.cli.datapack.loader._probe_server",
        return_value=_ServerProbe(reachable=False),
    )
    def test_invalid_json_fails_dry_run(
        self, mock_probe: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        bad = tmp_path / "bad.json"
        bad.write_text("{oops")

        with pytest.raises(click.ClickException):
            load_pack_into_datahub(
                self._pack(),
                [IndexFileEntry(bad, source_name="02-bad.json")],
                dry_run=True,
            )


PROP = "urn:li:structuredProperty:demo.retention"
PROP_COPY = f"{PROP}_reload1"
RUN_ID = "datapack-demo-1"
DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)"


def _existing_field_error(es_field: str, qualified_name: str) -> OperationalError:
    """The rejection GMS sends when a property's field is already mapped."""
    message = (
        f"Structured property Elasticsearch field '{es_field}' (from "
        f"qualifiedName='{qualified_name}') already exists in the entity-index "
        "mapping. This is either a live collision with another property whose "
        "qualified name normalizes to the same field ('.' and '_' both normalize "
        "to '_'), or a residual mapping left by a hard-deleted property ..."
    )
    return OperationalError(
        "Unable to emit metadata to DataHub GMS", {"status": 422, "message": message}
    )


def _unverified_field_error(es_field: str, qualified_name: str) -> OperationalError:
    message = (
        f"Unable to verify Elasticsearch field '{es_field}' uniqueness for "
        f"qualifiedName='{qualified_name}': the entity-index mapping lookup "
        "failed. Retry the request."
    )
    return OperationalError(
        "Unable to emit metadata to DataHub GMS", {"status": 422, "message": message}
    )


def _definition(urn: str, qualified_name: str) -> StructuredPropertyDefinitionClass:
    return StructuredPropertyDefinitionClass(
        qualifiedName=qualified_name,
        valueType="urn:li:dataType:datahub.string",
        entityTypes=["urn:li:entityType:datahub.dataset"],
    )


def _at(obj: object, *path: Union[str, int]) -> object:
    """The value at a path of dict keys and list indexes."""
    for step in path:
        if isinstance(step, int):
            assert isinstance(obj, list)
            obj = obj[step]
        else:
            assert isinstance(obj, dict)
            obj = obj[step]
    return obj


class FakePropertyServer:
    """Structured property state of a GMS, enforcing the field-collision check.

    A create of a definition whose field is in ``residual_fields`` or belongs to
    a live definition is rejected the way PropertyDefinitionValidator does.
    """

    def __init__(self) -> None:
        self.definitions: Dict[str, StructuredPropertyDefinitionClass] = {}
        self.soft_deleted: Set[str] = set()
        self.keys: Set[str] = set()
        self.residual_fields: Set[str] = set()
        self.check_fields = True
        self.emit_errors: List[Exception] = []
        self.emitted: List[MetadataChangeProposalWrapper] = []
        self.reads: List[str] = []
        self.batch_reads: List[List[str]] = []

    def get_entity_aspect_specs(self) -> None:
        return None

    def exists(self, urn: str) -> bool:
        return True

    def get_aspect(self, urn: str, aspect_type: type) -> object:
        self.reads.append(urn)
        if aspect_type is StructuredPropertyDefinitionClass:
            return self.definitions.get(urn)
        if aspect_type is StatusClass:
            return StatusClass(removed=True) if urn in self.soft_deleted else None
        if aspect_type is StructuredPropertyKeyClass:
            known = urn in self.keys or urn in self.definitions
            return (
                StructuredPropertyKeyClass(id=urn.split(":", 3)[3]) if known else None
            )
        raise AssertionError(f"unexpected aspect {aspect_type}")

    def get_urns_by_filter(self, **kwargs: object) -> List[str]:
        return [u for u in self.definitions if u not in self.soft_deleted]

    def get_entities(
        self, entity_name: str, urns: List[str], aspects: List[str]
    ) -> Dict[str, Dict[str, Tuple[StructuredPropertyDefinitionClass, None]]]:
        assert entity_name == "structuredProperty"
        assert aspects == [StructuredPropertyDefinitionClass.ASPECT_NAME]
        self.batch_reads.append(list(urns))
        return {
            urn: {StructuredPropertyDefinitionClass.ASPECT_NAME: (definition, None)}
            for urn, definition in self.definitions.items()
            if urn in urns
        }

    def emit(self, mcp: MetadataChangeProposalWrapper, **kwargs: object) -> None:
        if self.emit_errors:
            raise self.emit_errors.pop(0)
        assert isinstance(mcp.aspect, StructuredPropertyDefinitionClass)
        assert mcp.entityUrn is not None
        qualified_name = mcp.aspect.qualifiedName
        if mcp.entityUrn in self.soft_deleted:
            raise OperationalError(
                "Unable to emit metadata to DataHub GMS",
                {
                    "status": 422,
                    "message": "Cannot mutate a soft deleted Structured "
                    "Property Definition",
                },
            )
        es_field = qualified_name.replace(".", "_")
        live_fields = {
            d.qualifiedName.replace(".", "_") for d in self.definitions.values()
        }
        if (
            self.check_fields
            and mcp.entityUrn not in self.definitions
            and (es_field in self.residual_fields or es_field in live_fields)
        ):
            raise _existing_field_error(es_field, qualified_name)
        self.emitted.append(mcp)
        self.definitions[mcp.entityUrn] = mcp.aspect


def _serialized_definition(urn: str, qualified_name: str) -> Dict[str, object]:
    return {
        "entityType": "structuredProperty",
        "entityUrn": urn,
        "changeType": "UPSERT",
        "aspectName": "propertyDefinition",
        "aspect": {
            "value": json.dumps(
                {
                    "qualifiedName": qualified_name,
                    "displayName": "Retention",
                    "valueType": "urn:li:dataType:datahub.string",
                    "entityTypes": ["urn:li:entityType:datahub.dataset"],
                }
            ),
            "contentType": "application/json",
        },
        "systemMetadata": {
            "lastObserved": 1_000,
            "runId": "export-run",
            "properties": {"sampleData": "true"},
        },
    }


def _property_pack(tmp_path: pathlib.Path) -> List[IndexFileEntry]:
    definitions = _write_json(
        tmp_path / "01-definitions.json",
        [
            _mcp(PROP, "status", {"removed": False}),
            _serialized_definition(PROP, "demo.retention"),
        ],
    )
    data = _write_json(
        tmp_path / "02-data.json",
        [
            _mcp(DATASET, "status", {"removed": False}),
            _mcp(
                DATASET,
                "structuredProperties",
                {"properties": [{"propertyUrn": PROP, "values": [{"string": "1y"}]}]},
            ),
            _mcp(
                "urn:li:dataHubView:v",
                "dataHubViewInfo",
                {
                    "definition": {
                        "entityTypes": [],
                        "filter": {
                            "or": [
                                {
                                    "and": [
                                        {
                                            "field": "structuredProperties.demo.retention",
                                            "values": ["1y"],
                                        }
                                    ]
                                }
                            ]
                        },
                    },
                    "description": f"Uses {PROP} for retention",
                    "name": "Retention",
                    "type": "GLOBAL",
                    "entityTypes": [],
                    "created": {"time": 0, "actor": "urn:li:corpuser:datahub"},
                    "lastModified": {"time": 0, "actor": "urn:li:corpuser:datahub"},
                },
            ),
        ],
    )
    return [
        IndexFileEntry(definitions, wait_for_completion=True),
        IndexFileEntry(data),
    ]


class TestStructuredPropertyReload:
    @pytest.fixture
    def server(self) -> Iterator[FakePropertyServer]:
        fake = FakePropertyServer()
        with patch("datahub.cli.datapack.loader.DataHubGraph", return_value=fake):
            yield fake

    def _ingest(
        self,
        entries: List[IndexFileEntry],
        renamed: Optional[Dict[str, str]] = None,
        rename: bool = True,
    ) -> None:
        ingest_datapack_file_entries(
            DataPackInfo(
                name="demo", description="t", url="https://example.com/index.json"
            ),
            entries,
            RUN_ID,
            client_config=DatahubClientConfig(server="http://localhost:8080"),
            log_progress=False,
            rename_colliding_properties=rename,
            renamed_properties=renamed,
        )

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_residual_field_is_loaded_under_a_new_urn(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        # What a soft unload leaves: the key and a removed status, no definition.
        server.keys.add(PROP)
        server.soft_deleted.add(PROP)
        server.residual_fields.add("demo_retention")
        sent = _capture_sent(mock_run)
        renamed: Dict[str, str] = {}

        self._ingest(_property_pack(tmp_path), renamed)

        assert renamed == {PROP: PROP_COPY}
        (created,) = server.emitted
        assert created.entityUrn == PROP_COPY
        assert isinstance(created.aspect, StructuredPropertyDefinitionClass)
        assert created.aspect.qualifiedName == "demo.retention_reload1"
        assert created.systemMetadata is not None
        assert created.systemMetadata.runId == RUN_ID
        # The pack's own systemMetadata survives; the exporter's run does not.
        assert created.systemMetadata.properties == {"sampleData": "true"}
        assert created.systemMetadata.lastObserved == 1_000

        definitions, data = sent
        assert [r["entityUrn"] for r in definitions] == [PROP_COPY, PROP_COPY]
        serialized = _at(definitions, 1, "aspect", "value")
        assert isinstance(serialized, str)
        assert json.loads(serialized)["qualifiedName"] == "demo.retention_reload1"
        assert _at(data, 1, "aspect", "json", "properties", 0, "propertyUrn") == (
            PROP_COPY
        )
        view = _at(data, 2, "aspect", "json")
        assert _at(view, "definition", "filter", "or", 0, "and", 0, "field") == (
            "structuredProperties.demo.retention_reload1"
        )
        assert _at(view, "description") == f"Uses {PROP} for retention"

        output = capsys.readouterr().out
        assert output.count(f"is loaded as {PROP_COPY}") == 1
        assert "soft-deleted earlier" in output
        assert "SystemUpdate" in output

    @pytest.mark.parametrize(
        "setup",
        [
            pytest.param(lambda s: setattr(s, "check_fields", False), id="old-server"),
            pytest.param(
                lambda s: s.definitions.update(
                    {PROP: _definition(PROP, "demo.retention")}
                ),
                id="already-defined",
            ),
            pytest.param(
                lambda s: s.emit_errors.append(
                    _unverified_field_error("demo_retention", "demo.retention")
                ),
                id="mapping-lookup-failed",
            ),
        ],
    )
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_pack_urn_is_kept_without_a_residual_field(
        self,
        mock_run: MagicMock,
        setup: Callable[[FakePropertyServer], None],
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
    ) -> None:
        server.residual_fields.add("demo_retention")
        setup(server)
        sent = _capture_sent(mock_run)
        renamed: Dict[str, str] = {}

        self._ingest(_property_pack(tmp_path), renamed)

        assert renamed == {}
        assert all(mcp.entityUrn == PROP for mcp in server.emitted)
        assert len(sent) == 2
        assert "_reload" not in json.dumps(sent)

    @pytest.mark.parametrize(
        "owner_on_server", [True, False], ids=["on-server", "in-pack"]
    )
    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_live_collision_fails_without_renaming(
        self,
        mock_run: MagicMock,
        owner_on_server: bool,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
    ) -> None:
        owner = "urn:li:structuredProperty:demo_retention"
        entries = _property_pack(tmp_path)
        if owner_on_server:
            server.definitions[owner] = _definition(owner, "demo_retention")
        else:
            # The other property is created first, then this one collides.
            records = json.loads(entries[0].path.read_text())
            entries[0].path.write_text(
                json.dumps([_serialized_definition(owner, "demo_retention"), *records])
            )

        with pytest.raises(click.ClickException) as excinfo:
            self._ingest(entries)

        assert owner in excinfo.value.message
        assert "different qualified name" in excinfo.value.message
        assert all(mcp.entityUrn != PROP_COPY for mcp in server.emitted)
        mock_run.assert_not_called()
        if owner_on_server:
            # The server's definitions are read in batches, not one by one.
            assert any(owner in batch for batch in server.batch_reads)
            assert owner not in server.reads

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_copy_from_an_earlier_load_is_reused(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        # Loaded earlier by any caller, e.g. on another machine with no record.
        server.keys.add(PROP)
        server.soft_deleted.add(PROP)
        server.definitions[PROP_COPY] = _definition(PROP_COPY, "demo.retention_reload1")
        sent = _capture_sent(mock_run)
        renamed: Dict[str, str] = {}

        self._ingest(_property_pack(tmp_path), renamed)

        assert renamed == {PROP: PROP_COPY}
        assert server.emitted == []
        assert _at(sent, 1, 1, "aspect", "json", "properties", 0, "propertyUrn") == (
            PROP_COPY
        )
        # A reindex alone never frees the URN of a soft-deleted property.
        output = capsys.readouterr().out
        assert "soft-deleted earlier" in output
        assert "unload --hard" in output

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_hard_deleted_copy_is_skipped(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
    ) -> None:
        # A hard unload leaves no trace of either URN, only their fields.
        server.residual_fields.update({"demo_retention", "demo_retention_reload1"})
        renamed: Dict[str, str] = {}

        self._ingest(_property_pack(tmp_path), renamed)

        assert renamed == {PROP: f"{PROP}_reload2"}

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_no_rename_fails_with_guidance(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
    ) -> None:
        server.residual_fields.add("demo_retention")
        server.definitions[PROP_COPY] = _definition(PROP_COPY, "demo.retention_reload1")

        with pytest.raises(click.ClickException) as excinfo:
            self._ingest(_property_pack(tmp_path), rename=False)

        assert PROP in excinfo.value.message
        assert "SystemUpdate" in excinfo.value.message
        assert server.emitted == []
        mock_run.assert_not_called()

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_soft_deleted_property_is_loaded_under_a_new_urn(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        # The definition is still stored, but GMS rejects any write to it, and
        # the rejection names no search field.
        server.definitions[PROP] = _definition(PROP, "demo.retention")
        server.soft_deleted.add(PROP)
        renamed: Dict[str, str] = {}

        self._ingest(_property_pack(tmp_path), renamed)

        assert renamed == {PROP: PROP_COPY}
        assert [m.entityUrn for m in server.emitted] == [PROP_COPY]
        assert "soft-deleted earlier" in capsys.readouterr().out

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_soft_deleted_copy_is_not_reused(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
    ) -> None:
        # Both the original and its first copy were soft-unloaded; each keeps
        # its definition, and GMS rejects writes to either.
        server.definitions[PROP] = _definition(PROP, "demo.retention")
        server.definitions[PROP_COPY] = _definition(PROP_COPY, "demo.retention_reload1")
        server.soft_deleted.update({PROP, PROP_COPY})
        renamed: Dict[str, str] = {}

        self._ingest(_property_pack(tmp_path), renamed)

        assert renamed == {PROP: f"{PROP}_reload2"}
        assert [m.entityUrn for m in server.emitted] == [f"{PROP}_reload2"]

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_soft_deleted_property_without_rename_fails_with_guidance(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
    ) -> None:
        server.keys.add(PROP)
        server.soft_deleted.add(PROP)

        with pytest.raises(click.ClickException) as excinfo:
            self._ingest(_property_pack(tmp_path), rename=False)

        assert "soft-deleted" in excinfo.value.message
        assert server.emitted == []
        mock_run.assert_not_called()

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_pack_without_structured_properties_makes_no_property_calls(
        self,
        mock_run: MagicMock,
        server: FakePropertyServer,
        tmp_path: pathlib.Path,
    ) -> None:
        path = _write_json(
            tmp_path / "data.json", [_mcp(DATASET, "status", {"removed": False})]
        )

        self._ingest([IndexFileEntry(path)])

        assert server.reads == []
        assert server.emitted == []


class TestStructuredPropertyRenameFailure:
    @pytest.fixture(autouse=True)
    def _isolate(self, tmp_path: pathlib.Path) -> Iterator[None]:
        with (
            patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path / "loads")),
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server=SERVER_A),
            ),
        ):
            yield

    @patch("datahub.cli.datapack.loader._run_pipeline_for_file")
    def test_failed_retry_fails_the_load_cleanly(
        self, mock_run: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        server = FakePropertyServer()
        server.emit_errors = [
            _existing_field_error("demo_retention", "demo.retention"),
            OperationalError("boom", {"status": 500, "message": "server error"}),
        ]
        pack = DataPackInfo(
            name="demo", description="t", url="https://example.com/index.json"
        )

        with (
            patch("datahub.cli.datapack.loader.DataHubGraph", return_value=server),
            pytest.raises(click.ClickException) as excinfo,
        ):
            load_pack_into_datahub(pack, _property_pack(tmp_path))

        assert PROP_COPY in excinfo.value.message
        assert "server error" in excinfo.value.message
        record = get_load_record("demo")
        assert record is not None
        assert record.status == LoadStatus.FAILED
        assert record.server == SERVER_A
        mock_run.assert_not_called()

    def test_renames_are_recorded_per_server(self) -> None:
        pack = DataPackInfo(
            name="demo", description="t", url="https://example.com/index.json"
        )
        save_load_record(
            pack, "run-a", server=SERVER_A, renamed_properties={PROP: PROP_COPY}
        )
        save_load_record(pack, "run-b", server=SERVER_B)

        record = get_load_record("demo")
        assert record is not None
        by_run = {run.run_id: run for run in record.all_runs}
        assert by_run["run-a"].server == SERVER_A
        assert by_run["run-a"].renamed_properties == {PROP: PROP_COPY}
        assert by_run["run-b"].renamed_properties == {}

    @patch("datahub.cli.datapack.loader.ingest_datapack_file_entries")
    def test_reload_keeps_the_renames_of_the_reused_run(
        self, mock_ingest: MagicMock, tmp_path: pathlib.Path
    ) -> None:
        pack = DataPackInfo(
            name="demo", description="t", url="https://example.com/index.json"
        )
        save_load_record(
            pack, "run-a", server=SERVER_A, renamed_properties={PROP: PROP_COPY}
        )

        load_pack_into_datahub(
            pack, [IndexFileEntry(_write_json(tmp_path / "d.json", []))]
        )

        record = get_load_record("demo")
        assert record is not None
        assert [run.run_id for run in record.all_runs] == ["run-a"]
        assert record.renamed_properties == {PROP: PROP_COPY}


class TestStructuredPropertyDryRun:
    @pytest.fixture(autouse=True)
    def _isolate(self, tmp_path: pathlib.Path) -> Iterator[None]:
        with (
            patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path / "loads")),
            patch(
                "datahub.cli.datapack.loader.load_client_config",
                return_value=DatahubClientConfig(server=SERVER_A),
            ),
        ):
            yield

    @pytest.mark.parametrize("soft_deleted", [True, False])
    @pytest.mark.parametrize("rename", [True, False])
    @patch("datahub.cli.datapack.loader._resolve_refs_on_server")
    def test_reports_likely_renames_without_writing(
        self,
        mock_refs: MagicMock,
        rename: bool,
        soft_deleted: bool,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        server = FakePropertyServer()
        server.keys.add(PROP)
        if soft_deleted:
            # A soft-deleted property is always renamed: certain, not likely.
            server.soft_deleted.add(PROP)
        pack = DataPackInfo(
            name="demo", description="t", url="https://example.com/index.json"
        )
        entries = _property_pack(tmp_path)
        before = [e.path.read_text() for e in entries]

        with (
            patch(
                "datahub.cli.datapack.loader._probe_server",
                return_value=_ServerProbe(
                    reachable=True, graph=MagicMock(wraps=server)
                ),
            ),
            patch("datahub.cli.datapack.loader._run_pipeline_for_file") as mock_run,
        ):
            load_pack_into_datahub(
                pack,
                entries,
                dry_run=True,
                rename_colliding_properties=rename,
            )

        output = capsys.readouterr().out
        if soft_deleted:
            assert f"{PROP} was soft-deleted on this server" in output
            assert "If its search field" not in output
        else:
            assert f"{PROP} was removed from this server earlier" in output
        if rename:
            assert f"would be loaded as {PROP_COPY}" in output
        else:
            assert "the load would fail" in output
        assert server.emitted == []
        mock_run.assert_not_called()
        assert [e.path.read_text() for e in entries] == before
        assert get_load_record("demo") is None

    @pytest.mark.parametrize("rename", [True, False])
    @patch("datahub.cli.datapack.loader._resolve_refs_on_server")
    def test_soft_deleted_property_with_a_copy(
        self,
        mock_refs: MagicMock,
        rename: bool,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        server = FakePropertyServer()
        server.keys.add(PROP)
        server.soft_deleted.add(PROP)
        server.definitions[PROP_COPY] = _definition(PROP_COPY, "demo.retention_reload1")
        pack = DataPackInfo(
            name="demo", description="t", url="https://example.com/index.json"
        )

        with (
            patch(
                "datahub.cli.datapack.loader._probe_server",
                return_value=_ServerProbe(
                    reachable=True, graph=MagicMock(wraps=server)
                ),
            ),
            patch("datahub.cli.datapack.loader._run_pipeline_for_file"),
        ):
            load_pack_into_datahub(
                pack,
                _property_pack(tmp_path),
                dry_run=True,
                rename_colliding_properties=rename,
            )

        output = capsys.readouterr().out
        if rename:
            assert f"would be loaded as {PROP_COPY}, the copy" in output
        else:
            # Without renaming the copy is never used, and the failure is certain.
            assert f"{PROP} was soft-deleted on this server" in output
            assert "the load would fail" in output
            assert "if its search field" not in output
        assert server.emitted == []

    @patch("datahub.cli.datapack.loader._resolve_refs_on_server")
    def test_skips_properties_the_server_cannot_accept(
        self,
        mock_refs: MagicMock,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        server = FakePropertyServer()
        server.keys.add(PROP)
        server.soft_deleted.add(PROP)
        # The load drops definitions this server has no aspect for.
        specs = EntityAspectSpecs(entity_aspects={"structuredProperty": {"status"}})

        with (
            patch(
                "datahub.cli.datapack.loader._probe_server",
                return_value=_ServerProbe(
                    reachable=True, specs=specs, graph=MagicMock(wraps=server)
                ),
            ),
            patch("datahub.cli.datapack.loader._run_pipeline_for_file"),
        ):
            load_pack_into_datahub(
                DataPackInfo(
                    name="demo", description="t", url="https://example.com/index.json"
                ),
                _property_pack(tmp_path),
                dry_run=True,
            )

        output = capsys.readouterr().out
        assert "was removed from this server earlier" not in output
        assert "would be loaded as" not in output


@pytest.mark.parametrize(
    "version, value_type, es_field, expected",
    [
        pytest.param(None, None, "demo_retention", True, id="unversioned"),
        pytest.param(
            "1",
            "urn:li:dataType:datahub.string",
            "_versioned.demo_retention.1.string",
            True,
            id="same-type",
        ),
        pytest.param(
            "1",
            "urn:li:dataType:datahub.number",
            "_versioned.demo_retention.1.string",
            False,
            id="other-type",
        ),
        pytest.param(
            "1",
            None,
            "_versioned.demo_retention.1.string",
            True,
            id="type-unknown",
        ),
        pytest.param(
            "2",
            "urn:li:dataType:datahub.string",
            "_versioned.demo_retention.1.string",
            False,
            id="other-version",
        ),
    ],
)
def test_field_matches_versioned_fields_by_type(
    version: Optional[str], value_type: Optional[str], es_field: str, expected: bool
) -> None:
    assert _field_matches("demo.retention", version, value_type, es_field) is expected


class TestUrnRemapper:
    @staticmethod
    def _remap(value: object) -> object:
        rename = PropertyRename(
            old_urn=PROP,
            new_urn=PROP_COPY,
            old_qualified_name="demo.retention",
            new_qualified_name="demo.retention_reload1",
        )
        record = _mcp("urn:li:form:f", "formInfo", {"v": value})
        updated = UrnRemapper([rename]).remap_record(record)
        assert isinstance(updated, dict)
        return updated["aspect"]["json"]["v"]

    @pytest.mark.parametrize(
        "value, expected",
        [
            pytest.param(PROP, PROP_COPY, id="whole-value"),
            pytest.param(
                f"urn:li:schemaField:({PROP},x)",
                f"urn:li:schemaField:({PROP_COPY},x)",
                id="urn-component",
            ),
            pytest.param({PROP: 1}, {PROP_COPY: 1}, id="map-key"),
            pytest.param(
                "structuredProperties.demo.retention.keyword",
                "structuredProperties.demo.retention_reload1.keyword",
                id="filter-field-subfield",
            ),
        ],
    )
    def test_rewrites_exact_references(self, value: object, expected: object) -> None:
        assert self._remap(value) == expected

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(f"{PROP}%2Fx", id="encoded-suffix"),
            pytest.param(f"{PROP}:bar", id="colon-suffix"),
            pytest.param(f"{PROP}Days", id="longer-id"),
            pytest.param(f"urn:li:schemaField:({PROP}:bar,x)", id="longer-component"),
            pytest.param(f"see {PROP}", id="free-text"),
            pytest.param({f"{PROP}/x": 1}, id="near-miss-key"),
            pytest.param("structuredProperties.demo.retentionX", id="other-field"),
        ],
    )
    def test_leaves_near_misses_alone(self, value: object) -> None:
        assert self._remap(value) == value

    def test_rewrites_versioned_filter_field(self) -> None:
        rename = PropertyRename(
            old_urn=PROP,
            new_urn=PROP_COPY,
            old_qualified_name="demo.retention",
            new_qualified_name="demo.retention_reload1",
            version="1",
            value_type="urn:li:dataType:datahub.string",
        )
        old = "structuredProperties._versioned.demo_retention.1.string.keyword"
        record = _mcp("urn:li:dataHubView:v", "dataHubViewInfo", {"field": old})

        updated = UrnRemapper([rename]).remap_record(record)

        assert isinstance(updated, dict)
        assert updated["aspect"]["json"]["field"] == (
            "structuredProperties._versioned.demo_retention_reload1.1.string.keyword"
        )

    def test_rewrites_json_string_aspect_and_identity(self) -> None:
        rename = PropertyRename(
            old_urn=PROP,
            new_urn=PROP_COPY,
            old_qualified_name="demo.retention",
            new_qualified_name="demo.retention_reload1",
        )
        key = {
            **_mcp(PROP, "structuredPropertyKey", {}),
            "aspect": {
                "value": json.dumps({"id": "demo.retention"}),
                "contentType": "application/json",
            },
        }
        prompt = {
            **_mcp("urn:li:form:f", "formInfo", {}),
            "aspect": {
                "value": json.dumps({"prompts": [{"structuredPropertyUrn": PROP}]}),
                "contentType": "application/json",
            },
        }
        records: List[object] = [key, prompt]

        assert UrnRemapper([rename]).remap_records(records)

        new_key, new_prompt = records
        assert isinstance(new_key, dict) and isinstance(new_prompt, dict)
        assert new_key["entityUrn"] == PROP_COPY
        assert json.loads(new_key["aspect"]["value"]) == {
            "id": "demo.retention_reload1"
        }
        assert json.loads(new_prompt["aspect"]["value"]) == {
            "prompts": [{"structuredPropertyUrn": PROP_COPY}]
        }
        # The input records are not mutated.
        assert key["entityUrn"] == PROP
