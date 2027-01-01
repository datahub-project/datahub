"""Engine selection and the errors it produces when the choice is unusable."""

import pathlib
from importlib.metadata import metadata
from typing import Any, Dict
from unittest import mock

import pytest
from click.testing import CliRunner

from datahub.cli import lite_cli
from datahub.cli.lite_cli import DEFAULT_LITE_IMPL, lite
from datahub.configuration.common import ConfigurationError, DynamicTypedConfig
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.sink.file import write_metadata_file
from datahub.lite import lite_server
from datahub.lite.lite_registry import lite_registry
from datahub.lite.lite_util import LiteLocalConfig, get_datahub_lite
from datahub.lite.sql_backed_lite import SqlBackedLite
from datahub.metadata.schema_classes import DatasetPropertiesClass

DUCKDB_EXTRA = "duckdb"


def test_engines_are_registered() -> None:
    assert set(lite_registry.mapping) == {"sqlite", "duckdb", "lancedb"}
    assert DEFAULT_LITE_IMPL == "sqlite"


def test_missing_duckdb_dependency_names_an_extra_that_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Simulate what the registry records when `import duckdb` fails. Poking the
    # mapping directly is the only way to get there with duckdb installed;
    # monkeypatch restores it for the other tests.
    monkeypatch.setitem(
        lite_registry._mapping,
        "duckdb",
        ModuleNotFoundError("No module named 'duckdb'", name="duckdb"),
    )

    with pytest.raises(ConfigurationError) as exc_info:
        get_datahub_lite({"type": "duckdb", "config": {"file": "unused.duckdb"}})

    # The hint is only useful if the extra it names is real.
    assert f"acryl-datahub[{DUCKDB_EXTRA}]" in str(exc_info.value)
    assert DUCKDB_EXTRA in (metadata("acryl-datahub").get_all("Provides-Extra") or [])


def test_unknown_engine_in_config_lists_the_valid_ones() -> None:
    with pytest.raises(Exception) as exc_info:
        get_datahub_lite({"type": "mystery", "config": {"file": "unused.db"}})

    message = str(exc_info.value)
    assert "mystery" in message
    assert "sqlite" in message and "duckdb" in message


def test_init_rejects_an_unknown_engine_before_writing_config() -> None:
    result = CliRunner().invoke(lite, ["init", "--type", "mystery"])

    assert result.exit_code != 0
    assert "mystery" in result.output
    assert "sqlite" in result.output and "duckdb" in result.output


def test_switching_engines_with_init(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    # The default sqlite config has options that lancedb does not know.
    config_path = tmp_path / "datahubenv"
    config_path.write_text("gms: {server: http://gms.invalid:8080}")
    monkeypatch.setattr(lite_cli, "_lite_config_path", lambda: config_path)
    urn = "urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.events,PROD)"
    metadata_file = tmp_path / "metadata.json"
    write_metadata_file(
        metadata_file,
        [
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=DatasetPropertiesClass(name="events")
            )
        ],
    )
    store = str(tmp_path / "store")
    for args, expected in [
        (["init", "--type", "lancedb", "--file", store], store),
        (["import", str(metadata_file)], ""),
        (["search", "events"], urn),
        (["ls", "/databases/mysql/instances/default/datasets"], "events"),
        (["init", "--type", "sqlite", "--file", str(tmp_path / "lite.db")], "lite.db"),
    ]:
        result = CliRunner().invoke(lite, args, input="y\n")
        assert result.exit_code == 0, (args, result.output, result.exception)
        assert expected in result.output


def test_server_keeps_one_reader_open_if_threads_can_share_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    configured = {"type": "lancedb", "config": {"file": str(tmp_path / "store")}}
    monkeypatch.setattr(
        lite_cli, "get_lite_config", lambda: LiteLocalConfig.model_validate(configured)
    )
    monkeypatch.setattr(lite_server.app.state, "lite", None)
    writer = get_datahub_lite(configured)
    urns = [
        f"urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.{name},PROD)"
        for name in ("events", "orders")
    ]
    for urn in urns:
        writer.write(
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=DatasetPropertiesClass(name=urn)
            )
        )
        reader = lite_server.lite()
        # The open reader also sees what was written after it was opened.
        assert lite_server.entities_get(urn, None, reader)
    assert lite_server.lite() is reader
    assert isinstance(reader, SqlBackedLite) and reader.read_only
    writer.close()
    reader.close()


def test_server_opens_other_engines_for_every_request(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    monkeypatch.setattr(
        lite_cli,
        "get_lite_config",
        lambda: LiteLocalConfig(type="sqlite", config={"file": str(tmp_path / "db")}),
    )
    monkeypatch.setattr(lite_server.app.state, "lite", None)
    assert lite_server.lite() is not lite_server.lite()


def test_import_writes_to_the_configured_instance(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    # A DuckDB instance at a non-default path: if `import` fell back to the
    # sink's own defaults it would write a fresh sqlite file elsewhere, and
    # `lite ls` would report an empty store.
    configured = LiteLocalConfig(
        type="duckdb",
        config={"file": str(tmp_path / "configured.duckdb")},
        forward_to=DynamicTypedConfig(
            type="datahub-rest", config={"server": "http://gms.invalid:8080"}
        ),
    )
    monkeypatch.setattr(lite_cli, "get_lite_config", lambda: configured)

    captured: Dict[str, Any] = {}

    def fake_create(config_dict: Dict[str, Any], *args: Any, **kwargs: Any) -> Any:
        captured.update(config_dict)
        return mock.MagicMock()

    monkeypatch.setattr(Pipeline, "create", staticmethod(fake_create))

    result = CliRunner().invoke(lite, ["import", "--file", "unused.json"])

    assert result.exit_code == 0, result.output
    assert captured["sink"]["config"]["type"] == "duckdb"
    assert captured["sink"]["config"]["config"]["file"] == str(
        tmp_path / "configured.duckdb"
    )
    # An import is a local restore; it must not replay the file to the remote
    # sink just because the instance is configured to forward live writes.
    assert not captured["sink"]["config"].get("forward_to")
