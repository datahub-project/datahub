"""Loading one pack on DataHub Cloud and open source: Cloud-only files, the
pre-flight checks that run before the first write, and failure reporting."""

import json
import pathlib
import re
from typing import Dict, Iterator, List, Optional, Tuple, Union
from unittest.mock import MagicMock, patch

import click
import pytest
from requests_mock import Mocker

from datahub.cli.datapack.loader import (
    CLOUD_FILES_FIELD,
    IndexFileEntry,
    ServerKind,
    _check_referential_integrity,
    _FilePreparation,
    _prepare_file,
    _resolve_index_file,
    _run_pipeline_for_file,
    _ServerProbe,
    _ServerRefCheck,
    _split_by_schema,
    get_load_record,
    ingest_datapack_file_entries,
    load_pack_into_datahub,
    summarize_sink_failures,
)
from datahub.cli.datapack.models import DataPackInfo
from datahub.cli.datapack.property_renames import PropertyRename, UrnRemapper
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs
from datahub.utilities.lossy_collections import LossyList

SERVER = "http://localhost:8080"
DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,db.events,PROD)"
# An invented entity type standing in for one only DataHub Cloud registers.
CLOUD_TYPE = "exampleCloudEntity"
CLOUD_URN = f"urn:li:{CLOUD_TYPE}:check-1"
STAMP = {"time": 0, "actor": "urn:li:corpuser:datahub"}

SPECS = EntityAspectSpecs(
    entity_aspects={
        "dataset": {"status", "datasetProperties"},
        "incident": {"incidentInfo"},
        "corpuser": {"corpUserKey"},
        "structuredProperty": {"propertyDefinition"},
        "dataType": {"dataTypeInfo"},
        "entityType": {"entityTypeInfo"},
    }
)


def _mcp(urn: str, aspect_name: str, body: Dict[str, object]) -> Dict[str, object]:
    return {
        "entityType": urn.split(":")[2],
        "entityUrn": urn,
        "changeType": "UPSERT",
        "aspectName": aspect_name,
        "aspect": {"json": body},
    }


def _incident(
    incident_type: str = "FRESHNESS", source_urn: Optional[str] = None
) -> Dict[str, object]:
    body: Dict[str, object] = {
        "type": incident_type,
        "entities": [DATASET],
        "status": {"state": "ACTIVE", "lastUpdated": STAMP},
        "created": STAMP,
    }
    if source_urn:
        body["source"] = {"type": "ASSERTION_FAILURE", "sourceUrn": source_urn}
    return _mcp("urn:li:incident:i1", "incidentInfo", body)


def _write(path: pathlib.Path, content: object) -> pathlib.Path:
    path.write_text(json.dumps(content))
    return path


def _pack() -> DataPackInfo:
    return DataPackInfo(name="demo", description="t", url="https://x/index.json")


@pytest.fixture(autouse=True)
def _isolated_dirs(tmp_path: pathlib.Path) -> Iterator[None]:
    with (
        patch("datahub.cli.datapack.loader.LOADS_DIR", str(tmp_path / "loads")),
        patch("datahub.cli.datapack.loader.CACHE_DIR", str(tmp_path / "cache")),
        patch(
            "datahub.cli.datapack.loader.load_client_config",
            return_value=DatahubClientConfig(server=SERVER),
        ),
    ):
        yield


def _base_and_cloud(tmp_path: pathlib.Path) -> List[IndexFileEntry]:
    base = _write(
        tmp_path / "03-data.json", [_mcp(DATASET, "status", {"removed": False})]
    )
    cloud = _write(
        tmp_path / "05-cloud.json", [_mcp(CLOUD_URN, "exampleCloudInfo", {})]
    )
    return [
        IndexFileEntry(base, source_name="03-data.json"),
        IndexFileEntry(
            cloud,
            wait_for_completion=True,
            source_name="05-cloud.json",
            requires_cloud=True,
        ),
    ]


class TestCloudFilesIndex:
    def test_cloud_files_are_invisible_to_the_old_reader(
        self, tmp_path: pathlib.Path
    ) -> None:
        index: Dict[str, List[Union[str, Dict[str, object]]]] = {
            "files": ["01-defs.json", {"path": "03-data.json"}],
            # Cloud files load in the order listed, like the base files.
            CLOUD_FILES_FIELD: [
                {"path": "05-cloud-definitions.json", "wait_for_completion": True},
                {"path": "05-cloud.json", "wait_for_completion": True},
            ],
        }
        for name in (
            "01-defs.json",
            "03-data.json",
            "05-cloud-definitions.json",
            "05-cloud.json",
        ):
            _write(tmp_path / name, [])
        index_path = _write(tmp_path / "index.json", index)

        entries = _resolve_index_file(
            index_path,
            DataPackInfo(name="p", description="t", url=f"file://{index_path}"),
            no_cache=False,
        ).entries

        assert [(e.display_name, e.requires_cloud) for e in entries] == [
            ("01-defs.json", False),
            ("03-data.json", False),
            ("05-cloud-definitions.json", True),
            ("05-cloud.json", True),
        ]
        assert entries[2].wait_for_completion and entries[3].wait_for_completion
        # Released CLIs read only "files", as a name or {path, ...}.
        old_reader_view = [
            item if isinstance(item, str) else item["path"] for item in index["files"]
        ]
        assert old_reader_view == ["01-defs.json", "03-data.json"]

    def test_file_listed_twice_is_rejected(self, tmp_path: pathlib.Path) -> None:
        _write(tmp_path / "a.json", [])
        index_path = _write(
            tmp_path / "index.json",
            {"files": ["a.json"], CLOUD_FILES_FIELD: ["a.json"]},
        )

        with pytest.raises(click.ClickException, match="more than once"):
            _resolve_index_file(
                index_path,
                DataPackInfo(name="p", description="t", url=f"file://{index_path}"),
                no_cache=False,
            )

    def test_malformed_entry_is_rejected(self, tmp_path: pathlib.Path) -> None:
        _write(tmp_path / "a.json", [])
        index_path = _write(
            tmp_path / "index.json",
            {"files": ["a.json", {"file": "03-data.json"}]},
        )

        with pytest.raises(click.ClickException, match="03-data.json"):
            _resolve_index_file(
                index_path,
                DataPackInfo(name="p", description="t", url=f"file://{index_path}"),
                no_cache=False,
            )


@patch("datahub.cli.datapack.loader._check_referential_integrity", return_value=[])
@patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=None)
@patch("datahub.cli.datapack.loader._run_pipeline_for_file")
class TestCloudFilesOnLoad:
    @pytest.mark.parametrize(
        "kind", [ServerKind.OPEN_SOURCE, ServerKind.UNKNOWN], ids=["oss", "unknown"]
    )
    def test_cloud_files_skipped_unless_cloud(
        self,
        mock_run: MagicMock,
        mock_specs: MagicMock,
        mock_refs: MagicMock,
        kind: ServerKind,
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        entries = _base_and_cloud(tmp_path)
        with patch("datahub.cli.datapack.loader.detect_server_kind", return_value=kind):
            ingest_datapack_file_entries(_pack(), entries, "run-1", server=SERVER)

        assert [c.args[0] for c in mock_run.call_args_list] == [entries[0].path]
        # The skipped file is not read by the pre-flight either.
        assert mock_refs.call_args.args[0] == [entries[0]]
        assert "Skipping 05-cloud.json: it is for DataHub Cloud only" in (
            capsys.readouterr().out
        )

    def test_cloud_files_load_last_on_cloud(
        self,
        mock_run: MagicMock,
        mock_specs: MagicMock,
        mock_refs: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        entries = _base_and_cloud(tmp_path)
        with patch(
            "datahub.cli.datapack.loader.detect_server_kind",
            return_value=ServerKind.CLOUD,
        ):
            ingest_datapack_file_entries(_pack(), entries, "run-1", server=SERVER)

        assert [
            (c.args[0], c.kwargs["wait_for_completion"])
            for c in mock_run.call_args_list
        ] == [(entries[0].path, False), (entries[1].path, True)]

    def test_server_kind_is_not_read_without_cloud_files(
        self,
        mock_run: MagicMock,
        mock_specs: MagicMock,
        mock_refs: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        entries = _base_and_cloud(tmp_path)[:1]
        with patch("datahub.cli.datapack.loader.detect_server_kind") as detect:
            ingest_datapack_file_entries(_pack(), entries, "run-1", server=SERVER)

        detect.assert_not_called()
        assert mock_run.call_count == 1


class TestSchemaDownshift:
    def test_unknown_entity_types_are_dropped_with_counts(self) -> None:
        records: List[object] = [
            _mcp(DATASET, "status", {"removed": False}),
            _mcp(CLOUD_URN, "exampleCloudInfo", {}),
            _mcp(f"urn:li:{CLOUD_TYPE}:check-2", "status", {}),
            _mcp(DATASET, "exampleCloudAspect", {}),
            # MCE records carry no entityType and are left to the parse check.
            {"proposedSnapshot": {}},
        ]

        split = _split_by_schema(records, SPECS)

        assert split.kept == [records[0], records[4]]
        assert split.unknown_entity_types == {CLOUD_TYPE: 2}
        assert split.skipped_counts == {"dataset/exampleCloudAspect": 1}
        assert split.dropped == 3

    def test_entity_types_match_case_insensitively(self) -> None:
        # GMS resolves "corpUser" to the registered "corpuser".
        record = {
            "entityType": "corpUser",
            "entityUrn": "urn:li:corpUser:pk.alice",
            "changeType": "UPSERT",
            "aspectName": "corpUserKey",
            "aspect": {"json": {"username": "pk.alice"}},
        }

        split = _split_by_schema([record], SPECS)

        assert split.kept == [record]
        assert split.dropped == 0


@patch("datahub.cli.datapack.loader._run_pipeline_for_file")
@patch("datahub.cli.datapack.loader._create_property_definitions")
@patch("datahub.cli.datapack.loader._fetch_entity_aspect_specs", return_value=SPECS)
class TestPreflight:
    def _load(self, path: pathlib.Path) -> None:
        load_pack_into_datahub(
            _pack(), [IndexFileEntry(path, source_name="03-data.json")]
        )

    @pytest.mark.parametrize(
        "bad_record, expected",
        [
            pytest.param(
                _incident(source_urn=CLOUD_URN),
                ("urn:li:incident:i1", "incidentInfo", CLOUD_URN),
                id="reference-to-unregistered-type",
            ),
            pytest.param(
                _mcp(
                    "urn:li:structuredProperty:tier",
                    "propertyDefinition",
                    {
                        "qualifiedName": "tier",
                        "valueType": "urn:li:dataType:datahub.string",
                        "entityTypes": [
                            "urn:li:entityType:datahub.dataset",
                            f"urn:li:entityType:datahub.{CLOUD_TYPE}",
                        ],
                    },
                ),
                (
                    "urn:li:structuredProperty:tier",
                    "propertyDefinition",
                    f"urn:li:entityType:datahub.{CLOUD_TYPE}",
                ),
                id="unregistered-entity-type-entity",
            ),
            pytest.param(
                _incident(incident_type="EXAMPLE_CLOUD_VALUE"),
                ("urn:li:incident:i1", "incidentInfo", "EXAMPLE_CLOUD_VALUE"),
                id="unknown-enum-value",
            ),
        ],
    )
    def test_bad_record_fails_before_anything_is_written(
        self,
        mock_specs: MagicMock,
        mock_create: MagicMock,
        mock_run: MagicMock,
        bad_record: Dict[str, object],
        expected: Tuple[str, ...],
        tmp_path: pathlib.Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        path = _write(
            tmp_path / "data.json",
            [_mcp(DATASET, "status", {"removed": False}), bad_record],
        )

        with pytest.raises(click.ClickException, match="nothing was written"):
            self._load(path)

        (reported,) = [
            line
            for line in capsys.readouterr().err.splitlines()
            if "03-data.json record 1 " in line
        ]
        assert all(token in reported for token in expected)
        assert get_load_record("demo") is None
        mock_create.assert_not_called()
        mock_run.assert_not_called()

    def test_dropped_records_and_registered_references_pass(
        self,
        mock_specs: MagicMock,
        mock_create: MagicMock,
        mock_run: MagicMock,
        tmp_path: pathlib.Path,
    ) -> None:
        path = _write(
            tmp_path / "data.json",
            [
                _incident(source_urn=DATASET),
                # Dropped before the check: an unregistered aspect, and a record
                # of an unregistered entity type, may reference Cloud entities.
                _mcp(DATASET, "exampleCloudAspect", {"monitor": CLOUD_URN}),
                _mcp(CLOUD_URN, "exampleCloudInfo", {"entity": DATASET}),
                # GMS resolves "corpUser" to the registered "corpuser".
                _mcp(
                    DATASET,
                    "status",
                    {
                        "removed": False,
                        "lastModified": {
                            "time": 1,
                            "actor": "urn:li:corpUser:restEmitter",
                        },
                    },
                ),
            ],
        )

        self._load(path)

        assert mock_run.call_count == 1
        record = get_load_record("demo")
        assert record is not None and record.status.value == "complete"


class TestDryRun:
    def test_reports_skips_drops_and_stopping_problems(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        data = _write(
            tmp_path / "data.json",
            [
                _mcp(DATASET, "status", {"removed": False}),
                _mcp(CLOUD_URN, "exampleCloudInfo", {}),
                _incident(source_urn=CLOUD_URN),
                _incident(incident_type="EXAMPLE_CLOUD_VALUE"),
            ],
        )
        cloud = _write(tmp_path / "cloud.json", [])
        entries = [
            IndexFileEntry(data, source_name="03-data.json"),
            IndexFileEntry(cloud, source_name="05-cloud.json", requires_cloud=True),
        ]
        probe = _ServerProbe(reachable=True, specs=SPECS, kind=ServerKind.OPEN_SOURCE)

        with (
            patch("datahub.cli.datapack.loader._probe_server", return_value=probe),
            patch(
                "datahub.cli.datapack.loader._resolve_refs_on_server",
                return_value=_ServerRefCheck(dangling={}, resolved=0),
            ),
            patch("datahub.cli.datapack.loader._run_pipeline_for_file") as mock_run,
            pytest.raises(click.ClickException, match="would stop before writing"),
        ):
            load_pack_into_datahub(_pack(), entries, dry_run=True)

        out = capsys.readouterr().out
        assert "Skipping 05-cloud.json: it is for DataHub Cloud only" in out
        assert f"{CLOUD_TYPE} (entity type not registered on the server): 1" in out
        assert "1 records reference an entity type the server does not register" in out
        assert "record 2 (urn:li:incident:i1, incidentInfo)" in out
        assert "1 records cannot be parsed by this CLI" in out
        assert "record 3 (urn:li:incident:i1, incidentInfo)" in out
        assert "(1 Cloud-only files skipped)" in out
        mock_run.assert_not_called()
        assert get_load_record("demo") is None

    def test_fails_when_every_file_is_cloud_only_like_the_load(
        self, tmp_path: pathlib.Path
    ) -> None:
        cloud = _write(tmp_path / "cloud.json", [_mcp(DATASET, "status", {})])
        entries = [
            IndexFileEntry(cloud, source_name="05-cloud.json", requires_cloud=True)
        ]
        probe = _ServerProbe(reachable=True, specs=SPECS, kind=ServerKind.OPEN_SOURCE)

        with (
            patch("datahub.cli.datapack.loader._probe_server", return_value=probe),
            pytest.raises(click.ClickException, match="DataHub Cloud only"),
        ):
            load_pack_into_datahub(_pack(), entries, dry_run=True)


class TestSinkFailureSummary:
    def test_identical_batch_errors_collapse_into_one(self) -> None:
        message = (
            "Invalid format for aspect: incident\n Cause: ERROR :: /source/sourceUrn :: "
            f'"Provided urn {CLOUD_URN}" is invalid: Failed to find entity with name '
            f"{CLOUD_TYPE} in EntityRegistry\n"
        )
        failures: LossyList[Dict[str, object]] = LossyList(max_elements=10)
        for i in range(52):
            failures.append(
                {
                    "error": f"Unable to emit metadata to DataHub GMS: {message}",
                    "info": {"message": message, "urn": f"urn:li:dataset:{i}"},
                }
            )

        (rejection,) = summarize_sink_failures(failures)

        assert rejection.reported_records == 52
        assert "\n" not in rejection.message
        assert rejection.hint == f"rejected reference: {CLOUD_URN}"

    def test_distinct_errors_are_kept_apart(self) -> None:
        failures = [
            {"error": "e", "info": {"message": "Failed to find entity with name x"}},
            {"error": "e", "info": {"message": "/type :: not an enum symbol"}},
        ]

        rejections = summarize_sink_failures(failures)

        assert [r.reported_records for r in rejections] == [1, 1]
        assert rejections[0].hint == "the server does not register entity type 'x'"
        assert rejections[1].hint is None


FAKE_GMS = "http://fake-gms:8080"
PROP = "urn:li:structuredProperty:demo.retention"
PROP_COPY = f"{PROP}_reload1"


def _sent_aspects(requests_mock: Mocker) -> Dict[str, Dict[str, object]]:
    """Aspect name -> {value, systemMetadata} of every OpenAPI write."""
    sent: Dict[str, Dict[str, object]] = {}
    for request in requests_mock.request_history:
        if request.method == "POST" and "/openapi/v3/entity/" in request.url:
            for item in request.json():
                sent.update({k: v for k, v in item.items() if k != "urn"})
    return sent


class TestRecordsPassThroughUnchanged:
    """Fields and aspects this CLI's model lacks reach the server."""

    @pytest.fixture(autouse=True)
    def _fake_gms(self, requests_mock: Mocker) -> None:
        requests_mock.get(f"{FAKE_GMS}/config", json={"noCode": "true"})
        requests_mock.post(re.compile(f"{FAKE_GMS}/openapi/v3/entity/.*"), json=[])
        requests_mock.post(f"{FAKE_GMS}/entities?action=ingest", json={})

    def _load(self, tmp_path: pathlib.Path, records: List[object]) -> None:
        entry = IndexFileEntry(_write(tmp_path / "data.json", records))
        work = tmp_path / "work"
        work.mkdir()
        preparation = _FilePreparation(
            specs=EntityAspectSpecs(
                entity_aspects={
                    "dataset": {
                        "datasetProperties",
                        "structuredProperties",
                        "certification",
                        "exampleNewAspect",
                    },
                    "incident": {"incidentInfo"},
                }
            ),
            delta_ms=500,
            writer="urn:li:corpuser:loader",
            remapper=UrnRemapper(
                [
                    PropertyRename(
                        PROP, PROP_COPY, "demo.retention", "demo.retention_reload1"
                    )
                ]
            ),
        )
        path = _prepare_file(entry, preparation, work)
        _run_pipeline_for_file(
            path,
            "run-1",
            {"server": FAKE_GMS, "endpoint": "openapi", "mode": "async_batch"},
        )

    def test_unknown_fields_and_aspects_survive_every_rewrite(
        self, requests_mock: Mocker, tmp_path: pathlib.Path
    ) -> None:
        stale = {"runId": "old-run", "properties": {"telemetryTraceId": "t"}}
        records: List[object] = [
            {
                **_mcp(
                    DATASET,
                    "datasetProperties",
                    {
                        "name": "events",
                        "lastModified": {"time": 1_000},
                        "exampleNewField": {"nested": [1, 2]},
                    },
                ),
                "systemMetadata": stale,
            },
            _mcp(
                DATASET,
                "structuredProperties",
                {
                    "properties": [
                        {
                            "propertyUrn": PROP,
                            "values": [{"string": "1y"}],
                            "exampleNewField": True,
                        }
                    ]
                },
            ),
            _mcp(
                DATASET,
                "certification",
                {
                    "lastModified": {"time": 1_000, "actor": "urn:li:corpuser:x"},
                    "exampleNewField": "kept",
                },
            ),
            _mcp(DATASET, "exampleNewAspect", {"score": 3}),
        ]

        self._load(tmp_path, records)

        sent = _sent_aspects(requests_mock)
        assert sent["datasetProperties"]["value"] == {
            "name": "events",
            "lastModified": {"time": 1_500},
            "exampleNewField": {"nested": [1, 2]},
        }
        system_metadata = sent["datasetProperties"]["systemMetadata"]
        assert isinstance(system_metadata, dict)
        assert system_metadata["runId"] == "run-1"
        assert "telemetryTraceId" not in system_metadata.get("properties", {})
        assert sent["structuredProperties"]["value"] == {
            "properties": [
                {
                    "propertyUrn": PROP_COPY,
                    "values": [{"string": "1y"}],
                    "exampleNewField": True,
                }
            ]
        }
        assert sent["certification"]["value"] == {
            "lastModified": {"time": 1_500, "actor": "urn:li:corpuser:loader"},
            "exampleNewField": "kept",
        }
        assert sent["exampleNewAspect"]["value"] == {"score": 3}

    def test_unparseable_record_is_sent_unchanged(
        self, requests_mock: Mocker, tmp_path: pathlib.Path
    ) -> None:
        record = _incident(incident_type="EXAMPLE_CLOUD_VALUE")

        self._load(tmp_path, [record])

        sent_value = _sent_aspects(requests_mock)["incidentInfo"]["value"]
        assert isinstance(sent_value, dict)
        assert sent_value["type"] == "EXAMPLE_CLOUD_VALUE"
        assert sent_value["entities"] == [DATASET]

    def test_mce_files_still_load(
        self, requests_mock: Mocker, tmp_path: pathlib.Path
    ) -> None:
        mce = {
            "proposedSnapshot": {
                "com.linkedin.pegasus2avro.metadata.snapshot.DatasetSnapshot": {
                    "urn": DATASET,
                    "aspects": [
                        {"com.linkedin.pegasus2avro.common.Status": {"removed": False}}
                    ],
                }
            }
        }

        self._load(tmp_path, [mce])

        assert _sent_aspects(requests_mock)["status"]["value"] == {"removed": False}


class TestPreflightOnUnmodeledContent:
    def test_unmodeled_fields_are_reported_not_fatal(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        path = _write(
            tmp_path / "data.json",
            [_mcp(DATASET, "status", {"removed": False, "exampleNewField": 1})],
        )

        _check_referential_integrity([IndexFileEntry(path)], specs=SPECS)

        out = capsys.readouterr().out
        assert "1 records carry fields this CLI does not model" in out
        assert "status/exampleNewField" in out

    def test_null_optional_fields_are_not_reported_as_unmodeled(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        path = _write(
            tmp_path / "data.json",
            [
                _mcp(
                    DATASET,
                    "datasetProperties",
                    {"name": "events", "description": None},
                )
            ],
        )

        _check_referential_integrity([IndexFileEntry(path)], specs=SPECS)

        assert "does not model" not in capsys.readouterr().out

    def test_unparseable_record_is_sent_as_is_only_in_cloud_files(
        self, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bad = _write(
            tmp_path / "cloud.json", [_incident(incident_type="EXAMPLE_CLOUD_VALUE")]
        )

        _check_referential_integrity(
            [IndexFileEntry(bad, source_name="05-cloud.json", requires_cloud=True)],
            specs=SPECS,
        )
        assert "cannot validate 1 records" in capsys.readouterr().err

        with pytest.raises(click.ClickException, match="nothing was written"):
            _check_referential_integrity([IndexFileEntry(bad)], specs=SPECS)
