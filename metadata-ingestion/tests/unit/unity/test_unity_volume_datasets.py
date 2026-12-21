from datetime import datetime, timezone
from io import BytesIO
from typing import Dict, Iterable, List, Optional
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from datahub.emitter import mce_builder
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.schema_inference.base import SchemaInferenceBase
from datahub.ingestion.source.unity.config import UnityCatalogSourceConfig
from datahub.ingestion.source.unity.proxy_types import (
    Catalog,
    ExternalTableReference,
    Schema,
    Volume,
    VolumeFile,
)
from datahub.ingestion.source.unity.source import UnityCatalogSource
from datahub.ingestion.source.unity.volume_datasets import (
    VolumeFileFormat,
    spec_may_hold,
    volume_file_format,
    volume_schema_inferrer,
)
from datahub.metadata.schema_classes import (
    ContainerClass,
    DatasetPropertiesClass,
    SchemaMetadataClass,
    SubTypesClass,
)

ROOT = "/Volumes/c/s/landing"
ORDERS_SPEC = {"include": f"{ROOT}/raw/{{table}}/*/*.*"}


@pytest.fixture(autouse=True)
def _mock_workspace_client() -> Iterable[None]:
    with patch("datahub.ingestion.source.unity.source.create_workspace_client"):
        yield


def _source(**extra: object) -> UnityCatalogSource:
    config = UnityCatalogSourceConfig.model_validate(
        {
            "token": "test_token",
            "workspace_url": "https://test.databricks.com",
            "warehouse_id": "test_warehouse",
            "include_hive_metastore": False,
            "include_volumes": True,
            "volume_path_specs": [ORDERS_SPEC],
            **extra,
        }
    )
    source = UnityCatalogSource.create(config, PipelineContext(run_id="test_run"))
    # The Files API cannot classify lineage paths unless a test says otherwise.
    source.unity_catalog_api_proxy.volume_path_is_directory = MagicMock(  # type: ignore[method-assign]
        return_value=None
    )
    return source


def _volume(browse_only: bool = False) -> Volume:
    catalog = Catalog(
        id="c",
        name="c",
        comment=None,
        owner=None,
        type=None,
    )
    schema = Schema(
        id=f"{catalog.id}.s", name="s", catalog=catalog, comment=None, owner=None
    )
    return Volume(
        id="c.s.landing",
        name="landing",
        comment=None,
        schema=schema,
        owner=None,
        volume_type="MANAGED",
        storage_location=None,
        volume_id=None,
        created_at=None,
        created_by=None,
        updated_at=None,
        updated_by=None,
        metastore_id=None,
        browse_only=browse_only,
        access_point=None,
        encryption_algorithm=None,
    )


def _file(path: str, size: int = 10, day: Optional[int] = None) -> VolumeFile:
    return VolumeFile(
        path=f"{ROOT}/{path}",
        size=size,
        last_modified=datetime(2026, 1, day, tzinfo=timezone.utc) if day else None,
    )


def _run(
    source: UnityCatalogSource, volume: Volume, files: List[VolumeFile]
) -> List[MetadataWorkUnit]:
    def _volume_files(volume, dir_allowed, failed_dirs=None):
        return iter(files)

    source.unity_catalog_api_proxy.volume_files = _volume_files  # type: ignore[assignment]
    return list(source.process_volume_datasets(volume))


def _aspects(wus: List[MetadataWorkUnit], urn: str, aspect_type: type) -> list:
    return [
        aspect
        for wu in wus
        if wu.get_urn() == urn
        and (aspect := wu.get_aspect_of_type(aspect_type)) is not None
    ]


def test_files_under_a_table_folder_become_one_dataset() -> None:
    source = _source()
    volume = _volume()
    wus = _run(
        source,
        volume,
        [
            _file("raw/orders/2025/a.parquet", size=5, day=1),
            _file("raw/orders/2026/b.parquet", size=7, day=3),
            _file("raw/readme.md"),
        ],
    )
    urn = source.gen_volume_dataset_urn(f"{ROOT}/raw/orders")
    assert {
        wu.get_urn() for wu in wus if wu.get_urn().startswith("urn:li:dataset")
    } == {urn}
    [props] = _aspects(wus, urn, DatasetPropertiesClass)
    assert props.name == "orders"
    assert props.qualifiedName == f"{ROOT}/raw/orders"
    assert props.customProperties == {
        "volume": "c.s.landing",
        "number_of_files": "2",
        "total_size": "12",
    }
    assert props.lastModified is not None
    assert props.lastModified.time == int(
        datetime(2026, 1, 3, tzinfo=timezone.utc).timestamp() * 1000
    )
    assert props.externalUrl and props.externalUrl.endswith("/volumes/c/s/landing")
    [subtypes] = _aspects(wus, urn, SubTypesClass)
    assert subtypes.typeNames == [DatasetSubTypes.DATABRICKS_VOLUME_DATA]
    assert source.report.volume_datasets.processed_entities


def test_dataset_nests_under_folder_containers() -> None:
    source = _source(volume_path_specs=[{"include": f"{ROOT}/a/b/{{table}}/*.csv"}])
    volume = _volume()
    wus = _run(source, volume, [_file("a/b/t1/x.csv"), _file("a/b/t2/y.csv")])
    folder_a = source.gen_volume_folder_key(volume, "a")
    folder_ab = source.gen_volume_folder_key(volume, "a/b")
    # Shared folders are emitted once although two datasets sit under them.
    assert source.report.num_volume_folders_emitted == 2
    folder_subtypes = [
        wu
        for wu in wus
        if (st := wu.get_aspect_of_type(SubTypesClass)) is not None
        and st.typeNames == [DatasetContainerSubTypes.FOLDER]
    ]
    assert {wu.get_urn() for wu in folder_subtypes} == {
        folder_a.as_urn(),
        folder_ab.as_urn(),
    }
    [parent] = _aspects(wus, folder_ab.as_urn(), ContainerClass)
    assert parent.container == folder_a.as_urn()
    urn = source.gen_volume_dataset_urn(f"{ROOT}/a/b/t1")
    [container] = _aspects(wus, urn, ContainerClass)
    assert container.container == folder_ab.as_urn()


def test_include_volume_folders_false_puts_dataset_under_volume() -> None:
    source = _source(include_volume_folders=False)
    volume = _volume()
    wus = _run(source, volume, [_file("raw/orders/2025/a.parquet")])
    urn = source.gen_volume_dataset_urn(f"{ROOT}/raw/orders")
    [container] = _aspects(wus, urn, ContainerClass)
    assert container.container == source.gen_volume_key(volume).as_urn()
    assert source.report.num_volume_folders_emitted == 0


def test_folder_key_follows_urn_lowercasing() -> None:
    source = _source()
    volume = _volume()
    with patch.object(mce_builder, "DATASET_URN_TO_LOWER", True):
        assert (
            source.gen_volume_folder_key(volume, "Raw").guid()
            == source.gen_volume_folder_key(volume, "raw").guid()
        )


def _lowercase_in_recipe(source: UnityCatalogSource) -> None:
    # The recipe flag alone, without the global DATASET_URN_TO_LOWER, as a
    # recipe with convert_urns_to_lowercase: true runs.
    source.ctx.pipeline_config = MagicMock()
    source.ctx.pipeline_config.source.config = {"convert_urns_to_lowercase": True}


def test_folder_key_follows_recipe_lowercasing() -> None:
    source = _source()
    _lowercase_in_recipe(source)
    volume = _volume()
    assert (
        source.gen_volume_folder_key(volume, "Raw").guid()
        == source.gen_volume_folder_key(volume, "raw").guid()
    )


def test_folders_differing_by_case_are_one_dataset_when_recipe_lowercases() -> None:
    source = _source(volume_path_specs=[{"include": f"{ROOT}/{{table}}/*.csv"}])
    _lowercase_in_recipe(source)
    wus = _run(source, _volume(), [_file("Orders/x.csv"), _file("orders/y.csv")])
    [props] = [
        aspect
        for wu in wus
        if (aspect := wu.get_aspect_of_type(DatasetPropertiesClass)) is not None
    ]
    assert props.customProperties["number_of_files"] == "2"


def test_walk_skips_hidden_and_excluded_folders() -> None:
    source = _source(
        volume_path_specs=[
            {
                "include": f"{ROOT}/raw/{{table}}/**",
                "allow_double_stars": True,
                "exclude": [f"{ROOT}/raw/*/tmp/**", f"{ROOT}/raw/*"],
            }
        ]
    )
    allowed: Dict[str, bool] = {}

    def _volume_files(volume, dir_allowed, failed_dirs=None):
        for directory in (
            f"{ROOT}/raw/orders",
            f"{ROOT}/raw/orders/_delta_log",
            f"{ROOT}/raw/orders/.tmp",
            f"{ROOT}/raw/orders/tmp",
            f"{ROOT}/raw/orders/2025",
        ):
            allowed[directory] = dir_allowed(directory)
        return iter([])

    source.unity_catalog_api_proxy.volume_files = _volume_files  # type: ignore[assignment]
    list(source.process_volume_datasets(_volume()))
    assert allowed == {
        f"{ROOT}/raw/orders": True,
        f"{ROOT}/raw/orders/_delta_log": False,
        f"{ROOT}/raw/orders/.tmp": False,
        f"{ROOT}/raw/orders/tmp": False,
        # Matches `raw/*` as a folder, but no file below it does.
        f"{ROOT}/raw/orders/2025": True,
    }


def test_volume_without_matching_spec_is_not_listed() -> None:
    source = _source(
        volume_path_specs=[{"include": "/Volumes/c/s/other/{table}/*.csv"}]
    )
    with patch.object(source.unity_catalog_api_proxy, "volume_files") as listing:
        assert list(source.process_volume_datasets(_volume())) == []
    listing.assert_not_called()


def test_browse_only_volume_is_not_listed() -> None:
    source = _source()
    with patch.object(source.unity_catalog_api_proxy, "volume_files") as listing:
        assert list(source.process_volume_datasets(_volume(browse_only=True))) == []
    listing.assert_not_called()
    assert source.report.warnings


def test_dataset_with_too_long_urn_is_skipped() -> None:
    source = _source(volume_path_specs=[{"include": f"{ROOT}/{{table}}/*.csv"}])
    long_name = "t" * 520
    wus = _run(source, _volume(), [_file(f"{long_name}/x.csv"), _file("ok/y.csv")])
    dataset_urns = {
        wu.get_urn() for wu in wus if wu.get_urn().startswith("urn:li:dataset")
    }
    assert dataset_urns == {source.gen_volume_dataset_urn(f"{ROOT}/ok")}
    assert source.report.num_volume_datasets_urn_too_long == 1


def test_one_failing_dataset_does_not_stop_the_others() -> None:
    source = _source(volume_path_specs=[{"include": f"{ROOT}/{{table}}/*.csv"}])
    original = source._volume_external_url

    def _flaky(volume: Volume) -> str:
        if not getattr(_flaky, "called", False):
            _flaky.called = True  # type: ignore[attr-defined]
            raise RuntimeError("boom")
        return original(volume)

    source._volume_external_url = _flaky  # type: ignore[method-assign]
    wus = _run(source, _volume(), [_file("a/x.csv"), _file("b/y.csv")])
    assert (
        len({wu.get_urn() for wu in wus if "DatasetProperties" in str(wu.metadata)})
        >= 1
    )
    assert source.report.failures


def _parquet_bytes() -> bytes:
    buf = BytesIO()
    pq.write_table(pa.table({"id": [1], "name": ["a"]}), buf)
    return buf.getvalue()


@pytest.mark.parametrize(
    "file_name, contents, expected_fields",
    [
        ("x.csv", b"id,name\n1,a\n", {"id", "name"}),
        ("x.parquet", _parquet_bytes(), {"id", "name"}),
        ("x.json", b'[{"id": 1, "name": "a"}]', {"id", "name"}),
        ("x.jsonl", b'{"id": 1, "name": "a"}\n', {"id", "name"}),
    ],
)
def test_schema_inferred_from_latest_file(
    file_name: str, contents: bytes, expected_fields: set
) -> None:
    source = _source(include_volume_dataset_schemas=True)
    downloads: Dict[str, int] = {}

    def _download(path: str, max_bytes: int) -> bytes:
        downloads[path] = max_bytes
        return contents

    source.unity_catalog_api_proxy.download_volume_file = _download  # type: ignore[assignment]
    wus = _run(
        source,
        _volume(),
        [
            _file(f"raw/orders/2025/old_{file_name}", day=1),
            _file(f"raw/orders/2026/{file_name}", day=2),
        ],
    )
    assert list(downloads) == [f"{ROOT}/raw/orders/2026/{file_name}"]
    urn = source.gen_volume_dataset_urn(f"{ROOT}/raw/orders")
    [schema] = _aspects(wus, urn, SchemaMetadataClass)
    assert {f.fieldPath.split(".")[-1] for f in schema.fields} >= expected_fields
    assert source.report.num_volume_dataset_schemas_inferred == 1


@pytest.mark.parametrize(
    "file_name, size, download, counter",
    [
        ("x.csv.gz", 10, b"", "num_volume_dataset_schema_skipped"),
        ("x.csv", 10**9, b"", "num_volume_dataset_schema_skipped"),
        ("x.csv", 10, None, "num_volume_dataset_schema_skipped"),
        ("x.csv", 10, b"", "num_volume_dataset_schema_skipped"),
        ("x.parquet", 10, b"not parquet", "num_volume_dataset_schema_failed"),
    ],
)
def test_schema_not_inferred(
    file_name: str, size: int, download: Optional[bytes], counter: str
) -> None:
    source = _source(include_volume_dataset_schemas=True)
    source.unity_catalog_api_proxy.download_volume_file = (  # type: ignore[assignment]
        lambda path, max_bytes: download
    )
    wus = _run(source, _volume(), [_file(f"raw/orders/2025/{file_name}", size=size)])
    urn = source.gen_volume_dataset_urn(f"{ROOT}/raw/orders")
    assert _aspects(wus, urn, DatasetPropertiesClass)
    assert not _aspects(wus, urn, SchemaMetadataClass)
    assert getattr(source.report, counter) == 1


def test_missing_schema_extra_stops_downloads() -> None:
    source = _source(
        include_volume_dataset_schemas=True,
        volume_path_specs=[{"include": f"{ROOT}/{{table}}/*.*"}],
    )
    downloads: List[str] = []

    def _download(path: str, max_bytes: int) -> bytes:
        downloads.append(path)
        return b'{"id": 1}\n'

    source.unity_catalog_api_proxy.download_volume_file = _download  # type: ignore[assignment]
    real_inferrer = volume_schema_inferrer

    def _inferrer(file_format: VolumeFileFormat, max_rows: int) -> SchemaInferenceBase:
        if file_format == VolumeFileFormat.CSV:
            raise ImportError("tableschema")
        return real_inferrer(file_format, max_rows)

    with patch(
        "datahub.ingestion.source.unity.source.volume_schema_inferrer",
        side_effect=_inferrer,
    ):
        _run(
            source,
            _volume(),
            [_file("a/x.csv"), _file("b/y.csv"), _file("c/z.jsonl")],
        )
    # Only the format whose extra is missing stops downloading.
    assert downloads == [f"{ROOT}/c/z.jsonl"]
    assert source.report.num_volume_dataset_schema_failed == 2
    assert [w for w in source.report.warnings if "extra" in str(w.title)]


@pytest.mark.parametrize(
    "failed_dir, complete",
    [
        (f"{ROOT}/raw/orders/2026", False),
        (f"{ROOT}/raw", False),
        (f"{ROOT}/raw/customers", True),
    ],
)
def test_partial_listing_omits_stats_and_schema_of_affected_datasets(
    failed_dir: str, complete: bool
) -> None:
    source = _source(include_volume_dataset_schemas=True)
    source.unity_catalog_api_proxy.download_volume_file = (  # type: ignore[assignment]
        lambda path, max_bytes: b"id,name\n1,a\n"
    )

    def _volume_files(volume, dir_allowed, failed_dirs):
        failed_dirs.add(failed_dir)
        yield _file("raw/orders/2025/a.csv", day=1)

    source.unity_catalog_api_proxy.volume_files = _volume_files  # type: ignore[assignment]
    wus = list(source.process_volume_datasets(_volume()))
    urn = source.gen_volume_dataset_urn(f"{ROOT}/raw/orders")
    [props] = _aspects(wus, urn, DatasetPropertiesClass)
    assert ("number_of_files" in props.customProperties) == complete
    assert (props.lastModified is not None) == complete
    assert bool(_aspects(wus, urn, SchemaMetadataClass)) == complete
    assert source.report.num_volume_dataset_schema_skipped == (0 if complete else 1)


def test_folders_differing_by_case_are_one_dataset_when_urns_lowercased() -> None:
    source = _source(volume_path_specs=[{"include": f"{ROOT}/{{table}}/*.csv"}])
    with patch.object(mce_builder, "DATASET_URN_TO_LOWER", True):
        wus = _run(source, _volume(), [_file("Orders/x.csv"), _file("orders/y.csv")])
        urn = source.gen_volume_dataset_urn(f"{ROOT}/orders")
    [props] = _aspects(wus, urn, DatasetPropertiesClass)
    assert props.customProperties["number_of_files"] == "2"


@pytest.mark.parametrize(
    "spec",
    [
        {"include": f"{ROOT}/raw/{{table}}"},
        {"include": f"{ROOT}/raw/{{table}}/**", "allow_double_stars": True},
        {
            "include": f"{ROOT}/raw/{{table}}/*/*.parquet",
            "tables_filter_pattern": {"allow": ["^orders$"]},
        },
    ],
)
def test_specs_that_dir_allowed_rejects_still_cover_the_volume(spec: dict) -> None:
    source = _source(volume_path_specs=[spec])
    seen_dirs: List[str] = []

    def _volume_files(volume, dir_allowed, failed_dirs=None):
        for directory in (
            f"{ROOT}/raw",
            f"{ROOT}/raw/orders",
            f"{ROOT}/raw/orders/2025",
        ):
            if dir_allowed(directory):
                seen_dirs.append(directory)
        yield _file("raw/orders/2025/a.parquet")

    source.unity_catalog_api_proxy.volume_files = _volume_files  # type: ignore[assignment]
    wus = list(source.process_volume_datasets(_volume()))
    assert len(seen_dirs) == 3
    urn = source.gen_volume_dataset_urn(f"{ROOT}/raw/orders")
    assert _aspects(wus, urn, DatasetPropertiesClass)


def test_spec_may_hold_prunes_other_folders() -> None:
    spec = PathSpec(include=f"{ROOT}/raw/{{table}}/*.csv")
    assert spec_may_hold(spec, f"{ROOT}/")
    assert spec_may_hold(spec, f"{ROOT}/raw/orders")
    assert not spec_may_hold(spec, f"{ROOT}/tmp")
    assert not spec_may_hold(spec, f"{ROOT}/raw/orders/2025")
    assert not spec_may_hold(spec, "/Volumes/c/s/other/")


@pytest.mark.parametrize(
    "path, expected",
    [
        ("/a/b.PARQUET", VolumeFileFormat.PARQUET),
        ("/a/b.jsonl", VolumeFileFormat.JSONL),
        ("/a/b.csv.gz", None),
        ("/a/b", None),
        ("/a/b.xlsx", None),
    ],
)
def test_volume_file_format(path: str, expected: Optional[VolumeFileFormat]) -> None:
    assert volume_file_format(path) == expected


@pytest.mark.parametrize(
    "path, expected_table",
    [
        (f"{ROOT}/raw/orders/2025/a.parquet", f"{ROOT}/raw/orders"),
        (f"dbfs:{ROOT}/raw/orders/2025/a.parquet", f"{ROOT}/raw/orders"),
        (f"{ROOT}/raw/orders", f"{ROOT}/raw/orders"),
        (f"{ROOT}/raw/orders/", f"{ROOT}/raw/orders"),
        (f"{ROOT}/raw/orders/{{2025,2026}}", f"{ROOT}/raw/orders"),
        (f"{ROOT}/raw/a,b/2025/x.parquet", f"{ROOT}/raw/a,b"),
        (f"{ROOT}/raw/orders/2025/x.txt", None),
        (f"{ROOT}/other/orders/2025/a.parquet", None),
        (f"{ROOT}/raw", None),
        ("/Volumes/c/s", None),
        ("/tmp/c/s/landing/raw/orders", None),
    ],
)
def test_lineage_path_resolves_to_volume_dataset(
    path: str, expected_table: Optional[str]
) -> None:
    source = _source()
    expected = source.gen_volume_dataset_urn(expected_table) if expected_table else None
    assert source._resolve_volume_lineage_path(path) == expected


_RECURSIVE_SPEC = {"include": f"{ROOT}/raw/{{table}}/**", "allow_double_stars": True}


@pytest.mark.parametrize(
    "spec, path, is_directory, expected_table",
    [
        # The Files API says what the path is.
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025", True, f"{ROOT}/raw/orders"),
        # Spark writes folders named like files.
        (
            _RECURSIVE_SPEC,
            f"{ROOT}/raw/orders.parquet",
            True,
            f"{ROOT}/raw/orders.parquet",
        ),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/README", False, None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025/x.txt", False, None),
        (
            {"include": f"{ROOT}/raw/{{table}}/*/*.parquet"},
            f"{ROOT}/raw/orders/2025/x.csv",
            False,
            None,
        ),
        # A folder whose files the spec all excludes holds no dataset.
        (
            {**_RECURSIVE_SPEC, "exclude": [f"{ROOT}/raw/*/tmp/**"]},
            f"{ROOT}/raw/orders/tmp",
            True,
            None,
        ),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/_delta_log", True, None),
        # When it cannot, the path spec decides, erring towards a file.
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025", None, f"{ROOT}/raw/orders"),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025/x.txt", None, None),
        (
            {"include": f"{ROOT}/raw/{{table}}"},
            f"{ROOT}/raw/orders/2025.01",
            None,
            f"{ROOT}/raw/orders",
        ),
    ],
)
def test_lineage_path_kind(
    spec: dict, path: str, is_directory: Optional[bool], expected_table: Optional[str]
) -> None:
    source = _source(volume_path_specs=[spec])
    source.unity_catalog_api_proxy.volume_path_is_directory = MagicMock(  # type: ignore[method-assign]
        return_value=is_directory
    )
    expected = source.gen_volume_dataset_urn(expected_table) if expected_table else None
    assert source._resolve_volume_lineage_path(path) == expected
    assert source.report.num_external_upstreams_volume_kind_guessed == (
        1 if is_directory is None else 0
    )


def test_lineage_path_kind_is_looked_up_once() -> None:
    source = _source(volume_path_specs=[_RECURSIVE_SPEC])
    lookup = MagicMock(return_value=True)
    source.unity_catalog_api_proxy.volume_path_is_directory = lookup  # type: ignore[method-assign]
    for _ in range(2):
        source._resolve_volume_lineage_path(f"{ROOT}/raw/orders/2025")
    assert lookup.call_count == 1


_FIXED_SPEC = {"include": f"{ROOT}/raw/{{table}}/*/*.parquet"}


@pytest.mark.parametrize(
    "spec, path, expected_table",
    [
        # A file above a fixed-depth include's file level.
        (_FIXED_SPEC, f"{ROOT}/raw/orders.parquet", None),
        (_FIXED_SPEC, f"{ROOT}/raw/orders/2025", f"{ROOT}/raw/orders"),
        (_FIXED_SPEC, f"{ROOT}/raw/orders/2025.01", f"{ROOT}/raw/orders"),
    ],
)
def test_guessed_lineage_path_kind_follows_its_name(
    spec: dict, path: str, expected_table: Optional[str]
) -> None:
    source = _source(volume_path_specs=[spec])
    source.unity_catalog_api_proxy.volume_path_is_directory = MagicMock(  # type: ignore[method-assign]
        return_value=None
    )
    expected = source.gen_volume_dataset_urn(expected_table) if expected_table else None
    assert source._resolve_volume_lineage_path(path) == expected


_PARTITIONED_SPEC = {"include": f"{ROOT}/raw/{{table}}/year=*/*.parquet"}
_RECURSIVE_SPEC_FILES = {
    "include": f"{ROOT}/raw/{{table}}/**/*.parquet",
    "allow_double_stars": True,
}


@pytest.mark.parametrize(
    "spec, path, expected_table",
    [
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/*", f"{ROOT}/raw/orders"),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025/*.json", f"{ROOT}/raw/orders"),
        (_PARTITIONED_SPEC, f"{ROOT}/raw/orders/*", f"{ROOT}/raw/orders"),
        (
            _PARTITIONED_SPEC,
            f"{ROOT}/raw/orders/year=*/*.parquet",
            f"{ROOT}/raw/orders",
        ),
        (
            _RECURSIVE_SPEC,
            f"{ROOT}/raw/orders/year={{2025,2026}}",
            f"{ROOT}/raw/orders",
        ),
        # Only a literal format can be judged.
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025/*.*", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/report.*", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/*.gz", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/*.{{json.gz,csv}}", None),
        (
            _RECURSIVE_SPEC,
            f"{ROOT}/raw/orders/part-{{0,1}}.parquet",
            f"{ROOT}/raw/orders",
        ),
        (
            {
                **_RECURSIVE_SPEC,
                "enable_compression": True,
                "default_extension": "parquet",
            },
            f"{ROOT}/raw/orders/*.gzip",
            None,
        ),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025/*.json.gz", f"{ROOT}/raw/orders"),
        # Names files the spec does not ingest.
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/*.tx?", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/*.{{txt,log}}", None),
        (_PARTITIONED_SPEC, f"{ROOT}/raw/orders/*/*.c[s]v", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/*.txt", None),
        (_PARTITIONED_SPEC, f"{ROOT}/raw/orders/year=*/*.csv", None),
        # PathSpec makes each file under `{table}/**/*.parquet` its own table,
        # so a glob over them names no one dataset.
        (_RECURSIVE_SPEC_FILES, f"{ROOT}/raw/orders/*/*.parquet", None),
        # A file glob counts only as a file name the spec would ingest; a
        # read it cannot place (wrong depth, a pattern the include does not
        # spell out) gets no upstream rather than a guessed one.
        (_PARTITIONED_SPEC, f"{ROOT}/raw/orders/*/*.parquet", None),
        (_PARTITIONED_SPEC, f"{ROOT}/raw/orders/*.parquet", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/2025/*.[pP]arquet", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/_*.parquet", None),
        (
            {**_RECURSIVE_SPEC, "exclude": [f"{ROOT}/raw/*/tmp_*/**"]},
            f"{ROOT}/raw/orders/tmp_*/x.parquet",
            None,
        ),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders/_tmp*", None),
        # The glob's own later segments still count.
        (
            {**_RECURSIVE_SPEC, "exclude": [f"{ROOT}/raw/*/*/tmp/**"]},
            f"{ROOT}/raw/orders/*/tmp",
            None,
        ),
        # At or above the table folder.
        (_RECURSIVE_SPEC, f"{ROOT}/raw/*", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/*/2025", None),
        (_RECURSIVE_SPEC, f"{ROOT}/raw/orders_{{v1,v2}}/2025", None),
    ],
)
def test_glob_lineage_path_folds_only_below_the_table(
    spec: dict, path: str, expected_table: Optional[str]
) -> None:
    source = _source(volume_path_specs=[spec])
    lookup = MagicMock(return_value=None)
    source.unity_catalog_api_proxy.volume_path_is_directory = lookup  # type: ignore[method-assign]
    expected = source.gen_volume_dataset_urn(expected_table) if expected_table else None
    assert source._resolve_volume_lineage_path(path) == expected
    # One lookup, unreported: whether the glob is in fact a literal name.
    lookup.assert_called_once_with(path, report_failure=False)


def test_glob_with_patterned_extension_is_not_claimed_by_a_broader_spec() -> None:
    source = _source(
        volume_path_specs=[
            {"include": f"{ROOT}/raw/{{table}}/*.parquet"},
            {
                "include": f"{ROOT}/{{table}}/**",
                "allow_double_stars": True,
                "default_extension": "parquet",
            },
        ]
    )
    assert (
        source._resolve_volume_lineage_path(f"{ROOT}/raw/orders/*.[pP]arquet") is None
    )


def test_glob_owned_by_an_earlier_spec_is_not_claimed_by_a_later_one() -> None:
    # The first spec ingests each file as its own table, so the glob names no
    # one dataset; the second spec must not take it.
    source = _source(
        volume_path_specs=[
            {
                "include": f"{ROOT}/raw/{{table}}/**/*.parquet",
                "allow_double_stars": True,
            },
            _RECURSIVE_SPEC,
        ]
    )
    assert source._resolve_volume_lineage_path(f"{ROOT}/raw/orders/*.parquet") is None


@pytest.mark.parametrize("is_directory", [False, True])
def test_existing_path_with_glob_characters_is_read_literally(
    is_directory: bool,
) -> None:
    source = _source(volume_path_specs=[_RECURSIVE_SPEC])
    source.unity_catalog_api_proxy.volume_path_is_directory = MagicMock(  # type: ignore[method-assign]
        return_value=is_directory
    )
    path = f"{ROOT}/raw/orders[v2]/2025/a.parquet"
    assert source._resolve_volume_lineage_path(path) == source.gen_volume_dataset_urn(
        f"{ROOT}/raw/orders[v2]"
    )
    assert source.report.num_external_upstreams_volume_kind_guessed == 0


def test_guessed_lineage_path_is_counted_once() -> None:
    source = _source(
        volume_path_specs=[
            _RECURSIVE_SPEC,
            {"include": f"{ROOT}/{{table}}/**", "allow_double_stars": True},
        ]
    )
    source.unity_catalog_api_proxy.volume_path_is_directory = MagicMock(  # type: ignore[method-assign]
        return_value=None
    )
    for _ in range(2):
        source._resolve_volume_lineage_path(f"{ROOT}/raw/orders/2025/x.txt")
    assert source.report.num_external_upstreams_volume_kind_guessed == 1


@pytest.mark.parametrize(
    "spec, path",
    [
        # A folder at the file level of a fixed-depth include holds nothing
        # the spec ingests.
        ({"include": f"{ROOT}/raw/{{table}}/*.parquet"}, f"{ROOT}/raw/orders/sub"),
        ({"include": f"{ROOT}/raw/{{table}}/*.parquet"}, f"{ROOT}/raw/orders/x.csv"),
        ({"include": f"{ROOT}/raw/{{table}}/*"}, f"{ROOT}/raw/orders/README"),
        # Outside the include altogether.
        (_RECURSIVE_SPEC, f"{ROOT}/other/orders/2025"),
    ],
)
def test_lineage_path_the_spec_cannot_hold_is_not_looked_up(
    spec: dict, path: str
) -> None:
    source = _source(volume_path_specs=[spec])
    lookup = MagicMock(return_value=True)
    source.unity_catalog_api_proxy.volume_path_is_directory = lookup  # type: ignore[method-assign]
    assert source._resolve_volume_lineage_path(path) is None
    lookup.assert_not_called()


@pytest.mark.parametrize(
    "extra",
    [
        {"volume_pattern": {"deny": ["c.s.landing"]}},
        {"schema_pattern": {"deny": ["c.s"]}},
        {"catalog_pattern": {"deny": ["c"]}},
        {"catalogs": ["other"]},
    ],
)
def test_lineage_path_in_filtered_volume_is_unmatched(extra: dict) -> None:
    source = _source(**extra)
    assert (
        source._resolve_volume_lineage_path(f"{ROOT}/raw/orders/2025/a.parquet") is None
    )


def test_table_lineage_points_at_volume_dataset() -> None:
    source = _source()
    table = MagicMock(upstreams={}, upstream_notebooks={})
    table.external_upstreams = {
        ExternalTableReference(
            path=f"{ROOT}/raw/orders/2025/a.parquet",
            has_permission=True,
            name=None,
            type=None,
            storage_location=None,
        ),
        ExternalTableReference(
            path=f"{ROOT}/raw/orders/2026/b.parquet",
            has_permission=True,
            name=None,
            type=None,
            storage_location=None,
        ),
        ExternalTableReference(
            path=f"{ROOT}/unmatched/b.parquet",
            has_permission=True,
            name=None,
            type=None,
            storage_location=None,
        ),
    }
    lineage = source._generate_lineage_aspect("urn:li:dataset:x", table)
    assert lineage is not None
    assert [u.dataset for u in lineage.upstreams] == [
        source.gen_volume_dataset_urn(f"{ROOT}/raw/orders")
    ]
    assert source.report.num_external_upstreams_volume_resolved == 1
    assert source.report.num_external_upstreams_volume_unmatched == 1


def test_lineage_paths_differing_by_case_are_one_upstream_when_recipe_lowercases() -> (
    None
):
    source = _source()
    _lowercase_in_recipe(source)
    table = MagicMock(upstreams={}, upstream_notebooks={})
    table.external_upstreams = {
        ExternalTableReference(
            path=f"{ROOT}/raw/{folder}/2025/a.parquet",
            has_permission=True,
            name=None,
            type=None,
            storage_location=None,
        )
        for folder in ("orders", "Orders")
    }
    lineage = source._generate_lineage_aspect("urn:li:dataset:x", table)
    assert lineage is not None
    assert len(lineage.upstreams) == 1
    assert source.report.num_external_upstreams_volume_resolved == 1


def test_listing_failure_under_other_case_marks_merged_dataset_incomplete() -> None:
    source = _source(volume_path_specs=[{"include": f"{ROOT}/{{table}}/*/*.csv"}])

    def _volume_files(volume, dir_allowed, failed_dirs):
        failed_dirs.add(f"{ROOT}/ORDERS/2026")
        yield _file("orders/2025/a.csv", day=1)

    source.unity_catalog_api_proxy.volume_files = _volume_files  # type: ignore[assignment]
    with patch.object(mce_builder, "DATASET_URN_TO_LOWER", True):
        wus = list(source.process_volume_datasets(_volume()))
        urn = source.gen_volume_dataset_urn(f"{ROOT}/orders")
    [props] = _aspects(wus, urn, DatasetPropertiesClass)
    assert "number_of_files" not in props.customProperties
