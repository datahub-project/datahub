"""Integration test for the Azure Blob Storage (ABS) source.

Runs against the Floci Azure emulator (``floci/floci-az``) via the standard
``docker_compose_runner`` fixture. The source's native ``BlobServiceClient`` is
pointed at the emulator through an (Azurite-compatible) connection string — see
the ``connection_string`` override added to ``AzureConnectionConfig``. Blobs are
seeded with the Azure SDK (reusing the S3 suite's data tree) and ingestion runs
a full ``Pipeline``; output is compared to golden files (regenerate with
``--update-golden-files``).

This is net-new integration coverage: the ABS source previously had only
unit tests with a mocked SDK client and no golden.
"""

import json
import pathlib
import time
from typing import Any, Dict, List

import pytest
from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient, ContentSettings

from datahub.ingestion.run.pipeline import Pipeline
from datahub.testing import mce_helpers

pytestmark = pytest.mark.integration

test_resources_dir = pathlib.Path(__file__).parent
# S3 suite's data tree is reused so ABS structure mirrors the other object stores.
s3_data_dir = test_resources_dir.parent / "s3/test_data/local_system"

ACCOUNT = "devstoreaccount1"
CONTAINER = "test-container"
# Well-known Azurite dev account key; floci-az is Azurite-compatible. The
# BlobEndpoint override routes the SDK at the emulator's host port.
DEV_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
    "K1SZFPTOtr/KBHBeksoGMGw=="
)
CONNECTION_STRING = (
    "DefaultEndpointsProtocol=http;"
    f"AccountName={ACCOUNT};AccountKey={DEV_KEY};"
    f"BlobEndpoint=http://127.0.0.1:14577/{ACCOUNT};"
)
BLOB_BASE = f"https://{ACCOUNT}.blob.core.windows.net/{CONTAINER}"

IGNORE_PATHS = [
    r"root\[\d+\]\['aspect'\]\['json'\]\['lastUpdatedTimestamp'\]",
    r"root\[\d+\]\['aspect'\]\['json'\]\['timestampMillis'\]",
    r"root\[\d+\]\['aspect'\]\['json'\]\[\d+\]\['value'\]\['time'\]",
    r"root\[\d+\]\['aspect'\]\['json'\]\['(min|max)Partition'\]\['(created|lastModified)Time'\]",
    # Blob/container properties carry per-run etag + modification time.
    r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['(blob|container)_(last_modified|etag|creation_time)'\]",
    # Unstructured files carry their per-run ETag and upload times.
    r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['(version|etag)'\]",
    r"root\[\d+\]\['aspect'\]\['json'\]\['(created|lastModified)'\]\['time'\]",
]

# Curated multi-format files seeded under data/ for schema-inference coverage.
DATA_FILES = {
    "data/small.csv": "folder_a/folder_aa/folder_aaa/small.csv",
    "data/countries_json.json": "folder_a/folder_aa/folder_aaa/countries_json.json",
    "data/food_parquet.parquet": "folder_a/folder_aa/folder_aaa/food_parquet.parquet",
    "data/chord_progressions_avro.avro": "folder_a/folder_aa/folder_aaa/chord_progressions_avro.avro",
}
# A high-cardinality numeric dataset profiled on its own so the profiler emits
# real min/max/mean/median/stddev (for the numeric columns) alongside the
# distinct-value-frequency stats (for the low-cardinality categorical column).
PROFILE_BLOB = "profile/measurements.csv"
PROFILE_SOURCE = test_resources_dir.parent / "s3/test_data/profiling/measurements.csv"
# Two partitions seeded with a >1s gap so the (second-resolution) emulator gives
# them a strict order and the max-partition selection is deterministic.
PARTITION_FILES = [
    "sales/year=2021/month=jan/part1.json",
    "sales/year=2021/month=feb/part1.json",
]
PARTITION_SOURCE = "folder_a/folder_aa/folder_aaa/pokemon_abilities_json/year=2019/month=jan/part1.json"
# Media tree for the folders-only recipe.
MEDIA_BLOBS = ["media/audio/podcast.mp3", "media/videos/2024/clip.mp4"]
# Unstructured files live in their own container: the partitioned recipe's
# {table}/{partition}/{partition} include would otherwise pick them up.
DOCS_CONTAINER = "docs-container"
DOCS_BASE = f"https://{ACCOUNT}.blob.core.windows.net/{DOCS_CONTAINER}"
# name -> (content type, content language)
DOCS_BLOBS = {
    "filings/report.pdf": ("application/pdf", "en"),
    "filings/memo.docx": (None, None),
    "filings/mail.eml": (None, None),
    "filings/scan.unknownext": (None, None),
    "filings/2025/10-K_acme_2025.pdf": (None, "fr"),
    "filings/2025/10-Q_acme_2025.pdf": (None, None),
    "filings/deep/level2/level3/too_deep.pdf": (None, None),
    **{f"research/note_{i:02d}.pdf": (None, None) for i in range(12)},
    # Edge cases: reserved URN characters, non-ASCII and upper-case extensions,
    # an empty file, and a hidden file the default rules exclude.
    "filings/report (1).pdf": (None, None),
    "filings/Été 2025.PDF": (None, None),
    "filings/empty.txt": (None, None),
    "filings/.hidden.pdf": (None, None),
    "filings/notes#1?.pdf": (None, None),
    "filings/file[1].pdf": (None, None),
    "filings/file1.pdf": (None, None),
    "readme.txt": ("text/plain", "en"),
}

# Tables and documents side by side, read by one path spec.
LAKE_CONTAINER = "lake-container"
LAKE_BASE = f"https://{ACCOUNT}.blob.core.windows.net/{LAKE_CONTAINER}"
LAKE_TABLE_BLOBS = ["finance/sales/part1.csv", "finance/sales/part2.csv"]
LAKE_DOCUMENT_BLOBS = ["finance/policy.pdf", "finance/sales/memo.docx"]


def _svc() -> BlobServiceClient:
    return BlobServiceClient.from_connection_string(CONNECTION_STRING)


def _seed() -> None:
    cc = _svc().get_container_client(CONTAINER)
    try:
        cc.create_container()
    except ResourceExistsError:
        pass  # already exists on a reused emulator

    def upload(name: str, src_rel: str) -> None:
        with open(s3_data_dir / src_rel, "rb") as fh:
            cc.upload_blob(name=name, data=fh, overwrite=True)

    for dest, src in DATA_FILES.items():
        upload(dest, src)
    with open(PROFILE_SOURCE, "rb") as fh:
        cc.upload_blob(name=PROFILE_BLOB, data=fh, overwrite=True)
    for blob in MEDIA_BLOBS:
        upload(blob, "folder_a/folder_aa/folder_aaa/small.csv")
    for part in PARTITION_FILES:
        upload(part, PARTITION_SOURCE)
        time.sleep(1.1)  # strict, tie-free ordering for max-partition selection

    docs = _svc().get_container_client(DOCS_CONTAINER)
    try:
        docs.create_container()
    except ResourceExistsError:
        pass
    lake = _svc().get_container_client(LAKE_CONTAINER)
    try:
        lake.create_container()
    except ResourceExistsError:
        pass
    for name in LAKE_TABLE_BLOBS:
        with open(s3_data_dir / "folder_a/folder_aa/folder_aaa/small.csv", "rb") as fh:
            lake.upload_blob(name=name, data=fh, overwrite=True)
    for name in LAKE_DOCUMENT_BLOBS:
        lake.upload_blob(name=name, data=b"sample", overwrite=True)

    for name, (content_type, language) in DOCS_BLOBS.items():
        docs.upload_blob(
            name=name,
            data=b"" if name.endswith("empty.txt") else b"sample",
            overwrite=True,
            content_settings=ContentSettings(
                content_type=content_type, content_language=language
            ),
        )


def _azure_config(**overrides: Any) -> Dict[str, Any]:
    return {
        "account_name": ACCOUNT,
        "container_name": CONTAINER,
        "connection_string": CONNECTION_STRING,
        **overrides,
    }


def _run(config: Dict[str, Any], tmp_path: pathlib.Path, out: str) -> str:
    output = f"{tmp_path}/{out}"
    pipeline = Pipeline.create(
        {
            "run_id": "abs-test",
            "source": {"type": "abs", "config": config},
            "sink": {"type": "file", "config": {"filename": output}},
        }
    )
    pipeline.run()
    pipeline.raise_from_status()
    return output


def _check(pytestconfig: Any, output: str, golden: str) -> None:
    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=output,
        golden_path=test_resources_dir / golden,
        ignore_paths=IGNORE_PATHS,
    )


@pytest.fixture(scope="module")
def abs_emulator(docker_compose_runner):
    with docker_compose_runner(
        test_resources_dir / "docker-compose.yml",
        "abs",
        setup_command=["up -d --wait"],
    ):
        _seed()
        yield


@pytest.mark.integration
def test_abs_folder(abs_emulator, pytestconfig, tmp_path, mock_time):
    """Multi-format schema inference (csv/json/parquet/avro) over a blob folder."""
    config = {
        "path_specs": [{"include": f"{BLOB_BASE}/data/*.*"}],
        "azure_config": _azure_config(),
    }
    _check(
        pytestconfig,
        _run(config, tmp_path, "abs_folder_mces.json"),
        "abs_folder_mces_golden.json",
    )


@pytest.mark.integration
def test_abs_single_file(abs_emulator, pytestconfig, tmp_path, mock_time):
    """Ingest a single explicitly-addressed blob as one dataset."""
    config = {
        "path_specs": [{"include": f"{BLOB_BASE}/data/small.csv"}],
        "azure_config": _azure_config(),
    }
    _check(
        pytestconfig,
        _run(config, tmp_path, "abs_single_file_mces.json"),
        "abs_single_file_mces_golden.json",
    )


@pytest.mark.integration
def test_abs_partitioned(abs_emulator, pytestconfig, tmp_path, mock_time):
    """Partitioned folder → one table with {partition} templating from blob paths."""
    config = {
        "env": "UAT",
        "path_specs": [
            {
                "include": f"{BLOB_BASE}/{{table}}/{{partition[0]}}/{{partition[1]}}/*.*",
                "table_name": "{table}",
            }
        ],
        "azure_config": _azure_config(),
    }
    _check(
        pytestconfig,
        _run(config, tmp_path, "abs_partitioned_mces.json"),
        "abs_partitioned_mces_golden.json",
    )


@pytest.mark.integration
def test_abs_folders_only(abs_emulator, pytestconfig, tmp_path, mock_time):
    """emit_folders_only → container/folder entities without file datasets."""
    config = {
        "path_specs": [
            {"include": f"{BLOB_BASE}/media/*/*/", "emit_folders_only": True}
        ],
        "azure_config": _azure_config(),
    }
    _check(
        pytestconfig,
        _run(config, tmp_path, "abs_folders_only_mces.json"),
        "abs_folders_only_mces_golden.json",
    )


@pytest.mark.integration
def test_abs_blob_properties(abs_emulator, pytestconfig, tmp_path, mock_time):
    """Surface container + blob properties as DataHub properties.

    use_abs_blob_tags is intentionally NOT set: floci-az's get_blob_tags API
    returns a response the Azure SDK fails to decode (emulator fidelity gap); the
    blob-tags path is covered by the unit test
    tests/unit/abs/test_abs_source.py::test_get_abs_tags_emits_blob_tags.
    """
    config = {
        "path_specs": [{"include": f"{BLOB_BASE}/data/*.*"}],
        "azure_config": _azure_config(),
        "use_abs_container_properties": True,
        "use_abs_blob_properties": True,
    }
    _check(
        pytestconfig,
        _run(config, tmp_path, "abs_blob_properties_mces.json"),
        "abs_blob_properties_mces_golden.json",
    )


@pytest.mark.integration
def test_abs_profiling(abs_emulator, pytestconfig, tmp_path, mock_time):
    """Profile a blob read through the injected BlobServiceClient against the emulator.

    Exercises the pure-Python (pyarrow) data-lake profiler: numeric columns emit
    min/max/mean/median/stdev, the low-cardinality categorical column emits
    distinct-value frequencies, all in a datasetProfile aspect.
    """
    config = {
        "path_specs": [{"include": f"{BLOB_BASE}/{PROFILE_BLOB}"}],
        "azure_config": _azure_config(),
        "profiling": {
            "enabled": True,
            "include_field_null_count": True,
            "include_field_min_value": True,
            "include_field_max_value": True,
            "include_field_mean_value": True,
            "include_field_median_value": True,
            "include_field_stddev_value": True,
            "include_field_distinct_value_frequencies": True,
            "include_field_sample_values": True,
        },
    }
    _check(
        pytestconfig,
        _run(config, tmp_path, "abs_profiling_mces.json"),
        "abs_profiling_mces_golden.json",
    )


@pytest.mark.integration
def test_abs_unstructured(abs_emulator, pytestconfig, tmp_path, mock_time):
    """Every file under each matching folder becomes a File dataset, with folder
    statistics on the folder, a depth limit, an exclude, sampling over the cap,
    edge-case names, and the container itself as a second, nested corpus."""
    config = {
        "path_specs": [
            {
                "include": f"{DOCS_BASE}/*/",
                # The second exclude is percent-encoded, as copied from the portal.
                "exclude": [
                    f"{DOCS_BASE}/research/note_07.pdf",
                    f"{DOCS_BASE}/filings/report%20%281%29.pdf",
                    # Excludes are globs: [[] matches the literal bracket, so
                    # only file[1].pdf is excluded and file1.pdf is kept.
                    f"{DOCS_BASE}/filings/file[[]1].pdf",
                ],
                "unstructured": {
                    "enabled": True,
                    "max_depth": 2,
                    # filings/ holds exactly 10 files in scope; research/ holds
                    # 11, so only research/ is sampled.
                    "max_objects": 10,
                    "stats_patterns": ["*10-*"],
                },
            },
            {
                "include": f"{DOCS_BASE}/",
                "unstructured": {"enabled": True, "max_depth": 0},
            },
        ],
        "azure_config": _azure_config(container_name=DOCS_CONTAINER),
        "max_workers": 4,
    }
    _check(
        pytestconfig,
        _run(config, tmp_path, "abs_unstructured_mces.json"),
        "abs_unstructured_mces_golden.json",
    )


@pytest.mark.integration
def test_abs_tables_and_documents(abs_emulator, pytestconfig, tmp_path, mock_time):
    """One path spec: the CSV files form the sales table, and the PDF and Word
    files beside and above it become File datasets."""
    config = {
        "path_specs": [
            {
                "include": f"{LAKE_BASE}/finance/{{table}}/*.*",
                "unstructured": {"enabled": True},
            }
        ],
        "azure_config": _azure_config(container_name=LAKE_CONTAINER),
    }
    output = _run(config, tmp_path, "abs_tables_and_documents_mces.json")
    _check(pytestconfig, output, "abs_tables_and_documents_mces_golden.json")

    with open(output) as f:
        records = json.load(f)
    aspects: Dict[str, List[str]] = {}
    for r in records:
        if r.get("entityType") == "dataset":
            name = r["entityUrn"].split(",")[1]
            aspects.setdefault(name, []).append(r["aspectName"])
    assert sorted(aspects) == [
        f"{LAKE_CONTAINER}/finance/policy.pdf",
        f"{LAKE_CONTAINER}/finance/sales",
        f"{LAKE_CONTAINER}/finance/sales/memo.docx",
    ]
    assert "schemaMetadata" in aspects[f"{LAKE_CONTAINER}/finance/sales"]
    assert "subTypes" in aspects[f"{LAKE_CONTAINER}/finance/policy.pdf"]


STATEFUL_CONTAINER = "stateful-container"


def _stateful_run(tmp_path: pathlib.Path, run: int, max_objects: int) -> List[str]:
    """One stateful run; returns the URNs it soft-deleted."""
    output = tmp_path / f"stateful_{run}.json"
    pipeline = Pipeline.create(
        {
            "run_id": f"abs-stateful-{run}",
            "pipeline_name": "abs-unstructured-stateful",
            "source": {
                "type": "abs",
                "config": {
                    "path_specs": [
                        {
                            "include": f"https://{ACCOUNT}.blob.core.windows.net/{STATEFUL_CONTAINER}/docs/",
                            "unstructured": {
                                "enabled": True,
                                "max_objects": max_objects,
                            },
                        }
                    ],
                    "azure_config": _azure_config(container_name=STATEFUL_CONTAINER),
                    "stateful_ingestion": {
                        "enabled": True,
                        "remove_stale_metadata": True,
                        "fail_safe_threshold": 100.0,
                        "state_provider": {
                            "type": "file",
                            "config": {"filename": str(tmp_path / "state.json")},
                        },
                    },
                },
            },
            "sink": {"type": "file", "config": {"filename": str(output)}},
        }
    )
    pipeline.run()
    pipeline.raise_from_status()
    return [
        record["entityUrn"]
        for record in json.loads(output.read_text())
        if record.get("aspectName") == "status"
        and record["aspect"]["json"].get("removed") is True
    ]


@pytest.mark.integration
def test_abs_unstructured_sampling_never_soft_deletes_existing_files(
    abs_emulator, tmp_path
):
    """Lowering the cap leaves files out of the catalog run, but files an earlier
    run cataloged stay until they are deleted from storage."""
    container = _svc().get_container_client(STATEFUL_CONTAINER)
    try:
        container.create_container()
    except ResourceExistsError:
        pass
    for name in "abcde":
        container.upload_blob(name=f"docs/{name}.pdf", data=b"x", overwrite=True)

    assert _stateful_run(tmp_path, 1, max_objects=5) == []
    assert _stateful_run(tmp_path, 2, max_objects=2) == []

    container.delete_blob("docs/e.pdf")
    removed = _stateful_run(tmp_path, 3, max_objects=2)

    assert removed == [
        f"urn:li:dataset:(urn:li:dataPlatform:abs,{STATEFUL_CONTAINER}/docs/e.pdf,PROD)"
    ]
