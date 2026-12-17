import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Type
from unittest.mock import MagicMock, PropertyMock, create_autospec, patch

import pytest
from botocore.exceptions import ClientError, ConnectionClosedError, ParamValidationError
from mypy_boto3_s3 import S3Client

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.aws.s3_boto_utils import (
    list_folders_path,
    list_objects_recursive_path,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.s3.source import S3Source
from datahub.ingestion.source.schema_inference import avro, csv_tsv, json, parquet
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    GlobalTagsClass,
    SchemaMetadataClass,
)
from tests.unit.conftest import aspects_by_urn, log_messages, single_aspect
from tests.unit.s3.conftest import (
    AWS_CONFIG,
    CSV_BODY,
    dataset_urns,
    make_s3_source,
    make_table_data,
)

# Every test runs inside mock_aws so a stray listing can never reach real AWS.
pytestmark = pytest.mark.usefixtures("s3")

GCS_ENDPOINT_AWS_CONFIG = {
    **AWS_CONFIG,
    "aws_endpoint_url": "https://storage.googleapis.com",
}


# --------------------------------------------------------------------------- #
# Local files
# --------------------------------------------------------------------------- #


def test_local_files_under_one_table_folder_become_one_dataset(
    tmp_path: Path,
) -> None:
    """All files under one {table} folder aggregate into a single dataset whose
    file count and size cover every file, with the schema read from one."""
    table_dir = tmp_path / "data" / "events"
    table_dir.mkdir(parents=True)
    (table_dir / "part-1.csv").write_text(CSV_BODY)
    (table_dir / "part-2.csv").write_text(CSV_BODY + "5,6\n")

    source = make_s3_source(
        {"include": f"{tmp_path}/data/{{table}}/*.csv", "table_name": "{table}"}
    )
    aspects = aspects_by_urn(source.get_workunits_internal())

    urns = dataset_urns(aspects)
    assert len(urns) == 1
    assert urns[0].endswith("data/events,PROD)")
    props = single_aspect(aspects[urns[0]], DatasetPropertiesClass)
    assert props.customProperties["number_of_files"] == "2"
    assert props.customProperties["size_in_bytes"] == str(
        len(CSV_BODY) + len(CSV_BODY) + 4
    )
    schema = single_aspect(aspects[urns[0]], SchemaMetadataClass)
    assert sorted(f.fieldPath for f in schema.fields) == ["a", "b"]


def test_local_single_file_path_is_scanned_as_one_dataset(tmp_path: Path) -> None:
    csv = tmp_path / "only.csv"
    csv.write_text(CSV_BODY)

    source = make_s3_source({"include": str(csv)})
    aspects = aspects_by_urn(source.get_workunits_internal())

    urns = dataset_urns(aspects)
    assert len(urns) == 1
    assert urns[0].endswith("only.csv,PROD)")


# --------------------------------------------------------------------------- #
# Simple (non-templated) S3 paths
# --------------------------------------------------------------------------- #


def test_simple_s3_path_emits_one_dataset_per_file_with_file_stats(
    s3_client: S3Client,
) -> None:
    """Without a {table} marker every matching object is its own dataset, files
    not matching the include glob are ignored, and per-file stats are recorded
    because simple paths never sample."""
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/a.csv", Body=CSV_BODY)
    s3_client.put_object(Bucket="bkt", Key="data/b.csv", Body=CSV_BODY)
    s3_client.put_object(Bucket="bkt", Key="data/ignored.txt", Body="x")

    source = make_s3_source({"include": "s3://bkt/data/*.csv"}, aws_config=AWS_CONFIG)
    aspects = aspects_by_urn(source.get_workunits_internal())

    urns = dataset_urns(aspects)
    assert [u.split(",")[1] for u in urns] == ["bkt/data/a.csv", "bkt/data/b.csv"]
    props = single_aspect(aspects[urns[0]], DatasetPropertiesClass)
    assert props.customProperties["number_of_files"] == "1"
    assert props.customProperties["size_in_bytes"] == str(len(CSV_BODY))


def test_s3_content_type_overrides_extension_for_inference(
    s3_client: S3Client,
) -> None:
    """With use_s3_content_type the object's Content-Type decides the parser,
    so a .dat object served as text/csv still yields a schema."""
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(
        Bucket="bkt", Key="data/export.dat", Body=CSV_BODY, ContentType="text/csv"
    )

    source = make_s3_source(
        {"include": "s3://bkt/data/*.*"},
        aws_config=AWS_CONFIG,
        use_s3_content_type=True,
    )
    aspects = aspects_by_urn(source.get_workunits_internal())

    urns = dataset_urns(aspects)
    assert len(urns) == 1
    schema = single_aspect(aspects[urns[0]], SchemaMetadataClass)
    assert sorted(f.fieldPath for f in schema.fields) == ["a", "b"]


@pytest.mark.parametrize(
    "content_type, extension, inferrer_type",
    [
        ("application/vnd.apache.parquet", ".csv", parquet.ParquetInferrer),
        ("text/tab-separated-values", ".csv", csv_tsv.TsvInferrer),
        ("application/json", ".csv", json.JsonInferrer),
        ("application/avro", ".csv", avro.AvroInferrer),
        (None, ".jsonl", json.JsonInferrer),
        (None, ".tsv", csv_tsv.TsvInferrer),
        (None, ".avro", avro.AvroInferrer),
        (None, ".xml", type(None)),
    ],
)
def test_inferrer_selection_prefers_content_type(
    content_type: Optional[str], extension: str, inferrer_type: Type[Any]
) -> None:
    """A known Content-Type wins over the file extension; without one the
    extension decides, and an unsupported extension has no inferrer."""
    source = make_s3_source({"include": "s3://bkt/data/*.csv"}, aws_config=AWS_CONFIG)

    assert isinstance(source._get_inferrer(extension, content_type), inferrer_type)


def test_unreadable_file_yields_no_schema_but_a_warning(s3_client: S3Client) -> None:
    """A parse failure inside the inferrer is reported, not raised, and the
    dataset is still emitted with an empty schema."""
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/bad.parquet", Body=b"not parquet")

    source = make_s3_source(
        {"include": "s3://bkt/data/*.parquet"},
        aws_config=AWS_CONFIG,
        sort_schema_fields=True,
    )
    aspects = aspects_by_urn(source.get_workunits_internal())

    urns = dataset_urns(aspects)
    assert len(urns) == 1
    schema = single_aspect(aspects[urns[0]], SchemaMetadataClass)
    assert schema.fields == []
    assert "Could not infer schema for file" in log_messages(source.report.warnings)


# --------------------------------------------------------------------------- #
# ingest_table options
# --------------------------------------------------------------------------- #


def test_platform_instance_and_lowercase_urns_apply_to_datasets(
    s3_client: S3Client,
) -> None:
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="Data/Upper.csv", Body=CSV_BODY)
    path_spec = PathSpec(include="s3://bkt/Data/*.csv")
    source = make_s3_source(
        {"include": path_spec.include},
        aws_config=AWS_CONFIG,
        platform_instance="lake",
        convert_urns_to_lowercase=True,
    )

    aspects = aspects_by_urn(
        source.ingest_table(make_table_data("s3://bkt/Data/Upper.csv"), path_spec)
    )

    urns = dataset_urns(aspects)
    assert urns == [
        "urn:li:dataset:(urn:li:dataPlatform:s3,lake.bkt/data/upper.csv,PROD)"
    ]
    instance = single_aspect(aspects[urns[0]], DataPlatformInstanceClass)
    assert (
        instance.instance == "urn:li:dataPlatformInstance:(urn:li:dataPlatform:s3,lake)"
    )


def test_schema_inference_disabled_emits_no_schema(s3_client: S3Client) -> None:
    """With enable_schema_inference off, no SchemaMetadata is emitted and the
    dataset does not claim a file its schema was inferred from."""
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/a.csv", Body=CSV_BODY)
    path_spec = PathSpec(include="s3://bkt/data/*.csv")
    source = make_s3_source(
        {"include": path_spec.include},
        aws_config=AWS_CONFIG,
        enable_schema_inference=False,
    )

    aspects = aspects_by_urn(
        source.ingest_table(make_table_data("s3://bkt/data/a.csv"), path_spec)
    )

    urn = dataset_urns(aspects)[0]
    assert not any(isinstance(a, SchemaMetadataClass) for a in aspects[urn])
    props = single_aspect(aspects[urn], DatasetPropertiesClass)
    assert "schema_inferred_from" not in props.customProperties


def test_empty_file_is_not_opened_for_schema_inference(s3_client: S3Client) -> None:
    """A zero-byte object is never opened for inference (parsers raise on empty
    input), so no schema and no inference warning are produced."""
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/empty.csv", Body=b"")
    path_spec = PathSpec(include="s3://bkt/data/*.csv")
    source = make_s3_source({"include": path_spec.include}, aws_config=AWS_CONFIG)
    get_fields = create_autospec(source.get_fields)
    setattr(source, "get_fields", get_fields)  # noqa: B010

    aspects = aspects_by_urn(
        source.ingest_table(
            make_table_data("s3://bkt/data/empty.csv", size=0), path_spec
        )
    )

    get_fields.assert_not_called()
    urn = dataset_urns(aspects)[0]
    assert not any(isinstance(a, SchemaMetadataClass) for a in aspects[urn])


def test_bucket_tags_are_attached_as_global_tags(s3_client: S3Client) -> None:
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_bucket_tagging(
        Bucket="bkt", Tagging={"TagSet": [{"Key": "env", "Value": "prod"}]}
    )
    s3_client.put_object(Bucket="bkt", Key="data/a.csv", Body=CSV_BODY)
    path_spec = PathSpec(include="s3://bkt/data/*.csv")
    source = make_s3_source(
        {"include": path_spec.include},
        aws_config=AWS_CONFIG,
        use_s3_bucket_tags=True,
    )

    aspects = aspects_by_urn(
        source.ingest_table(make_table_data("s3://bkt/data/a.csv"), path_spec)
    )

    tags = single_aspect(aspects[dataset_urns(aspects)[0]], GlobalTagsClass)
    assert [t.tag for t in tags.tags] == ["urn:li:tag:env:prod"]
    assert source.report.tables_tagged == 1


# --------------------------------------------------------------------------- #
# Profiling wiring
# --------------------------------------------------------------------------- #


def test_profiling_enabled_runs_profiler_per_table_and_summarises(
    s3_client: S3Client,
) -> None:
    """With profiling on, each table is handed to the profiler once and the run
    ends with a profiling-summary telemetry event; the per-table profiler itself
    is covered by the data_lake_common profiler tests."""
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/a.csv", Body=CSV_BODY)
    source = make_s3_source(
        {"include": "s3://bkt/data/*.csv"},
        aws_config=AWS_CONFIG,
        profiling={"enabled": True},
        profile_patterns={"allow": ["bkt.*"]},
    )

    def fake_profile(*_args: Any, **_kwargs: Any) -> Iterable[MetadataWorkUnit]:
        source.profiling_times_taken.append(0.25)
        return iter([])

    get_table_profile = create_autospec(
        source.profiler.get_table_profile, side_effect=fake_profile
    )
    setattr(source.profiler, "get_table_profile", get_table_profile)  # noqa: B010

    with patch(
        "datahub.ingestion.source.s3.source.telemetry.telemetry_instance.ping",
        autospec=True,
    ) as ping:
        aspects = aspects_by_urn(source.get_workunits_internal())

    assert len(dataset_urns(aspects)) == 1
    get_table_profile.assert_called_once()
    summary = next(
        c.args[1]
        for c in ping.call_args_list
        if c.args[0] == "data_lake_profiling_summary"
    )
    assert summary["platform"] == "s3"
    assert "table_time_taken_p50" in summary
    # The profile allow/deny pattern is handed to the profiler config.
    assert source.source_config.profiling._allow_deny_patterns.allowed("bkt/data")


def test_missing_profiling_dependencies_fail_fast() -> None:
    """Enabling profiling without the optional profiling extras fails at source
    construction with an actionable error, not mid-run."""
    profiler_module = "datahub.ingestion.source.data_lake_common.profiling.profiler"
    with (
        patch.dict(sys.modules, {profiler_module: None}),
        pytest.raises(RuntimeError, match="Profiling dependencies"),
    ):
        make_s3_source(
            {"include": "s3://bkt/data/*.csv"},
            aws_config=AWS_CONFIG,
            profiling={"enabled": True},
        )


# --------------------------------------------------------------------------- #
# Object store adapters
# --------------------------------------------------------------------------- #


def test_gcs_endpoint_switches_adapter_but_keeps_s3_style_paths() -> None:
    """GCS reached through its S3-compatible endpoint uses the GCS adapter, but
    the dataset paths the source builds stay s3:// so URNs do not change."""
    source = make_s3_source(
        {"include": "s3://bkt/data/*.csv"}, aws_config=GCS_ENDPOINT_AWS_CONFIG
    )

    assert source.object_store_adapter.platform == "gcs"
    assert source.create_s3_path("bkt", "data/a.csv") == "s3://bkt/data/a.csv"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        "Bug: for an aws_endpoint_url on storage.googleapis.com, S3Source swaps in "
        "the GCS adapter and registers a create_s3_path customization on it, but "
        "never calls apply_customizations, so the registration is a no-op; the "
        "GCS adapter's get_external_url only accepts gs:// URIs while the source "
        "keeps s3:// paths, so every dataset gets no external URL."
    ),
)
def test_gcs_endpoint_datasets_link_to_the_gcs_console() -> None:
    source = make_s3_source(
        {"include": "s3://bkt/data/*.csv"}, aws_config=GCS_ENDPOINT_AWS_CONFIG
    )

    url = source.get_external_url(make_table_data("s3://bkt/data/a.csv"))

    assert url is not None
    assert url.startswith("https://console.cloud.google.com/storage/browser/")


def test_localstack_endpoint_defaults_region_for_console_links() -> None:
    """A LocalStack endpoint with no aws_region still produces console links
    with a region, defaulting to us-east-1."""
    source = make_s3_source(
        {"include": "s3://bkt/data/*.csv"},
        aws_config={
            "aws_access_key_id": "test",
            "aws_secret_access_key": "test",
            "aws_endpoint_url": "http://localstack:4566",
        },
    )

    url = source.get_external_url(make_table_data("s3://bkt/data/a.csv"))
    assert url is not None
    assert "region=us-east-1" in url


def test_emulator_host_gets_region_and_console_link_consistently() -> None:
    """A LocalStack hostname is classified once: us-east-1 region and a console link."""
    source = make_s3_source(
        {"include": "s3://bkt/data/*.csv"},
        aws_config={
            **AWS_CONFIG,
            "aws_endpoint_url": "http://localstack.internal:4566",
        },
    )
    url = source.get_external_url(make_table_data("s3://bkt/data/a.csv"))
    assert url is not None
    assert "region=us-east-1" in url


@pytest.mark.parametrize(
    "endpoint_url, has_console_link",
    [
        ("https://s3.example-region.example.com", False),
        ("https://s3.us-west-2.amazonaws.com", True),
    ],
)
def test_console_link_only_for_aws_endpoints(
    endpoint_url: str, has_console_link: bool
) -> None:
    """Non-AWS S3-compatible endpoints have no AWS console, so no externalUrl."""
    source = make_s3_source(
        {"include": "s3://bkt/data/*.csv"},
        aws_config={**AWS_CONFIG, "aws_endpoint_url": endpoint_url},
    )
    url = source.get_external_url(make_table_data("s3://bkt/data/a.csv"))
    assert (url is not None) == has_console_link


# --------------------------------------------------------------------------- #
# Templated paths
# --------------------------------------------------------------------------- #


def test_min_max_traversal_scans_both_oldest_and_newest_partition(
    s3_client: S3Client,
) -> None:
    """MIN_MAX scans only the oldest and newest partitions (the middle one is
    skipped) and infers the schema from the newest file."""
    s3_client.create_bucket(Bucket="bkt")
    for key in [
        "data/events/year=2022/a.csv",
        "data/events/year=2023/b.csv",
        "data/events/year=2024/c.csv",
    ]:
        s3_client.put_object(Bucket="bkt", Key=key, Body=CSV_BODY)

    source = make_s3_source(
        {
            "include": "s3://bkt/data/{table}/year=*/*.csv",
            "table_name": "{table}",
            "traversal_method": "MIN_MAX",
        },
        aws_config=AWS_CONFIG,
    )
    aspects = aspects_by_urn(source.get_workunits_internal())

    urns = dataset_urns(aspects)
    assert len(urns) == 1
    props = single_aspect(aspects[urns[0]], DatasetPropertiesClass)
    assert props.customProperties["number_of_partitions"] == "2"
    assert props.customProperties["schema_inferred_from"] == (
        "s3://bkt/data/events/year=2024/c.csv"
    )


def test_table_folder_without_matching_files_emits_nothing(
    s3_client: S3Client,
) -> None:
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/events/readme.txt", Body="x")

    source = make_s3_source(
        {"include": "s3://bkt/data/{table}/*.csv", "table_name": "{table}"},
        aws_config=AWS_CONFIG,
    )

    assert dataset_urns(aspects_by_urn(source.get_workunits_internal())) == []


def test_a_missing_bucket_beside_one_that_exists_is_left_to_stale_removal(
    s3_client: S3Client,
) -> None:
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/events/1.csv", Body=CSV_BODY)
    source = S3Source.create(
        config_dict={
            "path_specs": [
                {"include": "s3://bkt/data/{table}/*.csv", "table_name": "{table}"},
                {"include": "s3://gone/data/{table}/*.csv", "table_name": "{table}"},
            ],
            "aws_config": AWS_CONFIG,
        },
        ctx=PipelineContext(run_id="test-s3"),
    )

    assert dataset_urns(aspects_by_urn(source.get_workunits_internal()))
    assert not source.report.failures
    assert [w.title for w in source.report.warnings] == ["Missing bucket"]
    # Another bucket was found, so the endpoint is right and this one is gone.
    assert not source.state_provider.stale_removal_keeps.covers(
        "urn:li:dataset:(urn:li:dataPlatform:s3,gone/data/t1,PROD)"
    )


def test_every_named_bucket_missing_is_a_failure() -> None:
    # What an endpoint pointed at the wrong cluster, tenant or region looks like.
    source = make_s3_source(
        {"include": "s3://missing/data/{table}/*.csv", "table_name": "{table}"},
        aws_config=AWS_CONFIG,
    )

    assert list(source.get_workunits_internal()) == []
    assert [f.title for f in source.report.failures] == [
        "None of the named buckets could be read"
    ]


def test_a_missing_bucket_beside_one_that_cannot_be_listed_is_a_failure(
    s3_client: S3Client,
) -> None:
    # On a wrong store, a name someone else owns answers AccessDenied, not
    # NoSuchBucket, so a bucket that could not be read proves nothing.
    s3_client.create_bucket(Bucket="bkt")
    source = S3Source.create(
        config_dict={
            "path_specs": [
                {"include": "s3://bkt/data/{table}/*.csv", "table_name": "{table}"},
                {"include": "s3://gone/data/{table}/*.csv", "table_name": "{table}"},
            ],
            "aws_config": AWS_CONFIG,
        },
        ctx=PipelineContext(run_id="test-s3"),
    )

    with patch(
        "datahub.ingestion.source.s3.source.list_folders_path",
        side_effect=_fail_listing_of("s3://bkt/"),
    ):
        assert list(source.get_workunits_internal()) == []

    assert "None of the named buckets could be read" in [
        f.title for f in source.report.failures
    ]


def test_a_read_bucket_with_one_failed_folder_still_shows_the_endpoint_is_right(
    s3_client: S3Client,
) -> None:
    # The bucket's own listing worked, so a later folder failure must not make it
    # look unread, or every run would fail and stale removal would never run again.
    s3_client.create_bucket(Bucket="bkt")
    for table in ("events", "broken"):
        s3_client.put_object(Bucket="bkt", Key=f"data/{table}/1.csv", Body=CSV_BODY)
    source = S3Source.create(
        config_dict={
            "path_specs": [
                {"include": "s3://bkt/data/{table}/*.csv", "table_name": "{table}"},
                {"include": "s3://gone/data/{table}/*.csv", "table_name": "{table}"},
            ],
            "aws_config": AWS_CONFIG,
        },
        ctx=PipelineContext(run_id="test-s3"),
    )

    with patch(
        "datahub.ingestion.source.s3.source.list_objects_recursive_path",
        side_effect=_fail_listing_of(
            "s3://bkt/data/broken", real=list_objects_recursive_path
        ),
    ):
        urns = dataset_urns(aspects_by_urn(source.get_workunits_internal()))

    assert [urn for urn in urns if "events" in urn]
    assert not source.report.failures
    warnings = {w.title for w in source.report.warnings}
    assert {"Missing bucket", "Failed to list S3 path"} <= warnings


def test_a_bucket_whose_walk_listed_it_counts_as_read_when_nothing_below_matched(
    s3_client: S3Client,
) -> None:
    # The bucket's own listing worked, though every folder under it then failed.
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="x/y/t/1.csv", Body=CSV_BODY)
    source = S3Source.create(
        config_dict={
            "path_specs": [
                {"include": "s3://bkt/*/*/{table}/*.csv", "table_name": "{table}"},
                {"include": "s3://gone/data/{table}/*.csv", "table_name": "{table}"},
            ],
            "aws_config": AWS_CONFIG,
        },
        ctx=PipelineContext(run_id="test-s3"),
    )

    with patch(
        "datahub.ingestion.source.aws.s3_listing.list_folders_path",
        side_effect=_fail_listing_of("s3://bkt/x/"),
    ):
        assert list(source.get_workunits_internal()) == []

    titles = [f.title for f in source.report.failures]
    assert "None of the named buckets could be read" not in titles
    assert titles == ["Nothing ingested after failed listings"]


def test_a_bucket_whose_listing_fails_after_its_first_page_counts_as_read(
    s3_client: S3Client,
) -> None:
    s3_client.create_bucket(Bucket="bkt")
    source = S3Source.create(
        config_dict={
            "path_specs": [
                {"include": "s3://bkt/data/*.csv"},
                {"include": "s3://gone/data/*.csv"},
            ],
            "aws_config": AWS_CONFIG,
        },
        ctx=PipelineContext(run_id="test-s3"),
    )

    def first_page_then_fail(path: str, *args: Any, **kwargs: Any) -> Iterable[Any]:
        if path.startswith("s3://bkt/"):
            yield MagicMock(
                bucket_name="bkt",
                key="data/a.csv",
                size=1,
                last_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            raise ConnectionClosedError(endpoint_url="https://bkt")
        yield from list_objects_recursive_path(path, *args, **kwargs)

    with patch(
        "datahub.ingestion.source.s3.source.list_objects_recursive_path",
        side_effect=first_page_then_fail,
    ):
        list(source.get_workunits_internal())

    assert "None of the named buckets could be read" not in [
        f.title for f in source.report.failures
    ]


def test_a_missing_bucket_named_by_two_path_specs_counts_for_both(
    s3_client: S3Client,
) -> None:
    # The bucket wildcard turns off the named-bucket check, so only the per-spec
    # count can turn a run that read nothing into a failure.
    s3_client.create_bucket(Bucket="bkt")
    source = S3Source.create(
        config_dict={
            "path_specs": [
                {"include": "s3://gone/a/{table}/*.csv", "table_name": "{table}"},
                {"include": "s3://gone/b/{table}/*.csv", "table_name": "{table}"},
                {"include": "s3://*/c/{table}/*.csv", "table_name": "{table}"},
            ],
            "aws_config": AWS_CONFIG,
        },
        ctx=PipelineContext(run_id="test-s3"),
    )

    with patch(
        "datahub.ingestion.source.s3.source.list_folders_path",
        side_effect=_fail_listing_of("s3://bkt/"),
    ):
        assert list(source.get_workunits_internal()) == []

    assert [f.title for f in source.report.failures] == [
        "Nothing ingested after failed listings"
    ]


def test_a_missing_bucket_beside_a_bucket_wildcard_is_not_a_failure(
    s3_client: S3Client,
) -> None:
    # Listing the store's buckets for the wildcard shows the endpoint is right.
    source = S3Source.create(
        config_dict={
            "path_specs": [
                {"include": "s3://*/data/{table}/*.csv", "table_name": "{table}"},
                {"include": "s3://gone/data/{table}/*.csv", "table_name": "{table}"},
            ],
            "aws_config": AWS_CONFIG,
        },
        ctx=PipelineContext(run_id="test-s3"),
    )

    list(source.get_workunits_internal())
    assert "Missing bucket" in [w.title for w in source.report.warnings]
    assert "None of the named buckets could be read" not in [
        f.title for f in source.report.failures
    ]


def test_a_configuration_error_still_ends_the_run() -> None:
    source = make_s3_source(
        {"include": "s3://bkt/data/{table}/*.csv", "table_name": "{table}"},
        aws_config=AWS_CONFIG,
    )
    with (
        patch(
            "datahub.ingestion.source.s3.source.list_folders_path",
            side_effect=ParamValidationError(report="bad bucket name"),
        ),
        pytest.raises(ParamValidationError),
    ):
        list(source.get_workunits_internal())


def test_a_denied_content_type_lookup_skips_only_the_content_type() -> None:
    source = make_s3_source({"include": "s3://bkt/data/*.csv"}, aws_config=AWS_CONFIG)
    s3 = MagicMock()
    type(s3.Object.return_value).content_type = PropertyMock(
        side_effect=ClientError({"Error": {"Code": "AccessDenied"}}, "HeadObject")
    )

    assert source._content_type(s3, "bkt", "data/a.csv") is None
    assert source._content_type(s3, "bkt", "data/b.csv") is None
    assert [w.title for w in source.report.warnings] == [
        "Failed to read S3 object content type"
    ]
    assert source.report.num_content_type_lookups_failed == 2


def _fail_listing_of(prefix: str, real: Any = list_folders_path) -> Any:
    def fake(path: str, *args: Any, **kwargs: Any) -> Iterable[Any]:
        if path.startswith(prefix):
            raise ConnectionClosedError(endpoint_url=f"https://{prefix}")
        return real(path, *args, **kwargs)

    return fake


def _listing_warning(source: S3Source) -> Any:
    # A skipped listing is a warning plus a kept scope, so the run does not fail and
    # stale removal still runs for everything that was read.
    assert not source.report.failures
    [warning] = [
        w for w in source.report.warnings if w.title == "Failed to list S3 path"
    ]
    [scope] = source.state_provider.stale_removal_keeps.scopes
    assert scope in warning.context[0]
    return warning


@pytest.mark.parametrize(
    "include, patched",
    [
        # The bucket is resolved from the wildcard, then listing its table folders fails.
        (
            "s3://*/data/{table}/*.csv",
            "datahub.ingestion.source.s3.source.list_folders_path",
        ),
        # Resolving the second wildcard lists the bucket root, which fails.
        (
            "s3://*/*/{table}/*.csv",
            "datahub.ingestion.source.aws.s3_listing.list_folders_path",
        ),
    ],
)
def test_listing_error_in_one_bucket_skips_only_that_bucket(
    s3_client: S3Client, include: str, patched: str
) -> None:
    for bucket in ("bkt-a", "bkt-b"):
        s3_client.create_bucket(Bucket=bucket)
        s3_client.put_object(Bucket=bucket, Key="data/events/1.csv", Body=CSV_BODY)
    source = make_s3_source(
        {"include": include, "table_name": "{table}"}, aws_config=AWS_CONFIG
    )

    with patch(patched, side_effect=_fail_listing_of("s3://bkt-a/")):
        urns = dataset_urns(aspects_by_urn(source.get_workunits_internal()))

    assert len(urns) == 1
    assert "bkt-b" in urns[0]
    assert source.report.paths_skipped_on_listing_error == 1
    warning = _listing_warning(source)
    assert "s3://bkt-a/" in warning.context[0]


def test_a_skipped_table_keeps_the_urn_the_source_emitted_for_it(
    s3_client: S3Client,
) -> None:
    # The keep matcher is built from the skipped path, not from the URN, so this pins
    # it to the URN the source really builds with a platform instance and lowercasing.
    s3_client.create_bucket(Bucket="bkt")
    for table in ("Events", "Orders"):
        s3_client.put_object(Bucket="bkt", Key=f"Data/{table}/1.csv", Body=CSV_BODY)
    config: Dict[str, Any] = {
        "aws_config": AWS_CONFIG,
        "platform_instance": "My_Instance",
        "convert_urns_to_lowercase": True,
    }
    path_spec = {"include": "s3://bkt/Data/{table}/*.csv", "table_name": "{table}"}

    first_run = make_s3_source(path_spec, **config)
    [events_urn] = [
        urn
        for urn in dataset_urns(aspects_by_urn(first_run.get_workunits_internal()))
        if "events" in urn
    ]

    second_run = make_s3_source(path_spec, **config)
    get_folder_info = second_run.get_folder_info

    def fail_events(spec: PathSpec, uri: str) -> Iterable[Any]:
        if "/Events" in uri:
            raise ConnectionClosedError(endpoint_url="https://bkt")
        return get_folder_info(spec, uri)

    with patch.object(second_run, "get_folder_info", side_effect=fail_events):
        urns = dataset_urns(aspects_by_urn(second_run.get_workunits_internal()))

    assert events_urn not in urns
    assert second_run.state_provider.stale_removal_keeps.covers(events_urn)
    [orders_urn] = urns
    assert not second_run.state_provider.stale_removal_keeps.covers(
        orders_urn.replace("orders", "gone")
    )


def _containers_by_name(aspects: Dict[str, List[Any]]) -> Dict[str, str]:
    return {
        aspect.name: urn
        for urn, urn_aspects in aspects.items()
        for aspect in urn_aspects
        if isinstance(aspect, ContainerPropertiesClass)
    }


def test_a_skipped_folder_keeps_only_the_containers_its_tables_sit_in(
    s3_client: S3Client,
) -> None:
    # Pins the containers rebuilt from dataset names to the ones the source emits.
    s3_client.create_bucket(Bucket="bkt")
    for key in ("Data/Events/1.csv", "Data/Orders/1.csv", "Other/Logs/1.csv"):
        s3_client.put_object(Bucket="bkt", Key=key, Body=CSV_BODY)
    config: Dict[str, Any] = {
        "aws_config": AWS_CONFIG,
        "platform_instance": "My_Instance",
    }
    path_spec = {"include": "s3://bkt/*/{table}/*.csv", "table_name": "{table}"}

    first_run = aspects_by_urn(
        make_s3_source(path_spec, **config).get_workunits_internal()
    )
    containers = _containers_by_name(first_run)
    s3_client.delete_object(Bucket="bkt", Key="Other/Logs/1.csv")

    second_run = make_s3_source(path_spec, **config)
    get_folder_info = second_run.get_folder_info

    def fail_events(spec: PathSpec, uri: str) -> Iterable[Any]:
        if "/Events" in uri:
            raise ConnectionClosedError(endpoint_url="https://bkt")
        return get_folder_info(spec, uri)

    with (
        patch.object(second_run, "get_folder_info", side_effect=fail_events),
        patch.object(
            second_run.state_provider,
            "previous_stale_urns",
            return_value=frozenset(first_run),
        ),
    ):
        list(second_run.get_workunits_internal())

        # Stale removal asks while the last run's state is readable.
        keeps = second_run.state_provider.stale_removal_keeps
        assert keeps.covers(containers["bkt"])
        assert keeps.covers(containers["Data"])
        # Only `Logs` sat in `Other`, and it is gone.
        assert not keeps.covers(containers["Other"])


def test_listing_error_in_one_table_skips_only_that_table(s3_client: S3Client) -> None:
    s3_client.create_bucket(Bucket="bkt")
    for table in ("events", "orders"):
        s3_client.put_object(Bucket="bkt", Key=f"data/{table}/1.csv", Body=CSV_BODY)
    source = make_s3_source(
        {"include": "s3://bkt/data/{table}/*.csv", "table_name": "{table}"},
        aws_config=AWS_CONFIG,
    )
    get_folder_info = source.get_folder_info

    def fail_events(path_spec: PathSpec, uri: str) -> Iterable[Any]:
        if "/events" in uri:
            raise ConnectionClosedError(endpoint_url="https://bkt")
        return get_folder_info(path_spec, uri)

    with patch.object(source, "get_folder_info", side_effect=fail_events):
        urns = dataset_urns(aspects_by_urn(source.get_workunits_internal()))

    assert len(urns) == 1
    assert "data/orders" in urns[0]
    assert "s3://bkt/data/events" in _listing_warning(source).context[0]


def test_rejected_credential_still_stops_the_path_spec(s3_client: S3Client) -> None:
    # Every listing would fail the same way, so it is not skipped bucket by bucket.
    for bucket in ("bkt-a", "bkt-b"):
        s3_client.create_bucket(Bucket=bucket)
    source = make_s3_source(
        {"include": "s3://*/data/{table}/*.csv", "table_name": "{table}"},
        aws_config=AWS_CONFIG,
    )
    expired = ClientError(
        {"Error": {"Code": "ExpiredToken", "Message": "expired"}}, "ListObjectsV2"
    )

    with (
        patch(
            "datahub.ingestion.source.s3.source.list_folders_path",
            side_effect=expired,
        ),
        pytest.raises(ClientError),
    ):
        list(source.get_workunits_internal())
    assert source.report.paths_skipped_on_listing_error == 0


def test_listing_error_in_one_bucket_of_a_simple_path_skips_only_that_bucket(
    s3_client: S3Client,
) -> None:
    for bucket in ("bkt-a", "bkt-b"):
        s3_client.create_bucket(Bucket=bucket)
        s3_client.put_object(Bucket=bucket, Key="data/1.csv", Body=CSV_BODY)
    source = make_s3_source({"include": "s3://*/data/*.csv"}, aws_config=AWS_CONFIG)
    real = list_objects_recursive_path

    def fail_bucket_a(path: str, *args: Any, **kwargs: Any) -> Iterable[Any]:
        if path.startswith("s3://bkt-a/"):
            raise ConnectionClosedError(endpoint_url="https://bkt-a")
        return real(path, *args, **kwargs)

    with patch(
        "datahub.ingestion.source.s3.source.list_objects_recursive_path",
        side_effect=fail_bucket_a,
    ):
        urns = dataset_urns(aspects_by_urn(source.get_workunits_internal()))

    assert len(urns) == 1
    assert "bkt-b" in urns[0]
    assert "s3://bkt-a/" in _listing_warning(source).context[0]


def test_a_failed_bucket_listing_is_a_failure_and_keeps_nothing() -> None:
    # Without the bucket list there is no scope to keep, so the run must fail for
    # the stale-removal fail-safe to protect every bucket.
    source = make_s3_source({"include": "s3://*/data/*.csv"}, aws_config=AWS_CONFIG)

    with patch(
        "datahub.ingestion.source.s3.source.simple_listing_roots",
        side_effect=ClientError({"Error": {"Code": "AccessDenied"}}, "ListBuckets"),
    ):
        assert list(source.get_workunits_internal()) == []

    assert [f.title for f in source.report.failures] == ["Failed to list S3 buckets"]
    assert not source.state_provider.stale_removal_keeps
    assert source.report.paths_skipped_on_listing_error == 0


def test_a_run_where_every_listing_failed_is_a_failure(s3_client: S3Client) -> None:
    s3_client.create_bucket(Bucket="bkt")
    s3_client.put_object(Bucket="bkt", Key="data/events/1.csv", Body=CSV_BODY)
    source = make_s3_source(
        {"include": "s3://bkt/data/{table}/*.csv", "table_name": "{table}"},
        aws_config=AWS_CONFIG,
    )

    with patch(
        "datahub.ingestion.source.s3.source.list_folders_path",
        side_effect=_fail_listing_of("s3://bkt/"),
    ):
        assert list(source.get_workunits_internal()) == []

    assert [f.title for f in source.report.failures] == [
        "Nothing ingested after failed listings"
    ]
    assert [w.title for w in source.report.warnings] == ["Failed to list S3 path"]


def test_an_empty_bucket_beside_a_failed_one_is_still_a_failure(
    s3_client: S3Client,
) -> None:
    # Nothing was ingested and a listing failed, so stale removal must not treat
    # the run as a clean, empty one.
    for bucket in ("bkt-a", "bkt-b"):
        s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket="bkt-a", Key="data/events/1.csv", Body=CSV_BODY)
    source = make_s3_source(
        {"include": "s3://*/data/{table}/*.csv", "table_name": "{table}"},
        aws_config=AWS_CONFIG,
    )

    with patch(
        "datahub.ingestion.source.s3.source.list_folders_path",
        side_effect=_fail_listing_of("s3://bkt-a/"),
    ):
        assert list(source.get_workunits_internal()) == []

    assert [f.title for f in source.report.failures] == [
        "Nothing ingested after failed listings"
    ]
