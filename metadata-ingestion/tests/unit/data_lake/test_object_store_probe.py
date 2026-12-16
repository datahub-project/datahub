import re
from typing import Any, Iterator, List
from unittest import mock

import boto3
import pytest
from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    EndpointConnectionError,
    ProfileNotFound,
)
from moto import mock_aws

from datahub.ingestion.agent.error_policy import foreign_label
from datahub.ingestion.agent.verdicts import ProbeConnectionError
from datahub.ingestion.source.aws import s3_listing
from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.data_lake_common import object_store_probe
from datahub.ingestion.source.data_lake_common.object_store_probe import (
    S3CompatibleMetadataProbe,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.gcs.gcs_probe import GCSMetadataProbe
from datahub.ingestion.source.s3.s3_probe import S3MetadataProbe
from tests.test_helpers.object_store_probe_helpers import (
    client_error,
    recording_s3_operations,
)

KEYS = [
    "raw/a.csv",
    "raw/b.csv",
    "raw/c.csv",
    "data/events/year=2024/part-0.csv",
    "data/users/year=2024/part-0.csv",
]


def _aws() -> AwsConnectionConfig:
    return AwsConnectionConfig(
        aws_access_key_id="id",
        aws_secret_access_key="secret",
        aws_region="us-east-1",
    )


def _probe(*includes: str) -> S3CompatibleMetadataProbe:
    specs = [PathSpec(include=i) for i in (includes or ("s3://my-bucket/raw/*.csv",))]
    return S3CompatibleMetadataProbe(_aws(), specs)


@pytest.fixture
def bucket() -> Iterator[None]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="my-bucket")
        for key in KEYS:
            client.put_object(Bucket="my-bucket", Key=key, Body=b"a,b\n1,2\n")
        yield


def test_objects_are_bounded_by_limit(bucket: None) -> None:
    assert len(_probe().objects(bucket="my-bucket", prefix="raw", limit=2)) == 2


def test_templated_datasets_are_the_table_folders(bucket: None) -> None:
    names = {
        d["name"]
        for d in _probe("s3://my-bucket/data/{table}/*/*.csv").datasets(limit=10)
    }
    assert names == {"s3://my-bucket/data/events", "s3://my-bucket/data/users"}


def test_a_missing_bucket_is_a_caller_error(bucket: None) -> None:
    with pytest.raises(ValueError, match="no such bucket"):
        _probe().objects(bucket="no-such-bucket", limit=10)


def test_a_denied_whole_listing_is_a_failure_not_an_empty_result() -> None:
    probe = _probe()
    with mock.patch.object(
        object_store_probe,
        "list_objects_recursive_path",
        side_effect=client_error("AccessDenied", 403),
    ):
        assert probe.objects(bucket="my-bucket", limit=10) == []
    assert probe.failures and not probe.warnings


def test_a_denied_prefix_during_table_resolution_is_a_failure(bucket: None) -> None:
    # resolve_templated_folders (path_listing) is not patched; only the
    # per-prefix table-folder listing the base issues is denied. Ingestion
    # re-raises it from _process_templated_path, so the run fails.
    probe = _probe("s3://my-bucket/*/{table}/*/*.csv")
    with mock.patch.object(
        object_store_probe,
        "list_folders_path",
        side_effect=client_error("AccessDenied", 403),
    ):
        assert probe.datasets(limit=10) == []
    assert probe.failures and not probe.warnings


def test_prefix_budget_stops_and_warns(
    bucket: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(object_store_probe, "MAX_RESOLVED_PREFIXES", 1)
    probe = _probe("s3://my-bucket/*/{table}/*.csv")
    probe.datasets(limit=10)
    assert any("narrow" in w for w in probe.warnings)


def test_a_wrong_kind_of_spec_is_empty_with_a_reason(bucket: None) -> None:
    folders_only = S3CompatibleMetadataProbe(
        _aws(), [PathSpec(include="s3://my-bucket/data/*/", emit_folders_only=True)]
    )
    assert folders_only.datasets(limit=10) == []
    assert any("path_spec_folders" in w for w in folders_only.warnings)
    assert folders_only.path_spec_folders(limit=10) == [
        "s3://my-bucket/data/events",
        "s3://my-bucket/data/users",
    ]
    datasets = _probe()
    assert datasets.path_spec_folders(limit=10) == []
    assert any("datasets" in w for w in datasets.warnings)


def test_an_unknown_path_spec_index_is_a_caller_error() -> None:
    with pytest.raises(ValueError, match="path_spec 3"):
        _probe().datasets(path_spec=3, limit=10)


def test_exit_closes_the_cached_clients() -> None:
    probe = _probe()
    # On the class: pydantic refuses to set a non-field attribute on an instance.
    with mock.patch.object(AwsConnectionConfig, "close_cached_s3_clients") as close:
        with probe:
            pass
    close.assert_called_once()


def test_close_cached_s3_clients_forgets_the_client(bucket: None) -> None:
    aws = _aws()
    first = aws.get_s3_client()
    aws.close_cached_s3_clients()
    assert aws.get_s3_client() is not first


_ARN_MESSAGE = (
    "User: arn:aws:iam::123456789012:user/probe-user is not authorized to "
    "perform: s3:ListBucket"
)


def _objects_raising(exc: Exception) -> S3CompatibleMetadataProbe:
    probe = _probe()
    with mock.patch.object(
        object_store_probe, "list_objects_recursive_path", side_effect=exc
    ):
        probe.objects(bucket="my-bucket", limit=10)
    return probe


def test_an_sts_refusal_is_a_connection_error_not_a_denied_listing() -> None:
    # aws_role is assumed inside get_session on the first listing, so STS's
    # AccessDenied arrives where a listing 403 would.
    with pytest.raises(ProbeConnectionError, match="credential rejected"):
        _objects_raising(client_error("AccessDenied", 403, operation="AssumeRole"))


def test_aws_error_text_never_reaches_the_output() -> None:
    with pytest.raises(ProbeConnectionError) as raised:
        _objects_raising(client_error("InternalError", 500, message=_ARN_MESSAGE))
    assert "123456789012" not in str(raised.value)
    assert "InternalError" in str(raised.value)
    probe = _objects_raising(client_error("AccessDenied", 403, message=_ARN_MESSAGE))
    assert probe.failures
    assert not any("123456789012" in f for f in probe.failures + probe.warnings)


def test_client_side_failures_name_the_class_not_the_endpoint_or_profile() -> None:
    with pytest.raises(ProbeConnectionError) as raised:
        _objects_raising(
            EndpointConnectionError(endpoint_url="https://private-host.example:9000")
        )
    assert "private-host" not in str(raised.value)
    assert "EndpointConnectionError" in str(raised.value)
    with pytest.raises(ProbeConnectionError) as raised:
        _objects_raising(ProfileNotFound(profile="my-secret-profile"))
    assert "my-secret-profile" not in str(raised.value)


def test_a_region_redirect_is_recorded_as_could_not_look() -> None:
    probe = _objects_raising(client_error("PermanentRedirect", 301))
    assert any("aws_region" in f for f in probe.failures)


def test_a_missing_key_is_a_caller_error() -> None:
    with pytest.raises(ValueError, match="no such object"):
        _objects_raising(client_error("NoSuchKey", 404))


def test_a_refusal_stops_every_command_before_any_request() -> None:
    probe = S3CompatibleMetadataProbe(
        _aws(), [PathSpec(include="s3://my-bucket/raw/*.csv")], refusal="not here"
    )
    with mock.patch.object(object_store_probe, "list_objects_recursive_path") as lister:
        with pytest.raises(ValueError, match="not here"):
            probe.objects(bucket="my-bucket", limit=1)
        with pytest.raises(ValueError, match="not here"):
            probe.datasets(limit=1)
        with pytest.raises(ValueError, match="not here"):
            probe.path_spec_folders(limit=1)
    lister.assert_not_called()


def test_a_subclass_can_widen_the_bucket_name_rule() -> None:
    class _Legacy(S3CompatibleMetadataProbe):
        bucket_name_pattern = re.compile(
            r"^[A-Za-z0-9][A-Za-z0-9._-]{1,253}[A-Za-z0-9]$"
        )

    with pytest.raises(ValueError, match="bucket name"):
        _probe()._bucket_uri("Legacy_Bucket", "")
    specs = [PathSpec(include="s3://my-bucket/raw/*.csv")]
    assert (
        _Legacy(_aws(), specs)._bucket_uri("Legacy_Bucket", "") == "s3://Legacy_Bucket/"
    )


def test_wildcard_resolution_stops_listing_dead_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # `*/*/{table}` over many top-level folders with nothing below them: each
    # resolves to no prefix, so a budget on resolved prefixes alone never trips
    # while one listing per folder goes on.
    monkeypatch.setattr(object_store_probe, "MAX_RESOLVED_PREFIXES", 5)
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="my-bucket")
        for i in range(40):
            client.put_object(Bucket="my-bucket", Key=f"top{i:02d}/x.csv", Body=b"a\n")
        probe = _probe("s3://my-bucket/*/*/{table}/*.csv")
        with recording_s3_operations() as seen:
            assert probe.datasets(limit=10) == []
    assert len(seen) <= 6
    assert any("narrow" in w for w in probe.warnings)


def test_a_denied_single_table_prefix_is_the_whole_answer(bucket: None) -> None:
    # No wildcard before {table}: the one listing is the answer, as in `objects`.
    probe = _probe("s3://my-bucket/data/{table}/*/*.csv")
    with mock.patch.object(
        object_store_probe,
        "list_folders_path",
        side_effect=client_error("AccessDenied", 403),
    ):
        assert probe.datasets(limit=10) == []
    assert probe.failures and not probe.warnings


def _deny_listing_under(prefix: str) -> Any:
    """Deny resolve_templated_folders' listings of `prefix`, pass the rest."""
    real = s3_listing.list_folders_path

    def listing(uri: str, *args: Any, **kwargs: Any) -> Any:
        if uri.startswith(prefix):
            raise client_error("AccessDenied", 403)
        return real(uri, *args, **kwargs)

    return mock.patch.object(s3_listing, "list_folders_path", side_effect=listing)


@pytest.mark.parametrize(
    "command", ["datasets", "path_spec_folders"], ids=["tables", "folders_only"]
)
def test_a_denied_deeper_listing_while_resolving_wildcards_is_a_failure(
    bucket: None, command: str
) -> None:
    # The first listing (the bucket) succeeds, but ingestion's walk raises on
    # the deeper denial all the same.
    spec = PathSpec(
        include="s3://my-bucket/*/*/{table}/*.csv"
        if command == "datasets"
        else "s3://my-bucket/*/*/*/",
        emit_folders_only=command == "path_spec_folders",
    )
    probe = S3CompatibleMetadataProbe(_aws(), [spec])
    with _deny_listing_under("s3://my-bucket/data/"):
        getattr(probe, command)(limit=10)
    assert probe.failures and not probe.warnings


def test_a_denied_table_prefix_is_skipped_as_ingestion_does(
    bucket: None,
) -> None:
    # "*" before {table} resolves to data/ and raw/, in listing order.
    probe = _probe("s3://my-bucket/*/{table}/*.csv")
    real = object_store_probe.list_folders_path
    listed: List[str] = []

    def listing(uri: str, *args: Any, **kwargs: Any) -> Any:
        listed.append(uri)
        if uri == "s3://my-bucket/data/":
            raise client_error("AccessDenied", 403)
        return real(uri, *args, **kwargs)

    with mock.patch.object(
        object_store_probe, "list_folders_path", side_effect=listing
    ):
        datasets = probe.datasets(limit=10)
    # Ingestion skips the denied prefix and lists the next one.
    assert listed == ["s3://my-bucket/data/", "s3://my-bucket/raw/"]
    assert all(d["name"].startswith("s3://my-bucket/raw/") for d in datasets)
    assert probe.failures and not probe.warnings
    assert "keeps its datasets from stale-metadata removal" in probe.failures[0]


def test_a_missing_bucket_under_a_table_spec_is_a_warning(bucket: None) -> None:
    # _process_templated_path reports "Missing bucket" as a warning and skips
    # that bucket; it does not fail the run.
    probe = _probe("s3://no-such-bucket/data/{table}/*.csv")
    assert probe.datasets(limit=10) == []
    assert probe.warnings and not probe.failures


def test_a_denied_first_listing_while_resolving_wildcards_is_a_failure(
    bucket: None,
) -> None:
    probe = _probe("s3://my-bucket/*/*/{table}/*.csv")
    with _deny_listing_under("s3://my-bucket/"):
        assert probe.datasets(limit=10) == []
    assert probe.failures and not probe.warnings


@pytest.mark.parametrize(
    "error, label",
    [
        (client_error("NoSuchBucket", 404, message=_ARN_MESSAGE), "NoSuchBucket"),
        # S3 answers a HEAD request with the bare status as the code.
        (client_error("404", 404, operation="HeadObject"), "HTTP 404"),
    ],
    ids=["named", "head_status"],
)
def test_an_escaping_storage_error_is_labelled_by_its_code_only(
    error: ClientError, label: str
) -> None:
    # The S3 and GCS providers inherit the reader: GCS answers through the same
    # S3-compatible API.
    for provider in (S3MetadataProbe, GCSMetadataProbe):
        assert foreign_label(error, provider) == f"ClientError; {label}"


def test_an_error_without_an_aws_code_falls_back_to_the_generic_label() -> None:
    error = EndpointConnectionError(endpoint_url="https://private-host.example:9000")
    assert foreign_label(error, S3CompatibleMetadataProbe) == "EndpointConnectionError"


@pytest.mark.parametrize(
    "error",
    [
        client_error("AccessDenied", 403),
        client_error("SlowDown", 503),
        ConnectionClosedError(endpoint_url="https://bkt-a.example"),
    ],
)
def test_a_failed_bucket_of_a_simple_spec_is_skipped_as_ingestion_does(
    error: Exception,
) -> None:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        for name in ("bkt-a", "bkt-b"):
            client.create_bucket(Bucket=name)
            client.put_object(Bucket=name, Key="data/1.csv", Body=b"a\n1\n")
        probe = _probe("s3://*/data/*.csv")
        real = object_store_probe.list_objects_recursive_path

        def listing(uri: str, *args: Any, **kwargs: Any) -> Any:
            if uri.startswith("s3://bkt-a/"):
                raise error
            return real(uri, *args, **kwargs)

        with mock.patch.object(
            object_store_probe, "list_objects_recursive_path", side_effect=listing
        ):
            names = [d["name"] for d in probe.datasets(limit=10)]

    assert names == ["s3://bkt-b/data/1.csv"]
    assert probe.failures and not probe.warnings
    assert "keeps its datasets from stale-metadata removal" in probe.failures[0]


def test_a_skewed_clock_during_a_walk_stops_the_probe_as_it_stops_ingestion(
    bucket: None,
) -> None:
    probe = _probe("s3://my-bucket/*/{table}/*.csv")
    with (
        mock.patch.object(
            object_store_probe,
            "list_folders_path",
            side_effect=client_error("RequestTimeTooSkewed", 403),
        ),
        pytest.raises(ProbeConnectionError),
    ):
        probe.datasets(limit=10)
    assert not probe.failures


def test_a_missing_bucket_of_a_simple_spec_is_skipped_as_ingestion_does() -> None:
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="bkt-b")
        probe = _probe("s3://no-such-bucket/data/*.csv")
        assert probe.datasets(limit=10) == []

    assert not probe.failures
    assert "skips this bucket" in probe.warnings[0]


def test_wildcard_buckets_beyond_the_budget_are_warned_about(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(object_store_probe, "MAX_RESOLVED_PREFIXES", 1)
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        for name in ("bkt-a", "bkt-b"):
            client.create_bucket(Bucket=name)
            client.put_object(Bucket=name, Key="data/1.csv", Body=b"a\n1\n")
        probe = _probe("s3://*/data/*.csv")
        names = [d["name"] for d in probe.datasets(limit=10)]

    assert names == ["s3://bkt-a/data/1.csv"]
    assert "listed only the first 1 buckets" in probe.warnings[0]
