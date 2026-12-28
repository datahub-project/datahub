from typing import Dict
from unittest import mock

import boto3
import pytest
from moto import mock_aws
from pydantic import ValidationError

from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.common.http_connection_config import HTTPConnectionConfig
from datahub.ingestion.source.common.object_store_files import (
    FileSizeExceededError,
    ObjectNotFoundError,
    expand_local_glob,
    expand_object_store_glob,
    http_url_secrets,
    is_http_uri,
    read_file_as_bytes,
)
from datahub.utilities.glob_characters import has_glob_characters


def _mock_connection_with_pages(pages):
    connection = mock.MagicMock()
    s3_client = mock.MagicMock()
    connection.get_s3_client.return_value = s3_client
    paginator = mock.MagicMock()
    s3_client.get_paginator.return_value = paginator
    paginator.paginate.return_value = pages
    return connection, s3_client, paginator


def test_has_glob_characters():
    assert has_glob_characters("s3://bucket/results/*/run_results.json")
    assert has_glob_characters("s3://bucket/results/?/run_results.json")
    assert has_glob_characters("/local/path/[abc]/file.json")
    assert not has_glob_characters("s3://bucket/results/run_results.json")
    assert not has_glob_characters("/simple/path/file.json")


def test_is_http_uri():
    assert is_http_uri("http://example.com/contract.yaml")
    assert is_http_uri("https://example.com/contract.yaml")
    assert not is_http_uri("s3://bucket/contract.yaml")
    assert not is_http_uri("/local/contract.yaml")


def test_expand_local_glob(tmp_path):
    (tmp_path / "a.json").write_text("{}")
    (tmp_path / "b.json").write_text("{}")
    (tmp_path / "c.txt").write_text("nope")

    result = expand_local_glob(str(tmp_path / "*.json"))
    assert result == [str(tmp_path / "a.json"), str(tmp_path / "b.json")]


def test_expand_s3_glob():
    s3_objects = [
        {"Key": "results/model_a/run_results.json"},
        {"Key": "results/model_b/run_results.json"},
        {"Key": "results/model_c/run_results.json"},
        {"Key": "results/model_a/manifest.json"},
        {"Key": "results/other_file.json"},
    ]
    connection, s3_client, paginator = _mock_connection_with_pages(
        [{"Contents": s3_objects}]
    )

    result = expand_object_store_glob(
        "s3://my-bucket/results/*/run_results.json", connection, "s3"
    )

    assert result == [
        "s3://my-bucket/results/model_a/run_results.json",
        "s3://my-bucket/results/model_b/run_results.json",
        "s3://my-bucket/results/model_c/run_results.json",
    ]
    s3_client.get_paginator.assert_called_once_with("list_objects_v2")
    paginator.paginate.assert_called_once_with(Bucket="my-bucket", Prefix="results/")


def test_expand_s3_glob_no_matches():
    connection, _, _ = _mock_connection_with_pages([{"Contents": []}])
    result = expand_object_store_glob(
        "s3://my-bucket/nonexistent/*/run_results.json", connection, "s3"
    )
    assert result == []


def test_expand_s3_glob_prefix_calculation():
    connection, _, paginator = _mock_connection_with_pages([{"Contents": []}])
    expand_object_store_glob(
        "s3://bucket/a/b/c/*/d/*/run_results.json", connection, "s3"
    )
    paginator.paginate.assert_called_with(Bucket="bucket", Prefix="a/b/c/")


def test_expand_s3_glob_multiple_pages():
    connection, _, _ = _mock_connection_with_pages(
        [
            {"Contents": [{"Key": "results/model_a/run_results.json"}]},
            {"Contents": [{"Key": "results/model_b/run_results.json"}]},
            {"Contents": [{"Key": "results/model_c/run_results.json"}]},
        ]
    )
    result = expand_object_store_glob(
        "s3://bucket/results/*/run_results.json", connection, "s3"
    )
    assert result == [
        "s3://bucket/results/model_a/run_results.json",
        "s3://bucket/results/model_b/run_results.json",
        "s3://bucket/results/model_c/run_results.json",
    ]


def test_expand_s3_glob_wildcard_at_root():
    connection, _, paginator = _mock_connection_with_pages(
        [
            {
                "Contents": [
                    {"Key": "run_results_a.json"},
                    {"Key": "run_results_b.json"},
                    {"Key": "other.txt"},
                ]
            }
        ]
    )
    result = expand_object_store_glob(
        "s3://bucket/run_results_*.json", connection, "s3"
    )
    paginator.paginate.assert_called_with(Bucket="bucket", Prefix="")
    assert result == [
        "s3://bucket/run_results_a.json",
        "s3://bucket/run_results_b.json",
    ]


def test_expand_s3_glob_client_error():
    from botocore.exceptions import ClientError

    connection, _, paginator = _mock_connection_with_pages([])
    paginator.paginate.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "Access Denied"}},
        "ListObjectsV2",
    )
    with pytest.raises(ClientError, match="Access Denied"):
        expand_object_store_glob(
            "s3://bucket/results/*/run_results.json", connection, "s3"
        )


def test_expand_s3_glob_no_cross_slash_matching():
    connection, _, _ = _mock_connection_with_pages(
        [
            {
                "Contents": [
                    {"Key": "results/a/run_results.json"},
                    {"Key": "results/a/b/run_results.json"},
                    {"Key": "results/a/b/c/run_results.json"},
                ]
            }
        ]
    )
    result = expand_object_store_glob(
        "s3://bucket/results/*/run_results.json", connection, "s3"
    )
    assert result == ["s3://bucket/results/a/run_results.json"]


def test_expand_object_store_glob_gcs():
    gcs_objects = [
        {"Key": "dbt/model_a/run_results.json"},
        {"Key": "dbt/model_b/run_results.json"},
        {"Key": "dbt/model_b/manifest.json"},
    ]
    connection, s3_client, paginator = _mock_connection_with_pages(
        [{"Contents": gcs_objects}]
    )

    result = expand_object_store_glob(
        "gs://my-gcs-bucket/dbt/*/run_results.json", connection, "gs"
    )

    assert result == [
        "gs://my-gcs-bucket/dbt/model_a/run_results.json",
        "gs://my-gcs-bucket/dbt/model_b/run_results.json",
    ]
    s3_client.get_paginator.assert_called_once_with("list_objects_v2")
    paginator.paginate.assert_called_once_with(Bucket="my-gcs-bucket", Prefix="dbt/")


def test_read_file_as_bytes_local(tmp_path):
    path = tmp_path / "contract.yaml"
    path.write_text("apiVersion: v3")
    assert read_file_as_bytes(str(path)) == b"apiVersion: v3"


def _mock_http_response(chunks, headers=None):
    resp = mock.MagicMock()
    # the reader now consumes the response via `with requests.get(...) as resp`,
    # so the mock must act as its own context manager.
    resp.__enter__.return_value = resp
    resp.headers = headers or {}
    resp.iter_content.return_value = iter(chunks)
    return resp


def test_read_file_as_bytes_http():
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = _mock_http_response([b"pay", b"load"])
        assert read_file_as_bytes("https://example.com/contract.yaml") == b"payload"
        mock_get.return_value.raise_for_status.assert_called_once()
        assert mock_get.call_args.kwargs["stream"] is True


@pytest.mark.parametrize(
    "encoding",
    ["utf-8-sig", "utf-16", "utf-16-le", "utf-16-be", "utf-32", "utf-32-le"],
)
def test_read_file_as_bytes_http_returns_raw_bytes_with_bom(encoding):
    # The reader is charset-agnostic: a BOM of any width (UTF-8/16/32) must
    # survive untouched so the caller can decode/sniff it — a forced utf-8
    # decode here would corrupt BOM-prefixed payloads.
    payload = '{"apiVersion": "v3"}'.encode(encoding)
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = _mock_http_response([payload])
        assert read_file_as_bytes("https://example.com/manifest.json") == payload


def test_read_file_as_bytes_http_releases_connection_on_cap_exceeded():
    # When the cap trips mid-stream the body is never fully drained, so the
    # connection must be closed explicitly (via the context manager) or it
    # leaks out of the pool.
    resp = _mock_http_response([b"x" * 6, b"x" * 6])
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = resp
        with pytest.raises(ValueError, match="over the configured max_bytes"):
            read_file_as_bytes("https://example.com/big.json", max_bytes=10)
        resp.__exit__.assert_called()


def test_read_file_as_bytes_http_over_declared_size():
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = _mock_http_response(
            [b"x" * 100], headers={"Content-Length": "100"}
        )
        with pytest.raises(ValueError, match="over the configured max_bytes"):
            read_file_as_bytes("https://example.com/big.json", max_bytes=10)


def test_read_file_as_bytes_http_over_cap_without_content_length():
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = _mock_http_response([b"x" * 6, b"x" * 6])
        with pytest.raises(ValueError, match="over the configured max_bytes"):
            read_file_as_bytes("https://example.com/big.json", max_bytes=10)


def test_read_file_as_bytes_http_bearer_token():
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = _mock_http_response([b"ok"])
        read_file_as_bytes(
            "https://example.com/contract.yaml",
            http_connection=HTTPConnectionConfig(token="secret-token"),
        )
        kwargs = mock_get.call_args.kwargs
        assert kwargs["headers"] == {"Authorization": "Bearer secret-token"}
        assert kwargs["verify"] is True
        assert "auth" not in kwargs


def test_read_file_as_bytes_http_basic_auth_and_verify_off():
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = _mock_http_response([b"ok"])
        read_file_as_bytes(
            "https://example.com/contract.yaml",
            http_connection=HTTPConnectionConfig(
                username="user", password="pass", verify_ssl=False
            ),
        )
        kwargs = mock_get.call_args.kwargs
        assert kwargs["auth"] == ("user", "pass")
        assert kwargs["verify"] is False
        assert "headers" not in kwargs


def test_http_connection_config_rejects_bearer_and_basic_together():
    with pytest.raises(ValidationError):
        HTTPConnectionConfig(token="t", username="u", password="p")


def test_http_connection_config_requires_both_basic_parts():
    with pytest.raises(ValidationError):
        HTTPConnectionConfig(username="u")


def test_http_connection_config_blank_strings_are_unset():
    # Blank credentials must not send a "Bearer " header or an empty basic-auth
    # tuple — they collapse to None (no auth).
    cfg = HTTPConnectionConfig(token="", username="  ", password="")
    assert cfg.token is None
    assert cfg.username is None
    assert cfg.password is None
    with mock.patch(
        "datahub.ingestion.source.common.object_store_files.requests.get"
    ) as mock_get:
        mock_get.return_value = _mock_http_response([b"ok"])
        read_file_as_bytes("https://example.com/contract.yaml", http_connection=cfg)
        kwargs = mock_get.call_args.kwargs
        assert "auth" not in kwargs
        assert "headers" not in kwargs


def test_read_file_as_bytes_s3():
    connection = mock.MagicMock()
    s3_client = mock.MagicMock()
    connection.get_s3_client.return_value = s3_client
    s3_client.get_object.return_value = {
        "Body": mock.MagicMock(read=mock.MagicMock(return_value=b'{"key": "value"}'))
    }
    result = read_file_as_bytes(
        "s3://my-bucket/path/to/manifest.json", aws_connection=connection
    )
    assert result == b'{"key": "value"}'
    s3_client.get_object.assert_called_once_with(
        Bucket="my-bucket", Key="path/to/manifest.json"
    )


def test_read_file_as_bytes_s3_returns_raw_bytes_with_bom():
    # Same charset-agnostic contract as the http path: object-store reads must
    # hand back the exact bytes, BOM included.
    payload = '{"apiVersion": "v3"}'.encode("utf-8-sig")
    connection = mock.MagicMock()
    s3_client = mock.MagicMock()
    connection.get_s3_client.return_value = s3_client
    s3_client.get_object.return_value = {
        "Body": mock.MagicMock(read=mock.MagicMock(return_value=payload))
    }
    result = read_file_as_bytes(
        "s3://my-bucket/manifest.json", aws_connection=connection
    )
    assert result == payload


@mock_aws
def test_read_file_as_bytes_s3_missing_key_is_object_not_found():
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="my-bucket")
    connection = AwsConnectionConfig(
        aws_access_key_id="test-key",
        aws_secret_access_key="test-secret",
        aws_region="us-east-1",
    )
    with pytest.raises(ObjectNotFoundError):
        read_file_as_bytes("s3://my-bucket/missing.json", aws_connection=connection)


def test_read_file_as_bytes_s3_mid_stream_error_is_value_error():
    connection = mock.MagicMock()
    connection.get_s3_client.return_value.get_object.return_value = {
        "Body": mock.MagicMock(read=mock.MagicMock(side_effect=ConnectionError()))
    }
    with pytest.raises(ValueError) as excinfo:
        read_file_as_bytes("s3://my-bucket/manifest.json", aws_connection=connection)
    assert not isinstance(excinfo.value, FileNotFoundError)


def test_read_file_as_bytes_s3_missing_connection():
    with pytest.raises(ValueError, match="AWS connection required"):
        read_file_as_bytes("s3://my-bucket/manifest.json")


def test_read_file_as_bytes_gcs():
    connection = mock.MagicMock()
    s3_client = mock.MagicMock()
    connection.s3_compatible_connection.get_s3_client.return_value = s3_client
    s3_client.get_object.return_value = {
        "Body": mock.MagicMock(read=mock.MagicMock(return_value=b"apiVersion: v3"))
    }
    result = read_file_as_bytes(
        "gs://my-gcs-bucket/contracts/contract.yaml", gcs_connection=connection
    )
    assert result == b"apiVersion: v3"
    s3_client.get_object.assert_called_once_with(
        Bucket="my-gcs-bucket", Key="contracts/contract.yaml"
    )


def test_read_file_as_bytes_gcs_missing_connection():
    with pytest.raises(ValueError, match="GCS connection required"):
        read_file_as_bytes("gs://my-bucket/manifest.json")


def test_read_file_as_bytes_local_over_cap(tmp_path):
    path = tmp_path / "big.yaml"
    path.write_bytes(b"x" * 100)
    with pytest.raises(FileSizeExceededError, match="over the configured max_bytes"):
        read_file_as_bytes(str(path), max_bytes=10)


def test_read_file_as_bytes_s3_over_declared_size():
    connection = mock.MagicMock()
    s3_client = mock.MagicMock()
    connection.get_s3_client.return_value = s3_client
    body = mock.MagicMock()
    s3_client.get_object.return_value = {"Body": body, "ContentLength": 100}
    with pytest.raises(ValueError, match="over the configured max_bytes"):
        read_file_as_bytes(
            "s3://my-bucket/big.json", aws_connection=connection, max_bytes=10
        )
    # rejected from the declared size, never streamed.
    body.read.assert_not_called()


def test_read_file_as_bytes_s3_capped_read_when_size_undeclared():
    connection = mock.MagicMock()
    s3_client = mock.MagicMock()
    connection.get_s3_client.return_value = s3_client
    body = mock.MagicMock(read=mock.MagicMock(return_value=b"x" * 11))
    s3_client.get_object.return_value = {"Body": body}
    with pytest.raises(ValueError, match="over the configured max_bytes"):
        read_file_as_bytes(
            "s3://my-bucket/big.json", aws_connection=connection, max_bytes=10
        )
    # bounded read: pulls at most max_bytes+1, not the whole body.
    body.read.assert_called_once_with(11)


@pytest.mark.parametrize(
    "url, expected",
    [
        pytest.param("https://host.example/dbt/manifest.json", {}, id="no_credentials"),
        pytest.param(
            "https://my_user@host.example/dbt/manifest.json", {}, id="user_only"
        ),
        pytest.param(
            "https://ghp_aB3dE5gH7jK9mN1p%40Q@host.example/dbt/manifest.json",
            {
                "f.userinfo_token.verbatim": "ghp_aB3dE5gH7jK9mN1p%40Q",
                "f.userinfo_token": "ghp_aB3dE5gH7jK9mN1p@Q",
            },
            id="token_as_user_name",
        ),
        pytest.param(
            "https://a-long-example-token:@host.example/dbt/manifest.json",
            {
                "f.userinfo_token.verbatim": "a-long-example-token",
                "f.userinfo_token": "a-long-example-token",
            },
            id="token_with_empty_password",
        ),
        pytest.param(
            "https://a-long-example-token:x-oauth-basic@host.example/manifest.json",
            {
                "f.userinfo_password.verbatim": "x-oauth-basic",
                "f.userinfo_password": "x-oauth-basic",
                "f.userinfo_token.verbatim": "a-long-example-token",
                "f.userinfo_token": "a-long-example-token",
            },
            id="token_with_placeholder_password",
        ),
        pytest.param(
            "https://my_user:my%40password@host.example:8443/dbt/manifest.json",
            {
                "f.userinfo_password.verbatim": "my%40password",
                "f.userinfo_password": "my@password",
            },
            id="userinfo_password_verbatim_and_decoded",
        ),
        pytest.param(
            "https://host.example/manifest.json?X-Amz-Credential=a%2Fb&X-Amz-Signature=sig#frag",
            {
                "f.query.verbatim": "X-Amz-Credential=a%2Fb&X-Amz-Signature=sig",
                "f.query": "X-Amz-Credential=a/b&X-Amz-Signature=sig",
            },
            id="whole_query_without_fragment",
        ),
        pytest.param(
            # urlparse rejects the unbalanced bracket; the raw read still finds it.
            "https://my_user:my_password@[2001:db8::1/manifest.json",
            {
                "f.userinfo_password.verbatim": "my_password",
                "f.userinfo_password": "my_password",
            },
            id="unparseable_url",
        ),
        pytest.param("s3://bucket/manifest.json?a=b", {}, id="not_http"),
    ],
)
def test_http_url_secrets(url: str, expected: Dict[str, str]) -> None:
    assert http_url_secrets("f", url) == expected
