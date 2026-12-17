from datetime import datetime
from types import SimpleNamespace
from typing import Any, Callable, Dict, Iterator, List, Optional, Set
from unittest.mock import MagicMock, patch

import pytest
from azure.core.exceptions import (
    AzureError,
    ClientAuthenticationError,
    HttpResponseError,
    ResourceNotFoundError,
    ServiceRequestError,
    ServiceResponseError,
)

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.abs.source import ABSSource

_TREE: Dict[str, List[str]] = {
    "data/": ["data/a", "data/b"],
    "data/a/": ["data/a/t1", "data/a/t2"],
    "data/b/": ["data/b/t3"],
    "other/": ["other/t4"],
}


def _source(
    include: str, emit_folders_only: bool = False, *more_includes: str
) -> ABSSource:
    return ABSSource.create(
        {
            "path_specs": [
                {"include": include, "emit_folders_only": emit_folders_only},
                *({"include": more} for more in more_includes),
            ],
            "azure_config": {
                "account_name": "acct",
                "container_name": "media",
                "sas_token": "dummy",
            },
        },
        PipelineContext(run_id="abs-listing-errors-test"),
    )


def _list_folders(
    failing: Dict[str, Exception],
) -> Callable[..., Iterator[str]]:
    def fake(
        container_name: str,
        prefix: str,
        azure_config: object = None,
        name_startswith: str = "",
    ) -> Iterator[str]:
        # The real list_folders is a generator that fails while it is iterated, after
        # yielding what it already listed, so the fake does the same.
        children = [
            f
            for f in _TREE.get(prefix, [])
            if f.rsplit("/", 1)[-1].startswith(name_startswith)
        ]
        if prefix in failing:
            yield from children[:1]
            raise failing[prefix]
        yield from children

    return fake


def _blob_client(failing_prefixes: Optional[Dict[str, Exception]] = None) -> MagicMock:
    failing = failing_prefixes or {}

    def list_blobs(name_starts_with: str, results_per_page: int) -> Iterator:
        for part in range(2):
            # A failing listing returns its first page before it fails.
            if part == 1 and name_starts_with in failing:
                raise failing[name_starts_with]
            yield SimpleNamespace(
                name=f"{name_starts_with}part-{part}.csv",
                last_modified=datetime(2026, 1, 1),
                size=10,
            )

    service = MagicMock()
    service.get_container_client.return_value.list_blobs.side_effect = list_blobs
    return service


def _listed_tables(
    source: ABSSource,
    folder_failures: Dict[str, Exception],
    blob_failures: Optional[Dict[str, Exception]] = None,
) -> Set[str]:
    with (
        patch(
            "datahub.ingestion.source.azure.abs_folder_utils.list_folders",
            side_effect=_list_folders(folder_failures),
        ),
        patch(
            "datahub.ingestion.source.azure.azure_common.AzureConnectionConfig.get_blob_service_client",
            return_value=_blob_client(blob_failures),
        ),
    ):
        path_spec = source.source_config.path_specs[0]
        return {
            table.rel_path.split("/")[2] for table in source.abs_browser(path_spec, 100)
        }


_TEMPLATED = "https://acct.blob.core.windows.net/media/data/*/{table}/*.csv"


def _listing_warning(source: ABSSource) -> Any:
    # A skipped listing is a warning plus a kept scope, so the run does not fail and
    # stale removal still runs for everything that was read.
    assert not source.report.failures
    assert source.report.paths_skipped_on_listing_error == 1
    [warning] = [
        w
        for w in source.report.warnings
        if w.title == "Failed to list Azure Blob Storage folder"
    ]
    assert len(source.state_provider.stale_removal_keeps.scopes) == 1
    return warning


def test_listing_error_in_one_folder_skips_only_that_folder() -> None:
    source = _source(_TEMPLATED)

    tables = _listed_tables(
        source, {"data/a/": ServiceResponseError("Connection closed")}
    )

    assert tables == {"t3"}
    warning = _listing_warning(source)
    assert "https://acct.blob.core.windows.net/media/data/a/" in warning.context[0]
    assert source.state_provider.stale_removal_keeps.covers(
        "urn:li:dataset:(urn:li:dataPlatform:abs,media/data/a/t1,PROD)"
    )
    assert not source.state_provider.stale_removal_keeps.covers(
        "urn:li:dataset:(urn:li:dataPlatform:abs,media/data/b/t3,PROD)"
    )


def test_listing_error_in_one_table_skips_only_that_table() -> None:
    source = _source(_TEMPLATED)

    tables = _listed_tables(
        source,
        {},
        blob_failures={"data/a/t1/": ServiceResponseError("Connection closed")},
    )

    assert tables == {"t2", "t3"}
    _listing_warning(source)


def test_listing_error_while_resolving_wildcards_skips_only_that_branch() -> None:
    source = _source(
        "https://acct.blob.core.windows.net/media/data/*/*/", emit_folders_only=True
    )
    with patch(
        "datahub.ingestion.source.azure.abs_folder_utils.list_folders",
        side_effect=_list_folders({"data/a/": ServiceResponseError("reset")}),
    ):
        folders = list(source.resolve_templated_folders("media", "data/*/*/"))

    assert folders == ["data/b/t3/"]
    _listing_warning(source)


def _http_error(status: int, error_code: str) -> HttpResponseError:
    error = HttpResponseError(message=error_code)
    error.status_code = status
    error.error_code = error_code  # type: ignore[attr-defined]
    return error


@pytest.mark.parametrize(
    "error",
    [
        ClientAuthenticationError("Server failed to authenticate the request."),
        _http_error(401, "InvalidAuthenticationInfo"),
        _http_error(403, "AuthorizationFailure"),
        _http_error(403, "AuthorizationSourceIPMismatch"),
        ServiceRequestError("Failed to resolve the account host."),
    ],
    ids=[
        "client_authentication",
        "http_401",
        "firewall_or_sas",
        "ip_firewall",
        "unreachable_host",
    ],
)
def test_account_wide_error_still_ends_the_run(error: AzureError) -> None:
    source = _source(_TEMPLATED)

    with pytest.raises(type(error)):
        _listed_tables(source, {"data/a/": error})


def _missing_container() -> ResourceNotFoundError:
    missing = ResourceNotFoundError("The specified container does not exist.")
    missing.error_code = "ContainerNotFound"  # type: ignore[attr-defined]
    return missing


def test_a_missing_container_is_a_failure() -> None:
    # A recipe reads one container, so a missing one means nothing was read: a
    # mistyped name or the wrong account must not soft-delete its datasets.
    source = _source(_TEMPLATED)

    tables = _listed_tables(source, {"data/": _missing_container()})

    assert tables == set()
    assert [f.title for f in source.report.failures] == ["Missing container"]
    assert not source.state_provider.stale_removal_keeps


def test_a_missing_container_in_a_full_scan_is_a_failure() -> None:
    source = _source("https://acct.blob.core.windows.net/media/data/*.csv")
    service = MagicMock()
    service.get_container_client.return_value.list_blobs.side_effect = (
        _missing_container()
    )

    with patch(
        "datahub.ingestion.source.azure.azure_common.AzureConnectionConfig.get_blob_service_client",
        return_value=service,
    ):
        assert list(source.get_workunits_internal()) == []

    assert [f.title for f in source.report.failures] == ["Missing container"]


def test_a_container_that_goes_missing_during_a_full_scan_still_ends_the_run() -> None:
    # Tables were already used, so catching it would ingest some of their files.
    source = _source("https://acct.blob.core.windows.net/media/data/*.csv")

    def list_blobs(name_starts_with: str, results_per_page: int) -> Iterator:
        yield SimpleNamespace(
            name="data/a.csv", last_modified=datetime(2026, 1, 1), size=10
        )
        raise _missing_container()

    service = MagicMock()
    service.get_container_client.return_value.list_blobs.side_effect = list_blobs

    with (
        patch(
            "datahub.ingestion.source.azure.azure_common.AzureConnectionConfig.get_blob_service_client",
            return_value=service,
        ),
        pytest.raises(ResourceNotFoundError),
    ):
        list(source.abs_browser(source.source_config.path_specs[0], 100))


def test_a_table_folder_is_summed_into_one_table() -> None:
    # Each table folder is reduced to its table while it is listed, not held as
    # one entry per blob.
    source = _source(_TEMPLATED)

    with (
        patch(
            "datahub.ingestion.source.azure.abs_folder_utils.list_folders",
            side_effect=_list_folders({}),
        ),
        patch(
            "datahub.ingestion.source.azure.azure_common.AzureConnectionConfig.get_blob_service_client",
            return_value=_blob_client(),
        ),
    ):
        tables = list(source.abs_browser(source.source_config.path_specs[0], 100))

    assert sorted(t.rel_path.split("/")[2] for t in tables) == ["t1", "t2", "t3"]
    assert {(t.number_of_files, t.size_in_bytes) for t in tables} == {(2, 20)}


def _fake_tree(tree: Dict[str, List[str]]) -> Callable[..., Iterator[str]]:
    def fake(
        container_name: str,
        prefix: str,
        azure_config: object = None,
        name_startswith: str = "",
    ) -> Iterator[str]:
        return iter(
            f
            for f in tree.get(prefix, [])
            if f.rsplit("/", 1)[-1].startswith(name_startswith)
        )

    return fake


@pytest.mark.parametrize(
    "prefix, expected",
    [
        ("data/ev*/", ["data/events/", "data/evals/", "data/events_raw/"]),
        ("data/*_raw/", ["data/events_raw/"]),
        ("data/ev*_raw/*/", ["data/events_raw/2026/"]),
        ("data/*-*/", ["data/a-b/"]),
        # A listed folder whose own name contains `*` is not expanded again.
        ("weird/*/", ["weird/x*y/"]),
    ],
)
def test_wildcard_inside_a_folder_name(prefix: str, expected: List[str]) -> None:
    tree = {
        "data/": [
            "data/events",
            "data/evals",
            "data/events_raw",
            "data/orders",
            "data/a-b",
        ],
        "weird/": ["weird/x*y"],
        "data/events_raw/": ["data/events_raw/2026"],
    }
    source = _source(
        f"https://acct.blob.core.windows.net/media/{prefix}", emit_folders_only=True
    )
    with patch(
        "datahub.ingestion.source.azure.abs_folder_utils.list_folders",
        side_effect=_fake_tree(tree),
    ):
        folders = list(source.resolve_templated_folders("media", prefix))

    assert folders == expected


def test_a_folder_scoped_permission_error_skips_only_that_folder() -> None:
    # An ACL on one folder of an ADLS Gen2 account denies only that folder.
    source = _source(_TEMPLATED)

    tables = _listed_tables(
        source, {"data/a/": _http_error(403, "AuthorizationPermissionMismatch")}
    )

    assert tables == {"t3"}
    _listing_warning(source)


def test_a_run_where_every_listing_failed_is_a_failure() -> None:
    source = _source(_TEMPLATED)

    with (
        patch(
            "datahub.ingestion.source.azure.abs_folder_utils.list_folders",
            side_effect=_list_folders({"data/": ServiceResponseError("reset")}),
        ),
        patch(
            "datahub.ingestion.source.azure.azure_common.AzureConnectionConfig.get_blob_service_client",
            return_value=_blob_client(),
        ),
    ):
        assert list(source.get_workunits_internal()) == []

    assert [f.title for f in source.report.failures] == [
        "Nothing ingested after failed listings"
    ]
    assert source.state_provider.stale_removal_keeps.covers(
        "urn:li:dataset:(urn:li:dataPlatform:abs,media/data/a/t1,PROD)"
    )


def test_a_failed_path_spec_beside_one_that_ingests_stays_a_warning() -> None:
    source = _source(
        _TEMPLATED,
        False,
        "https://acct.blob.core.windows.net/media/other/{table}/*.csv",
    )

    with (
        patch(
            "datahub.ingestion.source.azure.abs_folder_utils.list_folders",
            side_effect=_list_folders({"data/": ServiceResponseError("reset")}),
        ),
        patch(
            "datahub.ingestion.source.azure.azure_common.AzureConnectionConfig.get_blob_service_client",
            return_value=_blob_client(),
        ),
        patch.object(ABSSource, "get_fields", return_value=[]),
    ):
        urns = {wu.get_urn() for wu in source.get_workunits_internal()}

    assert "urn:li:dataset:(urn:li:dataPlatform:abs,media/other/t4,PROD)" in urns
    _listing_warning(source)
