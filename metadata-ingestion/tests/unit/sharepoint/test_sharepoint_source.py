from datetime import datetime, timezone
from typing import Dict, Iterable, List
from unittest.mock import MagicMock, patch

import pytest
from unstructured.partition.common import UnsupportedFileFormatError

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.embeddings import ServerEmbeddingRunError
from datahub.ingestion.source.sharepoint.sharepoint_client import (
    SharePointClientError,
    SharePointDrive,
    SharePointItem,
    SharePointPage,
    SharePointSite,
)
from datahub.ingestion.source.sharepoint.sharepoint_config import (
    DEFAULT_DOCUMENT_FILE_TYPES,
    SharePointSourceConfig,
)
from datahub.ingestion.source.sharepoint.sharepoint_source import (
    SharePointSource,
    _has_parser,
    _strip_html,
)
from datahub.metadata.schema_classes import DocumentInfoClass

_SOURCE_MODULE = "datahub.ingestion.source.sharepoint.sharepoint_source"


def _config(**overrides: object) -> SharePointSourceConfig:
    base: Dict[str, object] = {
        "auth": {
            "tenant_id": "tenant-abc",
            "client_id": "app-123",
            "client_secret": "secret-xyz",
        },
        "site": {
            "hostname": "myorg.sharepoint.com",
        },
    }
    base.update(overrides)
    return SharePointSourceConfig.model_validate(base)


@pytest.fixture
def ctx() -> PipelineContext:
    return PipelineContext(run_id="test-run")


def _make_site(
    site_id: str = "site-1",
    name: str = "Engineering",
    path: str = "/sites/Engineering",
) -> SharePointSite:
    return SharePointSite(
        id=site_id,
        name=name,
        display_name=name,
        web_url=f"https://myorg.sharepoint.com{path}",
        server_relative_url=path,
    )


def _make_drive(
    drive_id: str = "drive-1",
    name: str = "Documents",
    drive_type: str = "documentLibrary",
) -> SharePointDrive:
    return SharePointDrive(
        id=drive_id,
        name=name,
        drive_type=drive_type,
        web_url=f"https://myorg.sharepoint.com/sites/Eng/{name}",
    )


def _make_item(
    item_id: str = "item-1",
    name: str = "data.csv",
    size: int = 1024,
) -> SharePointItem:
    return SharePointItem(
        id=item_id,
        name=name,
        web_url=f"https://myorg.sharepoint.com/sites/Eng/Docs/{name}",
        size=size,
        last_modified=datetime(2024, 3, 15, 12, 0, 0, tzinfo=timezone.utc),
        created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        mime_type="text/csv",
        download_url="https://download.example.com/data.csv",
        parent_path="",
        is_folder=False,
    )


def _make_page(
    page_id: str = "page-1",
    title: str = "Welcome",
    site_path: str = "/sites/Engineering",
) -> SharePointPage:
    return SharePointPage(
        id=page_id,
        title=title,
        web_url=f"https://myorg.sharepoint.com{site_path}/SitePages/{title}.aspx",
        last_modified=datetime(2024, 6, 1, tzinfo=timezone.utc),
        created=datetime(2024, 5, 1, tzinfo=timezone.utc),
        content_html="",
    )


def _failure_titles(source: SharePointSource) -> List[str]:
    return [f.title or "" for f in source.report.failures]


def _source_with_client(cfg: SharePointSourceConfig, ctx: PipelineContext) -> tuple:
    with patch(f"{_SOURCE_MODULE}.SharePointClient") as MockClient:
        source = SharePointSource(cfg, ctx)
    source.chunking_source = None  # type: ignore[assignment]
    return source, MockClient.return_value


def _collect_workunits(source: SharePointSource) -> List[MetadataWorkUnit]:
    return list(source.get_workunits())


def test_strip_html_removes_tags() -> None:
    html = "<h1>Title</h1><p>Some <strong>text</strong> here.</p>"
    result = _strip_html(html)
    assert "<" not in result
    assert "Title" in result
    assert "text" in result


def test_strip_html_collapses_whitespace() -> None:
    html = "<p>  Lots   of   spaces  </p>"
    result = _strip_html(html)
    assert "  " not in result
    assert "Lots of spaces" in result


def test_strip_html_empty_string() -> None:
    assert _strip_html("") == ""


def test_source_initialises_data_lake_mode(ctx: PipelineContext) -> None:
    cfg = _config(mode="data_lake")
    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ):
        source = SharePointSource(cfg, ctx)
    assert source.platform == "sharepoint"
    assert source.document_builder is None
    assert source.chunking_source is None


def test_source_initialises_document_mode(ctx: PipelineContext) -> None:
    cfg = _config(mode="document")
    # DocumentChunkingSource is imported inline inside __init__, so patch at its origin.
    with (
        patch("datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentEntityBuilder"
        ),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentChunkingSource"
        ),
    ):
        source = SharePointSource(cfg, ctx)
    assert source.platform == "sharepoint"


def test_source_create_factory(ctx: PipelineContext) -> None:
    config_dict = {
        "auth": {"tenant_id": "t", "client_id": "c", "client_secret": "s"},
        "site": {"hostname": "myorg.sharepoint.com"},
        "mode": "data_lake",
    }
    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ):
        source = SharePointSource.create(config_dict, ctx)
    assert isinstance(source, SharePointSource)


def test_data_lake_emits_dataset_workunit(ctx: PipelineContext) -> None:
    cfg = _config(mode="data_lake", file_types=["csv"])
    site = _make_site()
    drive = _make_drive()
    item = _make_item()

    with (
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
        ) as MockClient,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.infer_schema",
            return_value=None,
        ),
    ):
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([site])
        mock_client.list_drives.return_value = iter([drive])
        mock_client.list_items_recursive.return_value = iter([item])
        mock_client.download_file_bytes.return_value = b"col1,col2\n1,2\n3,4\n"

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        workunits = list(source.get_workunits_internal())

    urn_wus = [wu for wu in workunits if "urn:li:dataset:" in wu.id]
    assert len(urn_wus) >= 1


def test_data_lake_skips_unsupported_extension(ctx: PipelineContext) -> None:
    cfg = _config(mode="data_lake", file_types=["csv"])
    site = _make_site()
    drive = _make_drive()
    docx_item = _make_item(name="report.docx")

    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ) as MockClient:
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([site])
        mock_client.list_drives.return_value = iter([drive])
        mock_client.list_items_recursive.return_value = iter([docx_item])

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        list(source.get_workunits_internal())

    assert source.report.files_skipped == 1
    assert source.report.files_processed == 0


def test_data_lake_max_files_enforced(ctx: PipelineContext) -> None:
    cfg = _config(mode="data_lake", file_types=["csv"], max_files=2)
    site = _make_site()
    drive = _make_drive()
    items = [_make_item(item_id=f"item-{i}", name=f"file{i}.csv") for i in range(5)]

    with (
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
        ) as MockClient,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.infer_schema",
            return_value=None,
        ),
    ):
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([site])
        mock_client.list_drives.return_value = iter([drive])
        mock_client.list_items_recursive.return_value = iter(items)
        mock_client.download_file_bytes.return_value = b"a,b\n1,2\n"

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        list(source.get_workunits_internal())

    assert source.report.files_processed <= 2


def test_data_lake_site_pattern_filters_sites(ctx: PipelineContext) -> None:
    cfg = _config(
        mode="data_lake",
        file_types=["csv"],
        site={
            "hostname": "myorg.sharepoint.com",
            "site_pattern": {"allow": ["/sites/Engineering"]},
        },
    )
    eng_site = _make_site(path="/sites/Engineering")
    hr_site = _make_site(site_id="site-2", name="HR", path="/sites/HR")

    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ) as MockClient:
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([eng_site, hr_site])
        mock_client.list_drives.return_value = iter([])
        mock_client.list_items_recursive.return_value = iter([])

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        list(source.get_workunits_internal())

    assert source.report.sites_scanned == 2
    assert source.report.sites_processed == 1


def test_site_paths_read_configured_sites_without_search(ctx: PipelineContext) -> None:
    cfg = _config(
        mode="data_lake",
        file_types=["csv"],
        site={
            "hostname": "myorg.sharepoint.com",
            "site_paths": ["/sites/Engineering", "/sites/Missing"],
        },
    )

    def get_site(path: str) -> SharePointSite:
        if path == "/sites/Missing":
            raise SharePointClientError(403, "Access denied")
        return _make_site(path=path)

    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ) as MockClient:
        mock_client = MockClient.return_value
        mock_client.get_site.side_effect = get_site
        mock_client.list_drives.return_value = iter([])
        mock_client.list_items_recursive.return_value = iter([])

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        list(source.get_workunits_internal())

    mock_client.list_sites.assert_not_called()
    assert source.report.sites_processed == 1
    # An unreadable configured site is a failure, so stale-entity removal keeps
    # what it held.
    assert [f.title for f in source.report.failures] == [
        "Configured SharePoint site could not be read"
    ]


def test_document_mode_emits_document_workunit(ctx: PipelineContext) -> None:
    cfg = _config(mode="document", ingest_pages=True, ingest_files=False)
    site = _make_site()
    page = _make_page()

    mock_chunking = MagicMock()
    mock_chunking.report = MagicMock(
        num_documents_with_embeddings=0,
        num_embedding_failures=0,
        embedding_failures=[],
        num_documents_limit_reached=False,
    )
    mock_chunking.process_elements_inline.return_value = iter([])

    with (
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
        ) as MockClient,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentEntityBuilder"
        ),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentChunkingSource"
        ),
    ):
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([site])
        mock_client.list_pages.return_value = iter([page])
        mock_client.get_page_html.return_value = "<p>Welcome to Engineering Hub</p>"

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        source.chunking_source = mock_chunking

        workunits = list(source.get_workunits_internal())

    assert len(workunits) >= 1
    assert source.report.pages_scanned == 1
    assert source.report.pages_processed == 1


def test_document_mode_max_documents_enforced(ctx: PipelineContext) -> None:
    cfg = _config(
        mode="document",
        ingest_pages=True,
        ingest_files=False,
        max_documents=1,
    )
    site = _make_site()
    pages = [_make_page(page_id=f"p{i}", title=f"Page {i}") for i in range(3)]

    mock_chunking = MagicMock()
    mock_chunking.report = MagicMock(
        num_documents_with_embeddings=0,
        num_embedding_failures=0,
        embedding_failures=[],
        num_documents_limit_reached=False,
    )
    mock_chunking.process_elements_inline.return_value = iter([])

    with (
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
        ) as MockClient,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentEntityBuilder"
        ),
    ):
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([site])
        mock_client.list_pages.return_value = iter(pages)
        mock_client.get_page_html.return_value = "<p>Content</p>"

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        source.chunking_source = mock_chunking

        workunits = list(source.get_workunits_internal())

    assert source.report.num_documents_limit_reached
    assert source.report.pages_processed == 1
    assert {wu.get_urn() for wu in workunits} == {
        "urn:li:document:sharepoint-myorg.sharepoint.com-p0"
    }
    assert _failure_titles(source) == ["SharePoint ingestion limit reached"]


def test_document_mode_page_failure_continues(ctx: PipelineContext) -> None:
    cfg = _config(
        mode="document",
        ingest_pages=True,
        ingest_files=False,
        advanced={"continue_on_failure": True},
    )
    site = _make_site()
    good_page = _make_page(page_id="good", title="Good Page")
    bad_page = _make_page(page_id="bad", title="Bad Page")

    mock_chunking = MagicMock()
    mock_chunking.report = MagicMock(
        num_documents_with_embeddings=0,
        num_embedding_failures=0,
        embedding_failures=[],
        num_documents_limit_reached=False,
    )
    mock_chunking.process_elements_inline.return_value = iter([])

    def fake_get_html(site_id: str, page_id: str) -> str:
        if page_id == "bad":
            raise ValueError("Simulated failure")
        return "<p>Good content</p>"

    with (
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
        ) as MockClient,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentEntityBuilder"
        ),
    ):
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([site])
        mock_client.list_pages.return_value = iter([bad_page, good_page])
        mock_client.get_page_html.side_effect = fake_get_html

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        source.chunking_source = mock_chunking

        list(source.get_workunits_internal())

    assert source.report.pages_failed == 1
    assert source.report.pages_processed == 1


def test_test_connection_success() -> None:
    config_dict = {
        "auth": {"tenant_id": "t", "client_id": "c", "client_secret": "s"},
        "site": {"hostname": "myorg.sharepoint.com"},
    }
    mock_site = _make_site()

    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ) as MockClient:
        mock_client = MockClient.return_value
        mock_client.test_connectivity.return_value = None
        mock_client.list_sites.return_value = iter([mock_site])

        report = SharePointSource.test_connection(config_dict)

    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable


def test_test_connection_invalid_config() -> None:
    report = SharePointSource.test_connection({"auth": {}})
    assert report.internal_failure


def test_test_connection_auth_failure() -> None:
    config_dict = {
        "auth": {"tenant_id": "t", "client_id": "c", "client_secret": "bad-secret"},
        "site": {"hostname": "myorg.sharepoint.com"},
    }

    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ) as MockClient:
        mock_client = MockClient.return_value
        mock_client.test_connectivity.side_effect = SharePointClientError(
            401, "Unauthorized"
        )

        report = SharePointSource.test_connection(config_dict)

    assert report.basic_connectivity is not None
    assert not report.basic_connectivity.capable


def test_report_aggregates_embedding_stats(ctx: PipelineContext) -> None:
    cfg = _config(mode="document")

    mock_chunking = MagicMock()
    mock_chunking.report = MagicMock(
        num_documents_with_embeddings=5,
        num_embedding_failures=1,
        embedding_failures=["doc-1"],
    )

    with (
        patch("datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentEntityBuilder"
        ),
    ):
        source = SharePointSource(cfg, ctx)
        source.chunking_source = mock_chunking

    report = source.get_report()
    assert report.num_documents_with_embeddings == 5
    assert report.num_embedding_failures == 1


def test_personal_sites_skipped_by_default(ctx: PipelineContext) -> None:
    cfg = _config(mode="data_lake", file_types=["csv"])
    personal_site = _make_site(
        site_id="personal-1",
        name="jane_doe",
        path="/personal/jane_doe_contoso_com",
    )
    regular_site = _make_site()
    drive = _make_drive()
    item = _make_item()

    with (
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
        ) as MockClient,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.infer_schema",
            return_value=None,
        ),
    ):
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([personal_site, regular_site])
        mock_client.list_drives.return_value = iter([drive])
        mock_client.list_items_recursive.return_value = iter([item])

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        list(source.get_workunits_internal())

    assert source.report.sites_scanned == 2
    assert source.report.sites_processed == 1


def test_personal_sites_included_when_disabled(ctx: PipelineContext) -> None:
    cfg = _config(
        mode="data_lake",
        file_types=["csv"],
        site={"hostname": "myorg.sharepoint.com", "skip_personal_sites": False},
    )
    personal_site = _make_site(
        site_id="personal-1",
        name="jane_doe",
        path="/personal/jane_doe_contoso_com",
    )
    drive = _make_drive()
    item = _make_item()

    with (
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
        ) as MockClient,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.infer_schema",
            return_value=None,
        ),
    ):
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([personal_site])
        mock_client.list_drives.return_value = iter([drive])
        mock_client.list_items_recursive.return_value = iter([item])

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        list(source.get_workunits_internal())

    assert source.report.sites_processed == 1


def test_pdf_file_produces_dataset_without_schema_download(
    ctx: PipelineContext,
) -> None:
    cfg = _config(mode="data_lake", file_types=["csv", "pdf"])
    site = _make_site()
    drive = _make_drive()
    pdf_item = SharePointItem(
        id="pdf-1",
        name="report.pdf",
        web_url="https://myorg.sharepoint.com/sites/Eng/Docs/report.pdf",
        size=50000,
        last_modified=datetime(2024, 3, 15, 12, 0, 0, tzinfo=timezone.utc),
        created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        mime_type="application/pdf",
        download_url="https://download.example.com/report.pdf",
        parent_path="",
        is_folder=False,
    )

    with patch(
        "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"
    ) as MockClient:
        mock_client = MockClient.return_value
        mock_client.list_sites.return_value = iter([site])
        mock_client.list_drives.return_value = iter([drive])
        mock_client.list_items_recursive.return_value = iter([pdf_item])

        source = SharePointSource(cfg, ctx)
        source.client = mock_client
        workunits = list(source.get_workunits_internal())

    dataset_wus = [wu for wu in workunits if "urn:li:dataset:" in wu.id]
    assert len(dataset_wus) >= 1
    mock_client.download_file_bytes.assert_not_called()


def test_source_initialises_both_mode(ctx: PipelineContext) -> None:
    cfg = _config(mode="both")
    with (
        patch("datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentEntityBuilder"
        ),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentChunkingSource"
        ),
    ):
        source = SharePointSource(cfg, ctx)
    assert source.document_builder is not None
    assert source.chunking_source is not None


def test_both_mode_calls_both_workunits(ctx: PipelineContext) -> None:
    cfg = _config(mode="both", file_types=["csv"])

    with (
        patch("datahub.ingestion.source.sharepoint.sharepoint_source.SharePointClient"),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentEntityBuilder"
        ),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.DocumentChunkingSource"
        ),
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointSource._get_data_lake_workunits"
        ) as mock_data_lake,
        patch(
            "datahub.ingestion.source.sharepoint.sharepoint_source.SharePointSource._get_document_workunits"
        ) as mock_document,
    ):
        mock_data_lake.return_value = iter([])
        mock_document.return_value = iter([])
        source = SharePointSource(cfg, ctx)
        list(source.get_workunits_internal())

    mock_data_lake.assert_called_once()
    mock_document.assert_called_once()


def test_site_discovery_failure_is_reported_as_failure(ctx: PipelineContext) -> None:
    source, client = _source_with_client(_config(mode="data_lake"), ctx)
    client.list_sites.side_effect = SharePointClientError(403, "Access denied")

    assert list(source.get_workunits_internal()) == []
    assert _failure_titles(source) == ["SharePoint sites could not be listed"]


def test_discovery_walks_subsites_in_listing_order(ctx: PipelineContext) -> None:
    source, client = _source_with_client(_config(mode="data_lake"), ctx)
    eng = _make_site("eng", "Eng", "/sites/Eng")
    hr = _make_site("hr", "HR", "/sites/HR")
    personal = _make_site("me", "Me", "/personal/me")
    team = _make_site("team", "Team", "/sites/Eng/Team")
    client.list_sites.return_value = iter([eng, hr, personal])
    subsites = {"eng": [team], "team": [eng]}
    client.list_subsites.side_effect = lambda site_id: iter(subsites.get(site_id, []))

    paths = [site.path for site in source._iter_sites()]

    assert paths == ["/sites/Eng", "/sites/HR", "/personal/me", "/sites/Eng/Team"]
    # Personal sites are dropped later anyway; walking them costs a call each.
    walked = [c.args[0] for c in client.list_subsites.call_args_list]
    assert walked == ["eng", "hr", "team"]
    assert not source.report.failures


def test_subsite_listing_failure_does_not_stop_discovery(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(_config(mode="data_lake"), ctx)
    locked = _make_site("locked", "Locked", "/sites/Locked")
    eng = _make_site("eng", "Eng", "/sites/Eng")
    team = _make_site("team", "Team", "/sites/Eng/Team")
    client.list_sites.return_value = iter([locked, eng])

    def list_subsites(site_id: str) -> Iterable[SharePointSite]:
        if site_id == "locked":
            raise SharePointClientError(423, "Locked")
        return iter([team] if site_id == "eng" else [])

    client.list_subsites.side_effect = list_subsites

    paths = [site.path for site in source._iter_sites()]

    assert paths == ["/sites/Locked", "/sites/Eng", "/sites/Eng/Team"]
    # A failure, so stale-entity removal keeps the unlisted subsites' entities.
    assert _failure_titles(source) == ["SharePoint subsites could not be listed"]


def test_site_error_is_reported_as_failure(ctx: PipelineContext) -> None:
    source, client = _source_with_client(_config(mode="data_lake"), ctx)
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.side_effect = SharePointClientError(500, "Server error")

    list(source.get_workunits_internal())

    assert source.report.sites_failed == 1
    assert _failure_titles(source) == ["SharePoint site could not be read"]


def test_files_outside_file_types_are_counted_not_warned(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(mode="data_lake", file_types=["parquet"]), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter(
        [_make_item(item_id=f"i{i}", name=f"f{i}.docx") for i in range(3)]
    )

    list(source.get_workunits_internal())

    assert source.report.files_skipped == 3
    assert len(source.report.warnings) == 0
    assert len(source.report.failures) == 0


def test_max_files_reached_is_reported_as_failure(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="data_lake", file_types=["csv"], max_files=1), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter(
        [_make_item(item_id=f"i{i}", name=f"f{i}.csv", size=0) for i in range(2)]
    )

    list(source.get_workunits_internal())

    assert source.report.files_processed == 1
    assert _failure_titles(source) == ["SharePoint ingestion limit reached"]


def test_pages_listing_failure_is_reported_and_files_still_read(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=True, ingest_files=True), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_pages.side_effect = SharePointClientError(403, "Forbidden")
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter([])

    list(source.get_workunits_internal())

    client.list_drives.assert_called_once()
    assert _failure_titles(source) == ["SharePoint pages could not be listed"]


def _doc_items() -> List[SharePointItem]:
    return [
        _make_item(item_id="file-a", name="a.docx"),
        _make_item(item_id="file-b", name="b.docx"),
    ]


def test_document_files_get_distinct_urns(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=False, ingest_files=True), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter(_doc_items())
    client.download_file_bytes.return_value = b"content"

    with patch(f"{_SOURCE_MODULE}.partition", return_value=["Some text"]):
        workunits = list(source.get_workunits_internal())

    assert {wu.get_urn() for wu in workunits} == {
        "urn:li:document:sharepoint-myorg.sharepoint.com-file-drive-1-file-a",
        "urn:li:document:sharepoint-myorg.sharepoint.com-file-drive-1-file-b",
    }
    assert source.report.doc_files_processed == 2


def test_document_file_types_limit_ingested_files(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(
            mode="document",
            ingest_pages=False,
            ingest_files=True,
            document_file_types=["pdf"],
        ),
        ctx,
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter(_doc_items())

    assert list(source.get_workunits_internal()) == []
    assert source.report.doc_files_scanned == 0


def test_document_partition_failure_is_reported_as_failure(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=False, ingest_files=True), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter(_doc_items()[:1])
    client.download_file_bytes.return_value = b"content"

    with patch(f"{_SOURCE_MODULE}.partition", side_effect=ValueError("bad file")):
        list(source.get_workunits_internal())

    assert source.report.doc_files_failed == 1
    assert _failure_titles(source) == ["SharePoint document file could not be ingested"]


def test_no_platform_info_emitted(ctx: PipelineContext) -> None:
    source, client = _source_with_client(_config(mode="data_lake"), ctx)
    client.list_sites.return_value = iter([])

    assert list(source.get_workunits_internal()) == []


@pytest.mark.parametrize(
    "error",
    [
        UnsupportedFileFormatError("no parser"),
        ImportError("partition_xlsx() is not available"),
    ],
)
def test_unparseable_document_content_is_skipped_not_failed(
    ctx: PipelineContext, error: Exception
) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=False, ingest_files=True), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter(_doc_items()[:1])
    client.download_file_bytes.return_value = b"content"

    with patch(
        f"{_SOURCE_MODULE}.partition",
        side_effect=error,
    ):
        list(source.get_workunits_internal())

    assert source.report.doc_files_skipped == 1
    assert len(source.report.failures) == 0
    assert [w.title for w in source.report.warnings] == [
        "SharePoint document file type cannot be parsed"
    ]


def test_document_count_equal_to_limit_is_not_a_failure(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(
            mode="document", ingest_pages=True, ingest_files=False, max_documents=2
        ),
        ctx,
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_pages.return_value = iter(
        [_make_page(page_id=f"p{i}") for i in range(2)]
    )
    client.get_page_html.return_value = "<p>Content</p>"

    list(source.get_workunits_internal())

    assert source.report.pages_processed == 2
    assert not source.report.num_documents_limit_reached
    assert len(source.report.failures) == 0


def test_chunking_source_limit_is_disabled(ctx: PipelineContext) -> None:
    with patch(f"{_SOURCE_MODULE}.SharePointClient"):
        source = SharePointSource(_config(mode="document", max_documents=5), ctx)
    assert source.chunking_source.config.max_documents == -1


def test_server_embedding_error_stops_the_run(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=True, ingest_files=False), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_pages.return_value = iter([_make_page()])
    client.get_page_html.return_value = "<p>Content</p>"
    chunking = MagicMock()
    chunking.process_elements_inline.side_effect = ServerEmbeddingRunError("down")
    source.chunking_source = chunking

    with pytest.raises(ServerEmbeddingRunError):
        list(source.get_workunits_internal())


def test_site_without_pages_library_is_not_a_failure(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=True, ingest_files=False), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_pages.side_effect = SharePointClientError(404, "Not found")

    list(source.get_workunits_internal())

    assert source.report.pages_unavailable_sites == 1
    assert len(source.report.failures) == 0


def test_sites_listed_once_in_both_mode(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="both", ingest_pages=False, ingest_files=False), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([])

    list(source.get_workunits_internal())

    client.list_sites.assert_called_once()


def test_both_mode_counts_each_site_and_library_once(ctx: PipelineContext) -> None:
    source, client = _source_with_client(_config(mode="both", ingest_pages=False), ctx)
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = [_make_drive()]
    client.list_items_recursive.return_value = []

    list(source.get_workunits_internal())

    assert client.list_drives.call_count == 2
    assert source.report.sites_scanned == 1
    assert source.report.sites_processed == 1
    assert source.report.libraries_scanned == 1


def test_both_mode_site_failed_in_one_mode_is_not_processed(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(_config(mode="both", ingest_pages=False), ctx)
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.side_effect = [[], SharePointClientError(503, "Unavailable")]

    list(source.get_workunits_internal())

    assert source.report.sites_processed == 0
    assert source.report.sites_failed == 1
    assert source.report.failed_sites == ["/sites/Engineering"]


def test_same_item_id_in_two_drives_makes_two_documents(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=False), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = [
        _make_drive(drive_id="drive-1"),
        _make_drive(drive_id="drive-2", name="Archive"),
    ]
    client.list_items_recursive.return_value = [
        _make_item(item_id="file-a", name="a.docx")
    ]
    client.download_file_bytes.return_value = b"content"

    with patch(f"{_SOURCE_MODULE}.partition", return_value=["Some text"]):
        workunits = list(source.get_workunits_internal())

    assert {wu.get_urn() for wu in workunits} == {
        "urn:li:document:sharepoint-myorg.sharepoint.com-file-drive-1-file-a",
        "urn:li:document:sharepoint-myorg.sharepoint.com-file-drive-2-file-a",
    }


@pytest.mark.parametrize("extension", sorted(DEFAULT_DOCUMENT_FILE_TYPES))
def test_default_document_types_have_a_parser(extension: str) -> None:
    assert _has_parser(extension)


def test_parser_that_fails_to_load_is_not_available() -> None:
    with patch(
        f"{_SOURCE_MODULE}.importlib.import_module",
        side_effect=OSError("cannot open shared object file"),
    ):
        assert not _has_parser("docx")


def test_missing_parser_is_one_failure_and_other_types_are_read(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(
            mode="document",
            ingest_pages=False,
            document_file_types=["doc", "docx"],
        ),
        ctx,
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = [_make_drive()]
    client.list_items_recursive.return_value = [
        _make_item(item_id="old-1", name="old-1.doc"),
        _make_item(item_id="old-2", name="old-2.doc"),
        _make_item(item_id="new", name="new.docx"),
    ]
    client.download_file_bytes.return_value = b"content"

    with (
        patch(f"{_SOURCE_MODULE}.shutil.which", return_value=None),
        patch(f"{_SOURCE_MODULE}.partition", return_value=["Some text"]),
    ):
        workunits = list(source.get_workunits_internal())

    assert _failure_titles(source) == ["SharePoint document parsers are not installed"]
    assert list(source.report.failures[0].context) == ["doc"]
    assert source.report.doc_files_skipped == 2
    assert {wu.get_urn() for wu in workunits} == {
        "urn:li:document:sharepoint-myorg.sharepoint.com-file-drive-1-new"
    }


def test_page_canvas_error_is_reported_as_page_failure(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=True, ingest_files=False), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_pages.return_value = iter([_make_page()])
    client.get_page_html.side_effect = SharePointClientError(503, "Unavailable")

    assert list(source.get_workunits_internal()) == []
    assert source.report.pages_failed == 1
    assert _failure_titles(source) == ["SharePoint page could not be ingested"]


def test_oversized_data_lake_file_is_ingested_without_schema(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(mode="data_lake", file_types=["csv"], max_file_size_mb=1), ctx
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter([_make_item(size=2 * 1024 * 1024)])

    workunits = list(source.get_workunits_internal())

    client.download_file_bytes.assert_not_called()
    assert source.report.files_processed == 1
    assert source.report.files_too_large == 1
    assert any("dataset" in wu.get_urn() for wu in workunits)


def test_oversized_document_file_is_skipped_with_warning(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(
            mode="document",
            ingest_pages=False,
            ingest_files=True,
            max_file_size_mb=1,
        ),
        ctx,
    )
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter(
        [_make_item(name="big.docx", size=2 * 1024 * 1024)]
    )

    assert list(source.get_workunits_internal()) == []
    client.download_file_bytes.assert_not_called()
    assert len(source.report.failures) == 0
    assert [w.title for w in source.report.warnings] == [
        "SharePoint document file over max_file_size_mb"
    ]
    assert source.report.doc_files_skipped == 1


def test_document_file_without_download_url_is_still_ingested(
    ctx: PipelineContext,
) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=False, ingest_files=True), ctx
    )
    item = _make_item(item_id="file-a", name="a.docx")
    item.download_url = None
    client.list_sites.return_value = iter([_make_site()])
    client.list_drives.return_value = iter([_make_drive()])
    client.list_items_recursive.return_value = iter([item])
    client.download_file_bytes.return_value = b"content"

    with patch(f"{_SOURCE_MODULE}.partition", return_value=["Some text"]):
        workunits = list(source.get_workunits_internal())

    assert {wu.get_urn() for wu in workunits} == {
        "urn:li:document:sharepoint-myorg.sharepoint.com-file-drive-1-file-a"
    }


def test_strip_html_decodes_entities() -> None:
    assert _strip_html("<p>R&amp;D&nbsp;plan</p>") == "R&D plan"


def test_page_with_only_markup_uses_its_title(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=True, ingest_files=False), ctx
    )
    page = _make_page()
    client.list_sites.return_value = iter([_make_site()])
    client.list_pages.return_value = iter([page])
    client.get_page_html.return_value = "<p>&nbsp;</p>"

    workunits = list(source.get_workunits_internal())

    texts = [
        info.contents.text
        for wu in workunits
        for info in [wu.get_aspect_of_type(DocumentInfoClass)]
        if info is not None
    ]
    assert texts == [page.title]


def test_page_without_canvas_skips_canvas_fetch(ctx: PipelineContext) -> None:
    source, client = _source_with_client(
        _config(mode="document", ingest_pages=True, ingest_files=False), ctx
    )
    page = _make_page()
    page.has_canvas = False
    client.list_sites.return_value = iter([_make_site()])
    client.list_pages.return_value = iter([page])

    workunits = list(source.get_workunits_internal())

    client.get_page_html.assert_not_called()
    assert source.report.pages_processed == 1
    assert workunits
