from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest
import requests
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from datahub.ingestion.source.sharepoint.sharepoint_client import (
    SharePointClient,
    SharePointClientError,
    SharePointDrive,
    SharePointFileTooLargeError,
    SharePointItem,
    SharePointPage,
    SharePointSite,
)
from datahub.ingestion.source.sharepoint.sharepoint_config import SharePointAuthConfig

_CLIENT_MODULE = "datahub.ingestion.source.sharepoint.sharepoint_client"


@pytest.fixture
def auth_config() -> SharePointAuthConfig:
    return SharePointAuthConfig.model_validate(
        {
            "tenant_id": "tenant-abc",
            "client_id": "app-123",
            "client_secret": "secret-xyz",
        }
    )


@pytest.fixture
def client(auth_config: SharePointAuthConfig) -> SharePointClient:
    return SharePointClient(auth=auth_config, hostname="myorg.sharepoint.com")


def _make_mock_msal_app(access_token: str = "test-token") -> MagicMock:
    mock_app = MagicMock()
    mock_app.acquire_token_for_client.return_value = {"access_token": access_token}
    return mock_app


def test_sharepoint_site_from_graph_full() -> None:
    raw = {
        "id": "site-1",
        "name": "Engineering",
        "displayName": "Engineering Hub",
        "webUrl": "https://myorg.sharepoint.com/sites/Engineering",
        "serverRelativeUrl": "/sites/Engineering",
    }
    site = SharePointSite.from_graph(raw)
    assert site.id == "site-1"
    assert site.name == "Engineering"
    assert site.display_name == "Engineering Hub"
    assert site.path == "/sites/Engineering"


def test_sharepoint_site_path_normalises_missing_slash() -> None:
    raw = {
        "id": "site-2",
        "name": "Docs",
        "displayName": "Documentation",
        "webUrl": "https://myorg.sharepoint.com/sites/Docs",
        "serverRelativeUrl": "sites/Docs",
    }
    site = SharePointSite.from_graph(raw)
    assert site.path == "/sites/Docs"


def test_sharepoint_site_derives_path_from_url_when_missing() -> None:
    raw = {
        "id": "root",
        "name": "",
        "displayName": "Root",
        "webUrl": "https://myorg.sharepoint.com",
        "serverRelativeUrl": "",
    }
    site = SharePointSite.from_graph(raw)
    assert site.path.startswith("/")


def test_sharepoint_drive_from_graph() -> None:
    raw = {
        "id": "drive-1",
        "name": "Documents",
        "driveType": "documentLibrary",
        "webUrl": "https://myorg.sharepoint.com/sites/Eng/Shared%20Documents",
    }
    drive = SharePointDrive.from_graph(raw)
    assert drive.is_document_library
    assert drive.name == "Documents"


def test_sharepoint_drive_not_document_library() -> None:
    raw = {
        "id": "drive-2",
        "name": "OneDrive",
        "driveType": "personal",
        "webUrl": "https://myorg-my.sharepoint.com/personal/user",
    }
    drive = SharePointDrive.from_graph(raw)
    assert not drive.is_document_library


def _item_raw(name: str = "report.csv", is_folder: bool = False) -> Dict:
    raw: Dict = {
        "id": "item-abc",
        "name": name,
        "webUrl": f"https://myorg.sharepoint.com/sites/Eng/Docs/{name}",
        "size": 1024,
        "lastModifiedDateTime": "2024-03-15T12:00:00Z",
        "createdDateTime": "2024-01-01T00:00:00Z",
        "parentReference": {"path": "/drives/xyz/root:/subdir"},
    }
    if is_folder:
        raw["folder"] = {"childCount": 3}
    else:
        raw["file"] = {"mimeType": "text/csv"}
        raw["@microsoft.graph.downloadUrl"] = "https://download.example.com/file"
    return raw


def test_sharepoint_item_file_extension() -> None:
    item = SharePointItem.from_graph(_item_raw("data.parquet"))
    assert item.extension == "parquet"
    assert not item.is_folder


def test_sharepoint_item_no_extension() -> None:
    item = SharePointItem.from_graph(_item_raw("README"))
    assert item.extension == ""


def test_sharepoint_item_is_folder() -> None:
    item = SharePointItem.from_graph(_item_raw("reports", is_folder=True))
    assert item.is_folder
    assert item.extension == ""


def test_sharepoint_item_full_path_with_parent() -> None:
    raw = _item_raw("sales.csv")
    raw["parentReference"]["path"] = "/drives/xyz/root:/Analytics/Q1"
    item = SharePointItem.from_graph(raw)
    path = item.full_path("Documents")
    assert "Documents" in path
    assert "sales.csv" in path


def test_sharepoint_item_datetime_parsed_as_utc() -> None:
    item = SharePointItem.from_graph(_item_raw())
    assert item.last_modified.tzinfo is not None
    assert item.created.tzinfo is not None


def test_sharepoint_page_from_graph() -> None:
    raw = {
        "id": "page-1",
        "title": "Welcome Page",
        "webUrl": "https://myorg.sharepoint.com/sites/Eng/SitePages/Welcome.aspx",
        "lastModifiedDateTime": "2024-06-01T09:30:00Z",
        "createdDateTime": "2024-05-01T08:00:00Z",
    }
    page = SharePointPage.from_graph(raw)
    assert page.title == "Welcome Page"
    assert page.id == "page-1"
    assert page.last_modified == datetime(2024, 6, 1, 9, 30, 0, tzinfo=timezone.utc)


def test_acquire_token_success(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app("good-token")
    with patch("msal.ConfidentialClientApplication", return_value=mock_app):
        token = client._acquire_token()
    assert token == "good-token"


def test_acquire_token_failure_raises(client: SharePointClient) -> None:
    mock_app = MagicMock()
    mock_app.acquire_token_for_client.return_value = {
        "error": "invalid_client",
        "error_description": "AADSTS70011: Invalid client",
    }
    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        pytest.raises(SharePointClientError) as exc_info,
    ):
        client._acquire_token()
    assert "Failed to acquire token" in str(exc_info.value)


def test_get_raises_on_http_error(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()
    mock_response = MagicMock()
    mock_response.ok = False
    mock_response.status_code = 403
    mock_response.content = b'{"error": {"message": "Access denied"}}'
    mock_response.json.return_value = {"error": {"message": "Access denied"}}

    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(client._session, "get", return_value=mock_response),
        pytest.raises(SharePointClientError) as exc_info,
    ):
        client._get("/sites/myorg.sharepoint.com")

    assert exc_info.value.status_code == 403


def test_get_retries_on_401(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()

    first_response = MagicMock()
    first_response.ok = False
    first_response.status_code = 401
    first_response.content = b"{}"
    first_response.json.return_value = {}

    success_response = MagicMock()
    success_response.ok = True
    success_response.status_code = 200
    success_response.json.return_value = {"id": "site-1", "webUrl": "https://x"}

    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(
            client._session, "get", side_effect=[first_response, success_response]
        ),
    ):
        result = client._get("/sites/myorg.sharepoint.com")

    assert result == {"id": "site-1", "webUrl": "https://x"}


def test_paginate_follows_next_link(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()

    page1 = MagicMock()
    page1.ok = True
    page1.json.return_value = {
        "value": [{"id": "item-1"}],
        "@odata.nextLink": "https://graph.microsoft.com/v1.0/next",
    }

    page2 = MagicMock()
    page2.ok = True
    page2.json.return_value = {"value": [{"id": "item-2"}]}

    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(client._session, "get", side_effect=[page1, page2]),
    ):
        results = list(client._paginate("/sites/foo/drives"))

    assert [r["id"] for r in results] == ["item-1", "item-2"]


def test_list_sites_filters_by_hostname(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()

    sites_raw = [
        {
            "id": "s1",
            "name": "Engineering",
            "displayName": "Engineering",
            "webUrl": "https://myorg.sharepoint.com/sites/Engineering",
        },
        {
            "id": "s2",
            "name": "HR",
            "displayName": "HR",
            "webUrl": "https://other.sharepoint.com/sites/HR",
        },
    ]

    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(client, "_paginate", return_value=iter(sites_raw)) as paginate,
    ):
        sites = list(client.list_sites())

    assert len(sites) == 1
    assert sites[0].name == "Engineering"
    assert sites[0].path == "/sites/Engineering"
    # getAllSites enumerates every site; the ranked search endpoint omits some.
    paginate.assert_called_once()
    assert paginate.call_args.args[0] == "/sites/getAllSites"
    assert "serverRelativeUrl" not in paginate.call_args.kwargs["params"]["$select"]


def test_list_sites_raises_when_search_fails(client: SharePointClient) -> None:
    with (
        patch.object(
            client,
            "_paginate",
            side_effect=SharePointClientError(400, "Bad request"),
        ),
        pytest.raises(SharePointClientError),
    ):
        list(client.list_sites())


def test_list_items_recursive_skips_folders(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()

    root_children = [
        _item_raw("data.csv"),
        _item_raw("reports", is_folder=True),
    ]
    nested_children = [
        _item_raw("summary.xlsx"),
    ]

    def fake_list_root(site_id: str, drive_id: str) -> List[SharePointItem]:
        return [SharePointItem.from_graph(r) for r in root_children]

    def fake_list_folder(
        drive_id: str, item_id: str, parent_path: str = ""
    ) -> List[SharePointItem]:
        return [SharePointItem.from_graph(r) for r in nested_children]

    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(client, "list_root_items", side_effect=fake_list_root),
        patch.object(client, "list_folder_children", side_effect=fake_list_folder),
    ):
        items = list(client.list_items_recursive("site-1", "drive-1", "Documents"))

    names = {item.name for item in items}
    assert "data.csv" in names
    assert "summary.xlsx" in names
    assert "reports" not in names


def test_get_page_html_extracts_inner_html(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()

    canvas_data = {
        "canvasLayout": {
            "horizontalSections": [
                {
                    "columns": [
                        {
                            "webparts": [
                                {"innerHtml": "<p>Hello world</p>"},
                                {"innerHtml": "<p>Second section</p>"},
                            ]
                        }
                    ]
                }
            ]
        }
    }

    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(client, "_get", return_value=canvas_data),
    ):
        html = client.get_page_html("site-1", "page-1")

    assert "Hello world" in html
    assert "Second section" in html


@pytest.mark.parametrize(
    "canvas, expected",
    [
        (
            {
                "horizontalSections": [
                    {"columns": [{"webparts": [{"innerHtml": "<p>Main</p>"}]}]}
                ],
                "verticalSection": {"webparts": [{"innerHtml": "<p>Side</p>"}]},
            },
            "<p>Main</p>\n<p>Side</p>",
        ),
        (
            {
                "horizontalSections": [],
                "verticalSection": {"webparts": [{"innerHtml": "<p>Side</p>"}]},
            },
            "<p>Side</p>",
        ),
        (
            {
                "horizontalSections": [
                    {"columns": [{"webparts": [{"innerHtml": "<p>Main</p>"}]}]}
                ],
                "verticalSection": None,
            },
            "<p>Main</p>",
        ),
    ],
)
def test_get_page_html_reads_the_vertical_section(
    client: SharePointClient, canvas: Dict[str, object], expected: str
) -> None:
    with patch.object(client, "_get", return_value={"canvasLayout": canvas}):
        assert client.get_page_html("site-1", "page-1") == expected


def test_get_page_html_raises_on_null_canvas(client: SharePointClient) -> None:
    with (
        patch.object(client, "_get", return_value={"canvasLayout": None}),
        pytest.raises(SharePointClientError),
    ):
        client.get_page_html("site-1", "page-1")


def test_get_page_html_raises_on_error(client: SharePointClient) -> None:
    # Returning "" would overwrite the page's stored text with its title.
    with (
        patch.object(
            client, "_get", side_effect=SharePointClientError(503, "Unavailable")
        ),
        pytest.raises(SharePointClientError),
    ):
        client.get_page_html("site-1", "page-1")


def test_test_connectivity_success(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()
    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(client, "_get", return_value={"id": "root"}),
    ):
        client.test_connectivity()  # Should not raise


def test_test_connectivity_raises_on_error(client: SharePointClient) -> None:
    mock_app = _make_mock_msal_app()
    with (
        patch("msal.ConfidentialClientApplication", return_value=mock_app),
        patch.object(
            client, "_get", side_effect=SharePointClientError(401, "Unauthorized")
        ),
        pytest.raises(SharePointClientError),
    ):
        client.test_connectivity()


def test_get_site_reads_the_site_by_path(client: SharePointClient) -> None:
    raw = {
        "id": "s1",
        "name": "Engineering",
        "displayName": "Engineering",
        "webUrl": "https://myorg.sharepoint.com/sites/Engineering",
    }
    with patch.object(client, "_get", return_value=raw) as get:
        site = client.get_site("/sites/Engineering")

    get.assert_called_once_with("/sites/myorg.sharepoint.com:/sites/Engineering")
    assert site.path == "/sites/Engineering"


def test_get_raises_client_error_for_non_json_error_body(
    client: SharePointClient,
) -> None:
    mock_response = MagicMock()
    mock_response.ok = False
    mock_response.status_code = 502
    mock_response.reason = "Bad Gateway"
    mock_response.json.side_effect = ValueError("not JSON")

    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch.object(client._session, "get", return_value=mock_response),
        pytest.raises(SharePointClientError) as exc_info,
    ):
        client._get("/sites/myorg.sharepoint.com")

    assert exc_info.value.status_code == 502


def test_get_wraps_transport_errors(client: SharePointClient) -> None:
    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch.object(
            client._session,
            "get",
            side_effect=requests.ConnectionError("connection reset"),
        ),
        pytest.raises(SharePointClientError),
    ):
        client._get("/sites/myorg.sharepoint.com")


def _response(
    status: int, body: bytes = b"{}", headers: Optional[Dict[str, str]] = None
) -> MagicMock:
    response = MagicMock()
    response.status_code = status
    response.ok = status < 400
    response.reason = "reason"
    response.headers = headers or {}
    response.json.return_value = {"value": []}
    response.iter_content.return_value = [body]
    return response


def test_get_retries_throttled_requests(client: SharePointClient) -> None:
    responses = [_response(429, headers={"Retry-After": "3"}), _response(200)]
    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch.object(client._session, "get", side_effect=responses),
        patch(f"{_CLIENT_MODULE}.time.sleep") as sleep,
    ):
        assert client._get("/sites/x") == {"value": []}

    sleep.assert_called_once_with(3.0)


def test_get_gives_up_after_max_attempts(client: SharePointClient) -> None:
    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch.object(client._session, "get", return_value=_response(503)),
        patch(f"{_CLIENT_MODULE}.time.sleep"),
        pytest.raises(SharePointClientError) as exc_info,
    ):
        client._get("/sites/x")

    assert exc_info.value.status_code == 503


def _item(download_url: Optional[str]) -> SharePointItem:
    return SharePointItem(
        id="item-1",
        name="data.csv",
        web_url="https://myorg.sharepoint.com/sites/Eng/Docs/data.csv",
        size=4,
        last_modified=datetime(2024, 1, 1, tzinfo=timezone.utc),
        created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        download_url=download_url,
    )


def test_download_without_url_uses_content_endpoint(client: SharePointClient) -> None:
    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch.object(
            client._session, "get", return_value=_response(200, b"data")
        ) as session_get,
    ):
        assert client.download_file_bytes("drive-1", _item(None), 1024) == b"data"

    assert session_get.call_args.args[0].endswith(
        "/drives/drive-1/items/item-1/content"
    )


def test_download_over_cap_raises(client: SharePointClient) -> None:
    with (
        patch(f"{_CLIENT_MODULE}.requests.get", return_value=_response(200, b"x" * 10)),
        pytest.raises(SharePointFileTooLargeError),
    ):
        client.download_file_bytes("drive-1", _item("https://dl.example.com/f"), 5)


_PEM_KEY = "-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----\n"
_PEM_CERT = "-----BEGIN CERTIFICATE-----\ncert\n-----END CERTIFICATE-----"


def _cert_client(path: str) -> SharePointClient:
    auth = SharePointAuthConfig.model_validate(
        {"tenant_id": "t", "client_id": "c", "certificate_path": path}
    )
    return SharePointClient(auth=auth, hostname="myorg.sharepoint.com")


def test_pem_certificate_passes_public_certificate(tmp_path: Path) -> None:
    pem = tmp_path / "app.pem"
    pem.write_text(_PEM_KEY + _PEM_CERT)
    with patch("msal.ConfidentialClientApplication") as app:
        _cert_client(str(pem))._build_msal_app()

    credential = app.call_args.kwargs["client_credential"]
    # MSAL computes the thumbprint from public_certificate; without it, token
    # acquisition fails.
    assert credential["public_certificate"] == _PEM_CERT


def test_pem_without_certificate_raises(tmp_path: Path) -> None:
    pem = tmp_path / "key.pem"
    pem.write_text(_PEM_KEY)
    with pytest.raises(SharePointClientError):
        _cert_client(str(pem))._build_msal_app()


def test_pfx_certificate_passes_path(tmp_path: Path) -> None:
    pfx = tmp_path / "app.pfx"
    pfx.write_bytes(b"\x30\x82binary")
    with patch("msal.ConfidentialClientApplication") as app:
        _cert_client(str(pfx))._build_msal_app()

    assert app.call_args.kwargs["client_credential"] == {
        "private_key_pfx_path": str(pfx)
    }


def _key_and_cert(common_name: str) -> Tuple[bytes, bytes]:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(datetime(2024, 1, 1, tzinfo=timezone.utc))
        .not_valid_after(datetime(2034, 1, 1, tzinfo=timezone.utc))
        .sign(key, hashes.SHA256())
    )
    key_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    return key_pem, cert.public_bytes(serialization.Encoding.PEM)


def test_pem_chain_uses_certificate_matching_key(tmp_path: Path) -> None:
    key_pem, leaf = _key_and_cert("app")
    _, ca = _key_and_cert("ca")
    pem = tmp_path / "chain.pem"
    # `openssl pkcs12 -nodes` output: Bag Attributes lines, CA before the leaf.
    pem.write_bytes(b"Bag Attributes\n    friendlyName: app\n" + key_pem + ca + leaf)
    with patch("msal.ConfidentialClientApplication") as app:
        _cert_client(str(pem))._build_msal_app()

    credential = app.call_args.kwargs["client_credential"]
    assert credential["public_certificate"].strip() == leaf.decode().strip()


def test_unencrypted_pem_ignores_password(tmp_path: Path) -> None:
    key_pem, cert = _key_and_cert("app")
    pem = tmp_path / "app.pem"
    # The word alone, outside the key block's markers, is not an encrypted key.
    pem.write_bytes(
        b"Bag Attributes\n    friendlyName: ENCRYPTED-app\n" + key_pem + cert
    )
    auth = SharePointAuthConfig.model_validate(
        {
            "tenant_id": "t",
            "client_id": "c",
            "certificate_path": str(pem),
            "certificate_password": "unused",
        }
    )
    with patch("msal.ConfidentialClientApplication") as app:
        SharePointClient(auth=auth, hostname="h")._build_msal_app()

    assert "passphrase" not in app.call_args.kwargs["client_credential"]


def test_unreadable_certificate_raises_client_error(tmp_path: Path) -> None:
    with pytest.raises(SharePointClientError):
        _cert_client(str(tmp_path / "missing.pfx"))._build_msal_app()


def test_401_refresh_does_not_use_up_retries(client: SharePointClient) -> None:
    responses = [_response(429)] * 4 + [_response(401), _response(200)]
    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch.object(client._session, "get", side_effect=responses),
        patch(f"{_CLIENT_MODULE}.time.sleep"),
    ):
        assert client._get("/sites/x") == {"value": []}


def test_retry_after_http_date_is_honoured(client: SharePointClient) -> None:
    retry_at = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=30))
    responses = [_response(503, headers={"Retry-After": retry_at}), _response(200)]
    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch.object(client._session, "get", side_effect=responses),
        patch(f"{_CLIENT_MODULE}.time.sleep") as sleep,
    ):
        client._get("/sites/x")

    assert 20 < sleep.call_args.args[0] <= 30


def test_expired_download_url_falls_back_to_content_endpoint(
    client: SharePointClient,
) -> None:
    with (
        patch("msal.ConfidentialClientApplication", return_value=_make_mock_msal_app()),
        patch(f"{_CLIENT_MODULE}.requests.get", return_value=_response(401)),
        patch.object(
            client._session, "get", return_value=_response(200, b"data")
        ) as session_get,
    ):
        data = client.download_file_bytes(
            "drive-1", _item("https://dl.example.com/f"), 1024
        )

    assert data == b"data"
    assert session_get.call_args.args[0].endswith("/items/item-1/content")


def test_get_page_html_raises_on_bad_request(client: SharePointClient) -> None:
    # A 400 can come from a real site page whose canvas fails to expand; treating
    # it as "no canvas" would replace the page's text with its title.
    with (
        patch.object(
            client, "_get", side_effect=SharePointClientError(400, "Bad request")
        ),
        pytest.raises(SharePointClientError),
    ):
        client.get_page_html("site-1", "page-1")


def test_page_without_canvas_detected_from_listing() -> None:
    base = {"id": "p", "title": "T", "webUrl": "https://h/p"}
    assert SharePointPage.from_graph(base).has_canvas
    assert SharePointPage.from_graph(
        {**base, "@odata.type": "#microsoft.graph.sitePage", "pageLayout": "article"}
    ).has_canvas
    assert not SharePointPage.from_graph({**base, "pageLayout": "newsLink"}).has_canvas
    assert not SharePointPage.from_graph(
        {**base, "pageLayout": "videoNewsLink"}
    ).has_canvas
    # With the Prefer header sent this is a layout newer than the client, not a
    # news link: its canvas is read so the page's stored text is not replaced.
    assert SharePointPage.from_graph(
        {**base, "pageLayout": "unknownFutureValue"}
    ).has_canvas
    assert not SharePointPage.from_graph(
        {**base, "@odata.type": "#microsoft.graph.someOtherPage"}
    ).has_canvas


def test_list_subsites_filters_by_hostname_without_page_size(
    client: SharePointClient,
) -> None:
    subsites_raw = [
        {
            "id": "sub",
            "name": "Team",
            "webUrl": "https://myorg.sharepoint.com/sites/Eng/Team",
        },
        {"id": "ext", "name": "X", "webUrl": "https://other.sharepoint.com/sites/X"},
    ]
    with patch.object(client, "_paginate", return_value=iter(subsites_raw)) as paginate:
        sites = list(client.list_subsites("root"))

    assert [s.path for s in sites] == ["/sites/Eng/Team"]
    assert paginate.call_args.args[0] == "/sites/root/sites"
    # $top is not documented for the subsites endpoint.
    assert paginate.call_args.kwargs["page_size"] is None


def test_paginate_omits_top_without_page_size(client: SharePointClient) -> None:
    with patch.object(client, "_get", return_value={"value": []}) as get:
        list(client._paginate("/sites/root/sites", page_size=None))
        list(client._paginate("/sites/root/drives"))

    assert "$top" not in get.call_args_list[0].kwargs
    assert get.call_args_list[1].kwargs["$top"] == "200"


def test_chain_matching_ignores_password_for_unencrypted_key(tmp_path: Path) -> None:
    key_pem, leaf = _key_and_cert("app")
    _, ca = _key_and_cert("ca")
    pem = tmp_path / "chain.pem"
    pem.write_bytes(key_pem + ca + leaf)
    auth = SharePointAuthConfig.model_validate(
        {
            "tenant_id": "t",
            "client_id": "c",
            "certificate_path": str(pem),
            "certificate_password": "unused",
        }
    )
    with patch("msal.ConfidentialClientApplication") as app:
        SharePointClient(auth=auth, hostname="h")._build_msal_app()

    credential = app.call_args.kwargs["client_credential"]
    assert credential["public_certificate"].strip() == leaf.decode().strip()


def test_session_opts_in_to_evolvable_enum_members(client: SharePointClient) -> None:
    # Without it Graph v1.0 reports newsLink pages as unknownFutureValue.
    assert client._session.headers["Prefer"] == "include-unknown-enum-members"
