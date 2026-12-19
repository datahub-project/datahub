import json
from typing import Any, Callable, Dict, Iterable, List
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlparse

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.identity.azure_ad import AzureADConfig, AzureADSource

Fetch = Callable[[AzureADSource], Iterable[List]]

_FETCHES = [
    pytest.param(lambda source: source._get_azure_ad_users(), id="users"),
    pytest.param(
        lambda source: source._get_azure_ad_group_members({"id": "group-id"}),
        id="group_members",
    ),
]


def _make_source(**overrides: object) -> AzureADSource:
    config = AzureADConfig.model_validate(
        {
            "client_id": "client",
            "tenant_id": "tenant",
            "client_secret": "secret",
            "authority": "https://login.microsoftonline.com/tenant",
            "token_url": "https://login.microsoftonline.com/tenant/oauth2/token",
            **overrides,
        }
    )
    with patch.object(AzureADSource, "get_token", return_value="token"):
        return AzureADSource(config, PipelineContext(run_id="azure-ad-test"))


def _respond_with(source: AzureADSource, status_code: int, text: str) -> MagicMock:
    session = MagicMock()
    session.get.return_value = MagicMock(status_code=status_code, text=text)
    source.session = session
    return session


def _requested_select(source: AzureADSource, fetch: Fetch) -> List[str]:
    session = _respond_with(source, 200, '{"value": []}')
    list(fetch(source))
    url = session.get.call_args.args[0]
    return parse_qs(urlparse(url).query)["$select"][0].split(",")


@pytest.mark.parametrize("fetch", _FETCHES)
def test_user_requests_select_properties_graph_omits_by_default(fetch: Fetch) -> None:
    selected = _requested_select(_make_source(), fetch)

    # Graph only returns these when they are requested with $select.
    assert "accountEnabled" in selected
    assert "usageLocation" in selected
    # $select replaces Graph's default set, so mapped properties must stay in it.
    assert {"id", "displayName", "givenName", "surname", "mail", "jobTitle"} <= set(
        selected
    )
    assert "userPrincipalName" in selected


@pytest.mark.parametrize("fetch", _FETCHES)
def test_select_includes_custom_username_attribute(fetch: Fetch) -> None:
    source = _make_source(azure_ad_response_to_username_attr="employeeId")

    assert "employeeId" in _requested_select(source, fetch)


@pytest.mark.parametrize("fetch", _FETCHES)
def test_rejected_select_names_the_username_setting(fetch: Fetch) -> None:
    source = _make_source(azure_ad_response_to_username_attr="employeeNumber")
    graph_error = "Could not find a property named 'employeeNumber' on type 'microsoft.graph.user'."
    _respond_with(source, 400, f'{{"error": {{"message": "{graph_error}"}}}}')

    with pytest.raises(Exception) as raised:
        list(fetch(source))

    assert "azure_ad_response_to_username_attr" in str(raised.value)
    assert graph_error in str(raised.value)


@pytest.mark.parametrize("fetch", _FETCHES)
def test_rejected_select_names_the_extra_attributes_setting(fetch: Fetch) -> None:
    source = _make_source(user_select_attributes=["costCentre"])
    _respond_with(
        source,
        400,
        '{"error": {"message": "Could not find a property named \'costCentre\'"}}',
    )

    with pytest.raises(Exception) as raised:
        list(fetch(source))

    assert "user_select_attributes" in str(raised.value)
    assert "costCentre" in str(raised.value)


@pytest.mark.parametrize("bad", ["", "  ", "a,b", "a b", "a&b", "a?b", "a#b"])
def test_user_select_attributes_rejects_unusable_names(bad: str) -> None:
    with pytest.raises(ValueError):
        AzureADConfig.model_validate(
            {
                "client_id": "c",
                "tenant_id": "t",
                "client_secret": "s",
                "authority": "a",
                "token_url": "u",
                "user_select_attributes": [bad],
            }
        )


def test_user_select_attributes_strips_and_drops_mapped_names() -> None:
    source = _make_source(
        user_select_attributes=[" officeLocation ", "department", "mail"]
    )

    assert source.config.user_select_attributes == ["officeLocation"]


@pytest.mark.parametrize("status_code", [401, 403])
def test_permission_errors_do_not_blame_the_username_setting(status_code: int) -> None:
    source = _make_source()
    _respond_with(
        source, status_code, '{"error": {"code": "Authorization_RequestDenied"}}'
    )

    # A 401 triggers one token refresh and a retry before the error surfaces.
    with (
        patch.object(AzureADSource, "get_token", return_value="token"),
        pytest.raises(Exception) as raised,
    ):
        list(source._get_azure_ad_users())

    assert "azure_ad_response_to_username_attr" not in str(raised.value)
    assert "Authorization_RequestDenied" in str(raised.value)


def test_user_country_comes_from_usage_location_not_mobile_phone() -> None:
    info = _make_source()._map_azure_ad_user_to_corp_user(
        {"displayName": "Jane Doe", "mobilePhone": "+1 555 0100", "usageLocation": "GB"}
    )

    assert info.countryCode == "GB"


def _requested_query(source: AzureADSource) -> Dict[str, List[str]]:
    session = _respond_with(source, 200, '{"value": []}')
    list(source._get_azure_ad_users())
    return parse_qs(urlparse(session.get.call_args.args[0]).query)


def test_select_includes_department_company_and_extra_attributes() -> None:
    source = _make_source(user_select_attributes=["officeLocation", "employeeId"])

    selected = _requested_query(source)["$select"][0].split(",")

    assert {"department", "companyName", "officeLocation", "employeeId"} <= set(
        selected
    )


def test_user_mapping_department_and_custom_properties() -> None:
    source = _make_source(user_select_attributes=["officeLocation", "employeeId"])
    azure_ad_user: Dict[str, object] = {
        "displayName": "Jane Doe",
        "userPrincipalName": "jane@example.com",
        "department": "Data & AI",
        "companyName": "Example Corp",
        "officeLocation": "Madrid",
        "employeeId": None,
    }

    info = source._map_azure_ad_user_to_corp_user(azure_ad_user)

    assert info.departmentName == "Data & AI"
    # Unset attributes are left out rather than stored as "None".
    assert info.customProperties == {
        "companyName": "Example Corp",
        "officeLocation": "Madrid",
    }


def test_custom_properties_serialise_non_strings_as_json_and_skip_empty() -> None:
    source = _make_source(
        user_select_attributes=[
            "businessPhones",
            "proxyAddresses",
            "otherMails",
            "showInAddressList",
            "employeeOrgData",
        ]
    )

    info = source._map_azure_ad_user_to_corp_user(
        {
            "displayName": "Jane Doe",
            "businessPhones": ["+1 555 0100", "+1 555 0101"],
            "otherMails": ["josé@example.com"],
            "proxyAddresses": [],
            "showInAddressList": True,
            "employeeOrgData": {"division": "R&D", "costCenter": "42"},
        }
    )

    assert info.customProperties == {
        "businessPhones": '["+1 555 0100", "+1 555 0101"]',
        "otherMails": '["josé@example.com"]',
        "showInAddressList": "true",
        "employeeOrgData": '{"costCenter": "42", "division": "R&D"}',
    }


def test_warns_when_graph_omits_account_enabled() -> None:
    source = _make_source(ingest_groups=False, ingest_group_membership=False)
    users: List[Dict[str, Any]] = [
        {"userPrincipalName": "a@example.com", "accountEnabled": True},
        {"userPrincipalName": "b@example.com"},
        {"userPrincipalName": "c@example.com", "accountEnabled": None},
        # The same user listed twice, as happens across group memberships.
        {"userPrincipalName": "c@example.com", "accountEnabled": None},
    ]
    with patch.object(AzureADSource, "_get_azure_ad_users", return_value=[users]):
        list(source.get_workunits_internal())

    warnings = list(source.report.warnings)
    assert len(warnings) == 1
    assert "User.Read.All" in str(warnings[0].context)
    assert "2 user(s)" in str(warnings[0].context)


def test_no_account_enabled_warning_when_graph_returns_it() -> None:
    source = _make_source(ingest_groups=False, ingest_group_membership=False)
    users = [{"userPrincipalName": "a@example.com", "accountEnabled": False}]
    with patch.object(AzureADSource, "_get_azure_ad_users", return_value=[users]):
        list(source.get_workunits_internal())

    assert not list(source.report.warnings)


def test_expired_token_is_refreshed_once_and_the_page_is_retried() -> None:
    source = _make_source()
    session = MagicMock()
    session.get.side_effect = [
        MagicMock(status_code=401, text="Invalid token lifetime"),
        MagicMock(status_code=200, text='{"value": [1]}'),
    ]
    source.session = session

    with patch.object(AzureADSource, "get_token", return_value="fresh") as refresh:
        assert list(source._get_azure_ad_users()) == [[1]]

    refresh.assert_called_once()
    assert session.get.call_count == 2
    assert session.get.call_args.kwargs["headers"] == {"Authorization": "Bearer fresh"}


def test_token_refresh_is_attempted_only_once_per_page() -> None:
    source = _make_source()
    session = MagicMock()
    session.get.return_value = MagicMock(status_code=401, text="Invalid token lifetime")
    source.session = session

    with patch.object(AzureADSource, "get_token", return_value="fresh") as refresh:
        with pytest.raises(Exception, match="error 401"):
            list(source._get_azure_ad_users())

    refresh.assert_called_once()
    assert session.get.call_count == 2


def test_refreshed_token_is_kept_for_later_pages() -> None:
    source = _make_source()
    link = "https://graph.microsoft.com/v1.0/users?$skiptoken=2"
    session = MagicMock()
    session.get.side_effect = [
        MagicMock(
            status_code=200,
            text=json.dumps({"value": [1], "@odata.nextLink": link}),
        ),
        MagicMock(status_code=401, text="Invalid token lifetime"),
        MagicMock(
            status_code=200,
            text=json.dumps({"value": [2], "@odata.nextLink": link + "3"}),
        ),
        MagicMock(status_code=200, text='{"value": [3]}'),
    ]
    source.session = session

    with patch.object(AzureADSource, "get_token", return_value="fresh") as refresh:
        assert list(source._get_azure_ad_users()) == [[1], [2], [3]]

    refresh.assert_called_once()
    auth = [c.kwargs["headers"]["Authorization"] for c in session.get.call_args_list]
    assert auth == ["Bearer token", "Bearer token", "Bearer fresh", "Bearer fresh"]
    assert session.get.call_args_list[2].args[0] == link  # same page retried
    assert source.token == "fresh"


@pytest.mark.parametrize(
    "bad, error", [(0, "greater than 0"), (-1, "greater than 0"), (601, "less than")]
)
def test_request_timeout_must_be_positive_and_bounded(bad: float, error: str) -> None:
    with pytest.raises(ValueError, match=f"request_timeout_sec[\\s\\S]*{error}"):
        _make_source(request_timeout_sec=bad)


@pytest.mark.parametrize(
    "fetch",
    [
        *_FETCHES,
        pytest.param(lambda source: source._get_azure_ad_groups(), id="groups"),
    ],
)
@pytest.mark.parametrize(
    "overrides, expected", [({}, 30.0), ({"request_timeout_sec": 5}, 5.0)]
)
def test_graph_requests_use_the_configured_timeout(
    fetch: Fetch, overrides: Dict[str, float], expected: float
) -> None:
    source = _make_source(**overrides)
    session = MagicMock()
    session.get.side_effect = [
        MagicMock(
            status_code=200,
            text='{"value": [], "@odata.nextLink": "https://graph.microsoft.com/v1.0/next"}',
        ),
        MagicMock(status_code=200, text='{"value": []}'),
    ]
    source.session = session

    list(fetch(source))

    # Every page, including @odata.nextLink pages, must time out.
    assert session.get.call_count == 2
    for call in session.get.call_args_list:
        assert call.kwargs["timeout"] == expected


def test_token_request_uses_the_configured_timeout() -> None:
    source = _make_source(request_timeout_sec=7)
    with patch("datahub.ingestion.source.identity.azure_ad.requests.post") as post:
        post.return_value = MagicMock(
            status_code=200, json=MagicMock(return_value={"access_token": "t"})
        )
        assert source.get_token() == "t"

    assert post.call_args.kwargs["timeout"] == 7.0


def test_page_retried_after_a_401_uses_the_configured_timeout() -> None:
    source = _make_source(request_timeout_sec=5)
    session = MagicMock()
    session.get.side_effect = [
        MagicMock(status_code=401, text="Invalid token lifetime"),
        MagicMock(status_code=200, text='{"value": []}'),
    ]
    source.session = session

    with patch.object(AzureADSource, "get_token", return_value="fresh"):
        list(source._get_azure_ad_users())

    assert session.get.call_count == 2
    for call in session.get.call_args_list:
        assert call.kwargs["timeout"] == 5.0
