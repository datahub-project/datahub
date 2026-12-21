import logging
import time
from typing import Dict, Iterator, List, Optional, Set, Type, Union
from urllib.parse import quote

import requests
from pydantic import ValidationError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from datahub.ingestion.source.hubspot.config import HubSpotSourceConfig
from datahub.ingestion.source.hubspot.constants import (
    ACCOUNT_DETAILS_PATH,
    ASSOCIATION_LABELS_PATH,
    AUTH_REJECTED_STATUS_CODES,
    AUTHORIZATION_HEADER,
    BEARER_PREFIX,
    CUSTOM_SCHEMA_PARAMS,
    CUSTOM_SCHEMAS_PATH,
    DASHBOARDS_PATH,
    DATA_SYNC_ACCOUNTS_PATH,
    DATA_SYNC_CONNECTIONS_PATH,
    DATA_SYNC_FIELD_MAPPINGS_PATH,
    DEFAULT_PAGE_SIZE,
    ERROR_API_STATUS,
    ERROR_BATCH_INCOMPLETE,
    ERROR_CURSOR_REPEATED,
    ERROR_MISSING_SCOPES,
    ERROR_NOT_AN_OBJECT,
    ERROR_NOT_JSON,
    ERROR_OFFSET_STUCK,
    FORMS_PATH,
    HTTP_GET,
    HTTP_POST,
    HTTP_SCHEMES,
    HUBDB_TABLES_PATH,
    LIST_BATCH_SIZE,
    LIST_SEARCH_PAGE_SIZE,
    LISTS_PATH,
    LISTS_SEARCH_PATH,
    MAX_ERROR_MESSAGE_LENGTH,
    OAUTH_ACCESS_TOKEN_SECRET_NAME,
    OAUTH_CLIENT_ID_KEY,
    OAUTH_CLIENT_SECRET_KEY,
    OAUTH_GRANT_REFRESH_TOKEN,
    OAUTH_GRANT_TYPE_KEY,
    OAUTH_REFRESH_TOKEN_KEY,
    OAUTH_TOKEN_PATH,
    OBJECT_ENABLEMENT_PATH,
    PARAM_AFTER,
    PARAM_ARCHIVED,
    PARAM_DATA_SENSITIVITY,
    PARAM_INCLUDE_FILTERS,
    PARAM_LIMIT,
    PARAM_LIST_IDS,
    PIPELINES_PATH,
    PROPERTIES_PATH,
    QUERY_FALSE,
    QUERY_TRUE,
    RATE_LIMIT_POLICY_DAILY,
    RATE_LIMIT_WINDOW_SECONDS,
    RECORD_LIMITS_PATH,
    REPORTS_PATH,
    RETRIED_METHODS,
    RETRY_BACKOFF_FACTOR,
    SERVER_ERROR_STATUS_CODES,
    STATUS_CLIENT_ERROR,
    STATUS_OK,
    STATUS_RATE_LIMITED,
    STATUS_UNAUTHORIZED,
    TEAMS_PATH,
    TOKEN_REFRESH_BUFFER_SECONDS,
    TOKEN_REFRESH_LIFETIME_FRACTION,
    URL_SEGMENT_SAFE_CHARACTERS,
    USERS_PATH,
    WORKFLOW_BATCH_SIZE,
    WORKFLOWS_BATCH_READ_PATH,
    WORKFLOWS_PATH,
    DataSensitivity,
)
from datahub.ingestion.source.hubspot.models import (
    AccountDetails,
    AssociationLabel,
    BatchResults,
    CustomObjectSchema,
    Dashboard,
    DataSyncAccount,
    DataSyncConnection,
    DataSyncFieldMapping,
    ErrorBody,
    HubDbTable,
    HubSpotForm,
    HubSpotList,
    HubSpotProperty,
    HubSpotUser,
    JsonObject,
    ListBatch,
    ListSearchPage,
    ListSearchRequest,
    ModelT,
    OAuthToken,
    ObjectEnablement,
    Page,
    Pipeline,
    RecordLimits,
    Report,
    Results,
    Team,
    Workflow,
    WorkflowBatchReadRequest,
    WorkflowIdInput,
    WorkflowSummary,
)
from datahub.masking.secret_registry import SecretRegistry
from datahub.utilities.ratelimiter import RateLimiter

logger = logging.getLogger(__name__)

QueryValue = Union[str, int, List[str]]
QueryParams = Dict[str, QueryValue]


class HubSpotApiError(Exception):
    def __init__(self, status_code: int, path: str, message: str) -> None:
        super().__init__(
            ERROR_API_STATUS.format(status_code=status_code, path=path, message=message)
        )
        self.status_code = status_code
        self.path = path


class HubSpotAuthError(HubSpotApiError):
    pass


class HubSpotRateLimitError(HubSpotApiError):
    pass


def _error_body(response: requests.Response) -> Optional[ErrorBody]:
    try:
        return ErrorBody.model_validate(response.json())
    except (ValueError, ValidationError):
        return None


def _error_message(response: requests.Response) -> str:
    body = _error_body(response)
    if body is None:
        return response.text[:MAX_ERROR_MESSAGE_LENGTH]
    message = body.message or body.category or ""
    scopes = body.context.required_granular_scopes or body.context.missing_scopes
    if scopes:
        message = ERROR_MISSING_SCOPES.format(message=message, scopes=scopes)
    return message[:MAX_ERROR_MESSAGE_LENGTH]


def _rate_limit_policy(response: requests.Response) -> Optional[str]:
    body = _error_body(response)
    return body.policy_name if body else None


def _require_complete_batch(
    path: str, requested: List[str], returned: List[str]
) -> None:
    # A batch read that drops ids would otherwise look like deleted entities to
    # stale-entity removal, so it fails the listing instead.
    if set(requested) - set(returned):
        raise HubSpotApiError(STATUS_OK, path, ERROR_BATCH_INCOMPLETE)


class HubSpotClient:
    def __init__(self, config: HubSpotSourceConfig) -> None:
        self.config = config
        self.request_count = 0
        self._session = self._create_session()
        self._limiter = RateLimiter(
            max_calls=config.requests_per_ten_seconds,
            period=RATE_LIMIT_WINDOW_SECONDS,
        )
        self._access_token: Optional[str] = (
            config.access_token.get_secret_value() if config.access_token else None
        )
        self._token_expires_at: Optional[float] = None

    def _create_session(self) -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=self.config.max_retries,
            backoff_factor=RETRY_BACKOFF_FACTOR,
            status_forcelist=SERVER_ERROR_STATUS_CODES,
            allowed_methods=RETRIED_METHODS,
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        for scheme in HTTP_SCHEMES:
            session.mount(scheme, adapter)
        return session

    def close(self) -> None:
        self._session.close()

    def _url(self, path: str) -> str:
        return f"{self.config.base_url}{path}"

    def _token_needs_refresh(self) -> bool:
        if self.config.oauth is None:
            return False
        if self._access_token is None or self._token_expires_at is None:
            return True
        return time.monotonic() >= self._token_expires_at

    def _refresh_access_token(self) -> None:
        oauth = self.config.oauth
        assert oauth is not None
        path = OAUTH_TOKEN_PATH.format(version=self.config.api_version)
        response = self._session.post(
            self._url(path),
            data={
                OAUTH_GRANT_TYPE_KEY: OAUTH_GRANT_REFRESH_TOKEN,
                OAUTH_CLIENT_ID_KEY: oauth.client_id,
                OAUTH_CLIENT_SECRET_KEY: oauth.client_secret.get_secret_value(),
                OAUTH_REFRESH_TOKEN_KEY: oauth.refresh_token.get_secret_value(),
            },
            timeout=self.config.request_timeout_sec,
        )
        self.request_count += 1
        if response.status_code in AUTH_REJECTED_STATUS_CODES:
            raise HubSpotAuthError(response.status_code, path, _error_message(response))
        if response.status_code == STATUS_RATE_LIMITED:
            raise HubSpotRateLimitError(
                response.status_code, path, _error_message(response)
            )
        if response.status_code != STATUS_OK:
            raise HubSpotApiError(response.status_code, path, _error_message(response))
        token = OAuthToken.model_validate(response.json())
        # The refreshed token is not a config field, so masking only knows it once
        # registered here.
        SecretRegistry.get_instance().register_secret(
            OAUTH_ACCESS_TOKEN_SECRET_NAME, token.access_token
        )
        self._access_token = token.access_token
        buffer = min(
            TOKEN_REFRESH_BUFFER_SECONDS,
            token.expires_in * TOKEN_REFRESH_LIFETIME_FRACTION,
        )
        self._token_expires_at = time.monotonic() + token.expires_in - buffer

    def _headers(self) -> Dict[str, str]:
        if self._token_needs_refresh():
            self._refresh_access_token()
        assert self._access_token is not None
        return {AUTHORIZATION_HEADER: f"{BEARER_PREFIX}{self._access_token}"}

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[QueryParams] = None,
        json_body: Optional[JsonObject] = None,
    ) -> JsonObject:
        rate_limited_attempts = 0
        refreshed_after_401 = False
        while True:
            with self._limiter:
                response = self._session.request(
                    method,
                    self._url(path),
                    params=params,
                    json=json_body,
                    headers=self._headers(),
                    timeout=self.config.request_timeout_sec,
                )
            self.request_count += 1

            if response.status_code == STATUS_RATE_LIMITED:
                policy = _rate_limit_policy(response)
                if (
                    policy == RATE_LIMIT_POLICY_DAILY
                    or rate_limited_attempts >= self.config.max_retries
                ):
                    raise HubSpotRateLimitError(
                        response.status_code, path, _error_message(response)
                    )
                rate_limited_attempts += 1
                time.sleep(RATE_LIMIT_WINDOW_SECONDS)
                continue

            if (
                response.status_code == STATUS_UNAUTHORIZED
                and self.config.oauth is not None
                and not refreshed_after_401
            ):
                # HubSpot documents that a 401 is not a reliable expiry signal, so a
                # refresh is attempted once and a second 401 is a real auth failure.
                refreshed_after_401 = True
                self._access_token = None
                continue

            if response.status_code == STATUS_UNAUTHORIZED:
                raise HubSpotAuthError(
                    response.status_code, path, _error_message(response)
                )
            if response.status_code >= STATUS_CLIENT_ERROR:
                raise HubSpotApiError(
                    response.status_code, path, _error_message(response)
                )
            if not response.content:
                return {}
            try:
                body = response.json()
            except ValueError as e:
                # Older requests releases raise a bare ValueError here rather than a
                # RequestException, so it is mapped to an API error explicitly.
                raise HubSpotApiError(response.status_code, path, ERROR_NOT_JSON) from e
            if not isinstance(body, dict):
                raise HubSpotApiError(response.status_code, path, ERROR_NOT_AN_OBJECT)
            return body

    def _get(self, path: str, params: Optional[QueryParams] = None) -> JsonObject:
        return self._request(HTTP_GET, path, params=params)

    def _post(self, path: str, json_body: JsonObject) -> JsonObject:
        return self._request(HTTP_POST, path, json_body=json_body)

    def _paginate_after(
        self, path: str, params: Optional[QueryParams] = None
    ) -> Iterator[JsonObject]:
        query: QueryParams = {PARAM_LIMIT: DEFAULT_PAGE_SIZE, **(params or {})}
        seen_cursors: Set[str] = set()
        while True:
            page = Page.model_validate(self._get(path, params=query))
            yield from page.results
            after = page.next_cursor()
            if not after:
                return
            if after in seen_cursors:
                # A cursor that comes back would loop forever; surface it as a failed
                # listing so stale-entity removal does not run on a partial read.
                raise HubSpotApiError(STATUS_OK, path, ERROR_CURSOR_REPEATED)
            seen_cursors.add(after)
            query[PARAM_AFTER] = after

    def _paginate_models(
        self, path: str, model: Type[ModelT], params: Optional[QueryParams] = None
    ) -> Iterator[ModelT]:
        for item in self._paginate_after(path, params=params):
            yield model.model_validate(item)

    def _crm(self, template: str, **kwargs: str) -> str:
        return template.format(version=self.config.api_version, **kwargs)

    def _preview(self, template: str, **kwargs: str) -> str:
        return template.format(version=self.config.preview_api_version, **kwargs)

    def get_account_details(self) -> AccountDetails:
        return AccountDetails.model_validate(self._get(self._crm(ACCOUNT_DETAILS_PATH)))

    def get_object_enablement(self) -> Dict[str, bool]:
        body = self._get(self._crm(OBJECT_ENABLEMENT_PATH))
        return ObjectEnablement.model_validate(body).enablement_by_object_type_id

    def get_custom_object_schemas(self) -> List[CustomObjectSchema]:
        body = self._get(
            self._crm(CUSTOM_SCHEMAS_PATH), params=dict(CUSTOM_SCHEMA_PARAMS)
        )
        return Results[CustomObjectSchema].model_validate(body).results

    def get_properties(
        self, object_type_id: str, data_sensitivity: DataSensitivity, archived: bool
    ) -> List[HubSpotProperty]:
        body = self._get(
            self._crm(PROPERTIES_PATH, object_type=object_type_id),
            params={
                PARAM_DATA_SENSITIVITY: data_sensitivity,
                PARAM_ARCHIVED: QUERY_TRUE if archived else QUERY_FALSE,
            },
        )
        return Results[HubSpotProperty].model_validate(body).results

    def get_pipelines(self, object_type_id: str) -> List[Pipeline]:
        body = self._get(self._crm(PIPELINES_PATH, object_type=object_type_id))
        return Results[Pipeline].model_validate(body).results

    def get_association_labels(
        self, from_object_type_id: str, to_object_type_id: str
    ) -> List[AssociationLabel]:
        body = self._get(
            self._crm(
                ASSOCIATION_LABELS_PATH,
                from_type=from_object_type_id,
                to_type=to_object_type_id,
            )
        )
        return Results[AssociationLabel].model_validate(body).results

    def get_record_limits(self) -> RecordLimits:
        return RecordLimits.model_validate(self._get(self._crm(RECORD_LIMITS_PATH)))

    def get_users(self) -> List[HubSpotUser]:
        return list(self._paginate_models(self._crm(USERS_PATH), HubSpotUser))

    def get_teams(self) -> List[Team]:
        return list(self._paginate_models(self._crm(TEAMS_PATH), Team))

    def get_lists(self) -> Iterator[HubSpotList]:
        # Search returns list metadata without filters; filters come from the batch
        # read, a page of ids at a time.
        offset = 0
        search_path = self._crm(LISTS_SEARCH_PATH)
        while True:
            request = ListSearchRequest(offset=offset, count=LIST_SEARCH_PAGE_SIZE)
            page = ListSearchPage.model_validate(
                self._post(search_path, request.model_dump(by_alias=True))
            )
            list_ids = [summary.list_id for summary in page.lists]
            for start in range(0, len(list_ids), LIST_BATCH_SIZE):
                requested = list_ids[start : start + LIST_BATCH_SIZE]
                batch = self._get(
                    self._crm(LISTS_PATH),
                    params={
                        PARAM_LIST_IDS: requested,
                        PARAM_INCLUDE_FILTERS: QUERY_TRUE,
                    },
                )
                lists = ListBatch.model_validate(batch).lists
                _require_complete_batch(
                    search_path, requested, [item.list_id for item in lists]
                )
                yield from lists
            if not page.has_more:
                return
            next_offset = (
                page.offset if page.offset is not None else offset + len(list_ids)
            )
            if next_offset <= offset:
                raise HubSpotApiError(STATUS_OK, search_path, ERROR_OFFSET_STUCK)
            offset = next_offset

    def get_hubdb_tables(self) -> Iterator[HubDbTable]:
        return self._paginate_models(self._crm(HUBDB_TABLES_PATH), HubDbTable)

    def get_forms(self) -> Iterator[HubSpotForm]:
        return self._paginate_models(
            self._preview(FORMS_PATH),
            HubSpotForm,
            params={PARAM_ARCHIVED: QUERY_FALSE},
        )

    def get_workflows(self) -> Iterator[Workflow]:
        ids = [
            summary.id
            for summary in self._paginate_models(
                self._preview(WORKFLOWS_PATH), WorkflowSummary
            )
        ]
        batch_path = self._preview(WORKFLOWS_BATCH_READ_PATH)
        for start in range(0, len(ids), WORKFLOW_BATCH_SIZE):
            request = WorkflowBatchReadRequest(
                inputs=[
                    WorkflowIdInput(flow_id=flow_id)
                    for flow_id in ids[start : start + WORKFLOW_BATCH_SIZE]
                ]
            )
            body = self._post(batch_path, request.model_dump(by_alias=True))
            batch = BatchResults[Workflow].model_validate(body)
            requested = [item.flow_id for item in request.inputs]
            if batch.num_errors:
                raise HubSpotApiError(STATUS_OK, batch_path, ERROR_BATCH_INCOMPLETE)
            _require_complete_batch(
                batch_path,
                requested,
                [workflow.id for workflow in batch.results],
            )
            yield from batch.results

    def get_dashboards(self) -> Iterator[Dashboard]:
        return self._paginate_models(
            self._preview(DASHBOARDS_PATH),
            Dashboard,
            params={PARAM_ARCHIVED: QUERY_FALSE},
        )

    def get_reports(self) -> Iterator[Report]:
        return self._paginate_models(
            self._preview(REPORTS_PATH),
            Report,
            params={PARAM_ARCHIVED: QUERY_FALSE},
        )

    def get_data_sync_accounts(self) -> Iterator[DataSyncAccount]:
        return self._paginate_models(
            self._preview(DATA_SYNC_ACCOUNTS_PATH), DataSyncAccount
        )

    def get_data_sync_connections(self) -> Iterator[DataSyncConnection]:
        return self._paginate_models(
            self._preview(DATA_SYNC_CONNECTIONS_PATH), DataSyncConnection
        )

    def get_data_sync_field_mappings(
        self, connection_id: str
    ) -> Iterator[DataSyncFieldMapping]:
        return self._paginate_models(
            self._preview(
                DATA_SYNC_FIELD_MAPPINGS_PATH,
                connection_id=quote(connection_id, safe=URL_SEGMENT_SAFE_CHARACTERS),
            ),
            DataSyncFieldMapping,
        )
