import logging
import threading
import time
from http import HTTPStatus
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Set,
    Type,
    TypeVar,
    Union,
)

import requests
import urllib3
from pydantic import BaseModel, ValidationError
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict

from datahub.ingestion.source.microstrategy.config import (
    MicroStrategyConfig,
    MicroStrategyGuestAuth,
    MicroStrategyPasswordAuth,
)
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_API_AUTH_LOGIN,
    MSTR_API_AUTH_LOGOUT,
    MSTR_API_AUTH_PREFIX,
    MSTR_API_FOLDERS_PREDEFINED,
    MSTR_API_METADATA_SEARCHES,
    MSTR_API_OBJECT,
    MSTR_API_PROJECTS,
    MSTR_API_SEARCHES,
    MSTR_AUTH_TOKEN_HEADER,
    MSTR_HTTP_CONNECTIONS_PER_WORKER,
    MSTR_LOGIN_MODE_GUEST,
    MSTR_LOGIN_MODE_STANDARD,
    MSTR_MIN_HTTP_POOL_SIZE,
    MSTR_MS_INSTANCE_HEADER,
    MSTR_OBJECT_TYPE_DASHBOARD,
    MSTR_OBJECT_TYPE_METRIC,
    MSTR_OBJECT_TYPE_REPORT,
    MSTR_PROJECT_ID_HEADER,
    MSTR_VISUALIZATION_RESULT_ROW_LIMIT,
)
from datahub.ingestion.source.microstrategy.models import (
    Datasource,
    DatasourceConnection,
    MicroStrategyObject,
    ModelTablesResponse,
    PredefinedFolder,
    Project,
    PromptElement,
    ReportPrompt,
    SqlView,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport

logger = logging.getLogger(__name__)

_ModelT = TypeVar("_ModelT", bound=BaseModel)

# Retry only genuinely transient statuses; other 4xx errors fail fast so bad
# credentials or missing objects are not re-hammered max_retries times.
_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

# Modeling-service reads return a deterministic 500 for objects the service
# cannot model: metrics (over a thousand in one retail project) and documents
# whose definition holds a form type it cannot serialize ("Unknown value '-1'
# for class EnumDSSBaseFormType"). Retrying 500 there only adds backoff;
# throttling and gateway errors still retry.
_MODEL_READ_RETRYABLE_STATUS_CODES = _RETRYABLE_STATUS_CODES - {500}

# Cap backoff so a hostile Retry-After header or large max_retries cannot
# stall ingestion for minutes per request.
_MAX_RETRY_DELAY_SECONDS = 60
# Replays a request may make on tokens other workers refreshed.
_MAX_BORROWED_TOKEN_REPLAYS = 3
# How often a retry wait with a caller's stop event also checks for lost auth.
_RETRY_WAIT_POLL_SECONDS = 0.5


class MicroStrategyAPIError(RuntimeError):
    """An API call failed. `status_code` and `url` are set when the failure
    was an HTTP error response, so callers that swallow the error can still
    record which endpoint answered with what (e.g. a 403 on the Modeling
    service vs. a 404 on an older server that lacks it)."""

    def __init__(
        self,
        message: str,
        status_code: Optional[int] = None,
        url: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.url = url

    def summary(self) -> str:
        """One-line form for report samples: the HTTP status when known,
        then the message."""
        if self.status_code is not None:
            return f"HTTP {self.status_code}: {self}"
        return str(self)


class MicroStrategyAuthError(RuntimeError):
    """Auth lost mid-run and unrecoverable. Deliberately not a MicroStrategyAPIError:
    per-object boundaries swallow API errors to keep going, but dead auth must propagate
    to the project loop and abort the run."""


class MicroStrategyRequestStopped(MicroStrategyAPIError):
    """The caller asked for no further attempts (e.g. a circuit breaker
    tripped) while this request was still retrying."""


def http_pool_size(max_workers: int) -> int:
    # The extra max_workers covers a worker's re-login or instance cleanup
    # running while its pooled connections are checked out.
    return (
        max(MSTR_MIN_HTTP_POOL_SIZE, max_workers * MSTR_HTTP_CONNECTIONS_PER_WORKER)
        + max_workers
    )


class MicroStrategyClient:
    def __init__(self, config: MicroStrategyConfig, report: MicroStrategyReport):
        self.config = config
        self.report = report
        self.base_url = config.base_url
        self._auth_lock = threading.RLock()
        # Metadata search state lives on the server session, so concurrent
        # searches on one session can 404 or read another search's results.
        self._metadata_search_lock = threading.Lock()
        self._visualization_limit_rejected = threading.Event()
        # Held across a re-login instead of _auth_lock, so the login's own
        # retries only hold up workers that also need a new session.
        self._relogin_lock = threading.Lock()
        # An event, not a flag, so workers backing off before a retry wake up
        # as soon as auth dies instead of holding up the pool's shutdown.
        self._auth_dead = threading.Event()
        self.session = requests.Session()
        pool_size = http_pool_size(config.max_workers)
        adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.session.headers.update(
            {
                "Accept": "application/json",
                "Content-Type": "application/json",
            }
        )
        if not config.verify_ssl:
            # Silence the per-request urllib3 InsecureRequestWarning spam and
            # surface the disabled cert validation in the ingestion report.
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
            self.report.warning(
                title="SSL Verification Disabled",
                message=(
                    "verify_ssl=False is set; TLS certificate validation is off "
                    "for MicroStrategy API calls."
                ),
            )

    def login(self) -> None:
        auth = self.config.auth
        payload: Dict[str, Union[str, int]]
        if isinstance(auth, MicroStrategyGuestAuth):
            payload = {"loginMode": MSTR_LOGIN_MODE_GUEST}
        elif isinstance(auth, MicroStrategyPasswordAuth):
            payload = {
                "loginMode": MSTR_LOGIN_MODE_STANDARD,
                "username": auth.username,
                "password": auth.password.get_secret_value(),
            }
        else:
            raise MicroStrategyAPIError(f"Unsupported auth config {type(auth)}")

        response = self._request("POST", MSTR_API_AUTH_LOGIN, json=payload)
        token = response.headers.get(MSTR_AUTH_TOKEN_HEADER)
        if not token:
            raise MicroStrategyAPIError("MicroStrategy login did not return auth token")
        with self._auth_lock:
            # Copy-on-write avoids mutating session.headers while another worker merges headers.
            updated_headers = CaseInsensitiveDict(self.session.headers)
            updated_headers[MSTR_AUTH_TOKEN_HEADER] = token
            self.session.headers = updated_headers

    def close(self) -> None:
        with self._auth_lock:
            no_live_session = (
                self._auth_dead.is_set()
                or MSTR_AUTH_TOKEN_HEADER not in self.session.headers
            )
        if no_live_session:
            # No live session to close: never logged in, or auth was lost.
            self.session.close()
            return
        try:
            self._request("POST", MSTR_API_AUTH_LOGOUT)
        except (MicroStrategyAPIError, MicroStrategyAuthError) as error:
            # A session left open counts towards the user's session limit
            # until it times out.
            self.report.warning(
                title="MicroStrategy logout failed",
                message="The session could not be closed and stays open until it times out.",
                exc=error,
            )
        self.session.close()

    def _parse_model(
        self,
        model_cls: Type[_ModelT],
        item: Dict[str, object],
        context: str,
    ) -> Optional[_ModelT]:
        """Validate one API object, skipping (and reporting) malformed items."""
        try:
            return model_cls.model_validate(item)
        except ValidationError as error:
            self.report.report_malformed_object(
                f"{context}: {model_cls.__name__} id={item.get('id') or item.get('objectId')!r}"
            )
            self.report.warning(
                title="Skipped malformed MicroStrategy object",
                message="An API object did not match the expected shape and was skipped.",
                context=f"{context}, model={model_cls.__name__}, keys={sorted(item)[:10]}",
                exc=error,
            )
            return None

    def _parse_models(
        self,
        model_cls: Type[_ModelT],
        items: Iterable[object],
        context: str,
    ) -> List[_ModelT]:
        parsed = [
            self._parse_model(model_cls, item, context)
            for item in items
            if isinstance(item, dict)
        ]
        return [item for item in parsed if item is not None]

    def list_projects(self) -> List[Project]:
        payload = self._get_json(MSTR_API_PROJECTS)
        if isinstance(payload, list):
            projects: List[object] = payload
        else:
            projects = payload.get("projects") or payload.get("result") or []
        if not projects:
            self._warn_if_unrecognized_shape(
                payload, MSTR_API_PROJECTS, recognized_keys={"projects", "result"}
            )
        return self._parse_models(Project, projects, f"GET {MSTR_API_PROJECTS}")

    def list_datasources(self, project_id: str) -> List[Datasource]:
        path = "/api/datasources"
        payload = self._get_json(path, project_id=project_id)
        datasources = self._extract_list(payload, "datasources")
        if not datasources:
            self._warn_if_unrecognized_shape(
                payload, path, recognized_keys={"datasources", "result", "items"}
            )
        return self._parse_models(
            Datasource, datasources, f"GET {path} project_id={project_id}"
        )

    def get_predefined_folders(
        self, project_id: str, folder_types: Sequence[int]
    ) -> List[PredefinedFolder]:
        """GET /api/folders/preDefined?folderType=... -- resolves the id and
        MicroStrategy-assigned label for one or more EnumDSSXMLFolderNames
        predefined folders (e.g. 7 = Shared Reports) for this project."""
        path = MSTR_API_FOLDERS_PREDEFINED
        params = {
            "folderType": ",".join(str(folder_type) for folder_type in folder_types)
        }
        payload = self._get_json(path, project_id=project_id, params=params)
        folders = self._extract_list(payload, "preDefined")
        if not folders:
            self._warn_if_unrecognized_shape(
                payload, path, recognized_keys={"preDefined", "result", "items"}
            )
        return self._parse_models(
            PredefinedFolder, folders, f"GET {path} project_id={project_id}"
        )

    def list_project_datasources(self, project_id: str) -> List[Datasource]:
        path = f"/api/projects/{project_id}/datasources"
        payload = self._get_json(path, project_id=project_id)
        datasources = self._extract_list(payload, "datasources")
        if not datasources:
            self._warn_if_unrecognized_shape(
                payload, path, recognized_keys={"datasources", "result", "items"}
            )
        return self._parse_models(Datasource, datasources, f"GET {path}")

    def get_datasource_connection(
        self, connection_id: str, project_id: Optional[str] = None
    ) -> DatasourceConnection:
        payload = self._get_json(
            f"/api/datasources/connections/{connection_id}",
            project_id=project_id,
        )
        result = payload.get("result") if isinstance(payload, dict) else None
        try:
            return DatasourceConnection.model_validate(
                result if isinstance(result, dict) else payload
            )
        except ValidationError as error:
            raise MicroStrategyAPIError(
                f"MicroStrategy datasource connection {connection_id} response did "
                "not match the expected shape"
            ) from error

    def search_dashboards(self, project_id: str) -> Iterable[MicroStrategyObject]:
        yield from self._search_typed_objects(
            project_id, MSTR_OBJECT_TYPE_DASHBOARD, "dashboard search"
        )

    def search_reports(self, project_id: str) -> Iterable[MicroStrategyObject]:
        yield from self._search_typed_objects(
            project_id, MSTR_OBJECT_TYPE_REPORT, "report search"
        )

    def search_metrics(self, project_id: str) -> Iterable[MicroStrategyObject]:
        """Project-wide metric catalog, independent of any specific report/cube."""
        yield from self._search_typed_objects(
            project_id,
            MSTR_OBJECT_TYPE_METRIC,
            "metric search",
            timeout_seconds=self.config.resolve_model_api_timeout_seconds(),
        )

    def get_report_object(
        self,
        project_id: str,
        report_id: str,
    ) -> Optional[MicroStrategyObject]:
        """Fetch one report (with folder ancestors) by id, avoiding a full library scan."""
        return self.get_object_info(project_id, report_id, MSTR_OBJECT_TYPE_REPORT)

    def get_object_info(
        self,
        project_id: str,
        object_id: str,
        object_type: int,
    ) -> Optional[MicroStrategyObject]:
        """GET /api/objects/{id}?type=... -- one object's metadata including its
        subtype and folder ancestors. Reports and cubes both use object type 3
        (EnumDSSXMLObjectTypes report definition); the subtype tells them apart."""
        path = MSTR_API_OBJECT.format(object_id=object_id)
        payload = self._get_json(
            path,
            project_id=project_id,
            params={"type": object_type},
        )
        item = payload
        if "id" not in item and isinstance(item.get("result"), dict):
            item = item["result"]
        if not item:
            self._warn_if_unrecognized_shape(
                payload, path, recognized_keys={"id", "result"}
            )
            return None
        return self._parse_model(
            MicroStrategyObject,
            item,
            (
                f"object info project_id={project_id}, object_id={object_id}, "
                f"type={object_type}"
            ),
        )

    def _search_typed_objects(
        self,
        project_id: str,
        object_type: int,
        context: str,
        timeout_seconds: Optional[int] = None,
    ) -> Iterable[MicroStrategyObject]:
        for item in self._metadata_search(
            project_id=project_id,
            type_filter=str(object_type),
            timeout_seconds=timeout_seconds,
        ):
            parsed = self._parse_model(
                MicroStrategyObject, item, f"{context} project_id={project_id}"
            )
            if parsed is not None:
                yield parsed

    def get_object_dependencies(
        self,
        project_id: str,
        object_id: str,
        object_type: str,
    ) -> List[MicroStrategyObject]:
        with self._metadata_search_lock:
            token = self._session_auth_token()
            try:
                result = self._dependency_search(project_id, object_id, object_type)
            except MicroStrategyAPIError:
                # Another worker re-logged in mid-search: the new session does
                # not know the search id, so run the search again in it.
                if self._session_auth_token() == token:
                    raise
                result = self._dependency_search(project_id, object_id, object_type)
        return self._parse_models(
            MicroStrategyObject,
            self._extract_search_results(result),
            f"object dependencies object_id={object_id}",
        )

    def _dependency_search(
        self, project_id: str, object_id: str, object_type: str
    ) -> Dict[str, object]:
        create_response = self._get_json(
            MSTR_API_METADATA_SEARCHES,
            project_id=project_id,
            params={
                "domain": 2,
                "usedByObject": f"{object_id};{object_type}",
                "usedByRecursive": "false",
            },
            method="POST",
        )
        search_id = self._extract_search_id(create_response)
        if not search_id:
            raise MicroStrategyAPIError(
                "MicroStrategy metadata search response did not include search id "
                f"for object_id={object_id}, object_type={object_type}"
            )
        return self._get_json(
            MSTR_API_METADATA_SEARCHES,
            project_id=project_id,
            params={"searchId": search_id, "offset": 0, "limit": -1},
        )

    def get_metric_model(
        self,
        project_id: str,
        metric_id: str,
        stop: Optional[threading.Event] = None,
    ) -> Dict[str, object]:
        """Raw model JSON; shape varies by version, parsed by the lineage helpers."""
        return self._get_json(
            f"/api/model/metrics/{metric_id}",
            project_id=project_id,
            params={"showExpressionAs": "tokens"},
            retry_statuses=_MODEL_READ_RETRYABLE_STATUS_CODES,
            stop=stop,
        )

    def get_attribute_relationships(
        self, project_id: str, attribute_id: str
    ) -> Dict[str, object]:
        """Raw parent/child hierarchy JSON for one attribute, including the logical
        table implementing each relationship; parsed by lineage.parse_attribute_relationships."""
        return self._get_json(
            f"/api/model/systemHierarchy/attributes/{attribute_id}/relationships",
            project_id=project_id,
        )

    def get_consolidation_model(
        self, project_id: str, consolidation_id: str
    ) -> Dict[str, object]:
        """Raw consolidation definition JSON; parsed by lineage.consolidation_attribute_ids
        to resolve the attributes a consolidated metric ultimately reads from."""
        return self._get_json(
            f"/api/model/consolidations/{consolidation_id}",
            project_id=project_id,
        )

    def get_model_report(
        self,
        project_id: str,
        report_id: str,
        instance_id: Optional[str] = None,
    ) -> Dict[str, object]:
        """GET /api/model/reports/{id} (Modeling service, 2021 Update 7+): the
        report's full definition including its report-level derived metrics
        with expressions; parsed by models.extract_embedded_metric_definitions.

        The spec documents this endpoint's X-MSTR-MS-Instance header as the
        report instance id, created by create_model_report_instance. Without
        it the definition is read statically, which can return metric
        elements carrying no expression. Reading through an instance resolves
        expressions; it is opt-in because it adds two calls per report."""
        return self._get_json(
            f"/api/model/reports/{report_id}",
            project_id=project_id,
            params={"showExpressionAs": "tokens"},
            headers=({MSTR_MS_INSTANCE_HEADER: instance_id} if instance_id else None),
        )

    def get_model_document(
        self,
        project_id: str,
        document_id: str,
        instance_id: Optional[str] = None,
    ) -> Dict[str, object]:
        """Raw modeling JSON for a document/dossier; its per-dataset derived objects let
        the lineage helpers resolve which dataset a visualization reads, and its
        per-dataset derivedMetrics carry document-level derived metrics.

        The endpoint is not in Strategy's published OpenAPI specification, and
        the Modeling service has no document instance endpoint; a dossier or
        document execution instance in X-MSTR-MS-Instance is rejected with
        400. The source therefore reads it statically. The header parameter
        is kept for a future documented instance route."""
        return self._get_json(
            f"/api/model/documents/{document_id}",
            project_id=project_id,
            headers=({MSTR_MS_INSTANCE_HEADER: instance_id} if instance_id else None),
            retry_statuses=_MODEL_READ_RETRYABLE_STATUS_CODES,
        )

    def list_model_tables(
        self,
        project_id: str,
        limit: int = 1,
        offset: int = 0,
        fields: Optional[str] = None,
    ) -> ModelTablesResponse:
        params: Dict[str, Any] = {"limit": limit, "offset": offset}
        if fields:
            params["fields"] = fields
        payload = self._get_json(
            "/api/model/tables",
            project_id=project_id,
            params=params,
            timeout_seconds=self.config.resolve_model_api_timeout_seconds(),
        )
        return ModelTablesResponse.model_validate(
            payload if isinstance(payload, dict) else {}
        )

    def get_dossier_definition(
        self, project_id: str, dossier_id: str
    ) -> Dict[str, object]:
        """Raw definition JSON; parsed by DashboardDefinition.from_api_response."""
        return self._get_json(
            f"/api/v2/dossiers/{dossier_id}/definition",
            project_id=project_id,
        )

    def get_document_definition(
        self, project_id: str, document_id: str
    ) -> Dict[str, object]:
        return self._get_json(
            f"/api/documents/{document_id}/definition",
            project_id=project_id,
        )

    def get_report_definition(
        self, project_id: str, report_id: str
    ) -> Dict[str, object]:
        return self._get_json(
            f"/api/v2/reports/{report_id}",
            project_id=project_id,
        )

    def create_dossier_instance(self, project_id: str, dossier_id: str) -> str:
        response = self._get_json(
            f"/api/dossiers/{dossier_id}/instances",
            project_id=project_id,
            method="POST",
            json=self._dashboard_instance_body(),
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            # Instance execution and SQL-view calls are expensive (the server
            # runs the dashboard/report); retrying a 180s timeout multiplies
            # a slow report into 10+ silent minutes, so they get one attempt.
            max_attempts=1,
        )
        instance_id = self._extract_instance_id(response)
        if not instance_id:
            raise MicroStrategyAPIError(
                "MicroStrategy dossier instance response did not include "
                f"an instance id for {dossier_id}"
            )
        return instance_id

    def create_document_instance(self, project_id: str, document_id: str) -> str:
        response = self._get_json(
            f"/api/documents/{document_id}/instances",
            project_id=project_id,
            method="POST",
            json=self._dashboard_instance_body(),
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            # Instance execution and SQL-view calls are expensive (the server
            # runs the dashboard/report); retrying a 180s timeout multiplies
            # a slow report into 10+ silent minutes, so they get one attempt.
            max_attempts=1,
        )
        instance_id = self._extract_instance_id(response)
        if not instance_id:
            raise MicroStrategyAPIError(
                "MicroStrategy document instance response did not include "
                f"an instance id for {document_id}"
            )
        return instance_id

    def _dashboard_instance_body(self) -> Dict[str, Any]:
        """resolveOnly is documented for both dossier and document instances
        as resolving without executing; see dashboard_instance_resolve_only."""
        if self.config.dashboard_instance_resolve_only:
            return {"resolveOnly": True}
        return {}

    def create_report_instance(self, project_id: str, report_id: str) -> str:
        """POST /api/v2/reports/{id}/instances: the execution instance that
        get_report_sql_view reads from, for report source datasets and for the
        grid reports backing a Report Services document. This is the one call
        that may run the report against the warehouse; the execution stage
        requested here is the single place to adjust if the SQL view turns out
        to be readable without a full execution."""
        response = self._get_json(
            f"/api/v2/reports/{report_id}/instances",
            project_id=project_id,
            params={"executionStage": "resolve_prompts"},
            method="POST",
            json={},
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            # Instance execution and SQL-view calls are expensive (the server
            # runs the dashboard/report); retrying a 180s timeout multiplies
            # a slow report into 10+ silent minutes, so they get one attempt.
            max_attempts=1,
        )
        instance_id = self._extract_instance_id(response)
        if not instance_id:
            raise MicroStrategyAPIError(
                "MicroStrategy report instance response did not include "
                f"an instance id for {report_id}"
            )
        return instance_id

    def create_model_report_instance(self, project_id: str, report_id: str) -> str:
        """POST /api/model/reports/{id}/instances (ms-createReportInstance):
        a Modeling-service report instance, the only kind GET
        /api/model/reports/{id} accepts in X-MSTR-MS-Instance - an execution
        instance from /api/v2/reports/{id}/instances is rejected with 400.
        executionStage is left at its default, no_action, so the report's
        definition is loaded without running it against the warehouse."""
        response = self._get_json(
            f"/api/model/reports/{report_id}/instances",
            project_id=project_id,
            method="POST",
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            max_attempts=1,
        )
        instance_id = self._extract_instance_id(response)
        if not instance_id:
            raise MicroStrategyAPIError(
                "MicroStrategy Modeling report instance response did not include "
                f"an instance id for {report_id}"
            )
        return instance_id

    def delete_model_report_instance(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
    ) -> bool:
        """DELETE /api/model/reports/{id}/instances (ms-deleteReportInstance);
        the instance is named by X-MSTR-MS-Instance, not by the path."""
        response = self._request(
            "DELETE",
            f"/api/model/reports/{report_id}/instances",
            project_id=project_id,
            expected_statuses={200, 202, 204, 404, 405},
            headers={MSTR_MS_INSTANCE_HEADER: instance_id},
        )
        return response.status_code not in {404, 405}

    def get_dossier_datasets_sql(
        self,
        project_id: str,
        dossier_id: str,
        instance_id: str,
    ) -> List[Dict[str, object]]:
        payload = self._get_json(
            f"/api/dossiers/{dossier_id}/instances/{instance_id}/datasets/sqlView",
            project_id=project_id,
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            # Instance execution and SQL-view calls are expensive (the server
            # runs the dashboard/report); retrying a 180s timeout multiplies
            # a slow report into 10+ silent minutes, so they get one attempt.
            max_attempts=1,
        )
        datasets = self._extract_list(payload, "datasets")
        if datasets:
            return [dataset for dataset in datasets if isinstance(dataset, dict)]
        if isinstance(payload, dict) and any(
            key in payload for key in ("sql", "sqlStatement", "statement")
        ):
            return [payload]
        return []

    def get_report_sql_view(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
    ) -> SqlView:
        payload = self._get_json(
            f"/api/v2/reports/{report_id}/instances/{instance_id}/sqlView",
            project_id=project_id,
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            # Instance execution and SQL-view calls are expensive (the server
            # runs the dashboard/report); retrying a 180s timeout multiplies
            # a slow report into 10+ silent minutes, so they get one attempt.
            max_attempts=1,
        )
        return SqlView.model_validate(payload if isinstance(payload, dict) else {})

    def get_report_instance_prompts(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
    ) -> List[ReportPrompt]:
        payload = self._get_json(
            f"/api/reports/{report_id}/instances/{instance_id}/prompts",
            project_id=project_id,
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            max_attempts=1,
        )
        return [
            ReportPrompt.model_validate(prompt)
            for prompt in self._extract_list(payload, "prompts")
            if isinstance(prompt, dict)
        ]

    def answer_report_prompts_with_defaults(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
        prompts: List[ReportPrompt],
    ) -> None:
        self._request(
            "PUT",
            f"/api/reports/{report_id}/instances/{instance_id}/prompts/answers",
            project_id=project_id,
            expected_statuses={200, 204},
            json={"prompts": [prompt.default_answer_payload() for prompt in prompts]},
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            max_attempts=1,
        )

    def get_document_instance_prompts(
        self,
        project_id: str,
        document_id: str,
        instance_id: str,
    ) -> List[ReportPrompt]:
        """Prompts of a dashboard instance; the document endpoint serves dossiers too."""
        payload = self._get_json(
            f"/api/documents/{document_id}/instances/{instance_id}/prompts",
            project_id=project_id,
        )
        return [
            ReportPrompt.model_validate(prompt)
            for prompt in self._extract_list(payload, "prompts")
            if isinstance(prompt, dict)
        ]

    def get_document_prompt_elements(
        self,
        project_id: str,
        document_id: str,
        instance_id: str,
        prompt_key: str,
        offset: int,
        limit: int,
    ) -> List[PromptElement]:
        payload = self._get_json(
            f"/api/documents/{document_id}/instances/{instance_id}"
            f"/prompts/{prompt_key}/elements",
            project_id=project_id,
            params={"offset": offset, "limit": limit},
        )
        return [
            PromptElement.model_validate(element)
            for element in self._extract_list(payload, "elements")
            if isinstance(element, dict) and element.get("id")
        ]

    def answer_document_prompts(
        self,
        project_id: str,
        document_id: str,
        instance_id: str,
        answers: List[Dict[str, object]],
    ) -> None:
        self._request(
            "PUT",
            f"/api/documents/{document_id}/instances/{instance_id}/prompts/answers",
            project_id=project_id,
            expected_statuses={200, 204},
            json={"prompts": answers},
            timeout_seconds=self.config.warehouse_lineage_sql_timeout_seconds,
            max_attempts=1,
        )

    def delete_dossier_instance(
        self,
        project_id: str,
        dossier_id: str,
        instance_id: str,
    ) -> bool:
        response = self._request(
            "DELETE",
            f"/api/dossiers/{dossier_id}/instances/{instance_id}",
            project_id=project_id,
            expected_statuses={200, 202, 204, 404, 405},
        )
        return response.status_code not in {404, 405}

    def delete_document_instance(
        self,
        project_id: str,
        document_id: str,
        instance_id: str,
    ) -> bool:
        # 405 tolerated like dossiers: some MicroStrategy versions do not expose
        # DELETE on the instance path and expire instances on their own.
        response = self._request(
            "DELETE",
            f"/api/documents/{document_id}/instances/{instance_id}",
            project_id=project_id,
            expected_statuses={200, 202, 204, 404, 405},
        )
        return response.status_code not in {404, 405}

    def delete_report_instance(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
    ) -> bool:
        # 405 tolerated like dossiers: some MicroStrategy versions do not expose
        # DELETE on the instance path and expire instances on their own.
        response = self._request(
            "DELETE",
            f"/api/v2/reports/{report_id}/instances/{instance_id}",
            project_id=project_id,
            expected_statuses={200, 202, 204, 404, 405},
        )
        return response.status_code not in {404, 405}

    def get_dossier_visualization(
        self,
        project_id: str,
        dossier_id: str,
        instance_id: str,
        chapter_key: str,
        visualization_key: str,
        executes: bool = False,
    ) -> Dict[str, object]:
        """`executes` marks a read that runs the dashboard (after its prompts
        were answered), so it gets the execution timeout and one attempt."""
        execution: Dict[str, Any] = (
            {
                "timeout_seconds": self.config.warehouse_lineage_sql_timeout_seconds,
                "max_attempts": 1,
            }
            if executes
            else {}
        )
        path = (
            f"/api/v2/dossiers/{dossier_id}/instances/{instance_id}"
            f"/chapters/{chapter_key}/visualizations/{visualization_key}"
        )
        # Lineage reads only the grid definition. The documented default limit
        # returns up to 1000 result rows, so ask for none; the documented
        # parameter range does not say what 0 returns, so a 400 retries as-is.
        if not self._visualization_limit_rejected.is_set():
            try:
                return self._get_json(
                    path,
                    project_id=project_id,
                    params={"limit": MSTR_VISUALIZATION_RESULT_ROW_LIMIT},
                    uncounted_statuses={HTTPStatus.BAD_REQUEST},
                    **execution,
                )
            except MicroStrategyAPIError as error:
                if error.status_code != HTTPStatus.BAD_REQUEST:
                    raise
            # Some server versions reject the limit. Only a retry that succeeds
            # without it shows the limit was the cause; then the rest of the run
            # skips the failing call. A 400 for a bad key fails both ways.
            payload = self._get_json(path, project_id=project_id, **execution)
            self._visualization_limit_rejected.set()
            return payload
        return self._get_json(path, project_id=project_id, **execution)

    def get_cube_definition(self, project_id: str, cube_id: str) -> Dict[str, Any]:
        """Raw cube definition JSON with availableObjects (attributes with
        forms, metrics); the usage extractor resolves objects by name from it."""
        return self._get_json(
            f"/api/v2/cubes/{cube_id}",
            project_id=project_id,
        )

    def get_cube_sql_view(self, project_id: str, cube_id: str) -> str:
        """The SQL that publishes an intelligent or super cube. Live-connect and
        file-import cubes answer 400."""
        payload = self._get_json(
            f"/api/v2/cubes/{cube_id}/sqlView", project_id=project_id
        )
        return SqlView.model_validate(payload).get_statement()

    def execute_cube_query(
        self,
        project_id: str,
        cube_id: str,
        body: Dict[str, Any],
        limit: int,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Execute a cube query (requestedObjects + viewFilter) and return the
        first page of grid data."""
        return self._get_json(
            f"/api/v2/cubes/{cube_id}/instances",
            project_id=project_id,
            params={"limit": limit, "offset": offset},
            method="POST",
            json=body,
            timeout_seconds=self.config.usage_query_timeout_seconds,
            # Cube execution is server-side work; retrying a long timeout
            # multiplies a slow query into silent minutes, so one attempt.
            max_attempts=1,
        )

    def get_cube_instance_page(
        self,
        project_id: str,
        cube_id: str,
        instance_id: str,
        limit: int,
        offset: int,
    ) -> Dict[str, Any]:
        """Fetch a subsequent page of a previously executed cube query."""
        return self._get_json(
            f"/api/v2/cubes/{cube_id}/instances/{instance_id}",
            project_id=project_id,
            params={"limit": limit, "offset": offset},
            timeout_seconds=self.config.usage_query_timeout_seconds,
        )

    def search_objects_by_name(
        self,
        project_id: str,
        object_type: int,
        name: str,
    ) -> Iterable[Dict[str, Any]]:
        """Quick search filtered by object type and name pattern."""
        yield from self._metadata_search(
            project_id=project_id,
            type_filter=str(object_type),
            name=name,
        )

    def _metadata_search(
        self,
        project_id: str,
        type_filter: Optional[str] = None,
        name: Optional[str] = None,
        timeout_seconds: Optional[int] = None,
    ) -> Iterable[Dict[str, object]]:
        offset = 0
        total: Optional[int] = None
        while True:
            payload: Dict[str, Any] = {
                "limit": self.config.page_size,
                "offset": offset,
                "showHidden": self.config.include_hidden,
                # Ancestors carry the folder path used for folder containers.
                "getAncestors": True,
            }
            if type_filter:
                payload["type"] = type_filter
            if name:
                payload["name"] = name

            result = self._get_json(
                MSTR_API_SEARCHES,
                project_id=project_id,
                params=payload,
                timeout_seconds=timeout_seconds,
            )
            items = self._extract_search_results(result)
            if total is None:
                total = self._extract_total(result)
            if not items:
                if total is not None and offset < total:
                    # Ending here would silently truncate the object list.
                    raise MicroStrategyAPIError(
                        f"MicroStrategy search returned an empty page at offset "
                        f"{offset} of {total} (type={type_filter}, project={project_id})"
                    )
                if offset == 0:
                    self._warn_if_unrecognized_shape(result, MSTR_API_SEARCHES)
                break
            # Progress per page: large libraries take many slow searches and
            # the log stream must not go silent while paginating them.
            logger.info(
                "Metadata search progress: %d/%s objects (type=%s, project=%s)",
                offset + len(items),
                total if total is not None else "?",
                type_filter,
                project_id,
            )
            yield from items
            offset += len(items)
            if total is not None:
                if offset >= total:
                    break
            elif len(items) < self.config.page_size:
                # Without a total count, a short page is the only end-of-results
                # signal; servers that cap page size below the requested limit
                # should be reporting totalItems.
                break

    def _warn_if_unrecognized_shape(
        self,
        response: object,
        path: str,
        recognized_keys: Optional[Set[str]] = None,
    ) -> None:
        """Surface response-shape drift instead of silently returning nothing."""
        if not isinstance(response, dict) or not response:
            return
        recognized = recognized_keys or {
            "result",
            "results",
            "objects",
            "items",
            "totalItems",
            "totalCount",
        }
        if recognized.isdisjoint(response):
            self.report.warning(
                title="Unrecognized MicroStrategy API response shape",
                message=(
                    "The API returned a non-empty payload with no recognized result "
                    "keys; entities may be silently missing from ingestion."
                ),
                context=f"path={path}, keys={sorted(response)[:10]}",
            )

    @staticmethod
    def _extract_total(response: object) -> Optional[int]:
        if not isinstance(response, dict):
            return None
        for source in (response, response.get("result")):
            if not isinstance(source, dict):
                continue
            for key in ("totalItems", "totalCount"):
                value = source.get(key)
                if isinstance(value, int) and value >= 0:
                    return value
        return None

    @staticmethod
    def _extract_search_results(response: object) -> List[Dict[str, object]]:
        if isinstance(response, list):
            return [item for item in response if isinstance(item, dict)]
        if not isinstance(response, dict):
            return []
        for key in ("result", "results", "objects", "items"):
            value = response.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
            if isinstance(value, dict):
                nested = value.get("items") or value.get("objects")
                if isinstance(nested, list):
                    return [item for item in nested if isinstance(item, dict)]
        return []

    @staticmethod
    def _extract_search_id(response: object) -> Optional[str]:
        if not isinstance(response, dict):
            return None
        for key in ("id", "searchId"):
            value = response.get(key)
            if isinstance(value, str) and value:
                return value
        result = response.get("result")
        if isinstance(result, dict):
            return MicroStrategyClient._extract_search_id(result)
        return None

    @staticmethod
    def _extract_list(response: object, key: str) -> List[object]:
        if isinstance(response, list):
            return response
        if not isinstance(response, dict):
            return []
        value = response.get(key)
        if isinstance(value, list):
            return value
        result = response.get("result")
        if isinstance(result, list):
            return result
        if isinstance(result, dict):
            nested = result.get(key) or result.get("items")
            if isinstance(nested, list):
                return nested
        items = response.get("items")
        if isinstance(items, list):
            return items
        return []

    def _get_json(
        self,
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        method: str = "GET",
        json: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
        max_attempts: Optional[int] = None,
        headers: Optional[Dict[str, str]] = None,
        retry_statuses: Optional[Set[int]] = None,
        stop: Optional[threading.Event] = None,
        uncounted_statuses: Optional[Set[int]] = None,
    ) -> Dict[str, Any]:
        response = self._request(
            method,
            path,
            project_id=project_id,
            params=params,
            json=json,
            timeout_seconds=timeout_seconds,
            max_attempts=max_attempts,
            retry_statuses=retry_statuses,
            headers=dict(headers) if headers else {},
            stop=stop,
            uncounted_statuses=uncounted_statuses,
        )
        if not response.content:
            return {}
        try:
            value = response.json()
        except ValueError as error:
            self.report.report_api_error()
            raise MicroStrategyAPIError(
                "MicroStrategy API returned a non-JSON response: "
                f"{method} {path} status={response.status_code}"
            ) from error
        return value if isinstance(value, dict) else {"result": value}

    @staticmethod
    def _extract_instance_id(response: object) -> Optional[str]:
        if not isinstance(response, dict):
            return None
        for key in ("instanceId", "instanceID", "mid", "id"):
            value = response.get(key)
            if isinstance(value, str) and value:
                return value
        result = response.get("result")
        if isinstance(result, dict):
            return MicroStrategyClient._extract_instance_id(result)
        return None

    def _session_auth_token(self) -> Optional[str]:
        raw_token = self.session.headers.get(MSTR_AUTH_TOKEN_HEADER)
        return raw_token.decode("utf-8") if isinstance(raw_token, bytes) else raw_token

    def _raise_if_auth_dead(self, method: str, path: str) -> None:
        if self._auth_dead.is_set():
            # A failed re-login means every further call would 401; refusing
            # immediately lets the source abort the run instead of failing
            # every remaining project one API call at a time.
            raise MicroStrategyAuthError(
                "MicroStrategy authentication was lost and could not be "
                f"re-established; refusing request: {method} {path}"
            )

    def _request(
        self,
        method: str,
        path: str,
        project_id: Optional[str] = None,
        expected_statuses: Optional[Set[int]] = None,
        *,
        headers: Optional[Dict[str, str]] = None,
        stop: Optional[threading.Event] = None,
        **kwargs: Any,
    ) -> requests.Response:
        with self._auth_lock:
            self._raise_if_auth_dead(method, path)
        url = f"{self.base_url}{path}"
        base_headers: Dict[str, str] = dict(headers or {})
        if project_id:
            base_headers[MSTR_PROJECT_ID_HEADER] = project_id
        timeout_seconds = kwargs.pop("timeout_seconds", None)
        max_attempts = kwargs.pop("max_attempts", None)
        retry_statuses = kwargs.pop("retry_statuses", None)
        # Statuses the caller recovers from, so they are not API errors.
        uncounted_statuses = kwargs.pop("uncounted_statuses", None) or set()
        if retry_statuses is None:
            retry_statuses = _RETRYABLE_STATUS_CODES

        attempts = max_attempts or self.config.max_retries + 1
        last_error: Optional[Exception] = None
        reauth_attempted = False
        borrowed_replays = 0
        attempt = 0
        while attempt < attempts:
            self._raise_if_stopped(stop, method, path)
            with self._auth_lock:
                self._raise_if_auth_dead(method, path)
                sent_token = self._session_auth_token()
            request_headers = dict(base_headers)
            if (
                sent_token is not None
                and MSTR_AUTH_TOKEN_HEADER not in request_headers
                and not path.startswith(MSTR_API_AUTH_PREFIX)
            ):
                request_headers[MSTR_AUTH_TOKEN_HEADER] = sent_token
            try:
                response = self.session.request(
                    method=method,
                    url=url,
                    headers=request_headers,
                    timeout=timeout_seconds or self.config.timeout_seconds,
                    verify=self.config.verify_ssl,
                    **kwargs,
                )
            except requests.RequestException as error:
                # Network-level failures (connection errors, timeouts) are
                # transient; HTTP error statuses are handled below so that
                # non-retryable 4xx responses fail fast.
                last_error = error
                if attempt < attempts - 1:
                    self._wait_before_retry(
                        min(2**attempt, _MAX_RETRY_DELAY_SECONDS), stop, method, path
                    )
                    attempt += 1
                    continue
                self.report.report_api_error()
                raise MicroStrategyAPIError(
                    f"MicroStrategy API request failed: {method} {path}: {error}"
                ) from error

            if expected_statuses and response.status_code in expected_statuses:
                return response
            if response.status_code == 401 and not path.startswith(
                MSTR_API_AUTH_PREFIX
            ):
                # Session tokens can be invalidated at any moment (idle or
                # absolute timeouts, concurrent-session limits, admin action),
                # so one re-login + replay recovers long runs. The replay does
                # not consume a retry attempt: this is auth recovery, not a
                # retry of a failing endpoint, and must work even for
                # max_attempts=1 calls.
                if self._reauthenticate_or_die(
                    method, path, reauth_attempted, sent_token=sent_token
                ):
                    reauth_attempted = True
                else:
                    # Each login by another worker can invalidate this one's
                    # token again (a user limited to one session), so replays
                    # on a borrowed token are bounded.
                    borrowed_replays += 1
                    if borrowed_replays > _MAX_BORROWED_TOKEN_REPLAYS:
                        self.report.report_api_error()
                        raise MicroStrategyAPIError(
                            "MicroStrategy kept rejecting the session token "
                            "other workers refreshed: "
                            f"{method} {path}",
                            status_code=401,
                            url=url,
                        )
                continue
            if response.status_code in retry_statuses and attempt < attempts - 1:
                self._wait_before_retry(
                    self._retry_delay(response, attempt), stop, method, path
                )
                attempt += 1
                continue
            try:
                response.raise_for_status()
            except requests.HTTPError as error:
                if response.status_code not in uncounted_statuses:
                    self.report.report_api_error()
                raise MicroStrategyAPIError(
                    f"MicroStrategy API request failed: {method} {path}: {error}"
                    f"{self._server_message(response)}",
                    status_code=response.status_code,
                    url=url,
                ) from error
            return response

        raise MicroStrategyAPIError(
            f"MicroStrategy API request failed: {method} {path}: {last_error}"
        )

    @staticmethod
    def _server_message(response: requests.Response) -> str:
        # The Modeling service nests the message under "errors"; the REST
        # server returns it at the top level.
        try:
            body = response.json()
            errors = body.get("errors")
            message = errors[0].get("message") if errors else body.get("message")
        except (ValueError, AttributeError, IndexError, TypeError):
            return ""
        return f" ({str(message)[:300]})" if message else ""

    def _reauthenticate_or_die(
        self,
        method: str,
        path: str,
        reauth_attempted: bool,
        sent_token: Optional[str] = None,
    ) -> bool:
        """Re-login after a mid-run 401; a second 401 means auth is dead, so give up.

        Returns whether this call logged in, rather than finding a token another
        worker had already refreshed."""
        # Behind any re-login already running, whose new token may not be
        # stored yet: judging the 401 before it is would declare auth dead.
        with self._relogin_lock:
            with self._auth_lock:
                self._raise_if_auth_dead(method, path)
                current_token = self._session_auth_token()
                if current_token and current_token != sent_token:
                    # Another worker refreshed the token: a borrowed token, so
                    # this request keeps its own re-login.
                    return False
                if reauth_attempted:
                    self._auth_dead.set()
                    self.report.report_api_error()
                    raise MicroStrategyAuthError(
                        "MicroStrategy rejected the request again immediately "
                        f"after a successful re-login; aborting: {method} {path}"
                    )
            # Outside the auth lock: the login's own retries can back off, and
            # holding the lock would stall every other worker meanwhile.
            self._relogin(method, path)
        return True

    def _relogin(self, method: str, path: str) -> None:
        logger.info(
            "MicroStrategy session was rejected (401) on %s %s; "
            "re-authenticating and replaying the request",
            method,
            path,
        )
        try:
            self.login()
        except Exception as error:
            self._auth_dead.set()
            self.report.report_api_error()
            raise MicroStrategyAuthError(
                "MicroStrategy session was invalidated and re-login failed: "
                f"{method} {path}: {error}"
            ) from error
        self.report.report_session_reauthenticated()

    @staticmethod
    def _raise_if_stopped(
        stop: Optional[threading.Event], method: str, path: str
    ) -> None:
        if stop is not None and stop.is_set():
            raise MicroStrategyRequestStopped(
                f"MicroStrategy request stopped by the caller: {method} {path}"
            )

    def _wait_before_retry(
        self,
        delay: float,
        stop: Optional[threading.Event],
        method: str,
        path: str,
    ) -> None:
        if stop is None:
            self._auth_dead.wait(delay)
        else:
            # Threading has no wait-for-either, so wake for the stop event and
            # check lost auth between short waits.
            deadline = time.monotonic() + delay
            while not stop.is_set() and not self._auth_dead.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                stop.wait(min(remaining, _RETRY_WAIT_POLL_SECONDS))
        self._raise_if_stopped(stop, method, path)

    @staticmethod
    def _retry_delay(response: requests.Response, attempt: int) -> float:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return min(max(float(retry_after), 1.0), _MAX_RETRY_DELAY_SECONDS)
            except ValueError:
                pass
        return float(min(2**attempt, _MAX_RETRY_DELAY_SECONDS))
