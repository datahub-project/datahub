"""REST API client for Microsoft Fabric OneLake."""

import logging
import math
import time
from datetime import datetime
from typing import Callable, Dict, Iterator, List, Optional, Set, Tuple, TypeVar

import requests

from datahub.ingestion.source.fabric.common.auth import (
    ONELAKE_STORAGE_SCOPE,
    FabricAuthHelper,
)
from datahub.ingestion.source.fabric.common.base_client import BaseFabricClient
from datahub.ingestion.source.fabric.common.models import (
    FabricJobInstance,
    FabricSparkSession,
    FabricWorkspace,
    SparkSqlPlans,
    item_owner_user_principal_name,
    sensitivity_label_id,
)
from datahub.ingestion.source.fabric.common.utils import parse_iso_datetime
from datahub.ingestion.source.fabric.onelake.constants import FABRIC_SYSTEM_SCHEMAS
from datahub.ingestion.source.fabric.onelake.models import (
    FabricLakehouse,
    FabricTable,
    FabricWarehouse,
    RefusedSchema,
)
from datahub.ingestion.source.fabric.onelake.notebooks import FabricNotebook
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeClientReport

logger = logging.getLogger(__name__)


class IncompleteCatalogListing(Exception):
    """The OneLake catalog listing did not finish.

    A partial page or an empty response from a failed request is not the full
    set of tables. Callers must surface this as a source failure so stale
    entity removal does not soft-delete tables that were never listed.
    """


# OneLake Delta Table APIs base URL
ONELAKE_TABLE_API_BASE_URL = "https://onelake.table.fabric.microsoft.com"

# A schema shortcut's target can be unreadable (403) or deleted (404) while the
# rest of the lakehouse is fine.
_SCHEMA_SKIP_STATUS_CODES = frozenset({403, 404})

# The HTTP errors this module logs carry their status and operation, not the
# response body: an error body can echo request details. BaseFabricClient.get
# still logs the body on the same path (a shared fix is pending), so the probe
# silences that logger.

# Page size requested from the Unity Catalog list endpoints (`max_results`).
# The service may return fewer and caps large values; paging continues until
# no `next_page_token` is returned.
ONELAKE_CATALOG_PAGE_SIZE = 1000

# getDefinition is a long-running operation: 202 plus a status poll. Cap each
# sleep so a large Retry-After cannot stall the run indefinitely, and allow
# the operation longer than a single HTTP timeout.
_LRO_POLL_SLEEP_CAP_SEC = 15
_LRO_MIN_DEADLINE_SEC = 120
# Fabric spells the cancelled state "Cancelled" in docs and "Canceled" in some
# responses; both are terminal, so polling them only waits out the deadline.
_LRO_TERMINAL_FAILURE_STATES = frozenset({"Failed", "Canceled", "Cancelled"})

# The Spark History Server SQL endpoint returns a bare array and defaults to 20
# executions; page through it explicitly so late write executions aren't lost.
_SPARK_SQL_PAGE_SIZE = 100
# A session with more SQL executions than this is cut short rather than paged
# forever if the proxy keeps returning pages.
_SPARK_SQL_MAX_PAGES = 50


class OneLakeClient(BaseFabricClient):
    """Client for Microsoft Fabric OneLake REST API.

    Provides methods to interact with Fabric workspaces, lakehouses, warehouses, and tables.
    """

    def __init__(
        self,
        auth_helper: FabricAuthHelper,
        timeout: int = 30,
        report: Optional[FabricOneLakeClientReport] = None,
        include_owners: bool = False,
        include_sensitivity_labels: bool = False,
    ):
        """Initialize OneLake client.

        Args:
            auth_helper: Authentication helper
            timeout: Request timeout
            report: Optional OneLake client report
            include_owners: When true, look up each item's default identity
            include_sensitivity_labels: When true, read each item's sensitivity label id
        """
        super().__init__(
            auth_helper,
            timeout,
            report,
            include_owners=include_owners,
            include_sensitivity_labels=include_sensitivity_labels,
        )
        self._schemas_enabled: Dict[Tuple[str, str], bool] = {}

    def get_base_endpoint(self) -> str:
        """Get the base API endpoint for OneLake client."""
        return "workspaces"

    def list_workspaces(self) -> Iterator[FabricWorkspace]:
        """List all accessible Fabric workspaces.

        Yields:
            FabricWorkspace objects
        """
        logger.info("Listing Fabric workspaces for OneLake")
        for workspace_data in super()._list_workspaces_raw():
            yield FabricWorkspace(
                id=workspace_data.get("id", ""),
                name=workspace_data.get("displayName", ""),
                description=workspace_data.get("description"),
                type=workspace_data.get("type"),
                capacity_id=workspace_data.get("capacityId"),
            )

    T = TypeVar("T", FabricLakehouse, FabricWarehouse)

    def _list_items(
        self,
        workspace_id: str,
        item_type: str,
        endpoint_suffix: str,
        factory: Callable[..., T],
        read_owner_from_item_resource: bool = False,
    ) -> Iterator[T]:
        """List items (lakehouses or warehouses) in a workspace.

        Args:
            workspace_id: Workspace GUID
            item_type: Item type name for logging (e.g., "lakehouse", "warehouse")
            endpoint_suffix: API endpoint suffix (e.g., "lakehouses", "warehouses")
            factory: Factory function to create the item object

        Yields:
            Item objects (FabricLakehouse or FabricWarehouse)
        """
        logger.info(f"Listing {item_type}s for workspace {workspace_id}")
        try:
            response = self.get(f"workspaces/{workspace_id}/{endpoint_suffix}")
            data = response.json()
            items = data.get("value", [])
            logger.info(
                f"Found {len(items)} {item_type}(s) in workspace {workspace_id}"
            )

            for item_data in items:
                logger.debug(
                    f"Processing {item_type}: {item_data.get('displayName', 'Unknown')}"
                )
                item_id = item_data.get("id", "")
                include_labels = self.include_sensitivity_labels
                owner = (
                    item_owner_user_principal_name(item_data)
                    if self.include_owners
                    else None
                )
                label = sensitivity_label_id(item_data) if include_labels else None
                if item_id and (owner is None or (include_labels and label is None)):
                    # Warehouses often have no defaultIdentity. The owner is
                    # creatorPrincipal on the admin item API, after the
                    # warehouse GET and the generic items lookup. The
                    # sensitivity label GUID is read from the items GET when
                    # the payload already fetched does not include it.
                    resource_path = (
                        f"workspaces/{workspace_id}/{endpoint_suffix}/{item_id}"
                        if read_owner_from_item_resource and owner is None
                        else None
                    )
                    annotations = self.get_item_annotations(
                        workspace_id,
                        item_id,
                        resource_path=resource_path,
                        listed=item_data,
                    )
                    owner = annotations.owner_user_principal_name
                    label = annotations.sensitivity_label_id
                yield factory(
                    id=item_id,
                    name=item_data.get("displayName", ""),
                    type=item_type.capitalize(),
                    workspace_id=workspace_id,
                    description=item_data.get("description"),
                    owner_user_principal_name=owner,
                    sensitivity_label_id=label,
                )
        except Exception as e:
            logger.error(
                f"Failed to list {item_type}s for workspace {workspace_id}: {e}"
            )
            raise

    def list_lakehouses(self, workspace_id: str) -> Iterator[FabricLakehouse]:
        """List lakehouses in a workspace.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/lakehouse/items/list-lakehouses

        Args:
            workspace_id: Workspace GUID

        Yields:
            FabricLakehouse objects
        """
        yield from self._list_items(
            workspace_id=workspace_id,
            item_type="lakehouse",
            endpoint_suffix="lakehouses",
            factory=FabricLakehouse,
        )

    def list_warehouses(self, workspace_id: str) -> Iterator[FabricWarehouse]:
        """List warehouses in a workspace.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/warehouse/items/list-warehouses

        Args:
            workspace_id: Workspace GUID

        Yields:
            FabricWarehouse objects
        """
        yield from self._list_items(
            workspace_id=workspace_id,
            item_type="warehouse",
            endpoint_suffix="warehouses",
            factory=FabricWarehouse,
            read_owner_from_item_resource=True,
        )

    def is_lakehouse_schemas_enabled(
        self, workspace_id: str, lakehouse_id: str
    ) -> bool:
        # Cached: both table listing and shortcut parsing need it per lakehouse.
        key = (workspace_id, lakehouse_id)
        if key not in self._schemas_enabled:
            self._schemas_enabled[key] = self._is_lakehouse_schemas_enabled(
                workspace_id, lakehouse_id
            )
        return self._schemas_enabled[key]

    def list_notebooks(self, workspace_id: str) -> Iterator[FabricNotebook]:
        """List notebooks in a workspace.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/notebook/items/list-notebooks

        Args:
            workspace_id: Workspace GUID

        Yields:
            FabricNotebook objects
        """
        logger.info(f"Listing notebooks for workspace {workspace_id}")
        for item in self._paginate(f"workspaces/{workspace_id}/notebooks"):
            item_id = item.get("id", "")
            annotations = (
                self.get_item_annotations(workspace_id, item_id, listed=item)
                if item_id
                else None
            )
            yield FabricNotebook(
                id=item_id,
                display_name=item.get("displayName", ""),
                workspace_id=workspace_id,
                description=item.get("description"),
                folder_id=item.get("folderId"),
                owner_user_principal_name=(
                    annotations.owner_user_principal_name if annotations else None
                ),
                sensitivity_label_id=(
                    annotations.sensitivity_label_id if annotations else None
                ),
            )

    def list_folders(self, workspace_id: str) -> Dict[str, Tuple[str, Optional[str]]]:
        """List workspace folders as id -> (display name, parent folder id).

        Used to build the notebook path that ``notebook_pattern`` matches.
        """
        folders: Dict[str, Tuple[str, Optional[str]]] = {}
        for item in self._paginate(f"workspaces/{workspace_id}/folders"):
            folder_id = item.get("id")
            if not folder_id:
                continue
            folders[folder_id] = (
                item.get("displayName") or "",
                item.get("parentFolderId"),
            )
        return folders

    def get_notebook_definition(self, workspace_id: str, notebook_id: str) -> dict:
        """Fetch a notebook definition in fabricGitSource format.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/notebook/items/get-notebook-definition

        The API is POST and may return 202. The definition is then read from
        the long-running operation result.
        """
        response = self.post(
            f"workspaces/{workspace_id}/notebooks/{notebook_id}/getDefinition",
            params={"format": "fabricGitSource"},
        )
        if response.status_code == 202:
            return self._await_operation_result(response)
        return response.json()

    def _await_operation_result(self, response: requests.Response) -> dict:
        """Poll a Fabric long-running operation until its result is available."""
        operation_id = response.headers.get("x-ms-operation-id")
        if not operation_id:
            location = response.headers.get("Location", "")
            operation_id = location.rstrip("/").split("/")[-1]
        if not operation_id:
            raise RuntimeError(
                "Fabric long-running operation did not return an operation id"
            )

        deadline = time.monotonic() + max(self.timeout * 4, _LRO_MIN_DEADLINE_SEC)
        while True:
            status_response = self.get(f"operations/{operation_id}")
            body = status_response.json()
            state = body.get("status")
            if state == "Succeeded":
                result = self.get(f"operations/{operation_id}/result")
                return result.json()
            if state in _LRO_TERMINAL_FAILURE_STATES:
                error = body.get("error") or body
                raise RuntimeError(f"Notebook definition request {state}: {error}")
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out waiting for notebook definition operation {operation_id}"
                )
            retry_after = status_response.headers.get(
                "Retry-After"
            ) or response.headers.get("Retry-After")
            try:
                delay = float(retry_after) if retry_after else 2
            except ValueError:
                delay = 2
            # "0" would busy-poll, and a negative or NaN value makes sleep raise.
            if not math.isfinite(delay) or delay < 1:
                delay = 1
            time.sleep(min(delay, _LRO_POLL_SLEEP_CAP_SEC))

    def get_notebook_runs(
        self,
        workspace_id: str,
        notebook_id: str,
        lookback_window_start: datetime,
    ) -> List[FabricJobInstance]:
        """Fetch notebook job instances within the lookback window.

        Uses the generic Job Scheduler list_item_job_instances(), which returns
        runs newest-first. Stops as soon as a run's startTimeUtc falls before
        the window, avoiding unnecessary pages.

        Args:
            workspace_id: Workspace GUID
            notebook_id: Notebook item GUID
            lookback_window_start: Cutoff datetime (UTC); older runs are excluded.

        Returns:
            List of FabricJobInstance within the lookback window.
        """
        runs: List[FabricJobInstance] = []
        for job_instance in self.list_item_job_instances(workspace_id, notebook_id):
            if job_instance.start_time_utc:
                try:
                    run_start = parse_iso_datetime(job_instance.start_time_utc)
                except (AttributeError, TypeError, ValueError):
                    # Keep the run so later runs of the notebook are not lost;
                    # the caller skips it and reports the bad timestamp.
                    runs.append(job_instance)
                    continue
                if run_start < lookback_window_start:
                    break
            runs.append(job_instance)
        return runs

    def list_notebook_spark_sessions(
        self,
        workspace_id: str,
        notebook_id: str,
        lookback_window_start: datetime,
    ) -> List[FabricSparkSession]:
        """List Spark (Livy) sessions for a notebook within the lookback window.

        Unlike the Job Scheduler ``jobs/instances`` endpoint, this reports every
        Spark application that ran the notebook - including pipeline-triggered
        runs - and exposes each run's Spark History Server application id.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/spark/livy-sessions
        """
        endpoint = f"workspaces/{workspace_id}/notebooks/{notebook_id}/livySessions"
        sessions: List[FabricSparkSession] = []
        # The API does not document its order. While the sessions seen so far
        # come newest first, the first one before the window ends the listing;
        # once the order is broken, every page is read and filtered instead.
        newest_first = True
        previous_start: Optional[datetime] = None
        for data in self._paginate(endpoint):
            application_id = data.get("sparkApplicationId")
            livy_id = data.get("livyId")
            if not application_id or not livy_id:
                continue
            start = data.get("startDateTime")
            try:
                started_at = parse_iso_datetime(start) if start else None
            except (AttributeError, TypeError, ValueError):
                # Keep a session whose start time cannot be read rather than
                # fail the notebook's whole run history over one bad value.
                start = None
                started_at = None
            if started_at is not None:
                if previous_start is not None and started_at > previous_start:
                    newest_first = False
                previous_start = started_at
                if started_at < lookback_window_start:
                    if newest_first:
                        break
                    continue
            item = data.get("item")
            item_id = item.get("itemId") if isinstance(item, dict) else None
            sessions.append(
                FabricSparkSession(
                    livy_id=livy_id,
                    application_id=application_id,
                    item_id=item_id if isinstance(item_id, str) else notebook_id,
                    state=data.get("state"),
                    start_time_utc=start,
                    end_time_utc=data.get("endDateTime"),
                )
            )
        return sessions

    def get_spark_sql_plans(
        self,
        workspace_id: str,
        notebook_id: str,
        livy_id: str,
        application_id: str,
    ) -> SparkSqlPlans:
        """Return the physical plan text of each SQL execution in a Spark run.

        Proxies the Spark History Server SQL API, whose executions carry a
        ``planDescription`` listing the resolved ``abfss://`` paths read and
        written. The endpoint returns a bare JSON array, not a paged envelope,
        and defaults to only the first 20 executions - so it must be paged
        explicitly via ``offset``/``length``. Table writes typically run late
        in a notebook, so a truncated fetch sees the reads but misses the
        writes (hence lineage with inputs but no outputs).

        Plans are returned in chronological execution order (ascending SQL
        execution ``id``). Lineage attribution is order-aware - a write is
        credited with the tables read earlier in the same run - so the API's
        own ordering (newest-first, and sliced across pages) must be normalized
        here before the plans are consumed.
        """
        endpoint = (
            f"workspaces/{workspace_id}/notebooks/{notebook_id}"
            f"/livySessions/{livy_id}/applications/{application_id}/sql"
        )
        executions: List[Tuple[int, str]] = []
        seen_ids: Set[int] = set()
        offset = 0
        requests_made = 0
        truncated = False
        # The loop ends with `break` when the session runs out of executions.
        # Using every page without that (exactly _SPARK_SQL_MAX_PAGES full
        # pages) means more may exist, so the result is marked truncated.
        for _ in range(_SPARK_SQL_MAX_PAGES):
            requests_made += 1
            data = self.get(
                endpoint,
                params={
                    "offset": str(offset),
                    "length": str(_SPARK_SQL_PAGE_SIZE),
                },
            ).json()
            if not isinstance(data, list):
                # An error object or a changed envelope is not "no executions":
                # reading it as empty would mark the run fully read and let
                # stale-entity removal drop the notebook's earlier jobs.
                raise ValueError(
                    f"Unexpected Spark SQL response type {type(data).__name__}"
                )
            if not data:
                break
            new_ids = 0
            for execution in data:
                if isinstance(execution, dict) and isinstance(execution.get("id"), int):
                    if execution["id"] in seen_ids:
                        continue
                    seen_ids.add(execution["id"])
                new_ids += 1
                if not isinstance(execution, dict) or not execution.get(
                    "planDescription"
                ):
                    continue
                # `id` is the monotonic SQL execution id; fall back to append
                # order when absent so a plan is never silently dropped.
                exec_id = execution.get("id")
                order = exec_id if isinstance(exec_id, int) else len(executions)
                executions.append((order, execution["planDescription"]))
            # A proxy that ignores `offset` returns the same page again.
            if len(data) < _SPARK_SQL_PAGE_SIZE or not new_ids:
                break
            offset += _SPARK_SQL_PAGE_SIZE
        else:
            truncated = True
        executions.sort(key=lambda item: item[0])
        return SparkSqlPlans(
            plans=[plan for _, plan in executions],
            truncated=truncated,
            requests=requests_made,
        )

    def _is_lakehouse_schemas_enabled(
        self, workspace_id: str, lakehouse_id: str
    ) -> bool:
        """Check if a lakehouse has schemas enabled.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/lakehouse/items/get-lakehouse

        Args:
            workspace_id: Workspace GUID
            lakehouse_id: Lakehouse GUID

        Returns:
            True if schemas are enabled, False otherwise
        """
        try:
            response = self.get(f"workspaces/{workspace_id}/lakehouses/{lakehouse_id}")
            data = response.json()
            properties = data.get("properties", {})
            # If defaultSchema exists in properties, schemas are enabled
            return "defaultSchema" in properties
        except Exception as e:
            logger.warning(
                f"Failed to check if lakehouse {lakehouse_id} has schemas enabled: {e}. "
                "Assuming schemas are disabled."
            )
            return False

    def _paginate_unity_catalog(
        self,
        url: str,
        params: Dict[str, str],
        items_key: str,
        description: str,
    ) -> Iterator[Dict]:
        """Yield every item from a paginated OneLake Unity Catalog list endpoint.

        The list endpoints return at most one page per call and carry the next
        page in `next_page_token`. The token is sent back as `page_token`.
        Names are unique within one listing, so an item whose name was already
        yielded is skipped: a server that ignores `page_token` and returns the
        same page again would otherwise emit every table twice.
        Reference: https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview

        Args:
            url: Full endpoint URL
            params: Initial query parameters
            items_key: Response key holding the page's items ("schemas" or "tables")
            description: Used in log messages

        Yields:
            Item dictionaries from each page
        """
        request_params = dict(params)
        request_params["max_results"] = str(ONELAKE_CATALOG_PAGE_SIZE)
        page = 1
        total = 0
        seen_tokens: Set[str] = set()
        seen_names: Set[str] = set()
        while True:
            # A large catalog can outlive the token from the first page.
            try:
                headers = {
                    "Authorization": self.auth_helper.get_authorization_header(
                        scope=ONELAKE_STORAGE_SCOPE
                    )
                }
            except Exception as e:
                logger.error(f"Failed to get authorization header: {e}")
                raise

            # These requests go to the OneLake host, not through _request, so
            # count them here. Callers count the failures.
            self.report.report_request()
            response = self._session.get(
                url, headers=headers, params=request_params, timeout=self.timeout
            )
            response.raise_for_status()
            data = response.json()

            items = data.get(items_key, []) or []
            logger.debug(f"Page {page}: got {len(items)} item(s) for {description}")
            for item in items:
                name = item.get("name")
                if name in seen_names:
                    logger.debug(
                        f"Skipping repeated {name} while listing {description}"
                    )
                    continue
                if name:
                    seen_names.add(name)
                total += 1
                yield item

            next_token = data.get("next_page_token")
            if not next_token:
                break
            if next_token in seen_tokens:
                # A repeated token means the catalog is truncated. Returning the
                # pages already seen would look like a complete listing.
                raise IncompleteCatalogListing(
                    f"Repeated page token while listing {description}; stopping "
                    f"after {page} page(s)."
                )
            seen_tokens.add(next_token)
            request_params["page_token"] = next_token
            page += 1

        logger.info(f"Found {total} item(s) for {description} across {page} page(s)")

    def _list_schemas_via_onelake_api(
        self,
        workspace_id: str,
        item_id: str,
        item_label: str = "lakehouse",
        on_missing: Optional[Callable[[str], None]] = None,
    ) -> Iterator[str]:
        """List schemas in a lakehouse or warehouse using OneLake Delta Table APIs.

        Reference: https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview

        Args:
            workspace_id: Workspace GUID
            item_id: Lakehouse or Warehouse GUID
            item_label: Used in log messages
            on_missing: When set, a 404 (no OneLake catalog for the item)
                yields nothing and this is told why, instead of failing

        Yields:
            Schema names
        """
        url = f"{ONELAKE_TABLE_API_BASE_URL}/delta/{workspace_id}/{item_id}/api/2.1/unity-catalog/schemas"
        params = {"catalog_name": item_id}

        logger.debug(
            f"Listing schemas via OneLake Table API for {item_label} {item_id}"
        )
        try:
            for schema_data in self._paginate_unity_catalog(
                url,
                params,
                items_key="schemas",
                description=f"schemas in {item_label} {item_id}",
            ):
                schema_name = schema_data.get("name", "")
                if schema_name:
                    logger.debug(f"Found schema: {schema_name}")
                    yield schema_name

        except requests.exceptions.HTTPError as e:
            if e.response is None:
                self.report.report_error()
                logger.error(f"Failed to list schemas for {item_label} {item_id}: {e}")
                raise
            if on_missing is not None and e.response.status_code == 404:
                # Status and operation only: the response body can echo
                # request details.
                on_missing(
                    f"{item_label} {item_id} has no OneLake schema catalog "
                    f"(HTTP 404), so no tables are listed for it"
                )
                return
            self.report.report_error()
            logger.error(
                f"HTTP error {e.response.status_code} listing schemas for {item_label} {item_id}"
            )
            raise
        except Exception as e:
            self.report.report_error()
            logger.error(f"Failed to list schemas for {item_label} {item_id}: {e}")
            raise

    def _list_tables_per_schema_via_onelake_api(
        self,
        workspace_id: str,
        item_id: str,
        schema_name: str,
        item_label: str = "lakehouse",
    ) -> Iterator[FabricTable]:
        """List tables in a specific schema using OneLake Delta Table APIs.

        Reference: https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview

        Args:
            workspace_id: Workspace GUID
            item_id: Lakehouse or Warehouse GUID
            schema_name: Schema name
            item_label: Used in log messages

        Yields:
            FabricTable objects
        """
        url = f"{ONELAKE_TABLE_API_BASE_URL}/delta/{workspace_id}/{item_id}/api/2.1/unity-catalog/tables"
        params = {"catalog_name": item_id, "schema_name": schema_name}

        logger.debug(
            f"Listing tables in schema {schema_name} via OneLake Table API for {item_label} {item_id}"
        )
        try:
            for table_data in self._paginate_unity_catalog(
                url,
                params,
                items_key="tables",
                description=f"tables in schema {schema_name} of {item_label} {item_id}",
            ):
                table_name = table_data.get("name", "")
                if table_name:
                    logger.debug(f"Processing table: {schema_name}.{table_name}")
                    yield FabricTable(
                        name=table_name,
                        schema_name=schema_name,
                        item_id=item_id,
                        workspace_id=workspace_id,
                        description=table_data.get(
                            "comment"
                        ),  # OneLake API uses "comment" instead of "description"
                    )

        except requests.exceptions.HTTPError as e:
            if (
                e.response is not None
                and e.response.status_code in _SCHEMA_SKIP_STATUS_CODES
            ):
                # The caller decides whether this schema is skipped or the whole
                # listing fails, and reports it accordingly.
                raise
            self._report_schema_listing_error(e, schema_name, item_label, item_id)
            raise
        except Exception as e:
            self.report.report_error()
            logger.error(
                f"Failed to list tables in schema {schema_name} for {item_label} {item_id}: {e}"
            )
            raise

    def _report_schema_listing_error(
        self,
        e: requests.exceptions.HTTPError,
        schema_name: str,
        item_label: str,
        item_id: str,
    ) -> None:
        self.report.report_error()
        if e.response is None:
            logger.error(
                f"Failed to list tables in schema {schema_name} for {item_label} {item_id}: {e}"
            )
        else:
            logger.error(
                f"HTTP error {e.response.status_code} listing tables in schema {schema_name} for {item_label} {item_id}"
            )

    def _list_tables_of_schemas_enabled_lakehouse(
        self,
        workspace_id: str,
        lakehouse_id: str,
        *,
        on_schema_refused: Optional[Callable[[RefusedSchema], None]],
    ) -> Iterator[FabricTable]:
        # Aborting on one refused schema would drop every readable schema after it.
        for schema_name in self._list_schemas_via_onelake_api(
            workspace_id, lakehouse_id
        ):
            try:
                # Materialised so a refusal raises before any table is yielded.
                tables = list(
                    self._list_tables_per_schema_via_onelake_api(
                        workspace_id, lakehouse_id, schema_name
                    )
                )
            except requests.exceptions.HTTPError as e:
                # Auth, throttling and server errors are not confined to this
                # schema, and were already reported by the per-schema listing.
                if (
                    e.response is None
                    or e.response.status_code not in _SCHEMA_SKIP_STATUS_CODES
                ):
                    raise
                if on_schema_refused is None:
                    self._report_schema_listing_error(
                        e, schema_name, "lakehouse", lakehouse_id
                    )
                    raise
                logger.warning(
                    f"Skipping schema {schema_name} of lakehouse {lakehouse_id}: "
                    f"table listing failed (HTTP {e.response.status_code})"
                )
                on_schema_refused(
                    RefusedSchema(
                        schema_name=schema_name, status_code=e.response.status_code
                    )
                )
                continue
            yield from tables

    def list_lakehouse_tables(
        self,
        workspace_id: str,
        lakehouse_id: str,
        *,
        on_degraded: Optional[Callable[[str], None]] = None,
        on_schema_refused: Optional[Callable[[RefusedSchema], None]] = None,
    ) -> Iterator[FabricTable]:
        """List all tables in a lakehouse.

        Handles both schemas-enabled and schemas-disabled lakehouses:
        - For schemas-disabled: Uses Fabric REST API /tables endpoint
        - For schemas-enabled: Uses OneLake Delta Table APIs to list schemas, then tables per schema

        References:
        - Fabric REST API: https://learn.microsoft.com/en-us/rest/api/fabric/tables/list
        - OneLake Delta APIs: https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview

        Args:
            workspace_id: Workspace GUID
            lakehouse_id: Lakehouse GUID
            on_degraded: Told when a refused listing is returned as empty, so
                a caller that must not mistake that for "no tables" can say so.
            on_schema_refused: Told of each schema whose table listing failed with
                403 or 404 and was skipped. Without it,
                such a failure raises.

        Yields:
            FabricTable objects
        """
        logger.info(f"Listing tables for lakehouse {lakehouse_id}")

        # Check if schemas are enabled
        schemas_enabled = self.is_lakehouse_schemas_enabled(workspace_id, lakehouse_id)

        if schemas_enabled:
            logger.info(
                f"Lakehouse {lakehouse_id} has schemas enabled, using OneLake Delta Table APIs"
            )
            try:
                yield from self._list_tables_of_schemas_enabled_lakehouse(
                    workspace_id,
                    lakehouse_id,
                    on_schema_refused=on_schema_refused,
                )
            except requests.exceptions.HTTPError as e:
                # 401/403 is not an empty lakehouse. During ingestion,
                # returning nothing would soft-delete every table previously
                # ingested for this item, so raise instead. The probe passes
                # on_degraded and reports the refusal itself.
                if e.response is not None and e.response.status_code in (401, 403):
                    logger.warning(
                        f"OneLake Delta Table APIs require additional permissions or different authentication. "
                        f"Unable to list tables for schemas-enabled lakehouse {lakehouse_id} "
                        f"(HTTP {e.response.status_code}). "
                        f"Please ensure your identity has 'Lakehouse.Read.All' or 'Lakehouse.ReadWrite.All' permissions."
                    )
                    if on_degraded is not None:
                        # Status and operation only: the response body can
                        # echo request details.
                        on_degraded(
                            f"OneLake table API returned HTTP "
                            f"{e.response.status_code} for schemas-enabled lakehouse "
                            f"{lakehouse_id}, so its table list may be partial or "
                            f"empty. The identity needs Lakehouse.Read.All (or "
                            f"ReadWrite.All)."
                        )
                        return
                    raise IncompleteCatalogListing(
                        f"OneLake Delta Table APIs denied listing tables for "
                        f"schemas-enabled lakehouse {lakehouse_id} "
                        f"(HTTP {e.response.status_code})."
                    ) from e
                else:
                    logger.error(
                        f"Failed to list tables for schemas-enabled lakehouse {lakehouse_id}: {e}"
                    )
                    raise
            except Exception as e:
                logger.error(
                    f"Failed to list tables for schemas-enabled lakehouse {lakehouse_id}: {e}"
                )
                raise
        else:
            logger.info(
                f"Lakehouse {lakehouse_id} does not have schemas enabled, using Fabric REST API"
            )
            # Use standard REST API endpoint
            try:
                response = self.get(
                    f"workspaces/{workspace_id}/lakehouses/{lakehouse_id}/tables"
                )
                data = response.json()

                # For schemas-disabled lakehouses, tables are in "data" key, not "value"
                # Reference: https://learn.microsoft.com/en-us/rest/api/fabric/lakehouse/tables/list-tables
                tables = data.get("data", []) or data.get("value", [])
                logger.info(f"Found {len(tables)} table(s) in lakehouse {lakehouse_id}")

                for table_data in tables:
                    full_name = table_data.get("name", "")
                    # For schemas-disabled lakehouses, table names don't include schema prefix
                    # Use empty string for schema_name so URN generation can skip it
                    if "." in full_name:
                        schema_name, table_name = full_name.rsplit(".", 1)
                    else:
                        schema_name = ""  # Empty schema for schemas-disabled lakehouses
                        table_name = full_name

                    logger.debug(
                        f"Processing table: {schema_name}.{table_name}"
                        if schema_name
                        else f"Processing table: {table_name}"
                    )

                    yield FabricTable(
                        name=table_name,
                        schema_name=schema_name,
                        item_id=lakehouse_id,
                        workspace_id=workspace_id,
                        description=table_data.get("description"),
                    )

            except requests.exceptions.HTTPError as e:
                # Check if error is due to schemas being enabled (but detection failed)
                if (
                    e.response.status_code == 400
                    and "UnsupportedOperationForSchemasEnabledLakehouse"
                    in e.response.text
                ):
                    logger.warning(
                        f"Lakehouse {lakehouse_id} appears to have schemas enabled (detection failed), "
                        "falling back to OneLake Delta Table APIs"
                    )
                    # The source reads this cache after the listing to match
                    # shortcuts; it must see what the listing found, not the
                    # failed detection.
                    self._schemas_enabled[(workspace_id, lakehouse_id)] = True
                    # Fallback to schema-based approach
                    try:
                        yield from self._list_tables_of_schemas_enabled_lakehouse(
                            workspace_id,
                            lakehouse_id,
                            on_schema_refused=on_schema_refused,
                        )
                    except Exception as fallback_error:
                        logger.error(
                            f"Failed to list tables using fallback method for lakehouse {lakehouse_id}: {fallback_error}"
                        )
                        raise
                else:
                    self.report.report_error()
                    logger.error(
                        f"HTTP error {e.response.status_code} listing tables for lakehouse {lakehouse_id}"
                    )
                    raise
            except Exception as e:
                self.report.report_error()
                logger.error(f"Failed to list tables for lakehouse {lakehouse_id}: {e}")
                raise

    def list_shortcuts(self, workspace_id: str, item_id: str) -> Iterator[dict]:
        """List shortcuts on a lakehouse.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/onelake-shortcuts/list-shortcuts

        The Fabric REST API pages with `continuationToken`. Only shortcuts whose
        path is under `Tables` are lakehouse tables; callers filter the rest.

        Args:
            workspace_id: Workspace GUID
            item_id: Lakehouse GUID

        Yields:
            Shortcut payload dictionaries
        """
        logger.info(f"Listing shortcuts for lakehouse {item_id}")
        yield from self._paginate(
            f"workspaces/{workspace_id}/items/{item_id}/shortcuts"
        )

    def get_workspace_display_name(self, workspace_id: str) -> Optional[str]:
        """Return a workspace's display name.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces/get-workspace

        Used to resolve shortcut targets, which only carry GUIDs. Returns None
        when the workspace cannot be read (not found or no access).
        """
        try:
            data = self.get(f"workspaces/{workspace_id}").json()
        except Exception as e:
            logger.warning(f"Failed to resolve workspace {workspace_id}: {e}")
            return None
        return data.get("displayName") or None

    def get_item_display_name(self, workspace_id: str, item_id: str) -> Optional[str]:
        """Return an item's display name.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/items/get-item

        Used to resolve shortcut targets, which only carry GUIDs. Returns None
        when the item cannot be read (not found or no access).
        """
        try:
            data = self.get(f"workspaces/{workspace_id}/items/{item_id}").json()
        except Exception as e:
            logger.warning(
                f"Failed to resolve item {item_id} in workspace {workspace_id}: {e}"
            )
            return None
        return data.get("displayName") or None

    def list_warehouse_tables(
        self,
        workspace_id: str,
        warehouse_id: str,
        *,
        on_degraded: Optional[Callable[[str], None]] = None,
    ) -> Iterator[FabricTable]:
        """List all tables in a warehouse via the OneLake Delta Table APIs.

        The Fabric REST `warehouses/{id}/tables` endpoint returns 404 for many
        warehouses, which previously dropped every table that had not shown up
        in query history. Warehouses are schema-enabled, so the same Unity
        Catalog list used for schemas-enabled lakehouses applies here.

        System schemas (`sys`, `INFORMATION_SCHEMA`, `queryinsights`) are
        skipped. A 404 means the item has no OneLake catalog (for example a
        staging warehouse): it is logged and the warehouse yields no tables.

        Reference: https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview

        Args:
            workspace_id: Workspace GUID
            warehouse_id: Warehouse GUID
            on_degraded: Told when a 404 is returned as empty, so a caller
                that must not mistake that for "no tables" can say so.

        Yields:
            FabricTable objects
        """
        logger.info(f"Listing tables for warehouse {warehouse_id}")
        system_schemas = {name.lower() for name in FABRIC_SYSTEM_SCHEMAS}

        # Ingestion passes no on_degraded and still gets an empty result for a
        # warehouse without a catalog; the probe passes one so it can say so.
        def warehouse_missing(message: str) -> None:
            logger.warning(f"{message[0].upper()}{message[1:]}.")
            if on_degraded is not None:
                on_degraded(message)

        try:
            for schema_name in self._list_schemas_via_onelake_api(
                workspace_id,
                warehouse_id,
                item_label="warehouse",
                on_missing=warehouse_missing,
            ):
                if schema_name.lower() in system_schemas:
                    logger.debug(
                        f"Skipping system schema {schema_name} in warehouse {warehouse_id}"
                    )
                    continue
                try:
                    yield from self._list_tables_per_schema_via_onelake_api(
                        workspace_id,
                        warehouse_id,
                        schema_name,
                        item_label="warehouse",
                    )
                except requests.exceptions.HTTPError as e:
                    # A warehouse skips no schema, so a 403/404 the per-schema
                    # listing left to its caller is reported here.
                    if (
                        e.response is not None
                        and e.response.status_code in _SCHEMA_SKIP_STATUS_CODES
                    ):
                        self._report_schema_listing_error(
                            e, schema_name, "warehouse", warehouse_id
                        )
                    raise
        except Exception as e:
            logger.error(
                f"Failed to list tables for warehouse {warehouse_id} ({type(e).__name__})"
            )
            raise
