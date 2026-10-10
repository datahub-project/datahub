"""Base REST client for Microsoft Fabric workloads."""

import logging
from abc import ABC, abstractmethod
from typing import Dict, Iterator, Optional, Set

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from datahub.ingestion.source.fabric.common.auth import FabricAuthHelper
from datahub.ingestion.source.fabric.common.constants import (
    ITEM_INCLUDE_DEFAULT_IDENTITY,
)
from datahub.ingestion.source.fabric.common.models import (
    item_has_principal,
    item_owner_user_principal_name,
)
from datahub.ingestion.source.fabric.common.report import FabricClientReport

logger = logging.getLogger(__name__)

# Fabric REST API base URL
FABRIC_API_BASE_URL = "https://api.fabric.microsoft.com/v1"

# Retry configuration
RETRY_MAX_TIMES = 3
RETRY_STATUS_CODES = [429, 500, 502, 503, 504]
RETRY_BACKOFF_FACTOR = 1
RETRY_ALLOWED_METHODS = ["GET", "POST"]


class BaseFabricClient(ABC):
    """Base class for all Microsoft Fabric REST API clients.

    Provides common functionality:
    - Authentication via Azure TokenCredential
    - HTTP session management with retry logic
    - Error handling and logging
    """

    @abstractmethod
    def get_base_endpoint(self) -> str:
        """Get the base API endpoint for this client.

        Returns:
            Base endpoint path (e.g., 'workspaces' for OneLake)
        """
        pass

    def __init__(
        self,
        auth_helper: FabricAuthHelper,
        timeout: int = 30,
        report: Optional[FabricClientReport] = None,
        include_owners: bool = True,
    ):
        """Initialize the base client.

        Args:
            auth_helper: Authentication helper for getting Bearer tokens
            timeout: Request timeout in seconds
            report: Optional client report for tracking metrics
            include_owners: When true, look up each item's default identity
        """
        self.auth_helper = auth_helper
        self.timeout = timeout
        self.include_owners = include_owners
        self._session = self._create_session()
        self.report = report or FabricClientReport()

    def _create_session(self) -> requests.Session:
        """Create a requests session with retry logic.

        Returns:
            Configured requests.Session
        """
        session = requests.Session()

        # Configure retry strategy
        retry_strategy = Retry(
            total=RETRY_MAX_TIMES,
            backoff_factor=RETRY_BACKOFF_FACTOR,
            status_forcelist=RETRY_STATUS_CODES,
            allowed_methods=RETRY_ALLOWED_METHODS,
            raise_on_status=False,  # We'll handle status codes ourselves
        )

        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("http://", adapter)
        session.mount("https://", adapter)

        # Set default headers
        session.headers.update(
            {
                "Content-Type": "application/json",
                "Accept": "application/json",
            }
        )

        return session

    def _get_headers(self) -> dict:
        """Get headers for API requests, including authorization.

        Returns:
            Dictionary of headers
        """
        headers = {}
        try:
            headers["Authorization"] = self.auth_helper.get_authorization_header()
        except Exception as e:
            logger.error(f"Failed to get authorization header: {e}")
            raise
        return headers

    def _request(
        self,
        method: str,
        endpoint: str,
        params: Optional[dict] = None,
        json: Optional[dict] = None,
    ) -> requests.Response:
        """Make an authenticated HTTP request.

        Args:
            method: HTTP method (GET, POST, etc.)
            endpoint: API endpoint (relative to base URL)
            params: Query parameters
            json: JSON body for POST requests

        Returns:
            Response object

        Raises:
            requests.HTTPError: If request fails
        """
        url = f"{FABRIC_API_BASE_URL}/{endpoint.lstrip('/')}"
        headers = self._get_headers()
        self.report.report_request()

        logger.debug(f"Making {method} request to {endpoint}")
        try:
            response = self._session.request(
                method=method,
                url=url,
                headers=headers,
                params=params,
                json=json,
                timeout=self.timeout,
            )

            # Raise for status codes
            response.raise_for_status()

            logger.debug(f"Successfully completed {method} request to {endpoint}")
            return response

        except requests.exceptions.HTTPError as e:
            self.report.report_error()
            logger.error(
                f"HTTP error {e.response.status_code} for {method} {url}: {e.response.text}"
            )
            raise
        except requests.exceptions.RequestException as e:
            self.report.report_error()
            logger.error(f"Request error for {method} {url}: {e}")
            raise

    def _paginate(
        self,
        endpoint: str,
        params: Optional[Dict[str, str]] = None,
    ) -> Iterator[dict]:
        """Yield all items from a paginated Fabric API endpoint.

        Handles continuation token pagination transparently — callers
        just iterate and get all items across all pages.

        Args:
            endpoint: API endpoint (relative to base URL)
            params: Initial query parameters

        Yields:
            Item dictionaries from each page's "value" array
        """
        request_params: Dict[str, str] = dict(params or {})
        seen_tokens: Set[str] = set()
        page = 1
        while True:
            response = self.get(endpoint, params=request_params)
            data = response.json()
            items = data.get("value", [])
            logger.debug(f"Page {page}: got {len(items)} item(s) from {endpoint}")
            yield from items

            continuation_token = data.get("continuationToken")
            if not continuation_token or self._is_repeated_token(
                endpoint, continuation_token, seen_tokens
            ):
                break
            request_params["continuationToken"] = continuation_token
            page += 1

    def _paginate_post(
        self,
        endpoint: str,
        body: dict,
    ) -> Iterator[dict]:
        """Yield all items from a paginated Fabric POST API endpoint.

        Some Fabric APIs (e.g. queryActivityRuns) use POST with a
        continuationToken in both the request and response body.

        Args:
            endpoint: API endpoint (relative to base URL)
            body: JSON request body (will be mutated to add continuationToken)

        Yields:
            Item dictionaries from each page's "value" array
        """
        seen_tokens: Set[str] = set()
        page = 1
        while True:
            response = self.post(endpoint, json=body)
            data = response.json()

            items = data if isinstance(data, list) else data.get("value", [])
            logger.debug(f"Page {page}: got {len(items)} item(s) from {endpoint}")
            yield from items

            continuation_token = (
                data.get("continuationToken") if isinstance(data, dict) else None
            )
            if not continuation_token or self._is_repeated_token(
                endpoint, continuation_token, seen_tokens
            ):
                break
            body["continuationToken"] = continuation_token
            page += 1

    def _is_repeated_token(
        self, endpoint: str, continuation_token: str, seen_tokens: Set[str]
    ) -> bool:
        """Guard against a server that hands back a token it already issued:
        following it would re-request the same page forever."""
        if continuation_token in seen_tokens:
            logger.warning(
                f"{endpoint} returned a continuation token it already issued; "
                f"stopping pagination to avoid an infinite loop"
            )
            self.report.report_parse_failure(
                f"{endpoint}: repeated continuationToken, pagination stopped"
            )
            return True
        seen_tokens.add(continuation_token)
        return False

    def _list_workspaces_raw(self) -> Iterator[dict]:
        """List all accessible Fabric workspaces (raw data).

        This method is common to all Fabric workloads.

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/workspaces/list

        Yields:
            Workspace data dictionaries
        """
        logger.info("Listing Fabric workspaces")
        yield from self._paginate("workspaces")

    def get_item(self, workspace_id: str, item_id: str) -> dict:
        """Get one workspace item, including its default identity.

        GET /workspaces/{workspaceId}/items/{itemId}?include=DefaultIdentity

        Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/items/get-item
        """
        response = self.get(
            f"workspaces/{workspace_id}/items/{item_id}",
            params={"include": ITEM_INCLUDE_DEFAULT_IDENTITY},
        )
        data = response.json()
        if not isinstance(data, dict):
            return {}
        return data

    def _owner_from_resource(self, resource_path: str) -> Optional[str]:
        """Read an owner from a type-specific item GET.

        Warehouse GET has no ``include`` parameter. ``defaultIdentity`` or
        ``creatorPrincipal`` on the plain response is used when present.
        """
        try:
            response = self.get(resource_path)
        except Exception as e:
            logger.debug(f"Owner lookup failed for {resource_path}: {e}")
            return None
        data = response.json()
        if not isinstance(data, dict):
            return None
        return item_owner_user_principal_name(data)

    def _owner_from_admin_item(self, workspace_id: str, item_id: str) -> Optional[str]:
        """Read creatorPrincipal from the admin Get Item API.

        Warehouse and notebook owners are this principal when the item has no
        default identity. The call needs Tenant.Read.All (Fabric administrator
        or a service principal). A failure does not fail item listing.

        https://learn.microsoft.com/en-us/rest/api/fabric/admin/items/get-item
        """
        try:
            response = self.get(f"admin/workspaces/{workspace_id}/items/{item_id}")
        except Exception as e:
            logger.warning(
                f"Failed to read owner for item {item_id} in workspace "
                f"{workspace_id} from the admin item API: {e}"
            )
            return None
        data = response.json()
        if not isinstance(data, dict):
            return None
        return item_owner_user_principal_name(data)

    def get_item_owner_user_principal_name(
        self,
        workspace_id: str,
        item_id: str,
        *,
        resource_path: Optional[str] = None,
    ) -> Optional[str]:
        """Return the item owner's userPrincipalName, if the API provides one.

        A missing identity or a failed lookup does not fail item listing.
        ``resource_path`` is a type-specific GET (a warehouse) tried before
        the generic items endpoint. When the item has no identity at all, the
        admin item API supplies ``creatorPrincipal``. A service principal
        identity is left without an owner.
        """
        if not self.include_owners:
            return None
        if resource_path:
            user_principal_name = self._owner_from_resource(resource_path)
            if user_principal_name:
                return user_principal_name
        try:
            item = self.get_item(workspace_id, item_id)
        except Exception as e:
            logger.warning(
                f"Failed to read default identity for item {item_id} "
                f"in workspace {workspace_id}: {e}"
            )
            item = None
        if isinstance(item, dict):
            user_principal_name = item_owner_user_principal_name(item)
            if user_principal_name:
                return user_principal_name
            # An identity is present but it is not a user. Do not replace it
            # with the item creator.
            if item_has_principal(item):
                return None
        return self._owner_from_admin_item(workspace_id, item_id)

    def get(self, endpoint: str, params: Optional[dict] = None) -> requests.Response:
        """Make a GET request.

        Args:
            endpoint: API endpoint
            params: Query parameters

        Returns:
            Response object
        """
        return self._request("GET", endpoint, params=params)

    def post(
        self, endpoint: str, json: Optional[dict] = None, params: Optional[dict] = None
    ) -> requests.Response:
        """Make a POST request.

        Args:
            endpoint: API endpoint
            json: JSON body
            params: Query parameters

        Returns:
            Response object
        """
        return self._request("POST", endpoint, json=json, params=params)

    def close(self) -> None:
        """Close the session and release resources."""
        if self._session:
            self._session.close()

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
