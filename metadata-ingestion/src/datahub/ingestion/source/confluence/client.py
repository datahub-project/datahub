from collections import deque
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple
from urllib.parse import parse_qs, urlsplit

from atlassian import Confluence
from atlassian.errors import ApiNotFoundError, ApiPermissionError
from pydantic import ValidationError
from requests import HTTPError

from datahub.ingestion.source.confluence.config import (
    ConfluenceSourceConfig,
)
from datahub.ingestion.source.confluence.constants import (
    FOLDER_CONTENT_TYPE,
    JIRA_SERVERS_PATH,
    PAGE_CONTENT_TYPE,
    PAGE_EXPAND,
    PAGE_PROBE_EXPAND,
    VIEW_EXPAND,
)
from datahub.ingestion.source.confluence.models import (
    ConfluenceAncestor,
    ConfluencePage,
    ConfluenceSpaceRef,
    ConfluenceUser,
    JiraServer,
    JiraServerList,
    PageBatch,
    SpaceBatch,
)
from datahub.ingestion.source.confluence.report import (
    ConfluenceSourceReport,
)
from datahub.ingestion.source.confluence.storage_format import UserRef


def create_atlassian_client(config: ConfluenceSourceConfig) -> Confluence:
    """Build the REST client. The config validator has already checked that
    the credentials match ``cloud``."""
    if config.cloud:
        assert config.username and config.api_token
        return Confluence(
            url=config.url.removesuffix("/wiki") + "/wiki",
            username=config.username,
            password=config.api_token.get_secret_value(),
            cloud=True,
        )
    assert config.personal_access_token
    return Confluence(
        url=config.url,
        token=config.personal_access_token.get_secret_value(),
        cloud=False,
    )


class ConfluenceClient:
    """Typed access to the Confluence v1 REST API.

    Every listing returns parsed models, so callers never read raw payloads.
    Pagination policy (caps, when to stop, what to report) belongs to the
    crawler; this class only fetches one batch at a time. API errors are
    raised to the caller, which knows what a failure means for the run.
    """

    def __init__(self, api: Confluence, report: ConfluenceSourceReport):
        self.api = api
        self.report = report

    def list_spaces(self, limit: int, cursor: Optional[str] = None) -> SpaceBatch:
        start = int(cursor) if cursor is not None else 0
        response = self.api.get_all_spaces(start=start, limit=limit) or {}
        results = response.get("results") or []
        has_next = bool(results) and _has_next(response)
        return SpaceBatch(
            keys=[
                str(space["key"])
                for space in results
                if isinstance(space, dict) and space.get("key")
            ],
            fetched=len(results),
            has_next=has_next,
            next_cursor=str(start + len(results)) if has_next else None,
        )

    def get_space(self, space_key: str) -> None:
        """Raises when the space does not exist or cannot be viewed."""
        self.api.get_space(space_key)

    def list_space_pages(
        self,
        space_key: str,
        limit: int,
        cursor: Optional[str] = None,
        expand: str = PAGE_EXPAND,
    ) -> PageBatch:
        start = int(cursor) if cursor is not None else 0
        response = self.api.get_all_pages_from_space(
            space=space_key, start=start, limit=limit, expand=expand
        )
        # atlassian-python-api returns a bare list of results in some
        # versions and the raw response in others.
        if isinstance(response, list):
            results, has_next = response, bool(response)
        else:
            results = (response or {}).get("results") or []
            has_next = bool(results) and _has_next(response)
        return PageBatch(
            pages=self._parse_pages(results),
            fetched=len(results),
            has_next=has_next,
            next_cursor=str(start + len(results)) if has_next else None,
        )

    def has_more_space_pages(self, space_key: str, cursor: Optional[str]) -> bool:
        if cursor is None:
            return False
        return (
            self.list_space_pages(
                space_key, limit=1, cursor=cursor, expand=PAGE_PROBE_EXPAND
            ).fetched
            > 0
        )

    def get_page(
        self, page_id: str, expand: str = PAGE_EXPAND
    ) -> Optional[ConfluencePage]:
        raw = self.api.get_page_by_id(page_id, expand=expand)
        pages = self._parse_pages([raw]) if raw else []
        return pages[0] if pages else None

    def get_page_view(self, page_id: str) -> str:
        """The page rendered as HTML, as Confluence shows it."""
        raw = self.api.get_page_by_id(page_id, expand=VIEW_EXPAND) or {}
        return ((raw.get("body") or {}).get("view") or {}).get("value") or ""

    def list_jira_servers(self) -> JiraServerList:
        response: Any = self.api.get(JIRA_SERVERS_PATH) or []
        if not isinstance(response, list):
            raise ValueError(f"Expected a list of Jira servers, got {type(response)}")
        raw_servers: List[Any] = response
        servers = []
        for raw in raw_servers:
            try:
                servers.append(JiraServer.model_validate(raw))
            except ValidationError as e:
                # A broken application link often has no URL. Skip it and keep
                # the rest, so its macros fall back to rendered pages alone.
                self.report.warning(
                    title="Skipped unreadable Jira server",
                    message="Confluence listed a Jira server without an id or "
                    "URL. Issue links for it are read from rendered pages.",
                    context=str(raw.get("name") or raw.get("id"))
                    if isinstance(raw, dict)
                    else None,
                    exc=e,
                )
        return JiraServerList(servers=servers, listed=len(raw_servers))

    def iter_child_pages(self, page_id: str) -> Iterator[ConfluencePage]:
        """Direct child pages, with the same expand as every other listing, so
        a recursive crawl needs one call per parent instead of one per child.
        Without start/limit the client pages through all children itself."""
        children = self.api.get_page_child_by_type(
            page_id, type=PAGE_CONTENT_TYPE, expand=PAGE_EXPAND
        )
        for raw in children or []:
            yield from self._parse_pages([raw])

    def get_user(self, ref: UserRef) -> ConfluenceUser:
        if ref.account_id:
            raw = self.api.get_user_details_by_accountid(ref.account_id)
        elif ref.userkey:
            raw = self.api.get_user_details_by_userkey(ref.userkey)
        else:
            raw = self.api.get_user_details_by_username(ref.username)
        return ConfluenceUser.model_validate(raw)

    def _parse_pages(self, results: List[Any]) -> List[ConfluencePage]:
        pages = []
        for raw in results:
            try:
                pages.append(ConfluencePage.model_validate(raw))
            except ValidationError as e:
                self._report_malformed_page(raw, e)
        return pages

    def _report_malformed_page(self, raw: Any, exc: Optional[Exception] = None) -> None:
        self.report.failure(
            title="Skipped malformed page",
            message="The Confluence API returned a page this source "
            "could not read, so it and any pages under it were not "
            "ingested. Stale removal is skipped for this run.",
            context=str(raw.get("id")) if isinstance(raw, dict) else None,
            exc=exc,
        )


def _has_next(response: Any) -> bool:
    return isinstance(response, dict) and bool(
        (response.get("_links") or {}).get("next")
    )


_SPACES_PATH = "api/v2/spaces"
_PAGES_PATH = "api/v2/pages"
_FOLDERS_PATH = "api/v2/folders"
_USERS_PATH = "api/v2/users-bulk"
_ID_BATCH_SIZE = 100
_NON_PAGE_PATHS = {
    FOLDER_CONTENT_TYPE: _FOLDERS_PATH,
    "whiteboard": "api/v2/whiteboards",
    "database": "api/v2/databases",
    "embed": "api/v2/embeds",
}
_CHILDREN_PATHS = {PAGE_CONTENT_TYPE: _PAGES_PATH, **_NON_PAGE_PATHS}


def _cloud_id(value: Any) -> Optional[str]:
    if isinstance(value, str) and value:
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return None


@dataclass(frozen=True)
class _CloudNode:
    title: str
    parent_id: Optional[str]
    parent_type: Optional[str]


@dataclass(frozen=True)
class _CloudBatch:
    results: List[dict]
    next_cursor: Optional[str]


class ConfluenceCloudClient(ConfluenceClient):
    """Translate Cloud REST v2 responses into the common ingestion models."""

    def __init__(self, api: Confluence, report: ConfluenceSourceReport):
        super().__init__(api, report)
        self._space_by_id: Dict[str, ConfluenceSpaceRef] = {}
        self._space_id_by_key: Dict[str, str] = {}
        self._nodes: Dict[str, _CloudNode] = {}
        self._unreadable_ancestors: Set[str] = set()
        self._page_space_ids: Dict[str, str] = {}
        self._archived_children_by_space: Dict[str, Dict[str, List[str]]] = {}

    def _get_object(self, path: str, params: Optional[dict] = None) -> dict:
        raw = self.api.get(path, params=params)
        if not isinstance(raw, dict):
            raise ValueError(f"Expected a Confluence object from {path}")
        return raw

    def _get_batch(self, path: str, params: dict, cursor: Optional[str]) -> _CloudBatch:
        raw = self._get_object(path, {**params, "cursor": cursor} if cursor else params)
        results = raw.get("results")
        if not isinstance(results, list):
            raise ValueError(f"Expected Confluence results from {path}")
        next_link = (raw.get("_links") or {}).get("next")
        next_cursor = None
        if next_link:
            next_cursor = parse_qs(urlsplit(next_link).query).get("cursor", [None])[0]
            if not next_cursor:
                raise ValueError(f"Invalid Confluence pagination cursor from {path}")
        return _CloudBatch(results, next_cursor)

    def _iter_results(self, path: str, params: dict) -> Iterator[dict]:
        cursor: Optional[str] = None
        seen: Set[str] = set()
        while True:
            batch = self._get_batch(path, params, cursor)
            yield from batch.results
            cursor = batch.next_cursor
            if cursor is None:
                return
            if cursor in seen:
                raise ValueError(f"Repeated Confluence pagination cursor from {path}")
            seen.add(cursor)

    def _cache_space(self, raw: dict) -> str:
        space_id = str(raw["id"])
        key = str(raw["key"])
        if not raw["id"] or not raw["key"]:
            raise ValueError("Confluence space did not have an ID and key")
        self._space_by_id[space_id] = ConfluenceSpaceRef(key=key, name=raw.get("name"))
        self._space_id_by_key[key] = space_id
        return key

    def list_spaces(self, limit: int, cursor: Optional[str] = None) -> SpaceBatch:
        batch = self._get_batch(_SPACES_PATH, {"limit": limit}, cursor)
        return SpaceBatch(
            keys=[self._cache_space(raw) for raw in batch.results],
            fetched=len(batch.results),
            has_next=batch.next_cursor is not None,
            next_cursor=batch.next_cursor,
        )

    def get_space(self, space_key: str) -> None:
        if space_key not in self._space_id_by_key:
            batch = self._get_batch(_SPACES_PATH, {"keys": space_key, "limit": 1}, None)
            for raw in batch.results:
                self._cache_space(raw)
            if space_key not in self._space_id_by_key:
                raise ApiNotFoundError(f"Space not found: {space_key}")

    def list_space_pages(
        self,
        space_key: str,
        limit: int,
        cursor: Optional[str] = None,
        expand: str = PAGE_EXPAND,
    ) -> PageBatch:
        self.get_space(space_key)
        space_id = self._space_id_by_key[space_key]
        params: dict = {"limit": limit}
        if expand != PAGE_PROBE_EXPAND:
            params["body-format"] = "storage"
        batch = self._get_batch(f"{_SPACES_PATH}/{space_id}/pages", params, cursor)
        return PageBatch(
            pages=self._read_pages(batch.results, expand),
            fetched=len(batch.results),
            has_next=batch.next_cursor is not None,
            next_cursor=batch.next_cursor,
        )

    def get_page(
        self, page_id: str, expand: str = PAGE_EXPAND
    ) -> Optional[ConfluencePage]:
        params = {} if expand == PAGE_PROBE_EXPAND else {"body-format": "storage"}
        raw = self._get_object(f"{_PAGES_PATH}/{page_id}", params)
        pages = self._read_pages([raw], expand)
        return pages[0] if pages else None

    def get_page_view(self, page_id: str) -> str:
        raw = self._get_object(f"{_PAGES_PATH}/{page_id}", {"body-format": "view"})
        return ((raw.get("body") or {}).get("view") or {}).get("value") or ""

    def _pages_by_id(self, ids: List[str], include_storage: bool) -> Iterator[dict]:
        for offset in range(0, len(ids), _ID_BATCH_SIZE):
            chunk = ids[offset : offset + _ID_BATCH_SIZE]
            params: dict = {"id": ",".join(chunk), "limit": len(chunk)}
            if include_storage:
                params["body-format"] = "storage"
            yield from self._iter_results(_PAGES_PATH, params)

    def iter_child_pages(self, page_id: str) -> Iterator[ConfluencePage]:
        parents = deque([(page_id, PAGE_CONTENT_TYPE)])
        seen = {page_id}
        page_ids: List[str] = []
        while parents:
            parent_id, parent_type = parents.popleft()
            path = _CHILDREN_PATHS[parent_type]
            for child in self._iter_results(f"{path}/{parent_id}/direct-children", {}):
                child_id = str(child["id"])
                if child_id in seen:
                    continue
                seen.add(child_id)
                child_type = child.get("type")
                if isinstance(child_type, str) and child_type in _NON_PAGE_PATHS:
                    self._nodes[child_id] = _CloudNode(
                        child.get("title") or "", parent_id, parent_type
                    )
                    parents.append((child_id, child_type))
                elif child_type == PAGE_CONTENT_TYPE:
                    page_ids.append(child_id)
                    if len(page_ids) == _ID_BATCH_SIZE:
                        yield from self._read_child_pages(page_ids)
                        page_ids.clear()
                else:
                    self.report.warning(
                        title="Unknown Confluence child type",
                        message="The connector does not support traversing this child type.",
                        context=f"{child_type} ({child_id})",
                    )
            for child_id in self._archived_child_ids(page_id, parent_id):
                if child_id not in seen:
                    seen.add(child_id)
                    page_ids.append(child_id)
                    if len(page_ids) == _ID_BATCH_SIZE:
                        yield from self._read_child_pages(page_ids)
                        page_ids.clear()
        if page_ids:
            yield from self._read_child_pages(page_ids)

    def _archived_child_ids(self, page_id: str, parent_id: str) -> List[str]:
        space_id = self._page_space_ids.get(page_id)
        if space_id is None:
            return []
        if space_id not in self._archived_children_by_space:
            # Direct-children can omit archived pages even when their parent is readable.
            by_parent: Dict[str, List[str]] = {}
            for raw in self._iter_results(
                f"{_SPACES_PATH}/{space_id}/pages",
                {"status": "archived", "limit": _ID_BATCH_SIZE},
            ):
                child_id = _cloud_id(raw.get("id")) if isinstance(raw, dict) else None
                if child_id is None:
                    self._report_malformed_page(raw)
                    continue
                archived_parent_id = _cloud_id(raw.get("parentId"))
                if archived_parent_id is not None:
                    by_parent.setdefault(archived_parent_id, []).append(child_id)
            self._archived_children_by_space[space_id] = by_parent
        return self._archived_children_by_space[space_id].get(parent_id, [])

    def _read_child_pages(self, page_ids: List[str]) -> Iterator[ConfluencePage]:
        results = {}
        for raw in self._pages_by_id(page_ids, True):
            child_id = _cloud_id(raw.get("id")) if isinstance(raw, dict) else None
            if child_id is None:
                self._report_malformed_page(raw)
                continue
            results[child_id] = raw
        for page_id in page_ids:
            if page_id not in results:
                self.report.failure(
                    title="Could not retrieve listed Confluence child page",
                    message="The page was listed but not returned by the bulk page API.",
                    context=page_id,
                )
        yield from self._read_pages(
            [results[page_id] for page_id in page_ids if page_id in results],
            PAGE_EXPAND,
        )

    def get_user(self, ref: UserRef) -> ConfluenceUser:
        if not ref.account_id:
            raise ApiNotFoundError("Confluence Cloud user reference has no account ID")
        response = self.api.post(_USERS_PATH, data={"accountIds": [ref.account_id]})
        if not isinstance(response, dict) or not response.get("results"):
            raise ApiNotFoundError("Confluence Cloud user not found")
        return ConfluenceUser.model_validate(response["results"][0])

    def _cache_node(self, raw: Any) -> None:
        node_id = _cloud_id(raw.get("id")) if isinstance(raw, dict) else None
        if node_id is not None:
            title = raw.get("title")
            parent_type = raw.get("parentType")
            self._nodes[node_id] = _CloudNode(
                title if isinstance(title, str) else "",
                _cloud_id(raw.get("parentId")),
                parent_type if isinstance(parent_type, str) else None,
            )

    def _ancestor_chain(
        self, page_id: str, missing: Dict[str, Optional[str]]
    ) -> List[ConfluenceAncestor]:
        chain: List[ConfluenceAncestor] = []
        seen = {page_id}
        node = self._nodes[page_id]
        while node.parent_id:
            parent_id = node.parent_id
            if parent_id in seen:
                raise ValueError(f"Cyclic Confluence ancestry for page {page_id}")
            seen.add(parent_id)
            parent = self._nodes.get(parent_id)
            if parent is None:
                if parent_id not in self._unreadable_ancestors:
                    missing[parent_id] = node.parent_type
                break
            chain.append(
                ConfluenceAncestor(
                    id=parent_id,
                    title=parent.title,
                    type=node.parent_type or PAGE_CONTENT_TYPE,
                )
            )
            node = parent
        return chain[::-1]

    def _resolve_ancestors(
        self, page_ids: List[str]
    ) -> Dict[str, List[ConfluenceAncestor]]:
        while True:
            missing: Dict[str, Optional[str]] = {}
            chains = {
                page_id: self._ancestor_chain(page_id, missing) for page_id in page_ids
            }
            if not missing:
                return chains
            page_parents = [
                node_id
                for node_id, kind in missing.items()
                if kind in (None, PAGE_CONTENT_TYPE)
            ]
            for raw in self._pages_by_id(page_parents, False):
                self._cache_node(raw)
            for node_id, kind in missing.items():
                path = _NON_PAGE_PATHS.get(kind or "")
                if path:
                    try:
                        self._cache_node(self._get_object(f"{path}/{node_id}"))
                    except (ApiNotFoundError, ApiPermissionError):
                        pass
                    except HTTPError as e:
                        if e.response is None or e.response.status_code not in (
                            403,
                            404,
                        ):
                            raise
                if node_id not in self._nodes:
                    self._unreadable_ancestors.add(node_id)
                    if kind == FOLDER_CONTENT_TYPE:
                        self.report.failure(
                            title="Could not read Confluence ancestor folder",
                            message="Pages below this folder are still ingested, "
                            "but the folder is not. Stale removal is skipped for this run.",
                            context=node_id,
                        )
                    else:
                        self.report.warning(
                            title="Could not read Confluence ancestor",
                            message="Pages below this ancestor are ingested with the ancestors that could be read.",
                            context=node_id,
                        )

    def _read_pages(self, results: List[dict], expand: str) -> List[ConfluencePage]:
        pages: List[Tuple[ConfluencePage, str]] = []
        for raw in results:
            space_id = _cloud_id(raw.get("spaceId")) if isinstance(raw, dict) else None
            if space_id is None or _cloud_id(raw.get("id")) is None:
                self._report_malformed_page(raw)
                continue
            version = raw.get("version")
            parsed = self._parse_pages(
                [
                    {
                        **raw,
                        "history": {"createdDate": raw.get("createdAt")},
                        "version": {"when": version.get("createdAt")}
                        if isinstance(version, dict)
                        else {},
                    }
                ]
            )
            if parsed:
                pages.append((parsed[0], space_id))
                if expand != PAGE_PROBE_EXPAND:
                    self._cache_node(raw)

        if expand == PAGE_PROBE_EXPAND:
            return [page for page, _ in pages]
        chains = self._resolve_ancestors([page.id for page, _ in pages])
        for page, space_id in pages:
            self._page_space_ids[page.id] = space_id
            if space_id not in self._space_by_id:
                self._cache_space(self._get_object(f"{_SPACES_PATH}/{space_id}"))
            page.space = self._space_by_id[space_id]
            page.ancestors = chains[page.id]
            if page.webui and page.webui.startswith("/wiki/"):
                page.webui = page.webui.removeprefix("/wiki")
        return [page for page, _ in pages]


def create_confluence_client(
    config: ConfluenceSourceConfig, report: ConfluenceSourceReport
) -> ConfluenceClient:
    api = create_atlassian_client(config)
    if config.cloud:
        return ConfluenceCloudClient(api, report)
    return ConfluenceClient(api, report)
