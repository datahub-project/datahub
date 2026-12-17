from typing import Any, Iterator, List, Optional

from atlassian import Confluence
from atlassian.errors import ApiError
from pydantic import ValidationError
from requests import HTTPError

from datahub.ingestion.source.confluence.config import (
    ConfluenceSourceConfig,
)
from datahub.ingestion.source.confluence.constants import (
    JIRA_SERVERS_PATH,
    PAGE_CONTENT_TYPE,
    PAGE_EXPAND,
    PAGE_PROBE_EXPAND,
    VIEW_EXPAND,
)
from datahub.ingestion.source.confluence.models import (
    ConfluencePage,
    ConfluenceUser,
    JiraServer,
    JiraServerList,
    PageBatch,
    SpaceBatch,
)
from datahub.ingestion.source.confluence.page_state import ConfluencePageState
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
            url=config.url,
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

    def __init__(
        self,
        api: Confluence,
        report: ConfluenceSourceReport,
        page_state: Optional[ConfluencePageState] = None,
    ):
        self.api = api
        self.report = report
        self.page_state = page_state

    def list_spaces(self, start: int, limit: int) -> SpaceBatch:
        response = self.api.get_all_spaces(start=start, limit=limit) or {}
        results = response.get("results") or []
        return SpaceBatch(
            keys=[
                str(space["key"])
                for space in results
                if isinstance(space, dict) and space.get("key")
            ],
            fetched=len(results),
            has_next=bool(results) and _has_next(response),
        )

    def get_space(self, space_key: str) -> None:
        """Raises when the space does not exist or cannot be viewed."""
        self.api.get_space(space_key)

    def list_space_pages(
        self, space_key: str, start: int, limit: int, expand: str = PAGE_EXPAND
    ) -> PageBatch:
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
            pages=self._parse_pages(results), fetched=len(results), has_next=has_next
        )

    def has_more_space_pages(self, space_key: str, start: int) -> bool:
        return (
            self.list_space_pages(
                space_key, start=start, limit=1, expand=PAGE_PROBE_EXPAND
            ).fetched
            > 0
        )

    def get_page(
        self, page_id: str, expand: str = PAGE_EXPAND
    ) -> Optional[ConfluencePage]:
        raw = self.api.get_page_by_id(page_id, expand=expand)
        pages = self._parse_pages([raw]) if raw else []
        return pages[0] if pages else None

    def page_exists(self, page_id: str) -> bool:
        """False only when Confluence answers 404: the page was deleted or the
        API user can no longer view it, which a listing would miss as well.
        Other errors are raised."""
        try:
            raw = self.api.get_page_by_id(page_id, expand=PAGE_PROBE_EXPAND)
        except (ApiError, HTTPError) as e:
            # The client wraps a 404 in an ApiError whose reason is the HTTPError.
            http_error = e.reason if isinstance(e, ApiError) else e
            if (
                isinstance(http_error, HTTPError)
                and http_error.response is not None
                and http_error.response.status_code == 404
            ):
                return False
            raise
        return bool(raw)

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

    def _report_malformed_page(self, raw: Any, exc: ValidationError) -> None:
        """The page (and in a recursive crawl, everything under it) was not
        read, so stale removal must not soft-delete what was ingested for it
        before: it is kept when the last run recorded the page, and otherwise
        the run fails."""
        page_id = str(raw["id"]) if isinstance(raw, dict) and raw.get("id") else None
        if (
            page_id is not None
            and self.page_state is not None
            and self.page_state.keep_subtree(page_id, include_root=True)
        ):
            self.report.warning(
                title="Skipped malformed page",
                message="The Confluence API returned a page this source could "
                "not read, so it and any pages under it were not ingested. What "
                "was ingested for them before is kept rather than soft-deleted.",
                context=page_id,
                exc=exc,
            )
            return
        self.report.failure(
            title="Skipped malformed page",
            message="The Confluence API returned a page this source "
            "could not read, so it and any pages under it were not "
            "ingested. Stale removal is skipped for this run.",
            context=page_id,
            exc=exc,
        )


def _has_next(response: Any) -> bool:
    return isinstance(response, dict) and bool(
        (response.get("_links") or {}).get("next")
    )
