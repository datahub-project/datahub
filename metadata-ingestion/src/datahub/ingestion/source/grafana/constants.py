from typing import Literal

from datahub.utilities.str_enum import StrEnum

# General is Grafana's virtual root folder; no folder container exists for it.
# Grafana sends folderId 0 as an int; the models' coerce_numbers_to_str makes it "0".
GRAFANA_GENERAL_FOLDER_ID = "0"
# Some Grafana 12.x builds send folderUid "general" for top-level folders instead of "".
GRAFANA_GENERAL_FOLDER_UID = "general"

# Grafana /api/search accepts limit up to 5000. Fetching folders in one large page
# avoids title-sorted page-boundary drift when nested subfolders share titles.
GRAFANA_FOLDER_SEARCH_PAGE_SIZE = 5000
STALE_CONTAINER_BATCH_SIZE = 100
STALE_CONTAINER_DELETE_PATH_TEMPLATE = "/openapi/v3/entity/{entity_type}/{urn}/{aspect}"
GMS_SERVER_FROM_ENV_SENTINEL = "__from_env__"

# Grafana-specific ingestion stages
GRAFANA_BASIC_EXTRACTION = "Grafana Basic Dashboard Extraction"
GRAFANA_FOLDER_EXTRACTION = "Grafana Folder Extraction"
GRAFANA_DASHBOARD_EXTRACTION = "Grafana Dashboard Extraction"
GRAFANA_PANEL_EXTRACTION = "Grafana Panel Extraction"

HTTP_PERMISSION_STATUS_CODES = frozenset({401, 403})
HTTP_NOT_FOUND = 404
HTTP_RETRY_STATUS_CODES = (429, 500, 502, 503, 504)
HTTP_RETRY_MAX_TIMES = 3
HTTP_RETRY_BACKOFF_FACTOR = 1


class FolderPlacement(StrEnum):
    """Where a dashboard with a folderId ends up in one ingestion run."""

    PLACED = "placed"  # folder container emitted this run
    GENERAL = "general"  # Grafana's root folder; no container exists
    FILTERED = "filtered"  # folder excluded by folder_pattern
    NOT_INGESTED = "not_ingested"  # folder not returned by /api/search


RecordedFolderPlacement = Literal[FolderPlacement.PLACED, FolderPlacement.FILTERED]


_LATER_PAGES_NOT_PLACED = (
    "dashboards in folders on this or later pages will not be placed in a folder"
)
FOLDER_FETCH_ERROR_TITLE = "Folder Fetch Error"
FOLDER_FETCH_ERROR_MESSAGE = (
    f"Failed to fetch folders on page; {_LATER_PAGES_NOT_PLACED}"
)
FOLDER_UNEXPECTED_RESPONSE_MESSAGE = (
    f"Grafana /api/search returned a page that is not a list; {_LATER_PAGES_NOT_PLACED}"
)
FOLDER_PARSE_ERROR_TITLE = "Folder Parse Error"
FOLDER_PARSE_ERROR_MESSAGE = (
    "Skipped a folder Grafana returned in an unexpected shape; its dashboards "
    "are not placed in a folder and its subfolders are emitted at the root "
    "level on this run"
)
FOLDERS_UNPARSEABLE_TITLE = "Folders could not be parsed"
FOLDERS_UNPARSEABLE_MESSAGE = (
    f"Some folders could not be read and were skipped (see {FOLDER_PARSE_ERROR_TITLE}). "
    "So that their folder containers are not soft-deleted, this run removes no stale "
    "metadata of any kind, and later runs do the same until Grafana returns those "
    "folders with an id. Fix the folders in Grafana; setting "
    "stateful_ingestion.remove_stale_metadata to false stops these failures but "
    "also stops all stale-metadata removal."
)

REPEATED_PAGE_TITLE = "Paging Stopped"
REPEATED_PAGE_MESSAGE = (
    "Grafana returned a full page it had already returned, so paging stopped and "
    "later pages may be missing; the API may be ignoring the page parameter. "
    "This run removes no stale metadata, so nothing missing is soft-deleted."
)
FOLDER_DUPLICATE_IN_PAGE_TITLE = "Duplicate folder in page"
FOLDER_DUPLICATE_IN_PAGE_MESSAGE = (
    "Grafana returned the same folder id more than once on a single page of "
    "/api/search?type=dash-folder; only the first entry was kept."
)
FOLDER_DUPLICATE_ACROSS_PAGES_TITLE = "Duplicate folder across pages"
FOLDER_DUPLICATE_ACROSS_PAGES_WARNING_MESSAGE = (
    "Grafana returned the same folder id on multiple pages of "
    "/api/search?type=dash-folder. Because /api/search sorts by title without a "
    "tie-breaker, folders sharing a title across a page boundary can repeat while "
    "another folder is skipped."
)
FOLDER_DUPLICATE_ACROSS_PAGES_MESSAGE = (
    f"{FOLDER_DUPLICATE_ACROSS_PAGES_WARNING_MESSAGE} "
    "This run removes no stale metadata, so nothing missing is soft-deleted."
)
_FOLDER_LISTING_ERROR_TITLES_TEXT = (
    f"{FOLDER_FETCH_ERROR_TITLE}, {FOLDER_PARSE_ERROR_TITLE}, "
    f"{REPEATED_PAGE_TITLE}, or {FOLDER_DUPLICATE_ACROSS_PAGES_TITLE}"
)

DASHBOARD_FOLDER_NOT_INGESTED_TITLE = "Dashboard folder not ingested"
DASHBOARD_FOLDER_NOT_INGESTED_MESSAGE = (
    "The dashboard's folder was not ingested, so the dashboard was not placed in "
    "a folder. The folder may not be returned by /api/search?type=dash-folder, "
    "may be on a folder page that failed to load, or may have been skipped "
    f"because it could not be parsed; check for {_FOLDER_LISTING_ERROR_TITLES_TEXT} "
    "entries in this report."
)
DASHBOARD_WITHOUT_FOLDER_ID_TITLE = "Dashboard has no folderId"
DASHBOARD_WITHOUT_FOLDER_ID_MESSAGE = (
    "Grafana returned no meta.folderId for the dashboard, so it was not placed in "
    "a folder. If this affects every dashboard, the Grafana API may have stopped "
    "sending folderId."
)

DASHBOARD_FETCH_ERROR_TITLE = "Dashboard Fetch Error"
DASHBOARD_FETCH_ERROR_MESSAGE = "Failed to fetch dashboard; it was not ingested"
DASHBOARD_PARSE_ERROR_TITLE = "Dashboard Parse Error"
DASHBOARD_PARSE_ERROR_MESSAGE = (
    "Skipped a dashboard Grafana returned in an unexpected shape; it and its "
    "charts were not ingested"
)
SEARCH_HIT_SKIPPED_TITLE = "Dashboard Search Result Skipped"
SEARCH_HIT_SKIPPED_MESSAGE = (
    "Skipped a dashboard search result without a uid, or, in basic mode, without "
    "a title or url"
)
DASHBOARD_SEARCH_ERROR_TITLE = "Dashboard Search Error"
DASHBOARD_SEARCH_ERROR_MESSAGE = (
    "Failed to fetch dashboards on page; dashboards on this or later pages were "
    "not ingested"
)
DASHBOARD_SEARCH_UNEXPECTED_RESPONSE_MESSAGE = (
    "Grafana /api/search returned a page that is not a list; dashboards on this "
    "or later pages were not ingested"
)
DASHBOARDS_SKIPPED_TITLE = "Dashboards could not be read"
DASHBOARDS_SKIPPED_MESSAGE = (
    f"Some dashboards were skipped (see {DASHBOARD_FETCH_ERROR_TITLE}, "
    f"{DASHBOARD_PARSE_ERROR_TITLE} and {SEARCH_HIT_SKIPPED_TITLE}). So that "
    "they are not soft-deleted, this run removes no stale metadata of any kind. "
    "Setting stateful_ingestion.remove_stale_metadata to false stops these "
    "failures but also stops all stale-metadata removal."
)
FOLDER_PARENT_NOT_INGESTED_TITLE = "Folder parent not ingested"
FOLDER_PARENT_NOT_INGESTED_MESSAGE = (
    "The folder's parent folder was not in Grafana's folder listing, so the folder "
    "was emitted at the root level. Most commonly, the service account has access "
    "to the subfolder (for example via 'Shared with me') but not its parent; grant "
    "the service account at least View permission on the parent folder if you want "
    "the full folder hierarchy."
)
FOLDER_PARENT_NOT_INGESTED_WITH_ERRORS_MESSAGE = (
    f"{FOLDER_PARENT_NOT_INGESTED_MESSAGE} Folder listing errors also occurred on "
    f"this run; check {_FOLDER_LISTING_ERROR_TITLES_TEXT} entries in this report."
)
FOLDER_PARENT_UID_MISMATCH_TITLE = "Folder parent UID mismatch"
FOLDER_PARENT_UID_MISMATCH_MESSAGE = (
    "The folder's parent folderUid was not found in Grafana's folder listing even "
    "though its legacy folderId matches a listed folder. To avoid nesting under the "
    "wrong parent, the folder was emitted at the root level; check the folder's "
    "parent UID in Grafana."
)
FOLDER_PARENT_CYCLE_TITLE = "Folder parent cycle detected"
FOLDER_PARENT_CYCLE_MESSAGE = (
    "The folder's parent chain forms a cycle or references itself, so the cycle "
    "was broken and this folder was emitted at the root level."
)
FOLDER_PARENT_CONTEXT_TEMPLATE = (
    "{title} (id {id}, parent_title {parent_title}, parent_uid {parent_uid}, "
    "parent_id {parent_id})"
)
FOLDER_STALE_PARENT_CLEAR_ERROR_TITLE = "Failed to clear stale parent folder"
FOLDER_STALE_PARENT_CLEAR_ERROR_MESSAGE = (
    "Could not delete the prior container aspect from DataHub GMS for a folder "
    "emitted at the root level in this run. Its browsePathsV2 was still updated to "
    "root, but its previous parent container link may remain until cleared."
)
FOLDER_STALE_PARENT_CLEANUP_SKIPPED_TITLE = "Skipped stale parent folder cleanup"
FOLDER_STALE_PARENT_CLEANUP_SKIPPED_MESSAGE = (
    "Folder listing errors occurred on this run, so stale parent container cleanup "
    "for root folders was skipped to avoid removing valid parent links."
)
FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_TITLE = (
    "Stale parent folder cleanup not available"
)
FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_MESSAGE = (
    "Root folders were not checked for stale parent container links because this "
    "pipeline has no DataHub graph connection matching the configured sink. If a "
    "previously nested folder was moved to root, its prior container aspect may "
    "remain until cleared."
)
PANEL_SKIPPED_TITLE = "Panel Skipped"
PANEL_SKIPPED_MESSAGE = (
    "Skipped a panel with missing or invalid fields; it was not ingested as a chart"
)
