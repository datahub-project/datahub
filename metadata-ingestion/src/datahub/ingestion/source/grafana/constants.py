from datahub.utilities.str_enum import StrEnum

# General is Grafana's virtual root folder; no folder container exists for it.
# Grafana sends folderId 0 as an int; the models' coerce_numbers_to_str makes it "0".
GRAFANA_GENERAL_FOLDER_ID = "0"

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

DASHBOARD_FOLDER_NOT_INGESTED_TITLE = "Dashboard folder not ingested"
DASHBOARD_FOLDER_NOT_INGESTED_MESSAGE = (
    "The dashboard's folder was not ingested, so the dashboard was not placed in "
    "a folder. The folder may not be returned by /api/search?type=dash-folder, "
    "may be on a folder page that failed to load, or may have been skipped "
    f"because it could not be parsed; check for {FOLDER_FETCH_ERROR_TITLE} or "
    f"{FOLDER_PARSE_ERROR_TITLE} entries in this report."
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
REPEATED_PAGE_TITLE = "Paging Stopped"
REPEATED_PAGE_MESSAGE = (
    "Grafana returned a full page it had already returned, so paging stopped and "
    "later pages may be missing; the API may be ignoring the page parameter. "
    "This run removes no stale metadata, so nothing missing is soft-deleted."
)
FOLDER_PARENT_NOT_INGESTED_TITLE = "Folder parent not ingested"
FOLDER_PARENT_NOT_INGESTED_MESSAGE = (
    "The folder's parent folder was not ingested or forms a cycle, so the "
    "folder was emitted at the root level. Check for "
    f"{FOLDER_FETCH_ERROR_TITLE}, {FOLDER_PARSE_ERROR_TITLE}, or "
    f"{REPEATED_PAGE_TITLE} entries in this report."
)
PANEL_SKIPPED_TITLE = "Panel Skipped"
PANEL_SKIPPED_MESSAGE = (
    "Skipped a panel with missing or invalid fields; it was not ingested as a chart"
)
