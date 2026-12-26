import re
from typing import Dict, List, Literal

from pydantic import BaseModel, ConfigDict

from datahub.utilities.str_enum import StrEnum

PLATFORM = "hubspot"
HTTPS_SCHEME = "https://"
DEFAULT_BASE_URL = f"{HTTPS_SCHEME}api.hubapi.com"
DEFAULT_UI_DOMAIN = "app.hubspot.com"
URL_PATH_SEPARATOR = "/"
ERROR_AUTH_CONFIG = "Set exactly one of `access_token` or `oauth`."
ERROR_BASE_URL_SCHEME = "`base_url` must be an https URL."
OAUTH_ACCESS_TOKEN_SECRET_NAME = "HUBSPOT_OAUTH_ACCESS_TOKEN"

# HubSpot moved to date-based API versions: 2026-09 is the newest generally available
# version. Forms, workflows and reporting only exist in the 2027-03 release, which is
# published as 2027-03-beta until it ships.
DEFAULT_API_VERSION = "2026-09"
DEFAULT_PREVIEW_API_VERSION = "2027-03-beta"

# Paths take the version as a format argument so a pinned version applies everywhere.
ACCOUNT_DETAILS_PATH = "/account-info/{version}/details"
OAUTH_TOKEN_PATH = "/oauth/{version}/token"
CUSTOM_SCHEMAS_PATH = "/crm-object-schemas/{version}/schemas"
OBJECT_ENABLEMENT_PATH = "/crm/object-library/{version}/enablement"
PROPERTIES_PATH = "/crm/properties/{version}/{object_type}"
PIPELINES_PATH = "/crm/pipelines/{version}/{object_type}"
ASSOCIATION_LABELS_PATH = "/crm/associations/{version}/{from_type}/{to_type}/labels"
RECORD_LIMITS_PATH = "/crm/limits/{version}/records"
USERS_PATH = "/settings/users/{version}"
TEAMS_PATH = "/settings/teams/{version}"
LISTS_SEARCH_PATH = "/crm/lists/{version}/search"
LISTS_PATH = "/crm/lists/{version}"
HUBDB_TABLES_PATH = "/cms/hubdb/{version}/tables"
FORMS_PATH = "/marketing/forms/{version}"
WORKFLOWS_PATH = "/automation/v4/{version}/flows"
WORKFLOWS_BATCH_READ_PATH = "/automation/v4/{version}/flows/batch/read"
DASHBOARDS_PATH = "/analytics/reporting/{version}/dashboards"
REPORTS_PATH = "/analytics/reporting/{version}/reports"
DATA_SYNC_ACCOUNTS_PATH = "/developers/data-sync/{version}/accounts"
DATA_SYNC_CONNECTIONS_PATH = "/developers/data-sync/{version}/connections"
DATA_SYNC_FIELD_MAPPINGS_PATH = (
    "/developers/data-sync/{version}/connections/{connection_id}/field-mappings"
)

AUTHORIZATION_HEADER = "Authorization"
BEARER_PREFIX = "Bearer "

# HubSpot sends no Retry-After header on 429s; the body's policyName says which window
# was exceeded. The daily budget resets at midnight in the account's time zone, so
# retrying it inside one run only burns the next window.
RATE_LIMIT_POLICY_DAILY = "DAILY"
RATE_LIMIT_WINDOW_SECONDS = 10.0
# urllib3 retries only server errors; the client handles 429s itself.
SERVER_ERROR_STATUS_CODES = (500, 502, 503, 504)
RETRY_BACKOFF_FACTOR = 1
HTTP_GET = "GET"
HTTP_POST = "POST"
RETRIED_METHODS = (HTTP_GET, HTTP_POST)
HTTP_SCHEMES = ("https://", "http://")
STATUS_UNAUTHORIZED = 401
STATUS_FORBIDDEN = 403
STATUS_NOT_FOUND = 404
STATUS_BAD_REQUEST = 400
STATUS_RATE_LIMITED = 429
STATUS_CLIENT_ERROR = 400
# Stands in for a status code when a 200 response cannot be paged further.
STATUS_OK = 200
MAX_ERROR_MESSAGE_LENGTH = 500

QUERY_TRUE = "true"
QUERY_FALSE = "false"
PARAM_LIMIT = "limit"
PARAM_AFTER = "after"
PARAM_ARCHIVED = "archived"
PARAM_DATA_SENSITIVITY = "dataSensitivity"
PARAM_LIST_IDS = "listIds"
PARAM_INCLUDE_FILTERS = "includeFilters"
CUSTOM_SCHEMA_PARAMS: Dict[str, str] = {
    PARAM_ARCHIVED: QUERY_FALSE,
    "includePropertyDefinitions": QUERY_FALSE,
    "includeAssociationDefinitions": QUERY_FALSE,
    "includeAuditMetadata": QUERY_TRUE,
}
OAUTH_GRANT_TYPE_KEY = "grant_type"
OAUTH_GRANT_REFRESH_TOKEN = "refresh_token"
OAUTH_CLIENT_ID_KEY = "client_id"
OAUTH_CLIENT_SECRET_KEY = "client_secret"
OAUTH_REFRESH_TOKEN_KEY = "refresh_token"
WorkflowIdInputType = Literal["FLOW_ID"]
WORKFLOW_ID_INPUT_TYPE: WorkflowIdInputType = "FLOW_ID"
ERROR_API_STATUS = "HubSpot API returned {status_code} for {path}: {message}"
ERROR_MISSING_SCOPES = "{message} (missing scopes: {scopes})"
ERROR_OFFSET_STUCK = "pagination offset did not advance"
ERROR_BATCH_INCOMPLETE = "batch read did not return every requested id"
ERROR_NOT_AN_OBJECT = "response body is not a JSON object"
ERROR_NOT_JSON = "response body is not JSON"
ERROR_CURSOR_REPEATED = "pagination cursor repeated an earlier page"

DEFAULT_PAGE_SIZE = 100
LIST_SEARCH_PAGE_SIZE = 500
LIST_BATCH_SIZE = 100
WORKFLOW_BATCH_SIZE = 100
# Refresh an OAuth access token this long before HubSpot says it expires, or halfway
# through its life when that is shorter.
TOKEN_REFRESH_BUFFER_SECONDS = 300
TOKEN_REFRESH_LIFETIME_FRACTION = 0.5


class DataSensitivity(StrEnum):
    NON_SENSITIVE = "non_sensitive"
    SENSITIVE = "sensitive"
    HIGHLY_SENSITIVE = "highly_sensitive"


RECORD_ID_PROPERTY = "hs_object_id"
PIPELINE_PROPERTIES = ("pipeline", "hs_pipeline")
STAGE_PROPERTIES = ("dealstage", "hs_pipeline_stage")

TAG_PREFIX_PROPERTY_GROUP = "hubspot_property_group:"
TAG_SENSITIVE = "hubspot_sensitive"
TAG_HIGHLY_SENSITIVE = "hubspot_highly_sensitive"

# Enumeration options listed in a field description; beyond this the description
# only states how many more exist.
MAX_OPTIONS_IN_DESCRIPTION = 50

SEGMENTS_NAME_PREFIX = "segments"
FORMS_NAME_PREFIX = "forms"
HUBDB_NAME_PREFIX = "hubdb"
SEGMENT_VIEW_LANGUAGE = "HubSpot Filter"

WORKFLOW_TRIGGER_JOB_ID = "enrollment_trigger"

# Links into the HubSpot app; ui_domain comes from the account details so EU accounts
# link to their own host.
UI_OBJECT_URL = (
    "https://{ui_domain}/contacts/{portal_id}/objects/{object_type_id}/views/all/list"
)
UI_LIST_URL = "https://{ui_domain}/contacts/{portal_id}/objectLists/{list_id}"
UI_FORM_URL = "https://{ui_domain}/forms/{portal_id}/editor/{form_id}/edit/form"
UI_WORKFLOW_URL = (
    "https://{ui_domain}/workflows/{portal_id}/platform/flow/{workflow_id}/edit"
)
UI_HUBDB_TABLE_URL = "https://{ui_domain}/hubdb/{portal_id}/table/{table_id}"
UI_DASHBOARD_URL = (
    "https://{ui_domain}/reports-dashboard/{portal_id}/view/{dashboard_id}"
)


class HubSpotStandardObject(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    object_type_id: str


# HubSpot has no endpoint that lists HubSpot-defined object types, so the documented
# type ids are kept here. Objects not enabled in an account, or outside the credential's
# scopes, are skipped at run time.
STANDARD_OBJECTS: List[HubSpotStandardObject] = [
    HubSpotStandardObject(name="contacts", object_type_id="0-1"),
    HubSpotStandardObject(name="companies", object_type_id="0-2"),
    HubSpotStandardObject(name="deals", object_type_id="0-3"),
    HubSpotStandardObject(name="tickets", object_type_id="0-5"),
    HubSpotStandardObject(name="products", object_type_id="0-7"),
    HubSpotStandardObject(name="line_items", object_type_id="0-8"),
    HubSpotStandardObject(name="quotes", object_type_id="0-14"),
    HubSpotStandardObject(name="communications", object_type_id="0-18"),
    HubSpotStandardObject(name="feedback_submissions", object_type_id="0-19"),
    HubSpotStandardObject(name="tasks", object_type_id="0-27"),
    HubSpotStandardObject(name="notes", object_type_id="0-46"),
    HubSpotStandardObject(name="meetings", object_type_id="0-47"),
    HubSpotStandardObject(name="calls", object_type_id="0-48"),
    HubSpotStandardObject(name="emails", object_type_id="0-49"),
    HubSpotStandardObject(name="invoices", object_type_id="0-53"),
    HubSpotStandardObject(name="marketing_events", object_type_id="0-54"),
    HubSpotStandardObject(name="subscriptions", object_type_id="0-69"),
    HubSpotStandardObject(name="goal_targets", object_type_id="0-74"),
    HubSpotStandardObject(name="discounts", object_type_id="0-84"),
    HubSpotStandardObject(name="fees", object_type_id="0-85"),
    HubSpotStandardObject(name="taxes", object_type_id="0-86"),
    HubSpotStandardObject(name="commerce_payments", object_type_id="0-101"),
    HubSpotStandardObject(name="users", object_type_id="0-115"),
    HubSpotStandardObject(name="postal_mail", object_type_id="0-116"),
    HubSpotStandardObject(name="orders", object_type_id="0-123"),
    HubSpotStandardObject(name="leads", object_type_id="0-136"),
    HubSpotStandardObject(name="carts", object_type_id="0-142"),
    HubSpotStandardObject(name="services", object_type_id="0-162"),
    HubSpotStandardObject(name="courses", object_type_id="0-410"),
    HubSpotStandardObject(name="listings", object_type_id="0-420"),
    HubSpotStandardObject(name="appointments", object_type_id="0-421"),
    HubSpotStandardObject(name="contracts", object_type_id="0-721"),
    HubSpotStandardObject(name="projects", object_type_id="0-970"),
]

# Association labels are read per pair of object types, so only record objects that
# carry associations are paired; activities associate to these but add no new pairs
# worth a request each.
ASSOCIATION_OBJECT_TYPE_IDS = frozenset(
    {
        "0-1",
        "0-2",
        "0-3",
        "0-5",
        "0-7",
        "0-8",
        "0-14",
        "0-53",
        "0-69",
        "0-123",
        "0-136",
        "0-142",
        "0-162",
        "0-410",
        "0-420",
        "0-421",
        "0-721",
        "0-970",
    }
)


class HubSpotPropertyType(StrEnum):
    STRING = "string"
    NUMBER = "number"
    BOOL = "bool"
    ENUMERATION = "enumeration"
    DATE = "date"
    DATETIME = "datetime"
    JSON = "json"
    OBJECT_COORDINATES = "object_coordinates"
    PHONE_NUMBER = "phone_number"


# fieldType "checkbox" on an enumeration stores several values joined with ";".
MULTI_SELECT_FIELD_TYPE = "checkbox"


class HubDbColumnType(StrEnum):
    TEXT = "TEXT"
    RICHTEXT = "RICHTEXT"
    NUMBER = "NUMBER"
    CURRENCY = "CURRENCY"
    BOOLEAN = "BOOLEAN"
    DATE = "DATE"
    DATETIME = "DATETIME"
    SELECT = "SELECT"
    MULTISELECT = "MULTISELECT"
    FOREIGN_ID = "FOREIGN_ID"
    LOCATION = "LOCATION"
    IMAGE = "IMAGE"
    VIDEO = "VIDEO"
    FILE = "FILE"
    URL = "URL"


class FilterType(StrEnum):
    PROPERTY = "PROPERTY"
    FORM_SUBMISSION = "FORM_SUBMISSION"
    FORM_SUBMISSION_ON_PAGE = "FORM_SUBMISSION_ON_PAGE"
    IN_LIST = "IN_LIST"
    ASSOCIATION = "ASSOCIATION"


class FilterBranchType(StrEnum):
    ASSOCIATION = "ASSOCIATION"
    UNIFIED_EVENTS = "UNIFIED_EVENTS"


class WorkflowActionKind(StrEnum):
    SINGLE_CONNECTION = "SINGLE_CONNECTION"
    STATIC_BRANCH = "STATIC_BRANCH"
    LIST_BRANCH = "LIST_BRANCH"
    CRITERIA_BRANCH = "CRITERIA_BRANCH"
    AB_TEST_BRANCH = "AB_TEST_BRANCH"
    CUSTOM_CODE = "CUSTOM_CODE"
    WEBHOOK = "WEBHOOK"
    CREATE_TASK = "CREATE_TASK"
    ENROLL_IN_FLOW = "ENROLL_IN_FLOW"
    FOR_EACH_LOOP = "FOR_EACH_LOOP"


KNOWN_ACTION_KINDS = frozenset(WorkflowActionKind)


class WorkflowValueType(StrEnum):
    STATIC_VALUE = "STATIC_VALUE"
    OBJECT_PROPERTY = "OBJECT_PROPERTY"
    APPEND_OBJECT_PROPERTY = "APPEND_OBJECT_PROPERTY"


# Documented HubSpot action type ids. The "edit record" action writes the property
# named in its propertyName field, which is the only documented write shape.
ACTION_TYPE_SET_PROPERTY = "0-5"
ACTION_TYPE_NAMES: Dict[str, str] = {
    "0-1": "Delay",
    "0-3": "Create task",
    "0-5": "Edit record",
    "0-12": "Send webhook",
    "0-15": "Enroll in workflow",
    "0-37": "A/B test branch",
    "0-38": "For each loop",
    "0-39": "Criteria branch",
}
SET_PROPERTY_NAME_FIELDS = ("propertyName", "property_name")

# Custom code source and webhook URLs can embed credentials, so they are never emitted.
# Keys are compared lower-cased without underscores, since action fields come in both
# camelCase and snake_case.
# Matched as substrings of normalised keys at any depth, because custom and app
# actions carry credentials under keys HubSpot does not fix.
WORKFLOW_ACTION_SECRET_KEY_PARTS = (
    "sourcecode",
    "url",
    "auth",
    "secret",
    "token",
    "password",
    "apikey",
    "header",
    "credential",
)

FILTER_BRANCH_TYPE_KEY = "filterBranchType"
FILTER_TYPE_KEY = "filterType"
FILTER_CHILD_KEYS = ("filters", "filterBranches")
FORM_FILTER_TYPES = frozenset(
    {FilterType.FORM_SUBMISSION, FilterType.FORM_SUBMISSION_ON_PAGE}
)
LIST_FILTER_TYPES = frozenset({FilterType.IN_LIST, FilterType.ASSOCIATION})
PROPERTY_VALUE_TYPES = frozenset(
    {WorkflowValueType.OBJECT_PROPERTY, WorkflowValueType.APPEND_OBJECT_PROPERTY}
)
NEXT_ACTION_KEYS = ("nextActionId", "nextId")
ENROLLMENT_BRANCH_KEYS = (
    "listFilterBranch",
    "reEnrollmentTriggersFilterBranches",
    "eventFilterBranches",
    "listMembershipFilterBranches",
    "refinementCriteria",
)
EMITTED_ACTION_KEYS = ("type", "actionTypeId", "actionTypeVersion", "runtime", "method")
WORKFLOW_TRIGGER_NAME = "Enrollment trigger"
WORKFLOW_TRIGGER_KIND = "ENROLLMENT_TRIGGER"
WORKFLOW_ACTION_JOB_PREFIX = "action_"


NAME_DELIMITER = "."
EMPTY_STRING = ""
LIST_SEPARATOR = ", "
SNAKE_CASE_SEPARATOR = "_"
WORD_SEPARATOR = " "
TEAM_GROUP_PREFIX = "team"
TEAM_DESCRIPTION = "HubSpot team"
DEFAULT_ASSOCIATION_NAME = "{source}_to_{target}"
PIPELINE_SUMMARY = "{label} ({stage_count} stages)"
FILTER_TRANSFORM_OPERATION = "FILTER"
# A HubDB foreign id column without a target column points at the row id.
HUBDB_ROW_ID_COLUMN = "hs_id"
UNKNOWN_ACTION_KIND = "unknown"
MILLIS_PER_SECOND = 1000

SCOPE_CUSTOM_SCHEMAS = "crm.schemas.custom.read"
SCOPE_OBJECTS = "crm.objects.<object>.read"
SCOPE_USERS = "settings.users.read"
SCOPE_FORMS = "forms"
SCOPE_DATA_SYNC = "data_sync.read"
TEST_INVALID_CONFIG = "Invalid configuration: {error}"
TEST_CONNECTIVITY_FAILED = "Could not read contact properties: {error}"
TEST_CONNECTIVITY_MITIGATION = (
    "Check the access token or OAuth credentials and that the credential has the "
    "crm.schemas.contacts.read scope."
)
TEST_CAPABILITY_MITIGATION = "Grant the {scope} scope or turn the feature off."

STAGE_ACCOUNT = "Account"
STAGE_USERS_AND_TEAMS = "Users and teams"
STAGE_LOAD_OBJECTS = "CRM objects"
STAGE_FORMS = "Forms"
STAGE_EMIT_OBJECTS = "Emit CRM objects"
STAGE_SEGMENTS = "Segments"
STAGE_WORKFLOWS = "Workflows"
STAGE_HUBDB = "HubDB"
STAGE_REPORTS = "Dashboards and reports"
STAGE_DATA_SYNC = "Data sync"

CONTEXT_OBJECT = "object={object}"
CONTEXT_OBJECT_PROPERTY = "object={object}, property={property}, type={type}"
CONTEXT_ASSOCIATION = "from={source}, to={target}"
CONTEXT_OBJECT_SENSITIVITY = "object={object}, data_sensitivity={level}"
CONTEXT_DATA_SYNC_ACCOUNT = "account_id={account_id}, account={account}"
CONTEXT_DATA_SYNC_CONNECTION = "connection_id={connection_id}"


class ReportEntry(BaseModel):
    model_config = ConfigDict(frozen=True)

    title: str
    message: str


AUTH_FAILED = ReportEntry(
    title="Authentication Failed",
    message="HubSpot rejected the credential. Check the access token or OAuth app "
    "credentials.",
)
FORMS_NOT_READ = ReportEntry(
    title="Forms Not Read",
    message="Forms could not be read, so forms and their lineage are missing and "
    "stale-entity removal is skipped. If the credential lacks the forms scope, grant it "
    "or set include_forms: false.",
)
SEGMENTS_NOT_READ = ReportEntry(
    title="Segments Not Read",
    message="Segments could not be read, so they are missing and stale-entity removal "
    "is skipped. If the credential lacks the crm.lists.read scope, grant it or set "
    "include_lists: false.",
)
WORKFLOWS_NOT_READ = ReportEntry(
    title="Workflows Not Read",
    message="Workflows could not be read, so they are missing and stale-entity removal "
    "is skipped. If the credential lacks the automation scope, grant it or set "
    "include_workflows: false.",
)
HUBDB_NOT_READ = ReportEntry(
    title="HubDB Tables Not Read",
    message="HubDB tables could not be read, so they are missing and stale-entity "
    "removal is skipped. If the credential lacks the hubdb scope, grant it or set "
    "include_hubdb: false.",
)
REPORTS_NOT_READ = ReportEntry(
    title="Reports Not Read",
    message="Dashboards and reports could not be read, so they are missing and "
    "stale-entity removal is skipped. The reporting API is in beta: the account must opt "
    "in to it and grant reporting.full.read.",
)
DATA_SYNC_NOT_READ = ReportEntry(
    title="Data Sync Not Read",
    message="Data sync connections could not be read, so lineage between HubSpot objects "
    "and the apps they sync with is missing, and the stored lineage of CRM objects is kept. "
    "The data sync API is in beta: the account must opt in to it and grant data_sync.read, "
    "or set include_data_sync: false.",
)
DATA_SYNC_CONNECTION_NOT_READ = ReportEntry(
    title="Data Sync Connection Not Read",
    message="The field mappings of a data sync connection could not be read, so that "
    "connection has no lineage and the stored lineage of CRM objects is kept.",
)
DATA_SYNC_DIRECTION_UNKNOWN = ReportEntry(
    title="Data Sync Direction Unknown",
    message="A data sync connection has a sync direction this source plugin does not "
    "know, so it gets no lineage.",
)
DATA_SYNC_ACCOUNT_NOT_MAPPED = ReportEntry(
    title="Data Sync Account Not Mapped",
    message="A data sync account is not in data_sync_accounts, so its connections get no "
    "lineage. Add the account id or account identifier with the DataHub platform it "
    "connects to.",
)
USERS_NOT_READ = ReportEntry(
    title="Users Not Read",
    message="HubSpot users could not be listed, so users, teams and owners are missing. "
    "Grant the settings.users.read scope, or set include_users_and_teams and "
    "include_ownership to false.",
)
OWNERS_NOT_RESOLVED = ReportEntry(
    title="Owners Not Resolved",
    message="HubSpot users could not be listed, so no owners are set. Grant the "
    "settings.users.read scope, or set include_ownership: false.",
)
TEAMS_NOT_READ = ReportEntry(
    title="Teams Not Read",
    message="HubSpot teams could not be listed, so groups and memberships are missing. "
    "Grant the settings.users.teams.read scope.",
)
OBJECT_ACTIVATION_UNKNOWN = ReportEntry(
    title="Object Activation Unknown",
    message="Could not read which optional objects are activated; every known object "
    "type is tried and missing ones are skipped.",
)
CUSTOM_OBJECTS_NOT_READ = ReportEntry(
    title="Custom Objects Not Read",
    message="Custom object schemas could not be listed, so custom objects are missing "
    "and stale-entity removal is skipped. Grant crm.schemas.custom.read, or set "
    "include_custom_objects: false.",
)
OBJECT_NOT_ACCESSIBLE = ReportEntry(
    title="Object Not Accessible",
    message="A HubSpot-defined object type is not activated in this account, so it is "
    "skipped.",
)
PIPELINES_NOT_READ = ReportEntry(
    title="Pipelines Not Read",
    message="Pipelines could not be read for an object; its pipeline and stage "
    "properties have no stage list.",
)
RECORD_COUNTS_NOT_READ = ReportEntry(
    title="Record Counts Not Read",
    message="Record counts could not be read, so object profiles are missing. Grant "
    "crm.objects.<object>.read for the counted objects.",
)
ASSOCIATION_LABELS_NOT_READ = ReportEntry(
    title="Association Labels Not Readable",
    message="Association labels between two object types could not be read; their "
    "foreign keys are missing.",
)
ACCOUNT_NOT_READ = ReportEntry(
    title="Account Details Not Read",
    message="Account details could not be read, so entities have no links into the "
    "HubSpot app.",
)
OBJECT_NOT_READ = ReportEntry(
    title="Object Not Read",
    message="The properties of an object type could not be read, so the object is "
    "missing and stale-entity removal is skipped. If the credential lacks the object's "
    "schema scope, grant it or leave the object out with object_pattern.",
)
SENSITIVE_PROPERTIES_NOT_READ = ReportEntry(
    title="Sensitive Properties Not Read",
    message="HubSpot rejected a data sensitivity level, so properties at that level are "
    "missing. Sensitive data needs an Enterprise account; set "
    "include_sensitive_properties: false on other tiers.",
)
UNKNOWN_PROPERTY_TYPE = ReportEntry(
    title="Unknown Property Type",
    message="A property has a type this source does not map; it is ingested with a "
    "null type.",
)

# A HubSpot-defined object outside the account's subscription answers these on every
# run; it is a steady state, not a partial read. A 403 means a missing scope and is not.
UNAVAILABLE_STATUS_CODES = (STATUS_BAD_REQUEST, STATUS_NOT_FOUND)
# Object type pairs HubSpot does not allow to associate.
ASSOCIATION_NOT_ALLOWED_STATUS_CODES = (STATUS_BAD_REQUEST, STATUS_NOT_FOUND)
# Sensitive data is an Enterprise feature; other tiers reject the sensitivity level.
SENSITIVITY_REJECTED_STATUS_CODES = (
    STATUS_BAD_REQUEST,
    STATUS_FORBIDDEN,
    STATUS_NOT_FOUND,
)


class FormFieldType(StrEnum):
    NUMBER = "number"
    SINGLE_CHECKBOX = "single_checkbox"
    MULTIPLE_CHECKBOXES = "multiple_checkboxes"
    DROPDOWN = "dropdown"
    RADIO = "radio"
    DATEPICKER = "datepicker"


class JsonKey(StrEnum):
    ACTION_ID = "actionId"
    ACTION_TYPE_ID = "actionTypeId"
    APPEND_PROPERTY_NAME = "appendPropertyName"
    FIELDS = "fields"
    FLOW_ID = "flowId"
    FORM_ID = "formId"
    ID = "id"
    LIST_ID = "listId"
    OBJECT_REQUEST_OPTIONS = "objectRequestOptions"
    OBJECT_TYPE_ID = "objectTypeId"
    PROPERTY = "property"
    PROPERTY_NAME = "propertyName"
    PROPERTY_NAMES = "propertyNames"
    STATIC_VALUE = "staticValue"
    TYPE = "type"
    VALUE = "value"


ENROLLMENT_TYPE_PROPERTY = "enrollmentType"
DEFAULT_ACTION_NAME = "Action"

ARRAY_ITEM_TYPE = "string"
UNKNOWN_HUBDB_TYPE = "UNKNOWN"
UNKNOWN_FORM_FIELD_TYPE = "unknown"
NATIVE_PROPERTY_TYPE = "{type}/{field_type}"
DESCRIPTION_SEPARATOR = "\n\n"
LINE_SEPARATOR = "\n"
OPTION_LINE = "- `{value}`: {label}"
MORE_OPTIONS_LINE = "- … and {count} more"
OPTIONS_HEADER = "Allowed values:\n"
PIPELINE_LINE = "- `{id}`: {label}"
PIPELINES_HEADER = "Pipelines:\n"
STAGE_LINE = "  - `{id}`: {label}"
STAGE_PIPELINE_HEADER = "- {label}:\n"
STAGES_HEADER = "Stages by pipeline:\n"
CALCULATED_FORMULA = "Calculated: `{formula}`"
CALCULATED_BY_HUBSPOT = "Calculated by HubSpot."
TRANSFORM_CALCULATION = "CALCULATION"
TRANSFORM_DATA_SYNC = "DATA_SYNC"
DATA_SYNC_MAPPING_ENABLED = "ENABLED"
ACCOUNT_KEY_SCHEME_SEPARATOR = "://"
URL_SEGMENT_SAFE_CHARACTERS = ""
# Calculation formulas reference other properties of the same record by name. String
# literals are removed first so quoted text is never read as a property, and names
# followed by a parenthesis are functions such as is_present.
FORMULA_STRING_LITERAL_PATTERN = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"")
FORMULA_IDENTIFIER_PATTERN = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\b(?!\s*\()")

AUTH_REJECTED_STATUS_CODES = (STATUS_BAD_REQUEST, STATUS_UNAUTHORIZED, STATUS_FORBIDDEN)


class ReportSeverity(StrEnum):
    FAILURE = "failure"
    WARNING = "warning"


class DataSyncDirection(StrEnum):
    INBOUND = "INBOUND"
    OUTBOUND = "OUTBOUND"
    TWO_WAY = "TWO_WAY"

    def into_hubspot(self) -> bool:
        return self in (DataSyncDirection.INBOUND, DataSyncDirection.TWO_WAY)

    def out_of_hubspot(self) -> bool:
        return self in (DataSyncDirection.OUTBOUND, DataSyncDirection.TWO_WAY)


class HubSpotFolder(StrEnum):
    CRM_OBJECTS = "CRM Objects"
    SEGMENTS = "Segments"
    FORMS = "Forms"
    WORKFLOWS = "Workflows"
    HUBDB = "HubDB"
    REPORTS = "Reports"


DEFAULT_ACCOUNT_NAME = "HubSpot account"
