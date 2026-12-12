import json
import logging
import re
import urllib
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Dict, Generator, Iterable, List, Optional, Sequence, Set

import click
import requests
from pydantic import field_validator
from pydantic.fields import Field
from requests.adapters import HTTPAdapter, Retry

from datahub.configuration.common import AllowDenyPattern, TransparentSecretStr
from datahub.configuration.source_common import DatasetSourceConfigMixin
from datahub.configuration.validate_field_removal import pydantic_removed_field
from datahub.emitter.mce_builder import make_group_urn, make_user_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (  # SourceCapability,; capability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    SourceCapability,
    SourceReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.identity.corp_user_status import (
    corp_user_info_active_from_status,
    derive_corp_user_status_from_azure_ad,
    make_corp_user_status_aspect,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulIngestionSourceBase,
)
from datahub.metadata.schema_classes import (
    CorpGroupInfoClass,
    CorpUserInfoClass,
    CorpUserStatusClass,
    GroupMembershipClass,
    OriginClass,
    OriginTypeClass,
    StatusClass,
    _Aspect,
)
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)

# Graph user properties read when mapping users, requested with $select on
# /users and /groups/{id}/members. $select replaces Graph's default property
# set, so every property the mapping reads must be listed; accountEnabled and
# usageLocation are only returned when selected (see
# https://learn.microsoft.com/en-us/graph/api/resources/user). Nested groups
# among group members only need `id`.
_USER_SELECT_PROPERTIES = (
    "id",
    "userPrincipalName",
    "displayName",
    "givenName",
    "surname",
    "mail",
    "jobTitle",
    "accountEnabled",
    "usageLocation",
    "department",
    "companyName",
)
# Selected properties stored as custom properties rather than CorpUserInfo fields.
_USER_CUSTOM_PROPERTIES = ("companyName",)


class AzureADConfig(StatefulIngestionConfigBase, DatasetSourceConfigMixin):
    """Config to create a token and connect to Azure AD instance"""

    # Required
    client_id: str = Field(
        description="Application ID. Found in your app registration on Azure AD Portal"
    )
    tenant_id: str = Field(
        description="Directory ID. Found in your app registration on Azure AD Portal"
    )
    client_secret: TransparentSecretStr = Field(
        description="Client secret. Found in your app registration on Azure AD Portal"
    )
    authority: str = Field(
        description="The authority (https://docs.microsoft.com/en-us/azure/active-directory/develop/msal-client-application-configuration) is a URL that indicates a directory that MSAL can request tokens from."
    )
    token_url: str = Field(
        description="The token URL that acquires a token from Azure AD for authorizing requests.  This source will only work with v1.0 endpoint."
    )
    # Optional: URLs for redirect and hitting the Graph API
    redirect: str = Field(
        "https://login.microsoftonline.com/common/oauth2/nativeclient",
        description="Redirect URI.  Found in your app registration on Azure AD Portal.",
    )

    graph_url: str = Field(
        "https://graph.microsoft.com/v1.0",
        description="[Microsoft Graph API endpoint](https://docs.microsoft.com/en-us/graph/use-the-api)",
    )

    # Optional: Customize the mapping to DataHub Username from an attribute in the REST API response
    # Reference: https://docs.microsoft.com/en-us/graph/api/user-list?view=graph-rest-1.0&tabs=http#response-1
    azure_ad_response_to_username_attr: str = Field(
        default="userPrincipalName",
        description="Which Azure AD User Response attribute to use as input to DataHub username mapping.",
    )
    azure_ad_response_to_username_regex: str = Field(
        default="(.*)",
        description="A regex used to parse the DataHub username from the attribute specified in `azure_ad_response_to_username_attr`.",
    )

    # Optional: Customize the mapping to DataHub Groupname from an attribute in the REST API response
    # Reference: https://docs.microsoft.com/en-us/graph/api/group-list?view=graph-rest-1.0&tabs=http#response-1
    azure_ad_response_to_groupname_attr: str = Field(
        default="displayName",
        description="Which Azure AD Group Response attribute to use as input to DataHub group name mapping.",
    )
    azure_ad_response_to_groupname_regex: str = Field(
        default="(.*)",
        description="A regex used to parse the DataHub group name from the attribute specified in `azure_ad_response_to_groupname_attr`.",
    )

    # Optional: to ingest users, groups or both
    ingest_users: bool = Field(
        default=True, description="Whether users should be ingested into DataHub."
    )
    ingest_groups: bool = Field(
        default=True, description="Whether groups should be ingested into DataHub."
    )
    ingest_group_membership: bool = Field(
        default=True,
        description="Whether group membership should be ingested into DataHub. ingest_groups must be True if this is True.",
    )

    ingest_groups_users: bool = Field(
        default=True,
        description="This option is useful only when `ingest_users` is set to False and `ingest_group_membership` to True. As effect, only the users which belongs to the selected groups will be ingested.",
    )
    users_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="regex patterns for users to filter in ingestion.",
    )
    groups_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="regex patterns for groups to include in ingestion.",
    )

    _remove_filtered_tracking = pydantic_removed_field(
        "filtered_tracking", month="January", year=2025
    )

    # Optional: Whether to mask sensitive information from workunit ID's. On by default.
    mask_group_id: bool = Field(
        True,
        description="Whether workunit ID's for groups should be masked to avoid leaking sensitive information.",
    )
    mask_user_id: bool = Field(
        True,
        description="Whether workunit ID's for users should be masked to avoid leaking sensitive information.",
    )

    user_select_attributes: List[str] = Field(
        default=[],
        description="Additional Azure AD user properties to request from Microsoft Graph, for example "
        "`country` or `userType`. They are stored as custom properties on the DataHub user. "
        "`department` and `companyName` are always requested.",
    )

    @field_validator("user_select_attributes")
    @classmethod
    def _validate_user_select_attributes(cls, attributes: List[str]) -> List[str]:
        names = [attr.strip() for attr in attributes]
        # The names go into the $select query string unescaped.
        invalid = [n for n in names if not re.fullmatch(r"[A-Za-z0-9_]+", n)]
        if invalid:
            raise ValueError(
                f"user_select_attributes must be Microsoft Graph property names; got {invalid}"
            )
        mapped = [
            n
            for n in names
            if n in _USER_SELECT_PROPERTIES and n not in _USER_CUSTOM_PROPERTIES
        ]
        if mapped:
            logger.warning(
                f"Ignoring user_select_attributes {mapped}: they are already mapped "
                "to DataHub user fields."
            )
        return [n for n in dict.fromkeys(names) if n not in mapped]

    request_timeout_sec: float = Field(
        default=30.0,
        gt=0,
        le=600,
        description="Timeout in seconds for each HTTP request to Microsoft Graph and to "
        "the token endpoint. Prevents ingestion from hanging indefinitely on a stalled "
        "connection. Timed-out Graph requests are retried like other connection errors.",
    )

    # Configuration for stateful ingestion
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = Field(
        default=None, description="Azure AD Stateful Ingestion Config."
    )


@dataclass
class AzureADSourceReport(StaleEntityRemovalSourceReport):
    filtered: LossyList[str] = field(default_factory=LossyList)
    users_missing_account_enabled: int = 0

    def report_filtered(self, name: str) -> None:
        self.filtered.append(name)


@dataclass
class AzureADGroupAspects:
    urn: str
    info: CorpGroupInfoClass


@dataclass
class AzureADUserAspects:
    urn: str
    info: CorpUserInfoClass
    status: CorpUserStatusClass


# Source that extracts Azure AD users, groups and group memberships using Microsoft Graph REST API


@platform_name("Azure AD")
@config_class(AzureADConfig)
@support_status(SupportStatus.GA)
@capability(
    SourceCapability.DELETION_DETECTION, "Enabled by default via stateful ingestion"
)
@capability(
    SourceCapability.PLATFORM_INSTANCE,
    "Users and groups have no platform instance",
    supported=False,
)
class AzureADSource(StatefulIngestionSourceBase):
    """
    Source that extracts users, groups, and group membership from Azure AD via Microsoft Graph API.

    Implementation notes:
    - Uses Microsoft Graph REST API v1.0
    - Requires OAuth2 client credentials flow for authentication
    - Supports regex-based username/groupname mapping from Azure AD responses
    - Implements pagination for large user/group sets
    """

    config: AzureADConfig
    report: AzureADSourceReport
    token_data: dict
    token: str
    selected_azure_ad_groups: list
    azure_ad_groups_users: list
    stale_entity_removal_handler: StaleEntityRemovalHandler

    @classmethod
    def create(cls, config_dict, ctx):
        config = AzureADConfig.model_validate(config_dict)
        return cls(config, ctx)

    def __init__(self, config: AzureADConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.config = config
        self.report = AzureADSourceReport()
        session = requests.Session()
        retries = Retry(
            total=5, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504]
        )
        adapter = HTTPAdapter(max_retries=retries)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        self.session = session
        self.token_data = {
            "grant_type": "client_credentials",
            "client_id": self.config.client_id,
            "tenant_id": self.config.tenant_id,
            "client_secret": self.config.client_secret.get_secret_value(),
            "resource": "https://graph.microsoft.com",
            "scope": "https://graph.microsoft.com/.default",
        }
        self.token = self.get_token()
        self.selected_azure_ad_groups: list = []
        self.azure_ad_groups_users: list = []
        # A set, because a user in several groups is mapped once per membership.
        self.urns_missing_account_enabled: Set[str] = set()

    def get_token(self):
        token_response = requests.post(
            self.config.token_url,
            data=self.token_data,
            timeout=self.config.request_timeout_sec,
        )
        if token_response.status_code == 200:
            token = token_response.json().get("access_token")
            return token
        else:
            error_str = (
                f"Token response status code: {str(token_response.status_code)}. "
                f"Token response content: {str(token_response.content)}"
            )
            logger.error(error_str)
            self.report.failure(
                message="Failed to get token from Azure AD",
                context=error_str,
            )
            click.echo("Error: Token response invalid")
            exit()

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        # for future developers: The actual logic of this ingestion wants to be executed, in order:
        # 1) the groups
        # 2) the groups' memberships
        # 3) the users

        # Create MetadataWorkUnits for CorpGroups
        if self.config.ingest_groups:
            # 1) the groups
            for azure_ad_groups in self._get_azure_ad_groups():
                logger.info("Processing another groups batch...")
                for group_count, group in enumerate(
                    self._map_azure_ad_groups(azure_ad_groups)
                ):
                    group_key = (
                        group_count + 1 if self.config.mask_group_id else group.urn
                    )
                    yield from self._entity_workunits(
                        urn=group.urn,
                        aspects=[group.info],
                        # Unmasked, the group's aspect ids start with the bare URN (no
                        # "group-" prefix), unlike its Origin/Status ids and user ids.
                        aspects_wu_id_prefix=(
                            f"group-{group_count + 1}"
                            if self.config.mask_group_id
                            else group.urn
                        ),
                        origin_wu_id=f"group-origin-{group_key}",
                        status_wu_id=f"group-status-{group_key}",
                    )

        # Populate GroupMembership Aspects for CorpUsers
        datahub_corp_user_urn_to_group_membership: Dict[str, GroupMembershipClass] = (
            defaultdict(lambda: GroupMembershipClass(groups=[]))
        )
        if (
            self.config.ingest_group_membership
            and len(self.selected_azure_ad_groups) > 0
        ):
            # 2) the groups' membership
            for azure_ad_group in self.selected_azure_ad_groups:
                # Azure supports nested groups, but not DataHub.  We need to explode the nested groups into a flat list.
                datahub_corp_group_urn = self._map_azure_ad_group_to_urn(azure_ad_group)
                if not datahub_corp_group_urn:
                    error_str = f"Failed to extract DataHub Group Name from Azure AD Group named {azure_ad_group.get('displayName')}. Skipping..."
                    self.report.failure(
                        message="Failed to extract DataHub Group Name from Azure AD Group",
                        context=error_str,
                    )
                    continue
                self._add_group_members_to_group_membership(
                    datahub_corp_group_urn,
                    azure_ad_group,
                    datahub_corp_user_urn_to_group_membership,
                )

        if (
            self.config.ingest_groups_users
            and self.config.ingest_group_membership
            and not self.config.ingest_users
        ):
            # 3) the users
            # getting infos about the users belonging to the found groups
            yield from self.ingest_ad_users(
                self._map_azure_ad_users(self.azure_ad_groups_users),
                datahub_corp_user_urn_to_group_membership,
            )

        # Create MetadataWorkUnits for CorpUsers
        if self.config.ingest_users:
            # 3) the users
            for azure_ad_users in self._get_azure_ad_users():
                # azure_ad_users = next(self._get_azure_ad_users())
                yield from self.ingest_ad_users(
                    self._map_azure_ad_users(azure_ad_users),
                    datahub_corp_user_urn_to_group_membership,
                )

        if self.report.users_missing_account_enabled:
            # Without accountEnabled every user maps to ACTIVE, so disabled
            # accounts would silently keep DataHub access.
            self.report.warning(
                message="Azure AD did not return accountEnabled, so these users are treated as active",
                context=(
                    f"{self.report.users_missing_account_enabled} user(s). Grant the app "
                    "registration the User.Read.All application permission."
                ),
            )

    def _add_group_members_to_group_membership(
        self,
        parent_corp_group_urn: str,
        azure_ad_group: dict,
        user_urn_to_group_membership: Dict[str, GroupMembershipClass],
    ) -> None:
        # Extract and map members for each group
        for azure_ad_group_members in self._get_azure_ad_group_members(azure_ad_group):
            # if group doesn't have any members, continue
            if not azure_ad_group_members:
                continue
            for azure_ad_member in azure_ad_group_members:
                odata_type = azure_ad_member.get("@odata.type")
                if odata_type == "#microsoft.graph.user":
                    self._add_user_to_group_membership(
                        parent_corp_group_urn,
                        azure_ad_member,
                        user_urn_to_group_membership,
                    )
                elif odata_type == "#microsoft.graph.group":
                    # Since DataHub does not support nested group, we add the members to the parent group and not the nested one.
                    self._add_group_members_to_group_membership(
                        parent_corp_group_urn,
                        azure_ad_member,
                        user_urn_to_group_membership,
                    )
                else:
                    # Unless told otherwise, we only care about users and groups.  Silently skip other object types.
                    logger.warning(
                        f"Unsupported @odata.type '{odata_type}' found in Azure group member. Skipping...."
                    )

    def _add_user_to_group_membership(
        self,
        group_urn: str,
        azure_ad_user: dict,
        user_urn_to_group_membership: Dict[str, GroupMembershipClass],
    ) -> None:
        user_urn = self._map_azure_ad_user_to_urn(azure_ad_user)
        if not user_urn:
            error_str = f"Failed to extract DataHub Username from Azure ADUser {azure_ad_user.get('displayName')}. Skipping..."
            self.report.failure(
                message="Failed to extract DataHub Username from Azure AD User",
                context=error_str,
            )
        else:
            self.azure_ad_groups_users.append(azure_ad_user)
            # update/create the GroupMembership aspect for this group member.
            if group_urn not in user_urn_to_group_membership[user_urn].groups:
                user_urn_to_group_membership[user_urn].groups.append(group_urn)

    def ingest_ad_users(
        self,
        users: Iterable[AzureADUserAspects],
        datahub_corp_user_urn_to_group_membership: Dict[str, GroupMembershipClass],
    ) -> Generator[MetadataWorkUnit, Any, None]:
        for user_count, user in enumerate(users):
            # TODO: Refactor common code between this and Okta to a common base class or utils
            user_key = user_count + 1 if self.config.mask_user_id else user.urn
            yield from self._entity_workunits(
                urn=user.urn,
                aspects=[
                    user.info,
                    user.status,
                    datahub_corp_user_urn_to_group_membership[user.urn],
                ],
                aspects_wu_id_prefix=f"user-snapshot-{user_key}",
                origin_wu_id=f"user-origin-{user_key}",
                status_wu_id=f"user-status-{user_key}",
            )

    def _entity_workunits(
        self,
        urn: str,
        aspects: Sequence[_Aspect],
        aspects_wu_id_prefix: str,
        origin_wu_id: str,
        status_wu_id: str,
    ) -> Iterable[MetadataWorkUnit]:
        # Explicit ids instead of as_workunit(): masked ids must not contain the URN,
        # and the existing user-snapshot-/-origin-/-status- prefixes are kept.
        for aspect in aspects:
            yield MetadataWorkUnit(
                id=f"{aspects_wu_id_prefix}-{aspect.ASPECT_NAME}",
                mcp=MetadataChangeProposalWrapper(entityUrn=urn, aspect=aspect),
            )
        yield MetadataWorkUnit(
            id=origin_wu_id,
            mcp=MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=OriginClass(OriginTypeClass.EXTERNAL, "AZURE_AD"),
            ),
        )
        yield MetadataWorkUnit(
            id=status_wu_id,
            mcp=MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=StatusClass(removed=False)
            ),
        )

    def get_report(self) -> SourceReport:
        return self.report

    def _get_azure_ad_groups(self) -> Iterable[List]:
        yield from self._get_azure_ad_data(kind="/groups")

    def _user_select_query(self) -> str:
        properties = dict.fromkeys(
            [
                *_USER_SELECT_PROPERTIES,
                self.config.azure_ad_response_to_username_attr,
                *self.config.user_select_attributes,
            ]
        )
        return "$select=" + ",".join(properties)

    def _get_azure_ad_users(self) -> Iterable[List]:
        yield from self._get_azure_ad_data(kind=f"/users?{self._user_select_query()}")

    def _get_azure_ad_group_members(self, azure_ad_group: dict) -> Iterable[List]:
        group_id = azure_ad_group.get("id")
        kind = f"/groups/{group_id}/members?{self._user_select_query()}"
        yield from self._get_azure_ad_data(kind=kind)

    def _get_azure_ad_data(self, kind: str) -> Iterable[List]:
        headers = {"Authorization": f"Bearer {self.token}"}
        #           'ConsistencyLevel': 'eventual'}
        url = self.config.graph_url + kind
        while True:
            if not url:
                break
            response = self.session.get(
                url, headers=headers, timeout=self.config.request_timeout_sec
            )
            if response.status_code == 401:
                # Runs can outlive the token; get a fresh one and retry this page once.
                # The new header also carries over to the following pages.
                self.token = self.get_token()
                headers = {"Authorization": f"Bearer {self.token}"}
                response = self.session.get(
                    url, headers=headers, timeout=self.config.request_timeout_sec
                )
            if response.status_code == 200:
                json_data = json.loads(response.text)
                try:
                    url = json_data["@odata.nextLink"]
                except KeyError:
                    # no more data will follow
                    url = False  # type: ignore
                yield json_data["value"]
            else:
                error_str = (
                    f"Request URL: {url}. "
                    f"Response status code: {str(response.status_code)}. "
                    f"Response content: {str(response.content)}"
                )
                logger.debug(f"URL = {url}")
                logger.error(error_str)
                hint = ""
                # Graph answers an unknown $select property with 400; 401/403
                # are permission problems and must not point at this setting.
                if response.status_code == 400 and "$select=" in str(url):
                    hint = (
                        " If Graph rejected a selected property, check that "
                        "azure_ad_response_to_username_attr "
                        f"({self.config.azure_ad_response_to_username_attr!r})"
                    )
                    if self.config.user_select_attributes:
                        hint += (
                            " and user_select_attributes "
                            f"({self.config.user_select_attributes!r}) are"
                        )
                    else:
                        hint += " is"
                    hint += " Microsoft Graph user properties."
                self.report.failure(
                    message="Failed to get data from Azure AD Graph API",
                    context=error_str + hint,
                )
                raise Exception(
                    f"Unable to get {url}, error {response.status_code}: "
                    f"{response.text}{hint}"
                )

    def _map_identity_to_urn(self, func, id_to_extract, mapping_identifier, id_type):
        result, error_str = None, None
        try:
            result = func(id_to_extract)
        except Exception as e:
            error_str = "Failed to extract DataHub {} from Azure AD {} with name {} due to '{}'".format(
                id_type, id_type, id_to_extract.get("displayName"), repr(e)
            )
        if not result:
            error_str = "Failed to extract DataHub {} from Azure AD {} with name {} due to unknown reason".format(
                id_type, id_type, id_to_extract.get("displayName")
            )
        if error_str is not None:
            logger.error(error_str)
            self.report.failure(
                message="Failed to extract identity from Azure AD",
                context=f"{mapping_identifier}: {error_str}",
            )
        return result, error_str

    def _map_azure_ad_groups(
        self, azure_ad_groups: Iterable[dict]
    ) -> Iterable[AzureADGroupAspects]:
        for azure_ad_group in azure_ad_groups:
            try:
                yield from self._map_azure_ad_group(azure_ad_group)
            except Exception as e:
                self.report.failure(
                    message="Failed to map Azure AD group",
                    context="azure_ad_group",
                    exc=e,
                )

    def _map_azure_ad_group(
        self, azure_ad_group: dict
    ) -> Iterable[AzureADGroupAspects]:
        # Resolve group name and apply filters before building the URN.
        # This avoids false report_failure entries for groups that are
        # intentionally excluded by the user's configuration.
        #
        # Pre-check for missing attribute so we can distinguish misconfiguration
        # from intentional regex filtering without changing the shared helper's
        # exception contract (which other callers rely on).
        raw_name = azure_ad_group.get(self.config.azure_ad_response_to_groupname_attr)
        if raw_name is None:
            self.report.failure(
                message="Attribute not found in Azure AD group response",
                context=(
                    f"azure_ad_response_to_groupname_attr="
                    f"{self.config.azure_ad_response_to_groupname_attr!r}"
                ),
            )
            return
        try:
            group_name = self._extract_regex_match_from_dict_value(
                azure_ad_group,
                self.config.azure_ad_response_to_groupname_attr,
                self.config.azure_ad_response_to_groupname_regex,
            )
        except ValueError:
            # Attribute exists but regex didn't match — group is intentionally
            # excluded by azure_ad_response_to_groupname_regex, not an error.
            self.report.report_filtered(f"group:{raw_name}")
            return
        if not self.config.groups_pattern.allowed(group_name):
            self.report.report_filtered(f"group:{group_name}")
            return
        # URN construction is safe here: group_name is already validated above.
        corp_group_urn = make_group_urn(urllib.parse.quote(group_name))
        self.selected_azure_ad_groups.append(azure_ad_group)
        yield AzureADGroupAspects(
            urn=corp_group_urn,
            info=self._map_azure_ad_group_to_corp_group(azure_ad_group),
        )

    # Converts Azure group profile into DataHub CorpGroupInfoClass Aspect
    def _map_azure_ad_group_to_corp_group(self, group):
        return CorpGroupInfoClass(
            displayName=self._map_azure_ad_group_to_group_name(group),
            description=group.get("description"),
            email=group.get("mail"),
            members=[],
            groups=[],
            admins=[],
        )

    # Creates Datahub CorpGroup Urn from Azure AD Group object
    def _map_azure_ad_group_to_urn(self, azure_ad_group):
        group_name = self._map_azure_ad_group_to_group_name(azure_ad_group)
        if not group_name:
            return None
        # decode the group name to deal with URL encoding, and replace spaces with '_'
        url_encoded_group_name = urllib.parse.quote(group_name)
        return make_group_urn(url_encoded_group_name)

    def _map_azure_ad_group_to_group_name(self, azure_ad_group):
        return self._extract_regex_match_from_dict_value(
            azure_ad_group,
            self.config.azure_ad_response_to_groupname_attr,
            self.config.azure_ad_response_to_groupname_regex,
        )

    def _map_azure_ad_users(
        self, azure_ad_users: Iterable[dict]
    ) -> Iterable[AzureADUserAspects]:
        for user in azure_ad_users:
            corp_user_urn, error_str = self._map_identity_to_urn(
                self._map_azure_ad_user_to_urn, user, "azure_ad_user_mapping", "user"
            )
            if error_str is not None:
                continue
            if not self.config.users_pattern.allowed(corp_user_urn):
                self.report.report_filtered(f"{corp_user_urn}.*")
                continue
            if user.get("accountEnabled") is None:
                self.urns_missing_account_enabled.add(corp_user_urn)
                self.report.users_missing_account_enabled = len(
                    self.urns_missing_account_enabled
                )
            yield AzureADUserAspects(
                urn=corp_user_urn,
                info=self._map_azure_ad_user_to_corp_user(user),
                status=make_corp_user_status_aspect(
                    derive_corp_user_status_from_azure_ad(user)
                ),
            )

    def _map_azure_ad_user_to_user_name(self, azure_ad_user):
        return self._extract_regex_match_from_dict_value(
            azure_ad_user,
            self.config.azure_ad_response_to_username_attr,
            self.config.azure_ad_response_to_username_regex,
        )

    # Creates DataHub CorpUser Urn from Azure AD User object
    def _map_azure_ad_user_to_urn(self, azure_ad_user):
        user_name = self._map_azure_ad_user_to_user_name(azure_ad_user)
        if not user_name:
            return None
        return make_user_urn(user_name)

    def _map_azure_ad_user_to_corp_user(
        self, azure_ad_user: Dict[str, Any]
    ) -> CorpUserInfoClass:
        full_name = (
            str(azure_ad_user.get("givenName", ""))
            + " "
            + str(azure_ad_user.get("surname", ""))
        )
        user_status = derive_corp_user_status_from_azure_ad(azure_ad_user)
        return CorpUserInfoClass(
            active=corp_user_info_active_from_status(user_status),
            displayName=azure_ad_user.get("displayName", full_name),
            firstName=azure_ad_user.get("givenName"),
            lastName=azure_ad_user.get("surname"),
            fullName=full_name,
            email=azure_ad_user.get("mail"),
            title=azure_ad_user.get("jobTitle"),
            countryCode=azure_ad_user.get("usageLocation"),
            departmentName=azure_ad_user.get("department"),
            customProperties=self._map_azure_ad_user_custom_properties(azure_ad_user),
        )

    def _map_azure_ad_user_custom_properties(
        self, azure_ad_user: dict
    ) -> Dict[str, str]:
        props: Dict[str, str] = {}
        for key in dict.fromkeys(
            [*_USER_CUSTOM_PROPERTIES, *self.config.user_select_attributes]
        ):
            value = azure_ad_user.get(key)
            if value in (None, "", [], {}):
                continue
            # Graph returns lists, booleans and objects too; store them as JSON.
            props[key] = (
                value
                if isinstance(value, str)
                else json.dumps(value, sort_keys=True, ensure_ascii=False)
            )
        return props

    def _extract_regex_match_from_dict_value(
        self, str_dict: Dict[str, str], key: str, pattern: str
    ) -> str:
        raw_value = str_dict.get(key)
        if raw_value is None:
            raise ValueError(f"Unable to find the key {key} in Group. Is it wrong?")
        match = re.search(pattern, raw_value)
        if match is None:
            raise ValueError(
                f"Unable to extract a name from {raw_value} with the pattern {pattern}"
            )
        return match.group()
