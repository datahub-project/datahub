"""Shared data models for Microsoft Fabric Core API entities.

These models correspond to the Fabric Core API (api.fabric.microsoft.com/v1)
and are shared across all Fabric connectors.

References:
- Workspaces API: https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces
- Items API: https://learn.microsoft.com/en-us/rest/api/fabric/core/items
"""

from dataclasses import dataclass
from typing import List, Mapping, Optional

from pydantic import model_validator

from datahub.emitter.mcp_builder import ContainerKey
from datahub.utilities.str_enum import StrEnum

# Shared platform name for Fabric workspace containers.
# All Fabric connectors (OneLake, Data Factory, etc.) use this so that a
# workspace appears as a single node in DataHub regardless of which
# connector ingested it.
FABRIC_WORKSPACE_PLATFORM = "fabric"


class FabricItemType:
    DATA_PIPELINE = "DataPipeline"


class WorkspaceKey(ContainerKey):
    """Container key for Fabric workspaces.

    Shared across all Fabric connectors so that workspaces produce the same
    URN regardless of which connector is running.
    """

    platform: str = FABRIC_WORKSPACE_PLATFORM
    workspace_id: str

    @model_validator(mode="after")
    def _validate_workspace_platform(self) -> "WorkspaceKey":
        if type(self) is WorkspaceKey and self.platform != FABRIC_WORKSPACE_PLATFORM:
            raise ValueError(
                f"WorkspaceKey platform must be '{FABRIC_WORKSPACE_PLATFORM}', "
                f"got '{self.platform}'"
            )
        return self


@dataclass
class FabricWorkspace:
    """Microsoft Fabric workspace metadata.

    Returned by the Core API GET /workspaces endpoint.
    Shared across all Fabric connectors (OneLake, Data Factory, etc.).

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces/list-workspaces
    """

    id: str
    name: str
    description: Optional[str] = None
    type: Optional[str] = None
    capacity_id: Optional[str] = None


@dataclass
class FabricItem:
    """A generic Fabric item returned by the Core API.

    The Core API GET /workspaces/{id}/items endpoint returns items of any type.
    Connector-specific clients build richer domain models on top of this.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/items/list-items
    """

    id: str
    name: str
    type: str  # e.g. "DataPipeline", "CopyJob", "Dataflow", "Lakehouse", "Warehouse"
    workspace_id: str
    description: Optional[str] = None
    # userPrincipalName from defaultIdentity, when the item has a user identity.
    owner_user_principal_name: Optional[str] = None
    # sensitivityLabel.id. The name and description come from Microsoft Graph.
    sensitivity_label_id: Optional[str] = None


def _user_principal_name_from_principal(principal: object) -> Optional[str]:
    """Return userDetails.userPrincipalName when the principal is a user."""
    if not isinstance(principal, dict):
        return None
    user_details = principal.get("userDetails") or {}
    if not isinstance(user_details, dict):
        return None
    user_principal_name = user_details.get("userPrincipalName")
    if isinstance(user_principal_name, str) and user_principal_name:
        return user_principal_name
    return None


def default_identity_user_principal_name(item: Mapping[str, object]) -> Optional[str]:
    """Return the item default identity's userPrincipalName, if present.

    Service principals and items without a default identity have no UPN.
    """
    return _user_principal_name_from_principal(item.get("defaultIdentity"))


def item_owner_user_principal_name(item: Mapping[str, object]) -> Optional[str]:
    """Return a user principal name for an item owner.

    Lakehouses expose the owner as ``defaultIdentity``. Warehouses and
    notebooks often have no default identity; their owner is
    ``creatorPrincipal`` on the admin item API.
    """
    for key in ("defaultIdentity", "creatorPrincipal", "owner"):
        user_principal_name = _user_principal_name_from_principal(item.get(key))
        if user_principal_name:
            return user_principal_name
    return None


def sensitivity_label_id(item: Mapping[str, object]) -> Optional[str]:
    """Return ``sensitivityLabel.id`` when the item payload includes one.

    Fabric returns only the label GUID. The name and description are resolved
    separately from Microsoft Graph.
    """
    label = item.get("sensitivityLabel") or {}
    if not isinstance(label, dict):
        return None
    label_id = label.get("id")
    if isinstance(label_id, str) and label_id:
        return label_id
    return None


@dataclass
class FabricItemAnnotations:
    """Owner and sensitivity label read from an item payload."""

    owner_user_principal_name: Optional[str] = None
    sensitivity_label_id: Optional[str] = None
    # The item names a non-user identity (a service principal or managed
    # identity), so the item creator must not be substituted as its owner.
    owner_is_non_user: bool = False


def item_has_principal(item: Mapping[str, object]) -> bool:
    """True when the payload already names an identity, including a service principal."""
    for key in ("defaultIdentity", "creatorPrincipal", "owner"):
        principal = item.get(key)
        if isinstance(principal, dict) and principal:
            return True
    return False


class ItemJobStatus(StrEnum):
    """Fabric Job Scheduler status values.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/list-item-job-instances
    """

    NOT_STARTED = "NotStarted"
    IN_PROGRESS = "InProgress"
    COMPLETED = "Completed"
    FAILED = "Failed"
    CANCELLED = "Cancelled"
    DEDUPED = "Deduped"


class InvokeType(StrEnum):
    """Fabric Job Scheduler invoke type values.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/list-item-job-instances
    """

    SCHEDULED = "Scheduled"
    MANUAL = "Manual"


@dataclass
class FabricConnection:
    """A Fabric connection parsed from the Core API List Connections response.

    Used by lineage resolvers to map an activity's connection reference to a
    DataHub platform via FABRIC_CONNECTION_PLATFORM_MAP.

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/connections/list-connections
    """

    id: str
    display_name: str
    connection_type: Optional[
        str
    ]  # connectionDetails.type — e.g. "SQL", "Snowflake", "AmazonS3"
    connection_path: Optional[str] = (
        None  # connectionDetails.path — e.g. "server;database"
    )

    @classmethod
    def from_dict(cls, data: dict) -> "FabricConnection":
        connection_details = data.get("connectionDetails") or {}
        return cls(
            id=data["id"],
            display_name=data.get("displayName", ""),
            connection_type=connection_details.get("type"),
            connection_path=connection_details.get("path"),
        )


@dataclass
class FabricJobInstance:
    """A single job execution instance from the Fabric Job Scheduler API.

    Returned by GET /workspaces/{workspaceId}/items/{itemId}/jobs/instances.
    Generic across all item types (pipelines, copy jobs, dataflows, etc.).

    Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/list-item-job-instances
    """

    id: str
    item_id: str
    workspace_id: str
    status: str
    start_time_utc: Optional[str] = None  # ISO 8601
    end_time_utc: Optional[str] = None  # ISO 8601
    invoke_type: Optional[str] = None
    failure_reason: Optional[str] = None


@dataclass
class FabricSparkSession:
    """A Spark (Livy) session for a notebook run, from the Spark monitoring API.

    Returned by GET /workspaces/{workspaceId}/notebooks/{notebookId}/livySessions.
    The ``application_id`` + ``livy_id`` identify the Spark History Server
    application whose SQL plans carry the resolved OneLake read/write paths.
    """

    livy_id: str
    application_id: str
    item_id: str
    state: Optional[str] = None
    start_time_utc: Optional[str] = None  # ISO 8601
    end_time_utc: Optional[str] = None  # ISO 8601


@dataclass
class SparkSqlPlans:
    plans: List[str]
    # The page cap stopped the fetch, so later executions, often the writes,
    # are missing.
    truncated: bool = False
    # HTTP requests the fetch made, one per page.
    requests: int = 0
