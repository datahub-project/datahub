"""Data pack models for the DataHub CLI."""

from typing import Dict, List, Optional

from pydantic import ConfigDict, Field, field_validator

from datahub.configuration.common import ConfigModel
from datahub.utilities.str_enum import StrEnum


class TrustTier(StrEnum):
    """Trust level of a data pack."""

    VERIFIED = "verified"
    COMMUNITY = "community"
    CUSTOM = "custom"


class DataPackInfo(ConfigModel):
    """Metadata about a data pack available for loading into DataHub."""

    name: str = Field(
        description="Pack identifier (e.g. 'bootstrap', 'showcase-ecommerce')"
    )
    description: str = Field(
        description="Human-readable description of the pack contents"
    )
    url: str = Field(description="HTTP(S) URL to the MCP/MCE JSON data file")
    sha256: Optional[str] = Field(
        default=None,
        description="Hex-encoded SHA256 checksum of the data file for integrity verification",
    )
    size_hint: Optional[str] = Field(
        default=None,
        description="Approximate download size for display (e.g. '3.2 MB')",
    )
    tags: List[str] = Field(default_factory=list, description="Categorization tags")
    source_type: str = Field(
        default="http",
        description="Source type: 'http', 's3', or 'huggingface' (all resolve to HTTP in v1)",
    )
    trust: TrustTier = Field(
        default=TrustTier.CUSTOM,
        description="Trust tier: verified (DataHub official), community, or custom",
    )
    reference_timestamp: Optional[int] = Field(
        default=None,
        description="Epoch millis when the pack was captured. Used as the anchor for time-shifting.",
    )
    min_server_version: Optional[str] = Field(
        default=None,
        description="Minimum DataHub OSS server version required (e.g. '0.14.0')",
    )
    min_cloud_version: Optional[str] = Field(
        default=None,
        description="Minimum Acryl Cloud version required (e.g. '0.3.5')",
    )
    pack_format_version: str = Field(
        default="1", description="Schema version of the pack manifest"
    )


class RegistryManifest(ConfigModel):
    """Top-level structure of the remote registry JSON file."""

    model_config = ConfigDict(extra="allow")

    schema_version: int = Field(
        default=1,
        description="Registry schema version. Old clients ignore unknown fields.",
    )
    packs: dict[str, DataPackInfo] = Field(
        default_factory=dict, description="Map of pack name to pack info"
    )


class LoadStatus(StrEnum):
    """Outcome of a load run of a pack."""

    IN_PROGRESS = "in_progress"
    COMPLETE = "complete"
    FAILED = "failed"
    # Rolled back by a soft unload. Kept so a later `unload --hard` can remove
    # the soft-deleted entities, and so a reload reuses the run ID their key
    # aspects still carry.
    SOFT_UNLOADED = "soft_unloaded"
    # A status written by a newer CLI that this version does not know.
    UNKNOWN = "unknown"


def _lenient_status(value: object) -> object:
    """Read an unrecognised status as UNKNOWN instead of rejecting the record."""
    if isinstance(value, str) and value not in {s.value for s in LoadStatus}:
        return LoadStatus.UNKNOWN
    return value


class RecordedRun(ConfigModel):
    """One load run of a pack that has not been unloaded yet."""

    model_config = ConfigDict(extra="ignore")

    run_id: str = Field(description="Ingestion run ID of the load")
    server: Optional[str] = Field(
        default=None,
        description="GMS server the run loaded into. None for runs recorded "
        "before the server was tracked.",
    )
    status: LoadStatus = Field(
        default=LoadStatus.COMPLETE, description="Outcome of the run"
    )
    loaded_at: Optional[str] = Field(
        default=None, description="ISO 8601 timestamp of when the run started"
    )
    renamed_properties: Dict[str, str] = Field(
        default_factory=dict,
        description="Structured properties the run loaded under a new URN on "
        "its server, pack URN -> loaded URN. For display only: later loads find "
        "renamed properties on the server.",
    )

    @field_validator("status", mode="before")
    @classmethod
    def _read_unknown_status(cls, value: object) -> object:
        return _lenient_status(value)


class LoadRecord(ConfigModel):
    """Tracks the loads of a data pack for unload support.

    The top-level run fields describe the most recent run. Earlier runs that
    have not been unloaded are kept in ``previous_runs`` with the server each
    one loaded into, so loading the same pack into two instances keeps both
    unloadable.
    """

    # Ignore fields written by newer CLIs so an older record format never
    # blocks an unload.
    model_config = ConfigDict(extra="ignore")

    pack_name: str = Field(description="Name of the loaded pack")
    run_id: str = Field(description="Ingestion run ID of the most recent load")
    loaded_at: str = Field(
        description="ISO 8601 timestamp of when the most recent load started"
    )
    pack_url: str = Field(description="URL the pack was downloaded from")
    pack_sha256: Optional[str] = Field(
        default=None, description="SHA256 of the data file that was loaded"
    )
    status: LoadStatus = Field(
        default=LoadStatus.COMPLETE,
        description="Outcome of the most recent load. Records written before this "
        "field existed were only saved after a successful load.",
    )
    server: Optional[str] = Field(
        default=None,
        description="GMS server the most recent load wrote to. None for records "
        "written before the server was tracked.",
    )
    renamed_properties: Dict[str, str] = Field(
        default_factory=dict,
        description="Structured properties the most recent load created under a "
        "new URN on its server, pack URN -> loaded URN.",
    )
    previous_runs: List[RecordedRun] = Field(
        default_factory=list,
        description="Earlier loads of this pack that have not been unloaded, "
        "newest first, on any server.",
    )

    @field_validator("status", mode="before")
    @classmethod
    def _read_unknown_status(cls, value: object) -> object:
        return _lenient_status(value)

    @property
    def latest_run(self) -> RecordedRun:
        return RecordedRun(
            run_id=self.run_id,
            server=self.server,
            status=self.status,
            loaded_at=self.loaded_at,
            renamed_properties=self.renamed_properties,
        )

    @property
    def all_runs(self) -> List[RecordedRun]:
        """Every run this record can roll back, newest first."""
        return [self.latest_run, *self.previous_runs]
