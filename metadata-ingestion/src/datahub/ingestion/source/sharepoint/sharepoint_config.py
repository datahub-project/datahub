import re
from typing import List, Literal, Optional, Union
from urllib.parse import urlparse

from pydantic import Field, field_validator, model_validator

from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigModel,
    TransparentSecretStr,
)
from datahub.configuration.source_common import DatasetSourceConfigMixin
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.ingestion.source.unstructured.chunking_config import (
    ChunkingConfig,
    EmbeddingConfig,
)
from datahub.ingestion.source.unstructured.config import (
    AdvancedConfig,
    DocumentMappingConfig,
    FilteringConfig,
    HierarchyConfig,
    ProcessingConfig,
)

# Supported file extensions for data_lake mode ingestion.
# Schema inference is attempted for structured formats; PDF files are tracked
# as Dataset entities with properties but no schema metadata.
SUPPORTED_FILE_TYPES = frozenset(
    ["csv", "tsv", "json", "jsonl", "parquet", "avro", "xlsx", "pdf"]
)

# File extensions document mode can turn into Documents through unstructured.
SUPPORTED_DOCUMENT_FILE_TYPES = frozenset(
    ["docx", "doc", "pdf", "pptx", "ppt", "txt", "md"]
)


def _normalize_extensions(value: Union[str, List[str]]) -> List[str]:
    # Item extensions are compared lowercased and without the dot, so 'PDF' and
    # '.pdf' in a recipe mean 'pdf'.
    values = [value] if isinstance(value, str) else list(value)
    return [str(ext).strip().lstrip(".").lower() for ext in values]


class SharePointAuthConfig(ConfigModel):
    """Authentication configuration for SharePoint via Microsoft Graph API.

    Supports service principal (app-only) authentication using either a
    client secret or a certificate. Use a service principal with the
    ``Sites.Read.All`` and ``Files.Read.All`` Microsoft Graph API permissions
    (application, not delegated).
    """

    tenant_id: str = Field(
        description="Azure Active Directory tenant ID (GUID or domain name)."
    )
    client_id: str = Field(
        description="Application (client) ID of the registered Azure AD app."
    )
    client_secret: Optional[TransparentSecretStr] = Field(
        default=None,
        description=(
            "Client secret for the registered Azure AD application. "
            "Required when certificate_path is not provided."
        ),
    )
    certificate_path: Optional[str] = Field(
        default=None,
        description=(
            "Absolute path to a PEM- or PFX-encoded certificate file for "
            "certificate-based authentication. Required when client_secret "
            "is not provided."
        ),
    )
    certificate_password: Optional[TransparentSecretStr] = Field(
        default=None,
        description="Password for the certificate file, if the certificate is encrypted.",
    )

    @model_validator(mode="after")
    def validate_credentials(self) -> "SharePointAuthConfig":
        has_secret = self.client_secret is not None
        has_cert = self.certificate_path is not None

        if not has_secret and not has_cert:
            raise ValueError(
                "Either client_secret or certificate_path must be provided "
                "for SharePoint authentication."
            )
        if has_secret and has_cert:
            raise ValueError(
                "Provide either client_secret or certificate_path, not both."
            )
        return self


class SharePointSiteConfig(ConfigModel):
    """Scoping configuration: which SharePoint sites and libraries to ingest."""

    hostname: str = Field(
        description=(
            "SharePoint Online hostname, e.g. 'myorg.sharepoint.com'. "
            "This is the root hostname under which all sites are discovered."
        )
    )
    site_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Allow/deny pattern applied to site relative paths "
            "(e.g. '/sites/Engineering', '/teams/DataTeam'). "
            "By default all accessible sites are included."
        ),
    )
    site_paths: List[str] = Field(
        default_factory=list,
        description=(
            "Sites to ingest, as paths under the hostname (e.g. '/sites/Engineering') "
            "or full site URLs. When set, these sites are read directly instead of "
            "discovered through the Graph site search, so the app only needs access "
            "to them: use this with the Sites.Selected permission. site_pattern and "
            "skip_personal_sites still apply."
        ),
    )
    library_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Allow/deny pattern applied to document library names "
            "(e.g. 'Documents', 'Shared Documents'). "
            "By default all document libraries are included."
        ),
    )
    skip_personal_sites: bool = Field(
        default=True,
        description=(
            "When True (the default), personal OneDrive sites are excluded from "
            "ingestion. Personal sites have paths starting with '/personal/' "
            "(e.g. '/personal/jane_doe_contoso_com'). Disable this to also ingest "
            "individual OneDrive for Business libraries."
        ),
    )

    @field_validator("hostname")
    @classmethod
    def normalize_hostname(cls, v: str) -> str:
        # Accept a pasted site URL: Graph addresses sites by bare hostname, and
        # site discovery and document ids compare it case-insensitively.
        raw = v.strip()
        hostname = urlparse(raw if "://" in raw else f"//{raw}").hostname
        if not hostname:
            raise ValueError(f"hostname '{v}' is not a valid SharePoint hostname.")
        return hostname

    @field_validator("site_paths")
    @classmethod
    def normalize_site_paths(cls, v: List[str]) -> List[str]:
        paths: List[str] = []
        for raw in v:
            path = urlparse(raw.strip()).path if "://" in raw else raw.strip()
            normalized = "/" + path.strip("/")
            if normalized.lower() not in {p.lower() for p in paths}:
                paths.append(normalized)
        return paths


class SharePointSourceConfig(
    StatefulIngestionConfigBase[StatefulStaleMetadataRemovalConfig],
    DatasetSourceConfigMixin,
):
    """Configuration for the SharePoint source connector.

    SharePoint can be ingested in two modes:

    * ``data_lake`` — treats SharePoint Document Libraries as a structured
      file store, similar to the S3/ABS/GCS connectors. Files are ingested as
      Dataset entities with schema inference.

    * ``document`` — treats SharePoint Pages (and optionally Office files) as
      knowledge documents, similar to the Confluence/Notion connectors. Pages
      are ingested as Document entities with optional semantic-search support.
    """

    auth: SharePointAuthConfig = Field(
        description="Authentication configuration for Microsoft Graph API."
    )
    site: SharePointSiteConfig = Field(
        description="Scoping configuration: hostname, site filter, library filter."
    )
    platform_instance: Optional[str] = Field(
        default=None,
        description=(
            "Optional human-readable identifier for this SharePoint tenant "
            "(e.g. 'myorg-sharepoint'). Used to disambiguate multiple tenants. "
            "Must contain only alphanumeric characters, hyphens, and underscores."
        ),
    )
    mode: Literal["data_lake", "document", "both"] = Field(
        default="data_lake",
        description=(
            "Ingestion mode. Use 'data_lake' to ingest structured files as Datasets; "
            "use 'document' to ingest SharePoint pages and Office files as Documents; "
            "use 'both' to run both in a single pipeline."
        ),
    )
    file_types: List[str] = Field(
        default=list(SUPPORTED_FILE_TYPES),
        description=(
            "File extensions to ingest as Datasets in data_lake mode; document "
            "mode uses document_file_types. "
            f"Supported values: {sorted(SUPPORTED_FILE_TYPES)}."
        ),
    )
    max_rows: int = Field(
        default=100,
        gt=0,
        description="Maximum number of rows to read when inferring schema from CSV/TSV/JSON/Excel files.",
    )
    max_files: int = Field(
        default=10000,
        gt=0,
        description="Maximum number of files to ingest per run in data_lake mode.",
    )
    max_file_size_mb: int = Field(
        default=100,
        gt=0,
        description=(
            "Largest file, in MB, to download for schema inference or text "
            "extraction. Larger files are still ingested as Datasets without a "
            "schema in data_lake mode, and are skipped with a warning in document "
            "mode, so stale-entity removal, when enabled, treats a Document "
            "ingested from the file in an earlier run as removed. Each file is held in memory while it is read."
        ),
    )
    ingest_pages: bool = Field(
        default=True,
        description="Whether to ingest SharePoint modern pages as Document entities.",
    )
    ingest_files: bool = Field(
        default=True,
        description=(
            "Whether to ingest Office files (Word, PDF, etc.) found in document "
            "libraries as Document entities. Requires the 'unstructured' extra."
        ),
    )
    document_file_types: List[str] = Field(
        default=sorted(SUPPORTED_DOCUMENT_FILE_TYPES),
        description=(
            "File extensions to ingest as Documents when ingest_files is enabled in "
            "document mode. file_types applies to data_lake mode only. "
            f"Supported values: {sorted(SUPPORTED_DOCUMENT_FILE_TYPES)}."
        ),
    )
    max_documents: int = Field(
        default=10000,
        ge=-1,
        description=(
            "Maximum number of documents to process per run in document mode. "
            "Set to 0 or -1 to disable the limit."
        ),
    )
    processing: ProcessingConfig = Field(
        default_factory=ProcessingConfig,
        description="Document processing configuration (partitioning strategy, OCR, etc.).",
    )
    document_mapping: DocumentMappingConfig = Field(
        default_factory=DocumentMappingConfig,
        description="Configuration for mapping SharePoint pages to DataHub documents.",
    )
    hierarchy: HierarchyConfig = Field(
        default_factory=HierarchyConfig,
        description="Parent-child relationship configuration.",
    )
    filtering: FilteringConfig = Field(
        default_factory=FilteringConfig,
        description="Filtering options for document content.",
    )
    chunking: ChunkingConfig = Field(
        default_factory=ChunkingConfig,
        description="Configuration for document chunking (required for embeddings).",
    )
    embedding: EmbeddingConfig = Field(
        default_factory=EmbeddingConfig,
        description="Configuration for generating vector embeddings for semantic search.",
    )
    advanced: AdvancedConfig = Field(
        default_factory=AdvancedConfig,
        description="Advanced ingestion options.",
    )

    @field_validator("platform_instance")
    @classmethod
    def validate_platform_instance(cls, v: Optional[str]) -> Optional[str]:
        if v is not None:
            if not v:
                raise ValueError("platform_instance cannot be an empty string.")
            if not re.match(r"^[a-zA-Z0-9_-]+$", v):
                raise ValueError(
                    f"platform_instance '{v}' must contain only alphanumeric "
                    "characters, hyphens, and underscores."
                )
        return v

    @field_validator("file_types", mode="before")
    @classmethod
    def validate_file_types(cls, v: Union[str, List[str]]) -> List[str]:
        v = _normalize_extensions(v)
        unsupported = set(v) - SUPPORTED_FILE_TYPES
        if unsupported:
            raise ValueError(
                f"Unsupported file_types: {sorted(unsupported)}. "
                f"Supported types are: {sorted(SUPPORTED_FILE_TYPES)}."
            )
        return v

    @field_validator("document_file_types", mode="before")
    @classmethod
    def validate_document_file_types(cls, v: Union[str, List[str]]) -> List[str]:
        v = _normalize_extensions(v)
        unsupported = set(v) - SUPPORTED_DOCUMENT_FILE_TYPES
        if unsupported:
            raise ValueError(
                f"Unsupported document_file_types: {sorted(unsupported)}. "
                f"Supported types are: {sorted(SUPPORTED_DOCUMENT_FILE_TYPES)}."
            )
        return v

    @property
    def max_file_size_bytes(self) -> int:
        return self.max_file_size_mb * 1024 * 1024

    def uses_data_lake(self) -> bool:
        return self.mode in ("data_lake", "both")

    def uses_document(self) -> bool:
        return self.mode in ("document", "both")

    @model_validator(mode="after")
    def validate_mode_config(self) -> "SharePointSourceConfig":
        if self.uses_data_lake() and not self.file_types:
            raise ValueError(
                "file_types cannot be empty when mode is 'data_lake' or 'both'."
            )
        return self
