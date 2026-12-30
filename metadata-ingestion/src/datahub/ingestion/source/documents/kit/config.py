from typing import Optional

from pydantic import Field, field_validator, model_validator

from datahub.configuration.common import ConfigModel
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.source.documents.document_import_mode import DocumentImportMode
from datahub.ingestion.source.unstructured.chunking_config import (
    ChunkingConfig,
    EmbeddingConfig,
)

DOCUMENT_URN_PREFIX = "urn:li:document:"


class DocumentImportConfigMixin(ConfigModel):
    document_import_mode: DocumentImportMode = Field(
        default=DocumentImportMode.EXTERNAL,
        description="NATIVE imports editable documents in DataHub. EXTERNAL imports "
        "read-only references that link back to the source system.",
    )
    parent_document_urn: Optional[str] = Field(
        default=None,
        description="Optional URN of an existing DataHub document to place the imported "
        "documents under. Their own hierarchy is preserved beneath it.",
    )

    @field_validator("parent_document_urn")
    @classmethod
    def validate_parent_document_urn(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not value.startswith(DOCUMENT_URN_PREFIX):
            raise ValueError(
                f"parent_document_urn must be a document URN starting with "
                f"'{DOCUMENT_URN_PREFIX}', got '{value}'"
            )
        return value


class DocumentEmbeddingConfigMixin(ConfigModel):
    datahub: Optional[DatahubClientConfig] = Field(
        default=None,
        description="DataHub connection for embedding capability checks. When omitted, "
        "provider datahub uses the SDK connection defaults (environment or datahub init).",
    )
    chunking: ChunkingConfig = Field(
        default_factory=ChunkingConfig,
        description="Configuration for document chunking (required for embeddings).",
    )
    embedding: EmbeddingConfig = Field(
        default_factory=EmbeddingConfig,
        description="Configuration for generating vector embeddings for semantic search. "
        "By default the configuration is loaded from the DataHub server.",
    )
    max_documents: int = Field(
        default=10000,
        ge=-1,
        description="Maximum number of documents to embed per ingestion run. When the "
        "limit is reached, the run stops, reports a failure and removes nothing. The "
        "next run skips unchanged documents and continues with the rest. Set to 0 or "
        "-1 to disable the limit.",
    )


class DocumentTextFilterConfigMixin(ConfigModel):
    skip_empty_documents: bool = Field(
        default=True,
        description="Skip documents whose extracted text is empty.",
    )
    min_text_length: int = Field(
        default=0,
        ge=0,
        description="Skip documents whose extracted text is shorter than this many "
        "characters. 0 keeps every non-empty document.",
    )
    max_text_length: int = Field(
        default=1_000_000,
        ge=0,
        description="Skip documents whose extracted text (after images are replaced "
        "with placeholders) is longer than this many characters. A skipped document "
        "that was ingested earlier is soft-deleted by stale metadata removal. "
        "0 disables the limit.",
    )

    @model_validator(mode="after")
    def validate_text_length_range(self) -> "DocumentTextFilterConfigMixin":
        # An inverted range would skip every document and, through stale removal,
        # soft-delete everything already ingested.
        if self.max_text_length and self.min_text_length > self.max_text_length:
            raise ValueError(
                f"min_text_length ({self.min_text_length}) must not exceed "
                f"max_text_length ({self.max_text_length})"
            )
        return self
