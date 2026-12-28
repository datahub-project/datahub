from typing import Dict, Optional

from pydantic import Field

from datahub.configuration.common import ConfigModel
from datahub.ingestion.source.unstructured.chunking_config import EmbeddingConfig


class LanceDBLiteConfig(ConfigModel):
    file: str = Field(
        description="Directory that holds the tables: a local path, or an object store URI such as s3://bucket/prefix."
    )
    read_only: bool = False
    storage_options: Dict[str, str] = Field(
        default={},
        description="Passed to the object store client, e.g. {'region': 'us-west-2'}. "
        "Credentials come from the environment by default.",
    )
    embedding: Optional[EmbeddingConfig] = Field(
        default=None,
        description="Model used for semantic search. Without it, free-text search is keyword only.",
    )
    cache_size_mb: int = Field(
        default=256,
        gt=0,
        description="Memory for the parts of the indexes and file metadata that searches have read. "
        "A smaller cache only means reading them again.",
    )
    search_limit: int = Field(
        default=50, gt=0, description="Maximum number of free-text search results."
    )
