from typing import List

from pydantic import Field, model_validator

from datahub.configuration.common import ConfigModel
from datahub.ingestion.source.data_lake_common.unstructured.constants import (
    DEFAULT_MAX_DEPTH,
    DEFAULT_MAX_WORKERS,
    MAX_OBJECTS_PER_CORPUS,
    MAX_WORKERS_LIMIT,
)
from datahub.utilities.str_enum import StrEnum


class SamplingStrategy(StrEnum):
    FIRST_N = "first_n"
    PATTERN = "pattern"
    MOST_RECENT = "most_recent"


class UnstructuredSamplingConfig(ConfigModel):
    strategy: SamplingStrategy = Field(
        default=SamplingStrategy.FIRST_N,
        description=(
            "Which files to catalog when a folder holds more than `max_objects`: "
            "`first_n` takes the first files by path, `pattern` takes files whose "
            "name matches `patterns`, `most_recent` takes the most recently "
            "modified files."
        ),
    )
    patterns: List[str] = Field(
        default=[],
        description=(
            "Glob patterns matched against the file name, e.g. `*10-K*.pdf`. "
            "Required by the `pattern` strategy."
        ),
    )

    @model_validator(mode="after")
    def _patterns_match_strategy(self) -> "UnstructuredSamplingConfig":
        if self.strategy == SamplingStrategy.PATTERN and not self.patterns:
            raise ValueError("sampling.patterns is required for the pattern strategy")
        if self.strategy != SamplingStrategy.PATTERN and self.patterns:
            raise ValueError(
                "sampling.patterns is only used by the pattern strategy; "
                f"remove it or set strategy to pattern (got {self.strategy})"
            )
        return self


class UnstructuredConfig(ConfigModel):
    enabled: bool = Field(
        default=False,
        description=(
            "Catalog every file under the path as a File dataset, whatever its "
            "format, inside a folder container that carries folder statistics. "
            "No schema is inferred."
        ),
    )
    max_depth: int = Field(
        default=DEFAULT_MAX_DEPTH,
        ge=0,
        description=(
            "How many subfolder levels below the path to traverse. Files and "
            "folders deeper than this are not cataloged or counted."
        ),
    )
    max_objects: int = Field(
        default=MAX_OBJECTS_PER_CORPUS,
        ge=1,
        le=MAX_OBJECTS_PER_CORPUS,
        description=(
            "Most files cataloged per path. When more files are found, "
            "`sampling` picks which ones."
        ),
    )
    sampling: UnstructuredSamplingConfig = Field(
        default_factory=UnstructuredSamplingConfig,
        description="How to choose files when a path holds more than `max_objects`.",
    )
    stats_patterns: List[str] = Field(
        default=[],
        description=(
            "Glob patterns matched against file names. The folder statistics "
            "count the files matching each one."
        ),
    )


class UnstructuredWorkersConfigMixin(ConfigModel):
    max_workers: int = Field(
        default=DEFAULT_MAX_WORKERS,
        ge=1,
        le=MAX_WORKERS_LIMIT,
        description=(
            "Threads for cataloging unstructured files: folders listed at the same "
            "time, and per-file detail requests made at the same time on S3 and GCS."
        ),
    )
