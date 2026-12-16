import dataclasses
from dataclasses import field as dataclass_field

from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.lossy_collections import LossyList


@dataclasses.dataclass
class UnstructuredSourceReport(StaleEntityRemovalSourceReport):
    unstructured_corpora_scanned: int = 0
    unstructured_files_listed: int = 0
    unstructured_files_cataloged: int = 0
    unstructured_files_beyond_max_depth: int = 0
    unstructured_files_with_modified_by: int = 0
    # Files sampling left out that an earlier run cataloged, kept in the catalog.
    unstructured_files_kept_from_earlier_runs: int = 0
    # Files and folders skipped by `exclude` or as hidden paths.
    unstructured_paths_excluded: int = 0
    # Folders holding more files than max_objects, where sampling picked the files.
    unstructured_corpora_sampled: LossyList[str] = dataclass_field(
        default_factory=LossyList
    )
