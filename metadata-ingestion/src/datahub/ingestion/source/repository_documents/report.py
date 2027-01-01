from dataclasses import dataclass, field

from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.lossy_collections import LossyList


@dataclass
class RepositoryDocumentsSourceReport(StaleEntityRemovalSourceReport):
    files_processed: int = 0
    folders_processed: int = 0
    files_skipped: int = 0
    files_skipped_unchanged: int = 0
    documents_resurrected: int = 0
    identity_fast_path_errors: int = 0
    okf_files_processed: int = 0
    okf_parse_errors: int = 0
    okf_unresolved_values: int = 0
    okf_invalid_values: int = 0
    okf_incomplete_verified_events: int = 0
    okf_unversioned_index_files: int = 0
    okf_conflicting_alias_keys: int = 0
    okf_dot_paths_excluded: int = 0
    repositories_imported: int = 0
    repositories_failed: LossyList[str] = field(default_factory=LossyList)
    tree_truncated: bool = False
    files_truncated_by_limit: bool = False
    hidden_lifecycle_search_unsupported: bool = False
