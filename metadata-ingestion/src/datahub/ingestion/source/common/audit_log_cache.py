from typing import Callable

from datahub.configuration.common import ConfigurationError
from datahub.utilities.file_backed_collections import DeserializationError


def stale_audit_log_error(
    platform: str,
) -> Callable[[DeserializationError], Exception]:
    """Build the error raised when a cached audit log's rows can't be read back.

    The rows are pickled, so a cache written by a DataHub version whose classes
    have since moved or been removed can't be loaded. Pass the result as
    `on_deserialization_error` to the FileBackedList that replays the cache.
    """

    def to_error(e: DeserializationError) -> Exception:
        return ConfigurationError(
            f"Failed to load the cached {platform} audit log at {e.filename}. "
            "It was probably written by a different version of DataHub. "
            "Delete this file, or set local_temp_path to an empty directory, "
            "and re-run ingestion."
        )

    return to_error
