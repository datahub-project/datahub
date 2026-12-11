import pathlib
from typing import Iterable, Iterator, TypeVar

from datahub.configuration.common import ConfigurationError
from datahub.utilities.file_backed_collections import DeserializationError

_T = TypeVar("_T")


def replay_cached_audit_log(
    rows: Iterable[_T], audit_log_file: pathlib.Path, platform: str
) -> Iterator[_T]:
    """Iterate rows of a cached audit log, failing clearly if they can't be read.

    The rows are pickled, so a cache written by a DataHub version whose classes
    have since moved or been removed can't be read back. Only fetching each row
    is guarded: errors raised while a caller processes a row, including from its
    own file-backed collections, are not blamed on this file.
    """
    it = iter(rows)
    while True:
        try:
            row = next(it)
        except StopIteration:
            return
        except DeserializationError as e:
            raise ConfigurationError(
                f"Failed to load the cached {platform} audit log at {audit_log_file}. "
                "It was probably written by a different version of DataHub. "
                "Delete this file, or set local_temp_path to an empty directory, "
                "and re-run ingestion."
            ) from e
        yield row
