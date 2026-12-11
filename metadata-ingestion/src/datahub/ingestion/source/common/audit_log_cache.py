import pathlib


def stale_audit_log_message(platform: str, audit_log_file: pathlib.Path) -> str:
    """Message for a cached audit log whose rows can't be read back.

    The rows are pickled, so a cache written by a DataHub version whose classes
    have since moved or been removed can't be loaded.
    """
    return (
        f"Failed to load the cached {platform} audit log at {audit_log_file}. "
        "It was probably written by a different version of DataHub. "
        "Delete this file, or set local_temp_path to an empty directory, "
        "and re-run ingestion."
    )
