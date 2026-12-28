# Kept free of third-party imports so sources without the object-store
# extras (boto3, GCS clients) can test paths for globs.
_GLOB_CHARACTERS = frozenset("*?[]")


def has_glob_characters(path: str) -> bool:
    return any(c in path for c in _GLOB_CHARACTERS)
