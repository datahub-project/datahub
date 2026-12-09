import re
from typing import FrozenSet

URI_SCHEME = re.compile(r"^[a-z0-9]+://")
NOT_FOUND_CODES: FrozenSet[str] = frozenset(
    {"NoSuchBucket", "NoSuchKey", "404", "NotFound"}
)
ACCESS_DENIED_CODES: FrozenSet[str] = frozenset(
    {"AccessDenied", "403", "Forbidden", "AllAccessDisabled"}
)
# Buckets with versioning suspended report this for unversioned objects.
NULL_VERSION_ID = "null"
