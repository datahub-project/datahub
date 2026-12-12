import re
from urllib.parse import unquote

from pydantic import BaseModel

# Parsed by pattern rather than urlparse, which would cut a blob name at `?`
# or `#`.
_BLOB_HTTPS = re.compile(
    r"^https?://(?P<account>[a-z0-9]{3,24})\.blob\.core\.windows\.net/"
    r"(?P<container>[^/]+)/?(?P<path>.*)$"
)
_ABFSS = re.compile(
    r"^abfss://(?P<container>[^@/]+)@(?P<account>[a-z0-9]{3,24})"
    r"\.dfs\.core\.windows\.net/?(?P<path>.*)$"
)


class BlobLocation(BaseModel):
    account: str
    container: str
    # Blob name or name prefix, as stored: never URL-encoded.
    path: str

    @property
    def container_uri(self) -> str:
        return f"https://{self.account}.blob.core.windows.net/{self.container}/"

    @property
    def uri(self) -> str:
        return self.container_uri + self.path


def is_blob_location(uri: str) -> bool:
    return bool(_BLOB_HTTPS.match(uri) or _ABFSS.match(uri))


def parse_blob_location(uri: str) -> BlobLocation:
    """A blob https:// or abfss:// URI whose path is the stored blob name."""
    match = _BLOB_HTTPS.match(uri) or _ABFSS.match(uri)
    if match is None:
        raise ValueError(f"Not an Azure blob https:// or abfss:// URI: {uri}")
    return BlobLocation(
        account=match["account"], container=match["container"], path=match["path"]
    )


def decoded_blob_https_uri(uri: str) -> str:
    """A path spec's include or exclude as the blob https:// URI the lister
    reports files under. Its path is decoded once, so a path copied from the
    portal (`my%20docs/`) names the stored blobs; `?` and `#` are kept. A
    relative exclude such as `**/*.tmp` is returned as given."""
    if not is_blob_location(uri):
        return uri
    location = parse_blob_location(uri)
    return location.model_copy(update={"path": unquote(location.path)}).uri
