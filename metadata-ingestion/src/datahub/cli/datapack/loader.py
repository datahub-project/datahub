"""Download, cache, verify, and load data packs into DataHub."""

import base64
import contextlib
import errno
import hashlib
import json
import logging
import os
import pathlib
import re
import shutil
import sys
import tempfile
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import (
    BinaryIO,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
)
from urllib.parse import urlparse
from urllib.request import url2pathname

import avro.schema
import click
import requests
from requests.adapters import HTTPAdapter
from typing_extensions import NotRequired, TypedDict
from urllib3.util.retry import Retry

from datahub.cli import cli_utils
from datahub.cli.config_utils import (
    DATAHUB_ROOT_FOLDER,
    MissingConfigError,
    load_client_config,
)
from datahub.cli.datapack.models import (
    DataPackInfo,
    LoadRecord,
    LoadStatus,
    RecordedRun,
    TrustTier,
)
from datahub.cli.datapack.property_renames import (
    PackPropertyDefinition,
    PlannedRenames,
    PropertyRename,
    UrnRemapper,
    pack_property_definition,
    plan_property_renames,
    resolve_property_renames,
)
from datahub.cli.datapack.time_shift import (
    JSON_CONTENT_TYPE,
    SERIALIZED_CONTENT_TYPE_FIELD,
    SERIALIZED_VALUE_FIELD,
    TIME_SHIFT_PATHS_FIELD,
    AspectPaths,
    ParsedTimeShiftPaths,
    compute_delta_ms,
    parse_time_shift_paths,
    shift_timestamps,
)
from datahub.configuration.env_vars import get_skip_config
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import TRACE_SEARCH_PROCESSED_PAST_MESSAGE
from datahub.emitter.serialization_helper import pre_json_transform
from datahub.ingestion.auth.env import build_auth_config_from_env
from datahub.ingestion.auth.registry import AuthConfig, build_token_provider
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import ClientMode, DatahubClientConfig
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.file import from_obj_for_file
from datahub.metadata.schema_classes import ASPECT_NAME_MAP
from datahub.utilities.str_enum import StrEnum

logger = logging.getLogger(__name__)

CACHE_DIR = os.path.join(DATAHUB_ROOT_FOLDER, "datapack-cache")
LOADS_DIR = os.path.join(DATAHUB_ROOT_FOLDER, "datapack-loads")
# Set in index.json by `datapack publish --allow-partial`.
PARTIAL_FIELD = "partial"

# Used when demo-data / ingest-sample-data has no env and no ~/.datahubenv.
QUICKSTART_DEFAULT_GMS_SERVER = "http://localhost:8080"

EMIT_MODE_ENV = "DATAHUB_EMIT_MODE"

# Datapack files are fetched from a public host (e.g. raw.githubusercontent.com)
# that rate-limits with HTTP 429 under load. Without retries a transient 429
# silently drops a file and produces a partial, broken load. Retry transient
# statuses with backoff (urllib3 also honors Retry-After for 429/503).
_FETCH_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
_FETCH_RETRY_TOTAL = 5
_FETCH_RETRY_BACKOFF_FACTOR = 1.0

# MCE records carry their entity under this key instead of entityUrn.
_PROPOSED_SNAPSHOT_FIELD = "proposedSnapshot"
_REFERENCE_TIMESTAMP_FIELD = "reference_timestamp"
# Index key listing files that load only on DataHub Cloud. It is separate from
# "files" so that CLIs predating it, which read only "files", load the base
# pack and nothing else on any server.
CLOUD_FILES_FIELD = "cloud_files"
_MS_PER_DAY = 1000 * 60 * 60 * 24


def _build_fetch_session() -> requests.Session:
    """A requests session that retries transient HTTP errors with backoff."""
    retry = Retry(
        total=_FETCH_RETRY_TOTAL,
        status_forcelist=list(_FETCH_RETRY_STATUSES),
        allowed_methods=frozenset({"GET"}),
        backoff_factor=_FETCH_RETRY_BACKOFF_FACTOR,
        respect_retry_after_header=True,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _cache_key(url: str) -> str:
    """Deterministic cache filename from a URL."""
    return hashlib.sha256(url.encode()).hexdigest()


def _sha256_file(path: pathlib.Path) -> str:
    """Compute SHA256 hex digest of a file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()


def _cached_path(pack: DataPackInfo) -> pathlib.Path:
    return pathlib.Path(CACHE_DIR) / f"{_cache_key(pack.url)}.json"


def is_cached(pack: DataPackInfo) -> bool:
    """Check if a pack is already downloaded and cached."""
    return _cached_path(pack).exists()


@dataclass
class IndexFileEntry:
    """An entry in an index file, representing a data file to load."""

    path: pathlib.Path
    wait_for_completion: bool = False
    # File name as listed in the index; cached copies are named by URL hash.
    source_name: Optional[str] = None
    # Listed under cloud_files: loaded only when the server is DataHub Cloud.
    requires_cloud: bool = False

    @property
    def display_name(self) -> str:
        return self.source_name or self.path.name

    @property
    def markers(self) -> str:
        """Flags shown after the file name in progress and dry-run output."""
        return ("  [wait_for_completion]" if self.wait_for_completion else "") + (
            "  [DataHub Cloud only]" if self.requires_cloud else ""
        )


@dataclass
class IndexItem:
    path: str
    wait_for_completion: bool
    requires_cloud: bool


def _parse_index_item(item: object, requires_cloud: bool) -> Optional[IndexItem]:
    """An index entry: a file name, or an object with path and wait_for_completion."""
    if isinstance(item, str):
        return IndexItem(item, wait_for_completion=False, requires_cloud=requires_cloud)
    if isinstance(item, dict) and isinstance(item.get("path"), str):
        return IndexItem(
            item["path"],
            wait_for_completion=bool(item.get("wait_for_completion", False)),
            requires_cloud=requires_cloud,
        )
    return None


class ServerKind(StrEnum):
    """What the target server is, for deciding whether Cloud-only files load."""

    CLOUD = "DataHub Cloud"
    OPEN_SOURCE = "DataHub open source"
    UNKNOWN = "unknown"


@dataclass
class FileSelection:
    """The files of a pack that load on a server, and the Cloud-only ones that do not."""

    load: List[IndexFileEntry]
    skipped: List[IndexFileEntry]


def select_files_for_server(
    entries: Sequence[IndexFileEntry], kind: ServerKind
) -> FileSelection:
    """Cloud-only files load only on DataHub Cloud.

    When the kind is unknown they are skipped: the base files are written to
    load on either kind of server, the Cloud-only ones are not.
    """
    if kind == ServerKind.CLOUD:
        return FileSelection(load=list(entries), skipped=[])
    return FileSelection(
        load=[e for e in entries if not e.requires_cloud],
        skipped=[e for e in entries if e.requires_cloud],
    )


def skip_reason(kind: ServerKind) -> str:
    if kind == ServerKind.UNKNOWN:
        return "the CLI could not tell whether the server is DataHub Cloud"
    return f"the server is {kind.value}"


def _report_skipped_files(skipped: Sequence[IndexFileEntry], kind: ServerKind) -> None:
    for entry in skipped:
        click.echo(
            f"Skipping {entry.display_name}: it is for DataHub Cloud only and "
            f"{skip_reason(kind)}."
        )


def server_kind_line(kind: ServerKind, server: str) -> str:
    """The one line that names the target server's kind."""
    return f"Target server: {kind.value} ({server})."


def detect_server_kind(client_config: DatahubClientConfig) -> ServerKind:
    """Whether the server is DataHub Cloud, from its /config endpoint."""
    try:
        is_cloud = DataHubGraph(client_config).server_config.is_datahub_cloud
    except Exception:
        logger.debug("Could not read the server config", exc_info=True)
        return ServerKind.UNKNOWN
    return ServerKind.CLOUD if is_cloud else ServerKind.OPEN_SOURCE


@dataclass
class ResolvedIndex:
    """The data files resolved from a pack file."""

    entries: List[IndexFileEntry]
    # URLs of listed data files that could not be fetched and were skipped.
    failed_urls: List[str]


def _file_url_path(url: str) -> pathlib.Path:
    """The local path of a file:// URL, with percent-escapes decoded."""
    return pathlib.Path(url2pathname(urlparse(url).path))


def _fetch_url_to_path(url: str, dest: pathlib.Path) -> None:
    """Fetch a URL (http or file://) and write to dest path.

    Writes to a temporary file and moves it into place only when the fetch
    completes, so a failed fetch leaves any existing file at dest unchanged.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    parsed = urlparse(url)

    if parsed.scheme == "file":
        local_path = _file_url_path(url)
        if not local_path.exists():
            raise click.ClickException(f"Local file not found: {local_path}")

    fd, tmp_name = tempfile.mkstemp(dir=dest.parent, prefix=f".{dest.name}.")
    tmp_path = pathlib.Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as f:
            if parsed.scheme == "file":
                with open(local_path, "rb") as src:
                    shutil.copyfileobj(src, f)
            else:
                _stream_url_to_file(url, f)
        os.replace(tmp_path, dest)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _stream_url_to_file(url: str, f: BinaryIO) -> None:
    with _build_fetch_session() as session:
        response = session.get(url, stream=True, timeout=120)
        response.raise_for_status()

        content_length = response.headers.get("content-length")
        total = int(content_length) if content_length else None

        if total:
            with click.progressbar(length=total, label="Downloading") as bar:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)
                    bar.update(len(chunk))
        else:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)


def _cached_index_version(pack: DataPackInfo) -> Optional[str]:
    """Read the cached index version for a pack, if any."""
    version_path = pathlib.Path(CACHE_DIR) / f"{_cache_key(pack.url)}.version"
    if version_path.exists():
        return version_path.read_text().strip()
    return None


def _save_index_version(pack: DataPackInfo, version: object) -> None:
    """Save the index version for a pack.

    Index versions may be JSON numbers; they are stored and compared as strings.
    """
    version_path = pathlib.Path(CACHE_DIR) / f"{_cache_key(pack.url)}.version"
    version_path.parent.mkdir(parents=True, exist_ok=True)
    version_path.write_text(str(version))


def _is_index_url(url: str) -> bool:
    """Check if a URL points to an index file by convention."""
    path = urlparse(url).path
    return path.endswith("/index.json")


def cached_index_items(pack: DataPackInfo) -> Optional[List[IndexItem]]:
    """The data files the cached index of a pack lists, or None if not cached."""
    cache_path = _cached_path(pack)
    if not cache_path.exists():
        return None
    try:
        with open(cache_path) as f:
            content = json.load(f)
    except (json.JSONDecodeError, OSError):
        return None
    if not isinstance(content, dict):
        return None
    # Malformed entries are skipped here; resolving the index for a load
    # rejects them with a message.
    items: List[IndexItem] = []
    for key, requires_cloud in (("files", False), (CLOUD_FILES_FIELD, True)):
        listed = content.get(key)
        if isinstance(listed, list):
            for item in listed:
                parsed = _parse_index_item(item, requires_cloud=requires_cloud)
                if parsed is not None:
                    items.append(parsed)
    return items


def _fetch_index_version(pack: DataPackInfo) -> tuple[bool, Optional[str]]:
    """Fetch the remote index file and return (success, version).

    Returns:
        (True, version_string) if fetched and version field exists.
        (True, None) if fetched but no version field in the index.
        (False, None) if the fetch itself failed (network error, etc.).
    """
    try:
        parsed = urlparse(pack.url)
        if parsed.scheme == "file":
            with open(_file_url_path(pack.url)) as f:
                content = json.load(f)
        else:
            response = requests.get(pack.url, timeout=30)
            response.raise_for_status()
            content = response.json()
        if isinstance(content, dict):
            version = content.get("version")
            return True, None if version is None else str(version)
        return True, None
    except Exception:
        logger.debug("Failed to check remote index version", exc_info=True)
        return False, None


def download_pack(pack: DataPackInfo, no_cache: bool = False) -> List[IndexFileEntry]:
    """Download a data pack file, using local cache when available.

    For index-based packs (URL ends with index.json), always fetches the
    index to check the version field. If the version matches the cached
    version, uses cached data files. Otherwise re-downloads everything.

    Args:
        pack: The data pack to download.
        no_cache: If True, force re-download even if cached.

    Returns:
        List of IndexFileEntry objects for the pack's data files.

    Raises:
        click.ClickException: On download failure or SHA256 mismatch.
    """
    cache_path = _cached_path(pack)

    if not no_cache and cache_path.exists():
        # For index-based packs, check remote version before using cache
        if _is_index_url(pack.url):
            fetch_ok, remote_version = _fetch_index_version(pack)
            cached_version = _cached_index_version(pack)
            if not fetch_ok:
                # Network error — use cache as fallback
                click.echo("Using cached pack (could not reach remote).")
                return _resolve_index_file(cache_path, pack, no_cache=False).entries
            elif remote_version and cached_version and remote_version == cached_version:
                click.echo(f"Using cached pack (version {cached_version}).")
                return _resolve_index_file(cache_path, pack, no_cache=False).entries
            elif remote_version and cached_version:
                click.echo(
                    f"Pack updated ({cached_version} -> {remote_version}), "
                    "re-downloading..."
                )
                # Fall through to re-download
            else:
                # No version field or no cached version — always re-download
                pass

        # For non-index packs, verify checksum if available
        elif pack.sha256:
            actual = _sha256_file(cache_path)
            if actual == pack.sha256:
                click.echo(f"Using cached pack: {cache_path}")
                return _resolve_index_file(cache_path, pack, no_cache=False).entries
            else:
                click.echo("Cached file checksum mismatch, re-downloading...")
        else:
            click.echo(f"Using cached pack: {cache_path}")
            return _resolve_index_file(cache_path, pack, no_cache=False).entries

    # Download the pack URL
    click.echo(f"Downloading data pack '{pack.name}' from {pack.url}")
    try:
        _fetch_url_to_path(pack.url, cache_path)
    except requests.RequestException as e:
        raise click.ClickException(f"Failed to download data pack: {e}") from e

    # Verify SHA256
    if pack.sha256:
        actual = _sha256_file(cache_path)
        if actual != pack.sha256:
            cache_path.unlink(missing_ok=True)
            raise click.ClickException(
                f"SHA256 mismatch for '{pack.name}'!\n"
                f"  Expected: {pack.sha256}\n"
                f"  Actual:   {actual}\n"
                "The downloaded file may be corrupted or tampered with."
            )
        click.echo("SHA256 verified.")

    # The pack file was just re-downloaded, so its data files may have changed
    # under the same names. Refetch them rather than reusing cached copies.
    resolved = _resolve_index_file(cache_path, pack, no_cache=True)

    # Record the new version only when every data file was refetched. Otherwise
    # the next load would treat the pack as current and skip the missing files.
    if resolved.failed_urls:
        click.echo(
            f"Warning: {len(resolved.failed_urls)} data file(s) could not be "
            "fetched. The next load will try them again."
        )
        return resolved.entries
    try:
        with open(cache_path) as f:
            content = json.load(f)
        if isinstance(content, dict) and "version" in content:
            _save_index_version(pack, content["version"])
    except (json.JSONDecodeError, OSError):
        pass

    return resolved.entries


def _resolve_index_file(
    cache_path: pathlib.Path,
    pack: DataPackInfo,
    no_cache: bool,
) -> ResolvedIndex:
    """If the downloaded file is an index, fetch listed files and return entries.

    Index files are JSON objects with a "files" key. Each entry can be a
    string (filename) or an object with "path" and optional "wait_for_completion".
    Data files (JSON arrays) return a single entry.

    Returns one IndexFileEntry per file to load, plus the URLs of listed
    files that could not be fetched.
    """
    try:
        with open(cache_path) as f:
            content = json.load(f)
    except (json.JSONDecodeError, OSError):
        return ResolvedIndex(entries=[IndexFileEntry(path=cache_path)], failed_urls=[])

    if isinstance(content, list):
        return ResolvedIndex(entries=[IndexFileEntry(path=cache_path)], failed_urls=[])

    if not isinstance(content, dict) or "files" not in content:
        return ResolvedIndex(entries=[IndexFileEntry(path=cache_path)], failed_urls=[])

    if content.get(PARTIAL_FIELD) is True:
        click.echo(
            "Warning: this pack was published with --allow-partial, so some "
            "entities or aspects failed to export and are missing from it."
        )
    file_list = content["files"]
    cloud_list = content.get(CLOUD_FILES_FIELD) or []
    if not isinstance(file_list, list) or not isinstance(cloud_list, list):
        raise click.ClickException(
            f"The index of pack '{pack.name}' is invalid: 'files' and "
            f"'{CLOUD_FILES_FIELD}' must be lists."
        )
    if not file_list and not cloud_list:
        return ResolvedIndex(entries=[IndexFileEntry(path=cache_path)], failed_urls=[])

    items: List[IndexItem] = []
    malformed: List[str] = []
    for listed, requires_cloud in ((file_list, False), (cloud_list, True)):
        for item in listed:
            parsed = _parse_index_item(item, requires_cloud=requires_cloud)
            if parsed is None:
                malformed.append(json.dumps(item))
            else:
                items.append(parsed)
    if malformed:
        raise click.ClickException(
            f"The index of pack '{pack.name}' has entries that are neither a file "
            "name nor an object with a string 'path': "
            f"{', '.join(malformed)}."
        )
    duplicates = sorted(
        name for name, n in Counter(i.path for i in items).items() if n > 1
    )
    if duplicates:
        raise click.ClickException(
            f"The index of pack '{pack.name}' lists {', '.join(duplicates)} more "
            "than once (in 'files' and/or "
            f"'{CLOUD_FILES_FIELD}'). List each data file once."
        )

    base_url = pack.url.rsplit("/", 1)[0]
    cloud_count = sum(1 for i in items if i.requires_cloud)
    click.echo(
        f"Index file detected with {len(items)} data files"
        + (f" ({cloud_count} for DataHub Cloud only)." if cloud_count else ".")
    )

    entries: List[IndexFileEntry] = []
    failed_urls: List[str] = []
    for item in items:
        filename = item.path
        file_url = f"{base_url}/{filename}"
        cached = pathlib.Path(CACHE_DIR) / f"{_cache_key(file_url)}.json"
        entry = IndexFileEntry(
            path=cached,
            wait_for_completion=item.wait_for_completion,
            source_name=filename,
            requires_cloud=item.requires_cloud,
        )

        if not no_cache and cached.exists():
            entries.append(entry)
            continue

        click.echo(f"  Fetching {filename}{entry.markers}...")
        try:
            _fetch_url_to_path(file_url, cached)
            entries.append(entry)
        except Exception as e:
            logger.debug("Failed to fetch %s", file_url, exc_info=True)
            failed_urls.append(file_url)
            # A failed fetch leaves any cached copy intact, so loading it is
            # better than silently dropping the file from the load.
            if cached.exists():
                click.echo(
                    f"Warning: could not fetch {filename} ({e}). "
                    "Loading the previously cached copy."
                )
                entries.append(entry)
            else:
                click.echo(f"Warning: could not fetch {filename} ({e}). Skipping it.")

    click.echo(f"Resolved {len(entries)} data files from index.")
    if not entries:
        raise click.ClickException(
            f"Failed to download any data files for pack '{pack.name}'. "
            "Check the URLs and your network connection."
        )
    return ResolvedIndex(entries=entries, failed_urls=failed_urls)


def check_trust(
    pack: DataPackInfo,
    trust_community: bool = False,
    trust_custom: bool = False,
) -> None:
    """Check trust tier and raise if not authorized.

    Args:
        pack: The data pack to check.
        trust_community: If True, allow community packs without prompting.
        trust_custom: If True, allow custom/unverified packs without prompting.

    Raises:
        click.ClickException: If the trust tier is not authorized.
    """
    if pack.trust == TrustTier.VERIFIED:
        return

    if pack.trust == TrustTier.COMMUNITY and not trust_community:
        raise click.ClickException(
            f"'{pack.name}' is a community-contributed data pack.\n"
            "Community packs are not verified by the DataHub project.\n"
            "Use --trust-community to proceed."
        )

    if pack.trust == TrustTier.CUSTOM and not trust_custom:
        raise click.ClickException(
            "Loading from an unverified URL.\n"
            "Custom data packs are not in the registry and have no checksum.\n"
            "Use --trust-custom to proceed."
        )


def check_version_compatibility(
    pack: DataPackInfo,
    force: bool = False,
) -> None:
    """Check if the data pack is compatible with the running server.

    Raises:
        click.ClickException: If the server version is below the minimum required.
    """
    if not pack.min_server_version and not pack.min_cloud_version:
        return

    try:
        client_config = _resolve_datapack_client_config()

        graph = DataHubGraph(client_config)
        server_config = graph.server_config
    except Exception as e:
        if force:
            click.echo(
                "Warning: Could not connect to server to check version compatibility."
            )
            return
        raise click.ClickException(
            "Could not connect to DataHub server to check version compatibility.\n"
            "Use --force to skip version checking."
        ) from e

    rest_config = server_config
    is_cloud = rest_config.is_datahub_cloud

    min_version = pack.min_cloud_version if is_cloud else pack.min_server_version
    if not min_version:
        return

    # Parse the minimum version
    parts = re.match(r"(\d+)\.(\d+)\.(\d+)", min_version)
    if not parts:
        logger.warning("Could not parse min version '%s', skipping check", min_version)
        return

    major, minor, patch = int(parts.group(1)), int(parts.group(2)), int(parts.group(3))

    if not rest_config.is_version_at_least(major, minor, patch):
        server_ver = rest_config.service_version or "unknown"
        platform = "Acryl Cloud" if is_cloud else "DataHub OSS"
        if force:
            click.echo(
                f"Warning: {platform} server {server_ver} is below "
                f"minimum required {min_version} for pack '{pack.name}'."
            )
        else:
            raise click.ClickException(
                f"Pack '{pack.name}' requires {platform} >= {min_version}, "
                f"but server is {server_ver}.\n"
                "Use --force to override this check."
            )


def _generate_run_id(pack_name: str) -> str:
    """Generate a deterministic run ID for a data pack load."""
    epoch_ms = int(time.time() * 1000)
    return f"datapack-{pack_name}-{epoch_ms}"


def _load_record_path(pack_name: str) -> pathlib.Path:
    return pathlib.Path(LOADS_DIR) / f"{pack_name}.json"


def _normalize_server(server: str) -> str:
    return server.rstrip("/")


def _runs_on_server(run: RecordedRun, server: str) -> bool:
    # Runs recorded before the server was tracked are assumed to belong to the
    # server in use, which is what older CLIs did.
    return run.server is None or _normalize_server(run.server) == _normalize_server(
        server
    )


def _recorded_on_server(run: RecordedRun, server: str) -> bool:
    """Whether the run is known to have loaded into this server."""
    return run.server is not None and _normalize_server(
        run.server
    ) == _normalize_server(server)


# What msvcrt.locking raises when the byte is still locked after its retries.
_LOCK_CONTENTION_ERRNOS = frozenset({errno.EACCES, errno.EDEADLK})


@contextlib.contextmanager
def _load_record_lock(pack_name: str) -> Iterator[None]:
    """Hold an exclusive lock on the pack's load record across processes.

    Every read-modify-write of the record runs under it, so a load and an
    unload of the same pack, or two loads into different servers, cannot drop
    each other's runs.
    """
    path = _load_record_path(pack_name)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path.with_name(f"{path.name}.lock"), "a+b") as handle:
        if sys.platform == "win32":
            import msvcrt

            handle.seek(0)
            # LK_LOCK gives up after ten one-second retries; keep waiting while
            # another process holds the lock, and fail on any other error.
            while True:
                try:
                    msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
                    break
                except OSError as e:
                    if e.errno not in _LOCK_CONTENTION_ERRNOS:
                        raise
            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)


def _run_to_reload(pack_name: str, server: str) -> Optional[RecordedRun]:
    """The newest recorded run of the pack on this server, for a reload to reuse.

    A reload must write under the same run ID. When GMS receives an aspect
    identical to the stored one, it moves the stored row's runId to the new
    run but emits no change log, so the system-metadata index that rollback
    searches keeps the old run ID. Rolling back the new run then misses those
    rows, and rolling back the old run finds them but skips them because the
    row now names the new run. Keys keep the first run's ID, so the entity
    is not owned by either run and a hard rollback keeps it.

    A run recorded without a server is not reused: it may belong to another
    server, and reusing it would relabel it with this one. It stays recorded,
    so an unload here still rolls it back with the new run.
    """
    record = get_load_record(pack_name)
    if record is None:
        return None
    return next(
        (run for run in record.all_runs if _recorded_on_server(run, server)), None
    )


def save_load_record(
    pack: DataPackInfo,
    run_id: str,
    *,
    status: LoadStatus = LoadStatus.COMPLETE,
    server: Optional[str] = None,
    loaded_at: Optional[str] = None,
    renamed_properties: Optional[Dict[str, str]] = None,
) -> None:
    """Record a load run of a pack for unload support.

    The record is re-read and rewritten under the pack's record lock and its
    other runs are kept, so a reload, a load into another server or an unload
    running at the same time does not drop runs that are still in DataHub. A
    record that cannot be read is moved aside rather than overwritten.
    """
    run = RecordedRun(
        run_id=run_id,
        server=_normalize_server(server) if server else None,
        status=status,
        loaded_at=loaded_at or datetime.now(timezone.utc).isoformat(),
        renamed_properties=dict(renamed_properties or {}),
    )
    path = _load_record_path(pack.name)
    with _load_record_lock(pack.name):
        try:
            existing = _read_load_record(path)
        except _UnreadableLoadRecordError:
            _set_aside_unreadable_record(path)
            existing = None
        if existing is not None:
            _keep_newer_record_copy(path)
        others = (
            [r for r in existing.all_runs if r.run_id != run_id] if existing else []
        )
        _write_load_record(
            _record_from_runs(pack.name, pack.url, pack.sha256, [run, *others])
        )


def _record_from_runs(
    pack_name: str,
    pack_url: str,
    pack_sha256: Optional[str],
    runs: Sequence[RecordedRun],
) -> LoadRecord:
    """A record whose newest run is runs[0]. Duplicate run IDs are dropped."""
    unique: List[RecordedRun] = []
    seen: Set[str] = set()
    for run in runs:
        if run.run_id not in seen:
            seen.add(run.run_id)
            unique.append(run)
    latest = unique[0]
    return LoadRecord(
        pack_name=pack_name,
        run_id=latest.run_id,
        loaded_at=latest.loaded_at or datetime.now(timezone.utc).isoformat(),
        pack_url=pack_url,
        pack_sha256=pack_sha256,
        status=latest.status,
        server=latest.server,
        renamed_properties=latest.renamed_properties,
        previous_runs=unique[1:],
    )


def _write_load_record(record: LoadRecord) -> None:
    path = _load_record_path(record.pack_name)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Replace atomically: a torn record would make a partial load impossible
    # to unload.
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(record.model_dump(mode="json"), f, indent=2)
        os.replace(tmp_name, path)
    except BaseException:
        pathlib.Path(tmp_name).unlink(missing_ok=True)
        raise
    logger.debug("Load record saved to %s", path)


# An unreadable record is renamed to <pack>.json.corrupt-<UTC time>.
_SET_ASIDE_INFIX = ".corrupt-"


class _UnreadableLoadRecordError(Exception):
    """A load record exists but cannot be parsed, e.g. one a newer CLI wrote."""


def _read_load_record(path: pathlib.Path) -> Optional[LoadRecord]:
    """The record at path, or None when there is none.

    Raises:
        _UnreadableLoadRecordError: If the file exists but cannot be parsed.
        OSError: If the file cannot be read, e.g. for lack of permission; such
            a record is not corrupt, so it is never set aside.
    """
    try:
        with open(path) as f:
            data = json.load(f)
    except FileNotFoundError:
        return None
    except ValueError as e:
        raise _UnreadableLoadRecordError(str(path)) from e
    try:
        return LoadRecord.model_validate(data)
    except ValueError as e:
        # pydantic's ValidationError is a ValueError.
        raise _UnreadableLoadRecordError(str(path)) from e


def _set_aside_unreadable_record(path: pathlib.Path) -> None:
    """Move an unreadable record out of the way instead of overwriting it.

    Its runs may still be in DataHub; overwriting the file would leave no way
    to unload them.
    """
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = path.with_name(f"{path.name}{_SET_ASIDE_INFIX}{stamp}")
    try:
        os.replace(path, target)
    except FileNotFoundError:
        # Another load of the pack moved it aside first.
        return
    logger.warning(
        "Load record %s could not be read (it may have been written by a newer "
        "DataHub CLI). Moved it to %s so the runs it lists are not lost; unload "
        "them with a CLI that can read it.",
        path,
        target,
    )


# A record a newer CLI wrote is copied to <pack>.json.newer-<UTC time> before
# this CLI rewrites it.
_NEWER_COPY_INFIX = ".newer-"


def _written_by_newer_cli(data: object) -> bool:
    """Whether a raw record has fields or statuses this CLI does not know."""
    if not isinstance(data, dict):
        return False
    known_statuses = {s.value for s in LoadStatus}

    def unknown(entry: object, model_fields: Set[str]) -> bool:
        if not isinstance(entry, dict):
            return False
        status = entry.get("status")
        return bool(entry.keys() - model_fields) or (
            isinstance(status, str) and status not in known_statuses
        )

    runs = data.get("previous_runs")
    return unknown(data, set(LoadRecord.model_fields)) or (
        isinstance(runs, list)
        and any(unknown(run, set(RecordedRun.model_fields)) for run in runs)
    )


def _keep_newer_record_copy(path: pathlib.Path) -> None:
    """Copy a record a newer CLI wrote before this CLI rewrites it.

    This CLI drops fields it does not know and stores unknown statuses as
    "unknown", so the rewrite loses what the newer CLI recorded. The copy keeps
    it. Call with the record lock held.
    """
    try:
        with open(path) as f:
            data = json.load(f)
    except (OSError, ValueError):
        return
    if not _written_by_newer_cli(data):
        return
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = path.with_name(f"{path.name}{_NEWER_COPY_INFIX}{stamp}")
    shutil.copy2(path, target)
    logger.warning(
        "Load record %s was written by a newer DataHub CLI and has details this "
        "version does not keep. Saved a copy to %s.",
        path,
        target,
    )


def get_load_record(pack_name: str) -> Optional[LoadRecord]:
    """Get the load record for a previously loaded pack.

    An unreadable record is reported and treated as missing; it is left in
    place until the next load of the pack moves it aside.
    """
    path = _load_record_path(pack_name)
    try:
        return _read_load_record(path)
    except _UnreadableLoadRecordError:
        logger.warning(
            "Load record %s could not be read; it may have been written by a "
            "newer DataHub CLI.",
            path,
            exc_info=True,
        )
        return None


def remove_load_record(pack_name: str) -> None:
    """Remove the load record after a successful unload."""
    path = _load_record_path(pack_name)
    path.unlink(missing_ok=True)


@dataclass
class _SchemaSplit:
    kept: List[object]
    # "entityType/aspectName" -> records whose aspect the server does not
    # register on an entity type it knows.
    skipped_counts: Dict[str, int]
    # entityType -> records of an entity type the server does not register.
    unknown_entity_types: Dict[str, int] = field(default_factory=dict)

    @property
    def dropped(self) -> int:
        return sum(self.skipped_counts.values()) + sum(
            self.unknown_entity_types.values()
        )


def _split_by_schema(data: List[object], specs: EntityAspectSpecs) -> _SchemaSplit:
    """Separate the records the server registers from those it would reject.

    MCE records carry no entityType; the client cannot even parse a snapshot
    of a type it does not know, so they are left to the parse check.
    """
    split = _SchemaSplit(kept=[], skipped_counts={})
    for mcp in data:
        entity_type = mcp.get("entityType") if isinstance(mcp, dict) else None
        if not isinstance(mcp, dict) or not isinstance(entity_type, str):
            split.kept.append(mcp)
            continue
        aspect_name = mcp.get("aspectName", "")
        aspects = specs.aspects_of(entity_type)
        if aspects is None:
            split.unknown_entity_types[entity_type] = (
                split.unknown_entity_types.get(entity_type, 0) + 1
            )
        elif aspect_name in aspects:
            split.kept.append(mcp)
        else:
            key = f"{entity_type}/{aspect_name}"
            split.skipped_counts[key] = split.skipped_counts.get(key, 0) + 1
    return split


def _echo_dropped(split: _SchemaSplit, indent: str) -> None:
    for entity_type, count in sorted(
        split.unknown_entity_types.items(), key=lambda x: (-x[1], x[0])
    ):
        click.echo(
            f"{indent}{entity_type} (entity type not registered on the server): {count}"
        )
    for key, count in sorted(split.skipped_counts.items(), key=lambda x: -x[1]):
        click.echo(f"{indent}{key}: {count}")


def _fetch_entity_aspect_specs(
    client_config: DatahubClientConfig,
) -> Optional[EntityAspectSpecs]:
    """The server's entity registry, used to drop aspects it cannot accept."""
    specs = DataHubGraph(client_config).get_entity_aspect_specs()
    if specs is None:
        click.echo("Could not fetch server schema -- skipping compatibility filter.")
    return specs


def _filter_by_schema(data: List[object], specs: EntityAspectSpecs) -> List[object]:
    """Drop records whose entity type or aspect the target server does not support."""
    split = _split_by_schema(data, specs)
    if not split.dropped:
        click.echo("All MCPs compatible with server schema.")
        return data

    click.echo(
        f"Filtered {split.dropped} incompatible MCPs "
        f"({len(split.kept)}/{len(data)} remaining), skipped:"
    )
    _echo_dropped(split, indent="  ")
    return split.kept


def collect_urn_refs(obj: object) -> list[str]:
    """Collect string values that are standalone URN references."""
    refs: list[str] = []
    if isinstance(obj, str) and obj.startswith("urn:li:"):
        refs.append(obj)
    elif isinstance(obj, dict):
        for v in obj.values():
            refs.extend(collect_urn_refs(v))
    elif isinstance(obj, list):
        for item in obj:
            refs.extend(collect_urn_refs(item))
    return refs


def aspect_payload(mcp: Dict[str, object]) -> object:
    """The aspect body of an MCP record, whether inline JSON or a JSON string."""
    aspect = mcp.get("aspect")
    if not isinstance(aspect, dict):
        return None
    if "json" in aspect:
        return aspect["json"]
    value = aspect.get(SERIALIZED_VALUE_FIELD)
    if (
        isinstance(value, str)
        and aspect.get(SERIALIZED_CONTENT_TYPE_FIELD) == JSON_CONTENT_TYPE
    ):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return None
    return None


def _snapshot(record: Dict[str, object]) -> Optional[Dict[str, object]]:
    """The snapshot body of an MCE record, e.g. the DatasetSnapshot object."""
    proposed = record.get(_PROPOSED_SNAPSHOT_FIELD)
    if not isinstance(proposed, dict) or len(proposed) != 1:
        return None
    body = next(iter(proposed.values()))
    return body if isinstance(body, dict) else None


def _record_urn(record: Dict[str, object]) -> Optional[str]:
    """The entity URN of an MCP or MCE record."""
    urn = record.get("entityUrn")
    if isinstance(urn, str):
        return urn
    snapshot = _snapshot(record)
    if snapshot is not None:
        snapshot_urn = snapshot.get("urn")
        if isinstance(snapshot_urn, str):
            return snapshot_urn
    return None


def _record_entity_type(record: Dict[str, object], urn: str) -> str:
    entity_type = record.get("entityType")
    if isinstance(entity_type, str) and entity_type:
        return entity_type
    parts = urn.split(":", 3)
    return parts[2] if len(parts) > 2 and parts[2] else "unknown"


def _reference_payload(record: Dict[str, object]) -> object:
    """The part of a record whose URN strings are references to other entities."""
    if _PROPOSED_SNAPSHOT_FIELD in record:
        snapshot = _snapshot(record)
        return snapshot.get("aspects") if snapshot is not None else None
    return aspect_payload(record)


@dataclass
class _ReferenceIndex:
    """URNs a pack defines and the URNs it references, built one file at a time."""

    defined: Set[str] = field(default_factory=set)
    # Referenced URN -> URNs of the entities that reference it.
    referrers: Dict[str, Set[str]] = field(default_factory=dict)
    # Structured property definitions, kept from the same pass so the rename
    # step needs no extra read of the pack. The last record per URN wins, as
    # it does on ingest.
    property_definitions: Dict[str, PackPropertyDefinition] = field(
        default_factory=dict
    )

    def add(self, records: Sequence[object]) -> None:
        for record in records:
            if not isinstance(record, dict):
                continue
            definition = pack_property_definition(record)
            if definition is not None:
                self.property_definitions[definition.urn] = definition
            urn = _record_urn(record) or ""
            if urn:
                self.defined.add(urn)
            for ref in collect_urn_refs(_reference_payload(record)):
                if ref != urn and ref not in self.defined:
                    self.referrers.setdefault(ref, set()).add(urn)
        # Drop references this file defined, so the index stays small.
        for ref in self.defined.intersection(self.referrers):
            del self.referrers[ref]

    def missing(self) -> Dict[str, Set[str]]:
        """References not defined anywhere in the pack."""
        return {
            ref: referrers
            for ref, referrers in self.referrers.items()
            if ref not in self.defined
        }


# Entity types to skip for server-side existence checks (too many, low value)
_SKIP_SERVER_CHECK_TYPES = frozenset({"schemaField"})


@dataclass
class _ServerRefCheck:
    dangling: Dict[str, Set[str]]
    resolved: int


def _resolve_refs_on_server(
    locally_missing: Dict[str, Set[str]],
    client_config: DatahubClientConfig,
) -> _ServerRefCheck:
    """Check locally-missing URNs against the server, return truly dangling ones.

    DataHubGraph has no batch existence check, so this is one request per URN.
    """
    graph = DataHubGraph(client_config)
    urns_to_check = [
        urn
        for urn in locally_missing
        if urn.split(":")[2] not in _SKIP_SERVER_CHECK_TYPES
    ]
    skipped_count = len(locally_missing) - len(urns_to_check)
    click.echo(
        f"Checking {len(urns_to_check)} references against server"
        + (
            f" (skipping {skipped_count} schemaField refs)..."
            if skipped_count
            else "..."
        )
    )

    truly_dangling: Dict[str, Set[str]] = {}
    server_resolved = 0
    for urn in urns_to_check:
        try:
            if graph.exists(urn):
                server_resolved += 1
            else:
                truly_dangling[urn] = locally_missing[urn]
        except Exception:
            truly_dangling[urn] = locally_missing[urn]

    return _ServerRefCheck(dangling=truly_dangling, resolved=server_resolved)


def _read_pack_json(path: pathlib.Path, display_name: str) -> object:
    """Parse a pack data file, naming the file in any error."""
    try:
        with open(path) as f:
            return json.load(f)
    except json.JSONDecodeError as e:
        raise click.ClickException(
            f"Data file {display_name} is not valid JSON: {e}"
        ) from e
    except OSError as e:
        raise click.ClickException(
            f"Could not read data file {display_name}: {e}"
        ) from e


def _read_pack_records(path: pathlib.Path, display_name: str) -> Optional[List[object]]:
    """Parse a pack data file. Returns None when it is not a JSON array."""
    data = _read_pack_json(path, display_name)
    return data if isinstance(data, list) else None


_MAX_PROBLEMS_SHOWN = 10


@dataclass(frozen=True)
class _RecordLocation:
    file: str
    # Zero-based position in the file, as the file source numbers records.
    index: int
    urn: str
    aspect: str

    def describe(self) -> str:
        return f"{self.file} record {self.index} ({self.urn}, {self.aspect})"


@dataclass
class _RecordProblem:
    location: _RecordLocation
    detail: str


@dataclass
class _RecordCheck:
    """What the pre-flight found in one file."""

    kept: List[object]
    # Records dropped because the server does not register their entity type
    # or aspect; None when the server schema is unknown.
    split: Optional[_SchemaSplit]
    # Kept records that reference a URN of an entity type the server lacks.
    unregistered_references: List[_RecordProblem]
    # Records the CLI cannot parse into its metadata model.
    parse_failures: List[_RecordProblem]
    # Records sent as written although the CLI cannot validate them (only in
    # Cloud-only files).
    unvalidated: List[_RecordProblem] = field(default_factory=list)
    # Records with a field the CLI's model lacks; detail is the field path.
    unmodeled_fields: List[_RecordProblem] = field(default_factory=list)


def _record_location(record: object, index: int, file: str) -> _RecordLocation:
    if not isinstance(record, dict):
        return _RecordLocation(file, index, "?", "?")
    urn = _record_urn(record) or "?"
    aspect = record.get("aspectName")
    if not isinstance(aspect, str):
        aspect = "snapshot" if _PROPOSED_SNAPSHOT_FIELD in record else "?"
    return _RecordLocation(file, index, urn, aspect)


_ENTITY_TYPE_ENTITY = "entityType"
_ENTITY_TYPE_URN_PREFIX = "urn:li:entityType:datahub."


def _urn_entity_type(urn: str) -> Optional[str]:
    parts = urn.split(":", 3)
    return parts[2] if len(parts) == 4 and parts[2] else None


def reference_entity_types(urn: str) -> List[str]:
    """The entity types the server must register for a reference to urn.

    That is the URN's own type and, for an entity type's own entity such as
    urn:li:entityType:datahub.dataset, the type it names: the server derives
    one entityType entity per registered type, so a reference to an
    unregistered type's entity (for example in a structured property's
    entityTypes) fails the same way.
    """
    entity_type = _urn_entity_type(urn)
    if entity_type is None:
        return []
    if entity_type == _ENTITY_TYPE_ENTITY and urn.startswith(_ENTITY_TYPE_URN_PREFIX):
        return [entity_type, urn[len(_ENTITY_TYPE_URN_PREFIX) :]]
    return [entity_type]


def _unregistered_reference(
    record: Dict[str, object], specs: EntityAspectSpecs
) -> Optional[str]:
    """The first URN the record references whose entity type the server lacks.

    Every standalone URN string counts, typed or not: GMS rejects the whole
    aspect for a typed URN field of an unregistered type, and a pack cannot
    tell typed fields from free-text ones without the server's full schema.
    """
    for ref in collect_urn_refs(_reference_payload(record)):
        if any(specs.aspects_of(t) is None for t in reference_entity_types(ref)):
            return ref
    return None


def _enum_mismatches(schema: avro.schema.Schema, value: object, path: str) -> List[str]:
    """Enum values in value that the CLI's schema does not define.

    This is how a record written by a newer or DataHub Cloud model usually
    fails to parse, so naming the value makes the parse error actionable.
    """
    kind = schema.type
    if kind == "enum":
        assert isinstance(schema, avro.schema.EnumSchema)
        if isinstance(value, str) and value not in schema.symbols:
            return [
                f"{path or '/'}: {value!r} is not a value of {schema.name} "
                "that this CLI knows"
            ]
    elif kind == "record" and isinstance(value, dict):
        assert isinstance(schema, avro.schema.RecordSchema)
        return [
            m
            for f in schema.fields
            if f.name in value
            for m in _enum_mismatches(f.type, value[f.name], f"{path}/{f.name}")
        ]
    elif kind == "array" and isinstance(value, list):
        assert isinstance(schema, avro.schema.ArraySchema)
        return [
            m
            for i, item in enumerate(value)
            for m in _enum_mismatches(schema.items, item, f"{path}/{i}")
        ]
    elif kind == "map" and isinstance(value, dict):
        assert isinstance(schema, avro.schema.MapSchema)
        return [
            m
            for key, item in value.items()
            for m in _enum_mismatches(schema.values, item, f"{path}/{key}")
        ]
    elif kind == "union":
        assert isinstance(schema, avro.schema.UnionSchema)
        branches = [b for b in schema.schemas if b.type != "null"]
        # Only an optional field (null or one type) maps unambiguously.
        if len(branches) == 1:
            return _enum_mismatches(branches[0], value, path)
    return []


@dataclass
class _ParseResult:
    # Why the CLI's model cannot represent the record, if it cannot.
    failure: Optional[str] = None
    # The first field the CLI's model does not define. The record still loads:
    # records are sent as written, so the field reaches the server.
    unmodeled_field: Optional[str] = None


def _first_unmodeled_field(raw: object, typed: object, path: str) -> Optional[str]:
    """The path of the first field in raw that the typed serialization lacks."""
    if isinstance(raw, dict) and isinstance(typed, dict):
        for key, value in raw.items():
            # The typed serialization leaves out optional fields that are None.
            if value is None:
                continue
            if key not in typed:
                return f"{path}/{key}"
            found = _first_unmodeled_field(value, typed[key], f"{path}/{key}")
            if found:
                return found
    elif isinstance(raw, list) and isinstance(typed, list) and len(raw) == len(typed):
        for i, (r, t) in enumerate(zip(raw, typed, strict=True)):
            found = _first_unmodeled_field(r, t, f"{path}/{i}")
            if found:
                return found
    return None


def _parse_record(record: object) -> _ParseResult:
    """Parse a copy of the record into the CLI's model, as a validation only.

    The load sends MCP records as written (see _run_pipeline_for_file), so a
    field the model lacks is reported, not removed.
    """
    if not isinstance(record, dict):
        return _ParseResult(failure="not a JSON object")
    try:
        # The file source replaces the record's aspect while parsing.
        item = from_obj_for_file(dict(record))
    except Exception as e:
        aspect_class = ASPECT_NAME_MAP.get(str(record.get("aspectName")))
        payload = aspect_payload(record)
        if aspect_class is not None and payload is not None:
            mismatches = _enum_mismatches(aspect_class.RECORD_SCHEMA, payload, "")
            if mismatches:
                return _ParseResult(failure="; ".join(mismatches[:3]))
        message = str(e)
        if message.startswith("Failed to parse:"):
            return _ParseResult(failure="does not match this CLI's metadata model")
        return _ParseResult(
            failure=message.splitlines()[0][:300] if message else type(e).__name__
        )
    raw = aspect_payload(record)
    if isinstance(item, MetadataChangeProposalWrapper) and raw is not None:
        typed = item.to_obj(simplified_structure=True).get("aspect", {}).get("json")
        return _ParseResult(
            unmodeled_field=_first_unmodeled_field(
                pre_json_transform(raw), pre_json_transform(typed), ""
            )
        )
    return _ParseResult()


def _check_records(
    records: List[object],
    file: str,
    specs: Optional[EntityAspectSpecs],
    requires_cloud: bool = False,
) -> _RecordCheck:
    """Apply the schema downshift and check what remains, without writing.

    The checks run on the records the load would send: one dropped for an
    unregistered entity type or aspect cannot fail the load. A record the CLI
    cannot parse stops the load, except in a Cloud-only file: those files
    target a richer model than this CLI may know, load after the whole base
    pack, and their records are sent as written for the server to validate.
    """
    split = _split_by_schema(records, specs) if specs is not None else None
    kept_ids = {id(r) for r in split.kept} if split is not None else None
    check = _RecordCheck(
        kept=split.kept if split is not None else list(records),
        split=split,
        unregistered_references=[],
        parse_failures=[],
    )
    for index, record in enumerate(records):
        if kept_ids is not None and id(record) not in kept_ids:
            continue
        parsed = _parse_record(record)
        if parsed.failure is not None:
            problem = _RecordProblem(
                _record_location(record, index, file), parsed.failure
            )
            if requires_cloud:
                check.unvalidated.append(problem)
            else:
                check.parse_failures.append(problem)
        elif parsed.unmodeled_field is not None:
            check.unmodeled_fields.append(
                _RecordProblem(
                    _record_location(record, index, file), parsed.unmodeled_field
                )
            )
        if specs is not None and isinstance(record, dict):
            ref = _unregistered_reference(record, specs)
            if ref is not None:
                check.unregistered_references.append(
                    _RecordProblem(
                        _record_location(record, index, file),
                        f"references {ref}, of an entity type the server does "
                        "not register",
                    )
                )
    return check


@dataclass
class _PreflightProblems:
    unregistered_references: List[_RecordProblem] = field(default_factory=list)
    parse_failures: List[_RecordProblem] = field(default_factory=list)

    def add(self, check: _RecordCheck) -> None:
        self.unregistered_references.extend(check.unregistered_references)
        self.parse_failures.extend(check.parse_failures)

    def __bool__(self) -> bool:
        return bool(self.unregistered_references or self.parse_failures)

    def echo(self) -> None:
        for title, problems in (
            (
                "reference entity types the server does not register",
                self.unregistered_references,
            ),
            ("cannot be parsed by this CLI", self.parse_failures),
        ):
            if not problems:
                continue
            click.echo(f"{len(problems)} records {title}:", err=True)
            for problem in problems[:_MAX_PROBLEMS_SHOWN]:
                click.echo(
                    f"  {problem.location.describe()}: {problem.detail}", err=True
                )
            if len(problems) > _MAX_PROBLEMS_SHOWN:
                click.echo(
                    f"  ... and {len(problems) - _MAX_PROBLEMS_SHOWN} more", err=True
                )

    def summary(self) -> str:
        return (
            f"{len(self.unregistered_references)} records reference entity types "
            f"the server does not register and {len(self.parse_failures)} "
            "records cannot be parsed by this CLI"
        )

    def advice(self) -> str:
        return (
            "A record that needs DataHub Cloud belongs in a file listed under "
            f"'{CLOUD_FILES_FIELD}' in the pack index, which loads only on "
            "DataHub Cloud. A record this CLI cannot parse needs a newer CLI or "
            "a fix in the pack."
        )


def _echo_sent_as_written(check: _RecordCheck, file: str) -> None:
    """Report records the CLI passes through without fully modelling them."""
    if check.unmodeled_fields:
        first = check.unmodeled_fields[0]
        click.echo(
            f"{file}: {len(check.unmodeled_fields)} records carry fields this CLI "
            "does not model; they are sent as written (e.g. record "
            f"{first.location.index}, {first.location.aspect}{first.detail})."
        )
    if check.unvalidated:
        click.echo(
            f"Warning: {file}: this CLI cannot validate {len(check.unvalidated)} "
            "records of this Cloud-only file; they are sent as written and the "
            "server decides:",
            err=True,
        )
        for problem in check.unvalidated[:_MAX_PROBLEMS_SHOWN]:
            click.echo(f"  {problem.location.describe()}: {problem.detail}", err=True)


def _check_referential_integrity(
    file_entries: Sequence[IndexFileEntry],
    client_config: Optional[DatahubClientConfig] = None,
    specs: Optional[EntityAspectSpecs] = None,
    on_records_dropped: Optional[Callable[[], None]] = None,
) -> List[PackPropertyDefinition]:
    """Check the pack before anything is written: one read of each file.

    Raises when a record would make the load fail partway: a record that
    references an entity type the server does not register (GMS rejects the
    request it is sent in, with unrelated records), or one the CLI cannot
    parse. Records the server cannot store are left out, as the load drops
    them. Then warns about dangling URN references: references are resolved
    against every file in the pack, so an entity defined in one file
    satisfies references from the others, and URNs not defined anywhere in
    the pack are looked up on the server.

    Returns the pack's structured property definitions, read in the same pass.
    """
    index = _ReferenceIndex()
    problems = _PreflightProblems()
    dropped = 0
    for entry in file_entries:
        records = _read_pack_records(entry.path, entry.display_name)
        if records is None:
            continue
        check = _check_records(
            records, entry.display_name, specs, requires_cloud=entry.requires_cloud
        )
        problems.add(check)
        _echo_sent_as_written(check, entry.display_name)
        index.add(check.kept)
        if check.split is not None:
            dropped += check.split.dropped
    if dropped and on_records_dropped is not None:
        on_records_dropped()
    if problems:
        problems.echo()
        raise click.ClickException(
            "The pack cannot be loaded into this server, so nothing was written. "
            + problems.advice()
        )
    _report_references(index.missing(), client_config)
    return list(index.property_definitions.values())


def _report_references(
    locally_missing: Dict[str, Set[str]],
    client_config: Optional[DatahubClientConfig],
) -> None:
    if not locally_missing:
        return

    truly_dangling = locally_missing
    server_resolved = 0
    if client_config:
        try:
            check = _resolve_refs_on_server(locally_missing, client_config)
            truly_dangling, server_resolved = check.dangling, check.resolved
        except Exception:
            logger.debug("Could not connect to server for ref check", exc_info=True)

    if server_resolved:
        click.echo(
            f"Resolved {server_resolved}/{len(locally_missing)} references "
            "on the server."
        )

    if not truly_dangling:
        click.echo("All references resolved (pack + server).")
        return

    click.echo(
        f"Warning: {len(truly_dangling)} dangling URN references "
        "(not in pack or on server):"
    )
    for ref_urn, referrers in sorted(truly_dangling.items(), key=lambda x: -len(x[1]))[
        :10
    ]:
        click.echo(f"  {ref_urn} (referenced by {len(referrers)} entities)")


class _DatapackSinkConfig(TypedDict):
    """The datahub-rest sink config the datapack loader feeds to Pipeline.create."""

    server: str
    endpoint: str
    mode: str
    token: NotRequired[str]
    auth: NotRequired[AuthConfig]


def _build_datapack_sink_config(
    client_config: DatahubClientConfig,
) -> _DatapackSinkConfig:
    """Sink config for datapack ingest: OpenAPI endpoint with async_batch mode."""
    sink_config: _DatapackSinkConfig = {
        "server": str(client_config.server),
        "endpoint": "openapi",
        "mode": "async_batch",
    }
    if client_config.token:
        sink_config["token"] = client_config.token
    if client_config.auth:
        # Carry the OAuth token-provider config through — token and auth are
        # mutually exclusive, and dropping auth here would make the datapack
        # sink emit unauthenticated in OAuth mode.
        sink_config["auth"] = client_config.auth
    return sink_config


@contextlib.contextmanager
def _datapack_emit_mode(wait_for_completion: bool) -> Iterator[str]:
    """Set DATAHUB_EMIT_MODE for one datapack file pipeline run."""
    emit_mode = "async_wait" if wait_for_completion else "async"
    prior = os.environ.get(EMIT_MODE_ENV)
    os.environ[EMIT_MODE_ENV] = emit_mode
    try:
        yield emit_mode
    finally:
        if prior is None:
            os.environ.pop(EMIT_MODE_ENV, None)
        else:
            os.environ[EMIT_MODE_ENV] = prior


_REJECTED_URN = re.compile(r"Provided urn (urn:li:\S+?)\"? is invalid")
_UNKNOWN_ENTITY_TYPE = re.compile(r"Failed to find entity with name (\w+)")


@dataclass
class _SinkRejection:
    """One distinct error the server returned, and how many records the sink blamed."""

    message: str
    reported_records: int

    @property
    def hint(self) -> Optional[str]:
        urn = _REJECTED_URN.search(self.message)
        if urn:
            return f"rejected reference: {urn.group(1)}"
        entity_type = _UNKNOWN_ENTITY_TYPE.search(self.message)
        if entity_type:
            return f"the server does not register entity type '{entity_type.group(1)}'"
        return None


def _failure_message(failure: object) -> str:
    """The server's message from one sink failure report, on one line."""
    message: object = failure
    if isinstance(failure, dict):
        info = failure.get("info")
        message = (
            info.get("message") if isinstance(info, dict) else None
        ) or failure.get("error", failure)
    return " ".join(str(message).split())


def summarize_sink_failures(failures: Sequence[object]) -> List[_SinkRejection]:
    """Distinct server errors among the sink's failure reports, most reported first.

    The report keeps only a sample of the failures, so each sampled error is
    credited with its share of the total.
    """
    sampled = list(failures)
    if not sampled:
        return []
    counts = Counter(_failure_message(f) for f in sampled)
    scale = len(failures) / len(sampled)
    return [
        _SinkRejection(message, round(count * scale))
        for message, count in counts.most_common()
    ]


def _report_sink_rejections(failures: Sequence[object], display_name: str) -> None:
    """Explain server rejections of one file without blaming unrelated records.

    In async_batch mode the sink sends up to 100 records as one batch, which
    the emitter splits into one request per entity type and sends in turn.
    The first rejected request ends the batch with one error, and the sink
    reports that error against every record of the batch. The failure list the
    pipeline prints therefore names records that have nothing to do with it.
    """
    rejections = summarize_sink_failures(failures)
    if not rejections:
        return
    click.echo(
        f"\nThe server rejected records of {display_name}. The sink reports "
        f"{len(failures)} failed records, but it blames every record of a "
        "rejected request batch, so most of the records named above are not "
        "the cause. Distinct server errors:",
        err=True,
    )
    for rejection in rejections:
        click.echo(
            f"  {rejection.message} (reported for ~{rejection.reported_records} "
            "records)",
            err=True,
        )
        if rejection.hint:
            click.echo(f"    {rejection.hint}", err=True)
    click.echo(
        "  In each rejected batch, requests sent before the rejected one were "
        "written; the rejected request and the rest of the batch were not.",
        err=True,
    )


# Primary-store states of a trace status that mean the record is stored.
_TRACE_WRITTEN_STATES = frozenset({"ACTIVE_STATE", "HISTORIC_STATE", "NO_OP"})
# How long a load reads records back when the server stored them but could not
# confirm the search index in time.
CONFIRM_WRITTEN_TIMEOUT_S = 60.0
_CONFIRM_POLL_S = 2.0


def _stored_but_search_unconfirmed(failure: object) -> bool:
    """A sink failure whose trace says the primary store holds the record and the
    search index only reported the lag error ("processed past the offset").

    Any other search error is a real failure and still fails the load."""
    info = failure.get("info") if isinstance(failure, dict) else None
    if not isinstance(info, dict):
        return False
    primary = info.get("primaryStorage")
    search = info.get("searchStorage")
    return (
        isinstance(primary, dict)
        and isinstance(search, dict)
        and primary.get("writeStatus") in _TRACE_WRITTEN_STATES
        and search.get("writeStatus") == "ERROR"
        and str(search.get("writeMessage") or "").startswith(
            TRACE_SEARCH_PROCESSED_PAST_MESSAGE
        )
    )


def _payload_contains(sent: object, stored: object) -> bool:
    """Whether everything the pack sent is in what the server returns.

    The server may add fields (defaults, server-written values); it must not
    lose or change any sent value. Lists are compared element by element, in
    order first and then as a multiset.
    """
    if isinstance(sent, dict):
        return isinstance(stored, dict) and all(
            k in stored and _payload_contains(v, stored[k])
            for k, v in sent.items()
            if v is not None
        )
    if isinstance(sent, list):
        if not isinstance(stored, list) or len(sent) != len(stored):
            return False
        if all(_payload_contains(a, b) for a, b in zip(sent, stored, strict=True)):
            return True
        remaining = list(stored)
        for item in sent:
            match = next((x for x in remaining if _payload_contains(item, x)), None)
            if match is None:
                return False
            remaining.remove(match)
        return True
    if isinstance(sent, bool) or isinstance(stored, bool):
        return type(sent) is type(stored) and sent == stored
    if isinstance(sent, (int, float)) and isinstance(stored, (int, float)):
        return float(sent) == float(stored)
    return sent == stored


class RawEntityReader(Protocol):
    """The part of DataHubGraph that confirm_records_written reads with."""

    def get_entity_raw(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> Mapping[str, object]: ...


def confirm_records_written(
    file_path: pathlib.Path,
    graph: RawEntityReader,
    timeout_s: float = CONFIRM_WRITTEN_TIMEOUT_S,
) -> List[str]:
    """Read every record of a file back from the server, retrying until timeout_s.

    Returns the records that could not be confirmed, as "<urn> <aspect>". A
    record counts as confirmed when its aspect is stored with every value the
    pack sent. Timeseries values and MCE snapshots cannot be read back one by
    one, so they are never confirmed this way. Each record is read at least
    once, even with timeout_s=0.
    """
    with open(file_path) as f:
        records = json.load(f)
    if not isinstance(records, list):
        # Nothing here can be read back, so nothing counts as confirmed.
        return [f"{file_path.name} (not a list of records)"]
    pending: List[Dict[str, object]] = []
    unconfirmable: List[str] = []
    for record in records:
        if not isinstance(record, dict) or not isinstance(record.get("entityUrn"), str):
            unconfirmable.append("a record without entityUrn (MCE snapshot)")
            continue
        aspect_name = record.get("aspectName")
        aspect_class = ASPECT_NAME_MAP.get(str(aspect_name))
        if aspect_class is not None and aspect_class.get_aspect_type() == "timeseries":
            unconfirmable.append(f"{record['entityUrn']} {aspect_name} (timeseries)")
            continue
        pending.append(record)
    deadline = time.monotonic() + timeout_s
    first_round = True
    while True:
        still: List[Dict[str, object]] = []
        for i, record in enumerate(pending):
            # Every record is read at least once; after that, a round over a
            # large file stops at the deadline instead of running past it.
            if not first_round and time.monotonic() >= deadline:
                still.extend(pending[i:])
                break
            urn, aspect_name = str(record["entityUrn"]), str(record["aspectName"])
            try:
                body = graph.get_entity_raw(urn, aspects=[aspect_name])
            except Exception:
                logger.debug(
                    "Reading %s %s back failed", urn, aspect_name, exc_info=True
                )
                still.append(record)
                continue
            stored_aspects = body.get("aspects")
            entry = (
                stored_aspects.get(aspect_name)
                if isinstance(stored_aspects, dict)
                else None
            )
            stored = entry.get("value") if isinstance(entry, dict) else None
            if stored is None or not _payload_contains(
                # Both in Rest.li shape: the server names union arms
                # com.linkedin.X, the model com.linkedin.pegasus2avro.X.
                pre_json_transform(aspect_payload(record)),
                pre_json_transform(stored),
            ):
                still.append(record)
        pending = still
        first_round = False
        if not pending or time.monotonic() >= deadline:
            break
        time.sleep(_CONFIRM_POLL_S)
    return unconfirmable + [f"{r['entityUrn']} {r['aspectName']}" for r in pending]


def _run_pipeline_for_file(
    file_path: pathlib.Path,
    run_id: str,
    sink_config: _DatapackSinkConfig,
    wait_for_completion: bool = False,
    display_name: Optional[str] = None,
    confirm_written: Optional[Callable[[pathlib.Path], List[str]]] = None,
) -> None:
    """Run an ingestion pipeline for a single data file.

    For a waited file, when every failure the sink reports is a record the
    server stored but whose search index it could not confirm, the records of
    the file are read back with ``confirm_written``. If all of them are on the
    server, the load continues with a warning; otherwise it fails as before.
    """
    pipeline_config = {
        "run_id": run_id,
        "source": {
            "type": "file",
            # Send MCP records exactly as written: parsing them into the SDK's
            # classes would drop fields this CLI's model does not define. The
            # pre-flight check has already parsed a copy of each record.
            "config": {"path": str(file_path), "parse_aspects": False},
        },
        "sink": {
            "type": "datahub-rest",
            "config": sink_config,
        },
    }
    with _datapack_emit_mode(wait_for_completion) as emit_mode:
        if wait_for_completion:
            click.echo(f"  Using OpenAPI async_batch with emit mode {emit_mode}")
        # report_to=None disables the CLI ingestion-run reporter for these internal
        # per-file pipelines. Without it, each "file" pipeline would register itself
        # as a standalone "[CLI] file" ingestion source in the UI. The outer
        # demo-data source / datapack-load command owns the run's provenance.
        pipeline = Pipeline.create(pipeline_config, report_to=None)
        pipeline.run()
        pipeline.pretty_print_summary()
        name = display_name or file_path.name
        failures = pipeline.sink.get_report().failures
        if (
            wait_for_completion
            and confirm_written is not None
            and failures
            # Past its limit the report keeps only a sample of failures, so a
            # real search error could be among those it dropped.
            and not failures.sampled
            and not pipeline.source.get_report().failures
            and all(_stored_but_search_unconfirmed(f) for f in failures)
        ):
            click.echo(
                f"\nThe server stored the records of {name} but did not confirm "
                "their search index in time. Reading them back to confirm..."
            )
            unconfirmed = confirm_written(file_path)
            if not unconfirmed:
                click.echo(
                    f"Warning: every record of {name} is stored on the server; "
                    "search and browse may show them a little later."
                )
                return
            click.echo(
                f"{len(unconfirmed)} records of {name} could not be confirmed on "
                f"the server, e.g. {unconfirmed[0]}.",
                err=True,
            )
        _report_sink_rejections(failures, name)
        pipeline.raise_from_status()


def _can_fallback_to_quickstart_gms() -> bool:
    """True only when nothing is configured — not OAuth or DATAHUB_SKIP_CONFIG."""
    if get_skip_config():
        return False
    if build_auth_config_from_env() is not None:
        return False
    return True


def _resolve_datapack_client_config(
    client_config: Optional[DatahubClientConfig] = None,
    *,
    server: Optional[str] = None,
    token: Optional[str] = None,
) -> DatahubClientConfig:
    if client_config is not None:
        return client_config
    if server:
        return DatahubClientConfig(server=server, token=token)

    try:
        resolved = load_client_config()
    except MissingConfigError:
        if not _can_fallback_to_quickstart_gms():
            raise
        logger.warning(
            "No DataHub client config found; ingesting to %s. "
            "Set DATAHUB_GMS_URL or run `datahub init` to target another instance.",
            QUICKSTART_DEFAULT_GMS_SERVER,
        )
        resolved = DatahubClientConfig(server=QUICKSTART_DEFAULT_GMS_SERVER)

    if token:
        return resolved.model_copy(update={"token": token, "auth": None})
    return resolved


_CERTIFICATION_ASPECT = "certification"

# systemMetadata the original server stamped on each write. Replaying it makes
# the target server treat the write as the old one: GMS keeps a supplied
# telemetryTraceId on insert, so async_wait trace verification looks for the
# wrong trace and reports the write as failed. Fields a pack sets on purpose,
# such as properties.sampleData and lastObserved, are kept.
_STALE_SYSTEM_METADATA_FIELDS = frozenset(
    {
        "runId",
        "lastRunId",
        "pipelineName",
        "registryName",
        "registryVersion",
        # Safe to drop: GMS sets the aspect version on every write and
        # overwrites any value the proposal carries.
        "version",
        "aspectCreated",
        "aspectModified",
    }
)
_STALE_SYSTEM_METADATA_PROPERTIES = frozenset(
    {
        "telemetryTraceId",
        "telemetryQueueSpanId",
        "telemetryLog",
        "telemetryEnqueuedAt",
        "eventSource",
        "sourceIP",
        "isNoOp",
        "clientId",
        "clientVersion",
    }
)
_ACTOR_ID_PATTERN = re.compile(r"^[A-Za-z0-9_.@+-]+$")


def actor_urn_from_token(token: Optional[str]) -> Optional[str]:
    """Corpuser URN of the writer a bearer token authenticates as.

    DataHub access tokens carry ``actorId``. OAuth tokens do not; GMS maps those
    to a service account from the issuer and the ``sub`` claim, which is the
    default user id claim. The payload is read without verifying the signature.
    The server still authenticates the token; this only supplies the writer the
    certification validator must match.
    """
    claims = _token_claims(token)
    if claims is None:
        return None
    actor_id = claims.get("actorId")
    if actor_id is not None:
        if isinstance(actor_id, str) and _ACTOR_ID_PATTERN.fullmatch(actor_id):
            return f"urn:li:corpuser:{actor_id}"
        return None
    return _oauth_service_actor(claims)


def actor_urn_from_client(client_config: DatahubClientConfig) -> Optional[str]:
    """Writer URN for the credentials the datapack sink will actually send.

    Env OAuth (``DATAHUB_AUTH_TYPE``) leaves ``token`` empty and stores the
    provider on ``auth``. The sink authenticates with that provider, so the
    certification stamps have to name the same actor.
    """
    token = client_config.token
    if not token and client_config.auth is not None:
        token = build_token_provider(client_config.auth).get_token().token
    return actor_urn_from_token(token)


def _token_claims(token: Optional[str]) -> Optional[Dict[str, object]]:
    if not token or token.count(".") != 2:
        return None
    payload = token.split(".", 2)[1]
    padding = "=" * (-len(payload) % 4)
    try:
        claims = json.loads(base64.urlsafe_b64decode(payload + padding))
    except (json.JSONDecodeError, ValueError, UnicodeDecodeError):
        return None
    if not isinstance(claims, dict):
        return None
    return claims


def _oauth_service_actor(claims: Dict[str, object]) -> Optional[str]:
    """Match ``ServiceAccountService.buildServiceUserUrn`` for the default claim.

    The issuer is sanitized. The subject is copied unchanged: GMS does not
    restrict it, and service-account tokens use characters such as ``:`` and
    ``|``. Filtering those here skips certification stamping for a writer the
    server will accept.
    """
    issuer = claims.get("iss")
    subject = claims.get("sub")
    if not isinstance(issuer, str) or not isinstance(subject, str):
        return None
    if not issuer or not subject:
        return None
    sanitized = re.sub(r"https?://", "", issuer)
    sanitized = re.sub(r"[^a-zA-Z0-9]", "_", sanitized)
    return f"urn:li:corpuser:__oauth_{sanitized}_{subject}"


def _set_audit_actor(stamp: object, actor_urn: str) -> bool:
    if not isinstance(stamp, dict) or "actor" not in stamp:
        return False
    if stamp.get("actor") == actor_urn:
        return False
    stamp["actor"] = actor_urn
    return True


def _attribute_certification_records(data: List[object], actor_urn: str) -> bool:
    """Point certification stamps at the writer in place. True if any changed.

    The certification validator rejects a grant attributed to anyone else. A
    shared pack cannot name every possible writer, so the loader fills the
    stamps at ingest time. Other aspects are left unchanged.
    """
    changed = False
    for item in data:
        if (
            not isinstance(item, dict)
            or item.get("aspectName") != _CERTIFICATION_ASPECT
        ):
            continue
        aspect = item.get("aspect")
        if not isinstance(aspect, dict):
            continue
        body = aspect.get("json")
        if isinstance(body, dict):
            changed = _attribute_certification(body, actor_urn) or changed
            continue
        # Exported MCPs carry the aspect as a JSON string.
        value = aspect.get(SERIALIZED_VALUE_FIELD)
        if (
            not isinstance(value, str)
            or aspect.get(SERIALIZED_CONTENT_TYPE_FIELD) != JSON_CONTENT_TYPE
        ):
            continue
        try:
            decoded = json.loads(value)
        except json.JSONDecodeError:
            continue
        if isinstance(decoded, dict) and _attribute_certification(decoded, actor_urn):
            aspect[SERIALIZED_VALUE_FIELD] = json.dumps(decoded)
            changed = True
    return changed


def _attribute_certification(body: Dict[str, object], actor_urn: str) -> bool:
    changed = _set_audit_actor(body.get("lastModified"), actor_urn)
    current = body.get("current")
    if isinstance(current, dict):
        changed = _set_audit_actor(current.get("certified"), actor_urn) or changed
    return changed


def _strip_stale_system_metadata(record: Dict[str, object]) -> bool:
    """Drop server-written bookkeeping from a record's systemMetadata in place."""
    system_metadata = record.get("systemMetadata")
    if not isinstance(system_metadata, dict):
        return False

    changed = False
    for field_name in _STALE_SYSTEM_METADATA_FIELDS & system_metadata.keys():
        del system_metadata[field_name]
        changed = True

    properties = system_metadata.get("properties")
    if isinstance(properties, dict):
        for key in _STALE_SYSTEM_METADATA_PROPERTIES & properties.keys():
            del properties[key]
            changed = True
        if not properties:
            del system_metadata["properties"]

    if not system_metadata:
        del record["systemMetadata"]
    return changed


def _strip_stale_system_metadata_records(data: List[object]) -> int:
    """Strip stale systemMetadata from every record. Returns how many changed."""
    return sum(
        1
        for item in data
        if isinstance(item, dict) and _strip_stale_system_metadata(item)
    )


def _cached_index(
    pack: DataPackInfo, file_entries: Sequence[IndexFileEntry]
) -> Optional[Dict[str, object]]:
    """The pack's cached index file as JSON, if the pack has one."""
    cache_path = _cached_path(pack)
    # A pack that is a single data file has no index to read; parsing the data
    # file here would only cost a full extra read.
    if not cache_path.exists() or any(e.path == cache_path for e in file_entries):
        return None
    try:
        with open(cache_path) as f:
            content = json.load(f)
    except (json.JSONDecodeError, OSError):
        return None
    return content if isinstance(content, dict) else None


def index_time_shift_paths(
    pack: DataPackInfo, file_entries: Sequence[IndexFileEntry]
) -> ParsedTimeShiftPaths:
    """The extra timestamp paths the pack's index declares (time_shift_paths)."""
    content = _cached_index(pack, file_entries)
    return parse_time_shift_paths(
        content.get(TIME_SHIFT_PATHS_FIELD) if content is not None else None
    )


def _report_time_shift_paths(parsed: ParsedTimeShiftPaths) -> None:
    for problem in parsed.problems:
        click.echo(f"Warning: ignoring an entry of {TIME_SHIFT_PATHS_FIELD}: {problem}")
    if parsed.paths:
        count = sum(len(p) for p in parsed.paths.values())
        click.echo(
            f"The pack declares {count} extra timestamp paths to time-shift, in "
            f"{len(parsed.paths)} aspects."
        )


def _index_reference_timestamp(
    pack: DataPackInfo, file_entries: Sequence[IndexFileEntry]
) -> Optional[int]:
    """Top-level reference_timestamp (epoch ms) of a cached index file, if any."""
    content = _cached_index(pack, file_entries)
    if content is None or _REFERENCE_TIMESTAMP_FIELD not in content:
        return None
    value = content[_REFERENCE_TIMESTAMP_FIELD]
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        click.echo(
            f"Warning: ignoring {_REFERENCE_TIMESTAMP_FIELD}={value!r} in the index "
            f"of pack '{pack.name}': expected a positive integer of epoch "
            "milliseconds."
        )
        return None
    return value


def _resolve_reference_timestamp(
    pack: DataPackInfo,
    file_entries: Sequence[IndexFileEntry],
    override: Optional[int] = None,
) -> Optional[int]:
    """Anchor for time-shifting: explicit override, then registry, then index.

    The registry wins over the index so official packs shift exactly as before.
    A registry value of 0 or less is treated as unset, as it always was: no pack
    was captured at the epoch, and shifting from it would move every timestamp
    by decades.
    """
    if override is not None:
        return override
    if pack.reference_timestamp is not None and pack.reference_timestamp > 0:
        return pack.reference_timestamp
    return _index_reference_timestamp(pack, file_entries)


@dataclass
class _TimeShiftOptions:
    disabled: bool = False
    as_of: Optional[datetime] = None
    reference_timestamp: Optional[int] = None


def _time_shift_delta(
    pack: DataPackInfo,
    file_entries: Sequence[IndexFileEntry],
    shift: _TimeShiftOptions,
) -> Optional[int]:
    """Milliseconds to add to pack timestamps, or None when no shift applies."""
    if shift.disabled:
        return None
    reference = _resolve_reference_timestamp(
        pack, file_entries, shift.reference_timestamp
    )
    if reference is None:
        if shift.as_of is not None:
            click.echo(
                f"Warning: the as-of time is ignored: pack '{pack.name}' has no "
                "reference timestamp, so its timestamps cannot be shifted. Add a "
                "top-level reference_timestamp (epoch ms) to the pack index."
            )
        return None
    return compute_delta_ms(reference, _target_timestamp(shift.as_of))


def _target_timestamp(as_of: Optional[datetime]) -> Optional[int]:
    return int(as_of.timestamp() * 1000) if as_of else None


@dataclass
class _FilePreparation:
    """What every file of a load is rewritten with before ingest."""

    specs: Optional[EntityAspectSpecs]
    delta_ms: Optional[int]
    writer: Optional[str]
    # Renamed structured properties to point the pack's references at.
    remapper: Optional[UrnRemapper] = None
    # Extra timestamp paths the pack's index declares, per aspect.
    aspect_paths: Optional[AspectPaths] = None


@dataclass
class _PreparedData:
    data: object
    changed: bool


def _prepare_data(
    data: object, preparation: _FilePreparation, *, report_schema: bool = True
) -> _PreparedData:
    """Apply every pre-ingest rewrite to parsed pack data.

    The steps run in this order: schema downshift, systemMetadata cleanup,
    property URN remap, time shift, certification attribution.
    """
    changed = False

    if isinstance(data, list):
        if preparation.specs is not None:
            filtered = (
                _filter_by_schema(data, preparation.specs)
                if report_schema
                else _split_by_schema(data, preparation.specs).kept
            )
            changed = len(filtered) != len(data)
            data = filtered
        changed = _strip_stale_system_metadata_records(data) > 0 or changed
        if preparation.remapper is not None:
            changed = preparation.remapper.remap_records(data) or changed

    if preparation.delta_ms:
        data = shift_timestamps(
            data, preparation.delta_ms, aspect_paths=preparation.aspect_paths
        )
        changed = True

    if isinstance(data, list) and preparation.writer is not None:
        changed = _attribute_certification_records(data, preparation.writer) or changed

    return _PreparedData(data=data, changed=changed)


def _prepare_record(
    record: Dict[str, object], preparation: _FilePreparation
) -> Optional[Dict[str, object]]:
    """The record as ingestion would send it, or None if the server drops it."""
    prepared = _prepare_data([record], preparation, report_schema=False).data
    if isinstance(prepared, list) and len(prepared) == 1:
        only = prepared[0]
        return only if isinstance(only, dict) else None
    return None


def _prepare_file(
    entry: IndexFileEntry,
    preparation: _FilePreparation,
    work_dir: pathlib.Path,
) -> pathlib.Path:
    """Apply every pre-ingest rewrite to a file in one read.

    The original path is returned when nothing changes; otherwise a single
    rewritten copy is written to work_dir.
    """
    prepared = _prepare_data(
        _read_pack_json(entry.path, entry.display_name), preparation
    )
    data = prepared.data
    if not prepared.changed:
        return entry.path
    fd, name = tempfile.mkstemp(dir=work_dir, suffix=".json")
    with os.fdopen(fd, "w") as out:
        json.dump(data, out)
    return pathlib.Path(name)


def ingest_datapack_file_entries(
    pack: DataPackInfo,
    file_entries: List[IndexFileEntry],
    run_id: str,
    *,
    client_config: Optional[DatahubClientConfig] = None,
    server: Optional[str] = None,
    token: Optional[str] = None,
    no_time_shift: bool = False,
    as_of: Optional[datetime] = None,
    log_progress: bool = True,
    reference_timestamp: Optional[int] = None,
    rename_colliding_properties: bool = True,
    renamed_properties: Optional[Dict[str, str]] = None,
    before_first_write: Optional[Callable[[], None]] = None,
) -> None:
    """Ingest datapack index files sequentially with per-file emit modes.

    Uses OpenAPI async_batch for all files. Index entries with wait_for_completion
    use async_wait (trace blocking) before the next file starts. Files listed
    for DataHub Cloud only are skipped unless the server is DataHub Cloud.

    Every file is checked before the first write (see
    ``_check_referential_integrity``); ``before_first_write`` runs after the
    checks pass, so a caller can record the load only once it can write.

    The pack's structured property definitions that are not on the server yet
    are created first. One that cannot be re-created because its search field
    survives an earlier delete is created under a new URN and the pack's
    references are rewritten to it, unless ``rename_colliding_properties`` is
    False, which fails the load instead. Each rename is added to
    ``renamed_properties`` (pack URN -> loaded URN) as it is made.
    """
    client_config = _resolve_datapack_client_config(
        client_config, server=server, token=token
    )
    has_cloud_files = any(e.requires_cloud for e in file_entries)
    file_entries = _files_for_server(file_entries, client_config)

    sink_config = _build_datapack_sink_config(client_config)
    delta_ms = _time_shift_delta(
        pack,
        file_entries,
        _TimeShiftOptions(
            disabled=no_time_shift, as_of=as_of, reference_timestamp=reference_timestamp
        ),
    )
    if delta_ms:
        logger.info(
            "Time-shifting data pack by %+.1f days (delta=%d ms)",
            delta_ms / _MS_PER_DAY,
            delta_ms,
        )

    specs = _fetch_entity_aspect_specs(client_config)
    property_definitions = _check_referential_integrity(
        file_entries,
        client_config=client_config,
        specs=specs,
        # _files_for_server already named the server kind when there are Cloud-only files.
        on_records_dropped=None
        if has_cloud_files
        else lambda: click.echo(
            server_kind_line(
                detect_server_kind(client_config), str(client_config.server)
            )
        ),
    )
    if before_first_write is not None:
        before_first_write()

    time_shift_paths = index_time_shift_paths(pack, file_entries)
    _report_time_shift_paths(time_shift_paths)
    preparation = _FilePreparation(
        specs=specs,
        delta_ms=delta_ms,
        writer=actor_urn_from_client(client_config),
        aspect_paths=time_shift_paths.paths,
    )
    if property_definitions:
        renames = _create_property_definitions(
            property_definitions,
            client_config,
            run_id,
            preparation,
            allow_rename=rename_colliding_properties,
        )
        if renames:
            preparation.remapper = UrnRemapper(renames)
            if renamed_properties is not None:
                renamed_properties.update({r.old_urn: r.new_urn for r in renames})

    # Rewritten copies live here and are removed even when a file fails.
    with tempfile.TemporaryDirectory(prefix="datapack-load-") as work_dir:
        for i, entry in enumerate(file_entries):
            if log_progress:
                click.echo(
                    f"\n--- File {i + 1}/{len(file_entries)}: {entry.display_name} ---"
                )
                click.echo(
                    f"Loading {entry.display_name} into DataHub (run_id={run_id})..."
                )

            effective_path = _prepare_file(entry, preparation, pathlib.Path(work_dir))
            try:
                _run_pipeline_for_file(
                    effective_path,
                    run_id,
                    sink_config,
                    wait_for_completion=entry.wait_for_completion,
                    display_name=entry.display_name,
                    confirm_written=lambda path: confirm_records_written(
                        path, _graph_for(client_config)
                    ),
                )
            finally:
                if effective_path != entry.path:
                    effective_path.unlink(missing_ok=True)


def _graph_for(client_config: DatahubClientConfig) -> DataHubGraph:
    return DataHubGraph(client_config)


def _files_for_server(
    entries: Sequence[IndexFileEntry], client_config: DatahubClientConfig
) -> List[IndexFileEntry]:
    """The pack's files to load here. The server kind is read only when needed."""
    if not any(e.requires_cloud for e in entries):
        return list(entries)
    kind = detect_server_kind(client_config)
    click.echo(server_kind_line(kind, str(client_config.server)))
    if kind == ServerKind.UNKNOWN:
        click.echo(
            f"Warning: could not read the server config of {client_config.server} "
            "to tell whether it is DataHub Cloud; loading only the files for "
            "every server."
        )
    selection = select_files_for_server(entries, kind)
    _report_skipped_files(selection.skipped, kind)
    _require_files_to_load(selection, kind)
    return selection.load


def _require_files_to_load(selection: FileSelection, kind: ServerKind) -> None:
    """Fail a load, or its dry run, that would load none of the pack's files."""
    if not selection.load:
        raise click.ClickException(
            "Every file of this pack is for DataHub Cloud only, and "
            f"{skip_reason(kind)}. Nothing was written."
        )


def _create_property_definitions(
    definitions: Sequence[PackPropertyDefinition],
    client_config: DatahubClientConfig,
    run_id: str,
    preparation: _FilePreparation,
    *,
    allow_rename: bool,
) -> List[PropertyRename]:
    return resolve_property_renames(
        DataHubGraph(client_config),
        definitions,
        run_id,
        prepare=lambda record: _prepare_record(record, preparation),
        allow_rename=allow_rename,
    )


@dataclass
class _ServerProbe:
    reachable: bool
    specs: Optional[EntityAspectSpecs] = None
    graph: Optional[DataHubGraph] = None
    kind: ServerKind = ServerKind.UNKNOWN


def _probe_server(client_config: DatahubClientConfig) -> _ServerProbe:
    """Connect for the read-only checks of a dry run, tolerating failure."""
    try:
        graph = DataHubGraph(client_config)
        graph.test_connection()
    except Exception:
        logger.debug("Dry run could not reach %s", client_config.server, exc_info=True)
        return _ServerProbe(reachable=False)
    try:
        kind = (
            ServerKind.CLOUD
            if graph.server_config.is_datahub_cloud
            else ServerKind.OPEN_SOURCE
        )
    except Exception:
        logger.debug("Dry run could not read the server config", exc_info=True)
        kind = ServerKind.UNKNOWN
    return _ServerProbe(
        reachable=True, specs=graph.get_entity_aspect_specs(), graph=graph, kind=kind
    )


def _report_probe(probe: _ServerProbe, server: str) -> None:
    if not probe.reachable:
        click.echo(
            f"Note: DataHub at {server} is unreachable; skipping "
            "the schema compatibility filter and server-side reference lookup."
        )
    elif probe.specs is None:
        click.echo(
            "Note: could not fetch the server schema; skipping the "
            "compatibility filter."
        )


def _report_dry_run_file(
    records: List[object],
    entry: IndexFileEntry,
    specs: Optional[EntityAspectSpecs],
) -> _RecordCheck:
    """Report one file of a dry run."""
    entities_by_type: Dict[str, Set[str]] = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        urn = _record_urn(record)
        if urn is not None:
            entity_type = _record_entity_type(record, urn)
            entities_by_type.setdefault(entity_type, set()).add(urn)
    check = _check_records(
        records, entry.display_name, specs, requires_cloud=entry.requires_cloud
    )
    # Records are a throwaway parse, so they can be cleaned in place.
    stale_system_metadata = _strip_stale_system_metadata_records(records)

    click.echo(f"  {len(records)} records{entry.markers}")
    for entity_type, urns in sorted(entities_by_type.items()):
        click.echo(f"  {entity_type}: {len(urns)} entities")
    if stale_system_metadata:
        click.echo(
            f"  {stale_system_metadata} records carry stale systemMetadata "
            "that would be removed before ingest."
        )
    if check.unmodeled_fields or check.unvalidated:
        _echo_sent_as_written(check, f"  {entry.display_name}")
    if check.split is not None and check.split.dropped:
        click.echo(f"  {check.split.dropped} records would be dropped (unsupported):")
        _echo_dropped(check.split, indent="    ")
    for title, problems in (
        (
            "reference an entity type the server does not register",
            check.unregistered_references,
        ),
        ("cannot be parsed by this CLI", check.parse_failures),
    ):
        if problems:
            click.echo(f"  {len(problems)} records {title} (the load would stop):")
            for problem in problems[:_MAX_PROBLEMS_SHOWN]:
                loc = problem.location
                click.echo(
                    f"    record {loc.index} ({loc.urn}, {loc.aspect}): {problem.detail}"
                )
            if len(problems) > _MAX_PROBLEMS_SHOWN:
                click.echo(f"    ... and {len(problems) - _MAX_PROBLEMS_SHOWN} more")
    return check


def _report_time_shift(no_time_shift: bool, delta_ms: Optional[int]) -> None:
    if no_time_shift:
        click.echo("Time shift: disabled (--no-time-shift).")
    elif delta_ms is None:
        click.echo("Time shift: none (pack has no reference timestamp).")
    else:
        click.echo(
            f"Time shift: {delta_ms / _MS_PER_DAY:+.1f} days (delta={delta_ms} ms)."
        )


def _report_property_plan(
    probe: _ServerProbe,
    definitions: Sequence[PackPropertyDefinition],
    allow_rename: bool,
) -> None:
    """Report, from reads only, which structured properties a load would rename."""
    if probe.specs is not None:
        # The load drops these before creating them, so it renames none of them.
        specs = probe.specs
        definitions = [
            d
            for d in definitions
            if not _split_by_schema([d.record], specs).skipped_counts
        ]
    if not definitions or probe.graph is None:
        return
    try:
        plan = plan_property_renames(probe.graph, definitions, allow_rename)
    except Exception as e:
        logger.debug("Could not plan structured property renames", exc_info=True)
        click.echo(f"Could not check the pack's structured properties: {e}")
        return
    _print_property_plan(plan, allow_rename)


def _print_property_plan(plan: PlannedRenames, allow_rename: bool) -> None:
    for rename in plan.reused:
        if allow_rename:
            click.echo(
                f"Structured property {rename.old_urn} would be loaded as "
                f"{rename.new_urn}, the copy an earlier load created."
            )
        else:
            click.echo(
                f"Structured property {rename.old_urn} was loaded as "
                f"{rename.new_urn} earlier; with --no-rename-colliding-properties "
                "the load would fail if its search field is still in the index."
            )
    for rename in plan.likely:
        outcome = (
            f"it would be loaded as {rename.new_urn}"
            if allow_rename
            else "the load would fail (--no-rename-colliding-properties)"
        )
        click.echo(
            f"Structured property {rename.old_urn} was removed from this server "
            f"earlier. If its search field is still in the index, {outcome}."
        )
    for rename in plan.soft_deleted:
        outcome = (
            f"it would be loaded as {rename.new_urn}"
            if allow_rename
            else "the load would fail (--no-rename-colliding-properties)"
        )
        click.echo(
            f"Structured property {rename.old_urn} was soft-deleted on this "
            f"server, and DataHub does not change a soft-deleted property, so "
            f"{outcome}."
        )
    if plan.new_count:
        click.echo(
            f"{plan.new_count} structured properties would be created. One whose "
            "search field survives an earlier hard delete is "
            + ("renamed" if allow_rename else "rejected")
            + " at load time; that cannot be detected without writing."
        )


def _report_dry_run(
    pack: DataPackInfo,
    file_entries: List[IndexFileEntry],
    client_config: DatahubClientConfig,
    shift: _TimeShiftOptions,
    rename_colliding_properties: bool = True,
) -> None:
    """Run every load step except the write and report what would happen.

    Each file is parsed once: the per-file report and the pack-wide reference
    index are built from the same parse.
    """
    probe = _probe_server(client_config)
    _report_probe(probe, str(client_config.server))

    selection = select_files_for_server(file_entries, probe.kind)
    if selection.skipped:
        _report_skipped_files(selection.skipped, probe.kind)
    _require_files_to_load(selection, probe.kind)

    references = _ReferenceIndex()
    problems = _PreflightProblems()
    total_records = 0
    total_dropped = 0
    for i, entry in enumerate(selection.load):
        click.echo(
            f"\n--- File {i + 1}/{len(selection.load)}: {entry.display_name} ---"
        )
        records = _read_pack_records(entry.path, entry.display_name)
        if records is None:
            click.echo(
                "  Not a JSON array of records; it would skip the schema check "
                "and be passed to the file source with only the time shift "
                "applied."
            )
            continue
        total_records += len(records)
        check = _report_dry_run_file(records, entry, probe.specs)
        references.add(check.kept)
        problems.add(check)
        if check.split is not None:
            total_dropped += check.split.dropped

    click.echo("")
    if total_dropped or any(e.requires_cloud for e in file_entries):
        click.echo(server_kind_line(probe.kind, str(client_config.server)))
    _report_references(references.missing(), client_config if probe.reachable else None)
    _report_property_plan(
        probe,
        list(references.property_definitions.values()),
        rename_colliding_properties,
    )
    _report_time_shift(shift.disabled, _time_shift_delta(pack, file_entries, shift))
    _report_time_shift_paths(index_time_shift_paths(pack, file_entries))

    skipped = (
        f" ({len(selection.skipped)} Cloud-only files skipped)"
        if selection.skipped
        else ""
    )
    click.echo(
        f"\nDry run complete for {len(selection.load)} files{skipped}: "
        f"{total_records} records, {total_dropped} would be dropped."
    )
    click.echo(f"Would ingest to {client_config.server}.")
    if problems:
        raise click.ClickException(
            f"{problems.summary()} (listed per file above), so the load would "
            "stop before writing anything. " + problems.advice()
        )


def load_pack_into_datahub(
    pack: DataPackInfo,
    file_entries: List[IndexFileEntry],
    dry_run: bool = False,
    no_time_shift: bool = False,
    as_of: Optional[datetime] = None,
    reference_timestamp: Optional[int] = None,
    rename_colliding_properties: bool = True,
) -> str:
    """Build and run ingestion pipelines to load the data pack.

    For index files with multiple entries, runs a separate pipeline per file.
    Files marked with wait_for_completion=True use OpenAPI async_wait trace
    blocking before the next file is ingested.

    The load record is written once the pre-flight checks pass and before the
    first write, so a load that fails partway can still be rolled back with ``datahub datapack unload``. A pack
    already recorded for this server is reloaded under the run ID of its
    newest run there, so one rollback removes both loads. Runs of the same
    pack on other servers stay in the record, tagged with their server.

    Args:
        pack: The data pack metadata.
        file_entries: List of IndexFileEntry objects to load.
        dry_run: If True, validate and report without writing to DataHub.
        no_time_shift: If True, skip time-shifting.
        as_of: Custom target time for time-shifting.
        reference_timestamp: Epoch millis to shift from, overriding the
            registry and index values.
        rename_colliding_properties: If False, a structured property whose
            search field survives an earlier delete fails the load instead of
            being created under a new URN.

    Returns:
        The run_id used for this load.
    """
    client_config = _resolve_datapack_client_config()
    server = str(client_config.server)
    reloaded = _run_to_reload(pack.name, server)
    run_id = reloaded.run_id if reloaded else _generate_run_id(pack.name)

    if dry_run:
        _report_dry_run(
            pack,
            file_entries,
            client_config,
            _TimeShiftOptions(
                disabled=no_time_shift,
                as_of=as_of,
                reference_timestamp=reference_timestamp,
            ),
            rename_colliding_properties=rename_colliding_properties,
        )
        return run_id

    if reloaded:
        click.echo(
            f"'{pack.name}' is already recorded for {server}; reloading under "
            f"its run_id={run_id} so one unload removes both loads."
        )
    loaded_at = datetime.now(timezone.utc).isoformat()
    # The reused run keeps the renames its earlier load made.
    renamed_properties: Dict[str, str] = (
        dict(reloaded.renamed_properties) if reloaded else {}
    )

    def record_status(status: LoadStatus) -> None:
        save_load_record(
            pack,
            run_id,
            status=status,
            server=server,
            loaded_at=loaded_at,
            renamed_properties=renamed_properties,
        )

    started = False

    def start() -> None:
        nonlocal started
        record_status(LoadStatus.IN_PROGRESS)
        started = True

    try:
        ingest_datapack_file_entries(
            pack,
            file_entries,
            run_id,
            client_config=client_config,
            no_time_shift=no_time_shift,
            as_of=as_of,
            reference_timestamp=reference_timestamp,
            rename_colliding_properties=rename_colliding_properties,
            renamed_properties=renamed_properties,
            before_first_write=start,
        )
    except BaseException:
        if not started:
            # The pre-flight stopped the load: nothing was written, and an
            # earlier record of the pack is left as it was.
            raise
        record_status(LoadStatus.FAILED)
        click.echo(
            f"Load of '{pack.name}' failed (run_id={run_id}). Data written so "
            f"far can be removed with: datahub datapack unload {pack.name} --hard "
            "(a soft unload leaves reloaded entities soft-deleted)",
            err=True,
        )
        raise
    record_status(LoadStatus.COMPLETE)

    click.echo(f"Data pack '{pack.name}' loaded successfully.")
    return run_id


def _describe_runs(runs: Sequence[RecordedRun]) -> str:
    return ", ".join(
        f"{run.run_id} ({run.server or 'server not recorded'})" for run in runs
    )


def _runs_to_unload(
    record: LoadRecord, pack_name: str, server: str
) -> List[RecordedRun]:
    """Runs recorded for this server, after reporting the ones that are not."""
    targets = [run for run in record.all_runs if _runs_on_server(run, server)]
    others = [run for run in record.all_runs if not _runs_on_server(run, server)]
    if others:
        click.echo(
            f"Skipping {len(others)} run(s) loaded into another server: "
            f"{_describe_runs(others)}. Point the CLI at that server to unload them."
        )
    if not targets:
        raise click.ClickException(
            f"No load of pack '{pack_name}' is recorded for {server}. Nothing to "
            "unload here."
        )

    click.echo(f"Unloading data pack '{pack_name}' from {server}...")
    for run in targets:
        click.echo(
            f"  run_id={run.run_id}, status={run.status.value}, "
            f"loaded at {run.loaded_at or 'unknown'}"
        )
    if any(run.status == LoadStatus.IN_PROGRESS for run in targets):
        click.echo(
            "Warning: a load of this pack is recorded as in progress. If it is "
            "still running, data it writes after the rollback stays in DataHub."
        )
    return targets


def _load_record_for_unload(pack_name: str) -> LoadRecord:
    """The pack's load record, or a ClickException saying why there is none."""
    path = _load_record_path(pack_name)
    try:
        record = _read_load_record(path)
    except _UnreadableLoadRecordError as e:
        raise click.ClickException(
            f"The load record {path} could not be read; it may have been written "
            "by a newer DataHub CLI. Unload the pack with a CLI that can read it."
        ) from e
    if record is not None:
        return record
    set_aside = sorted(path.parent.glob(f"{path.name}{_SET_ASIDE_INFIX}*"))
    if set_aside:
        raise click.ClickException(
            f"The load record for pack '{pack_name}' could not be read and was "
            f"moved to {set_aside[-1]}. Unload the runs it lists with a CLI that "
            "can read it."
        )
    raise click.ClickException(
        f"No load record found for pack '{pack_name}'. Nothing to unload.\n"
        "Only packs loaded via 'datahub datapack load' can be unloaded."
    )


# A recorded run as the unload read it. A reload reuses the run ID but
# records a new start time, so its entry does not match one rolled back.
_RunKey = Tuple[str, Optional[str], Optional[str]]


def _run_key(run: RecordedRun) -> _RunKey:
    return (run.run_id, run.server, run.loaded_at)


def _update_record_after_rollback(
    pack_name: str, rolled_back: Set[_RunKey], soft_unloaded: Set[_RunKey]
) -> None:
    """Drop hard-unloaded runs from the record and mark soft-unloaded ones.

    The record is re-read under the record lock rather than rewritten from the
    copy read when the unload started, so a run another load recorded while
    the rollback ran is kept, including a reload of this server under the
    same run ID.
    """
    path = _load_record_path(pack_name)
    with _load_record_lock(pack_name):
        record = _read_load_record(path)
        if record is None:
            return
        _keep_newer_record_copy(path)
        remaining = [
            r.model_copy(update={"status": LoadStatus.SOFT_UNLOADED})
            if _run_key(r) in soft_unloaded
            else r
            for r in record.all_runs
            if _run_key(r) not in rolled_back
        ]
        if remaining:
            _write_load_record(
                _record_from_runs(
                    record.pack_name, record.pack_url, record.pack_sha256, remaining
                )
            )
        else:
            remove_load_record(pack_name)


def unload_pack(
    pack_name: str,
    hard: bool = False,
    dry_run: bool = False,
) -> None:
    """Remove the entities a data pack loaded into the configured server.

    Uses the existing rollback infrastructure via run_id. Every run recorded for
    this server is rolled back, newest first, including failed partial loads.
    Runs recorded for other servers stay in the record.

    Args:
        pack_name: Name of the pack to unload.
        hard: If True, hard-delete entities (irreversible).
        dry_run: If True, show what would be deleted.

    Raises:
        click.ClickException: If the pack has no load record, no run recorded
            for this server, or a rollback fails.
    """
    record = _load_record_for_unload(pack_name)

    # The dry run and the real unload must pick the same server, or the dry
    # run lists runs of a server the unload does not touch.
    client_config = _resolve_datapack_client_config()
    server = str(client_config.server)
    if dry_run:
        for run in _runs_to_unload(record, pack_name, server):
            click.echo(f"Dry run - would rollback run_id={run.run_id}")
        return

    graph = DataHubGraph(
        client_config.model_copy(update={"client_mode": ClientMode.CLI})
    )
    graph.test_connection()
    targets = _runs_to_unload(record, pack_name, server)

    rolled_back: Set[_RunKey] = set()
    soft_unloaded: Set[_RunKey] = set()
    total_entities = 0
    total_aspects = 0
    total_unsafe = 0
    kept_urns: List[str] = []
    kept_runs: List[str] = []
    for run in targets:
        payload = {"runId": run.run_id, "dryRun": False, "safe": not hard}
        try:
            (
                structured_rows,
                entities_affected,
                aspects_reverted,
                aspects_affected,
                unsafe_entity_count,
                unsafe_entities,
            ) = cli_utils.post_rollback_endpoint(
                graph._session, graph.config.server, payload, "/runs?action=rollback"
            )
        except SystemExit as e:
            # parse_run_restli_response reports a failed rollback with a bare
            # exit(), which would end the CLI with status 0.
            raise click.ClickException(
                f"Rollback of run {run.run_id} failed. The remaining runs are "
                f"still recorded; run 'datahub datapack unload {pack_name}' again "
                "to retry."
            ) from e
        total_entities += entities_affected
        total_aspects += aspects_reverted
        total_unsafe += unsafe_entity_count
        kept_urns.extend(
            str(e.get("urn")) for e in unsafe_entities if isinstance(e, dict)
        )

        # Keep the record in step so a failed rollback can be retried for the
        # runs that remain, including those of other servers. A soft rollback
        # leaves the entities' key aspects stamped with the run, so the run
        # stays recorded for a later hard unload or reload. So does a hard
        # rollback that kept entities other runs also wrote to: their keys
        # still carry this run, and only this record can find them again.
        if hard and unsafe_entity_count == 0:
            rolled_back.add(_run_key(run))
        elif hard:
            kept_runs.append(run.run_id)
        else:
            soft_unloaded.add(_run_key(run))
        _update_record_after_rollback(pack_name, rolled_back, soft_unloaded)

    click.echo(
        f"Unload complete: {total_entities} entities affected, "
        f"{total_aspects} aspects reverted."
    )

    if total_unsafe > 0 and hard:
        # GMS caps the list it returns, so count what is not shown from the
        # total it reports rather than from the list.
        shown_urns = kept_urns[:10]
        shown = ", ".join(shown_urns)
        hidden = total_unsafe - len(shown_urns)
        more = f" and {hidden} more" if shown and hidden > 0 else ""
        click.echo(
            f"Warning: {total_unsafe} entities were kept because other runs also "
            f"wrote to them{': ' + shown + more if shown else ''}. Run(s) "
            f"{', '.join(kept_runs)} stay recorded; remove those writes and run "
            f"'datahub datapack unload {pack_name} --hard' again to delete them."
        )
    elif total_unsafe > 0:
        click.echo(
            f"Warning: {total_unsafe} entities had external modifications "
            "and were soft-deleted."
        )

    if kept_runs:
        # A non-zero exit, so scripts do not treat a pack that still has
        # entities in DataHub as unloaded.
        raise click.ClickException(
            f"Data pack '{pack_name}' was only partly unloaded from {server}."
        )
    click.echo(f"Data pack '{pack_name}' unloaded successfully from {server}.")
    if not hard:
        click.echo(
            "Its entities are soft-deleted and its runs stay recorded as "
            f"soft_unloaded. Run 'datahub datapack unload {pack_name} --hard' to "
            "remove them."
        )
