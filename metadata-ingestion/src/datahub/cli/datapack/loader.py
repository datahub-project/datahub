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
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import (
    BinaryIO,
    Dict,
    Iterator,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
)
from urllib.parse import urlparse
from urllib.request import url2pathname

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
    compute_delta_ms,
    shift_timestamps,
)
from datahub.configuration.env_vars import get_skip_config
from datahub.ingestion.auth.env import build_auth_config_from_env
from datahub.ingestion.auth.registry import AuthConfig, build_token_provider
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import ClientMode, DatahubClientConfig
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs
from datahub.ingestion.run.pipeline import Pipeline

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

    @property
    def display_name(self) -> str:
        return self.source_name or self.path.name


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
    if not file_list:
        return ResolvedIndex(entries=[IndexFileEntry(path=cache_path)], failed_urls=[])

    base_url = pack.url.rsplit("/", 1)[0]
    click.echo(f"Index file detected with {len(file_list)} data files.")

    entries: List[IndexFileEntry] = []
    failed_urls: List[str] = []
    for item in file_list:
        # Support both string and object entries
        if isinstance(item, str):
            filename = item
            wait = False
        elif isinstance(item, dict):
            filename = item["path"]
            wait = item.get("wait_for_completion", False)
        else:
            continue

        file_url = f"{base_url}/{filename}"
        cached = pathlib.Path(CACHE_DIR) / f"{_cache_key(file_url)}.json"

        if not no_cache and cached.exists():
            entries.append(
                IndexFileEntry(
                    path=cached, wait_for_completion=wait, source_name=filename
                )
            )
            continue

        click.echo(
            f"  Fetching {filename}{'  [wait_for_completion]' if wait else ''}..."
        )
        try:
            _fetch_url_to_path(file_url, cached)
            entries.append(
                IndexFileEntry(
                    path=cached, wait_for_completion=wait, source_name=filename
                )
            )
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
                entries.append(
                    IndexFileEntry(
                        path=cached, wait_for_completion=wait, source_name=filename
                    )
                )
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


def _is_mcp_compatible(
    specs: EntityAspectSpecs, entity_type: str, aspect_name: str
) -> bool:
    """Whether the server supports this entity/aspect, allowing unknown entity types."""
    try:
        return specs.supports(entity_type, aspect_name)
    except ValueError:
        # Unknown entity type -- let the server decide rather than dropping it.
        return True


@dataclass
class _SchemaSplit:
    kept: List[object]
    # "entityType/aspectName" -> number of records the server cannot accept.
    skipped_counts: Dict[str, int]


def _split_by_schema(data: List[object], specs: EntityAspectSpecs) -> _SchemaSplit:
    kept: List[object] = []
    skipped_counts: Dict[str, int] = {}
    for mcp in data:
        if not isinstance(mcp, dict):
            kept.append(mcp)
            continue
        entity_type = mcp.get("entityType", "")
        aspect_name = mcp.get("aspectName", "")
        if _is_mcp_compatible(specs, entity_type, aspect_name):
            kept.append(mcp)
        else:
            key = f"{entity_type}/{aspect_name}"
            skipped_counts[key] = skipped_counts.get(key, 0) + 1
    return _SchemaSplit(kept=kept, skipped_counts=skipped_counts)


def _fetch_entity_aspect_specs(
    client_config: DatahubClientConfig,
) -> Optional[EntityAspectSpecs]:
    """The server's entity registry, used to drop aspects it cannot accept."""
    specs = DataHubGraph(client_config).get_entity_aspect_specs()
    if specs is None:
        click.echo("Could not fetch server schema -- skipping compatibility filter.")
    return specs


def _filter_by_schema(data: List[object], specs: EntityAspectSpecs) -> List[object]:
    """Drop records whose aspect the target server does not support."""
    split = _split_by_schema(data, specs)
    if not split.skipped_counts:
        click.echo("All MCPs compatible with server schema.")
        return data

    total_skipped = sum(split.skipped_counts.values())
    click.echo(
        f"Filtered {total_skipped} incompatible MCPs "
        f"({len(split.kept)}/{len(data)} remaining):"
    )
    for key, count in sorted(split.skipped_counts.items(), key=lambda x: -x[1]):
        click.echo(f"  {key}: {count} skipped")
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


def _check_referential_integrity(
    file_entries: Sequence[IndexFileEntry],
    client_config: Optional[DatahubClientConfig] = None,
) -> List[PackPropertyDefinition]:
    """Warn about dangling URN references in a data pack.

    References are resolved against every file in the pack, so an entity
    defined in one file satisfies references from the others. Files are read
    one at a time and only the URNs are kept. URNs not defined anywhere in the
    pack are then looked up on the server.

    Returns the pack's structured property definitions, read in the same pass.
    """
    index = _ReferenceIndex()
    for entry in file_entries:
        records = _read_pack_records(entry.path, entry.display_name)
        if records is not None:
            index.add(records)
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


def _run_pipeline_for_file(
    file_path: pathlib.Path,
    run_id: str,
    sink_config: _DatapackSinkConfig,
    wait_for_completion: bool = False,
) -> None:
    """Run an ingestion pipeline for a single data file."""
    pipeline_config = {
        "run_id": run_id,
        "source": {
            "type": "file",
            "config": {"path": str(file_path)},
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


def _index_reference_timestamp(
    pack: DataPackInfo, file_entries: Sequence[IndexFileEntry]
) -> Optional[int]:
    """Top-level reference_timestamp (epoch ms) of a cached index file, if any."""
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
    if not isinstance(content, dict) or _REFERENCE_TIMESTAMP_FIELD not in content:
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
        data = shift_timestamps(data, preparation.delta_ms)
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
) -> None:
    """Ingest datapack index files sequentially with per-file emit modes.

    Uses OpenAPI async_batch for all files. Index entries with wait_for_completion
    use async_wait (trace blocking) before the next file starts.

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

    property_definitions = _check_referential_integrity(
        file_entries, client_config=client_config
    )

    preparation = _FilePreparation(
        specs=_fetch_entity_aspect_specs(client_config),
        delta_ms=delta_ms,
        writer=actor_urn_from_client(client_config),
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
                )
            finally:
                if effective_path != entry.path:
                    effective_path.unlink(missing_ok=True)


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


def _probe_server(client_config: DatahubClientConfig) -> _ServerProbe:
    """Connect for the read-only checks of a dry run, tolerating failure."""
    try:
        graph = DataHubGraph(client_config)
        graph.test_connection()
    except Exception:
        logger.debug("Dry run could not reach %s", client_config.server, exc_info=True)
        return _ServerProbe(reachable=False)
    return _ServerProbe(
        reachable=True, specs=graph.get_entity_aspect_specs(), graph=graph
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
) -> int:
    """Report one file of a dry run. Returns how many records would be dropped."""
    entities_by_type: Dict[str, Set[str]] = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        urn = _record_urn(record)
        if urn is not None:
            entity_type = _record_entity_type(record, urn)
            entities_by_type.setdefault(entity_type, set()).add(urn)
    # Records are a throwaway parse, so they can be cleaned in place.
    stale_system_metadata = _strip_stale_system_metadata_records(records)

    wait = "  [wait_for_completion]" if entry.wait_for_completion else ""
    click.echo(f"  {len(records)} records{wait}")
    for entity_type, urns in sorted(entities_by_type.items()):
        click.echo(f"  {entity_type}: {len(urns)} entities")
    if stale_system_metadata:
        click.echo(
            f"  {stale_system_metadata} records carry stale systemMetadata "
            "that would be removed before ingest."
        )

    if specs is None:
        return 0
    skipped = _split_by_schema(records, specs).skipped_counts
    if not skipped:
        return 0
    dropped = sum(skipped.values())
    click.echo(f"  {dropped} records would be dropped (unsupported):")
    for key, count in sorted(skipped.items(), key=lambda x: -x[1]):
        click.echo(f"    {key}: {count}")
    return dropped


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

    references = _ReferenceIndex()
    total_records = 0
    total_dropped = 0
    for i, entry in enumerate(file_entries):
        click.echo(f"\n--- File {i + 1}/{len(file_entries)}: {entry.display_name} ---")
        records = _read_pack_records(entry.path, entry.display_name)
        if records is None:
            click.echo(
                "  Not a JSON array of records; it would skip the schema check "
                "and be passed to the file source with only the time shift "
                "applied."
            )
            continue
        references.add(records)
        total_records += len(records)
        total_dropped += _report_dry_run_file(records, entry, probe.specs)

    click.echo("")
    _report_references(references.missing(), client_config if probe.reachable else None)
    _report_property_plan(
        probe,
        list(references.property_definitions.values()),
        rename_colliding_properties,
    )
    _report_time_shift(shift.disabled, _time_shift_delta(pack, file_entries, shift))

    click.echo(
        f"\nDry run complete for {len(file_entries)} files: {total_records} "
        f"records, {total_dropped} would be dropped."
    )
    click.echo(f"Would ingest to {client_config.server}.")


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

    The load record is written before ingestion starts, so a load that fails
    partway can still be rolled back with ``datahub datapack unload``. A pack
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

    record_status(LoadStatus.IN_PROGRESS)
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
        )
    except BaseException:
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
