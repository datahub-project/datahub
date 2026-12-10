"""Download, cache, verify, and load data packs into DataHub."""

import base64
import contextlib
import hashlib
import json
import logging
import os
import pathlib
import re
import shutil
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import BinaryIO, Iterator, List, Optional
from urllib.parse import urlparse

import click
import requests
from requests.adapters import HTTPAdapter
from typing_extensions import NotRequired, TypedDict
from urllib3.util.retry import Retry

from datahub.cli.config_utils import (
    DATAHUB_ROOT_FOLDER,
    MissingConfigError,
    load_client_config,
)
from datahub.cli.datapack.models import DataPackInfo, LoadRecord, TrustTier
from datahub.cli.datapack.time_shift import time_shift_file
from datahub.configuration.env_vars import SKIP_CONFIG
from datahub.ingestion.auth.env import build_auth_config_from_env
from datahub.ingestion.auth.registry import AuthConfig, build_token_provider
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs

logger = logging.getLogger(__name__)

CACHE_DIR = os.path.join(DATAHUB_ROOT_FOLDER, "datapack-cache")
LOADS_DIR = os.path.join(DATAHUB_ROOT_FOLDER, "datapack-loads")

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


@dataclass
class ResolvedIndex:
    """The data files resolved from a pack file."""

    entries: List[IndexFileEntry]
    # URLs of listed data files that could not be fetched and were skipped.
    failed_urls: List[str]


def _fetch_url_to_path(url: str, dest: pathlib.Path) -> None:
    """Fetch a URL (http or file://) and write to dest path.

    Writes to a temporary file and moves it into place only when the fetch
    completes, so a failed fetch leaves any existing file at dest unchanged.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    parsed = urlparse(url)

    if parsed.scheme == "file":
        local_path = pathlib.Path(parsed.path)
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


def _save_index_version(pack: DataPackInfo, version: str) -> None:
    """Save the index version for a pack."""
    version_path = pathlib.Path(CACHE_DIR) / f"{_cache_key(pack.url)}.version"
    version_path.parent.mkdir(parents=True, exist_ok=True)
    version_path.write_text(version)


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
            with open(parsed.path) as f:
                content = json.load(f)
        else:
            response = requests.get(pack.url, timeout=30)
            response.raise_for_status()
            content = response.json()
        if isinstance(content, dict):
            return True, content.get("version")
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
            entries.append(IndexFileEntry(path=cached, wait_for_completion=wait))
            continue

        click.echo(
            f"  Fetching {filename}{'  [wait_for_completion]' if wait else ''}..."
        )
        try:
            _fetch_url_to_path(file_url, cached)
            entries.append(IndexFileEntry(path=cached, wait_for_completion=wait))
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
                entries.append(IndexFileEntry(path=cached, wait_for_completion=wait))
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
        from datahub.ingestion.graph.client import DataHubGraph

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


def save_load_record(pack: DataPackInfo, run_id: str) -> None:
    """Save a record of the load for unload support."""
    record = LoadRecord(
        pack_name=pack.name,
        run_id=run_id,
        loaded_at=datetime.now(timezone.utc).isoformat(),
        pack_url=pack.url,
        pack_sha256=pack.sha256,
    )
    path = _load_record_path(pack.name)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        json.dump(record.model_dump(), f, indent=2)
    logger.debug("Load record saved to %s", path)


def get_load_record(pack_name: str) -> Optional[LoadRecord]:
    """Get the load record for a previously loaded pack."""
    path = _load_record_path(pack_name)
    if not path.exists():
        return None
    try:
        with open(path) as f:
            data = json.load(f)
        return LoadRecord.model_validate(data)
    except Exception:
        logger.debug("Failed to read load record for %s", pack_name, exc_info=True)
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


def _apply_schema_filter(
    pack_path: pathlib.Path,
    client_config: DatahubClientConfig,
) -> pathlib.Path:
    """Filter out MCPs with aspects unsupported by the target server.

    Returns the original path if no filtering is needed, or a new
    temporary file with incompatible MCPs removed.
    """
    from datahub.ingestion.graph.client import DataHubGraph

    specs = DataHubGraph(client_config).get_entity_aspect_specs()
    if specs is None:
        click.echo("Could not fetch server schema -- skipping compatibility filter.")
        return pack_path

    with open(pack_path) as f:
        data = json.load(f)

    if not isinstance(data, list):
        return pack_path

    filtered = []
    skipped_counts: dict[str, int] = {}
    for mcp in data:
        entity_type = mcp.get("entityType", "")
        aspect_name = mcp.get("aspectName", "")

        if _is_mcp_compatible(specs, entity_type, aspect_name):
            filtered.append(mcp)
        else:
            key = f"{entity_type}/{aspect_name}"
            skipped_counts[key] = skipped_counts.get(key, 0) + 1

    if not skipped_counts:
        click.echo("All MCPs compatible with server schema.")
        return pack_path

    total_skipped = sum(skipped_counts.values())
    click.echo(
        f"Filtered {total_skipped} incompatible MCPs "
        f"({len(filtered)}/{len(data)} remaining):"
    )
    for key, count in sorted(skipped_counts.items(), key=lambda x: -x[1]):
        click.echo(f"  {key}: {count} skipped")

    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", delete=False, prefix="datapack-filtered-"
    ) as tmp:
        json.dump(filtered, tmp)
        return pathlib.Path(tmp.name)


def _collect_urn_refs(obj: object) -> list[str]:
    """Collect string values that are standalone URN references."""
    refs: list[str] = []
    if isinstance(obj, str) and obj.startswith("urn:li:"):
        refs.append(obj)
    elif isinstance(obj, dict):
        for v in obj.values():
            refs.extend(_collect_urn_refs(v))
    elif isinstance(obj, list):
        for item in obj:
            refs.extend(_collect_urn_refs(item))
    return refs


def _find_locally_missing_refs(
    data: list[dict],
) -> dict[str, set[str]]:
    """Find URN references in aspect payloads not defined in the pack."""
    defined_urns: set[str] = set()
    for mcp in data:
        urn = mcp.get("entityUrn")
        if urn:
            defined_urns.add(urn)

    locally_missing: dict[str, set[str]] = {}
    for mcp in data:
        entity_urn = mcp.get("entityUrn", "")
        aspect = mcp.get("aspect", {}).get("json", {})
        for ref in _collect_urn_refs(aspect):
            if ref != entity_urn and ref not in defined_urns:
                locally_missing.setdefault(ref, set()).add(entity_urn)

    return locally_missing


# Entity types to skip for server-side existence checks (too many, low value)
_SKIP_SERVER_CHECK_TYPES = frozenset({"schemaField"})


def _resolve_refs_on_server(
    locally_missing: dict[str, set[str]],
    client_config: DatahubClientConfig,
) -> tuple[dict[str, set[str]], int]:
    """Check locally-missing URNs against the server, return truly dangling ones."""
    from datahub.ingestion.graph.client import DataHubGraph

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

    truly_dangling: dict[str, set[str]] = {}
    server_resolved = 0
    for urn in urns_to_check:
        try:
            if graph.exists(urn):
                server_resolved += 1
            else:
                truly_dangling[urn] = locally_missing[urn]
        except Exception:
            truly_dangling[urn] = locally_missing[urn]

    return truly_dangling, server_resolved


def _check_referential_integrity(
    pack_path: pathlib.Path,
    client_config: Optional[DatahubClientConfig] = None,
) -> None:
    """Warn about dangling URN references in a data pack.

    Scans all MCPs for URN references not defined in the pack, then
    checks the remote server for their existence.
    """
    with open(pack_path) as f:
        data = json.load(f)

    if not isinstance(data, list):
        return

    locally_missing = _find_locally_missing_refs(data)
    if not locally_missing:
        return

    # Check against remote server
    truly_dangling: dict[str, set[str]]
    server_resolved = 0

    if client_config:
        try:
            truly_dangling, server_resolved = _resolve_refs_on_server(
                locally_missing, client_config
            )
        except Exception:
            logger.debug("Could not connect to server for ref check", exc_info=True)
            truly_dangling = locally_missing
    else:
        truly_dangling = locally_missing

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
    prior = os.environ.get(EMIT_MODE_ENV)  # noqa: TID251  # not yet behind an EnvVar
    os.environ[EMIT_MODE_ENV] = emit_mode  # noqa: TID251  # not yet behind an EnvVar
    try:
        yield emit_mode
    finally:
        if prior is None:
            os.environ.pop(EMIT_MODE_ENV, None)  # noqa: TID251  # not yet behind an EnvVar
        else:
            os.environ[EMIT_MODE_ENV] = prior  # noqa: TID251  # not yet behind an EnvVar


def _run_pipeline_for_file(
    file_path: pathlib.Path,
    run_id: str,
    sink_config: _DatapackSinkConfig,
    wait_for_completion: bool = False,
) -> None:
    """Run an ingestion pipeline for a single data file."""
    from datahub.ingestion.run.pipeline import Pipeline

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
    if SKIP_CONFIG.get_as_bool():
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


def _token_claims(token: Optional[str]) -> Optional[dict]:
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


def _oauth_service_actor(claims: dict) -> Optional[str]:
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


def attribute_certifications(path: pathlib.Path, actor_urn: str) -> pathlib.Path:
    """Copy a pack file so certification stamps name the authenticated writer.

    The certification validator rejects a grant attributed to anyone else. A shared pack
    cannot name every possible writer, so the loader fills the stamps at ingest time.
    Other aspects are left unchanged. The original path is returned when nothing changes.
    """
    with open(path) as pack_file:
        data = json.load(pack_file)
    if not isinstance(data, list):
        return path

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
        if not isinstance(body, dict):
            continue
        changed = _set_audit_actor(body.get("lastModified"), actor_urn) or changed
        current = body.get("current")
        if isinstance(current, dict):
            changed = _set_audit_actor(current.get("certified"), actor_urn) or changed

    if not changed:
        return path

    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", delete=False, prefix="datapack-certification-"
    ) as tmp:
        json.dump(data, tmp)
        return pathlib.Path(tmp.name)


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
) -> None:
    """Ingest datapack index files sequentially with per-file emit modes.

    Uses OpenAPI async_batch for all files. Index entries with wait_for_completion
    use async_wait (trace blocking) before the next file starts.
    """
    client_config = _resolve_datapack_client_config(
        client_config, server=server, token=token
    )

    sink_config = _build_datapack_sink_config(client_config)

    for i, entry in enumerate(file_entries):
        if log_progress:
            click.echo(f"\n--- File {i + 1}/{len(file_entries)}: {entry.path.name} ---")
            click.echo(f"Loading {entry.path.name} into DataHub (run_id={run_id})...")

        effective_path = entry.path
        effective_path = _apply_schema_filter(
            effective_path, client_config=client_config
        )

        if i == len(file_entries) - 1:
            _check_referential_integrity(effective_path, client_config=client_config)

        if not no_time_shift and pack.reference_timestamp:
            target_ts = int(as_of.timestamp() * 1000) if as_of else None
            effective_path = time_shift_file(
                input_path=effective_path,
                reference_timestamp=pack.reference_timestamp,
                target_timestamp=target_ts,
            )

        writer = actor_urn_from_client(client_config)
        if writer is not None:
            effective_path = attribute_certifications(effective_path, writer)

        _run_pipeline_for_file(
            effective_path,
            run_id,
            sink_config,
            wait_for_completion=entry.wait_for_completion,
        )


def load_pack_into_datahub(
    pack: DataPackInfo,
    file_entries: List[IndexFileEntry],
    dry_run: bool = False,
    no_time_shift: bool = False,
    as_of: Optional[datetime] = None,
) -> str:
    """Build and run ingestion pipelines to load the data pack.

    For index files with multiple entries, runs a separate pipeline per file.
    Files marked with wait_for_completion=True use OpenAPI async_wait trace
    blocking before the next file is ingested.

    Args:
        pack: The data pack metadata.
        file_entries: List of IndexFileEntry objects to load.
        dry_run: If True, preview without ingesting.
        no_time_shift: If True, skip time-shifting.
        as_of: Custom target time for time-shifting.

    Returns:
        The run_id used for this load.
    """
    client_config = _resolve_datapack_client_config()
    run_id = _generate_run_id(pack.name)

    if dry_run:
        for i, entry in enumerate(file_entries):
            click.echo(f"\n--- File {i + 1}/{len(file_entries)}: {entry.path.name} ---")
            click.echo(f"Dry run - would load {entry.path}")
        click.echo(f"\nDry run complete for {len(file_entries)} files.")
        click.echo(f"Would ingest to {client_config.server}.")
        return run_id

    ingest_datapack_file_entries(
        pack,
        file_entries,
        run_id,
        client_config=client_config,
        no_time_shift=no_time_shift,
        as_of=as_of,
    )

    save_load_record(pack, run_id)

    click.echo(f"Data pack '{pack.name}' loaded successfully.")
    return run_id


def unload_pack(
    pack_name: str,
    hard: bool = False,
    dry_run: bool = False,
) -> None:
    """Remove all entities loaded by a data pack.

    Uses the existing rollback infrastructure via run_id.

    Args:
        pack_name: Name of the pack to unload.
        hard: If True, hard-delete entities (irreversible).
        dry_run: If True, show what would be deleted.

    Raises:
        click.ClickException: If the pack has no load record.
    """
    record = get_load_record(pack_name)
    if record is None:
        raise click.ClickException(
            f"No load record found for pack '{pack_name}'. Nothing to unload.\n"
            "Only packs loaded via 'datahub datapack load' can be unloaded."
        )

    click.echo(
        f"Unloading data pack '{pack_name}' (run_id={record.run_id}, "
        f"loaded at {record.loaded_at})..."
    )

    if dry_run:
        click.echo(f"Dry run - would rollback run_id={record.run_id}")
        return

    from datahub.cli import cli_utils
    from datahub.ingestion.graph.client import get_default_graph
    from datahub.ingestion.graph.config import ClientMode

    graph = get_default_graph(ClientMode.CLI)
    payload = {"runId": record.run_id, "dryRun": False, "safe": not hard}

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

    click.echo(
        f"Unload complete: {entities_affected} entities affected, "
        f"{aspects_reverted} aspects reverted."
    )

    if unsafe_entity_count > 0:
        click.echo(
            f"Warning: {unsafe_entity_count} entities had external modifications "
            "and were soft-deleted."
        )

    remove_load_record(pack_name)
    click.echo(f"Data pack '{pack_name}' unloaded successfully.")
