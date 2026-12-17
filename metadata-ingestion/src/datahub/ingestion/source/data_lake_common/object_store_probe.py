import functools
import re
from contextlib import contextmanager
from typing import (
    Callable,
    ClassVar,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Pattern,
    Sequence,
    TypeVar,
)

from botocore.exceptions import BotoCoreError, ClientError, ParamValidationError

from datahub.ingestion.agent.probe_methods import probe_method
from datahub.ingestion.agent.provider_helpers import ProbeProviderBase, take
from datahub.ingestion.agent.verdicts import ProbeArgumentError, ProbeConnectionError
from datahub.ingestion.source.aws.aws_common import (
    AwsConnectionConfig,
    aws_error_code,
    aws_probe_error_code,
    is_aws_credential_error,
    is_skippable_aws_request_error,
)
from datahub.ingestion.source.aws.s3_boto_utils import (
    S3ObjectInfo,
    list_buckets,
    list_folders_path,
    list_objects_recursive_path,
)
from datahub.ingestion.source.aws.s3_listing import (
    S3FolderLister,
    simple_listing_roots,
)
from datahub.ingestion.source.aws.s3_util import get_bucket_name
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.data_lake_common.path_listing import (
    listing_prefix,
    resolve_templated_folders,
    table_marker_prefix,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec

# Listings one include may cost while its wildcards are expanded: every
# folder listed on the way, plus (for tables) each resolved prefix, which is
# listed once more for its table folders. Ingestion expands them all; a probe
# must not, because `*/*/{table}` over a large bucket can list for a long time
# -- one request per dead-end folder -- before yielding a single table.
MAX_RESOLVED_PREFIXES = 1000


class _ListingBudgetSpent(Exception):
    """Raised from the resolution callback to stop the walk mid-recursion."""


_BUCKET_NAME = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
# Seen with a custom endpoint, where boto's S3 region redirector does not run.
_REGION_ERROR_CODES = frozenset(
    {
        "PermanentRedirect",
        "AuthorizationHeaderMalformed",
        "IllegalLocationConstraintException",
    }
)

T = TypeVar("T")

# A listing error while walking a path_spec (_process_templated_path,
# _process_simple_path, _process_folders) skips only that bucket or folder.
_INGESTION_SKIPS = (
    "; ingestion warns, skips it, keeps its datasets from stale-metadata removal "
    "and carries on with the rest of the path_spec"
)

# Listing the buckets themselves fails the path_spec in ingestion, because nothing
# of it can be read.
_INGESTION_FAILS_PATH_SPEC = "; ingestion reports a failure and skips this path_spec"


def _ingestion_note_for(dirname: str) -> str:
    return _INGESTION_SKIPS if get_bucket_name(dirname) else _INGESTION_FAILS_PATH_SPEC


def _refusal_reason(code: Optional[str], status: Optional[int]) -> str:
    if code == "AccessDenied":
        return "access denied"
    if code in _REGION_ERROR_CODES:
        return "the bucket is in another region than the client; set aws_region"
    return f"the storage request failed ({code or status})"


# Issues only ListBuckets and ListObjectsV2, never GetObject, so a probe never reads
# object content.
class S3CompatibleMetadataProbe(ProbeProviderBase):
    display_scheme: ClassVar[str] = "s3://"
    bucket_name_pattern: ClassVar[Pattern[str]] = _BUCKET_NAME

    def __init__(
        self,
        aws_config: AwsConnectionConfig,
        path_specs: Sequence[PathSpec],
        refusal: Optional[str] = None,
    ) -> None:
        self._aws_config = aws_config
        # The s3:// specs ingestion matches with, not the recipe's gs:// ones.
        self._path_specs = list(path_specs)
        # Why this recipe cannot be probed at all, raised as a caller error by
        # every command before it makes a request.
        self._refusal = refusal
        self.failures: List[str] = []

    @staticmethod
    def probe_error_code(exc: BaseException) -> Optional[str]:
        # GCS's S3-compatible endpoint answers with S3's error codes too.
        return aws_probe_error_code(exc)

    def __exit__(self, *exc: object) -> None:
        try:
            self._aws_config.close_cached_s3_clients()
        finally:
            super().__exit__(*exc)

    def _refuse_if_unavailable(self) -> None:
        if self._refusal is not None:
            raise ProbeArgumentError(self._refusal)

    def _display(self, s3_uri: str) -> str:
        return self.display_scheme + s3_uri[len("s3://") :]

    def _bucket_uri(self, bucket: str, prefix: str) -> str:
        self._refuse_if_unavailable()
        if not self.bucket_name_pattern.match(bucket):
            raise ProbeArgumentError(f"'{bucket}' is not a bucket name")
        if prefix and not prefix.endswith("/"):
            prefix += "/"
        return f"s3://{bucket}/{prefix.lstrip('/')}"

    @contextmanager
    def _storage_errors(
        self,
        context: str,
        *,
        ingestion_note: str = "",
        missing_bucket_skips: bool = False,
    ) -> Iterator[None]:
        """Split storage errors the way the probe contract asks: a missing bucket
        or key is the caller's mistake, a denied listing is recorded as a
        failure (what was listed before it is kept), a rejected credential or
        an unreachable endpoint is a connection error.

        `ingestion_note`: what ingestion does on the same denial, appended to
        the failure. `missing_bucket_skips`: a missing bucket is only the
        warning ingestion gives while walking a path_spec.

        Only an error code reaches a message: AWS error text names account ids,
        principals and ARNs, and botocore's client errors name the endpoint host
        or profile.
        """
        try:
            yield
        except (ClientError, BotoCoreError) as exc:
            self._record_or_raise(exc, context, ingestion_note, missing_bucket_skips)

    def _record_or_raise(
        self,
        exc: Exception,
        context: str,
        ingestion_note: str,
        missing_bucket_skips: bool,
    ) -> None:
        if isinstance(exc, ParamValidationError):
            raise ProbeArgumentError(
                f"{context}: the request was refused before it was sent "
                f"({aws_error_code(exc)})"
            ) from exc
        if isinstance(exc, BotoCoreError):
            if ingestion_note and is_skippable_aws_request_error(exc):
                self.failures.append(
                    f"{context}: the connection failed ({aws_error_code(exc)}), so "
                    f"this could not be listed" + ingestion_note
                )
                return
            raise ProbeConnectionError(
                f"{context}: could not reach storage or load credentials "
                f"({aws_error_code(exc)})"
            ) from exc
        if not isinstance(exc, ClientError):
            raise exc
        code = aws_error_code(exc)
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if is_aws_credential_error(exc):
            raise ProbeConnectionError(
                f"{context}: credential rejected ({code or status})"
            ) from exc
        if code == "NoSuchBucket" and missing_bucket_skips:
            self.warnings.append(
                f"{context}: no such bucket; ingestion warns 'Missing "
                f"bucket', skips this bucket and leaves its datasets to "
                f"stale-metadata removal, unless no bucket the recipe names can "
                f"be read, which fails the run"
            )
            return
        if code == "NoSuchBucket":
            raise ProbeArgumentError(f"{context}: no such bucket") from exc
        if code == "NoSuchKey":
            raise ProbeArgumentError(f"{context}: no such object") from exc
        # Ingestion skips any other refused request in a listing it walks, so the
        # probe records it the same way instead of stopping.
        # A skewed clock is not skippable: ingestion stops on it, so the probe does too.
        if (
            code == "AccessDenied"
            or code in _REGION_ERROR_CODES
            or (ingestion_note and is_skippable_aws_request_error(exc))
        ):
            self.failures.append(
                f"{context}: {_refusal_reason(code, status)}, so this could not be "
                f"listed" + ingestion_note
            )
            return
        raise ProbeConnectionError(
            f"{context}: the storage request failed ({code or status})"
        ) from exc

    def _take(
        self,
        listing: Callable[[], Iterable[T]],
        limit: int,
        context: str,
        *,
        ingestion_note: str = "",
        missing_bucket_skips: bool = False,
    ) -> List[T]:
        self._refuse_if_unavailable()
        # A factory, not an iterable: the listing is created inside the error
        # context, so a helper that raises on the call rather than on the first
        # item is classified too.
        out: List[T] = []

        def collect(item: T) -> bool:
            # Collected as it is pulled, not from take's return value: a
            # denial _storage_errors records rather than raises keeps what was
            # listed before it.
            out.append(item)
            return True

        with self._storage_errors(
            context,
            ingestion_note=ingestion_note,
            missing_bucket_skips=missing_bucket_skips,
        ):
            # take closes the listing when it stops at the limit, so a
            # suspended wildcard-resolution generator ends deterministically.
            take(listing(), limit, keep=collect)
        return out

    def _spec(self, index: int) -> PathSpec:
        self._refuse_if_unavailable()
        if not 0 <= index < len(self._path_specs):
            raise ProbeArgumentError(
                f"path_spec {index} does not exist; the recipe has "
                f"{len(self._path_specs)} (0-based)"
            )
        return self._path_specs[index]

    def _bounded_prefixes(self, prefix: str, listed_after: bool) -> Iterator[str]:
        """resolve_templated_folders, stopped once it has cost
        MAX_RESOLVED_PREFIXES listings. `listed_after`: the caller lists each
        resolved prefix again, so each one is charged too."""
        spent = 0

        def charge(_: str) -> None:
            nonlocal spent
            spent += 1
            if spent > MAX_RESOLVED_PREFIXES:
                raise _ListingBudgetSpent()

        def skip(dirname: str, exc: Exception) -> None:
            # Ingestion skips a folder whose listing fails and resolves its
            # siblings, so the probe records it and walks on too.
            # Through _storage_errors, so a subclass's handling (the GCS token
            # refresh) applies inside the walk too.
            with self._storage_errors(
                f"listing {self._display(dirname)}",
                ingestion_note=_ingestion_note_for(dirname),
                missing_bucket_skips=True,
            ):
                raise exc

        # A credential or configuration error is not a listing error, so it never
        # reaches `skip`: it is raised here and stops the walk, as in ingestion.
        try:
            with self._storage_errors(
                f"resolving the wildcards in {self._display(prefix)}",
                ingestion_note=_INGESTION_SKIPS,
                missing_bucket_skips=True,
            ):
                for resolved in resolve_templated_folders(
                    prefix,
                    S3FolderLister(self._aws_config),
                    on_listing=charge,
                    on_listing_error=skip,
                ):
                    if listed_after:
                        charge(resolved)
                    yield resolved
        except _ListingBudgetSpent:
            self.warnings.append(
                f"stopped after {MAX_RESOLVED_PREFIXES} listings while resolving "
                f"'{self._display(prefix)}', so this answer may be incomplete; "
                f"narrow the include's wildcards to see the rest"
            )

    def _list_buckets(self, limit: int) -> List[str]:
        return self._take(
            lambda: list_buckets("", self._aws_config), limit, "listing buckets"
        )

    @probe_method(row_limit_param="limit")
    def folders(self, bucket: str, prefix: str = "", limit: int = 200) -> List[str]:
        """Folders one level under bucket/prefix, as full URIs -- the storage
        layout to write a path_spec include against. Lists names only."""
        uri = self._bucket_uri(bucket, prefix)
        entries = self._take(
            lambda: list_folders_path(uri, aws_config=self._aws_config),
            limit,
            f"listing {self._display(uri)}",
        )
        return [self._display(e.path) for e in entries]

    @probe_method(row_limit_param="limit")
    def objects(
        self, bucket: str, prefix: str = "", limit: int = 200
    ) -> List[Dict[str, object]]:
        """Objects under bucket/prefix, recursively: URI, size in bytes and last
        modified time. Use it to check file extensions against a path_spec's
        file_types. Metadata only -- object contents are never read."""
        uri = self._bucket_uri(bucket, prefix)
        found = self._take(
            lambda: list_objects_recursive_path(uri, aws_config=self._aws_config),
            limit,
            f"listing {self._display(uri)}",
        )
        return [
            {
                "name": self._display(f"s3://{o.bucket_name}/{o.key}"),
                "size": o.size,
                "last_modified": o.last_modified.isoformat(),
            }
            for o in found
        ]

    @probe_method(kind=DatasetSubTypes.TABLE, row_limit_param="limit")
    def datasets(self, path_spec: int = 0, limit: int = 200) -> List[Dict[str, str]]:
        """The candidate datasets one path_spec (0-based) resolves to, listed the
        way ingestion lists them: table folders for an include with {table},
        otherwise every object under the include's fixed prefix. Candidates the
        path_spec would drop are reported, not hidden -- judge them with
        `probe filter --kind Table`. Metadata only."""
        spec = self._spec(path_spec)
        if spec.emit_folders_only:
            self.warnings.append(
                f"path_spec {path_spec} sets emit_folders_only and creates no "
                f"datasets; list its folders with path_spec_folders"
            )
            return []
        if "{table}" in spec.include:
            return self._take(
                lambda: self._table_folders(spec),
                limit,
                "resolving tables",
                ingestion_note=_INGESTION_SKIPS,
            )
        dirname = self._display(listing_prefix(spec.include).prefix)
        roots = self._take(
            lambda: simple_listing_roots(spec.include, self._aws_config),
            MAX_RESOLVED_PREFIXES + 1,
            f"listing {dirname}",
            ingestion_note=_ingestion_note_for(listing_prefix(spec.include).prefix),
        )
        if len(roots) > MAX_RESOLVED_PREFIXES:
            roots = roots[:MAX_RESOLVED_PREFIXES]
            self.warnings.append(
                f"listed only the first {MAX_RESOLVED_PREFIXES} buckets matching "
                f"'{dirname}', so this answer may be incomplete; narrow the "
                f"include's bucket wildcard to see the rest"
            )
        found: List[S3ObjectInfo] = []
        for root in roots:
            if len(found) >= limit:
                break
            found += self._take(
                functools.partial(
                    list_objects_recursive_path,
                    root.prefix,
                    startswith=root.startswith,
                    aws_config=self._aws_config,
                ),
                limit - len(found),
                f"listing {self._display(root.prefix)}",
                ingestion_note=_INGESTION_SKIPS,
                # Ingestion warns "Missing bucket" and moves on to the next bucket.
                missing_bucket_skips=True,
            )
        return [
            {
                "name": self._display(uri),
                "display_name": spec.extract_table_name_and_path(uri)[0],
            }
            for uri in (f"s3://{o.bucket_name}/{o.key}" for o in found)
        ]

    def _table_folders(self, spec: PathSpec) -> Iterator[Dict[str, str]]:
        # _process_templated_path, stopped at the folder listing: the partition
        # scan after it lists every object in the table and is not needed to
        # name the table.
        prefix = table_marker_prefix(spec.include)
        for resolved in self._bounded_prefixes(prefix, listed_after=True):
            with self._storage_errors(
                f"listing {self._display(resolved)}",
                ingestion_note=_ingestion_note_for(resolved),
                missing_bucket_skips=True,
            ):
                for folder in list_folders_path(resolved, aws_config=self._aws_config):
                    yield {
                        "name": self._display(folder.path),
                        "display_name": spec.extract_table_name_and_path(folder.path)[
                            0
                        ],
                    }

    @probe_method(kind=DatasetContainerSubTypes.FOLDER, row_limit_param="limit")
    def path_spec_folders(self, path_spec: int = 0, limit: int = 200) -> List[str]:
        """The folders an emit_folders_only path_spec (0-based) walks, including
        ones its exclude or hidden-folder rule would skip -- judge them with
        `probe filter --kind Folder`. Lists names only."""
        spec = self._spec(path_spec)
        if not spec.emit_folders_only:
            self.warnings.append(
                f"path_spec {path_spec} creates datasets, not folders-only "
                f"containers; list them with datasets"
            )
            return []
        found = self._take(
            lambda: self._bounded_prefixes(spec.glob_include, listed_after=False),
            limit,
            "resolving folders",
            ingestion_note=_INGESTION_SKIPS,
        )
        return [self._display(uri.rstrip("/")) for uri in found]
