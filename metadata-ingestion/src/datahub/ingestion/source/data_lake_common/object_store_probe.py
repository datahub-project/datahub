"""Probe listings for a data lake reached through the S3 API (S3, and GCS via
its S3-compatible endpoint).

Every listing goes through the same s3_boto_utils helpers ingestion uses and
issues only ListBuckets / ListObjectsV2 -- never GetObject, so no object
content and no schema inference. Listings are lazy paginators cut with the
shared `take`, so a limit bounds the requests made, not just what is returned.
"""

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
)
from datahub.ingestion.source.aws.s3_boto_utils import (
    list_buckets,
    list_folders_path,
    list_objects_recursive_path,
)
from datahub.ingestion.source.aws.s3_object_lister import S3ObjectLister
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.data_lake_common.object_store import (
    get_object_store_for_uri,
)
from datahub.ingestion.source.data_lake_common.path_listing import (
    listing_prefix,
    resolve_templated_folders,
    table_marker_prefix,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.corpus import scan_corpus
from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    resolve_corpus_paths,
)
from datahub.ingestion.source.data_lake_common.unstructured.ingest import (
    document_entries,
    with_literal_excludes,
)
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    CorpusPath,
    PathKind,
    StoredObject,
)

# Listings one include may cost while its wildcards are expanded: every
# folder listed on the way, plus (for tables) each resolved prefix, which is
# listed once more for its table folders. Ingestion expands them all; a probe
# must not, because `*/*/{table}` over a large bucket can list for a long time
# -- one request per dead-end folder -- before yielding a single table.
MAX_RESOLVED_PREFIXES = 1000


class _ListingBudgetSpent(Exception):
    """Raised from the resolution callback to stop the walk mid-recursion."""


_BUCKET_NAME = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_AUTH_ERROR_CODES = frozenset(
    {
        "SignatureDoesNotMatch",
        "InvalidAccessKeyId",
        "InvalidSecurity",
        "ExpiredToken",
        "InvalidToken",
        "TokenRefreshRequired",
        "InvalidClientTokenId",
        "ExpiredTokenException",
    }
)
# AwsConnectionConfig resolves credentials -- and assumes aws_role -- inside
# get_session, which first runs on the first listing. STS refusing the role
# rejects the credential; it does not deny the listing.
_CREDENTIAL_OPERATIONS = frozenset(
    {
        "AssumeRole",
        "AssumeRoleWithWebIdentity",
        "AssumeRoleWithSAML",
        "GetCallerIdentity",
    }
)
# Seen with a custom endpoint, where boto's S3 region redirector does not run.
_REGION_ERROR_CODES = frozenset(
    {
        "PermanentRedirect",
        "AuthorizationHeaderMalformed",
        "IllegalLocationConstraintException",
    }
)

T = TypeVar("T")

# S3Source re-raises every listing error of a path_spec walk except a missing
# bucket under {table} (_process_templated_path, _process_simple_path,
# _process_folders), and the pipeline ends the run on it.
_INGESTION_ABORTS = (
    "; ingestion fails the whole run on this listing, so later path_specs are "
    "not ingested either"
)


def _object_key(uri: str) -> str:
    object_store = get_object_store_for_uri(uri)
    assert object_store is not None
    return object_store.get_object_key(uri)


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

    @staticmethod
    def _is_credential_error(exc: ClientError) -> bool:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return (
            exc.operation_name in _CREDENTIAL_OPERATIONS
            or aws_error_code(exc) in _AUTH_ERROR_CODES
            or status == 401
        )

    @contextmanager
    def _storage_errors(
        self,
        context: str,
        *,
        aborts_ingestion: bool = False,
        missing_bucket_skips: bool = False,
    ) -> Iterator[None]:
        """Split storage errors the way the probe contract asks: a missing bucket
        or key is the caller's mistake, a denied listing is recorded as a
        failure (what was listed before it is kept), a rejected credential or
        an unreachable endpoint is a connection error.

        `aborts_ingestion`: the listing is one of a path_spec walk, and the
        failure says ingestion ends the run on it. `missing_bucket_skips`: a
        missing bucket is only the warning _process_templated_path gives.

        Only an error code reaches a message: AWS error text names account ids,
        principals and ARNs, and botocore's client errors name the endpoint host
        or profile.
        """
        try:
            yield
        except ClientError as exc:
            code = aws_error_code(exc)
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if self._is_credential_error(exc):
                raise ProbeConnectionError(
                    f"{context}: credential rejected ({code or status})"
                ) from exc
            if code == "NoSuchBucket" and missing_bucket_skips:
                self.warnings.append(
                    f"{context}: no such bucket; ingestion warns 'Missing "
                    f"bucket' and skips this path_spec"
                )
                return
            if code == "NoSuchBucket":
                raise ProbeArgumentError(f"{context}: no such bucket") from exc
            if code == "NoSuchKey":
                raise ProbeArgumentError(f"{context}: no such object") from exc
            if code == "AccessDenied" or code in _REGION_ERROR_CODES:
                why = (
                    "access denied"
                    if code == "AccessDenied"
                    else "the bucket is in another region than the client; set "
                    "aws_region"
                )
                self.failures.append(
                    f"{context}: {why}, so this could not be listed"
                    + (_INGESTION_ABORTS if aborts_ingestion else "")
                )
                return
            raise ProbeConnectionError(
                f"{context}: the storage request failed ({code or status})"
            ) from exc
        except ParamValidationError as exc:
            raise ProbeArgumentError(
                f"{context}: the request was refused before it was sent "
                f"({aws_error_code(exc)})"
            ) from exc
        except BotoCoreError as exc:
            raise ProbeConnectionError(
                f"{context}: could not reach storage or load credentials "
                f"({aws_error_code(exc)})"
            ) from exc

    def _take(
        self,
        listing: Callable[[], Iterable[T]],
        limit: int,
        context: str,
        *,
        aborts_ingestion: bool = False,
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

        with self._storage_errors(context, aborts_ingestion=aborts_ingestion):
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

    def _bounded_prefixes(
        self, prefix: str, listed_after: bool, missing_bucket_skips: bool
    ) -> Iterator[str]:
        """resolve_templated_folders, stopped once it has cost
        MAX_RESOLVED_PREFIXES listings. `listed_after`: the caller lists each
        resolved prefix again, so each one is charged too."""
        spent = 0

        def charge(_: str) -> None:
            nonlocal spent
            spent += 1
            if spent > MAX_RESOLVED_PREFIXES:
                raise _ListingBudgetSpent()

        try:
            # A denial at any depth fails ingestion's walk, so it is a failure
            # here too; the folders resolved before it are kept.
            with self._storage_errors(
                f"resolving the wildcards in {self._display(prefix)}",
                aborts_ingestion=True,
                missing_bucket_skips=missing_bucket_skips,
            ):
                for resolved in resolve_templated_folders(
                    prefix, self._aws_config, on_listing=charge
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
        if not spec.unstructured.enabled:
            return self._table_datasets(spec, path_spec, limit)
        documents = self._take(
            lambda: self._unstructured_files(spec),
            limit,
            "listing unstructured files",
        )
        if not spec.ingests_tables or len(documents) >= limit:
            return documents
        return self._table_datasets(spec, path_spec, limit - len(documents)) + documents

    def _table_datasets(
        self, spec: PathSpec, path_spec: int, limit: int
    ) -> List[Dict[str, str]]:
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
                aborts_ingestion=True,
            )
        dirname, startswith = listing_prefix(spec.include)
        found = self._take(
            lambda: list_objects_recursive_path(
                dirname, startswith=startswith, aws_config=self._aws_config
            ),
            limit,
            f"listing {self._display(dirname)}",
            aborts_ingestion=True,
        )
        return [
            {
                "name": self._display(uri),
                "display_name": spec.extract_table_name_and_path(uri)[0],
            }
            for uri in (f"s3://{o.bucket_name}/{o.key}" for o in found)
        ]

    def _lister(self) -> S3ObjectLister:
        return S3ObjectLister(self._aws_config.get_s3_client())

    def _record_store_error(self, error: StoreAccessError, action: str) -> None:
        """Through _storage_errors, like every other listing here: a denial is a
        scrubbed failure, a rejected credential a connection error, and the raw
        storage message never reaches the caller."""
        context = f"{action} {self._display(error.uri)}"
        cause = error.__cause__
        with self._storage_errors(context):
            if isinstance(cause, (ClientError, BotoCoreError)):
                raise cause
            self.failures.append(f"{context}: {error.kind.value}")

    def _unstructured_paths(self, spec: PathSpec) -> Iterator[CorpusPath]:
        yield from resolve_corpus_paths(
            spec.unstructured_include,
            self._lister(),
            lambda error: self._record_store_error(error, "resolving"),
        )

    def _unstructured_files(self, spec: PathSpec) -> Iterator[Dict[str, str]]:
        """The files ingestion would catalog, chosen as ingestion chooses them,
        from listings alone: a named file is found by listing its key."""
        spec = with_literal_excludes(spec)
        lister = self._lister()
        for path in self._unstructured_paths(spec):
            try:
                if path.kind != PathKind.FOLDER:
                    found = [
                        entry
                        for entry in lister.list_entries(path.uri)
                        if isinstance(entry, StoredObject) and entry.uri == path.uri
                    ]
                    if found:
                        if spec.folder_allowed(path.uri):
                            yield self._file_row(found[0], folder=None, sampled=False)
                        continue
                    if path.kind == PathKind.FILE:
                        continue
                folder_uri = path.uri if path.uri.endswith("/") else path.uri + "/"
                scan = scan_corpus(
                    _object_key(folder_uri),
                    document_entries(lister.list_entries(folder_uri), spec),
                    spec.unstructured,
                    allowed=spec.folder_allowed,
                )
            except StoreAccessError as e:
                self._record_store_error(e, "listing")
                continue
            for obj in scan.selection.selected:
                yield self._file_row(
                    obj, folder=folder_uri, sampled=scan.selection.sampled
                )

    def _file_row(
        self, obj: StoredObject, folder: Optional[str], sampled: bool
    ) -> Dict[str, str]:
        return {
            "name": self._display(obj.uri),
            "display_name": obj.name,
            "folder": self._display(folder) if folder else "",
            "sampled": "true" if sampled else "false",
        }

    def _table_folders(self, spec: PathSpec) -> Iterator[Dict[str, str]]:
        # _process_templated_path, stopped at the folder listing: the partition
        # scan after it lists every object in the table and is not needed to
        # name the table.
        prefix = table_marker_prefix(spec.include)
        for resolved in self._bounded_prefixes(
            prefix, listed_after=True, missing_bucket_skips=True
        ):
            failures_before = len(self.failures)
            with self._storage_errors(
                f"listing {self._display(resolved)}",
                aborts_ingestion=True,
                missing_bucket_skips=True,
            ):
                for folder in list_folders_path(resolved, aws_config=self._aws_config):
                    yield {
                        "name": self._display(folder.path),
                        "display_name": spec.extract_table_name_and_path(folder.path)[
                            0
                        ],
                    }
            if len(self.failures) > failures_before:
                # Ingestion's walk re-raises the denial, so it lists no
                # prefix after this one.
                return

    @probe_method(kind=DatasetContainerSubTypes.FOLDER, row_limit_param="limit")
    def path_spec_folders(self, path_spec: int = 0, limit: int = 200) -> List[str]:
        """The folders an emit_folders_only path_spec (0-based) walks, including
        ones its exclude or hidden-folder rule would skip -- judge them with
        `probe filter --kind Folder`. Lists names only."""
        spec = self._spec(path_spec)
        if spec.unstructured.enabled:
            return self._take(
                lambda: (
                    self._display(path.uri.rstrip("/"))
                    for path in self._unstructured_paths(spec)
                    if path.kind != PathKind.FILE
                ),
                limit,
                "resolving unstructured folders",
            )
        if not spec.emit_folders_only:
            self.warnings.append(
                f"path_spec {path_spec} creates datasets, not folders-only "
                f"containers; list them with datasets"
            )
            return []
        found = self._take(
            lambda: self._bounded_prefixes(
                spec.glob_include, listed_after=False, missing_bucket_skips=False
            ),
            limit,
            "resolving folders",
            aborts_ingestion=True,
        )
        return [self._display(uri.rstrip("/")) for uri in found]
