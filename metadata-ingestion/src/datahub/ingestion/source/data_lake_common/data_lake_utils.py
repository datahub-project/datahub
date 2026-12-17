import functools
import logging
from typing import (
    AbstractSet,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
)
from urllib.parse import unquote

from pydantic import BaseModel, ConfigDict

from datahub.emitter.mcp_builder import (
    BucketKey,
    ContainerKey,
    FolderKey,
    KeyType,
    add_dataset_to_container,
    gen_containers,
)
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.aws.s3_util import (
    get_bucket_relative_path,
    get_s3_prefix,
    is_s3_uri,
)
from datahub.ingestion.source.azure.abs_utils import (
    get_abs_prefix,
    get_container_relative_path,
    is_abs_uri,
)
from datahub.ingestion.source.common.subtypes import DatasetContainerSubTypes
from datahub.ingestion.source.data_lake_common.object_store import (
    get_object_store_bucket_name,
    get_object_store_for_uri,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.gcs.gcs_utils import (
    get_gcs_prefix,
    is_gcs_uri,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StateProviderWrapper,
)
from datahub.metadata.schema_classes import (
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    StringTypeClass,
)
from datahub.metadata.urns import DatasetUrn
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.urn import guess_entity_type

# hide annoying debug errors from py4j
logging.getLogger("py4j").setLevel(logging.ERROR)
logger: logging.Logger = logging.getLogger(__name__)

PLATFORM_S3 = "s3"
PLATFORM_GCS = "gcs"
PLATFORM_ABS = "abs"


def add_partition_columns_to_schema(
    path_spec: PathSpec, full_path: str, fields: List[SchemaFieldClass]
) -> None:
    # Check if using fieldPath v2 format
    is_fieldpath_v2 = any(
        field.fieldPath.startswith("[version=2.0]") for field in fields
    )

    # Extract partition information from path
    partition_keys = path_spec.get_partition_from_path(full_path)
    if not partition_keys:
        return

    # Add partition fields to schema
    for partition_key in partition_keys:
        fields.append(
            SchemaFieldClass(
                fieldPath=(
                    f"{partition_key[0]}"
                    if not is_fieldpath_v2
                    else f"[version=2.0].[type=string].{partition_key[0]}"
                ),
                nativeDataType="string",
                type=SchemaFieldDataTypeClass(StringTypeClass()),
                isPartitioningKey=True,
                nullable=False,
                recursive=False,
            )
        )


class ContainerWUCreator:
    processed_containers: List[str]

    def __init__(
        self,
        platform: str,
        platform_instance: Optional[str],
        env: str,
        *,
        bucket_parent_key: Optional[ContainerKey] = None,
    ) -> None:
        self.processed_containers = []
        self.platform = platform
        self.instance = platform_instance
        self.env = env
        # Parent of every bucket container, e.g. the AWS account that owns them.
        self.bucket_parent_key = bucket_parent_key

    def create_emit_containers(
        self,
        container_key: KeyType,
        name: str,
        sub_types: List[str],
        parent_container_key: Optional[ContainerKey] = None,
        domain_urn: Optional[str] = None,
    ) -> Iterable[MetadataWorkUnit]:
        if container_key.guid() not in self.processed_containers:
            container_wus = gen_containers(
                container_key=container_key,
                name=name,
                sub_types=sub_types,
                parent_container_key=parent_container_key,
                domain_urn=domain_urn,
            )
            self.processed_containers.append(container_key.guid())
            logger.debug(f"Creating container with key: {container_key}")
            yield from container_wus

    def gen_folder_key(self, abs_path):
        return FolderKey(
            platform=self.platform,
            instance=self.instance,
            env=self.env,
            backcompat_env_as_instance=True,
            folder_abs_path=abs_path,
        )

    def gen_bucket_key(self, name):
        return BucketKey(
            platform=self.platform,
            instance=self.instance,
            env=self.env,
            backcompat_env_as_instance=True,
            bucket_name=name,
        )

    @staticmethod
    def get_protocol(path: str) -> str:
        object_store = get_object_store_for_uri(path)
        if object_store:
            prefix = object_store.get_prefix(path)
            if prefix:
                return prefix

        # Legacy fallback
        protocol: Optional[str] = None
        if is_s3_uri(path):
            protocol = get_s3_prefix(path)
        elif is_gcs_uri(path):
            protocol = get_gcs_prefix(path)
        elif is_abs_uri(path):
            protocol = get_abs_prefix(path)

        if protocol:
            return protocol
        else:
            raise ValueError(
                f"Unable to get protocol or invalid protocol from path: {path}"
            )

    @staticmethod
    def get_bucket_name(path: str) -> str:
        """
        Get the bucket/container name from any supported object store URI.

        Delegates to the abstract get_object_store_bucket_name function.
        """
        return get_object_store_bucket_name(path)

    def get_sub_types(self) -> str:
        if self.platform == PLATFORM_S3:
            return DatasetContainerSubTypes.S3_BUCKET
        elif self.platform == PLATFORM_GCS:
            return DatasetContainerSubTypes.GCS_BUCKET
        elif self.platform == PLATFORM_ABS:
            return DatasetContainerSubTypes.ABS_CONTAINER
        raise ValueError(f"Unable to sub type for platform: {self.platform}")

    def get_base_full_path(self, path: str) -> str:
        object_store = get_object_store_for_uri(path)
        if object_store:
            return object_store.get_object_key(path)

        # Legacy fallback
        if self.platform == "s3" or self.platform == "gcs":
            return get_bucket_relative_path(path)
        elif self.platform == "abs":
            return get_container_relative_path(path)
        raise ValueError(f"Unable to get base full path from path: {path}")

    def _emit_bucket(
        self, path: str
    ) -> Tuple[List[MetadataWorkUnit], Optional[ContainerKey], str]:
        """Emit the bucket/container for ``path`` (object stores only). Returns the
        emitted workunits, the bucket key (None for non-object-store platforms), and the
        bucket-relative base path whose components should become folder containers."""
        if self.platform in (PLATFORM_S3, PLATFORM_GCS, PLATFORM_ABS):
            bucket_name = self.get_bucket_name(path)
            bucket_key = self.gen_bucket_key(bucket_name)
            wus = list(
                self.create_emit_containers(
                    container_key=bucket_key,
                    name=bucket_name,
                    sub_types=[self.get_sub_types()],
                    parent_container_key=self.bucket_parent_key,
                )
            )
            return wus, bucket_key, self.get_base_full_path(path)
        return [], None, path

    def _emit_folder_chain(
        self, parent_key: Optional[ContainerKey], folder_names: List[str]
    ) -> Tuple[List[MetadataWorkUnit], Optional[ContainerKey]]:
        """Emit a Container per name in ``folder_names``, chained under ``parent_key``.
        Returns the emitted workunits and the leaf folder's key."""
        wus: List[MetadataWorkUnit] = []
        parent_path: Optional[str] = None
        if isinstance(parent_key, BucketKey):
            parent_path = parent_key.bucket_name
        elif isinstance(parent_key, FolderKey):
            parent_path = parent_key.folder_abs_path
        elif parent_key is not None:
            parent_path = ""
        for folder, folder_key in zip(
            folder_names, self._folder_keys(parent_path, folder_names), strict=True
        ):
            wus.extend(
                self.create_emit_containers(
                    container_key=folder_key,
                    name=folder,
                    sub_types=[DatasetContainerSubTypes.FOLDER],
                    parent_container_key=parent_key,
                )
            )
            parent_key = folder_key
        return wus, parent_key

    def _folder_keys(
        self, parent_path: Optional[str], folder_names: Sequence[str]
    ) -> List[FolderKey]:
        """Keys of a chain of folders under `parent_path` (a bucket name or a
        folder's path), each folder's path joined onto its parent's."""
        keys: List[FolderKey] = []
        for folder in folder_names:
            parent_path = folder if parent_path is None else f"{parent_path}/{folder}"
            keys.append(self.gen_folder_key(parent_path))
        return keys

    def container_keys(self, folder_path: str) -> List[ContainerKey]:
        """Keys of the containers emitted for `folder_path`, outermost first.

        `folder_path` is spelled as a dataset name is, without the scheme or
        account (`bkt/a/b`): on an object store it gives the bucket `bkt`, then
        the folders `bkt/a` and `bkt/a/b`. The containers a dataset sits in are
        those of the folder holding it. Stale removal rebuilds container URNs with
        this, so they match what `create_container_hierarchy` emitted.
        """
        parts = folder_path.split("/")
        if self.platform not in (PLATFORM_S3, PLATFORM_GCS, PLATFORM_ABS):
            return list(self._folder_keys(None, parts))
        bucket, folders = parts[0], parts[1:]
        return [self.gen_bucket_key(bucket), *self._folder_keys(bucket, folders)]

    def create_container_hierarchy(
        self, path: str, dataset_urn: str
    ) -> Iterable[MetadataWorkUnit]:
        logger.debug(f"Creating containers for {dataset_urn}")
        bucket_wus, parent_key, base_full_path = self._emit_bucket(path)
        yield from bucket_wus

        parent_folder_path = (
            base_full_path[: base_full_path.rfind("/")]
            if base_full_path.rfind("/") != -1
            else ""
        )

        # Dataset is in the root folder
        if not parent_folder_path and parent_key is None:
            logger.warning(
                f"Failed to associate Dataset ({dataset_urn}) with container"
            )
            return

        if parent_folder_path:
            chain_wus, parent_key = self._emit_folder_chain(
                parent_key, parent_folder_path.split("/")
            )
            yield from chain_wus

        assert parent_key is not None
        yield from add_dataset_to_container(parent_key, dataset_urn)

    def create_folder_containers(self, folder_path: str) -> Iterable[MetadataWorkUnit]:
        """
        Emit the bucket and every folder component of ``folder_path`` as Containers,
        WITHOUT creating or linking any dataset.

        Used by folders-only path specs to catalog storage paths (e.g. unstructured
        media) without reading file content. Unlike create_container_hierarchy, the
        final path component is itself a folder (not a dataset leaf), and no
        add_dataset_to_container link is emitted.
        """
        bucket_wus, parent_key, base_full_path = self._emit_bucket(folder_path)
        yield from bucket_wus

        base_full_path = base_full_path.strip("/")
        if not base_full_path:
            return

        chain_wus, _ = self._emit_folder_chain(parent_key, base_full_path.split("/"))
        yield from chain_wus


# URN names percent-encode `,`, `(` and `)`, and the recipe or the server may
# lowercase them, so paths are compared decoded and case-folded. Folding can only
# keep more datasets, never remove more.
def _comparable_name(name: str) -> str:
    return unquote(name).casefold()


class _ComparableDataset(BaseModel):
    model_config = ConfigDict(frozen=True)

    platform: str
    name: str


# The stale-removal handler asks every keep about one URN before moving on, so a
# small cache parses each URN once.
@functools.lru_cache(maxsize=1024)
def _comparable_dataset(urn: str) -> Optional[_ComparableDataset]:
    try:
        dataset = DatasetUrn.from_string(urn)
    except InvalidUrnError:
        return None
    return _ComparableDataset(
        platform=dataset.get_data_platform_urn().platform_name,
        name=_comparable_name(dataset.name),
    )


class SkippedPaths:
    """The dataset-name prefixes a run skipped, as one stale-removal matcher.

    Every skipped listing adds a prefix here instead of registering its own
    matcher, so checking a stale URN costs one parse and a set lookup per level
    of its path, however many listings failed.

    Bucket and folder container URNs hash their path, so they cannot be read
    back. They are rebuilt instead from the dataset names of the last run: a
    container is kept when a kept dataset sits in it, released when only
    datasets that are gone did, and kept when no dataset names it (such as an
    account container, or a path lowercased in the URNs).
    """

    def __init__(
        self,
        platform: str,
        platform_instance: Optional[str],
        env: str,
        previous_urns: Callable[[], Optional[AbstractSet[str]]],
    ) -> None:
        self._platform = platform
        self._platform_instance = platform_instance
        self._instance_prefix = (
            _comparable_name(f"{platform_instance}.") if platform_instance else ""
        )
        self._container_keys = ContainerWUCreator(platform, platform_instance, env)
        self._previous_urns = previous_urns
        self._whole_instance = False
        self._prefixes: Set[str] = set()
        # The skipped prefixes as listed, which container keys are built from.
        self._listed_prefixes: Set[str] = set()
        # Every folder above a skipped prefix.
        self._above_prefixes: Set[str] = set()
        # Built on the first container asked about; a new prefix rebuilds them.
        self._known_containers: Optional[Set[str]] = None
        self._needed_containers: Set[str] = set()

    def add(self, dataset_name_prefix: str) -> None:
        self._known_containers = None
        if not dataset_name_prefix:
            self._whole_instance = True
            return
        name_prefix = self._instance_prefix + _comparable_name(dataset_name_prefix)
        self._prefixes.add(name_prefix)
        self._listed_prefixes.add(dataset_name_prefix.strip("/"))
        self._above_prefixes.update(_folders_above(name_prefix))

    def __call__(self, urn: str) -> bool:
        entity_type = guess_entity_type(urn)
        if entity_type == "container":
            return self._keeps_container(urn)
        if entity_type != "dataset":
            return False
        return self._keeps_dataset(urn)

    def _keeps_dataset(self, urn: str) -> bool:
        dataset = _comparable_dataset(urn)
        if dataset is None or dataset.platform != self._platform:
            return False
        name = dataset.name
        if self._whole_instance and name.startswith(self._instance_prefix):
            return True
        return (
            name in self._prefixes
            or any(folder in self._prefixes for folder in _folders_above(name))
            # A table named above the skipped folder, as with `{table}/{dept}/` where
            # the folder skipped is a `{dept}` one, had files there that were not seen.
            or name in self._above_prefixes
        )

    def _keeps_container(self, urn: str) -> bool:
        if self._known_containers is None:
            self._index_containers()
        assert self._known_containers is not None
        return urn not in self._known_containers or urn in self._needed_containers

    def _index_containers(self) -> None:
        known: Set[str] = set()
        needed: Set[str] = set()
        # Stale removal has already read this checkpoint, so this is cached. If it
        # still raises, stale removal reports a failure and deletes nothing.
        previous = self._previous_urns()
        self._known_containers, self._needed_containers = known, needed
        # Datasets in one folder share its containers.
        by_folder: Dict[str, List[str]] = {}
        # The skipped folder and everything above it stay even when no kept
        # dataset sits in them, as under a folders-only path spec: a bucket named
        # only by a gone dataset must not be removed above the folders kept here.
        for prefix in self._listed_prefixes:
            needed.update(self._container_urns(by_folder, prefix))
        for urn in previous or ():
            if guess_entity_type(urn) != "dataset":
                continue
            folder = self._dataset_folder(urn)
            if folder is None:
                continue
            urns = self._container_urns(by_folder, folder)
            known.update(urns)
            if self._keeps_dataset(urn):
                needed.update(urns)

    def _dataset_folder(self, dataset_urn: str) -> Optional[str]:
        """The folder a dataset of this platform sits in, as `ContainerWUCreator`
        spells it: `bkt/a/b/t` gives `bkt/a/b`. None at the root."""
        try:
            dataset = DatasetUrn.from_string(dataset_urn)
        except InvalidUrnError:
            return None
        if dataset.get_data_platform_urn().platform_name != self._platform:
            return None
        name = unquote(dataset.name)
        if self._platform_instance:
            instance_prefix = f"{self._platform_instance}."
            if not name.startswith(instance_prefix):
                return None
            name = name[len(instance_prefix) :]
        if "/" not in name:
            return None
        return name.rsplit("/", 1)[0]

    def _container_urns(self, cache: Dict[str, List[str]], folder: str) -> List[str]:
        if folder not in cache:
            cache[folder] = [
                key.as_urn() for key in self._container_keys.container_keys(folder)
            ]
        return cache[folder]


def _folders_above(name: str) -> Iterator[str]:
    """`a/b/c` gives `a` and `a/b`."""
    position = name.find("/")
    while position != -1:
        yield name[:position]
        position = name.find("/", position + 1)


def report_skipped_listing(
    report: SourceReport,
    state_provider: StateProviderWrapper,
    skipped_paths: SkippedPaths,
    *,
    title: str,
    message: str,
    scope: str,
    dataset_name_prefix: str,
    exc: Optional[Exception] = None,
) -> None:
    report.warning(
        title=title,
        message=message,
        context=scope,
        exc=exc,
    )
    skipped_paths.add(dataset_name_prefix)
    # The same matcher every time: the state provider lists the scope and keeps
    # one matcher, which now also covers this prefix.
    state_provider.keep_from_stale_removal(scope, skipped_paths)
