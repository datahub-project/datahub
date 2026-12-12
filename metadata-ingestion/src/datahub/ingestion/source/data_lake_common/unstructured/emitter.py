from datetime import datetime
from typing import Callable, Dict, Iterable, Optional

from datahub.emitter.mce_builder import (
    ALL_ENV_TYPES,
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import (
    BucketKey,
    ContainerKey,
    FolderKey,
    include_env_in_container_properties,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    ContainerWUCreator,
)
from datahub.ingestion.source.data_lake_common.unstructured.file_types import (
    classify_file,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    CorpusStats,
    StoredObject,
)
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    SubTypesClass,
    TimeStampClass,
)
from datahub.utilities.urn_encoder import UrnEncoder


def _timestamp(value: Optional[datetime]) -> Optional[TimeStampClass]:
    return TimeStampClass(time=int(value.timestamp() * 1000)) if value else None


def _last_modified(obj: StoredObject) -> Optional[TimeStampClass]:
    timestamp = _timestamp(obj.last_modified)
    if timestamp is not None and obj.modified_by and obj.modified_by.actor_urn:
        timestamp.actor = obj.modified_by.actor_urn
    return timestamp


def _container_env(key: ContainerKey) -> Optional[str]:
    # As gen_containers sets it, so this full upsert neither adds nor drops env.
    if not include_env_in_container_properties():
        return None
    return key.env if key.env in ALL_ENV_TYPES else None


def _container_name(key: ContainerKey) -> str:
    if isinstance(key, BucketKey):
        return key.bucket_name
    assert isinstance(key, FolderKey)
    return key.folder_abs_path.rsplit("/", 1)[-1]


def file_custom_properties(
    obj: StoredObject, corpus_uri: Optional[str]
) -> Dict[str, str]:
    file_type = classify_file(obj.name, obj.content_type)
    properties = {
        "object_type": file_type.object_type.value,
        "source_uri": obj.uri,
        "size_in_bytes": str(obj.size),
    }
    optional = {
        "mime_type": file_type.mime_type,
        # A store-assigned version id when versioning is on, else the ETag.
        "version": obj.version_id or obj.etag,
        "etag": obj.etag,
        "language": obj.content_language,
        "last_modified_by": obj.modified_by.actor if obj.modified_by else None,
        "corpus_uri": corpus_uri,
    }
    properties.update({key: value for key, value in optional.items() if value})
    return properties


class FileObjectEmitter:
    """Emits unstructured files as File datasets nested in folder containers,
    and folder statistics on each corpus's container. Dataset names and console
    URLs come from the source so they match its table datasets."""

    def __init__(
        self,
        container_creator: ContainerWUCreator,
        dataset_name: Callable[[str], str],
        external_url: Optional[Callable[[str], Optional[str]]] = None,
    ) -> None:
        self.container_creator = container_creator
        self.dataset_name = dataset_name
        self.external_url = external_url

    def dataset_urn(self, uri: str) -> str:
        return make_dataset_urn_with_platform_instance(
            self.container_creator.platform,
            UrnEncoder.encode_string(self.dataset_name(uri)),
            self.container_creator.instance,
            self.container_creator.env,
        )

    def corpus_workunits(
        self, corpus_uri: str, stats: CorpusStats
    ) -> Iterable[MetadataWorkUnit]:
        yield from self.container_creator.create_folder_containers(corpus_uri)
        # Written separately because containers are emitted once per run: the
        # corpus folder may already exist from a file under another corpus, or
        # be the bucket itself.
        key = self.container_creator.container_key_for_folder(corpus_uri)
        urn = key.as_urn()
        yield MetadataWorkUnit(
            id=f"{urn}-containerProperties-corpus-stats",
            mcp=MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=ContainerPropertiesClass(
                    name=_container_name(key),
                    env=_container_env(key),
                    customProperties={
                        **key.property_dict(),
                        **stats.as_custom_properties(),
                    },
                ),
            ),
        )

    def file_workunits(
        self, obj: StoredObject, corpus_uri: Optional[str]
    ) -> Iterable[MetadataWorkUnit]:
        urn = self.dataset_urn(obj.uri)
        yield MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=DatasetPropertiesClass(
                name=obj.name,
                qualifiedName=obj.uri,
                customProperties=file_custom_properties(obj, corpus_uri),
                externalUrl=self.external_url(obj.uri) if self.external_url else None,
                created=_timestamp(obj.created),
                lastModified=_last_modified(obj),
            ),
        ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=SubTypesClass(typeNames=[DatasetSubTypes.FILE])
        ).as_workunit()
        platform = self.container_creator.platform
        instance = self.container_creator.instance
        if instance:
            yield MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=DataPlatformInstanceClass(
                    platform=make_data_platform_urn(platform),
                    instance=make_dataplatform_instance_urn(platform, instance),
                ),
            ).as_workunit()
        yield from self.container_creator.create_container_hierarchy(obj.uri, urn)
