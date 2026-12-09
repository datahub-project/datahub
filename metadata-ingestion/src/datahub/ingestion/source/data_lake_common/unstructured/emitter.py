from datetime import datetime
from typing import Callable, Dict, Iterable, Optional

from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    ContainerWUCreator,
)
from datahub.ingestion.source.data_lake_common.unstructured.corpus import CorpusScan
from datahub.ingestion.source.data_lake_common.unstructured.file_types import (
    classify_file,
)
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    StoredObject,
)
from datahub.metadata.schema_classes import (
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    SubTypesClass,
    TimeStampClass,
)


def _timestamp(value: Optional[datetime]) -> Optional[TimeStampClass]:
    return TimeStampClass(time=int(value.timestamp() * 1000)) if value else None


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
        "corpus_uri": corpus_uri,
    }
    properties.update({key: value for key, value in optional.items() if value})
    return properties


class FileObjectEmitter:
    """Emits unstructured files as File datasets, nested in folder containers under
    the bucket, with the folder statistics on the corpus folder. The dataset URN
    and external URL come from the source, so names match its other datasets."""

    def __init__(
        self,
        container_creator: ContainerWUCreator,
        make_dataset_urn: Callable[[str], str],
        make_external_url: Optional[Callable[[str], Optional[str]]] = None,
    ) -> None:
        self.container_creator = container_creator
        self.make_dataset_urn = make_dataset_urn
        self.make_external_url = make_external_url

    def corpus_workunits(
        self, corpus_uri: str, scan: CorpusScan
    ) -> Iterable[MetadataWorkUnit]:
        # The corpus folder goes first: containers are emitted once, so a file's
        # folder chain emitted earlier would leave the statistics off.
        yield from self.container_creator.create_folder_containers(
            corpus_uri, leaf_properties=scan.stats.as_custom_properties()
        )
        for obj in scan.selected:
            yield from self.file_workunits(obj, corpus_uri)

    def file_workunits(
        self, obj: StoredObject, corpus_uri: Optional[str]
    ) -> Iterable[MetadataWorkUnit]:
        urn = self.make_dataset_urn(obj.uri)
        yield MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=DatasetPropertiesClass(
                name=obj.name,
                qualifiedName=obj.uri,
                customProperties=file_custom_properties(obj, corpus_uri),
                externalUrl=(
                    self.make_external_url(obj.uri) if self.make_external_url else None
                ),
                created=_timestamp(obj.created),
                lastModified=_timestamp(obj.last_modified),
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
