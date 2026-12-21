import json

from datahub.emitter.aspect import JSON_CONTENT_TYPE, JSON_PATCH_CONTENT_TYPE
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    ContainerClass,
    DatasetSnapshotClass,
    GenericAspectClass,
    MetadataChangeEventClass,
    MetadataChangeProposalClass,
    StatusClass,
    UpstreamLineageClass,
)
from datahub.specific.dataset import DatasetPatchBuilder


def test_get_aspects_of_type_mcp():
    aspect = StatusClass(False)
    wu = MetadataChangeProposalWrapper(
        entityUrn="urn:li:container:asdf", aspect=aspect
    ).as_workunit()
    assert wu.get_aspect_of_type(StatusClass) == aspect
    assert wu.get_aspect_of_type(ContainerClass) is None


def test_get_aspects_of_type_mce():
    status_aspect = StatusClass(False)
    status_aspect_2 = StatusClass(True)
    lineage_aspect = UpstreamLineageClass(upstreams=[])
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn="urn:li:dataset:asdf",
            aspects=[status_aspect, lineage_aspect, status_aspect_2],
        )
    )
    wu = MetadataWorkUnit(id="id", mce=mce)
    assert wu.get_aspect_of_type(StatusClass) == status_aspect_2
    assert wu.get_aspect_of_type(UpstreamLineageClass) == lineage_aspect
    assert wu.get_aspect_of_type(ContainerClass) is None


def test_get_aspects_of_type_mcpc():
    aspect = StatusClass(False)
    mcpc = MetadataChangeProposalClass(
        entityUrn="urn:li:container:asdf",
        entityType="container",
        changeType=ChangeTypeClass.UPSERT,
        aspectName=StatusClass.ASPECT_NAME,
        aspect=GenericAspectClass(
            value=json.dumps(aspect.to_obj()).encode(),
            contentType=JSON_CONTENT_TYPE,
        ),
    )
    wu = MetadataWorkUnit(id="id", mcp_raw=mcpc)
    assert wu.get_aspect_of_type(StatusClass) == aspect
    assert wu.get_aspect_of_type(ContainerClass) is None

    # Failure scenarios
    mcpc = MetadataChangeProposalClass(
        entityUrn="urn:li:container:asdf",
        entityType="container",
        changeType=ChangeTypeClass.UPSERT,
        aspectName="not status",
        aspect=GenericAspectClass(
            value=json.dumps(aspect.to_obj()).encode(),
            contentType=JSON_CONTENT_TYPE,
        ),
    )
    wu = MetadataWorkUnit(id="id", mcp_raw=mcpc)
    assert wu.get_aspect_of_type(StatusClass) is None

    mcpc = MetadataChangeProposalClass(
        entityUrn="urn:li:container:asdf",
        entityType="container",
        changeType=ChangeTypeClass.PATCH,
        aspectName=StatusClass.ASPECT_NAME,
        aspect=GenericAspectClass(
            value=json.dumps({"not_status": True}).encode(),
            contentType=JSON_PATCH_CONTENT_TYPE,
        ),
    )
    wu = MetadataWorkUnit(id="id", mcp_raw=mcpc)
    assert wu.get_aspect_of_type(StatusClass) is None

    mcpc = MetadataChangeProposalClass(
        entityUrn="urn:li:container:asdf",
        entityType="container",
        changeType=ChangeTypeClass.UPSERT,
        aspectName=StatusClass.ASPECT_NAME,
        aspect=GenericAspectClass(
            value=(json.dumps(aspect.to_obj()) + "aaa").encode(),
            contentType=JSON_CONTENT_TYPE,
        ),
    )
    wu = MetadataWorkUnit(id="id", mcp_raw=mcpc)
    assert wu.get_aspect_of_type(StatusClass) is None

    mcpc = MetadataChangeProposalClass(
        entityUrn="urn:li:container:asdf",
        entityType="container",
        changeType=ChangeTypeClass.UPSERT,
        aspectName=StatusClass.ASPECT_NAME,
        aspect=GenericAspectClass(
            value='{"ß": 2}'.encode("latin_1"),
            contentType=JSON_CONTENT_TYPE,
        ),
    )
    wu = MetadataWorkUnit(id="id", mcp_raw=mcpc)
    assert wu.get_aspect_of_type(StatusClass) is None


def test_get_json_patch_aspect():
    patch = GenericAspectClass(
        value=b"[]",
        contentType=JSON_PATCH_CONTENT_TYPE,
    )
    mcpc = MetadataChangeProposalClass(
        entityUrn="urn:li:dataset:asdf",
        entityType="dataset",
        changeType=ChangeTypeClass.PATCH,
        aspectName=UpstreamLineageClass.ASPECT_NAME,
        aspect=patch,
    )
    wu = MetadataWorkUnit(id="id", mcp_raw=mcpc)
    assert wu.get_json_patch_aspect(UpstreamLineageClass) is patch
    assert wu.get_json_patch_aspect(StatusClass) is None

    mcpc.changeType = ChangeTypeClass.UPSERT
    assert wu.get_json_patch_aspect(UpstreamLineageClass) is None

    wu = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dataset:asdf", aspect=UpstreamLineageClass(upstreams=[])
    ).as_workunit()
    assert wu.get_json_patch_aspect(UpstreamLineageClass) is None


def test_decompose_mce_into_mcps_keeps_is_primary_source():
    urn = "urn:li:dataset:(urn:li:dataPlatform:databricks,catalog.schema.table,PROD)"
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn=urn,
            aspects=[StatusClass(removed=False), UpstreamLineageClass(upstreams=[])],
        ),
    )
    wu = MetadataWorkUnit(id="mce-test", mce=mce, is_primary_source=False)

    result = list(wu.decompose_mce_into_mcps())

    assert result
    assert all(not decomposed.is_primary_source for decomposed in result)


def test_as_workunit_copies_both_flags():
    urn = "urn:li:dataset:(urn:li:dataPlatform:databricks,catalog.schema.table,PROD)"
    wu = MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=StatusClass(removed=False)
    ).as_workunit(is_primary_source=False, treat_errors_as_warnings=True)
    mcp = MetadataChangeProposalClass(
        entityUrn=urn,
        entityType="dataset",
        changeType=ChangeTypeClass.PATCH,
        aspectName=UpstreamLineageClass.ASPECT_NAME,
    )

    derived = wu.as_workunit(mcp)

    assert derived.metadata is mcp
    assert derived.id == f"{urn}-upstreamLineage"
    assert derived.is_primary_source is False
    assert derived.treat_errors_as_warnings is True


def test_patch_proposal_as_workunits_carries_flags():
    urn = "urn:li:dataset:(urn:li:dataPlatform:databricks,catalog.schema.table,PROD)"
    patch = DatasetPatchBuilder(urn)
    patch.add_custom_property("key", "value")

    result = list(
        patch.as_workunits(is_primary_source=False, treat_errors_as_warnings=True)
    )

    assert len(result) == 1
    assert result[0].is_primary_source is False
    assert result[0].treat_errors_as_warnings is True
    assert isinstance(result[0].metadata, MetadataChangeProposalClass)
