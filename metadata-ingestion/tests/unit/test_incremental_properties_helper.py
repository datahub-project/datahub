from unittest import mock

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.workunit_processors.auto_incremental_properties import (
    AutoIncrementalPropertiesProcessor,
)
from datahub.metadata.schema_classes import (
    DatasetPropertiesClass,
    DatasetSnapshotClass,
    MetadataChangeEventClass,
    StatusClass,
)

DATASET_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:databricks,catalog.schema.table,PROD)"
)
PROPERTIES = DatasetPropertiesClass(name="table", description="desc")


def test_non_primary_mcpw_keeps_flag_after_patch_conversion():
    """A non-primary properties workunit must stay non-primary after conversion,
    or stale entity removal will claim the referenced entity for this source."""
    wu = MetadataChangeProposalWrapper(
        entityUrn=DATASET_URN, aspect=PROPERTIES
    ).as_workunit(is_primary_source=False)

    processor = AutoIncrementalPropertiesProcessor(mock.MagicMock())
    result = list(processor.process([wu]))

    assert len(result) == 1
    assert result[0].is_primary_source is False


def test_non_primary_mce_keeps_flag_after_patch_conversion():
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn=DATASET_URN,
            aspects=[StatusClass(removed=False), PROPERTIES],
        ),
    )
    wu = MetadataWorkUnit(id="mce-test", mce=mce, is_primary_source=False)

    processor = AutoIncrementalPropertiesProcessor(mock.MagicMock())
    result = list(processor.process([wu]))

    # Remaining MCE plus the properties patch; both keep the flag.
    assert len(result) == 2
    assert all(not result_wu.is_primary_source for result_wu in result)
