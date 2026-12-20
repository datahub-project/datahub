import json
from unittest.mock import MagicMock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import WorkunitProcessorContext
from datahub.ingestion.workunit_processors.validate_duplicate_schema_field_paths import (
    ValidateDuplicateSchemaFieldPathsProcessor,
)
from datahub.ingestion.workunit_processors.validate_empty_schema_field_paths import (
    ValidateEmptySchemaFieldPathsProcessor,
)
from datahub.ingestion.workunit_processors.validate_input_fields import (
    ValidateInputFieldsProcessor,
)
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    InputFieldClass,
    InputFieldsClass,
    MetadataChangeProposalClass,
    NumberTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemalessClass,
    SchemaMetadataClass,
    SystemMetadataClass,
    _Aspect,
)

DUMMY_CHART_URN = "urn:li:chart:(grafana,dashboard.123)"
DUMMY_DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:postgres,db.t,PROD)"


@pytest.fixture
def ctx():
    return WorkunitProcessorContext(
        source_report=SourceReport(),
        pipeline_context=MagicMock(),
        source_config=None,
        platform=None,
    )


def _schema_field(field_path: str) -> SchemaFieldClass:
    return SchemaFieldClass(
        fieldPath=field_path,
        type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        nativeDataType="number",
    )


def _schema_metadata(field_paths: list) -> SchemaMetadataClass:
    return SchemaMetadataClass(
        schemaName="t",
        platform="urn:li:dataPlatform:postgres",
        version=0,
        hash="",
        platformSchema=SchemalessClass(),
        fields=[_schema_field(field_path) for field_path in field_paths],
    )


def _input_fields(field_paths: list) -> InputFieldsClass:
    return InputFieldsClass(
        fields=[
            InputFieldClass(
                schemaField=_schema_field(field_path),
                schemaFieldUrn=(
                    f"urn:li:schemaField:({DUMMY_DATASET_URN},{field_path})"
                ),
            )
            for field_path in field_paths
        ]
    )


def _raw_workunit(entity_urn: str, aspect: _Aspect) -> MetadataWorkUnit:
    # The file source emits raw MetadataChangeProposals (mcp_raw).
    # get_aspect_of_type returns a throwaway deserialized copy for those, so a
    # processor mutation is only emitted if it is written back into the
    # proposal's generic aspect.
    raw_mcp = MetadataChangeProposalWrapper(
        entityUrn=entity_urn,
        aspect=aspect,
    ).make_mcp()
    return MetadataWorkUnit(id="raw-mcp-test", mcp_raw=raw_mcp)


def _emitted_field_paths(workunit: MetadataWorkUnit) -> list:
    assert isinstance(workunit.metadata, MetadataChangeProposalClass)
    assert workunit.metadata.aspect is not None
    emitted = json.loads(workunit.metadata.aspect.value)
    return [field["fieldPath"] for field in emitted["fields"]]


def test_validate_input_fields_raw_mcp_is_written_back(ctx):
    processor = ValidateInputFieldsProcessor.create(ctx)
    workunit = _raw_workunit(DUMMY_CHART_URN, _input_fields(["valid_field", ""]))

    out = list(processor.process([workunit]))

    assert len(out) == 1
    assert isinstance(out[0].metadata, MetadataChangeProposalClass)
    assert out[0].metadata.aspect is not None
    emitted = json.loads(out[0].metadata.aspect.value)
    assert [field["schemaField"]["fieldPath"] for field in emitted["fields"]] == [
        "valid_field"
    ]
    assert processor.report.num_input_fields_filtered == 1
    assert processor.report.num_workunits_with_invalid_fields == 1


def test_validate_input_fields_raw_mcp_all_invalid_skips_workunit(ctx):
    processor = ValidateInputFieldsProcessor.create(ctx)
    workunit = _raw_workunit(DUMMY_CHART_URN, _input_fields(["", "   "]))

    out = list(processor.process([workunit]))

    assert len(out) == 0
    assert processor.report.num_input_fields_filtered == 2
    assert processor.report.num_workunits_skipped_entirely == 1


def test_validate_empty_schema_field_paths_raw_mcp_is_written_back(ctx):
    processor = ValidateEmptySchemaFieldPathsProcessor.create(ctx)
    workunit = _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["a", "", "b"]))

    out = list(processor.process([workunit]))

    assert len(out) == 1
    assert _emitted_field_paths(out[0]) == ["a", "b"]
    assert processor.report.total_schema_aspects == 1
    assert processor.report.schemas_with_empty_fields == 1
    assert processor.report.empty_field_paths == 1


def test_validate_empty_schema_field_paths_counter_is_per_workunit(ctx):
    # A clean schema seen after a dirty one must not be counted as having
    # empty fields just because the cumulative counter is non-zero.
    processor = ValidateEmptySchemaFieldPathsProcessor.create(ctx)
    workunits = [
        _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["a", ""])),
        _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["x", "y"])),
        _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["z", ""])),
    ]

    out = list(processor.process(workunits))

    assert len(out) == 3
    assert processor.report.total_schema_aspects == 3
    assert processor.report.schemas_with_empty_fields == 2
    assert processor.report.empty_field_paths == 2


def test_validate_duplicate_schema_field_paths_raw_mcp_is_written_back(ctx):
    processor = ValidateDuplicateSchemaFieldPathsProcessor.create(ctx)
    workunit = _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["a", "b", "a"]))

    out = list(processor.process([workunit]))

    assert len(out) == 1
    assert _emitted_field_paths(out[0]) == ["a", "b"]
    assert processor.report.total_schema_aspects == 1
    assert processor.report.schemas_with_duplicates == 1
    assert processor.report.duplicated_field_paths == 1


@pytest.mark.parametrize(
    "processor_cls,entity_urn,aspect",
    [
        (
            ValidateInputFieldsProcessor,
            DUMMY_CHART_URN,
            _input_fields(["valid_field"]),
        ),
        (
            ValidateEmptySchemaFieldPathsProcessor,
            DUMMY_DATASET_URN,
            _schema_metadata(["a", "b"]),
        ),
        (
            ValidateDuplicateSchemaFieldPathsProcessor,
            DUMMY_DATASET_URN,
            _schema_metadata(["a", "b"]),
        ),
    ],
)
def test_unchanged_raw_mcp_is_not_reserialized(ctx, processor_cls, entity_urn, aspect):
    # Nothing to fix, so the proposal's generic aspect must be left as the
    # very same object rather than re-serialized.
    processor = processor_cls.create(ctx)
    workunit = _raw_workunit(entity_urn, aspect)
    assert isinstance(workunit.metadata, MetadataChangeProposalClass)
    original_generic_aspect = workunit.metadata.aspect

    out = list(processor.process([workunit]))

    assert len(out) == 1
    assert isinstance(out[0].metadata, MetadataChangeProposalClass)
    assert out[0].metadata.aspect is original_generic_aspect


def test_write_back_aspect_is_noop_for_wrapper_workunit():
    # Wrapper workunits expose the live aspect, so write_back_aspect must not
    # replace it with a serialized generic aspect.
    aspect = _schema_metadata(["a"])
    workunit = MetadataChangeProposalWrapper(
        entityUrn=DUMMY_DATASET_URN,
        aspect=aspect,
    ).as_workunit()

    workunit.write_back_aspect(aspect)

    assert isinstance(workunit.metadata, MetadataChangeProposalWrapper)
    assert workunit.metadata.aspect is aspect


def test_validate_empty_schema_field_paths_wrapper_workunit_still_mutates(ctx):
    processor = ValidateEmptySchemaFieldPathsProcessor.create(ctx)
    workunit = MetadataChangeProposalWrapper(
        entityUrn=DUMMY_DATASET_URN,
        aspect=_schema_metadata(["a", ""]),
    ).as_workunit()

    out = list(processor.process([workunit]))

    assert len(out) == 1
    result_aspect = out[0].get_aspect_of_type(SchemaMetadataClass)
    assert result_aspect is not None
    assert [field.fieldPath for field in result_aspect.fields] == ["a"]
    assert processor.report.schemas_with_empty_fields == 1


def test_raw_patch_schema_mcp_passes_through_untouched(ctx):
    # get_aspect_of_type cannot deserialize a raw PATCH, so the validators
    # never see (or write back) it: the generic aspect must come out as the
    # very same object, duplicates and all.
    processor = ValidateDuplicateSchemaFieldPathsProcessor.create(ctx)
    workunit = _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["a", "b", "a"]))
    assert isinstance(workunit.metadata, MetadataChangeProposalClass)
    workunit.metadata.changeType = ChangeTypeClass.PATCH
    original_generic_aspect = workunit.metadata.aspect

    out = list(processor.process([workunit]))

    assert len(out) == 1
    assert isinstance(out[0].metadata, MetadataChangeProposalClass)
    assert out[0].metadata.aspect is original_generic_aspect
    assert processor.report.schemas_with_duplicates == 0


def test_write_back_preserves_proposal_envelope(ctx):
    # Only the generic aspect is replaced; the rest of the proposal
    # envelope must survive the write-back unchanged.
    processor = ValidateEmptySchemaFieldPathsProcessor.create(ctx)
    workunit = _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["a", ""]))
    assert isinstance(workunit.metadata, MetadataChangeProposalClass)
    system_metadata = SystemMetadataClass(lastObserved=123, runId="test-run")
    workunit.metadata.systemMetadata = system_metadata
    original_generic_aspect = workunit.metadata.aspect
    envelope = (
        workunit.metadata.entityUrn,
        workunit.metadata.aspectName,
        workunit.metadata.changeType,
    )

    out = list(processor.process([workunit]))

    assert len(out) == 1
    assert isinstance(out[0].metadata, MetadataChangeProposalClass)
    assert out[0].metadata.aspect is not original_generic_aspect
    assert (
        out[0].metadata.entityUrn,
        out[0].metadata.aspectName,
        out[0].metadata.changeType,
    ) == envelope
    assert out[0].metadata.systemMetadata is system_metadata
    assert _emitted_field_paths(out[0]) == ["a"]


def test_chained_processors_see_written_back_bytes(ctx):
    # The duplicate processor must read the empty processor's written-back
    # bytes, not the original raw aspect.
    empty_processor = ValidateEmptySchemaFieldPathsProcessor.create(ctx)
    duplicate_processor = ValidateDuplicateSchemaFieldPathsProcessor.create(ctx)
    workunit = _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["", "a", "a"]))

    out = list(duplicate_processor.process(empty_processor.process([workunit])))

    assert len(out) == 1
    assert _emitted_field_paths(out[0]) == ["a"]
    assert empty_processor.report.empty_field_paths == 1
    assert duplicate_processor.report.duplicated_field_paths == 1


def test_write_back_aspect_rejects_raw_patch():
    workunit = _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["a"]))
    assert isinstance(workunit.metadata, MetadataChangeProposalClass)
    workunit.metadata.changeType = ChangeTypeClass.PATCH
    original_generic_aspect = workunit.metadata.aspect

    with pytest.raises(ValueError, match="UPSERT"):
        workunit.write_back_aspect(_schema_metadata(["a"]))

    assert workunit.metadata.aspect is original_generic_aspect


def test_write_back_aspect_rejects_mismatched_aspect_type():
    workunit = _raw_workunit(DUMMY_DATASET_URN, _schema_metadata(["a"]))
    assert isinstance(workunit.metadata, MetadataChangeProposalClass)
    original_generic_aspect = workunit.metadata.aspect

    with pytest.raises(ValueError, match="does not match"):
        workunit.write_back_aspect(_input_fields(["a"]))

    assert workunit.metadata.aspect is original_generic_aspect
