import json
import time
import unittest
from typing import Callable, Dict, Optional
from unittest.mock import MagicMock, patch

import pytest
import time_machine

from datahub.emitter.aspect import JSON_CONTENT_TYPE
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import INGEST_MAX_PAYLOAD_BYTES
from datahub.emitter.serialization_helper import pre_json_transform
from datahub.ingestion.api.incremental_lineage_helper import (
    convert_upstream_lineage_to_patch_mcp,
)
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import WorkunitProcessorContext
from datahub.ingestion.workunit_processors.ensure_aspect_size import (
    QUERY_PROPERTIES_STATEMENT_MAX_PAYLOAD_BYTES,
    EnsureAspectSizeProcessor,
    EnsureAspectSizeProcessorReport,
    _largest_fitting_prefix,
)
from datahub.metadata.com.linkedin.pegasus2avro.mxe import MetadataChangeEvent
from datahub.metadata.schema_classes import (
    AuditStampClass,
    BinaryJsonSchemaClass,
    ChangeTypeClass,
    DatasetFieldProfileClass,
    DatasetLineageTypeClass,
    DatasetProfileClass,
    DatasetSnapshotClass,
    EspressoSchemaClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    GenericAspectClass,
    KafkaSchemaClass,
    KeyValueSchemaClass,
    MetadataChangeProposalClass,
    MySqlDDLClass,
    NumberTypeClass,
    OracleDDLClass,
    OrcSchemaClass,
    OtherSchemaClass,
    PrestoDDLClass,
    QueryLanguageClass,
    QueryPropertiesClass,
    QuerySourceClass,
    QueryStatementClass,
    QuerySubjectClass,
    QuerySubjectsClass,
    RecordTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemalessClass,
    SchemaMetadataClass,
    StatusClass,
    StringTypeClass,
    SubTypesClass,
    SystemMetadataClass,
    UpstreamClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)


@pytest.fixture
def processor_ctx():
    return WorkunitProcessorContext(
        source_report=SourceReport(),
        pipeline_context=MagicMock(),
        source_config=None,
        platform=None,
    )


@pytest.fixture
def processor(processor_ctx):
    return EnsureAspectSizeProcessor.create(processor_ctx)


def too_big_schema_metadata() -> SchemaMetadataClass:
    fields = [
        SchemaFieldClass(
            "aaaa",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        ),
        SchemaFieldClass(
            "bbbb",
            nativeDataType="string",
            type=SchemaFieldDataTypeClass(type=StringTypeClass()),
        ),
        SchemaFieldClass(
            "cccc",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        ),
    ]
    # simple int type field takes ~160 bytes in JSON representation, below is to assure we exceed the threshold
    for f_no in range(1000):
        fields.append(
            SchemaFieldClass(
                fieldPath=f"t{f_no}",
                nativeDataType="int",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                description=20000 * "a",
            )
        )

    # adding small field to check whether it will still be present in the output
    fields.append(
        SchemaFieldClass(
            "dddd",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        )
    )
    return SchemaMetadataClass(
        schemaName="abcdef",
        version=1,
        platform="s3",
        hash="ABCDE1234567890",
        platformSchema=OtherSchemaClass(rawSchema="aaa"),
        fields=fields,
    )


def nested_schema_metadata() -> SchemaMetadataClass:
    fields = [
        # ---- level 4: array of structs with a leaf inside ----
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=array].[type=struct].items.[type=struct].meta.[type=string].array_leaf",
            nativeDataType="string",
            type=SchemaFieldDataTypeClass(type=StringTypeClass()),
        ),
        # ---- level 2: a struct field and its child ----
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=struct].level1_struct",
            nativeDataType="struct",
            type=SchemaFieldDataTypeClass(type=RecordTypeClass()),
        ),
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=struct].level1_struct.[type=string].child_string",
            nativeDataType="string",
            type=SchemaFieldDataTypeClass(type=StringTypeClass()),
        ),
        # ---- level 1: flat top-level fields ----
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=string].flat_string",
            nativeDataType="string",
            type=SchemaFieldDataTypeClass(type=StringTypeClass()),
        ),
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=int].flat_int",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        ),
        # ---- level 3: struct -> struct -> leaf ----
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=struct].level1_struct.[type=struct].level2_struct",
            nativeDataType="struct",
            type=SchemaFieldDataTypeClass(type=RecordTypeClass()),
        ),
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=struct].level1_struct.[type=struct].level2_struct.[type=int].deep_int",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        ),
    ]
    return SchemaMetadataClass(
        schemaName="nested_example",
        version=1,
        platform="s3",
        hash="ABCDE1234567890",
        platformSchema=OtherSchemaClass(rawSchema="aaa"),
        fields=fields,
    )


def proper_schema_metadata() -> SchemaMetadataClass:
    fields = [
        SchemaFieldClass(
            "aaaa",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        ),
        SchemaFieldClass(
            "bbbb",
            nativeDataType="string",
            type=SchemaFieldDataTypeClass(type=StringTypeClass()),
        ),
        SchemaFieldClass(
            "cccc",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        ),
    ]
    return SchemaMetadataClass(
        schemaName="abcdef",
        version=1,
        platform="s3",
        hash="ABCDE1234567890",
        platformSchema=OtherSchemaClass(rawSchema="aaa"),
        fields=fields,
    )


def proper_query_subjects() -> QuerySubjectsClass:
    subjects = [
        QuerySubjectClass(
            entity="urn:li:dataset:(urn:li:dataPlatform:hive,db1.table1,PROD)"
        ),
        QuerySubjectClass(
            entity="urn:li:dataset:(urn:li:dataPlatform:hive,db1.table2,PROD)"
        ),
        QuerySubjectClass(
            entity="urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db1.table1,PROD),col1)"
        ),
        QuerySubjectClass(
            entity="urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db1.table2,PROD),col2)"
        ),
    ]
    return QuerySubjectsClass(subjects=subjects)


def too_big_query_subjects() -> QuerySubjectsClass:
    subjects = []

    # Add a few table-level subjects
    for i in range(5):
        subjects.append(
            QuerySubjectClass(
                entity=f"urn:li:dataset:(urn:li:dataPlatform:hive,db.table{i},PROD)"
            )
        )

    # Add many column-level subjects with very large entity URNs to exceed the 15MB constraint
    # Each URN will be about 40KB, so 500 subjects should create ~20MB of data
    for i in range(500):
        large_table_name = "a" * 20000  # Very large table name
        large_column_name = "b" * 20000  # Very large column name
        subjects.append(
            QuerySubjectClass(
                entity=f"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,{large_table_name}_{i},PROD),{large_column_name}_{i})"
            )
        )

    return QuerySubjectsClass(subjects=subjects)


def proper_upstream_lineage() -> UpstreamLineageClass:
    upstreams = [
        UpstreamClass(
            dataset="urn:li:dataset:(urn:li:dataPlatform:hive,db1.table1,PROD)",
            type=DatasetLineageTypeClass.TRANSFORMED,
        ),
        UpstreamClass(
            dataset="urn:li:dataset:(urn:li:dataPlatform:hive,db1.table2,PROD)",
            type=DatasetLineageTypeClass.TRANSFORMED,
        ),
    ]
    fine_grained_lineages = [
        FineGrainedLineageClass(
            upstreamType=FineGrainedLineageUpstreamTypeClass.DATASET,
            downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
            upstreams=["urn:li:dataset:(urn:li:dataPlatform:hive,db1.table3,PROD)"],
            downstreams=[
                "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db1.target,PROD),col1)"
            ],
        ),
        FineGrainedLineageClass(
            upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
            downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
            upstreams=[
                "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db1.table4,PROD),col2)"
            ],
            downstreams=[
                "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db1.target,PROD),col2)"
            ],
        ),
    ]
    return UpstreamLineageClass(
        upstreams=upstreams, fineGrainedLineages=fine_grained_lineages
    )


def too_big_upstream_lineage() -> UpstreamLineageClass:
    upstreams = []
    fine_grained_lineages = []

    # Add upstreams (highest priority)
    for i in range(5):
        upstreams.append(
            UpstreamClass(
                dataset=f"urn:li:dataset:(urn:li:dataPlatform:hive,upstream_table_{i},PROD)",
                type=DatasetLineageTypeClass.TRANSFORMED,
            )
        )

    # Add DATASET fine-grained lineages with large URNs
    for i in range(200):
        large_dataset_name = "a" * 20000
        large_downstream_name = "b" * 20000
        fine_grained_lineages.append(
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.DATASET,
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                upstreams=[
                    f"urn:li:dataset:(urn:li:dataPlatform:hive,{large_dataset_name}_{i},PROD)"
                ],
                downstreams=[
                    f"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,target,PROD),{large_downstream_name}_{i})"
                ],
            )
        )

    # Add FIELD_SET fine-grained lineages with large URNs
    for i in range(200):
        large_upstream_name = "c" * 20000
        large_downstream_name = "d" * 20000
        fine_grained_lineages.append(
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                upstreams=[
                    f"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,source,PROD),{large_upstream_name}_{i})"
                ],
                downstreams=[
                    f"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,target,PROD),{large_downstream_name}_{i})"
                ],
            )
        )

    # Add NONE fine-grained lineages with large URNs (lowest priority)
    for i in range(200):
        large_downstream_name = "e" * 20000
        fine_grained_lineages.append(
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.NONE,
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                downstreams=[
                    f"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,target,PROD),{large_downstream_name}_{i})"
                ],
            )
        )

    return UpstreamLineageClass(
        upstreams=upstreams, fineGrainedLineages=fine_grained_lineages
    )


def proper_query_properties() -> QueryPropertiesClass:
    # Create a query properties with a reasonably sized statement (~1KB)
    query_statement = (
        "SELECT * FROM table1 WHERE column1 = 'value' AND column2 > 100;" * 20
    )

    return QueryPropertiesClass(
        statement=QueryStatementClass(
            value=query_statement,
            language=QueryLanguageClass.SQL,
        ),
        source=QuerySourceClass.SYSTEM,
        created=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        lastModified=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
    )


def too_big_query_properties() -> QueryPropertiesClass:
    # Create a query properties with a very large statement (~6MB, exceeding the 5MB default limit)
    # This is larger than the QUERY_PROPERTIES_STATEMENT_MAX_PAYLOAD_BYTES default (5MB)
    large_query_statement = (
        "SELECT col1, col2, col3, col4, col5, col6, col7, col8, col9, col10, "
        "col11, col12, col13, col14, col15, col16, col17, col18, col19, col20 "
        "FROM very_long_table_name_with_lots_of_characters_to_make_it_big "
        "WHERE condition1 = 'some_very_long_value_with_lots_of_text' "
        "AND condition2 IN ('value1', 'value2', 'value3', 'value4') "
        "ORDER BY col1, col2, col3, col4, col5 LIMIT 1000;"
    ) * 15000  # ~6MB

    return QueryPropertiesClass(
        statement=QueryStatementClass(
            value=large_query_statement,
            language=QueryLanguageClass.SQL,
        ),
        source=QuerySourceClass.SYSTEM,
        created=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        lastModified=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        name="Large Test Query",
        description="A test query with a very large statement",
    )


def proper_dataset_profile() -> DatasetProfileClass:
    sample_values = [
        "23483295",
        "234234",
        "324234",
        "12123",
        "3150314",
        "19231",
        "211",
        "93498",
        "12837",
        "73847",
        "12434",
        "33466",
        "98785",
        "4546",
        "4547",
        "342",
        "11",
        "34",
        "444",
        "38576",
    ]
    field_profiles = [
        DatasetFieldProfileClass(fieldPath="a", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="b", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="c", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="d", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="e", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="f", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="g", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="h", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="i", sampleValues=sample_values),
        DatasetFieldProfileClass(fieldPath="j", sampleValues=sample_values),
    ]
    return DatasetProfileClass(
        timestampMillis=int(time.time()) * 1000, fieldProfiles=field_profiles
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_proper_dataset_profile(processor):
    profile = proper_dataset_profile()
    orig_repr = json.dumps(profile.to_obj())
    processor.ensure_dataset_profile_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", profile
    )
    assert orig_repr == json.dumps(profile.to_obj()), (
        "Aspect was modified in case where workunit processor should have been no-op"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_schema_metadata_trims_fields_when_fields_are_too_large(processor):
    schema = too_big_schema_metadata()
    assert len(schema.fields) == 1004

    processor.ensure_schema_metadata_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", schema
    )
    assert len(schema.fields) < 1004, "Schema has not been properly truncated"
    assert len(json.dumps(schema.to_obj())) < INGEST_MAX_PAYLOAD_BYTES, (
        "Aspect exceeded acceptable size"
    )

    # Field trimming should emit a single per-entity warning reporting the dropped
    # count, not one warning per dropped field.
    field_drop_warnings = [
        w
        for w in processor.ctx.source_report.warnings
        if "some fields were dropped" in w.message
    ]
    assert len(field_drop_warnings) == 1
    assert len(field_drop_warnings[0].context) == 1
    assert "fields from schema" in field_drop_warnings[0].context[0]


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_schema_metadata_trims_deep_fields_first(processor):
    processor.schema_size_constraint = 1000
    schema = nested_schema_metadata()
    processor.ensure_schema_metadata_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", schema
    )
    expected_fields = [
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=struct].level1_struct",
            nativeDataType="struct",
            type=SchemaFieldDataTypeClass(type=RecordTypeClass()),
        ),
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=string].flat_string",
            nativeDataType="string",
            type=SchemaFieldDataTypeClass(type=StringTypeClass()),
        ),
        SchemaFieldClass(
            fieldPath="[version=2.0].[type=struct].[type=int].flat_int",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        ),
    ]
    unittest.TestCase().assertCountEqual(schema.fields, expected_fields)


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_schema_metadata_no_op_when_fits_within_budget(processor):
    schema = proper_schema_metadata()
    orig_repr = json.dumps(schema.to_obj())
    processor.ensure_schema_metadata_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", schema
    )
    assert orig_repr == json.dumps(schema.to_obj()), (
        "Aspect was modified in case where workunit processor should have been no-op"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_schema_metadata_drops_raw_schema_before_trimming_fields(processor):
    # Mixed case: neither the raw schema (~9 MB) nor the fields (~9 MB) is
    # individually over the budget, but together they exceed it. Per the
    # "fields > raw platform schema" priority, the raw schema is dropped first
    # and ALL fields are retained — rather than keeping the raw schema and
    # trimming columns to make room for it.
    raw_schema_size = int(processor.schema_size_constraint * 0.6)
    fields = [
        SchemaFieldClass(
            fieldPath=f"t{i}",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
            description=20000 * "a",
        )
        for i in range(450)
    ]
    schema = SchemaMetadataClass(
        schemaName="abcdef",
        version=1,
        platform="s3",
        hash="ABCDE1234567890",
        platformSchema=OtherSchemaClass(rawSchema="a" * raw_schema_size),
        fields=fields,
    )

    processor.ensure_schema_metadata_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", schema
    )

    assert isinstance(schema.platformSchema, OtherSchemaClass)
    assert schema.platformSchema.rawSchema == "", (
        "Raw schema should be dropped before any field is trimmed"
    )
    assert len(schema.fields) == 450, (
        "All fields should be retained once the raw schema is dropped"
    )
    assert processor.report.num_platform_schema_drops == 1
    assert len(json.dumps(schema.to_obj())) < INGEST_MAX_PAYLOAD_BYTES, (
        "Aspect exceeded acceptable size despite truncation"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_schema_metadata_drops_oversized_raw_schema(processor):
    # When rawSchema alone exceeds the budget, it is dropped so the structured
    # fields can still be retained rather than failing the whole aspect.
    fields = [
        SchemaFieldClass(
            f"f{i}",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        )
        for i in range(5)
    ]
    schema = SchemaMetadataClass(
        schemaName="abcdef",
        version=1,
        platform="s3",
        hash="ABCDE1234567890",
        platformSchema=OtherSchemaClass(
            rawSchema="a" * (processor.schema_size_constraint + 100000)
        ),
        fields=fields,
    )

    processor.ensure_schema_metadata_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", schema
    )

    assert isinstance(schema.platformSchema, OtherSchemaClass)
    assert schema.platformSchema.rawSchema == "", "Oversized raw schema was not dropped"
    assert len(schema.fields) == 5, (
        "Fields should be retained once the oversized raw schema is dropped"
    )
    assert len(json.dumps(schema.to_obj())) < INGEST_MAX_PAYLOAD_BYTES, (
        "Aspect exceeded acceptable size"
    )
    assert processor.report.num_platform_schema_drops == 1


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_schema_metadata_drops_oversized_non_other_platform_schema(processor):
    # The platform-schema blob must be dropped before fields for ANY union
    # variant, not just OtherSchema. Here a KafkaSchema documentSchema alone
    # exceeds the budget; without generic handling the field loop would reject
    # every field and still leave the aspect oversized.
    fields = [
        SchemaFieldClass(
            f"f{i}",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
        )
        for i in range(5)
    ]
    schema = SchemaMetadataClass(
        schemaName="abcdef",
        version=1,
        platform="kafka",
        hash="ABCDE1234567890",
        platformSchema=KafkaSchemaClass(
            documentSchema="a" * (processor.schema_size_constraint + 100000),
            documentSchemaType="AVRO",
        ),
        fields=fields,
    )

    processor.ensure_schema_metadata_size(
        "urn:li:dataset:(kafka, dummy_dataset, DEV)", schema
    )

    assert isinstance(schema.platformSchema, KafkaSchemaClass)
    assert schema.platformSchema.documentSchema == "", (
        "Oversized platform schema was not dropped"
    )
    assert schema.platformSchema.documentSchemaType == "AVRO", (
        "Type marker must be preserved — only the schema blob should be blanked"
    )
    assert len(schema.fields) == 5, (
        "Fields should be retained once the oversized platform schema is dropped"
    )
    assert len(json.dumps(schema.to_obj())) < INGEST_MAX_PAYLOAD_BYTES, (
        "Aspect exceeded acceptable size"
    )
    assert processor.report.num_platform_schema_drops == 1


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_schema_metadata_drops_raw_schema_then_trims_fields(processor):
    # Cascade: a meaningful raw schema (~40% of budget) AND fields that are too
    # large even on their own. The raw schema must be dropped FIRST, then fields
    # trimmed — proving the order (a regression that trimmed fields first and
    # dropped the schema second would leave a different result).
    raw_schema_size = int(processor.schema_size_constraint * 0.4)
    fields = [
        SchemaFieldClass(
            fieldPath=f"t{i}",
            nativeDataType="int",
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
            description=20000 * "a",
        )
        for i in range(1000)
    ]
    schema = SchemaMetadataClass(
        schemaName="abcdef",
        version=1,
        platform="s3",
        hash="ABCDE1234567890",
        platformSchema=OtherSchemaClass(rawSchema="a" * raw_schema_size),
        fields=fields,
    )

    processor.ensure_schema_metadata_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", schema
    )

    assert isinstance(schema.platformSchema, OtherSchemaClass)
    assert schema.platformSchema.rawSchema == "", "Raw schema should be dropped first"
    assert processor.report.num_platform_schema_drops == 1
    assert len(schema.fields) < 1000, "Fields should also be trimmed after the drop"
    assert len(json.dumps(schema.to_obj())) < INGEST_MAX_PAYLOAD_BYTES, (
        "Aspect exceeded acceptable size"
    )


def test_drop_platform_schema_handles_every_union_variant(processor):
    # Pull the live union members of SchemaMetadata.platformSchema from the
    # generated model. When a new variant is added to the schema, this test fails
    # with a clear message — preventing a silent "Unrecognized variant" warning +
    # retained oversized blob in production. The constructor map lives here (not in
    # src/) on purpose: a new variant should force both a dispatcher branch AND a
    # behavioral check that the branch actually clears something.
    constructors: Dict[str, Callable[[], object]] = {
        "OtherSchema": lambda: OtherSchemaClass(rawSchema="x" * 100),
        "PrestoDDL": lambda: PrestoDDLClass(rawSchema="x" * 100),
        "MySqlDDL": lambda: MySqlDDLClass(tableSchema="x" * 100),
        "OracleDDL": lambda: OracleDDLClass(tableSchema="x" * 100),
        "OrcSchema": lambda: OrcSchemaClass(schema="x" * 100),
        "BinaryJsonSchema": lambda: BinaryJsonSchemaClass(schema="x" * 100),
        "KafkaSchema": lambda: KafkaSchemaClass(documentSchema="x" * 100),
        "EspressoSchema": lambda: EspressoSchemaClass(
            documentSchema="x" * 100, tableSchema="x" * 100
        ),
        "KeyValueSchema": lambda: KeyValueSchemaClass(
            keySchema="x" * 100, valueSchema="x" * 100
        ),
        "Schemaless": lambda: SchemalessClass(),
    }

    model_union_members = {
        s.name
        for s in SchemaMetadataClass.RECORD_SCHEMA.fields_dict[  # type: ignore[attr-defined]
            "platformSchema"
        ].type.schemas
    }
    test_covers = set(constructors.keys())

    missing_in_test = model_union_members - test_covers
    extra_in_test = test_covers - model_union_members
    assert not missing_in_test, (
        f"New platformSchema variant(s) in the model are not exercised here: "
        f"{missing_in_test}. Add a constructor above AND a branch in "
        f"_drop_platform_schema."
    )
    assert not extra_in_test, (
        f"Test references variants no longer in the model: {extra_in_test}"
    )

    for name, make in constructors.items():
        schema = SchemaMetadataClass(
            schemaName="t",
            version=1,
            platform="p",
            hash="h",
            platformSchema=make(),  # type: ignore[arg-type]
            fields=[],
        )
        cleared = processor._drop_platform_schema(schema)
        if name == "Schemaless":
            assert not cleared, "Schemaless carries no content to clear"
        else:
            assert cleared, (
                f"_drop_platform_schema returned False for {name}; the dispatcher "
                f"likely has no branch for it"
            )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_too_big_dataset_profile(processor):
    profile = proper_dataset_profile()
    big_field = DatasetFieldProfileClass(
        fieldPath="big",
        sampleValues=20 * [(int(INGEST_MAX_PAYLOAD_BYTES / 20) - 10) * "a"],
    )
    assert profile.fieldProfiles
    profile.fieldProfiles.insert(4, big_field)
    processor.ensure_dataset_profile_size(
        "urn:li:dataset:(s3, dummy_dataset, DEV)", profile
    )

    expected_profile = proper_dataset_profile()
    reduced_field = DatasetFieldProfileClass(
        fieldPath="big",
        sampleValues=[],
    )
    assert expected_profile.fieldProfiles
    expected_profile.fieldProfiles.insert(4, reduced_field)
    assert json.dumps(profile.to_obj()) == json.dumps(expected_profile.to_obj()), (
        "Field 'big' was not properly removed from aspect due to its size"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_schema_metadata_size"
)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_dataset_profile_size"
)
def test_wu_processor_triggered_by_data_profile_aspect(
    ensure_dataset_profile_size_mock, ensure_schema_metadata_size_mock, processor
):
    ret = [  # noqa: F841
        *processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:dataset:(urn:li:dataPlatform:s3, dummy_name, DEV)",
                    aspect=proper_dataset_profile(),
                ).as_workunit()
            ]
        )
    ]
    ensure_dataset_profile_size_mock.assert_called_once()
    ensure_schema_metadata_size_mock.assert_not_called()


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_schema_metadata_size"
)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_dataset_profile_size"
)
def test_wu_processor_triggered_by_data_profile_aspect_mcpc(
    ensure_dataset_profile_size_mock, ensure_schema_metadata_size_mock, processor
):
    profile_aspect = proper_dataset_profile()
    mcpc = MetadataWorkUnit(
        id="test",
        mcp_raw=MetadataChangeProposalClass(
            entityType="dataset",
            changeType=ChangeTypeClass.UPSERT,
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:s3, dummy_name, DEV)",
            aspectName=DatasetProfileClass.ASPECT_NAME,
            aspect=GenericAspectClass(
                value=json.dumps(profile_aspect.to_obj()).encode(),
                contentType=JSON_CONTENT_TYPE,
            ),
        ),
    )
    ret = [*processor.process([mcpc])]  # noqa: F841
    ensure_dataset_profile_size_mock.assert_called_once()
    ensure_schema_metadata_size_mock.assert_not_called()


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_schema_metadata_size"
)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_dataset_profile_size"
)
def test_wu_processor_triggered_by_data_profile_aspect_mce(
    ensure_dataset_profile_size_mock, ensure_schema_metadata_size_mock, processor
):
    snapshot = DatasetSnapshotClass(
        urn="urn:li:dataset:(urn:li:dataPlatform:s3, dummy_name, DEV)",
        aspects=[proper_schema_metadata()],
    )
    mce = MetadataWorkUnit(
        id="test", mce=MetadataChangeEvent(proposedSnapshot=snapshot)
    )
    ret = [*processor.process([mce])]  # noqa: F841
    ensure_schema_metadata_size_mock.assert_called_once()
    ensure_dataset_profile_size_mock.assert_not_called()


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_schema_metadata_size"
)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_dataset_profile_size"
)
def test_wu_processor_triggered_by_schema_metadata_aspect(
    ensure_dataset_profile_size_mock, ensure_schema_metadata_size_mock, processor
):
    ret = [  # noqa: F841
        *processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:dataset:(urn:li:dataPlatform:s3, dummy_name, DEV)",
                    aspect=proper_schema_metadata(),
                ).as_workunit()
            ]
        )
    ]
    ensure_schema_metadata_size_mock.assert_called_once()
    ensure_dataset_profile_size_mock.assert_not_called()


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_schema_metadata_size"
)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_dataset_profile_size"
)
def test_wu_processor_not_triggered_by_unhandled_aspects(
    ensure_dataset_profile_size_mock, ensure_schema_metadata_size_mock, processor
):
    ret = [  # noqa: F841
        *processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:dataset:(urn:li:dataPlatform:s3, dummy_name, DEV)",
                    aspect=StatusClass(removed=False),
                ).as_workunit(),
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:dataset:(urn:li:dataPlatform:s3, dummy_name, DEV)",
                    aspect=SubTypesClass(typeNames=["table"]),
                ).as_workunit(),
            ]
        )
    ]
    ensure_schema_metadata_size_mock.assert_not_called()
    ensure_dataset_profile_size_mock.assert_not_called()


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_proper_query_subjects(processor):
    query_subjects = proper_query_subjects()
    orig_repr = json.dumps(query_subjects.to_obj())
    processor.ensure_query_subjects_size(
        "urn:li:query:(urn:li:dataPlatform:hive, dummy_query, DEV)", query_subjects
    )
    assert orig_repr == json.dumps(query_subjects.to_obj()), (
        "Aspect was modified in case where workunit processor should have been no-op"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_too_big_query_subjects(processor):
    query_subjects = too_big_query_subjects()
    assert len(query_subjects.subjects) == 505  # 5 table + 500 column subjects

    # Verify that the initial size exceeds the default payload constraint
    initial_size = len(json.dumps(query_subjects.to_obj()))
    expected_size = 20 * 1024 * 1024  # 20MB
    assert initial_size == pytest.approx(expected_size, rel=0.05), (
        f"Initial size {initial_size} should be around 20MB (±5%), got {initial_size / (1024 * 1024):.1f}MB"
    )
    assert initial_size > INGEST_MAX_PAYLOAD_BYTES, (
        f"Initial size {initial_size} should exceed payload constraint {INGEST_MAX_PAYLOAD_BYTES}"
    )

    processor.ensure_query_subjects_size(
        "urn:li:query:(urn:li:dataPlatform:hive, dummy_query, DEV)", query_subjects
    )

    # Should be significantly reduced due to size constraints
    # With ~20MB of data needing to be reduced to ~15MB, we expect ~25% reduction (125 subjects)
    # So final count should be around 380, using 400 as upper bound with buffer
    assert len(query_subjects.subjects) < 400, (
        "Query subjects has not been properly truncated"
    )

    # Check that table-level subjects are prioritized (should still be present)
    table_subjects = [
        s
        for s in query_subjects.subjects
        if not s.entity.startswith("urn:li:schemaField:")
    ]
    assert len(table_subjects) > 0, (
        "Table-level subjects should be prioritized and present"
    )

    # The aspect should not exceed acceptable size
    assert len(json.dumps(query_subjects.to_obj())) < INGEST_MAX_PAYLOAD_BYTES, (
        "Aspect exceeded acceptable size"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_query_subjects_size"
)
def test_wu_processor_triggered_by_query_subjects_aspect(
    ensure_query_subjects_size_mock, processor
):
    ret = [  # noqa: F841
        *processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:query:(urn:li:dataPlatform:hive, dummy_query, DEV)",
                    aspect=proper_query_subjects(),
                ).as_workunit()
            ]
        )
    ]
    ensure_query_subjects_size_mock.assert_called_once()


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_proper_upstream_lineage(processor):
    upstream_lineage = proper_upstream_lineage()
    orig_repr = json.dumps(upstream_lineage.to_obj())
    processor.ensure_upstream_lineage_size(
        "urn:li:dataset:(urn:li:dataPlatform:hive, dummy_dataset, DEV)",
        upstream_lineage,
    )
    assert orig_repr == json.dumps(upstream_lineage.to_obj()), (
        "Aspect was modified in case where workunit processor should have been no-op"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_too_big_upstream_lineage(processor):
    upstream_lineage = too_big_upstream_lineage()
    assert len(upstream_lineage.upstreams) == 5  # 5 upstreams
    assert upstream_lineage.fineGrainedLineages is not None
    assert (
        len(upstream_lineage.fineGrainedLineages) == 600
    )  # 200 DATASET + 200 FIELD_SET + 200 NONE

    # Verify that the initial size exceeds the default payload constraint
    initial_size = len(json.dumps(upstream_lineage.to_obj()))
    expected_size = 20 * 1024 * 1024  # 20MB
    assert initial_size == pytest.approx(expected_size, rel=0.05), (
        f"Initial size {initial_size} should be around 20MB (±5%), got {initial_size / (1024 * 1024):.1f}MB"
    )
    assert initial_size > INGEST_MAX_PAYLOAD_BYTES, (
        f"Initial size {initial_size} should exceed payload constraint {INGEST_MAX_PAYLOAD_BYTES}"
    )

    processor.ensure_upstream_lineage_size(
        "urn:li:dataset:(urn:li:dataPlatform:hive, dummy_dataset, DEV)",
        upstream_lineage,
    )

    # Should be significantly reduced due to size constraints
    # With ~20MB of data needing to be reduced to ~15MB, we expect ~25% reduction
    # Total items: 5 upstreams + 600 fine-grained = 605, expect around ~450 after 25% reduction
    total_items = len(upstream_lineage.upstreams) + (
        len(upstream_lineage.fineGrainedLineages)
        if upstream_lineage.fineGrainedLineages
        else 0
    )
    assert total_items < 500, "Upstream lineage has not been properly truncated"

    # Check that upstreams are prioritized (should still be present)
    assert len(upstream_lineage.upstreams) > 0, (
        "Upstreams should be prioritized and present"
    )

    # Check that DATASET fine-grained lineages are prioritized over FIELD_SET and NONE
    if upstream_lineage.fineGrainedLineages:
        dataset_count = sum(
            1
            for fg in upstream_lineage.fineGrainedLineages
            if str(fg.upstreamType) == "DATASET"
        )
        field_set_count = sum(
            1
            for fg in upstream_lineage.fineGrainedLineages
            if str(fg.upstreamType) == "FIELD_SET"
        )
        none_count = sum(
            1
            for fg in upstream_lineage.fineGrainedLineages
            if str(fg.upstreamType) == "NONE"
        )

        # DATASET should be prioritized over FIELD_SET and NONE
        assert dataset_count >= field_set_count, (
            "DATASET fine-grained lineages should be prioritized"
        )
        assert dataset_count >= none_count, (
            "DATASET fine-grained lineages should be prioritized over NONE"
        )

    # The aspect should not exceed acceptable size
    assert len(json.dumps(upstream_lineage.to_obj())) < INGEST_MAX_PAYLOAD_BYTES, (
        "Aspect exceeded acceptable size"
    )


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_upstream_lineage_size"
)
def test_wu_processor_triggered_by_upstream_lineage_aspect(
    ensure_upstream_lineage_size_mock, processor
):
    ret = [  # noqa: F841
        *processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:dataset:(urn:li:dataPlatform:hive, dummy_dataset, DEV)",
                    aspect=proper_upstream_lineage(),
                ).as_workunit()
            ]
        )
    ]
    ensure_upstream_lineage_size_mock.assert_called_once()


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_proper_query_properties(processor):
    query_properties = proper_query_properties()
    original_statement = query_properties.statement.value

    # Verify initial size is reasonable (under 5MB)
    initial_size = len(json.dumps(query_properties.to_obj()))
    assert initial_size < 5 * 1024 * 1024, "Test query properties should be under 5MB"

    processor.ensure_query_properties_size("urn:li:query:test", query_properties)

    # Statement should remain unchanged for properly sized query properties
    assert query_properties.statement.value == original_statement
    assert len(processor.ctx.source_report.warnings) == 0


def test_largest_fitting_prefix_returns_maximal_boundary():
    # Predicate "prefix length <= budget" is monotonic; the helper must return
    # exactly the budget, not budget-1 (stops short) or budget+1 (overshoots).
    def at_most(bound: int) -> Callable[[int], bool]:
        return lambda n: n <= bound

    text = "x" * 100
    for budget in (0, 1, 37, 99, 100):
        assert _largest_fitting_prefix(text, at_most(budget)) == budget


def test_largest_fitting_prefix_caps_at_text_length():
    # If everything fits, the answer is the full length (never longer).
    text = "abc"
    assert _largest_fitting_prefix(text, lambda n: True) == len(text)


def test_largest_fitting_prefix_returns_zero_when_nothing_fits():
    assert _largest_fitting_prefix("abc", lambda n: False) == 0


def test_largest_fitting_prefix_accounts_for_variable_byte_cost():
    # Astral characters cost far more JSON bytes than raw chars (e.g. an emoji
    # encodes to a \uXXXX\uXXXX surrogate pair). A byte-budget predicate must
    # yield fewer retained chars than a naive char-count would suggest.
    text = "\U0001f600" * 50  # each is 12 JSON bytes ("\ud83d\ude00")
    byte_budget = 120  # room for exactly 10 chars
    retained = _largest_fitting_prefix(
        text, lambda n: len(json.dumps(text[:n])) - len(json.dumps("")) <= byte_budget
    )
    assert retained == 10


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_size_of_too_big_query_properties(processor):
    query_properties = too_big_query_properties()
    original_statement_size = len(query_properties.statement.value)

    # Verify initial size exceeds it's about 5.5MB limit and definitely larger than 5MB
    initial_size = len(json.dumps(query_properties.to_obj()))
    expected_initial_size = 5.5 * 1024 * 1024  # ~5.5MB
    assert initial_size == pytest.approx(expected_initial_size, rel=0.1), (
        f"Expected initial size ~{expected_initial_size}, got {initial_size}"
    )
    assert initial_size > 5 * 1024 * 1024, "Test data should exceed 5MB limit"

    processor.ensure_query_properties_size("urn:li:query:test", query_properties)

    # Statement should be truncated
    assert len(query_properties.statement.value) < original_statement_size

    # Should contain truncation message
    assert "... [original value was" in query_properties.statement.value
    assert (
        f"{original_statement_size} bytes and truncated to"
        in query_properties.statement.value
    )
    assert query_properties.statement.value.endswith(" bytes]")

    # Final size should be within constraints, ie <= 5MB + buffer
    final_size = len(json.dumps(query_properties.to_obj()))
    expected_final_size = 5 * 1024 * 1024 + 100  # 5MB + buffer
    assert final_size <= expected_final_size, (
        f"Final size {final_size} should be <= {expected_final_size}"
    )

    # Should have logged a warning
    assert len(processor.ctx.source_report.warnings) == 1


@time_machine.travel("2023-01-02 00:00:00", tick=False)
def test_ensure_query_properties_truncates_heavily_escaped_statement(processor):
    # Regression for the unit-mismatch bug: chars that inflate under JSON encoding
    # (\n -> 2 bytes) used to defeat the guard, which compared raw chars against
    # a byte target; the guard then emitted an oversized aspect and GMS 400'd.
    statement = "\n" * (6 * 1024 * 1024)
    query_properties = QueryPropertiesClass(
        statement=QueryStatementClass(value=statement, language=QueryLanguageClass.SQL),
        source=QuerySourceClass.SYSTEM,
        created=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        lastModified=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
    )
    # The aspect really is oversized before the guard runs.
    assert (
        len(json.dumps(query_properties.to_obj()))
        > QUERY_PROPERTIES_STATEMENT_MAX_PAYLOAD_BYTES
    )

    processor.ensure_query_properties_size(
        "urn:li:query:heavy_escape", query_properties
    )

    final_size = len(json.dumps(query_properties.to_obj()))
    assert final_size < QUERY_PROPERTIES_STATEMENT_MAX_PAYLOAD_BYTES, (
        "Guard must trim heavily-escaped statements so the aspect fits under the limit"
    )
    assert "... [original value was" in query_properties.statement.value
    assert len(processor.ctx.source_report.warnings) == 1
    assert processor.report.num_truncations_by_aspect.get("queryProperties", 0) == 1
    # Tightness: the retained prefix must be maximal. The final aspect is under
    # the limit, but appending one more encoded char (a newline is 2 JSON bytes)
    # must tip it over — otherwise the search stopped short.
    assert (
        final_size + len(json.dumps("\n")) - len(json.dumps(""))
        >= QUERY_PROPERTIES_STATEMENT_MAX_PAYLOAD_BYTES
    )


def test_ensure_query_properties_drops_fields_when_overhead_exceeds_limit(
    processor_ctx,
):
    # When non-statement fields (name/description) alone push the aspect over the
    # limit, trimming the statement can't make it fit, so those fields are shed
    # as a last resort rather than emitting an oversized aspect.
    processor = EnsureAspectSizeProcessor.create(processor_ctx)
    # Force a tiny budget so a modest description overflows it.
    processor.payload_constraint = 2000

    query_properties = QueryPropertiesClass(
        statement=QueryStatementClass(
            value="SELECT 1", language=QueryLanguageClass.SQL
        ),
        source=QuerySourceClass.SYSTEM,
        created=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        lastModified=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        name="my query",
        description="d" * 5000,
    )

    processor.ensure_query_properties_size("urn:li:query:overhead", query_properties)

    assert query_properties.description is None
    assert len(json.dumps(query_properties.to_obj())) < processor.payload_constraint
    assert processor.report.num_truncations_by_aspect.get("queryProperties", 0) == 1


def test_ensure_query_properties_reports_when_untruncatable(processor_ctx):
    # A field other than statement/name/description (here customProperties) can
    # dominate the budget. Dropping name/description then doesn't make the aspect
    # fit, so we must NOT claim a successful truncation — instead surface a
    # distinct warning so the (likely GMS 400) failure is visible, not silent.
    processor = EnsureAspectSizeProcessor.create(processor_ctx)
    processor.payload_constraint = 2000

    query_properties = QueryPropertiesClass(
        statement=QueryStatementClass(
            value="SELECT 1", language=QueryLanguageClass.SQL
        ),
        source=QuerySourceClass.SYSTEM,
        created=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        lastModified=AuditStampClass(time=1000000000000, actor="urn:li:corpuser:test"),
        name="my query",
        description="short",
        customProperties={"blob": "x" * 5000},
    )

    processor.ensure_query_properties_size("urn:li:query:stuck", query_properties)

    # Not recorded as a successful truncation.
    assert processor.report.num_truncations_by_aspect.get("queryProperties", 0) == 0
    assert len(processor.ctx.source_report.warnings) == 1
    warning = next(iter(processor.ctx.source_report.warnings))
    assert warning.title is not None
    assert "could not be truncated" in warning.title.lower()
    # context carries structured key=value pairs (not prose sentences).
    context = next(iter(warning.context))
    assert "entity_urn=urn:li:query:stuck" in context
    assert "serialized_size=" in context
    assert "budget=2000" in context


@time_machine.travel("2023-01-02 00:00:00", tick=False)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_query_properties_size"
)
def test_wu_processor_triggered_by_query_properties_aspect(
    ensure_query_properties_size_mock, processor
):
    list(
        processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:query:test",
                    aspect=proper_query_properties(),
                ).as_workunit()
            ]
        )
    )
    ensure_query_properties_size_mock.assert_called_once()


def proper_view_properties() -> ViewPropertiesClass:
    """Create a view properties with reasonably sized SQL (~1KB)."""
    view_logic = "SELECT col1, col2, col3 FROM source_table WHERE status = 'active';"
    return ViewPropertiesClass(
        materialized=False,
        viewLogic=view_logic,
        viewLanguage="SQL",
    )


def too_big_view_properties() -> ViewPropertiesClass:
    """Create a view properties with very large SQL (~20MB) to exceed the 15MB limit.

    This simulates the real-world case where dbt models contain hardcoded IDs:
    SELECT * FROM (VALUES ('id1'), ('id2'), ...) AS excluded_users(user_id)
    """
    # Create a large SQL statement with hardcoded values (similar to real dbt issue)
    # Each entry is ~22 bytes, so 800000 entries = ~17.6MB
    large_view_logic = (
        "SELECT * FROM (VALUES "
        + ", ".join([f"('user_id_{i:08d}')" for i in range(800000)])
        + ") AS excluded_users(user_id)"
    )

    return ViewPropertiesClass(
        materialized=False,
        viewLogic=large_view_logic,
        viewLanguage="SQL",
    )


def too_big_view_properties_with_formatted() -> ViewPropertiesClass:
    """Create view properties with both viewLogic and formattedViewLogic oversized."""
    # Each entry is ~22 bytes, so 400000 entries = ~8.8MB per field, ~17.6MB total
    large_view_logic = (
        "SELECT * FROM (VALUES "
        + ", ".join([f"('user_id_{i:08d}')" for i in range(400000)])
        + ") AS excluded_users(user_id)"
    )

    large_formatted = "-- Compiled SQL\n" + large_view_logic

    return ViewPropertiesClass(
        materialized=False,
        viewLogic=large_view_logic,
        formattedViewLogic=large_formatted,
        viewLanguage="SQL",
    )


def test_ensure_size_of_proper_view_properties(processor):
    """Test that properly-sized view properties are not modified (no-op case)."""
    view_properties = proper_view_properties()
    orig_repr = json.dumps(view_properties.to_obj())

    processor.ensure_view_properties_size(
        "urn:li:dataset:(urn:li:dataPlatform:dbt, dummy_model, PROD)", view_properties
    )

    assert orig_repr == json.dumps(view_properties.to_obj()), (
        "Aspect was modified in case where workunit processor should have been no-op"
    )
    assert len(processor.ctx.source_report.warnings) == 0


def test_ensure_size_of_too_big_view_properties(processor):
    view_properties = too_big_view_properties()
    original_view_logic_size = len(view_properties.viewLogic)

    # Verify initial size exceeds the payload constraint
    initial_size = len(json.dumps(view_properties.to_obj()))
    assert initial_size > INGEST_MAX_PAYLOAD_BYTES, (
        f"Initial size {initial_size} should exceed payload constraint {INGEST_MAX_PAYLOAD_BYTES}"
    )

    processor.ensure_view_properties_size(
        "urn:li:dataset:(urn:li:dataPlatform:dbt, dummy_model, PROD)", view_properties
    )

    # viewLogic should be truncated
    assert len(view_properties.viewLogic) < original_view_logic_size

    # Should contain truncation message
    assert (
        "truncated from" in view_properties.viewLogic
        or "removed due to size" in view_properties.viewLogic
    )

    # Final size should be within constraints
    final_size = len(json.dumps(view_properties.to_obj()))
    assert final_size < INGEST_MAX_PAYLOAD_BYTES, (
        f"Final size {final_size} should be < {INGEST_MAX_PAYLOAD_BYTES}"
    )

    # Should have logged a warning
    assert len(processor.ctx.source_report.warnings) >= 1


def test_ensure_size_truncates_formatted_first(processor):
    """Test that formattedViewLogic is truncated before viewLogic."""
    view_properties = too_big_view_properties_with_formatted()

    processor.ensure_view_properties_size(
        "urn:li:dataset:(urn:li:dataPlatform:dbt, dummy_model, PROD)", view_properties
    )

    # Final size should be within constraints
    final_size = len(json.dumps(view_properties.to_obj()))
    assert final_size < INGEST_MAX_PAYLOAD_BYTES

    # Should have truncation messages
    assert view_properties.formattedViewLogic is not None
    assert (
        "truncated from" in view_properties.formattedViewLogic
        or "removed due to size" in view_properties.formattedViewLogic
    )


def test_ensure_size_of_view_properties_viewlogic_only(processor):
    """Test truncation when only viewLogic exists (no formattedViewLogic).

    This is an edge case where the view has raw SQL but no compiled/formatted version.
    """
    # Create view properties with only viewLogic (no formattedViewLogic)
    large_view_logic = (
        "SELECT * FROM (VALUES "
        + ", ".join([f"('user_id_{i:08d}')" for i in range(800000)])
        + ") AS excluded_users(user_id)"
    )
    view_properties = ViewPropertiesClass(
        materialized=False,
        viewLogic=large_view_logic,
        viewLanguage="SQL",
    )

    original_view_logic_size = len(view_properties.viewLogic)

    # Verify initial size exceeds the payload constraint
    initial_size = len(json.dumps(view_properties.to_obj()))
    assert initial_size > INGEST_MAX_PAYLOAD_BYTES

    processor.ensure_view_properties_size(
        "urn:li:dataset:(urn:li:dataPlatform:dbt, dummy_model, PROD)", view_properties
    )

    # viewLogic should be truncated
    assert len(view_properties.viewLogic) < original_view_logic_size
    assert (
        "truncated from" in view_properties.viewLogic
        or "removed due to size" in view_properties.viewLogic
    )

    # Final size should be within constraints
    final_size = len(json.dumps(view_properties.to_obj()))
    assert final_size < INGEST_MAX_PAYLOAD_BYTES


def test_ensure_view_properties_truncates_heavily_escaped_logic(processor):
    # Same regression class as the queryProperties escape test: raw-vs-byte
    # size math used to leave viewLogic aspects oversized.
    view_properties = ViewPropertiesClass(
        materialized=False,
        viewLogic="\n" * (INGEST_MAX_PAYLOAD_BYTES),
        viewLanguage="SQL",
    )
    assert len(json.dumps(view_properties.to_obj())) > INGEST_MAX_PAYLOAD_BYTES

    processor.ensure_view_properties_size(
        "urn:li:dataset:(urn:li:dataPlatform:dbt, escaped_model, PROD)",
        view_properties,
    )

    final_size = len(json.dumps(view_properties.to_obj()))
    assert final_size < INGEST_MAX_PAYLOAD_BYTES, (
        "Guard must trim heavily-escaped viewLogic so the aspect fits under the limit"
    )
    assert view_properties.viewLogic is not None
    assert (
        "truncated from" in view_properties.viewLogic
        or "removed due to size" in view_properties.viewLogic
    )
    assert processor.report.num_truncations_by_aspect.get("viewProperties", 0) == 1


@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_schema_metadata_size"
)
@patch(
    "datahub.ingestion.workunit_processors.ensure_aspect_size.EnsureAspectSizeProcessor.ensure_view_properties_size"
)
def test_mce_workunit_checks_all_aspects_not_just_first_elif_regression(
    ensure_view_properties_size_mock, ensure_schema_metadata_size_mock, processor
):
    """Regression test: MCE workunits with multiple aspects must have ALL aspects checked.

    Previously, ensure_aspect_size used 'elif' which only checked the first matching
    aspect type. This caused viewProperties to never be checked for dbt workunits
    since schemaMetadata was always checked first. The fix changed 'elif' to 'if'.
    """
    # Create an MCE workunit with both schemaMetadata and viewProperties
    # (simulating dbt source behavior)
    snapshot = DatasetSnapshotClass(
        urn="urn:li:dataset:(urn:li:dataPlatform:dbt, dummy_model, PROD)",
        aspects=[proper_schema_metadata(), proper_view_properties()],
    )
    mce = MetadataWorkUnit(
        id="test", mce=MetadataChangeEvent(proposedSnapshot=snapshot)
    )

    list(processor.process([mce]))

    # CRITICAL: Both handlers should be called, not just the first one
    ensure_schema_metadata_size_mock.assert_called_once()
    ensure_view_properties_size_mock.assert_called_once()


def test_ensure_size_removes_formatted_view_logic_entirely_when_too_small(
    processor_ctx,
):
    """Test that formattedViewLogic is removed entirely when it's too small to truncate.

    This tests the edge case where formattedViewLogic exists but is smaller than
    the required reduction, so it must be removed entirely (not truncated).
    """
    # Use a smaller payload constraint to trigger the edge case more easily
    small_constraint = 1000  # 1KB constraint
    processor = EnsureAspectSizeProcessor.create(processor_ctx)
    processor.payload_constraint = small_constraint
    processor.schema_size_constraint = int(small_constraint * 0.985)

    # Create view properties where formattedViewLogic is small but total exceeds constraint
    # viewLogic is much larger than formattedViewLogic
    view_properties = ViewPropertiesClass(
        materialized=False,
        viewLogic="SELECT " + "a, " * 500 + "z FROM large_table",  # ~2KB
        formattedViewLogic="SELECT * FROM t",  # Very small (~16 bytes)
        viewLanguage="SQL",
    )

    assert view_properties.formattedViewLogic is not None
    original_formatted_size = len(view_properties.formattedViewLogic)
    assert original_formatted_size < 50  # Verify it's small

    processor.ensure_view_properties_size(
        "urn:li:dataset:(urn:li:dataPlatform:dbt, test_model, PROD)", view_properties
    )

    # formattedViewLogic should be removed entirely (not truncated) since it's too small
    assert view_properties.formattedViewLogic is not None
    assert "removed due to size" in view_properties.formattedViewLogic
    assert (
        f"original was {original_formatted_size} chars"
        in view_properties.formattedViewLogic
    )


class TestEnsureAspectSizeProcessorReport:
    @pytest.fixture
    def ctx(self):
        return WorkunitProcessorContext(
            source_report=SourceReport(),
            pipeline_context=MagicMock(),
            source_config=None,
            platform=None,
        )

    def test_report_is_correct_type(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        assert isinstance(proc.report, EnsureAspectSizeProcessorReport)

    def test_no_truncation_leaves_report_empty(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        proc.ensure_schema_metadata_size("urn:x", proper_schema_metadata())
        assert proc.report.num_truncations_by_aspect == {}

    def test_schema_metadata_truncation_recorded(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        proc.ensure_schema_metadata_size("urn:x", too_big_schema_metadata())
        assert proc.report.num_truncations_by_aspect.get("schemaMetadata", 0) == 1

    def test_dataset_profile_truncation_recorded(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        profile = proper_dataset_profile()
        big_field = DatasetFieldProfileClass(
            fieldPath="big",
            sampleValues=20 * [(int(INGEST_MAX_PAYLOAD_BYTES / 20) - 10) * "a"],
        )
        assert profile.fieldProfiles
        profile.fieldProfiles.insert(0, big_field)
        proc.ensure_dataset_profile_size("urn:x", profile)
        assert proc.report.num_truncations_by_aspect.get("datasetProfile", 0) == 1

    def test_query_subjects_truncation_recorded(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        proc.ensure_query_subjects_size("urn:x", too_big_query_subjects())
        assert proc.report.num_truncations_by_aspect.get("querySubjects", 0) == 1

    def test_upstream_lineage_truncation_recorded(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        proc.ensure_upstream_lineage_size("urn:x", too_big_upstream_lineage())
        assert proc.report.num_truncations_by_aspect.get("upstreamLineage", 0) == 1

    def test_query_properties_truncation_recorded(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        proc.ensure_query_properties_size("urn:x", too_big_query_properties())
        assert proc.report.num_truncations_by_aspect.get("queryProperties", 0) == 1

    def test_view_properties_truncation_recorded(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        proc.ensure_view_properties_size("urn:x", too_big_view_properties())
        assert proc.report.num_truncations_by_aspect.get("viewProperties", 0) == 1

    def test_multiple_workunits_accumulate_count(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        for _ in range(3):
            proc.ensure_schema_metadata_size("urn:x", too_big_schema_metadata())
        assert proc.report.num_truncations_by_aspect.get("schemaMetadata", 0) == 3

    def test_multiple_aspect_types_tracked_independently(self, ctx):
        proc = EnsureAspectSizeProcessor.create(ctx)
        proc.ensure_schema_metadata_size("urn:x", too_big_schema_metadata())
        proc.ensure_query_subjects_size("urn:y", too_big_query_subjects())
        assert proc.report.num_truncations_by_aspect.get("schemaMetadata", 0) == 1
        assert proc.report.num_truncations_by_aspect.get("querySubjects", 0) == 1
        assert proc.report.num_truncations_by_aspect.get("upstreamLineage", 0) == 0


def upstream_lineage_patch_workunit(
    num_columns: int, num_upstreams: int = 1
) -> MetadataWorkUnit:
    downstream = "urn:li:dataset:(urn:li:dataPlatform:hive,db.downstream,PROD)"
    upstreams = [
        f"urn:li:dataset:(urn:li:dataPlatform:hive,db.upstream_{j},PROD)"
        for j in range(num_upstreams)
    ]
    # Reverse path order, so the kept subset shows the trimmer sorts by path.
    lineage = UpstreamLineageClass(
        upstreams=[
            UpstreamClass(dataset=upstream, type=DatasetLineageTypeClass.TRANSFORMED)
            for upstream in reversed(upstreams)
        ],
        fineGrainedLineages=[
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                upstreams=[make_schema_field_urn(upstreams[0], f"col_{i}")],
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                downstreams=[make_schema_field_urn(downstream, f"col_{i}")],
            )
            for i in reversed(range(num_columns))
        ],
    )
    patch = convert_upstream_lineage_to_patch_mcp(
        downstream,
        lineage,
        SystemMetadataClass(lastObserved=1700000000000, runId="test-run"),
    )
    assert patch.mcp is not None
    return MetadataWorkUnit.from_metadata(patch.mcp)


def patch_operations(wu: MetadataWorkUnit) -> list:
    assert isinstance(wu.metadata, MetadataChangeProposalClass)
    assert wu.metadata.aspect is not None
    return json.loads(wu.metadata.aspect.value)


def by_path(operations: list) -> list:
    return sorted(operations, key=lambda op: op["path"])


def test_oversized_upstream_lineage_patch_is_truncated(processor):
    processor.payload_constraint = 1_000_000
    processor.schema_size_constraint = int(processor.payload_constraint * 0.985)
    wu = upstream_lineage_patch_workunit(num_columns=5000)
    operations = patch_operations(wu)
    assert len(json.dumps(operations)) > processor.payload_constraint

    (result,) = processor.process([wu])

    kept = patch_operations(result)
    assert 1 < len(kept) < len(operations)
    assert kept[0] == operations[0]
    assert kept[1:] == by_path(operations[1:])[: len(kept) - 1]
    assert (
        len(json.dumps(pre_json_transform(result.metadata.to_obj())))
        <= processor.payload_constraint
    )
    assert processor.report.num_truncations_by_aspect == {"upstreamLineage": 1}
    assert processor.ctx.source_report.warnings


def test_upstream_lineage_patch_keeps_upstreams_first_in_path_order(processor):
    wu = upstream_lineage_patch_workunit(num_columns=10, num_upstreams=5)
    operations = patch_operations(wu)
    upstream_ops = by_path(operations[:5])
    processor.schema_size_constraint = (
        sum(len(json.dumps(json.dumps(op))) for op in upstream_ops[:3]) + 1
    )

    (result,) = processor.process([wu])

    assert patch_operations(result) == upstream_ops[:3]
    warnings = " ".join(str(w) for w in processor.ctx.source_report.warnings)
    assert "Skipped 2 upstream datasets" in warnings
    assert "Skipped 10 field-set-level fine-grained lineages" in warnings


def test_upstream_lineage_patch_truncated_when_only_escaped_size_exceeds(processor):
    wu = upstream_lineage_patch_workunit(num_columns=100)
    assert isinstance(wu.metadata, MetadataChangeProposalClass)
    assert isinstance(wu.metadata.aspect, GenericAspectClass)
    raw_value = wu.metadata.aspect.value
    processor.schema_size_constraint = len(raw_value) + 1
    assert len(json.dumps(raw_value.decode())) >= processor.schema_size_constraint

    (result,) = processor.process([wu])

    assert len(patch_operations(result)) < len(json.loads(raw_value))
    assert processor.report.num_truncations_by_aspect == {"upstreamLineage": 1}


def test_upstream_lineage_patch_keeps_dataset_level_before_field_set_level(processor):
    downstream = "urn:li:dataset:(urn:li:dataPlatform:hive,db.downstream,PROD)"
    upstream = "urn:li:dataset:(urn:li:dataPlatform:hive,db.upstream,PROD)"
    # The field-set edge sorts first by path, so only the type priority keeps the
    # dataset-level edge.
    lineage = UpstreamLineageClass(
        upstreams=[
            UpstreamClass(dataset=upstream, type=DatasetLineageTypeClass.TRANSFORMED)
        ],
        fineGrainedLineages=[
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                upstreams=[make_schema_field_urn(upstream, "col_a")],
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                downstreams=[make_schema_field_urn(downstream, "col_a")],
            ),
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.DATASET,
                upstreams=[upstream],
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                downstreams=[make_schema_field_urn(downstream, "col_b")],
            ),
        ],
    )
    patch = convert_upstream_lineage_to_patch_mcp(
        downstream,
        lineage,
        SystemMetadataClass(lastObserved=1700000000000, runId="test-run"),
    )
    assert patch.mcp is not None
    wu = MetadataWorkUnit.from_metadata(patch.mcp)
    upstream_op, field_set_op, dataset_op = sorted(
        patch_operations(wu), key=lambda op: op["path"].startswith("/fine")
    )
    assert field_set_op["path"] < dataset_op["path"]
    processor.schema_size_constraint = (
        sum(len(json.dumps(json.dumps(op))) for op in (upstream_op, dataset_op)) + 1
    )

    (result,) = processor.process([wu])

    assert patch_operations(result) == [upstream_op, dataset_op]
    warnings = " ".join(str(w) for w in processor.ctx.source_report.warnings)
    assert "Skipped 1 field-set-level fine-grained lineages" in warnings


def with_first_operation(
    wu: MetadataWorkUnit, op: str, path: Optional[str] = None
) -> MetadataWorkUnit:
    assert isinstance(wu.metadata, MetadataChangeProposalClass)
    assert wu.metadata.aspect is not None
    operations = patch_operations(wu)
    operations[0]["op"] = op
    if path is not None:
        operations[0]["path"] = path
    wu.metadata.aspect.value = json.dumps(operations).encode()
    return wu


def test_upstream_lineage_patch_left_unchanged_when_fits_or_not_trimmable(processor):
    fitting = upstream_lineage_patch_workunit(num_columns=3)
    with_remove = with_first_operation(
        upstream_lineage_patch_workunit(num_columns=100), "remove"
    )
    with_replace = with_first_operation(
        upstream_lineage_patch_workunit(num_columns=100), "add", "/fineGrainedLineages"
    )
    with_non_dict = upstream_lineage_patch_workunit(num_columns=100)
    assert isinstance(with_non_dict.metadata, MetadataChangeProposalClass)
    assert with_non_dict.metadata.aspect is not None
    with_non_dict.metadata.aspect.value = json.dumps(
        ["not-an-operation", *patch_operations(with_non_dict)]
    ).encode()
    processor.schema_size_constraint = (
        len(json.dumps(patch_operations(with_remove))) // 2
    )
    workunits = [fitting, with_remove, with_replace, with_non_dict]
    original = [patch_operations(wu) for wu in workunits]

    results = list(processor.process(workunits))

    assert [patch_operations(wu) for wu in results] == original
    assert not processor.report.num_truncations_by_aspect


def test_upstream_lineage_sizes_are_reported(processor):
    small_urn = "urn:li:dataset:(urn:li:dataPlatform:hive,small,DEV)"
    big_urn = "urn:li:dataset:(urn:li:dataPlatform:hive,big,DEV)"
    processor.ensure_upstream_lineage_size(small_urn, proper_upstream_lineage())
    processor.ensure_upstream_lineage_size(big_urn, too_big_upstream_lineage())

    report = processor.report
    assert report.max_upstream_lineage_urn == big_urn
    assert report.max_upstream_lineage_bytes > 4 * 1024 * 1024
    assert report.num_upstream_lineage_over_1mb == 1
    assert report.num_upstream_lineage_over_4mb == 1
    assert set(report.largest_upstream_lineage_aspects) == {small_urn, big_urn}
    assert (
        report.largest_upstream_lineage_aspects[big_urn]
        > report.largest_upstream_lineage_aspects[small_urn]
    )


def test_largest_upstream_lineage_aspects_keeps_the_ten_largest(processor):
    for size in range(1, 12):
        processor._record_upstream_lineage_size(f"urn:{size}", size * 100)
    # Smaller than everything in the full sample, so it must not evict anything.
    processor._record_upstream_lineage_size("urn:tiny", 1)

    assert processor.report.largest_upstream_lineage_aspects == {
        f"urn:{size}": size * 100 for size in range(2, 12)
    }


def test_upstream_lineage_size_thresholds_are_counted_separately(processor):
    processor._record_upstream_lineage_size("urn:2mb", 2 * 1024 * 1024)

    assert processor.report.num_upstream_lineage_over_1mb == 1
    assert processor.report.num_upstream_lineage_over_4mb == 0


def test_rerecording_an_upstream_lineage_keeps_its_largest_size(processor):
    for size in range(1, 11):
        processor._record_upstream_lineage_size(f"urn:{size}", size * 100)

    processor._record_upstream_lineage_size("urn:5", 1)
    processor._record_upstream_lineage_size("urn:6", 2000)

    assert processor.report.largest_upstream_lineage_aspects == {
        **{f"urn:{size}": size * 100 for size in range(1, 11)},
        "urn:6": 2000,
    }


def test_rerecording_before_the_sample_is_full_keeps_the_largest_size(processor):
    processor._record_upstream_lineage_size("urn:a", 500)
    processor._record_upstream_lineage_size("urn:a", 1)

    assert processor.report.largest_upstream_lineage_aspects == {"urn:a": 500}


def test_upstream_lineage_patch_size_is_reported(processor):
    wu = upstream_lineage_patch_workunit(num_columns=10)
    assert isinstance(wu.metadata, MetadataChangeProposalClass)
    assert isinstance(wu.metadata.aspect, GenericAspectClass)
    patch_size = len(json.dumps(wu.metadata.aspect.value.decode()))

    list(processor.process([wu]))

    report = processor.report
    assert report.max_upstream_lineage_urn == wu.get_urn()
    assert report.max_upstream_lineage_bytes == patch_size
    assert report.largest_upstream_lineage_aspects == {wu.get_urn(): patch_size}
