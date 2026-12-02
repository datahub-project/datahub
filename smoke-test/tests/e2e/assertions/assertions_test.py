import json
import logging
import urllib
import uuid

import pytest

from datahub.emitter.aspect import JSON_PATCH_CONTENT_TYPE
from datahub.emitter.mce_builder import make_dataset_urn, make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.serialization_helper import pre_json_transform
from datahub.ingestion.api.common import PipelineContext, RecordEnvelope
from datahub.ingestion.api.sink import NoopWriteCallback
from datahub.ingestion.sink.file import FileSink
from datahub.metadata.com.linkedin.pegasus2avro.assertion import AssertionStdAggregation
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionNoteClass,
    AssertionResultClass,
    AssertionResultTypeClass,
    AssertionRunEventClass,
    AssertionRunStatusClass,
    AssertionStdOperatorClass,
    AssertionTypeClass,
    AuditStampClass,
    ChangeTypeClass,
    DatasetAssertionInfoClass,
    DatasetAssertionScopeClass,
    GenericAspectClass,
    MetadataChangeProposalClass,
    PartitionSpecClass,
    PartitionTypeClass,
)
from datahub.utilities.urns.urn import guess_entity_type
from tests.e2e.utils import (
    delete_urn,
    delete_urns_from_file,
    ingest_file_via_rest,
    with_test_retry,
)
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.OBSERVE)

restli_default_headers = {
    "X-RestLi-Protocol-Version": "2.0.0",
}


def create_test_data(test_file):
    assertion_urn = "urn:li:assertion:2d3b06a6e77e1f24adc9860a05ea089b"
    dataset_urn = make_dataset_urn(platform="postgres", name="foo")
    assertion_info = AssertionInfoClass(
        type=AssertionTypeClass.DATASET,
        customProperties={"suite_name": "demo_suite"},
        datasetAssertion=DatasetAssertionInfoClass(
            fields=[make_schema_field_urn(dataset_urn, "col1")],
            dataset=dataset_urn,
            scope=DatasetAssertionScopeClass.DATASET_COLUMN,
            operator=AssertionStdOperatorClass.LESS_THAN,
            nativeType="column_value_is_less_than",
            aggregation=AssertionStdAggregation.IDENTITY,
            nativeParameters={"max_value": "99"},
        ),
    )
    # The assertion definition
    mcp1 = MetadataChangeProposalWrapper(
        entityType="assertion",
        changeType="UPSERT",
        entityUrn=assertion_urn,
        aspectName="assertionInfo",
        aspect=assertion_info,
    )
    timestamps = [
        1643794280350,
        1643794280352,
        1643794280354,
        1643880726872,
        1643880726874,
        1643880726875,
    ]
    # The assertion run event attached to the dataset
    mcp2 = MetadataChangeProposalWrapper(
        entityType="assertion",
        entityUrn=assertion_urn,
        changeType="UPSERT",
        aspectName="assertionRunEvent",
        aspect=AssertionRunEventClass(
            timestampMillis=timestamps[0],
            partitionSpec=PartitionSpecClass(
                partition="[{'country': 'IN'}]",
                type=PartitionTypeClass.PARTITION,
            ),
            messageId=str(timestamps[0]),
            assertionUrn=assertion_urn,
            asserteeUrn=dataset_urn,
            result=AssertionResultClass(
                type=AssertionResultTypeClass.SUCCESS,
                actualAggValue=90,
                externalUrl="http://example.com/uuid1",
            ),
            runId="uuid1",
            status=AssertionRunStatusClass.COMPLETE,
        ),
    )

    mcp3 = MetadataChangeProposalWrapper(
        entityType="assertion",
        entityUrn=assertion_urn,
        changeType="UPSERT",
        aspectName="assertionRunEvent",
        aspect=AssertionRunEventClass(
            timestampMillis=timestamps[1],
            partitionSpec=PartitionSpecClass(
                partition="[{'country': 'US'}]",
                type=PartitionTypeClass.PARTITION,
            ),
            messageId=str(timestamps[1]),
            assertionUrn=assertion_urn,
            asserteeUrn=dataset_urn,
            result=AssertionResultClass(
                type=AssertionResultTypeClass.FAILURE,
                actualAggValue=101,
                externalUrl="http://example.com/uuid1",
            ),
            runId="uuid1",
            status=AssertionRunStatusClass.COMPLETE,
        ),
    )
    # Result of evaluating this assertion on the whole dataset
    mcp4 = MetadataChangeProposalWrapper(
        entityType="assertion",
        entityUrn=assertion_urn,
        changeType="UPSERT",
        aspectName="assertionRunEvent",
        aspect=AssertionRunEventClass(
            timestampMillis=timestamps[2],
            partitionSpec=PartitionSpecClass(
                partition="FULL_TABLE_SNAPSHOT",
                type=PartitionTypeClass.FULL_TABLE,
            ),
            messageId=str(timestamps[2]),
            assertionUrn=assertion_urn,
            asserteeUrn=dataset_urn,
            result=AssertionResultClass(
                type=AssertionResultTypeClass.SUCCESS,
                actualAggValue=93,
                externalUrl="http://example.com/uuid1",
            ),
            runId="uuid1",
            status=AssertionRunStatusClass.COMPLETE,
        ),
    )

    mcp5 = MetadataChangeProposalWrapper(
        entityType="assertion",
        entityUrn=assertion_urn,
        changeType="UPSERT",
        aspectName="assertionRunEvent",
        aspect=AssertionRunEventClass(
            timestampMillis=timestamps[3],
            partitionSpec=PartitionSpecClass(
                partition="[{'country': 'IN'}]",
                type=PartitionTypeClass.PARTITION,
            ),
            messageId=str(timestamps[3]),
            assertionUrn=assertion_urn,
            asserteeUrn=dataset_urn,
            result=AssertionResultClass(
                type=AssertionResultTypeClass.SUCCESS,
                actualAggValue=90,
                externalUrl="http://example.com/uuid1",
            ),
            runId="uuid1",
            status=AssertionRunStatusClass.COMPLETE,
        ),
    )
    mcp6 = MetadataChangeProposalWrapper(
        entityType="assertion",
        entityUrn=assertion_urn,
        changeType="UPSERT",
        aspectName="assertionRunEvent",
        aspect=AssertionRunEventClass(
            timestampMillis=timestamps[4],
            partitionSpec=PartitionSpecClass(
                partition="[{'country': 'US'}]",
                type=PartitionTypeClass.PARTITION,
            ),
            messageId=str(timestamps[4]),
            assertionUrn=assertion_urn,
            asserteeUrn=dataset_urn,
            result=AssertionResultClass(
                type=AssertionResultTypeClass.FAILURE,
                actualAggValue=101,
                externalUrl="http://example.com/uuid1",
            ),
            runId="uuid1",
            status=AssertionRunStatusClass.COMPLETE,
        ),
    )

    # Result of evaluating this assertion on the whole dataset
    mcp7 = MetadataChangeProposalWrapper(
        entityType="assertion",
        entityUrn=assertion_urn,
        changeType="UPSERT",
        aspectName="assertionRunEvent",
        aspect=AssertionRunEventClass(
            timestampMillis=timestamps[5],
            partitionSpec=PartitionSpecClass(
                partition="FULL_TABLE_SNAPSHOT",
                type=PartitionTypeClass.FULL_TABLE,
            ),
            messageId=str(timestamps[5]),
            assertionUrn=assertion_urn,
            asserteeUrn=dataset_urn,
            result=AssertionResultClass(
                type=AssertionResultTypeClass.SUCCESS,
                actualAggValue=93,
                externalUrl="http://example.com/uuid1",
            ),
            runId="uuid1",
            status=AssertionRunStatusClass.COMPLETE,
        ),
    )

    fileSink: FileSink = FileSink.create(
        {"filename": test_file}, ctx=PipelineContext(run_id="test-file")
    )
    for mcp in [mcp1, mcp2, mcp3, mcp4, mcp5, mcp6, mcp7]:
        fileSink.write_record_async(
            RecordEnvelope(record=mcp, metadata={}), write_callback=NoopWriteCallback()
        )
    fileSink.close()


@pytest.fixture(scope="module")
def generate_test_data(graph_client, tmp_path_factory):
    """Generates metadata events data and stores into a test file"""
    logger.info("generating assertions test data")
    dir_name = tmp_path_factory.mktemp("test_dq_events")
    file_name = dir_name / "test_dq_events.json"
    create_test_data(test_file=str(file_name))
    yield str(file_name)
    logger.info("removing assertions test data")
    delete_urns_from_file(graph_client, str(file_name))


@pytest.fixture(scope="module")
def test_run_ingestion(auth_session, generate_test_data):
    ingest_file_via_rest(auth_session, generate_test_data)


@with_test_retry()
def _gms_get_latest_assertions_results_by_partition(auth_session):
    urn = make_dataset_urn("postgres", "foo")

    # Query
    # Given the dataset
    # show me latest assertion run events grouped-by date, partition, assertionId
    query = json.dumps(
        {
            "entityName": "assertion",
            "aspectName": "assertionRunEvent",
            "filter": {
                "or": [
                    {
                        "and": [
                            {
                                "field": "asserteeUrn",
                                "values": [urn],
                                "condition": "EQUAL",
                            }
                        ]
                    }
                ]
            },
            "metrics": [{"fieldPath": "status", "aggregationType": "LATEST"}],
            "buckets": [
                {"key": "asserteeUrn", "type": "STRING_GROUPING_BUCKET"},
                {"key": "partitionSpec.partition", "type": "STRING_GROUPING_BUCKET"},
                {
                    "key": "timestampMillis",
                    "type": "DATE_GROUPING_BUCKET",
                    "timeWindowSize": {"multiple": 1, "unit": "DAY"},
                },
                {"key": "assertionUrn", "type": "STRING_GROUPING_BUCKET"},
            ],
        }
    )
    response = auth_session.post(
        f"{auth_session.gms_url()}/analytics?action=getTimeseriesStats",
        data=query,
        headers=restli_default_headers,
    )

    response.raise_for_status()
    data = response.json()

    assert data["value"]
    assert data["value"]["table"]
    assert sorted(data["value"]["table"]["columnNames"]) == [
        "asserteeUrn",
        "assertionUrn",
        "latest_status",
        "partitionSpec.partition",
        "timestampMillis",
    ]
    rows = data["value"]["table"]["rows"]
    assertee_urn_index = data["value"]["table"]["columnNames"].index("asserteeUrn")
    assert len(rows) == 6
    assert all(row[assertee_urn_index] == urn for row in rows)


@pytest.mark.p0
def test_gms_get_latest_assertions_results_by_partition(
    auth_session, test_run_ingestion
):
    _gms_get_latest_assertions_results_by_partition(auth_session)


def test_gms_get_assertions_on_dataset(auth_session, test_run_ingestion):
    """lists all assertion urns including those which may not have executed"""
    urn = make_dataset_urn("postgres", "foo")
    response = auth_session.get(
        f"{auth_session.gms_url()}/relationships?direction=INCOMING&urn={urllib.parse.quote(urn)}&types=Asserts"
    )

    response.raise_for_status()
    data = response.json()
    assert len(data["relationships"]) == 1


def test_gms_get_assertions_on_dataset_field(auth_session, test_run_ingestion):
    """lists all assertion urns including those which may not have executed"""
    dataset_urn = make_dataset_urn("postgres", "foo")
    field_urn = make_schema_field_urn(dataset_urn, "col1")
    response = auth_session.get(
        f"{auth_session.gms_url()}/relationships?direction=INCOMING&urn={urllib.parse.quote(field_urn)}&types=Asserts"
    )

    response.raise_for_status()
    data = response.json()
    assert len(data["relationships"]) == 1


@pytest.mark.p0
def test_gms_get_assertion_info(auth_session, test_run_ingestion):
    assertion_urn = "urn:li:assertion:2d3b06a6e77e1f24adc9860a05ea089b"
    response = auth_session.get(
        f"{auth_session.gms_url()}/aspects/{urllib.parse.quote(assertion_urn)}\
            ?aspect=assertionInfo&version=0",
        headers=restli_default_headers,
    )

    response.raise_for_status()
    data = response.json()

    assert data["aspect"]
    assert data["aspect"]["com.linkedin.assertion.AssertionInfo"]
    assert data["aspect"]["com.linkedin.assertion.AssertionInfo"]["type"] == "DATASET"
    assert data["aspect"]["com.linkedin.assertion.AssertionInfo"]["datasetAssertion"][
        "scope"
    ]


@with_test_retry()
def _search_assertions_by_custom_property(graph_client):
    urns = list(
        graph_client.get_urns_by_filter(
            entity_types=["assertion"],
            extraFilters=[
                {
                    "field": "customProperties",
                    "values": ["suite_name=demo_suite"],
                    "condition": "EQUAL",
                }
            ],
        )
    )
    assert urns == ["urn:li:assertion:2d3b06a6e77e1f24adc9860a05ea089b"]


def test_search_assertion_by_custom_property_after_run_events(
    graph_client, test_run_ingestion
):
    """Run events (written after assertionInfo) must not replace its custom properties in search."""
    wait_for_writes_to_sync()
    _search_assertions_by_custom_property(graph_client)


def test_assertion_info_patch_preserves_note(graph_client):
    assertion_urn = f"urn:li:assertion:{uuid.uuid4()}"
    dataset_urn = make_dataset_urn(
        platform="postgres", name=f"assertion_patch_{uuid.uuid4()}"
    )
    try:
        note = AssertionNoteClass(
            content="keep me",
            lastModified=AuditStampClass(time=1, actor="urn:li:corpuser:test-user"),
        )
        initial_info = AssertionInfoClass(
            type=AssertionTypeClass.DATASET,
            note=note,
            customProperties={"expectation_suite_name": "initial"},
            datasetAssertion=DatasetAssertionInfoClass(
                dataset=dataset_urn,
                scope=DatasetAssertionScopeClass.DATASET_ROWS,
                operator=AssertionStdOperatorClass.BETWEEN,
            ),
        )
        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityType="assertion",
                changeType="UPSERT",
                entityUrn=assertion_urn,
                aspectName="assertionInfo",
                aspect=initial_info,
            )
        )
        wait_for_writes_to_sync(mcp_only=True)

        patch_ops = [
            {
                "op": "add",
                "path": "/type",
                "value": AssertionTypeClass.DATASET,
            },
            {
                "op": "add",
                "path": "/datasetAssertion",
                "value": DatasetAssertionInfoClass(
                    dataset=dataset_urn,
                    scope=DatasetAssertionScopeClass.DATASET_SCHEMA,
                    operator=AssertionStdOperatorClass.EQUAL_TO,
                ).to_obj(),
            },
            {
                "op": "add",
                "path": "/customProperties/expectation_suite_name",
                "value": "updated",
            },
        ]
        patch_payload = {
            "patch": pre_json_transform(patch_ops),
            "forceGenericPatch": True,
        }
        patch_mcp = MetadataChangeProposalClass(
            entityUrn=assertion_urn,
            entityType=guess_entity_type(assertion_urn),
            changeType=ChangeTypeClass.PATCH,
            aspectName="assertionInfo",
            aspect=GenericAspectClass(
                value=json.dumps(pre_json_transform(patch_payload)).encode(),
                contentType=JSON_PATCH_CONTENT_TYPE,
            ),
        )

        graph_client.emit_mcp(patch_mcp)
        wait_for_writes_to_sync(mcp_only=True)

        patched_info = graph_client.get_aspect(assertion_urn, AssertionInfoClass)
        assert patched_info is not None
        assert patched_info.note is not None
        assert patched_info.note.content == "keep me"
        assert patched_info.customProperties["expectation_suite_name"] == "updated"
        assert (
            patched_info.datasetAssertion.scope
            == DatasetAssertionScopeClass.DATASET_SCHEMA
        )
        assert (
            patched_info.datasetAssertion.operator == AssertionStdOperatorClass.EQUAL_TO
        )
    finally:
        delete_urn(graph_client, assertion_urn)
        delete_urn(graph_client, dataset_urn)
        wait_for_writes_to_sync()
