import logging
import os
import time
import uuid

import pytest
from opensearchpy import OpenSearch

from tests.e2e.utils import (
    delete_urn,
    delete_urns,
    unique_dataset_urn,
    wait_for_writes_to_sync,
)
from utilities import env_vars
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.PLATFORM)
es = OpenSearch([env_vars.get_elasticsearch_url()])
_SYSTEM_METADATA_INDEX = "_".join(
    filter(None, [env_vars.get_index_prefix(), "system_metadata_service_v1"])
)


generated_urns = {
    "apiTraceHappyPath": "urn:li:dataset:(urn:li:dataPlatform:test,apiTraceHappyPath,PROD)",
    "apiTraceMCPFail": "urn:li:dataset:(urn:li:dataPlatform:test,apiTraceMCPFail,PROD)",
    "apiTraceDroppedElasticsearch": "urn:li:dataset:(urn:li:dataPlatform:test,apiTraceDroppedElasticsearch,PROD)",
    "apiTraceOverwritten": "urn:li:dataset:(urn:li:dataPlatform:test,apiTraceOverwritten,PROD)",
    "apiTraceTimeseries": "urn:li:dataset:(urn:li:dataPlatform:test,apiTraceTimeseries,PROD)",
    "apiTraceNoop": "urn:li:dataset:(urn:li:dataPlatform:test,apiTraceNoop,PROD)",
    "apiTraceNoopWithFMCP": "urn:li:dataset:(urn:li:dataPlatform:test,apiTraceNoopWithFMCP,PROD)",
}


@pytest.fixture(scope="module", autouse=True)
def test_setup(graph_client):
    """Fixture to clean-up urns before and after a test is run"""
    logger.info("removing previous test data")
    delete_urns(graph_client, list(generated_urns.values()))
    wait_for_writes_to_sync()
    yield
    logger.info("removing generated test data")
    delete_urns(graph_client, list(generated_urns.values()))
    wait_for_writes_to_sync()


@pytest.mark.p0
def test_successful_async_write(auth_session):
    urn = generated_urns["apiTraceHappyPath"]
    aspect_name = "status"

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[{"urn": urn, aspect_name: {"value": {"removed": False}}}],
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ACTIVE_STATE"},
            }
        }
    }


def _ingress_parent_mode() -> str:
    """The server's TRACE_INGRESS_PARENT_MODE, which a test run has to be told about."""
    return os.environ.get("TRACE_INGRESS_PARENT_MODE", "link").lower()


def _embedded_epoch_micros(trace_id: str) -> int:
    return int(trace_id[:16], 16)


def _async_write_with_external_trace_id(auth_session, graph_client, urn_name):
    """Async write carrying a W3C trace ID from outside DataHub (e.g. a service mesh), whose
    first 16 hex chars are not epoch micros. Returns (external trace ID, trace ID of the write)."""
    urn = unique_dataset_urn(urn_name, platform="test")
    aspect_name = "status"
    external_trace_id = "4bf92f3577b34da6" + uuid.uuid4().hex[:16]

    try:
        resp = auth_session.post(
            f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
            params={"async": "true", "systemMetadata": "true"},
            headers={
                "traceparent": f"00-{external_trace_id}-{uuid.uuid4().hex[:16]}-01"
            },
            json=[{"urn": urn, aspect_name: {"value": {"removed": False}}}],
        )

        trace_id = compare_trace_header_system_metadata(
            resp, resp.json()[0][aspect_name]["systemMetadata"]
        )
        ids = (external_trace_id, trace_id)
        wait_for_writes_to_sync()

        resp = auth_session.post(
            f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
            params={"onlyIncludeErrors": "false", "detailed": "true"},
            json={urn: [aspect_name]},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            urn: {
                aspect_name: {
                    "success": True,
                    "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                    "searchStorage": {"writeStatus": "ACTIVE_STATE"},
                }
            }
        }
        return ids
    finally:
        try:
            delete_urn(graph_client, urn)
        except Exception:
            logger.warning("cleanup failed for %s", urn, exc_info=True)


@pytest.mark.p0
@pytest.mark.skipif(
    _ingress_parent_mode() != "link",
    reason="The default TRACE_INGRESS_PARENT_MODE=link is what this asserts",
)
def test_external_trace_id_is_linked_not_adopted(auth_session, graph_client):
    """A trace ID without a DataHub timestamp is linked: the write is traced under a new
    DataHub-issued ID, which carries a timestamp, so its status can be located in time."""
    external_trace_id, trace_id = _async_write_with_external_trace_id(
        auth_session, graph_client, "apiTraceExternalTraceId"
    )

    assert trace_id != external_trace_id
    issued_at_seconds = _embedded_epoch_micros(trace_id) / 1_000_000
    assert abs(time.time() - issued_at_seconds) < 3600


@pytest.mark.p0
@pytest.mark.skipif(
    _ingress_parent_mode() != "honor",
    reason="Needs a server started with TRACE_INGRESS_PARENT_MODE=honor, and the same variable "
    "set for this test run",
)
def test_external_trace_id_is_adopted_in_honor_mode(auth_session, graph_client):
    """With honor, the caller's trace ID is kept, and the trace API finds the write by ID alone."""
    external_trace_id, trace_id = _async_write_with_external_trace_id(
        auth_session, graph_client, "apiTraceExternalTraceIdHonor"
    )

    assert trace_id == external_trace_id


@pytest.mark.p0
def test_external_trace_id_async_write(auth_session, graph_client):
    """A write traced under an inbound DataHub-compatible W3C trace ID (e.g. from the web UI)."""
    urn = unique_dataset_urn("apiTraceExternalTraceId", platform="test")
    aspect_name = "status"
    # First 16 hex chars are epoch micros so the server continues this trace ID.
    external_trace_id = f"{int(time.time() * 1_000_000):016x}" + uuid.uuid4().hex[:16]

    try:
        resp = auth_session.post(
            f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
            params={"async": "true", "systemMetadata": "true"},
            headers={
                "traceparent": f"00-{external_trace_id}-{uuid.uuid4().hex[:16]}-01"
            },
            json=[{"urn": urn, aspect_name: {"value": {"removed": False}}}],
        )

        trace_id = compare_trace_header_system_metadata(
            resp, resp.json()[0][aspect_name]["systemMetadata"]
        )
        assert trace_id == external_trace_id
        wait_for_writes_to_sync()

        resp = auth_session.post(
            f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
            params={"onlyIncludeErrors": "false", "detailed": "true"},
            json={urn: [aspect_name]},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            urn: {
                aspect_name: {
                    "success": True,
                    "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                    "searchStorage": {"writeStatus": "ACTIVE_STATE"},
                }
            }
        }
    finally:
        try:
            delete_urn(graph_client, urn)
        except Exception:
            logger.warning("cleanup failed for %s", urn, exc_info=True)


@pytest.mark.p0
def test_mcp_fail_aspect_async_write(auth_session):
    urn = generated_urns["apiTraceMCPFail"]
    aspect_name = "glossaryTerms"

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset/{urn}/{aspect_name}",
        params={"async": "true", "systemMetadata": "true"},
        json={
            "value": {
                "terms": [{"urn": "urn:li:glossaryTerm:someTerm"}],
                "auditStamp": {"time": 0, "actor": "urn:li:corpuser:datahub"},
            },
            "headers": {"If-Version-Match": "-10000"},
        },
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true", "skipCache": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json()[urn][aspect_name]["success"] is False
    assert resp.json()[urn][aspect_name]["primaryStorage"]["writeStatus"] == "ERROR"
    assert (
        resp.json()[urn][aspect_name]["primaryStorage"]["writeExceptions"][0]["message"]
        == "Expected version -10000, actual version -1"
    )
    assert resp.json()[urn][aspect_name]["searchStorage"] == {
        "writeStatus": "ERROR",
        "writeMessage": "Primary storage write failed.",
    }


@pytest.mark.p0
def test_overwritten_async_write(auth_session):
    urn = generated_urns["apiTraceOverwritten"]
    aspect_name = "datasetProperties"

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[
            {
                "urn": urn,
                aspect_name: {
                    "value": {"name": "original", "customProperties": {}, "tags": []}
                },
            }
        ],
    )

    original_trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{original_trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ACTIVE_STATE"},
            }
        }
    }

    # Perform 2nd write
    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[
            {
                "urn": urn,
                aspect_name: {
                    "value": {"name": "updated", "customProperties": {}, "tags": []}
                },
            }
        ],
    )

    second_trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{second_trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true", "skipCache": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ACTIVE_STATE"},
            }
        }
    }

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{original_trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "HISTORIC_STATE"},
                "searchStorage": {"writeStatus": "HISTORIC_STATE"},
            }
        }
    }


@pytest.mark.p0
def test_missing_elasticsearch_async_write(auth_session, graph_client):
    urn = generated_urns["apiTraceDroppedElasticsearch"]
    aspect_name = "status"

    # Ensure a clean slate — pytest reruns reuse module-scoped fixtures and leave
    # the urn behind after a partial failure, turning the next write into a NO_OP.
    delete_urn(graph_client, urn)
    wait_for_writes_to_sync()

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[{"urn": urn, aspect_name: {"value": {"removed": False}}}],
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ACTIVE_STATE"},
            }
        }
    }

    # Simulate overwrite
    delete_elasticsearch_trace(trace_id)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true", "skipCache": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "HISTORIC_STATE"},
            }
        }
    }

    # A fresh write whose search metadata is already gone stays pending until the commit
    # grace elapses. That grace covers the mapping put and the system-metadata refresh.
    delete_elasticsearch_system_metadata(urn)
    wait_until_system_metadata_deleted(urn)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true", "skipCache": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {
                    "writeStatus": "PENDING",
                    "writeMessage": (
                        "Consumer has processed past the offset; waiting for search visibility."
                    ),
                },
            }
        }
    }


@pytest.mark.p0
def test_timeseries_async_write(auth_session):
    urn = generated_urns["apiTraceTimeseries"]
    aspect_name = "datasetProfile"

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[
            {
                "urn": urn,
                aspect_name: {
                    "value": {
                        "timestampMillis": time.time_ns() // 1_000_000,
                        "messageId": "test timeseries",
                        "rowCount": 1,
                    }
                },
            }
        ],
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync()

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "NO_OP"},
                "searchStorage": {"writeStatus": "TRACE_NOT_IMPLEMENTED"},
            }
        }
    }


@pytest.mark.p0
def test_noop_async_write(auth_session):
    urn = generated_urns["apiTraceNoop"]
    aspect_name = "status"

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[{"urn": urn, aspect_name: {"value": {"removed": False}}}],
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ACTIVE_STATE"},
            }
        }
    }

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[{"urn": urn, aspect_name: {"value": {"removed": False}}}],
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true", "skipCache": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "NO_OP"},
                "searchStorage": {"writeStatus": "NO_OP"},
            }
        }
    }


@pytest.mark.p0
def test_noop_with_fmcp_async_write(auth_session):
    urn = generated_urns["apiTraceNoopWithFMCP"]
    aspect_name = "status"

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[{"urn": urn, aspect_name: {"value": {"removed": False}}}],
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json() == {
        urn: {
            aspect_name: {
                "success": True,
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ACTIVE_STATE"},
            }
        }
    }

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset",
        params={"async": "true", "systemMetadata": "true"},
        json=[
            {
                "urn": urn,
                aspect_name: {
                    "value": {"removed": False},
                    "headers": {"If-Version-Match": "-10000"},
                },
            }
        ],
    )

    trace_id = compare_trace_header_system_metadata(
        resp, resp.json()[0][aspect_name]["systemMetadata"]
    )
    wait_for_writes_to_sync(mcp_only=True)

    resp = auth_session.post(
        f"{auth_session.gms_url()}/openapi/v1/trace/write/{trace_id}",
        params={"onlyIncludeErrors": "false", "detailed": "true", "skipCache": "true"},
        json={urn: [aspect_name]},
    )
    assert resp.json()[urn][aspect_name]["success"] is False
    assert resp.json()[urn][aspect_name]["primaryStorage"]["writeStatus"] == "ERROR"
    assert (
        resp.json()[urn][aspect_name]["primaryStorage"]["writeExceptions"][0]["message"]
        == "Expected version -10000, actual version 1"
    )
    assert resp.json()[urn][aspect_name]["searchStorage"] == {
        "writeStatus": "ERROR",
        "writeMessage": "Primary storage write failed.",
    }


def compare_trace_header_system_metadata(resp, system_metadata):
    header_trace_id = extract_trace_header(resp)
    system_metadata_trace_id = extract_trace_system_metadata(system_metadata)
    assert header_trace_id.startswith("00-" + system_metadata_trace_id)
    return system_metadata_trace_id


def extract_trace_header(resp):
    assert "traceparent" in resp.headers
    return resp.headers["traceparent"]


def extract_trace_system_metadata(system_metadata):
    assert "properties" in system_metadata
    assert "telemetryTraceId" in system_metadata["properties"]
    return system_metadata["properties"]["telemetryTraceId"]


def delete_elasticsearch_trace(trace_id, timeout=10, refresh_interval=3):
    field_name = "telemetryTraceId"
    index_name = _SYSTEM_METADATA_INDEX

    update_body = {
        "query": {"term": {field_name: trace_id}},
        "script": {"source": f"ctx._source.remove('{field_name}')"},
    }

    response = es.update_by_query(
        index=index_name,
        body=update_body,
        conflicts="proceed",
        timeout=timeout,
        wait_for_completion=True,
    )

    if response.get("failures"):
        raise Exception(
            f"Update by query operation had failures: {response['failures']}"
        )

    time.sleep(refresh_interval)


def delete_elasticsearch_system_metadata(urn, timeout=10, refresh_interval=1):
    index_name = _SYSTEM_METADATA_INDEX

    update_body = {"query": {"term": {"urn": urn}}}

    response = es.delete_by_query(
        index=index_name,
        body=update_body,
        conflicts="proceed",
        timeout=timeout,
        wait_for_completion=True,
    )

    if response.get("failures"):
        raise Exception(
            f"Update by query operation had failures: {response['failures']}"
        )

    time.sleep(refresh_interval)


def wait_until_system_metadata_deleted(urn, timeout=30, poll_interval=1):
    index_name = _SYSTEM_METADATA_INDEX
    deadline = time.time() + timeout

    while time.time() < deadline:
        es.indices.refresh(index=index_name)
        count = es.count(index=index_name, body={"query": {"term": {"urn": urn}}})[
            "count"
        ]
        if count == 0:
            return

        time.sleep(poll_interval)

    raise AssertionError(
        f"Timed out waiting for system metadata to be deleted for urn {urn}"
    )
