import logging
import time
from typing import Dict, Iterator, List, Set

import pytest
import requests
import time_machine

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.nifi import NifiProcessorProvenanceEventAnalyzer
from datahub.testing import mce_helpers
from tests.test_helpers import fs_helpers
from tests.test_helpers.docker_helpers import wait_for_port

pytestmark = pytest.mark.integration_batch_3

FROZEN_TIME = "2021-12-03 12:00:00"

CLUSTER_API_URL = "http://localhost:9080/nifi-api"
EXPECTED_CLUSTER_NODES = 3


def _wait_for_cluster_nodes(api_url: str, expected_nodes: int, timeout: float) -> None:
    """Wait until all NiFi cluster nodes are connected to the cluster.

    A disconnected node still serves 200 OK on /flow/process-groups/root but
    returns 404 on /controller/cluster, so checking cluster membership first
    ensures provenance queries run against a connected cluster.
    """
    deadline = time.monotonic() + timeout
    last_status = "<no response>"
    while True:
        try:
            response = requests.get(f"{api_url}/controller/cluster", timeout=30)
            response.raise_for_status()
            nodes = response.json()["cluster"]["nodes"]
            connected = [n for n in nodes if n["status"] == "CONNECTED"]
            if len(nodes) == expected_nodes and len(connected) == expected_nodes:
                return
            last_status = ", ".join(f"{n['address']}={n['status']}" for n in nodes)
        except requests.RequestException as e:
            logging.info(f"NiFi cluster API not ready: {e}")
            last_status = str(e)
        if time.monotonic() >= deadline:
            pytest.fail(
                f"NiFi cluster did not reach {expected_nodes} connected nodes "
                f"after {timeout:.0f}s (last status: {last_status})"
            )
        time.sleep(5)


def _processors(api_url: str, group_id: str = "root") -> Iterator[Dict]:
    # raise_for_status turns an error page served during startup into a
    # RequestException, which the wait retries, instead of a KeyError on the body.
    response = requests.get(f"{api_url}/flow/process-groups/{group_id}", timeout=30)
    response.raise_for_status()
    flow = response.json()["processGroupFlow"]["flow"]
    for processor in flow["processors"]:
        yield processor["component"]
    for child in flow["processGroups"]:
        yield from _processors(api_url, child["id"])


def _has_provenance_event(api_url: str, processor_id: str, event_type: str) -> bool:
    # The same search the source submits, so a hit here means the source will see it.
    submitted = requests.post(
        f"{api_url}/provenance",
        json={
            "provenance": {
                "request": {
                    "maxResults": 1,
                    "summarize": False,
                    "searchTerms": {
                        "ProcessorID": {"value": processor_id},
                        "EventType": {"value": event_type},
                    },
                }
            }
        },
        timeout=30,
    )
    submitted.raise_for_status()
    query = submitted.json()["provenance"]
    try:
        for _ in range(50):
            if query["finished"]:
                return bool(query["results"].get("provenanceEvents"))
            time.sleep(0.2)
            polled = requests.get(f"{api_url}/provenance/{query['id']}", timeout=30)
            polled.raise_for_status()
            query = polled.json()["provenance"]
        return False
    finally:
        requests.delete(f"{api_url}/provenance/{query['id']}", timeout=30)


def _wait_for_lineage_provenance(api_url: str, timeout: float) -> None:
    """Wait until every running processor whose lineage the source reads from
    provenance has an event of the type the source searches for. Input and output
    datasets come only from those events, so ingesting before they are indexed
    emits jobs with no lineage."""
    known = NifiProcessorProvenanceEventAnalyzer.KNOWN_INGRESS_EGRESS_PROCESORS
    deadline = time.monotonic() + timeout
    # Provenance events are not removed, so a processor found once is not queried again.
    ready: Set[str] = set()
    while True:
        pending: List[Dict] = []
        try:
            for processor in _processors(api_url):
                if (
                    processor["type"] not in known
                    or processor["state"] != "RUNNING"
                    or processor["id"] in ready
                ):
                    continue
                # Checked per processor so one slow pass cannot run far past the timeout.
                if time.monotonic() < deadline and _has_provenance_event(
                    api_url, processor["id"], known[processor["type"]]
                ):
                    ready.add(processor["id"])
                else:
                    pending.append(processor)
        except requests.RequestException as e:
            logging.info(f"NiFi API not ready: {e}")
            pending = [{"name": "<NiFi API unreachable>", "type": ""}]
        if not pending and not ready:
            # The flow's processors have not started yet, so there is nothing to wait
            # on; returning now would ingest before any provenance exists.
            pending = [{"name": "<no lineage processor running yet>", "type": ""}]
        if not pending:
            return
        if time.monotonic() >= deadline:
            pytest.fail(
                f"No provenance events after {timeout:.0f}s for: "
                + ", ".join(f"{p['name']} ({p['type']})" for p in pending)
            )
        time.sleep(5)


@pytest.fixture(scope="module")
def test_resources_dir(pytestconfig):
    return pytestconfig.rootpath / "tests/integration/nifi"


@pytest.fixture(scope="module")
def loaded_nifi(docker_compose_runner, test_resources_dir):
    with docker_compose_runner(
        test_resources_dir / "docker-compose.yml", "nifi"
    ) as docker_services:
        wait_for_port(
            docker_services,
            container_name="nifi1",
            container_port=9443,
            timeout=300,
        )
        wait_for_port(
            docker_services,
            container_name="nifi01",
            container_port=9080,
            timeout=180,
        )
        wait_for_port(
            docker_services,
            container_name="nifi02",
            container_port=9081,
            timeout=180,
        )
        wait_for_port(
            docker_services,
            container_name="nifi03",
            container_port=9082,
            timeout=180,
        )
        yield docker_services


@time_machine.travel(FROZEN_TIME, tick=True)
def test_nifi_ingest_standalone(
    loaded_nifi, pytestconfig, tmp_path, test_resources_dir
):
    # Wait for nifi standalone to execute all lineage processors, max wait time 120 seconds
    url = "http://localhost:9443/nifi-api/flow/process-groups/80404c81-017d-1000-e8e8-af7420af06c1"
    for i in range(23):
        logging.info("waiting...")
        time.sleep(5)
        resp = requests.get(url)
        if resp.status_code != 200:
            continue
        else:
            pgs = resp.json()["processGroupFlow"]["flow"]["processors"]
            statuses = [pg["status"] for pg in pgs]
            status = next(s for s in statuses if s["name"] == "FetchS3Object")

            if status["aggregateSnapshot"]["flowFilesOut"] >= 1:
                logging.info(f"Waited for time {i * 5} seconds")
                break

    # Run the metadata ingestion pipeline.
    with fs_helpers.isolated_filesystem(tmp_path):
        # Run nifi ingestion run.
        pipeline = Pipeline.create(
            {
                "run_id": "nifi-test-standalone",
                "source": {
                    "type": "nifi",
                    "config": {
                        "site_url": "http://localhost:9443/nifi/",
                        "process_group_pattern": {"deny": ["^WIP"]},
                    },
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": "./nifi_mces.json"},
                },
            }
        )
        pipeline.run()
        pipeline.raise_from_status()

        # Verify the output. ignore values for aspects having last_event_time values
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path="nifi_mces.json",
            golden_path=test_resources_dir / "nifi_mces_golden_standalone.json",
            ignore_paths=[
                *mce_helpers.IGNORE_PATH_TIMESTAMPS,
                r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['last_event_time'\]",
            ],
        )


@time_machine.travel(FROZEN_TIME, tick=True)
def test_nifi_ingest_cluster(loaded_nifi, pytestconfig, tmp_path, test_resources_dir):
    _wait_for_cluster_nodes(
        CLUSTER_API_URL, expected_nodes=EXPECTED_CLUSTER_NODES, timeout=120
    )
    _wait_for_lineage_provenance(CLUSTER_API_URL, timeout=300)
    test_resources_dir = pytestconfig.rootpath / "tests/integration/nifi"
    # Run the metadata ingestion pipeline.
    with fs_helpers.isolated_filesystem(tmp_path):
        # Run nifi ingestion run.
        pipeline = Pipeline.create(
            {
                "run_id": "nifi-test-cluster",
                "source": {
                    "type": "nifi",
                    "config": {
                        "site_url": "http://localhost:9080/nifi/",
                        "auth": "NO_AUTH",
                        "site_url_to_site_name": {
                            "http://nifi01:9080/nifi/": "default",
                            "http://nifi02:9081/nifi/": "default",
                            "http://nifi03:9082/nifi/": "default",
                        },
                        "incremental_lineage": False,
                    },
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": "./nifi_mces_cluster.json"},
                },
            }
        )
        pipeline.run()
        pipeline.raise_from_status()

        # Verify the output.
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path="nifi_mces_cluster.json",
            golden_path=test_resources_dir / "nifi_mces_golden_cluster.json",
            ignore_paths=[
                r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['last_event_time'\]",
            ],
        )
