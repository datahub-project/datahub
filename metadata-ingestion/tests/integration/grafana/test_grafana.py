import json
import logging
from base64 import b64encode
from typing import Dict, List, Optional

import pytest
import pytest_docker.plugin
import requests
import tenacity
import time_machine
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.grafana.report import GrafanaSourceReport
from datahub.testing import mce_helpers
from tests.test_helpers import fs_helpers
from tests.test_helpers.docker_helpers import wait_for_port

pytestmark = pytest.mark.integration_batch_5

FROZEN_TIME = "2024-07-12 12:00:00"

FOLDER_TITLE = "Team Folder"
FOLDER_DASHBOARD_TITLE = "Team Folder Dashboard"
EXPECTED_DASHBOARDS = {"Test Integration Dashboard", FOLDER_DASHBOARD_TITLE}

# Grafana gives folders random ids, and folder and dashboard container URNs
# include the folder id, so the golden-file tests leave the folder out.
EXCLUDE_FOLDER_CONFIG = {
    "folder_pattern": {"deny": [FOLDER_TITLE]},
    "dashboard_pattern": {"deny": [FOLDER_DASHBOARD_TITLE]},
}

logger = logging.getLogger(__name__)


BASE_URL = "http://localhost:3000"


def build_retry_session(
    total: int = 3,
    backoff_factor: float = 1,
    status_forcelist: Optional[List[int]] = None,
) -> requests.Session:
    """Create a requests.Session pre-configured with retry behavior."""
    if status_forcelist is None:
        status_forcelist = [500, 502, 503, 504, 429]

    session = requests.Session()
    retry_strategy = Retry(
        total=total, backoff_factor=backoff_factor, status_forcelist=status_forcelist
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


class GrafanaClient:
    def __init__(self, url, admin_user, admin_password):
        self.url = url
        self.auth = (admin_user, admin_password)
        self.headers = {
            "Authorization": f"Basic {b64encode(f'{admin_user}:{admin_password}'.encode()).decode()}",
            "Content-Type": "application/json",
        }
        self.session = build_retry_session(
            total=5, backoff_factor=2, status_forcelist=[500, 502, 503, 504, 429]
        )

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(5),
        wait=tenacity.wait_exponential(multiplier=1, min=1, max=30),
        retry=tenacity.retry_if_exception_type(requests.exceptions.RequestException),
        reraise=True,
    )
    def create_service_account(self, name, role, max_retries=5):
        service_account_payload = {"name": name, "role": role, "isDisabled": False}

        response = self.session.post(
            f"{self.url}/api/serviceaccounts",
            headers=self.headers,
            json=service_account_payload,
            timeout=15,
        )
        response.raise_for_status()
        service_account = response.json()
        logging.info(f"Successfully created service account '{name}'")
        return service_account

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(5),
        wait=tenacity.wait_exponential(multiplier=1, min=1, max=30),
        retry=tenacity.retry_if_exception_type(requests.exceptions.RequestException),
        reraise=True,
    )
    def create_api_key(self, service_account_id, key_name, role, max_retries=5):
        api_key_payload = {"name": key_name, "role": role}

        response = self.session.post(
            f"{self.url}/api/serviceaccounts/{service_account_id}/tokens",
            headers=self.headers,
            json=api_key_payload,
            timeout=15,
        )
        response.raise_for_status()
        api_key = response.json()
        logging.info(f"Successfully created API key '{key_name}'")
        return api_key["key"]


@pytest.fixture(scope="module")
def test_resources_dir(pytestconfig):
    return pytestconfig.rootpath / "tests/integration/grafana"


@pytest.fixture(scope="module")
def test_api_key(loaded_grafana):
    # Get the actual mapped port from Docker services

    url = "http://localhost:3000"
    admin_user = "admin"
    admin_password = "admin"

    # Wait for Grafana to be fully ready before creating service account
    verify_grafana_fully_ready(loaded_grafana, timeout=180)

    grafana_client = GrafanaClient(url, admin_user, admin_password)

    service_account = grafana_client.create_service_account(
        name="example-service-account", role="Admin"
    )
    if service_account:
        api_key = grafana_client.create_api_key(
            service_account_id=service_account["id"],
            key_name="example-api-key",
            role="Admin",
        )
        if api_key:
            return api_key
        else:
            pytest.fail("Failed to create API key for the service account")
    else:
        pytest.fail("Failed to create service account")


@pytest.fixture(scope="module")
def loaded_grafana(docker_compose_runner, test_resources_dir):
    with docker_compose_runner(
        test_resources_dir / "docker-compose.yml", "grafana"
    ) as docker_services:
        wait_for_port(docker_services, "postgres", 5432, timeout=90)

        def check_prometheus_ready():
            try:
                prometheus_port = docker_services.port_for("prometheus", 9090)
                response = requests.get(
                    f"http://localhost:{prometheus_port}/-/ready", timeout=5
                )
                return response.status_code == 200
            except (requests.exceptions.RequestException, Exception):
                return False

        wait_for_port(
            docker_services,
            "prometheus",
            9090,
            timeout=90,
            checker=check_prometheus_ready,
        )

        # Checked over HTTP from the host rather than with wait_for_port's
        # in-container bash probe: Grafana 13.3 images ship without /bin/bash.
        def check_grafana_ready():
            try:
                response = requests.get(f"{BASE_URL}/api/health", timeout=5)
                return response.status_code == 200
            except requests.exceptions.RequestException:
                return False

        wait_for_port(
            docker_services,
            "grafana",
            3000,
            timeout=180,
            checker=check_grafana_ready,
        )

        # Additional verification that Grafana API is fully accessible
        verify_grafana_api_ready(docker_services)

        # Ensure all expected entities are provisioned before tests run
        verify_grafana_entities_provisioned(timeout=180)

        yield docker_services


def verify_grafana_api_ready(docker_services: pytest_docker.plugin.Services) -> None:
    """Robust verification that Grafana API is fully accessible after health check passes"""

    session = build_retry_session(
        total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504, 429]
    )
    for attempt in tenacity.Retrying(
        stop=tenacity.stop_after_attempt(60), wait=tenacity.wait_fixed(3), reraise=True
    ):
        with attempt:
            api_url = f"{BASE_URL}/api/search"
            resp = session.get(api_url, auth=("admin", "admin"), timeout=15)
            if resp.status_code != 200:
                raise AssertionError(f"Basic API not ready yet: {resp.status_code}")

            sa_url = f"{BASE_URL}/api/serviceaccounts"
            sa_resp = session.get(sa_url, auth=("admin", "admin"), timeout=15)
            if sa_resp.status_code == 200:
                logging.info("Grafana API endpoints fully ready with service accounts")
                return
            if sa_resp.status_code == 404:
                logging.info("Grafana API ready, service accounts not available")
                return
            raise AssertionError(
                f"Service account API not ready yet: {sa_resp.status_code}"
            )


def verify_grafana_fully_ready(
    docker_services: pytest_docker.plugin.Services, timeout: int = 120
) -> None:
    """Extended verification that Grafana is fully ready for service account operations"""
    session = build_retry_session(
        total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504, 429]
    )
    for attempt in tenacity.Retrying(
        stop=tenacity.stop_after_delay(timeout),
        wait=tenacity.wait_fixed(2),
        reraise=True,
    ):
        with attempt:
            endpoints_to_check = [
                f"{BASE_URL}/api/health",
                f"{BASE_URL}/api/org",
                f"{BASE_URL}/api/serviceaccounts",
            ]

            for endpoint in endpoints_to_check:
                resp = session.get(endpoint, auth=("admin", "admin"), timeout=10)
                if resp.status_code not in [200, 404]:
                    raise AssertionError(
                        f"Endpoint not ready: {endpoint} -> {resp.status_code}"
                    )

            logging.info("Grafana is fully ready for operations")
            return


def verify_grafana_entities_provisioned(timeout: int = 180) -> None:
    """Wait for Grafana entities to be provisioned before running ingestion tests"""
    session = build_retry_session(
        total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504, 429]
    )

    for attempt in tenacity.Retrying(
        stop=tenacity.stop_after_delay(timeout),
        wait=tenacity.wait_fixed(3),
        reraise=True,
    ):
        with attempt:
            dashboards_url = f"{BASE_URL}/api/search"
            resp = session.get(dashboards_url, auth=("admin", "admin"), timeout=15)
            resp.raise_for_status()

            dashboards = [d for d in resp.json() if d.get("type") == "dash-db"]
            found_titles = {d.get("title") for d in dashboards}
            missing = EXPECTED_DASHBOARDS - found_titles
            if missing:
                raise AssertionError(f"Missing dashboards: {missing}")

            logging.info(f"All expected dashboards provisioned: {EXPECTED_DASHBOARDS}")
            return


def _grafana_config(test_api_key: str, **overrides: object) -> Dict[str, object]:
    return {"url": BASE_URL, "service_account_token": test_api_key, **overrides}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_grafana_basic_ingest(
    loaded_grafana, pytestconfig, tmp_path, test_resources_dir, test_api_key
):
    """Test ingestion with lineage enabled"""

    with fs_helpers.isolated_filesystem(tmp_path):
        pipeline = Pipeline.create(
            {
                "run_id": "grafana-test",
                "source": {
                    "type": "grafana",
                    "config": _grafana_config(
                        test_api_key,
                        ingest_tags=False,
                        ingest_owners=False,
                        **EXCLUDE_FOLDER_CONFIG,
                    ),
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": "./grafana_basic_mcps.json"},
                },
            }
        )
        pipeline.run()
        pipeline.raise_from_status()

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path="grafana_basic_mcps.json",
            golden_path=test_resources_dir / "grafana_basic_mcps_golden.json",
            ignore_paths=[
                r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]",
                r"root\[\d+\]\['aspect'\]\['json'\]\['lastModified'\]",
            ],
        )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_grafana_ingest(
    loaded_grafana, pytestconfig, tmp_path, test_resources_dir, test_api_key
):
    """Test ingestion with lineage enabled"""

    with fs_helpers.isolated_filesystem(tmp_path):
        pipeline = Pipeline.create(
            {
                "run_id": "grafana-test",
                "source": {
                    "type": "grafana",
                    "config": _grafana_config(
                        test_api_key,
                        ingest_tags=True,
                        ingest_owners=True,
                        connection_to_platform_map={
                            "test-postgres": {
                                "platform": "postgres",
                                "database": "grafana",
                                "platform_instance": "local",
                                "env": "PROD",
                            },
                            "test-prometheus": {
                                "platform": "prometheus",
                                "platform_instance": "local",
                                "env": "PROD",
                            },
                        },
                        platform_instance="local-grafana",
                        env="PROD",
                        **EXCLUDE_FOLDER_CONFIG,
                    ),
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": "./grafana_mcps.json"},
                },
            }
        )
        pipeline.run()
        pipeline.raise_from_status()

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path="grafana_mcps.json",
            golden_path=test_resources_dir / "grafana_mcps_golden.json",
            ignore_paths=[
                r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]",
                r"root\[\d+\]\['aspect'\]\['json'\]\['lastModified'\]",
            ],
        )


def test_grafana_dashboard_placed_in_folder(loaded_grafana, tmp_path, test_api_key):
    """A dashboard provisioned into a folder is placed in that folder's container."""
    output_file = tmp_path / "grafana_folder_mcps.json"
    pipeline = Pipeline.create(
        {
            "run_id": "grafana-folder-test",
            "source": {
                "type": "grafana",
                "config": _grafana_config(
                    test_api_key,
                    dashboard_pattern={"allow": [FOLDER_DASHBOARD_TITLE]},
                ),
            },
            "sink": {"type": "file", "config": {"filename": str(output_file)}},
        }
    )
    pipeline.run()
    pipeline.raise_from_status()

    mcps = json.loads(output_file.read_text())
    container_names = {
        mcp["entityUrn"]: mcp["aspect"]["json"]["name"]
        for mcp in mcps
        if mcp.get("aspectName") == "containerProperties"
    }
    container_links = {
        container_names.get(mcp["entityUrn"]): container_names.get(
            mcp["aspect"]["json"]["container"]
        )
        for mcp in mcps
        if mcp.get("entityType") == "container" and mcp.get("aspectName") == "container"
    }
    assert container_links == {FOLDER_DASHBOARD_TITLE: FOLDER_TITLE}

    report = pipeline.source.get_report()
    assert isinstance(report, GrafanaSourceReport)
    assert report.dashboards_without_folder_container == 0
    # Guards against Grafana no longer sending meta.folderId.
    assert report.dashboards_without_folder_id == 0


def test_grafana_nested_folders_hierarchy(loaded_grafana, tmp_path, test_api_key):
    """Nested Grafana folders are ingested with parent-child container chains and browsePathsV2."""
    parent_title = "ZZ Nested Parent"
    child_title = "AA Nested Child"
    grandchild_title = "MM Nested Grandchild"
    dashboard_title = "Nested Hierarchy Dashboard"

    session = build_retry_session(total=3, backoff_factor=1)
    headers = {
        "Authorization": f"Bearer {test_api_key}",
        "Content-Type": "application/json",
    }
    created_folder_uids: List[str] = []
    created_dashboard_uid: Optional[str] = None

    try:
        # Name child alphabetically before parent so /api/search returns child first.
        parent_resp = session.post(
            f"{BASE_URL}/api/folders",
            headers=headers,
            json={"title": parent_title},
            timeout=15,
        )
        parent_resp.raise_for_status()
        parent_uid = parent_resp.json()["uid"]
        created_folder_uids.append(parent_uid)

        child_resp = session.post(
            f"{BASE_URL}/api/folders",
            headers=headers,
            json={"title": child_title, "parentUid": parent_uid},
            timeout=15,
        )
        child_resp.raise_for_status()
        child_uid = child_resp.json()["uid"]
        created_folder_uids.append(child_uid)

        grandchild_resp = session.post(
            f"{BASE_URL}/api/folders",
            headers=headers,
            json={"title": grandchild_title, "parentUid": child_uid},
            timeout=15,
        )
        grandchild_resp.raise_for_status()
        grandchild_uid = grandchild_resp.json()["uid"]
        created_folder_uids.append(grandchild_uid)

        dash_resp = session.post(
            f"{BASE_URL}/api/dashboards/db",
            headers=headers,
            json={
                "dashboard": {
                    "title": dashboard_title,
                    "panels": [],
                    "schemaVersion": 30,
                },
                "folderUid": grandchild_uid,
                "overwrite": True,
            },
            timeout=15,
        )
        dash_resp.raise_for_status()
        created_dashboard_uid = dash_resp.json()["uid"]

        output_file = tmp_path / "grafana_nested_folders_mcps.json"
        pipeline = Pipeline.create(
            {
                "run_id": "grafana-nested-folders-test",
                "source": {
                    "type": "grafana",
                    "config": _grafana_config(
                        test_api_key,
                        dashboard_pattern={"allow": [f"^{dashboard_title}$"]},
                    ),
                },
                "sink": {"type": "file", "config": {"filename": str(output_file)}},
            }
        )
        pipeline.run()
        pipeline.raise_from_status()

        mcps = json.loads(output_file.read_text())
        urn_to_name = {
            mcp["entityUrn"]: mcp["aspect"]["json"]["name"]
            for mcp in mcps
            if mcp.get("aspectName") == "containerProperties"
        }
        name_to_urn = {name: urn for urn, name in urn_to_name.items()}
        expected_names = {parent_title, child_title, grandchild_title, dashboard_title}
        assert expected_names <= set(name_to_urn)

        container_links = {
            urn_to_name[mcp["entityUrn"]]: urn_to_name[
                mcp["aspect"]["json"]["container"]
            ]
            for mcp in mcps
            if mcp.get("entityType") == "container"
            and mcp.get("aspectName") == "container"
            and urn_to_name.get(mcp["entityUrn"]) in expected_names
        }
        assert container_links == {
            child_title: parent_title,
            grandchild_title: child_title,
            dashboard_title: grandchild_title,
        }

        browse_paths = {
            urn_to_name[mcp["entityUrn"]]: [
                entry["urn"] for entry in mcp["aspect"]["json"]["path"]
            ]
            for mcp in mcps
            if mcp.get("entityType") == "container"
            and mcp.get("aspectName") == "browsePathsV2"
            and urn_to_name.get(mcp["entityUrn"]) in expected_names
        }
        assert browse_paths[parent_title] == []
        assert browse_paths[child_title] == [name_to_urn[parent_title]]
        assert browse_paths[grandchild_title] == [
            name_to_urn[parent_title],
            name_to_urn[child_title],
        ]
        assert browse_paths[dashboard_title] == [
            name_to_urn[parent_title],
            name_to_urn[child_title],
            name_to_urn[grandchild_title],
        ]

        report = pipeline.source.get_report()
        assert isinstance(report, GrafanaSourceReport)
        assert not report.warnings
        assert not report.failures
        assert report.dashboards_without_folder_container == 0
        assert report.dashboards_without_folder_id == 0
    finally:
        if created_dashboard_uid is not None:
            session.delete(
                f"{BASE_URL}/api/dashboards/uid/{created_dashboard_uid}",
                headers=headers,
                timeout=15,
            )
        for folder_uid in reversed(created_folder_uids):
            session.delete(
                f"{BASE_URL}/api/folders/{folder_uid}",
                headers=headers,
                params={"forceDeleteRules": "true"},
                timeout=15,
            )
