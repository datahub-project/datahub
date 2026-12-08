import os
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, Generator, Optional

import pytest
import time_machine

from datahub.testing import mce_helpers
from tests.integration.airbyte.airbyte_test_setup import (  # type: ignore[import-untyped]
    BASIC_AUTH_PASSWORD,
    BASIC_AUTH_USERNAME,
    cleanup_airbyte,
    complete_airbyte_onboarding,
    get_airbyte_credentials,
    init_test_data,
    install_abctl,
    install_airbyte,
    is_mysql_ready,
    is_postgres_ready,
    setup_airbyte_connections,
    wait_for_airbyte_ready,
)
from tests.test_helpers.click_helpers import run_datahub_cmd

pytestmark = pytest.mark.integration_batch_5

FROZEN_TIME = "2023-10-15 07:00:00"

AIRBYTE_READY_TIMEOUT_SECONDS = 300
# Gives Airbyte's pods time to start before the first API check when onboarding failed.
AIRBYTE_STARTUP_WAIT_SECONDS = 45
DB_READY_ATTEMPTS = 30
DB_READY_POLL_SECONDS = 2


@pytest.fixture(scope="module")
def test_resources_dir(pytestconfig: Any) -> Path:
    return pytestconfig.rootpath / "tests/integration/airbyte"


@pytest.fixture(scope="module")
def test_databases(
    test_resources_dir: Path, docker_compose_runner: Any
) -> Generator[Any, None, None]:
    with docker_compose_runner(
        test_resources_dir / "docker-compose.yml", "airbyte-test-dbs"
    ) as docker_services:
        max_attempts = 30
        for _ in range(max_attempts):
            if is_postgres_ready("test-postgres"):
                break
            time.sleep(2)
        else:
            raise RuntimeError("PostgreSQL test database failed to start")

        for _ in range(max_attempts):
            if is_mysql_ready("test-mysql"):
                break
            time.sleep(2)
        else:
            raise RuntimeError("MySQL test database failed to start")

        print("Initializing test data in databases...")
        init_test_data(test_resources_dir)
        print("PostgreSQL data initialized.")
        print(
            "Waiting 10 seconds for MySQL auto-initialization to complete (via docker-entrypoint-initdb.d)..."
        )
        time.sleep(10)
        print("Test databases ready with data")

        yield docker_services


@pytest.fixture(scope="module")
def set_docker_env_vars() -> Generator[None, None, None]:
    env_vars = {
        "BASIC_AUTH_USERNAME": BASIC_AUTH_USERNAME,
        "BASIC_AUTH_PASSWORD": BASIC_AUTH_PASSWORD,
    }
    original_vars: Dict[str, Optional[str]] = {
        key: os.environ.get(key) for key in env_vars
    }

    for key, env_value in env_vars.items():
        os.environ[key] = env_value

    yield

    for key, optional_value in original_vars.items():
        if optional_value is None:
            if key in os.environ:
                del os.environ[key]
        else:
            os.environ[key] = optional_value


@pytest.fixture(scope="module")
def airbyte_service(
    test_resources_dir: Path,
    test_databases: Any,
    set_docker_env_vars: None,
) -> Generator[None, None, None]:
    print("\n" + "=" * 80)
    print("AIRBYTE INTEGRATION TEST SETUP")
    print("=" * 80)

    abctl_path = install_abctl(test_resources_dir)

    cleanup_airbyte(abctl_path, test_resources_dir)

    try:
        status_check = subprocess.run(
            [str(abctl_path), "local", "status"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if "Status: deployed" in status_check.stdout:
            print("Airbyte still running, uninstalling again...")
            cleanup_airbyte(abctl_path, test_resources_dir)
            time.sleep(5)
    except Exception as e:
        print(f"Status check failed: {e}, proceeding with install...")

    # Teardown also runs when setup fails part-way, so a failed setup does not
    # leave the Airbyte deployment running.
    try:
        install_airbyte(abctl_path, test_resources_dir)

        # Credentials must be fetched BEFORE onboarding so the onboarding call can authenticate.
        get_airbyte_credentials(abctl_path, test_resources_dir)

        # A successful onboarding means the API is already up, so poll for it at once
        # instead of waiting a fixed time for the onboarding to be processed.
        onboarding_succeeded = complete_airbyte_onboarding()
        if not wait_for_airbyte_ready(
            timeout=AIRBYTE_READY_TIMEOUT_SECONDS,
            initial_wait_seconds=0
            if onboarding_succeeded
            else AIRBYTE_STARTUP_WAIT_SECONDS,
        ):
            raise RuntimeError("Airbyte failed to become ready")

        # Airbyte schema discovery only finds tables present at connection-creation time,
        # so we have to confirm the source databases are populated before we register them.
        # Right after the install the runner is busy starting Airbyte's pods, so
        # `docker exec` health checks can be slow for a while.
        print(
            "\nVerifying test databases have data before creating Airbyte connections..."
        )
        for _attempt in range(DB_READY_ATTEMPTS):
            if is_postgres_ready("test-postgres") and is_mysql_ready("test-mysql"):
                print("Databases are ready")
                break
            time.sleep(DB_READY_POLL_SECONDS)
        else:
            raise RuntimeError("Test databases not ready after data initialization")

        setup_airbyte_connections(test_resources_dir)

        print("\n" + "=" * 80)
        print("AIRBYTE SETUP COMPLETE - STARTING TESTS")
        print("=" * 80 + "\n")

        yield
    finally:
        print("\n" + "=" * 80)
        print("CLEANING UP AIRBYTE")
        print("=" * 80)
        cleanup_airbyte(abctl_path, test_resources_dir)


@time_machine.travel(FROZEN_TIME)
def test_airbyte_ingest(
    airbyte_service: None, pytestconfig: Any, tmp_path: Path
) -> None:
    test_resources_dir = pytestconfig.rootpath / "tests/integration/airbyte"

    config_file = test_resources_dir / "airbyte_to_file.yml"

    run_datahub_cmd(
        [
            "ingest",
            "-c",
            str(config_file),
        ],
        tmp_path=tmp_path,
    )

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / "airbyte_mces.json",
        golden_path=f"{test_resources_dir}/airbyte_mces_golden.json",
        ignore_paths=[
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['created_at'\]",
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['source_created_at'\]",
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['destination_created_at'\]",
        ],
    )


@time_machine.travel(FROZEN_TIME)
def test_airbyte_platform_instance_urns(
    airbyte_service: None, pytestconfig: Any, tmp_path: Path
) -> None:
    test_resources_dir = pytestconfig.rootpath / "tests/integration/airbyte"

    config_file = test_resources_dir / "airbyte_platform_instance_to_file.yml"

    run_datahub_cmd(
        [
            "ingest",
            "-c",
            str(config_file),
        ],
        tmp_path=tmp_path,
    )

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / "airbyte_platform_instance_mces.json",
        golden_path=f"{test_resources_dir}/airbyte_platform_instance_mces_golden.json",
        ignore_paths=[
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['created_at'\]",
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['source_created_at'\]",
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['destination_created_at'\]",
        ],
    )


@time_machine.travel(FROZEN_TIME)
def test_airbyte_schema_filter(
    airbyte_service: None, pytestconfig: Any, tmp_path: Path
) -> None:
    test_resources_dir = pytestconfig.rootpath / "tests/integration/airbyte"

    config_file = test_resources_dir / "airbyte_schema_filter_to_file.yml"

    run_datahub_cmd(
        [
            "ingest",
            "-c",
            str(config_file),
        ],
        tmp_path=tmp_path,
    )

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / "airbyte_schema_filter_mces.json",
        golden_path=f"{test_resources_dir}/airbyte_schema_filter_mces_golden.json",
        ignore_paths=[
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['created_at'\]",
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['source_created_at'\]",
            r"root\[\d+\]\['aspect'\]\['json'\]\['customProperties'\]\['destination_created_at'\]",
        ],
    )
