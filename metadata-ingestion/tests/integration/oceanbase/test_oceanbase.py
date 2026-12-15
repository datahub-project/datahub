import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import List

import pymysql
import pytest
import time_machine

from datahub.ingestion.source.sql.oceanbase import OceanBaseSource
from datahub.testing import mce_helpers
from tests.test_helpers import test_connection_helpers
from tests.test_helpers.click_helpers import run_datahub_cmd
from tests.test_helpers.docker_helpers import wait_for_port

FROZEN_TIME = "2020-04-14 07:00:00"
FROZEN_TIME_DT = datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc)
OCEANBASE_PORT = 2881
# The image's default MySQL-mode tenant and the password set in docker-compose.yml.
OCEANBASE_USER = "root@test"
OCEANBASE_PASSWORD = "datahub"
STATEMENT_DELIMITER = "$$"
# Cluster bootstrap (observer, tenant creation) takes minutes, longest on a cold
# arm64 runner.
BOOT_TIMEOUT_SECONDS = 900


@pytest.fixture(scope="module")
def test_resources_dir(pytestconfig):
    return pytestconfig.rootpath / "tests/integration/oceanbase"


def is_oceanbase_up(container_name: str) -> bool:
    """Check whether the cluster has finished bootstrapping.

    The image logs this line once the observer and the default tenant are ready;
    the SQL port accepts connections earlier but refuses tenant logins.
    """
    cmd = f"docker logs {container_name} 2>&1 | grep 'boot success'"
    ret = subprocess.run(cmd, shell=True)
    return ret.returncode == 0


def load_setup_sql(setup_sql_path: Path, host_port: int) -> None:
    """Load the fixture schema into the running container.

    The image has no initdb hook, so the schema is applied from the test once the
    tenant is reachable. Statements end with `$$` so the procedure body may
    contain semicolons.
    """
    statements: List[str] = []
    for chunk in setup_sql_path.read_text().split(STATEMENT_DELIMITER):
        statement = "\n".join(
            line for line in chunk.splitlines() if not line.strip().startswith("--")
        ).strip()
        if statement:
            statements.append(statement)

    connection = pymysql.connect(
        host="localhost",
        port=host_port,
        user=OCEANBASE_USER,
        password=OCEANBASE_PASSWORD,
        autocommit=True,
    )
    try:
        with connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)
    finally:
        connection.close()


@pytest.fixture(scope="module")
def oceanbase_runner(docker_compose_runner, test_resources_dir, request):
    with docker_compose_runner(
        test_resources_dir / "docker-compose.yml", "oceanbase"
    ) as docker_services:
        wait_for_port(
            docker_services,
            "testoceanbase",
            OCEANBASE_PORT,
            timeout=BOOT_TIMEOUT_SECONDS,
            checker=lambda: is_oceanbase_up("testoceanbase"),
        )
        # The compose file publishes the SQL port ephemerally; the recipes pick it
        # up through ${OCEANBASE_PORT}.
        host_port = docker_services.port_for("testoceanbase", OCEANBASE_PORT)
        mp = pytest.MonkeyPatch()
        mp.setenv("OCEANBASE_PORT", str(host_port))
        request.addfinalizer(mp.undo)
        load_setup_sql(test_resources_dir / "setup" / "setup.sql", host_port)
        yield host_port


@time_machine.travel(FROZEN_TIME_DT, tick=False)
@pytest.mark.integration
def test_oceanbase_ingest(oceanbase_runner, pytestconfig, test_resources_dir, tmp_path):
    config_file = (test_resources_dir / "oceanbase_to_file.yml").resolve()
    run_datahub_cmd(["ingest", "-c", f"{config_file}"], tmp_path=tmp_path)

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / "oceanbase_mces.json",
        golden_path=test_resources_dir / "oceanbase_mces_golden.json",
    )


@time_machine.travel(FROZEN_TIME_DT, tick=False)
@pytest.mark.integration
def test_oceanbase_ingest_skips_system_databases(
    oceanbase_runner, test_resources_dir, tmp_path
):
    config_file = (test_resources_dir / "oceanbase_all_databases_to_file.yml").resolve()
    run_datahub_cmd(["ingest", "-c", f"{config_file}"], tmp_path=tmp_path)

    mcps = json.loads((tmp_path / "oceanbase_all_databases_mces.json").read_text())
    dataset_urns = {m["entityUrn"] for m in mcps if m["entityType"] == "dataset"}

    # The tenant carries hundreds of internal tables and views in these databases.
    # Matching on the `,name.` prefix keeps a user table that merely contains one
    # of these words from satisfying or failing the check.
    for system_database in ("oceanbase", "mysql", "information_schema"):
        assert not [u for u in dataset_urns if f",{system_database}." in u]
    assert any(",datahub_test.customers," in u for u in dataset_urns)


@pytest.mark.parametrize(
    "config_dict, is_success",
    [
        (
            {
                "host_port": None,  # filled in from oceanbase_runner's ephemeral port
                "database": "datahub_test",
                "username": OCEANBASE_USER,
                "password": OCEANBASE_PASSWORD,
            },
            True,
        ),
        (
            {
                "host_port": "localhost:5400",
                "database": "wrong_db",
                "username": "wrong_user",
                "password": "wrong_pass",
            },
            False,
        ),
    ],
)
@time_machine.travel(FROZEN_TIME_DT, tick=False)
@pytest.mark.integration
def test_oceanbase_test_connection(oceanbase_runner, config_dict, is_success):
    if config_dict["host_port"] is None:
        config_dict = {**config_dict, "host_port": f"localhost:{oceanbase_runner}"}
    report = test_connection_helpers.run_test_connection(OceanBaseSource, config_dict)
    if is_success:
        test_connection_helpers.assert_basic_connectivity_success(report)
    else:
        test_connection_helpers.assert_basic_connectivity_failure(
            report, "Connection refused"
        )
