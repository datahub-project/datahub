import json
import pathlib
from typing import Any, Dict, List
from unittest.mock import patch

import time_machine

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.usage.starburst_trino_usage import TrinoUsageConfig
from datahub.testing import mce_helpers

FROZEN_TIME = "2021-08-24 09:00:00"
SOURCE_MODULE = "datahub.ingestion.source.usage.starburst_trino_usage.TrinoUsageSource"


def test_trino_usage_config():
    config = TrinoUsageConfig.model_validate(
        dict(
            host_port="xxxxx",
            database="testcatalog",
            username="xxxxx",
            password="xxxxx",
            email_domain="xxxxx",
            audit_catalog="xxxxx",
            audit_schema="xxxxx",
            include_views=True,
            include_tables=True,
        )
    )

    assert config.host_port == "xxxxx"
    assert config.database == "testcatalog"
    assert config.username == "xxxxx"
    assert config.email_domain == "xxxxx"
    assert config.audit_catalog == "xxxxx"
    assert config.audit_schema == "xxxxx"
    assert config.include_views
    assert config.include_tables


@time_machine.travel(FROZEN_TIME, tick=False)
def test_trino_usage_source(pytestconfig, tmp_path):
    test_resources_dir = pathlib.Path(
        pytestconfig.rootpath / "tests/integration/starburst-trino-usage"
    )

    with patch(
        "datahub.ingestion.source.usage.starburst_trino_usage.TrinoUsageSource._get_trino_history"
    ) as mock_event_history:
        access_events = load_access_events(test_resources_dir)
        mock_event_history.return_value = access_events

        # Run ingestion
        pipeline = Pipeline.create(
            {
                "run_id": "test-trino-usage",
                "source": {
                    "type": "starburst-trino-usage",
                    "config": {
                        "host_port": "xxxxx",
                        "database": "testcatalog",
                        "username": "xxxxx",
                        "password": "xxxxx",
                        "audit_catalog": "test",
                        "audit_schema": "test",
                        "email_domain": "acryl.io",
                        "include_views": True,
                        "include_tables": True,
                    },
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": f"{tmp_path}/trino_usages.json"},
                },
            },
        )
        pipeline.run()
        pipeline.raise_from_status()

    mce_helpers.check_golden_file(
        pytestconfig=pytestconfig,
        output_path=tmp_path / "trino_usages.json",
        golden_path=test_resources_dir / "trino_usages_golden.json",
    )


def _run_query_history_pipeline(
    test_resources_dir: pathlib.Path,
    output_path: pathlib.Path,
    extra_config: Dict[str, Any],
) -> None:
    with (
        patch(f"{SOURCE_MODULE}._get_trino_history") as mock_event_history,
        patch(f"{SOURCE_MODULE}._get_query_history_rows") as mock_query_history,
    ):
        mock_event_history.return_value = load_access_events(test_resources_dir)
        mock_query_history.return_value = load_query_history_rows(test_resources_dir)

        pipeline = Pipeline.create(
            {
                "run_id": "test-trino-usage",
                "source": {
                    "type": "starburst-trino-usage",
                    "config": {
                        "host_port": "xxxxx",
                        "database": "testcatalog",
                        "username": "xxxxx",
                        "password": "xxxxx",
                        "audit_catalog": "test",
                        "audit_schema": "test",
                        "email_domain": "acryl.io",
                        "include_query_history": True,
                        **extra_config,
                    },
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": str(output_path)},
                },
            },
        )
        pipeline.run()
        pipeline.raise_from_status()


@time_machine.travel(FROZEN_TIME, tick=False)
def test_trino_usage_source_with_query_history(pytestconfig, tmp_path):
    test_resources_dir = pathlib.Path(
        pytestconfig.rootpath / "tests/integration/starburst-trino-usage"
    )
    output_path = tmp_path / "trino_query_history.json"

    _run_query_history_pipeline(test_resources_dir, output_path, {})

    mce_helpers.check_golden_file(
        pytestconfig=pytestconfig,
        output_path=output_path,
        golden_path=test_resources_dir / "trino_query_history_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_trino_usage_source_query_history_catalog_pattern(pytestconfig, tmp_path):
    test_resources_dir = pathlib.Path(
        pytestconfig.rootpath / "tests/integration/starburst-trino-usage"
    )
    default_output = tmp_path / "default.json"
    widened_output = tmp_path / "widened.json"
    other_table = "othercatalog.otherschema.othertable"

    _run_query_history_pipeline(test_resources_dir, default_output, {})
    _run_query_history_pipeline(
        test_resources_dir,
        widened_output,
        {"query_history_catalog_pattern": {"allow": ["testcatalog", "othercatalog"]}},
    )

    # By default only queries touching `database` are kept; the pattern widens it.
    assert other_table not in default_output.read_text()
    assert other_table in widened_output.read_text()


def load_query_history_rows(test_resources_dir: pathlib.Path) -> List[Dict[str, Any]]:
    with (test_resources_dir / "query_history_rows.json").open() as rows_json:
        return json.load(rows_json)


def load_access_events(test_resources_dir):
    access_events_history_file = test_resources_dir / "usage_events_history.json"
    with access_events_history_file.open() as access_events_json:
        access_events = json.loads(access_events_json.read())
    return access_events
