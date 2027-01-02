import json
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Iterator, List, Optional, Union
from unittest import mock

import airflow.configuration
import pytest
from airflow import DAG
from airflow.models import Connection, DagBag
from airflow.sdk import Asset

import datahub.emitter.mce_builder as builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import mcps_from_mce
from datahub.emitter.token_provider import TokenProviderAuth
from datahub.errors import DataHubDeprecationWarning
from datahub.ingestion.graph.config import ClientMode
from datahub.metadata.schema_classes import DatasetPropertiesClass
from datahub_airflow_plugin import get_provider_info
from datahub_airflow_plugin.entities import Dataset, Urn
from datahub_airflow_plugin.hooks.datahub import DatahubKafkaHook, DatahubRestHook
from datahub_airflow_plugin.operators.datahub import DatahubEmitterOperator

lineage_mce = builder.make_lineage_mce(
    [
        builder.make_dataset_urn("bigquery", "upstream1"),
        builder.make_dataset_urn("bigquery", "upstream2"),
    ],
    builder.make_dataset_urn("bigquery", "downstream1"),
)

datahub_rest_connection_config = Connection(
    conn_id="datahub_rest_test",
    conn_type="datahub_rest",
    host="http://test_host:8080",
    extra=None,
)
datahub_rest_connection_config_with_timeout = Connection(
    conn_id="datahub_rest_test",
    conn_type="datahub_rest",
    host="http://test_host:8080",
    extra=json.dumps({"timeout_sec": 5}),
)

datahub_kafka_connection_config = Connection(
    conn_id="datahub_kafka_test",
    conn_type="datahub_kafka",
    host="test_broker:9092",
    extra=json.dumps(
        {
            "connection": {
                "producer_config": {},
                "schema_registry_url": "http://localhost:8081",
            }
        }
    ),
)


def setup_module(module):
    airflow.configuration.conf.load_test_config()


def test_airflow_provider_info():
    assert get_provider_info()


@pytest.mark.filterwarnings("ignore:.*is deprecated.*")
def test_dags_load_with_no_errors(pytestconfig: pytest.Config) -> None:
    airflow_examples_folder = (
        pytestconfig.rootpath / "src/datahub_airflow_plugin/example_dags"
    )

    # Note: the .airflowignore file skips the snowflake DAG.
    dag_bag = DagBag(dag_folder=str(airflow_examples_folder))

    import_errors = dag_bag.import_errors

    assert len(import_errors) == 0
    assert dag_bag.size() > 0


@contextmanager
def patch_airflow_connection(conn: Connection) -> Iterator[Connection]:
    # The return type should really by ContextManager, but mypy doesn't like that.
    # See https://stackoverflow.com/questions/49733699/python-type-hints-and-context-managers#comment106444758_58349659.
    with mock.patch(
        "datahub_provider.hooks.datahub.BaseHook.get_connection", return_value=conn
    ):
        yield conn


@mock.patch("datahub.emitter.rest_emitter.DataHubRestEmitter", autospec=True)
def test_datahub_rest_hook(mock_emitter):
    with patch_airflow_connection(datahub_rest_connection_config) as config:
        assert config.conn_id
        hook = DatahubRestHook(config.conn_id)
        hook.emit_mces([lineage_mce])

        mock_emitter.assert_called_once_with(
            config.host,
            None,
            client_mode=ClientMode.INGESTION,
            datahub_component="airflow-plugin",
        )
        instance = mock_emitter.return_value
        instance.emit.assert_called_once_with(next(iter(mcps_from_mce(lineage_mce))))


@mock.patch("datahub.emitter.rest_emitter.DataHubRestEmitter", autospec=True)
def test_datahub_rest_hook_with_timeout(mock_emitter):
    with patch_airflow_connection(
        datahub_rest_connection_config_with_timeout
    ) as config:
        assert config.conn_id
        hook = DatahubRestHook(config.conn_id)
        hook.emit_mces([lineage_mce])

        mock_emitter.assert_called_once_with(
            config.host,
            None,
            timeout_sec=5,
            client_mode=ClientMode.INGESTION,
            datahub_component="airflow-plugin",
        )
        instance = mock_emitter.return_value
        instance.emit.assert_called_once_with(next(iter(mcps_from_mce(lineage_mce))))


@mock.patch("datahub.emitter.kafka_emitter.DatahubKafkaEmitter", autospec=True)
def test_datahub_kafka_hook(mock_emitter):
    with patch_airflow_connection(datahub_kafka_connection_config) as config:
        assert config.conn_id
        hook = DatahubKafkaHook(config.conn_id)
        hook.emit_mces([lineage_mce])

        mock_emitter.assert_called_once()
        instance = mock_emitter.return_value
        instance.emit.assert_called()
        instance.flush.assert_called_once()


@mock.patch("datahub_provider.hooks.datahub.DatahubRestHook.emit")
def test_datahub_lineage_operator(mock_emit):
    with patch_airflow_connection(datahub_rest_connection_config) as config:
        assert config.conn_id
        task = DatahubEmitterOperator(
            task_id="emit_lineage",
            datahub_conn_id=config.conn_id,
            mces=[
                builder.make_lineage_mce(
                    [
                        builder.make_dataset_urn("snowflake", "mydb.schema.tableA"),
                        builder.make_dataset_urn("snowflake", "mydb.schema.tableB"),
                    ],
                    builder.make_dataset_urn("snowflake", "mydb.schema.tableC"),
                )
            ],
        )
        task.execute({})

        mock_emit.assert_called()


def test_rest_hook_emitter_uses_env_oauth(monkeypatch):
    """DatahubRestHook.make_emitter() passes the connection's password straight
    through as the emitter token. When the connection has no password (the
    common case for a bare Server Endpoint connection), the emitter's env-OAuth
    fallback (DATAHUB_AUTH_TYPE) must engage for a host matching DATAHUB_GMS_URL
    instead of leaving the session unauthenticated."""
    monkeypatch.delenv("DATAHUB_GMS_TOKEN", raising=False)
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms")
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")

    connection_no_password = Connection(
        conn_id="datahub_rest_env_oauth_test",
        conn_type="datahub_rest",
        host="http://gms",
        extra=None,
    )
    with patch_airflow_connection(connection_no_password) as config:
        assert config.conn_id
        hook = DatahubRestHook(config.conn_id)
        emitter = hook.make_emitter()

    assert isinstance(emitter._session.auth, TokenProviderAuth)


@mock.patch("datahub_provider.hooks.datahub.DatahubRestHook.emit")
def test_datahub_emitter_operator_mces_is_deprecated_alias(mock_emit, caplog):
    mcps = list(mcps_from_mce(lineage_mce))
    with patch_airflow_connection(datahub_rest_connection_config) as config:
        assert config.conn_id
        with pytest.warns(DataHubDeprecationWarning, match="mces="):
            old = DatahubEmitterOperator(
                task_id="old", datahub_conn_id=config.conn_id, mces=mcps
            )
        # Logged per task run, not on every DAG parse.
        assert "mces=" not in caplog.text
        old.execute({})
        assert "mces=" in caplog.text

        new = DatahubEmitterOperator(
            task_id="new", datahub_conn_id=config.conn_id, mcps=mcps
        )
        new.execute({})

        assert [c.args[0] for c in mock_emit.call_args_list] == [mcps, mcps]


@mock.patch("datahub_provider.hooks.datahub.DatahubRestHook.emit")
def test_datahub_emitter_operator_renders_templates_in_string_lists(mock_emit):
    mcp = MetadataChangeProposalWrapper(
        entityUrn=builder.make_dataset_urn("hive", "my_db.my_table"),
        aspect=DatasetPropertiesClass(tags=["{{ ds }}"]),
    )
    with patch_airflow_connection(datahub_rest_connection_config) as config:
        assert config.conn_id
        task = DatahubEmitterOperator(
            task_id="emit_templated", datahub_conn_id=config.conn_id, mcps=[mcp]
        )
        task.execute({"ds": "2023-01-01"})

    [emitted] = mock_emit.call_args.args[0]
    assert emitted.aspect.tags == ["2023-01-01"]


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {
            "mcps": list(mcps_from_mce(lineage_mce)),
            "mces": [lineage_mce],
        },
    ],
    ids=["neither", "both"],
)
def test_datahub_emitter_operator_needs_exactly_one_of_mcps_mces(kwargs):
    with pytest.raises(ValueError):
        DatahubEmitterOperator(task_id="t", datahub_conn_id="c", **kwargs)


@pytest.mark.parametrize(
    "hook",
    [
        DatahubRestHook,
        DatahubKafkaHook,
    ],
)
def test_hook_airflow_ui(hook):
    # Simply ensure that these run without issue. These will also show up
    # in the Airflow UI, where it will be even more clear if something
    # is wrong.
    hook.get_connection_form_widgets()
    hook.get_ui_field_behaviour()


def test_datajob_url_link_taskinstance_rejected_with_migration_message():
    """Users upgrading from Airflow 2 may still have `datajob_url_link=taskinstance`
    in airflow.cfg — the removed Airflow 2 URL format. Confirm the plugin fails fast
    with a migration-friendly error rather than an opaque pydantic enum error."""
    from datahub_airflow_plugin._config import get_lineage_config

    with mock.patch(
        "datahub_airflow_plugin._config.conf.get",
        side_effect=lambda section, key, fallback=None: (
            "taskinstance" if key == "datajob_url_link" else fallback
        ),
    ):
        with pytest.raises(ValueError, match="taskinstance"):
            get_lineage_config()


def test_emit_mode_defaults_to_async_and_is_overridable():
    """The listener defaults to ASYNC emit so high-volume DAG runs don't block
    GMS, and operators can override it via `[datahub] emit_mode`."""
    from datahub.emitter.rest_emitter import EmitMode
    from datahub_airflow_plugin._config import get_lineage_config

    # Default: no emit_mode in airflow.cfg -> ASYNC.
    with mock.patch(
        "datahub_airflow_plugin._config.conf.get",
        side_effect=lambda section, key, fallback=None: fallback,
    ):
        assert get_lineage_config().emit_mode == EmitMode.ASYNC

    # Explicit override in airflow.cfg.
    with mock.patch(
        "datahub_airflow_plugin._config.conf.get",
        side_effect=lambda section, key, fallback=None: (
            "SYNC_WAIT" if key == "emit_mode" else fallback
        ),
    ):
        assert get_lineage_config().emit_mode == EmitMode.SYNC_WAIT


def test_basehook_falls_back_to_legacy_location_on_airflow_30(monkeypatch):
    """BaseHook moved into the Task SDK (airflow.sdk.bases.hook) in Airflow 3.1.
    On Airflow 3.0.x it is only importable from airflow.hooks.base, so
    hooks/datahub.py imports it via a try/except. Simulate the 3.0 surface
    (airflow.sdk without BaseHook) and re-import the module to prove the
    fallback branch keeps DatahubRestHook working — this guards 3.0 support
    even though the unit suite itself runs on a newer Airflow."""
    import importlib
    import sys
    import types

    # airflow.hooks.base exposes BaseHook via a lazy shim mypy can't see on 3.1+.
    # Keep this on one line so the inline ignore lands on the line mypy flags.
    from airflow.hooks.base import BaseHook  # type: ignore[attr-defined]

    import datahub_airflow_plugin.hooks.datahub as hook_module

    # Replace airflow.sdk with a stub that lacks BaseHook so
    # `from airflow.sdk import BaseHook` raises ImportError, as on Airflow 3.0.x.
    stub_sdk = types.ModuleType("airflow.sdk")
    monkeypatch.setitem(sys.modules, "airflow.sdk", stub_sdk)
    try:
        importlib.reload(hook_module)
        assert hook_module.BaseHook is BaseHook
        assert issubclass(hook_module.DatahubRestHook, BaseHook)
    finally:
        # Restore the real (3.1+) import surface for the rest of the suite.
        monkeypatch.undo()
        importlib.reload(hook_module)


def test_get_base_url_prefers_api_over_webserver():
    """_get_base_url should prefer Airflow 3's `[api] base_url` over the legacy
    `[webserver] base_url`, then fall back to localhost. The integration suite
    only sets `[api]`, so the precedence and the webserver fallback are unit-tested
    here."""
    from datahub_airflow_plugin.client.airflow_generator import _get_base_url

    def conf_get(values):
        return lambda section, key, fallback=None: values.get((section, key), fallback)

    cases = [
        # both set -> api wins
        (
            {
                ("api", "base_url"): "http://api:8080",
                ("webserver", "base_url"): "http://web:8080",
            },
            "http://api:8080",
        ),
        # only webserver set -> webserver fallback
        ({("webserver", "base_url"): "http://web:8080"}, "http://web:8080"),
        # trailing slashes are stripped so path-prefixed deployments get clean links
        (
            {("api", "base_url"): "https://airflow.example.com/airflow/"},
            "https://airflow.example.com/airflow",
        ),
        (
            {("webserver", "base_url"): "http://web:8080/"},
            "http://web:8080",
        ),
        # neither set -> localhost default
        ({}, "http://localhost:8080"),
    ]
    for values, expected in cases:
        with mock.patch(
            "datahub_airflow_plugin.client.airflow_generator.conf.get",
            side_effect=conf_get(values),
        ):
            assert _get_base_url() == expected


@pytest.mark.parametrize(
    "base_url, expected_url",
    [
        ("http://localhost:8080", "http://localhost:8080/dags/example_dag"),
        (
            "https://airflow.example.com/airflow/",
            "https://airflow.example.com/airflow/dags/example_dag",
        ),
    ],
)
def test_dataflow_url_uses_airflow_dag_route(base_url: str, expected_url: str) -> None:
    from airflow.sdk import DAG

    from datahub_airflow_plugin._config import get_lineage_config
    from datahub_airflow_plugin.client.airflow_generator import AirflowGenerator

    config = get_lineage_config()
    dag = DAG(dag_id="example_dag")
    with mock.patch(
        "datahub_airflow_plugin.client.airflow_generator.conf.get",
        side_effect=lambda section, key, fallback=None: (
            base_url if (section, key) == ("api", "base_url") else fallback
        ),
    ):
        dataflow = AirflowGenerator.generate_dataflow(config, dag)

    assert dataflow.url == expected_url


@pytest.mark.parametrize(
    ["schedule", "expected"],
    [
        pytest.param("0 6 * * *", "0 6 * * *", id="cron"),
        pytest.param("@daily", "0 0 * * *", id="cron-preset"),
        pytest.param(timedelta(hours=2), "2:00:00", id="timedelta"),
        pytest.param("@once", "@once", id="once"),
        pytest.param(None, "None", id="none"),
        pytest.param([Asset("s3://bucket/key")], "Asset", id="assets"),
    ],
)
def test_generate_dataflow_captures_schedule(
    schedule: Optional[Union[str, timedelta, List[Asset]]],
    expected: str,
) -> None:
    """The DAG-run hooks emit the DataFlow from a SerializedDAG, which has no
    `schedule` attribute, while the task hooks emit it from a Task SDK DAG, whose
    timetable has no `summary` on Airflow 3.2+. Both must produce the same
    `schedule` property, or the value flips depending on which hook ran last."""
    from datahub_airflow_plugin._config import get_lineage_config
    from datahub_airflow_plugin.client.airflow_generator import AirflowGenerator

    dag = DAG(
        dag_id="test_dag_schedule",
        schedule=schedule,
        start_date=datetime(2024, 1, 1),
    )
    try:
        # Airflow 3.2+
        from airflow.serialization.serialized_objects import DagSerialization

        serialized_dag = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    except ImportError:
        # Airflow 3.0 and 3.1 keep the (de)serializers on SerializedDAG itself.
        # mypy checks against 3.2+, where they moved to DagSerialization, hence
        # the attr-defined ignore.
        from airflow.serialization.serialized_objects import SerializedDAG

        serialized_dag = SerializedDAG.from_dict(SerializedDAG.to_dict(dag))  # type: ignore[attr-defined]

    config = get_lineage_config()
    for dag_object in (dag, serialized_dag):
        properties = AirflowGenerator.generate_dataflow(config, dag_object).properties
        assert properties["schedule"] == expected


def test_generate_dataflow_omits_schedule_for_unregistered_timetable(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A Task SDK timetable that isn't registered as a plugin has no `summary`,
    and converting it to a core timetable raises TimetableNotRegistered. That
    must not propagate out of generate_dataflow and drop the DAG's metadata;
    the `schedule` property is omitted and the failure logged at warning."""
    try:
        from airflow.sdk.bases.timetable import BaseTimetable
    except ImportError:
        pytest.skip("Task SDK timetables require Airflow 3.2+")

    from datahub_airflow_plugin._config import get_lineage_config
    from datahub_airflow_plugin.client.airflow_generator import AirflowGenerator

    class _Unregistered(BaseTimetable):
        pass

    dag = DAG(
        dag_id="test_dag_unregistered_timetable",
        schedule=_Unregistered(),
        start_date=datetime(2024, 1, 1),
    )

    with caplog.at_level(logging.WARNING):
        properties = AirflowGenerator.generate_dataflow(
            get_lineage_config(), dag
        ).properties

    assert "schedule" not in properties
    assert any(
        r.levelno == logging.WARNING
        and "test_dag_unregistered_timetable" in r.getMessage()
        for r in caplog.records
    )


def test_entities():
    assert (
        Dataset("snowflake", "mydb.schema.tableConsumed").urn
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,mydb.schema.tableConsumed,PROD)"
    )

    assert (
        Urn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,mydb.schema.tableConsumed,PROD)"
        ).urn
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,mydb.schema.tableConsumed,PROD)"
    )

    assert (
        Urn("urn:li:dataJob:(urn:li:dataFlow:(airflow,testDag,PROD),testTask)").urn
        == "urn:li:dataJob:(urn:li:dataFlow:(airflow,testDag,PROD),testTask)"
    )

    assert (
        Urn(
            "urn:li:dataJob:(urn:li:dataFlow:(airflow,platform.testDag,PROD),testTask)"
        ).urn
        == "urn:li:dataJob:(urn:li:dataFlow:(airflow,platform.testDag,PROD),testTask)"
    )

    with pytest.raises(ValueError, match="invalid"):
        Urn("not a URN")

    with pytest.raises(
        ValueError, match="only supports datasets and upstream datajobs"
    ):
        Urn("urn:li:mlModel:(urn:li:dataPlatform:science,scienceModel,PROD)")
