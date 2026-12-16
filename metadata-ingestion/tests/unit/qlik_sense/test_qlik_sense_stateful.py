import functools
import json
from typing import Dict, List, Optional, Tuple, Union
from unittest.mock import MagicMock, patch

import pytest

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.qlik_sense.app_state import QlikAppStateHandler
from datahub.ingestion.source.qlik_sense.config import QlikSourceConfig
from datahub.ingestion.source.qlik_sense.constants import (
    CHECKPOINT_LOAD_FAILED_TITLE,
    DATASET_WRITERS_UNKNOWN_TITLE,
)
from datahub.ingestion.source.qlik_sense.data_classes import (
    PERSONAL_SPACE_DICT,
    App,
    LineageTable,
    LineageUpstreams,
    ListedDataset,
    QlikDataset,
    ReloadStatement,
    Sheet,
    Space,
)
from datahub.ingestion.source.qlik_sense.file_lineage import qri_part_id
from datahub.ingestion.source.qlik_sense.qlik_sense import QlikSenseSource
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    auto_stale_entity_removal,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.metadata.schema_classes import (
    MetadataChangeProposalClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from tests.test_helpers.state_helpers import mock_datahub_graph  # noqa: F401
from tests.unit.qlik_sense.qlik_fakes import (
    LOAD_SCRIPT,
    ONPREM_CONFIG,
    FakeResponse,
    fake_engine_calls,
    fake_qrs_get,
)


@patch("datahub.ingestion.source.qlik_sense.qlik_sense.QlikAPI")
def test_stateful_ingestion_registers_stale_removal_processor(mock_qlik_api):
    config = QlikSourceConfig.model_validate(
        {
            "tenant_hostname": "tenant.example",
            "api_key": "secret",
            "stateful_ingestion": {
                "enabled": True,
                "remove_stale_metadata": True,
            },
        }
    )
    ctx = PipelineContext(
        run_id="test-stateful",
        pipeline_name="test-pipeline",
        graph=MagicMock(),
    )
    source = QlikSenseSource(config, ctx)

    processors = source.get_workunit_processors()

    # The source owns its handler, so it can keep entities of apps it skips
    # or only partly reads, and replaces the automatic processor.
    assert source.get_excluded_workunit_processors() == [
        AutoStaleEntityRemovalProcessor
    ]
    owned = [
        processor
        for processor in processors
        if isinstance(processor, functools.partial)
        and processor.func is auto_stale_entity_removal
        and processor.args == (source.stale_entity_removal_handler,)
    ]
    assert len(owned) == 1


def _onprem_run(
    graph: MagicMock,
    run_id: str,
    engine_fails: bool,
    failing_endpoint: Optional[str] = None,
) -> Tuple[QlikSenseSource, List[MetadataWorkUnit]]:
    def qrs_get(
        url: str, params: Optional[Dict[str, str]] = None, **kwargs: object
    ) -> FakeResponse:
        if failing_endpoint and url.endswith(failing_endpoint):
            raise OSError("QRS unavailable")
        return fake_qrs_get(url, params, **kwargs)

    def open_engine(**_: object) -> MagicMock:
        if engine_fails:
            raise OSError("engine port closed")
        websocket = MagicMock()
        websocket.websocket_send_request.side_effect = fake_engine_calls()
        websocket.get_script.return_value = LOAD_SCRIPT
        websocket.get_variables.return_value = {}
        return websocket

    with (
        patch(
            "datahub.ingestion.source.qlik_sense.qlik_onprem_api.requests.Session"
        ) as session_cls,
        patch(
            "datahub.ingestion.source.qlik_sense.qlik_onprem_api.WebsocketConnection.for_on_prem",
            side_effect=open_engine,
        ),
    ):
        session_cls.return_value.headers = {}
        session_cls.return_value.get.side_effect = qrs_get
        ctx = PipelineContext(run_id=run_id, pipeline_name="qlik-onprem", graph=graph)
        source = QlikSenseSource(
            QlikSourceConfig.model_validate(
                {
                    **ONPREM_CONFIG,
                    "stateful_ingestion": {
                        "enabled": True,
                        "remove_stale_metadata": True,
                    },
                }
            ),
            ctx,
        )
        workunits = list(source.get_workunits())
        source.close()
        for _, committable in ctx.get_committables():
            committable.commit()
    return source, workunits


def test_engine_outage_keeps_app_contents_from_last_read(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    _, first_wus = _onprem_run(mock_datahub_graph, "run-1", engine_fails=False)
    second, second_wus = _onprem_run(mock_datahub_graph, "run-2", engine_fails=True)

    assert any(":dashboard:" in wu.get_urn() for wu in first_wus)
    assert not any(":dashboard:" in wu.get_urn() for wu in second_wus)
    assert not [wu for wu in second_wus if wu.id.startswith("soft-delete-")]
    # The app's last read is kept, so stale removal still runs for the rest.
    assert not second.reporter.failures
    (warning,) = [
        warning
        for warning in second.reporter.warnings
        if warning.title == "Unable to fully read Qlik app"
    ]
    (context,) = warning.context
    assert context.startswith("app-1: ")
    assert "engine port closed" in context


def test_engine_outage_on_first_run_is_a_failure(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first, first_wus = _onprem_run(mock_datahub_graph, "run-1", engine_fails=True)

    assert not [wu for wu in first_wus if wu.id.startswith("soft-delete-")]
    assert [failure.title for failure in first.reporter.failures] == [
        "Unable to fully read Qlik app"
    ]


@pytest.mark.parametrize("failing_endpoint", ["/app/full", "/dataconnection/full"])
def test_qrs_failure_does_not_soft_delete(
    mock_datahub_graph: MagicMock,  # noqa: F811
    failing_endpoint: str,
) -> None:
    _onprem_run(mock_datahub_graph, "run-1", engine_fails=False)
    second, second_wus = _onprem_run(
        mock_datahub_graph,
        "run-2",
        engine_fails=False,
        failing_endpoint=failing_endpoint,
    )

    assert not [wu for wu in second_wus if wu.id.startswith("soft-delete-")]
    assert [failure.title for failure in second.reporter.failures] == [
        "Unable to read from Qlik"
    ]


UNLISTED_QVD = "qri:qdf:space://Unlisted#PricesQvd"


def _cloud_app(
    read_errors: List[str],
    script: str = "",
    lineage_tables: Optional[List[LineageTable]] = None,
    loads_unlisted_qvd: bool = False,
    app_id: str = "app-1",
) -> App:
    app = App.model_validate(
        {
            "id": app_id,
            "qTitle": "Sales",
            "qUsage": "ANALYTICS",
            "ownerId": "user-1",
            "createdDate": "2024-01-09T18:05:36.000Z",
            "modifiedDate": "2024-01-09T18:05:36.000Z",
            "spaceId": "space-1",
            "script": script,
            "lineage_tables": lineage_tables or [],
        }
    )
    if not read_errors:
        app.sheets = [
            Sheet.model_validate(
                {
                    "id": "sheet-1",
                    "title": "Overview",
                    "description": "",
                    "createdDate": "2024-01-15T11:01:49.704Z",
                    "modifiedDate": "2024-01-29T12:23:46.868Z",
                }
            )
        ]
    app.read_errors = read_errors
    if loads_unlisted_qvd and not read_errors:
        app.lineage_tables = [
            LineageTable(
                qri=f"qri:app:sense://{app_id}#Tbl",
                label="Prices",
                source_qris=[f"{UNLISTED_QVD}#Prices"],
            )
        ]
    return app


def _cloud_run(
    graph: MagicMock,
    run_id: str,
    read_errors: List[str],
    script: str = "",
    lineage_tables: Optional[List[LineageTable]] = None,
    file_connection_to_storage: Optional[Dict[str, Dict[str, str]]] = None,
    loads_unlisted_qvd: bool = False,
    upstream_graph_unread: bool = False,
    reload_files: Union[List[str], Exception, None] = None,
    # The reload files of a second app, whose graph is read, that loads the
    # same unlisted QVD.
    second_app_reload_files: Optional[List[str]] = None,
    datasets: Optional[List[ListedDataset]] = None,
    datasets_unread: bool = False,
    items: Optional[List[Union[App, QlikDataset]]] = None,
) -> Tuple[QlikSenseSource, List[MetadataWorkUnit]]:
    with patch("datahub.ingestion.source.qlik_sense.qlik_sense.QlikAPI") as api_cls:
        api = api_cls.return_value
        api.get_spaces.return_value = [
            Space.model_validate(
                {
                    **PERSONAL_SPACE_DICT,
                    "id": "space-1",
                    "name": "Finance",
                    "type": "shared",
                }
            )
        ]
        api.get_items.return_value = [
            _cloud_app(
                read_errors,
                script,
                lineage_tables,
                loads_unlisted_qvd,
            ),
            *(
                [_cloud_app([], loads_unlisted_qvd=True, app_id="app-2")]
                if second_app_reload_files is not None
                else []
            ),
        ]
        if items is not None:
            api.get_items.return_value = items
        api.list_datasets.return_value = None if datasets_unread else datasets or []
        api.dataset_listing_error = "timed out" if datasets_unread else None

        def get_lineage_upstreams(qri: str) -> LineageUpstreams:
            # Only the first app's graph is unread.
            if upstream_graph_unread and qri == "qri:app:sense://app-1":
                raise ValueError("no graph")
            return LineageUpstreams(resource_labels={UNLISTED_QVD: "prices.qvd"})

        api.get_lineage_upstreams.side_effect = get_lineage_upstreams
        api.get_data_connections.return_value = {}
        api.unread_items = []
        api.failed_user_lookups = {}
        api.change_check_failures = []
        api.lineage_read_failures = []
        api.field_lineage_failures = []
        api.opened_without_data = []
        api.include_read_failures = []
        api.reload_statement_read_failures = []
        if reload_files is None:
            # The app's last reload loads the dataset its graph names by path.
            reload_files = ["lib://hidden:datafiles/prices.qvd"]
        files_by_app = {"app-1": reload_files, "app-2": second_app_reload_files}

        def get_reload_statements(app_id: str) -> List[ReloadStatement]:
            files = files_by_app.get(app_id)
            if isinstance(files, Exception):
                raise files
            return [ReloadStatement(discriminator=f"{path};") for path in files or []]

        api.get_reload_statements.side_effect = get_reload_statements
        api.engine_refusals = None
        api.get_user_name.return_value = None
        ctx = PipelineContext(run_id=run_id, pipeline_name="qlik-cloud", graph=graph)
        source = QlikSenseSource(
            QlikSourceConfig.model_validate(
                {
                    "tenant_hostname": "tenant.example",
                    "api_key": "secret",
                    "file_connection_to_storage": file_connection_to_storage or {},
                    "stateful_ingestion": {
                        "enabled": True,
                        "remove_stale_metadata": True,
                    },
                }
            ),
            ctx,
        )
        workunits = list(source.get_workunits())
        source.close()
        for _, committable in ctx.get_committables():
            committable.commit()
    return source, workunits


def test_cloud_partly_read_app_keeps_last_read(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    _, first_wus = _cloud_run(mock_datahub_graph, "run-1", read_errors=[])
    second, second_wus = _cloud_run(
        mock_datahub_graph, "run-2", read_errors=["Unable to fetch sheets"]
    )

    sheet = "urn:li:dashboard:(qlik-sense,sheet-1)"
    assert sheet in {wu.get_urn() for wu in first_wus}
    assert sheet not in {wu.get_urn() for wu in second_wus}
    assert not [wu for wu in second_wus if wu.id.startswith("soft-delete-")]
    assert not second.reporter.failures
    assert "Unable to fully read Qlik app" in [
        warning.title for warning in second.reporter.warnings
    ]


def test_graph_named_dataset_is_kept_with_a_partly_read_app(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    _, first_wus = _cloud_run(
        mock_datahub_graph, "run-1", read_errors=[], loads_unlisted_qvd=True
    )
    _, second_wus = _cloud_run(
        mock_datahub_graph,
        "run-2",
        read_errors=["Unable to fetch sheets"],
        loads_unlisted_qvd=True,
    )

    prices = make_dataset_urn("qlik-sense", UNLISTED_QVD.lower())
    assert prices in {wu.get_urn() for wu in first_wus}
    assert prices not in {wu.get_urn() for wu in second_wus}
    assert not [wu for wu in second_wus if wu.id.startswith("soft-delete-")]


@pytest.mark.parametrize(
    "reload_files, removed",
    [
        # The same name through two connections: no certain path.
        (
            ["lib://hidden:datafiles/prices.qvd", "lib://other:datafiles/prices.qvd"],
            True,
        ),
        ([], True),
        # The reload that may give the path was not read this run.
        (RuntimeError("Forbidden"), False),
    ],
)
def test_graph_named_dataset_without_a_certain_path_is_removed(
    mock_datahub_graph: MagicMock,  # noqa: F811
    reload_files: Union[List[str], Exception],
    removed: bool,
) -> None:
    _, first_wus = _cloud_run(
        mock_datahub_graph, "run-1", read_errors=[], loads_unlisted_qvd=True
    )
    second, second_wus = _cloud_run(
        mock_datahub_graph,
        "run-2",
        read_errors=[],
        loads_unlisted_qvd=True,
        reload_files=reload_files,
    )

    prices = make_dataset_urn("qlik-sense", UNLISTED_QVD.lower())
    assert prices in {wu.get_urn() for wu in first_wus}
    assert prices not in {
        wu.get_urn() for wu in second_wus if not wu.id.startswith("soft-delete-")
    }
    assert (
        prices
        in {wu.get_urn() for wu in second_wus if wu.id.startswith("soft-delete-")}
    ) is removed
    # The app's checkpoint lists only what it produced, so a later run that
    # keeps the app's last read does not keep the dataset either.
    checkpoint = second.app_state.state_provider.get_current_checkpoint(
        second.app_state.job_id
    )
    assert checkpoint is not None
    assert (prices in checkpoint.state.apps["app-1"].urns) is not removed


@pytest.mark.parametrize(
    "second_app_reload_files",
    [
        [],
        ["lib://hidden:datafiles/prices.qvd", "lib://other:datafiles/prices.qvd"],
    ],
)
def test_graph_named_dataset_is_kept_by_an_app_whose_graph_is_unread(
    mock_datahub_graph: MagicMock,  # noqa: F811
    second_app_reload_files: List[str],
) -> None:
    _cloud_run(mock_datahub_graph, "run-1", read_errors=[], loads_unlisted_qvd=True)
    later_runs = [
        _cloud_run(
            mock_datahub_graph,
            run_id,
            read_errors=[],
            loads_unlisted_qvd=True,
            upstream_graph_unread=True,
            reload_files=[],
            second_app_reload_files=second_app_reload_files,
        )
        for run_id in ["run-2", "run-3"]
    ]

    # Another app's reload gives no single path, but the app keeping it could
    # not name it from its graph, so the path is not known to be uncertain.
    prices = make_dataset_urn("qlik-sense", UNLISTED_QVD.lower())
    for source, wus in later_runs:
        assert not [wu for wu in wus if wu.id.startswith("soft-delete-")]
        checkpoint = source.app_state.state_provider.get_current_checkpoint(
            source.app_state.job_id
        )
        assert checkpoint is not None
        assert prices in checkpoint.state.apps["app-1"].urns


def test_graph_named_dataset_is_kept_when_the_upstream_graph_is_unread(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    _cloud_run(mock_datahub_graph, "run-1", read_errors=[], loads_unlisted_qvd=True)
    _, second_wus = _cloud_run(
        mock_datahub_graph,
        "run-2",
        read_errors=[],
        loads_unlisted_qvd=True,
        upstream_graph_unread=True,
    )
    _, third_wus = _cloud_run(
        mock_datahub_graph, "run-3", read_errors=[], loads_unlisted_qvd=True
    )

    # Its name comes only from the graph, so a run that could not read it keeps
    # the dataset of the last read.
    assert not [wu for wu in second_wus if wu.id.startswith("soft-delete-")]
    assert not [wu for wu in third_wus if wu.id.startswith("soft-delete-")]


def test_cloud_partly_read_app_keeps_the_connection_named_file_it_loads(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    script = "Orders:\nLOAD * FROM [lib://Finance:Lake/landing/orders.csv] (txt);\n"
    file_qri = (
        f"qri:file:adls://{qri_part_id('lake')}"
        f"#{qri_part_id('landing/orders.csv')}#{qri_part_id('item')}"
    )
    orders = [
        LineageTable(
            qri="qri:app:sense://app-1#Orders", label="Orders", source_qris=[file_qri]
        )
    ]
    _, first_wus = _cloud_run(mock_datahub_graph, "run-1", [], script, orders)
    _, second_wus = _cloud_run(
        mock_datahub_graph, "run-2", ["Unable to fetch sheets"], script, orders
    )

    # Only an upstream of the app's table, so its dataset is emitted at the
    # end of the run rather than with the app.
    csv = make_dataset_urn("qlik-sense", "finance:lake/landing/orders.csv")
    assert csv in {wu.get_urn() for wu in first_wus}
    assert csv not in {wu.get_urn() for wu in second_wus}
    assert not [wu for wu in second_wus if wu.id.startswith("soft-delete-")]


@pytest.mark.parametrize(
    "datasets, datasets_unread",
    [
        pytest.param(None, True, id="listing failed"),
        # It may be the dataset the graph names, so none is named.
        pytest.param(
            [ListedDataset(space_id="space-1", name="other.qvd")],
            False,
            id="QVD without a QRI",
        ),
        pytest.param(
            [ListedDataset(space_id="excluded-space", name="other.qvd")],
            False,
            id="QVD without a QRI in a left-out space",
        ),
    ],
)
def test_graph_named_dataset_is_kept_when_sources_cannot_be_told(
    mock_datahub_graph: MagicMock,  # noqa: F811
    datasets: Optional[List[ListedDataset]],
    datasets_unread: bool,
) -> None:
    _cloud_run(mock_datahub_graph, "run-1", read_errors=[], loads_unlisted_qvd=True)
    _, second_wus = _cloud_run(
        mock_datahub_graph,
        "run-2",
        read_errors=[],
        loads_unlisted_qvd=True,
        datasets=datasets,
        datasets_unread=datasets_unread,
    )
    _, third_wus = _cloud_run(
        mock_datahub_graph, "run-3", read_errors=[], loads_unlisted_qvd=True
    )

    prices = make_dataset_urn("qlik-sense", UNLISTED_QVD.lower())
    assert prices not in {wu.get_urn() for wu in second_wus}
    assert not [wu for wu in second_wus if wu.id.startswith("soft-delete-")]
    assert not [wu for wu in third_wus if wu.id.startswith("soft-delete-")]


def test_cloud_file_moves_to_its_storage_once_mapped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    script = "Orders:\nLOAD * FROM [lib://Finance:Lake/landing/orders.csv] (txt);\n"
    file_qri = (
        f"qri:file:adls://{qri_part_id('lake')}"
        f"#{qri_part_id('landing/orders.csv')}#{qri_part_id('item')}"
    )
    orders = [
        LineageTable(
            qri="qri:app:sense://app-1#Orders", label="Orders", source_qris=[file_qri]
        )
    ]
    _, first_wus = _cloud_run(mock_datahub_graph, "run-1", [], script, orders)
    _, second_wus = _cloud_run(
        mock_datahub_graph,
        "run-2",
        [],
        script,
        orders,
        # Mapped in a different case from the script's spelling.
        {"finance:LAKE": {"storage_uri": "abfss://lake@account.dfs.core.windows.net"}},
    )

    qlik_csv = make_dataset_urn("qlik-sense", "finance:lake/landing/orders.csv")
    storage_csv = make_dataset_urn("abs", "lake/landing/orders.csv")

    def upstreams(workunits: List[MetadataWorkUnit]) -> List[str]:
        return [
            upstream.dataset
            for wu in workunits
            if (lineage := wu.get_aspect_of_type(UpstreamLineageClass))
            for upstream in lineage.upstreams
        ]

    assert upstreams(first_wus) == [qlik_csv]
    assert upstreams(second_wus) == [storage_csv]
    assert qlik_csv in {
        wu.get_urn() for wu in second_wus if wu.id.startswith("soft-delete-")
    }


ETL_APP_QRI = "qri:app:sense://etl-app"
STORED_QVD = "qri:qdf:space://Finance#StoredQvd"
STORING_SCRIPT = (
    "Curve:\nLOAD 1 AS day AUTOGENERATE 1;\n"
    "STORE Curve INTO [lib://DataFiles/stored.qvd] (qvd);\n"
)
CURVE = make_dataset_urn("qlik-sense", "etl-app.curve")
STORED = make_dataset_urn("qlik-sense", "space-1.stored.qvd")


def _etl_app(script: Optional[str], graph_names_curve: bool = True) -> App:
    app = _cloud_app(
        [],
        script or "",
        [LineageTable(qri=f"{ETL_APP_QRI}#Curve", label="Curve")]
        if graph_names_curve
        else [],
        app_id="etl-app",
    )
    if script is None:
        app.script = None
        app.script_read_failed = True
    return app


def _tables_unknown(app: App) -> App:
    app.tables_read_failed = True
    return app


def _stored_qvd(stored_from: Optional[List[str]]) -> QlikDataset:
    return QlikDataset.model_validate(
        {
            "id": "stored",
            "name": "stored.qvd",
            "itemId": "stored",
            "spaceId": "space-1",
            "secureQri": STORED_QVD,
            "type": "qvd",
            "createdTime": "2024-01-09T18:05:36.000Z",
            "lastModifiedTime": "2024-01-09T18:05:36.000Z",
            "operational": {"size": 1, "rowCount": 1},
            "schema": {"dataFields": []},
            "stored_from_qris": stored_from,
        }
    )


def _upstream_ops(workunits: List[MetadataWorkUnit], urn: str) -> List[Tuple[str, str]]:
    return [
        (op["op"], op["path"].replace("~1", "/"))
        for wu in workunits
        if wu.get_urn() == urn
        and isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == UpstreamLineageClass.ASPECT_NAME
        and wu.metadata.aspect is not None
        for op in json.loads(wu.metadata.aspect.value)
        if op["path"].startswith("/upstreams/")
    ]


@pytest.mark.parametrize(
    "writer, kept",
    [
        pytest.param(_etl_app(STORING_SCRIPT), True, id="last reload skipped store"),
        pytest.param(
            _etl_app(STORING_SCRIPT.replace("stored.qvd]", "stored]")),
            True,
            id="store path without the qvd suffix",
        ),
        pytest.param(
            _etl_app(STORING_SCRIPT.replace("stored.qvd] (qvd)", "stored] (txt)")),
            False,
            id="text store named like the qvd",
        ),
        pytest.param(_etl_app(None), True, id="script unreadable"),
        pytest.param(
            _etl_app(None, graph_names_curve=False),
            True,
            id="script unreadable and table dropped",
        ),
        pytest.param(
            _etl_app("Curve:\nLOAD 1 AS day AUTOGENERATE 1;\n"),
            False,
            id="script no longer stores",
        ),
        pytest.param(
            _tables_unknown(_etl_app("Curve:\nLOAD 1 AS day AUTOGENERATE 1;\n")),
            False,
            id="script no longer stores and app tables unknown",
        ),
        pytest.param(None, False, id="app deleted"),
    ],
)
def test_dataset_keeps_the_app_table_that_stored_into_it_before(
    mock_datahub_graph: MagicMock,  # noqa: F811
    writer: Optional[App],
    kept: bool,
) -> None:
    mock_datahub_graph.get_aspect.side_effect = lambda urn, aspect_type: (
        UpstreamLineageClass(upstreams=[UpstreamClass(dataset=CURVE, type="COPY")])
        if aspect_type is UpstreamLineageClass and urn == STORED
        else None
    )
    datasets = [
        ListedDataset(space_id="space-1", name="stored.qvd", secure_qri=STORED_QVD)
    ]
    _, first_wus = _cloud_run(
        mock_datahub_graph,
        "run-1",
        [],
        datasets=datasets,
        items=[_etl_app(STORING_SCRIPT), _stored_qvd([f"{ETL_APP_QRI}#Curve"])],
    )
    second, second_wus = _cloud_run(
        mock_datahub_graph,
        "run-2",
        [],
        datasets=datasets,
        items=[*([writer] if writer else []), _stored_qvd([])],
    )

    assert ("add", f"/upstreams/{CURVE}") in _upstream_ops(first_wus, STORED)
    ops = _upstream_ops(second_wus, STORED)
    assert (("add", f"/upstreams/{CURVE}") in ops) is kept
    assert (("remove", f"/upstreams/{CURVE}") in ops) is not kept
    checkpoint = second.app_state.state_provider.get_current_checkpoint(
        second.app_state.job_id
    )
    assert checkpoint is not None
    etl = checkpoint.state.apps.get("etl-app")
    assert (etl.dataset_store_tables if etl else {}) == (
        {STORED: [CURVE]} if kept else {}
    )


@pytest.mark.parametrize(
    "script, kept",
    [
        pytest.param(STORING_SCRIPT, True, id="last reload skipped store"),
        pytest.param(
            "Curve:\nLOAD 1 AS day AUTOGENERATE 1;\n",
            False,
            id="script no longer stores",
        ),
    ],
)
@pytest.mark.parametrize(
    "load_fails, warning",
    [
        pytest.param(True, CHECKPOINT_LOAD_FAILED_TITLE, id="checkpoint fails to load"),
        pytest.param(False, DATASET_WRITERS_UNKNOWN_TITLE, id="checkpoint not trusted"),
    ],
)
@pytest.mark.parametrize(
    "graph_read",
    [
        pytest.param(True, id="graph read"),
        # As when Qlik has no lineage graph for the dataset.
        pytest.param(False, id="graph unread"),
    ],
)
def test_dataset_writers_are_judged_after_a_run_that_could_not_know_them(
    mock_datahub_graph: MagicMock,  # noqa: F811
    script: str,
    kept: bool,
    load_fails: bool,
    warning: str,
    graph_read: bool,
) -> None:
    lineage = UpstreamLineageClass(
        upstreams=[UpstreamClass(dataset=CURVE, type="COPY")]
    )
    mock_datahub_graph.get_aspect.side_effect = lambda urn, aspect_type: (
        lineage if aspect_type is UpstreamLineageClass and urn == STORED else None
    )
    mock_datahub_graph.get_entities.side_effect = lambda entity_name, urns, aspects: {
        urn: {UpstreamLineageClass.ASPECT_NAME: (lineage, None)}
        for urn in urns
        if urn == STORED
    }
    datasets = [
        ListedDataset(space_id="space-1", name="stored.qvd", secure_qri=STORED_QVD)
    ]
    _cloud_run(
        mock_datahub_graph,
        "run-1",
        [],
        datasets=datasets,
        items=[_etl_app(STORING_SCRIPT), _stored_qvd([f"{ETL_APP_QRI}#Curve"])],
    )
    # Not trusted is None; failing to load raises.
    with patch.object(
        QlikAppStateHandler,
        "previous_apps",
        side_effect=RuntimeError("state unreadable") if load_fails else None,
        return_value=None,
    ):
        second, second_wus = _cloud_run(
            mock_datahub_graph,
            "run-2",
            [],
            datasets=datasets,
            items=[_etl_app(script), _stored_qvd([] if graph_read else None)],
        )
    _, third_wus = _cloud_run(
        mock_datahub_graph,
        "run-3",
        [],
        datasets=datasets,
        items=[_etl_app(script), _stored_qvd([])],
    )

    # Which tables stored into the dataset before is unknown, so even an edge
    # whose app no longer stores it is kept, and remembered for the next run.
    assert ("remove", f"/upstreams/{CURVE}") not in _upstream_ops(second_wus, STORED)
    if graph_read or load_fails:
        assert warning in [w.title for w in second.reporter.warnings]
    checkpoint = second.app_state.state_provider.get_current_checkpoint(
        second.app_state.job_id
    )
    assert checkpoint is not None
    assert checkpoint.state.apps["etl-app"].dataset_store_tables == {STORED: [CURVE]}
    assert (("remove", f"/upstreams/{CURVE}") in _upstream_ops(third_wus, STORED)) is (
        not kept
    )


def test_dataset_remembers_writers_while_its_lineage_cannot_be_read(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    datasets = [
        ListedDataset(space_id="space-1", name="stored.qvd", secure_qri=STORED_QVD)
    ]
    mock_datahub_graph.get_aspect.side_effect = lambda urn, aspect_type: (
        UpstreamLineageClass(upstreams=[UpstreamClass(dataset=CURVE, type="COPY")])
        if aspect_type is UpstreamLineageClass and urn == STORED
        else None
    )
    _cloud_run(
        mock_datahub_graph,
        "run-1",
        [],
        datasets=datasets,
        items=[_etl_app(STORING_SCRIPT), _stored_qvd([f"{ETL_APP_QRI}#Curve"])],
    )

    def lineage_unreadable(urn: str, aspect_type: type) -> None:
        if aspect_type is UpstreamLineageClass and urn == STORED:
            raise ConnectionError("DataHub unreachable")
        return None

    mock_datahub_graph.get_aspect.side_effect = lineage_unreadable
    no_longer_stores = _etl_app("Curve:\nLOAD 1 AS day AUTOGENERATE 1;\n")
    second, second_wus = _cloud_run(
        mock_datahub_graph,
        "run-2",
        [],
        datasets=datasets,
        items=[no_longer_stores, _stored_qvd([])],
    )

    assert ("remove", f"/upstreams/{CURVE}") not in _upstream_ops(second_wus, STORED)
    checkpoint = second.app_state.state_provider.get_current_checkpoint(
        second.app_state.job_id
    )
    assert checkpoint is not None
    assert checkpoint.state.apps["etl-app"].dataset_store_tables == {STORED: [CURVE]}
