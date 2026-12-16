from datetime import timedelta
from typing import Any, Callable, Dict, List, Optional, Sequence
from unittest.mock import MagicMock, patch

import pytest
import requests
from google.cloud.aiplatform.models import VersionInfo

from datahub.configuration.common import AllowDenyPattern
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.run.pipeline_config import PipelineConfig
from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_config import VertexAIConfig
from datahub.ingestion.source.vertexai.vertexai_constants import (
    DATAHUB_READ_ERROR,
    DATAHUB_READ_ERROR_TITLE,
    LINEAGE_ONLY_WRITE_SKIPPED_TITLE,
    STORED_MODEL_LINKS_NOT_READ_TITLE,
    UNEXPECTED_ERROR_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_utils import (
    LabelledVersion,
    merge_links,
)
from datahub.metadata.schema_classes import (
    BaseDataClass,
    MLModelGroupPropertiesClass,
    MLModelPropertiesClass,
    TrainingDataClass,
    _Aspect,
)
from tests.integration.vertexai.mock_vertexai import (
    MOCK_UPDATE_TIME,
    StoredAspectsGraph,
    datahub_http_error,
    gen_mock_model,
    gen_mock_model_version,
)
from tests.unit.conftest import (
    aspects_by_urn,
    aspects_of_type,
    log_titles,
    single_aspect,
)

_MODEL_MODULE = "datahub.ingestion.source.vertexai.vertexai_model_extractor"


def _labelled(versions: List[VersionInfo]) -> List[LabelledVersion]:
    return [LabelledVersion(version=version, labels={}) for version in versions]


def _source(
    graph: Optional[StoredAspectsGraph], sink: Optional[Dict[str, Any]] = None
) -> VertexAISource:
    pipeline_config = (
        PipelineConfig.model_validate({"source": {"type": "vertexai"}, "sink": sink})
        if sink
        else None
    )
    source = VertexAISource(
        ctx=PipelineContext(
            run_id="model-merge", graph=graph, pipeline_config=pipeline_config
        ),
        config=VertexAIConfig.model_validate(
            {
                "project_ids": ["proj-one"],
                "regions": ["us-central1"],
                "include_models": True,
                "include_evaluations": False,
                "include_pipelines": False,
                "include_experiments": False,
                "include_training_jobs": False,
                "use_ml_metadata_for_lineage": False,
                "extract_execution_metrics": False,
            }
        ),
    )
    source._current_project_id = "proj-one"
    source._current_region = "us-central1"
    source.model_extractor.endpoints = {}
    return source


def _urns(source: VertexAISource, num: int = 1) -> Dict[str, str]:
    model = gen_mock_model(num)
    return {
        "model": source.urn_builder.make_ml_model_urn(
            gen_mock_model_version(model),
            model_name=source.name_formatter.format_model_name(model.name),
        ),
        "group": source.urn_builder.make_ml_model_group_urn(model),
    }


def _run(
    source: VertexAISource,
    listed: Sequence[int] = (1,),
    versions: Optional[List[VersionInfo]] = None,
) -> Dict[str, List[_Aspect]]:
    """What the model step writes, by URN, as the source drives it: the write
    pass, then the lineage-only pass."""
    extractor = source.model_extractor
    models = [gen_mock_model(num) for num in listed]
    if versions is None:
        versions = [gen_mock_model_version(models[0])] if models else []
    with (
        patch.object(extractor, "_list_models", return_value=models),
        patch(
            f"{_MODEL_MODULE}.list_labelled_model_versions",
            return_value=_labelled(versions),
        ),
    ):
        return aspects_by_urn(
            [
                *extractor.get_model_workunits(),
                *extractor.emit_pending_lineage_updates(),
            ]
        )


def _store(graph: StoredAspectsGraph, urn: str, aspect: Any) -> None:
    graph.entity_graph.setdefault(urn, {})[aspect.ASPECT_NAME] = aspect


def _datasets(aspect: TrainingDataClass) -> List[str]:
    return [data.dataset for data in aspect.trainingData]


def _training_data(*datasets: str) -> TrainingDataClass:
    return TrainingDataClass(
        trainingData=[BaseDataClass(dataset=ds) for ds in datasets]
    )


def test_full_writes_merge_stored_links() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    # A stored duplicate is written once.
    jobs, used_by = ["urn:job:old"], ["urn:dj:old", "urn:dj:old"]
    _store(
        graph,
        urns["model"],
        MLModelPropertiesClass(trainingJobs=jobs, downstreamJobs=used_by),
    )
    _store(
        graph,
        urns["group"],
        MLModelGroupPropertiesClass(trainingJobs=jobs, downstreamJobs=used_by),
    )
    tracker = source.model_usage_tracker
    tracker.track_model_training_job(urns["model"], "urn:job:new")
    tracker.track_model_group_training_job(urns["group"], "urn:job:new")

    written = _run(source)

    model = single_aspect(written[urns["model"]], MLModelPropertiesClass)
    group = single_aspect(written[urns["group"]], MLModelGroupPropertiesClass)
    merged = (["urn:job:old", "urn:job:new"], ["urn:dj:old"])
    assert (model.trainingJobs, model.downstreamJobs) == merged
    assert (group.trainingJobs, group.downstreamJobs) == merged
    # The rest of a full write still comes from Vertex AI, not from DataHub.
    assert model.name == f"{gen_mock_model(1).display_name}_1"
    assert group.name == gen_mock_model(1).display_name


def test_group_lineage_only_write_merges_over_stored_aspect() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    _store(
        graph,
        urns["group"],
        MLModelGroupPropertiesClass(
            name="kept", description="kept", downstreamJobs=["urn:dj:old"]
        ),
    )
    source.model_usage_tracker.track_model_group_training_job(
        urns["group"], "urn:job:new"
    )

    props = single_aspect(
        _run(source, listed=())[urns["group"]], MLModelGroupPropertiesClass
    )

    assert (props.name, props.description) == ("kept", "kept")
    assert (props.trainingJobs, props.downstreamJobs) == (
        ["urn:job:new"],
        ["urn:dj:old"],
    )


def test_training_data_lineage_only_write_skipped_without_stored_aspect() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    # Stored properties do not stand in for stored training data.
    _store(graph, urns["model"], MLModelPropertiesClass(name="kept"))
    source.model_usage_tracker.track_model_training_data(urns["model"], "urn:ds:new")

    written = _run(source, listed=())

    assert not aspects_of_type(written.get(urns["model"], []), TrainingDataClass)
    assert source.report.lineage_only_writes_skipped == 1


def _links_for_two_models(source: VertexAISource) -> Dict[str, Dict[str, str]]:
    """Model 1 is listed and written; model 2 only has tracked links."""
    listed, unlisted = _urns(source, 1), _urns(source, 2)
    tracker = source.model_usage_tracker
    tracker.track_model_training_job(listed["model"], "urn:job:new")
    tracker.track_model_training_job(unlisted["model"], "urn:job:new")
    tracker.track_model_group_training_job(unlisted["group"], "urn:job:new")
    return {"listed": listed, "unlisted": unlisted}


def test_lineage_only_writes_skipped_without_graph() -> None:
    source = _source(None)
    urns = _links_for_two_models(source)

    written = _run(source, listed=(1,))

    assert urns["unlisted"]["model"] not in written
    assert urns["unlisted"]["group"] not in written
    assert source.report.lineage_only_writes_skipped == 2
    # Without stored links, a full write carries only this run's links.
    props = single_aspect(written[urns["listed"]["model"]], MLModelPropertiesClass)
    assert props.trainingJobs == ["urn:job:new"]


_FILE_SINK = {"type": "file", "config": {"filename": "out.json"}}
_KAFKA_SINK = {
    "type": "datahub-kafka",
    "config": {"connection": {"bootstrap": "localhost:9092"}},
}


@pytest.mark.parametrize(
    "sink, expect_warning",
    [
        pytest.param(_FILE_SINK, False, id="file"),
        pytest.param({"type": "console"}, False, id="console"),
        pytest.param({"type": "blackhole"}, False, id="blackhole"),
        pytest.param(_KAFKA_SINK, True, id="kafka_without_rest_fallback"),
        pytest.param(None, True, id="no_sink_config"),
    ],
)
def test_no_connection_notice_depends_on_the_sink(
    sink: Optional[Dict[str, Any]], expect_warning: bool
) -> None:
    source = _source(None, sink)
    source.model_usage_tracker.track_model_training_job(
        _urns(source)["model"], "urn:job:new"
    )

    _run(source)

    in_warnings = STORED_MODEL_LINKS_NOT_READ_TITLE in log_titles(
        source.report.warnings
    )
    in_infos = STORED_MODEL_LINKS_NOT_READ_TITLE in log_titles(source.report.infos)
    assert (in_warnings, in_infos) == (expect_warning, not expect_warning)


def _run_step(
    source: VertexAISource, listed: Sequence[int] = (1,)
) -> List[MetadataWorkUnit]:
    """The region's model step as the source drives it, with what it reports
    when the step is lost."""
    source._carry = MagicMock()
    extractor = source.model_extractor
    extractor._carry = MagicMock()
    models = [gen_mock_model(num) for num in listed]
    with (
        patch.object(extractor, "_list_models", return_value=models),
        patch(
            f"{_MODEL_MODULE}.list_labelled_model_versions",
            return_value=_labelled(
                [gen_mock_model_version(models[0])] if models else []
            ),
        ),
    ):
        workunits = list(source._gen_model_step_workunits("proj-one", "us-central1"))
    source._ledger.report_lost_reads("proj-one", listed=True, job_records=False)
    return workunits


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(requests.exceptions.ConnectionError("down"), id="connection"),
        pytest.param(requests.exceptions.ChunkedEncodingError("cut"), id="chunked"),
        pytest.param(requests.exceptions.Timeout("slow"), id="timeout"),
        pytest.param(datahub_http_error(429), id="http_429"),
        pytest.param(datahub_http_error(500), id="http_500"),
    ],
)
def test_datahub_temporary_error_skips_the_model_step(error: Exception) -> None:
    graph = StoredAspectsGraph()
    graph.read_error = error
    source = _source(graph)
    _links_for_two_models(source)

    workunits = _run_step(source)

    assert "Model step skipped" in log_titles(source.report.warnings)
    assert not source.report.failures
    # The read raised before anything was written, so every stored entity stays.
    assert workunits == []
    assert len(graph.reads) == 1
    assert not source.model_usage_tracker.get_pending_lineage_urns()
    assert source.report.lineage_only_writes_skipped == 0
    assert STORED_MODEL_LINKS_NOT_READ_TITLE not in log_titles(source.report.warnings)


@pytest.mark.parametrize("status", [401, 403, 404])
def test_datahub_refusal_fails_a_listed_project_as_an_access_problem(
    status: int,
) -> None:
    graph = StoredAspectsGraph()
    graph.read_error = datahub_http_error(status)
    source = _source(graph)
    _links_for_two_models(source)

    _run_step(source)

    assert [(f.title, f.message) for f in source.report.failures] == [
        (DATAHUB_READ_ERROR_TITLE, DATAHUB_READ_ERROR)
    ]
    assert "Model step skipped" not in log_titles(source.report.warnings)


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(RuntimeError("bug"), id="not_requests"),
        pytest.param(datahub_http_error(400), id="http_400"),
        pytest.param(requests.exceptions.JSONDecodeError("bad", "", 0), id="bad_json"),
    ],
)
def test_error_in_the_connector_during_the_read_keeps_the_unexpected_error_handling(
    error: Exception,
) -> None:
    graph = StoredAspectsGraph()
    graph.read_error = error
    source = _source(graph)
    _links_for_two_models(source)

    _run_step(source)

    assert [f.title for f in source.report.failures] == [UNEXPECTED_ERROR_TITLE]


@pytest.mark.parametrize("read_fails", [False, True])
def test_saved_time_moves_only_after_the_stored_links_are_read(
    read_fails: bool,
) -> None:
    graph = StoredAspectsGraph()
    if read_fails:
        graph.read_error = requests.exceptions.ConnectionError("DataHub is down")
    source = _source(graph)
    saved = MagicMock()

    with (
        patch.object(source.state_handler, "get_last_update_time", return_value=1),
        patch.object(source.state_handler, "update_resource_timestamp", saved),
    ):
        _run_step(source)

    assert saved.called is not read_fails


def test_a_full_write_with_no_tracked_links_keeps_the_stored_ones() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    jobs, used_by = ["urn:job:old"], ["urn:dj:old"]
    _store(
        graph,
        urns["model"],
        MLModelPropertiesClass(trainingJobs=jobs, downstreamJobs=used_by),
    )
    _store(
        graph,
        urns["group"],
        MLModelGroupPropertiesClass(trainingJobs=jobs, downstreamJobs=used_by),
    )

    written = _run(source)

    model = single_aspect(written[urns["model"]], MLModelPropertiesClass)
    group = single_aspect(written[urns["group"]], MLModelGroupPropertiesClass)
    stored = (["urn:job:old"], ["urn:dj:old"])
    assert (model.trainingJobs, model.downstreamJobs) == stored
    assert (group.trainingJobs, group.downstreamJobs) == stored


def test_merge_only_adds_model_training_data() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    _store(graph, urns["model"], _training_data("urn:ds:old"))

    written = _run(source)

    # With no dataset to add there is nothing to write, so the stored list stays.
    assert not aspects_of_type(written.get(urns["model"], []), TrainingDataClass)


def test_model_step_lists_every_version_before_first_write() -> None:
    source = _source(StoredAspectsGraph())
    extractor = source.model_extractor
    call_log: List[str] = []
    models = [gen_mock_model(num) for num in (1, 2, 3)]

    def list_versions(
        model: Any, *_args: object, **_kw: object
    ) -> List[LabelledVersion]:
        call_log.append("list_model_versions")
        return _labelled([gen_mock_model_version(model)])

    with (
        patch.object(extractor, "_list_models", return_value=models),
        patch(
            f"{_MODEL_MODULE}.list_labelled_model_versions", side_effect=list_versions
        ),
    ):
        for _ in extractor.get_model_workunits():
            call_log.append("write")

    assert call_log.count("list_model_versions") == 3
    last_listing = max(i for i, c in enumerate(call_log) if c == "list_model_versions")
    assert call_log.index("write") > last_listing


def test_a_saved_model_time_stops_the_listing_at_the_first_older_model() -> None:
    source = _source(StoredAspectsGraph())
    extractor = source.model_extractor
    newer, older = gen_mock_model(1), gen_mock_model(2)
    newer.gca_resource.update_time = MOCK_UPDATE_TIME + timedelta(days=1)
    saved = int((MOCK_UPDATE_TIME + timedelta(hours=1)).timestamp() * 1000)
    listed: List[str] = []

    def list_versions(
        model: Any, *_args: object, **_kw: object
    ) -> List[LabelledVersion]:
        listed.append(model.name)
        return _labelled([gen_mock_model_version(model)])

    # Newest first, as the model listing orders them.
    with (
        patch.object(extractor, "_list_models", return_value=[newer, older]),
        patch(
            f"{_MODEL_MODULE}.list_labelled_model_versions", side_effect=list_versions
        ),
        patch.object(source.state_handler, "get_last_update_time", return_value=saved),
    ):
        written = aspects_by_urn(list(extractor.get_model_workunits()))

    assert listed == [newer.name]
    assert _urns(source, 1)["model"] in written
    assert _urns(source, 2)["model"] not in written


def test_stored_aspects_read_in_one_batched_read() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    version = gen_mock_model_version(gen_mock_model(1))
    versions = [version._replace(version_id=str(n)) for n in range(1, 151)]
    other = (
        "urn:li:mlModel:(urn:li:dataPlatform:vertexai,proj-one.model.other_{n},PROD)"
    )
    tracker = source.model_usage_tracker
    for n in (1, 2):
        tracker.track_model_training_job(other.format(n=n), "urn:job:new")
    tracker.track_model_group_training_job(_urns(source, 2)["group"], "urn:job:new")

    _run(source, versions=versions)

    sizes: Dict[str, List[int]] = {}
    for entity_name, urns in graph.reads:
        sizes.setdefault(entity_name, []).append(len(urns))
    # 150 versions and 2 pending model versions; 1 group and 1 pending group.
    assert sizes == {"mlModel": [100, 52], "mlModelGroup": [2]}


def test_batched_read_missing_urn_treated_as_not_stored() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    stored, missing = _urns(source, 1), _urns(source, 2)
    _store(
        graph,
        stored["model"],
        MLModelPropertiesClass(name="kept", trainingJobs=["urn:job:old"]),
    )
    tracker = source.model_usage_tracker
    tracker.track_model_training_job(stored["model"], "urn:job:new")
    tracker.track_model_training_job(missing["model"], "urn:job:new")
    tracker.track_model_group_training_job(missing["group"], "urn:job:new")

    written = _run(source, listed=())

    # The reply omits requested URNs: those are skipped, the stored one merged.
    props = single_aspect(written[stored["model"]], MLModelPropertiesClass)
    assert props.trainingJobs == ["urn:job:old", "urn:job:new"]
    assert props.name == "kept"
    assert not set(missing.values()) & written.keys()
    assert source.report.lineage_only_writes_skipped == 2
    assert len(graph.reads) == 2  # one batched read per entity type
    assert LINEAGE_ONLY_WRITE_SKIPPED_TITLE in log_titles(source.report.infos)
    assert LINEAGE_ONLY_WRITE_SKIPPED_TITLE not in log_titles(source.report.warnings)
    # An omitted URN is not a failed read, and not a missing connection.
    assert STORED_MODEL_LINKS_NOT_READ_TITLE not in log_titles(source.report.warnings)
    assert STORED_MODEL_LINKS_NOT_READ_TITLE not in log_titles(source.report.infos)


def test_merge_links() -> None:
    assert merge_links(None, ["a", "a", "b"]) == ["a", "b"]
    assert merge_links(["a"], ["a", "b"]) == ["a", "b"]


@pytest.mark.parametrize(
    "exclude",
    [
        pytest.param(
            lambda config: setattr(
                config,
                "model_name_pattern",
                AllowDenyPattern(deny=["mock_prediction_model_2_display_name"]),
            ),
            id="model_name_pattern",
        ),
        pytest.param(lambda config: setattr(config, "max_models", 1), id="max_models"),
    ],
)
def test_a_model_the_recipe_excludes_is_neither_written_nor_read(
    exclude: Callable[[VertexAIConfig], None],
) -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    exclude(source.config)
    excluded = set(_urns(source, 2).values())

    written = _run(source, listed=(1, 2))

    assert set(_urns(source, 1).values()) <= written.keys()
    assert not excluded & written.keys()
    assert not excluded & {urn for _, batch in graph.reads for urn in batch}


_TASK_RUN = "urn:li:dataProcessInstance:proj-one.pipeline_task_run.step-a"
_EXECUTION = "urn:li:dataProcessInstance:proj-one.execution.exec-a"


def test_a_stored_task_run_link_is_dropped_once_and_other_links_stay() -> None:
    graph = StoredAspectsGraph()
    model = _urns(_source(graph))["model"]
    stored = MLModelPropertiesClass(
        name="kept",
        trainingJobs=["urn:job:old"],
        downstreamJobs=[_TASK_RUN, _EXECUTION],
    )
    _store(graph, model, stored)

    def run() -> Dict[str, List[_Aspect]]:
        source = _source(graph)
        source.model_usage_tracker.track_model_training_job(model, "urn:job:old")
        return _run(source, listed=())

    first = single_aspect(run()[model], MLModelPropertiesClass)
    assert (first.name, first.downstreamJobs) == ("kept", [_EXECUTION])
    _store(graph, model, first)
    assert model not in run()


def test_linked_version_written_nothing_stays_in_stale_state_with_its_group() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    _store(
        graph,
        urns["model"],
        MLModelPropertiesClass(
            name="kept",
            trainingJobs=["urn:job:old"],
            downstreamJobs=["urn:dj:old"],
            groups=[urns["group"]],
        ),
    )
    source.model_usage_tracker.track_model_training_job(urns["model"], "urn:job:old")
    carry = source.model_extractor._carry = MagicMock()

    written = _run(source, listed=())

    assert urns["model"] not in written
    carry.keep_urn.assert_called_once_with(urns["model"])
    carry.keep_model_group.assert_called_once_with(urns["group"])


def test_a_full_write_keeps_every_stored_training_data_entry() -> None:
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    _store(
        graph,
        urns["model"],
        TrainingDataClass(
            trainingData=[
                BaseDataClass(dataset="urn:ds:old", motivation="train"),
                BaseDataClass(dataset="urn:ds:old", motivation="test"),
            ]
        ),
    )
    # New first: without the merge the order flips, without the dedup old repeats.
    source.model_usage_tracker.track_model_training_data(urns["model"], "urn:ds:new")
    source.model_usage_tracker.track_model_training_data(urns["model"], "urn:ds:old")

    data = single_aspect(_run(source)[urns["model"]], TrainingDataClass)

    assert [(d.dataset, d.motivation) for d in data.trainingData] == [
        ("urn:ds:old", "train"),
        ("urn:ds:old", "test"),
        ("urn:ds:new", None),
    ]


def test_lineage_only_write_over_stored_duplicates_adds_nothing_so_is_not_made() -> (
    None
):
    graph = StoredAspectsGraph()
    source = _source(graph)
    urns = _urns(source)
    _store(
        graph,
        urns["model"],
        MLModelPropertiesClass(
            name="kept", trainingJobs=["urn:job:old", "urn:job:old"]
        ),
    )
    _store(
        graph,
        urns["group"],
        MLModelGroupPropertiesClass(
            name="kept",
            trainingJobs=["urn:job:old", "urn:job:old"],
            downstreamJobs=["urn:dj:old", "urn:dj:old"],
        ),
    )
    _store(graph, urns["model"], _training_data("urn:ds:old", "urn:ds:old"))
    tracker = source.model_usage_tracker
    tracker.track_model_training_job(urns["model"], "urn:job:old")
    tracker.track_model_group_training_job(urns["group"], "urn:job:old")
    tracker.track_model_training_data(urns["model"], "urn:ds:old")

    written = _run(source, listed=())

    assert not set(urns.values()) & written.keys()
    assert source.report.lineage_only_writes_skipped == 0
