from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Dict, FrozenSet, Iterable, List, Optional, Sequence, Set
from unittest.mock import MagicMock, patch

import google.cloud.aiplatform as aiplatform
import pytest
import requests
from google.api_core.exceptions import (
    GoogleAPICallError,
    PermissionDenied,
    ServiceUnavailable,
)
from google.cloud.aiplatform import PipelineJob
from google.cloud.aiplatform_v1.types import (
    ListPipelineJobsRequest,
    PipelineJob as PipelineJobProto,
)

from datahub.ingestion.run.pipeline import PipelineStatus
from datahub.ingestion.source.common.gcp_project_filter import GcpProject
from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_constants import (
    PIPELINES_NOT_CHECKED_TITLE,
    UNEXPECTED_ERROR,
    UNEXPECTED_ERROR_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_models import FlowRun
from datahub.ingestion.source.vertexai.vertexai_pipeline_extractor import (
    VertexAIPipelineExtractor,
    cover_steps,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAIPairState,
    pair_key,
)
from datahub.ingestion.source.vertexai.vertexai_utils import get_project_container
from tests.unit.vertexai.test_vertexai_checkpoint import (
    STALE_REMOVAL_JOB_ID,
    committed_stale_urns,
)
from tests.unit.vertexai.test_vertexai_failure_scope import _service_disabled
from tests.unit.vertexai.test_vertexai_window import (
    FLOW,
    NOW,
    OTHER_REGION,
    PRIOR_MILLIS,
    PROJECT,
    PROJECT_URN,
    REGION,
    STALE_URNS,
    FakeVertex,
    Reads,
    Result,
    ago,
    first_run,
    flow_urn,
    folder_urn,
    ingest,
    millis,
    pipeline_run,
    removal_off,
    run_name,
    save_states,
    step_urn,
    with_unreadable_name,
)

OTHER_PROJECT = "other-project"
OTHER_PROJECT_URN = get_project_container(
    project_id=OTHER_PROJECT, platform="vertexai", platform_instance=None, env="PROD"
).as_urn()
INNER = step_urn("outer.inner")
# The pipeline of STALE_URNS: its folder, itself and its step.
PIPELINE = {folder_urn(), flow_urn(), step_urn("outer")}
OLD = ago(days=30)


def urns_of(pipeline: str) -> Set[str]:
    return {folder_urn(pipeline), flow_urn(pipeline), step_urn("outer", pipeline)}


@dataclass
class Checked:
    """An ingestion and the entities that stale removal remembers after it."""

    result: Result
    kept: Set[str]

    @property
    def gone(self) -> Set[str]:
        return self.result.soft_deleted

    @property
    def asked(self) -> List[str]:
        return self.result.vertex.read

    @property
    def full_lists(self) -> int:
        return self.result.vertex.filters.count("")

    @property
    def report(self) -> VertexAISourceReport:
        report = self.result.pipeline.source.get_report()
        assert isinstance(report, VertexAISourceReport)
        return report

    def saved(self, region: str = REGION) -> Optional[Dict[str, List[str]]]:
        """Pipeline name to the ids of its saved runs."""
        runs = self.result.pair(region).saved_runs
        if runs is None:
            return None
        return {
            urn.split(",")[1]: [name.rsplit("/", 1)[-1] for name in names]
            for urn, names in runs.items()
        }


def check(tmp_path: Path, vertex: FakeVertex, **options: Any) -> Checked:
    result = ingest(tmp_path, vertex, **options)
    return Checked(result=result, kept=committed_stale_urns(tmp_path))


def saved_pair(
    runs: Dict[str, Sequence[str]], *, region: str = REGION, project: str = PROJECT
) -> VertexAIPairState:
    return VertexAIPairState(
        pipeline_time_millis=PRIOR_MILLIS,
        saved_runs={
            flow_urn(pipeline): [run_name(run_id, region, project) for run_id in ids]
            for pipeline, ids in runs.items()
        },
    )


def later(
    tmp_path: Path,
    vertex: FakeVertex,
    runs: Dict[str, Sequence[str]],
    *,
    stale: Iterable[str] = (),
    **options: Any,
) -> Checked:
    """An ingestion after one that saved `runs`, the run ids of each pipeline."""
    save_states(
        tmp_path,
        pairs={pair_key(PROJECT, REGION): saved_pair(runs)},
        stale_urns=[*STALE_URNS, *stale],
    )
    return check(tmp_path, vertex, **options)


def discovered(*projects: str, error: Optional[Exception] = None) -> Dict[str, Any]:
    """Options of an ingestion that searches for its projects."""
    return {
        "project_ids": [],
        "patches": [
            patch("datahub.ingestion.source.vertexai.vertexai.ProjectsClient"),
            patch(
                "datahub.ingestion.source.common.gcp_project_filter.iter_candidate_projects",
                MagicMock(
                    return_value=[GcpProject(id=p, name=p) for p in projects],
                    side_effect=error,
                ),
            ),
        ],
    }


def save_two_projects(tmp_path: Path, *stale: str) -> None:
    """The pipeline has a run in each project, and sits in the folder of PROJECT."""
    save_states(
        tmp_path,
        pairs={
            pair_key(PROJECT, REGION): saved_pair({FLOW: ["r1"]}),
            pair_key(OTHER_PROJECT, REGION): saved_pair(
                {FLOW: ["b1"]}, project=OTHER_PROJECT
            ),
        },
        stale_urns=[*STALE_URNS, OTHER_PROJECT_URN, *stale],
    )


def region_of(project: str) -> str:
    return f"projects/{project}/locations/{REGION}"


class FullListFails(FakeVertex):
    """Refuses each list without a filter, or only those of `project`."""

    def __init__(
        self,
        runs: Iterable[PipelineJobProto],
        error: GoogleAPICallError,
        project: str = "",
    ) -> None:
        super().__init__(runs)
        self.error = error
        self.project = project

    def _page(self, request: ListPipelineJobsRequest, **options: Any) -> Any:
        page = super()._page(request, **options)
        if not request.filter and self.project in request.parent:
            raise self.error
        return page


def without_compiled_name(run: PipelineJobProto) -> PipelineJobProto:
    run.pipeline_spec = {"root": {}}
    run.display_name = "renamed"
    return run


def with_unreadable_steps(run: PipelineJobProto) -> PipelineJobProto:
    run.pipeline_spec = {"pipelineInfo": {"name": FLOW}, "root": {"dag": "x"}}
    return run


def test_pipeline_whose_saved_run_exists_stays(tmp_path: Path) -> None:
    checked = later(tmp_path, FakeVertex([pipeline_run("r1", OLD)]), {FLOW: ["r1"]})
    assert checked.kept >= PIPELINE
    assert checked.gone == set()
    assert (checked.asked, checked.full_lists) == (["r1"], 0)
    assert checked.saved() == {FLOW: ["r1"]}
    assert checked.report.pipelines_checked_by_name == 1
    # The check itself writes nothing.
    assert (checked.result.written_runs, checked.result.pages) == (set(), [])
    assert checked.result.saved_millis == PRIOR_MILLIS


def test_pipeline_without_a_step_in_datahub_stays(tmp_path: Path) -> None:
    runs = [pipeline_run("r1", OLD), pipeline_run("b1", OLD, pipeline="pipe-b")]
    names: Dict[str, Sequence[str]] = {FLOW: ["r1"], "pipe-b": ["b1"]}
    checked = later(tmp_path, FakeVertex(runs), names, stale=[flow_urn("pipe-b")])
    assert checked.gone == set()


def test_step_only_an_older_saved_run_shows_stays(tmp_path: Path) -> None:
    runs = [pipeline_run("r2", OLD), pipeline_run("r1", ago(days=40), nested=True)]
    checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r2", "r1"]}, stale=[INNER])
    assert checked.kept >= {*PIPELINE, INNER}
    assert (checked.asked, checked.full_lists) == (["r2", "r1"], 0)
    assert checked.saved() == {FLOW: ["r2", "r1"]}


def test_saved_runs_are_asked_only_until_every_step_is_shown(tmp_path: Path) -> None:
    runs = [pipeline_run("r2", OLD), pipeline_run("r1", ago(days=40), nested=True)]
    checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r2", "r1"]})
    assert checked.kept >= PIPELINE
    assert (checked.asked, checked.full_lists) == (["r2"], 0)


def test_step_of_a_pipeline_read_today_is_checked_too(tmp_path: Path) -> None:
    runs = [
        pipeline_run("r2", ago(hours=1)),
        pipeline_run("r1", ago(days=40), nested=True),
    ]
    checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r1"]}, stale=[INNER])
    assert checked.kept >= {*PIPELINE, INNER}
    assert (checked.asked, checked.full_lists) == (["r2", "r1"], 0)
    assert checked.saved() == {FLOW: ["r2", "r1"]}


def test_pipeline_whose_every_run_was_deleted_leaves(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("b1", OLD, pipeline="pipe-b")])
    checked = later(
        tmp_path,
        vertex,
        {FLOW: ["r1"], "pipe-b": ["b1"]},
        stale=urns_of("pipe-b"),
    )
    assert checked.gone == PIPELINE
    assert checked.kept >= urns_of("pipe-b")
    assert checked.full_lists == checked.report.pipeline_lists_after_missing_run == 1
    assert checked.saved() == {"pipe-b": ["b1"]}


def test_pipeline_with_a_deleted_saved_run_and_another_run_stays(
    tmp_path: Path,
) -> None:
    vertex = FakeVertex([pipeline_run("r0", ago(days=50))])
    checked = later(tmp_path, vertex, {FLOW: ["r1"]})
    assert checked.kept >= PIPELINE
    assert (checked.asked, checked.full_lists) == (["r1"], 1)
    assert checked.saved() == {FLOW: ["r0"]}


@pytest.mark.parametrize(
    "error",
    [PermissionDenied("x"), ServiceUnavailable("x")],
    ids=["refused", "stopped"],
)
def test_unreadable_saved_run_goes_to_the_list(
    error: GoogleAPICallError, tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex(
        [pipeline_run("r1", OLD), pipeline_run("b1", OLD, pipeline="pipe-b")]
    )
    vertex.get_errors = {run_name("r1"): error, run_name("b1"): error}
    checked = later(
        tmp_path,
        vertex,
        {FLOW: ["r1"], "pipe-b": ["b1"], "pipe-c": ["c1"]},
        stale=[*urns_of("pipe-b"), *urns_of("pipe-c")],
    )
    assert checked.kept >= PIPELINE | urns_of("pipe-b")
    assert checked.gone == urns_of("pipe-c")
    assert checked.full_lists == 1
    assert PROJECT in checked.report.lost_reads


@pytest.mark.parametrize("still_used", [True, False])
def test_step_no_asked_run_shows_goes_to_the_list(
    still_used: bool, tmp_path: Path
) -> None:
    runs = [
        pipeline_run("r1", OLD),
        pipeline_run("r0", ago(days=50), nested=still_used),
    ]
    checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r1"]}, stale=[INNER])
    assert checked.gone == (set() if still_used else {INNER})
    assert checked.kept >= PIPELINE
    assert checked.full_lists == 1
    assert checked.saved() == {FLOW: ["r1", "r0"] if still_used else ["r1"]}


@pytest.mark.parametrize(
    "vertex, loss",
    [
        (FullListFails([], ServiceUnavailable("x")), "temporary"),
        (FullListFails([], PermissionDenied("x")), "lasting"),
        (FakeVertex([without_compiled_name(pipeline_run("r0", OLD))]), "lasting"),
    ],
    ids=["temporary", "refused", "no_run_has_a_compiled_name"],
)
def test_lost_list_removes_nothing_and_keeps_saved_names(
    vertex: FakeVertex, loss: str, tmp_path: Path, retries_run_out: None
) -> None:
    checked = later(
        tmp_path, vertex, {FLOW: ["r1"], "pipe-b": ["b1"]}, stale=urns_of("pipe-b")
    )
    assert checked.gone == set()
    assert checked.kept >= PIPELINE | urns_of("pipe-b")
    assert checked.saved() == {FLOW: ["r1"], "pipe-b": ["b1"]}
    assert PIPELINES_NOT_CHECKED_TITLE in checked.result.warning_titles
    assert [
        lost.endswith(f"loss={loss}") for lost in checked.report.lost_reads[PROJECT]
    ] == [True]
    assert not checked.report.failures


def test_names_stay_when_neither_a_run_nor_the_list_can_be_read(
    tmp_path: Path,
) -> None:
    runs = [pipeline_run("r2", OLD), pipeline_run("r1", ago(days=40), nested=True)]
    vertex = FullListFails(runs, PermissionDenied("x"))
    vertex.get_errors[run_name("r1")] = PermissionDenied("x")
    checked = later(tmp_path, vertex, {FLOW: ["r2", "r1"]}, stale=[INNER])
    assert checked.kept >= {*PIPELINE, INNER}
    assert checked.saved() == {FLOW: ["r2", "r1"]}


def test_one_compiled_name_makes_a_list_trusted(tmp_path: Path) -> None:
    runs = [
        without_compiled_name(pipeline_run("x1", OLD)),
        pipeline_run("b1", OLD, pipeline="pipe-b"),
    ]
    checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r1"]})
    assert checked.gone == PIPELINE
    assert checked.saved() == {"renamed": ["x1"], "pipe-b": ["b1"]}


def test_listed_run_without_a_pipeline_urn_keeps_every_pipeline(tmp_path: Path) -> None:
    stable_id = VertexAIPipelineExtractor._get_stable_pipeline_id

    def fails_on_x1(extractor: VertexAIPipelineExtractor, run: PipelineJob) -> str:
        if run.name == "x1":
            raise RuntimeError("boom")
        return stable_id(extractor, run)

    runs = [pipeline_run("x1", OLD), pipeline_run("b1", OLD, pipeline="pipe-b")]
    with patch.object(
        VertexAIPipelineExtractor, "_get_stable_pipeline_id", new=fails_on_x1
    ):
        checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r1"]})
    assert checked.full_lists == 1
    assert checked.gone == set()
    assert checked.saved() == {"pipe-b": ["b1"]}


@pytest.mark.parametrize("bad_age", [29, 31], ids=["listed_first", "listed_last"])
def test_listed_run_with_an_unreadable_spec_keeps_every_pipeline(
    bad_age: int, tmp_path: Path
) -> None:
    bad = with_unreadable_name(pipeline_run("x1", ago(days=bad_age)))
    runs = [bad, pipeline_run("b1", OLD, pipeline="pipe-b")]
    checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r1"]})
    assert checked.full_lists == 1
    assert checked.gone == set()
    assert checked.kept >= PIPELINE


@pytest.mark.parametrize("switch", [True, False])
def test_pipeline_that_only_the_runs_own_read_names_stays(
    switch: bool, tmp_path: Path
) -> None:
    named = pipeline_run("r1", ago(days=3))
    other = pipeline_run("b1", ago(hours=6), pipeline="pipe-b")
    # Not saved: the own read of the newer run shows the same step.
    older = pipeline_run("r0", ago(days=4))
    listed = without_compiled_name(pipeline_run("r1", ago(days=3)))
    vertex = FakeVertex([listed, older, other])
    vertex.single_reads[named.name] = named
    first = check(tmp_path, vertex, skip_unchanged_runs=switch)
    assert first.saved() == {FLOW: ["r1"], "pipe-b": ["b1"]}
    second = check(tmp_path, FakeVertex([named, other], now=NOW + timedelta(days=1)))
    assert second.gone == set()


def test_first_list_without_compiled_names_removes_nothing_on_later_runs(
    tmp_path: Path,
) -> None:
    runs = [without_compiled_name(pipeline_run("r0", ago(hours=1)))]
    save_states(tmp_path, stale_urns=STALE_URNS)
    first = check(tmp_path, FakeVertex(runs))
    assert first.saved() is None
    # The list that proves nothing is not made a second time.
    assert (first.full_lists, first.report.pipeline_lists_after_missing_run) == (1, 0)
    second = check(tmp_path, FakeVertex(runs, now=NOW + timedelta(days=1)))
    assert first.gone == second.gone == set()
    assert second.kept >= PIPELINE

    named = FakeVertex(
        [pipeline_run("b1", OLD, pipeline="pipe-b")], now=NOW + timedelta(days=2)
    )
    third = check(tmp_path, named)
    assert third.gone >= PIPELINE
    assert third.saved() == {"pipe-b": ["b1"]}


def test_run_with_unreadable_steps_keeps_only_its_own_pipeline(tmp_path: Path) -> None:
    vertex = FakeVertex(
        [
            with_unreadable_steps(pipeline_run("r0", OLD)),
            pipeline_run("b1", OLD, pipeline="pipe-b"),
        ]
    )
    names: Dict[str, Sequence[str]] = {FLOW: ["r1"], "pipe-b": ["b1"], "pipe-c": ["c1"]}
    stale = {INNER, *urns_of("pipe-b"), *urns_of("pipe-c")}
    first = later(tmp_path, vertex, names, stale=stale)
    assert first.gone == urns_of("pipe-c")
    assert first.kept >= {*PIPELINE, INNER}

    second = check(tmp_path, FakeVertex(vertex.runs.values()))
    assert second.gone == set()
    assert second.kept >= {*PIPELINE, INNER}
    assert second.full_lists == 0


def test_first_run_after_an_upgrade_removes_deleted_pipelines_from_its_one_list(
    tmp_path: Path,
) -> None:
    save_states(tmp_path, stale_urns=[*STALE_URNS, *urns_of("pipe-b")])
    runs = [pipeline_run("r0", ago(days=40)), pipeline_run("r1", OLD)]
    checked = check(tmp_path, FakeVertex(runs))
    assert checked.gone == urns_of("pipe-b")
    assert checked.kept >= PIPELINE
    assert (checked.asked, checked.full_lists) == (["r1"], 1)
    assert checked.saved() == {FLOW: ["r1"]}


def test_run_with_another_lost_read_still_removes_deleted_pipelines(
    tmp_path: Path,
) -> None:
    lost = Reads({aiplatform.Model: ServiceUnavailable("x")})
    checked = later(
        tmp_path, FakeVertex([]), {FLOW: ["r1"]}, listing=lost, include_models=True
    )
    assert checked.gone >= {flow_urn(), step_urn("outer")}


def test_run_with_another_lost_read_keeps_live_pipelines(tmp_path: Path) -> None:
    lost = Reads({aiplatform.Model: ServiceUnavailable("x")})
    vertex = FakeVertex([pipeline_run("r1", OLD)])
    checked = later(tmp_path, vertex, {FLOW: ["r1"]}, listing=lost, include_models=True)
    assert checked.gone & PIPELINE == set()
    assert checked.asked == ["r1"]


def test_failed_run_removes_nothing_so_it_asks_nothing(tmp_path: Path) -> None:
    lost = Reads({aiplatform.Model: PermissionDenied("x")})
    checked = later(
        tmp_path, FakeVertex([]), {FLOW: ["r1"]}, listing=lost, include_models=True
    )
    assert checked.report.failures
    assert checked.kept >= PIPELINE
    assert (checked.asked, checked.full_lists) == ([], 0)


def test_failed_run_keeps_the_names_of_what_it_did_not_see(tmp_path: Path) -> None:
    lost = Reads({aiplatform.Model: PermissionDenied("x")})
    runs = [
        pipeline_run("r2", ago(hours=1)),
        pipeline_run("r1", ago(days=40), nested=True),
    ]
    checked = later(
        tmp_path,
        FakeVertex(runs),
        {FLOW: ["r1"]},
        stale=[INNER],
        listing=lost,
        include_models=True,
    )
    assert checked.report.failures
    assert checked.saved() == {FLOW: ["r1"]}


def test_nothing_is_asked_when_a_lost_list_keeps_every_pipeline(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex([])
    vertex.list_errors[OTHER_REGION] = ServiceUnavailable("x")
    prior = {
        pair_key(PROJECT, REGION): saved_pair({FLOW: ["r1"]}),
        pair_key(PROJECT, OTHER_REGION): saved_pair({}, region=OTHER_REGION),
    }
    save_states(tmp_path, pairs=prior, stale_urns=STALE_URNS)
    checked = check(tmp_path, vertex, regions=[REGION, OTHER_REGION])
    assert checked.kept >= PIPELINE
    assert checked.asked == []
    assert checked.result.state is not None
    left = checked.result.state.pairs
    # Only the region that answered has a window to go back to.
    assert left[pair_key(PROJECT, REGION)].pipeline_window is not None
    left[pair_key(PROJECT, REGION)].pipeline_window = None
    assert left == prior


def test_lost_list_of_a_new_project_does_not_stop_the_check(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex([pipeline_run("r1", OLD)])
    vertex.list_errors[region_of(OTHER_PROJECT)] = ServiceUnavailable("x")
    checked = later(
        tmp_path,
        vertex,
        {FLOW: ["r1"], "pipe-b": ["b1"]},
        stale=urns_of("pipe-b"),
        project_ids=[PROJECT, OTHER_PROJECT],
        # Without a kind that is read, the project and so the ingestion fail.
        include_training_jobs=True,
    )
    assert checked.kept >= PIPELINE
    assert checked.gone == urns_of("pipe-b")


@pytest.mark.parametrize("deleted_in", [REGION, OTHER_REGION])
def test_pipeline_in_two_regions_stays_while_one_still_shows_it(
    deleted_in: str, tmp_path: Path
) -> None:
    left = OTHER_REGION if deleted_in == REGION else REGION
    save_states(
        tmp_path,
        pairs={
            pair_key(PROJECT, region): saved_pair({FLOW: ["r1"]}, region=region)
            for region in (REGION, OTHER_REGION)
        },
        stale_urns=STALE_URNS,
    )
    checked = check(
        tmp_path,
        FakeVertex([pipeline_run("r1", OLD, region=left)]),
        regions=[REGION, OTHER_REGION],
    )
    assert checked.gone == set()
    assert checked.full_lists == 0


def test_region_read_first_is_listed_at_its_own_endpoint(tmp_path: Path) -> None:
    save_states(
        tmp_path,
        pairs={
            pair_key(PROJECT, REGION): saved_pair({FLOW: ["r1"]}),
            pair_key(PROJECT, OTHER_REGION): saved_pair({}),
        },
        stale_urns=STALE_URNS,
    )
    vertex = FakeVertex([pipeline_run("r0", OLD)])
    checked = check(tmp_path, vertex, regions=[REGION, OTHER_REGION])
    assert checked.gone == set()
    # The other region's saved names say that it has no pipeline.
    assert [
        request.parent.rsplit("/", 1)[-1]
        for request in vertex.list_requests
        if not request.filter
    ] == [REGION]


def test_pipeline_in_two_projects_keeps_the_folder_it_was_written_into(
    tmp_path: Path,
) -> None:
    save_states(
        tmp_path,
        pairs={
            pair_key(project, REGION): saved_pair({FLOW: ["r1"]}, project=project)
            for project in (PROJECT, OTHER_PROJECT)
        },
        stale_urns=[*STALE_URNS, OTHER_PROJECT_URN],
    )
    checked = check(
        tmp_path,
        FakeVertex([pipeline_run("r1", OLD, project=OTHER_PROJECT)]),
        project_ids=[PROJECT, OTHER_PROJECT],
    )
    assert checked.gone == set()
    assert checked.kept >= PIPELINE
    assert checked.full_lists == 0


@pytest.mark.parametrize("lost_in", ["window", "check"])
def test_pipeline_only_a_refused_project_may_still_run_stays(
    lost_in: str, tmp_path: Path
) -> None:
    save_two_projects(tmp_path, *urns_of("pipe-b"))
    vertex = FullListFails(
        [pipeline_run("b1", OLD, project=OTHER_PROJECT)],
        PermissionDenied("x"),
        project=OTHER_PROJECT,
    )
    if lost_in == "window":
        vertex.list_errors[region_of(OTHER_PROJECT)] = PermissionDenied("x")
    else:
        vertex.get_errors[run_name("b1", project=OTHER_PROJECT)] = PermissionDenied("x")
    checked = check(tmp_path, vertex, **discovered(PROJECT, OTHER_PROJECT))
    assert not checked.report.failures
    assert checked.kept >= PIPELINE
    # No project may still have a run of this one.
    assert checked.gone == urns_of("pipe-b")


def test_refused_project_does_not_keep_the_names_of_an_earlier_recipe(
    tmp_path: Path,
) -> None:
    save_two_projects(tmp_path)
    vertex = FakeVertex([])
    vertex.list_errors[region_of(OTHER_PROJECT)] = PermissionDenied("x")
    checked = check(
        tmp_path,
        vertex,
        platform_instance="new",
        **discovered(PROJECT, OTHER_PROJECT),
    )
    assert checked.gone >= PIPELINE


def test_refused_project_does_not_make_another_list_every_run(tmp_path: Path) -> None:
    save_two_projects(tmp_path, INNER)
    vertex = FakeVertex([pipeline_run("b1", OLD, project=OTHER_PROJECT)])
    vertex.list_errors[region_of(PROJECT)] = PermissionDenied("x")
    checked = check(tmp_path, vertex, **discovered(PROJECT, OTHER_PROJECT))
    assert checked.kept >= {*PIPELINE, INNER}
    assert (checked.asked, checked.full_lists) == ([], 0)


def test_lost_read_by_name_is_reported_for_its_own_project(tmp_path: Path) -> None:
    save_two_projects(tmp_path)
    vertex = FakeVertex([pipeline_run("b1", OLD, project=OTHER_PROJECT)])
    vertex.get_errors[run_name("r1")] = PermissionDenied("x")
    checked = check(tmp_path, vertex, project_ids=[PROJECT, OTHER_PROJECT])
    assert checked.gone == set()
    assert set(checked.report.lost_reads) == {PROJECT}


def test_pipeline_of_a_project_out_of_scope_leaves(tmp_path: Path) -> None:
    gone = {
        OTHER_PROJECT_URN,
        folder_urn("pipe-b", OTHER_PROJECT),
        flow_urn("pipe-b"),
        step_urn("outer", "pipe-b"),
    }
    save_states(
        tmp_path,
        pairs={
            pair_key(PROJECT, REGION): saved_pair({FLOW: ["r1"]}),
            pair_key(PROJECT, OTHER_REGION): saved_pair({}, region=OTHER_REGION),
            pair_key(OTHER_PROJECT, REGION): saved_pair(
                {"pipe-b": ["b1"]}, project=OTHER_PROJECT
            ),
        },
        stale_urns=[*STALE_URNS, *gone],
    )
    vertex = FakeVertex(
        [
            pipeline_run("r1", OLD),
            pipeline_run("b1", OLD, pipeline="pipe-b", project=OTHER_PROJECT),
        ]
    )
    checked = check(tmp_path, vertex)
    assert checked.gone >= gone
    assert checked.kept >= PIPELINE
    assert (checked.asked, checked.full_lists) == (["r1"], 0)
    assert checked.result.state is not None
    assert set(checked.result.state.pairs) == {pair_key(PROJECT, REGION)}


def test_project_whose_regions_are_unknown_keeps_its_saved_state(
    tmp_path: Path,
) -> None:
    prior = {pair_key(PROJECT, REGION): saved_pair({FLOW: ["r1"]})}
    save_states(tmp_path, pairs=prior, stale_urns=STALE_URNS)
    checked = check(
        tmp_path,
        FakeVertex([]),
        patches=[
            patch.object(
                VertexAISource, "_resolve_project_regions", return_value={PROJECT: []}
            )
        ],
    )
    assert checked.gone == set()
    assert checked.result.state is not None
    assert checked.result.state.pairs == prior


@pytest.mark.parametrize(
    "search",
    [
        discovered(error=ServiceUnavailable("x")),
        {**discovered(), "project_labels": ["team:a"]},
    ],
    ids=["failed", "nothing_found"],
)
def test_project_search_without_a_result_keeps_the_saved_state(
    search: Dict[str, Any], tmp_path: Path
) -> None:
    prior = {pair_key(PROJECT, REGION): saved_pair({FLOW: ["r1"]})}
    save_states(tmp_path, pairs=prior, stale_urns=STALE_URNS)
    runs = [pipeline_run("r1", OLD), pipeline_run("r2", NOW + timedelta(days=1))]
    empty = check(tmp_path, FakeVertex(runs), **search)
    assert empty.gone == set()
    assert empty.result.state is not None
    assert empty.result.state.pairs == prior

    # The run that ended soon after that ingestion is still read.
    weekly = FakeVertex(runs, now=NOW + timedelta(days=14))
    assert check(tmp_path, weekly, **discovered(PROJECT)).result.written_runs == {"r2"}


@pytest.mark.parametrize(
    "projects", [{}, discovered(PROJECT)], ids=["listed", "discovered"]
)
def test_failed_read_of_the_stale_state_does_not_stop_the_run(
    projects: Dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    errors = [requests.exceptions.ConnectionError("x")]

    def fail_first_read(source: VertexAISource) -> None:
        provider = source.state_provider
        read = provider.get_last_checkpoint

        def get_last_checkpoint(job_id: Any, state_class: Any) -> Any:
            if job_id == STALE_REMOVAL_JOB_ID and errors:
                raise errors.pop()
            return read(job_id, state_class)

        monkeypatch.setattr(provider, "get_last_checkpoint", get_last_checkpoint)

    checked = later(
        tmp_path,
        FakeVertex([pipeline_run("r1", OLD)]),
        {FLOW: ["r1"]},
        on_source=fail_first_read,
        **projects,
    )
    assert not errors
    assert checked.result.pipeline.final_status is PipelineStatus.COMPLETED
    assert checked.gone == set()
    assert checked.kept >= PIPELINE
    assert checked.saved() == {FLOW: ["r1"]}


def test_failed_region_discovery_keeps_the_saved_state_of_other_regions(
    tmp_path: Path,
) -> None:
    other = saved_pair({FLOW: ["r1"]}, region=OTHER_REGION)
    save_states(
        tmp_path,
        pairs={
            pair_key(PROJECT, REGION): saved_pair({}),
            pair_key(PROJECT, OTHER_REGION): other,
        },
        stale_urns=STALE_URNS,
    )
    checked = check(
        tmp_path,
        FakeVertex([]),
        discover_regions=True,
        patches=[
            patch.object(
                VertexAISource, "_list_locations", side_effect=ServiceUnavailable("x")
            )
        ],
    )
    assert checked.result.pair(OTHER_REGION) == other
    assert checked.gone == set()


def test_saved_run_read_in_the_window_is_not_read_again(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("r1", ago(hours=1))])
    checked = later(tmp_path, vertex, {FLOW: ["r1"]}, stale=[INNER])
    assert checked.gone == {INNER}
    assert (checked.asked, checked.full_lists) == (["r1"], 1)


def test_pipeline_kept_after_a_stop_is_not_asked(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex([pipeline_run("r2", ago(hours=1)), pipeline_run("r1", OLD)])
    vertex.get_errors[run_name("r2")] = ServiceUnavailable("x")
    checked = later(tmp_path, vertex, {FLOW: ["r1"]}, stale=[INNER])
    assert checked.kept >= {*PIPELINE, INNER}
    assert checked.full_lists == 0
    assert checked.report.pipelines_checked_by_name == 0


def test_nothing_is_asked_when_stale_removal_is_off(tmp_path: Path) -> None:
    checked = later(
        tmp_path,
        FakeVertex([]),
        {FLOW: ["r1"]},
        stateful_ingestion=removal_off(tmp_path),
    )
    assert (checked.asked, checked.full_lists) == ([], 0)
    assert checked.saved() == {FLOW: ["r1"]}


def test_pipelines_leave_when_their_switch_is_turned_off(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("r1", OLD)])
    checked = later(tmp_path, vertex, {FLOW: ["r1"]}, include_pipelines=False)
    assert checked.gone >= PIPELINE
    assert vertex.list_requests == []


def test_region_is_listed_at_most_once(tmp_path: Path) -> None:
    pipelines = ["pipe-b", "pipe-c"]
    vertex = FakeVertex([])
    checked = later(
        tmp_path,
        vertex,
        {FLOW: ["r1"], "pipe-b": ["b1"], "pipe-c": ["c1"]},
        stale=[urn for pipeline in pipelines for urn in urns_of(pipeline)],
    )
    assert checked.gone == PIPELINE | urns_of("pipe-b") | urns_of("pipe-c")
    assert sorted(checked.asked) == ["b1", "c1", "r1"]
    assert checked.full_lists == 1
    assert checked.saved() == {}


def flow_run(name: str, steps: FrozenSet[str], flow: str = "f") -> FlowRun:
    return FlowRun(
        name=name, create_millis=int(name[1:]), flow_urn=flow, step_urns=steps
    )


def test_cover_steps_keeps_the_newest_runs_that_show_every_step() -> None:
    a, b = frozenset("a"), frozenset("ab")
    runs = [
        flow_run("r5", frozenset(), flow="no-steps"),
        flow_run("r4", frozenset(), flow="no-steps"),
        flow_run("r3", a),
        flow_run("r2", a),
        flow_run("r1", b),
        flow_run("r0", b),
    ]
    covering = cover_steps(runs)
    assert {flow: [run.name for run in kept] for flow, kept in covering.items()} == {
        "f": ["r3", "r1"],
        "no-steps": ["r5"],
    }


def test_saved_name_is_the_run_created_last_not_the_one_changed_last(
    tmp_path: Path,
) -> None:
    runs = [
        pipeline_run("early", ago(hours=1), created=ago(hours=9)),
        pipeline_run("late", ago(hours=5), created=ago(hours=6)),
    ]
    checked = later(tmp_path, FakeVertex(runs), {FLOW: ["r0"]})
    assert checked.saved() == {FLOW: ["late"]}


def test_pipeline_of_a_run_that_changes_while_pages_are_read_stays(
    tmp_path: Path,
) -> None:
    only_run = pipeline_run("r1", ago(days=20), state="PIPELINE_STATE_RUNNING")
    ended = pipeline_run("r1", NOW + timedelta(minutes=1), created=ago(days=20))
    vertex = FakeVertex(
        [pipeline_run("b1", ago(days=16), pipeline="pipe-b"), only_run],
        page_size=1,
        page_minutes=2,
        changes=[(NOW + timedelta(minutes=1), ended)],
    )
    result = first_run(tmp_path, vertex, earlier_state=True)
    assert result.soft_deleted == set()


def test_held_first_run_saves_its_run_names(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex(
        [
            pipeline_run("r2", ago(days=40), state="PIPELINE_STATE_RUNNING"),
            pipeline_run("b1", OLD, pipeline="pipe-b"),
        ]
    )
    vertex.get_errors[run_name("r2")] = ServiceUnavailable("x")
    save_states(tmp_path, stale_urns=[*STALE_URNS, *urns_of("pipe-b")])
    checked = check(tmp_path, vertex)
    assert checked.result.saved_millis is None
    assert checked.gone == set()
    assert checked.saved() == {FLOW: ["r2"], "pipe-b": ["b1"]}


def test_later_full_list_does_not_move_the_saved_time(tmp_path: Path) -> None:
    changed = ago(hours=1)
    vertex = FakeVertex(
        [pipeline_run("b1", changed, pipeline="pipe-b")],
        page_minutes=40,
        changes=[
            (
                NOW + timedelta(minutes=30),
                pipeline_run("c1", NOW + timedelta(minutes=30), pipeline="pipe-c"),
            )
        ],
    )
    checked = later(tmp_path, vertex, {FLOW: ["r1"]})
    assert checked.full_lists == 1
    assert checked.result.saved_millis == millis(changed)
    # The next ingestion reads the run that only the full list has shown.
    second = check(tmp_path, FakeVertex(vertex.runs.values(), now=NOW + timedelta(1)))
    assert "c1" in second.result.written_runs


@pytest.mark.parametrize("threshold", [100, 75])
@pytest.mark.parametrize(
    "changed", [{"platform_instance": "new"}, {"env": "DEV"}], ids=["instance", "env"]
)
def test_names_of_an_earlier_recipe_are_not_kept_or_asked_for_again(
    changed: Dict[str, str], threshold: int, tmp_path: Path
) -> None:
    runs = [pipeline_run("r1", OLD), pipeline_run("b1", OLD, pipeline="pipe-b")]
    options: Dict[str, Any] = {
        **changed,
        "stateful_ingestion": {
            **removal_off(tmp_path),
            "remove_stale_metadata": True,
            "fail_safe_threshold": threshold,
        },
    }
    first = later(
        tmp_path,
        FakeVertex(runs),
        {FLOW: ["r1"], "pipe-b": ["b1"]},
        stale=urns_of("pipe-b"),
        **options,
    )
    old = {
        urn for name in (FLOW, "pipe-b") for urn in urns_of(name) - {folder_urn(name)}
    }
    # Above the threshold the framework removes nothing and copies the old state.
    assert first.gone >= old if threshold == 100 else first.gone == set()
    names = first.result.pair().saved_runs
    assert names is not None and len(names) == 2
    assert not old & names.keys()

    second = check(tmp_path, FakeVertex(runs, now=NOW + timedelta(days=1)), **options)
    assert (second.asked, second.full_lists) == ([], 0)
    assert second.result.pair().saved_runs == names


def test_old_folder_leaves_when_its_name_changes(tmp_path: Path) -> None:
    checked = later(
        tmp_path,
        FakeVertex([pipeline_run("r1", OLD)]),
        {FLOW: ["r1"]},
        platform_instance="new",
    )
    assert checked.gone >= {*PIPELINE, PROJECT_URN}


def test_api_turned_off_during_the_check_keeps_every_pipeline(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("b1", ago(hours=1), pipeline="pipe-b")])
    vertex.get_errors[run_name("r1")] = _service_disabled()
    checked = later(tmp_path, vertex, {FLOW: ["r1"]})
    assert checked.gone == set()
    assert checked.full_lists == 0
    assert checked.saved() == {FLOW: ["r1"], "pipe-b": ["b1"]}
    assert PIPELINES_NOT_CHECKED_TITLE in checked.result.warning_titles


def test_error_of_the_connector_in_the_check_keeps_every_pipeline(
    tmp_path: Path,
) -> None:
    with patch.object(
        VertexAIPipelineExtractor, "find_run", side_effect=TypeError("bug")
    ):
        checked = later(tmp_path, FakeVertex([]), {FLOW: ["r1"]})
    assert checked.gone == set()
    assert checked.result.state is not None
    assert (UNEXPECTED_ERROR_TITLE, UNEXPECTED_ERROR) in [
        (warning.title, warning.message) for warning in checked.report.warnings
    ]


def test_switch_off_checks_no_pipeline_and_saves_run_names(tmp_path: Path) -> None:
    runs = [pipeline_run("b1", OLD, pipeline="pipe-b")]
    checked = later(
        tmp_path, FakeVertex(runs), {FLOW: ["r1"]}, skip_unchanged_runs=False
    )
    assert (checked.asked, checked.full_lists) == (["b1"], 1)
    assert checked.report.pipelines_checked_by_name == 0
    # As on any full read, stale removal alone takes the pipeline with no run left.
    assert checked.gone == PIPELINE
    assert checked.saved() == {"pipe-b": ["b1"]}

    switched_on = check(tmp_path, FakeVertex(runs))
    assert (switched_on.asked, switched_on.full_lists) == (["b1"], 0)
    assert switched_on.gone == set()
    assert switched_on.kept >= urns_of("pipe-b")


def test_switch_off_list_without_compiled_names_still_removes(tmp_path: Path) -> None:
    runs = [without_compiled_name(pipeline_run("b1", OLD))]
    checked = later(
        tmp_path, FakeVertex(runs), {FLOW: ["r1"]}, skip_unchanged_runs=False
    )
    assert checked.gone >= PIPELINE
    assert list(checked.report.warnings) == []
