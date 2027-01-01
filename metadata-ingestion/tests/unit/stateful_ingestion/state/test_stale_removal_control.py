import functools
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Union

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.control_workunit import (
    ControlWorkUnit,
    StaleRemovalControl,
    StaleRemovalForceKeep,
    StaleRemovalKeepPrevious,
    apply_processors,
    consumes_control,
)
from datahub.ingestion.api.source import MetadataWorkUnitProcessor
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
    auto_stale_entity_removal,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulIngestionSourceBase,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.metadata.schema_classes import StatusClass
from datahub.utilities.urns.urn import Urn

Item = Union[MetadataWorkUnit, ControlWorkUnit]


def _urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:postgres,{name},PROD)"


def _emit(name: str) -> MetadataWorkUnit:
    return MetadataChangeProposalWrapper(
        entityUrn=_urn(name), aspect=StatusClass(removed=False)
    ).as_workunit()


class _Config(StatefulIngestionConfigBase):
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None
    convert_urns_to_lowercase: bool = False


@dataclass(kw_only=True)
class _UnknownStaleRemovalControl(StaleRemovalControl):
    """A kind added to the family that the stage was not taught."""


class _OldHandler(StaleEntityRemovalHandler):
    """Overrides the method with the signature it had before keeps existed."""

    def gen_removed_entity_workunits(  # type: ignore[override]
        self,
    ) -> Iterable[MetadataWorkUnit]:
        yield from super().gen_removed_entity_workunits()


class _Source(StatefulIngestionSourceBase):
    """Yields whatever the test set for this run."""

    platform = "postgres"
    items: Callable[[], Iterable[Item]] = staticmethod(lambda: [])
    profiled: List[str] = []
    wire_by_hand = False
    without_stage = False
    handler_class = StaleEntityRemovalHandler

    def __init__(self, config: _Config, ctx: PipelineContext) -> None:
        super().__init__(config, ctx)
        self.config = config
        self.report: StaleEntityRemovalSourceReport = StaleEntityRemovalSourceReport()

    @classmethod
    def create(cls, config_dict: Dict[str, Any], ctx: PipelineContext) -> "_Source":
        return cls(_Config.model_validate(config_dict), ctx)

    def get_workunits_internal(self) -> Iterable[Item]:
        yield from type(self).items()

    def is_profiling_enabled_internal(self) -> bool:
        return bool(self.profiled)

    def get_profiling_internal(self) -> Iterable[MetadataWorkUnit]:
        return [_emit(name) for name in self.profiled]

    def get_report(self) -> StaleEntityRemovalSourceReport:
        return self.report

    def get_excluded_workunit_processors(self) -> List:
        if self.wire_by_hand or self.without_stage:
            return [AutoStaleEntityRemovalProcessor]
        return []

    def get_workunit_processors(self) -> List[Optional[MetadataWorkUnitProcessor]]:
        processors = super().get_workunit_processors()
        if self.wire_by_hand:
            handler = self.handler_class(
                state_provider=self.state_provider,
                report=self.report,
                config=self.config,
                state_type_class=GenericCheckpointState,
                pipeline_name=self.ctx.pipeline_name,
                run_id=self.ctx.run_id,
                platform=self.platform,
            )
            processors.append(functools.partial(auto_stale_entity_removal, handler))
        return processors


class _Runner:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.report = StaleEntityRemovalSourceReport()

    def run(
        self,
        *items: Item,
        threshold: float = 100,
        stateful: bool = True,
        profiled: Optional[List[str]] = None,
        wire_by_hand: bool = False,
        lowercase: bool = False,
        stream: Optional[Callable[[], Iterable[Item]]] = None,
    ) -> List[str]:
        """Runs the source over `items`, or over what `stream` yields as the run
        consumes it; returns the soft-deleted URNs."""
        self.monkeypatch.setattr(
            _Source, "items", staticmethod(stream or (lambda: items))
        )
        self.monkeypatch.setattr(_Source, "profiled", profiled or [])
        self.monkeypatch.setattr(_Source, "wire_by_hand", wire_by_hand)
        pipeline = Pipeline.create(
            {
                "run_id": "run",
                "pipeline_name": "keeps",
                "source": {
                    "type": f"{__name__}._Source",
                    "config": {
                        "convert_urns_to_lowercase": lowercase,
                        "stateful_ingestion": {
                            "enabled": stateful,
                            "fail_safe_threshold": threshold,
                            "state_provider": {
                                "type": "file",
                                "config": {"filename": str(self.tmp_path / "state")},
                            },
                        },
                    },
                },
                "sink": {
                    "type": "file",
                    "config": {"filename": str(self.tmp_path / "out.json")},
                },
            }
        )
        pipeline.run()
        report = pipeline.source.get_report()
        assert isinstance(report, StaleEntityRemovalSourceReport)
        self.report = report
        return sorted(report.soft_deleted_stale_entities)


@pytest.fixture
def runner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Runner:
    return _Runner(tmp_path, monkeypatch)


@pytest.mark.parametrize("wire_by_hand", [False, True])
def test_keep_previous_keeps_what_it_selects_and_deletes_the_rest(
    runner: _Runner, wire_by_hand: bool
) -> None:
    run = functools.partial(runner.run, wire_by_hand=wire_by_hand)
    run(_emit("a"), _emit("b"), _emit("gone"))

    keep = StaleRemovalKeepPrevious(
        where=lambda urn: urn == _urn("b"), reason="b can't be read"
    )
    assert run(keep, _emit("a")) == [_urn("gone")]
    assert runner.report.stale_removal_kept_entities == 1
    assert runner.report.stale_removal_keep_reasons == {"b can't be read": 1}
    # Still tracked: once nothing keeps it, it is removed.
    assert run(_emit("a")) == [_urn("b")]


def test_keep_previous_reads_what_the_source_learned_after_yielding_it(
    runner: _Runner,
) -> None:
    # Processors read ahead, so a short stream would have ended either way.
    emitted = [f"t{i}" for i in range(50)]
    runner.run(*[_emit(n) for n in emitted], _emit("b"))
    unchanged: Set[str] = set()

    def items() -> Iterable[Item]:
        yield StaleRemovalKeepPrevious(where=unchanged.__contains__)
        for name in emitted:
            yield _emit(name)
        unchanged.add(_urn("b"))

    assert runner.run(stream=items) == []


def test_keep_previous_without_a_last_run_is_reported(runner: _Runner) -> None:
    runner.run(StaleRemovalKeepPrevious(where=lambda urn: True), _emit("a"))
    assert [i.title for i in runner.report.infos] == [
        "No last run to keep entities from"
    ]
    assert not runner.report.warnings


def test_force_keep_tracks_a_urn_the_last_run_did_not_have(runner: _Runner) -> None:
    runner.run(_emit("a"))
    assert runner.run(_emit("a"), StaleRemovalForceKeep(urns=[_urn("linked")])) == []
    assert runner.report.stale_removal_force_kept == 1
    assert runner.report.stale_removal_keep_reasons == {"force-kept": 1}
    assert runner.run(_emit("a")) == [_urn("linked")]


def test_kept_entities_count_as_present_for_the_fail_safe(runner: _Runner) -> None:
    names = [f"t{i}" for i in range(10)]
    runner.run(*[_emit(n) for n in names])

    # One of ten emitted would be a 90% drop.
    keep = StaleRemovalKeepPrevious(where=lambda urn: urn != _urn("t9"))
    assert runner.run(keep, _emit("t0"), threshold=20) == [_urn("t9")]
    assert not runner.report.failures


def test_a_drop_above_the_fail_safe_threshold_removes_nothing(
    runner: _Runner,
) -> None:
    names = [f"t{i}" for i in range(10)]
    runner.run(*[_emit(n) for n in names])

    half = [_emit(n) for n in names[:5]]
    assert runner.run(*half, threshold=49) == []
    assert runner.report.failures
    assert runner.run(*half, threshold=50) == [_urn(n) for n in names[5:]]
    assert not runner.report.failures


def test_every_keep_previous_counts(runner: _Runner) -> None:
    runner.run(_emit("a"), _emit("b"), _emit("gone"))
    keeps = [
        StaleRemovalKeepPrevious(where=_urn(name).__eq__, reason=name)
        for name in ("a", "b")
    ]
    assert runner.run(*keeps) == [_urn("gone")]


@pytest.mark.parametrize("name", ["DB.a(1)", "DB.a,b"])
def test_a_force_keep_that_cannot_be_lowercased_is_kept_as_it_is(
    runner: _Runner, name: str
) -> None:
    runner.run(_emit("DB.a"), _emit(name), _emit("DB.gone"), lowercase=True)
    keep = StaleRemovalForceKeep(urns=[_urn(name)])
    assert runner.run(_emit("DB.a"), keep, lowercase=True) == [_urn("db.gone")]


def test_a_force_keep_is_lowercased_as_the_metadata_is(runner: _Runner) -> None:
    runner.run(_emit("DB.a"), _emit("DB.b"), lowercase=True)
    keep = StaleRemovalForceKeep(urns=[_urn("DB.b")])
    assert runner.run(_emit("DB.a"), keep, lowercase=True) == []
    assert runner.run(_emit("DB.a"), lowercase=True) == [_urn("db.b")]


def test_a_run_that_only_keeps_still_removes_what_is_gone(runner: _Runner) -> None:
    runner.run(_emit("a"), _emit("gone"))
    keep = StaleRemovalKeepPrevious(where=lambda urn: urn == _urn("a"))
    assert runner.run(keep) == [_urn("gone")]
    assert not runner.report.failures


def test_a_run_whose_keeps_overlap_still_shows_the_source_was_read(
    runner: _Runner,
) -> None:
    runner.run(_emit("a"), _emit("gone"))
    by_name = StaleRemovalForceKeep(urns=[_urn("a")])
    selected = StaleRemovalKeepPrevious(where=lambda urn: urn == _urn("a"))
    assert runner.run(by_name, selected) == [_urn("gone")]
    assert not runner.report.failures


@pytest.mark.parametrize(
    "items",
    [
        pytest.param([], id="nothing"),
        pytest.param(
            [StaleRemovalKeepPrevious(where=lambda urn: False)], id="selects-nothing"
        ),
        pytest.param([StaleRemovalForceKeep(urns=[])], id="names-nothing"),
        # Says that `a` exists, not that the source was read.
        pytest.param([StaleRemovalForceKeep(urns=[_urn("a")])], id="only-names"),
    ],
)
def test_a_run_that_did_not_read_the_source_removes_nothing(
    runner: _Runner, items: List[Item]
) -> None:
    runner.run(_emit("a"), _emit("b"))
    assert runner.run(*items) == []
    assert runner.report.failures


def test_a_keep_that_raises_fails_the_run_and_deletes_nothing(runner: _Runner) -> None:
    runner.run(_emit("a"), _emit("b"))

    def broken(urn: str) -> bool:
        raise KeyError(urn)

    assert runner.run(StaleRemovalKeepPrevious(where=broken), _emit("a")) == []
    assert runner.report.failures
    # The failed run did not replace the state, so the next one cleans up.
    assert runner.run(_emit("a")) == [_urn("b")]


def test_keeps_are_dropped_quietly_without_stale_removal(runner: _Runner) -> None:
    runner.run(_emit("a"), StaleRemovalForceKeep(urns=[_urn("b")]), stateful=False)
    assert not runner.report.failures
    assert runner.report.events_produced == 1


@pytest.mark.parametrize("wire_by_hand", [False, True])
@pytest.mark.parametrize(
    "item",
    [
        pytest.param(_emit("a"), id="emits"),
        # No metadata follows, so no stage's output carries the control past
        # stale removal before it decides.
        pytest.param(StaleRemovalForceKeep(urns=[_urn("a")]), id="only-keeps"),
    ],
)
def test_a_control_no_stage_receives_fails_the_run(
    runner: _Runner, item: Item, wire_by_hand: bool
) -> None:
    runner.run(_emit("a"), _emit("b"))
    assert runner.run(item, ControlWorkUnit(), wire_by_hand=wire_by_hand) == []
    [failure] = runner.report.failures
    assert list(failure.context) == ["ControlWorkUnit"]


@pytest.mark.parametrize("stateful", [True, False])
def test_a_keep_is_reported_lost_only_if_stale_removal_is_on(
    runner: _Runner, monkeypatch: pytest.MonkeyPatch, stateful: bool
) -> None:
    monkeypatch.setattr(_Source, "without_stage", True)
    runner.run(_emit("a"), StaleRemovalForceKeep(urns=[_urn("b")]), stateful=stateful)
    assert [list(f.context) for f in runner.report.failures] == (
        [["StaleRemovalForceKeep"]] if stateful else []
    )


def test_an_unknown_kind_of_keep_fails_the_run(runner: _Runner) -> None:
    runner.run(_emit("a"), _emit("b"))
    assert runner.run(_emit("a"), _UnknownStaleRemovalControl()) == []
    assert runner.report.failures


def test_a_handler_written_before_keeps_still_works(
    runner: _Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_Source, "handler_class", _OldHandler)
    runner.run(_emit("a"), _emit("gone"), wire_by_hand=True)
    assert runner.run(_emit("a"), wire_by_hand=True) == [_urn("gone")]
    assert not runner.report.failures


def test_force_keep_takes_urns_that_the_urn_parser_rejects(runner: _Runner) -> None:
    """DataHub may hold such an entity, and a source may have to keep it."""
    term = "urn:li:glossaryTerm:Revenue (net), yearly"
    assert runner.run(_emit("a"), StaleRemovalForceKeep(urns=[term])) == []
    assert runner.run(_emit("a"), StaleRemovalForceKeep(urns=[term])) == []
    assert not runner.report.failures
    assert runner.run(_emit("a")) == [term]


@pytest.mark.parametrize(
    "urns", [_urn("a"), ["a"], ["urn:li:dataset:"], [Urn.from_string(_urn("a"))]]
)
def test_force_keep_rejects_what_is_not_a_list_of_urns(urns: Any) -> None:
    # A string is a sequence of strings too. Its characters would be saved as
    # URNs, and every later run would fail to read that state.
    with pytest.raises(ValueError):
        StaleRemovalForceKeep(urns=urns)


def test_profiling_does_not_remove_stale_entities_again(runner: _Runner) -> None:
    runner.run(_emit("a"), _emit("gone"))
    assert runner.run(_emit("a"), profiled=["a"]) == [_urn("gone")]


def test_each_processor_gets_only_the_controls_it_consumes() -> None:
    seen: Dict[str, List[str]] = {"plain": [], "stage": []}

    def plain(stream: Iterable[MetadataWorkUnit]) -> Iterable[MetadataWorkUnit]:
        for wu in stream:
            seen["plain"].append(type(wu).__name__)
            yield wu

    @consumes_control(StaleRemovalForceKeep)
    def stage(stream: Iterable[MetadataWorkUnit]) -> Iterable[MetadataWorkUnit]:
        for wu in stream:
            seen["stage"].append(type(wu).__name__)
            if isinstance(wu, MetadataWorkUnit):
                yield wu

    other = ControlWorkUnit()
    force = StaleRemovalForceKeep(urns=[])
    out = list(
        apply_processors([plain, None, stage, plain], [force, _emit("a"), other])
    )

    assert seen["plain"] == ["MetadataWorkUnit"] * 2
    assert seen["stage"] == ["StaleRemovalForceKeep", "MetadataWorkUnit"]
    # Not consumed by anyone here, so it comes out for the guard to report.
    assert out == [_emit("a"), other]


def test_a_keep_applies_only_to_the_chain_it_was_yielded_in(tmp_path: Path) -> None:
    """One checkpoint per workspace, as Power BI has."""

    def run(run_id: str, streams: Dict[str, List[Item]]) -> List[str]:
        ctx = PipelineContext(run_id=run_id, pipeline_name="workspaces")
        source = _Source.create(
            {
                "stateful_ingestion": {
                    "enabled": True,
                    "fail_safe_threshold": 100,
                    "state_provider": {
                        "type": "file",
                        "config": {"filename": str(tmp_path / "state")},
                    },
                }
            },
            ctx,
        )
        source.report.events_produced = 1
        handler = StaleEntityRemovalHandler(
            state_provider=source.state_provider,
            report=source.report,
            config=source.config,
            state_type_class=GenericCheckpointState,
            pipeline_name=ctx.pipeline_name,
            run_id=ctx.run_id,
            platform=source.platform,
        )
        stage = functools.partial(auto_stale_entity_removal, handler)
        for workspace, stream in streams.items():
            handler.set_job_id(workspace)
            source.state_provider.register_stateful_ingestion_usecase_handler(handler)
            list(source._apply_workunit_processors([stage], stream))
        source.close()
        for committable in ctx.get_committables():
            committable[1].commit()
        return sorted(source.report.soft_deleted_stale_entities)

    run("1", {"one": [_emit("a"), _emit("b")], "two": [_emit("c"), _emit("d")]})
    keep_all = StaleRemovalKeepPrevious(where=lambda urn: True)
    assert run("2", {"one": [keep_all, _emit("a")], "two": [_emit("c")]}) == [_urn("d")]
