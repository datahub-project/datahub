# The odcs source inside a pipeline that keeps its own checkpoint and does its
# own stale removal (`ODCSSource.use_caller_state`). `Caller` is a minimal one.
# It plays the multi-run placement scenarios written for the source's own
# stateful ingestion, so both have to leave the same contracts on each table.

import json
import pathlib
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set
from unittest.mock import patch

import pytest

from datahub.configuration.common import ConfigurationError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.sink.file import write_metadata_file
from datahub.ingestion.source.odcs.odcs_source import ODCSSource
from datahub.ingestion.source.odcs.odcs_term_state import TermTarget
from datahub.metadata.schema_classes import (
    AiContextClass,
    MetadataChangeProposalClass,
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StatusClass,
)
from datahub.utilities.urns.urn import guess_entity_type
from tests.unit.odcs import (
    odcs_placement_fuzz as fuzz,
    test_odcs_contract_placement as placement,
    test_odcs_contract_placement_fuzz as fuzz_tests,
)
from tests.unit.odcs.test_odcs_contract_placement import (
    OURS,
    TABLE,
    FakeDataHub,
    Outcome,
    Run,
    _contract,
)

OWN_STATE_OFF = {"stateful_ingestion": {"enabled": False}}
PAUSED = "Stale removal paused: part of the ODCS run couldn't be read"
UNKNOWN = "The previous ODCS run's state is unknown"


@dataclass
class Deploy:
    """What one run did."""

    source: ODCSSource
    workunits: List[MetadataWorkUnit]
    kept: Set[str]
    targets: Optional[List[TermTarget]]
    removed: List[str]

    @property
    def warnings(self) -> List[str]:
        return [str(w.title) for w in self.source.report.warnings]

    @property
    def failures(self) -> List[str]:
        return [str(f.title) for f in self.source.report.failures]

    def cleared(self) -> Set[str]:
        """`aspect entity` for each term, description or AI context removed."""
        found = set()
        for wu in self.workunits:
            raw = wu.metadata
            if isinstance(raw, MetadataChangeProposalWrapper):
                if isinstance(raw.aspect, AiContextClass) and not (
                    raw.aspect.instructions
                ):
                    found.add(f"aiContext {raw.entityUrn}")
            elif isinstance(raw, MetadataChangeProposalClass) and raw.aspect:
                for op in json.loads(raw.aspect.value)["patch"]:
                    if op["op"] == "remove" or not op.get("value"):
                        found.add(f"{raw.aspectName} {raw.entityUrn}")
        return found


@dataclass
class Caller:
    """Runs the source and keeps, as JSON, what the next run needs."""

    graph: Any
    checkpoint: str = field(
        default_factory=lambda: json.dumps({"urns": [], "targets": []})
    )

    def deploy(
        self, config: Dict[str, Any], stop_after: Optional[int] = None
    ) -> Deploy:
        previous = json.loads(self.checkpoint)
        ctx = PipelineContext(run_id="run", pipeline_name="caller")
        ctx.graph = self.graph
        source = ODCSSource.create(
            {
                "data_contract_urn": "id",
                "bind_to_physical_dataset": True,
                **OWN_STATE_OFF,
                **config,
            },
            ctx,
        )
        source.use_caller_state(
            previous_urns=previous["urns"],
            previous_written_targets=[
                TermTarget.model_validate(t) for t in previous["targets"]
            ],
        )
        written: Set[str] = set()
        not_owned: Set[str] = set()
        workunits: List[MetadataWorkUnit] = []
        for wu in source.get_workunits():
            workunits.append(wu)
            if guess_entity_type(wu.get_urn()) in (
                "dataset",
                "assertion",
                "dataContract",
            ):
                (written if wu.is_primary_source else not_owned).add(wu.get_urn())
            if len(workunits) == stop_after:
                break
        current = written | source.kept_urns()
        removed = (
            []
            if source.report.failures
            else sorted(set(previous["urns"]) - current - not_owned)
        )
        targets = source.written_targets()
        self.checkpoint = json.dumps(
            {
                "urns": sorted(current),
                "targets": previous["targets"]
                if targets is None
                else [t.model_dump() for t in targets],
            }
        )
        return Deploy(source, workunits, source.kept_urns(), targets, removed)


def _run_for_a_caller(
    tmp_path: pathlib.Path, datahub: FakeDataHub, index: int, run: Run
) -> Outcome:
    """`placement._run`, with the state kept by a Caller."""
    contract_dir = tmp_path / f"contracts{index}"
    contract_dir.mkdir()
    for name, body in run.files.items():
        (contract_dir / name).write_text(body, encoding="utf-8")
    if run.before:
        run.before(datahub)
    caller = datahub.__dict__.setdefault("caller", Caller(datahub.graph))
    missing = [str(contract_dir / "missing")] if run.missing_path else []
    deploy = caller.deploy(
        {"path": [str(contract_dir), *missing], "bind_to_physical_dataset": run.bind}
    )
    datahub.fail_reads = False
    report = deploy.source.report
    records: List[Any] = [wu.metadata for wu in deploy.workunits]
    for urn in deploy.removed:
        report.report_stale_entity_soft_deleted(urn)
        records.append(
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=StatusClass(removed=True)
            )
        )
    output = tmp_path / f"run{index}.json"
    write_metadata_file(output, records)
    soft_deleted = datahub.apply(output)
    placement._assert_every_removal_is_reported(report, soft_deleted)
    return Outcome(
        live=datahub.live_on_table(),
        skipped=report.data_contracts_skipped_existing_contract,
        soft_deleted=sorted(soft_deleted),
        failed=bool(report.failures),
        build_failed=report.data_contracts_skipped_build_failed,
        warnings=deploy.warnings,
        infos=[str(i.title) for i in report.infos],
    )


def _with_stale_removal(scenarios: Dict[str, Any]) -> List[str]:
    """A caller that wants no stale removal doesn't supply any state."""

    def runs(scenario: Any) -> Iterable[Run]:
        return scenario[0] if isinstance(scenario, tuple) else scenario

    return [n for n, s in scenarios.items() if all(r.stale_removal for r in runs(s))]


@pytest.mark.parametrize("name", _with_stale_removal(placement.SCENARIOS))
def test_contract_placement_is_the_same_for_a_caller(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.setattr(placement, "_run", _run_for_a_caller)
    placement.test_contract_placement_over_runs(tmp_path, name)


@pytest.mark.parametrize("name", _with_stale_removal(placement.EXACTLY_ONE))
def test_table_keeps_exactly_one_live_contract_for_a_caller(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.setattr(placement, "_run", _run_for_a_caller)
    placement.test_table_keeps_exactly_one_live_contract(tmp_path, name)


@pytest.mark.parametrize("name", _with_stale_removal(placement.LEFT_AS_BEFORE))
def test_no_table_loses_its_contract_for_a_caller(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.setattr(placement, "_run", _run_for_a_caller)
    placement.test_no_table_loses_its_contract(tmp_path, name)


@pytest.mark.parametrize("seed", fuzz_tests.REGRESSION_SEEDS)
def test_contract_placement_holds_its_requirements_for_a_caller(
    monkeypatch: pytest.MonkeyPatch, seed: int
) -> None:
    monkeypatch.setattr(fuzz, "_run", _run_for_a_caller)
    fuzz_tests.test_contract_placement_holds_its_requirements(seed)


_CONFIDENTIAL = "urn:li:glossaryTerm:Tier.Confidential"
_ONE_YEAR = "urn:li:glossaryTerm:Retention.1Year"
_COLUMN = f"urn:li:schemaField:({TABLE},ID)"
_EVERYTHING = {
    f"glossaryTerms {_COLUMN}",
    f"glossaryTerms {TABLE}",
    f"documentation {TABLE}",
    f"aiContext {TABLE}",
}


def _governed(
    contract_id: str = "c1", bound: bool = True, status: str = "active"
) -> str:
    """A contract giving TABLE column and retention terms, a description and AI
    context, or one that isn't bound to any table."""
    body = _contract(contract_id, status=status).replace("v3.1.0", "v3.2.0")
    if not bound:
        body = body.replace("type: postgres", "type: custom")
    return (
        body.replace(
            "        logicalType: number\n",
            "        logicalType: number\n        classification: confidential\n",
        ).replace(
            "schema:\n  - name: orders\n",
            "schema:\n  - name: orders\n    description: One row per order.\n",
        )
        + "context:\n  instructions: Use for revenue.\n"
        + "slaProperties:\n  - property: retention\n    value: 2\n    unit: y\n"
    )


class GovernedDataHub(FakeDataHub):
    """A FakeDataHub whose tables have an ID column and keep AI context."""

    def __init__(self) -> None:
        super().__init__()
        self.ai_context: Dict[str, AiContextClass] = {}
        self.graph.get_aspect.side_effect = self._aspect
        self.graph.execute_graphql.return_value = {}

    def _aspect(self, urn: str, aspect_cls: type) -> Any:
        if aspect_cls is AiContextClass:
            return self.ai_context.get(urn)
        if aspect_cls is not SchemaMetadataClass:
            return None
        return SchemaMetadataClass(
            schemaName="orders",
            platform="urn:li:dataPlatform:postgres",
            version=0,
            hash="",
            platformSchema=OtherSchemaClass(rawSchema=""),
            fields=[
                SchemaFieldClass(
                    fieldPath="ID",
                    type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                    nativeDataType="int",
                )
            ],
        )

    def _entities(self, entity_name: str, urns: List[str], aspects: List[str]) -> Any:
        if entity_name == "dataset":
            return {u: {"datasetKey": (None, None)} for u in urns}
        return super()._entities(entity_name, urns, aspects)


@dataclass
class Governed:
    """Deploys files to a GovernedDataHub through a Caller."""

    tmp_path: pathlib.Path
    datahub: GovernedDataHub = field(default_factory=GovernedDataHub)
    config: Dict[str, Any] = field(default_factory=dict)
    count: int = 0

    def __post_init__(self) -> None:
        self.caller = Caller(self.datahub.graph)

    def deploy(self, files: Dict[str, str], stop_after: Optional[int] = None) -> Deploy:
        for old in self.tmp_path.glob("*.yaml"):
            old.unlink()
        for name, body in files.items():
            (self.tmp_path / name).write_text(body, encoding="utf-8")
        done = self.caller.deploy(
            {
                "path": str(self.tmp_path),
                "classification_glossary_term_mapping": {"confidential": _CONFIDENTIAL},
                "retention_glossary_terms": [{"min_days": 365, "term": _ONE_YEAR}],
                **self.config,
            },
            stop_after,
        )
        self.count += 1
        output = self.tmp_path / f"run{self.count}.json"
        write_metadata_file(output, [wu.metadata for wu in done.workunits])
        self.datahub.apply(output)
        for wu in done.workunits:
            raw = wu.metadata
            if isinstance(raw, MetadataChangeProposalWrapper) and isinstance(
                raw.aspect, AiContextClass
            ):
                self.datahub.ai_context[str(raw.entityUrn)] = raw.aspect
        return done


def _on_table(targets: Optional[List[TermTarget]]) -> Set[str]:
    assert targets is not None
    return {f"{t.aspect} {t.entity_urn}" for t in targets if TABLE in t.entity_urn}


_OTHER = {"other.yaml": _contract("c9", ["z@other"])}


@pytest.mark.parametrize(
    "second",
    [
        pytest.param({}, id="contract-deleted"),
        pytest.param({"c.yaml": _governed(status="retired")}, id="contract-retired"),
        pytest.param({"c.yaml": _governed(bound=False)}, id="table-unbound"),
    ],
)
def test_what_a_contract_no_longer_gives_a_table_is_removed(
    tmp_path: pathlib.Path, second: Dict[str, str]
) -> None:
    governed = Governed(tmp_path)
    first = governed.deploy({**_OTHER, "c.yaml": _governed()})
    assert _on_table(first.targets) == _EVERYTHING
    assert not first.cleared() & _EVERYTHING

    done = governed.deploy({**_OTHER, **second})
    assert done.cleared() & _EVERYTHING == _EVERYTHING
    assert _on_table(done.targets) == set()

    again = governed.deploy({**_OTHER, **second})
    assert not again.cleared() & _EVERYTHING
    assert not again.failures


def test_what_a_contract_still_gives_a_table_stays_over_runs(
    tmp_path: pathlib.Path,
) -> None:
    governed = Governed(tmp_path)
    for _ in range(3):
        done = governed.deploy({"c.yaml": _governed()})
        assert _on_table(done.targets) == _EVERYTHING
        assert not done.cleared() & _EVERYTHING
        assert done.kept == set()
        assert done.removed == []


def test_an_id_change_moves_everything_to_the_new_contract(
    tmp_path: pathlib.Path,
) -> None:
    """The AI context follows a run later: until the old contract's is cleared,
    the new one's goes into its description, as it would beside anyone else's."""
    governed = Governed(tmp_path)
    governed.deploy({"c.yaml": _governed()})
    renamed = {
        "c.yaml": _governed().replace("name: orders\n", "name: orders\n    id: ord\n")
    }
    new = "urn:li:dataContract:c1/ord"
    for expected in (_EVERYTHING - {f"aiContext {TABLE}"}, _EVERYTHING):
        done = governed.deploy(renamed)
        assert governed.datahub.live_on_table() == [new]
        assert {t.attribution for t in done.targets or []} == {new}
        assert _on_table(done.targets) == expected


@pytest.mark.parametrize("bind", [True, False], ids=["bound", "unbound"])
def test_unread_input_keeps_everything_the_previous_run_wrote(
    tmp_path: pathlib.Path, bind: bool
) -> None:
    """Also without physical binding, where the source's own stale removal isn't
    paused: kept_urns() is all a caller sees of a file that couldn't be read."""
    governed = Governed(tmp_path, config={"bind_to_physical_dataset": bind})
    files = {**_OTHER, "c.yaml": _governed()}
    first = governed.deploy(files)
    before = json.loads(governed.caller.checkpoint)

    done = governed.deploy({**_OTHER, "c.yaml": "id: [unclosed\n"})
    assert set(before["urns"]) <= done.kept
    assert done.removed == []
    assert PAUSED in done.warnings
    assert set(first.targets or []) == set(done.targets or [])
    assert not done.cleared() & _EVERYTHING

    # Once it can be read again, what it no longer holds is removed.
    settled = governed.deploy(_OTHER)
    assert OURS in settled.removed
    assert settled.kept == set()


def test_a_failed_lookup_of_a_tables_contracts_keeps_everything(
    tmp_path: pathlib.Path,
) -> None:
    governed = Governed(tmp_path)
    governed.deploy({**_OTHER, "c.yaml": _governed()})
    before = json.loads(governed.caller.checkpoint)
    governed.datahub.fail_reads = True
    done = governed.deploy({"c.yaml": _governed()})
    governed.datahub.fail_reads = False

    assert set(before["urns"]) <= done.kept
    assert done.removed == []
    # Only a warning, so the caller can't tell from the report's failures.
    assert not done.failures
    assert governed.datahub.live_on_table() == [OURS]


def test_an_archived_contract_is_kept_on_every_run(tmp_path: pathlib.Path) -> None:
    """Archived once, then found archived: the later runs write nothing to it."""
    governed = Governed(tmp_path)
    governed.deploy({"c.yaml": _governed()})
    with (
        patch.object(ODCSSource, "_contract_stages_unknown", return_value=False),
        patch.object(ODCSSource, "_stage_usable", return_value=True),
    ):
        for _ in range(3):
            done = governed.deploy({"c.yaml": _governed(status="retired")})
            assert OURS in done.kept
            assert OURS not in done.removed
        assert not [wu for wu in done.workunits if wu.get_urn() == OURS]
        gone = governed.deploy(_OTHER)
    assert OURS in gone.removed


def test_an_unreadable_retired_contract_is_kept(tmp_path: pathlib.Path) -> None:
    governed = Governed(tmp_path)
    governed.deploy({"c.yaml": _governed()})
    original = governed.datahub.graph.get_entities.side_effect

    def fail(entity_name: str, *args: Any, **kwargs: Any) -> Any:
        if entity_name == "dataContract":
            raise RuntimeError("gms hiccup")
        return original(entity_name, *args, **kwargs)

    governed.datahub.graph.get_entities.side_effect = fail
    done = governed.deploy({"c.yaml": _governed(status="retired")})
    assert OURS in done.kept
    assert OURS not in done.removed


@pytest.mark.parametrize("unknown", ["urns", "targets", "both"])
def test_an_unknown_previous_run_is_reported_and_clears_nothing(
    tmp_path: pathlib.Path, unknown: str
) -> None:
    governed = Governed(tmp_path)
    first = governed.deploy({"c.yaml": _governed()})
    (tmp_path / "c.yaml").write_text(_OTHER["other.yaml"], encoding="utf-8")
    ctx = PipelineContext(run_id="run", pipeline_name="caller")
    ctx.graph = governed.datahub.graph
    source = ODCSSource.create(
        {
            "path": str(tmp_path),
            "data_contract_urn": "id",
            "bind_to_physical_dataset": True,
            **OWN_STATE_OFF,
        },
        ctx,
    )
    urns = json.loads(governed.caller.checkpoint)["urns"]
    source.use_caller_state(
        previous_urns=None if unknown != "targets" else urns,
        previous_written_targets=None if unknown != "urns" else first.targets,
    )
    done = Deploy(source, list(source.get_workunits()), source.kept_urns(), None, [])

    assert done.failures == [UNKNOWN]
    assert not done.cleared() & _EVERYTHING
    if unknown == "urns":
        assert set(first.targets or []) <= set(source.written_targets() or [])
    else:
        assert source.written_targets() is None
    if unknown == "targets":
        assert set(urns) <= done.kept


def test_a_run_that_stops_part_way_loses_track_of_nothing(
    tmp_path: pathlib.Path,
) -> None:
    governed = Governed(tmp_path)
    first = governed.deploy({"c.yaml": _governed()})
    before = json.loads(governed.caller.checkpoint)

    stopped = governed.deploy({"a.yaml": _governed("c2")}, stop_after=1)
    assert set(before["urns"]) <= stopped.kept
    assert stopped.removed == []
    assert set(first.targets or []) <= set(stopped.targets or [])

    done = governed.deploy(_OTHER)
    assert OURS in done.removed
    assert done.cleared() >= _EVERYTHING
    assert _on_table(done.targets) == set()


def test_both_outputs_can_be_read_after_the_source_raises(
    tmp_path: pathlib.Path,
) -> None:
    governed = Governed(tmp_path)
    first = governed.deploy({"c.yaml": _governed()})
    checkpoint = json.loads(governed.caller.checkpoint)
    (tmp_path / "c.yaml").write_text(
        _governed().replace("    description: One row per order.\n", ""),
        encoding="utf-8",
    )
    ctx = PipelineContext(run_id="run", pipeline_name="caller")
    ctx.graph = governed.datahub.graph
    source = ODCSSource.create(
        {
            "path": str(tmp_path / "c.yaml"),
            "data_contract_urn": "id",
            "bind_to_physical_dataset": True,
            **OWN_STATE_OFF,
        },
        ctx,
    )
    source.use_caller_state(
        previous_urns=checkpoint["urns"], previous_written_targets=first.targets
    )
    with (
        patch.object(source, "_finish_retired_contracts", side_effect=RuntimeError),
        pytest.raises(RuntimeError),
    ):
        list(source.get_workunits())
    assert set(checkpoint["urns"]) <= source.kept_urns()
    # The contract has no description now, so that one is gone already.
    assert _on_table(source.written_targets()) == (
        _EVERYTHING - {f"documentation {TABLE}"}
    )


@pytest.mark.parametrize(
    "stateful, message",
    [
        ({"enabled": True}, "stateful_ingestion is on"),
        # On by default, with a pipeline name and a DataHub connection.
        (None, "stateful_ingestion is on"),
        (
            {"enabled": False, "remove_stale_metadata": False},
            "remove_stale_metadata is off",
        ),
    ],
)
def test_a_callers_state_conflicts_with_the_sources_own(
    tmp_path: pathlib.Path, stateful: Optional[Dict[str, Any]], message: str
) -> None:
    ctx = PipelineContext(run_id="run", pipeline_name="caller")
    ctx.graph = FakeDataHub().graph
    source = ODCSSource.create(
        {"path": str(tmp_path), "stateful_ingestion": stateful}, ctx
    )
    with pytest.raises(ConfigurationError, match=message):
        source.use_caller_state(previous_urns=[], previous_written_targets=[])


def test_without_a_callers_state_there_are_no_written_targets(
    tmp_path: pathlib.Path,
) -> None:
    (tmp_path / "c.yaml").write_text(_governed(), encoding="utf-8")
    source = ODCSSource.create({"path": str(tmp_path)}, PipelineContext(run_id="run"))
    list(source.get_workunits())
    assert source.written_targets() is None
    assert source.kept_urns() == set()


@pytest.mark.parametrize("known", [True, False])
def test_ai_context_is_only_looked_up_when_the_previous_run_is_unknown(
    tmp_path: pathlib.Path, known: bool
) -> None:
    """A contract without context: the state says whether an earlier run wrote
    any, so DataHub is only asked when there's none to go by."""
    datahub = GovernedDataHub()
    (tmp_path / "c.yaml").write_text(_contract(), encoding="utf-8")
    ctx = PipelineContext(run_id="run", pipeline_name="caller")
    ctx.graph = datahub.graph
    source = ODCSSource.create({"path": str(tmp_path), **OWN_STATE_OFF}, ctx)
    source.use_caller_state(
        previous_urns=[], previous_written_targets=[] if known else None
    )
    list(source.get_workunits())
    asked = [c for c in datahub.graph.get_aspect.mock_calls if AiContextClass in c.args]
    assert bool(asked) is not known
