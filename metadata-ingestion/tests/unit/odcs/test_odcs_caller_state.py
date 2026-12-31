# The odcs source inside a pipeline that keeps its own checkpoint and does its
# own stale removal (`ODCSSource.use_caller_state`). `Caller` is a minimal one.
# It plays the multi-run placement scenarios written for the source's own
# stateful ingestion, so both have to leave the same contracts on each table.

import json
import pathlib
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple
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
        self,
        config: Dict[str, Any],
        stop_after: Optional[int] = None,
        unknown: str = "",
    ) -> Deploy:
        """`unknown` is what can't be read before the run: "urns", "targets" or
        "both". It can again after it, when the run's own are added."""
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
            previous_urns=None if unknown in ("urns", "both") else previous["urns"],
            previous_written_targets=None
            if unknown in ("targets", "both")
            else [TermTarget.model_validate(t) for t in previous["targets"]],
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
        kept = source.kept_urns()
        targets = source.written_targets()
        current = written | kept
        saved_targets = [t.model_dump() for t in targets or []]
        removed: List[str] = []
        if stop_after is None and not source.report.failures:
            removed = sorted(set(previous["urns"]) - current - not_owned)
        else:
            # Not a complete run: nothing is stale-removed or forgotten.
            current |= set(previous["urns"])
            saved_targets += [t for t in previous["targets"] if t not in saved_targets]
        self.checkpoint = json.dumps(
            {"urns": sorted(current), "targets": saved_targets}
        )
        return Deploy(source, workunits, kept, targets, removed)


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
        # (aspect, entity, attribution) of what contracts gave an entity.
        self.given: Set[Tuple[str, str, str]] = set()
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

    def given_to_table(self) -> Set[str]:
        return {f"{aspect} {urn}" for aspect, urn, _ in self.given if TABLE in urn}

    def receive(self, workunits: List[MetadataWorkUnit]) -> None:
        for wu in workunits:
            raw = wu.metadata
            urn = wu.get_urn()
            if isinstance(raw, MetadataChangeProposalWrapper):
                if isinstance(raw.aspect, AiContextClass):
                    self.ai_context[urn] = raw.aspect
                    self.given = {g for g in self.given if g[:2] != ("aiContext", urn)}
                    if raw.aspect.attribution and raw.aspect.attribution.source:
                        self.given.add(
                            ("aiContext", urn, raw.aspect.attribution.source)
                        )
            elif isinstance(raw, MetadataChangeProposalClass) and raw.aspect:
                for op in json.loads(raw.aspect.value)["patch"]:
                    source = op["path"].split("/", 2)[2].replace("~1", "/")
                    entry = (str(raw.aspectName), urn, source)
                    if op["op"] == "remove" or not op.get("value"):
                        self.given.discard(entry)
                    else:
                        self.given.add(entry)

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

    def deploy(
        self,
        files: Dict[str, str],
        stop_after: Optional[int] = None,
        unknown: str = "",
    ) -> Deploy:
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
            unknown,
        )
        self.count += 1
        output = self.tmp_path / f"run{self.count}.json"
        write_metadata_file(output, [wu.metadata for wu in done.workunits])
        self.datahub.apply(output)
        self.datahub.receive(done.workunits)
        for urn in done.removed:
            if urn in self.datahub.contracts:
                self.datahub.contracts[urn]["status"] = StatusClass(removed=True)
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


def _bare() -> str:
    """The governed contract once it gives TABLE nothing but its assertions."""
    return _contract().replace("v3.1.0", "v3.2.0")


@pytest.mark.parametrize("unknown", ["urns", "targets", "both"])
def test_an_unknown_previous_run_is_reported_and_cleans_nothing_up(
    tmp_path: pathlib.Path, unknown: str
) -> None:
    governed = Governed(tmp_path)
    governed.deploy({"c.yaml": _governed()})
    done = governed.deploy(_OTHER, unknown=unknown)

    assert done.failures == [UNKNOWN]
    assert governed.datahub.given_to_table() == _EVERYTHING
    assert governed.datahub.live_on_table() == [OURS]


@pytest.mark.parametrize("unknown", ["urns", "targets", "both"])
def test_an_unknown_previous_run_replaces_no_contract(
    tmp_path: pathlib.Path, unknown: str
) -> None:
    """Not even with the urns known: one unknown list makes the run unknown."""
    governed = Governed(tmp_path)
    governed.deploy({"c.yaml": _governed()})
    renamed = _governed().replace("name: orders\n", "name: orders\n    id: ord\n")
    done = governed.deploy({"c.yaml": renamed}, unknown=unknown)

    assert done.failures == [UNKNOWN]
    assert done.removed == []
    assert governed.datahub.live_on_table() == [OURS]


@pytest.mark.parametrize("unknown", ["urns", "targets", "both"])
def test_a_contract_that_is_read_still_clears_what_it_dropped_when_unknown(
    tmp_path: pathlib.Path, unknown: str
) -> None:
    """The contract itself says so, whatever the previous run did, as without
    any state. Column terms it dropped wait for a run that knows of them."""
    governed = Governed(tmp_path)
    governed.deploy({"c.yaml": _governed()})
    done = governed.deploy({"c.yaml": _bare()}, unknown=unknown)

    assert done.failures == [UNKNOWN]
    assert f"documentation {TABLE}" not in governed.datahub.given_to_table()
    assert f"aiContext {TABLE}" not in governed.datahub.given_to_table()

    governed.deploy({"c.yaml": _bare()})
    assert governed.datahub.given_to_table() == set()


def _given_by_c1(governed: Governed) -> Set[Tuple[str, str, str]]:
    return {g for g in governed.datahub.given if "dataContract:c1" in g[2]}


@pytest.mark.parametrize("bind", [True, False])
@pytest.mark.parametrize("unknown", ["urns", "targets", "both"])
def test_what_a_run_wrote_goes_with_its_contract_even_if_it_knew_nothing(
    tmp_path: pathlib.Path, unknown: str, bind: bool
) -> None:
    """The contract is only ever read by the run that had no checkpoint."""
    governed = Governed(tmp_path, config={"bind_to_physical_dataset": bind})
    governed.deploy(_OTHER)
    done = governed.deploy({"c.yaml": _governed()}, unknown=unknown)
    assert done.failures == [UNKNOWN]
    assert _given_by_c1(governed)
    wrote = {
        wu.get_urn()
        for wu in done.workunits
        if wu.is_primary_source
        and guess_entity_type(wu.get_urn()) in ("dataset", "assertion", "dataContract")
    }
    assert wrote

    assert set(governed.deploy(_OTHER).removed) == wrote
    # What a soft-deleted logical dataset carries goes with it.
    assert {g for g in _given_by_c1(governed) if g[1] not in wrote} == set()
    assert governed.datahub.live_on_table() == []


@pytest.mark.parametrize("bind", [True, False])
@pytest.mark.parametrize(
    "first",
    [
        pytest.param(None, id="read-by-the-first-run"),
        # Its file is broken when the caller first saves targets.
        pytest.param({**_OTHER, "c.yaml": "id: ["}, id="read-by-a-later-run"),
    ],
)
def test_a_checkpoint_from_before_targets_were_saved_still_clears_ai_context(
    tmp_path: pathlib.Path, first: Optional[Dict[str, str]], bind: bool
) -> None:
    governed = Governed(tmp_path, config={"bind_to_physical_dataset": bind})
    governed.deploy({**_OTHER, "c.yaml": _governed()})
    given = {g for g in _given_by_c1(governed) if g[0] == "aiContext"}
    assert given
    saved = json.loads(governed.caller.checkpoint)
    governed.caller.checkpoint = json.dumps({**saved, "targets": []})

    if first:
        governed.deploy(first)
        assert given <= governed.datahub.given
    governed.deploy({**_OTHER, "c.yaml": _bare()})
    assert not given & governed.datahub.given


_NEXT = {
    # The contract goes and another one takes its place in the run.
    "contract-replaced": (_OTHER, set(), []),
    # The contract stays, and gives the table less.
    "contract-gives-less": ({"c.yaml": _bare()}, set(), [OURS]),
    "description-dropped": (
        {"c.yaml": _governed().replace("    description: One row per order.\n", "")},
        _EVERYTHING - {f"documentation {TABLE}"},
        [OURS],
    ),
    "id-changed": (
        {
            "c.yaml": _governed().replace(
                "name: orders\n", "name: orders\n    id: ord\n"
            )
        },
        _EVERYTHING,
        ["urn:li:dataContract:c1/ord"],
    ),
}


@pytest.mark.parametrize("name", list(_NEXT))
def test_a_run_stopped_after_any_workunit_loses_track_of_nothing(
    tmp_path: pathlib.Path, name: str
) -> None:
    """The source works ahead: processors hold workunits back, so it may have
    finished, or cleared a target, before the caller got the workunit that says
    so. Wherever a run stops, complete ones after it end in the same place."""
    files, given, live = _NEXT[name]
    (tmp_path / "whole").mkdir()
    whole = Governed(tmp_path / "whole")
    whole.deploy({"c.yaml": _governed()})
    total = len(whole.deploy(files).workunits)
    assert total > 5
    whole.deploy(files)
    tracked = _on_table(whole.deploy(files).targets)
    assert whole.datahub.given_to_table() == given
    for stop_after in range(1, total + 1):
        (tmp_path / str(stop_after)).mkdir()
        governed = Governed(tmp_path / str(stop_after))
        governed.deploy({"c.yaml": _governed()})
        stopped = governed.deploy(files, stop_after=stop_after)
        assert stopped.removed == []
        # Twice: AI context follows a changed id one run later.
        governed.deploy(files)
        done = governed.deploy(files)
        assert governed.datahub.given_to_table() == given, stop_after
        assert governed.datahub.live_on_table() == live, stop_after
        assert _on_table(done.targets) == tracked, stop_after


@pytest.mark.parametrize("name", list(_NEXT))
def test_a_contract_deleted_after_a_stopped_run_leaves_nothing_on_its_table(
    tmp_path: pathlib.Path, name: str
) -> None:
    """Nothing the stopped run had yet to deliver is written again by a later
    run, so only what the caller saved can clean the table up."""
    files, _, _ = _NEXT[name]
    (tmp_path / "whole").mkdir()
    whole = Governed(tmp_path / "whole")
    whole.deploy({"c.yaml": _governed()})
    for stop_after in range(1, len(whole.deploy(files).workunits) + 1):
        (tmp_path / str(stop_after)).mkdir()
        governed = Governed(tmp_path / str(stop_after))
        governed.deploy({"c.yaml": _governed()})
        governed.deploy(files, stop_after=stop_after)
        done = governed.deploy(_OTHER)
        assert governed.datahub.given_to_table() == set(), stop_after
        assert governed.datahub.live_on_table() == [], stop_after
        assert _on_table(done.targets) == set(), stop_after


def test_a_target_saved_again_after_it_was_removed_is_forgotten_later(
    tmp_path: pathlib.Path,
) -> None:
    """A run stopped just after a removal keeps the removed target. A run that
    reads no contract carries it along, and the next one that reads any drops it."""
    governed = Governed(tmp_path)
    governed.deploy({"c.yaml": _governed()})
    stopped = governed.deploy(_OTHER, stop_after=10_000)
    assert stopped.cleared() >= _EVERYTHING
    saved = json.loads(governed.caller.checkpoint)["targets"]
    assert _on_table([TermTarget.model_validate(t) for t in saved]) == _EVERYTHING

    assert _on_table(governed.deploy({}).targets) == _EVERYTHING
    assert governed.datahub.given_to_table() == set()
    done = governed.deploy(_OTHER)
    assert _on_table(done.targets) == set()
    assert governed.datahub.given_to_table() == set()


def test_both_outputs_can_be_read_after_the_source_raises(
    tmp_path: pathlib.Path,
) -> None:
    governed = Governed(tmp_path)
    (tmp_path / "c.yaml").write_text(_governed(), encoding="utf-8")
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
    source.use_caller_state(previous_urns=[], previous_written_targets=[])
    with (
        patch.object(source, "_finish_retired_contracts", side_effect=RuntimeError),
        pytest.raises(RuntimeError),
    ):
        list(source.get_workunits())
    assert source.kept_urns() == set()
    assert f"documentation {TABLE}" in _on_table(source.written_targets())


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
