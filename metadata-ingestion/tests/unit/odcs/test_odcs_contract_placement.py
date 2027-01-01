# Where an id-keyed data contract ends up on a physical table over several runs.
# DataHub shows one data contract per dataset, and the contract's placement
# depends on three kinds of state: what DataHub already holds, what this run
# has written, and the stale-removal checkpoint. Each scenario runs the real
# pipeline against a fake DataHub that keeps contracts and checkpoints between
# runs, and checks which contracts are live on the table afterwards.

import io
import json
import pathlib
import textwrap
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Union, cast
from unittest.mock import MagicMock, patch

import pytest
import requests
import time_machine
from botocore.exceptions import ClientError

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.openapi import RelatedEntity, RelationshipDirection
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.odcs.odcs_mapper import odcs_data_contract_urn
from datahub.ingestion.source.odcs.odcs_source import ODCSSource, ODCSSourceReport
from datahub.metadata.schema_classes import DataContractPropertiesClass, StatusClass

FROZEN_TIME = "2024-01-15 12:00:00"
GMS_SERVER = "http://localhost:8080"
TABLE = "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.orders,PROD)"
OURS = "urn:li:dataContract:c1/orders"
HAND_WRITTEN = "urn:li:dataContract:hand-written"


def _contract(
    contract_id: str = "c1",
    entries: Optional[List[str]] = None,
    status: str = "active",
) -> str:
    """A contract whose schema entries bind to TABLE. Each entry is `name`,
    `name#id`, or either with `@physical` to bind another table."""
    rendered = []
    for spec in entries or ["orders"]:
        entry, _, physical = spec.partition("@")
        name, _, entry_id = entry.partition("#")
        rendered.append(
            f"  - name: {name}\n"
            + (f"    id: {entry_id}\n" if entry_id else "")
            + f"    physicalName: {physical or 'orders'}\n"
            "    properties:\n"
            "      - name: id\n"
            "        logicalType: number\n"
            "        quality:\n"
            f"          - id: {name}_id_no_nulls\n"
            "            metric: nullValues\n"
            "            mustBe: 0\n"
        )
    return (
        "apiVersion: v3.1.0\n"
        "kind: DataContract\n"
        f"id: {contract_id}\n"
        "version: 1.0.0\n"
        f"status: {status}\n"
        "servers:\n"
        "  - server: prod-postgres\n"
        "    type: postgres\n"
        "    database: appdb\n"
        "    schema: public\n"
        "schema:\n" + "".join(rendered)
    )


def _without_assertions(body: str, name: str) -> str:
    """The contract with entry `name`'s properties, and so its assertions, removed."""
    rules = (
        "    properties:\n      - name: id\n        logicalType: number\n"
        f"        quality:\n          - id: {name}_id_no_nulls\n"
        "            metric: nullValues\n            mustBe: 0\n"
    )
    head, entry, tail = body.partition(f"  - name: {name}\n")
    assert rules in tail
    return head + entry + tail.replace(rules, "", 1)


def _with_blank_entry_name(body: str) -> str:
    entry = "  - name: orders\n"
    assert entry in body
    return body.replace(entry, '  - name: ""\n', 1)


class FakeDataHub:
    """The data contracts and checkpoints DataHub holds between runs."""

    def __init__(self) -> None:
        self.contracts: Dict[str, Dict[str, Any]] = {}
        self.checkpoints: Dict[str, MetadataChangeProposalWrapper] = {}
        self.fail_reads = False
        graph = MagicMock()
        graph.__enter__.return_value = graph
        graph.get_config.return_value = {"statefulIngestionCapable": True}
        graph.exists.return_value = True
        graph.get_aspect.return_value = None
        graph.emit_mcp.side_effect = self._emit_checkpoint
        graph.get_latest_timeseries_value.side_effect = (
            lambda entity_urn, aspect_type, filter_criteria_map: (
                self.checkpoints[entity_urn].aspect
                if entity_urn in self.checkpoints
                else None
            )
        )
        graph.get_related_entities.side_effect = self._related
        graph.get_entities.side_effect = self._entities
        self.graph = graph

    def put(self, urn: str, removed: bool = False, entity: str = TABLE) -> None:
        self.contracts[urn] = {
            "dataContractProperties": DataContractPropertiesClass(entity=entity),
            "status": StatusClass(removed=removed),
        }

    def live_on_table(self) -> List[str]:
        return sorted(
            urn
            for urn, aspects in self.contracts.items()
            if aspects["dataContractProperties"].entity == TABLE
            and not aspects["status"].removed
        )

    def apply(self, output: pathlib.Path) -> List[str]:
        """Applies a run's contract writes; returns the contracts it soft-deleted."""
        soft_deleted = []
        for record in json.loads(output.read_text()):
            urn = record.get("entityUrn", "")
            if not urn.startswith("urn:li:dataContract:"):
                continue
            payload = record.get("aspect", {}).get("json")
            if record.get("aspectName") == "dataContractProperties":
                aspects = self.contracts.setdefault(
                    urn, {"status": StatusClass(removed=False)}
                )
                aspects["dataContractProperties"] = (
                    DataContractPropertiesClass.from_obj(payload)
                )
            elif record.get("aspectName") == "status" and urn in self.contracts:
                self.contracts[urn]["status"] = StatusClass.from_obj(payload)
                if payload.get("removed"):
                    soft_deleted.append(urn)
        return soft_deleted

    def _emit_checkpoint(self, mcpw: MetadataChangeProposalWrapper) -> None:
        assert mcpw.entityUrn is not None
        self.checkpoints[mcpw.entityUrn] = mcpw

    def _related(
        self,
        entity_urn: str,
        relationship_types: List[str],
        direction: RelationshipDirection,
    ) -> List[RelatedEntity]:
        if self.fail_reads:
            raise RuntimeError("gms hiccup")
        # The relationship index still lists soft-deleted contracts.
        return [
            RelatedEntity(urn=urn, relationship_type="ContractFor")
            for urn, aspects in self.contracts.items()
            if aspects["dataContractProperties"].entity == entity_urn
        ]

    def _entities(
        self, entity_name: str, urns: List[str], aspects: List[str]
    ) -> Dict[str, Dict[str, Any]]:
        return {
            urn: {
                name: (aspect, None)
                for name, aspect in self.contracts[urn].items()
                if name in aspects
            }
            for urn in urns
            if urn in self.contracts
        }


@dataclass
class Run:
    files: Mapping[str, Union[str, bytes]]
    before: Optional[Callable[[FakeDataHub], None]] = None
    stale_removal: bool = True
    missing_path: bool = False
    fail_safe_threshold: float = 100.0
    bind: bool = True
    config: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Outcome:
    live: List[str]
    skipped: int = 0
    soft_deleted: List[str] = field(default_factory=list)
    failed: bool = False
    build_failed: int = 0
    warnings: List[str] = field(default_factory=list, compare=False)
    warning_contexts: List[str] = field(default_factory=list, compare=False)
    infos: List[str] = field(default_factory=list, compare=False)
    # A warning title this run must report; checked apart from equality.
    warns: Optional[str] = field(default=None, compare=False)


def _run(tmp_path: pathlib.Path, datahub: FakeDataHub, index: int, run: Run) -> Outcome:
    contract_dir = tmp_path / f"contracts{index}"
    contract_dir.mkdir()
    for name, body in run.files.items():
        content = body.encode() if isinstance(body, str) else body
        (contract_dir / name).write_bytes(content)
    if run.before:
        run.before(datahub)
    output = tmp_path / f"run{index}.json"
    pipeline = Pipeline.create(
        {
            "run_id": f"run-{index}",
            "pipeline_name": "odcs-placement",
            "datahub_api": {"server": GMS_SERVER},
            "source": {
                "type": "odcs",
                "config": {
                    "path": [str(contract_dir)]
                    + ([str(contract_dir / "missing")] if run.missing_path else []),
                    "data_contract_urn": "id",
                    "bind_to_physical_dataset": run.bind,
                    "stateful_ingestion": {
                        "enabled": True,
                        "remove_stale_metadata": run.stale_removal,
                        "fail_safe_threshold": run.fail_safe_threshold,
                    },
                    **run.config,
                },
            },
            "sink": {"type": "file", "config": {"filename": str(output)}},
        }
    )
    pipeline.run()
    datahub.fail_reads = False
    report = cast(ODCSSourceReport, pipeline.source.get_report())
    soft_deleted = datahub.apply(output)
    _assert_every_removal_is_reported(report, soft_deleted)
    return Outcome(
        live=datahub.live_on_table(),
        skipped=report.data_contracts_skipped_existing_contract,
        soft_deleted=sorted(soft_deleted),
        failed=bool(report.failures),
        build_failed=report.data_contracts_skipped_build_failed,
        warnings=[str(w.title) for w in report.warnings],
        warning_contexts=[" ".join(map(str, w.context)) for w in report.warnings],
        infos=[str(i.title) for i in report.infos],
    )


def _assert_every_removal_is_reported(
    report: ODCSSourceReport, soft_deleted: List[str]
) -> None:
    """No silent deletion: each soft-deleted contract is named in the report."""
    named = " ".join(
        [*report.soft_deleted_stale_entities]
        + [c for entry in [*report.infos, *report.warnings] for c in entry.context]
    )
    unreported = [urn for urn in soft_deleted if urn not in named]
    assert not unreported, f"soft-deleted without a report entry: {unreported}"


def _fail_reads(datahub: FakeDataHub) -> None:
    datahub.fail_reads = True


SCENARIOS = {
    "first-write": (
        [Run({"c.yaml": _contract()})],
        [Outcome(live=[OURS])],
    ),
    "entry-gains-an-id": (
        [
            Run({"c.yaml": _contract()}),
            Run({"c.yaml": _contract(entries=["orders#ord"])}),
        ],
        [
            Outcome(live=[OURS]),
            Outcome(live=["urn:li:dataContract:c1/ord"], soft_deleted=[OURS]),
        ],
    ),
    "entry-id-changes": (
        [
            Run({"c.yaml": _contract(entries=["orders#a"])}),
            Run({"c.yaml": _contract(entries=["orders#b"])}),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/a"]),
            Outcome(
                live=["urn:li:dataContract:c1/b"],
                soft_deleted=["urn:li:dataContract:c1/a"],
            ),
        ],
    ),
    "entry-gains-an-id-without-stale-removal": (
        [
            Run({"c.yaml": _contract()}, stale_removal=False),
            Run({"c.yaml": _contract(entries=["orders#ord"])}, stale_removal=False),
        ],
        # The old contract is not removed, so it keeps the new one off the table.
        [Outcome(live=[OURS]), Outcome(live=[OURS], skipped=1)],
    ),
    "entry-id-changes-without-stale-removal": (
        [
            Run({"c.yaml": _contract(entries=["orders#a"])}, stale_removal=False),
            Run({"c.yaml": _contract(entries=["orders#b"])}, stale_removal=False),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/a"]),
            Outcome(live=["urn:li:dataContract:c1/a"], skipped=1),
        ],
    ),
    "sibling-entry-added-before": (
        [
            Run({"c.yaml": _contract(entries=["orders"])}),
            Run({"c.yaml": _contract(entries=["early", "orders"])}),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS], skipped=1)],
    ),
    "sibling-entry-added-after": (
        [
            Run({"c.yaml": _contract(entries=["orders"])}),
            Run({"c.yaml": _contract(entries=["orders", "late"])}),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS], skipped=1)],
    ),
    "two-files-one-table": (
        [
            Run({"a.yaml": _contract("c1"), "b.yaml": _contract("c2")}),
            Run({"a.yaml": _contract("c1"), "b.yaml": _contract("c2")}),
        ],
        [Outcome(live=[OURS], skipped=1), Outcome(live=[OURS], skipped=1)],
    ),
    "hand-written-first": (
        [
            Run({"c.yaml": _contract()}, before=lambda d: d.put(HAND_WRITTEN)),
            Run({"c.yaml": _contract()}),
        ],
        [
            Outcome(live=[HAND_WRITTEN], skipped=1),
            Outcome(live=[HAND_WRITTEN], skipped=1),
        ],
    ),
    "hand-written-added-later": (
        [
            Run({"c.yaml": _contract()}),
            Run({"c.yaml": _contract()}, before=lambda d: d.put(HAND_WRITTEN)),
        ],
        # Nothing new is written beside it, and ours is not deleted.
        [Outcome(live=[OURS]), Outcome(live=[OURS, HAND_WRITTEN], skipped=1)],
    ),
    "soft-deleted-other": (
        [
            Run(
                {"c.yaml": _contract()},
                before=lambda d: d.put(HAND_WRITTEN, removed=True),
            )
        ],
        [Outcome(live=[OURS])],
    ),
    "legacy-dataset-keyed": (
        [
            Run(
                {"c.yaml": _contract()},
                before=lambda d: d.put(odcs_data_contract_urn(TABLE)),
            )
        ],
        [Outcome(live=[odcs_data_contract_urn(TABLE)], skipped=1)],
    ),
    "lookup-fails": (
        [
            Run({"c.yaml": _contract()}),
            Run({"c.yaml": _contract()}, before=_fail_reads),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS])],
    ),
    "contract-id-renamed": (
        [Run({"c.yaml": _contract("c1")}), Run({"c.yaml": _contract("c2")})],
        [
            Outcome(live=[OURS]),
            Outcome(live=["urn:li:dataContract:c2/orders"], soft_deleted=[OURS]),
        ],
    ),
    "contract-id-renamed-while-a-file-is-skipped": (
        [
            Run({"c.yaml": _contract("c1")}),
            Run(
                {
                    "c.yaml": _contract("c2"),
                    "broken.yaml": "kind: DataContract\nid: [unclosed\n",
                }
            ),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS], skipped=1)],
    ),
    "entry-moves-while-a-sibling-takes-its-table": (
        [
            Run({"c.yaml": _contract()}),
            Run({"c.yaml": _contract(entries=["orders@other", "orders_v2"])}),
        ],
        [Outcome(live=[OURS]), Outcome(live=["urn:li:dataContract:c1/orders_v2"])],
    ),
    "two-contracts-trade-tables": (
        [
            Run({"c.yaml": _contract(entries=["a", "b@other"])}),
            Run({"c.yaml": _contract(entries=["a@other", "b"])}),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/a"]),
            Outcome(live=["urn:li:dataContract:c1/b"]),
        ],
    ),
    "held-blocker-read-later-moves-away": (
        [
            Run(
                {
                    "b.yaml": _contract("c1"),
                    "d.yaml": _contract("c3", ["x@other"]),
                }
            ),
            Run(
                {
                    "a.yaml": _contract("c2", ["new"]),
                    "b.yaml": _contract("c1", ["orders@other"]),
                }
            ),
        ],
        [
            Outcome(live=[OURS]),
            Outcome(
                live=["urn:li:dataContract:c2/new"],
                soft_deleted=["urn:li:dataContract:c3/x"],
            ),
        ],
    ),
    "two-held-contracts-want-one-table": (
        [
            Run({"x.yaml": _contract("c1")}),
            Run({"a.yaml": _contract("c2"), "b.yaml": _contract("c3")}),
        ],
        [
            Outcome(live=[OURS]),
            Outcome(
                live=["urn:li:dataContract:c2/orders"], skipped=1, soft_deleted=[OURS]
            ),
        ],
    ),
    "contract-id-renamed-beside-a-contract-without-schema": (
        [
            Run({"c.yaml": _contract("c1")}),
            Run(
                {
                    "c.yaml": _contract("c2"),
                    "empty.yaml": _contract("c9").split("\nschema:")[0] + "\n",
                }
            ),
        ],
        [
            Outcome(live=[OURS]),
            Outcome(live=["urn:li:dataContract:c2/orders"], soft_deleted=[OURS]),
        ],
    ),
    "contract-id-renamed-while-a-path-is-missing": (
        [
            Run({"c.yaml": _contract("c1")}),
            Run({"c.yaml": _contract("c2")}, missing_path=True),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS], skipped=1)],
    ),
    "entry-gains-an-id-beside-a-hand-written-contract": (
        [
            Run({"c.yaml": _contract()}),
            Run(
                {"c.yaml": _contract(entries=["orders#ord"])},
                before=lambda d: d.put(HAND_WRITTEN),
            ),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS, HAND_WRITTEN], skipped=1)],
    ),
    "entry-moves-to-a-table-with-a-hand-written-contract": (
        [
            Run({"c.yaml": _contract()}),
            Run(
                {"c.yaml": _contract(entries=["orders@other"])},
                before=lambda d: d.put(HAND_WRITTEN, entity=OTHER_TABLE),
            ),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS], skipped=1)],
    ),
    "held-entry-superseded-by-a-later-entry-with-its-urn": (
        [
            Run({"a.yaml": _contract("c0", ["x"])}),
            # Both entries key c1/y: the first read takes TABLE, where c0/x is no
            # longer written; the second is reported and its table keeps what it had.
            Run({"a.yaml": _contract("c1", ["y", "y@other"])}),
        ],
        [
            Outcome(live=["urn:li:dataContract:c0/x"]),
            Outcome(
                live=["urn:li:dataContract:c1/y"],
                skipped=1,
                soft_deleted=["urn:li:dataContract:c0/x"],
                warns="Physical table already has a data contract",
            ),
        ],
    ),
    "held-entry-with-an-old-key-superseded-by-a-later-entry-with-its-urn": (
        [
            Run(
                {
                    "a.yaml": _contract("c0", ["x"]),
                    "b.yaml": _contract("c1", ["y@other"]),
                }
            ),
            # y gains id "yid", so c1/y (which now also links TABLE) is its old
            # key; the entry is held on TABLE by c0/x, and a second y entry
            # with that urn, bound to the other table, is skipped.
            Run(
                {"b.yaml": _contract("c1", ["y#yid", "y#yid@other"])},
                before=lambda d: d.put("urn:li:dataContract:c1/y"),
            ),
        ],
        [
            Outcome(live=["urn:li:dataContract:c0/x"]),
            # The first entry read takes TABLE, replacing c1/y and c0/x there.
            Outcome(
                live=["urn:li:dataContract:c1/yid"],
                skipped=1,
                soft_deleted=["urn:li:dataContract:c0/x", "urn:li:dataContract:c1/y"],
            ),
        ],
    ),
    "held-entry-gains-an-id": (
        [
            Run({"a.yaml": _contract(), "d.yaml": _contract("c3", ["x@other"])}),
            Run(
                {"a.yaml": _contract(entries=["orders#ord"])},
                # c3/x, which the previous run wrote, now also links the table.
                before=lambda d: d.put("urn:li:dataContract:c3/x"),
            ),
        ],
        [
            Outcome(live=[OURS]),
            Outcome(
                live=["urn:li:dataContract:c1/ord"],
                soft_deleted=[OURS, "urn:li:dataContract:c3/x"],
            ),
        ],
    ),
    "contract-is-retired": (
        [
            Run({"c.yaml": _contract()}),
            Run({"c.yaml": _contract(status="retired")}),
        ],
        [Outcome(live=[OURS]), Outcome(live=[], soft_deleted=[OURS])],
    ),
    "retired-entry-keyed-by-its-id": (
        [
            Run({"c.yaml": _contract(entries=["orders#ord"])}),
            Run(
                {"c.yaml": _contract(entries=["orders#ord"], status="retired")},
                stale_removal=False,
            ),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/ord"]),
            Outcome(live=[], soft_deleted=["urn:li:dataContract:c1/ord"]),
        ],
    ),
    "entry-with-a-blank-key-keeps-the-earlier-contract": (
        [
            Run({"c.yaml": _contract()}),
            Run({"c.yaml": _with_blank_entry_name(_contract())}),
        ],
        [Outcome(live=[OURS]), Outcome(live=[OURS])],
    ),
    "lookup-fails-while-an-entry-gains-an-id": (
        [
            Run({"c.yaml": _contract()}),
            Run({"c.yaml": _contract(entries=["orders#ord"])}, before=_fail_reads),
            Run({"c.yaml": _contract(entries=["orders#ord"])}),
        ],
        [
            Outcome(live=[OURS]),
            Outcome(live=[OURS]),
            Outcome(live=["urn:li:dataContract:c1/ord"], soft_deleted=[OURS]),
        ],
    ),
    "entry-without-assertions-goes-while-another-new-key-waits": (
        [
            Run(
                {
                    "a.yaml": _contract("c1", ["a"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
            # c1/i1 waits for c9/z, but c1/a is a's current key: a has no
            # assertions, so its contract is left to stale removal, as reported.
            Run(
                {
                    "a.yaml": _without_assertions(
                        _contract("c1", ["a", "x#i1@other"]), "a"
                    ),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/a"]),
            Outcome(live=[], skipped=1, soft_deleted=["urn:li:dataContract:c1/a"]),
        ],
    ),
    "entry-gains-an-id-while-a-new-entry-read-first-binds-its-table": (
        [
            Run({"a.yaml": _contract("c1", ["a"])}),
            # b is read first and held on TABLE, but waits for c1/a, a's old key:
            # a (now c1/i1) takes TABLE, replacing c1/a, and b is reported.
            Run({"a.yaml": _contract("c1", ["b", "a#i1"])}),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/a"]),
            Outcome(
                live=["urn:li:dataContract:c1/i1"],
                skipped=1,
                soft_deleted=["urn:li:dataContract:c1/a"],
            ),
        ],
    ),
    "new-key-too-long-keeps-the-old-contract": (
        [
            Run({"a.yaml": _contract("c1", ["a"])}),
            Run({"a.yaml": _contract("c1", ["a#" + "k" * 600])}),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/a"]),
            Outcome(
                live=["urn:li:dataContract:c1/a"],
                warns="ODCS data contracts kept for a schema entry's new key",
            ),
        ],
    ),
    "entry-changes-id-and-table-while-its-new-table-is-held": (
        [
            Run(
                {
                    "a.yaml": _contract("c1", ["a"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
            # c1/i1 waits for c9/z, still written on the other table, so c1/a
            # (its old key) stays on TABLE, and c2/n waits for it.
            Run(
                {
                    "a.yaml": _contract("c1", ["a#i1@other"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                    "n.yaml": _contract("c2", ["n"]),
                }
            ),
            # c9/z gone: c1/i1 takes the other table and c2/n takes TABLE.
            Run(
                {
                    "a.yaml": _contract("c1", ["a#i1@other"]),
                    "n.yaml": _contract("c2", ["n"]),
                }
            ),
        ],
        [
            Outcome(live=["urn:li:dataContract:c1/a"]),
            Outcome(
                live=["urn:li:dataContract:c1/a"],
                skipped=2,
                warns="ODCS data contracts kept for a schema entry's new key",
            ),
            Outcome(
                live=["urn:li:dataContract:c2/n"],
                soft_deleted=["urn:li:dataContract:c1/a", "urn:li:dataContract:c9/z"],
            ),
        ],
    ),
}


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.parametrize("name", list(SCENARIOS))
def test_contract_placement_over_runs(tmp_path: pathlib.Path, name: str) -> None:
    runs, expected = SCENARIOS[name]
    datahub = FakeDataHub()
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        outcomes = [_run(tmp_path, datahub, i, run) for i, run in enumerate(runs)]
    assert outcomes == expected
    for outcome, want in zip(outcomes, expected, strict=True):
        if want.warns:
            assert want.warns in outcome.warnings


OTHER_TABLE = "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.other,PROD)"

# Runs after which TABLE has exactly one live contract, whatever else happens.
EXACTLY_ONE = {
    "id-change-while-stale-removal-is-skipped": [
        Run({"c.yaml": _contract(entries=["orders", "other@other"])}),
        Run(
            {"c.yaml": _contract(entries=["orders#ord", "other@other"])},
            fail_safe_threshold=1.0,
        ),
    ],
    "two-files-share-a-contract-id": [
        Run({"b.yaml": _contract("c1", ["y"])}),
        Run({"a.yaml": _contract("c1", ["x"]), "b.yaml": _contract("c1", ["y"])}),
    ],
}


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.parametrize("name", list(EXACTLY_ONE))
def test_table_keeps_exactly_one_live_contract(
    tmp_path: pathlib.Path, name: str
) -> None:
    datahub = FakeDataHub()
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        for index, run in enumerate(EXACTLY_ONE[name]):
            outcome = _run(tmp_path, datahub, index, run)
            assert len(outcome.live) == 1, (index, outcome)


@time_machine.travel(FROZEN_TIME, tick=False)
def test_held_contract_that_fails_to_write_keeps_the_old_one(
    tmp_path: pathlib.Path,
) -> None:
    datahub = FakeDataHub()
    original = ODCSSource._emit_data_contract

    def emit(self: ODCSSource, *args: Any, **kwargs: Any) -> Any:
        if kwargs.get("contract_urn") == "urn:li:dataContract:c2/orders":
            raise ValueError("bad aspect")
        return original(self, *args, **kwargs)

    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        first = _run(tmp_path, datahub, 0, Run({"c.yaml": _contract("c1")}))
        with patch.object(ODCSSource, "_emit_data_contract", emit):
            second = _run(tmp_path, datahub, 1, Run({"c.yaml": _contract("c2")}))
    assert first == Outcome(live=[OURS])
    assert second == Outcome(live=[OURS], build_failed=1)
    assert "Could not write a held ODCS data contract" in second.warnings


def test_held_contract_that_fails_to_write_stops_the_one_taking_its_table(
    tmp_path: pathlib.Path,
) -> None:
    """Two contracts trade tables; one fails to write, so it stays on TABLE and
    the other must not be written there too."""
    datahub = FakeDataHub()
    original = ODCSSource._emit_data_contract

    def emit(self: ODCSSource, *args: Any, **kwargs: Any) -> Any:
        if kwargs.get("contract_urn") == "urn:li:dataContract:c1/a":
            raise ValueError("bad aspect")
        return original(self, *args, **kwargs)

    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        first = _run(
            tmp_path, datahub, 0, Run({"c.yaml": _contract(entries=["a", "b@other"])})
        )
        with patch.object(ODCSSource, "_emit_data_contract", emit):
            second = _run(
                tmp_path,
                datahub,
                1,
                Run({"c.yaml": _contract(entries=["a@other", "b"])}),
            )
    assert first == Outcome(live=["urn:li:dataContract:c1/a"])
    assert second == Outcome(
        live=["urn:li:dataContract:c1/a"], skipped=1, build_failed=1
    )


def _live_by_table(datahub: FakeDataHub) -> Dict[str, List[str]]:
    tables: Dict[str, List[str]] = {}
    for urn, aspects in sorted(datahub.contracts.items()):
        if not aspects["status"].removed:
            tables.setdefault(aspects["dataContractProperties"].entity, []).append(urn)
    return tables


def _c(name: str) -> str:
    return f"urn:li:dataContract:{name}"


# Each: runs, the contract whose write raises in the last run (or None), and
# the live contracts per table after the last run.
LEFT_AS_BEFORE = {
    "a-write-raises-while-files-are-read": (
        [
            Run({"a.yaml": _contract("c1", ["a"])}),
            Run(
                {
                    "a.yaml": _contract("c1", ["a@other"]),
                    "n.yaml": _contract("c2", ["n"]),
                }
            ),
        ],
        _c("c1/a"),
        {TABLE: [_c("c1/a")]},
    ),
    "a-write-raises-while-stale-removal-is-skipped": (
        [
            Run({"a.yaml": _contract("c1", ["a"])}),
            Run(
                {
                    "a.yaml": _contract("c1", ["a@other"]),
                    "n.yaml": _contract("c2", ["n"]),
                },
                fail_safe_threshold=1.0,
            ),
        ],
        _c("c1/a"),
        {TABLE: [_c("c1/a")]},
    ),
    "a-replacing-write-raises": (
        [
            Run({"a.yaml": _contract("c1", ["orders"])}),
            Run({"a.yaml": _contract("c1", ["orders#ord"])}),
        ],
        _c("c1/ord"),
        {TABLE: [OURS]},
    ),
    "a-held-write-raises-so-its-blockers-stay": (
        [
            Run(
                {
                    "a.yaml": _contract("c1", ["a"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
            Run(
                {
                    "a.yaml": _contract("c1", ["a@other"]),
                    "n.yaml": _contract("c2", ["n"]),
                }
            ),
        ],
        _c("c2/n"),
        {TABLE: [_c("c1/a")], OTHER_TABLE: [_c("c9/z")]},
    ),
    "an-entry-changes-id-and-table-and-its-new-contract-waits": (
        [
            Run(
                {
                    "a.yaml": _contract("c1", ["a"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
            Run(
                {
                    "a.yaml": _contract("c1", ["a#i1@other"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
        ],
        None,
        {TABLE: [_c("c1/a")], OTHER_TABLE: [_c("c9/z")]},
    ),
    "a-new-entry-on-the-table-of-one-that-gained-an-id-and-moved": (
        [
            Run(
                {
                    "a.yaml": _contract("c2", ["b"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
            # c2/b is b's old key, not a's to replace: it stays while c2/i2
            # waits for c9/z, and a waits for it.
            Run(
                {
                    "a.yaml": _contract("c2", ["a", "b#i2@other"]),
                    "z.yaml": _contract("c9", ["z@other"]),
                }
            ),
        ],
        None,
        {TABLE: [_c("c2/b")], OTHER_TABLE: [_c("c9/z")]},
    ),
    "a-second-file-with-the-contract-id-keeps-its-earlier-contract": (
        [
            Run({"b.yaml": _contract("c1", ["b@other"])}),
            # a.yaml is read first and takes contract id c1; b.yaml's entries
            # get no contract, and the one an earlier run wrote is kept.
            Run(
                {
                    "a.yaml": _contract("c1", ["a"]),
                    "b.yaml": _contract("c1", ["b@other"]),
                }
            ),
        ],
        None,
        {TABLE: [_c("c1/a")], OTHER_TABLE: [_c("c1/b")]},
    ),
    "a-second-file-with-the-contract-id-keeps-its-contract-on-a-shared-table": (
        [
            Run({"b.yaml": _contract("c1", ["b"])}),
            # a.yaml takes contract id c1 and binds the same table: b.yaml's
            # earlier contract is kept there, not replaced as an old key of c1.
            Run(
                {
                    "a.yaml": _contract("c1", ["a"]),
                    "b.yaml": _contract("c1", ["b"]),
                }
            ),
        ],
        None,
        {TABLE: [_c("c1/b")]},
    ),
    "held-entry-after-a-written-one-with-its-urn": (
        [
            Run({"a.yaml": _contract("c0", ["x"])}),
            Run({"a.yaml": _contract("c1", ["y@other", "y"])}),
        ],
        None,
        {TABLE: [_c("c0/x")], OTHER_TABLE: [_c("c1/y")]},
    ),
    "two-held-entries-share-a-urn": (
        [
            Run(
                {
                    "a.yaml": _contract("c0", ["x"]),
                    "b.yaml": _contract("c9", ["z@other"]),
                }
            ),
            Run({"a.yaml": _contract("c1", ["y", "y@other"])}),
        ],
        None,
        {TABLE: [_c("c1/y")], OTHER_TABLE: [_c("c9/z")]},
    ),
}


@pytest.mark.parametrize("name", list(LEFT_AS_BEFORE))
def test_no_table_loses_its_contract(tmp_path: pathlib.Path, name: str) -> None:
    runs, failing, expected = LEFT_AS_BEFORE[name]
    datahub = FakeDataHub()
    original = ODCSSource._emit_data_contract

    def emit(self: ODCSSource, *args: Any, **kwargs: Any) -> Any:
        if kwargs.get("contract_urn") == failing:
            raise ValueError("bad aspect")
        return original(self, *args, **kwargs)

    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        for i, run in enumerate(runs[:-1]):
            _run(tmp_path, datahub, i, run)
        with patch.object(ODCSSource, "_emit_data_contract", emit):
            _run(tmp_path, datahub, len(runs) - 1, runs[-1])
    assert _live_by_table(datahub) == expected


_PAUSED = "Stale removal paused: part of the ODCS run couldn't be read"
_LFS_POINTER = (
    "version https://git-lfs.github.com/spec/v1\noid sha256:4d7a21\nsize 12345\n"
)


@pytest.mark.parametrize(
    "broken, config",
    [
        (_contract("c2", ["b"]) + "tags: [unclosed\n", {}),
        ("", {}),
        ("apiVersion: v3.1.0\nkind: DataContract\nschema: 5\n", {}),
        (
            "apiVersion: v3.1.0\nkind: DataContract\nversion: 1.0.0\n",
            {"strict_validation": True},
        ),
        ("apiVersion: v9.9.9\nkind: DataContract\nid: c2\n", {}),
        ("apiVersion: 3\nkind: DataContract\nid: c2\n", {}),
        ("id: c2\nstatus: 5\nschema:\n  - {}\n", {}),
        (
            "apiVersion: v3.1.0\nkind: DataContrct\nid: c2\n",
            {"strict_validation": True},
        ),
        ("apiVersion: v3.1.0\nid: c2\n", {"strict_validation": True}),
        (_LFS_POINTER, {}),
        ("\ufeffkind: DataContract\nid: [unclosed\n", {}),
        ("id: c2\nschema: [{name: b}]\ntags: [unclosed\n", {}),
        ("- " + _contract("c2", ["b"]).replace("\n", "\n  "), {}),
        ("<<<<<<< HEAD\n" + _contract("c2", ["b"]), {}),
        (_contract("c2", ["b"]).encode("utf-16"), {}),
        (_contract("c2", ["b"]).encode("utf-16-le"), {}),
        (_contract("c2", ["b"]).encode("utf-16-be"), {}),
        (b"\0GITCRYPT\0" + bytes(range(1, 200)), {}),
        (
            "# ours\n  apiVersion: v3.1.0\n  id: c2\n  tags: [unclosed\n",
            {},
        ),
        ("apiVersion: v3\nid: c2\nschema:\n  - name: b\ntags: [unclosed\n", {}),
        ("apiVersion: v3\n  kind: DataContract\nid: c2\n", {}),
        ((_contract("c2", ["b"]) + "tags: [unclosed\n").replace("\n", "\r"), {}),
        (
            f"description:\n  purpose: {'x' * 300_000}\n"
            + _contract("c2", ["b"])
            + "tags: [unclosed\n",
            {},
        ),
    ],
    ids=[
        "unparseable",
        "empty",
        "invalid",
        "fails-strict",
        "unsupported-version",
        "raises",
        "no-kind",
        "kind-typo",
        "no-kind-or-schema",
        "git-lfs-pointer",
        "byte-order-mark",
        "no-kind-inline-schema",
        "became-a-list",
        "merge-conflict",
        "utf-16",
        "utf-16-without-mark",
        "utf-16-big-endian-without-mark",
        "git-crypt-locked",
        "all-indented",
        "no-kind-short-version",
        "indented-kind-short-version",
        "carriage-returns",
        "kind-far-into-the-file",
    ],
)
def test_unbound_run_keeps_what_an_unreadable_contract_wrote(
    tmp_path: pathlib.Path, broken: Union[str, bytes], config: Dict[str, Any]
) -> None:
    datahub = FakeDataHub()
    # strict_validation needs the server's host and port.
    files = {
        name: _contract(contract_id, [entry]).replace(
            "    type: postgres\n",
            "    type: postgres\n    host: db.example.internal\n    port: 5432\n",
        )
        for name, contract_id, entry in (("a.yaml", "c1", "a"), ("b.yaml", "c2", "b"))
    }
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        _run(tmp_path, datahub, 0, Run(files, bind=False, config=config))
        broken_run = _run(
            tmp_path,
            datahub,
            1,
            Run({**files, "b.yaml": broken}, bind=False, config=config),
        )
        # Kept urns stay in the checkpoint, so deleting the file still cleans up.
        gone_run = _run(
            tmp_path,
            datahub,
            2,
            Run({"a.yaml": files["a.yaml"]}, bind=False, config=config),
        )
    # Datasets and assertions too, which soft_deleted leaves out.
    assert '"removed": true' not in (tmp_path / "run1.json").read_text()
    assert broken_run.soft_deleted == []
    assert _PAUSED in broken_run.warnings
    [context] = [c for c in broken_run.warning_contexts if c.startswith("unread=")]
    assert "b.yaml" in context and "a.yaml" not in context
    assert gone_run.soft_deleted == [_c("c2/b")]
    assert _PAUSED not in gone_run.warnings


@pytest.mark.parametrize("bind", [True, False], ids=["bound", "unbound"])
def test_yaml_that_is_no_contract_does_not_pause_stale_removal(
    tmp_path: pathlib.Path, bind: bool
) -> None:
    """Directories are scanned for every .yaml, so a file that is never going to
    be a contract would otherwise stop cleanup in every run."""
    datahub = FakeDataHub()
    others = {
        "compose.yaml": "services:\n  web:\n    image: nginx\n",
        "deploy.yaml": "apiVersion: apps/v1\nkind: Deployment\nmetadata: {}\n",
        "Chart.yaml": "apiVersion: v2\nname: web\nversion: 1.0.0\n",
        "numeric.yaml": "apiVersion: 2\nname: web\n",
        "list.yaml": "- a\n- b\n",
        "scalar.yaml": "hello\n",
        "comments.yaml": "# nothing here\n",
        "avro.yaml": "schema:\n  type: record\n",
        "multi.yaml": "apiVersion: v1\nkind: Service\n---\nkind: Deployment\n",
        "indented.yaml": "  apiVersion: v1\n  kind: Service\n  schema:\n    - a\n",
        "helm.yaml": "kind: Deployment\nname: {{ .Values.name }}\n",
        "tags.yaml": "Resources:\n  Bucket: !Ref Name\n",
        "big.yaml": "k: " + "x" * 2000 + "\n",
        "product.yaml": "apiVersion: v1.0.0\nkind: DataProduct\nid: p\n",
        "configmap.yaml": "apiVersion: v1\nkind: ConfigMap\ndata:\n  c.yaml: |\n"
        + textwrap.indent(_contract("c3", ["c"]), "    "),
    }
    kept = {"a.yaml": _contract("c1", ["a@a"]), **others}
    # Small enough to skip big.yaml, whose size alone must not count either.
    config = {"max_input_file_bytes": 1500}
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        _run(
            tmp_path,
            datahub,
            0,
            Run({**kept, "b.yaml": _contract("c2", ["b@b"])}, bind=bind, config=config),
        )
        second = _run(tmp_path, datahub, 1, Run(kept, bind=bind, config=config))
    assert second.soft_deleted == [_c("c2/b")]
    assert _PAUSED not in second.warnings


def test_a_file_named_in_path_counts_as_a_contract_whatever_it_holds(
    tmp_path: pathlib.Path,
) -> None:
    datahub = FakeDataHub()
    files = {"a.yaml": _contract("c1", ["a"]), "b.yaml": _contract("c2", ["b"])}
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        for i, body in enumerate([files["b.yaml"], "- a\n"]):
            paths = [str(tmp_path / f"contracts{i}" / name) for name in files]
            outcome = _run(
                tmp_path,
                datahub,
                i,
                Run({**files, "b.yaml": body}, bind=False, config={"path": paths}),
            )
    assert outcome.soft_deleted == []
    assert _PAUSED in outcome.warnings


@pytest.mark.parametrize("status, paused", [(404, False), (410, False), (503, True)])
def test_a_url_that_is_gone_does_not_pause_stale_removal(
    tmp_path: pathlib.Path, status: int, paused: bool
) -> None:
    """Like a path that doesn't exist. A server that fails says nothing."""
    datahub = FakeDataHub()
    url = "https://contracts.example.com/b.yaml"

    def response(code: int) -> requests.Response:
        resp = requests.Response()
        resp.status_code = code
        resp.raw = io.BytesIO(_contract("c2", ["b"]).encode())
        return resp

    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        for i, code in enumerate([200, status]):
            config = {"path": [str(tmp_path / f"contracts{i}"), url]}
            with patch(
                "datahub.ingestion.source.common.object_store_files.requests.get",
                return_value=response(code),
            ):
                outcome = _run(
                    tmp_path,
                    datahub,
                    i,
                    Run({"a.yaml": _contract("c1", ["a"])}, bind=False, config=config),
                )
    assert (_PAUSED in outcome.warnings) is paused
    assert outcome.soft_deleted == ([] if paused else [_c("c2/b")])


@pytest.mark.parametrize(
    "code, paused",
    [("NoSuchKey", False), ("SlowDown", True), ("AccessDenied", True)],
)
def test_an_object_that_is_gone_does_not_pause_stale_removal(
    tmp_path: pathlib.Path, code: str, paused: bool
) -> None:
    datahub = FakeDataHub()
    error = ClientError({"Error": {"Code": code}}, "GetObject")
    body = _contract("c2", ["b"]).encode()
    found = {"Body": io.BytesIO(body), "ContentLength": len(body)}
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
        patch(
            "datahub.ingestion.source.aws.aws_common.AwsConnectionConfig.get_s3_client"
        ) as s3_client,
    ):
        s3_client.return_value.get_object.side_effect = [found, error]
        for i in range(2):
            config = {
                "path": [str(tmp_path / f"contracts{i}"), "s3://bucket/b.yaml"],
                "aws_connection": {"aws_region": "us-east-1"},
            }
            outcome = _run(
                tmp_path,
                datahub,
                i,
                Run({"a.yaml": _contract("c1", ["a"])}, bind=False, config=config),
            )
    assert (_PAUSED in outcome.warnings) is paused
    assert outcome.soft_deleted == ([] if paused else [_c("c2/b")])


def test_shared_urn_held_first_and_not_written_says_so(tmp_path: pathlib.Path) -> None:
    # c1/y on TABLE is held first and stays blocked by c0/x, still written; the
    # second entry with that urn is skipped, and its warning must not claim the
    # urn was written elsewhere.
    datahub = FakeDataHub()
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        _run(tmp_path, datahub, 0, Run({"a.yaml": _contract("c0", ["x"])}))
        second = _run(
            tmp_path,
            datahub,
            1,
            Run(
                {
                    "a.yaml": _contract("c0", ["x"]),
                    "b.yaml": _contract("c1", ["y", "y@other"]),
                }
            ),
        )
    assert _live_by_table(datahub) == {TABLE: [_c("c0/x")]}
    assert any(
        f"urn={_c('c1/y')}" in c and "holder=unwritten" in c
        for c in second.warning_contexts
    ), second.warning_contexts


@time_machine.travel(FROZEN_TIME, tick=False)
def test_contract_written_at_the_end_of_the_run_links_to_its_file(
    tmp_path: pathlib.Path,
) -> None:
    datahub = FakeDataHub()
    datahub.graph.execute_graphql.return_value = {
        "__type": {"fields": [{"name": "externalUrl"}]}
    }
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
        patch.object(
            ODCSSource,
            "_contract_source_link",
            lambda self, file, source_uri, from_checkout: f"https://git.example/{file}",
        ),
    ):
        _run(tmp_path, datahub, 0, Run({"c.yaml": _contract()}))
        # d's contract waits on c's, written by the previous run, so it is
        # written once the run knows c's is gone, after e.yaml was read: it
        # must keep its own file's link, not the last file's.
        _run(
            tmp_path,
            datahub,
            1,
            Run(
                {
                    "d.yaml": _contract(contract_id="d"),
                    "e.yaml": _contract(contract_id="e", entries=["items@items"]),
                }
            ),
        )

    assert (
        datahub.contracts["urn:li:dataContract:d/orders"][
            "dataContractProperties"
        ].externalUrl
        == "https://git.example/d.yaml"
    )
    assert (
        datahub.contracts["urn:li:dataContract:e/items"][
            "dataContractProperties"
        ].externalUrl
        == "https://git.example/e.yaml"
    )


def test_retired_contract_keeps_a_urn_a_held_back_contract_keeps(
    tmp_path: pathlib.Path,
) -> None:
    """c1/b is built, then held back by c1/a's failure, so it keeps the urn
    where the earlier run left it; a retired contract with that urn must not
    soft-delete it."""
    datahub = FakeDataHub()
    original = ODCSSource._emit_data_contract

    def emit(self: ODCSSource, *args: Any, **kwargs: Any) -> Any:
        if kwargs.get("contract_urn") == "urn:li:dataContract:c1/a":
            raise ValueError("bad aspect")
        return original(self, *args, **kwargs)

    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        _run(tmp_path, datahub, 0, Run({"c.yaml": _contract(entries=["a", "b@other"])}))
        with patch.object(ODCSSource, "_emit_data_contract", emit):
            second = _run(
                tmp_path,
                datahub,
                1,
                Run(
                    {
                        "c.yaml": _contract(entries=["a@other", "b"]),
                        "r.yaml": _contract(entries=["b@zzz"], status="retired"),
                    }
                ),
            )
    assert "urn:li:dataContract:c1/b" not in second.soft_deleted
    assert second.live == ["urn:li:dataContract:c1/a"]
    assert "Retired ODCS contract shares its urn with one in force" not in second.infos
    assert "Retired ODCS contract's urn kept by a contract not written" in second.infos


@time_machine.travel(FROZEN_TIME, tick=False)
def test_retired_contract_keeps_a_urn_an_unwritten_contract_holds(
    tmp_path: pathlib.Path,
) -> None:
    """c1/b's active entry can't be written (its table's contracts can't be
    read), so a retired contract with that urn must not soft-delete it."""
    datahub = FakeDataHub()

    def before(fake: FakeDataHub) -> None:
        fake.put("urn:li:dataContract:c1/b", entity=OTHER_TABLE)
        _fail_reads(fake)

    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        outcome = _run(
            tmp_path,
            datahub,
            0,
            Run(
                {
                    "c.yaml": _contract(entries=["b"]),
                    "r.yaml": _contract(entries=["b@zzz"], status="retired"),
                },
                before=before,
            ),
        )
    assert "urn:li:dataContract:c1/b" not in outcome.soft_deleted


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.parametrize("bind", [True, False], ids=["bound", "unbound"])
def test_retired_contract_deletes_nothing_while_part_of_the_run_is_unread(
    tmp_path: pathlib.Path, bind: bool
) -> None:
    """A file this run couldn't read may still put the urn in force."""
    datahub = FakeDataHub()
    with (
        patch(
            "datahub.ingestion.run.pipeline.DataHubGraph", return_value=datahub.graph
        ),
        patch(
            "datahub.ingestion.source.state_provider."
            "datahub_ingestion_checkpointing_provider.DataHubGraph",
            return_value=datahub.graph,
        ),
    ):
        _run(tmp_path, datahub, 0, Run({"c.yaml": _contract()}, bind=bind))
        outcome = _run(
            tmp_path,
            datahub,
            1,
            Run(
                {
                    "c.yaml": _contract(status="retired"),
                    "bad.yaml": "kind: DataContract\nid: [unclosed\n",
                },
                bind=bind,
            ),
        )
    assert OURS not in outcome.soft_deleted
    assert (
        "Retired ODCS contract's data contract kept: part of the run unread"
        in outcome.infos
    )
