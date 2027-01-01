"""Randomized multi-run checks of ODCS data contract placement.

A scenario is a few runs of ODCS files (contracts with schema entries bound to
a few tables), with optional faults: an unreadable file, a contract whose build
raises, a table whose contract lookup fails. After each run the requirements
(no table bound this run loses its contract, none gets two, no entry loses its
contract) are checked against a fake DataHub; then the last config runs twice more with
no faults and must settle; then the whole scenario runs again with the files'
read order reversed and must reach the same shape.
"""

import pathlib
import random
import tempfile
from typing import Any, Dict, List, Optional, Set, Tuple
from unittest.mock import patch

from datahub.ingestion.graph.openapi import RelatedEntity, RelationshipDirection
from datahub.ingestion.source.odcs.odcs_source import ODCSSource
from datahub.utilities.lossy_collections import LossyList
from tests.unit.odcs.test_odcs_contract_placement import (
    FakeDataHub,
    Run,
    _contract,
    _run,
)

TABLES = ["t0", "t1", "t2", "t3"]
CONTRACT_IDS = ["c1", "c2", "c3"]
ENTRY_NAMES = ["a", "b"]
ENTRY_IDS = [None, None, "i1", "i2"]

Entry = Tuple[str, Optional[str], str]  # name, id, table


def table_urn(table: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.{table},PROD)"


def contract_urn(contract_id: str, entry: Entry) -> str:
    name, entry_id, _ = entry
    return f"urn:li:dataContract:{contract_id}/{entry_id or name}"


def generate(seed: int) -> Dict[str, Any]:
    """Small scenarios first: the run, file and entry counts grow with the seed."""
    rng = random.Random(seed)
    size = 1 + seed % 3
    # Contested scenarios have config errors (entries sharing a table or a urn),
    # where which entry wins may follow read order by design.
    contested = rng.random() < 0.3
    runs = []
    for _ in range(rng.randint(2, 2 + size // 2)):
        free_tables = rng.sample(TABLES, len(TABLES))
        files: Dict[str, Dict[str, Any]] = {}
        # Each file its own contract id: a shared id is a config error where the
        # first file read wins by design.
        contract_ids = rng.sample(CONTRACT_IDS, rng.randint(1, min(size + 1, 3)))
        for contract_id in contract_ids:
            entries: List[Entry] = []
            for _ in range(rng.randint(1, 2)):
                name, entry_id = rng.choice(ENTRY_NAMES), rng.choice(ENTRY_IDS)
                if contested:
                    table = rng.choice(TABLES)
                elif not free_tables or any(
                    (entry_id or name) == (e[1] or e[0]) for e in entries
                ):
                    continue
                else:
                    table = free_tables.pop()
                entries.append((name, entry_id, table))
            if entries:
                files[f"f{len(files)}"] = {"cid": contract_id, "entries": entries}
        if not files:
            continue
        run: Dict[str, Any] = {"files": files, "unreadable": None}
        urns = sorted(
            {contract_urn(f["cid"], e) for f in files.values() for e in f["entries"]}
        )
        roll = rng.random()
        if roll < 0.15:
            run["unreadable"] = rng.choice(sorted(files))
        elif roll < 0.30:
            run["fail_build"] = rng.choice(urns)
        elif roll < 0.45:
            run["fail_lookup"] = rng.choice(TABLES)
        runs.append(run)
    if len(runs) < 2:
        # Too few runs with files: draw again from a seed past the normal range.
        return {**generate(seed + 1_000_000), "seed": seed}
    return {"seed": seed, "contested": contested, "runs": runs}


class _FaultyDataHub(FakeDataHub):
    def __init__(self) -> None:
        super().__init__()
        self.fail_tables: Set[str] = set()
        # The warning titles of the last run, so a documented loss can be
        # checked for its warning.
        self.last_warnings: List[str] = []

    def _related(
        self,
        entity_urn: str,
        relationship_types: List[str],
        direction: RelationshipDirection,
    ) -> List[RelatedEntity]:
        if entity_urn in self.fail_tables:
            raise RuntimeError("gms hiccup")
        return super()._related(entity_urn, relationship_types, direction)


def _live_by_table(datahub: FakeDataHub) -> Dict[str, List[str]]:
    tables: Dict[str, List[str]] = {}
    for urn, aspects in sorted(datahub.contracts.items()):
        if not aspects["status"].removed:
            tables.setdefault(aspects["dataContractProperties"].entity, []).append(urn)
    return tables


def _render(run: Dict[str, Any], reverse: bool, clean: bool) -> Dict[str, str]:
    names = sorted(run["files"])
    rendered = {}
    for i, name in enumerate(names):
        spec = run["files"][name]
        # Reversing the names reverses the read order (files are read sorted).
        file_name = f"f{len(names) - 1 - i}.yaml" if reverse else f"{name}.yaml"
        if not clean and run.get("unreadable") == name:
            rendered[file_name] = "kind: DataContract\nid: [unclosed\n"
        else:
            rendered[file_name] = _contract(
                spec["cid"],
                [f"{n}{'#' + i_ if i_ else ''}@{t}" for n, i_, t in spec["entries"]],
            )
    return rendered


def _fault(run: Dict[str, Any], clean: bool) -> str:
    if clean:
        return "none"
    for key in ("unreadable", "fail_build", "fail_lookup"):
        if run.get(key):
            return key
    return "none"


def _targets(run: Dict[str, Any], readable_only: bool = False) -> Dict[str, List[str]]:
    """Table urn -> urns of the entries bound to it, unreadable files included
    unless readable_only."""
    targets: Dict[str, List[str]] = {}
    for name, spec in run["files"].items():
        if readable_only and run.get("unreadable") == name:
            continue
        for entry in spec["entries"]:
            targets.setdefault(table_urn(entry[2]), []).append(
                contract_urn(spec["cid"], entry)
            )
    return targets


_lossy_init = LossyList.__init__


def _unbounded_lossy_init(self: LossyList, max_elements: int = 10) -> None:
    _lossy_init(self, max_elements=1_000_000)


def _one_run(
    tmp: pathlib.Path,
    datahub: _FaultyDataHub,
    index: int,
    run: Dict[str, Any],
    reverse: bool,
    clean: bool,
) -> Optional[str]:
    """Runs once; returns an error message if the run itself broke."""
    original = ODCSSource._emit_data_contract
    failing = None if clean else run.get("fail_build")

    def emit(self: ODCSSource, *args: Any, **kwargs: Any) -> Any:
        if failing and kwargs.get("contract_urn") == failing:
            raise ValueError("injected build failure")
        return original(self, *args, **kwargs)

    if not clean and run.get("fail_lookup"):
        datahub.fail_tables = {table_urn(run["fail_lookup"])}
    try:
        with (
            patch.object(ODCSSource, "_emit_data_contract", emit),
            # Report lists keep a random sample past 10 entries; keep them all so
            # the reported-removal check sees everything the source reported.
            patch.object(LossyList, "__init__", _unbounded_lossy_init),
        ):
            datahub.last_warnings = []
            outcome = _run(tmp, datahub, index, Run(_render(run, reverse, clean)))
            datahub.last_warnings = outcome.warnings
    except AssertionError as e:
        kind = (
            "unreported-removal"
            if str(e).startswith("soft-deleted without a report entry")
            else "assertion"
        )
        return f"{kind}: {e}"
    except Exception as e:
        return f"crash: {type(e).__name__}: {e}"
    finally:
        datahub.fail_tables = set()
    return None


def _entry_keys(run: Dict[str, Any]) -> Dict[Tuple[str, str], Set[str]]:
    """(contract id, entry name) -> the urns of the entries with that name, one
    unless the name repeats in that contract with distinct ids."""
    keys: Dict[Tuple[str, str], Set[str]] = {}
    for spec in run["files"].values():
        for entry in spec["entries"]:
            keys.setdefault((spec["cid"], entry[0]), set()).add(
                contract_urn(spec["cid"], entry)
            )
    return keys


def _check_entries_kept(
    before: Dict[str, List[str]],
    after: Dict[str, List[str]],
    keys: Dict[Tuple[str, str], Set[str]],
    history: Dict[Tuple[str, str], Set[str]],
) -> List[Dict[str, Any]]:
    """Entries that had a contract keep one: under a current key, or under an
    earlier one until the current one is written. Entries sharing a name are
    checked together."""
    live_before = {urn for urns in before.values() for urn in urns}
    live_after = {urn for urns in after.values() for urn in urns}
    violations = []
    for key, urns in sorted(keys.items()):
        earlier = history.get(key, set())
        if earlier & live_before and not (earlier | urns) & live_after:
            violations.append(
                {
                    "kind": "entry-lost-contract",
                    "old": sorted(earlier),
                    "new": sorted(urns),
                }
            )
    return violations


def _check_run(
    before: Dict[str, List[str]],
    after: Dict[str, List[str]],
    run: Dict[str, Any],
    warnings: List[str],
) -> List[Dict[str, Any]]:
    violations = []
    targets = _targets(run)
    readable = _targets(run, readable_only=True)
    uses: Dict[str, int] = {}
    for urns in targets.values():
        for urn in urns:
            uses[urn] = uses.get(urn, 0) + 1
    for table in sorted(set(before) | set(after)):
        # Only a table bound by an entry whose urn another entry also uses.
        shared_urn = any(uses[urn] > 1 for urn in targets.get(table, []))
        had, has = before.get(table, []), after.get(table, [])
        if had and not has and table in targets:
            violations.append(
                {
                    "kind": "table-emptied",
                    "table": table,
                    "had": had,
                    "only_unreadable_binds_it": table not in readable,
                    "shared_urn": shared_urn,
                    "shared_urn_reported": SHARED_URN_WARNING in warnings,
                }
            )
        if len(had) <= 1 and len(has) >= 2:
            violations.append({"kind": "two-live", "table": table, "has": has})
    return violations


def _check_settled(
    after: Dict[str, List[str]], run: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """After clean runs, each table bound by exactly one entry (whose urn no
    other entry uses) has exactly that contract, and no unbound table has one."""
    violations = []
    targets = _targets(run)
    urn_uses: Dict[str, int] = {}
    for urns in targets.values():
        for urn in urns:
            urn_uses[urn] = urn_uses.get(urn, 0) + 1
    for table, urns in targets.items():
        if len(urns) == 1 and urn_uses[urns[0]] == 1:
            if after.get(table, []) != urns:
                violations.append(
                    {
                        "kind": "not-settled",
                        "table": table,
                        "want": urns,
                        "has": after.get(table, []),
                    }
                )
    bound = {urn for urns in targets.values() for urn in urns}
    for table, has in after.items():
        if table not in targets and any(urn not in bound for urn in has):
            violations.append({"kind": "leftover", "table": table, "has": has})
    return violations


def _play(
    scenario: Dict[str, Any], reverse: bool
) -> Tuple[List[Dict[str, Any]], List[Dict[str, int]]]:
    """Plays the scenario plus two clean runs; returns violations and the
    contract count per table after each run."""
    violations: List[Dict[str, Any]] = []
    shapes: List[Dict[str, Any]] = []
    runs = scenario["runs"]
    plan = [(run, False) for run in runs] + [(runs[-1], True)] * 2
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp = pathlib.Path(tmp_dir)
        datahub = _FaultyDataHub()
        # Every key each entry has had, so an old one is tracked while it waits.
        history: Dict[Tuple[str, str], Set[str]] = {}
        with (
            patch(
                "datahub.ingestion.run.pipeline.DataHubGraph",
                return_value=datahub.graph,
            ),
            patch(
                "datahub.ingestion.source.state_provider."
                "datahub_ingestion_checkpointing_provider.DataHubGraph",
                return_value=datahub.graph,
            ),
        ):
            for index, (run, clean) in enumerate(plan):
                before = _live_by_table(datahub)
                error = _one_run(tmp, datahub, index, run, reverse, clean)
                after = _live_by_table(datahub)
                fault = _fault(run, clean)
                shapes.append(
                    {"fault": fault, **{t: len(u) for t, u in after.items() if u}}
                )
                if error:
                    kind = error.split(":", 1)[0]
                    violations.append(
                        {"kind": kind, "detail": error[:300], "fault": fault}
                    )
                for v in _check_run(before, after, run, datahub.last_warnings):
                    violations.append({**v, "run": index, "fault": fault})
                if not scenario["contested"]:
                    keys = _entry_keys(run)
                    for v in _check_entries_kept(before, after, keys, history):
                        violations.append({**v, "run": index, "fault": fault})
                    for key, urns in keys.items():
                        history.setdefault(key, set()).update(urns)
            settled = (
                []
                if scenario["contested"]
                else _check_settled(_live_by_table(datahub), runs[-1])
            )
            for v in settled:
                violations.append({**v, "run": len(plan) - 1, "fault": "none"})
    return violations, shapes


SHARED_URN_WARNING = "ODCS schema entries share a data contract urn"


def check(scenario: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Every requirement violation the scenario finds, in either read order."""
    violations, shapes = _play(scenario, reverse=False)
    reversed_violations, reversed_shapes = _play(scenario, reverse=True)
    for v in reversed_violations:
        violations.append({**v, "reversed": True})
    if not scenario["contested"] and shapes != reversed_shapes:
        first = next(
            i
            for i, (a, b) in enumerate(zip(shapes, reversed_shapes, strict=True))
            if a != b
        )
        violations.append(
            {
                "kind": "order-dependent",
                "fault": shapes[first]["fault"],
                "run": first,
                "shape": shapes[first],
                "reversed_shape": reversed_shapes[first],
            }
        )
    return violations
