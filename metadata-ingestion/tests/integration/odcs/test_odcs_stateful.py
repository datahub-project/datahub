# Two-run stateful soft-delete behaviour for the ODCS source. Guards the exact
# invariant the `is_primary_source=False` design protects: when a contract drops
# a schema entry, the logical `odcs` dataset (and its assertions) for the dropped
# entry are soft-deleted, while the physical dataset and its `logicalParent` link
# are NEVER checkpointed and therefore can never be soft-deleted. A regression
# that flipped those flags to primary would soft-delete a customer's physical
# dataset — the flag-level wiring tests would still pass, so this behavioural
# test is the real guard.

import json
import pathlib
from typing import Any, Dict, List, Optional, Set, Tuple
from unittest.mock import MagicMock, patch

import time_machine

from datahub.ingestion.source.odcs.odcs_mapper import odcs_data_contract_urn
from datahub.ingestion.source.odcs.odcs_source import ODCSSource
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.metadata.schema_classes import StatusClass
from tests.test_helpers.state_helpers import (
    get_current_checkpoint_from_pipeline,
    mock_datahub_graph,  # noqa: F401  (pytest fixture)
    run_and_get_pipeline,
    validate_all_providers_have_committed_successfully,
)

FROZEN_TIME = "2024-01-15 12:00:00"
GMS_SERVER = "http://localhost:8080"

_ODCS_PLATFORM_FRAGMENT = "urn:li:dataPlatform:odcs"
_PHYSICAL_PLATFORM_FRAGMENT = "urn:li:dataPlatform:postgres"


def _contract_body(schema_entries: str) -> str:
    return f"""\
apiVersion: v3.1.0
kind: DataContract
id: stateful-contract
version: 1.0.0
status: active
servers:
  - server: prod-postgres
    type: postgres
    host: postgres.example.internal
    port: 5432
    database: appdb
    schema: public
schema:
{schema_entries}
"""


_SCHEMA_ORDERS = """\
  - name: orders
    physicalName: orders
    properties:
      - name: id
        logicalType: number
        quality:
          - id: orders_id_no_nulls
            metric: nullValues
            mustBe: 0
"""

_SCHEMA_SHIPMENTS = """\
  - name: shipments
    physicalName: shipments
    properties:
      - name: id
        logicalType: number
        quality:
          - id: shipments_id_no_nulls
            metric: nullValues
            mustBe: 0
"""


_RETENTION_CONFIG = {
    "retention_glossary_terms": [
        {"min_days": 365, "term": "urn:li:glossaryTerm:Retention.1Year"}
    ]
}
_RETENTION_SLA = "slaProperties:\n  - property: retention\n    value: 2\n    unit: y\n"


def _pipeline_config(
    contract_dir: pathlib.Path,
    output_path: pathlib.Path,
    extra_config: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    return {
        "run_id": "odcs-stateful-run",
        "pipeline_name": "odcs-stateful-pipeline",
        "source": {
            "type": "odcs",
            "config": {
                "path": str(contract_dir),
                **(extra_config or {}),
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "fail_safe_threshold": 100.0,
                    "state_provider": {
                        "type": "datahub",
                        "config": {"datahub_api": {"server": GMS_SERVER}},
                    },
                },
            },
        },
        "sink": {"type": "file", "config": {"filename": str(output_path)}},
    }


def _status_removed_urns(output_path: pathlib.Path) -> List[str]:
    removed: List[str] = []
    for record in json.loads(output_path.read_text()):
        if record.get("aspectName") != "status":
            continue
        aspect = record.get("aspect", {})
        payload = aspect.get("json") or aspect.get("value")
        if isinstance(payload, str):
            payload = json.loads(payload)
        if isinstance(payload, dict) and payload.get("removed") is True:
            removed.append(record["entityUrn"])
    return removed


@time_machine.travel(FROZEN_TIME, tick=False)
def test_stateful_two_run_soft_deletes_dropped_logical_dataset_only(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    contract_file = contract_dir / "c.odcs.yaml"

    out1 = tmp_path / "run1.json"
    out2 = tmp_path / "run2.json"

    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph

        # Run 1: both schema entries present.
        contract_file.write_text(
            _contract_body(_SCHEMA_ORDERS + _SCHEMA_SHIPMENTS), encoding="utf-8"
        )
        pipeline1 = run_and_get_pipeline(_pipeline_config(contract_dir, out1))
        checkpoint1 = get_current_checkpoint_from_pipeline(pipeline1)

        # Run 2: `shipments` dropped.
        contract_file.write_text(_contract_body(_SCHEMA_ORDERS), encoding="utf-8")
        pipeline2 = run_and_get_pipeline(_pipeline_config(contract_dir, out2))
        checkpoint2 = get_current_checkpoint_from_pipeline(pipeline2)

    assert checkpoint1 and checkpoint1.state
    assert checkpoint2 and checkpoint2.state
    validate_all_providers_have_committed_successfully(pipeline1, expected_providers=1)
    validate_all_providers_have_committed_successfully(pipeline2, expected_providers=1)

    state1 = checkpoint1.state
    state2 = checkpoint2.state
    assert isinstance(state1, GenericCheckpointState)
    assert isinstance(state2, GenericCheckpointState)

    # The physical dataset is platform-of-record for another source, so it must
    # never enter ODCS's checkpoint — otherwise stale removal could delete it.
    assert not any(_PHYSICAL_PLATFORM_FRAGMENT in urn for urn in state1.urns)
    assert not any(_PHYSICAL_PLATFORM_FRAGMENT in urn for urn in state2.urns)

    # Exactly the dropped logical dataset (and its assertions) fall out of the
    # second checkpoint. No physical dataset is ever in the checkpoint, so none
    # can fall out; the retained `orders` entry stays.
    difference = set(state1.get_urns_not_in(type="*", other_checkpoint_state=state2))
    assert difference, "expected the dropped entry's URNs to leave the checkpoint"
    assert not any(_PHYSICAL_PLATFORM_FRAGMENT in urn for urn in difference)
    assert any(
        _ODCS_PLATFORM_FRAGMENT in urn and "shipments" in urn for urn in difference
    )
    assert not any("orders" in urn for urn in difference)

    # Run 2 emits Status(removed=true) for the dropped logical dataset, and never
    # for the physical dataset.
    removed = _status_removed_urns(out2)
    assert any(_ODCS_PLATFORM_FRAGMENT in urn and "shipments" in urn for urn in removed)
    assert not any(_PHYSICAL_PLATFORM_FRAGMENT in urn for urn in removed)


def _two_runs(
    tmp_path: pathlib.Path,
    graph: MagicMock,
    runs: List[Tuple[str, Dict[str, Any]]],
    reports: Optional[List[Any]] = None,
) -> List[pathlib.Path]:
    """Runs the pipeline once per (contract body, extra config) and returns
    each run's output file; each run's source report goes in `reports`."""
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    outputs = []
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = graph
        for index, (body, extra_config) in enumerate(runs):
            (contract_dir / "c.odcs.yaml").write_text(body, encoding="utf-8")
            output = tmp_path / f"run{index}.json"
            pipeline = run_and_get_pipeline(
                _pipeline_config(contract_dir, output, extra_config)
            )
            if reports is not None:
                reports.append(pipeline.source.get_report())
            outputs.append(output)
    return outputs


@time_machine.travel(FROZEN_TIME, tick=False)
def test_switching_to_id_keyed_contracts_soft_deletes_the_logical_ones(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    body = _contract_body(_SCHEMA_ORDERS)
    _, out2 = _two_runs(
        tmp_path,
        mock_datahub_graph,
        [(body, {}), (body, {"data_contract_urn": "id"})],
    )

    removed = _status_removed_urns(out2)
    assert [urn for urn in removed if urn.startswith("urn:li:dataContract:")] == [
        odcs_data_contract_urn(
            "urn:li:dataset:(urn:li:dataPlatform:odcs,stateful-contract.orders,PROD)"
        )
    ]


@time_machine.travel(FROZEN_TIME, tick=False)
def test_physical_binding_never_soft_deletes_the_physical_table(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    config = {"data_contract_urn": "id", "bind_to_physical_dataset": True}
    outputs = _two_runs(
        tmp_path,
        mock_datahub_graph,
        [
            (_contract_body(_SCHEMA_ORDERS + _SCHEMA_SHIPMENTS), config),
            (_contract_body(_SCHEMA_ORDERS), config),
        ],
    )

    removed = _status_removed_urns(outputs[1])
    assert not any(_PHYSICAL_PLATFORM_FRAGMENT in urn for urn in removed)
    assert "urn:li:dataContract:stateful-contract/shipments" in removed


def _contract_statuses(output_path: pathlib.Path, urn: str) -> List[Dict[str, Any]]:
    return [
        record["aspect"]["json"]
        for record in json.loads(output_path.read_text())
        if record.get("aspectName") == "status" and record["entityUrn"] == urn
    ]


@time_machine.travel(FROZEN_TIME, tick=False)
def test_archived_contract_is_removed_with_its_file(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    """A retired contract is archived, not soft-deleted, and stays in the
    checkpoint while its file says retired, so stale removal soft-deletes it
    once the file is gone, as it does everything else the file wrote."""
    archived = "urn:li:lifecycleStageType:ARCHIVED"
    config = {"data_contract_urn": "id"}
    active = _contract_body(_SCHEMA_ORDERS)
    with (
        patch.object(ODCSSource, "_usable_contract_stages", return_value={archived}),
        patch.object(
            ODCSSource,
            "_stored_data_contracts",
            side_effect=lambda urns: {urn: StatusClass(removed=False) for urn in urns},
        ),
    ):
        _, retired_run, file_gone_run = _two_runs(
            tmp_path,
            mock_datahub_graph,
            [
                (active, config),
                (active.replace("status: active", "status: retired"), config),
                (active.replace("id: stateful-contract", "id: other-contract"), config),
            ],
        )

    urn = "urn:li:dataContract:stateful-contract/orders"
    assert _contract_statuses(retired_run, urn) == [
        {"removed": False, "lifecycleStage": archived}
    ]
    assert urn not in _soft_deleted(retired_run)
    assert urn in _soft_deleted(file_gone_run)


@time_machine.travel(FROZEN_TIME, tick=False)
def test_retired_contract_survives_a_failed_read(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    """A run that can't read a retired contract's data contract leaves it to a
    later run, so stale removal doesn't soft-delete it meanwhile."""
    archived = "urn:li:lifecycleStageType:ARCHIVED"
    config = {"data_contract_urn": "id"}
    active = _contract_body(_SCHEMA_ORDERS)
    retired = active.replace("status: active", "status: retired")
    original = ODCSSource._stored_data_contracts
    reads: List[List[str]] = []

    def stored(source: ODCSSource, urns: List[str]) -> Dict[str, StatusClass]:
        if not urns:
            return {}
        reads.append(urns)
        if len(reads) > 1:
            return {urn: StatusClass(removed=False) for urn in urns}
        failing = MagicMock()
        failing.get_entities.side_effect = RuntimeError("gms hiccup")
        saved = source.ctx.graph
        source.ctx.graph = failing
        try:
            return original(source, urns)
        finally:
            source.ctx.graph = saved

    with (
        patch.object(ODCSSource, "_usable_contract_stages", return_value={archived}),
        patch.object(
            ODCSSource, "_stored_data_contracts", autospec=True, side_effect=stored
        ),
    ):
        _, failed_read_run, next_run = _two_runs(
            tmp_path,
            mock_datahub_graph,
            [(active, config), (retired, config), (retired, config)],
        )

    urn = "urn:li:dataContract:stateful-contract/orders"
    assert len(reads) == 2
    assert _contract_statuses(failed_read_run, urn) == []
    assert urn not in _soft_deleted(failed_read_run)
    assert _contract_statuses(next_run, urn) == [
        {"removed": False, "lifecycleStage": archived}
    ]


def _term_patches(output_path: pathlib.Path) -> Dict[str, List[str]]:
    patches = {}
    for record in json.loads(output_path.read_text()):
        if record.get("aspectName") != "glossaryTerms":
            continue
        [op] = record["aspect"]["json"]["patch"]
        patches[record["entityUrn"]] = list(op["value"])
    return patches


def _soft_deleted(output_path: pathlib.Path) -> Set[str]:
    return {
        record["entityUrn"]
        for record in json.loads(output_path.read_text())
        if record.get("aspectName") == "status"
        and record["aspect"]["json"].get("removed") is True
    }


@time_machine.travel(FROZEN_TIME, tick=False)
def test_retired_contract_loses_its_retention_term(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    config = _RETENTION_CONFIG
    active = _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA
    out1, out2 = _two_runs(
        tmp_path,
        mock_datahub_graph,
        [
            (active, config),
            (active.replace("status: active", "status: retired"), config),
        ],
    )

    logical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:odcs,stateful-contract.orders,PROD)"
    )
    assert _term_patches(out1) == {logical_urn: ["urn:li:glossaryTerm:Retention.1Year"]}
    assert _term_patches(out2) == {logical_urn: []}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_recipe_without_glossary_terms_writes_no_term_checkpoint(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    (contract_dir / "c.odcs.yaml").write_text(
        _contract_body(_SCHEMA_ORDERS), encoding="utf-8"
    )
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        pipeline = run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run.json")
        )

    # Only the stale entity removal checkpoint, as before glossary terms existed.
    validate_all_providers_have_committed_successfully(pipeline, expected_providers=1)
    source = pipeline.source
    assert isinstance(source, ODCSSource)
    assert source.state_provider.cur_checkpoints.get(source._term_state.job_id) is None


@time_machine.travel(FROZEN_TIME, tick=False)
def test_terms_are_kept_when_a_run_skips_a_file(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    config = _RETENTION_CONFIG
    active = _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        (contract_dir / "c.odcs.yaml").write_text(active, encoding="utf-8")
        run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run1.json", config)
        )
        # The retired contract would lose its term, but another file fails to
        # load, so this run removes nothing.
        (contract_dir / "c.odcs.yaml").write_text(
            active.replace("status: active", "status: retired"), encoding="utf-8"
        )
        (contract_dir / "broken.odcs.yaml").write_text(
            "kind: DataContract\nid: [unclosed", encoding="utf-8"
        )
        run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run2.json", config)
        )

    logical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:odcs,stateful-contract.orders,PROD)"
    )
    assert _term_patches(tmp_path / "run1.json") == {
        logical_urn: ["urn:li:glossaryTerm:Retention.1Year"]
    }
    assert _term_patches(tmp_path / "run2.json") == {}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_terms_are_kept_when_a_configured_path_is_missing(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    """A missing path is unread, not a skipped file: the contracts in it may
    still give their terms, though another path's contract was read."""
    active = _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    (dir_a / "c.odcs.yaml").write_text(active, encoding="utf-8")
    (dir_b / "other.odcs.yaml").write_text(
        _contract_body(_SCHEMA_SHIPMENTS).replace(
            "id: stateful-contract", "id: other-contract"
        ),
        encoding="utf-8",
    )
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        both = [str(dir_a), str(dir_b)]
        run_and_get_pipeline(
            _pipeline_config(
                dir_a, tmp_path / "run1.json", {**_RETENTION_CONFIG, "path": both}
            )
        )
        dir_a.rename(tmp_path / "moved")
        run_and_get_pipeline(
            _pipeline_config(
                dir_a, tmp_path / "run2.json", {**_RETENTION_CONFIG, "path": both}
            )
        )

    logical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:odcs,stateful-contract.orders,PROD)"
    )
    # The other contract gives no terms, so it gets an empty patch each run.
    assert _term_patches(tmp_path / "run1.json")[logical_urn] == [
        "urn:li:glossaryTerm:Retention.1Year"
    ]
    assert logical_urn not in _term_patches(tmp_path / "run2.json")


@time_machine.travel(FROZEN_TIME, tick=False)
def test_terms_are_kept_when_a_contract_fails_validation(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    active = _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA
    config = {**_RETENTION_CONFIG, "strict_validation": True}
    # Run 2 retires the contract but also brings a second contract that fails
    # strict validation, so nothing is removed.
    invalid = _contract_body(_SCHEMA_SHIPMENTS).replace("id: stateful-contract\n", "")
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        (contract_dir / "c.odcs.yaml").write_text(active, encoding="utf-8")
        run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run1.json", config)
        )
        (contract_dir / "c.odcs.yaml").write_text(
            active.replace("status: active", "status: retired"), encoding="utf-8"
        )
        (contract_dir / "d.odcs.yaml").write_text(invalid, encoding="utf-8")
        pipeline = run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run2.json", config)
        )

    source = pipeline.source
    assert isinstance(source, ODCSSource)
    assert source.get_report().contracts_skipped
    assert _term_patches(tmp_path / "run2.json") == {}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_terms_are_kept_when_the_run_keeps_no_new_state(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    active = _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        (contract_dir / "c.odcs.yaml").write_text(active, encoding="utf-8")
        run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run1.json", _RETENTION_CONFIG)
        )
        (contract_dir / "c.odcs.yaml").write_text(
            active.replace("status: active", "status: retired"), encoding="utf-8"
        )
        config2 = _pipeline_config(
            contract_dir, tmp_path / "run2.json", _RETENTION_CONFIG
        )
        stateful = config2["source"]["config"]["stateful_ingestion"]
        # Stale entity removal cannot run without new state.
        stateful.update(ignore_new_state=True, remove_stale_metadata=False)
        run_and_get_pipeline(config2)

    assert _term_patches(tmp_path / "run2.json") == {}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_unbinding_a_table_removes_its_terms(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    """A table no longer bound loses the terms the contract gave it, and the
    logical dataset it falls back to gets them instead."""
    body = _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA
    bound = {
        **_RETENTION_CONFIG,
        "data_contract_urn": "id",
        "bind_to_physical_dataset": True,
    }
    unbound = {**_RETENTION_CONFIG, "data_contract_urn": "id"}
    reports: List[Any] = []
    out1, out2 = _two_runs(
        tmp_path, mock_datahub_graph, [(body, bound), (body, unbound)], reports
    )

    physical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.orders,PROD)"
    )
    logical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:odcs,stateful-contract.orders,PROD)"
    )
    term = "urn:li:glossaryTerm:Retention.1Year"
    assert _term_patches(out1) == {physical_urn: [term]}
    assert _term_patches(out2) == {logical_urn: [term], physical_urn: []}
    removed = [i for i in reports[1].infos if i.title == "ODCS glossary terms removed"]
    assert len(removed) == 1
    assert f"entity={physical_urn}" in removed[0].context[0]
    assert (
        "attribution=urn:li:dataContract:stateful-contract/orders"
        in (removed[0].context[0])
    )
    assert reports[1].governance_terms_removed == 1


@time_machine.travel(FROZEN_TIME, tick=False)
def test_contract_without_schema_does_not_block_term_removal(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    active = _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA
    no_schema = (
        "apiVersion: v3.1.0\nkind: DataContract\nid: empty-contract\nstatus: active\n"
    )
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        (contract_dir / "c.odcs.yaml").write_text(active, encoding="utf-8")
        run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run1.json", _RETENTION_CONFIG)
        )
        (contract_dir / "c.odcs.yaml").write_text(
            active.replace("status: active", "status: retired"), encoding="utf-8"
        )
        (contract_dir / "e.odcs.yaml").write_text(no_schema, encoding="utf-8")
        run_and_get_pipeline(
            _pipeline_config(contract_dir, tmp_path / "run2.json", _RETENTION_CONFIG)
        )

    logical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:odcs,stateful-contract.orders,PROD)"
    )
    assert _term_patches(tmp_path / "run2.json") == {logical_urn: []}


@time_machine.travel(FROZEN_TIME, tick=False)
def test_contract_that_drops_its_schema_has_its_logical_dataset_removed(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    """A run whose contract now has no schema entries is complete. Its logical
    dataset is soft-deleted, terms included: a term patch on it would keep
    stale removal from soft-deleting it."""
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    other = _contract_body(_SCHEMA_SHIPMENTS).replace(
        "id: stateful-contract", "id: other-contract"
    )
    (contract_dir / "other.odcs.yaml").write_text(other, encoding="utf-8")
    contract = contract_dir / "c.odcs.yaml"
    schema_less = (
        "apiVersion: v3.1.0\nkind: DataContract\nid: stateful-contract\n"
        "status: active\n"
    )
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        for run, body in (
            ("run1", _contract_body(_SCHEMA_ORDERS) + _RETENTION_SLA),
            ("run2", schema_less),
        ):
            contract.write_text(body, encoding="utf-8")
            run_and_get_pipeline(
                _pipeline_config(
                    contract_dir, tmp_path / f"{run}.json", _RETENTION_CONFIG
                )
            )

    logical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:odcs,stateful-contract.orders,PROD)"
    )
    assert _term_patches(tmp_path / "run1.json")[logical_urn] == [
        "urn:li:glossaryTerm:Retention.1Year"
    ]
    assert logical_urn not in _term_patches(tmp_path / "run2.json")
    assert logical_urn in _soft_deleted(tmp_path / "run2.json")


def _documentation_ops(output_path: pathlib.Path) -> Dict[str, List[Dict[str, Any]]]:
    ops: Dict[str, List[Dict[str, Any]]] = {}
    for record in json.loads(output_path.read_text()):
        if record.get("aspectName") == "documentation":
            ops.setdefault(record["entityUrn"], []).extend(
                record["aspect"]["json"]["patch"]
            )
    return ops


@time_machine.travel(FROZEN_TIME, tick=False)
def test_unbinding_a_table_removes_the_contract_description(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    body = _contract_body(_SCHEMA_ORDERS).replace(
        "    physicalName: orders\n",
        "    physicalName: orders\n    description: One row per order.\n",
    )
    bound = {"data_contract_urn": "id", "bind_to_physical_dataset": True}
    reports: List[Any] = []
    out1, out2 = _two_runs(
        tmp_path,
        mock_datahub_graph,
        [(body, bound), (body, {"data_contract_urn": "id"})],
        reports,
    )

    physical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.orders,PROD)"
    )
    contract_key = "urn:li:dataContract:stateful-contract~1orders"
    [added] = _documentation_ops(out1)[physical_urn]
    assert added["op"] == "add" and contract_key in added["path"]
    assert added["value"]["documentation"].startswith("One row per order.")
    assert (
        added["value"]["attribution"]["source"]
        == "urn:li:dataContract:stateful-contract/orders"
    )
    [removed] = _documentation_ops(out2)[physical_urn]
    assert removed["op"] == "remove" and contract_key in removed["path"]
    assert _removed_descriptions(reports[1]) == [physical_urn]
    assert reports[1].physical_descriptions_removed == 1
    assert reports[1].governance_terms_removed == 0


def _removed_descriptions(report: Any) -> List[str]:
    return [
        context.split(" ")[0].removeprefix("entity=")
        for info in report.infos
        if info.title == "ODCS description removed"
        for context in info.context
    ]


@time_machine.travel(FROZEN_TIME, tick=False)
def test_clearing_the_contract_description_is_reported(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    plain = _contract_body(_SCHEMA_ORDERS)
    described = plain.replace(
        "    physicalName: orders\n",
        "    physicalName: orders\n    description: One row per order.\n",
    )
    bound = {"data_contract_urn": "id", "bind_to_physical_dataset": True}
    reports: List[Any] = []
    _, out2 = _two_runs(
        tmp_path, mock_datahub_graph, [(described, bound), (plain, bound)], reports
    )

    physical_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.orders,PROD)"
    )
    [removed] = _documentation_ops(out2)[physical_urn]
    assert removed["op"] == "remove"
    assert _removed_descriptions(reports[0]) == []
    assert _removed_descriptions(reports[1]) == [physical_urn]


@time_machine.travel(FROZEN_TIME, tick=False)
def test_a_cleared_description_is_reported_once_when_a_run_skips_a_file(
    tmp_path: pathlib.Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    """A run that skips a file keeps every earlier target, except a
    description it cleared itself, which isn't removed again next run."""
    plain = _contract_body(_SCHEMA_ORDERS)
    described = plain.replace(
        "    physicalName: orders\n",
        "    physicalName: orders\n    description: One row per order.\n",
    )
    bound = {"data_contract_urn": "id", "bind_to_physical_dataset": True}
    contract_dir = tmp_path / "contracts"
    contract_dir.mkdir()
    unreadable = contract_dir / "bad.odcs.yaml"
    removed: List[List[str]] = []
    paused: List[bool] = []
    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        mock_datahub_graph,
    ) as mock_checkpoint:
        mock_checkpoint.return_value = mock_datahub_graph
        for index, (body, skip_a_file) in enumerate(
            [(described, False), (plain, True), (plain, False)]
        ):
            (contract_dir / "c.odcs.yaml").write_text(body, encoding="utf-8")
            if skip_a_file:
                unreadable.write_text(
                    "kind: DataContract\nid: [unclosed\n", encoding="utf-8"
                )
            elif unreadable.exists():
                unreadable.unlink()
            pipeline = run_and_get_pipeline(
                _pipeline_config(contract_dir, tmp_path / f"run{index}.json", bound)
            )
            source = pipeline.source
            assert isinstance(source, ODCSSource)
            report = source.get_report()
            removed.append(_removed_descriptions(report))
            paused.append(
                any("Stale removal paused" in str(w.title) for w in report.warnings)
            )

    # Otherwise the run didn't keep the earlier targets, and proves nothing.
    assert paused == [False, True, False]
    assert removed[1]
    assert removed[2] == []
