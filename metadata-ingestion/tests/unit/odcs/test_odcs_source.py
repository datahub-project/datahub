"""Unit tests for the ODCS source — path resolution, validation, binding, stateful wiring."""

import json
import pathlib
import uuid
from functools import partial
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple, Union
from unittest.mock import MagicMock, patch

import pytest
import requests
from pydantic import ValidationError

from datahub.configuration.common import GraphError
from datahub.configuration.git import GitInfo
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.control_workunit import (
    StaleRemovalForceKeep,
    StaleRemovalKeepPrevious,
)
from datahub.ingestion.api.source import StructuredLogEntry
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.openapi import RelatedEntity
from datahub.ingestion.source.common.object_store_files import FileSizeExceededError
from datahub.ingestion.source.odcs import odcs_source
from datahub.ingestion.source.odcs.odcs_config import ODCSSourceConfig
from datahub.ingestion.source.odcs.odcs_constants import ODCS_ACTOR
from datahub.ingestion.source.odcs.odcs_mapper import (
    odcs_data_contract_urn,
    physical_column_paths,
    redact_url_credentials,
)
from datahub.ingestion.source.odcs.odcs_models import ODCSSchemaObject
from datahub.ingestion.source.odcs.odcs_source import ODCSSource
from datahub.ingestion.source.odcs.odcs_term_state import (
    ODCSTermCheckpointState,
    TermTarget,
)
from datahub.ingestion.source.state.checkpoint import Checkpoint
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    auto_stale_entity_removal,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.masking.masking_filter import SecretMaskingFilter
from datahub.masking.secret_registry import SecretRegistry
from datahub.metadata.schema_classes import (
    AiContextClass,
    AssertionInfoClass,
    DataContractPropertiesClass,
    DataContractStateClass,
    DataContractStatusClass,
    DataProductPropertiesClass,
    DatasetPropertiesClass,
    DeprecationClass,
    DomainPropertiesClass,
    DomainsClass,
    EdgeClass,
    GlossaryTermKeyClass,
    InstitutionalMemoryClass,
    LogicalParentClass,
    MetadataAttributionClass,
    MetadataChangeProposalClass,
    NumberTypeClass,
    OtherSchemaClass,
    OwnershipClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StatusClass,
)
from datahub.utilities.urns.urn import guess_entity_type


def _make_source(
    tmp_path: pathlib.Path,
    graph: Optional[Any] = None,
    **overrides: Any,
) -> ODCSSource:
    config_dict: Dict[str, Any] = {"path": str(tmp_path)}
    config_dict.update(overrides)
    config = ODCSSourceConfig.model_validate(config_dict)
    ctx = PipelineContext(run_id="test")
    if graph is not None:
        ctx.graph = graph
    return ODCSSource(config=config, ctx=ctx)


def _write(p: pathlib.Path, body: str = "id: x\n") -> pathlib.Path:
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(body, encoding="utf-8")
    return p


_VALID_CONTRACT_BODY = """\
apiVersion: v3.1.0
kind: DataContract
id: test-contract-1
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
  - name: t
    physicalName: t
    properties:
      - name: id
        logicalType: number
        quality:
          - id: t_id_no_nulls
            metric: nullValues
            mustBe: 0
"""


def _mcp(wu: Any) -> MetadataChangeProposalWrapper:
    assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
    return wu.metadata


def _run_with_keeps(src: ODCSSource) -> Tuple[List[MetadataWorkUnit], Set[str]]:
    """The metadata the source yields, and the urns it asks stale removal to keep."""
    workunits: List[MetadataWorkUnit] = []
    kept: Set[str] = set()
    for wu in src.get_workunits_internal():
        if isinstance(wu, StaleRemovalForceKeep):
            kept.update(wu.urns)
        elif not isinstance(wu, StaleRemovalKeepPrevious):
            assert isinstance(wu, MetadataWorkUnit)
            workunits.append(wu)
    return workunits, kept


def _aspects_of(workunits: List, aspect_cls: type) -> List:
    out = []
    for wu in workunits:
        aspect = getattr(getattr(wu, "metadata", None), "aspect", None)
        if isinstance(aspect, aspect_cls):
            out.append(aspect)
    return out


# ---------------------------------------------------------------------------
# _resolve_paths
# ---------------------------------------------------------------------------


def test_resolve_single_file(tmp_path: pathlib.Path) -> None:
    f = _write(tmp_path / "one.odcs.yaml")
    src = _make_source(tmp_path, path=str(f))
    assert [str(p) for p in src._resolve_paths()] == [str(f)]


def test_resolve_directory_returns_multiple(tmp_path: pathlib.Path) -> None:
    f1 = _write(tmp_path / "a.odcs.yaml")
    f2 = _write(tmp_path / "b.odcs.yaml")
    src = _make_source(tmp_path, path=str(tmp_path))
    found = sorted(str(p) for p in src._resolve_paths())
    assert found == sorted([str(f1), str(f2)])


def test_resolve_glob_pattern(tmp_path: pathlib.Path) -> None:
    _write(tmp_path / "a.odcs.yaml")
    _write(tmp_path / "b.odcs.yaml")
    _write(tmp_path / "c.txt")  # filtered: not in default file_extensions
    src = _make_source(tmp_path, path=str(tmp_path / "*.odcs.yaml"))
    found = list(src._resolve_paths())
    assert len(found) == 2


def test_resolve_glob_zero_matches_returns_empty(tmp_path: pathlib.Path) -> None:
    src = _make_source(tmp_path, path=str(tmp_path / "no-such-*.odcs.yaml"))
    assert list(src._resolve_paths()) == []


def test_resolve_dedups_overlapping_paths(tmp_path: pathlib.Path) -> None:
    f = _write(tmp_path / "a.odcs.yaml")
    src = _make_source(tmp_path, path=[str(tmp_path), str(f), str(tmp_path)])
    found = list(src._resolve_paths())
    assert len(found) == 1
    assert str(found[0]) == str(f)


def test_resolve_skips_nonexistent_with_warning(tmp_path: pathlib.Path) -> None:
    missing = tmp_path / "nope" / "missing.yaml"
    src = _make_source(tmp_path, path=str(missing))
    assert list(src._resolve_paths()) == []
    assert len(src.report.warnings) >= 1


def test_resolve_directory_skips_non_yaml_extensions(tmp_path: pathlib.Path) -> None:
    yaml_f = _write(tmp_path / "a.odcs.yaml")
    _write(tmp_path / "ignore.txt")
    _write(tmp_path / "ignore.md")
    src = _make_source(tmp_path, path=str(tmp_path))
    found = [str(p) for p in src._resolve_paths()]
    assert found == [str(yaml_f)]


# ---------------------------------------------------------------------------
# Symlink policy
# ---------------------------------------------------------------------------


def test_symlink_skipped_by_default(tmp_path: pathlib.Path) -> None:
    real = _write(tmp_path / "real.odcs.yaml")
    link = tmp_path / "link.odcs.yaml"
    link.symlink_to(real)

    src = _make_source(tmp_path, path=str(tmp_path))
    found = sorted(str(p) for p in src._resolve_paths())
    assert str(real) in found
    assert str(link) not in found
    assert len(src.report.warnings) >= 1
    # Always skipped, so it holds nothing an earlier run wrote.
    assert src._unread_inputs == []


def test_symlink_followed_when_inside_root(tmp_path: pathlib.Path) -> None:
    real = _write(tmp_path / "real.odcs.yaml")
    link = tmp_path / "link.odcs.yaml"
    link.symlink_to(real)

    src = _make_source(tmp_path, path=str(tmp_path), follow_symlinks=True)
    found = sorted(str(p) for p in src._resolve_paths())
    assert str(real) in found
    assert str(link) in found


def test_symlink_outside_root_rejected(tmp_path: pathlib.Path) -> None:
    outside_dir = tmp_path / "outside"
    inside_dir = tmp_path / "inside"
    outside_dir.mkdir()
    inside_dir.mkdir()
    target = _write(outside_dir / "secret.odcs.yaml")
    link = inside_dir / "link.odcs.yaml"
    link.symlink_to(target)

    src = _make_source(tmp_path, path=str(inside_dir), follow_symlinks=True)
    found = [str(p) for p in src._resolve_paths()]
    assert str(link) not in found
    assert len(src.report.warnings) >= 1


def _symlinked_subdir(tmp_path: pathlib.Path, target_inside: bool) -> pathlib.Path:
    """`contracts/` holding a symlink `linked/` to a directory with one contract."""
    contracts = tmp_path / "contracts"
    contracts.mkdir()
    _write(contracts / "real.odcs.yaml")
    target = (contracts if target_inside else tmp_path) / "target"
    target.mkdir()
    _write(target / "via_link.odcs.yaml")
    (contracts / "linked").symlink_to(target, target_is_directory=True)
    return contracts


@pytest.mark.parametrize("target_inside", [False, True], ids=["outside", "inside"])
def test_glob_skips_files_reached_through_a_symlinked_directory(
    tmp_path: pathlib.Path, target_inside: bool
) -> None:
    contracts = _symlinked_subdir(tmp_path, target_inside)

    src = _make_source(tmp_path, path=str(contracts / "**" / "*.odcs.yaml"))
    found = {str(p) for p in src._resolve_paths()}

    assert str(contracts / "real.odcs.yaml") in found
    via_link = str(contracts / "linked" / "via_link.odcs.yaml")
    assert via_link not in found
    assert any(w.title == "Skipping ODCS symlink" for w in src.report.warnings)
    # Earlier releases read it, so stale removal holds what it wrote.
    assert via_link in src._unread_inputs


def test_wildcard_only_glob_skips_files_reached_through_a_symlinked_directory(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    contracts = _symlinked_subdir(tmp_path, target_inside=False)
    monkeypatch.chdir(contracts)

    src = _make_source(tmp_path, path="**/*.odcs.yaml")
    found = {str(p) for p in src._resolve_paths()}

    assert "real.odcs.yaml" in found
    assert str(pathlib.Path("linked") / "via_link.odcs.yaml") not in found
    assert any(w.title == "Skipping ODCS symlink" for w in src.report.warnings)


@pytest.mark.parametrize("follow", [False, True], ids=["default", "follow"])
def test_glob_whose_root_is_a_symlink_follows_the_symlink_policy(
    tmp_path: pathlib.Path, follow: bool
) -> None:
    target = tmp_path / "elsewhere"
    target.mkdir()
    _write(target / "c.odcs.yaml")
    link = tmp_path / "link"
    link.symlink_to(target, target_is_directory=True)

    src = _make_source(
        tmp_path, path=str(link / "**" / "*.odcs.yaml"), follow_symlinks=follow
    )
    found = {str(p) for p in src._resolve_paths()}

    # Named in `path`, so with follow_symlinks it is read wherever it points.
    assert (str(link / "c.odcs.yaml") in found) is follow
    skipped = any(w.title == "Skipping ODCS symlink" for w in src.report.warnings)
    assert skipped is not follow
    assert (str(link) in src._unread_inputs) is not follow


@pytest.mark.parametrize(
    "target_inside, kept",
    [(False, False), (True, True)],
    ids=["escapes-root", "stays-inside"],
)
def test_followed_symlinked_directory_must_stay_inside_the_glob_root(
    tmp_path: pathlib.Path, target_inside: bool, kept: bool
) -> None:
    contracts = _symlinked_subdir(tmp_path, target_inside)

    src = _make_source(
        tmp_path,
        path=str(contracts / "**" / "*.odcs.yaml"),
        follow_symlinks=True,
    )
    found = {str(p) for p in src._resolve_paths()}

    via_link = str(contracts / "linked" / "via_link.odcs.yaml")
    assert (via_link in found) is kept
    escaped = any(
        w.title == "ODCS symlink escapes configured root" for w in src.report.warnings
    )
    assert escaped is not kept
    assert (via_link in src._unread_inputs) is not kept


# ---------------------------------------------------------------------------
# max_input_file_bytes
# ---------------------------------------------------------------------------


def test_max_input_file_bytes_skips_large_files(tmp_path: pathlib.Path) -> None:
    big = tmp_path / "big.odcs.yaml"
    small = tmp_path / "small.odcs.yaml"
    big.write_text("a" * 5000, encoding="utf-8")
    small.write_text("id: x\n", encoding="utf-8")

    src = _make_source(tmp_path, path=str(tmp_path), max_input_file_bytes=1000)
    assert src._load_yaml(big) is None
    assert str(big) in src.report.files_skipped

    loaded_small = src._load_yaml(small)
    assert loaded_small is not None


# ---------------------------------------------------------------------------
# Validation modes (default strict_validation=False)
# ---------------------------------------------------------------------------


def test_validate_strict_mode_fails_broken_doc(tmp_path: pathlib.Path) -> None:
    src = _make_source(tmp_path, strict_validation=True)
    bad: dict = {"foo": "bar"}
    ok = src._validate(bad, str(tmp_path / "bad.yaml"))
    assert not ok
    assert len(src.report.warnings) >= 1


def test_validate_lenient_default_proceeds_on_invalid_doc(
    tmp_path: pathlib.Path,
) -> None:
    """Default `strict_validation=False` lets a schema-invalid doc through with
    warnings (real-world files often carry non-conformant extras)."""
    src = _make_source(tmp_path)
    raw_dict: dict = {
        "apiVersion": "v3.1.0",
        "kind": "DataContract",
        "id": "x",
        "rule": [{"name": "not-a-spec-field-here"}],
    }
    ok = src._validate(raw_dict, str(tmp_path / "deprecated.yaml"))
    assert ok
    assert len(src.report.warnings) >= 1


def test_validate_sorts_mixed_type_error_paths_without_crashing(
    tmp_path: pathlib.Path,
) -> None:
    """JSON Schema error paths mix str property names and int array indices.
    Sorting the raw deques compares str-vs-int and raises TypeError in Py3,
    which would demote actionable validation feedback to an opaque skip. The
    source sorts by the stringified path instead."""
    from collections import deque

    class _FakeErr:
        def __init__(self, path: list, message: str) -> None:
            self.absolute_path = deque(path)
            self.path = deque(path)
            self.message = message

    class _FakeValidator:
        def __init__(self, errors: list) -> None:
            self._errors = errors

        def iter_errors(self, raw_dict: dict) -> Any:
            return iter(self._errors)

    errors = [_FakeErr(["schema", 0], "a"), _FakeErr(["schema", "x"], "b")]
    # Document the underlying footgun the fix guards against.
    with pytest.raises(TypeError):
        sorted(errors, key=lambda e: e.path)

    src = _make_source(tmp_path)
    src._validators = {"3.1.0": _FakeValidator(errors)}  # type: ignore[dict-item]
    ok = src._validate({"apiVersion": "3.1.0", "id": "x"}, str(tmp_path / "f.yaml"))
    assert ok  # lenient default proceeds after reporting
    assert src.report.validation_errors == 2


def test_validate_counts_skips_when_no_validator_available(
    tmp_path: pathlib.Path,
) -> None:
    """With no validators loaded, strict_validation is a silent no-op; the
    per-contract skip is counted so a zero-validation run is visible."""
    src = _make_source(tmp_path)
    src._validators = {}
    ok = src._validate({"apiVersion": "3.1.0", "id": "x"}, str(tmp_path / "f.yaml"))
    assert ok
    assert src.report.contracts_validation_skipped == 1


def test_missing_schema_dir_warns_once(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A vendored-schema packaging/checkout regression must surface a warning,
    not silently disable validation for the whole run."""
    import datahub.ingestion.source.odcs.odcs_source as mod

    src = _make_source(tmp_path)
    monkeypatch.setattr(mod, "_SCHEMA_DIR", tmp_path / "does-not-exist")
    validators = src._load_validators()
    assert validators == {}
    assert any(
        "validators unavailable" in str(getattr(w, "title", "")).lower()
        for w in src.report.warnings
    )


# ---------------------------------------------------------------------------
# Unknown-field classification
# ---------------------------------------------------------------------------


def test_unknown_field_increments_counter_and_warns(tmp_path: pathlib.Path) -> None:
    src = _make_source(tmp_path)
    raw_dict: dict = {
        "apiVersion": "v3.1.0",
        "id": "x",
        "frobozz": 42,  # unknown top-level field
    }
    src._warn_unknown_fields(raw_dict, str(tmp_path / "f.yaml"))
    assert src.report.unknown_fields_count >= 1
    assert any(
        "Unknown ODCS field" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_spec_valid_unmapped_field_is_info_not_warning(tmp_path: pathlib.Path) -> None:
    """`price`, `relationships` etc. are valid ODCS the source deliberately
    does not map — they produce ONE info per file, never a 'check spelling'
    warning. Unmapped keys inside mapped sections are classified the same way."""
    src = _make_source(tmp_path)
    raw_dict: dict = {
        "apiVersion": "v3.1.0",
        "id": "x",
        "price": {"priceAmount": 1},
        "support": [{"channel": "slack", "invitationUrl": "https://x.example/join"}],
        "slaProperties": [{"property": "latency", "value": 4, "valueExt": 4}],
        "schema": [{"name": "t", "relationships": []}],
    }
    src._warn_unknown_fields(raw_dict, str(tmp_path / "f.yaml"))
    assert src.report.unknown_fields_count == 0
    assert not src.report.warnings
    assert src.report.spec_fields_ignored == [
        "<root>.price",
        "<root>.support[*].invitationUrl",
        "<root>.slaProperties[*].valueExt",
        "<root>.schema[*].relationships",
    ]


# ---------------------------------------------------------------------------
# Binding and assertion emission
# ---------------------------------------------------------------------------


def test_binding_derived_from_server_type(tmp_path: pathlib.Path) -> None:
    """No config mappings at all: the typed postgres server yields a fully
    qualified physical URN and a logicalParent link."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = _run_with_keeps(src)[0]

    parent_wus = [
        wu
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), LogicalParentClass)
    ]
    assert len(parent_wus) == 1
    wu = parent_wus[0]
    mcp = _mcp(wu)
    # The link lives on the composed physical URN and points at the logical one.
    assert mcp.entityUrn is not None
    assert "urn:li:dataPlatform:postgres,appdb.public.t," in mcp.entityUrn
    parent_aspect = mcp.aspect
    assert isinstance(parent_aspect, LogicalParentClass)
    assert parent_aspect.parent is not None
    assert "urn:li:dataPlatform:odcs" in parent_aspect.parent.destinationUrn
    # Physical datasets are not owned by ODCS: never primary-source.
    assert not wu.is_primary_source


def test_assertions_target_logical_and_emit_without_binding(
    tmp_path: pathlib.Path,
) -> None:
    """Assertions attach to the logical dataset and are emitted even when the
    schema entry has no physical binding."""
    body = _VALID_CONTRACT_BODY.replace("type: postgres", "type: kafka")
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    assert src.report.physical_bindings_resolved == 0
    assert not _aspects_of(workunits, LogicalParentClass)
    assertions = _aspects_of(workunits, AssertionInfoClass)
    # nullValues rule + the schema-compliance assertion.
    assert len(assertions) == 2
    for info in assertions:
        sub = info.fieldAssertion or info.schemaAssertion
        assert sub is not None
        assert "urn:li:dataPlatform:odcs" in sub.entity

    props = _aspects_of(workunits, DatasetPropertiesClass)
    assert props and props[0].customProperties["odcs.qualityRuleCount"] == "1"


def test_emit_flags(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        emit_logical_parent=False,
        emit_assertions=False,
        emit_schema_assertion=False,
    )
    workunits = list(src.get_workunits_internal())
    assert not _aspects_of(workunits, LogicalParentClass)
    assert not _aspects_of(workunits, AssertionInfoClass)


def _physical_urn_of(workunits: List) -> str:
    parent = [
        wu
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), LogicalParentClass)
    ]
    assert len(parent) == 1
    urn = _mcp(parent[0]).entityUrn
    assert urn is not None
    return urn


def test_data_contract_logical_only_by_default_when_bound(
    tmp_path: pathlib.Path,
) -> None:
    """By default (emit_physical_data_contract=False) a bound entry gets only the
    logical `odcs` contract — nothing is written onto the physical dataset's
    contract, whose urn collides with the hand-authored SDK convention."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    props = _aspects_of(workunits, DataContractPropertiesClass)
    assert len(props) == 1
    assert "urn:li:dataPlatform:odcs" in props[0].entity
    assert src.report.data_contracts_emitted == 1


def test_data_contract_emitted_on_both_when_physical_opted_in(
    tmp_path: pathlib.Path,
) -> None:
    """With emit_physical_data_contract=True a bound entry yields two native
    dataContracts: the logical one (primary, ODCS-owned) and the physical one
    (non-primary, so stale removal never soft-deletes a hand-authored contract).
    Both reference the same schema + data-quality assertions and mirror the ODCS
    `active` status."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path, path=str(contract_file), emit_physical_data_contract=True
    )
    workunits = _run_with_keeps(src)[0]

    physical_urn = _physical_urn_of(workunits)
    contract_wus = [
        wu
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), DataContractPropertiesClass)
    ]
    props = _aspects_of(workunits, DataContractPropertiesClass)
    by_entity = {p.entity: p for p in props}
    logical_urn = next(u for u in by_entity if "urn:li:dataPlatform:odcs" in u)
    assert set(by_entity) == {logical_urn, physical_urn}

    # Each contract urn is derived from its own entity; the logical contract is
    # primary (ODCS-owned) while the physical one is non-primary.
    primary_by_contract_urn = {
        _mcp(wu).entityUrn: wu.is_primary_source for wu in contract_wus
    }
    assert primary_by_contract_urn[odcs_data_contract_urn(logical_urn)] is True
    assert primary_by_contract_urn[odcs_data_contract_urn(physical_urn)] is False

    # Both reference the same assertions, each of which this run actually emitted.
    emitted_assertion_urns = {
        _mcp(wu).entityUrn
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
    }
    for contract in by_entity.values():
        assert contract.schema and len(contract.schema) == 1
        assert contract.schema[0].assertion in emitted_assertion_urns
        assert contract.dataQuality and len(contract.dataQuality) == 1
        assert contract.dataQuality[0].assertion in emitted_assertion_urns

    states = {a.state for a in _aspects_of(workunits, DataContractStatusClass)}
    assert states == {DataContractStateClass.ACTIVE}
    assert src.report.data_contracts_emitted == 2


def test_physical_data_contract_requires_emit_logical_parent(
    tmp_path: pathlib.Path,
) -> None:
    """emit_physical_data_contract needs emit_logical_parent (the master switch
    for physical writes); the combination is rejected at config time rather than
    silently emitting nothing."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    with pytest.raises(ValidationError, match="emit_physical_data_contract requires"):
        _make_source(
            tmp_path,
            path=str(contract_file),
            emit_physical_data_contract=True,
            emit_logical_parent=False,
        )


def test_data_contract_state_pending_when_status_not_active(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: draft")
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    status = _aspects_of(workunits, DataContractStatusClass)
    assert status and status[0].state == DataContractStateClass.PENDING


def _status_run(
    tmp_path: pathlib.Path, status: str, graph: Optional[Any] = None
) -> Tuple[ODCSSource, List]:
    body = _VALID_CONTRACT_BODY.replace("status: active", f"status: {status}")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    return src, list(src.get_workunits_internal())


def test_deprecated_contract_is_active_and_deprecates_its_dataset(
    tmp_path: pathlib.Path,
) -> None:
    _, workunits = _status_run(tmp_path, "deprecated")

    [status] = _aspects_of(workunits, DataContractStatusClass)
    assert status.state == DataContractStateClass.ACTIVE
    [deprecation] = _aspects_of(workunits, DeprecationClass)
    assert deprecation.deprecated is True
    assert "test-contract-1 is deprecated" in deprecation.note


def test_retired_contract_emits_no_data_contract(tmp_path: pathlib.Path) -> None:
    src, workunits = _status_run(tmp_path, "retired")

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert src.report.data_contracts_skipped_retired == 1
    [deprecation] = _aspects_of(workunits, DeprecationClass)
    assert deprecation.deprecated is True


@pytest.mark.parametrize(
    "existing_note, cleared",
    [
        ("ODCS contract test-contract-1 is deprecated", True),
        ("Marked deprecated in ODCS contract test-contract-1", True),
        ("ODCS contract test-contract-10 is retired", True),
        ("Marked deprecated in ODCS contract test-contract-10", True),
        ("ODCS contract test-contract-1 is deprecated, see the wiki", False),
        ("Marked deprecated in ODCS contract test-contract-1, see the wiki", False),
        ("Replaced by the orders_v2 table", False),
    ],
)
def test_reactivated_contract_clears_only_odcs_deprecations(
    tmp_path: pathlib.Path, existing_note: str, cleared: bool
) -> None:
    graph = _graph_with_deprecation(existing_note)
    _, workunits = _status_run(tmp_path, "active", graph=graph)

    deprecations = _aspects_of(workunits, DeprecationClass)
    if cleared:
        assert [d.deprecated for d in deprecations] == [False]
    else:
        assert not deprecations


def test_reactivated_contract_with_a_spaced_id_clears_its_own_deprecation(
    tmp_path: pathlib.Path,
) -> None:
    """An id with whitespace is matched exactly against the active contract's
    own notes, though another contract's would not be."""
    body = _VALID_CONTRACT_BODY.replace(
        "id: test-contract-1", 'id: "orders contract"', 1
    )
    _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_deprecation("ODCS contract orders contract is deprecated")
    src = _make_source(tmp_path, graph=graph)

    deprecations = _aspects_of(list(src.get_workunits_internal()), DeprecationClass)
    assert [d.deprecated for d in deprecations] == [False]


def _soft_deleted_urns(workunits: List) -> List[Optional[str]]:
    return [
        _mcp(wu).entityUrn
        for wu in workunits
        if isinstance(aspect := _mcp(wu).aspect, StatusClass) and aspect.removed
    ]


def _graph_with_contracts(
    removed: Optional[bool], stage: Optional[str] = None
) -> MagicMock:
    """A graph where every data contract asked for exists, soft-deleted when
    `removed` and in lifecycle `stage`; with None, none exists."""
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    graph.get_entities.side_effect = lambda entity_type, urns, aspects: (
        {}
        if removed is None
        else {
            urn: {
                "dataContractProperties": (
                    DataContractPropertiesClass(entity="urn:li:dataset:x"),
                    None,
                ),
                "status": (
                    StatusClass(removed=removed, lifecycleStage=stage),
                    None,
                ),
            }
            for urn in urns
        }
    )
    return graph


def _graph_with_deprecation(note: str) -> MagicMock:
    """A graph where every dataset carries a deprecation with `note`, read in
    batches the way the source checks them."""
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    deprecation = DeprecationClass(
        deprecated=True, note=note, actor="urn:li:corpuser:datahub"
    )
    graph.get_entities.side_effect = lambda entity_type, urns, aspects: {
        urn: {"deprecation": (deprecation, None)} for urn in urns
    }
    return graph


@pytest.mark.parametrize("status", ["draft", "production"])
def test_contract_not_yet_active_keeps_an_earlier_deprecation(
    tmp_path: pathlib.Path, status: str
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", f"status: {status}")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_deprecation("ODCS contract test-contract-1 is deprecated")
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))

    assert not _aspects_of(list(src.get_workunits_internal()), DeprecationClass)


def test_retired_contract_is_not_deleted_when_the_lookup_fails(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_contracts(removed=False)
    graph.get_entities.side_effect = RuntimeError("gms hiccup")
    src = _make_source(
        tmp_path, graph=graph, path=str(contract_file), data_contract_urn="id"
    )

    workunits, _ = _run_with_keeps(src)
    assert not _soft_deleted_urns(workunits)
    assert any(
        w.title == "Could not read the data contracts of retired ODCS contracts"
        for w in src.report.warnings
    )


def test_deprecated_column_does_not_stop_clearing_the_dataset_deprecation(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "        logicalType: number\n",
        "        logicalType: number\n        deprecated: true\n",
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_deprecation("ODCS contract test-contract-1 is deprecated")
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    dataset_deprecations = [
        aspect.deprecated
        for wu in workunits
        if isinstance(aspect := _mcp(wu).aspect, DeprecationClass)
        and guess_entity_type(_mcp(wu).entityUrn or "") == "dataset"
    ]
    assert dataset_deprecations == [False]


@pytest.mark.parametrize(
    "removed, deleted",
    [(False, True), (True, False), (None, False)],
    ids=["live", "already-soft-deleted", "never-written"],
)
def test_retired_contract_soft_deletes_only_a_live_contract(
    tmp_path: pathlib.Path, removed: Optional[bool], deleted: bool
) -> None:
    """A contract already soft-deleted isn't sent again on every run, and the
    soft-delete is not primary, so the urn leaves the stale-removal state."""
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_contracts(removed)
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        verify_physical_urns_exist=False,
    )
    workunits = _run_with_keeps(src)[0]

    urn = "urn:li:dataContract:test-contract-1/t"
    assert _soft_deleted_urns(workunits) == ([urn] if deleted else [])
    assert all(
        not wu.is_primary_source
        for wu in workunits
        if isinstance(_mcp(wu).aspect, StatusClass) and _mcp(wu).entityUrn == urn
    )


def test_retired_contracts_are_read_in_one_batch(tmp_path: pathlib.Path) -> None:
    for name in ("a", "b", "c"):
        _write(
            tmp_path / f"{name}.odcs.yaml",
            _VALID_CONTRACT_BODY.replace("status: active", "status: retired").replace(
                "id: test-contract-1", f"id: contract-{name}", 1
            ),
        )
    graph = _graph_with_contracts(removed=False)
    src = _make_source(
        tmp_path, graph=graph, data_contract_urn="id", verify_physical_urns_exist=False
    )
    workunits = list(src.get_workunits_internal())

    assert len(_soft_deleted_urns(workunits)) == 3
    assert graph.get_entities.call_count == 1
    assert not any("dataContract" in str(call) for call in graph.exists.call_args_list)


def test_retired_contract_urn_too_long_to_exist_is_not_looked_up(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_contracts(removed=False)
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        data_contract_urn_prefix="p" * 600,
        verify_physical_urns_exist=False,
    )
    workunits = list(src.get_workunits_internal())

    assert not _soft_deleted_urns(workunits)
    assert graph.get_entities.call_count == 0
    assert any(
        i.title == "Retired ODCS contract has no data contract to remove"
        for i in src.report.infos
    )
    assert not src.report.warnings


_IN_REVIEW = "urn:li:lifecycleStageType:IN_REVIEW"
_DRAFT = "urn:li:lifecycleStageType:DRAFT"
_DEPRECATED = "urn:li:lifecycleStageType:DEPRECATED"
_ARCHIVED = "urn:li:lifecycleStageType:ARCHIVED"
_FOR_CONTRACTS = ["document", "glossaryTerm", "dataContract"]
_CONTRACT_STAGES: Dict[str, Optional[List[str]]] = {
    _IN_REVIEW: _FOR_CONTRACTS,
    _DRAFT: _FOR_CONTRACTS,
    _DEPRECATED: _FOR_CONTRACTS,
    _ARCHIVED: _FOR_CONTRACTS,
    "urn:li:lifecycleStageType:PUBLISHED": ["document", "glossaryTerm"],
}


def _field_undefined(query: str) -> GraphError:
    """The error a server raises for a field its schema doesn't have."""
    return GraphError(
        "Error executing graphql query: [{'message': 'Validation error "
        f"(FieldUndefined@[{query[:20]}]) : Field is undefined'}}]"
    )


def _answer_lifecycle_stages(
    graph: MagicMock, stages: Optional[Dict[str, Optional[List[str]]]]
) -> MagicMock:
    """Makes `graph` answer the lifecycle stage queries: `stages` maps each
    stage urn to its entity types (None: every type); None is a server without
    lifecycle stages."""

    def answer(query: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        if "listLifecycleStages" in query and stages is not None:
            return {
                "listLifecycleStages": [
                    {"urn": urn, "entityTypes": types} for urn, types in stages.items()
                ]
            }
        raise _field_undefined(query)

    graph.execute_graphql.side_effect = answer
    return graph


def _contract_stages(workunits: List) -> List[Optional[str]]:
    return [
        aspect.lifecycleStage
        for wu in workunits
        if isinstance(aspect := _mcp(wu).aspect, StatusClass)
        and guess_entity_type(_mcp(wu).entityUrn or "") == "dataContract"
    ]


@pytest.mark.parametrize(
    "status, stage, state",
    [
        ("proposed", _IN_REVIEW, DataContractStateClass.PENDING),
        ("draft", _DRAFT, DataContractStateClass.PENDING),
        # Written whole, so an active contract clears an earlier stage.
        ("active", None, DataContractStateClass.ACTIVE),
        ("deprecated", _DEPRECATED, DataContractStateClass.ACTIVE),
        ("production", None, DataContractStateClass.PENDING),
    ],
)
def test_contract_status_maps_to_a_lifecycle_stage(
    tmp_path: pathlib.Path, status: str, stage: Optional[str], state: str
) -> None:
    graph = _answer_lifecycle_stages(_graph_with_contracts(None), _CONTRACT_STAGES)
    src, workunits = _status_run(tmp_path, status, graph=graph)

    assert _contract_stages(workunits) == [stage]
    [contract_status] = _aspects_of(workunits, DataContractStatusClass)
    assert contract_status.state == state
    assert src.report.data_contract_lifecycle_stages == ({stage: 1} if stage else {})
    assert not src.report.warnings


def test_a_stage_for_every_entity_type_applies_to_contracts(
    tmp_path: pathlib.Path,
) -> None:
    graph = _answer_lifecycle_stages(_graph_with_contracts(None), {_DEPRECATED: None})
    _, workunits = _status_run(tmp_path, "deprecated", graph=graph)

    assert _contract_stages(workunits) == [_DEPRECATED]


@pytest.mark.parametrize(
    "stages",
    [
        pytest.param(None, id="no-lifecycle-stages"),
        pytest.param(
            {_DEPRECATED: ["document", "glossaryTerm"]}, id="not-for-contracts"
        ),
        pytest.param({_DEPRECATED: []}, id="disabled"),
        pytest.param({_DRAFT: _FOR_CONTRACTS}, id="not-listed"),
    ],
)
def test_contract_gets_no_stage_the_server_does_not_accept(
    tmp_path: pathlib.Path, stages: Optional[Dict[str, Optional[List[str]]]]
) -> None:
    """The server rejects a stage that doesn't apply to data contracts, so it
    isn't sent; the contract keeps its state, and the run says why."""
    graph = _answer_lifecycle_stages(_graph_with_contracts(None), stages)
    src, workunits = _status_run(tmp_path, "deprecated", graph=graph)

    assert _contract_stages(workunits) == [None]
    [contract_status] = _aspects_of(workunits, DataContractStatusClass)
    assert contract_status.state == DataContractStateClass.ACTIVE
    [info] = [
        i
        for i in src.report.infos
        if i.title == "ODCS contracts written without a lifecycle stage"
    ]
    assert _DEPRECATED in str(info.context)
    assert not src.report.warnings


_STAGES_LEFT = "ODCS contracts' lifecycle stages left as they are"


@pytest.mark.parametrize(
    "status, stages",
    [
        # The status aspect is left out, so a stage an earlier, connected run
        # set isn't cleared by this one.
        ("deprecated", []),
        ("draft", []),
        # No stage to keep: written whole, as with a connection.
        ("active", [None]),
    ],
)
def test_contract_stage_is_left_alone_without_a_datahub_connection(
    tmp_path: pathlib.Path, status: str, stages: List[Optional[str]]
) -> None:
    src, workunits = _status_run(tmp_path, status)

    assert _contract_stages(workunits) == stages
    assert len(_aspects_of(workunits, DataContractStatusClass)) == 1
    assert any(i.title == _STAGES_LEFT for i in src.report.infos) is (not stages)
    assert not any(
        i.title == "ODCS contracts written without a lifecycle stage"
        for i in src.report.infos
    )


def test_unreadable_lifecycle_stages_are_a_warning(tmp_path: pathlib.Path) -> None:
    graph = _graph_with_contracts(None)
    graph.execute_graphql.side_effect = RuntimeError("gms hiccup")
    src, workunits = _status_run(tmp_path, "deprecated", graph=graph)

    assert _contract_stages(workunits) == []
    assert any(
        w.title == "Could not read DataHub's lifecycle stages"
        for w in src.report.warnings
    )
    assert any(i.title == _STAGES_LEFT for i in src.report.infos)


def test_retired_contract_is_kept_when_lifecycle_stages_are_unreadable(
    tmp_path: pathlib.Path,
) -> None:
    """Neither archived nor soft-deleted: either would clear what the other
    set, so the outcome would flip with the stage read."""
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_contracts(False, stage=_ARCHIVED)
    graph.execute_graphql.side_effect = RuntimeError("gms hiccup")
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        verify_physical_urns_exist=False,
    )
    workunits, kept_urns = _run_with_keeps(src)

    urn = "urn:li:dataContract:test-contract-1/t"
    assert not _soft_deleted_urns(workunits)
    assert _contract_stages(workunits) == []
    assert src.report.data_contracts_archived == 0
    assert urn in kept_urns
    assert any(i.title == _STAGES_LEFT for i in src.report.infos)


def test_lifecycle_stages_are_read_once_per_run(tmp_path: pathlib.Path) -> None:
    for name in ("a", "b"):
        _write(
            tmp_path / f"{name}.odcs.yaml",
            _VALID_CONTRACT_BODY.replace(
                "status: active", "status: deprecated"
            ).replace("id: test-contract-1", f"id: contract-{name}", 1),
        )
    graph = _answer_lifecycle_stages(_graph_with_contracts(None), _CONTRACT_STAGES)
    src = _make_source(tmp_path, graph=graph, data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    assert _contract_stages(workunits) == [_DEPRECATED, _DEPRECATED]
    stage_reads = [
        c
        for c in graph.execute_graphql.call_args_list
        if "listLifecycleStages" in c.args[0]
    ]
    assert len(stage_reads) == 1


def test_active_contract_reads_no_lifecycle_stages(tmp_path: pathlib.Path) -> None:
    graph = _answer_lifecycle_stages(_graph_with_contracts(None), _CONTRACT_STAGES)
    _, workunits = _status_run(tmp_path, "active", graph=graph)

    assert _contract_stages(workunits) == [None]
    assert not any(
        "LifecycleStage" in str(c.args[0]) for c in graph.execute_graphql.call_args_list
    )


@pytest.mark.parametrize(
    "removed, stage, archived",
    [
        (False, None, True),
        (True, None, True),
        (False, _ARCHIVED, False),
        (None, None, False),
    ],
    ids=["live", "soft-deleted", "already-archived", "never-written"],
)
def test_retired_contract_is_archived_where_the_server_accepts_it(
    tmp_path: pathlib.Path,
    removed: Optional[bool],
    stage: Optional[str],
    archived: bool,
) -> None:
    """Archived instead of soft-deleted: hidden, but kept and reversible. One
    already archived isn't sent again, and none is created to be archived."""
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _answer_lifecycle_stages(
        _graph_with_contracts(removed, stage=stage), _CONTRACT_STAGES
    )
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        verify_physical_urns_exist=False,
    )
    workunits, kept_urns = _run_with_keeps(src)

    urn = "urn:li:dataContract:test-contract-1/t"
    assert not _soft_deleted_urns(workunits)
    assert _contract_stages(workunits) == ([_ARCHIVED] if archived else [])
    assert src.report.data_contracts_archived == (1 if archived else 0)
    # Tracked while retired, so it goes with its file.
    assert (urn in kept_urns) is (removed is not None)
    infos = [
        i
        for i in src.report.infos
        if i.title == "Retired ODCS contract's data contract archived"
    ]
    assert len(infos) == (1 if archived else 0)
    if archived:
        assert ("was=soft-deleted" in str(infos[0].context)) is bool(removed)


def test_retired_contract_is_soft_deleted_where_archived_is_not_accepted(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _answer_lifecycle_stages(
        _graph_with_contracts(False), {_DEPRECATED: _FOR_CONTRACTS}
    )
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        verify_physical_urns_exist=False,
    )
    workunits = list(src.get_workunits_internal())

    assert _soft_deleted_urns(workunits) == ["urn:li:dataContract:test-contract-1/t"]
    assert any(
        i.title == "ODCS contracts written without a lifecycle stage"
        and _ARCHIVED in str(i.context)
        for i in src.report.infos
    )


def test_retired_version_does_not_delete_the_active_contract_sharing_its_urn(
    tmp_path: pathlib.Path,
) -> None:
    """Contract urns carry no version, so a retired v1 and an active v2 with
    the same id share one; the active one must survive, whatever the order."""
    _write(
        tmp_path / "a.odcs.yaml",
        _VALID_CONTRACT_BODY.replace(
            "status: active", "status: active\nversion: 2.0.0"
        ),
    )
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("status: active", "status: retired"),
    )
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    graph.get_entities.return_value = {}
    src = _make_source(tmp_path, graph=graph, data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    assert "urn:li:dataContract:test-contract-1/t" not in _soft_deleted_urns(workunits)
    assert _contract_workunits(workunits)


@pytest.mark.parametrize(
    "active_flag, expected",
    [
        ("", [True, False]),
        ("    deprecated: true\n", [True, True]),
        ("    deprecated: false\n", [False, True, False]),
    ],
)
def test_active_contract_deprecation_flag_decides_a_shared_dataset(
    tmp_path: pathlib.Path, active_flag: str, expected: List[bool]
) -> None:
    """An active contract's own schema flag stands; without one, or with an
    explicit `false`, it wins over a deprecated contract read later. On a
    first run DataHub holds no deprecation yet, so the active contract must
    undo the one the deprecated contract wrote earlier in the run."""
    active = _VALID_CONTRACT_BODY.replace(
        "    physicalName: t\n", "    physicalName: t\n" + active_flag
    )
    _write(tmp_path / "a.odcs.yaml", active)
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("status: active", "status: deprecated"),
    )
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    graph.get_entities.return_value = {}
    src = _make_source(tmp_path, graph=graph)

    deprecations = _aspects_of(list(src.get_workunits_internal()), DeprecationClass)
    assert [d.deprecated for d in deprecations] == expected


def test_active_contract_wins_a_shared_dataset_without_a_connection(
    tmp_path: pathlib.Path,
) -> None:
    """The same-run clear needs no DataHub read, so a file-sink run gets it."""
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("status: active", "status: deprecated"),
    )
    src = _make_source(tmp_path)

    deprecations = _aspects_of(list(src.get_workunits_internal()), DeprecationClass)
    assert [d.deprecated for d in deprecations] == [True, False]


def test_active_contracts_own_deprecation_is_not_cleared_by_another(
    tmp_path: pathlib.Path,
) -> None:
    """One active contract marks the shared dataset deprecated; another active
    one without the flag must not clear it after."""
    _write(
        tmp_path / "a.odcs.yaml",
        _VALID_CONTRACT_BODY.replace(
            "    physicalName: t\n", "    physicalName: t\n    deprecated: true\n"
        ),
    )
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("status: active", "status: deprecated"),
    )
    _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    graph.get_entities.return_value = {}
    src = _make_source(tmp_path, graph=graph)

    deprecations = _aspects_of(list(src.get_workunits_internal()), DeprecationClass)
    assert deprecations
    assert deprecations[-1].deprecated


@pytest.mark.parametrize("status", ["draft", "proposed"])
@pytest.mark.parametrize("flagged_file", ["a.odcs.yaml", "c.odcs.yaml"])
def test_flag_on_a_contract_not_yet_active_is_not_cleared_by_an_active_one(
    tmp_path: pathlib.Path, status: str, flagged_file: str
) -> None:
    """A draft's `deprecated: true` and an active contract with the same id
    share a dataset. The graph already holds the draft's write, as it does
    once the sink has flushed it; the end-of-run clear must still leave it."""
    flagged = _VALID_CONTRACT_BODY.replace(
        "status: active", f"status: {status}"
    ).replace("    physicalName: t\n", "    physicalName: t\n    deprecated: true\n")
    _write(tmp_path / flagged_file, flagged)
    _write(tmp_path / "b.odcs.yaml", _VALID_CONTRACT_BODY)
    graph = _graph_with_deprecation(
        "Marked deprecated in ODCS contract test-contract-1"
    )
    src = _make_source(tmp_path, graph=graph)

    deprecations = _aspects_of(list(src.get_workunits_internal()), DeprecationClass)
    assert [d.deprecated for d in deprecations] == [True]


def test_deprecation_clear_reports_a_failed_read_and_clears_nothing(
    tmp_path: pathlib.Path,
) -> None:
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    graph.get_entities.side_effect = RuntimeError("gms hiccup")
    src, workunits = _status_run(tmp_path, "active", graph=graph)

    assert not _aspects_of(workunits, DeprecationClass)
    assert any(
        w.title == "Could not read the deprecation of ODCS datasets"
        for w in src.report.warnings
    )


def test_deprecation_clear_without_a_connection_reports_it(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _status_run(tmp_path, "active")

    assert not _aspects_of(workunits, DeprecationClass)
    assert any(
        i.title == "ODCS deprecations not checked without a DataHub connection"
        for i in src.report.infos
    )


def test_retired_contract_emits_no_assertions(tmp_path: pathlib.Path) -> None:
    src, workunits = _status_run(tmp_path, "retired")

    assert not _aspects_of(workunits, AssertionInfoClass)


@pytest.mark.parametrize(
    "stage, reported",
    [
        pytest.param(None, True, id="live"),
        pytest.param(_ARCHIVED, False, id="archived"),
    ],
)
def test_retired_contract_keeps_a_shared_physical_contract_and_reports_it(
    tmp_path: pathlib.Path, stage: Optional[str], reported: bool
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    graph = _graph_with_contracts(removed=False, stage=stage)
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        emit_physical_data_contract=True,
    )
    workunits = list(src.get_workunits_internal())

    removed = _soft_deleted_urns(workunits)
    assert removed == [
        odcs_data_contract_urn(
            "urn:li:dataset:(urn:li:dataPlatform:odcs,test-contract-1.t,PROD)"
        )
    ]
    assert (
        any(
            w.title == "Retired ODCS contract still has a data contract on its table"
            for w in src.report.warnings
        )
        is reported
    )


def test_physically_bound_deprecated_contract_is_reported(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: deprecated")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
    )
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DeprecationClass)
    assert any(
        i.title == "ODCS contract status not shown for a physically bound contract"
        for i in src.report.infos
    )


def test_data_contract_logical_only_without_binding(tmp_path: pathlib.Path) -> None:
    """No physical binding (kafka server) => the logical dataset still gets its
    self-consistent contract, but there is no physical contract."""
    body = _VALID_CONTRACT_BODY.replace("type: postgres", "type: kafka")
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, LogicalParentClass)
    props = _aspects_of(workunits, DataContractPropertiesClass)
    assert len(props) == 1
    assert "urn:li:dataPlatform:odcs" in props[0].entity
    assert src.report.data_contracts_emitted == 1


def test_unstorable_authoritative_definition_urls_skipped_and_warned(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY + (
        "authoritativeDefinitions:\n"
        "  - url: ../docs/orders.md\n"
        "    type: implementation\n"
        "  - url: jdbc:postgresql://db.example/orders\n"
        "    type: implementation\n"
        "  - url: https://example.com/def\n"
        "    type: businessDefinition\n"
    )
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    memory = _aspects_of(workunits, InstitutionalMemoryClass)
    assert [e.url for e in memory[0].elements] == ["https://example.com/def"]
    assert _aspects_of(workunits, DataContractPropertiesClass)
    warnings = [
        w
        for w in src.report.warnings
        if "authoritativeDefinitions" in str(getattr(w, "title", ""))
    ]
    assert len(warnings) == 1
    # Entries merge by title and message, so count contexts to catch a
    # regression to one warning per URL.
    assert len(warnings[0].context) == 1
    assert "../docs/orders.md" in str(warnings[0].context)
    assert "jdbc:postgresql://db.example/orders" in str(warnings[0].context)


def _contract_workunits(workunits: List) -> List:
    return [
        wu
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), DataContractPropertiesClass)
    ]


def test_id_keyed_contract_holds_the_odcs_document(tmp_path: pathlib.Path) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    [contract_wu] = _contract_workunits(workunits)
    assert _mcp(contract_wu).entityUrn == "urn:li:dataContract:test-contract-1/t"
    assert contract_wu.is_primary_source is True
    props = _mcp(contract_wu).aspect
    assert isinstance(props, DataContractPropertiesClass)
    assert "urn:li:dataPlatform:odcs" in props.entity
    assert props.rawContract == _VALID_CONTRACT_BODY


def test_prefixed_contract_stays_with_its_assertions(
    tmp_path: pathlib.Path,
) -> None:
    """One ODCS-owned contract per schema entry, on the dataset its assertions
    target, never a second entity-keyed copy beside it."""
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn="id",
        data_contract_urn_prefix="acme/contracts/",
    )
    workunits = list(src.get_workunits_internal())

    [contract_wu] = _contract_workunits(workunits)
    assert _mcp(contract_wu).entityUrn == (
        "urn:li:dataContract:acme/contracts/test-contract-1/t"
    )
    assert contract_wu.is_primary_source is True
    props = _mcp(contract_wu).aspect
    assert isinstance(props, DataContractPropertiesClass)
    assert props.entity == _logical_urn_of(workunits)


def test_physical_data_contract_is_refused_for_id_keyed_contracts(
    tmp_path: pathlib.Path,
) -> None:
    """It would move the contract onto the table without its assertions."""
    with pytest.raises(ValidationError, match="emit_physical_data_contract"):
        _make_source(tmp_path, data_contract_urn="id", emit_physical_data_contract=True)


def test_id_keyed_contract_keeps_its_urn_when_a_schema_entry_is_renamed(
    tmp_path: pathlib.Path,
) -> None:
    """The schema entry's ODCS id names the contract, not its name."""
    urns = []
    for name in ("t", "renamed"):
        body = _VALID_CONTRACT_BODY.replace(
            "  - name: t\n", f"  - id: orders_tbl\n    name: {name}\n"
        )
        contract_file = _write(tmp_path / "c.odcs.yaml", body)
        src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
        [contract_wu] = _contract_workunits(list(src.get_workunits_internal()))
        urns.append(_mcp(contract_wu).entityUrn)
    assert urns == ["urn:li:dataContract:test-contract-1/orders_tbl"] * 2


def test_numeric_schema_entry_id_keys_the_contract(tmp_path: pathlib.Path) -> None:
    """An unquoted numeric id still names the schema entry."""
    body = _VALID_CONTRACT_BODY.replace("  - name: t\n", "  - id: 42\n    name: t\n")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    [contract_wu] = _contract_workunits(list(src.get_workunits_internal()))
    assert _mcp(contract_wu).entityUrn == "urn:li:dataContract:test-contract-1/42"


def test_physical_data_contract_flag_is_inert_without_contracts(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn="id",
        emit_data_contract=False,
        emit_physical_data_contract=True,
    )
    workunits = list(src.get_workunits_internal())

    assert workunits
    assert not _contract_workunits(workunits)


def test_off_spec_schema_entry_id_falls_back_to_its_name(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("  - name: t\n", "  - id: [x]\n    name: t\n")
    assert body != _VALID_CONTRACT_BODY
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    [contract_wu] = _contract_workunits(list(src.get_workunits_internal()))

    assert _mcp(contract_wu).entityUrn == "urn:li:dataContract:test-contract-1/t"
    assert any(
        w.title == "ODCS values dropped as off-spec" for w in src.report.warnings
    )


def test_contract_scoped_server_override_for_no_contract_warns(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        server_overrides=[
            {"server": "prod-postgres", "env": "DEV", "contract": "test-contract-1"},
            {"server": "prod-postgres", "env": "DEV", "contract": "test-contract-l"},
        ],
    )
    list(src.get_workunits_internal())
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "server_overrides contracts match no contract"
    ]
    assert list(warning.context) == ["contracts=['test-contract-l']"]


@pytest.mark.parametrize(
    "old, new",
    [
        pytest.param("id: test-contract-1", "id: '  '", id="contract-id"),
        pytest.param("  - name: t\n", "  - name: ''\n", id="schema-name"),
    ],
)
def test_empty_urn_part_emits_no_contract(
    tmp_path: pathlib.Path, old: str, new: str
) -> None:
    contract_file = _write(
        tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY.replace(old, new)
    )
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    assert not _contract_workunits(workunits)
    assert any(
        w.title == "ODCS data contract urn has an empty part"
        for w in src.report.warnings
    )
    assert src.report.data_contracts_skipped_empty_urn_part == 1


def test_server_override_for_a_skipped_contract_is_not_reported(
    tmp_path: pathlib.Path,
) -> None:
    """A contract that fails validation was still read."""
    contract_file = _write(
        tmp_path / "c.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("kind: DataContract", "kind: NotAContract"),
    )
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        strict_validation=True,
        server_overrides=[
            {"server": "prod-postgres", "env": "DEV", "contract": "test-contract-1 "}
        ],
    )
    list(src.get_workunits_internal())
    assert not any(
        w.title == "server_overrides contracts match no contract"
        for w in src.report.warnings
    )


def test_id_keyed_contract_per_schema_entry(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY + (
        "  - name: u\n"
        "    physicalName: u\n"
        "    properties:\n"
        "      - name: id\n"
        "        logicalType: number\n"
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    assert {_mcp(wu).entityUrn for wu in _contract_workunits(workunits)} == {
        "urn:li:dataContract:test-contract-1/t",
        "urn:li:dataContract:test-contract-1/u",
    }


def test_contract_id_with_urn_reserved_characters_is_encoded(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: orders(v2)")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    [contract_wu] = _contract_workunits(workunits)
    assert _mcp(contract_wu).entityUrn == "urn:li:dataContract:orders%28v2%29/t"


def test_contract_urn_keeps_id_and_schema_name_apart(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: a/b")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn="id",
        data_contract_urn_prefix="acme/contracts",
    )

    [contract_wu] = _contract_workunits(list(src.get_workunits_internal()))
    assert _mcp(contract_wu).entityUrn == "urn:li:dataContract:acme/contracts/a%2Fb/t"


def test_contract_urn_over_the_length_limit_skips_only_the_contract(
    tmp_path: pathlib.Path,
) -> None:
    # Under 512 characters, but over 512 once its `:` are URL-encoded.
    body = _VALID_CONTRACT_BODY.replace("id: test-contract-1", f"id: '{'a:' * 150}'")
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    assert not _contract_workunits(workunits)
    assert _aspects_of(workunits, AssertionInfoClass)
    assert any(
        w.title == "ODCS data contract urn too long" for w in src.report.warnings
    )


def test_raw_contract_has_url_credentials_redacted(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "    port: 5432\n",
        "    port: 5432\n    endpointUrl: https://svc:hunter2@api.example.internal/v1\n",
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")

    [props] = _aspects_of(
        list(src.get_workunits_internal()), DataContractPropertiesClass
    )
    assert props.rawContract is not None
    assert "hunter2" not in props.rawContract
    assert "https://<redacted>@api.example.internal/v1" in props.rawContract


@pytest.mark.parametrize(
    "text, expected",
    [
        ("https://u:p@ss@host/x", "https://<redacted>@host/x"),
        ("http://host:8080/a@b", "http://host:8080/a@b"),
        ("http://h:1/path?q=a@b", "http://h:1/path?q=a@b"),
    ],
)
def test_url_credentials_are_redacted_without_touching_paths(
    text: str, expected: str
) -> None:
    assert redact_url_credentials(text) == expected


def test_schema_entries_with_the_same_name_in_one_file_are_reported(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY + (
        "  - name: t\n"
        "    physicalName: t2\n"
        "    properties:\n"
        "      - name: id\n"
        "        logicalType: number\n"
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")
    list(src.get_workunits_internal())

    assert any(
        w.title == "ODCS schema entries share a data contract urn"
        for w in src.report.warnings
    )


def test_contract_id_reused_across_files_keeps_separate_contracts_unbound(
    tmp_path: pathlib.Path,
) -> None:
    # As before physical binding: each file's entries get their contracts.
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(
        tmp_path / "b.odcs.yaml", _VALID_CONTRACT_BODY.replace("name: t\n", "name: u\n")
    )
    src = _make_source(tmp_path, data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    assert {_mcp(wu).entityUrn for wu in _contract_workunits(workunits)} == {
        "urn:li:dataContract:test-contract-1/t",
        "urn:li:dataContract:test-contract-1/u",
    }
    assert src.report.data_contracts_skipped_shared_id == 0
    assert any(
        i.title == "ODCS contract id used by more than one file"
        for i in src.report.infos
    )


def test_contract_id_reused_across_files_keys_only_the_first_files_contracts(
    tmp_path: pathlib.Path,
) -> None:
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(
        tmp_path / "b.odcs.yaml", _VALID_CONTRACT_BODY.replace("name: t\n", "name: u\n")
    )
    src = _make_source(tmp_path, data_contract_urn="id", bind_to_physical_dataset=True)
    workunits, _ = _run_with_keeps(src)

    assert {_mcp(wu).entityUrn for wu in _contract_workunits(workunits)} == {
        "urn:li:dataContract:test-contract-1/t"
    }
    assert src.report.data_contracts_skipped_shared_id == 1
    assert any(
        w.title == "ODCS contract id used by more than one file"
        for w in src.report.warnings
    )


def test_ids_differing_only_by_encoding_get_separate_contracts(
    tmp_path: pathlib.Path,
) -> None:
    _write(
        tmp_path / "a.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: a/b"),
    )
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: a%2Fb"),
    )
    src = _make_source(tmp_path, data_contract_urn="id")
    workunits = list(src.get_workunits_internal())

    assert {_mcp(wu).entityUrn for wu in _contract_workunits(workunits)} == {
        "urn:li:dataContract:a%2Fb/t",
        "urn:li:dataContract:a%252Fb/t",
    }
    assert not any(
        w.title == "ODCS schema entries share a data contract urn"
        for w in src.report.warnings
    )


def test_oversized_contract_is_emitted_without_its_raw_text(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(odcs_source, "MAX_RAW_CONTRACT_BYTES", 10)
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    src = _make_source(tmp_path, path=str(contract_file), data_contract_urn="id")

    [props] = _aspects_of(
        list(src.get_workunits_internal()), DataContractPropertiesClass
    )
    assert props.rawContract is None
    assert any(
        w.title == "ODCS contract too large to store in full"
        for w in src.report.warnings
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"data_contract_urn_prefix": "acme/contracts"},
        {"data_contract_urn": "entity", "data_contract_urn_prefix": "acme/contracts"},
        {"data_contract_urn": "id", "data_contract_urn_prefix": "//"},
    ],
)
def test_data_contract_urn_prefix_needs_id_mode(
    tmp_path: pathlib.Path, overrides: Dict[str, str]
) -> None:
    with pytest.raises(ValidationError):
        _make_source(tmp_path, **overrides)


def _physical_first_source(
    tmp_path: pathlib.Path, body: str, **overrides: Any
) -> ODCSSource:
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    return _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
        **overrides,
    )


def _assertion_entities(workunits: List) -> Set[str]:
    entities = set()
    for info in _aspects_of(workunits, AssertionInfoClass):
        sub = (
            info.fieldAssertion
            or info.schemaAssertion
            or info.freshnessAssertion
            or info.customAssertion
        )
        entities.add(sub.entity)
    return entities


def _assertion_urns(workunits: List) -> Set[str]:
    return {
        str(_mcp(wu).entityUrn)
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
    }


_PHYSICAL_URN = "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)"


def test_one_server_contract_binds_to_its_physical_table(
    tmp_path: pathlib.Path,
) -> None:
    src = _physical_first_source(tmp_path, _VALID_CONTRACT_BODY)
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DatasetPropertiesClass)
    assert not _aspects_of(workunits, LogicalParentClass)
    assert _assertion_entities(workunits) == {_PHYSICAL_URN}
    [props] = _aspects_of(workunits, DataContractPropertiesClass)
    assert props.entity == _PHYSICAL_URN
    assert src.report.physical_first_bindings == 1


_OWN_CONTRACT_URN = "urn:li:dataContract:test-contract-1/t"
_OTHER_CONTRACT_URN = "urn:li:dataContract:hand-written"


def _graph_with_table_contracts(
    contracts: Dict[str, Dict[str, Any]], fail: bool = False
) -> Any:
    """A graph where the physical table exists and has these contracts, keyed by
    urn, each mapped to its aspects by name."""
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    if fail:
        graph.get_related_entities.side_effect = RuntimeError("gms hiccup")
    graph.get_related_entities.return_value = [
        RelatedEntity(urn=urn, relationship_type="ContractFor") for urn in contracts
    ]
    graph.get_entities.side_effect = lambda entity_name, urns, aspects: {
        urn: {name: (aspect, None) for name, aspect in contracts[urn].items()}
        for urn in urns
    }
    return graph


def _bound_with_graph(
    tmp_path: pathlib.Path, graph: Any, body: str = _VALID_CONTRACT_BODY
) -> ODCSSource:
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    return _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
    )


def _live_contract(
    removed: bool = False, stage: Optional[str] = None
) -> Dict[str, Any]:
    return {
        "dataContractProperties": DataContractPropertiesClass(entity=_PHYSICAL_URN),
        "status": StatusClass(removed=removed, lifecycleStage=stage),
    }


def test_table_with_another_contract_gets_no_second_one(
    tmp_path: pathlib.Path,
) -> None:
    graph = _graph_with_table_contracts({_OTHER_CONTRACT_URN: _live_contract()})
    src = _bound_with_graph(tmp_path, graph)
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert _assertion_entities(workunits) == {_PHYSICAL_URN}
    assert src.report.data_contracts_skipped_existing_contract == 1
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Physical table already has a data contract"
    ]
    assert any(_OTHER_CONTRACT_URN in c for c in warning.context)


@pytest.mark.parametrize(
    "contracts",
    [
        pytest.param({}, id="none"),
        pytest.param(
            {_OTHER_CONTRACT_URN: _live_contract(removed=True)}, id="soft-deleted"
        ),
        pytest.param(
            {_OTHER_CONTRACT_URN: _live_contract(stage=_ARCHIVED)}, id="archived"
        ),
        pytest.param({_OTHER_CONTRACT_URN: {}}, id="hard-deleted"),
        pytest.param({_OWN_CONTRACT_URN: _live_contract()}, id="its-own"),
    ],
)
def test_table_without_another_live_contract_gets_this_one(
    tmp_path: pathlib.Path, contracts: Dict[str, Dict[str, Any]]
) -> None:
    src = _bound_with_graph(tmp_path, _graph_with_table_contracts(contracts))
    workunits = list(src.get_workunits_internal())

    [props] = _aspects_of(workunits, DataContractPropertiesClass)
    assert props.entity == _PHYSICAL_URN
    assert src.report.data_contracts_skipped_existing_contract == 0


def test_archived_contract_from_an_earlier_run_is_not_soft_deleted(
    tmp_path: pathlib.Path,
) -> None:
    """An archived contract the previous run wrote doesn't block the new one,
    so it isn't soft-deleted as a blocker only to be archived again."""
    graph = _graph_with_table_contracts(
        {_OTHER_CONTRACT_URN: _live_contract(stage=_ARCHIVED)}
    )
    src = _bound_with_graph(tmp_path, graph)
    with patch.object(
        src, "_previous_run_contract_urns", return_value={_OTHER_CONTRACT_URN}
    ):
        workunits = list(src.get_workunits_internal())

    [props] = _aspects_of(workunits, DataContractPropertiesClass)
    assert props.entity == _PHYSICAL_URN
    assert not [a for a in _aspects_of(workunits, StatusClass) if a.removed]


@pytest.mark.parametrize(
    "contracts, kept",
    [
        pytest.param(
            {
                _OWN_CONTRACT_URN: _live_contract(),
                "urn:li:dataContract:ui": _live_contract(),
            },
            True,
            id="written-by-an-earlier-run",
        ),
        pytest.param(
            {"urn:li:dataContract:ui": _live_contract()}, False, id="never-written"
        ),
    ],
)
def test_skipped_contract_from_an_earlier_run_is_not_stale_removed(
    tmp_path: pathlib.Path, contracts: Dict[str, Dict[str, Any]], kept: bool
) -> None:
    src = _bound_with_graph(tmp_path, _graph_with_table_contracts(contracts))
    workunits, kept_urns = _run_with_keeps(src)

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert src.report.data_contracts_skipped_existing_contract == 1
    assert (_OWN_CONTRACT_URN in kept_urns) is kept


_ENTRY_WITH_ID_BODY = _VALID_CONTRACT_BODY.replace(
    "  - name: t\n", "  - name: t\n    id: orders\n"
)


@pytest.mark.parametrize(
    "linked",
    [
        pytest.param("urn:li:dataContract:test-contract-1/t", id="its-name-keyed-urn"),
        pytest.param(
            "urn:li:dataContract:test-contract-1/other_entry", id="a-sibling-entry"
        ),
    ],
)
def test_same_contract_urns_block_without_stale_removal(
    tmp_path: pathlib.Path, linked: str
) -> None:
    """Without stale removal nothing retires the entry's old urn, so it blocks
    like any other contract. With it, see test_odcs_contract_placement.py."""
    graph = _graph_with_table_contracts({linked: _live_contract()})
    src = _bound_with_graph(tmp_path, graph, _ENTRY_WITH_ID_BODY)
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert src.report.data_contracts_skipped_existing_contract == 1


_RETENTION_TERMS = {
    "retention_glossary_terms": [
        {"min_days": 365, "term": "urn:li:glossaryTerm:Retention.1Year"}
    ]
}


@pytest.mark.parametrize(
    "mode, emit_data_contract, extra, reported",
    [
        ("entity", True, {}, True),
        ("id", True, {}, False),
        ("id", False, _RETENTION_TERMS, False),
        ("id", False, {}, True),
    ],
    ids=["entity", "id", "id-keying-terms-only", "id-keying-nothing"],
)
def test_schema_entry_id_is_reported_as_ignored_unless_it_keys_contracts(
    tmp_path: pathlib.Path,
    mode: str,
    emit_data_contract: bool,
    extra: Dict[str, Any],
    reported: bool,
) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _ENTRY_WITH_ID_BODY)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn=mode,
        emit_data_contract=emit_data_contract,
        **extra,
    )
    list(src.get_workunits_internal())

    assert ("<root>.schema[*].id" in src.report.spec_fields_ignored) is reported


def test_numeric_id_of_a_skipped_contract_matches_its_server_override(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = _write(
        tmp_path / "c.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: 42"),
    )
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        strict_validation=True,
        server_overrides=[{"server": "prod-postgres", "env": "DEV", "contract": "42"}],
    )
    list(src.get_workunits_internal())
    assert src.report.contracts_skipped == 1

    assert not any(
        w.title == "server_overrides contracts match no contract"
        for w in src.report.warnings
    )


def test_table_contracts_are_read_once_per_table(tmp_path: pathlib.Path) -> None:
    graph = _graph_with_table_contracts({_OTHER_CONTRACT_URN: _live_contract()})
    for name in ("a", "b"):
        _write(
            tmp_path / f"{name}.odcs.yaml",
            _VALID_CONTRACT_BODY.replace("id: test-contract-1", f"id: {name}"),
        )
    src = _make_source(
        tmp_path, graph=graph, data_contract_urn="id", bind_to_physical_dataset=True
    )
    list(src.get_workunits_internal())

    assert src.report.data_contracts_skipped_existing_contract == 2
    assert graph.get_related_entities.call_count == 1
    assert graph.get_entities.call_count == 1


def test_dataset_keyed_contract_on_the_table_is_named_in_the_warning(
    tmp_path: pathlib.Path,
) -> None:
    graph = _graph_with_table_contracts(
        {odcs_data_contract_urn(_PHYSICAL_URN): _live_contract()}
    )
    src = _bound_with_graph(tmp_path, graph)
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Physical table already has a data contract"
    ]
    assert odcs_data_contract_urn(_PHYSICAL_URN) in str(list(warning.context))


def test_two_entries_bound_to_one_table_in_a_run_write_one_contract(
    tmp_path: pathlib.Path,
) -> None:
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: test-contract-2"),
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_table_contracts({}),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
    )
    workunits = list(src.get_workunits_internal())

    [props] = _aspects_of(workunits, DataContractPropertiesClass)
    assert props.entity == _PHYSICAL_URN
    assert src.report.data_contracts_skipped_existing_contract == 1


def test_unreadable_table_contracts_warn_without_writing_one(
    tmp_path: pathlib.Path,
) -> None:
    graph = _graph_with_table_contracts({}, fail=True)
    src = _bound_with_graph(tmp_path, graph)
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert _assertion_entities(workunits) == {_PHYSICAL_URN}
    assert any(
        w.title == "Could not read the physical table's data contracts"
        for w in src.report.warnings
    )
    assert not src.report.failures
    assert src.report.data_contracts_skipped_lookup_failed == 1


def test_unreadable_previous_run_state_fails_the_run_without_skipping_the_file(
    tmp_path: pathlib.Path,
) -> None:
    graph = _graph_with_table_contracts({_OTHER_CONTRACT_URN: _live_contract()})
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    config = ODCSSourceConfig.model_validate(
        {
            "path": str(contract_file),
            "data_contract_urn": "id",
            "bind_to_physical_dataset": True,
            "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
        }
    )
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    ctx.graph = graph
    src = ODCSSource(config=config, ctx=ctx)
    with patch.object(
        src.state_provider,
        "get_last_checkpoint",
        side_effect=RuntimeError("gms hiccup"),
    ):
        workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert _assertion_entities(workunits) == {_PHYSICAL_URN}
    assert not src.report.files_skipped
    assert [f.title for f in src.report.failures] == [
        "Could not read the previous ODCS run's state",
        "Could not read the previous ODCS run's glossary terms",
    ]
    assert src.report.data_contracts_skipped_existing_contract == 1


def test_table_contracts_unchecked_without_a_graph_is_noted(
    tmp_path: pathlib.Path,
) -> None:
    src = _physical_first_source(tmp_path, _VALID_CONTRACT_BODY)
    workunits = list(src.get_workunits_internal())

    assert _aspects_of(workunits, DataContractPropertiesClass)
    assert any(
        i.title == "Existing data contracts on physical tables not checked"
        for i in src.report.infos
    )


def test_several_servers_keep_the_logical_dataset(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "schema:\n",
        "  - server: events\n    type: kafka\n    host: kafka.example.internal\nschema:\n",
        1,
    )
    src = _physical_first_source(tmp_path, body)
    workunits = list(src.get_workunits_internal())

    assert _aspects_of(workunits, DatasetPropertiesClass)
    [link] = _aspects_of(workunits, LogicalParentClass)
    assert "urn:li:dataPlatform:odcs" in link.parent.destinationUrn
    assert _assertion_entities(workunits) == {_PHYSICAL_URN}


def test_unbound_entry_keeps_the_logical_mapping(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace("type: postgres", "type: kafka")
    src = _physical_first_source(tmp_path, body)
    workunits = list(src.get_workunits_internal())

    [entity] = _assertion_entities(workunits)
    assert "urn:li:dataPlatform:odcs" in entity
    assert src.report.physical_first_bindings == 0


def test_missing_physical_table_keeps_the_logical_mapping(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    graph = MagicMock()
    graph.exists.return_value = False
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
    )
    workunits = list(src.get_workunits_internal())

    [entity] = _assertion_entities(workunits)
    assert "urn:li:dataPlatform:odcs" in entity
    assert src.report.physical_urns_unverified == 1


def test_physical_first_rules_without_id_are_reported(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "- id: t_id_no_nulls\n            metric:", "- metric:"
    )
    src = _physical_first_source(tmp_path, body)
    list(src.get_workunits_internal())

    assert any(
        w.title == "ODCS quality rules without an id on a physically bound contract"
        for w in src.report.warnings
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"bind_to_physical_dataset": True},
        {"bind_to_physical_dataset": True, "emit_data_contract": False},
        {
            "bind_to_physical_dataset": True,
            "data_contract_urn": "id",
            "emit_logical_parent": False,
        },
    ],
)
def test_physical_binding_needs_id_keyed_urns_and_physical_writes(
    tmp_path: pathlib.Path, overrides: Dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        _make_source(tmp_path, **overrides)


def test_physically_bound_one_server_contract_sets_no_domain(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "status: active", "status: active\ndomain: sales"
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
        emit_domain_association=True,
    )
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DomainsClass)
    assert any(
        i.title == "ODCS domain not set for a physically bound contract"
        for i in src.report.infos
    )


def test_failed_table_lookup_keeps_the_logical_dataset(tmp_path: pathlib.Path) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    graph = MagicMock()
    graph.exists.side_effect = RuntimeError("gms hiccup")
    graph.get_aspect.return_value = None
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
    )
    workunits = list(src.get_workunits_internal())

    # The assertions stay on the table, so their urns don't change with the
    # lookup, and the logical dataset is kept as well.
    assert _aspects_of(workunits, DatasetPropertiesClass)
    assert _assertion_entities(workunits) == {_PHYSICAL_URN}


def test_link_written_this_run_is_not_cleared(tmp_path: pathlib.Path) -> None:
    """A one-server entry does not clear a link another contract wrote to the
    same table earlier in the run."""
    two_servers = _VALID_CONTRACT_BODY.replace(
        "id: test-contract-1", "id: other-contract"
    ).replace(
        "schema:\n",
        "  - server: events\n    type: kafka\n    host: kafka.example.internal\nschema:\n",
        1,
    )
    _write(tmp_path / "a.odcs.yaml", two_servers)
    _write(tmp_path / "b.odcs.yaml", _VALID_CONTRACT_BODY)
    own_logical = "urn:li:dataset:(urn:li:dataPlatform:odcs,test-contract-1.t,PROD)"
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.side_effect = lambda urn, aspect_cls: (
        LogicalParentClass(parent=EdgeClass(destinationUrn=own_logical))
        if aspect_cls is LogicalParentClass
        else None
    )
    src = _make_source(
        tmp_path, graph=graph, data_contract_urn="id", bind_to_physical_dataset=True
    )

    links = _aspects_of(list(src.get_workunits_internal()), LogicalParentClass)
    assert [link.parent.destinationUrn for link in links if link.parent] == [
        "urn:li:dataset:(urn:li:dataPlatform:odcs,other-contract.t,PROD)"
    ]
    assert all(link.parent is not None for link in links)


def test_physically_bound_assertions_use_physical_column_names(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "      - name: id\n",
        "      - name: customerId\n        physicalName: CUSTOMER_ID\n",
    ).replace("type: postgres", "type: snowflake\n    account: acme")
    src = _physical_first_source(tmp_path, body)
    workunits = list(src.get_workunits_internal())

    paths = set()
    for info in _aspects_of(workunits, AssertionInfoClass):
        if info.fieldAssertion is not None:
            sub = info.fieldAssertion
            paths.add((sub.fieldValuesAssertion or sub.fieldMetricAssertion).field.path)
        if info.schemaAssertion is not None:
            paths.update(f.fieldPath for f in info.schemaAssertion.schema.fields)
    assert paths == {"customer_id"}


def test_tag_prefix_reaches_schema_assertion_field_tags(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "        logicalType: number\n",
        "        logicalType: number\n        tags: [uid]\n",
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file), tag_prefix="odcs.")
    workunits = list(src.get_workunits_internal())

    def field_tags(schema: SchemaMetadataClass) -> Dict[str, Set[str]]:
        return {
            f.fieldPath: {t.tag for t in (f.globalTags.tags if f.globalTags else [])}
            for f in schema.fields
        }

    [dataset_schema] = _aspects_of(workunits, SchemaMetadataClass)
    [schema_assertion] = [
        info.schemaAssertion
        for info in _aspects_of(workunits, AssertionInfoClass)
        if info.schemaAssertion is not None
    ]
    column_tags = field_tags(dataset_schema)
    # The assertion pins the dataset's columns, so its tags must be the same
    # entities; the prefixed urn guards against both sides losing the prefix.
    assert field_tags(schema_assertion.schema) == column_tags
    assert set().union(*column_tags.values()) == {"urn:li:tag:odcs.uid"}


def _field_assertion_paths(workunits: List) -> Set[str]:
    paths = set()
    for info in _aspects_of(workunits, AssertionInfoClass):
        if info.fieldAssertion is not None:
            sub = info.fieldAssertion
            paths.add((sub.fieldValuesAssertion or sub.fieldMetricAssertion).field.path)
    return paths


def _bound_to_cased_table(
    tmp_path: pathlib.Path, body: str, table_schema: bool
) -> List:
    """Workunits for a Snowflake-bound contract whose table has a
    `CUSTOMER_ID` column, read from DataHub when `table_schema` is set."""
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    schema = SchemaMetadataClass(
        schemaName="t",
        platform="urn:li:dataPlatform:snowflake",
        version=0,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=""),
        fields=[
            SchemaFieldClass(
                fieldPath="CUSTOMER_ID",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="NUMBER",
            )
        ],
    )
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.side_effect = lambda urn, aspect_cls: (
        schema if table_schema and aspect_cls is SchemaMetadataClass else None
    )
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
    )
    return list(src.get_workunits_internal())


_CASED_COLUMN_BODY = _VALID_CONTRACT_BODY.replace(
    "      - name: id\n",
    "      - name: customerId\n        physicalName: CUSTOMER_ID\n",
).replace("type: postgres", "type: snowflake\n    account: acme")


def test_bound_columns_follow_the_tables_own_casing(tmp_path: pathlib.Path) -> None:
    """With a DataHub connection the table's columns decide the casing, so a
    Snowflake table ingested with `preserve_column_case` still matches."""
    workunits = _bound_to_cased_table(tmp_path, _CASED_COLUMN_BODY, table_schema=True)
    assert _field_assertion_paths(workunits) == {"CUSTOMER_ID"}


def test_rule_without_id_keeps_its_urn_whether_the_table_is_read(
    tmp_path: pathlib.Path,
) -> None:
    body = _CASED_COLUMN_BODY.replace(
        "- id: t_id_no_nulls\n            metric", "- metric"
    )
    read = _bound_to_cased_table(tmp_path / "read", body, table_schema=True)
    unread = _bound_to_cased_table(tmp_path / "unread", body, table_schema=False)

    assert _field_assertion_paths(read) != _field_assertion_paths(unread)
    assert _assertion_urns(read) == _assertion_urns(unread)


def test_measure_rules_are_not_bound_to_the_physical_table(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "        logicalType: number\n",
        "        logicalType: number\n        semanticType: measure\n",
    ).replace("apiVersion: v3.1.0", "apiVersion: v3.2.0")
    src = _physical_first_source(tmp_path, body)

    assert not _field_assertion_paths(list(src.get_workunits_internal()))
    assert any(
        i.title == "ODCS quality rules on measures not bound to the physical table"
        for i in src.report.infos
    )


def test_columns_nested_under_a_measure_have_no_physical_path() -> None:
    entry = ODCSSchemaObject.model_validate(
        {
            "name": "t",
            "properties": [
                {"name": "id", "physicalName": "ID"},
                {
                    "name": "total",
                    "semanticType": "measure",
                    "properties": [{"name": "x"}],
                },
            ],
        }
    )
    assert physical_column_paths(entry, lowercase=True) == {"id": "id"}


def test_two_contracts_bound_to_one_table_are_reported(tmp_path: pathlib.Path) -> None:
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: test-contract-2"),
    )
    src = _make_source(tmp_path, data_contract_urn="id", bind_to_physical_dataset=True)
    list(src.get_workunits_internal())

    assert any(
        w.title == "Physical dataset bound by multiple ODCS schema entries"
        for w in src.report.warnings
    )


@pytest.mark.parametrize(
    "existing_parent, cleared",
    [
        ("urn:li:dataset:(urn:li:dataPlatform:odcs,test-contract-1.t,PROD)", True),
        ("urn:li:dataset:(urn:li:dataPlatform:odcs,other-contract.t,PROD)", False),
    ],
)
def test_physical_binding_clears_only_its_own_earlier_link(
    tmp_path: pathlib.Path, existing_parent: str, cleared: bool
) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.side_effect = lambda urn, aspect_cls: (
        LogicalParentClass(parent=EdgeClass(destinationUrn=existing_parent))
        if aspect_cls is LogicalParentClass
        else None
    )
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
    )
    workunits = list(src.get_workunits_internal())

    links = _aspects_of(workunits, LogicalParentClass)
    assert links == ([LogicalParentClass(parent=None)] if cleared else [])


_TIER_CONFIDENTIAL = "urn:li:glossaryTerm:Tier.Confidential"
_RETENTION_13M = "urn:li:glossaryTerm:Retention.13Months"
_RETENTION_1Y = "urn:li:glossaryTerm:Retention.1Year"


def _term_patches(workunits: List) -> Dict[str, Tuple[str, List[str], bool]]:
    """Entity urn -> (attribution source, terms it sets, is_primary_source) for
    each source-scoped glossaryTerms patch."""
    patches = {}
    for wu in workunits:
        raw = wu.metadata
        if isinstance(raw, MetadataChangeProposalWrapper) or (
            getattr(raw, "aspectName", None) != "glossaryTerms"
        ):
            continue
        [op] = json.loads(raw.aspect.value)["patch"]
        source = op["path"].split("/", 2)[2].replace("~1", "/")
        patches[raw.entityUrn] = (source, list(op["value"]), wu.is_primary_source)
    return patches


def test_terms_under_an_entrys_old_key_stay_while_its_table_cannot_be_checked(
    tmp_path: pathlib.Path,
) -> None:
    """The entry gained an id, which changes its terms' attribution, in a run
    that can't check its table: the terms under its old key stay."""
    graph = _graph_with_table_contracts({})
    graph.exists.side_effect = RuntimeError("gms hiccup")
    contract_file = _write(
        tmp_path / "c.odcs.yaml",
        _ENTRY_WITH_ID_BODY
        + "slaProperties:\n  - property: retention\n    value: 2\n    unit: y\n",
    )
    config = ODCSSourceConfig.model_validate(
        {
            "path": str(contract_file),
            "data_contract_urn": "id",
            "bind_to_physical_dataset": True,
            "retention_glossary_terms": [
                {"min_days": 365, "term": "urn:li:glossaryTerm:Retention.1Year"}
            ],
            "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
        }
    )
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    ctx.graph = graph
    src = ODCSSource(config=config, ctx=ctx)
    old_key = "urn:li:dataContract:test-contract-1/t"

    def last_checkpoint(job_id: Any, state_class: Any) -> Any:
        if state_class is not ODCSTermCheckpointState:
            return None
        return Checkpoint(
            job_name=job_id,
            pipeline_name="odcs-test",
            run_id="earlier",
            state=ODCSTermCheckpointState(
                targets=[TermTarget(entity_urn=_PHYSICAL_URN, attribution=old_key)]
            ),
        )

    with patch.object(
        src.state_provider, "get_last_checkpoint", side_effect=last_checkpoint
    ):
        workunits = _run_with_keeps(src)[0]

    removals = [
        op["path"]
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == "glossaryTerms"
        and wu.metadata.aspect is not None
        for op in json.loads(wu.metadata.aspect.value)["patch"]
        if not op["value"]
    ]
    assert removals == []
    assert any(w.title == "Could not verify URN existence" for w in src.report.warnings)


def test_unreadable_term_state_commits_no_term_state(tmp_path: pathlib.Path) -> None:
    """This run's terms alone would replace the list it couldn't read, so the
    terms only that list names would never be removed."""
    contract_file = _write(
        tmp_path / "c.odcs.yaml",
        _VALID_CONTRACT_BODY
        + "slaProperties:\n  - property: retention\n    value: 2\n    unit: y\n",
    )
    config = ODCSSourceConfig.model_validate(
        {
            "path": str(contract_file),
            "retention_glossary_terms": [
                {"min_days": 365, "term": "urn:li:glossaryTerm:Retention.1Year"}
            ],
            "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
        }
    )
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    ctx.graph = _graph_with_table_contracts({})
    src = ODCSSource(config=config, ctx=ctx)

    def last_checkpoint(job_id: Any, state_class: Any) -> Any:
        if state_class is ODCSTermCheckpointState:
            raise RuntimeError("gms hiccup")
        return None

    with patch.object(
        src.state_provider, "get_last_checkpoint", side_effect=last_checkpoint
    ):
        workunits = list(src.get_workunits_internal())

    assert _term_patches(workunits)
    assert [f.title for f in src.report.failures] == [
        "Could not read the previous ODCS run's glossary terms"
    ]
    assert src.state_provider.cur_checkpoints.get(src._term_state.job_id) is None


def test_a_cleared_description_isnt_kept_when_its_table_cannot_be_checked(
    tmp_path: pathlib.Path,
) -> None:
    """The run can't check the table, so it keeps what an earlier run wrote
    there, but not the description it has just removed."""
    graph = _graph_with_table_contracts({})
    graph.exists.side_effect = RuntimeError("gms hiccup")
    contract_file = _write(tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    config = ODCSSourceConfig.model_validate(
        {
            "path": str(contract_file),
            "data_contract_urn": "id",
            "bind_to_physical_dataset": True,
            "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
        }
    )
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    ctx.graph = graph
    src = ODCSSource(config=config, ctx=ctx)
    description = TermTarget(
        entity_urn=_PHYSICAL_URN,
        attribution="urn:li:dataContract:test-contract-1/t",
        aspect="documentation",
    )

    def last_checkpoint(job_id: Any, state_class: Any) -> Any:
        if state_class is not ODCSTermCheckpointState:
            return None
        return Checkpoint(
            job_name=job_id,
            pipeline_name="odcs-test",
            run_id="earlier",
            state=ODCSTermCheckpointState(targets=[description]),
        )

    with patch.object(
        src.state_provider, "get_last_checkpoint", side_effect=last_checkpoint
    ):
        workunits = _run_with_keeps(src)[0]

    removals = [
        op
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == "documentation"
        and wu.metadata.entityUrn == _PHYSICAL_URN
        and wu.metadata.aspect is not None
        for op in json.loads(wu.metadata.aspect.value)["patch"]
        if op["op"] == "remove"
    ]
    assert len(removals) == 1
    assert any(i.title == "ODCS description removed" for i in src.report.infos)
    assert description not in src._term_state.recorded_targets()


def test_classification_terms_replace_derived_terms(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "        logicalType: number\n",
        "        logicalType: number\n        classification: Confidential\n",
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        # Cased unlike the contract's value: matched ignoring case.
        classification_glossary_term_mapping={"CONFIDENTIAL": _TIER_CONFIDENTIAL},
    )
    workunits = list(src.get_workunits_internal())

    [schema] = _aspects_of(workunits, SchemaMetadataClass)
    [field] = schema.fields
    assert field.glossaryTerms is not None
    assert [t.urn for t in field.glossaryTerms.terms] == [_TIER_CONFIDENTIAL]


def test_unmapped_classification_keeps_derived_term_and_warns(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "        logicalType: number\n",
        "        logicalType: number\n        classification: restricted\n",
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        classification_glossary_term_mapping={"confidential": _TIER_CONFIDENTIAL},
    )
    workunits = list(src.get_workunits_internal())

    [schema] = _aspects_of(workunits, SchemaMetadataClass)
    assert schema.fields[0].glossaryTerms is not None
    assert [t.urn for t in schema.fields[0].glossaryTerms.terms] == [
        "urn:li:glossaryTerm:classification-restricted"
    ]
    assert any(
        w.title == "ODCS classifications missing from the glossary term mapping"
        for w in src.report.warnings
    )


_RETENTION_SLA = (
    "slaProperties:\n  - property: retention\n    value: 400\n    unit: d\n"
)


def test_retention_sla_adds_attributed_term_to_the_dataset(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = _write(
        tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY + _RETENTION_SLA
    )
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        data_contract_urn="id",
        retention_glossary_terms=[
            {"min_days": 365, "term": _RETENTION_1Y},
            {"min_days": 395, "term": _RETENTION_13M},
        ],
    )
    workunits = list(src.get_workunits_internal())

    [(entity, (source, terms, primary))] = _term_patches(workunits).items()
    assert "urn:li:dataPlatform:odcs" in entity
    assert source == "urn:li:dataContract:test-contract-1/t"
    assert terms == [_RETENTION_13M]
    # The logical dataset is ODCS's own, so the patch keeps its status.
    assert primary is True


@pytest.mark.parametrize(
    "sla, expected",
    [
        ("value: 13\n    unit: months\n", [_RETENTION_13M]),
        ("value: 12\n    unit: months\n", [_RETENTION_1Y]),
        ("value: 3\n    unit: y\n    element: t.id\n", [_RETENTION_13M]),
        ("value: .inf\n    unit: y\n", []),
        # Finite, but infinite in days.
        ("value: 1.0e+308\n    unit: y\n", []),
        # The longest retention on the table counts; one on no column of it doesn't.
        (
            "value: 300\n    unit: d\n"
            "  - property: retention\n    value: 12\n    unit: months\n"
            "    element: t.id\n"
            "  - property: retention\n    value: 5\n    unit: y\n"
            "    element: other.nothing\n",
            [_RETENTION_1Y],
        ),
    ],
)
def test_retention_sla_value_and_element(
    tmp_path: pathlib.Path, sla: str, expected: List[str]
) -> None:
    body = _VALID_CONTRACT_BODY + "slaProperties:\n  - property: retention\n    " + sla
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        retention_glossary_terms=[
            {"min_days": 365, "term": _RETENTION_1Y},
            {"min_days": 395, "term": _RETENTION_13M},
        ],
    )
    [(_, terms, _)] = _term_patches(list(src.get_workunits_internal())).values()
    assert terms == expected


def test_retention_below_every_threshold_clears_and_warns(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = _write(
        tmp_path / "c.odcs.yaml", _VALID_CONTRACT_BODY + _RETENTION_SLA
    )
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        retention_glossary_terms=[{"min_days": 730, "term": _RETENTION_1Y}],
    )
    workunits = list(src.get_workunits_internal())

    [(_, terms, _)] = _term_patches(workunits).values()
    assert terms == []
    assert any(
        w.title == "ODCS retention SLAs without a retention term"
        for w in src.report.warnings
    )


_CONFIDENTIAL_ID = _VALID_CONTRACT_BODY.replace(
    "        logicalType: number\n",
    "        logicalType: number\n        classification: confidential\n",
)


def _physical_schema(*columns: str) -> SchemaMetadataClass:
    return SchemaMetadataClass(
        schemaName="t",
        platform="urn:li:dataPlatform:postgres",
        version=0,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=""),
        fields=[
            SchemaFieldClass(
                fieldPath=name,
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="int",
            )
            for name in columns
        ],
    )


def _physical_terms_source(
    tmp_path: pathlib.Path,
    schema: Optional[SchemaMetadataClass],
    body: str = _CONFIDENTIAL_ID,
) -> ODCSSource:
    graph = MagicMock()
    graph.exists.return_value = True

    def get_aspect(urn: str, aspect_cls: type) -> Any:
        if aspect_cls is not SchemaMetadataClass:
            return None
        if schema is None:
            raise RuntimeError("gms hiccup")
        return schema

    graph.get_aspect.side_effect = get_aspect
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    return _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
        classification_glossary_term_mapping={"confidential": _TIER_CONFIDENTIAL},
    )


def test_physical_column_terms_go_on_the_tables_own_column(
    tmp_path: pathlib.Path,
) -> None:
    src = _physical_terms_source(tmp_path, _physical_schema("ID", "other"))
    patches = _term_patches(list(src.get_workunits_internal()))

    assert patches == {
        f"urn:li:schemaField:({_PHYSICAL_URN},ID)": (
            "urn:li:dataContract:test-contract-1/t",
            [_TIER_CONFIDENTIAL],
            False,
        ),
    }


def test_physical_columns_differing_only_by_case_are_not_guessed(
    tmp_path: pathlib.Path,
) -> None:
    src = _physical_terms_source(tmp_path, _physical_schema("ID", "Id"))
    patches = _term_patches(list(src.get_workunits_internal()))

    assert not patches
    assert any(
        w.title == "ODCS columns not matched on the physical table"
        for w in src.report.warnings
    )


def test_physical_column_terms_need_a_datahub_connection(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "        logicalType: number\n",
        "        logicalType: number\n        classification: confidential\n",
    )
    src = _physical_first_source(tmp_path, body)
    workunits = list(src.get_workunits_internal())

    assert not _term_patches(workunits)
    assert any(
        w.title == "ODCS column terms need a DataHub connection"
        for w in src.report.warnings
    )


def test_measure_terms_stay_off_the_physical_table(tmp_path: pathlib.Path) -> None:
    """A measure is not a column: its terms neither land on a column of the
    same name nor make it an unmatched column."""
    body = (
        _CONFIDENTIAL_ID.replace("apiVersion: v3.1.0", "apiVersion: v3.2.0")
        + "      - name: revenue\n        logicalType: number\n"
        "        semanticType: measure\n        classification: confidential\n"
    )
    src = _physical_terms_source(tmp_path, _physical_schema("ID", "revenue"), body=body)
    patches = _term_patches(list(src.get_workunits_internal()))

    assert list(patches) == [f"urn:li:schemaField:({_PHYSICAL_URN},ID)"]
    assert not any(
        w.title == "ODCS columns not matched on the physical table"
        for w in src.report.warnings
    )
    assert any(
        i.title == "ODCS measure glossary terms not added to the physical table"
        for i in src.report.infos
    )


def test_properties_matching_one_column_share_one_patch(
    tmp_path: pathlib.Path,
) -> None:
    """A second patch under the same attribution would replace the first."""
    body = _CONFIDENTIAL_ID + (
        "      - name: ID\n        logicalType: number\n        classification: public\n"
    )
    src = _physical_terms_source(tmp_path, _physical_schema("id"), body=body)
    patches = _term_patches(list(src.get_workunits_internal()))

    assert patches == {
        f"urn:li:schemaField:({_PHYSICAL_URN},id)": (
            "urn:li:dataContract:test-contract-1/t",
            [_TIER_CONFIDENTIAL, "urn:li:glossaryTerm:classification-public"],
            False,
        ),
    }
    assert any(
        w.title == "Several ODCS properties matched one physical column"
        for w in src.report.warnings
    )


def test_physical_table_schema_is_read_once(tmp_path: pathlib.Path) -> None:
    src = _physical_terms_source(tmp_path, _physical_schema("ID"))
    list(src.get_workunits_internal())

    graph = src.ctx.graph
    assert isinstance(graph, MagicMock)
    reads = [
        c for c in graph.get_aspect.call_args_list if c.args[1] is SchemaMetadataClass
    ]
    assert len(reads) == 1


def test_failed_physical_schema_read_is_reported_once(tmp_path: pathlib.Path) -> None:
    src = _physical_terms_source(tmp_path, None)
    workunits = list(src.get_workunits_internal())

    assert not _term_patches(workunits)
    failed = [
        w
        for w in src.report.warnings
        if w.title == "Could not read the physical table's columns"
    ]
    assert len(failed) == 1


def _stateful_term_source(
    tmp_path: pathlib.Path,
    graph: Any,
    previous: List[TermTarget],
    body: str = _ENTRY_WITH_ID_BODY,
    **overrides: Any,
) -> Tuple[ODCSSource, List]:
    """Runs a stateful source whose previous run recorded `previous`."""
    contract_file = _write(
        tmp_path / "c.odcs.yaml",
        body + "slaProperties:\n  - property: retention\n    value: 2\n    unit: y\n",
    )
    config = ODCSSourceConfig.model_validate(
        {
            "path": str(contract_file),
            "data_contract_urn": "id",
            "retention_glossary_terms": [
                {"min_days": 365, "term": "urn:li:glossaryTerm:Retention.1Year"}
            ],
            "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
            **overrides,
        }
    )
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    ctx.graph = graph
    src = ODCSSource(config=config, ctx=ctx)

    def last_checkpoint(job_id: Any, state_class: Any) -> Any:
        if state_class is not ODCSTermCheckpointState:
            return None
        return Checkpoint(
            job_name=job_id,
            pipeline_name="odcs-test",
            run_id="earlier",
            state=ODCSTermCheckpointState(targets=previous),
        )

    with patch.object(
        src.state_provider, "get_last_checkpoint", side_effect=last_checkpoint
    ):
        workunits = list(src.get_workunits_internal())
    return src, workunits


_OTHER_TABLE = "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.other,PROD)"


def test_terms_stay_when_remove_stale_metadata_is_off(tmp_path: pathlib.Path) -> None:
    dropped = TermTarget(
        entity_urn=_OTHER_TABLE, attribution="urn:li:dataContract:gone/t"
    )
    src, workunits = _stateful_term_source(
        tmp_path,
        _graph_with_table_contracts({}),
        [dropped],
        stateful_ingestion={"enabled": True, "remove_stale_metadata": False},
    )

    assert _OTHER_TABLE not in _term_patches(workunits)
    assert dropped in src._term_state.recorded_targets()
    assert any(
        i.title == "ODCS glossary terms and descriptions not removed: "
        "remove_stale_metadata is off"
        for i in src.report.infos
    )


def test_terms_on_a_table_found_missing_are_not_removed(
    tmp_path: pathlib.Path,
) -> None:
    """A patch would bring the table back as a bare entity."""
    graph = _graph_with_table_contracts({})
    graph.exists.side_effect = lambda urn: urn != _PHYSICAL_URN
    previous = [
        TermTarget(
            entity_urn=_PHYSICAL_URN,
            attribution="urn:li:dataContract:test-contract-1/t",
        )
    ]
    src, workunits = _stateful_term_source(
        tmp_path, graph, previous, bind_to_physical_dataset=True
    )

    assert _PHYSICAL_URN not in _term_patches(workunits)
    assert any(
        i.title == "ODCS glossary terms not removed: the table is not in DataHub"
        for i in src.report.infos
    )


@pytest.mark.parametrize(
    "exists, kept, info",
    [
        (False, False, "ODCS glossary terms not removed: the table is not in DataHub"),
        (None, True, "ODCS glossary terms not removed: the table could not be checked"),
    ],
    ids=["missing", "lookup-failed"],
)
def test_terms_on_a_table_this_run_never_looked_up_are_checked_first(
    tmp_path: pathlib.Path, exists: Optional[bool], kept: bool, info: str
) -> None:
    """A dropped contract's table isn't looked up while reading contracts, so
    removal checks it: a patch would bring a missing one back as a bare
    entity."""
    graph = _graph_with_table_contracts({})
    table_reads: List[List[str]] = []

    def get_entities(entity_name: str, urns: List[str], aspects: List[str]) -> Any:
        if aspects != ["datasetKey"]:
            return {}
        table_reads.append(list(urns))
        if exists is None:
            raise RuntimeError("gms hiccup")
        return {} if not exists else {u: {"datasetKey": (None, None)} for u in urns}

    graph.get_entities.side_effect = get_entities
    dropped = TermTarget(
        entity_urn=f"urn:li:schemaField:({_OTHER_TABLE},id)",
        attribution="urn:li:dataContract:gone/t",
    )
    src, workunits = _stateful_term_source(tmp_path, graph, [dropped])

    # The column's own table is the one checked.
    assert table_reads == [[_OTHER_TABLE]]
    assert dropped.entity_urn not in _term_patches(workunits)
    assert (dropped in src._term_state.recorded_targets()) is kept
    assert any(i.title == info for i in src.report.infos)


@pytest.mark.parametrize(
    "exists, kept, info",
    [
        (True, False, "ODCS description removed"),
        (False, False, "ODCS description not removed: the table is not in DataHub"),
        (None, True, "ODCS description not removed: the table could not be checked"),
    ],
    ids=["present", "missing", "lookup-failed"],
)
def test_a_dropped_description_is_removed_only_from_a_table_that_exists(
    tmp_path: pathlib.Path, exists: Optional[bool], kept: bool, info: str
) -> None:
    """As for terms, a patch would bring a missing table back as a bare entity."""
    graph = _graph_with_table_contracts({})

    def get_entities(entity_name: str, urns: List[str], aspects: List[str]) -> Any:
        if aspects != ["datasetKey"]:
            return {}
        if exists is None:
            raise RuntimeError("gms hiccup")
        return {} if not exists else {u: {"datasetKey": (None, None)} for u in urns}

    graph.get_entities.side_effect = get_entities
    dropped = TermTarget(
        entity_urn=_OTHER_TABLE,
        attribution="urn:li:dataContract:gone/t",
        aspect="documentation",
    )
    src, workunits = _stateful_term_source(tmp_path, graph, [dropped])

    on_table = [
        wu
        for wu in workunits
        if getattr(wu.metadata, "entityUrn", None) == _OTHER_TABLE
    ]
    removals = [op for op in _documentation_ops(on_table) if op["op"] == "remove"]
    assert len(removals) == (1 if exists else 0)
    assert (dropped in src._term_state.recorded_targets()) is kept
    assert any(i.title == info for i in src.report.infos)


def test_tables_of_dropped_terms_are_read_in_one_batch(tmp_path: pathlib.Path) -> None:
    graph = _graph_with_table_contracts({})
    reads: List[List[str]] = []

    def get_entities(entity_name: str, urns: List[str], aspects: List[str]) -> Any:
        if aspects != ["datasetKey"]:
            return {}
        reads.append(list(urns))
        return {u: {"datasetKey": (None, None)} for u in urns}

    graph.get_entities.side_effect = get_entities
    tables = [
        f"urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t{i},PROD)"
        for i in range(5)
    ]
    previous = [
        TermTarget(entity_urn=table, attribution="urn:li:dataContract:gone/t")
        for table in tables
    ]
    _, workunits = _stateful_term_source(tmp_path, graph, previous)

    assert reads == [sorted(tables)]
    patches = _term_patches(workunits)
    assert all(patches[table][1] == [] for table in tables)


def test_an_unmatched_property_keeps_only_its_own_column_terms(
    tmp_path: pathlib.Path,
) -> None:
    """A column dropped from the contract still loses its terms while another
    property matches no column."""
    body = _ENTRY_WITH_ID_BODY.replace(
        "        logicalType: number\n",
        "        logicalType: number\n        classification: confidential\n",
    ) + (
        "      - name: gone\n        logicalType: number\n        classification: confidential\n"
    )
    graph = _graph_with_table_contracts({})
    graph.get_aspect.side_effect = lambda urn, aspect_cls: (
        _physical_schema("ID") if aspect_cls is SchemaMetadataClass else None
    )
    attribution = "urn:li:dataContract:test-contract-1/orders"
    dropped_column = TermTarget(
        entity_urn=f"urn:li:schemaField:({_PHYSICAL_URN},old_col)",
        attribution=attribution,
    )
    unmatched_column = TermTarget(
        entity_urn=f"urn:li:schemaField:({_PHYSICAL_URN},Gone)",
        attribution=attribution,
    )
    src, workunits = _stateful_term_source(
        tmp_path,
        graph,
        [dropped_column, unmatched_column],
        body=body,
        bind_to_physical_dataset=True,
        classification_glossary_term_mapping={"confidential": _TIER_CONFIDENTIAL},
    )
    patches = _term_patches(workunits)

    assert patches[dropped_column.entity_urn] == (attribution, [], False)
    assert unmatched_column.entity_urn not in patches
    assert unmatched_column in src._term_state.recorded_targets()


@pytest.mark.parametrize(
    "overrides",
    [
        {"classification_glossary_term_mapping": {"confidential": "Confidential"}},
        {
            "classification_glossary_term_mapping": {
                "Confidential": _TIER_CONFIDENTIAL,
                "confidential": "urn:li:glossaryTerm:Other",
            }
        },
        {"retention_glossary_terms": [{"min_days": 1, "term": "1 day"}]},
        {
            "retention_glossary_terms": [
                {"min_days": 365, "term": _RETENTION_1Y},
                {"min_days": 365, "term": _RETENTION_13M},
            ]
        },
    ],
)
def test_governance_term_config_is_validated(
    tmp_path: pathlib.Path, overrides: Dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        _make_source(tmp_path, **overrides)


def test_data_contract_skipped_when_no_assertions(tmp_path: pathlib.Path) -> None:
    """With nothing to reference (assertions + schema assertion disabled), a
    bound entry gets a logicalParent link but no empty contract."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        emit_assertions=False,
        emit_schema_assertion=False,
    )
    workunits = list(src.get_workunits_internal())

    assert _aspects_of(workunits, LogicalParentClass)
    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert src.report.data_contracts_emitted == 0
    assert src.report.data_contracts_skipped_no_assertions == 1


def test_data_contract_skip_counter_counts_both_destinations(
    tmp_path: pathlib.Path,
) -> None:
    """The skip counter is per-destination, matching data_contracts_emitted: with
    the physical contract opted in and nothing to reference, both the logical and
    physical destinations are skipped."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        emit_physical_data_contract=True,
        emit_assertions=False,
        emit_schema_assertion=False,
    )
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert src.report.data_contracts_emitted == 0
    assert src.report.data_contracts_skipped_no_assertions == 2


def test_physical_data_contract_honors_emit_data_contract_flag(
    tmp_path: pathlib.Path,
) -> None:
    """The global emit_data_contract=False switch disables both destinations, even
    when emit_physical_data_contract is opted in."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        emit_data_contract=False,
        emit_physical_data_contract=True,
    )
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert src.report.data_contracts_emitted == 0


def test_emit_data_contract_flag_disables(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file), emit_data_contract=False)
    workunits = list(src.get_workunits_internal())

    assert _aspects_of(workunits, LogicalParentClass)
    assert not _aspects_of(workunits, DataContractPropertiesClass)
    assert src.report.data_contracts_emitted == 0


_DATA_PRODUCT_BODY = _VALID_CONTRACT_BODY.replace(
    "status: active", "status: active\ndataProduct: orders_product"
)


def _logical_urn_of(workunits: List) -> str:
    urns = {
        _mcp(wu).entityUrn
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), DatasetPropertiesClass)
    }
    assert len(urns) == 1
    urn = urns.pop()
    assert urn is not None
    return urn


def _data_product_ops(workunits: List) -> Dict[str, List[Dict[str, Any]]]:
    """DataProduct urn -> the JSON-Patch ops emitted against it."""
    ops_by_urn: Dict[str, List[Dict[str, Any]]] = {}
    for wu in workunits:
        if getattr(wu.metadata, "aspectName", None) != "dataProductProperties":
            continue
        assert wu.is_primary_source is False
        entity_urn = wu.metadata.entityUrn
        assert entity_urn is not None
        payload = json.loads(wu.metadata.aspect.value)
        ops_by_urn.setdefault(entity_urn, []).extend(payload)
    return ops_by_urn


def _output_ports(workunits: List, data_product_urn: str) -> List[str]:
    ports: List[str] = []
    for op in _data_product_ops(workunits)[data_product_urn]:
        assert op["op"] == "add"
        if op["path"] == "/name":
            continue
        assert op["value"]["outputPort"] is True
        ports.append(op["value"]["destinationUrn"])
    return ports


def _data_products_marked_not_removed(workunits: List) -> List[str]:
    return [
        urn
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), StatusClass)
        for urn in [_mcp(wu).entityUrn]
        if urn is not None and urn.startswith("urn:li:dataProduct:")
    ]


def _product_name_set(workunits: List, data_product_urn: str) -> Optional[str]:
    for op in _data_product_ops(workunits)[data_product_urn]:
        if op["path"] == "/name":
            assert isinstance(op["value"], str)
            return op["value"]
    return None


_PROPERTIES_BY_ENTITY_TYPE: Dict[str, type] = {
    "dataProduct": DataProductPropertiesClass,
    "domain": DomainPropertiesClass,
}


def _graph_with_entities(entities: Dict[str, str]) -> Any:
    """A graph where `entities` (urn -> display name) are the only Data Products
    and Domains. The name search honors `entity_types`, so a lookup of the wrong
    type finds nothing. Everything else (the physical table) exists.
    """
    graph = MagicMock()
    graph.exists.side_effect = lambda urn: (
        urn in entities
        if guess_entity_type(urn) in _PROPERTIES_BY_ENTITY_TYPE
        else True
    )
    graph.get_urns_by_filter.side_effect = lambda entity_types, **kwargs: iter(
        [u for u in entities if guess_entity_type(u) in entity_types]
    )
    graph.get_aspect.side_effect = lambda urn, aspect_cls: (
        aspect_cls(name=entities[urn])
        if urn in entities
        and _PROPERTIES_BY_ENTITY_TYPE[guess_entity_type(urn)] is aspect_cls
        else None
    )
    return graph


def test_data_product_association_off_by_default(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    assert _data_product_ops(workunits) == {}
    assert src.report.data_product_output_ports_emitted == 0


def test_data_product_output_port_is_the_bound_physical_dataset(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path, path=str(contract_file), emit_data_product_association=True
    )
    workunits = list(src.get_workunits_internal())

    assert _output_ports(workunits, "urn:li:dataProduct:orders_product") == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)"
    ]
    assert src.report.data_product_output_ports_emitted == 1


def test_retired_contract_adds_no_data_product_output_port(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace("status: active", "status: retired"),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path, path=str(contract_file), emit_data_product_association=True
    )
    workunits = list(src.get_workunits_internal())

    assert _data_product_ops(workunits) == {}
    assert any(
        i.title == "Retired ODCS contract not added to its data product"
        for i in src.report.infos
    )


def test_data_product_output_port_falls_back_to_logical_dataset(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace("type: postgres", "type: oracle"), encoding="utf-8"
    )
    src = _make_source(
        tmp_path, path=str(contract_file), emit_data_product_association=True
    )
    workunits = list(src.get_workunits_internal())

    assert _output_ports(workunits, "urn:li:dataProduct:orders_product") == [
        _logical_urn_of(workunits)
    ]


def test_data_product_output_port_is_physical_even_when_verification_misses(
    tmp_path: pathlib.Path,
) -> None:
    """A verification miss must not switch the output port to the logical dataset.
    Membership is additive and never stale-removed, so recording the logical urn
    now and the physical urn on a later successful run would leave the product with
    both ports; the intended physical target is used regardless of verification."""
    physical = "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)"
    product = "urn:li:dataProduct:orders_product"
    graph = MagicMock()
    # The product exists; the derived physical table does not (a verification miss).
    graph.exists.side_effect = lambda urn: urn == product
    graph.get_aspect.return_value = None
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        emit_data_product_association=True,
    )
    workunits = list(src.get_workunits_internal())

    # Verification missed, so no logicalParent link was written onto the table...
    assert not _aspects_of(workunits, LogicalParentClass)
    # ...but the output port is still the physical target, not the logical one.
    assert _output_ports(workunits, product) == [physical]


def test_data_product_output_ports_deduped_across_contracts(
    tmp_path: pathlib.Path,
) -> None:
    (tmp_path / "a.odcs.yaml").write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    (tmp_path / "b.odcs.yaml").write_text(
        _DATA_PRODUCT_BODY.replace("id: test-contract-1", "id: test-contract-2")
        .replace("name: t\n", "name: t2\n")
        .replace("physicalName: t", "physicalName: t2"),
        encoding="utf-8",
    )
    src = _make_source(tmp_path, path=str(tmp_path), emit_data_product_association=True)
    workunits = list(src.get_workunits_internal())

    assert sorted(_output_ports(workunits, "urn:li:dataProduct:orders_product")) == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t2,PROD)",
    ]
    assert src.report.data_product_output_ports_emitted == 2


def test_data_product_resolved_by_display_name(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace(
            "dataProduct: orders_product", "dataProduct: 'Orders, Retail (EU)'"
        ),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities(
            {"urn:li:dataProduct:abc-123": "Orders, Retail (EU)"}
        ),
        path=str(contract_file),
        emit_data_product_association=True,
    )
    workunits = list(src.get_workunits_internal())

    assert _output_ports(workunits, "urn:li:dataProduct:abc-123") == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)"
    ]
    assert src.report.data_products_resolved_by_name == 1
    # An existing product keeps its own name and status.
    assert _product_name_set(workunits, "urn:li:dataProduct:abc-123") is None
    assert _data_products_marked_not_removed(workunits) == []


def test_data_product_name_matching_several_products_is_skipped(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace(
            "dataProduct: orders_product", "dataProduct: Orders"
        ),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities(
            {"urn:li:dataProduct:a": "Orders", "urn:li:dataProduct:b": "orders"}
        ),
        path=str(contract_file),
        emit_data_product_association=True,
    )
    workunits = list(src.get_workunits_internal())

    assert _data_product_ops(workunits) == {}
    assert src.report.data_products_unresolved == 1
    assert any(
        "matches several Data Products" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_data_product_not_found_is_skipped(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({}),
        path=str(contract_file),
        emit_data_product_association=True,
    )
    workunits = list(src.get_workunits_internal())

    assert _data_product_ops(workunits) == {}
    assert src.report.data_products_unresolved == 1
    assert any(
        "not found in DataHub" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_data_product_created_when_verification_disabled(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({}),
        path=str(contract_file),
        emit_data_product_association=True,
        verify_data_product_exists=False,
    )
    workunits = list(src.get_workunits_internal())

    assert _output_ports(workunits, "urn:li:dataProduct:orders_product") == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)"
    ]
    assert src.report.data_products_unresolved == 0
    # A newly created product carries its own name and status.
    assert _product_name_set(workunits, "urn:li:dataProduct:orders_product") == (
        "orders_product"
    )
    assert _data_products_marked_not_removed(workunits) == [
        "urn:li:dataProduct:orders_product"
    ]


def test_data_product_name_search_failure_does_not_seed(
    tmp_path: pathlib.Path,
) -> None:
    """A failed name search must not be mistaken for 'no such product'. Even with
    verification off, a graph error while searching by name leaves the contract
    unresolved rather than seeding a duplicate at the id-derived urn."""
    graph = MagicMock()
    graph.exists.side_effect = lambda urn: not urn.startswith("urn:li:dataProduct:")
    graph.get_urns_by_filter.side_effect = RuntimeError("search backend down")
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace(
            "dataProduct: orders_product", "dataProduct: Orders"
        ),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        emit_data_product_association=True,
        verify_data_product_exists=False,
    )
    workunits = list(src.get_workunits_internal())

    assert _data_product_ops(workunits) == {}
    assert src.report.data_products_unresolved == 1
    assert any(
        "Could not search Data Products by name" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_data_product_name_match_uncertain_when_a_candidate_is_unreadable(
    tmp_path: pathlib.Path,
) -> None:
    """A read error leaves the match set incomplete. With one readable confirm and
    an unreadable sibling (which could be a same-named duplicate), resolution is
    left to a human rather than attaching to the single readable match."""
    good = "urn:li:dataProduct:good"
    bad = "urn:li:dataProduct:bad"
    graph = MagicMock()
    graph.exists.side_effect = lambda urn: not urn.startswith("urn:li:dataProduct:")
    graph.get_urns_by_filter.side_effect = lambda **kwargs: iter([bad, good])

    def _aspect(urn: str, aspect_cls: Any) -> Any:
        if urn == bad:
            raise RuntimeError("aspect read failed")
        return DataProductPropertiesClass(name="Orders") if urn == good else None

    graph.get_aspect.side_effect = _aspect
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace(
            "dataProduct: orders_product", "dataProduct: Orders"
        ),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        emit_data_product_association=True,
    )
    workunits = list(src.get_workunits_internal())

    # Neither attached to the readable match nor seeded — left unresolved.
    assert _data_product_ops(workunits) == {}
    assert src.report.data_products_unresolved == 1
    assert any(
        "Could not read a Data Product while matching by name"
        in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_data_product_read_error_does_not_seed_even_with_verify_off(
    tmp_path: pathlib.Path,
) -> None:
    """A read error must not collapse to a definitive miss: even with verification
    off, an incomplete search leaves the contract unresolved instead of seeding a
    stub at the id-derived urn."""
    bad = "urn:li:dataProduct:bad"
    graph = MagicMock()
    graph.exists.side_effect = lambda urn: not urn.startswith("urn:li:dataProduct:")
    graph.get_urns_by_filter.side_effect = lambda **kwargs: iter([bad])
    graph.get_aspect.side_effect = RuntimeError("aspect read failed")
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace(
            "dataProduct: orders_product", "dataProduct: Orders"
        ),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        emit_data_product_association=True,
        verify_data_product_exists=False,
    )
    workunits = list(src.get_workunits_internal())

    assert _data_product_ops(workunits) == {}
    assert src.report.data_products_unresolved == 1


def test_data_product_full_urn_value_creates_product_named_by_id(
    tmp_path: pathlib.Path,
) -> None:
    """A full-urn `dataProduct` value creates a product named after the urn's id,
    not the entire `urn:li:dataProduct:...` string."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace(
            "dataProduct: orders_product",
            "dataProduct: 'urn:li:dataProduct:orders'",
        ),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({}),
        path=str(contract_file),
        emit_data_product_association=True,
        verify_data_product_exists=False,
    )
    workunits = list(src.get_workunits_internal())

    assert _product_name_set(workunits, "urn:li:dataProduct:orders") == "orders"
    assert src.report.data_products_created == 1
    assert src.report.data_products_unresolved == 0


def test_created_data_product_workunits_are_non_primary(
    tmp_path: pathlib.Path,
) -> None:
    """A created product's Status and membership patch must be non-primary, so
    stale-removal never soft-deletes a product ODCS does not own."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({}),
        path=str(contract_file),
        emit_data_product_association=True,
        verify_data_product_exists=False,
    )
    workunits = _run_with_keeps(src)[0]

    product = "urn:li:dataProduct:orders_product"
    status_wus = [
        wu
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), StatusClass)
        and _mcp(wu).entityUrn == product
    ]
    assert len(status_wus) == 1
    assert status_wus[0].is_primary_source is False
    # The membership patch is likewise non-primary (also enforced in
    # _data_product_ops, which asserts is_primary_source is False).
    assert _output_ports(workunits, product) == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)"
    ]


def test_existing_product_resolved_by_id_is_not_renamed(
    tmp_path: pathlib.Path,
) -> None:
    """When the id-derived product already exists under a different display name,
    ODCS attaches the output port without rewriting that curated name."""
    product = "urn:li:dataProduct:orders_product"
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({product: "Curated Orders Name"}),
        path=str(contract_file),
        emit_data_product_association=True,
        verify_data_product_exists=False,
    )
    workunits = list(src.get_workunits_internal())

    assert _output_ports(workunits, product) == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)"
    ]
    assert src.report.data_products_resolved_by_id == 1
    assert src.report.data_products_created == 0
    # No /name op and no Status write: the curated product is left untouched.
    assert _product_name_set(workunits, product) is None
    assert _data_products_marked_not_removed(workunits) == []


def test_data_product_name_match_is_case_insensitive_across_contracts(
    tmp_path: pathlib.Path,
) -> None:
    """The same product named with different casing across contracts folds into a
    single product (IEQUAL match), so both governed tables become its ports."""
    product = "urn:li:dataProduct:abc-123"
    base = _DATA_PRODUCT_BODY.replace(
        "dataProduct: orders_product", "dataProduct: 'Orders (EU)'"
    )
    (tmp_path / "a.odcs.yaml").write_text(base, encoding="utf-8")
    (tmp_path / "b.odcs.yaml").write_text(
        base.replace("id: test-contract-1", "id: test-contract-2")
        .replace("name: t\n", "name: t2\n")
        .replace("physicalName: t", "physicalName: t2")
        .replace("dataProduct: 'Orders (EU)'", "dataProduct: 'orders (eu)'"),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({product: "Orders (EU)"}),
        path=str(tmp_path),
        emit_data_product_association=True,
    )
    workunits = list(src.get_workunits_internal())

    assert list(_data_product_ops(workunits)) == [product]
    assert sorted(_output_ports(workunits, product)) == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t2,PROD)",
    ]
    assert src.report.data_products_resolved_by_name == 2


def test_data_product_non_id_value_without_graph_is_skipped(
    tmp_path: pathlib.Path,
) -> None:
    """With no graph (file sink) and a value that cannot be a urn id, there is no
    way to resolve by name, so the association is reported and skipped."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        _DATA_PRODUCT_BODY.replace(
            "dataProduct: orders_product", "dataProduct: 'Orders, Retail (EU)'"
        ),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path, path=str(contract_file), emit_data_product_association=True
    )
    workunits = list(src.get_workunits_internal())

    assert _data_product_ops(workunits) == {}
    assert src.report.data_products_unresolved == 1
    assert any(
        "not found in DataHub" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_data_product_emit_failure_is_isolated_per_product(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failure emitting one product's ports must not lose a sibling product's
    ports or abort the run — the loop isolates each product."""
    good = "urn:li:dataProduct:sales_product"
    bad = "urn:li:dataProduct:orders_product"
    real = odcs_source.odcs_to_data_product_output_port_mcps

    def flaky(
        product_urn: str, asset_urns: List[str], name: Optional[str] = None
    ) -> Any:
        if product_urn == bad:
            raise RuntimeError("boom")
        return real(product_urn, asset_urns, name=name)

    monkeypatch.setattr(odcs_source, "odcs_to_data_product_output_port_mcps", flaky)

    (tmp_path / "a.odcs.yaml").write_text(_DATA_PRODUCT_BODY, encoding="utf-8")
    (tmp_path / "b.odcs.yaml").write_text(
        _DATA_PRODUCT_BODY.replace("id: test-contract-1", "id: test-contract-2")
        .replace("name: t\n", "name: t2\n")
        .replace("physicalName: t", "physicalName: t2")
        .replace("dataProduct: orders_product", "dataProduct: sales_product"),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({bad: "Orders", good: "Sales"}),
        path=str(tmp_path),
        emit_data_product_association=True,
    )
    # Both products resolve by id, so this must not raise despite `bad` failing.
    workunits = list(src.get_workunits_internal())

    ops = _data_product_ops(workunits)
    assert list(ops) == [good]
    assert _output_ports(workunits, good) == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,appdb.public.t2,PROD)"
    ]
    assert src.report.data_product_output_ports_emitted == 1
    assert any(
        "Failed to emit Data Product output ports" in str(getattr(w, "title", ""))
        and any(bad in c for c in getattr(w, "context", []))
        for w in src.report.warnings
    )


def test_multiple_files_emit_all_logical_datasets(
    tmp_path: pathlib.Path,
) -> None:
    body2 = _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: test-contract-2")
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(tmp_path / "b.odcs.yaml", body2)
    src = _make_source(tmp_path, path=str(tmp_path))
    list(src.get_workunits_internal())
    assert src.report.logical_datasets_emitted == 2


def test_dataset_pattern_filters_logical_datasets(tmp_path: pathlib.Path) -> None:
    """A deny pattern drops the matching schema entry's logical dataset (and its
    assertions / logicalParent), keeping the rest and recording it as filtered."""
    body = _VALID_CONTRACT_BODY + (
        "  - name: u\n"
        "    physicalName: u\n"
        "    properties:\n"
        "      - name: id\n"
        "        logicalType: number\n"
    )
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        dataset_pattern={"deny": [r".*\.u$"]},
    )
    workunits = _run_with_keeps(src)[0]

    assert src.report.logical_datasets_emitted == 1
    assert "test-contract-1.u" in src.report.filtered
    odcs_urns = set()
    for wu in workunits:
        urn = getattr(wu.metadata, "entityUrn", None)
        if isinstance(urn, str) and "urn:li:dataPlatform:odcs" in urn:
            odcs_urns.add(urn)
    assert any("test-contract-1.t," in urn for urn in odcs_urns)
    assert not any("test-contract-1.u," in urn for urn in odcs_urns)


def test_duplicate_physical_binding_warns(tmp_path: pathlib.Path) -> None:
    body2 = _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: test-contract-2")
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(tmp_path / "b.odcs.yaml", body2)
    src = _make_source(tmp_path, path=str(tmp_path))
    list(src.get_workunits_internal())
    assert any(
        "Physical dataset bound by multiple" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_unmatched_override_key_warns(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        physical_urn_overrides={"test-contract-1": {"no_such_table": ""}},
    )
    list(src.get_workunits_internal())
    assert any(
        "physical_urn_overrides keys match no schema entry"
        in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


# ---------------------------------------------------------------------------
# Domain association
# ---------------------------------------------------------------------------

_DOMAIN_BODY = _VALID_CONTRACT_BODY.replace(
    "status: active", "status: active\ndomain: sales"
)


def _with_domain(value: str) -> str:
    return _DOMAIN_BODY.replace("domain: sales", f"domain: '{value}'")


def _domain_workunits(workunits: List, aspect_cls: type) -> List[MetadataWorkUnit]:
    return [
        wu
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), aspect_cls)
    ]


def _dataset_domains(workunits: List) -> Dict[str, List[str]]:
    """Dataset urn -> the domains written to it."""
    out: Dict[str, List[str]] = {}
    for wu in _domain_workunits(workunits, DomainsClass):
        aspect = _mcp(wu).aspect
        assert isinstance(aspect, DomainsClass)
        out[_mcp(wu).entityUrn or ""] = list(aspect.domains)
    return out


def _created_domains(workunits: List) -> Dict[str, Optional[str]]:
    """Created domain urn -> its name."""
    out: Dict[str, Optional[str]] = {}
    for wu in _domain_workunits(workunits, DomainPropertiesClass):
        aspect = _mcp(wu).aspect
        assert isinstance(aspect, DomainPropertiesClass)
        out[_mcp(wu).entityUrn or ""] = aspect.name
    return out


def _run_domain_source(
    tmp_path: pathlib.Path, body: str, graph: Optional[Any], **overrides: Any
) -> Tuple[ODCSSource, List]:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    config: Dict[str, Any] = {"emit_domain_association": True, **overrides}
    src = _make_source(tmp_path, graph=graph, path=str(contract_file), **config)
    return src, list(src.get_workunits_internal())


@pytest.mark.parametrize("body", [_DOMAIN_BODY, _VALID_CONTRACT_BODY])
def test_domain_association_off_by_default(tmp_path: pathlib.Path, body: str) -> None:
    _, workunits = _run_domain_source(
        tmp_path, body, None, emit_domain_association=False
    )
    assert _domain_workunits(workunits, DomainsClass) == []
    assert _created_domains(workunits) == {}


@pytest.mark.parametrize("value", ["sales", "urn:li:domain:sales"])
def test_domain_resolved_by_id_is_set_on_logical_dataset_only(
    tmp_path: pathlib.Path, value: str
) -> None:
    src, workunits = _run_domain_source(
        tmp_path,
        _with_domain(value),
        _graph_with_entities({"urn:li:domain:sales": "Curated Sales"}),
        emit_logical_parent=True,
    )
    logical_urn = _logical_urn_of(workunits)
    assert _dataset_domains(workunits) == {logical_urn: ["urn:li:domain:sales"]}
    # The logical dataset is ODCS-owned, so its domain is primary (stateful).
    assert all(
        wu.is_primary_source for wu in _domain_workunits(workunits, DomainsClass)
    )
    # An existing domain is never rewritten.
    assert _created_domains(workunits) == {}
    assert src.report.domains_resolved_by_id == 1


def test_domain_and_data_product_names_resolve_to_their_own_entity_type(
    tmp_path: pathlib.Path,
) -> None:
    """Both lookups share the name search; each must only see its own type."""
    body = _with_domain("Sales").replace(
        "status: active", "status: active\ndataProduct: Sales"
    )
    src, workunits = _run_domain_source(
        tmp_path,
        body,
        _graph_with_entities(
            {"urn:li:domain:d-1": "Sales", "urn:li:dataProduct:p-1": "Sales"}
        ),
        emit_data_product_association=True,
    )
    assert _dataset_domains(workunits) == {
        _logical_urn_of(workunits): ["urn:li:domain:d-1"]
    }
    assert _output_ports(workunits, "urn:li:dataProduct:p-1")
    assert src.report.domains_resolved_by_name == 1
    assert src.report.data_products_resolved_by_name == 1


def test_missing_domain_is_created_once_and_never_stale_removed(
    tmp_path: pathlib.Path,
) -> None:
    (tmp_path / "a.odcs.yaml").write_text(_DOMAIN_BODY, encoding="utf-8")
    (tmp_path / "b.odcs.yaml").write_text(
        _DOMAIN_BODY.replace("id: test-contract-1", "id: test-contract-2"),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({}),
        path=str(tmp_path),
        emit_domain_association=True,
    )
    workunits = list(src.get_workunits_internal())

    created = _domain_workunits(workunits, DomainPropertiesClass)
    assert len(created) == 1
    props = _mcp(created[0]).aspect
    assert isinstance(props, DomainPropertiesClass)
    assert "ODCS" in (props.description or "")
    status = [
        wu
        for wu in _domain_workunits(workunits, StatusClass)
        if _mcp(wu).entityUrn == "urn:li:domain:sales"
    ]
    assert len(status) == 1
    assert not created[0].is_primary_source and not status[0].is_primary_source
    dataset_domains = _dataset_domains(workunits)
    assert len(dataset_domains) == 2
    assert all(v == ["urn:li:domain:sales"] for v in dataset_domains.values())
    assert src.report.domains_created == 1


def test_full_urn_value_creates_domain_named_by_id(tmp_path: pathlib.Path) -> None:
    _, workunits = _run_domain_source(
        tmp_path, _with_domain("urn:li:domain:sales"), _graph_with_entities({})
    )
    assert _created_domains(workunits) == {"urn:li:domain:sales": "sales"}


def test_verify_domain_exists_reports_instead_of_creating(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _run_domain_source(
        tmp_path, _DOMAIN_BODY, _graph_with_entities({}), verify_domain_exists=True
    )
    assert _domain_workunits(workunits, DomainsClass) == []
    assert _created_domains(workunits) == {}
    assert src.report.domains_unresolved == 1


@pytest.mark.parametrize(
    "value",
    [
        "Sales, EMEA",  # cannot form a urn id
        "urn:li:dataProduct:x",  # another entity's urn
        "URN:LI:DOMAIN:x",  # not a plain Domain urn
        "urn:li:domain:urn:li:domain:x",  # urn nested in the id
    ],
)
def test_value_that_is_not_a_domain_id_is_never_created(
    tmp_path: pathlib.Path, value: str
) -> None:
    src, workunits = _run_domain_source(
        tmp_path, _with_domain(value), _graph_with_entities({})
    )
    assert _domain_workunits(workunits, DomainsClass) == []
    assert _created_domains(workunits) == {}
    assert src.report.domains_unresolved == 1


def test_domain_name_matching_several_domains_is_skipped(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _run_domain_source(
        tmp_path,
        _DOMAIN_BODY,
        _graph_with_entities({"urn:li:domain:a": "Sales", "urn:li:domain:b": "sales"}),
    )
    assert _domain_workunits(workunits, DomainsClass) == []
    assert _created_domains(workunits) == {}
    assert src.report.domains_unresolved == 1


def test_domain_search_failure_neither_creates_nor_clears(
    tmp_path: pathlib.Path,
) -> None:
    graph = MagicMock()
    graph.exists.side_effect = lambda urn: not urn.startswith("urn:li:domain:")
    graph.get_urns_by_filter.side_effect = RuntimeError("search backend down")
    src, workunits = _run_domain_source(tmp_path, _DOMAIN_BODY, graph)

    assert _domain_workunits(workunits, DomainsClass) == []
    assert _created_domains(workunits) == {}
    assert src.report.domains_unresolved == 1


def test_domain_existence_check_failure_leaves_domain_unchanged(
    tmp_path: pathlib.Path,
) -> None:
    """A failed existence check is not proof the id-derived domain exists:
    assigning it would replace the dataset's real domain with a dangling urn."""
    graph = _graph_with_entities({"urn:li:domain:abc-123": "Sales"})

    def _exists(urn: str) -> bool:
        if urn.startswith("urn:li:domain:"):
            raise RuntimeError("timeout")
        return True

    graph.exists.side_effect = _exists
    src, workunits = _run_domain_source(tmp_path, _DOMAIN_BODY, graph)

    assert _domain_workunits(workunits, DomainsClass) == []
    assert _created_domains(workunits) == {}
    assert src.report.domains_unresolved == 1
    assert src.report.domains_resolved_by_id == 0


@pytest.mark.parametrize("first,second", [("Sales", "sales"), ("sales", "Sales")])
def test_case_variants_of_a_new_domain_create_it_once(
    tmp_path: pathlib.Path, first: str, second: str
) -> None:
    """A domain created earlier in the run is not searchable yet, so a case
    variant of its name must reuse it instead of creating a second domain."""
    (tmp_path / "a.odcs.yaml").write_text(_with_domain(first), encoding="utf-8")
    (tmp_path / "b.odcs.yaml").write_text(
        _with_domain(second).replace("id: test-contract-1", "id: test-contract-2"),
        encoding="utf-8",
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({}),
        path=str(tmp_path),
        emit_domain_association=True,
    )
    workunits = list(src.get_workunits_internal())

    assert _created_domains(workunits) == {f"urn:li:domain:{first}": first}
    assert {tuple(v) for v in _dataset_domains(workunits).values()} == {
        (f"urn:li:domain:{first}",)
    }
    assert src.report.domains_created == 1
    assert src.report.domains_resolved_by_name == 0


def test_domain_emission_failure_does_not_drop_the_contract(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = (
        _DOMAIN_BODY
        + """\
  - name: t2
    physicalName: t2
    properties:
      - name: id
        logicalType: number
"""
    )
    src = _make_source(
        tmp_path,
        graph=_graph_with_entities({}),
        path=str(_write(tmp_path / "c.odcs.yaml", body)),
        emit_domain_association=True,
    )
    calls: List[str] = []

    def _boom(raw: str, *args: Any) -> Any:
        calls.append(raw)
        raise RuntimeError("unexpected")

    monkeypatch.setattr(src, "_resolve_domain", _boom)
    workunits = list(src.get_workunits_internal())

    assert _domain_workunits(workunits, DomainsClass) == []
    assert len(_aspects_of(workunits, DatasetPropertiesClass)) == 2
    assert src.report.contracts_skipped == 0
    assert src.report.warnings
    # Failed once for the value, not once per schema entry.
    assert calls == ["sales"]


@pytest.mark.parametrize("domain_line", ["", "\ndomain: '  '"])
def test_contract_without_domain_clears_logical_dataset_domain(
    tmp_path: pathlib.Path, domain_line: str
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "status: active", f"status: active{domain_line}"
    )
    _, workunits = _run_domain_source(tmp_path, body, _graph_with_entities({}))
    assert _dataset_domains(workunits) == {_logical_urn_of(workunits): []}


def test_domain_without_graph_is_set_unverified_and_reported(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _run_domain_source(tmp_path, _DOMAIN_BODY, None)
    assert _dataset_domains(workunits) == {
        _logical_urn_of(workunits): ["urn:li:domain:sales"]
    }
    # Without a graph nothing proves the domain is missing, so none is created.
    assert _created_domains(workunits) == {}
    assert src.report.domains_resolved_by_id == 0
    assert src.report.warnings


# ---------------------------------------------------------------------------
# Graph existence verification
# ---------------------------------------------------------------------------


def test_verification_missing_urn_unbinds_link_keeps_assertions(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.return_value = False
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    assert not _aspects_of(workunits, LogicalParentClass)
    assert _aspects_of(workunits, AssertionInfoClass)
    assert src.report.physical_urns_unverified == 1
    assert src.report.physical_bindings_resolved == 0


def test_verification_existing_urn_links(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.return_value = True
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    assert _aspects_of(workunits, LogicalParentClass)
    assert src.report.physical_urns_verified == 1


def test_verification_disabled_links_optimistically(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.return_value = False
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(contract_file),
        verify_physical_urns_exist=False,
    )
    workunits = list(src.get_workunits_internal())
    assert _aspects_of(workunits, LogicalParentClass)
    graph.exists.assert_not_called()


def test_verification_fails_open_on_graph_error(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.side_effect = RuntimeError("gms hiccup")
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())
    # Fail-open: the link is still emitted, with a warning.
    assert _aspects_of(workunits, LogicalParentClass)
    assert any(
        "Could not verify URN existence" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )
    # A fail-open must not be tallied as genuinely verified.
    assert src.report.physical_urns_verify_failed == 1
    assert src.report.physical_urns_verified == 0


def _link_conflict_warnings(src: ODCSSource) -> List:
    return [
        w
        for w in src.report.warnings
        if "already linked to a different ODCS contract" in str(getattr(w, "title", ""))
    ]


def _existing_link(result: object) -> Any:
    """A get_aspect side effect that answers only logicalParent reads, with
    `result` (raised when it is an exception)."""

    def get_aspect(urn: str, aspect_cls: type) -> Any:
        if aspect_cls is not LogicalParentClass:
            return None
        if isinstance(result, Exception):
            raise result
        return result

    return get_aspect


def _link_reads(graph: MagicMock) -> List:
    return [
        call
        for call in graph.get_aspect.call_args_list
        if call.args[1] is LogicalParentClass
    ]


def test_cross_run_conflict_warns_and_still_emits(tmp_path: pathlib.Path) -> None:
    """A logicalParent written by a PRIOR run for a different contract would be
    silently overwritten (logicalParent is single-valued and physical URNs are
    kept out of the checkpoint). The overwrite is now surfaced."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.return_value = True
    other_logical = "urn:li:dataset:(urn:li:dataPlatform:odcs,other-contract.t,PROD)"
    graph.get_aspect.side_effect = _existing_link(
        LogicalParentClass(parent=EdgeClass(destinationUrn=other_logical))
    )
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    # Last-writer-wins is preserved, but now visible.
    assert _aspects_of(workunits, LogicalParentClass)
    assert src.report.physical_urns_link_conflicts == 1
    assert len(_link_conflict_warnings(src)) == 1


def test_cross_run_same_contract_relink_is_silent(tmp_path: pathlib.Path) -> None:
    """Re-ingesting the same contract re-writes the same link — idempotent, no
    conflict warning."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    same_logical = "urn:li:dataset:(urn:li:dataPlatform:odcs,test-contract-1.t,PROD)"
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.side_effect = _existing_link(
        LogicalParentClass(parent=EdgeClass(destinationUrn=same_logical))
    )
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    list(src.get_workunits_internal())
    assert src.report.physical_urns_link_conflicts == 0
    assert not _link_conflict_warnings(src)


def test_no_prior_link_no_conflict(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    list(src.get_workunits_internal())
    assert src.report.physical_urns_link_conflicts == 0
    assert not _link_conflict_warnings(src)


def test_link_conflict_check_failure_is_reported(tmp_path: pathlib.Path) -> None:
    """A failed read of the existing link still emits the link and reports
    that conflict detection was skipped."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.side_effect = _existing_link(RuntimeError("gms hiccup"))
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())
    assert _aspects_of(workunits, LogicalParentClass)
    assert src.report.physical_urns_link_check_failed == 1
    assert src.report.physical_urns_link_conflicts == 0
    assert any(
        "existing logicalParent" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_link_conflict_check_failure_reported_once_per_urn(
    tmp_path: pathlib.Path,
) -> None:
    """Two contracts bound to the same physical URN read its link once."""
    (tmp_path / "a.odcs.yaml").write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    (tmp_path / "b.odcs.yaml").write_text(
        _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: test-contract-2"),
        encoding="utf-8",
    )
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.side_effect = _existing_link(RuntimeError("gms hiccup"))
    src = _make_source(tmp_path, graph=graph)
    list(src.get_workunits_internal())
    assert src.report.physical_urns_link_check_failed == 1
    assert len(_link_reads(graph)) == 1


def test_link_conflict_check_skipped_after_verify_failure(
    tmp_path: pathlib.Path,
) -> None:
    """A URN whose existence check already failed is not read again, so it
    gets one warning, not two."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    graph = MagicMock()
    graph.exists.side_effect = RuntimeError("gms hiccup")
    graph.get_aspect.return_value = None
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())
    assert _aspects_of(workunits, LogicalParentClass)
    assert not _link_reads(graph)
    assert src.report.physical_urns_link_check_failed == 1
    assert not any(
        "existing logicalParent" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_verification_without_graph_links(tmp_path: pathlib.Path) -> None:
    """File-sink runs have no graph: verification degrades to emitting."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())
    assert _aspects_of(workunits, LogicalParentClass)


# ---------------------------------------------------------------------------
# Stateful ingestion wiring
# ---------------------------------------------------------------------------


def test_stale_removal_processor_wiring(tmp_path: pathlib.Path) -> None:
    src = _make_source(tmp_path)
    assert AutoStaleEntityRemovalProcessor in src.get_excluded_workunit_processors()
    processors = src.get_workunit_processors()
    manual = [
        p
        for p in processors
        if isinstance(p, partial) and p.func is auto_stale_entity_removal
    ]
    assert len(manual) == 1
    assert manual[0].args == (src.stale_entity_removal_handler,)


def test_pipeline_blanket_urn_lowercasing_stays_disabled(
    tmp_path: pathlib.Path,
) -> None:
    """The pipeline-level AutoLowercaseUrnsProcessor duck-types on a source
    config attribute named `convert_urns_to_lowercase`. ODCS must never expose
    that name: blanket lowercasing would rewrite logical URNs (losing the
    contract's casing) and logicalParent targets AFTER existence verification
    ran against the original casing. Physical-name lowercasing is the
    targeted `lowercase_physical_urns` knob instead."""
    from datahub.ingestion.api.workunit_processor import WorkunitProcessorContext
    from datahub.ingestion.workunit_processors.auto_lowercase_urns import (
        AutoLowercaseUrnsProcessor,
    )

    src = _make_source(tmp_path)
    ctx = WorkunitProcessorContext(
        source_report=src.report,
        pipeline_context=src.ctx,
        source_config=src.config,
        platform="odcs",
    )
    assert not AutoLowercaseUrnsProcessor.should_enable(ctx)


def test_owned_workunits_are_primary_but_links_are_not(
    tmp_path: pathlib.Path,
) -> None:
    """Stale removal must track logical datasets + assertions (primary) but
    never the logicalParent link on physical datasets."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    for wu in _run_with_keeps(src)[0]:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, LogicalParentClass):
            assert not wu.is_primary_source
        elif isinstance(aspect, (AssertionInfoClass, DatasetPropertiesClass)):
            assert wu.is_primary_source


def test_team_object_form_walker_and_owners(tmp_path: pathlib.Path) -> None:
    """The v3.1 canonical team OBJECT form: members recursed by the
    unknown-field walker, and unknown keys inside it still warn."""
    body = _VALID_CONTRACT_BODY.replace(
        "\nschema:\n",
        """
team:
  name: my-team
  members:
    - username: alice
      role: owner
      frobozz: 1
schema:
""",
    )
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    ownerships = _aspects_of(workunits, OwnershipClass)
    assert ownerships and ownerships[0].owners[0].owner == "urn:li:corpuser:alice"
    # The typo'd member field is still caught through the object form.
    assert any(
        "Unknown ODCS field" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


# ---------------------------------------------------------------------------
# Owner identity normalization + report-only resolution check
# ---------------------------------------------------------------------------

_CONTRACT_WITH_TEAM = _VALID_CONTRACT_BODY.replace(
    "\nschema:\n",
    """
team:
  - username: alice
    role: owner
schema:
""",
)


def _owner_resolution_warnings(src: ODCSSource) -> List:
    return [
        w
        for w in src.report.warnings
        if "Contract owner not found" in str(getattr(w, "title", ""))
    ]


def test_owner_missing_in_graph_warns_but_still_emits(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_CONTRACT_WITH_TEAM, encoding="utf-8")
    graph = MagicMock()
    # Physical dataset resolves; the corpuser does not.
    graph.exists.side_effect = lambda urn: not urn.startswith("urn:li:corpuser:")
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    ownerships = _aspects_of(workunits, OwnershipClass)
    assert ownerships and ownerships[0].owners[0].owner == "urn:li:corpuser:alice"
    assert src.report.owners_unresolved == 1
    assert len(_owner_resolution_warnings(src)) == 1


def test_owner_exists_in_graph_no_warning(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_CONTRACT_WITH_TEAM, encoding="utf-8")
    graph = MagicMock()
    graph.exists.return_value = True
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    assert _aspects_of(workunits, OwnershipClass)
    assert src.report.owners_unresolved == 0
    assert not _owner_resolution_warnings(src)


def test_owner_check_skipped_without_graph(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_CONTRACT_WITH_TEAM, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits_internal())

    assert _aspects_of(workunits, OwnershipClass)
    assert src.report.owners_unresolved == 0
    assert not _owner_resolution_warnings(src)


def test_owner_normalization_knobs_reach_emitted_ownership(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_CONTRACT_WITH_TEAM, encoding="utf-8")
    src = _make_source(
        tmp_path, path=str(contract_file), owner_email_domain="@acme.example"
    )
    workunits = list(src.get_workunits_internal())
    ownerships = _aspects_of(workunits, OwnershipClass)
    assert ownerships[0].owners[0].owner == "urn:li:corpuser:alice@acme.example"


def test_unmapped_owner_role_is_recorded(tmp_path: pathlib.Path) -> None:
    """A named role the map does not know is silently coerced to
    TECHNICAL_OWNER; the source records it so the coercion is visible."""
    body = _VALID_CONTRACT_BODY.replace(
        "\nschema:\n",
        """
team:
  - username: alice
    role: producer
schema:
""",
    )
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    list(src.get_workunits_internal())
    assert src.report.owners_role_defaulted == ["test-contract-1: producer"]


def test_owner_normalization_knobs_are_mutually_exclusive() -> None:
    with pytest.raises(ValidationError, match="mutually"):
        ODCSSourceConfig.model_validate(
            {
                "path": "/tmp/contracts",
                "strip_owner_email_domain": True,
                "owner_email_domain": "acme.example",
            }
        )


# ---------------------------------------------------------------------------
# Skip / error paths (one bad file must not abort the run)
# ---------------------------------------------------------------------------


def test_bad_file_is_skipped_and_run_continues(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A mid-file crash on one contract is contained: it is reported and
    skipped, and the next file still emits its metadata."""
    body_b = _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: test-contract-2")
    first = _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(tmp_path / "b.odcs.yaml", body_b)
    src = _make_source(tmp_path, path=str(tmp_path))

    original = src._emit_bindings

    def emit_or_raise(contract, bindings, *rest):  # type: ignore[no-untyped-def]
        if rest[-1] == first.name:
            raise RuntimeError("boom in first file")
        yield from original(contract, bindings, *rest)

    monkeypatch.setattr(src, "_emit_bindings", emit_or_raise)
    workunits = list(src.get_workunits_internal())

    assert str(first) in src.report.files_skipped
    assert src.report.contracts_skipped >= 1
    assert any(
        "Unhandled error processing ODCS file" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )
    # The second contract still produced its logical dataset.
    props = _aspects_of(workunits, DatasetPropertiesClass)
    assert any(p.customProperties.get("odcs.id") == "test-contract-2" for p in props)


def test_unsupported_api_version_is_skipped(tmp_path: pathlib.Path) -> None:
    src = _make_source(tmp_path)
    raw_dict: Dict[str, str] = {
        "apiVersion": "v2.0.0",
        "kind": "DataContract",
        "id": "x",
    }
    assert not src._validate(raw_dict, str(tmp_path / "old.yaml"))
    assert any(
        "Unsupported ODCS apiVersion" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_v32_api_version_is_accepted_and_validated(tmp_path: pathlib.Path) -> None:
    src = _make_source(tmp_path, strict_validation=True)
    raw_dict: Dict[str, Any] = {
        "apiVersion": "v3.2.0",
        "kind": "DataContract",
        "id": "x",
        "version": "1.0.0",
        "status": "active",
        "context": "Use for hourly reporting only.",
        "schema": [
            {
                "name": "t",
                "deprecated": True,
                "properties": [
                    {
                        "name": "col_a",
                        "logicalType": "vector",
                        "logicalTypeOptions": {"dimensions": 3},
                        "synonyms": [{"synonym": "alias_a"}],
                    }
                ],
            }
        ],
    }
    assert src._validate(raw_dict, str(tmp_path / "v32.yaml"))
    assert src.report.validation_errors == 0
    assert "3.2.0" in src._validators


def test_field_aspects_are_not_stale_removal_candidates(
    tmp_path: pathlib.Path,
) -> None:
    """Field-level deprecation/aiContext must not put schemaField URNs in the
    stateful checkpoint: dropping a flag later would otherwise soft-delete the
    field entity. The logical dataset itself stays primary-source."""
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(
        "apiVersion: v3.2.0\nkind: DataContract\nid: x\nversion: 1.0.0\n"
        "status: active\nschema:\n  - name: t\n    properties:\n"
        "      - name: col_a\n        deprecated: true\n"
        "        synonyms:\n          - synonym: alias_a\n",
        encoding="utf-8",
    )
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = _run_with_keeps(src)[0]
    field_wus = [
        wu
        for wu in workunits
        if (_mcp(wu).entityUrn or "").startswith("urn:li:schemaField:")
    ]
    assert len(field_wus) == 2
    assert not any(wu.is_primary_source for wu in field_wus)
    props_wus = [
        wu
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), DatasetPropertiesClass)
    ]
    assert props_wus and all(wu.is_primary_source for wu in props_wus)


def test_contract_missing_required_id_is_skipped(tmp_path: pathlib.Path) -> None:
    """A document that passes lenient schema validation but cannot be coerced
    into the model (missing required `id`) is skipped, not crashed."""
    _write(
        tmp_path / "no-id.odcs.yaml",
        "apiVersion: v3.1.0\nkind: DataContract\nschema:\n  - name: t\n",
    )
    src = _make_source(tmp_path, path=str(tmp_path))
    list(src.get_workunits_internal())
    assert src.report.contracts_skipped >= 1
    assert any(
        "failed Pydantic validation" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_load_yaml_top_level_list_is_skipped(tmp_path: pathlib.Path) -> None:
    f = _write(tmp_path / "list.odcs.yaml", "- one\n- two\n")
    src = _make_source(tmp_path, path=str(tmp_path))
    assert src._load_yaml(f) is None
    assert str(f) in src.report.files_skipped
    assert any(
        "not a YAML object" in str(getattr(w, "title", "")) for w in src.report.warnings
    )


def test_load_yaml_malformed_is_skipped(tmp_path: pathlib.Path) -> None:
    f = _write(tmp_path / "broken.odcs.yaml", "id: x\n  bad: [unclosed\n")
    src = _make_source(tmp_path, path=str(tmp_path))
    assert src._load_yaml(f) is None
    assert str(f) in src.report.files_skipped
    assert any(
        "Failed to read ODCS file" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_duplicate_logical_urn_collision_warns(tmp_path: pathlib.Path) -> None:
    """Two schema entries resolving to the same logical URN collide
    (last-writer-wins) and must warn — the twin of the physical collision."""
    body = _VALID_CONTRACT_BODY.replace(
        "schema:\n  - name: t\n    physicalName: t\n",
        "schema:\n  - name: t\n    physicalName: t\n  - name: t\n    physicalName: t2\n",
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, path=str(contract_file))
    list(src.get_workunits_internal())
    assert any(
        "Duplicate logical ODCS dataset URN" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_s3_uri_requires_aws_connection() -> None:
    with pytest.raises(ValidationError, match="aws_connection is required"):
        ODCSSourceConfig.model_validate({"path": "s3://bucket/c.odcs.yaml"})


def test_gcs_uri_requires_gcs_connection() -> None:
    with pytest.raises(ValidationError, match="gcs_connection is required"):
        ODCSSourceConfig.model_validate({"path": "gs://bucket/c.odcs.yaml"})


def test_s3_uri_with_aws_connection_validates() -> None:
    cfg = ODCSSourceConfig.model_validate(
        {"path": "s3://bucket/c.odcs.yaml", "aws_connection": {}}
    )
    assert cfg.aws_connection is not None


def test_resolve_paths_skips_remote_uris(tmp_path: pathlib.Path) -> None:
    local = _write(tmp_path / "a.odcs.yaml")
    src = _make_source(tmp_path, path=[str(local), "https://x.example/b.odcs.yaml"])
    assert [str(p) for p in src._resolve_paths()] == [str(local)]


def test_an_unparseable_url_is_reported_redacted_and_the_rest_are_read(
    tmp_path: pathlib.Path,
) -> None:
    src = _make_source(
        tmp_path,
        path=["https://[::1/contracts/c.odcs.yaml", "https://x.example/a.odcs.yaml"],
    )

    assert src._resolve_remote_uris() == ["https://x.example/a.odcs.yaml"]
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Glob patterns not supported for HTTP(S) URIs"
    ]
    assert list(warning.context) == ["https://<redacted>"]


def test_resolve_remote_uris_returns_http_and_s3_singletons(
    tmp_path: pathlib.Path,
) -> None:
    src = _make_source(
        tmp_path,
        path=[
            str(tmp_path),
            "https://x.example/a.odcs.yaml",
            "s3://bucket/b.odcs.yaml",
        ],
        aws_connection={},
    )
    assert src._resolve_remote_uris() == [
        "https://x.example/a.odcs.yaml",
        "s3://bucket/b.odcs.yaml",
    ]


def test_resolve_remote_uris_expands_s3_glob_and_filters_extension(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = _make_source(
        tmp_path, path="s3://bucket/contracts/*.odcs.yaml", aws_connection={}
    )
    monkeypatch.setattr(
        odcs_source,
        "expand_object_store_glob",
        lambda uri, connection, scheme: [
            "s3://bucket/contracts/a.odcs.yaml",
            "s3://bucket/contracts/note.txt",  # filtered: not an ODCS extension
        ],
    )
    assert src._resolve_remote_uris() == ["s3://bucket/contracts/a.odcs.yaml"]


def test_resolve_remote_uris_http_glob_unsupported_warns(
    tmp_path: pathlib.Path,
) -> None:
    src = _make_source(tmp_path, path="https://x.example/contracts/*.odcs.yaml")
    assert src._resolve_remote_uris() == []
    assert any(
        "Glob patterns not supported" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_load_remote_yaml_size_guard(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The reader enforces the cap (bounded download) and raises; the source
    # forwards max_input_file_bytes and turns the error into a skip.
    src = _make_source(tmp_path, max_input_file_bytes=8)
    seen: Dict[str, Any] = {}

    def _too_big(*a: Any, **k: Any) -> bytes:
        seen.update(k)
        raise FileSizeExceededError("big.odcs.yaml is 100 bytes, over the limit of 8")

    monkeypatch.setattr(odcs_source, "read_file_as_bytes", _too_big)
    assert src._load_remote_yaml("s3://bucket/big.odcs.yaml") is None
    assert seen.get("max_bytes") == 8
    assert "s3://bucket/big.odcs.yaml" in src.report.files_skipped
    assert any(
        "max_input_file_bytes" in str(getattr(w, "title", ""))
        for w in src.report.warnings
    )


def test_load_remote_yaml_non_mapping_warns(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = _make_source(tmp_path)
    monkeypatch.setattr(
        odcs_source, "read_file_as_bytes", lambda *a, **k: b"- one\n- two\n"
    )
    assert src._load_remote_yaml("https://x.example/list.odcs.yaml") is None


def test_load_remote_yaml_read_failure_is_skipped(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _boom(*a: Any, **k: Any) -> bytes:
        raise ValueError("network down")

    src = _make_source(tmp_path)
    monkeypatch.setattr(odcs_source, "read_file_as_bytes", _boom)
    assert src._load_remote_yaml("s3://bucket/c.odcs.yaml") is None
    assert "s3://bucket/c.odcs.yaml" in src.report.files_skipped


def test_load_remote_yaml_passes_http_connection(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = _make_source(tmp_path, http_connection={"token": "secret-token"})
    seen: Dict[str, Any] = {}

    def _capture(*a: Any, **k: Any) -> bytes:
        seen.update(k)
        return b"apiVersion: v3.0.0\nkind: DataContract\n"

    monkeypatch.setattr(odcs_source, "read_file_as_bytes", _capture)
    src._load_remote_yaml("https://x.example/c.odcs.yaml")
    assert seen["http_connection"] is src.config.http_connection


def test_http_connection_verify_ssl_disabled_warns(tmp_path: pathlib.Path) -> None:
    src = _make_source(
        tmp_path,
        http_connection={"username": "u", "password": "p", "verify_ssl": False},
    )
    assert any(
        "TLS verification" in str(getattr(w, "title", "")) for w in src.report.warnings
    )


def test_process_uri_emits_logical_dataset(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = _make_source(tmp_path)
    monkeypatch.setattr(
        odcs_source,
        "read_file_as_bytes",
        lambda *a, **k: _VALID_CONTRACT_BODY.encode("utf-8"),
    )
    workunits = list(src._process_uri("s3://bucket/c.odcs.yaml"))
    assert src.report.remote_files_scanned == 1
    assert src.report.contracts_parsed == 1
    assert _aspects_of(workunits, DatasetPropertiesClass)


def test_git_info_clones_and_walks_checkout(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = tmp_path / "checkout"
    _write(checkout / "contracts" / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    src = _make_source(
        tmp_path,
        path="contracts",
        git_info={"repo": "https://github.com/acme/contracts"},
    )
    assert src.config.git_info is not None
    monkeypatch.setattr(
        type(src.config.git_info),
        "clone",
        lambda self, tmp_path, **kwargs: checkout,
    )
    workunits = list(src.get_workunits_internal())
    assert src.report.git_checkout == str(checkout)
    assert src.report.contracts_parsed == 1
    assert _aspects_of(workunits, DatasetPropertiesClass)


_VARIABLE_SERVER_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: var-server
version: 1.0.0
status: active
servers:
  - server: prod
    type: ${PLATFORM}
schema:
  - name: t
"""


def test_unresolved_variable_binding_is_a_warning(tmp_path: pathlib.Path) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VARIABLE_SERVER_BODY, encoding="utf-8")
    src = _make_source(tmp_path, path=str(contract_file))
    list(src.get_workunits_internal())
    assert src.report.unresolved_variable_bindings == 1
    assert src.report.unmappable_servers == 0
    assert any("variable" in str(w.title) for w in src.report.warnings)


_SYNONYM_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: syn
version: 1.0.0
status: active
schema:
  - name: t
    properties:
      - name: col_a
        synonyms:
          - synonym: fresh
"""


def _ai_context_aspects(workunits: List[Any]) -> List[AiContextClass]:
    return [
        a
        for a in (getattr(wu.metadata, "aspect", None) for wu in workunits)
        if isinstance(a, AiContextClass)
    ]


def _graph_with_field_ai_context(existing: AiContextClass) -> MagicMock:
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.side_effect = lambda urn, cls: (
        existing
        if cls is AiContextClass and guess_entity_type(urn) == "schemaField"
        else None
    )
    return graph


def _col_a_description(workunits: List[Any]) -> Optional[str]:
    (schema,) = _aspects_of(workunits, SchemaMetadataClass)
    (field,) = [f for f in schema.fields if f.fieldPath == "col_a"]
    return field.description


def test_column_synonyms_go_to_its_description_when_another_source_wrote_its_ai_context(
    tmp_path: pathlib.Path,
) -> None:
    existing = _ai_context_stated_by(
        "urn:li:dataPlatform:dbt", instructions="keep me", synonyms=["theirs"]
    )
    src = _synonym_source(
        tmp_path, _SYNONYM_BODY, _graph_with_field_ai_context(existing)
    )
    workunits = list(src.get_workunits_internal())
    assert not _ai_context_aspects(workunits)
    assert _col_a_description(workunits) == "**Synonyms:** fresh"
    assert src.report.column_synonyms_in_descriptions == 1
    assert any(
        w.title == "Column already has AI context from another source"
        and "stated_by=urn:li:dataPlatform:dbt" in str(w.context)
        for w in src.report.warnings
    )


def test_column_with_unattributed_ai_context_is_reported_not_warned_about(
    tmp_path: pathlib.Path,
) -> None:
    # Unattributed instructions are someone else's, so the aspect is theirs. As
    # AI context written before attribution existed, it stays so on every run.
    existing = AiContextClass(instructions="keep me", synonyms=["stale"])
    src = _synonym_source(
        tmp_path, _SYNONYM_BODY, _graph_with_field_ai_context(existing)
    )
    workunits = list(src.get_workunits_internal())
    assert not _ai_context_aspects(workunits)
    assert _col_a_description(workunits) == "**Synonyms:** fresh"
    assert src.report.column_synonyms_in_descriptions == 1
    assert not [w for w in src.report.warnings if "AI context" in str(w.title)]
    assert any(
        i.title == "Column has unattributed AI context; ODCS synonyms kept in its "
        "description"
        for i in src.report.infos
    )


_NESTED_SYNONYM_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: syn
version: 1.0.0
status: active
schema:
  - name: t
    properties:
      - name: address
        logicalType: object
        properties:
          - name: city
            description: City name.
            synonyms:
              - synonym: town
"""


def test_nested_column_synonyms_follow_its_description(
    tmp_path: pathlib.Path,
) -> None:
    existing = _ai_context_stated_by("urn:li:dataPlatform:dbt", instructions="x")
    src = _synonym_source(
        tmp_path, _NESTED_SYNONYM_BODY, _graph_with_field_ai_context(existing)
    )
    workunits = list(src.get_workunits_internal())

    assert not _ai_context_aspects(workunits)
    (schema,) = _aspects_of(workunits, SchemaMetadataClass)
    [city] = [f for f in schema.fields if f.fieldPath.endswith("city")]
    assert city.description == "City name.\n\n**Synonyms:** town"
    assert src.report.column_synonyms_in_descriptions == 1


def test_dropping_a_columns_synonyms_leaves_another_sources_ai_context(
    tmp_path: pathlib.Path,
) -> None:
    # Run 1 put the synonyms in the description; run 2 drops them. The AI
    # context is another source's, so it is not written either time.
    existing = _ai_context_stated_by(
        "urn:li:dataPlatform:dbt", instructions="keep me", synonyms=["theirs"]
    )
    graph = _graph_with_field_ai_context(existing)
    first = _synonym_source(tmp_path, _SYNONYM_BODY, graph)
    assert _col_a_description(list(first.get_workunits_internal())) == (
        "**Synonyms:** fresh"
    )

    dropped = _SYNONYM_BODY.replace(
        "        synonyms:\n          - synonym: fresh\n", "        synonyms: []\n"
    )
    src = _synonym_source(tmp_path, dropped, graph)
    workunits = list(src.get_workunits_internal())

    assert not _ai_context_aspects(workunits)
    assert not _col_a_description(workunits)
    assert existing.synonyms == ["theirs"]
    assert any(
        i.title == "ODCS synonyms not cleared from AI context another source wrote"
        for i in src.report.infos
    )


def test_column_synonyms_go_to_its_description_when_its_ai_context_cannot_be_read(
    tmp_path: pathlib.Path,
) -> None:
    graph = MagicMock()
    graph.exists.return_value = True

    def get_aspect(urn: str, cls: Any) -> Any:
        if cls is AiContextClass:
            raise RuntimeError("GMS down")
        return None

    graph.get_aspect.side_effect = get_aspect
    src = _synonym_source(tmp_path, _SYNONYM_BODY, graph)
    workunits = list(src.get_workunits_internal())
    # Never overwrite user-entered AI context blindly.
    assert not _ai_context_aspects(workunits)
    assert _col_a_description(workunits) == "**Synonyms:** fresh"
    assert src.report.ai_context_merge_skipped == 1
    assert any("AI context" in str(w.title) for w in src.report.warnings)


def test_column_synonyms_are_attributed_to_the_contract(
    tmp_path: pathlib.Path,
) -> None:
    src = _synonym_source(tmp_path, _SYNONYM_BODY, _graph_without_ai_context())
    workunits = list(src.get_workunits_internal())
    (ai,) = _ai_context_aspects(workunits)
    assert ai.synonyms == ["fresh"]
    assert ai.attribution is not None
    assert ai.attribution.source is not None
    assert ai.attribution.source.startswith("urn:li:dataContract:")
    assert ai.attribution.actor == ODCS_ACTOR
    assert _col_a_description(workunits) is None


def _written_column_attribution(tmp_path: pathlib.Path) -> MetadataAttributionClass:
    src = _synonym_source(tmp_path, _SYNONYM_BODY, _graph_without_ai_context())
    (ai,) = _ai_context_aspects(list(src.get_workunits_internal()))
    assert ai.attribution is not None
    return ai.attribution


def test_the_contracts_column_synonyms_are_replaced(tmp_path: pathlib.Path) -> None:
    attribution = _written_column_attribution(tmp_path)
    existing = AiContextClass(synonyms=["old"], attribution=attribution)
    src = _synonym_source(
        tmp_path, _SYNONYM_BODY, _graph_with_field_ai_context(existing)
    )
    (ai,) = _ai_context_aspects(list(src.get_workunits_internal()))
    assert ai.synonyms == ["fresh"]
    assert ai.attribution is not None
    assert ai.attribution.source == attribution.source
    assert not src.report.warnings


def test_removing_the_contracts_column_synonyms_drops_their_attribution(
    tmp_path: pathlib.Path,
) -> None:
    attribution = _written_column_attribution(tmp_path)
    existing = AiContextClass(synonyms=["old"], attribution=attribution)
    body = _SYNONYM_BODY.replace(
        "        synonyms:\n          - synonym: fresh\n", "        synonyms: []\n"
    )
    src = _synonym_source(tmp_path, body, _graph_with_field_ai_context(existing))
    (ai,) = _ai_context_aspects(list(src.get_workunits_internal()))
    assert ai.synonyms == []
    assert ai.attribution is None


def test_unattributed_column_synonyms_alone_are_taken_as_the_contracts(
    tmp_path: pathlib.Path,
) -> None:
    # Earlier versions wrote synonyms without attribution and replaced them
    # every run; the replaced values are reported.
    existing = AiContextClass(synonyms=["stale"])
    src = _synonym_source(
        tmp_path, _SYNONYM_BODY, _graph_with_field_ai_context(existing)
    )
    workunits = list(src.get_workunits_internal())
    (ai,) = _ai_context_aspects(workunits)
    assert ai.synonyms == ["fresh"]
    assert ai.attribution is not None
    assert _col_a_description(workunits) is None
    assert any(
        "unattributed synonyms" in str(i.title) and "stale" in str(i.context)
        for i in src.report.infos
    )


@pytest.mark.parametrize(
    "source, stated_by",
    [
        ("urn:li:dataPlatform:dbt", "urn:li:dataPlatform:dbt"),
        # A person's edit names no source; its actor stated it.
        (None, "urn:li:corpuser:someone"),
    ],
    ids=["another source", "a person"],
)
def test_column_synonyms_another_source_stated_are_theirs(
    tmp_path: pathlib.Path, source: Optional[str], stated_by: str
) -> None:
    existing = AiContextClass(
        synonyms=["theirs"],
        attribution=MetadataAttributionClass(
            time=0, actor="urn:li:corpuser:someone", source=source
        ),
    )
    src = _synonym_source(
        tmp_path, _SYNONYM_BODY, _graph_with_field_ai_context(existing)
    )
    workunits = list(src.get_workunits_internal())
    assert not _ai_context_aspects(workunits)
    assert _col_a_description(workunits) == "**Synonyms:** fresh"
    assert any(f"stated_by={stated_by}" in str(w.context) for w in src.report.warnings)


def test_column_synonyms_without_graph_are_attributed(tmp_path: pathlib.Path) -> None:
    src = _synonym_source(tmp_path, _SYNONYM_BODY)
    (ai,) = _ai_context_aspects(list(src.get_workunits_internal()))
    assert ai.synonyms == ["fresh"]
    assert ai.attribution is not None


def _synonym_source(
    tmp_path: pathlib.Path, body: str, graph: Optional[Any] = None
) -> ODCSSource:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(body, encoding="utf-8")
    return _make_source(tmp_path, graph=graph, path=str(contract_file))


def _graph_without_ai_context() -> MagicMock:
    graph = MagicMock()
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    return graph


def test_ai_context_written_when_field_has_none_yet(tmp_path: pathlib.Path) -> None:
    # The normal first run under a REST sink.
    src = _synonym_source(tmp_path, _SYNONYM_BODY, _graph_without_ai_context())
    (ai,) = _ai_context_aspects(list(src.get_workunits_internal()))
    assert ai.synonyms == ["fresh"]


def test_empty_synonyms_skip_fields_without_ai_context(tmp_path: pathlib.Path) -> None:
    body = _SYNONYM_BODY.replace(
        "        synonyms:\n          - synonym: fresh\n", "        synonyms: []\n"
    )
    assert "synonyms: []" in body
    src = _synonym_source(tmp_path, body, _graph_without_ai_context())
    assert not _ai_context_aspects(list(src.get_workunits_internal()))


def test_ai_context_without_graph_is_reported_once(tmp_path: pathlib.Path) -> None:
    body = (
        _SYNONYM_BODY
        + "      - name: col_b\n        synonyms:\n          - synonym: other\n"
    )
    src = _synonym_source(tmp_path, body)
    assert len(_ai_context_aspects(list(src.get_workunits_internal()))) == 2
    notes = [i for i in src.report.infos if "AI context" in str(i.title)]
    assert len(notes) == 1
    assert "c.odcs.yaml" in str(notes[0].context)


def test_empty_synonyms_without_graph_write_nothing(tmp_path: pathlib.Path) -> None:
    # Loaded later, an empty aspect would erase the field's instructions.
    body = _SYNONYM_BODY.replace(
        "        synonyms:\n          - synonym: fresh\n", "        synonyms: []\n"
    )
    src = _synonym_source(tmp_path, body)
    assert not _ai_context_aspects(list(src.get_workunits_internal()))


_LOSSY_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: lossy
version: 1.0.0
status: active
description:
  purpose: Contract-level purpose.
team:
  - username: alice@example.com
    role: data steward
schema:
  - name: t
    description: Table description.
    deprecated: "true"
    dataGranularityDescription:
      x: 1
    quality:
      - type: sql
        query: SELECT COUNT(*) FROM t WHERE ts > ${CUTOFF}
        mustBeLessThan: 10
    properties:
      - name: col_a
        physicalName: COL_A
        unique: true
        semanticType: 5
        transformLogic: [a, b]
"""


def _messages(entries: Any) -> str:
    return " ".join(f"{e.title} {e.message} {e.context}" for e in entries)


def test_lossy_fields_are_reported(tmp_path: pathlib.Path) -> None:
    src = _synonym_source(tmp_path, _LOSSY_BODY)
    list(src.get_workunits_internal())
    ignored = " ".join(src.report.spec_fields_ignored)
    # Read by the model but not mapped.
    assert "<root>.schema[*].properties[*].unique" in ignored
    # Binds columns and names SLA elements, so it is mapped.
    assert "physicalName" not in ignored
    warnings = _messages(src.report.warnings)
    # Off-spec values dropped by the model.
    assert "schema[0].deprecated" in warnings
    assert "properties[0].semanticType" in warnings
    assert "schema[0].dataGranularityDescription" in warnings
    assert "properties[0].transformLogic" in warnings
    infos = _messages(src.report.infos)
    # Unresolved variable copied into a SQL assertion.
    assert "${CUTOFF}" in warnings
    # Owner role defaulted.
    assert "data steward" in infos


_SPEC_VALID_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: valid
version: 1.0.0
status: active
schema:
  - name: t
    synonyms:
      - synonym: orders
    quality:
      - type: sql
        query: SELECT COUNT(*) FROM t
        mustBeLessThan: 10
    properties:
      - name: col_a
        unique: false
      - name: col_b
        unique: false
"""


def test_spec_valid_contract_raises_no_lossy_warnings(tmp_path: pathlib.Path) -> None:
    src = _synonym_source(tmp_path, _SPEC_VALID_BODY)
    list(src.get_workunits_internal())
    assert not src.report.warnings
    # One entry per field name, not per column.
    assert (
        src.report.spec_fields_ignored.count("<root>.schema[*].properties[*].unique")
        == 1
    )


def test_variable_in_custom_rule_implementation_warns(tmp_path: pathlib.Path) -> None:
    body = _SPEC_VALID_BODY.replace(
        "      - type: sql\n        query: SELECT COUNT(*) FROM t\n        mustBeLessThan: 10\n",
        "      - type: custom\n        engine: soda\n        implementation: row_count(${TABLE}) > 0\n",
    )
    src = _synonym_source(tmp_path, body)
    list(src.get_workunits_internal())
    assert "${TABLE}" in _messages(src.report.warnings)


_YAML_11_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: yaml11
version: 1.0.0
status: active
servers:
  - server: pg
    type: postgres
    database: 0777
    schema: 12:30
schema:
  - name: t
"""


def test_unquoted_leading_zero_and_sexagesimal_values_keep_their_text(
    tmp_path: pathlib.Path,
) -> None:
    # YAML 1.1 would read 0777 as octal 511 and 12:30 as 750, binding the
    # contract to a table that does not exist.
    src = _synonym_source(tmp_path, _YAML_11_BODY)
    linked = [
        wu.metadata.entityUrn
        for wu in _run_with_keeps(src)[0]
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, LogicalParentClass)
    ]
    assert linked == ["urn:li:dataset:(urn:li:dataPlatform:postgres,0777.12:30.t,PROD)"]


def test_explicitly_unbound_entry_is_not_an_unmappable_server(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = tmp_path / "c.odcs.yaml"
    contract_file.write_text(_VALID_CONTRACT_BODY, encoding="utf-8")
    src = _make_source(
        tmp_path,
        path=str(contract_file),
        physical_urn_overrides={"test-contract-1": {"t": ""}},
    )
    list(src.get_workunits_internal())
    assert src.report.unmappable_servers == 0


_OBJECT_RULE = """\
    quality:
      - type: sql
        query: SELECT count(*) FROM ${object} WHERE id IS NULL
        mustBe: 0
"""


def test_object_placeholder_bound_is_replaced_without_warnings(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "    physicalName: t\n", "    physicalName: t\n" + _OBJECT_RULE
    )
    _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path)
    workunits = list(src.get_workunits_internal())
    statements = [
        a.sqlAssertion.statement
        for a in _aspects_of(workunits, AssertionInfoClass)
        if a.sqlAssertion is not None
    ]
    assert statements == ["SELECT count(*) FROM appdb.public.t WHERE id IS NULL"]
    assert "unresolved variable" not in _messages(src.report.warnings)
    assert "placeholder" not in _messages(src.report.warnings)


def _object_rule_source(
    tmp_path: pathlib.Path, rule: str = _OBJECT_RULE, **config: Any
) -> Tuple[ODCSSource, List[MetadataWorkUnit]]:
    body = _VALID_CONTRACT_BODY.replace(
        "  - name: t\n    physicalName: t\n",
        "  - name: orders_entry\n    physicalName: t\n" + rule,
    )
    _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(tmp_path, **config)
    return src, _run_with_keeps(src)[0]


def _sql_statements(workunits: List[MetadataWorkUnit]) -> List[str]:
    return [
        a.sqlAssertion.statement
        for a in _aspects_of(workunits, AssertionInfoClass)
        if a.sqlAssertion is not None
    ]


def _placeholder_warnings(src: ODCSSource) -> List[StructuredLogEntry]:
    return [w for w in src.report.warnings if w.title and "placeholder" in w.title]


@pytest.mark.parametrize("placeholder", ["${object}", "{object}"])
def test_object_placeholder_unbound_warns(
    tmp_path: pathlib.Path, placeholder: str
) -> None:
    src, _ = _object_rule_source(
        tmp_path,
        rule=_OBJECT_RULE.replace("${object}", placeholder),
        server_overrides=[{"server": "prod-postgres", "platform": "kafka"}],
    )
    warnings = _placeholder_warnings(src)
    assert len(warnings) == 1
    context = str(warnings[0].context)
    assert "orders_entry" in context
    assert "kafka" in context
    assert "not found" not in context


def test_invalid_overrides_group_under_one_warning(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "schema:\n", "schema:\n  - name: extra\n    physicalName: extra\n"
    )
    _write(tmp_path / "c.odcs.yaml", body)
    src = _make_source(
        tmp_path,
        physical_urn_overrides={
            "test-contract-1": {"t": "bad.one", "extra": "bad.two"}
        },
    )
    list(src.get_workunits_internal())
    (invalid,) = [
        w
        for w in src.report.warnings
        if w.title == "ODCS physical_urn_overrides entry is not a usable dataset URN"
    ]
    assert any("bad.one" in c for c in invalid.context)
    assert any("bad.two" in c for c in invalid.context)
    assert src.report.invalid_physical_urn_overrides == 2


def test_object_placeholder_explicit_unbind_is_not_warned(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _object_rule_source(
        tmp_path, physical_urn_overrides={"test-contract-1": {"orders_entry": ""}}
    )
    assert _sql_statements(workunits) == [
        "SELECT count(*) FROM ${object} WHERE id IS NULL"
    ]
    assert not _placeholder_warnings(src)


@pytest.mark.parametrize(
    "override", ["urn:li:datset:typo", "appdb.public.t", "urn:li:chart:(looker,x)"]
)
def test_invalid_override_is_reported_and_left_unbound(
    tmp_path: pathlib.Path, override: str
) -> None:
    src, workunits = _object_rule_source(
        tmp_path, physical_urn_overrides={"test-contract-1": {"orders_entry": override}}
    )
    assert not src.report.failures
    assert not _aspects_of(workunits, LogicalParentClass)
    assert _sql_statements(workunits) == [
        "SELECT count(*) FROM ${object} WHERE id IS NULL"
    ]
    invalid = [
        w
        for w in src.report.warnings
        if w.title == "ODCS physical_urn_overrides entry is not a usable dataset URN"
    ]
    assert len(invalid) == 1
    assert any(override in c for c in invalid[0].context)
    assert src.report.invalid_physical_urn_overrides == 1


def test_object_placeholder_uses_table_without_platform_instance(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _object_rule_source(
        tmp_path,
        server_overrides=[{"server": "prod-postgres", "platform_instance": "inst1"}],
    )
    assert _sql_statements(workunits) == [
        "SELECT count(*) FROM appdb.public.t WHERE id IS NULL"
    ]


def test_object_placeholder_kept_when_override_may_carry_an_instance(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _object_rule_source(
        tmp_path,
        server_overrides=[{"server": "other", "platform_instance": "inst1"}],
        physical_urn_overrides={
            "test-contract-1": {
                "orders_entry": "urn:li:dataset:(urn:li:dataPlatform:postgres,inst1.appdb.public.t,PROD)"
            }
        },
    )
    assert _sql_statements(workunits) == [
        "SELECT count(*) FROM ${object} WHERE id IS NULL"
    ]
    assert "platform instance" in _messages(_placeholder_warnings(src))


def test_mistyped_object_placeholder_is_reported(tmp_path: pathlib.Path) -> None:
    rule = _OBJECT_RULE.replace("${object}", "{object}}")
    src, workunits = _object_rule_source(tmp_path, rule=rule)
    assert _sql_statements(workunits) == [
        "SELECT count(*) FROM {object}} WHERE id IS NULL"
    ]
    assert "unresolved variable" in _messages(src.report.warnings)


def test_object_placeholder_kept_when_bound_table_not_found(
    tmp_path: pathlib.Path,
) -> None:
    graph = MagicMock()
    graph.exists.return_value = False
    src, workunits = _object_rule_source(tmp_path, graph=graph)
    assert _sql_statements(workunits) == [
        "SELECT count(*) FROM ${object} WHERE id IS NULL"
    ]
    assert "not found" in _messages(_placeholder_warnings(src))
    # Checked once, for the assertions and the logicalParent link together.
    assert src.report.physical_urns_unverified == 1


def test_object_placeholder_beside_other_variables(tmp_path: pathlib.Path) -> None:
    rule = _OBJECT_RULE.replace(
        "WHERE id IS NULL", "WHERE ts > ${CUTOFF} AND k = ${object_id}"
    )
    src, workunits = _object_rule_source(tmp_path, rule=rule)
    assert _sql_statements(workunits) == [
        "SELECT count(*) FROM appdb.public.t WHERE ts > ${CUTOFF} AND k = ${object_id}"
    ]
    assert "unresolved variable" in _messages(src.report.warnings)


@pytest.mark.parametrize("placeholder", ["${object}", "{object}"])
def test_object_placeholder_in_implementation_still_warns(
    tmp_path: pathlib.Path, placeholder: str
) -> None:
    rule = f"""\
    quality:
      - type: custom
        engine: soda
        implementation: SELECT 1 FROM {placeholder}
"""
    src, workunits = _object_rule_source(tmp_path, rule=rule)
    assert "unresolved variable" in _messages(src.report.warnings)
    # Only queries are substituted; implementation is kept as written.
    assert [
        a.customAssertion.logic
        for a in _aspects_of(workunits, AssertionInfoClass)
        if a.customAssertion is not None
    ] == [f"SELECT 1 FROM {placeholder}"]


def test_unquoted_timestamp_does_not_reject_the_contract(
    tmp_path: pathlib.Path,
) -> None:
    # YAML would load it as a datetime, which the str-typed field rejects.
    body = _SPEC_VALID_BODY.replace(
        "status: active\n", "status: active\ncontractCreatedTs: 2024-01-01T10:00:00Z\n"
    )
    src = _synonym_source(tmp_path, body)
    workunits = list(src.get_workunits_internal())
    assert not src.report.failures
    assert _aspects_of(workunits, DatasetPropertiesClass)


def test_off_spec_contract_context_is_reported(tmp_path: pathlib.Path) -> None:
    body = _SPEC_VALID_BODY.replace("status: active\n", "status: active\ncontext: 5\n")
    src = _synonym_source(tmp_path, body)
    list(src.get_workunits_internal())
    assert "<root>.context" in _messages(src.report.warnings)


_OFF_SPEC_NESTED_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: nested
version: 1.0.0
status: active
context:
  instructions: 5
  constraints: ["bare", {constraint: 5}, {constraint: Keep it.}]
  verifiedStatements: [{question: q, answer: 7}, "bad"]
schema:
  - name: t
    context: 5
    properties:
      - name: s
        enum: [{value: a, label: 5, description: [x]}, {label: only}, {value: c, label: 7}]
        synonyms: [{synonym: alias, status: 5}]
"""


def test_off_spec_values_inside_context_and_enum_are_reported(
    tmp_path: pathlib.Path,
) -> None:
    src = _synonym_source(tmp_path, _OFF_SPEC_NESTED_BODY)
    workunits = list(src.get_workunits_internal())
    assert not src.report.failures
    assert _aspects_of(workunits, DatasetPropertiesClass)
    warnings = _messages(src.report.warnings)
    for dropped in (
        "<root>.context.instructions",
        "<root>.context.constraints (2 of 3 entries)",
        "<root>.context.verifiedStatements (1 of 2 entries)",
        "<root>.context.verifiedStatements[0].answer",
        "<root>.schema[0].context",
        "<root>.schema[0].properties[0].enum (1 of 3 entries)",
        "<root>.schema[0].properties[0].enum[0].label",
        "<root>.schema[0].properties[0].enum[0].description",
        # Entries are checked by position in the contract, after a dropped one.
        "<root>.schema[0].properties[0].enum[2].label",
        "<root>.schema[0].properties[0].synonyms[0].status",
    ):
        assert dropped in warnings


_SPEC_VALID_EDGES_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: edges
version: 1.0.0
status: active
context:
  constraints: []
  verifiedStatements: []
schema:
  - name: t
    properties:
      - name: s
        enum: [{value: null, label: Unknown}, {value: ""}, {value: 2024-01-01}]
"""


def test_spec_valid_edge_values_are_not_reported_as_dropped(
    tmp_path: pathlib.Path,
) -> None:
    src = _synonym_source(tmp_path, _SPEC_VALID_EDGES_BODY)
    workunits = list(src.get_workunits_internal())
    titles = [w.title for w in src.report.warnings]
    assert "ODCS values dropped as off-spec" not in titles
    assert not any("JSON Schema" in (title or "") for title in titles)
    (schema,) = _aspects_of(workunits, SchemaMetadataClass)
    assert schema.fields[0].description == (
        '**Allowed values:**\n- `null` (Unknown)\n- `""`\n- `2024-01-01`'
    )


def test_map_form_child_list_is_not_walked_as_fields(tmp_path: pathlib.Path) -> None:
    body = _SPEC_VALID_EDGES_BODY.replace(
        'enum: [{value: null, label: Unknown}, {value: ""}, {value: 2024-01-01}]',
        "enum: {a: A}",
    )
    src = _synonym_source(tmp_path, body)
    list(src.get_workunits_internal())
    titles = [w.title for w in src.report.warnings]
    assert "ODCS values dropped as off-spec" in titles
    assert "Unknown ODCS field" not in titles


_NESTED_KEYS_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: nested-keys
version: 1.0.0
status: active
context:
  instruction: typo
  constraints: [{constraint: Keep it., id: c1, tags: [a], customProperties: []}]
  verifiedStatements: [{question: q, id: v1, anwser: typo, authoritativeDefinitions: []}]
schema:
  - name: t
    properties:
      - name: s
        enum: [{value: a, lable: typo, id: e1}]
"""


def test_unknown_keys_inside_context_and_enum_warn(tmp_path: pathlib.Path) -> None:
    src = _synonym_source(tmp_path, _NESTED_KEYS_BODY)
    list(src.get_workunits_internal())
    unknown = _messages(
        w for w in src.report.warnings if w.title == "Unknown ODCS field"
    )
    assert "<root>.context.instruction " in unknown
    assert "<root>.context.verifiedStatements[0].anwser " in unknown
    assert "<root>.schema[0].properties[0].enum[0].lable " in unknown
    # Spec keys the source does not map are infos, not unknown fields.
    assert src.report.unknown_fields_count == 3
    ignored = " ".join(src.report.spec_fields_ignored)
    assert "<root>.context.constraints[*].id" in ignored
    assert "<root>.context.verifiedStatements[*].id" in ignored
    assert "<root>.schema[*].properties[*].enum[*].id" in ignored


_SLA_SUPPORT_TERMS_BODY = """\
apiVersion: v3.1.0
kind: DataContract
id: sla
version: 1.0.0
status: active
schema:
  - name: orders
    properties:
      - name: updated_at
        classification: confidential
        authoritativeDefinitions:
          - type: businessDefinition
            url: "term:order_timestamp"
slaProperties:
  - property: latency
    value: 30
    unit: s
    element: orders.updated_at
  - property: latency
    value: 4
    unit: d
    element: staging.col_a
  - property: retention
    value: 3
    unit: y
support:
  - channel: "#data-help"
    tool: slack
"""


def test_sla_support_and_term_lossy_cases_are_reported(
    tmp_path: pathlib.Path,
) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _SLA_SUPPORT_TERMS_BODY)
    graph = MagicMock()
    graph.exists.side_effect = lambda urn: not urn.startswith("urn:li:glossaryTerm:")
    src = _make_source(tmp_path, graph=graph, path=str(contract_file))
    list(src.get_workunits_internal())
    warnings = _messages(src.report.warnings)
    assert "latency: 30 s (element: orders.updated_at)" in warnings
    assert "latency: 4 d (element: staging.col_a)" in warnings
    assert "term=urn:li:glossaryTerm:term-order_timestamp" in warnings
    assert "term=urn:li:glossaryTerm:classification-confidential" in warnings
    infos = _messages(src.report.infos)
    assert "#data-help" in infos
    assert "<root>.slaProperties[property=retention]" in src.report.spec_fields_ignored


def test_referenced_glossary_terms_are_never_created(tmp_path: pathlib.Path) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _SLA_SUPPORT_TERMS_BODY)
    src = _make_source(tmp_path, path=str(contract_file))
    workunits = list(src.get_workunits())
    schema = _aspects_of(workunits, SchemaMetadataClass)[0]
    assert schema.fields[0].glossaryTerms is not None
    # The framework materializes a key aspect for every referenced term, which
    # would create it; the source only references terms.
    assert not _aspects_of(workunits, GlossaryTermKeyClass)


_FRESHNESS_ONLY_BODY = """\
apiVersion: v3.1.0
kind: DataContract
id: fresh
version: 1.0.0
status: active
schema:
  - name: orders
    properties:
      - name: col_a
        classification: A+
  - name: customers
    properties:
      - name: col_b
slaProperties:
  - property: latency
    value: 4
    unit: d
    element: orders.col_a
  - property: latency
    value: 2
    unit: d
    element: orders.col_a
  - property: latency
    value: 30
    unit: s
"""


def test_latency_sla_freshness_assertion_goes_on_the_bound_table(
    tmp_path: pathlib.Path,
) -> None:
    body = (
        _VALID_CONTRACT_BODY
        + "slaProperties:\n  - property: latency\n    value: 1\n    unit: d\n"
    )
    src = _bound_with_graph(tmp_path, _graph_with_table_contracts({}), body)
    workunits = list(src.get_workunits_internal())

    [freshness] = [
        i.freshnessAssertion
        for i in _aspects_of(workunits, AssertionInfoClass)
        if i.type == "FRESHNESS"
    ]
    assert freshness is not None and freshness.entity == _PHYSICAL_URN


def test_latency_sla_emits_freshness_only_contract(tmp_path: pathlib.Path) -> None:
    contract_file = _write(tmp_path / "c.odcs.yaml", _FRESHNESS_ONLY_BODY)
    src = _make_source(tmp_path, path=str(contract_file), emit_schema_assertion=False)
    workunits = list(src.get_workunits_internal())
    infos = _aspects_of(workunits, AssertionInfoClass)
    assert [i.type for i in infos] == ["FRESHNESS"]
    freshness = infos[0].freshnessAssertion
    assert freshness is not None and "orders" in freshness.entity
    contracts = _aspects_of(workunits, DataContractPropertiesClass)
    # Only the orders table has an assertion, so only it gets a contract.
    assert len(contracts) == 1
    assert contracts[0].freshness is not None
    assert contracts[0].schema is None and contracts[0].dataQuality is None
    warnings = [w for w in src.report.warnings if w.title]
    titles = [w.title for w in warnings]
    assert titles.count("Duplicate ODCS latency SLA skipped") == 1
    # Contract-wide, so it applies to both tables, but it is reported once.
    assert titles.count("ODCS latency SLA not converted to a freshness assertion") == 1
    assert "latency: 2 d (element: orders.col_a)" in _messages(warnings)
    assert "classification:A+" in _messages(warnings)


_CONTRACT_LINK = "https://github.com/acme/contracts/blob/main/contracts/c.odcs.yaml"


def _system_properties(workunits: List) -> List[Dict[str, str]]:
    return [
        dict(wu.metadata.systemMetadata.properties)
        for wu in workunits
        if wu.metadata.systemMetadata and wu.metadata.systemMetadata.properties
    ]


def _external_urls(workunits: List) -> Dict[str, Set[Optional[str]]]:
    """Aspect class name -> the externalUrl values the run set on it."""
    urls: Dict[str, Set[Optional[str]]] = {}
    for wu in workunits:
        mcp = wu.metadata
        if isinstance(mcp, MetadataChangeProposalWrapper) and isinstance(
            mcp.aspect,
            (AssertionInfoClass, DatasetPropertiesClass, DataContractPropertiesClass),
        ):
            urls.setdefault(type(mcp.aspect).__name__, set()).add(
                mcp.aspect.externalUrl
            )
    return urls


def _graph_storing_contract_urls(stores: bool = True) -> Any:
    graph = _graph_with_table_contracts({})

    def answer(query: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        if "externalUrl" in query and not stores:
            raise _field_undefined(query)
        return {}

    graph.execute_graphql.side_effect = answer
    return graph


_NO_LINKS = {
    "AssertionInfoClass": {None},
    "DatasetPropertiesClass": {None},
    "DataContractPropertiesClass": {None},
}


def test_a_contract_writes_nothing_into_system_metadata(
    tmp_path: pathlib.Path,
) -> None:
    _write(tmp_path / "sales" / "orders.odcs.yaml", _VALID_CONTRACT_BODY)
    workunits = list(_make_source(tmp_path).get_workunits_internal())

    assert workunits
    assert _system_properties(workunits) == []
    # A local file outside a git checkout has no link.
    assert _external_urls(workunits) == _NO_LINKS


def _git_run(
    tmp_path: pathlib.Path,
    repo_dir: pathlib.Path,
    graph: Optional[Any] = None,
    branch: Optional[str] = None,
    **overrides: Any,
) -> Tuple[ODCSSource, List]:
    """Runs the source with `git_info`, the clone returning `repo_dir`."""
    src = _make_source(
        tmp_path,
        graph=graph,
        git_info={
            "repo": "https://user:secret@github.com/acme/contracts",
            "url_template": "{repo_url}/blob/{branch}/{file_path}",
            "repo_ssh_locator": "git@github.com:acme/contracts.git",
            "deploy_key": "k",
            **({"branch": branch} if branch else {}),
        },
        **overrides,
    )
    with patch.object(GitInfo, "clone", return_value=repo_dir):
        return src, list(src.get_workunits_internal())


def test_git_contracts_link_to_their_file(tmp_path: pathlib.Path) -> None:
    _write(
        tmp_path / "repo" / "contracts" / "c.odcs.yaml",
        _VALID_CONTRACT_BODY
        + "slaProperties:\n  - property: retention\n    value: 2\n    unit: y\n",
    )

    _, workunits = _git_run(
        tmp_path,
        tmp_path / "repo",
        graph=_graph_storing_contract_urls(),
        path="contracts/",
        retention_glossary_terms=[
            {"min_days": 365, "term": "urn:li:glossaryTerm:Retention.1Year"}
        ],
    )

    # The repo's credentials are left out of the link.
    assert _external_urls(workunits) == {
        "AssertionInfoClass": {_CONTRACT_LINK},
        "DatasetPropertiesClass": {_CONTRACT_LINK},
        "DataContractPropertiesClass": {_CONTRACT_LINK},
    }
    assert _system_properties(workunits) == []
    [detail] = [
        op["value"][term]["attribution"]["sourceDetail"]
        for wu in workunits
        if getattr(wu.metadata, "aspectName", None) == "glossaryTerms"
        and not isinstance(wu.metadata, MetadataChangeProposalWrapper)
        for op in json.loads(wu.metadata.aspect.value)["patch"]
        for term in op["value"]
    ]
    # Nothing that changes with a commit, so a commit alone rewrites no terms.
    assert detail == {
        "odcs.id": "test-contract-1",
        "odcs.file": "contracts/c.odcs.yaml",
        "odcs.version": "1.0.0",
        "odcs.url": _CONTRACT_LINK,
    }


def _bound_assertion_urns(
    tmp_path: pathlib.Path, rule_yaml: str, **overrides: Any
) -> Set[str]:
    body = _VALID_CONTRACT_BODY.replace(
        "          - id: t_id_no_nulls\n            metric: nullValues\n            mustBe: 0\n",
        rule_yaml,
    )
    src = _physical_first_source(tmp_path, body, **overrides)
    return {
        wu.metadata.entityUrn or ""
        for wu in _run_with_keeps(src)[0]
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(info := wu.metadata.aspect, AssertionInfoClass)
        and (
            info.fieldAssertion is not None
            or info.customAssertion is not None
            or info.sqlAssertion is not None
        )
    }


def test_bound_rule_without_id_keeps_its_urn_through_a_rename(
    tmp_path: pathlib.Path,
) -> None:
    first = _bound_assertion_urns(
        tmp_path / "a",
        "          - name: no nulls\n            metric: nullValues\n            mustBe: 0\n",
    )
    renamed = _bound_assertion_urns(
        tmp_path / "b",
        "          - name: id is always set\n            description: renamed\n"
        "            metric: nullValues\n            mustBe: 0\n",
    )
    changed = _bound_assertion_urns(
        tmp_path / "c",
        "          - name: no nulls\n            metric: nullValues\n            mustBeLessThan: 5\n",
    )

    assert first and first == renamed
    assert changed and changed != first


_NO_NULLS = "            metric: nullValues\n            mustBe: 0\n"
_UNIQUE = "            metric: duplicateValues\n            mustBe: 0\n"


def test_bound_rules_without_id_keep_their_urns_when_reordered(
    tmp_path: pathlib.Path,
) -> None:
    forward = _bound_assertion_urns(
        tmp_path / "a",
        "          - name: a\n" + _NO_NULLS + "          - name: b\n" + _UNIQUE,
    )
    reversed_ = _bound_assertion_urns(
        tmp_path / "b",
        "          - name: b\n" + _UNIQUE + "          - name: a\n" + _NO_NULLS,
    )

    assert len(forward) == 2
    assert forward == reversed_


def test_bound_rules_without_id_that_repeat_a_check_keep_separate_urns(
    tmp_path: pathlib.Path,
) -> None:
    single = _bound_assertion_urns(
        tmp_path / "a", "          - name: id not null (warn)\n" + _NO_NULLS
    )
    rules = (
        "          - name: id not null (warn)\n            severity: warning\n"
        + _NO_NULLS
        + "          - name: id not null (block)\n            severity: error\n"
        + _NO_NULLS
    )
    body = _VALID_CONTRACT_BODY.replace(
        "          - id: t_id_no_nulls\n            metric: nullValues\n            mustBe: 0\n",
        rules,
    )
    src = _physical_first_source(tmp_path / "b", body)
    urns = {
        wu.metadata.entityUrn or ""
        for wu in _run_with_keeps(src)[0]
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(info := wu.metadata.aspect, AssertionInfoClass)
        and (info.fieldAssertion is not None or info.customAssertion is not None)
    }

    # Neither replaces the other, and the first keeps the urn it has alone.
    assert len(urns) == 2
    assert single < urns
    warnings = [
        w
        for w in src.report.warnings
        if w.title == "ODCS quality rules without an id that repeat a check"
    ]
    assert len(warnings) == 1
    assert any("id not null (block)" in c for c in warnings[0].context)


def test_bound_rule_key_ignores_annotations_and_equivalent_spellings(
    tmp_path: pathlib.Path,
) -> None:
    plain = _bound_assertion_urns(tmp_path / "a", "          - " + _NO_NULLS.lstrip())
    annotated = _bound_assertion_urns(
        tmp_path / "b",
        "          - severity: error\n            tags: [pii]\n"
        "            customProperties:\n              - property: team\n"
        "                value: core\n" + _NO_NULLS,
    )
    respelled = _bound_assertion_urns(
        tmp_path / "c",
        "          - rule: nullValues\n            type: Library\n"
        "            unit: Percent\n            method: sql\n            mustBe: 0.0\n",
    )

    assert plain and plain == annotated == respelled


@pytest.mark.parametrize(
    "rule, unit_matters",
    [
        ("          - metric: nullValues\n            mustBeLessThan: 5\n", True),
        (
            "          - metric: duplicateValues\n            mustBe: 0\n"
            "            arguments:\n              properties: [id, other]\n",
            True,
        ),
        (
            "          - metric: nullValues\n            mustBe: 0\n"
            "            arguments:\n              properties: [id]\n",
            False,
        ),
        ("          - metric: duplicateValues\n            mustBe: 0\n", False),
        (
            "          - metric: invalidValues\n            mustBe: 0\n"
            "            arguments:\n              validValues: [a, b]\n",
            False,
        ),
        (
            "          - metric: invalidValues\n            mustBeLessOrEqualTo: 5\n"
            "            arguments:\n              validValues: [a, b]\n",
            True,
        ),
        (
            "          - type: sql\n            query: SELECT COUNT(*) FROM {object}\n"
            "            mustBe: 0\n",
            False,
        ),
        ("          - type: text\n            description: ids are unique\n", False),
    ],
)
def test_bound_rule_key_has_the_unit_only_where_the_check_uses_it(
    tmp_path: pathlib.Path, rule: str, unit_matters: bool
) -> None:
    rows = _bound_assertion_urns(tmp_path / "a", rule)
    percent = _bound_assertion_urns(
        tmp_path / "b", rule + "            unit: percent\n"
    )

    assert rows and percent
    assert (rows != percent) is unit_matters


def test_bound_rule_key_ignores_a_blank_implementation(tmp_path: pathlib.Path) -> None:
    rule = "          - " + _NO_NULLS.lstrip()
    plain = _bound_assertion_urns(tmp_path / "a", rule)
    blank = _bound_assertion_urns(
        tmp_path / "b", rule + "            implementation: ' '\n"
    )

    assert plain and plain == blank


def test_bound_text_rules_without_id_are_keyed_on_their_text(
    tmp_path: pathlib.Path,
) -> None:
    urns = _bound_assertion_urns(
        tmp_path,
        "          - type: text\n            description: ids are never reused\n"
        "          - type: text\n            implementation: '  '\n"
        "            description: ids are increasing\n",
    )

    assert len(urns) == 2


def test_bound_rules_without_id_differ_per_table(tmp_path: pathlib.Path) -> None:
    rule = "          - " + _NO_NULLS.lstrip()
    prod = _bound_assertion_urns(tmp_path / "a", rule)
    dev = _bound_assertion_urns(
        tmp_path / "b",
        rule,
        server_overrides=[{"server": "prod-postgres", "env": "DEV"}],
    )

    assert prod and dev and prod != dev


@pytest.mark.parametrize(
    "head, branch, link_branch",
    [
        pytest.param("ref: refs/heads/master\n", None, "master", id="checkout-branch"),
        pytest.param("ref: refs/heads/master\n", "release", "release", id="set-branch"),
        pytest.param("3f2a9c0\n", None, "main", id="detached-head"),
        pytest.param(
            "ref: refs/heads/fix/a b#1\n", None, "fix/a%20b%231", id="encoded-branch"
        ),
    ],
)
def test_git_links_use_the_branch_the_checkout_used(
    tmp_path: pathlib.Path, head: str, branch: Optional[str], link_branch: str
) -> None:
    """Without `branch`, the clone checks out the repository's default branch,
    which may not be `main`."""
    repo = tmp_path / "repo"
    _write(repo / "contracts" / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(repo / ".git" / "HEAD", head)

    src, workunits = _git_run(tmp_path, repo, branch=branch, path="contracts/")

    assert _external_urls(workunits)["AssertionInfoClass"] == {
        f"https://github.com/acme/contracts/blob/{link_branch}/contracts/c.odcs.yaml"
    }
    assert any(
        w.title == "ODCS contract links may point at the wrong branch"
        for w in src.report.warnings
    ) is (head.startswith("3f2a"))


def test_a_repo_url_that_cant_be_cleaned_gives_no_links_and_no_crash(
    tmp_path: pathlib.Path,
) -> None:
    """Without `branch` the checkout's branch is read for the links, but a repo
    URL rejected for its credentials gives no links to update."""
    repo = tmp_path / "repo"
    _write(repo / "contracts" / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(repo / ".git" / "HEAD", "ref: refs/heads/master\n")
    src = _make_source(
        tmp_path,
        path="contracts/",
        git_info={
            "repo": "https://bot:p?ss@github.com/acme/contracts",
            "url_template": "{repo_url}/blob/{branch}/{file_path}",
            "repo_ssh_locator": "git@github.com:acme/contracts.git",
            "deploy_key": "k",
        },
    )

    with patch.object(GitInfo, "clone", return_value=repo):
        workunits = list(src.get_workunits_internal())

    assert _external_urls(workunits)["AssertionInfoClass"] == {None}
    assert any(
        w.title == "Could not link ODCS contracts to their files on the git host"
        for w in src.report.warnings
    )


@pytest.mark.parametrize(
    "error, unknown",
    [
        pytest.param(
            GraphError(
                "Validation error (FieldUndefined@[entity]) : Field is undefined"
            ),
            True,
            id="field",
        ),
        pytest.param(
            GraphError("Validation error (UnknownType) : Unknown type 'StageType'"),
            True,
            id="type",
        ),
        pytest.param(GraphError("Unauthorized"), False, id="other-graph-error"),
        pytest.param(RuntimeError("FieldUndefined"), False, id="not-from-graphql"),
    ],
)
def test_only_a_missing_field_or_type_counts_as_unknown(
    error: Exception, unknown: bool
) -> None:
    assert odcs_source._is_unknown_field(error) is unknown


def test_server_checks_need_no_introspection(tmp_path: pathlib.Path) -> None:
    """Servers can turn introspection off; the checks ask for the fields."""
    _write(tmp_path / "repo" / "contracts" / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    graph = _graph_storing_contract_urls()

    _git_run(tmp_path, tmp_path / "repo", graph=graph, path="contracts/")

    queries = [c.args[0] for c in graph.execute_graphql.call_args_list]
    assert any("externalUrl" in q and "@skip(if: true)" in q for q in queries)
    assert not any("__type" in q or "__schema" in q for q in queries)


@pytest.mark.parametrize(
    "uri, shown",
    [
        (
            # The parser ends the userinfo at the first `@`; the rest stays masked.
            "https://user:p@ss/w@contracts.example.com/c.odcs.yaml",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            # Fetched from host `tok`, which fails.
            "https://tok/en@contracts.example.com/c.odcs.yaml",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            # Fetched from host `user`, port 1234, which fails.
            "https://user:1234/ss@contracts.example.com/c.odcs.yaml",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            "https://token@contracts.example.com/c.odcs.yaml?sig=abc",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            "https://contracts.example.com/c.odcs.yaml?sig=abc",
            "https://contracts.example.com/c.odcs.yaml",
        ),
        (
            # An `@` in the query: what follows it is part of the query.
            "https://contracts.example.com/c.odcs.yaml?sig=abc@s3cr3t",
            "https://<redacted>",
        ),
        (
            # Unparseable: where its host ends can't be told.
            "https://contracts.example.com]/c.odcs.yaml",
            "https://<redacted>",
        ),
        # Nothing to hide: the library's error is kept.
        (
            "https://contracts.example.com/c.odcs.yaml",
            "https://contracts.example.com/c.odcs.yaml",
        ),
    ],
)
def _processing_bug(*args: Any, **kwargs: Any) -> Iterable[MetadataWorkUnit]:
    """A bug while processing a contract, whose message repeats its URL."""
    raise KeyError(f"no server for {kwargs['source_uri']}")


# Each way a remote contract file is skipped: the warning's title, and how the
# read fails. Each failure's text names the URL wherever a library's would.
_REMOTE_SKIPS = {
    "fetch": "Failed to read remote ODCS file",
    "size-cap": "ODCS file exceeds max_input_file_bytes",
    "yaml": "Failed to read ODCS file",
    "not-a-mapping": "ODCS file is not a YAML object",
    "unhandled": "Unhandled error processing ODCS file",
}


def _skip_remote_file(src: ODCSSource, uri: str, skip: str) -> None:
    if skip == "fetch":
        read = patch.object(
            odcs_source,
            "read_file_as_bytes",
            side_effect=OSError(f"404 Client Error: Not Found for url: {uri}"),
        )
    elif skip == "size-cap":
        read = patch.object(
            odcs_source,
            "read_file_as_bytes",
            side_effect=FileSizeExceededError(f"Not Found under the limit: {uri}"),
        )
    else:
        body = {
            "yaml": "key: [unclosed\n",
            "not-a-mapping": "- one\n- two\n",
            "unhandled": _VALID_CONTRACT_BODY,
        }[skip]
        read = patch.object(
            odcs_source, "read_file_as_bytes", return_value=body.encode("utf-8")
        )
    with read:
        if skip != "unhandled":
            list(src._process_uri(uri))
            return
        with (
            patch.object(src, "_resolve_remote_uris", return_value=[uri]),
            patch.object(src, "_process_document", side_effect=_processing_bug),
        ):
            list(src.get_workunits_internal())


@pytest.mark.parametrize("skip", list(_REMOTE_SKIPS))
@pytest.mark.parametrize(
    "uri, shown",
    [
        (
            # The parser ends the userinfo at the first `@`; the rest stays masked.
            "https://user:p@ss/w@contracts.example.com/c.odcs.yaml",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            # Fetched from host `tok`, which fails.
            "https://tok/en@contracts.example.com/c.odcs.yaml",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            # Fetched from host `user`, port 1234, which fails.
            "https://user:1234/ss@contracts.example.com/c.odcs.yaml",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            "https://token@contracts.example.com/c.odcs.yaml?sig=abc",
            "https://<redacted>@contracts.example.com/c.odcs.yaml",
        ),
        (
            "https://contracts.example.com/c.odcs.yaml?sig=abc",
            "https://contracts.example.com/c.odcs.yaml",
        ),
        (
            # An `@` in the query: what follows it is part of the query.
            "https://contracts.example.com/c.odcs.yaml?sig=abc@s3cr3t",
            "https://<redacted>",
        ),
        (
            # Unparseable: where its host ends can't be told.
            "https://contracts.example.com]/c.odcs.yaml",
            "https://<redacted>",
        ),
        # Nothing to hide: the library's error is kept.
        (
            "https://contracts.example.com/c.odcs.yaml",
            "https://contracts.example.com/c.odcs.yaml",
        ),
    ],
)
def test_failed_remote_reads_report_no_credentials(
    tmp_path: pathlib.Path, uri: str, shown: str, skip: str
) -> None:
    """The library's error repeats the URL, so for one with credentials or a
    query only the error's type is reported, wherever the file is skipped."""
    src = _make_source(tmp_path)

    _skip_remote_file(src, uri, skip)

    [warning] = [w for w in src.report.warnings if w.title == _REMOTE_SKIPS[skip]]
    assert [c.split(" ")[0] for c in warning.context] == [shown]
    assert src.report.files_skipped == [shown]
    text = " ".join(warning.context)
    userinfo = uri.partition("://")[2].rpartition("@")[0]
    assert not userinfo or userinfo not in text
    assert "sig=abc" not in text
    assert "s3cr3t" not in text
    if skip in ("fetch", "size-cap"):
        assert ("Not Found" in text) is (shown == uri)
    if skip == "unhandled":
        # Where the URL's error text can't be shown, where it was raised is.
        assert ("no server for" in text) is (shown == uri)
        assert ("odcs_source.py:" in text) is (shown != uri)


def _botocore_client_error() -> Exception:
    from botocore.exceptions import ClientError

    # Only the parts a read failure looks at; Any for botocore's TypedDict.
    response: Any = {
        "Error": {"Code": "AccessDenied", "Message": "Access Denied"},
        "ResponseMetadata": {"HTTPStatusCode": 403},
    }
    return ClientError(response, "GetObject")


def _requests_http_error() -> Exception:
    response = requests.Response()
    response.status_code = 403
    return requests.HTTPError("403 Client Error: Forbidden", response=response)


@pytest.mark.parametrize(
    "error, kind",
    [
        pytest.param(_requests_http_error, "HTTPError status=403", id="http"),
        pytest.param(_botocore_client_error, "ClientError status=403", id="s3"),
        pytest.param(lambda: OSError("refused"), "OSError", id="no-status"),
    ],
)
def test_a_hidden_read_error_still_gives_its_http_status(
    tmp_path: pathlib.Path, error: Any, kind: str
) -> None:
    src = _make_source(tmp_path)

    with patch.object(odcs_source, "read_file_as_bytes", side_effect=error()):
        list(src._process_uri("https://token@contracts.example.com/c.odcs.yaml"))

    [warning] = [
        w for w in src.report.warnings if w.title == "Failed to read remote ODCS file"
    ]
    assert list(warning.context) == [
        f"https://<redacted>@contracts.example.com/c.odcs.yaml ({kind})"
    ]


def test_report_contexts_show_a_remote_contract_without_its_credentials(
    tmp_path: pathlib.Path,
) -> None:
    uri = "https://reader:hunter-two@contracts.example.com/c.odcs.yaml?sig=abc"
    src = _make_source(tmp_path)
    body = _VALID_CONTRACT_BODY.replace("apiVersion: v3.1.0", "apiVersion: v9.9.9")

    with patch.object(
        odcs_source, "read_file_as_bytes", return_value=body.encode("utf-8")
    ):
        list(src._process_uri(uri))

    [warning] = [
        w for w in src.report.warnings if w.title == "Unsupported ODCS apiVersion"
    ]
    [context] = warning.context
    assert context.startswith("https://<redacted>@contracts.example.com/c.odcs.yaml:")
    assert "hunter-two" not in context and "sig=abc" not in context


def test_an_http_glob_is_named_without_credentials_among_unread_inputs(
    tmp_path: pathlib.Path,
) -> None:
    src = _make_source(
        tmp_path, path="https://reader:hunter-two@x.example/contracts/*.odcs.yaml"
    )

    assert src._resolve_remote_uris() == []
    assert src._unread_inputs == ["https://<redacted>@x.example/contracts/"]


@pytest.mark.parametrize("setting", ["path", "git_info.repo", "git_info.url_template"])
def test_url_credentials_are_registered_for_masking(
    tmp_path: pathlib.Path, setting: str
) -> None:
    """Credentials in a contract URL or the git repo reach strings this source
    doesn't build, such as an HTTP library's error, so the config registers
    them and the masking layer hides them wherever they surface. Each setting
    gets its own password, never registered before, so each registration is
    checked on its own."""
    password = f"pw-{uuid.uuid4().hex}"
    signature = f"sig-{uuid.uuid4().hex}"
    url = (
        f"https://reader:{password}@contracts.example.com/c.odcs.yaml"
        f"?X-Amz-Signature={signature}"
    )
    git_info = {
        "repo": "https://github.com/acme/contracts",
        "url_template": "{repo_url}/blob/{branch}/{file_path}",
        "repo_ssh_locator": "git@github.com:acme/contracts.git",
        "deploy_key": "k",
    }
    if setting == "git_info.repo":
        git_info["repo"] = f"https://bot:{password}@github.com/acme/contracts"
    elif setting == "git_info.url_template":
        git_info["url_template"] = (
            f"https://bot:{password}@git.example.com/acme/contracts"
            "/blob/{branch}/{file_path}"
        )
    _make_source(
        tmp_path,
        path=[url] if setting == "path" else str(tmp_path),
        git_info=git_info,
    )
    library_error = f"404 Client Error: Not Found for url: {url}"

    masked = SecretMaskingFilter(SecretRegistry.get_instance()).mask_text(library_error)

    assert "contracts.example.com/c.odcs.yaml" in masked
    assert password not in masked
    assert (signature in masked) is (setting != "path")


def test_a_token_given_as_the_user_name_is_registered_for_masking(
    tmp_path: pathlib.Path,
) -> None:
    """A token in place of the user name (https://<token>@host/...), as git
    hosts accept, reaches a failed clone's error, so it is masked too."""
    token = f"ghp_{uuid.uuid4().hex}"
    repo = f"https://{token}@github.com/acme/contracts"
    _make_source(
        tmp_path,
        path=str(tmp_path),
        git_info={
            "repo": repo,
            "url_template": "{repo_url}/blob/{branch}/{file_path}",
            "repo_ssh_locator": "git@github.com:acme/contracts.git",
            "deploy_key": "k",
        },
    )
    clone_error = f"Cmd('git') failed due to: exit code(128) cmdline: git clone {repo}"

    masked = SecretMaskingFilter(SecretRegistry.get_instance()).mask_text(clone_error)

    assert "github.com/acme/contracts" in masked
    assert token not in masked


@pytest.mark.parametrize(
    "graph_kind", ["none", "without-field", "error"], ids=lambda kind: kind
)
def test_contract_link_is_only_sent_to_a_server_that_stores_it(
    tmp_path: pathlib.Path, graph_kind: str
) -> None:
    """Older servers reject the field; the assertions carry the link anyway."""
    _write(tmp_path / "repo" / "contracts" / "c.odcs.yaml", _VALID_CONTRACT_BODY)
    graph: Optional[Any] = None
    if graph_kind != "none":
        graph = _graph_storing_contract_urls(stores=False)
        if graph_kind == "error":
            graph.execute_graphql.side_effect = RuntimeError("gms hiccup")

    src, workunits = _git_run(
        tmp_path, tmp_path / "repo", graph=graph, path="contracts/"
    )

    urls = _external_urls(workunits)
    assert urls["DataContractPropertiesClass"] == {None}
    assert urls["AssertionInfoClass"] == {_CONTRACT_LINK}
    # A failed check doesn't say the server lacks the field: it isn't known.
    assert any(
        i.title == "ODCS data contracts written without a link to their file"
        for i in src.report.infos
    ) is (graph_kind != "error")
    assert any(
        w.title == "Could not read DataHub's data contract fields"
        for w in src.report.warnings
    ) is (graph_kind == "error")


@pytest.mark.parametrize(
    "source_uri, link",
    [
        (
            "https://token@contracts.example.com/c.odcs.yaml?sig=abc#top",
            "https://contracts.example.com/c.odcs.yaml",
        ),
        ("s3://bucket/c.odcs.yaml", None),
        ("/local/c.odcs.yaml", None),
    ],
)
def test_remote_contracts_link_to_their_url_without_secrets(
    tmp_path: pathlib.Path, source_uri: str, link: Optional[str]
) -> None:
    src = _make_source(tmp_path)

    assert src._contract_source_link("c.odcs.yaml", source_uri, False) == link


_LINK = "https://git.example.com/acme/contracts/blob/main/contracts/c%20d.odcs.yaml"


@pytest.mark.parametrize(
    "git_info, link",
    [
        pytest.param(
            {
                "repo": "https://user:secret@git.example.com/acme/contracts",
                "branch": "release#2",
                "url_template": "{repo_url}?path=/{file_path}&version=GB{branch}",
            },
            "https://git.example.com/acme/contracts"
            "?path=/contracts/c%20d.odcs.yaml&version=GBrelease%232",
            id="template-query-kept",
        ),
        pytest.param(
            {
                "repo": "https://git.example.com/acme/contracts?token=abc#top",
                "url_template": "{repo_url}/blob/{branch}/{file_path}",
            },
            _LINK,
            id="repo-query-dropped",
        ),
        pytest.param(
            {
                "repo": "https://git.example.com/acme/contracts",
                "url_template": "https://user:tok@git.example.com/acme/contracts"
                "/blob/{branch}/{file_path}",
            },
            _LINK,
            id="template-credentials-dropped",
        ),
        pytest.param(
            {
                "repo": "https://git.example.com/acme/contracts",
                "url_template": "{repo_url}/blob/{branch}/{file_path}",
                "url_subdir": "@types",
            },
            _LINK,
            id="url-subdir-not-repeated",
        ),
        pytest.param(
            {
                "repo": "https://user:p#ss@git.example.com/acme/contracts",
                "url_template": "{repo_url}/blob/{branch}/{file_path}",
            },
            None,
            id="raw-hash-in-password-no-link",
        ),
        pytest.param(
            {
                "repo": "https://user:p/ss@git.example.com/acme/contracts",
                "url_template": "{repo_url}/blob/{branch}/{file_path}",
            },
            None,
            id="raw-slash-in-password-no-link",
        ),
        pytest.param(
            {
                "repo": "https://git.example.com/acme/contracts",
                "url_template": "https://user:p#ss@git.example.com/acme/contracts"
                "/blob/{branch}/{file_path}",
            },
            None,
            id="raw-hash-in-template-password-no-link",
        ),
    ],
)
def test_git_links_carry_no_credentials_or_repo_query(
    tmp_path: pathlib.Path, git_info: Dict[str, str], link: Optional[str]
) -> None:
    """Only the template's own query survives; a repo URL whose host can't be
    told from its password gets no link, and that is reported."""
    src = _make_source(
        tmp_path,
        git_info={
            **git_info,
            "repo_ssh_locator": "git@git.example.com:acme/contracts.git",
            "deploy_key": "k",
        },
    )

    assert src._contract_source_link("contracts/c d.odcs.yaml", "", True) == link
    assert any(
        w.title == "Could not link ODCS contracts to their files on the git host"
        for w in src.report.warnings
    ) is (link is None)
    assert "p#ss" not in str(src.report.warnings)
    assert "p/ss" not in str(src.report.warnings)


@pytest.mark.parametrize(
    "uri, masked",
    [
        # Whether the `@` ends a password or sits in the query or fragment
        # can't be told, so nothing after the scheme is shown.
        ("https://user:to#ken@contracts.example.com/c.odcs.yaml", "https://<redacted>"),
        (
            "https://user:p?w@contracts.example.com/c.odcs.yaml?sig=s3cr3t",
            "https://<redacted>",
        ),
        (
            "https://contracts.example.com?x=@s3cr3t&tok=more",
            "https://<redacted>",
        ),
    ],
)
def test_contract_url_whose_host_cannot_be_told_is_skipped_unfetched(
    tmp_path: pathlib.Path, uri: str, masked: str
) -> None:
    """A raw `#` or `?` in a password: the host it would be fetched from, and
    the link written for it, could be part of the password."""
    src = _make_source(tmp_path)

    with patch.object(
        odcs_source, "read_file_as_bytes", side_effect=AssertionError("fetched")
    ) as read:
        workunits = list(src._process_uri(uri))

    read.assert_not_called()
    assert workunits == []
    assert src.report.contracts_skipped == 1
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Skipped ODCS contract URLs whose host can't be told safely"
    ]
    assert list(warning.context) == [masked]
    assert src.report.files_skipped == [masked]


def test_contract_url_with_an_at_in_its_path_is_fetched(
    tmp_path: pathlib.Path,
) -> None:
    src = _make_source(tmp_path)

    with patch.object(
        odcs_source, "read_file_as_bytes", side_effect=OSError("offline")
    ) as read:
        list(src._process_uri("https://contracts.example.com/@team/c.odcs.yaml"))

    read.assert_called_once()
    assert not any(
        w.title == "Skipped ODCS contract URLs whose host can't be told safely"
        for w in src.report.warnings
    )


def test_a_rules_own_link_is_kept(tmp_path: pathlib.Path) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "          - id: t_id_no_nulls\n",
        "          - id: t_id_no_nulls\n            authoritativeDefinitions:\n"
        "              - type: runbook\n                url: https://runbooks.example.com/ids\n",
    )
    _write(tmp_path / "repo" / "contracts" / "c.odcs.yaml", body)

    _, workunits = _git_run(tmp_path, tmp_path / "repo", path="contracts/")

    assert _external_urls(workunits)["AssertionInfoClass"] == {
        "https://runbooks.example.com/ids",
        _CONTRACT_LINK,
    }


def test_file_outside_the_checkout_has_no_link(tmp_path: pathlib.Path) -> None:
    (tmp_path / "repo").mkdir()
    outside = _write(tmp_path / "local" / "c.odcs.yaml", _VALID_CONTRACT_BODY)

    _, workunits = _git_run(tmp_path, tmp_path / "repo", path=str(outside))

    assert _external_urls(workunits) == _NO_LINKS


def _documentation_ops(workunits: List) -> List[Dict[str, Any]]:
    ops = []
    for wu in workunits:
        raw = wu.metadata
        if isinstance(raw, MetadataChangeProposalWrapper) or (
            getattr(raw, "aspectName", None) != "documentation"
        ):
            continue
        ops.extend(json.loads(raw.aspect.value)["patch"])
    return ops


def test_bound_table_gets_the_contract_description_attributed(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "    physicalName: t\n",
        "    physicalName: t\n    description: One row per order.\n",
    )
    src = _physical_first_source(tmp_path, body)
    [op] = _documentation_ops(list(src.get_workunits_internal()))

    assert op["op"] == "add"
    assert op["value"]["documentation"].startswith("One row per order.")
    assert (
        op["value"]["attribution"]["source"] == "urn:li:dataContract:test-contract-1/t"
    )
    # The same commit-independent detail as the contract's terms, so a new
    # commit alone rewrites no descriptions.
    assert op["value"]["attribution"]["sourceDetail"] == {
        "odcs.id": "test-contract-1",
        "odcs.file": "c.odcs.yaml",
        "odcs.version": "1.0.0",
    }


def test_descriptions_without_stateful_ingestion_say_they_stay(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace(
        "    physicalName: t\n",
        "    physicalName: t\n    description: One row per order.\n",
    )
    src = _physical_first_source(tmp_path, body)
    list(src.get_workunits_internal())

    assert src.report.physical_descriptions_written
    assert any(
        i.title == "ODCS glossary terms and descriptions are only removed with "
        "stateful ingestion"
        for i in src.report.infos
    )


def test_bound_table_without_a_description_clears_the_contracts_entry(
    tmp_path: pathlib.Path,
) -> None:
    src = _physical_first_source(tmp_path, _VALID_CONTRACT_BODY)
    [op] = _documentation_ops(list(src.get_workunits_internal()))

    assert op["op"] == "remove"
    assert "urn:li:dataContract:test-contract-1~1t" in op["path"]


@pytest.mark.parametrize(
    "url, expected",
    [
        (
            "https://ghp_token@github.com/acme/contracts",
            "https://github.com/acme/contracts",
        ),
        (
            "https://bucket.s3.amazonaws.com/c.odcs.yaml?X-Amz-Signature=abc#top",
            "https://bucket.s3.amazonaws.com/c.odcs.yaml",
        ),
        # Credentials with no host after them never come back.
        ("https://user:pw@/c.odcs.yaml", "https:///c.odcs.yaml"),
        # An `@` in a query is not userinfo: the host stays.
        ("https://host.example.com?x=@evil.example", "https://host.example.com"),
        ("acme/contracts", "acme/contracts"),
    ],
)
def test_public_urls_drop_userinfo_query_and_fragment(url: str, expected: str) -> None:
    assert odcs_source._public_url(url) == expected


def test_checkpoint_from_before_descriptions_reads_as_term_targets() -> None:
    state = ODCSTermCheckpointState.model_validate(
        {
            "targets": [
                {"entity_urn": _PHYSICAL_URN, "attribution": "urn:li:dataContract:c"}
            ]
        }
    )

    assert [target.aspect for target in state.targets] == ["glossaryTerms"]


# ---------------------------------------------------------------------------
# v3.2 `context` as the dataset's AI context
# ---------------------------------------------------------------------------

_CONTEXT_BODY = """\
apiVersion: v3.2.0
kind: DataContract
id: test-contract-1
version: 1.0.0
status: active
context:
  instructions: Use for revenue analysis.
  constraints:
    - constraint: Do not join without tenant_id.
  verifiedStatements:
    - question: How is revenue defined?
      answer: SUM(amount) of shipped orders.
servers:
  - server: prod-postgres
    type: postgres
    host: postgres.example.internal
    port: 5432
    database: appdb
    schema: public
schema:
  - name: t
    physicalName: t
    description: One row per order.
    context: Prefer the daily view.
    properties:
      - name: id
        logicalType: number
"""

_NO_CONTEXT_BODY = "\n".join(
    line
    for line in _CONTEXT_BODY.splitlines()
    if not line.startswith(("context:", "  instructions:", "    context:"))
    and "constraint" not in line
    and "verifiedStatements" not in line
    and "question:" not in line
    and "answer:" not in line
)

_CONTRACT_AI_CONTEXT = AiContextClass(
    instructions="Use for revenue analysis.\n\nPrefer the daily view.",
    customInstructions="- Do not join without tenant_id.",
    examples=["Q: How is revenue defined? A: SUM(amount) of shipped orders."],
)
_CONTEXT_ATTRIBUTION = "urn:li:dataContract:test-contract-1/t"
_CONTEXT_LOGICAL_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:odcs,test-contract-1.t,PROD)"
)
_PHYSICAL_AI_TARGET = TermTarget(
    entity_urn=_PHYSICAL_URN, attribution=_CONTEXT_ATTRIBUTION, aspect="aiContext"
)
_GUIDANCE = "**Guidance for AI and analysts:**"


def _ai_context_graph(
    existing: Optional[AiContextClass] = None,
    supported: bool = True,
    read_error: bool = False,
    probe_error: bool = False,
) -> MagicMock:
    """A graph whose tables exist, holding `existing` as every dataset's AI
    context, on a server that does or doesn't store AI context on datasets
    (or fails when asked)."""
    graph = _graph_with_table_contracts({})

    def answer(query: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        if "aiContext" in query and probe_error:
            raise RuntimeError("gms hiccup")
        if "aiContext" in query and not supported:
            raise _field_undefined(query)
        return {}

    def get_aspect(urn: str, cls: type) -> Any:
        if cls is not AiContextClass:
            return None
        if read_error:
            raise RuntimeError("gms hiccup")
        return AiContextClass.from_obj(existing.to_obj()) if existing else None

    def get_entities(entity_name: str, urns: List[str], aspects: List[str]) -> Any:
        if aspects == ["datasetKey"]:
            return {u: {"datasetKey": (None, None)} for u in urns}
        return {}

    graph.execute_graphql.side_effect = answer
    graph.get_aspect.side_effect = get_aspect
    graph.get_entities.side_effect = get_entities
    return graph


def _context_run(
    tmp_path: pathlib.Path,
    graph: Optional[Any],
    body: Union[str, List[str]] = _CONTEXT_BODY,
    bound: bool = True,
    previous: Optional[List[TermTarget]] = None,
) -> Tuple[ODCSSource, List]:
    """One run over `body` (several contracts, read in order, for a list);
    stateful when `previous` (the earlier run's targets) is given."""
    bodies = body if isinstance(body, list) else [body]
    files = [
        str(_write(tmp_path / f"c{n}.odcs.yaml", text)) for n, text in enumerate(bodies)
    ]
    config: Dict[str, Any] = {
        "path": files if isinstance(body, list) else files[0],
        "data_contract_urn": "id",
    }
    if bound:
        config["bind_to_physical_dataset"] = True
    if previous is not None:
        config["stateful_ingestion"] = {
            "enabled": True,
            "remove_stale_metadata": True,
        }
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    if graph is not None:
        ctx.graph = graph
    src = ODCSSource(config=ODCSSourceConfig.model_validate(config), ctx=ctx)
    if previous is None:
        return src, list(src.get_workunits_internal())

    def last_checkpoint(job_id: Any, state_class: Any) -> Any:
        if state_class is not ODCSTermCheckpointState:
            return None
        return Checkpoint(
            job_name=job_id,
            pipeline_name="odcs-test",
            run_id="earlier",
            state=ODCSTermCheckpointState(targets=previous),
        )

    with patch.object(
        src.state_provider, "get_last_checkpoint", side_effect=last_checkpoint
    ):
        workunits = list(src.get_workunits_internal())
    return src, workunits


def _dataset_ai_contexts(workunits: List) -> Dict[str, List[MetadataWorkUnit]]:
    found: Dict[str, List[MetadataWorkUnit]] = {}
    for wu in workunits:
        meta = wu.metadata
        if (
            isinstance(meta, MetadataChangeProposalWrapper)
            and isinstance(meta.aspect, AiContextClass)
            and guess_entity_type(meta.entityUrn or "") == "dataset"
        ):
            found.setdefault(meta.entityUrn or "", []).append(wu)
    return found


def _ai_context_of(wu: MetadataWorkUnit) -> AiContextClass:
    assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
    assert isinstance(wu.metadata.aspect, AiContextClass)
    return wu.metadata.aspect


def _unattributed(ai: AiContextClass) -> AiContextClass:
    copy = AiContextClass.from_obj(ai.to_obj())
    copy.attribution = None
    return copy


def _stated_by(ai: AiContextClass) -> Optional[str]:
    return ai.attribution.source if ai.attribution else None


def _ai_context_stated_by(source: str, **fields: Any) -> AiContextClass:
    return AiContextClass(
        **fields,
        attribution=MetadataAttributionClass(
            time=0, actor="urn:li:corpuser:datahub", source=source
        ),
    )


def _ai_context_a_person_edited(**fields: Any) -> AiContextClass:
    """As a person's edit leaves it: an actor and no source."""
    return AiContextClass(
        **fields,
        attribution=MetadataAttributionClass(time=0, actor="urn:li:corpuser:someone"),
    )


_RESTATED = {
    "another contract": lambda: _ai_context_stated_by(
        "urn:li:dataContract:other/t", instructions="Theirs."
    ),
    "a person": lambda: _ai_context_a_person_edited(instructions="Theirs."),
}


def _added_documentation(workunits: List) -> str:
    [op] = [op for op in _documentation_ops(workunits) if op["op"] == "add"]
    return op["value"]["documentation"]


def test_context_is_the_logical_datasets_ai_context(tmp_path: pathlib.Path) -> None:
    src, workunits = _context_run(tmp_path, _ai_context_graph(), bound=False)

    [wu] = _dataset_ai_contexts(workunits)[_CONTEXT_LOGICAL_URN]
    assert _unattributed(_ai_context_of(wu)) == _CONTRACT_AI_CONTEXT
    assert _stated_by(_ai_context_of(wu)) == _CONTEXT_ATTRIBUTION
    assert wu.is_primary_source
    [props] = _aspects_of(workunits, DatasetPropertiesClass)
    assert props.description == "One row per order."
    assert src.report.ai_context_written == 1
    assert src.report.ai_context_in_descriptions == 0


@pytest.mark.parametrize("graph", ["older server", "no server"])
def test_context_stays_in_the_description_without_dataset_ai_context(
    tmp_path: pathlib.Path, graph: str
) -> None:
    src, workunits = _context_run(
        tmp_path,
        _ai_context_graph(supported=False) if graph == "older server" else None,
        bound=False,
    )

    assert not _dataset_ai_contexts(workunits)
    [props] = _aspects_of(workunits, DatasetPropertiesClass)
    assert props.description is not None
    assert props.description.startswith("One row per order.\n\n" + _GUIDANCE)
    [note] = [
        i for i in src.report.infos if i.title == "ODCS context kept in descriptions"
    ]
    assert list(note.context) == [_CONTEXT_LOGICAL_URN]
    assert src.report.ai_context_in_descriptions == 1


def test_context_without_dataset_ai_context_needs_no_probe_or_note(
    tmp_path: pathlib.Path,
) -> None:
    # The run state says no earlier run wrote AI context, so none is looked up.
    graph = _ai_context_graph()
    src, workunits = _context_run(
        tmp_path, graph, body=_NO_CONTEXT_BODY, bound=False, previous=[]
    )

    assert not _dataset_ai_contexts(workunits)
    assert not any(
        "aiContext" in str(call.args[0]) for call in graph.execute_graphql.mock_calls
    )
    assert not any(
        i.title == "ODCS context kept in descriptions" for i in src.report.infos
    )


def test_a_tables_free_ai_context_takes_the_contract_context(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _context_run(tmp_path, _ai_context_graph(), previous=[])

    [wu] = _dataset_ai_contexts(workunits)[_PHYSICAL_URN]
    ai = _ai_context_of(wu)
    assert _unattributed(ai) == _CONTRACT_AI_CONTEXT
    # Stated by the contract, like its description entry.
    assert ai.attribution is not None
    assert ai.attribution.source == _CONTEXT_ATTRIBUTION
    assert ai.attribution.actor == "urn:li:corpuser:datahub"
    assert ai.attribution.sourceDetail
    # The table belongs to its own source, so stale removal must never touch it.
    assert not wu.is_primary_source
    assert _added_documentation(workunits) == "One row per order."
    assert _PHYSICAL_AI_TARGET in src._term_state.recorded_targets()
    assert src.report.ai_context_written == 1


def test_another_sources_synonyms_make_the_tables_ai_context_theirs(
    tmp_path: pathlib.Path,
) -> None:
    # One author per AI context: attributing it to the contract would claim
    # synonyms the contract never stated.
    graph = _ai_context_graph(AiContextClass(synonyms=["revenue"]))
    src, workunits = _context_run(tmp_path, graph)

    assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
    assert _GUIDANCE in _added_documentation(workunits)
    assert src.report.ai_context_conflicts == 1


def test_another_sources_ai_context_is_kept_and_the_context_goes_in_the_description(
    tmp_path: pathlib.Path,
) -> None:
    graph = _ai_context_graph(AiContextClass(instructions="Hand-written."))
    src, workunits = _context_run(tmp_path, graph, previous=[])

    assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
    assert _added_documentation(workunits).startswith(
        "One row per order.\n\n" + _GUIDANCE
    )
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Table already has AI context from another source"
    ]
    assert list(warning.context) == [
        f"entity={_PHYSICAL_URN} attribution={_CONTEXT_ATTRIBUTION} "
        "stated_by=unattributed"
    ]
    assert _PHYSICAL_AI_TARGET not in src._term_state.recorded_targets()
    assert src.report.ai_context_conflicts == 1


def test_the_contracts_earlier_ai_context_is_replaced(tmp_path: pathlib.Path) -> None:
    graph = _ai_context_graph(
        _ai_context_stated_by(
            _CONTEXT_ATTRIBUTION, instructions="Old guidance.", synonyms=["revenue"]
        )
    )
    src, workunits = _context_run(tmp_path, graph, previous=[_PHYSICAL_AI_TARGET])

    [wu] = _dataset_ai_contexts(workunits)[_PHYSICAL_URN]
    ai = _ai_context_of(wu)
    assert ai.instructions == _CONTRACT_AI_CONTEXT.instructions
    assert ai.synonyms == ["revenue"]
    assert _stated_by(ai) == _CONTEXT_ATTRIBUTION
    assert not src.report.ai_context_conflicts


def test_unattributed_ai_context_is_not_the_contracts_despite_the_state(
    tmp_path: pathlib.Path,
) -> None:
    # Every ODCS write of a table's AI context is attributed, so unattributed
    # context there was rewritten by someone else, even where the contract
    # wrote before.
    graph = _ai_context_graph(
        AiContextClass(instructions="Old guidance.", synonyms=["revenue"])
    )
    src, workunits = _context_run(tmp_path, graph, previous=[_PHYSICAL_AI_TARGET])

    assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
    assert _GUIDANCE in _added_documentation(workunits)
    assert _PHYSICAL_AI_TARGET not in src._term_state.recorded_targets()
    assert src.report.ai_context_conflicts == 1


def test_the_contracts_attributed_ai_context_is_replaced_without_state(
    tmp_path: pathlib.Path,
) -> None:
    # The attribution, not the run state, says the contract wrote it.
    graph = _ai_context_graph(
        _ai_context_stated_by(_CONTEXT_ATTRIBUTION, instructions="Old guidance.")
    )
    src, workunits = _context_run(tmp_path, graph)

    [wu] = _dataset_ai_contexts(workunits)[_PHYSICAL_URN]
    assert _unattributed(_ai_context_of(wu)) == _CONTRACT_AI_CONTEXT
    assert not src.report.ai_context_conflicts


@pytest.mark.parametrize("restated_by", list(_RESTATED))
def test_ai_context_restated_by_another_source_is_theirs_despite_the_state(
    tmp_path: pathlib.Path, restated_by: str
) -> None:
    graph = _ai_context_graph(_RESTATED[restated_by]())
    src, workunits = _context_run(tmp_path, graph, previous=[_PHYSICAL_AI_TARGET])

    assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
    assert _GUIDANCE in _added_documentation(workunits)
    assert src.report.ai_context_conflicts == 1


def test_ai_context_matching_the_contract_is_its_own_without_state(
    tmp_path: pathlib.Path,
) -> None:
    graph = _ai_context_graph(_CONTRACT_AI_CONTEXT)
    src, workunits = _context_run(tmp_path, graph)

    assert _PHYSICAL_URN in _dataset_ai_contexts(workunits)
    assert not src.report.ai_context_conflicts


def test_unreadable_ai_context_keeps_the_context_in_the_description(
    tmp_path: pathlib.Path,
) -> None:
    graph = _ai_context_graph(read_error=True)
    src, workunits = _context_run(tmp_path, graph, previous=[_PHYSICAL_AI_TARGET])

    assert not _dataset_ai_contexts(workunits)
    assert _GUIDANCE in _added_documentation(workunits)
    assert any(
        w.title == "Could not read a table's AI context; ODCS context kept in "
        "its description"
        for w in src.report.warnings
    )
    # Still on the table, so a later run can replace or clear it.
    assert _PHYSICAL_AI_TARGET in src._term_state.recorded_targets()
    assert src.report.ai_context_merge_skipped == 1


def test_a_bound_table_without_a_server_keeps_the_context_in_the_description(
    tmp_path: pathlib.Path,
) -> None:
    src, workunits = _context_run(tmp_path, None)

    assert not _dataset_ai_contexts(workunits)
    assert _GUIDANCE in _added_documentation(workunits)
    assert src.report.ai_context_in_descriptions == 1


def test_removing_the_context_clears_what_the_contract_wrote(
    tmp_path: pathlib.Path,
) -> None:
    graph = _ai_context_graph(
        _ai_context_stated_by(
            _CONTEXT_ATTRIBUTION, instructions="Old guidance.", synonyms=["revenue"]
        )
    )
    src, workunits = _context_run(
        tmp_path, graph, body=_NO_CONTEXT_BODY, previous=[_PHYSICAL_AI_TARGET]
    )

    [wu] = _dataset_ai_contexts(workunits)[_PHYSICAL_URN]
    assert _ai_context_of(wu) == AiContextClass(synonyms=["revenue"])
    assert not wu.is_primary_source
    assert any(i.title == "ODCS AI context cleared" for i in src.report.infos)
    assert _PHYSICAL_AI_TARGET not in src._term_state.recorded_targets()
    assert src.report.ai_context_cleared == 1


@pytest.mark.parametrize("bound", [True, False], ids=["context removed", "unbound"])
def test_unattributed_ai_context_is_not_cleared(
    tmp_path: pathlib.Path, bound: bool
) -> None:
    graph = _ai_context_graph(
        AiContextClass(instructions="Old guidance.", synonyms=["revenue"])
    )
    src, workunits = _context_run(
        tmp_path,
        graph,
        body=_NO_CONTEXT_BODY if bound else _CONTEXT_BODY,
        bound=bound,
        previous=[_PHYSICAL_AI_TARGET],
    )

    assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "ODCS AI context not cleared: it has no attribution now"
    ]
    assert list(warning.context) == [
        f"entity={_PHYSICAL_URN} attribution={_CONTEXT_ATTRIBUTION}"
    ]
    assert _PHYSICAL_AI_TARGET not in src._term_state.recorded_targets()
    assert src.report.ai_context_cleared == 0


def test_unbinding_a_table_clears_the_contracts_ai_context(
    tmp_path: pathlib.Path,
) -> None:
    graph = _ai_context_graph(
        _ai_context_stated_by(_CONTEXT_ATTRIBUTION, instructions="Old guidance.")
    )
    src, workunits = _context_run(
        tmp_path, graph, bound=False, previous=[_PHYSICAL_AI_TARGET]
    )

    [wu] = _dataset_ai_contexts(workunits)[_PHYSICAL_URN]
    assert _ai_context_of(wu) == AiContextClass()
    assert not wu.is_primary_source
    assert _PHYSICAL_AI_TARGET not in src._term_state.recorded_targets()
    assert src.report.ai_context_cleared == 1


@pytest.mark.parametrize("restated_by", list(_RESTATED))
def test_unbinding_leaves_ai_context_another_source_restated(
    tmp_path: pathlib.Path, restated_by: str
) -> None:
    graph = _ai_context_graph(_RESTATED[restated_by]())
    src, workunits = _context_run(
        tmp_path, graph, bound=False, previous=[_PHYSICAL_AI_TARGET]
    )

    assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
    assert src.report.ai_context_cleared == 0
    assert any(
        i.title == "ODCS AI context not cleared: another source states it now"
        for i in src.report.infos
    )
    assert _PHYSICAL_AI_TARGET not in src._term_state.recorded_targets()


def test_ai_context_that_cannot_be_read_to_clear_is_retried(
    tmp_path: pathlib.Path,
) -> None:
    graph = _ai_context_graph(read_error=True)
    src, workunits = _context_run(
        tmp_path, graph, bound=False, previous=[_PHYSICAL_AI_TARGET]
    )

    assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
    assert any(
        w.title == "Could not read AI context to clear it" for w in src.report.warnings
    )
    assert _PHYSICAL_AI_TARGET in src._term_state.recorded_targets()


def test_the_logical_datasets_ai_context_is_cleared_with_the_context(
    tmp_path: pathlib.Path,
) -> None:
    graph = _ai_context_graph()
    src, _ = _context_run(tmp_path, graph, bound=False, previous=[])
    [written] = [
        t for t in src._term_state.recorded_targets() if t.aspect == "aiContext"
    ]
    assert written.entity_urn == _CONTEXT_LOGICAL_URN

    graph = _ai_context_graph(
        _ai_context_stated_by(_CONTEXT_ATTRIBUTION, instructions="Old guidance.")
    )
    src, workunits = _context_run(
        tmp_path, graph, body=_NO_CONTEXT_BODY, bound=False, previous=[written]
    )

    [wu] = _dataset_ai_contexts(workunits)[_CONTEXT_LOGICAL_URN]
    assert _ai_context_of(wu) == AiContextClass()
    assert wu.is_primary_source
    assert written not in src._term_state.recorded_targets()


_OTHER_CONTEXT_ATTRIBUTION = "urn:li:dataContract:test-contract-0/t"
# A contract that wrote the same table before and has no context now.
_DROPPED_BODY = _NO_CONTEXT_BODY.replace("id: test-contract-1", "id: test-contract-0")


def _ai_contexts_in_order(workunits: List, entity: str) -> List[AiContextClass]:
    return [
        _ai_context_of(wu) for wu in _dataset_ai_contexts(workunits).get(entity, [])
    ]


def test_a_contract_dropping_its_context_keeps_what_another_wrote_this_run(
    tmp_path: pathlib.Path,
) -> None:
    # The contract with context writes the table first. The other contract's
    # read then still finds its own context there (the write hasn't landed);
    # clearing it after that write would erase it.
    reads = iter(
        [None, _ai_context_stated_by(_OTHER_CONTEXT_ATTRIBUTION, instructions="Old.")]
    )
    graph = _ai_context_graph()
    graph.get_aspect.side_effect = lambda urn, cls: (
        next(reads) if cls is AiContextClass else None
    )
    dropped_target = TermTarget(
        entity_urn=_PHYSICAL_URN,
        attribution=_OTHER_CONTEXT_ATTRIBUTION,
        aspect="aiContext",
    )
    src, workunits = _context_run(
        tmp_path, graph, body=[_CONTEXT_BODY, _DROPPED_BODY], previous=[dropped_target]
    )

    [written] = _ai_contexts_in_order(workunits, _PHYSICAL_URN)
    assert _stated_by(written) == _CONTEXT_ATTRIBUTION
    assert any(
        i.title == "ODCS AI context left to the contract that wrote it this run"
        for i in src.report.infos
    )
    assert dropped_target not in src._term_state.recorded_targets()
    assert src.report.ai_context_cleared == 0


def test_a_contract_writes_where_another_cleared_its_context_this_run(
    tmp_path: pathlib.Path,
) -> None:
    # The contract that dropped its context clears the table first; the other
    # contract then decides on the table as that clear leaves it, not as the
    # server shows it before the clear lands.
    graph = _ai_context_graph(
        _ai_context_stated_by(
            _OTHER_CONTEXT_ATTRIBUTION, instructions="Old.", synonyms=None
        )
    )
    dropped_target = TermTarget(
        entity_urn=_PHYSICAL_URN,
        attribution=_OTHER_CONTEXT_ATTRIBUTION,
        aspect="aiContext",
    )
    src, workunits = _context_run(
        tmp_path, graph, body=[_DROPPED_BODY, _CONTEXT_BODY], previous=[dropped_target]
    )

    cleared, written = _ai_contexts_in_order(workunits, _PHYSICAL_URN)
    assert cleared == AiContextClass()
    assert _unattributed(written) == _CONTRACT_AI_CONTEXT
    assert _stated_by(written) == _CONTEXT_ATTRIBUTION
    assert not src.report.ai_context_conflicts


def test_contracts_share_one_dataset_ai_context_probe(tmp_path: pathlib.Path) -> None:
    graph = _ai_context_graph()
    bodies = [
        _CONTEXT_BODY.replace("id: test-contract-1", f"id: test-contract-{n}")
        for n in (1, 2)
    ]
    src, workunits = _context_run(tmp_path, graph, body=bodies, bound=False)

    probes = [
        c for c in graph.execute_graphql.mock_calls if "aiContext" in str(c.args[0])
    ]
    assert len(probes) == 1
    assert src.report.ai_context_written == 2


def test_another_sources_synonyms_survive_context_dropped_and_restored(
    tmp_path: pathlib.Path,
) -> None:
    # Over three runs the contract gives context, drops it, then gives it
    # again; the table's AI context is another source's synonyms throughout,
    # so it is never written, and the context goes in and out of the
    # description.
    theirs = AiContextClass(synonyms=["revenue"])
    previous: List[TermTarget] = []
    for body, has_guidance in [
        (_CONTEXT_BODY, True),
        (_NO_CONTEXT_BODY, False),
        (_CONTEXT_BODY, True),
    ]:
        graph = _ai_context_graph(theirs)
        src, workunits = _context_run(tmp_path, graph, body=body, previous=previous)

        assert _PHYSICAL_URN not in _dataset_ai_contexts(workunits)
        added = [op for op in _documentation_ops(workunits) if op["op"] == "add"]
        assert (
            bool(added and _GUIDANCE in added[0]["value"]["documentation"])
            is has_guidance
        )
        assert theirs == AiContextClass(synonyms=["revenue"])
        previous = list(src._term_state.recorded_targets())
        assert _PHYSICAL_AI_TARGET not in previous


_WHERE_CONTEXT_GOES = pytest.mark.parametrize(
    "bound, entity",
    [(False, _CONTEXT_LOGICAL_URN), (True, _PHYSICAL_URN)],
    ids=["logical dataset", "bound table"],
)


@_WHERE_CONTEXT_GOES
def test_without_state_removing_the_context_clears_what_the_contract_wrote(
    tmp_path: pathlib.Path, bound: bool, entity: str
) -> None:
    # No run state says where the earlier run wrote it, so the attribution does.
    _, workunits = _context_run(tmp_path, _ai_context_graph(), bound=bound)
    [written] = _dataset_ai_contexts(workunits)[entity]

    graph = _ai_context_graph(_ai_context_of(written))
    src, workunits = _context_run(tmp_path, graph, body=_NO_CONTEXT_BODY, bound=bound)

    [wu] = _dataset_ai_contexts(workunits)[entity]
    assert _ai_context_of(wu) == AiContextClass()
    assert wu.is_primary_source is not bound
    [cleared] = [i for i in src.report.infos if i.title == "ODCS AI context cleared"]
    assert list(cleared.context) == [
        f"entity={entity} attribution={_CONTEXT_ATTRIBUTION}"
    ]
    assert src.report.ai_context_cleared == 1


@_WHERE_CONTEXT_GOES
def test_without_state_unreadable_state_still_clears_what_the_contract_wrote(
    tmp_path: pathlib.Path, bound: bool, entity: str
) -> None:
    graph = _ai_context_graph(
        _ai_context_stated_by(_CONTEXT_ATTRIBUTION, instructions="Old guidance.")
    )
    contract_file = _write(tmp_path / "c.odcs.yaml", _NO_CONTEXT_BODY)
    config: Dict[str, Any] = {
        "path": str(contract_file),
        "data_contract_urn": "id",
        "bind_to_physical_dataset": bound,
        "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
    }
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    ctx.graph = graph
    src = ODCSSource(config=ODCSSourceConfig.model_validate(config), ctx=ctx)
    with patch.object(
        src.state_provider,
        "get_last_checkpoint",
        side_effect=RuntimeError("gms hiccup"),
    ):
        workunits = _run_with_keeps(src)[0]

    [wu] = _dataset_ai_contexts(workunits)[entity]
    assert _ai_context_of(wu) == AiContextClass()
    assert src.report.ai_context_cleared == 1


_NOT_THE_CONTRACTS = {
    "no AI context": lambda: None,
    "another source's synonyms": lambda: AiContextClass(synonyms=["revenue"]),
    "unattributed": lambda: AiContextClass(instructions="Theirs."),
    **_RESTATED,
}


@_WHERE_CONTEXT_GOES
@pytest.mark.parametrize("existing", list(_NOT_THE_CONTRACTS))
def test_without_state_ai_context_not_attributed_to_the_contract_stays(
    tmp_path: pathlib.Path, bound: bool, entity: str, existing: str
) -> None:
    # Nothing shows the contract wrote it, so nothing is written, not even an
    # empty aspect, and the many entities it never wrote to aren't reported.
    graph = _ai_context_graph(_NOT_THE_CONTRACTS[existing]())
    src, workunits = _context_run(tmp_path, graph, body=_NO_CONTEXT_BODY, bound=bound)

    assert not _dataset_ai_contexts(workunits)
    assert not [i for i in src.report.infos if "AI context" in (i.title or "")]
    assert src.report.ai_context_cleared == 0


@_WHERE_CONTEXT_GOES
def test_without_state_ai_context_that_cannot_be_read_to_clear_is_reported(
    tmp_path: pathlib.Path, bound: bool, entity: str
) -> None:
    graph = _ai_context_graph(read_error=True)
    src, workunits = _context_run(tmp_path, graph, body=_NO_CONTEXT_BODY, bound=bound)

    assert not _dataset_ai_contexts(workunits)
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Could not read AI context to check whether to clear it"
    ]
    [context] = warning.context
    assert context.startswith(f"entity={entity} attribution={_CONTEXT_ATTRIBUTION}")
    assert src.report.ai_context_unread_to_clear == 1


def test_without_state_unreadable_ai_context_is_one_warning(
    tmp_path: pathlib.Path,
) -> None:
    # Most such tables never had the contract's context: one warning for all.
    bodies = [
        _NO_CONTEXT_BODY.replace("id: test-contract-1", f"id: test-contract-{n}")
        for n in (1, 2)
    ]
    graph = _ai_context_graph(read_error=True)
    src, _ = _context_run(tmp_path, graph, body=bodies, bound=False)

    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Could not read AI context to check whether to clear it"
    ]
    assert len(warning.context) == 2
    assert src.report.ai_context_unread_to_clear == 2


@pytest.mark.parametrize("graph", ["older server", "no server", "failed probe"])
def test_without_state_no_ai_context_is_read_where_the_server_has_none(
    tmp_path: pathlib.Path, graph: str
) -> None:
    server = {
        "older server": lambda: _ai_context_graph(supported=False),
        "no server": lambda: None,
        "failed probe": lambda: _ai_context_graph(probe_error=True),
    }[graph]()
    src, workunits = _context_run(tmp_path, server, body=_NO_CONTEXT_BODY)

    assert not _dataset_ai_contexts(workunits)
    if server is not None:
        assert not [
            c for c in server.get_aspect.mock_calls if c.args[1] is AiContextClass
        ]
    assert src.report.ai_context_cleared == 0


@_WHERE_CONTEXT_GOES
def test_ai_context_an_earlier_run_wrote_is_kept_when_the_server_cant_say(
    tmp_path: pathlib.Path, bound: bool, entity: str
) -> None:
    """A failed probe doesn't clear what an earlier run wrote: the context goes
    into the description, and the AI context stays until a run can check."""
    src, _ = _context_run(tmp_path, _ai_context_graph(), bound=bound, previous=[])
    [written] = [
        t for t in src._term_state.recorded_targets() if t.aspect == "aiContext"
    ]
    assert written.entity_urn == entity

    graph = _ai_context_graph(_CONTRACT_AI_CONTEXT, probe_error=True)
    src, workunits = _context_run(tmp_path, graph, bound=bound, previous=[written])

    assert not _dataset_ai_contexts(workunits)
    assert written in src._term_state.recorded_targets()
    if bound:
        assert _GUIDANCE in _added_documentation(workunits)
    else:
        [props] = _aspects_of(workunits, DatasetPropertiesClass)
        assert props.description is not None and _GUIDANCE in props.description
    assert any(
        w.title == "Could not read DataHub's dataset fields"
        for w in src.report.warnings
    )
    [left] = [i for i in src.report.infos if i.title == "ODCS AI context left as it is"]
    assert entity in str(left.context)
    assert src.report.ai_context_cleared == 0


def test_a_contract_that_lost_the_table_does_not_clear_the_new_writers_context(
    tmp_path: pathlib.Path,
) -> None:
    # Contract 2 wrote the table's AI context in an earlier run; the table now
    # has none, so contract 1 (read first) takes it. Contract 2 must not clear it.
    contracts = tmp_path / "contracts"
    _write(contracts / "a.odcs.yaml", _CONTEXT_BODY)
    _write(
        contracts / "b.odcs.yaml",
        _CONTEXT_BODY.replace("id: test-contract-1", "id: test-contract-2"),
    )
    second = TermTarget(
        entity_urn=_PHYSICAL_URN,
        attribution="urn:li:dataContract:test-contract-2/t",
        aspect="aiContext",
    )
    ctx = PipelineContext(run_id="test", pipeline_name="odcs-test")
    ctx.graph = _ai_context_graph()
    config = ODCSSourceConfig.model_validate(
        {
            "path": str(contracts),
            "data_contract_urn": "id",
            "bind_to_physical_dataset": True,
            "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
        }
    )
    src = ODCSSource(config=config, ctx=ctx)

    def last_checkpoint(job_id: Any, state_class: Any) -> Any:
        if state_class is not ODCSTermCheckpointState:
            return None
        return Checkpoint(
            job_name=job_id,
            pipeline_name="odcs-test",
            run_id="earlier",
            state=ODCSTermCheckpointState(targets=[second]),
        )

    with patch.object(
        src.state_provider, "get_last_checkpoint", side_effect=last_checkpoint
    ):
        workunits = list(src.get_workunits_internal())

    [wu] = _dataset_ai_contexts(workunits)[_PHYSICAL_URN]
    assert _stated_by(_ai_context_of(wu)) == _CONTEXT_ATTRIBUTION
    assert src.report.ai_context_cleared == 0
    assert any(
        i.title == "ODCS AI context left to the contract that wrote it this run"
        for i in src.report.infos
    )
    assert second not in src._term_state.recorded_targets()
    assert _PHYSICAL_AI_TARGET in src._term_state.recorded_targets()


def test_a_second_contract_on_a_table_keeps_its_context_in_its_description(
    tmp_path: pathlib.Path,
) -> None:
    contracts = tmp_path / "contracts"
    _write(contracts / "a.odcs.yaml", _CONTEXT_BODY)
    _write(
        contracts / "b.odcs.yaml",
        _CONTEXT_BODY.replace("id: test-contract-1", "id: test-contract-2"),
    )
    ctx = PipelineContext(run_id="test")
    ctx.graph = _ai_context_graph()
    config = ODCSSourceConfig.model_validate(
        {
            "path": str(contracts),
            "data_contract_urn": "id",
            "bind_to_physical_dataset": True,
        }
    )
    src = ODCSSource(config=config, ctx=ctx)
    workunits, _ = _run_with_keeps(src)

    assert len(_dataset_ai_contexts(workunits)[_PHYSICAL_URN]) == 1
    descriptions = [
        op["value"]["documentation"]
        for op in _documentation_ops(workunits)
        if op["op"] == "add"
    ]
    assert sorted(_GUIDANCE in d for d in descriptions) == [False, True]
    [warning] = [
        w
        for w in src.report.warnings
        if w.title == "Table already has AI context from another source"
    ]
    assert list(warning.context) == [
        f"entity={_PHYSICAL_URN} attribution=urn:li:dataContract:test-contract-2/t"
    ]


def test_a_source_that_runs_this_one_inside_its_own_gets_its_keeps(
    tmp_path: pathlib.Path,
) -> None:
    """Such a source turns this one's state off, as only one may hold the
    checkpoint, so a keep that isn't in the stream would be lost."""
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    graph = _graph_with_contracts(False, stage=_ARCHIVED)
    graph.execute_graphql.side_effect = RuntimeError("gms hiccup")
    src = _make_source(
        tmp_path,
        graph=graph,
        path=str(_write(tmp_path / "c.odcs.yaml", body)),
        data_contract_urn="id",
        verify_physical_urns_exist=False,
        stateful_ingestion={"enabled": False},
    )

    _, kept_urns = _run_with_keeps(src)

    assert "urn:li:dataContract:test-contract-1/t" in kept_urns


def test_a_source_that_runs_this_one_keeps_what_an_unreadable_contract_wrote(
    tmp_path: pathlib.Path,
) -> None:
    """Without its own checkpoint this source can't name the last run's urns, so
    it asks for every kind it writes, and leaves the outer source's others alone."""
    _write(tmp_path / "good.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(tmp_path / "bad.odcs.yaml", "kind: DataContract\nid: [unclosed\n")
    src = _make_source(
        tmp_path,
        graph=_graph_with_contracts(False),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
        verify_physical_urns_exist=False,
        stateful_ingestion={"enabled": False},
    )

    keeps = [
        wu
        for wu in src.get_workunits_internal()
        if isinstance(wu, StaleRemovalKeepPrevious)
    ]

    [keep] = keeps
    assert keep.where("urn:li:dataContract:from-bad-file/t")
    assert keep.where("urn:li:assertion:from-bad-file")
    assert keep.where("urn:li:tag:from-bad-file")
    assert keep.where("urn:li:dataset:(urn:li:dataPlatform:odcs,from-bad-file.t,PROD)")
    assert not keep.where(_PHYSICAL_URN)
    # The framework adds the terms its contracts refer to, as it does tags.
    assert keep.where("urn:li:glossaryTerm:from-bad-file")
    assert not keep.where("urn:li:container:from-outer-source")


@pytest.mark.parametrize(
    ("urn_mode", "bind"), [("id", True), ("id", False), ("entity", False)]
)
def test_everything_it_tracks_is_kept_when_a_contract_is_unreadable(
    tmp_path: pathlib.Path, urn_mode: str, bind: bool
) -> None:
    """A kind of entity written as primary but missing from the keep would be
    soft-deleted whenever a contract can't be read."""
    examples = pathlib.Path(__file__).parents[2] / "integration" / "odcs"
    src = _make_source(
        tmp_path,
        graph=_graph_with_contracts(False),
        path=str(examples / "*.odcs.yaml"),
        data_contract_urn=urn_mode,
        bind_to_physical_dataset=bind,
        verify_physical_urns_exist=False,
        stateful_ingestion={"enabled": False},
    )

    # Not get_workunits_internal(): the framework adds the referenced tags later.
    tracked = {wu.get_urn() for wu in src.get_workunits() if wu.is_primary_source}

    assert {guess_entity_type(urn) for urn in tracked} == {
        "dataset",
        "assertion",
        "dataContract",
        "tag",
    }
    assert [u for u in tracked if not odcs_source._may_be_written_by_odcs(u)] == []


def test_a_source_that_runs_this_one_is_told_no_contract_could_be_read(
    tmp_path: pathlib.Path,
) -> None:
    """This source can't see that an earlier run's entities are being kept, so it
    reports the failure whenever its own state is off."""
    _write(tmp_path / "bad.odcs.yaml", "kind: DataContract\nid: [unclosed\n")
    src = _make_source(
        tmp_path,
        graph=_graph_with_contracts(False),
        data_contract_urn="id",
        bind_to_physical_dataset=True,
        verify_physical_urns_exist=False,
        stateful_ingestion={"enabled": False},
    )

    _run_with_keeps(src)

    assert [f.title for f in src.report.failures] == ["No ODCS contract could be read"]


def _keeps_if_written_before(src: ODCSSource, urn: str) -> bool:
    return any(
        wu.where(urn)
        for wu in list(src.get_workunits_internal())
        if isinstance(wu, StaleRemovalKeepPrevious)
    )


_OTHER_CONTRACT = "urn:li:dataContract:other-contract/t"


def test_a_source_that_runs_this_one_keeps_retired_contracts_it_could_not_look_up(
    tmp_path: pathlib.Path,
) -> None:
    body = _VALID_CONTRACT_BODY.replace("status: active", "status: retired")
    graph = _graph_with_contracts(False)
    graph.get_entities.side_effect = RuntimeError("gms hiccup")

    def run(urn: str) -> bool:
        src = _make_source(
            tmp_path,
            graph=graph,
            path=str(_write(tmp_path / "c.odcs.yaml", body)),
            data_contract_urn="id",
            verify_physical_urns_exist=False,
            stateful_ingestion={"enabled": False},
        )
        return _keeps_if_written_before(src, urn)

    assert run("urn:li:dataContract:test-contract-1/t")
    assert not run(_OTHER_CONTRACT)


def test_a_source_that_runs_this_one_keeps_an_unwritten_contracts_old_key(
    tmp_path: pathlib.Path,
) -> None:
    def run(urn: str) -> bool:
        src = _bound_with_graph(
            tmp_path, _graph_with_table_contracts({_OTHER_CONTRACT: _live_contract()})
        )
        return _keeps_if_written_before(src, urn)

    # The table has another contract, so this one isn't written. Its entry's key
    # may have changed since an earlier run wrote it.
    assert run("urn:li:dataContract:test-contract-1/old-key")
    assert not run(_OTHER_CONTRACT)


def test_a_source_that_runs_this_one_keeps_a_contract_that_was_not_written(
    tmp_path: pathlib.Path,
) -> None:
    """DataHub doesn't link the contract to the table, for example because its
    entry moved there from another one, so only the outer source's last run can
    say whether it was written before."""
    _write(tmp_path / "a.odcs.yaml", _VALID_CONTRACT_BODY)
    _write(
        tmp_path / "b.odcs.yaml",
        _VALID_CONTRACT_BODY.replace("id: test-contract-1", "id: test-contract-2"),
    )

    def run(urn: str) -> bool:
        src = _make_source(
            tmp_path,
            graph=_graph_with_contracts(False),
            data_contract_urn="id",
            bind_to_physical_dataset=True,
            verify_physical_urns_exist=False,
            stateful_ingestion={"enabled": False},
        )
        return _keeps_if_written_before(src, urn)

    # Both are for one table, so only the first is written.
    assert run("urn:li:dataContract:test-contract-2/t")
    assert not run("urn:li:dataContract:test-contract-1/t")
    assert not run(_OTHER_CONTRACT)
