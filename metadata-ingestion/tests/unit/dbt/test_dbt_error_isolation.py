import json
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterator
from unittest.mock import MagicMock

import pytest

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.run.pipeline_config import PipelineConfig
from datahub.ingestion.source.dbt import dbt_common, dbt_core
from datahub.ingestion.source.dbt.dbt_common import (
    DBT_PLATFORM,
    DBTColumn,
    DBTExposure,
    DBTNode,
    DBTProject,
    DBTSourceReport,
)
from datahub.ingestion.source.dbt.dbt_core import (
    DBTCoreConfig,
    DBTCoreSource,
    extract_dbt_entities,
)
from datahub.ingestion.source.dbt.dbt_tests import (
    DBTFreshnessCriteria,
    DBTFreshnessInfo,
    DBTTest,
)
from tests.unit.dbt.test_helpers import (  # type: ignore[import-untyped]
    run_stateful_dbt_source,
    soft_deleted_urns,
)


def _make_source(target_platform: str = "postgres") -> DBTCoreSource:
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    ctx.graph = None
    return DBTCoreSource(
        DBTCoreConfig(
            manifest_path="temp/",
            catalog_path="temp/",
            target_platform=target_platform,
            enable_meta_mapping=False,
        ),
        ctx,
    )


def _make_sql_model_node(
    dbt_name: str,
    file_path: str,
    compiled_code: str = "select 1 as col1",
) -> DBTNode:
    return DBTNode(
        database="mydb",
        schema="myschema",
        name=dbt_name.rsplit(".", 1)[-1],
        alias=None,
        comment="",
        description="",
        language="sql",
        raw_code=compiled_code,
        dbt_adapter="postgres",
        dbt_name=dbt_name,
        dbt_file_path=file_path,
        dbt_package_name="mypackage",
        node_type="model",
        max_loaded_at=None,
        materialization="table",
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
        compiled_code=compiled_code,
    )


def _make_test_node(dbt_name: str, file_path: str, upstream_dbt_name: str) -> DBTNode:
    return DBTNode(
        database="mydb",
        schema="myschema",
        name=dbt_name.rsplit(".", 1)[-1],
        alias=None,
        comment="",
        description="",
        language=None,
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name=dbt_name,
        dbt_file_path=file_path,
        dbt_package_name="mypackage",
        node_type="test",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
        upstream_nodes=[upstream_dbt_name],
        test_info=DBTTest(
            qualified_test_name="not_null", column_name="col_a", kw_args={}
        ),
    )


def _make_source_node_with_freshness(dbt_name: str, file_path: str) -> DBTNode:
    return DBTNode(
        database="mydb",
        schema="myschema",
        name=dbt_name.rsplit(".", 1)[-1],
        alias=None,
        comment="",
        description="",
        language=None,
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name=dbt_name,
        dbt_file_path=file_path,
        dbt_package_name="mypackage",
        node_type="source",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
        freshness_info=DBTFreshnessInfo(
            invocation_id="run-1",
            status="pass",
            max_loaded_at=datetime(2024, 1, 1),
            snapshotted_at=datetime(2024, 1, 2),
            max_loaded_at_time_ago_in_s=3600.0,
            warn_after=DBTFreshnessCriteria(count=1, period="day"),
            error_after=None,
        ),
    )


def _make_exposure(unique_id: str, file_path: str) -> DBTExposure:
    return DBTExposure(
        name=unique_id.rsplit(".", 1)[-1],
        unique_id=unique_id,
        type="dashboard",
        dbt_file_path=file_path,
    )


def _valid_manifest_entity(name: str) -> Dict[str, Any]:
    return {
        "name": name,
        "database": "test_db",
        "schema": "test_schema",
        "resource_type": "model",
        "original_file_path": f"models/{name}.sql",
        "config": {"materialized": "table"},
        "description": "",
        "meta": {},
        "tags": [],
    }


@pytest.mark.parametrize(
    ("stage", "failure_title"),
    [
        ("parse", "Failed to parse dbt node"),
        ("parse_unknown_identity", "Failed to parse dbt node"),
        ("parse_unmatched_identity", "Failed to parse dbt node"),
        ("emit", "Failed to emit dbt-platform metadata"),
        ("test_assertion", "Failed to emit test-assertion metadata"),
        ("freshness", "Failed to emit freshness-assertion metadata"),
        ("exposure", "Failed to emit exposure metadata"),
    ],
)
def test_unreadable_model_is_kept_for_stale_removal(
    stage: str,
    failure_title: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mock_datahub_graph: MagicMock,
) -> None:
    model_stages = {
        "parse",
        "parse_unknown_identity",
        "parse_unmatched_identity",
        "emit",
    }
    unsafe_parse = stage in {"parse_unknown_identity", "parse_unmatched_identity"}
    assertion_node = _make_test_node(
        "test.project.unreadable", "tests/unreadable.sql", "model.project.healthy"
    )
    freshness_node = _make_source_node_with_freshness(
        "source.project.unreadable", "models/source.yml"
    )
    exposure = _make_exposure("exposure.project.unreadable", "models/exposure.yml")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "metadata": {"adapter_type": "postgres", "project_name": "project"},
                "nodes": {
                    f"model.project.{name}": _valid_manifest_entity(name)
                    for name in ("healthy", "unreadable", "removed")
                    if name != "unreadable" or stage in model_stages
                },
                "sources": {},
            }
        )
    )
    config = DBTCoreConfig(
        manifest_path=str(manifest),
        target_platform="postgres",
        enable_meta_mapping=False,
        write_semantics="OVERRIDE",
        stateful_ingestion={"enabled": True, "fail_safe_threshold": 100.0},
    )

    def new_source(run_id: str) -> DBTCoreSource:
        source = DBTCoreSource(
            config,
            PipelineContext(
                run_id=run_id, pipeline_name="dbt", graph=mock_datahub_graph
            ),
        )
        original_load_projects = source.load_projects

        def load_projects() -> Iterator[DBTProject]:
            for project in original_load_projects():
                if run_id != "third":
                    if stage == "test_assertion":
                        project = replace(
                            project, nodes=[*project.nodes, assertion_node]
                        )
                    elif stage == "freshness":
                        project = replace(
                            project, nodes=[*project.nodes, freshness_node]
                        )
                    elif stage == "exposure":
                        project = replace(project, exposures=[exposure])
                yield project

        monkeypatch.setattr(source, "load_projects", load_projects)
        return source

    first_source = new_source("first")
    _, previous = run_stateful_dbt_source(first_source, None)
    assert not first_source.report.failures
    healthy_urn = make_dataset_urn("dbt", "test_db.test_schema.healthy", "PROD")
    unreadable_urn = make_dataset_urn("dbt", "test_db.test_schema.unreadable", "PROD")
    removed_urn = make_dataset_urn("dbt", "test_db.test_schema.removed", "PROD")
    assert {healthy_urn, removed_urn} <= set(previous.state.urns)
    if stage not in model_stages:
        prefix = "urn:li:dashboard:" if stage == "exposure" else "urn:li:assertion:"
        [unreadable_urn] = [
            urn for urn in previous.state.urns if urn.startswith(prefix)
        ]
    assert unreadable_urn in previous.state.urns

    partial_manifest = json.loads(manifest.read_text())
    del partial_manifest["nodes"]["model.project.removed"]
    unreadable = partial_manifest["nodes"].get("model.project.unreadable")
    if stage == "parse_unknown_identity":
        del unreadable["schema"]
    elif stage == "parse_unmatched_identity":
        unreadable["alias"] = "new_name"
    manifest.write_text(json.dumps(partial_manifest))

    second_source = new_source("second")
    original_get_columns = dbt_core.get_columns
    original_generate_aspects = second_source._generate_base_dbt_aspects

    def fail_parsing(dbt_name: str, *args: Any, **kwargs: Any) -> Any:
        if dbt_name == "model.project.unreadable":
            raise ValueError("Malformed column metadata")
        return original_get_columns(dbt_name, *args, **kwargs)

    def fail_emission(node: DBTNode, *args: Any, **kwargs: Any) -> Any:
        if node.dbt_name == "model.project.unreadable":
            raise RuntimeError("Could not build dataset aspects")
        return original_generate_aspects(node, *args, **kwargs)

    def fail_read(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("Could not build metadata")

    with monkeypatch.context() as failure:
        fault = {
            "parse": (dbt_core, "get_columns", fail_parsing),
            "parse_unmatched_identity": (dbt_core, "get_columns", fail_parsing),
            "emit": (second_source, "_generate_base_dbt_aspects", fail_emission),
            "test_assertion": (dbt_common, "get_upstreams_for_test", fail_read),
            "freshness": (dbt_common, "make_assertion_from_freshness", fail_read),
            "exposure": (exposure, "meta", None),
        }.get(stage)
        if fault is not None:
            failure.setattr(*fault)
        workunits, checkpoint = run_stateful_dbt_source(second_source, previous)
    assert unreadable_urn in checkpoint.state.urns
    if unsafe_parse:
        assert not soft_deleted_urns(workunits)
        assert removed_urn in checkpoint.state.urns
        assert [failure.title for failure in second_source.report.failures] == [
            failure_title
        ]
    else:
        assert soft_deleted_urns(workunits) == {removed_urn}
        assert removed_urn not in checkpoint.state.urns
        assert not second_source.report.failures
        assert failure_title in {
            warning.title for warning in second_source.report.warnings
        }
    emitted_urns = {wu.get_urn() for wu in workunits}
    assert healthy_urn in emitted_urns
    assert unreadable_urn not in emitted_urns

    complete_manifest = json.loads(manifest.read_text())
    complete_manifest["nodes"].pop("model.project.unreadable", None)
    manifest.write_text(json.dumps(complete_manifest))
    third_source = new_source("third")
    workunits, _ = run_stateful_dbt_source(third_source, checkpoint)
    assert not third_source.report.failures
    third_run_deletions = {unreadable_urn}
    if unsafe_parse:
        third_run_deletions.add(removed_urn)
    if stage == "freshness":
        third_run_deletions.add(
            make_dataset_urn("dbt", "mydb.myschema.unreadable", "PROD")
        )
    assert soft_deleted_urns(workunits) == third_run_deletions


@pytest.mark.parametrize(
    ("node_fields", "config_fields", "multi_project"),
    [
        ({"alias": '"Aliased"'}, {}, False),
        ({"identifier": "Physical"}, {"use_identifiers": True}, False),
        ({}, {"convert_urns_to_lowercase": True}, False),
        ({}, {"platform_instance": "MyInstance", "env": "DEV"}, False),
        ({}, {"include_database_name": False}, False),
        ({"alias": "Aliased"}, {}, True),
    ],
    ids=[
        "alias",
        "identifier",
        "lowercase",
        "instance-and-env",
        "no-database",
        "multi-project",
    ],
)
def test_manifest_parse_failure_protects_the_emitted_dataset_urn(
    node_fields: Dict[str, Any],
    config_fields: Dict[str, Any],
    multi_project: bool,
    tmp_path: Path,
    mock_datahub_graph: MagicMock,
) -> None:
    manifest = tmp_path / "manifest.json"
    key = "model.Project.Logical"
    node = {**_valid_manifest_entity("Logical"), **node_fields}
    manifest_data = {
        "metadata": {"adapter_type": "postgres", "project_name": "Project"},
        "nodes": {
            key: node,
            "model.Project.control": _valid_manifest_entity("control"),
        },
        "sources": {},
    }
    manifest.write_text(json.dumps(manifest_data))
    if multi_project:
        (tmp_path / "other.json").write_text(
            json.dumps(
                {
                    **manifest_data,
                    "metadata": {"adapter_type": "postgres", "project_name": "Other"},
                    "nodes": {"model.Other.Logical": node},
                }
            )
        )
    config = DBTCoreConfig(
        manifest_path=str(tmp_path / "*.json") if multi_project else str(manifest),
        target_platform="postgres",
        write_semantics="OVERRIDE",
        enable_meta_mapping=False,
        stateful_ingestion={"enabled": True, "fail_safe_threshold": 100.0},
        **{"convert_urns_to_lowercase": False, **config_fields},
    )
    recipe = PipelineConfig.model_validate(
        {"source": {"type": "dbt", "config": config_fields}}
    )

    def new_source(run_id: str) -> DBTCoreSource:
        return DBTCoreSource(
            config,
            PipelineContext(
                run_id=run_id,
                pipeline_name="dbt",
                graph=mock_datahub_graph,
                pipeline_config=recipe,
            ),
        )

    first = new_source("first")
    [project] = [
        project
        for project in first.load_projects()
        if project.project_name == "Project"
    ]
    [parsed] = [node for node in project.nodes if node.dbt_name == key]
    parsed.convert_urns_to_lowercase = config.convert_urns_to_lowercase
    assert project.platform_instance == (
        "Project" if multi_project else config.platform_instance
    )
    expected_urn = parsed.get_urn(DBT_PLATFORM, config.env, project.platform_instance)
    _, previous = run_stateful_dbt_source(first, None)
    assert expected_urn in previous.state.urns

    del node["original_file_path"]
    manifest.write_text(json.dumps(manifest_data))

    first_read = new_source("first_read_with_error")
    _, first_read_checkpoint = run_stateful_dbt_source(first_read, None)
    assert not first_read.report.failures
    assert expected_urn not in first_read_checkpoint.state.urns
    assert any(
        w.title == "Failed to parse dbt node" for w in first_read.report.warnings
    )

    second = new_source("second")
    workunits, checkpoint = run_stateful_dbt_source(second, previous)
    assert not second.report.failures
    assert any(w.title == "Failed to parse dbt node" for w in second.report.warnings)
    assert expected_urn not in {wu.get_urn() for wu in workunits}
    assert expected_urn in checkpoint.state.urns


def test_infer_schemas_and_update_cll_isolates_node_failure(monkeypatch):
    """One node's CLL processing crashes; the other node is still processed and
    the failure is recorded with the failing node's name and file path."""
    source = _make_source()
    good = _make_sql_model_node("model.pkg.good_model", "models/good_model.sql")
    bad = _make_sql_model_node("model.pkg.bad_model", "models/bad_model.sql")
    all_nodes_map = {good.dbt_name: good, bad.dbt_name: bad}

    original_parse_cll = source._parse_cll

    def fake_parse_cll(node, cte_mapping, schema_resolver):
        if node.dbt_name == bad.dbt_name:
            raise RuntimeError("simulated sqlglot crash")
        return original_parse_cll(node, cte_mapping, schema_resolver)

    monkeypatch.setattr(source, "_parse_cll", fake_parse_cll)

    # Must not raise, even though one node's CLL processing crashes.
    source._infer_schemas_and_update_cll(all_nodes_map)

    assert source.report.node_cll_failures == 1
    assert not source.report.failures
    assert any(
        warning.title == "Failed to infer schema/lineage for model"
        for warning in source.report.warnings
    )
    # The good node was still processed (its CLL debug info got populated).
    assert good.cll_debug_info is not None

    [failure_entry] = source.report.node_cll_failures_list
    assert bad.dbt_name in failure_entry
    assert "models/bad_model.sql" in failure_entry


def test_infer_schemas_and_update_cll_all_nodes_failing_does_not_abort(monkeypatch):
    """Even if every node fails, the method completes without raising (no abort)."""
    source = _make_source()
    node_a = _make_sql_model_node("model.pkg.a", "models/a.sql")
    node_b = _make_sql_model_node("model.pkg.b", "models/b.sql")
    all_nodes_map = {node_a.dbt_name: node_a, node_b.dbt_name: node_b}

    def always_raise(node, cte_mapping, schema_resolver):
        raise RuntimeError("simulated crash")

    monkeypatch.setattr(source, "_parse_cll", always_raise)

    source._infer_schemas_and_update_cll(all_nodes_map)

    assert source.report.node_cll_failures == 2


def test_infer_schemas_and_update_cll_failure_preserves_existing_columns(monkeypatch):
    """A CLL-only failure degrades (keeps the node's already-known table-level
    columns) rather than dropping the node or clearing its schema."""
    source = _make_source()
    bad = _make_sql_model_node("model.pkg.bad_model", "models/bad_model.sql")
    bad.columns = [
        DBTColumn(name="col_a", comment="", description="", index=0, data_type="text")
    ]
    all_nodes_map = {bad.dbt_name: bad}

    def always_raise(node, cte_mapping, schema_resolver):
        raise RuntimeError("simulated crash")

    monkeypatch.setattr(source, "_parse_cll", always_raise)

    source._infer_schemas_and_update_cll(all_nodes_map)

    assert source.report.node_cll_failures == 1
    # Degraded, not dropped: the node keeps its pre-existing table-level columns.
    assert [c.name for c in bad.columns] == ["col_a"]


def test_infer_schemas_and_update_cll_downstream_node_still_processes_after_upstream_failure(
    monkeypatch,
):
    """Failure isolation must not corrupt topological-order processing: a node
    downstream of a node whose CLL processing failed is still processed."""
    source = _make_source()
    upstream = _make_sql_model_node("model.pkg.upstream", "models/upstream.sql")
    downstream = _make_sql_model_node(
        "model.pkg.downstream",
        "models/downstream.sql",
        compiled_code="select col1 from upstream",
    )
    downstream.upstream_nodes = [upstream.dbt_name]
    all_nodes_map = {upstream.dbt_name: upstream, downstream.dbt_name: downstream}

    original_parse_cll = source._parse_cll

    def fake_parse_cll(node, cte_mapping, schema_resolver):
        if node.dbt_name == upstream.dbt_name:
            raise RuntimeError("simulated crash")
        return original_parse_cll(node, cte_mapping, schema_resolver)

    monkeypatch.setattr(source, "_parse_cll", fake_parse_cll)

    source._infer_schemas_and_update_cll(all_nodes_map)

    assert source.report.node_cll_failures == 1
    [failure_entry] = source.report.node_cll_failures_list
    assert upstream.dbt_name in failure_entry

    # The downstream node was still processed despite its upstream's failure.
    assert downstream.cll_debug_info is not None


def test_extract_dbt_entities_isolates_malformed_node():
    """A malformed manifest node (missing required keys) is dropped, while
    other nodes are extracted normally and the failure is counted."""
    report = DBTSourceReport()
    manifest_entities = {
        "model.test.good_model": _valid_manifest_entity("good_model"),
        "model.test.bad_model": {
            "name": "bad_model",
            "resource_type": "model",
            "original_file_path": "models/bad_model.sql",
            "config": {"materialized": "table"},
            # Missing "database"/"schema" triggers a KeyError during extraction.
        },
    }

    nodes = extract_dbt_entities(
        all_manifest_entities=manifest_entities,
        all_catalog_entities=None,
        sources_results=[],
        manifest_adapter="postgres",
        use_identifiers=False,
        tag_prefix="dbt:",
        only_include_if_in_catalog=False,
        include_database_name=True,
        report=report,
    )

    assert [node.dbt_name for node in nodes] == ["model.test.good_model"]
    assert report.node_extraction_failures == 1

    [failure_entry] = report.node_extraction_failures_list
    assert "model.test.bad_model" in failure_entry
    assert "models/bad_model.sql" in failure_entry


def test_create_dbt_platform_mcps_isolates_node_emission_failure(monkeypatch):
    """One node's emission crashes; the other node's workunits are still
    produced and the failure is recorded with name + file path."""
    source = _make_source()
    good = _make_sql_model_node("model.pkg.good_model", "models/good_model.sql")
    bad = _make_sql_model_node("model.pkg.bad_model", "models/bad_model.sql")
    all_nodes_map = {good.dbt_name: good, bad.dbt_name: bad}

    original_generate_base_dbt_aspects = source._generate_base_dbt_aspects

    def fake_generate_base_dbt_aspects(node, *args, **kwargs):
        if node.dbt_name == bad.dbt_name:
            raise RuntimeError("simulated emission crash")
        return original_generate_base_dbt_aspects(node, *args, **kwargs)

    monkeypatch.setattr(
        source, "_generate_base_dbt_aspects", fake_generate_base_dbt_aspects
    )

    workunits = list(
        source.create_dbt_platform_mcps(
            dbt_nodes=[good, bad],
            all_nodes_map=all_nodes_map,
        )
    )

    good_urn = good.get_urn(
        DBT_PLATFORM, source.config.env, source.config.platform_instance
    )
    bad_urn = bad.get_urn(
        DBT_PLATFORM, source.config.env, source.config.platform_instance
    )
    emitted_urns = {wu.get_urn() for wu in workunits}

    assert good_urn in emitted_urns
    assert bad_urn not in emitted_urns
    assert source.report.node_emission_failures == 1

    [failure_entry] = source.report.node_emission_failures_list
    assert bad.dbt_name in failure_entry
    assert "models/bad_model.sql" in failure_entry


def test_create_dbt_platform_mcps_partial_emission_before_failure(monkeypatch):
    """Per the locked design, isolation does NOT buffer-and-rollback: if a
    node's failure occurs after some of its workunits were already yielded,
    those workunits stay in the output rather than being discarded."""
    source = _make_source()
    bad = _make_sql_model_node("model.pkg.bad_model", "models/bad_model.sql")

    def fake_merge_with_server_aspects(urn, aspects):
        # Fires after the DataPlatformInstance aspect (and any subtype/standalone
        # aspects) have already been yielded for this node, but before its
        # dataset aspects would be.
        raise RuntimeError("simulated crash after partial emission")

    monkeypatch.setattr(
        source, "_merge_with_server_aspects", fake_merge_with_server_aspects
    )

    workunits = list(
        source.create_dbt_platform_mcps(
            dbt_nodes=[bad],
            all_nodes_map={bad.dbt_name: bad},
        )
    )

    bad_urn = bad.get_urn(
        DBT_PLATFORM, source.config.env, source.config.platform_instance
    )
    assert workunits, "partial workunits from before the failure should survive"
    assert all(wu.get_urn() == bad_urn for wu in workunits)
    assert source.report.node_emission_failures == 1


def test_create_target_platform_mcps_isolates_node_emission_failure(monkeypatch):
    """One node's target-platform emission crashes; the other node's
    workunits are still produced and the failure is recorded."""
    source = _make_source()
    good = _make_sql_model_node("model.pkg.good_model", "models/good_model.sql")
    bad = _make_sql_model_node("model.pkg.bad_model", "models/bad_model.sql")

    original_create_query_entity_mcps = source._create_query_entity_mcps

    def fake_create_query_entity_mcps(node, node_datahub_urn):
        if node.dbt_name == bad.dbt_name:
            raise RuntimeError("simulated emission crash")
        return original_create_query_entity_mcps(node, node_datahub_urn)

    monkeypatch.setattr(
        source, "_create_query_entity_mcps", fake_create_query_entity_mcps
    )

    workunits = list(source.create_target_platform_mcps(dbt_nodes=[good, bad]))

    good_urn = good.get_urn(
        source.config.target_platform,
        source.config.env,
        source.config.target_platform_instance,
    )
    bad_urn = bad.get_urn(
        source.config.target_platform,
        source.config.env,
        source.config.target_platform_instance,
    )
    emitted_urns = {wu.get_urn() for wu in workunits}

    assert good_urn in emitted_urns
    assert bad_urn not in emitted_urns
    assert source.report.node_emission_failures == 1
    assert not source.report.failures
    assert any(
        warning.title == "Failed to emit target-platform metadata"
        for warning in source.report.warnings
    )

    [failure_entry] = source.report.node_emission_failures_list
    assert bad.dbt_name in failure_entry
    assert "models/bad_model.sql" in failure_entry


def test_create_test_entity_mcps_isolates_node_emission_failure(monkeypatch):
    """One test node's emission crashes; the other test node's assertion
    MCPs are still produced and the failure is recorded."""
    source = _make_source()
    upstream = _make_sql_model_node("model.pkg.upstream", "models/upstream.sql")
    good = _make_test_node(
        "test.pkg.good_test", "tests/good_test.sql", upstream.dbt_name
    )
    bad = _make_test_node("test.pkg.bad_test", "tests/bad_test.sql", upstream.dbt_name)
    all_nodes_map = {
        upstream.dbt_name: upstream,
        good.dbt_name: good,
        bad.dbt_name: bad,
    }

    original_get_upstreams_for_test = dbt_common.get_upstreams_for_test

    def fake_get_upstreams_for_test(
        test_node, all_nodes_map, platform_instance, environment
    ):
        if test_node.dbt_name == bad.dbt_name:
            raise RuntimeError("simulated emission crash")
        return original_get_upstreams_for_test(
            test_node=test_node,
            all_nodes_map=all_nodes_map,
            platform_instance=platform_instance,
            environment=environment,
        )

    monkeypatch.setattr(
        dbt_common, "get_upstreams_for_test", fake_get_upstreams_for_test
    )

    mcps = list(
        source.create_test_entity_mcps(
            test_nodes=[good, bad],
            all_nodes_map=all_nodes_map,
        )
    )

    assert mcps, "good test's assertion MCPs should still be produced"
    assert source.report.node_emission_failures == 1

    [failure_entry] = source.report.node_emission_failures_list
    assert bad.dbt_name in failure_entry
    assert "tests/bad_test.sql" in failure_entry


def test_create_freshness_assertion_mcps_isolates_node_emission_failure(monkeypatch):
    """One source node's freshness-assertion emission crashes; the other
    source node's MCPs are still produced and the failure is recorded."""
    source = _make_source()
    good = _make_source_node_with_freshness(
        "source.pkg.good_source", "models/good_source.yml"
    )
    bad = _make_source_node_with_freshness(
        "source.pkg.bad_source", "models/bad_source.yml"
    )

    original_make_assertion_from_freshness = dbt_common.make_assertion_from_freshness

    def fake_make_assertion_from_freshness(
        extra_custom_props, node, assertion_urn, upstream_urn
    ):
        if node.dbt_name == bad.dbt_name:
            raise RuntimeError("simulated crash")
        return original_make_assertion_from_freshness(
            extra_custom_props, node, assertion_urn, upstream_urn
        )

    monkeypatch.setattr(
        dbt_common,
        "make_assertion_from_freshness",
        fake_make_assertion_from_freshness,
    )

    mcps = list(source.create_freshness_assertion_mcps([good, bad]))

    assert mcps, "good source's freshness assertion MCPs should still be produced"
    assert source.report.node_emission_failures == 1

    [failure_entry] = source.report.node_emission_failures_list
    assert bad.dbt_name in failure_entry
    assert "models/bad_source.yml" in failure_entry


def test_create_exposure_mcps_isolates_node_emission_failure(monkeypatch):
    """One exposure's emission crashes; the other exposure's MCPs are still
    produced and the failure is recorded with its unique_id and file path."""
    source = _make_source()
    good = _make_exposure("exposure.pkg.good_exposure", "models/good_exposure.yml")
    bad = _make_exposure("exposure.pkg.bad_exposure", "models/bad_exposure.yml")

    original_get_urn = DBTExposure.get_urn

    def fake_get_urn(self, platform_instance=None):
        if self.unique_id == bad.unique_id:
            raise RuntimeError("simulated crash")
        return original_get_urn(self, platform_instance=platform_instance)

    monkeypatch.setattr(DBTExposure, "get_urn", fake_get_urn)

    mcps = list(source.create_exposure_mcps([good, bad], all_nodes_map={}))

    assert mcps, "good exposure's MCPs should still be produced"
    assert source.report.node_emission_failures == 1

    [failure_entry] = source.report.node_emission_failures_list
    assert bad.unique_id in failure_entry
    assert "models/bad_exposure.yml" in failure_entry


def test_contract_emission_failure_fails_the_run_and_deletes_nothing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mock_datahub_graph: MagicMock,
) -> None:
    contracted = _valid_manifest_entity("contracted")
    contracted["config"] = {"materialized": "table", "contract": {"enforced": True}}
    contracted["columns"] = {
        "id": {"name": "id", "data_type": "integer", "description": ""}
    }
    manifest = tmp_path / "manifest.json"
    nodes = {
        "model.project.healthy": _valid_manifest_entity("healthy"),
        "model.project.contracted": contracted,
        "model.project.removed": _valid_manifest_entity("removed"),
    }
    manifest.write_text(
        json.dumps(
            {
                "metadata": {"adapter_type": "postgres", "project_name": "project"},
                "nodes": nodes,
                "sources": {},
            }
        )
    )
    config = DBTCoreConfig(
        manifest_path=str(manifest),
        target_platform="postgres",
        enable_meta_mapping=False,
        write_semantics="OVERRIDE",
        ingest_contracts=True,
        stateful_ingestion={"enabled": True, "fail_safe_threshold": 100.0},
    )

    def new_source(run_id: str) -> DBTCoreSource:
        return DBTCoreSource(
            config,
            PipelineContext(
                run_id=run_id, pipeline_name="dbt", graph=mock_datahub_graph
            ),
        )

    first_source = new_source("first")
    _, previous = run_stateful_dbt_source(first_source, None)
    assert not first_source.report.failures
    removed_urn = make_dataset_urn("dbt", "test_db.test_schema.removed", "PROD")
    assert removed_urn in previous.state.urns

    del nodes["model.project.removed"]
    manifest.write_text(
        json.dumps(
            {
                "metadata": {"adapter_type": "postgres", "project_name": "project"},
                "nodes": nodes,
                "sources": {},
            }
        )
    )
    second_source = new_source("second")

    def fail_contract(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("Could not build contract assertions")

    monkeypatch.setattr(
        second_source, "_create_contract_assertions_for_node", fail_contract
    )
    workunits, checkpoint = run_stateful_dbt_source(second_source, previous)

    # Constraint-assertion URNs can't be matched to the previous run, so the
    # run fails and stale removal is held back for the whole run.
    assert [failure.title for failure in second_source.report.failures] == [
        "Failed to emit dbt contract assertions"
    ]
    assert not soft_deleted_urns(workunits)
    assert removed_urn in checkpoint.state.urns


def test_malformed_schema_field_urn_in_checkpoint_is_skipped() -> None:
    source = _make_source()
    dataset_urn = make_dataset_urn("dbt", "test_db.test_schema.model", "PROD")
    field_urn = f"urn:li:schemaField:({dataset_urn},id)"
    source.__dict__["_previous_urns"] = {
        dataset_urn,
        field_urn,
        "urn:li:schemaField:(not-a-dataset-urn",
    }

    assert source._previous_schema_fields == {dataset_urn: [field_urn]}
