import dataclasses
import json
import pathlib
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple, TypedDict, Union
from unittest import mock

import pytest
from pydantic import ValidationError

from datahub.emitter import mce_builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.dbt import dbt_cloud
from datahub.ingestion.source.dbt.dbt_artifacts import load_file_as_json
from datahub.ingestion.source.dbt.dbt_cloud import DBTCloudConfig, DBTCloudSource
from datahub.ingestion.source.dbt.dbt_common import (
    DBTColumn,
    DBTEntitiesEnabled,
    DBTExposure,
    DBTNode,
    DBTSourceReport,
    EmitDirective,
    NullTypeClass,
    convert_semantic_model_fields_to_columns,
    get_column_type,
    parse_semantic_model,
    parse_semantic_view_cll,
)
from datahub.ingestion.source.dbt.dbt_core import (
    DBTCoreConfig,
    DBTCoreSource,
    extract_dbt_entities,
    extract_dbt_exposures,
    extract_semantic_models,
    load_run_results,
    parse_dbt_timestamp,
)
from datahub.ingestion.source.dbt.dbt_tests import (
    DBTFreshnessCriteria,
    DBTFreshnessInfo,
    DBTTest,
    DBTTestResult,
    ExistingAssertionNote,
    is_custom_test_name,
    make_assertion_from_freshness,
    make_assertion_from_test,
    make_assertion_note_from_test,
    make_assertion_result_from_freshness,
    make_assertion_result_from_test,
    parse_freshness_criteria,
    select_test_results_to_emit,
)
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionNoteClass,
    AssertionResultSeverityClass,
    AssertionResultTypeClass,
    AssertionRunEventClass,
    AssertionSourceTypeClass,
    AssertionStdAggregationClass,
    AssertionStdOperatorClass,
    AssertionTypeClass,
    AuditStampClass,
    CustomAssertionInfoClass,
    DashboardInfoClass,
    DatasetAssertionScopeClass,
    DatasetProfileClass,
    GlobalTagsClass,
    GlossaryTermsClass,
    OwnerClass,
    OwnershipClass,
    OwnershipSourceClass,
    OwnershipSourceTypeClass,
    OwnershipTypeClass,
    SchemaMetadataClass,
    StructuredPropertiesClass,
    StructuredPropertyValueAssignmentClass,
    SubTypesClass,
    SystemMetadataClass,
)
from datahub.testing.doctest import assert_doctest
from datahub.utilities.mapping import Constants, OperationProcessor
from tests.unit.dbt.test_helpers import (  # type: ignore[import-untyped]
    create_mock_dbt_node,
    make_freshness_info,
)


def create_owners_list_from_urn_list(
    owner_urns: List[str], source_type: str
) -> List[OwnerClass]:
    ownership_source_type: Union[None, OwnershipSourceClass] = None
    if source_type:
        ownership_source_type = OwnershipSourceClass(type=source_type)
    owners_list = [
        OwnerClass(
            owner=owner_urn,
            type=OwnershipTypeClass.DATAOWNER,
            source=ownership_source_type,
        )
        for owner_urn in owner_urns
    ]
    return owners_list


def create_mocked_dbt_source() -> DBTCoreSource:
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    graph = mock.MagicMock()
    graph.get_ownership.return_value = mce_builder.make_ownership_aspect_from_urn_list(
        ["urn:li:corpuser:test_user"], "AUDIT"
    )
    graph.get_glossary_terms.return_value = (
        mce_builder.make_glossary_terms_aspect_from_urn_list(
            ["urn:li:glossaryTerm:old", "urn:li:glossaryTerm:old2"]
        )
    )
    graph.get_tags.return_value = mce_builder.make_global_tag_aspect_with_tag_list(
        ["non_dbt_existing", "dbt:existing"]
    )
    ctx.graph = graph
    return DBTCoreSource(DBTCoreConfig(**create_base_dbt_config()), ctx)


def create_base_dbt_config() -> Dict:
    return dict(
        {
            "manifest_path": "temp/",
            "catalog_path": "temp/",
            "sources_path": "temp/",
            "target_platform": "postgres",
            "enable_meta_mapping": False,
        },
    )


def _make_sql_model_node(
    *,
    compiled_code: Optional[str] = "select 1 as id",
) -> DBTNode:
    return DBTNode(
        database="test_db",
        schema="test_schema",
        name="my_model",
        alias=None,
        comment="",
        description="",
        language="sql",
        raw_code="select 1 as id",
        dbt_adapter="postgres",
        dbt_name="model.package.my_model",
        dbt_file_path="models/my_model.sql",
        dbt_package_name="package",
        node_type="model",
        max_loaded_at=None,
        materialization="table",
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
        compiled_code=compiled_code,
    )


def test_create_view_properties_includes_compiled_code() -> None:
    source = create_mocked_dbt_source()
    aspect = source._create_view_properties_aspect(_make_sql_model_node())

    assert aspect is not None
    assert aspect.viewLogic == "select 1 as id"
    assert aspect.formattedViewLogic is not None
    assert "select" in aspect.formattedViewLogic.lower()
    assert aspect.materialized is True


def test_create_view_properties_skips_compiled_code_when_missing() -> None:
    source = create_mocked_dbt_source()
    aspect = source._create_view_properties_aspect(
        _make_sql_model_node(compiled_code=None)
    )

    assert aspect is not None
    assert aspect.viewLogic == "select 1 as id"
    assert aspect.formattedViewLogic is None


def test_create_view_properties_respects_include_compiled_code_false() -> None:
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig(
        **{
            **create_base_dbt_config(),
            "include_compiled_code": False,
        }
    )
    source = DBTCoreSource(config, ctx)
    aspect = source._create_view_properties_aspect(_make_sql_model_node())

    assert aspect is not None
    assert aspect.viewLogic == "select 1 as id"
    assert aspect.formattedViewLogic is None


def test_dbt_source_patching_no_new():
    source = create_mocked_dbt_source()

    # verifying when there are no new owners to be added
    assert source.ctx.graph
    transformed_owner_list = source.get_transformed_owners_by_source_type(
        [], "urn:li:dataset:dummy", "SERVICE"
    )
    assert len(transformed_owner_list) == 1


def test_dbt_source_patching_no_conflict():
    # verifying when new owners to be added do not conflict with existing source types
    source = create_mocked_dbt_source()
    new_owner_urns = ["urn:li:corpuser:new_test"]
    new_owners_list = create_owners_list_from_urn_list(new_owner_urns, "SERVICE")
    transformed_owner_list = source.get_transformed_owners_by_source_type(
        new_owners_list, "urn:li:dataset:dummy", "DATABASE"
    )
    assert len(transformed_owner_list) == 2
    owner_set = {"urn:li:corpuser:test_user", "urn:li:corpuser:new_test"}
    for single_owner in transformed_owner_list:
        assert single_owner.owner in owner_set
        assert single_owner.source and single_owner.source.type in {
            OwnershipSourceTypeClass.AUDIT,
            OwnershipSourceTypeClass.SERVICE,
        }


def test_dbt_source_patching_with_conflict():
    # verifying when new owner overrides existing owner
    source = create_mocked_dbt_source()
    new_owner_urns = ["urn:li:corpuser:new_test", "urn:li:corpuser:new_test2"]
    new_owners_list = create_owners_list_from_urn_list(new_owner_urns, "AUDIT")
    transformed_owner_list = source.get_transformed_owners_by_source_type(
        new_owners_list, "urn:li:dataset:dummy", "AUDIT"
    )
    assert len(transformed_owner_list) == 2
    expected_owner_set = {"urn:li:corpuser:new_test", "urn:li:corpuser:new_test2"}
    for single_owner in transformed_owner_list:
        assert single_owner.owner in expected_owner_set
        assert (
            single_owner.source
            and single_owner.source.type == OwnershipSourceTypeClass.AUDIT
        )


def test_dbt_source_patching_with_null_source_type_in_existing_owner_preserves_them():
    source = create_mocked_dbt_source()
    graph = mock.MagicMock()
    graph.get_ownership.return_value = mce_builder.make_ownership_aspect_from_urn_list(
        ["urn:li:corpuser:existing_test_user"], None
    )
    source.ctx.graph = graph
    new_owner_urns = ["urn:li:corpuser:new_test", "urn:li:corpuser:new_test2"]
    new_owners_list = create_owners_list_from_urn_list(new_owner_urns, "AUDIT")
    transformed_owner_list = source.get_transformed_owners_by_source_type(
        new_owners_list, "urn:li:dataset:dummy", "AUDIT"
    )
    assert len(transformed_owner_list) == 3
    transformed_urns = {o.owner for o in transformed_owner_list}
    assert "urn:li:corpuser:existing_test_user" in transformed_urns
    assert "urn:li:corpuser:new_test" in transformed_urns
    assert "urn:li:corpuser:new_test2" in transformed_urns


def test_dbt_source_patching_preserves_manually_added_owners_without_source():
    source = create_mocked_dbt_source()
    graph = mock.MagicMock()

    dbt_owner = OwnerClass(
        owner="urn:li:corpuser:dbt_defined_owner",
        type=OwnershipTypeClass.DATAOWNER,
        source=OwnershipSourceClass(type=OwnershipSourceTypeClass.SOURCE_CONTROL),
    )
    api_added_owner = OwnerClass(
        owner="urn:li:corpGroup:team_data_infra",
        type=OwnershipTypeClass.DATAOWNER,
        source=None,
    )
    graph.get_ownership.return_value = OwnershipClass(
        owners=[dbt_owner, api_added_owner]
    )
    source.ctx.graph = graph

    new_owners = [
        OwnerClass(
            owner="urn:li:corpuser:dbt_defined_owner",
            type=OwnershipTypeClass.DATAOWNER,
            source=OwnershipSourceClass(type=OwnershipSourceTypeClass.SOURCE_CONTROL),
        )
    ]

    transformed = source.get_transformed_owners_by_source_type(
        new_owners,
        "urn:li:dataset:dummy",
        str(OwnershipSourceTypeClass.SOURCE_CONTROL),
    )

    transformed_urns = {o.owner for o in transformed}
    assert "urn:li:corpGroup:team_data_infra" in transformed_urns
    assert "urn:li:corpuser:dbt_defined_owner" in transformed_urns
    assert len(transformed) == 2


def test_dbt_source_patching_tags():
    # two existing tags out of which one as a prefix that we want to filter on.
    # two new tags out of which one has a prefix we are filtering on existing tags, so this tag will
    # override the existing one with the same prefix.
    source = create_mocked_dbt_source()
    new_tag_aspect = mce_builder.make_global_tag_aspect_with_tag_list(
        ["new_non_dbt", "dbt:new_dbt"]
    )
    transformed_tags = source.get_transformed_tags_by_prefix(
        new_tag_aspect.tags, "urn:li:dataset:dummy", "dbt:"
    )
    expected_tags = {
        "urn:li:tag:new_non_dbt",
        "urn:li:tag:non_dbt_existing",
        "urn:li:tag:dbt:new_dbt",
    }
    assert len(transformed_tags) == 3
    for transformed_tag in transformed_tags:
        assert transformed_tag.tag in expected_tags


def test_dbt_source_patching_terms():
    # existing terms and new terms have two terms each and one common. After deduping we should only get 3 unique terms
    source = create_mocked_dbt_source()
    new_terms = mce_builder.make_glossary_terms_aspect_from_urn_list(
        ["urn:li:glossaryTerm:old", "urn:li:glossaryTerm:new"]
    )
    transformed_terms = source.get_transformed_terms(
        new_terms.terms, "urn:li:dataset:dummy"
    )
    expected_terms = {
        "urn:li:glossaryTerm:old",
        "urn:li:glossaryTerm:old2",
        "urn:li:glossaryTerm:new",
    }
    assert len(transformed_terms) == 3
    for transformed_term in transformed_terms:
        assert transformed_term.urn in expected_terms


def test_dbt_entity_emission_configuration():
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "entities_enabled": {"models": "Only", "seeds": "Only"},
    }
    with pytest.raises(
        ValidationError,
        match="Cannot have more than 1 type of entity emission set to ONLY",
    ):
        DBTCoreConfig.model_validate(config_dict)

    # valid config
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "entities_enabled": {"models": "Yes", "seeds": "Only"},
    }
    DBTCoreConfig.model_validate(config_dict)


def test_dbt_config_skip_sources_in_lineage():
    with pytest.raises(
        ValidationError,
        match="skip_sources_in_lineage.*entities_enabled.sources.*set to NO",
    ):
        config_dict = {
            "manifest_path": "dummy_path",
            "catalog_path": "dummy_path",
            "target_platform": "dummy_platform",
            "skip_sources_in_lineage": True,
        }
        config = DBTCoreConfig.model_validate(config_dict)

    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "skip_sources_in_lineage": True,
        "entities_enabled": {"sources": "NO"},
    }
    config = DBTCoreConfig.model_validate(config_dict)
    assert config.skip_sources_in_lineage is True


def test_dbt_config_prefer_sql_parser_lineage():
    with pytest.raises(
        ValidationError,
        match="prefer_sql_parser_lineage.*requires.*skip_sources_in_lineage",
    ):
        config_dict = {
            "manifest_path": "dummy_path",
            "catalog_path": "dummy_path",
            "target_platform": "dummy_platform",
            "prefer_sql_parser_lineage": True,
        }
        config = DBTCoreConfig.model_validate(config_dict)

    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "skip_sources_in_lineage": True,
        "prefer_sql_parser_lineage": True,
    }
    config = DBTCoreConfig.model_validate(config_dict)
    assert config.skip_sources_in_lineage is True
    assert config.prefer_sql_parser_lineage is True


def test_dbt_prefer_sql_parser_lineage_no_self_reference():
    ctx = PipelineContext(run_id="test-run-id")
    config = DBTCoreConfig.model_validate(
        {
            **create_base_dbt_config(),
            "skip_sources_in_lineage": True,
            "prefer_sql_parser_lineage": True,
        }
    )
    source: DBTCoreSource = DBTCoreSource(config, ctx)
    all_nodes_map = {
        "model1": DBTNode(
            name="model1",
            database=None,
            schema=None,
            alias=None,
            comment="",
            description="",
            language="sql",
            raw_code=None,
            dbt_adapter="postgres",
            dbt_name="model1",
            dbt_file_path=None,
            dbt_package_name=None,
            node_type="model",
            materialization="table",
            max_loaded_at=None,
            catalog_type=None,
            missing_from_catalog=False,
            owner=None,
            compiled_code="SELECT d FROM results WHERE d > (SELECT MAX(d) FROM model1)",
        ),
    }
    source._infer_schemas_and_update_cll(all_nodes_map)
    upstream_lineage = source._create_lineage_aspect_for_dbt_node(
        all_nodes_map["model1"], all_nodes_map
    )
    assert upstream_lineage is not None
    assert len(upstream_lineage.upstreams) == 1


def test_dbt_cll_skip_python_model() -> None:
    ctx = PipelineContext(run_id="test-run-id")
    config = DBTCoreConfig.model_validate(create_base_dbt_config())
    source: DBTCoreSource = DBTCoreSource(config, ctx)
    all_nodes_map = {
        "model1": DBTNode(
            name="model1",
            database=None,
            schema=None,
            alias=None,
            comment="",
            description="",
            language="python",
            raw_code=None,
            dbt_adapter="postgres",
            dbt_name="model1",
            dbt_file_path=None,
            dbt_package_name=None,
            node_type="model",
            materialization="table",
            max_loaded_at=None,
            catalog_type=None,
            missing_from_catalog=False,
            owner=None,
            compiled_code="import pandas as pd\n# Other processing here...",
        ),
    }
    source._infer_schemas_and_update_cll(all_nodes_map)
    assert len(source.report.sql_parser_skipped_non_sql_model) == 1

    # TODO: Also test that table-level lineage is still created.


def test_dbt_s3_config():
    # test missing aws config
    config_dict: dict = {
        "manifest_path": "s3://dummy_path",
        "catalog_path": "s3://dummy_path",
        "target_platform": "dummy_platform",
    }
    with pytest.raises(ValidationError, match="provide aws_connection"):
        DBTCoreConfig.model_validate(config_dict)

    # valid config
    config_dict = {
        "manifest_path": "s3://dummy_path",
        "catalog_path": "s3://dummy_path",
        "target_platform": "dummy_platform",
        "aws_connection": {},
    }
    DBTCoreConfig.model_validate(config_dict)


def test_default_convert_column_urns_to_lowercase():
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "entities_enabled": {"models": "Yes", "seeds": "Only"},
    }

    config = DBTCoreConfig.model_validate({**config_dict})
    assert config.convert_column_urns_to_lowercase is False

    config = DBTCoreConfig.model_validate(
        {**config_dict, "target_platform": "snowflake"}
    )
    assert config.convert_column_urns_to_lowercase is True

    # Check that we respect the user's setting if provided.
    config = DBTCoreConfig.model_validate(
        {
            **config_dict,
            "convert_column_urns_to_lowercase": False,
            "target_platform": "snowflake",
        }
    )
    assert config.convert_column_urns_to_lowercase is False


def test_default_convert_urns_to_lowercase():
    """convert_urns_to_lowercase defaults to True to match historical dbt behavior."""
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "entities_enabled": {"models": "Yes", "seeds": "Only"},
    }

    config = DBTCoreConfig.model_validate({**config_dict})
    assert config.convert_urns_to_lowercase is True

    # Snowflake also defaults to True.
    config = DBTCoreConfig.model_validate(
        {**config_dict, "target_platform": "snowflake"}
    )
    assert config.convert_urns_to_lowercase is True

    # Explicit opt-out should work (e.g. for BigQuery with mixed-case identifiers).
    config = DBTCoreConfig.model_validate(
        {
            **config_dict,
            "convert_urns_to_lowercase": False,
            "target_platform": "bigquery",
        }
    )
    assert config.convert_urns_to_lowercase is False


def test_convert_urns_to_lowercase_affects_dbt_urns():
    """When convert_urns_to_lowercase is True, dbt platform URNs should be lowercased."""
    node = DBTNode(
        dbt_name="model.my_project.dim_industry",
        dbt_adapter="snowflake",
        node_type="model",
        max_loaded_at=None,
        comment="",
        description="",
        upstream_nodes=[],
        materialization="table",
        columns=[],
        meta={},
        query_tag={},
        tags=[],
        owner="",
        language="sql",
        database="MY_DB",
        schema="APP_SALES",
        name="dim_industry",
        alias=None,
        raw_code=None,
        dbt_file_path="/models/dim_industry.sql",
        dbt_package_name=None,
        catalog_type=None,
        missing_from_catalog=False,
    )

    # Without the flag, dbt platform URNs preserve original casing.
    dbt_urn_without_flag = node.get_urn(
        target_platform="dbt",
        env="PROD",
        data_platform_instance=None,
    )
    assert "MY_DB.APP_SALES.dim_industry" in dbt_urn_without_flag

    # With the flag set on the node, dbt platform URNs are lowercased.
    node.convert_urns_to_lowercase = True
    dbt_urn_with_flag = node.get_urn(
        target_platform="dbt",
        env="PROD",
        data_platform_instance=None,
    )
    assert "my_db.app_sales.dim_industry" in dbt_urn_with_flag

    # Target platform URNs preserve casing when flag is off.
    node.convert_urns_to_lowercase = False
    target_urn = node.get_urn(
        target_platform="snowflake",
        env="PROD",
        data_platform_instance=None,
    )
    assert "MY_DB.APP_SALES.dim_industry" in target_urn

    # Target platform URNs are lowercased when flag is on.
    node.convert_urns_to_lowercase = True
    target_urn = node.get_urn(
        target_platform="snowflake",
        env="PROD",
        data_platform_instance=None,
    )
    assert "my_db.app_sales.dim_industry" in target_urn


def test_bigquery_mixed_case_urn_preserved():
    """Regression test for Zendesk #7397 / PR #16358.

    BigQuery is case-sensitive for quoted identifiers. dbt must not unconditionally
    lowercase BigQuery URNs, or lineage to the real BigQuery entity will break.
    Uses the exact customer entity from the ticket (AM100 in table name).
    """
    node = DBTNode(
        dbt_name="model.sales_index.int_sales_index__retailer_groups_with_AM100_position",
        dbt_adapter="bigquery",
        node_type="model",
        max_loaded_at=None,
        comment="",
        description="",
        upstream_nodes=[],
        materialization="table",
        columns=[],
        meta={},
        query_tag={},
        tags=[],
        owner="",
        language="sql",
        database="at-dp-salesindex-prod",
        schema="sales_index",
        name="int_sales_index__retailer_groups_with_AM100_position",
        alias=None,
        raw_code=None,
        dbt_file_path="/models/int_sales_index__retailer_groups_with_AM100_position.sql",
        dbt_package_name=None,
        catalog_type=None,
        missing_from_catalog=False,
    )

    # Default: convert_urns_to_lowercase is False — casing must be preserved.
    assert node.convert_urns_to_lowercase is False

    bq_urn = node.get_urn(
        target_platform="bigquery",
        env="PROD",
        data_platform_instance=None,
    )
    assert "int_sales_index__retailer_groups_with_AM100_position" in bq_urn
    assert "am100" not in bq_urn

    dbt_urn = node.get_urn(
        target_platform="dbt",
        env="PROD",
        data_platform_instance=None,
    )
    assert "int_sales_index__retailer_groups_with_AM100_position" in dbt_urn

    # Opt-in: when enabled, lowercasing should apply.
    node.convert_urns_to_lowercase = True
    bq_urn_lower = node.get_urn(
        target_platform="bigquery",
        env="PROD",
        data_platform_instance=None,
    )
    assert "am100" in bq_urn_lower
    assert "AM100" not in bq_urn_lower


def test_convert_urns_to_lowercase_truth_table():
    """Verify the full truth table from Zendesk #7397 — lowercasing must be opt-in only.

    | target_platform | convert_urns_to_lowercase | URN lowercased? |
    |-----------------|--------------------------|-----------------|
    | "dbt"           | False                    | No              |
    | "dbt"           | True                     | Yes             |
    | "bigquery"      | False                    | No              |
    | "bigquery"      | True                     | Yes             |
    """
    node = DBTNode(
        dbt_name="model.project.MixedCaseTable",
        dbt_adapter="bigquery",
        node_type="model",
        max_loaded_at=None,
        comment="",
        description="",
        upstream_nodes=[],
        materialization="table",
        columns=[],
        meta={},
        query_tag={},
        tags=[],
        owner="",
        language="sql",
        database="MyProject",
        schema="MyDataset",
        name="MixedCaseTable",
        alias=None,
        raw_code=None,
        dbt_file_path="/models/MixedCaseTable.sql",
        dbt_package_name=None,
        catalog_type=None,
        missing_from_catalog=False,
    )

    # Row 1: dbt + flag=False → NOT lowercased
    node.convert_urns_to_lowercase = False
    urn = node.get_urn(target_platform="dbt", env="PROD", data_platform_instance=None)
    assert "MyProject.MyDataset.MixedCaseTable" in urn

    # Row 2: dbt + flag=True → lowercased
    node.convert_urns_to_lowercase = True
    urn = node.get_urn(target_platform="dbt", env="PROD", data_platform_instance=None)
    assert "myproject.mydataset.mixedcasetable" in urn

    # Row 3: bigquery + flag=False → NOT lowercased (this was the bug)
    node.convert_urns_to_lowercase = False
    urn = node.get_urn(
        target_platform="bigquery", env="PROD", data_platform_instance=None
    )
    assert "MyProject.MyDataset.MixedCaseTable" in urn

    # Row 4: bigquery + flag=True → lowercased
    node.convert_urns_to_lowercase = True
    urn = node.get_urn(
        target_platform="bigquery", env="PROD", data_platform_instance=None
    )
    assert "myproject.mydataset.mixedcasetable" in urn


def test_dbt_entity_emission_configuration_helpers():
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "entities_enabled": {
            "models": "Only",
        },
    }
    config = DBTCoreConfig.model_validate(config_dict)
    assert config.entities_enabled.can_emit_node_type("model")
    assert not config.entities_enabled.can_emit_node_type("source")
    assert not config.entities_enabled.can_emit_node_type("test")
    assert not config.entities_enabled.can_emit_test_results
    assert not config.entities_enabled.can_emit_model_performance
    assert not config.entities_enabled.is_only_test_results()

    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
    }
    config = DBTCoreConfig.model_validate(config_dict)
    assert config.entities_enabled.can_emit_node_type("model")
    assert config.entities_enabled.can_emit_node_type("source")
    assert config.entities_enabled.can_emit_node_type("test")
    assert config.entities_enabled.can_emit_test_results
    assert config.entities_enabled.can_emit_model_performance
    assert not config.entities_enabled.is_only_test_results()

    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "entities_enabled": {
            "test_results": "Only",
        },
    }
    config = DBTCoreConfig.model_validate(config_dict)
    assert not config.entities_enabled.can_emit_node_type("model")
    assert not config.entities_enabled.can_emit_node_type("source")
    assert not config.entities_enabled.can_emit_node_type("test")
    assert config.entities_enabled.can_emit_test_results
    assert not config.entities_enabled.can_emit_model_performance
    assert config.entities_enabled.is_only_test_results()

    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "entities_enabled": {
            "test_results": "Yes",
            "test_definitions": "Yes",
            "model_performance": "Yes",
            "models": "No",
            "sources": "No",
        },
    }
    config = DBTCoreConfig.model_validate(config_dict)
    assert not config.entities_enabled.can_emit_node_type("model")
    assert not config.entities_enabled.can_emit_node_type("source")
    assert config.entities_enabled.can_emit_node_type("test")
    assert config.entities_enabled.can_emit_test_results
    assert config.entities_enabled.can_emit_model_performance
    assert not config.entities_enabled.is_only_test_results()


def test_dbt_cloud_config_access_url():
    config_dict = {
        "access_url": "https://emea.getdbt.com",
        "token": "dummy_token",
        "account_id": "123456",
        "project_id": "1234567",
        "job_id": "12345678",
        "run_id": "123456789",
        "target_platform": "dummy_platform",
    }
    config = DBTCloudConfig.model_validate(config_dict)
    assert config.access_url == "https://emea.getdbt.com"
    assert config.metadata_endpoint == "https://metadata.emea.getdbt.com/graphql"


def test_dbt_cloud_config_with_defined_metadata_endpoint():
    config_dict = {
        "access_url": "https://my-dbt-cloud.dbt.com",
        "token": "dummy_token",
        "account_id": "123456",
        "project_id": "1234567",
        "job_id": "12345678",
        "run_id": "123456789",
        "target_platform": "dummy_platform",
        "metadata_endpoint": "https://my-metadata-endpoint.my-dbt-cloud.dbt.com/graphql",
    }
    config = DBTCloudConfig.model_validate(config_dict)
    assert config.access_url == "https://my-dbt-cloud.dbt.com"
    assert (
        config.metadata_endpoint
        == "https://my-metadata-endpoint.my-dbt-cloud.dbt.com/graphql"
    )


def test_infer_metadata_endpoint() -> None:
    assert_doctest(dbt_cloud)


def test_dbt_time_parsing() -> None:
    time_formats = [
        "2024-03-28T05:56:15.236210Z",
        "2024-04-04T11:55:28Z",
        "2024-04-04T12:55:28Z",
        "2024-03-25T00:52:14Z",
    ]

    for time_format in time_formats:
        # Check that it parses without an error.
        timestamp = parse_dbt_timestamp(time_format)

        # Ensure that we get an object with tzinfo set to UTC.
        assert timestamp.tzinfo is not None and timestamp.tzinfo.utcoffset(
            timestamp
        ) == timedelta(0)


def test_get_column_type_redshift():
    report = DBTSourceReport()
    dataset_name = "test_dataset"

    # Test 'super' type which should not show any warnings/errors
    result_super = get_column_type(report, dataset_name, "super", "redshift")
    assert isinstance(result_super.type, NullTypeClass)
    assert len(report.infos) == 0, (
        "No warnings should be generated for known SUPER type"
    )

    # Test unknown type, which generates a warning but resolves to NullTypeClass
    unknown_type = "unknown_type"
    result_unknown = get_column_type(report, dataset_name, unknown_type, "redshift")
    assert isinstance(result_unknown.type, NullTypeClass)

    # exact warning message for an unknown type
    expected_context = f"{dataset_name} - {unknown_type}"
    messages = [info for info in report.infos if expected_context in str(info.context)]
    assert len(messages) == 1
    assert messages[0].title == "Unable to map column types to DataHub types"
    assert (
        messages[0].message
        == "Got an unexpected column type. The column's parsed field type will not be populated."
    )


def test_include_database_name_default():
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
    }
    config = DBTCoreConfig.model_validate({**config_dict})
    assert config.include_database_name is True


@pytest.mark.parametrize(
    ("include_database_name", "expected"), [("false", False), ("true", True)]
)
def test_include_database_name(include_database_name: str, expected: bool) -> None:
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
    }
    config_dict.update({"include_database_name": include_database_name})
    config = DBTCoreConfig.model_validate({**config_dict})
    assert config.include_database_name is expected


def test_extract_dbt_entities() -> None:
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig(
        manifest_path="tests/unit/dbt/artifacts/manifest.json",
        catalog_path="tests/unit/dbt/artifacts/catalog.json",
        target_platform="dummy",
    )
    source = DBTCoreSource(config, ctx)
    nodes = next(source.load_projects()).nodes
    assert all(node.database is not None for node in nodes)
    config.include_database_name = False
    source = DBTCoreSource(config, ctx)
    nodes = next(source.load_projects()).nodes
    assert all(node.database is None for node in nodes)


def test_drop_duplicate_sources() -> None:
    class SharedDBTNodeFields(TypedDict, total=False):
        database: str
        schema: str
        alias: None
        comment: str
        raw_code: None
        dbt_adapter: str
        dbt_file_path: None
        dbt_package_name: str
        max_loaded_at: None
        catalog_type: None
        missing_from_catalog: bool
        owner: None
        compiled_code: None

    # Create 3 nodes: model, duplicate source, and another model that references the source
    shared_fields: SharedDBTNodeFields = {
        "database": "test_db",
        "schema": "test_schema",
        "alias": None,
        "comment": "",
        "raw_code": None,
        "dbt_adapter": "postgres",
        "dbt_file_path": None,
        "dbt_package_name": "package",
        "max_loaded_at": None,
        "catalog_type": None,
        "missing_from_catalog": False,
        "owner": None,
        "compiled_code": None,
    }

    model_node = DBTNode(
        **shared_fields,
        name="shared_table",
        description="A model",
        language="sql",
        dbt_name="model.package.shared_table",
        node_type="model",
        materialization="table",
    )

    duplicate_source = DBTNode(
        **shared_fields,
        name="shared_table",  # Same warehouse name as model
        description="A source with same name as model",
        language=None,
        dbt_name="source.package.external_source.shared_table",
        node_type="source",
        materialization=None,
    )

    referencing_model = DBTNode(
        **shared_fields,
        name="downstream_table",
        description="A model that references the source",
        language="sql",
        dbt_name="model.package.downstream_table",
        node_type="model",
        materialization="table",
        upstream_nodes=[
            "source.package.external_source.shared_table"
        ],  # References the source
    )

    original_nodes = [model_node, duplicate_source, referencing_model]

    # Test the method
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig.model_validate(create_base_dbt_config())
    source: DBTCoreSource = DBTCoreSource(config, ctx)

    result_nodes: List[DBTNode] = source._drop_duplicate_sources(original_nodes)

    # Verify source was dropped (only 2 nodes remain)
    assert len(result_nodes) == 2
    node_types = [node.node_type for node in result_nodes]
    assert "source" not in node_types
    assert node_types.count("model") == 2

    # Verify reference was updated
    downstream_node = next(
        node
        for node in result_nodes
        if node.dbt_name == "model.package.downstream_table"
    )
    assert downstream_node.upstream_nodes == ["model.package.shared_table"]

    # Verify report counters
    assert source.report.duplicate_sources_dropped == 1
    assert source.report.duplicate_sources_references_updated == 1


def _make_sibling_dbt_node(
    materialization: str = "table",
    node_type: str = "model",
    name: str = "test_model",
) -> DBTNode:
    return DBTNode(
        name=name,
        database="test_db",
        schema="test_schema",
        alias=None,
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name=f"{node_type}.package.{name}",
        dbt_file_path=None,
        dbt_package_name="package",
        node_type=node_type,
        materialization=materialization,
        max_loaded_at=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
        compiled_code=None,
    )


def _make_dbt_source(dbt_is_primary_sibling: bool = True) -> DBTCoreSource:
    ctx = PipelineContext(run_id="test-run-id")
    config = DBTCoreConfig(**create_base_dbt_config())
    source = DBTCoreSource(config, ctx)
    source.config.dbt_is_primary_sibling = dbt_is_primary_sibling
    return source


@pytest.mark.parametrize("dbt_is_primary_sibling", [True, False])
def test_dbt_sibling_created_for_semantic_views(dbt_is_primary_sibling: bool) -> None:
    """Regression test for CUS-7718: semantic views showed as duplicate search
    results because the SiblingAssociationHook only handles the "source" subtype."""
    source = _make_dbt_source(dbt_is_primary_sibling)
    node = _make_sibling_dbt_node(materialization="semantic_view")
    assert source._should_create_sibling_relationships(node) is True


def test_dbt_sibling_not_created_for_standard_models_when_primary() -> None:
    """Standard models rely on the SiblingAssociationHook for sibling creation
    when dbt is primary. Only semantic views need explicit emission."""
    source = _make_dbt_source(dbt_is_primary_sibling=True)
    for materialization in ("table", "view", "incremental"):
        node = _make_sibling_dbt_node(materialization=materialization)
        assert source._should_create_sibling_relationships(node) is False


def test_dbt_sibling_created_for_all_nodes_when_not_primary() -> None:
    """When target platform is primary (dbt_is_primary_sibling=False),
    the dbt source emits siblings for all nodes."""
    source = _make_dbt_source(dbt_is_primary_sibling=False)
    for materialization in ("table", "view", "incremental", "semantic_view"):
        node = _make_sibling_dbt_node(materialization=materialization)
        assert source._should_create_sibling_relationships(node) is True


@pytest.mark.parametrize(
    "materialization,node_type",
    [("ephemeral", "model"), ("test", "test")],
)
def test_dbt_sibling_not_created_for_ephemeral_or_test_nodes(
    materialization: str, node_type: str
) -> None:
    source = _make_dbt_source()
    node = _make_sibling_dbt_node(materialization=materialization, node_type=node_type)
    assert source._should_create_sibling_relationships(node) is False


def test_dbt_cloud_source_description_precedence() -> None:
    """
    Test that dbt Cloud source prioritizes table-level description over schema-level sourceDescription.
    """

    config = DBTCloudConfig(
        access_url="https://test.getdbt.com",
        token="dummy_token",
        account_id="123456",
        project_id="1234567",
        job_id="12345678",
        run_id="123456789",
        target_platform="snowflake",
    )

    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-cloud-source")
    source = DBTCloudSource(config, ctx)

    source_node_data: Dict[str, Any] = {
        "uniqueId": "source.my_project.my_schema.my_table",
        "name": "my_table",
        "description": "This is the table-level description for my_table",
        "sourceDescription": "This is the schema-level description for my_schema",
        "resourceType": "source",
        "identifier": "my_table",
        "sourceName": "my_schema",
        "database": "my_database",
        "schema": "my_schema",
        "type": None,
        "owner": None,
        "comment": "",
        "columns": [],
        "meta": {},
        "tags": [],
        "maxLoadedAt": None,
        "snapshottedAt": None,
        "state": None,
        "freshnessChecked": None,
        "loader": None,
    }

    parsed_node = source._parse_into_dbt_node(source_node_data)

    assert parsed_node.description == "This is the table-level description for my_table"
    assert (
        parsed_node.description != "This is the schema-level description for my_schema"
    )
    assert parsed_node.name == "my_table"
    assert parsed_node.node_type == "source"


def test_dbt_cloud_source_description_fallback() -> None:
    """
    Test that dbt Cloud source falls back to sourceDescription when table description is empty.
    """

    config = DBTCloudConfig(
        access_url="https://test.getdbt.com",
        token="dummy_token",
        account_id="123456",
        project_id="1234567",
        job_id="12345678",
        run_id="123456789",
        target_platform="snowflake",
    )

    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-cloud-source")
    source = DBTCloudSource(config, ctx)

    source_node_data: Dict[str, Any] = {
        "uniqueId": "source.my_project.my_schema.my_table",
        "name": "my_table",
        "description": "",  # Empty table description
        "sourceDescription": "This is the schema-level description for my_schema",
        "resourceType": "source",
        "identifier": "my_table",
        "sourceName": "my_schema",
        "database": "my_database",
        "schema": "my_schema",
        "type": None,
        "owner": None,
        "comment": "",
        "columns": [],
        "meta": {},
        "tags": [],
        "maxLoadedAt": None,
        "snapshottedAt": None,
        "state": None,
        "freshnessChecked": None,
        "loader": None,
    }

    parsed_node = source._parse_into_dbt_node(source_node_data)

    assert (
        parsed_node.description == "This is the schema-level description for my_schema"
    )


def test_dbt_semantic_view_subtype() -> None:
    """
    Test that semantic views get the correct SEMANTIC_VIEW subtype.
    """
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig(**create_base_dbt_config())
    source = DBTCoreSource(config, ctx)

    semantic_view_node = DBTNode(
        database="analytics",
        schema="public",
        name="sales_analytics",
        alias="sales_analytics",
        dbt_name="my_project.sales_analytics",
        dbt_adapter="snowflake",
        node_type="model",  # dbt's resource_type for models
        max_loaded_at=None,
        materialization="semantic_view",  # Semantic views are models with this materialization
        comment="",
        description="Sales analytics semantic view",
        dbt_file_path=None,
        catalog_type=None,
        language="sql",
        raw_code=None,
        dbt_package_name="my_project",
        missing_from_catalog=False,
        owner="",
    )

    subtype_wu = source._create_subType_wu(
        semantic_view_node,
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.public.sales_analytics,PROD)",
    )

    assert subtype_wu is not None
    assert isinstance(subtype_wu.metadata, MetadataChangeProposalWrapper)
    aspect = subtype_wu.metadata.aspect
    assert aspect is not None
    assert isinstance(aspect, SubTypesClass)
    assert DatasetSubTypes.SEMANTIC_VIEW in aspect.typeNames


def test_parse_semantic_view_cll_derived_metrics() -> None:
    """
    Test parsing derived metrics computed from other metrics.
    Derived: TOTAL_REVENUE AS ORDERS.GROSS_REVENUE + TRANSACTIONS.NET_PAYMENT
    """
    compiled_sql = """
    METRICS (
        ORDERS.GROSS_REVENUE AS SUM(ORDER_TOTAL),
        TRANSACTIONS.NET_PAYMENT AS SUM(TRANSACTION_AMOUNT),
        TOTAL_REVENUE AS ORDERS.GROSS_REVENUE + TRANSACTIONS.NET_PAYMENT
            COMMENT='Combined revenue'
    )
    """

    upstream_nodes = [
        "source.project.shop.ORDERS",
        "source.project.shop.TRANSACTIONS",
    ]

    all_nodes_map = {
        "source.project.shop.ORDERS": create_mock_dbt_node("ORDERS"),
        "source.project.shop.TRANSACTIONS": create_mock_dbt_node("TRANSACTIONS"),
    }

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should extract 2 base metrics + 2 derived entries = 4 total
    assert len(cll_info) == 4

    # Check base metrics exist
    gross_rev = [cll for cll in cll_info if cll.downstream_col == "gross_revenue"]
    assert len(gross_rev) == 1

    # Check derived metric has lineage from BOTH base columns
    total_rev = [cll for cll in cll_info if cll.downstream_col == "total_revenue"]
    assert len(total_rev) == 2  # Two sources!

    # Verify it traces back to the original columns
    upstream_cols = {cll.upstream_col for cll in total_rev}
    assert upstream_cols == {"order_total", "transaction_amount"}


def test_parse_semantic_view_cll_multiple_tables_same_column() -> None:
    """
    Test handling columns that exist in multiple upstream tables.
    Example: ORDER_ID exists in both ORDERS and TRANSACTIONS
    """
    compiled_sql = """
    DIMENSIONS (
        ORDERS.ORDER_ID AS ORDER_ID,
        ORDERS.CUSTOMER_ID AS CUSTOMER_ID
    )
    FACTS (
        TRANSACTIONS.ORDER_ID AS ORDER_ID,
        TRANSACTIONS.AMOUNT AS AMOUNT
    )
    """

    upstream_nodes = [
        "source.project.shop.ORDERS",
        "source.project.shop.TRANSACTIONS",
    ]

    all_nodes_map = {
        "source.project.shop.ORDERS": create_mock_dbt_node("ORDERS"),
        "source.project.shop.TRANSACTIONS": create_mock_dbt_node("TRANSACTIONS"),
    }

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should extract entries for both ORDER_ID occurrences
    order_ids = [cll for cll in cll_info if cll.downstream_col == "order_id"]
    assert len(order_ids) == 2  # From both tables!

    # Verify both upstream tables are represented
    upstream_tables = {cll.upstream_dbt_name for cll in order_ids}
    assert upstream_tables == {
        "source.project.shop.ORDERS",
        "source.project.shop.TRANSACTIONS",
    }


def test_parse_semantic_view_cll_case_handling() -> None:
    """
    Test comprehensive case handling: SQL keywords, table names, and column names.
    Validates case-insensitive matching and normalization to lowercase.
    """
    compiled_sql = """
    METRICS (
        orders.gross_revenue as SUM(order_total),
        TRANSACTIONS.Net_Payment AS AVG(transaction_amount)
    )
    DIMENSIONS (
        Orders.Customer_Id as customer_id,
        ORDERS.ORDER_ID as order_id,
        transactions.store_id AS store_id
    )
    """

    upstream_nodes = [
        "source.project.shop.ORDERS",
        "source.project.shop.TRANSACTIONS",
    ]

    all_nodes_map = {
        "source.project.shop.ORDERS": create_mock_dbt_node("ORDERS"),
        "source.project.shop.TRANSACTIONS": create_mock_dbt_node("TRANSACTIONS"),
    }

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should extract all entries regardless of case variations
    assert len(cll_info) == 5

    # Verify entries are normalized to lowercase
    downstream_cols = {cll.downstream_col for cll in cll_info}
    assert downstream_cols == {
        "gross_revenue",
        "net_payment",
        "customer_id",
        "order_id",
        "store_id",
    }

    # Verify all table references matched correctly despite case variations
    assert all(
        cll.upstream_dbt_name.startswith("source.project.shop.") for cll in cll_info
    )


def test_parse_semantic_view_cll_missing_upstream_node() -> None:
    """
    Test handling when upstream node is not in all_nodes_map.
    Should log warning but continue processing other nodes.
    """
    compiled_sql = """
    METRICS (
        ORDERS.GROSS_REVENUE AS SUM(ORDER_TOTAL),
        TRANSACTIONS.NET_PAYMENT AS SUM(TRANSACTION_AMOUNT)
    )
    """

    upstream_nodes = [
        "source.project.shop.ORDERS",
        "source.project.shop.TRANSACTIONS",  # This one is missing
    ]

    # Only include ORDERS in the map
    all_nodes_map = {
        "source.project.shop.ORDERS": create_mock_dbt_node("ORDERS"),
    }

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should extract only the ORDERS metric
    assert len(cll_info) == 1
    assert cll_info[0].upstream_dbt_name == "source.project.shop.ORDERS"
    assert cll_info[0].downstream_col == "gross_revenue"


def test_parse_semantic_view_cll_table_not_in_mapping() -> None:
    """
    Test handling when DDL references a table not in upstream_nodes.
    Should skip that entry gracefully.
    """
    compiled_sql = """
    METRICS (
        ORDERS.GROSS_REVENUE AS SUM(ORDER_TOTAL),
        UNKNOWN_TABLE.SOME_METRIC AS SUM(SOME_COLUMN)
    )
    """

    upstream_nodes = ["source.project.shop.ORDERS"]
    all_nodes_map = {"source.project.shop.ORDERS": create_mock_dbt_node("ORDERS")}

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should extract only the ORDERS metric, skip UNKNOWN_TABLE
    assert len(cll_info) == 1
    assert cll_info[0].upstream_col == "order_total"


def test_parse_semantic_view_cll_derived_metric_missing_reference() -> None:
    """
    Test derived metric that references a non-existent metric.
    Should skip the missing reference gracefully.
    """
    compiled_sql = """
    METRICS (
        ORDERS.REVENUE AS SUM(ORDER_TOTAL),
        TOTAL AS ORDERS.REVENUE + ORDERS.MISSING_METRIC
    )
    """

    upstream_nodes = ["source.project.shop.ORDERS"]
    all_nodes_map = {"source.project.shop.ORDERS": create_mock_dbt_node("ORDERS")}

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should extract base metric + partial derived metric (only REVENUE part)
    assert len(cll_info) == 2  # 1 base + 1 derived from revenue

    # Verify base metric
    base_metric = [cll for cll in cll_info if cll.downstream_col == "revenue"]
    assert len(base_metric) == 1

    # Verify derived metric only has lineage from revenue (not missing_metric)
    total_metric = [cll for cll in cll_info if cll.downstream_col == "total"]
    assert len(total_metric) == 1
    assert total_metric[0].upstream_col == "order_total"


def test_parse_semantic_view_cll_malformed_sql() -> None:
    """Test parse_semantic_view_cll with malformed/invalid SQL patterns."""

    # Malformed DIMENSIONS (missing AS keyword)
    compiled_sql = """
    DIMENSIONS (
        ORDERS.CUSTOMER_ID CUSTOMER_ID
    )
    """
    upstream_nodes = ["source.project.src.ORDERS"]
    all_nodes_map = {"source.project.src.ORDERS": create_mock_dbt_node("ORDERS")}

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should not extract lineage from malformed syntax
    assert len(cll_info) == 0


def test_parse_semantic_view_cll_multiple_aggregations() -> None:
    """Test parse_semantic_view_cll with multiple aggregation functions."""

    compiled_sql = """
    METRICS (
        ORDERS.TOTAL_REVENUE AS SUM(ORDER_TOTAL),
        ORDERS.AVG_ORDER AS AVG(ORDER_TOTAL),
        ORDERS.ORDER_COUNT AS COUNT(ORDER_ID),
        ORDERS.MIN_ORDER AS MIN(ORDER_TOTAL),
        ORDERS.MAX_ORDER AS MAX(ORDER_TOTAL)
    )
    """
    upstream_nodes = ["source.project.src.ORDERS"]
    all_nodes_map = {"source.project.src.ORDERS": create_mock_dbt_node("ORDERS")}

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should extract all 5 metrics
    assert len(cll_info) == 5

    # Check all aggregation types are captured
    downstream_cols = {cll.downstream_col for cll in cll_info}
    assert downstream_cols == {
        "total_revenue",
        "avg_order",
        "order_count",
        "min_order",
        "max_order",
    }

    # All should map from same upstream columns
    assert all(cll.upstream_dbt_name == "source.project.src.ORDERS" for cll in cll_info)


def test_parse_semantic_view_cll_chained_derived_metrics() -> None:
    """Test parse_semantic_view_cll with multiple levels of derived metrics."""

    compiled_sql = """
    METRICS (
        ORDERS.BASE_REVENUE AS SUM(ORDER_TOTAL),
        TRANSACTIONS.BASE_PAYMENT AS SUM(TRANSACTION_AMOUNT),
        COMBINED_REVENUE AS ORDERS.BASE_REVENUE + TRANSACTIONS.BASE_PAYMENT,
        REVENUE_WITH_TAX AS COMBINED_REVENUE * 1.1
    )
    """
    upstream_nodes = [
        "source.project.src.ORDERS",
        "source.project.src.TRANSACTIONS",
    ]
    all_nodes_map = {
        "source.project.src.ORDERS": create_mock_dbt_node("ORDERS"),
        "source.project.src.TRANSACTIONS": create_mock_dbt_node("TRANSACTIONS"),
    }

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should have:
    # - 2 base metrics (base_revenue, base_payment)
    # - 2 derived metrics mapping to base columns (combined_revenue from both sources)
    # Note: REVENUE_WITH_TAX references COMBINED_REVENUE which isn't a base metric,
    # so it won't create lineage (current limitation)
    assert len(cll_info) == 4

    # Check combined_revenue has lineage to both base columns
    combined_lineages = [
        cll for cll in cll_info if cll.downstream_col == "combined_revenue"
    ]
    assert len(combined_lineages) == 2
    upstream_cols = {cll.upstream_col for cll in combined_lineages}
    assert upstream_cols == {"order_total", "transaction_amount"}


def test_semantic_view_cll_integration_with_node() -> None:
    """Test that semantic view CLL is properly extracted and added to DBTNode during processing."""

    # Create a semantic view node with compiled code
    semantic_view_node = DBTNode(
        dbt_name="model.project.sales_view",
        dbt_adapter="snowflake",
        database="db",
        schema="schema",
        name="sales_view",
        alias="sales_view",
        comment="",
        description="",
        raw_code="",
        compiled_code="""
        DIMENSIONS (
            ORDERS.CUSTOMER_ID AS CUSTOMER_ID,
            ORDERS.ORDER_ID AS ORDER_ID
        )
        METRICS (
            ORDERS.TOTAL_REVENUE AS SUM(ORDER_TOTAL)
        )
        """,
        dbt_file_path="",
        node_type="semantic_view",
        max_loaded_at=None,
        materialization=None,
        upstream_nodes=["source.project.src.ORDERS"],
        catalog_type=None,
        upstream_cll=[],  # Should be populated by CLL extraction
        language="sql",
        dbt_package_name="project",
        missing_from_catalog=False,
        owner=None,
    )

    # Create upstream nodes map
    all_nodes_map = {
        "source.project.src.ORDERS": create_mock_dbt_node("ORDERS"),
    }

    # Simulate what _infer_schemas_and_update_cll does
    if semantic_view_node.compiled_code:
        cll_info = parse_semantic_view_cll(
            compiled_sql=semantic_view_node.compiled_code,
            upstream_nodes=semantic_view_node.upstream_nodes,
            all_nodes_map=all_nodes_map,
        )
        semantic_view_node.upstream_cll.extend(cll_info)

    # Verify CLL was added to the node
    assert len(semantic_view_node.upstream_cll) == 3
    downstream_cols = {cll.downstream_col for cll in semantic_view_node.upstream_cll}
    assert downstream_cols == {"customer_id", "order_id", "total_revenue"}

    # Verify all CLL entries point to the correct upstream
    assert all(
        cll.upstream_dbt_name == "source.project.src.ORDERS"
        for cll in semantic_view_node.upstream_cll
    )


def test_semantic_view_cll_integration_missing_code() -> None:
    """Test that semantic view CLL extraction handles missing/empty compiled_code gracefully."""

    all_nodes_map = {
        "source.project.src.ORDERS": create_mock_dbt_node("ORDERS"),
    }

    # Test Case 1: compiled_code is None
    node_with_none = DBTNode(
        dbt_name="model.project.sales_view",
        dbt_adapter="snowflake",
        database="db",
        schema="schema",
        name="sales_view",
        alias="sales_view",
        comment="",
        description="",
        raw_code="",
        compiled_code=None,  # No compiled code
        dbt_file_path="",
        node_type="semantic_view",
        max_loaded_at=None,
        materialization=None,
        upstream_nodes=["source.project.src.ORDERS"],
        catalog_type=None,
        upstream_cll=[],
        language="sql",
        dbt_package_name="project",
        missing_from_catalog=False,
        owner=None,
    )

    # Simulate what _infer_schemas_and_update_cll does
    if node_with_none.compiled_code:
        cll_info = parse_semantic_view_cll(
            compiled_sql=node_with_none.compiled_code,
            upstream_nodes=node_with_none.upstream_nodes,
            all_nodes_map=all_nodes_map,
        )
        node_with_none.upstream_cll.extend(cll_info)

    assert len(node_with_none.upstream_cll) == 0, (
        "None compiled_code should skip CLL extraction"
    )

    # Test Case 2: compiled_code is empty string
    node_with_empty = DBTNode(
        dbt_name="model.project.sales_view2",
        dbt_adapter="snowflake",
        database="db",
        schema="schema",
        name="sales_view2",
        alias="sales_view2",
        comment="",
        description="",
        raw_code="",
        compiled_code="",  # Empty string
        dbt_file_path="",
        node_type="semantic_view",
        max_loaded_at=None,
        materialization=None,
        upstream_nodes=["source.project.src.ORDERS"],
        catalog_type=None,
        upstream_cll=[],
        language="sql",
        dbt_package_name="project",
        missing_from_catalog=False,
        owner=None,
    )

    if node_with_empty.compiled_code:
        cll_info = parse_semantic_view_cll(
            compiled_sql=node_with_empty.compiled_code,
            upstream_nodes=node_with_empty.upstream_nodes,
            all_nodes_map=all_nodes_map,
        )
        node_with_empty.upstream_cll.extend(cll_info)

    assert len(node_with_empty.upstream_cll) == 0, (
        "Empty compiled_code should return empty list"
    )


def test_semantic_view_cll_integration_by_materialization() -> None:
    """Test that CLL extraction works for nodes identified by materialization (not node_type)."""

    # Create a node with materialization='semantic_view' but node_type='model'
    # This happens with dbt_semantic_view package
    semantic_view_node = DBTNode(
        dbt_name="model.project.sales_view",
        dbt_adapter="snowflake",
        database="db",
        schema="schema",
        name="sales_view",
        alias="sales_view",
        comment="",
        description="",
        raw_code="",
        compiled_code="""
        DIMENSIONS (
            TRANSACTIONS.TRANSACTION_ID AS TRANSACTION_ID
        )
        FACTS (
            TRANSACTIONS.AMOUNT AS AMOUNT
        )
        """,
        dbt_file_path="",
        node_type="model",  # Regular model
        max_loaded_at=None,
        materialization="semantic_view",  # But materialized as semantic_view
        upstream_nodes=["source.project.src.TRANSACTIONS"],
        catalog_type=None,
        upstream_cll=[],
        language="sql",
        dbt_package_name="project",
        missing_from_catalog=False,
        owner=None,
    )

    all_nodes_map = {
        "source.project.src.TRANSACTIONS": create_mock_dbt_node("TRANSACTIONS"),
    }

    # Check condition matches what's in _infer_schemas_and_update_cll
    should_parse = (
        semantic_view_node.node_type == "semantic_view"
        or semantic_view_node.materialization == "semantic_view"
    )
    assert should_parse is True

    # Simulate CLL extraction
    if semantic_view_node.compiled_code:
        cll_info = parse_semantic_view_cll(
            compiled_sql=semantic_view_node.compiled_code,
            upstream_nodes=semantic_view_node.upstream_nodes,
            all_nodes_map=all_nodes_map,
        )
        semantic_view_node.upstream_cll.extend(cll_info)

    # Verify CLL was extracted
    assert len(semantic_view_node.upstream_cll) == 2
    downstream_cols = {cll.downstream_col for cll in semantic_view_node.upstream_cll}
    assert downstream_cols == {"transaction_id", "amount"}


def test_parse_semantic_view_cll_circular_metric_reference() -> None:
    """Test that circular metric references are handled gracefully (A→B→A)."""

    compiled_sql = """
    METRICS (
        ORDERS.METRIC_A AS SUM(ORDER_TOTAL),
        ORDERS.METRIC_B AS METRIC_A * 2,
        ORDERS.CIRCULAR AS METRIC_B + METRIC_A
    )
    """
    upstream_nodes = ["source.project.src.ORDERS"]
    all_nodes_map = {"source.project.src.ORDERS": create_mock_dbt_node("ORDERS")}

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Parser extracts what it can without infinite loops:
    # - METRIC_A: order_total → metric_a (SUM pattern)
    # - METRIC_A: metric_b → metric_a (dimension pattern from "METRIC_A * 2")
    # - CIRCULAR: circular → metric_b (dimension pattern)
    # Note: Parser treats table-qualified references in expressions as column refs
    assert len(cll_info) >= 1  # At least base metric

    # Verify base metric from ORDER_TOTAL is captured
    base_metrics = [
        cll
        for cll in cll_info
        if cll.downstream_col == "metric_a" and cll.upstream_col == "order_total"
    ]
    assert len(base_metrics) == 1, "Base metric from physical column should be captured"


def test_parse_semantic_view_cll_production_pattern() -> None:
    """
    Test real production pattern from dbt Cloud logs.
    Based on actual semantic view from WAREHOUSE_COFFEE_COMPANY.
    """
    compiled_sql = """
    FACTS (
        orders.ORDER_TOTAL AS ORDER_TOTAL,
        transactions.ORDER_ID AS ORDER_ID,
        transactions.TRANSACTION_AMOUNT AS TRANSACTION_AMOUNT
    )
    DIMENSIONS (
        ORDERS.CUSTOMER_ID AS CUSTOMER_ID,
        ORDERS.ORDER_ID AS ORDER_ID,
        ORDERS.ORDER_TYPE AS ORDER_TYPE,
        ORDERS.STORE_ID AS STORE_ID,
        TRANSACTIONS.PAYMENT_METHOD AS PAYMENT_METHOD,
        TRANSACTIONS.TRANSACTION_DATE AS TRANSACTION_DATE,
        TRANSACTIONS.TRANSACTION_ID AS TRANSACTION_ID,
        TRANSACTIONS.TRANSACTION_TYPE AS TRANSACTION_TYPE
    )
    METRICS (
        ORDERS.GROSS_REVENUE AS SUM(ORDER_TOTAL),
        TRANSACTIONS.NET_PAYMENT_AMOUNT AS SUM(TRANSACTION_AMOUNT),
        TOTAL_ORDER_REVENUE AS ORDERS.GROSS_REVENUE + TRANSACTIONS.NET_PAYMENT_AMOUNT
    )
    """

    upstream_nodes = [
        "source.my_analytics_project.coffee_shop_source.ORDERS",
        "source.my_analytics_project.coffee_shop_source.TRANSACTIONS",
    ]

    all_nodes_map = {
        "source.my_analytics_project.coffee_shop_source.ORDERS": create_mock_dbt_node(
            "ORDERS"
        ),
        "source.my_analytics_project.coffee_shop_source.TRANSACTIONS": create_mock_dbt_node(
            "TRANSACTIONS"
        ),
    }

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Expected: 3 facts + 8 dimensions + 2 simple metrics + 2 derived metric entries = 15
    assert len(cll_info) == 15, f"Expected 15 CLL entries, got {len(cll_info)}"

    # Verify derived metric has lineage from both sources
    derived_lineages = [
        cll for cll in cll_info if cll.downstream_col == "total_order_revenue"
    ]
    assert len(derived_lineages) == 2, (
        "Derived metric should trace to both base columns"
    )

    upstream_cols = {cll.upstream_col for cll in derived_lineages}
    assert upstream_cols == {"order_total", "transaction_amount"}

    # Verify duplicate ORDER_ID is captured from both tables
    order_id_lineages = [cll for cll in cll_info if cll.downstream_col == "order_id"]
    assert len(order_id_lineages) == 2, (
        "ORDER_ID should have lineage from both ORDERS and TRANSACTIONS"
    )

    upstream_tables = {cll.upstream_dbt_name for cll in order_id_lineages}
    assert len(upstream_tables) == 2, "ORDER_ID should come from 2 different tables"


def test_parse_semantic_view_cll_with_table_aliases() -> None:
    """
    Test that parser correctly handles table aliases in TABLES section.
    This is a common pattern in semantic views where tables are aliased.
    """
    compiled_sql = """
    TABLES (
        cases as analytics_cs_mart.analytics.r_support_case_analysis,
        hierarchy as analytics_cs_mart.analytics.r_cs_all_level_success_factor_hierarchy
    )
    
    DIMENSIONS (
        cases.account_name as account_name,
        cases.case_id as case_id,
        hierarchy.l1_name as l1_name,
        hierarchy.l2_name as l2_name
    )
    
    METRICS (
        cases.first_response_met as COUNT(case_id)
    )
    """

    upstream_nodes = [
        "model.dbt_cs_analytics.r_support_case_analysis",
        "model.dbt_cs_analytics.r_cs_all_level_success_factor_hierarchy",
    ]

    all_nodes_map = {
        "model.dbt_cs_analytics.r_support_case_analysis": create_mock_dbt_node(
            "r_support_case_analysis"
        ),
        "model.dbt_cs_analytics.r_cs_all_level_success_factor_hierarchy": create_mock_dbt_node(
            "r_cs_all_level_success_factor_hierarchy"
        ),
    }

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Expected: 4 dimensions + 1 metric = 5 CLL entries
    assert len(cll_info) == 5, f"Expected 5 CLL entries, got {len(cll_info)}"

    # Verify dimensions from 'cases' alias
    cases_dimensions = [
        cll
        for cll in cll_info
        if cll.upstream_dbt_name == "model.dbt_cs_analytics.r_support_case_analysis"
        and cll.downstream_col in ["account_name", "case_id", "first_response_met"]
    ]
    assert len(cases_dimensions) == 3, (
        f"Expected 3 lineages from cases alias, got {len(cases_dimensions)}"
    )

    # Verify dimensions from 'hierarchy' alias
    hierarchy_dimensions = [
        cll
        for cll in cll_info
        if cll.upstream_dbt_name
        == "model.dbt_cs_analytics.r_cs_all_level_success_factor_hierarchy"
    ]
    assert len(hierarchy_dimensions) == 2, (
        f"Expected 2 lineages from hierarchy alias, got {len(hierarchy_dimensions)}"
    )

    # Verify column names
    assert any(cll.downstream_col == "account_name" for cll in cll_info)
    assert any(cll.downstream_col == "case_id" for cll in cll_info)
    assert any(cll.downstream_col == "l1_name" for cll in cll_info)
    assert any(cll.downstream_col == "first_response_met" for cll in cll_info)


def test_semantic_view_cll_integration_multiple_upstreams() -> None:
    """Test that CLL extraction works correctly with multiple upstream tables."""

    semantic_view_node = DBTNode(
        dbt_name="model.project.sales_view",
        dbt_adapter="snowflake",
        database="db",
        schema="schema",
        name="sales_view",
        alias="sales_view",
        comment="",
        description="",
        raw_code="",
        compiled_code="""
        DIMENSIONS (
            ORDERS.ORDER_ID AS ORDER_ID,
            CUSTOMERS.CUSTOMER_ID AS CUSTOMER_ID
        )
        METRICS (
            ORDERS.REVENUE AS SUM(ORDER_TOTAL),
            COMBINED_METRIC AS ORDERS.REVENUE + CUSTOMERS.LIFETIME_VALUE
        )
        """,
        dbt_file_path="",
        node_type="semantic_view",
        max_loaded_at=None,
        materialization=None,
        upstream_nodes=[
            "source.project.src.ORDERS",
            "source.project.src.CUSTOMERS",
        ],
        catalog_type=None,
        upstream_cll=[],
        language="sql",
        dbt_package_name="project",
        missing_from_catalog=False,
        owner=None,
    )

    all_nodes_map = {
        "source.project.src.ORDERS": create_mock_dbt_node("ORDERS"),
        "source.project.src.CUSTOMERS": create_mock_dbt_node("CUSTOMERS"),
    }

    # Simulate CLL extraction
    if semantic_view_node.compiled_code:
        cll_info = parse_semantic_view_cll(
            compiled_sql=semantic_view_node.compiled_code,
            upstream_nodes=semantic_view_node.upstream_nodes,
            all_nodes_map=all_nodes_map,
        )
        semantic_view_node.upstream_cll.extend(cll_info)

    # Should have lineage from both upstream tables
    assert len(semantic_view_node.upstream_cll) > 0

    # Verify we have lineage from both tables
    upstream_tables = {cll.upstream_dbt_name for cll in semantic_view_node.upstream_cll}
    assert "source.project.src.ORDERS" in upstream_tables
    assert "source.project.src.CUSTOMERS" in upstream_tables

    # Verify derived metric has lineage (COMBINED_METRIC references REVENUE and LIFETIME_VALUE)
    combined_lineages = [
        cll
        for cll in semantic_view_node.upstream_cll
        if cll.downstream_col == "combined_metric"
    ]
    # Should have lineage from ORDER_TOTAL (via REVENUE metric)
    assert any(cll.upstream_col == "order_total" for cll in combined_lineages)


def test_semantic_view_cll_non_snowflake_adapter() -> None:
    """Test that CLL extraction is skipped for non-Snowflake adapters.

    The source code checks dbt_adapter and only extracts CLL for Snowflake.
    For other adapters, a warning is logged and CLL extraction is skipped.
    This test documents the expected behavior for non-Snowflake adapters.
    """

    # Create a semantic view node with a non-Snowflake adapter
    semantic_view_node = DBTNode(
        dbt_name="model.project.sales_view",
        dbt_adapter="bigquery",  # Non-Snowflake adapter
        database="db",
        schema="schema",
        name="sales_view",
        alias="sales_view",
        comment="",
        description="",
        raw_code="",
        compiled_code="""
        DIMENSIONS (
            ORDERS.CUSTOMER_ID AS CUSTOMER_ID
        )
        METRICS (
            ORDERS.TOTAL_REVENUE AS SUM(ORDER_TOTAL)
        )
        """,
        dbt_file_path="",
        node_type="model",
        max_loaded_at=None,
        materialization="semantic_view",
        upstream_nodes=["source.project.src.ORDERS"],
        catalog_type=None,
        upstream_cll=[],
        language="sql",
        dbt_package_name="project",
        missing_from_catalog=False,
        owner=None,
    )

    all_nodes_map = {
        "source.project.src.ORDERS": create_mock_dbt_node("ORDERS"),
    }

    # Simulate what _infer_schemas_and_update_cll does:
    # For non-Snowflake adapters, CLL extraction should be skipped
    if (
        semantic_view_node.materialization == "semantic_view"
        and semantic_view_node.dbt_adapter == "snowflake"
        and semantic_view_node.compiled_code
    ):
        cll_info = parse_semantic_view_cll(
            compiled_sql=semantic_view_node.compiled_code,
            upstream_nodes=semantic_view_node.upstream_nodes,
            all_nodes_map=all_nodes_map,
        )
        semantic_view_node.upstream_cll.extend(cll_info)

    # For BigQuery adapter, CLL should NOT be extracted
    assert len(semantic_view_node.upstream_cll) == 0


def test_semantic_view_cll_empty_results() -> None:
    """Test behavior when CLL parsing returns empty results.

    This can happen when the DDL contains unsupported syntax or patterns.
    """

    # DDL with valid structure but no extractable lineage patterns
    compiled_sql = """
    -- Just comments, no actual DIMENSIONS/FACTS/METRICS
    SELECT * FROM some_table
    """

    upstream_nodes = ["source.project.src.ORDERS"]
    all_nodes_map = {"source.project.src.ORDERS": create_mock_dbt_node("ORDERS")}

    cll_info = parse_semantic_view_cll(compiled_sql, upstream_nodes, all_nodes_map)

    # Should return empty set when no patterns match
    assert len(cll_info) == 0


def test_make_assertion_from_freshness() -> None:
    node = DBTNode(
        database="raw_db",
        schema="raw",
        name="users",
        alias="users",
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name="source.test.raw.users",
        dbt_file_path=None,
        dbt_package_name="test",
        node_type="source",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
    )
    node.freshness_info = DBTFreshnessInfo(
        invocation_id="test-123",
        status="pass",
        max_loaded_at=datetime(2026, 1, 13, 10, 0, 0, tzinfo=timezone.utc),
        snapshotted_at=datetime(2026, 1, 13, 12, 0, 0, tzinfo=timezone.utc),
        max_loaded_at_time_ago_in_s=7200.0,
        warn_after=DBTFreshnessCriteria(count=12, period="hour"),
        error_after=DBTFreshnessCriteria(count=24, period="hour"),
    )

    mcp = make_assertion_from_freshness(
        {}, node, "urn:li:assertion:test", "urn:li:dataset:test"
    )

    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, AssertionInfoClass)
    assert mcp.aspect.type == AssertionTypeClass.CUSTOM
    assert mcp.aspect.customAssertion is not None
    assert isinstance(mcp.aspect.customAssertion, CustomAssertionInfoClass)
    assert mcp.aspect.customAssertion.type == "dbt Freshness"
    assert mcp.aspect.customAssertion.entity == "urn:li:dataset:test"
    assert mcp.aspect.source is not None
    assert mcp.aspect.source.type == AssertionSourceTypeClass.EXTERNAL
    assert mcp.aspect.source.created is None
    assert mcp.aspect.customProperties is not None
    assert mcp.aspect.customProperties.get("error_after_count") == "24"
    assert mcp.aspect.customProperties.get("warn_after_count") == "12"


def test_make_assertion_from_test_emits_custom_structured_fields() -> None:
    node = DBTNode(
        database="raw_db",
        schema="raw",
        name="not_null_id",
        alias=None,
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name="test.test.not_null_id",
        dbt_file_path=None,
        dbt_package_name="test",
        node_type="test",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
    )
    node.test_info = DBTTest(
        qualified_test_name="not_null",
        column_name="id",
        kw_args={"column_name": "id"},
    )
    upstream_urn = "urn:li:dataset:(urn:li:dataPlatform:postgres,raw.users,PROD)"
    field_urn = f"urn:li:schemaField:({upstream_urn},id)"

    mcp = make_assertion_from_test(
        {"dbt_unique_id": node.dbt_name},
        node,
        "urn:li:assertion:test",
        upstream_urn,
    )

    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, AssertionInfoClass)
    assert mcp.aspect.type == AssertionTypeClass.CUSTOM
    assert mcp.aspect.datasetAssertion is None
    assert mcp.aspect.customAssertion is not None
    assert mcp.aspect.customAssertion.type == "dbt"
    assert mcp.aspect.customAssertion.entity == upstream_urn
    assert mcp.aspect.customAssertion.scope == DatasetAssertionScopeClass.DATASET_COLUMN
    assert mcp.aspect.customAssertion.operator == AssertionStdOperatorClass.NOT_NULL
    assert (
        mcp.aspect.customAssertion.aggregation == AssertionStdAggregationClass.IDENTITY
    )
    assert mcp.aspect.customAssertion.field == field_urn
    assert mcp.aspect.customAssertion.fields == [field_urn]
    assert mcp.aspect.customAssertion.nativeType == "not_null_id"
    assert mcp.aspect.customAssertion.nativeParameters == {"column_name": "id"}
    # No description was set on the dbt test node, so none should be emitted.
    assert mcp.aspect.description is None
    assert mcp.aspect.source is not None
    assert mcp.aspect.source.type == AssertionSourceTypeClass.EXTERNAL
    assert mcp.aspect.source.created is None


def _make_test_node(
    name: str,
    test_info: DBTTest,
    description: str = "",
) -> DBTNode:
    node = DBTNode(
        database="raw_db",
        schema="raw",
        name=name,
        alias=None,
        comment="",
        description=description,
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name=f"test.test.{name}",
        dbt_file_path=None,
        dbt_package_name="test",
        node_type="test",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
    )
    node.test_info = test_info
    return node


@pytest.mark.parametrize(
    ("node_name", "test_info", "upstream_unique_id", "expected"),
    [
        pytest.param(
            "not_null_orders_id",
            DBTTest("not_null", "id", {"column_name": "id", "model": "{{ m }}"}),
            "model.pkg.orders",
            False,
            id="core-model-generated",
        ),
        pytest.param(
            "order_id_must_exist",
            DBTTest("not_null", "id", {"column_name": "id", "model": "{{ m }}"}),
            "model.pkg.orders",
            True,
            id="core-model-custom",
        ),
        pytest.param(
            "source_not_null_my_src_events_group_id",
            DBTTest("not_null", "group_id", {"column_name": "group_id"}),
            "source.pkg.my_src.events",
            False,
            id="core-source-generated",
        ),
        pytest.param(
            "Freshness Check by Group",
            DBTTest(
                "freshness_by_group",
                None,
                {"timestamp_column": "ts", "group_column": "group_id"},
            ),
            "source.pkg.my_src.events",
            True,
            id="core-source-custom-with-spaces",
        ),
        pytest.param(
            "accepted_values_orders_status__aaaaaaaaaa__bbbbbbbbbbbb__cccccccccccccc",
            DBTTest(
                "accepted_values",
                "status",
                {
                    "column_name": "status",
                    "values": ["aaaaaaaaaa", "bbbbbbbbbbbb", "cccccccccccccc"],
                },
            ),
            "model.pkg.orders",
            False,
            id="core-long-generated",
        ),
        pytest.param(
            "dbt_utils_expression_is_true_orders_amount_0",
            DBTTest("dbt_utils.expression_is_true", None, {"expression": "amount>0"}),
            "model.pkg.orders",
            False,
            id="core-namespaced-generated",
        ),
        pytest.param(
            "not_null_orders_v2_id",
            DBTTest("not_null", "id", {"column_name": "id"}),
            "model.pkg.orders.v2",
            False,
            id="core-versioned-model-generated",
        ),
        pytest.param(
            "source_accepted_values_my_src_events_status__a__b",
            DBTTest("accepted_values", "status", {}),
            "source.pkg.my_src.events",
            False,
            id="cloud-generated-prefix",
        ),
        pytest.param(
            "source_accepted_values_my_src__0123456789abcdef0123456789abcdef",
            DBTTest("accepted_values", "status", {}),
            "source.pkg.my_src.events",
            False,
            id="cloud-generated-hashed",
        ),
        pytest.param(
            "orders_status_is_known",
            DBTTest("accepted_values", "status", {}),
            "model.pkg.orders",
            True,
            id="cloud-custom",
        ),
        pytest.param(
            "not_null_ordersv2",
            DBTTest("not_null", "id", {}),
            "model.pkg.orders",
            True,
            id="cloud-custom-sharing-generated-prefix",
        ),
        pytest.param(
            "dbt_utils_expression_is_true_orders_amount_0",
            DBTTest("dbt_utils.test_expression_is_true", None, {}),
            "model.pkg.orders",
            False,
            id="cloud-package-generated",
        ),
        pytest.param(
            "positive_value_orders_amount",
            DBTTest("pkg.test_positive_value", "amount", {}),
            "model.pkg.orders",
            False,
            id="cloud-root-project-generated",
        ),
        pytest.param(
            "dbt_utils_source_not_null_proportion_my_src_events_0_9__col_a",
            DBTTest(
                "dbt_utils.not_null_proportion",
                "col_a",
                {"at_least": 0.9, "column_name": "col_a"},
            ),
            "source.pkg.my_src.events",
            False,
            id="core-namespaced-source-generated",
        ),
        pytest.param(
            "not_null_orders_v1.5_id",
            DBTTest("not_null", "id", {"column_name": "id"}),
            "model.pkg.orders.v1.5",
            False,
            id="core-float-versioned-model-generated",
        ),
        pytest.param(
            "accepted_values_orders_ordered_at__2024_01_01_00_00_00",
            DBTTest(
                "accepted_values",
                "ordered_at",
                {"column_name": "ordered_at", "values": ["2024-01-01T00:00:00"]},
            ),
            "model.pkg.orders",
            False,
            id="core-datetime-arg-generated",
        ),
        pytest.param(
            "not_null_orders_id",
            DBTTest("not_null", "id", {"column_name": "id"}),
            "model.pkg.orders.v1",
            False,
            id="core-unpinned-ref-to-versioned-model-generated",
        ),
        pytest.param(
            "not_null_orders_id",
            DBTTest("not_null", "id", {}),
            "model.pkg.orders.v1",
            False,
            id="cloud-unpinned-ref-to-versioned-model-generated",
        ),
        pytest.param(
            "orders_id_present",
            DBTTest("not_null", "id", {"column_name": "id"}),
            "model.pkg.orders.v1",
            True,
            id="core-versioned-model-custom",
        ),
        pytest.param(
            "not_null_orders_vbeta_id",
            DBTTest("not_null", "id", {"column_name": "id"}),
            "model.pkg.orders.vbeta",
            False,
            id="core-string-versioned-model-generated",
        ),
        pytest.param(
            "my_singular_test",
            DBTTest("", None, {}),
            "model.pkg.orders",
            False,
            id="singular-test",
        ),
    ],
)
def test_is_custom_test_name(
    node_name: str, test_info: DBTTest, upstream_unique_id: str, expected: bool
) -> None:
    assert is_custom_test_name(node_name, test_info, [upstream_unique_id]) is expected


def test_is_custom_test_name_relationships_uses_tested_model() -> None:
    # A relationships test depends on both the tested and the referenced model, and
    # DataHub emits one assertion per upstream. dbt names it after the tested model.
    test_info = DBTTest(
        "relationships",
        "customer_id",
        {
            "column_name": "customer_id",
            "field": "customer_id",
            "to": "ref('customers')",
        },
    )
    upstreams = ["model.jaffle_shop.customers", "model.jaffle_shop.orders"]
    assert not is_custom_test_name(
        "relationships_orders_customer_id__customer_id__ref_customers_",
        test_info,
        upstreams,
    )
    assert is_custom_test_name("orders_have_customers", test_info, upstreams)


def test_make_assertion_from_test_uses_custom_name_as_description() -> None:
    upstream_urn = "urn:li:dataset:(urn:li:dataPlatform:postgres,raw.orders,PROD)"
    test_info = DBTTest("not_null", "id", {"column_name": "id"})

    custom = make_assertion_from_test(
        {},
        _make_test_node("order_id_must_exist", test_info, "Every order needs an id."),
        "urn:li:assertion:custom",
        upstream_urn,
        upstream_unique_ids=["model.pkg.orders"],
    )
    generated = make_assertion_from_test(
        {},
        _make_test_node("not_null_orders_id", test_info, "Every order needs an id."),
        "urn:li:assertion:generated",
        upstream_urn,
        upstream_unique_ids=["model.pkg.orders"],
    )

    assert isinstance(custom.aspect, AssertionInfoClass)
    assert custom.aspect.description == "order_id_must_exist"
    # The YAML description goes to the assertion note, never the display name.
    assert isinstance(generated.aspect, AssertionInfoClass)
    assert generated.aspect.description is None


def test_make_assertion_note_from_test() -> None:
    test_info = DBTTest("not_null", "id", {"column_name": "id"})
    urn = "urn:li:assertion:test"
    described = _make_test_node(
        "not_null_orders_id", test_info, "Every order needs an id."
    )
    undescribed = _make_test_node("not_null_orders_id", test_info)

    def existing(content: str, written_by_ingestion: bool) -> ExistingAssertionNote:
        return ExistingAssertionNote(
            note=AssertionNoteClass(
                content=content,
                lastModified=AuditStampClass(time=1, actor=mce_builder.SYSTEM_ACTOR),
            ),
            written_by_ingestion=written_by_ingestion,
        )

    mcp = make_assertion_note_from_test(described, urn)
    assert mcp is not None
    assert isinstance(mcp.aspect, AssertionNoteClass)
    assert mcp.aspect.content == "Every order needs an id."
    assert mcp.aspect.lastModified.actor == mce_builder.SYSTEM_ACTOR

    # No description and no stored note -> nothing to write.
    assert make_assertion_note_from_test(undescribed, urn) is None

    # A note this ingestion did not write (a UI edit or a migrated note) is kept.
    user_note = existing("Page the orders team.", written_by_ingestion=False)
    assert make_assertion_note_from_test(described, urn, user_note) is None
    assert make_assertion_note_from_test(undescribed, urn, user_note) is None

    # An unchanged ingestion-written note is not re-emitted.
    same_note = existing("Every order needs an id.", written_by_ingestion=True)
    assert make_assertion_note_from_test(described, urn, same_note) is None

    # An ingestion-written note is updated, and cleared once the description is removed.
    old_note = existing("Old text.", written_by_ingestion=True)
    updated = make_assertion_note_from_test(described, urn, old_note)
    assert updated is not None
    assert isinstance(updated.aspect, AssertionNoteClass)
    assert updated.aspect.content == "Every order needs an id."
    cleared = make_assertion_note_from_test(undescribed, urn, same_note)
    assert cleared is not None
    assert isinstance(cleared.aspect, AssertionNoteClass)
    assert cleared.aspect.content == ""


def test_make_assertion_note_ignores_meta_description() -> None:
    node = _make_test_node(
        "not_null_orders_id", DBTTest("not_null", "id", {"column_name": "id"})
    )
    node.meta = {"description": "only in config.meta"}

    assert make_assertion_note_from_test(node, "urn:li:assertion:test") is None


@pytest.mark.parametrize(
    ("status", "warnings_are_errors", "expected_type", "expected_severity"),
    [
        ("pass", False, AssertionResultTypeClass.SUCCESS, None),
        ("warn", False, AssertionResultTypeClass.SUCCESS, None),
        (
            "warn",
            True,
            AssertionResultTypeClass.FAILURE,
            AssertionResultSeverityClass.LOW,
        ),
        (
            "error",
            False,
            AssertionResultTypeClass.FAILURE,
            AssertionResultSeverityClass.HIGH,
        ),
        ("runtime error", False, AssertionResultTypeClass.ERROR, None),
    ],
)
def test_make_assertion_result_from_freshness(
    status: str,
    warnings_are_errors: bool,
    expected_type: str,
    expected_severity: Optional[str],
) -> None:
    node = DBTNode(
        database="raw_db",
        schema="raw",
        name="users",
        alias="users",
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name="source.test.raw.users",
        dbt_file_path=None,
        dbt_package_name="test",
        node_type="source",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
    )
    node.freshness_info = DBTFreshnessInfo(
        invocation_id="test-123",
        status=status,
        max_loaded_at=datetime(2026, 1, 13, 10, 0, 0, tzinfo=timezone.utc),
        snapshotted_at=datetime(2026, 1, 13, 12, 0, 0, tzinfo=timezone.utc),
        max_loaded_at_time_ago_in_s=7200.0,
        warn_after=DBTFreshnessCriteria(count=12, period="hour"),
        error_after=DBTFreshnessCriteria(count=24, period="hour"),
    )

    mcp = make_assertion_result_from_freshness(
        node, "urn:li:assertion:test", "urn:li:dataset:test", warnings_are_errors
    )

    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, AssertionRunEventClass)
    assert mcp.aspect.result is not None
    assert mcp.aspect.result.type == expected_type
    assert mcp.aspect.result.severity == expected_severity


@pytest.mark.parametrize(
    ("status", "warnings_are_errors", "expected_type", "expected_severity"),
    [
        ("pass", False, AssertionResultTypeClass.SUCCESS, None),
        ("success", False, AssertionResultTypeClass.SUCCESS, None),
        ("warn", False, AssertionResultTypeClass.SUCCESS, None),
        (
            "warn",
            True,
            AssertionResultTypeClass.FAILURE,
            AssertionResultSeverityClass.LOW,
        ),
        (
            "fail",
            False,
            AssertionResultTypeClass.FAILURE,
            AssertionResultSeverityClass.HIGH,
        ),
        ("error", False, AssertionResultTypeClass.ERROR, None),
        ("runtime error", False, AssertionResultTypeClass.ERROR, None),
    ],
)
def test_make_assertion_result_from_test(
    status: str,
    warnings_are_errors: bool,
    expected_type: str,
    expected_severity: Optional[str],
) -> None:
    node = DBTNode(
        database="analytics",
        schema="dbt",
        name="users",
        alias="users",
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name="test.some_test",
        dbt_file_path=None,
        dbt_package_name="test",
        node_type="test",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
    )
    test_result = DBTTestResult(
        invocation_id="test-123",
        status=status,
        execution_time=datetime(2026, 1, 13, 12, 0, 0, tzinfo=timezone.utc),
        native_results={},
    )

    mcp = make_assertion_result_from_test(
        node,
        test_result,
        "urn:li:assertion:test",
        "urn:li:dataset:test",
        warnings_are_errors,
    )

    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, AssertionRunEventClass)
    assert mcp.aspect.result is not None
    assert mcp.aspect.result.type == expected_type
    assert mcp.aspect.result.severity == expected_severity


def test_parse_freshness_criteria_with_null_fields() -> None:
    """When dbt serializes error_after as {"count": null, "period": null},
    parse_freshness_criteria should return None."""
    assert parse_freshness_criteria({"count": None, "period": None}) is None
    assert parse_freshness_criteria({"count": 1, "period": None}) is None
    assert parse_freshness_criteria({"count": None, "period": "hour"}) is None
    assert parse_freshness_criteria(None) is None
    assert parse_freshness_criteria({}) is None
    result = parse_freshness_criteria({"count": 1, "period": "hour"})
    assert result is not None
    assert result.count == 1
    assert result.period == "hour"


def test_make_assertion_from_freshness_warn_only() -> None:
    """Freshness assertion with warn_after only (no error_after) should be valid."""
    node = DBTNode(
        database="raw_db",
        schema="raw",
        name="users",
        alias="users",
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name="source.test.raw.users",
        dbt_file_path=None,
        dbt_package_name="test",
        node_type="source",
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
    )
    node.freshness_info = DBTFreshnessInfo(
        invocation_id="test-123",
        status="warn",
        max_loaded_at=datetime(2026, 1, 13, 10, 0, 0, tzinfo=timezone.utc),
        snapshotted_at=datetime(2026, 1, 13, 12, 0, 0, tzinfo=timezone.utc),
        max_loaded_at_time_ago_in_s=7200.0,
        warn_after=DBTFreshnessCriteria(count=1, period="day"),
        error_after=None,
    )

    mcp = make_assertion_from_freshness(
        {}, node, "urn:li:assertion:test", "urn:li:dataset:test"
    )

    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, AssertionInfoClass)
    assert mcp.aspect.customProperties is not None
    assert mcp.aspect.customProperties.get("warn_after_count") == "1"
    assert mcp.aspect.customProperties.get("warn_after_period") == "day"
    assert "error_after_count" not in mcp.aspect.customProperties
    assert "error_after_period" not in mcp.aspect.customProperties
    assert mcp.aspect.source is not None
    assert mcp.aspect.source.type == AssertionSourceTypeClass.EXTERNAL
    assert mcp.aspect.source.created is None
    mcp.aspect.to_obj()


def test_extract_dbt_exposures_basic():
    manifest_exposures: Dict[str, Any] = {
        "exposure.my_project.weekly_dashboard": {
            "name": "weekly_dashboard",
            "type": "dashboard",
            "owner": {"name": "Analytics Team", "email": "analytics@company.com"},
            "description": "Weekly metrics dashboard",
            "url": "https://looker.company.com/dashboards/42",
            "maturity": "high",
            "depends_on": {
                "nodes": ["model.my_project.orders", "model.my_project.customers"],
                "macros": [],
            },
            "tags": ["executive", "weekly"],
            "meta": {"team": "analytics", "priority": "P1"},
            "package_name": "my_project",
            "original_file_path": "models/exposures.yml",
        }
    }

    exposures = extract_dbt_exposures(manifest_exposures, tag_prefix="dbt:")

    assert len(exposures) == 1
    exp = exposures[0]
    assert exp.name == "weekly_dashboard"
    assert exp.unique_id == "exposure.my_project.weekly_dashboard"
    assert exp.type == "dashboard"
    assert exp.owner_name == "Analytics Team"
    assert exp.owner_email == "analytics@company.com"
    assert exp.description == "Weekly metrics dashboard"
    assert exp.url == "https://looker.company.com/dashboards/42"
    assert exp.maturity == "high"
    assert exp.depends_on == [
        "model.my_project.orders",
        "model.my_project.customers",
    ]
    assert exp.tags == ["dbt:executive", "dbt:weekly"]
    assert exp.meta == {"team": "analytics", "priority": "P1"}
    assert exp.dbt_package_name == "my_project"
    assert exp.dbt_file_path == "models/exposures.yml"


def test_extract_dbt_exposures_minimal():
    manifest_exposures: Dict[str, Any] = {
        "exposure.my_project.simple_exposure": {
            "name": "simple_exposure",
            "type": "notebook",
        }
    }

    exposures = extract_dbt_exposures(manifest_exposures, tag_prefix="")

    assert len(exposures) == 1
    exp = exposures[0]
    assert exp.name == "simple_exposure"
    assert exp.type == "notebook"
    assert exp.owner_name is None
    assert exp.owner_email is None
    assert exp.description is None
    assert exp.depends_on == []
    assert exp.tags == []


def test_dbt_exposure_get_urn():
    exposure = DBTExposure(
        name="weekly_dashboard",
        unique_id="exposure.my_project.weekly_dashboard",
        type="dashboard",
    )

    urn = exposure.get_urn(platform_instance=None)
    assert urn == "urn:li:dashboard:(dbt,exposure.my_project.weekly_dashboard)"


def test_dbt_exposure_get_urn_with_platform_instance():
    exposure = DBTExposure(
        name="weekly_dashboard",
        unique_id="exposure.my_project.weekly_dashboard",
        type="dashboard",
    )

    urn = exposure.get_urn(platform_instance="my_instance")
    assert (
        urn == "urn:li:dashboard:(dbt,my_instance.exposure.my_project.weekly_dashboard)"
    )


def test_dbt_entities_enabled_exposures_default():
    config = DBTEntitiesEnabled()
    assert config.exposures == EmitDirective.YES
    assert config.can_emit_exposures is True


def test_dbt_cloud_parse_into_dbt_exposure():
    from datahub.ingestion.source.dbt.dbt_cloud import DBTCloudSource

    # Mock exposure data from dbt Cloud GraphQL API
    raw_exposure = {
        "name": "weekly_dashboard",
        "uniqueId": "exposure.my_project.weekly_dashboard",
        "exposureType": "dashboard",
        "ownerName": "Analytics Team",
        "ownerEmail": "analytics@company.com",
        "description": "Weekly metrics dashboard",
        "url": "https://looker.company.com/dashboards/42",
        "maturity": "high",
        "dependsOn": ["model.my_project.orders", "model.my_project.customers"],
        "tags": ["executive", "weekly"],
        "meta": {"team": "analytics"},
        "packageName": "my_project",
    }

    # Create a mock source with minimal config (need job_id or auto_discovery)
    config_dict = {
        "account_id": "123456",
        "project_id": "1234567",
        "job_id": "999999",
        "token": "test_token",
        "target_platform": "postgres",
        "tag_prefix": "dbt:",
    }
    config = dbt_cloud.DBTCloudConfig.model_validate(config_dict)

    # Test the parsing method directly
    source = object.__new__(DBTCloudSource)
    source.config = config

    exposure = source._parse_into_dbt_exposure(raw_exposure)

    assert exposure.name == "weekly_dashboard"
    assert exposure.unique_id == "exposure.my_project.weekly_dashboard"
    assert exposure.type == "dashboard"
    assert exposure.owner_name == "Analytics Team"
    assert exposure.owner_email == "analytics@company.com"
    assert exposure.description == "Weekly metrics dashboard"
    assert exposure.url == "https://looker.company.com/dashboards/42"
    assert exposure.maturity == "high"
    assert exposure.depends_on == [
        "model.my_project.orders",
        "model.my_project.customers",
    ]
    assert exposure.tags == ["dbt:executive", "dbt:weekly"]
    assert exposure.meta == {"team": "analytics"}
    assert exposure.dbt_package_name == "my_project"


def test_create_exposure_mcps_basic():
    """Test create_exposure_mcps using real DBTCoreSource to get actual coverage."""
    ctx = PipelineContext(run_id="test-run-id")
    config = DBTCoreConfig.model_validate(create_base_dbt_config())
    source = DBTCoreSource(config, ctx)

    exposure = DBTExposure(
        name="weekly_dashboard",
        unique_id="exposure.my_project.weekly_dashboard",
        type="dashboard",
        description="Weekly metrics",
    )

    # Call the actual method on real source
    mcps = list(source.create_exposure_mcps([exposure], {}))

    # Should generate 4 MCPs: platform instance, dashboard info, status, subtypes
    assert len(mcps) == 4

    # Check aspect types
    aspect_types = [type(mcp.aspect).__name__ for mcp in mcps]
    assert "DataPlatformInstanceClass" in aspect_types
    assert "DashboardInfoClass" in aspect_types
    assert "StatusClass" in aspect_types
    assert "SubTypesClass" in aspect_types


def test_create_exposure_mcps_with_missing_upstream():
    """Test create_exposure_mcps handles missing upstream node gracefully."""
    ctx = PipelineContext(run_id="test-run-id")
    config = DBTCoreConfig.model_validate(create_base_dbt_config())
    source = DBTCoreSource(config, ctx)

    exposure = DBTExposure(
        name="dashboard_with_missing_dep",
        unique_id="exposure.my_project.dashboard_with_missing_dep",
        type="dashboard",
        depends_on=["model.my_project.nonexistent_model"],
    )

    # Call with empty nodes map - triggers warning branch for missing upstream
    mcps = list(source.create_exposure_mcps([exposure], {}))

    # Should still generate MCPs, but without upstream lineage
    assert len(mcps) == 4  # No ownership or tags, so just 4 MCPs


def test_create_exposure_mcps_with_owner_name_only():
    """Test create_exposure_mcps when owner_name is set but owner_email is None."""
    ctx = PipelineContext(run_id="test-run-id")
    config = DBTCoreConfig.model_validate(create_base_dbt_config())
    source = DBTCoreSource(config, ctx)

    exposure = DBTExposure(
        name="dashboard_with_owner_name",
        unique_id="exposure.my_project.dashboard_with_owner_name",
        type="dashboard",
        owner_name="John Doe",  # Only owner_name, no owner_email
    )

    mcps = list(source.create_exposure_mcps([exposure], {}))

    # Should generate 5 MCPs: platform instance, dashboard info, status, subtypes, ownership
    assert len(mcps) == 5

    # Find ownership aspect
    ownership_mcp = next(
        (mcp for mcp in mcps if type(mcp.aspect).__name__ == "OwnershipClass"), None
    )
    assert ownership_mcp is not None
    assert ownership_mcp.aspect is not None
    assert isinstance(ownership_mcp.aspect, OwnershipClass)
    # Owner URN should be derived from owner_name: "john_doe"
    assert "john_doe" in ownership_mcp.aspect.owners[0].owner


def test_create_exposure_mcps_with_owner_extraction_disabled():
    """Test that enable_owner_extraction=False disables ownership for exposures."""
    ctx = PipelineContext(run_id="test-run-id")
    config_dict = create_base_dbt_config()
    config_dict["enable_owner_extraction"] = False
    config = DBTCoreConfig.model_validate(config_dict)
    source = DBTCoreSource(config, ctx)

    exposure = DBTExposure(
        name="dashboard_no_owner",
        unique_id="exposure.my_project.dashboard_no_owner",
        type="dashboard",
        owner_email="analytics@company.com",
    )

    mcps = list(source.create_exposure_mcps([exposure], {}))

    # Should generate 4 MCPs: platform instance, dashboard info, status, subtypes (no ownership)
    assert len(mcps) == 4

    # Verify no ownership aspect
    ownership_mcp = next(
        (mcp for mcp in mcps if type(mcp.aspect).__name__ == "OwnershipClass"), None
    )
    assert ownership_mcp is None


def test_create_exposure_mcps_with_strip_user_ids_from_email():
    """Test that strip_user_ids_from_email applies to exposure owners."""
    ctx = PipelineContext(run_id="test-run-id")
    config_dict = create_base_dbt_config()
    config_dict["strip_user_ids_from_email"] = True
    config = DBTCoreConfig.model_validate(config_dict)
    source = DBTCoreSource(config, ctx)

    exposure = DBTExposure(
        name="dashboard_stripped_owner",
        unique_id="exposure.my_project.dashboard_stripped_owner",
        type="dashboard",
        owner_email="analytics@company.com",
    )

    mcps = list(source.create_exposure_mcps([exposure], {}))

    # Find ownership aspect
    ownership_mcp = next(
        (mcp for mcp in mcps if type(mcp.aspect).__name__ == "OwnershipClass"), None
    )
    assert ownership_mcp is not None
    assert ownership_mcp.aspect is not None
    assert isinstance(ownership_mcp.aspect, OwnershipClass)
    # Owner URN should be stripped: "analytics" (not "analytics@company.com")
    assert ownership_mcp.aspect.owners[0].owner == "urn:li:corpuser:analytics"


def test_expand_run_results_paths_plain_paths():
    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "/path/to/run_results_1.json",
        "/path/to/run_results_2.json",
    ]

    result = source._expand_run_results_paths()
    assert result == [
        "/path/to/run_results_1.json",
        "/path/to/run_results_2.json",
    ]


def test_expand_run_results_paths_local_glob(tmp_path):
    results_dir = tmp_path / "results"
    for model in ["model_a", "model_b", "model_c"]:
        d = results_dir / model
        d.mkdir(parents=True)
        (d / "run_results.json").write_text("{}")

    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        str(results_dir / "*" / "run_results.json"),
    ]

    result = source._expand_run_results_paths()
    assert len(result) == 3
    assert all("run_results.json" in p for p in result)


def test_expand_run_results_paths_s3_glob():
    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "s3://bucket/results/*/run_results.json",
    ]
    source.config.aws_connection = mock.MagicMock()

    mock_s3_client = mock.MagicMock()
    source.config.aws_connection.get_s3_client.return_value = mock_s3_client

    mock_paginator = mock.MagicMock()
    mock_s3_client.get_paginator.return_value = mock_paginator
    mock_paginator.paginate.return_value = [
        {
            "Contents": [
                {"Key": "results/model_a/run_results.json"},
                {"Key": "results/model_b/run_results.json"},
            ]
        }
    ]

    result = source._expand_run_results_paths()
    assert result == [
        "s3://bucket/results/model_a/run_results.json",
        "s3://bucket/results/model_b/run_results.json",
    ]


def test_expand_run_results_paths_mixed(tmp_path):
    results_dir = tmp_path / "local_results"
    d = results_dir / "model_x"
    d.mkdir(parents=True)
    (d / "run_results.json").write_text("{}")

    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "/explicit/path/run_results.json",
        str(results_dir / "*" / "run_results.json"),
        "s3://bucket/results/*/run_results.json",
    ]
    source.config.aws_connection = mock.MagicMock()

    mock_s3_client = mock.MagicMock()
    source.config.aws_connection.get_s3_client.return_value = mock_s3_client

    mock_paginator = mock.MagicMock()
    mock_s3_client.get_paginator.return_value = mock_paginator
    mock_paginator.paginate.return_value = [
        {"Contents": [{"Key": "results/m1/run_results.json"}]}
    ]

    result = source._expand_run_results_paths()
    assert result[0] == "/explicit/path/run_results.json"
    assert "model_x" in result[1]
    assert result[2] == "s3://bucket/results/m1/run_results.json"


def test_expand_run_results_paths_http_glob_warns():
    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "https://example.com/results/*/run_results.json",
    ]

    result = source._expand_run_results_paths()
    assert result == []


def test_run_results_s3_glob_requires_aws_connection():
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "run_results_paths": ["s3://bucket/results/*/run_results.json"],
    }
    with pytest.raises(ValidationError, match="provide aws_connection"):
        DBTCoreConfig.model_validate(config_dict)


def test_run_results_s3_glob_valid_config():
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "dummy_platform",
        "run_results_paths": ["s3://bucket/results/*/run_results.json"],
        "aws_connection": {},
    }
    config = DBTCoreConfig.model_validate(config_dict)
    assert config.run_results_paths == ["s3://bucket/results/*/run_results.json"]


def test_expand_run_results_paths_s3_error_reports_failure():
    from botocore.exceptions import ClientError

    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "s3://bucket/results/*/run_results.json",
    ]
    source.config.aws_connection = mock.MagicMock()

    mock_s3_client = mock.MagicMock()
    source.config.aws_connection.get_s3_client.return_value = mock_s3_client

    mock_paginator = mock.MagicMock()
    mock_s3_client.get_paginator.return_value = mock_paginator
    mock_paginator.paginate.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "Access Denied"}},
        "ListObjectsV2",
    )

    result = source._expand_run_results_paths()
    assert result == []
    assert any("Cloud glob expansion failed" in str(f) for f in source.report.failures)


def test_expand_run_results_paths_missing_aws_connection():
    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "s3://bucket/results/*/run_results.json",
    ]
    source.config.aws_connection = None

    result = source._expand_run_results_paths()
    assert result == []
    assert any("Missing cloud connection" in str(f) for f in source.report.failures)


def _make_dbt_node(dbt_name, node_type="model", **overrides):
    defaults = dict(
        database=None,
        schema=None,
        name=dbt_name.split(".")[-1],
        alias=None,
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name=dbt_name,
        dbt_file_path=None,
        dbt_package_name=None,
        node_type=node_type,
        max_loaded_at=None,
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
    )
    defaults.update(overrides)
    return DBTNode(**defaults)


def test_create_test_entity_mcps_emits_assertion_ownership_from_test_owner():
    source = create_mocked_dbt_source()
    test_node = _make_dbt_node(
        "test.project.unique_my_model",
        node_type="test",
        owner="assertion_owner@example.com",
        upstream_nodes=["model.project.my_model"],
    )
    test_node.test_info = DBTTest(
        qualified_test_name="not_null", column_name="id", kw_args={}
    )
    model_node = _make_dbt_node("model.project.my_model")

    mcps = list(
        source.create_test_entity_mcps(
            [test_node], {"model.project.my_model": model_node}
        )
    )

    ownership_mcps = [mcp for mcp in mcps if isinstance(mcp.aspect, OwnershipClass)]
    assert len(ownership_mcps) == 1
    ownership_mcp = ownership_mcps[0]
    assert ownership_mcp.entityUrn is not None
    assert isinstance(ownership_mcp.aspect, OwnershipClass)
    assert ownership_mcp.entityUrn.startswith("urn:li:assertion:")
    assert ownership_mcp.aspect.owners[0].owner == (
        "urn:li:corpuser:assertion_owner@example.com"
    )
    assert ownership_mcp.aspect.owners[0].type == OwnershipTypeClass.DATAOWNER


def _described_test_with_result() -> Tuple[DBTNode, DBTNode]:
    test_node = _make_dbt_node(
        "test.project.not_null_my_model_id",
        node_type="test",
        owner="assertion_owner@example.com",
        description="Every row needs an id.",
        upstream_nodes=["model.project.my_model"],
    )
    test_node.test_info = DBTTest(
        qualified_test_name="not_null", column_name="id", kw_args={}
    )
    test_node.test_results = [
        DBTTestResult(
            invocation_id="inv-1",
            status="pass",
            execution_time=datetime(2024, 1, 1),
            native_results={},
        )
    ]
    return test_node, _make_dbt_node("model.project.my_model")


def _note_mcps(
    source: DBTCoreSource, test_node: DBTNode, model_node: DBTNode
) -> List[MetadataChangeProposalWrapper]:
    return [
        mcp
        for mcp in source.create_test_entity_mcps(
            [test_node], {"model.project.my_model": model_node}
        )
        if isinstance(mcp.aspect, AssertionNoteClass)
    ]


def _graph_with_note(
    source: DBTCoreSource, note: Optional[AssertionNoteClass], pipeline_name: str
) -> mock.MagicMock:
    graph = source.ctx.graph
    assert isinstance(graph, mock.MagicMock)
    graph.server_config.supports_feature.return_value = True

    def get_entities(entity_name, urns, aspects, with_system_metadata):
        if note is None:
            return {}
        return {
            urn: {
                AssertionNoteClass.ASPECT_NAME: (
                    note,
                    SystemMetadataClass(pipelineName=pipeline_name),
                )
            }
            for urn in urns
        }

    graph.get_entities.side_effect = get_entities
    return graph


def test_create_test_entity_mcps_keeps_results_when_note_read_fails():
    source = create_mocked_dbt_source()
    graph = _graph_with_note(source, None, "dbt-source")
    graph.get_entities.side_effect = RuntimeError("note read failed")
    test_node, model_node = _described_test_with_result()

    mcps = list(
        source.create_test_entity_mcps(
            [test_node], {"model.project.my_model": model_node}
        )
    )

    aspects = [mcp.aspect for mcp in mcps]
    assert any(isinstance(a, AssertionInfoClass) for a in aspects)
    assert any(isinstance(a, OwnershipClass) for a in aspects)
    assert any(isinstance(a, AssertionRunEventClass) for a in aspects)
    assert not any(isinstance(a, AssertionNoteClass) for a in aspects)
    assert not source.report.failures
    assert any(
        "Failed to read existing assertion notes" in str(w)
        for w in source.report.warnings
    )


def test_create_test_entity_mcps_skips_notes_without_server_support():
    test_node, model_node = _described_test_with_result()

    unsupported = create_mocked_dbt_source()
    graph = _graph_with_note(unsupported, None, "dbt-source")
    graph.server_config.supports_feature.return_value = False
    assert _note_mcps(unsupported, test_node, model_node) == []
    graph.get_entities.assert_not_called()

    no_graph = create_mocked_dbt_source()
    no_graph.ctx.graph = None
    assert _note_mcps(no_graph, test_node, model_node) == []
    assert any(
        "not written as assertion notes" in str(i) for i in no_graph.report.infos
    )

    supported = create_mocked_dbt_source()
    _graph_with_note(supported, None, "dbt-source")
    created = _note_mcps(supported, test_node, model_node)
    assert len(created) == 1
    assert isinstance(created[0].aspect, AssertionNoteClass)
    assert created[0].aspect.content == "Every row needs an id."


def test_create_test_entity_mcps_respects_note_ownership():
    test_node, model_node = _described_test_with_result()
    note = AssertionNoteClass(
        content="Old text.",
        lastModified=AuditStampClass(time=1, actor=mce_builder.SYSTEM_ACTOR),
    )

    # Written by this pipeline -> updated to the current dbt description.
    source = create_mocked_dbt_source()
    _graph_with_note(source, note, "dbt-source")
    own = _note_mcps(source, test_node, model_node)
    assert len(own) == 1
    assert isinstance(own[0].aspect, AssertionNoteClass)
    assert own[0].aspect.content == "Every row needs an id."

    # System-actor note from a different writer -> left alone.
    source = create_mocked_dbt_source()
    _graph_with_note(source, note, "other-writer")
    assert _note_mcps(source, test_node, model_node) == []

    # Last edited by a user, even though the write carries this pipeline's name -> left alone.
    user_note = AssertionNoteClass(
        content="Page the owning team.",
        lastModified=AuditStampClass(time=2, actor="urn:li:corpuser:jdoe"),
    )
    source = create_mocked_dbt_source()
    _graph_with_note(source, user_note, "dbt-source")
    assert _note_mcps(source, test_node, model_node) == []

    # No pipeline name -> an existing note can't be attributed, so it is left alone,
    # but a note is still created where none exists.
    source = create_mocked_dbt_source()
    source.ctx.pipeline_name = None
    _graph_with_note(source, note, "dbt-source")
    assert _note_mcps(source, test_node, model_node) == []
    source = create_mocked_dbt_source()
    source.ctx.pipeline_name = None
    _graph_with_note(source, None, "dbt-source")
    assert len(_note_mcps(source, test_node, model_node)) == 1


def test_create_test_entity_mcps_clears_note_after_last_description_removed():
    # No test in the project has a description any more; the note this pipeline
    # wrote earlier must still be read and cleared.
    test_node, model_node = _described_test_with_result()
    test_node.description = ""
    note = AssertionNoteClass(
        content="Old text.",
        lastModified=AuditStampClass(time=1, actor=mce_builder.SYSTEM_ACTOR),
    )
    source = create_mocked_dbt_source()
    _graph_with_note(source, note, "dbt-source")

    cleared = _note_mcps(source, test_node, model_node)

    assert len(cleared) == 1
    assert isinstance(cleared[0].aspect, AssertionNoteClass)
    assert cleared[0].aspect.content == ""


@pytest.mark.parametrize("has_description", [True, False])
def test_create_test_entity_mcps_server_check_failure_warns_only_with_descriptions(
    has_description: bool,
) -> None:
    test_node, model_node = _described_test_with_result()
    if not has_description:
        test_node.description = ""
    source = create_mocked_dbt_source()
    graph = _graph_with_note(source, None, "dbt-source")
    graph.server_config.supports_feature.side_effect = ValueError("bad version")

    assert _note_mcps(source, test_node, model_node) == []
    graph.get_entities.assert_not_called()
    warned = any(
        "Could not check server support for assertion notes" in str(w)
        for w in source.report.warnings
    )
    assert warned is has_description


@pytest.mark.parametrize(
    ("dbt_version", "reads_notes"),
    [("1.8.7", False), ("1.9.0b1", True), ("1.10.2", True), ("unknown", True)],
)
def test_create_test_entity_mcps_skips_note_reads_before_dbt_1_9(
    dbt_version: str, reads_notes: bool
) -> None:
    test_node, model_node = _described_test_with_result()
    source = create_mocked_dbt_source()
    source._current_project = dataclasses.replace(
        source._project, artifact_props={"manifest_version": dbt_version}
    )
    graph = _graph_with_note(source, None, "dbt-source")

    _note_mcps(source, test_node, model_node)

    assert graph.get_entities.called is reads_notes


def test_create_freshness_assertion_mcps_does_not_copy_source_owner():
    source = create_mocked_dbt_source()
    source_node = _make_dbt_node(
        "source.project.raw.users",
        node_type="source",
        owner="source_owner",
    )
    source_node.freshness_info = make_freshness_info()

    mcps = list(source.create_freshness_assertion_mcps([source_node]))

    assert not any(isinstance(mcp.aspect, OwnershipClass) for mcp in mcps)


def test_create_freshness_assertion_mcps_asserts_on_target_platform_instance():
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig(
        **create_base_dbt_config(),
        platform_instance="dbt-instance",
        target_platform_instance="warehouse-instance",
    )
    source = DBTCoreSource(config, ctx)
    source_node = _make_dbt_node(
        "source.project.raw.users",
        node_type="source",
        database="my_db",
        schema="raw",
    )
    source_node.freshness_info = make_freshness_info()

    mcps = list(source.create_freshness_assertion_mcps([source_node]))

    expected = mce_builder.make_dataset_urn_with_platform_instance(
        platform="postgres",
        name="my_db.raw.users",
        platform_instance="warehouse-instance",
        env="PROD",
    )
    infos = [m.aspect for m in mcps if isinstance(m.aspect, AssertionInfoClass)]
    events = [m.aspect for m in mcps if isinstance(m.aspect, AssertionRunEventClass)]
    assert len(infos) == 1 and len(events) == 1
    assert infos[0].customAssertion is not None
    assert infos[0].customAssertion.entity == expected
    assert events[0].asserteeUrn == expected


def test_load_run_results_skips_generate():
    run_results_json = {
        "args": {"which": "generate"},
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v5.json",
            "dbt_version": "1.7.0",
            "generated_at": "2024-01-01T00:00:00Z",
            "invocation_id": "abc-123",
        },
        "results": [],
    }
    nodes = [_make_dbt_node("model.project.my_model")]
    config = mock.MagicMock()
    load_run_results(config, run_results_json, {n.dbt_name: n for n in nodes})
    assert len(nodes[0].test_results) == 0
    assert len(nodes[0].model_performances) == 0


def test_load_run_results_with_test_and_model():
    run_results_json = {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v5.json",
            "dbt_version": "1.7.0",
            "generated_at": "2024-01-01T00:00:00Z",
            "invocation_id": "inv-001",
        },
        "results": [
            {
                "unique_id": "test.project.my_test",
                "status": "pass",
                "timing": [
                    {
                        "name": "execute",
                        "started_at": "2024-01-01T00:00:01Z",
                        "completed_at": "2024-01-01T00:00:02Z",
                    }
                ],
            },
            {
                "unique_id": "model.project.my_model",
                "status": "success",
                "timing": [
                    {
                        "name": "execute",
                        "started_at": "2024-01-01T00:00:03Z",
                        "completed_at": "2024-01-01T00:00:05Z",
                    }
                ],
            },
        ],
    }
    test_node = _make_dbt_node("test.project.my_test", node_type="test")
    test_node.test_info = DBTTest(
        qualified_test_name="dbt_utils.my_test", column_name=None, kw_args={}
    )
    model_node = _make_dbt_node("model.project.my_model")

    config = mock.MagicMock()
    load_run_results(
        config,
        run_results_json,
        {test_node.dbt_name: test_node, model_node.dbt_name: model_node},
    )

    assert len(test_node.test_results) == 1
    assert test_node.test_results[0].status == "pass"
    assert test_node.test_results[0].invocation_id == "inv-001"

    assert len(model_node.model_performances) == 1
    assert model_node.model_performances[0].status == "success"
    assert model_node.model_performances[0].run_id == "inv-001"


def test_load_run_results_malformed_result_attaches_nothing_from_the_file():
    run_results_json = {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v5.json",
            "dbt_version": "1.7.0",
            "generated_at": "2024-01-01T00:00:00Z",
            "invocation_id": "inv-005",
        },
        "results": [
            {
                "unique_id": "model.project.my_model",
                "status": "success",
                "timing": [
                    {
                        "name": "execute",
                        "started_at": "2024-01-01T00:00:03Z",
                        "completed_at": "2024-01-01T00:00:05Z",
                    }
                ],
            },
            {"status": "success"},
        ],
    }
    model_node = _make_dbt_node("model.project.my_model")

    with pytest.raises(ValidationError):
        load_run_results(
            mock.MagicMock(), run_results_json, {model_node.dbt_name: model_node}
        )

    assert model_node.model_performances == []


def test_load_run_results_failed_test():
    run_results_json = {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v5.json",
            "dbt_version": "1.7.0",
            "generated_at": "2024-01-01T00:00:00Z",
            "invocation_id": "inv-002",
        },
        "results": [
            {
                "unique_id": "test.project.failing_test",
                "status": "fail",
                "message": "Got 3 results, expected 0",
                "failures": 3,
                "timing": [],
            },
        ],
    }
    test_node = _make_dbt_node("test.project.failing_test", node_type="test")
    test_node.test_info = DBTTest(
        qualified_test_name="dbt_utils.failing_test", column_name=None, kw_args={}
    )

    config = mock.MagicMock()
    load_run_results(config, run_results_json, {test_node.dbt_name: test_node})

    assert len(test_node.test_results) == 1
    tr = test_node.test_results[0]
    assert tr.status == "fail"
    assert tr.native_results["message"] == "Got 3 results, expected 0"
    assert tr.native_results["failures"] == "3"


def test_load_run_results_skipped_test_has_no_result():
    # A skipped test (e.g. an upstream model failed in `dbt build`) never ran,
    # so it must not be reported as an assertion failure. Matches dbt Cloud.
    run_results_json = {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v5.json",
            "dbt_version": "1.7.0",
            "generated_at": "2024-01-01T00:00:00Z",
            "invocation_id": "inv-004",
        },
        "results": [
            {
                "unique_id": "test.project.skipped_test",
                "status": "skipped",
                "message": None,
                "failures": None,
                "timing": [],
            },
        ],
    }
    test_node = _make_dbt_node("test.project.skipped_test", node_type="test")
    test_node.test_info = DBTTest(
        qualified_test_name="dbt_utils.skipped_test", column_name=None, kw_args={}
    )

    load_run_results(
        mock.MagicMock(), run_results_json, {test_node.dbt_name: test_node}
    )

    assert test_node.test_results == []


def test_load_run_results_unknown_node_skipped():
    run_results_json = {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v5.json",
            "dbt_version": "1.7.0",
            "generated_at": "2024-01-01T00:00:00Z",
            "invocation_id": "inv-003",
        },
        "results": [
            {
                "unique_id": "model.project.missing_model",
                "status": "success",
                "timing": [
                    {
                        "name": "execute",
                        "started_at": "2024-01-01T00:00:01Z",
                        "completed_at": "2024-01-01T00:00:02Z",
                    }
                ],
            },
        ],
    }
    other_node = _make_dbt_node("model.project.other_model")
    # No matching node: the result is dropped rather than raising.
    load_run_results(
        mock.MagicMock(), run_results_json, {other_node.dbt_name: other_node}
    )

    assert other_node.model_performances == []
    assert other_node.test_results == []


def test_load_file_as_json_s3():
    mock_aws = mock.MagicMock()
    mock_s3_client = mock.MagicMock()
    mock_aws.get_s3_client.return_value = mock_s3_client
    mock_s3_client.get_object.return_value = {
        "Body": mock.MagicMock(read=mock.MagicMock(return_value=b'{"key": "value"}'))
    }

    result = load_file_as_json("s3://my-bucket/path/to/manifest.json", mock_aws)
    assert result == {"key": "value"}
    mock_s3_client.get_object.assert_called_once_with(
        Bucket="my-bucket", Key="path/to/manifest.json"
    )


def test_dbt_gcs_config():
    config_dict: dict = {
        "manifest_path": "gs://my-bucket/manifest.json",
        "catalog_path": "gs://my-bucket/catalog.json",
        "target_platform": "bigquery",
    }
    with pytest.raises(ValidationError, match="provide gcs_connection"):
        DBTCoreConfig.model_validate(config_dict)

    config_dict_valid = {
        **config_dict,
        "gcs_connection": {
            "credential": {
                "hmac_access_id": "test_id",
                "hmac_access_secret": "test_secret",
            },
        },
    }
    config = DBTCoreConfig.model_validate(config_dict_valid)
    assert config.gcs_connection is not None


def test_run_results_gcs_glob_requires_gcs_connection():
    config_dict = {
        "manifest_path": "dummy_path",
        "catalog_path": "dummy_path",
        "target_platform": "bigquery",
        "run_results_paths": ["gs://bucket/results/*/run_results.json"],
    }
    with pytest.raises(ValidationError, match="provide gcs_connection"):
        DBTCoreConfig.model_validate(config_dict)


def test_load_file_as_json_gcs():
    from datahub.ingestion.source.common.gcs_connection_config import (
        GCSConnectionConfig,
    )
    from datahub.ingestion.source.gcs.gcs_utils import HMACKey

    gcs_conn = GCSConnectionConfig(
        credential=HMACKey(hmac_access_id="test_id", hmac_access_secret="test_secret")
    )

    mock_s3_client = mock.MagicMock()
    mock_s3_client.get_object.return_value = {
        "Body": mock.MagicMock(
            read=mock.MagicMock(return_value=b'{"gcs_key": "gcs_value"}')
        )
    }

    with mock.patch.object(
        type(gcs_conn.s3_compatible_connection),
        "get_s3_client",
        return_value=mock_s3_client,
    ):
        result = load_file_as_json(
            "gs://my-gcs-bucket/path/to/manifest.json",
            None,
            gcs_conn,
        )
    assert result == {"gcs_key": "gcs_value"}
    mock_s3_client.get_object.assert_called_once_with(
        Bucket="my-gcs-bucket", Key="path/to/manifest.json"
    )


def test_expand_run_results_paths_gcs_glob():
    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "gs://bucket/results/*/run_results.json",
    ]
    source.config.gcs_connection = mock.MagicMock()

    mock_s3_compat = mock.MagicMock()
    source.config.gcs_connection.s3_compatible_connection = mock_s3_compat
    mock_s3_client = mock.MagicMock()
    mock_s3_compat.get_s3_client.return_value = mock_s3_client

    mock_paginator = mock.MagicMock()
    mock_s3_client.get_paginator.return_value = mock_paginator
    mock_paginator.paginate.return_value = [
        {
            "Contents": [
                {"Key": "results/model_a/run_results.json"},
                {"Key": "results/model_b/run_results.json"},
            ]
        }
    ]

    result = source._expand_run_results_paths()
    assert result == [
        "gs://bucket/results/model_a/run_results.json",
        "gs://bucket/results/model_b/run_results.json",
    ]


def test_expand_run_results_paths_gcs_error_reports_failure():
    from botocore.exceptions import ClientError

    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "gs://bucket/results/*/run_results.json",
    ]
    source.config.gcs_connection = mock.MagicMock()

    mock_s3_compat = mock.MagicMock()
    source.config.gcs_connection.s3_compatible_connection = mock_s3_compat
    mock_s3_client = mock.MagicMock()
    mock_s3_compat.get_s3_client.return_value = mock_s3_client

    mock_paginator = mock.MagicMock()
    mock_s3_client.get_paginator.return_value = mock_paginator
    mock_paginator.paginate.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "Access Denied"}},
        "ListObjectsV2",
    )

    result = source._expand_run_results_paths()
    assert result == []
    assert any("Cloud glob expansion failed" in str(f) for f in source.report.failures)


def test_expand_run_results_paths_missing_gcs_connection():
    source = create_mocked_dbt_source()
    source.config.run_results_paths = [
        "gs://bucket/results/*/run_results.json",
    ]
    source.config.gcs_connection = None

    result = source._expand_run_results_paths()
    assert result == []
    assert any("Missing cloud connection" in str(f) for f in source.report.failures)


def test_gcs_connection_config_builds_s3_compatible():
    from datahub.ingestion.source.common.gcs_connection_config import (
        GCSConnectionConfig,
    )
    from datahub.ingestion.source.gcs.gcs_utils import GCS_ENDPOINT_URL, HMACKey

    gcs_conn = GCSConnectionConfig(
        credential=HMACKey(
            hmac_access_id="my_access_id", hmac_access_secret="my_secret"
        )
    )
    s3_compat = gcs_conn.s3_compatible_connection

    assert s3_compat.aws_endpoint_url == GCS_ENDPOINT_URL
    assert s3_compat.aws_access_key_id == "my_access_id"
    assert s3_compat.aws_secret_access_key is not None
    assert s3_compat.aws_secret_access_key.get_secret_value() == "my_secret"
    assert s3_compat.aws_region == "auto"
    assert gcs_conn.s3_compatible_connection is s3_compat


def test_gcs_connection_config_endpoint_url_override():
    from datahub.ingestion.source.common.gcs_connection_config import (
        GCSConnectionConfig,
    )
    from datahub.ingestion.source.gcs.gcs_utils import HMACKey

    gcs_conn = GCSConnectionConfig(
        credential=HMACKey(
            hmac_access_id="my_access_id", hmac_access_secret="my_secret"
        ),
        endpoint_url="http://localhost:9100",
    )
    s3_compat = gcs_conn.s3_compatible_connection

    assert s3_compat.aws_endpoint_url == "http://localhost:9100"
    assert s3_compat.aws_region == "auto"


# =============================================================================
# Tests for catalog.json stats extraction (row_count, size_in_bytes)
# =============================================================================


def _create_manifest_entity(
    name: str = "my_model",
    materialized: str = "table",
) -> Dict[str, Any]:
    """Helper to create a manifest entity for stats tests."""
    return {
        "name": name,
        "database": "test_db",
        "schema": "test_schema",
        "resource_type": "model",
        "original_file_path": f"models/{name}.sql",
        "config": {"materialized": materialized},
        "description": "Test model",
        "meta": {},
        "tags": [],
    }


def _create_catalog_entity_with_stats(
    name: str = "my_model",
    catalog_type: str = "table",
    num_rows: Optional[float] = None,
    num_bytes: Optional[float] = None,
    include_rows: bool = True,
    include_bytes: bool = True,
) -> Dict[str, Any]:
    """Helper to create a catalog entity with stats for tests."""
    stats: Dict[str, Any] = {
        "has_stats": {
            "id": "has_stats",
            "label": "Has Stats?",
            "value": num_rows is not None or num_bytes is not None,
            "include": False,
            "description": "Indicates whether there are statistics",
        },
    }
    if num_rows is not None:
        stats["num_rows"] = {
            "id": "num_rows",
            "label": "# Rows",
            "value": num_rows,
            "include": include_rows,
            "description": "Approximate count of rows",
        }
    if num_bytes is not None:
        stats["num_bytes"] = {
            "id": "num_bytes",
            "label": "Approximate Size",
            "value": num_bytes,
            "include": include_bytes,
            "description": "Approximate size of table",
        }

    return {
        "metadata": {
            "type": catalog_type,
            "schema": "test_schema",
            "name": name,
            "database": "test_db",
            "comment": None,
        },
        "columns": {},
        "stats": stats,
    }


def test_extract_catalog_stats_with_row_count_and_size() -> None:
    """Test that stats are extracted when present in catalog.json."""
    manifest_entities = {"model.test.my_model": _create_manifest_entity()}
    catalog_entities = {
        "model.test.my_model": _create_catalog_entity_with_stats(
            num_rows=1000.0, num_bytes=50000.0
        )
    }

    report = DBTSourceReport()
    nodes = extract_dbt_entities(
        all_manifest_entities=manifest_entities,
        all_catalog_entities=catalog_entities,
        sources_results=[],
        manifest_adapter="bigquery",
        use_identifiers=False,
        tag_prefix="dbt:",
        only_include_if_in_catalog=False,
        include_database_name=True,
        report=report,
    )

    assert len(nodes) == 1
    node = nodes[0]
    assert node.row_count == 1000
    assert node.size_in_bytes == 50000


def test_extract_catalog_stats_without_stats() -> None:
    """Test that stats are None when not present in catalog.json."""
    manifest_entities = {
        "model.test.my_model": _create_manifest_entity(materialized="view")
    }
    catalog_entities = {
        "model.test.my_model": _create_catalog_entity_with_stats(catalog_type="view")
    }

    report = DBTSourceReport()
    nodes = extract_dbt_entities(
        all_manifest_entities=manifest_entities,
        all_catalog_entities=catalog_entities,
        sources_results=[],
        manifest_adapter="bigquery",
        use_identifiers=False,
        tag_prefix="dbt:",
        only_include_if_in_catalog=False,
        include_database_name=True,
        report=report,
    )

    assert len(nodes) == 1
    node = nodes[0]
    assert node.row_count is None
    assert node.size_in_bytes is None


def test_extract_catalog_stats_with_include_false() -> None:
    """Test that stats are not extracted when include=False."""
    manifest_entities = {"model.test.my_model": _create_manifest_entity()}
    catalog_entities = {
        "model.test.my_model": _create_catalog_entity_with_stats(
            num_rows=1000.0,
            num_bytes=50000.0,
            include_rows=False,
            include_bytes=False,
        )
    }

    report = DBTSourceReport()
    nodes = extract_dbt_entities(
        all_manifest_entities=manifest_entities,
        all_catalog_entities=catalog_entities,
        sources_results=[],
        manifest_adapter="bigquery",
        use_identifiers=False,
        tag_prefix="dbt:",
        only_include_if_in_catalog=False,
        include_database_name=True,
        report=report,
    )

    assert len(nodes) == 1
    node = nodes[0]
    # Stats should be None because include=False
    assert node.row_count is None
    assert node.size_in_bytes is None


def test_extract_catalog_stats_no_catalog() -> None:
    """Test that stats are None when no catalog is provided."""
    manifest_entities = {
        "model.test.my_model": _create_manifest_entity(materialized="ephemeral")
    }

    report = DBTSourceReport()
    nodes = extract_dbt_entities(
        all_manifest_entities=manifest_entities,
        all_catalog_entities=None,  # No catalog
        sources_results=[],
        manifest_adapter="bigquery",
        use_identifiers=False,
        tag_prefix="dbt:",
        only_include_if_in_catalog=False,
        include_database_name=True,
        report=report,
    )

    assert len(nodes) == 1
    node = nodes[0]
    assert node.row_count is None
    assert node.size_in_bytes is None


def test_extract_catalog_stats_partial_only_row_count() -> None:
    """Test extraction when only row count is present (no size)."""
    manifest_entities = {"model.test.my_model": _create_manifest_entity()}
    catalog_entities = {
        "model.test.my_model": _create_catalog_entity_with_stats(num_rows=500.0)
    }

    report = DBTSourceReport()
    nodes = extract_dbt_entities(
        all_manifest_entities=manifest_entities,
        all_catalog_entities=catalog_entities,
        sources_results=[],
        manifest_adapter="bigquery",
        use_identifiers=False,
        tag_prefix="dbt:",
        only_include_if_in_catalog=False,
        include_database_name=True,
        report=report,
    )

    assert len(nodes) == 1
    node = nodes[0]
    assert node.row_count == 500
    assert node.size_in_bytes is None  # Not present in catalog


_PROFILE_COLUMNS = ["col_a", "col_b", "col_c"]


def _run_dbt_core_and_get_profiles(
    tmp_path: pathlib.Path,
    adapter: str,
    catalog_nodes: Dict[str, Any],
) -> Tuple[List[DatasetProfileClass], DBTSourceReport]:
    manifest_node = {
        **_create_manifest_entity(name="my_model"),
        "unique_id": "model.test.my_model",
        "package_name": "test",
        "columns": {
            name: {
                "name": name,
                "data_type": "integer",
                "description": "",
                "meta": {},
                "tags": [],
            }
            for name in _PROFILE_COLUMNS
        },
        "compiled_code": "select 1 as col_a, 2 as col_b, 3 as col_c",
        "raw_code": "select 1 as col_a, 2 as col_b, 3 as col_c",
        "language": "sql",
        "original_file_path": "models/my_model.sql",
        "checksum": {"name": "none", "checksum": ""},
    }
    manifest = {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v11.json",
            "dbt_version": "1.8.0",
            "adapter_type": adapter,
            "project_name": "test",
            "generated_at": "2026-01-01T00:00:00.000000Z",
            "invocation_id": "invocation-1",
        },
        "nodes": {"model.test.my_model": manifest_node},
        "sources": {},
        "exposures": {},
        "metrics": {},
        "macros": {},
        "child_map": {},
        "parent_map": {},
        "disabled": {},
        "semantic_models": {},
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    catalog_path = tmp_path / "catalog.json"
    catalog_path.write_text(
        json.dumps(
            {
                "metadata": {
                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/catalog/v1.json",
                    "dbt_version": "1.8.0",
                    "generated_at": "2026-01-01T00:00:00.000000Z",
                    "invocation_id": "invocation-1",
                },
                "nodes": catalog_nodes,
                "sources": {},
            }
        )
    )

    source = DBTCoreSource(
        DBTCoreConfig(
            manifest_path=str(manifest_path),
            catalog_path=str(catalog_path),
            target_platform=adapter,
            write_semantics="OVERRIDE",
            enable_meta_mapping=False,
        ),
        PipelineContext(run_id="dbt-catalog-stats-profile"),
    )
    profiles = [
        wu.metadata.aspect
        for wu in source.get_workunits()
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, DatasetProfileClass)
    ]
    return profiles, source.report


def _catalog_entity_with_columns(**stats: Any) -> Dict[str, Any]:
    entity = _create_catalog_entity_with_stats(**stats)
    entity["columns"] = {
        name: {"name": name, "type": "integer", "index": index, "comment": None}
        for index, name in enumerate(_PROFILE_COLUMNS)
    }
    return entity


def test_catalog_stats_profile_has_row_count_size_and_column_count(
    tmp_path: pathlib.Path,
) -> None:
    profiles, report = _run_dbt_core_and_get_profiles(
        tmp_path,
        adapter="bigquery",
        catalog_nodes={
            "model.test.my_model": _catalog_entity_with_columns(
                num_rows=1234.0, num_bytes=98765.0
            )
        },
    )

    assert len(profiles) == 1
    assert profiles[0].rowCount == 1234
    assert profiles[0].sizeInBytes == 98765
    assert profiles[0].columnCount == 3
    assert report.catalog_stats_extracted == 1


def test_catalog_stats_profile_keeps_column_count_without_row_or_byte_stats(
    tmp_path: pathlib.Path,
) -> None:
    # Adapters such as postgres write only the synthetic has_stats entry, and
    # snowflake writes its stats under ids the connector does not read.
    profiles, report = _run_dbt_core_and_get_profiles(
        tmp_path,
        adapter="postgres",
        catalog_nodes={"model.test.my_model": _catalog_entity_with_columns()},
    )

    assert len(profiles) == 1
    assert profiles[0].columnCount == 3
    assert profiles[0].rowCount is None
    assert profiles[0].sizeInBytes is None
    assert report.catalog_stats_extracted == 0
    assert report.catalog_stats_column_count_only == 1
    assert report.catalog_stats_skipped_no_data == 0


def test_catalog_stats_profile_not_emitted_for_node_missing_from_catalog(
    tmp_path: pathlib.Path,
) -> None:
    # Columns of a node missing from the catalog come from the manifest, which
    # may list only some of them, so they are not a column count.
    profiles, report = _run_dbt_core_and_get_profiles(
        tmp_path, adapter="postgres", catalog_nodes={}
    )

    assert profiles == []
    assert report.catalog_stats_skipped_no_data == 1


def test_extract_dbt_entities_source_resolves_identifier() -> None:
    """A dbt source's physical table name lives in `identifier` (sources carry no
    `alias`). The connector must resolve to it so the warehouse URN/lineage points
    at the real table, even with the default use_identifiers=False. Regression for
    renamed sources (identifier != source name)."""
    manifest_entities = {
        "source.test.my_source.orders": {
            "name": "orders",
            "identifier": "orders_v2",
            "database": "my_db",
            "schema": "my_schema",
            "resource_type": "source",
            "original_file_path": "models/sources.yml",
        },
    }

    report = DBTSourceReport()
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

    assert len(nodes) == 1
    assert nodes[0].name == "orders_v2"


# =============================================================================
# Semantic Model Tests
# =============================================================================


def test_convert_semantic_model_fields_to_columns_basic():
    """Test converting semantic model entities, dimensions, and measures to columns."""
    definition = parse_semantic_model(
        {
            "entities": [
                {
                    "name": "order_id",
                    "type": "primary",
                    "description": "Primary order key",
                },
                {"name": "customer_id", "type": "foreign", "description": ""},
            ],
            "dimensions": [
                {
                    "name": "order_date",
                    "type": "time",
                    "description": "When order was placed",
                },
                {"name": "status", "type": "categorical", "description": ""},
            ],
            "measures": [
                {
                    "name": "total_revenue",
                    "agg": "sum",
                    "description": "Sum of order amounts",
                },
                {"name": "order_count", "agg": "count", "description": ""},
            ],
        }
    ).definition

    columns = convert_semantic_model_fields_to_columns(definition)

    assert len(columns) == 6

    order_id_col = next(c for c in columns if c.name == "order_id")
    assert order_id_col.data_type == "entity:primary"
    assert order_id_col.description == "Primary order key"

    customer_id_col = next(c for c in columns if c.name == "customer_id")
    assert customer_id_col.data_type == "entity:foreign"
    assert "Entity" in customer_id_col.description

    order_date_col = next(c for c in columns if c.name == "order_date")
    assert order_date_col.data_type == "dimension:time"
    assert order_date_col.description == "When order was placed"

    total_revenue_col = next(c for c in columns if c.name == "total_revenue")
    assert total_revenue_col.data_type == "measure:sum"
    assert total_revenue_col.description == "Sum of order amounts"


def test_convert_semantic_model_fields_empty_descriptions():
    """Test default description generation when descriptions are empty."""
    definition = parse_semantic_model(
        {
            "entities": [{"name": "id", "type": "primary", "description": ""}],
            "dimensions": [
                {"name": "category", "type": "categorical", "description": ""}
            ],
            "measures": [{"name": "total", "agg": "sum", "description": ""}],
        }
    ).definition

    columns = convert_semantic_model_fields_to_columns(definition)

    assert len(columns) == 3

    id_col = next(c for c in columns if c.name == "id")
    assert "Entity" in id_col.description
    assert "primary" in id_col.description

    category_col = next(c for c in columns if c.name == "category")
    assert "Dimension" in category_col.description
    assert "categorical" in category_col.description

    total_col = next(c for c in columns if c.name == "total")
    assert "Measure" in total_col.description
    assert "sum" in total_col.description


def test_extract_semantic_models_partial_node_relation():
    """Test fallback when node_relation has only database (schema from depends_on)."""
    manifest_semantic_models: Dict[str, Any] = {
        "semantic_model.my_project.partial_metrics": {
            "name": "partial_metrics",
            "description": "Test partial node_relation",
            "node_relation": {"database": "my_database"},
            "depends_on": {"nodes": ["model.my_project.ref_model"]},
            "entities": [],
            "dimensions": [],
            "measures": [{"name": "count", "agg": "count", "description": ""}],
            "tags": [],
            "meta": {},
        }
    }

    manifest_nodes: Dict[str, Any] = {
        "model.my_project.ref_model": {
            "database": "other_db",
            "schema": "ref_schema",
            "name": "ref_model",
        }
    }

    nodes = extract_semantic_models(
        manifest_semantic_models=manifest_semantic_models,
        manifest_nodes=manifest_nodes,
        manifest_adapter="snowflake",
        tag_prefix="",
    )

    assert len(nodes) == 1
    node = nodes[0]
    assert node.database == "my_database"
    assert node.schema == "ref_schema"
    assert node.dbt_adapter == "snowflake"


def _make_semantic_model_node(
    *,
    dbt_name: str = "semantic_model.my_project.order_metrics",
    name: str = "order_metrics",
    database: Optional[str] = "analytics",
    schema: Optional[str] = "public",
    convert_urns_to_lowercase: bool = False,
) -> DBTNode:
    return DBTNode(
        database=database,
        schema=schema,
        name=name,
        alias=name,
        dbt_name=dbt_name,
        dbt_adapter="postgres",
        node_type="semantic_model",
        max_loaded_at=None,
        materialization=None,
        comment="",
        description="",
        dbt_file_path="models/semantic_models/order_metrics.yml",
        catalog_type=None,
        language="yaml",
        raw_code=None,
        dbt_package_name="my_project",
        missing_from_catalog=False,
        owner=None,
        convert_urns_to_lowercase=convert_urns_to_lowercase,
    )


def test_semantic_model_urn_does_not_collide_with_its_model() -> None:
    """dbt's documented convention names a semantic model after the model it sits on.

    Both used to resolve to <database>.<schema>.<name>, so the semantic model - emitted
    last - silently overwrote the model's schema, subtype and properties.
    """
    model = DBTNode(
        database="pagila",
        schema="public",
        name="orders",
        alias="orders",
        dbt_name="model.my_project.orders",
        dbt_adapter="postgres",
        node_type="model",
        max_loaded_at=None,
        materialization="table",
        comment="",
        description="",
        dbt_file_path="models/orders.sql",
        catalog_type="table",
        language="sql",
        raw_code=None,
        dbt_package_name="my_project",
        missing_from_catalog=False,
        owner=None,
    )
    semantic_model = _make_semantic_model_node(
        dbt_name="semantic_model.my_project.orders",
        name="orders",
        database="pagila",
        schema="public",
    )

    assert model.get_urn("dbt", "PROD", None) != semantic_model.get_urn(
        "dbt", "PROD", None
    )
    assert semantic_model.get_urn("dbt", "PROD", None) == (
        "urn:li:dataset:(urn:li:dataPlatform:dbt,semantic_model.my_project.orders,PROD)"
    )


def test_semantic_model_urn_uses_dbt_unique_id() -> None:
    """The name is dbt's own unique id, as it already is for exposures."""
    assert _make_semantic_model_node().get_urn("dbt", "PROD", None) == (
        "urn:li:dataset:(urn:li:dataPlatform:dbt,"
        "semantic_model.my_project.order_metrics,PROD)"
    )


def test_semantic_model_urn_is_independent_of_database_and_schema() -> None:
    """dbt Cloud's Discovery API returns neither, and dbt Core derives them from the
    first upstream node it finds - so neither may take part in the identity."""
    with_warehouse_address = _make_semantic_model_node()
    without_warehouse_address = _make_semantic_model_node(database=None, schema=None)
    moved_to_another_schema = _make_semantic_model_node(schema="staging")

    urn = with_warehouse_address.get_urn("dbt", "PROD", None)
    assert without_warehouse_address.get_urn("dbt", "PROD", None) == urn
    assert moved_to_another_schema.get_urn("dbt", "PROD", None) == urn


def test_semantic_model_urn_with_platform_instance() -> None:
    """The instance is prefixed by the urn builder, not baked into the name."""
    assert _make_semantic_model_node().get_urn("dbt", "PROD", "my_instance") == (
        "urn:li:dataset:(urn:li:dataPlatform:dbt,"
        "my_instance.semantic_model.my_project.order_metrics,PROD)"
    )


def test_semantic_model_urn_respects_convert_urns_to_lowercase() -> None:
    node = _make_semantic_model_node(
        dbt_name="semantic_model.My_Project.Order_Metrics",
        convert_urns_to_lowercase=True,
    )
    assert node.get_urn("dbt", "PROD", None) == (
        "urn:li:dataset:(urn:li:dataPlatform:dbt,"
        "semantic_model.my_project.order_metrics,PROD)"
    )


def test_semantic_model_does_not_exist_in_target_platform() -> None:
    assert _make_semantic_model_node().exists_in_target_platform is False


def test_materialized_node_pattern_does_not_filter_semantic_models() -> None:
    """A semantic model has no materialized location, so the borrowed database/schema
    of the model it sits on must not decide whether it is ingested."""
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig(
        **create_base_dbt_config(),
        materialized_node_pattern={"database_pattern": {"deny": ["analytics"]}},
    )
    source = DBTCoreSource(config, ctx)

    assert source._is_allowed_materialized_node(_make_semantic_model_node()) is True


def test_dbt_semantic_model_subtype() -> None:
    """Test that semantic models get the correct SEMANTIC_MODEL subtype."""
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig(**create_base_dbt_config())
    source = DBTCoreSource(config, ctx)

    semantic_model_node = DBTNode(
        database="analytics",
        schema="public",
        name="order_metrics",
        alias="order_metrics",
        dbt_name="semantic_model.my_project.order_metrics",
        dbt_adapter="snowflake",
        node_type="semantic_model",  # The key difference from regular models
        max_loaded_at=None,
        materialization=None,  # Semantic models don't have materialization
        comment="",
        description="Order metrics semantic model",
        dbt_file_path=None,
        catalog_type=None,
        language="yaml",
        raw_code=None,
        dbt_package_name="my_project",
        missing_from_catalog=False,
        owner="",
    )

    subtype_wu = source._create_subType_wu(
        semantic_model_node,
        "urn:li:dataset:(urn:li:dataPlatform:dbt,semantic_model.my_project.order_metrics,PROD)",
    )

    assert subtype_wu is not None
    assert isinstance(subtype_wu.metadata, MetadataChangeProposalWrapper)
    aspect = subtype_wu.metadata.aspect
    assert aspect is not None
    assert isinstance(aspect, SubTypesClass)
    assert DatasetSubTypes.SEMANTIC_MODEL in aspect.typeNames


def test_extract_semantic_models_basic():
    """Test extracting semantic models from manifest.json."""
    manifest_semantic_models: Dict[str, Any] = {
        "semantic_model.my_project.order_metrics": {
            "name": "order_metrics",
            "description": "Metrics for order analysis",
            "node_relation": {
                "database": "analytics",
                "schema": "public",
                "alias": "order_metrics",
            },
            "depends_on": {"nodes": ["model.my_project.stg_orders"]},
            "entities": [
                {"name": "order_id", "type": "primary", "description": "Primary key"}
            ],
            "dimensions": [
                {"name": "order_date", "type": "time", "description": "Order date"}
            ],
            "measures": [
                {"name": "revenue", "agg": "sum", "description": "Total revenue"}
            ],
            "tags": ["metrics", "orders"],
            "config": {
                "enabled": True,
                "meta": {"team": "analytics", "owner": "@data-team"},
            },
            "original_file_path": "models/semantic_models/order_metrics.yml",
        }
    }

    manifest_nodes: Dict[str, Any] = {
        "model.my_project.stg_orders": {
            "database": "analytics",
            "schema": "staging",
            "name": "stg_orders",
        }
    }

    nodes = extract_semantic_models(
        manifest_semantic_models=manifest_semantic_models,
        manifest_nodes=manifest_nodes,
        manifest_adapter="snowflake",
        tag_prefix="dbt:",
    )

    assert len(nodes) == 1
    node = nodes[0]

    assert node.name == "order_metrics"
    assert node.description == "Metrics for order analysis"
    assert node.node_type == "semantic_model"
    assert node.database == "analytics"
    assert node.dbt_adapter == "snowflake"
    assert node.schema == "public"
    assert node.language == "yaml"
    assert node.materialization is None

    # Check columns were converted from entities/dimensions/measures
    assert len(node.columns) == 3
    column_names = [c.name for c in node.columns]
    assert "order_id" in column_names
    assert "order_date" in column_names
    assert "revenue" in column_names

    # Check tags have prefix
    assert "dbt:metrics" in node.tags
    assert "dbt:orders" in node.tags

    # Check meta is read from config.meta
    assert node.meta == {"team": "analytics", "owner": "@data-team"}
    assert node.owner == "@data-team"


def test_extract_semantic_models_config_meta():
    """Test that meta is read from config.meta (not top-level) matching real dbt manifests."""
    manifest_semantic_models: Dict[str, Any] = {
        "semantic_model.my_project.revenue_metrics": {
            "name": "revenue_metrics",
            "description": "Revenue metrics",
            "node_relation": {
                "database": "analytics",
                "schema": "public",
                "alias": "revenue_metrics",
            },
            "depends_on": {"nodes": ["model.my_project.fct_revenue"]},
            "entities": [
                {"name": "order_id", "type": "primary", "description": "Primary key"}
            ],
            "dimensions": [],
            "measures": [
                {"name": "total_revenue", "agg": "sum", "description": "Total revenue"}
            ],
            "config": {
                "enabled": True,
                "meta": {"team": "analytics", "owner": "@alice"},
            },
            "original_file_path": "models/semantic_models/revenue_metrics.yml",
            "package_name": "my_project",
        }
    }

    manifest_nodes: Dict[str, Any] = {
        "model.my_project.fct_revenue": {
            "database": "analytics",
            "schema": "public",
            "name": "fct_revenue",
        }
    }

    nodes = extract_semantic_models(
        manifest_semantic_models=manifest_semantic_models,
        manifest_nodes=manifest_nodes,
        manifest_adapter="snowflake",
        tag_prefix="dbt:",
    )

    assert len(nodes) == 1
    node = nodes[0]

    assert node.meta == {"team": "analytics", "owner": "@alice"}
    assert node.owner == "@alice"
    assert node.tags == []


def test_extract_semantic_models_fallback_to_depends_on():
    """Test extracting semantic models when node_relation is missing db/schema."""
    manifest_semantic_models: Dict[str, Any] = {
        "semantic_model.my_project.customer_metrics": {
            "name": "customer_metrics",
            "description": "Customer metrics",
            "node_relation": {},  # Empty - should fallback to depends_on
            "depends_on": {"nodes": ["model.my_project.dim_customers"]},
            "entities": [{"name": "customer_id", "type": "primary", "description": ""}],
            "dimensions": [],
            "measures": [{"name": "count", "agg": "count", "description": ""}],
            "tags": [],
            "meta": {},
            "original_file_path": "models/semantic_models/customer_metrics.yml",
            "package_name": "my_project",
        }
    }

    # The referenced model has database/schema info
    manifest_nodes: Dict[str, Any] = {
        "model.my_project.dim_customers": {
            "database": "warehouse",
            "schema": "analytics",
            "name": "dim_customers",
        }
    }

    nodes = extract_semantic_models(
        manifest_semantic_models=manifest_semantic_models,
        manifest_nodes=manifest_nodes,
        manifest_adapter="postgres",
        tag_prefix="dbt:",
    )

    assert len(nodes) == 1
    node = nodes[0]

    assert node.database == "warehouse"
    assert node.schema == "analytics"
    assert node.name == "customer_metrics"
    assert node.node_type == "semantic_model"


def test_extract_semantic_models_no_db_schema():
    """Test extracting semantic models when neither node_relation nor depends_on has db/schema."""
    manifest_semantic_models: Dict[str, Any] = {
        "semantic_model.my_project.orphan_metrics": {
            "name": "orphan_metrics",
            "description": "Orphan metrics",
            "node_relation": {},
            "depends_on": {"nodes": []},  # No dependencies
            "entities": [],
            "dimensions": [],
            "measures": [{"name": "count", "agg": "count", "description": ""}],
            "tags": [],
            "meta": {},
        }
    }

    nodes = extract_semantic_models(
        manifest_semantic_models=manifest_semantic_models,
        manifest_nodes={},
        manifest_adapter=None,
        tag_prefix="",
    )

    assert len(nodes) == 1
    node = nodes[0]

    assert node.database is None
    assert node.schema is None
    assert node.dbt_adapter is None
    assert node.name == "orphan_metrics"


def test_dbt_entities_enabled_semantic_models_default():
    """Test that semantic models are enabled by default."""
    config = DBTEntitiesEnabled()
    assert config.semantic_models == EmitDirective.YES
    assert config.can_emit_semantic_models is True
    assert config.can_emit_node_type("semantic_model") is True


def test_dbt_entities_enabled_semantic_models_disabled():
    """Test disabling semantic models emission."""
    config = DBTEntitiesEnabled(semantic_models=EmitDirective.NO)
    assert config.semantic_models == EmitDirective.NO
    assert config.can_emit_semantic_models is False
    assert config.can_emit_node_type("semantic_model") is False


def test_dbt_entities_enabled_semantic_models_only():
    """Test setting semantic models to ONLY mode."""
    config = DBTEntitiesEnabled(semantic_models=EmitDirective.ONLY)

    # ONLY directive should be converted to YES, others to NO
    assert config.semantic_models == EmitDirective.YES
    assert config.can_emit_semantic_models is True
    assert config.can_emit_node_type("semantic_model") is True

    # Other node types should be disabled
    assert config.models == EmitDirective.NO
    assert config.sources == EmitDirective.NO
    assert config.can_emit_node_type("model") is False


def test_dbt_cloud_parse_semantic_model_node():
    """Test parsing semantic model nodes from dbt Cloud GraphQL response."""
    config = DBTCloudConfig(
        access_url="https://cloud.getdbt.com",
        token="dummy_token",
        account_id=123456,
        project_id=1234567,
        job_id=12345678,
        target_platform="snowflake",
    )
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="test-pipeline")
    source = DBTCloudSource(config, ctx)

    # Mock semantic model node from GraphQL (no database/schema - API doesn't expose these)
    semantic_model_node = {
        "uniqueId": "semantic_model.my_project.order_metrics",
        "name": "order_metrics",
        "description": "Order metrics for analysis",
        "resourceType": "semantic_model",
        "packageName": "my_project",
        "meta": {},
        "tags": ["metrics"],
        "dependsOn": ["model.my_project.stg_orders"],
        "entities": [
            {
                "name": "order_id",
                "type": "primary",
                "description": "Primary key",
                "expr": "order_id",
            }
        ],
        "dimensions": [
            {
                "name": "order_date",
                "type": "time",
                "description": "Order date",
                "expr": "order_date",
                "typeParams": {},
            }
        ],
        "measures": [
            {
                "name": "total_revenue",
                "agg": "sum",
                "description": "Total revenue",
                "expr": "amount",
                "createMetric": True,
            }
        ],
    }

    node = source._parse_into_dbt_node(semantic_model_node)

    assert node.name == "order_metrics"
    assert node.node_type == "semantic_model"
    assert (
        node.database is None
    )  # dbt Cloud API doesn't expose database for semantic models
    assert (
        node.schema is None
    )  # dbt Cloud API doesn't expose schema for semantic models
    assert node.materialization is None
    assert node.language == "yaml"
    assert len(node.columns) == 3

    # The urn comes from dbt's unique id, so it is well-defined even though the
    # Discovery API gives us no database or schema to build a warehouse address from.
    assert node.get_urn("dbt", "PROD", None) == (
        "urn:li:dataset:(urn:li:dataPlatform:dbt,"
        "semantic_model.my_project.order_metrics,PROD)"
    )

    # Verify columns were converted correctly
    column_names = [c.name for c in node.columns]
    assert "order_id" in column_names
    assert "order_date" in column_names
    assert "total_revenue" in column_names

    # The typed definition is kept alongside the flattened columns, read from
    # the Discovery API's camelCase keys.
    assert node.semantic_model_def is not None
    assert node.semantic_model_def.entities[0].is_key
    assert node.semantic_model_def.measures[0].create_metric


@pytest.mark.parametrize(
    ("depends_on", "expected_test_name"),
    [
        pytest.param(
            ["macro.dbt.test_not_null", "model.my_project.orders"],
            "not_null",
            id="builtin-generic",
        ),
        pytest.param(
            ["macro.dbt_utils.test_expression_is_true", "model.my_project.orders"],
            "dbt_utils.test_expression_is_true",
            id="package-generic",
        ),
        pytest.param(
            ["macro.my_project.cents_to_dollars", "model.my_project.orders"],
            "",
            id="singular-calling-a-macro",
        ),
        pytest.param(["model.my_project.orders"], "", id="singular"),
    ],
)
def test_dbt_cloud_extract_test_info_test_type(
    depends_on: List[str], expected_test_name: str
) -> None:
    config = DBTCloudConfig(
        access_url="https://cloud.getdbt.com",
        token="dummy_token",
        account_id=123456,
        project_id=1234567,
        job_id=12345678,
        target_platform="snowflake",
    )
    source = DBTCloudSource(
        config, PipelineContext(run_id="test-run-id", pipeline_name="test-pipeline")
    )

    test_info, _ = source._extract_test_info(
        {"dependsOn": depends_on, "columnName": None, "skip": True}
    )

    assert test_info is not None
    assert test_info.qualified_test_name == expected_test_name
    if not expected_test_name:
        # A singular test's name is its file name, never a custom title.
        assert not is_custom_test_name(
            "assert_orders_positive", test_info, ["model.my_project.orders"]
        )


def test_dbt_cloud_semantic_model_column_types():
    """Test that semantic model columns have correct data types."""
    config = DBTCloudConfig(
        access_url="https://cloud.getdbt.com",
        token="dummy_token",
        account_id=123456,
        project_id=1234567,
        job_id=12345678,
        target_platform="snowflake",
    )
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="test-pipeline")
    source = DBTCloudSource(config, ctx)

    semantic_model_node = {
        "uniqueId": "semantic_model.my_project.test_metrics",
        "name": "test_metrics",
        "description": "",
        "resourceType": "semantic_model",
        "packageName": "my_project",
        "meta": {},
        "tags": [],
        "dependsOn": [],
        "entities": [{"name": "id", "type": "primary", "description": "", "expr": ""}],
        "dimensions": [
            {
                "name": "category",
                "type": "categorical",
                "description": "",
                "expr": "",
                "typeParams": {},
            }
        ],
        "measures": [
            {
                "name": "count",
                "agg": "count",
                "description": "",
                "expr": "",
                "createMetric": False,
            }
        ],
    }

    node = source._parse_into_dbt_node(semantic_model_node)

    # Find columns by name
    id_col = next(c for c in node.columns if c.name == "id")
    category_col = next(c for c in node.columns if c.name == "category")
    count_col = next(c for c in node.columns if c.name == "count")

    assert id_col.data_type == "entity:primary"
    assert category_col.data_type == "dimension:categorical"
    assert count_col.data_type == "measure:count"


def test_dbt_common_semantic_model_subtype_assignment():
    """Test that _create_subType_wu assigns correct subtypes for different node types."""
    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    config = DBTCoreConfig(**create_base_dbt_config())
    source = DBTCoreSource(config, ctx)

    # Test with different node types
    # For model/source/seed/snapshot, subtype is node_type.capitalize()
    # For semantic_model, subtype is DatasetSubTypes.SEMANTIC_MODEL
    test_cases = [
        ("model", "Model"),
        ("source", "Source"),
        ("seed", "Seed"),
        ("snapshot", "Snapshot"),
        ("semantic_model", DatasetSubTypes.SEMANTIC_MODEL),
    ]

    for node_type, expected_subtype in test_cases:
        node = DBTNode(
            database="test_db",
            schema="test_schema",
            name="test_node",
            alias=None,
            comment="",
            description="",
            language="sql" if node_type != "semantic_model" else "yaml",
            raw_code=None,
            compiled_code=None,
            dbt_adapter="snowflake" if node_type != "semantic_model" else None,
            dbt_name=f"{node_type}.my_project.test_node",
            dbt_file_path=None,
            dbt_package_name="my_project",
            node_type=node_type,
            max_loaded_at=None,
            materialization="table" if node_type == "model" else None,
            catalog_type=None,
            missing_from_catalog=False,
            meta={},
            query_tag={},
            tags=[],
            owner=None,
            columns=[],
        )

        wu = source._create_subType_wu(
            node, f"urn:li:dataset:(urn:li:dataPlatform:dbt,test.{node_type},PROD)"
        )

        assert wu is not None
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        aspect = wu.metadata.aspect
        assert isinstance(aspect, SubTypesClass)
        assert expected_subtype in aspect.typeNames, f"Failed for node_type={node_type}"


def _make_dbt_node_with_meta(
    meta: Dict[str, Any],
    columns: Optional[List[DBTColumn]] = None,
) -> DBTNode:
    """Build a minimal DBTNode for testing meta-mapping wiring."""
    return DBTNode(
        dbt_name="model.my_project.orders",
        dbt_adapter="snowflake",
        node_type="model",
        max_loaded_at=None,
        comment="",
        description="",
        upstream_nodes=[],
        materialization="table",
        columns=columns or [],
        meta=meta,
        query_tag={},
        tags=[],
        owner="",
        language="sql",
        database="my_db",
        schema="public",
        name="orders",
        alias=None,
        raw_code=None,
        compiled_code=None,
        dbt_file_path="/models/orders.sql",
        dbt_package_name="my_project",
        catalog_type=None,
        missing_from_catalog=False,
    )


def test_dbt_meta_mapping_add_structured_property_model_level():
    """meta_mapping with add_structured_property emits a StructuredProperties aspect on the dataset."""
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = True
    config_dict["meta_mapping"] = {
        "data_load_frequency": {
            "match": ".*",
            "operation": "add_structured_property",
            "config": {
                "structured_property_urn": (
                    "urn:li:structuredProperty:io.acme.data_load_frequency"
                ),
            },
        },
    }
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))
    node = _make_dbt_node_with_meta({"data_load_frequency": "hourly"})

    meta_aspects = OperationProcessor(
        source.config.meta_mapping,
        source.config.tag_prefix,
        "SOURCE_CONTROL",
        source.config.strip_user_ids_from_email,
        match_nested_props=True,
    ).process(node.meta)

    aspects = source._generate_base_dbt_aspects(
        node,
        platform="dbt",
        meta_aspects=meta_aspects,
    )

    sp_aspects = [a for a in aspects if isinstance(a, StructuredPropertiesClass)]
    assert len(sp_aspects) == 1
    assignment = sp_aspects[0].properties[0]
    assert (
        assignment.propertyUrn
        == "urn:li:structuredProperty:io.acme.data_load_frequency"
    )
    assert list(assignment.values) == ["hourly"]


def test_dbt_meta_mapping_add_structured_property_disabled_when_meta_mapping_off():
    """With enable_meta_mapping=False, a populated SP aspect in meta_aspects must
    still be dropped. Feeding a non-empty aspect (not {}) ensures the test
    exercises the flag guard rather than short-circuiting on a None lookup."""
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = False  # disabled
    config_dict["meta_mapping"] = {
        "data_load_frequency": {
            "match": ".*",
            "operation": "add_structured_property",
            "config": {
                "structured_property_urn": (
                    "urn:li:structuredProperty:io.acme.data_load_frequency"
                ),
            },
        },
    }
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))
    node = _make_dbt_node_with_meta({"data_load_frequency": "hourly"})

    pre_computed_sp_aspect = StructuredPropertiesClass(
        properties=[
            StructuredPropertyValueAssignmentClass(
                propertyUrn="urn:li:structuredProperty:io.acme.data_load_frequency",
                values=["hourly"],
            )
        ]
    )
    aspects = source._generate_base_dbt_aspects(
        node,
        platform="dbt",
        meta_aspects={
            Constants.ADD_STRUCTURED_PROPERTY_OPERATION: pre_computed_sp_aspect,
        },
    )

    # Guard must drop the aspect because enable_meta_mapping is False.
    assert not any(isinstance(a, StructuredPropertiesClass) for a in aspects)


def test_dbt_column_meta_mapping_add_structured_property_emits_schema_field_mcp():
    """column_meta_mapping with add_structured_property emits an MCP per matching column,
    keyed on the schemaField URN."""
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = True
    config_dict["column_meta_mapping"] = {
        "pii": {
            "match": True,
            "operation": "add_structured_property",
            "config": {
                "structured_property_urn": "urn:li:structuredProperty:io.acme.pii",
                "value": "true",
            },
        },
    }
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))

    node = _make_dbt_node_with_meta(
        meta={},
        columns=[
            DBTColumn(
                name="email",
                comment="",
                description="",
                index=0,
                data_type="VARCHAR",
                meta={"pii": True},
            ),
            DBTColumn(
                name="created_at",
                comment="",
                description="",
                index=1,
                data_type="TIMESTAMP",
                meta={"pii": False},
            ),
        ],
    )
    dataset_urn = "urn:li:dataset:(urn:li:dataPlatform:dbt,my_db.public.orders,PROD)"

    mcps = list(source._create_column_structured_property_mcps(node, dataset_urn))
    assert len(mcps) == 1
    assert mcps[0].entityUrn == f"urn:li:schemaField:({dataset_urn},email)"
    assert isinstance(mcps[0].aspect, StructuredPropertiesClass)
    assignment = mcps[0].aspect.properties[0]
    assert assignment.propertyUrn == "urn:li:structuredProperty:io.acme.pii"
    assert list(assignment.values) == ["true"]


def test_dbt_column_meta_mapping_no_mapping_yields_nothing():
    """If column_meta_mapping is empty, no MCPs are emitted."""
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = True
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))
    node = _make_dbt_node_with_meta(
        meta={},
        columns=[
            DBTColumn(
                name="email",
                comment="",
                description="",
                index=0,
                data_type="VARCHAR",
                meta={"pii": True},
            )
        ],
    )

    mcps = list(
        source._create_column_structured_property_mcps(
            node,
            "urn:li:dataset:(urn:li:dataPlatform:dbt,my_db.public.orders,PROD)",
        )
    )
    assert mcps == []


def test_dbt_column_meta_mapping_add_structured_property_skips_columns_without_meta():
    """Columns with no `meta` are silently skipped — most columns won't have
    meta, so this is the common path and must not log warnings."""
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = True
    config_dict["column_meta_mapping"] = {
        "pii": {
            "match": True,
            "operation": "add_structured_property",
            "config": {
                "structured_property_urn": "urn:li:structuredProperty:io.acme.pii",
                "value": "true",
            },
        },
    }
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))

    node = _make_dbt_node_with_meta(
        meta={},
        columns=[
            DBTColumn(
                name="id",
                comment="",
                description="",
                index=0,
                data_type="BIGINT",
                meta={},  # no meta
            ),
            DBTColumn(
                name="email",
                comment="",
                description="",
                index=1,
                data_type="VARCHAR",
                meta={"pii": True},
            ),
        ],
    )

    mcps = list(
        source._create_column_structured_property_mcps(
            node,
            "urn:li:dataset:(urn:li:dataPlatform:dbt,my_db.public.orders,PROD)",
        )
    )
    assert len(mcps) == 1
    assert mcps[0].entityUrn is not None and "email" in mcps[0].entityUrn


def test_dbt_column_meta_mapping_add_structured_property_lowercases_field_name():
    """When `convert_column_urns_to_lowercase=True`, the emitted schemaField
    URN uses the lowercased column name. This must stay in sync with how
    SchemaMetadata fields are emitted so they refer to the same entity."""
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = True
    config_dict["convert_column_urns_to_lowercase"] = True
    config_dict["column_meta_mapping"] = {
        "pii": {
            "match": True,
            "operation": "add_structured_property",
            "config": {
                "structured_property_urn": "urn:li:structuredProperty:io.acme.pii",
                "value": "true",
            },
        },
    }
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))
    node = _make_dbt_node_with_meta(
        meta={},
        columns=[
            DBTColumn(
                name="CustomerEmail",
                comment="",
                description="",
                index=0,
                data_type="VARCHAR",
                meta={"pii": True},
            ),
        ],
    )
    dataset_urn = "urn:li:dataset:(urn:li:dataPlatform:dbt,my_db.public.orders,PROD)"

    mcps = list(source._create_column_structured_property_mcps(node, dataset_urn))
    assert len(mcps) == 1
    assert mcps[0].entityUrn == f"urn:li:schemaField:({dataset_urn},customeremail)"


def test_dbt_column_meta_processed_once_per_column_across_schema_and_sp():
    """When a pre-computed column_meta_aspects dict is threaded in, neither
    get_schema_metadata nor _create_column_structured_property_mcps may re-run
    the processor on column.meta. Regression guard for the DRY/perf fix."""
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = True
    config_dict["column_meta_mapping"] = {
        "pii": {
            "match": True,
            "operation": "add_structured_property",
            "config": {
                "structured_property_urn": "urn:li:structuredProperty:io.acme.pii",
                "value": "true",
            },
        },
    }
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))
    node = _make_dbt_node_with_meta(
        meta={},
        columns=[
            DBTColumn(
                name=f"col_{i}",
                comment="",
                description="",
                index=i,
                data_type="VARCHAR",
                meta={"pii": True},
            )
            for i in range(5)
        ],
    )

    column_meta_aspects = source._extract_column_meta_aspects(node)
    assert set(column_meta_aspects.keys()) == {f"col_{i}" for i in range(5)}

    # Patch the cached processor's `process` to fail if called again after
    # the pre-computation above.
    with mock.patch.object(
        source._column_meta_action_processor,
        "process",
        side_effect=AssertionError("process() must not be called again"),
    ):
        source._generate_base_dbt_aspects(
            node,
            platform="dbt",
            meta_aspects={},
            column_meta_aspects=column_meta_aspects,
        )
        mcps = list(
            source._create_column_structured_property_mcps(
                node,
                "urn:li:dataset:(urn:li:dataPlatform:dbt,my_db.public.orders,PROD)",
                column_meta_aspects=column_meta_aspects,
            )
        )
        assert len(mcps) == 5


def _make_dbt_model_node(dbt_name: str, upstream_nodes: List[str]) -> DBTNode:
    return DBTNode(
        database="db",
        schema="schema",
        name=dbt_name,
        alias=None,
        comment="",
        description="",
        language="sql",
        raw_code=None,
        dbt_adapter="postgres",
        dbt_name=dbt_name,
        dbt_file_path=None,
        dbt_package_name="my_project",
        node_type="model",
        max_loaded_at=None,
        materialization="table",
        catalog_type=None,
        missing_from_catalog=False,
        owner=None,
        upstream_nodes=upstream_nodes,
    )


def test_skip_missing_upstreams_in_lineage_config():
    # Works without skip_sources_in_lineage — logs a warning but does not raise
    config = DBTCoreConfig.model_validate(
        {
            "manifest_path": "dummy_path",
            "catalog_path": "dummy_path",
            "target_platform": "postgres",
            "skip_missing_upstreams_in_lineage": True,
        }
    )
    assert config.skip_missing_upstreams_in_lineage is True

    # Recommended combination — no warning logged
    config = DBTCoreConfig.model_validate(
        {
            "manifest_path": "dummy_path",
            "catalog_path": "dummy_path",
            "target_platform": "postgres",
            "skip_missing_upstreams_in_lineage": True,
            "skip_sources_in_lineage": True,
            "entities_enabled": {"sources": "NO"},
        }
    )
    assert config.skip_missing_upstreams_in_lineage is True
    assert config.skip_sources_in_lineage is True


def test_skip_missing_upstreams_in_lineage_filters_missing():
    """Upstream URNs that do not exist in DataHub are excluded from lineage."""
    graph = mock.MagicMock()
    existing_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,db.schema.existing,PROD)"
    )
    missing_urn = "urn:li:dataset:(urn:li:dataPlatform:postgres,db.schema.missing,PROD)"
    graph.exists.side_effect = lambda urn: urn == existing_urn

    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    ctx.graph = graph

    config = DBTCoreConfig.model_validate(
        {
            **create_base_dbt_config(),
            "skip_missing_upstreams_in_lineage": True,
            "skip_sources_in_lineage": True,
            "entities_enabled": {"sources": "NO"},
        }
    )
    source = DBTCoreSource(config, ctx)

    existing_node = _make_dbt_model_node("existing", [])
    missing_node = _make_dbt_model_node("missing", [])
    downstream_node = _make_dbt_model_node("downstream", ["existing", "missing"])
    all_nodes_map = {
        "existing": existing_node,
        "missing": missing_node,
        "downstream": downstream_node,
    }

    lineage = source._create_lineage_aspect_for_dbt_node(downstream_node, all_nodes_map)

    assert lineage is not None
    upstream_datasets = {u.dataset for u in lineage.upstreams}
    assert existing_urn in upstream_datasets
    assert missing_urn not in upstream_datasets
    assert source.report.lineage_upstreams_skipped_missing == 1


def test_skip_missing_upstreams_in_lineage_all_missing_returns_none():
    """When all upstreams are missing, lineage aspect is None (no empty stub emitted)."""
    graph = mock.MagicMock()
    graph.exists.return_value = False

    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    ctx.graph = graph

    config = DBTCoreConfig.model_validate(
        {
            **create_base_dbt_config(),
            "skip_missing_upstreams_in_lineage": True,
            "skip_sources_in_lineage": True,
            "entities_enabled": {"sources": "NO"},
        }
    )
    source = DBTCoreSource(config, ctx)

    upstream_node = _make_dbt_model_node("upstream", [])
    downstream_node = _make_dbt_model_node("downstream", ["upstream"])
    all_nodes_map = {"upstream": upstream_node, "downstream": downstream_node}

    lineage = source._create_lineage_aspect_for_dbt_node(downstream_node, all_nodes_map)

    assert lineage is None
    assert source.report.lineage_upstreams_skipped_missing == 1


def test_skip_missing_upstreams_existence_is_cached():
    """graph.exists() is called only once per unique upstream URN."""
    graph = mock.MagicMock()
    graph.exists.return_value = True

    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    ctx.graph = graph

    config = DBTCoreConfig.model_validate(
        {
            **create_base_dbt_config(),
            "skip_missing_upstreams_in_lineage": True,
            "skip_sources_in_lineage": True,
            "entities_enabled": {"sources": "NO"},
        }
    )
    source = DBTCoreSource(config, ctx)

    shared_upstream = _make_dbt_model_node("shared", [])
    node_a = _make_dbt_model_node("node_a", ["shared"])
    node_b = _make_dbt_model_node("node_b", ["shared"])
    all_nodes_map = {"shared": shared_upstream, "node_a": node_a, "node_b": node_b}

    source._create_lineage_aspect_for_dbt_node(node_a, all_nodes_map)
    source._create_lineage_aspect_for_dbt_node(node_b, all_nodes_map)

    # graph.exists should have been called exactly once for the shared upstream URN
    shared_urn = "urn:li:dataset:(urn:li:dataPlatform:postgres,db.schema.shared,PROD)"
    calls = [c for c in graph.exists.call_args_list if c.args[0] == shared_urn]
    assert len(calls) == 1


def test_skip_missing_upstreams_fails_open_on_graph_error():
    """When graph.exists() raises, the edge is kept and a warning is reported."""
    graph = mock.MagicMock()
    graph.exists.side_effect = Exception("GMS timeout")

    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    ctx.graph = graph

    config = DBTCoreConfig.model_validate(
        {
            **create_base_dbt_config(),
            "skip_missing_upstreams_in_lineage": True,
            "skip_sources_in_lineage": True,
            "entities_enabled": {"sources": "NO"},
        }
    )
    source = DBTCoreSource(config, ctx)

    upstream = _make_dbt_model_node("upstream", [])
    downstream = _make_dbt_model_node("downstream", ["upstream"])
    all_nodes_map = {"upstream": upstream, "downstream": downstream}

    lineage = source._create_lineage_aspect_for_dbt_node(downstream, all_nodes_map)

    # Edge should be retained (fail open)
    assert lineage is not None
    assert len(lineage.upstreams) == 1
    # Counter should NOT increment (we didn't skip anything)
    assert source.report.lineage_upstreams_skipped_missing == 0
    # A warning should have been recorded
    assert len(source.report.warnings) > 0


def test_skip_missing_upstreams_filters_cll():
    """Column-level lineage referencing a missing upstream is also filtered out."""
    from datahub.ingestion.source.dbt.dbt_common import DBTColumnLineageInfo

    existing_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,db.schema.existing,PROD)"
    )
    missing_urn = "urn:li:dataset:(urn:li:dataPlatform:postgres,db.schema.missing,PROD)"

    graph = mock.MagicMock()
    graph.exists.side_effect = lambda urn: urn == existing_urn

    ctx = PipelineContext(run_id="test-run-id", pipeline_name="dbt-source")
    ctx.graph = graph

    config = DBTCoreConfig.model_validate(
        {
            **create_base_dbt_config(),
            "skip_missing_upstreams_in_lineage": True,
            "skip_sources_in_lineage": True,
            "entities_enabled": {"sources": "NO"},
            "include_column_lineage": True,
        }
    )
    source = DBTCoreSource(config, ctx)

    existing_node = _make_dbt_model_node("existing", [])
    missing_node = _make_dbt_model_node("missing", [])
    downstream_node = _make_dbt_model_node("downstream", ["existing", "missing"])
    # Give the downstream node CLL entries pointing at both upstreams
    downstream_node.upstream_cll = [
        DBTColumnLineageInfo(
            downstream_col="col_a",
            upstream_dbt_name="existing",
            upstream_col="col_a",
        ),
        DBTColumnLineageInfo(
            downstream_col="col_b",
            upstream_dbt_name="missing",
            upstream_col="col_b",
        ),
    ]
    all_nodes_map = {
        "existing": existing_node,
        "missing": missing_node,
        "downstream": downstream_node,
    }

    lineage = source._create_lineage_aspect_for_dbt_node(downstream_node, all_nodes_map)

    assert lineage is not None
    upstream_datasets = {u.dataset for u in lineage.upstreams}
    assert existing_urn in upstream_datasets
    assert missing_urn not in upstream_datasets

    # CLL for the missing upstream should also be absent
    cll_upstream_urns = {
        sf_urn.split(",")[0].removeprefix("urn:li:schemaField:(")
        for entry in (lineage.fineGrainedLineages or [])
        for sf_urn in (entry.upstreams or [])
    }
    assert not any(missing_urn in u for u in cll_upstream_urns), (
        "CLL still references the missing upstream — ghost node would still be created"
    )


def test_load_file_as_json_handles_utf8_bom():
    # A manifest served with a UTF-8 BOM used to parse via requests.json(); the
    # object-store extraction must keep parsing it rather than choking on the BOM.
    payload = b"\xef\xbb\xbf" + b'{"nodes": {}}'
    with mock.patch(
        "datahub.ingestion.source.dbt.dbt_artifacts.read_file_as_bytes",
        return_value=payload,
    ):
        assert load_file_as_json("https://example.com/manifest.json", None) == {
            "nodes": {}
        }


def test_dbt_source_patching_dedupes_existing_owners():
    source = create_mocked_dbt_source()
    graph = mock.MagicMock()

    duplicated_owner = OwnerClass(
        owner="urn:li:corpGroup:data-engineering",
        type=OwnershipTypeClass.CUSTOM,
        typeUrn="urn:li:ownershipType:__system__data_steward",
        source=None,
    )
    graph.get_ownership.return_value = OwnershipClass(owners=[duplicated_owner] * 88)
    source.ctx.graph = graph

    transformed = source.get_transformed_owners_by_source_type(
        [],
        "urn:li:dataset:dummy",
        str(OwnershipSourceTypeClass.SOURCE_CONTROL),
    )

    assert len(transformed) == 1
    assert transformed[0].owner == "urn:li:corpGroup:data-engineering"


def test_dbt_source_patching_keeps_distinct_owner_identities():
    """Only identical identities collapse. The same urn under a different
    ownership type, or from a different source, is a separate owner."""
    source = create_mocked_dbt_source()
    graph = mock.MagicMock()

    group = "urn:li:corpGroup:data-engineering"
    steward = OwnerClass(
        owner=group,
        type=OwnershipTypeClass.CUSTOM,
        typeUrn="urn:li:ownershipType:__system__data_steward",
    )
    # Same owner and type=CUSTOM, different custom type urn - every custom
    # ownership type shares type=CUSTOM, so typeUrn is what tells them apart.
    producer = OwnerClass(
        owner=group,
        type=OwnershipTypeClass.CUSTOM,
        typeUrn="urn:li:ownershipType:__system__producer",
    )
    # Same owner, same type, different provenance.
    from_service = OwnerClass(
        owner=group,
        type=OwnershipTypeClass.CUSTOM,
        typeUrn="urn:li:ownershipType:__system__data_steward",
        source=OwnershipSourceClass(type=OwnershipSourceTypeClass.SERVICE),
    )
    graph.get_ownership.return_value = OwnershipClass(
        owners=[steward] * 88 + [producer, from_service]
    )
    source.ctx.graph = graph

    transformed = source.get_transformed_owners_by_source_type(
        [],
        "urn:li:dataset:dummy",
        str(OwnershipSourceTypeClass.SOURCE_CONTROL),
    )

    assert len(transformed) == 3
    assert {o.typeUrn for o in transformed} == {
        "urn:li:ownershipType:__system__data_steward",
        "urn:li:ownershipType:__system__producer",
    }


def test_dbt_source_patching_dedupes_when_server_aspect_is_empty():
    source = create_mocked_dbt_source()
    graph = mock.MagicMock()
    graph.get_ownership.return_value = None
    source.ctx.graph = graph

    incoming = OwnerClass(
        owner="urn:li:corpuser:dbt_defined_owner",
        type=OwnershipTypeClass.DATAOWNER,
        source=OwnershipSourceClass(type=OwnershipSourceTypeClass.SOURCE_CONTROL),
    )

    transformed = source.get_transformed_owners_by_source_type(
        [incoming, incoming],
        "urn:li:dataset:dummy",
        str(OwnershipSourceTypeClass.SOURCE_CONTROL),
    )

    assert len(transformed) == 1


def _test_result(invocation_id: str, status: str, day: int) -> DBTTestResult:
    return DBTTestResult(
        invocation_id=invocation_id,
        status=status,
        execution_time=datetime(2026, 1, day, tzinfo=timezone.utc),
        native_results={},
    )


def test_select_test_results_to_emit_latest_only_ignores_file_order() -> None:
    # Newest run_results file listed first: the superseded failure must not be
    # emitted after (or at all alongside) the current pass.
    current = _test_result("inv-current", "pass", day=2)
    previous = _test_result("inv-previous", "fail", day=1)

    assert select_test_results_to_emit([current, previous], latest_only=True) == [
        current
    ]
    assert select_test_results_to_emit([], latest_only=True) == []


def test_select_test_results_to_emit_all_is_chronological_and_deduped() -> None:
    current = _test_result("inv-current", "pass", day=3)
    previous = _test_result("inv-previous", "fail", day=1)
    # Same invocation loaded twice, e.g. overlapping run_results globs.
    previous_again = _test_result("inv-previous", "fail", day=1)

    assert select_test_results_to_emit(
        [current, previous, previous_again], latest_only=False
    ) == [previous, current]


def test_select_test_results_to_emit_mixes_offset_and_naive_timestamps() -> None:
    # Older run_results may omit the UTC offset; mixing them with offset-aware
    # timestamps must not raise.
    current = _test_result("inv-current", "pass", day=3)
    previous = DBTTestResult(
        invocation_id="inv-previous",
        status="fail",
        execution_time=datetime(2026, 1, 1),
        native_results={},
    )
    previous_again = DBTTestResult(
        invocation_id="inv-previous",
        status="fail",
        execution_time=datetime(2026, 1, 2, tzinfo=timezone.utc),
        native_results={},
    )

    assert select_test_results_to_emit(
        [current, previous, previous_again], latest_only=False
    ) == [previous_again, current]
    assert select_test_results_to_emit([previous, current], latest_only=True) == [
        current
    ]


def test_select_test_results_to_emit_reads_offset_less_timestamps_as_utc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # On a host west of UTC, reading 06:00 as local time would put it after 08:00Z.
    monkeypatch.setenv("TZ", "America/Los_Angeles")
    time.tzset()
    try:
        build_failure = DBTTestResult(
            invocation_id="inv-build",
            status="fail",
            execution_time=datetime(2026, 1, 1, 6, 0),
            native_results={},
        )
        retry_pass = DBTTestResult(
            invocation_id="inv-retry",
            status="pass",
            execution_time=datetime(2026, 1, 1, 8, 0, tzinfo=timezone.utc),
            native_results={},
        )

        assert select_test_results_to_emit(
            [retry_pass, build_failure], latest_only=True
        ) == [retry_pass]
    finally:
        monkeypatch.undo()
        time.tzset()


def test_dbt_meta_mapping_list_values_yield_one_tag_and_term_per_item():
    """A list-valued meta key (nested, at model and column level) maps to one
    tag/term per list item rather than one tag built from the joined list."""
    governance_mapping = {
        "governance.tags": {
            "match": ".*",
            "operation": "add_tag",
            "config": {"tag": "{{ $match }}"},
        },
        "governance.glossary_terms": {
            "match": ".*",
            "operation": "add_term",
            "config": {"term": "{{ $match }}"},
        },
    }
    config_dict = create_base_dbt_config()
    config_dict["enable_meta_mapping"] = True
    config_dict["meta_mapping"] = governance_mapping
    config_dict["column_meta_mapping"] = governance_mapping
    source = DBTCoreSource(DBTCoreConfig(**config_dict), PipelineContext(run_id="t"))

    governance_meta = {
        "governance": {
            "tags": ["Domain: Sales", "PII"],
            "glossary_terms": ["customer.customer_id", "customer.gender"],
        }
    }
    node = _make_dbt_node_with_meta(
        governance_meta,
        columns=[
            DBTColumn(
                name="col_a",
                comment="",
                description="",
                index=0,
                data_type="VARCHAR",
                meta=governance_meta,
            )
        ],
    )

    meta_aspects = OperationProcessor(
        source.config.meta_mapping,
        source.config.tag_prefix,
        "SOURCE_CONTROL",
        source.config.strip_user_ids_from_email,
        match_nested_props=True,
    ).process(node.meta)
    aspects = source._generate_base_dbt_aspects(
        node, platform="dbt", meta_aspects=meta_aspects
    )

    # The default dbt tag_prefix ("dbt:") is applied to every tag.
    expected_tags = ["urn:li:tag:dbt:Domain: Sales", "urn:li:tag:dbt:PII"]
    expected_terms = [
        "urn:li:glossaryTerm:customer.customer_id",
        "urn:li:glossaryTerm:customer.gender",
    ]

    (model_tags,) = [a for a in aspects if isinstance(a, GlobalTagsClass)]
    assert [t.tag for t in model_tags.tags] == expected_tags
    (model_terms,) = [a for a in aspects if isinstance(a, GlossaryTermsClass)]
    assert [t.urn for t in model_terms.terms] == expected_terms

    (schema_metadata,) = [a for a in aspects if isinstance(a, SchemaMetadataClass)]
    (field,) = schema_metadata.fields
    assert field.globalTags is not None
    assert [t.tag for t in field.globalTags.tags] == expected_tags
    assert field.glossaryTerms is not None
    assert [t.urn for t in field.glossaryTerms.terms] == expected_terms


@pytest.mark.parametrize(
    "materialization, materialized",
    [
        ("view", False),
        ("ephemeral", False),
        ("semantic_view", False),
        ("metric_view", False),
        ("table", True),
        ("incremental", True),
        ("snapshot", True),
        ("materialized_view", True),
        ("dynamic_table", True),
        ("insert_by_period", True),
        (None, True),
    ],
)
def test_view_properties_materialized_follows_materialization(
    materialization: Optional[str], materialized: bool
) -> None:
    node = dataclasses.replace(
        _make_sibling_dbt_node(), materialization=materialization, raw_code="select 1"
    )
    view_properties = _make_dbt_source()._create_view_properties_aspect(node)
    assert view_properties is not None
    assert view_properties.materialized is materialized


_DBT_CLOUD_JOB_ID = 123
_DBT_CLOUD_RUN_ID = 456


def _dbt_cloud_model_node() -> Dict[str, Any]:
    return {
        "runId": _DBT_CLOUD_RUN_ID,
        "accountId": 1,
        "projectId": 2,
        "environmentId": 3,
        "jobId": _DBT_CLOUD_JOB_ID,
        "resourceType": "model",
        "uniqueId": "model.my_project.my_table",
        "name": "my_table",
        "description": "",
        "meta": {},
        "dbtVersion": "1.7.0",
        "tags": [],
        "database": "my_db",
        "schema": "my_schema",
        "type": "table",
        "owner": "my_db_user",
        "comment": None,
        "columns": [
            {
                "name": "col_a",
                "index": 0,
                "type": "VARCHAR",
                "comment": None,
                "description": "",
                "tags": [],
                "meta": {},
            }
        ],
        "packageName": "my_project",
        "alias": None,
        "error": None,
        "status": "success",
        "skip": False,
        "rawSql": "select 1 as col_a",
        "rawCode": "select 1 as col_a",
        "compiledSql": "select 1 as col_a",
        "compiledCode": "select 1 as col_a",
        "dependsOn": [],
        "materializedType": "table",
    }


def _dbt_cloud_test_node(
    execute_started_at: Optional[str], run_generated_at: Optional[str]
) -> Dict[str, Any]:
    return {
        "runId": _DBT_CLOUD_RUN_ID,
        "accountId": 1,
        "projectId": 2,
        "environmentId": 3,
        "jobId": _DBT_CLOUD_JOB_ID,
        "resourceType": "test",
        "uniqueId": "test.my_project.not_null_my_table_col_a.aaaaaaaaaa",
        "name": "not_null_my_table_col_a",
        "description": "",
        "meta": {},
        "dbtVersion": "1.7.0",
        "tags": [],
        "state": "active",
        "columnName": "col_a",
        "status": "pass",
        "error": None,
        "dependsOn": ["macro.dbt.test_not_null", "model.my_project.my_table"],
        "fail": False,
        "warn": False,
        "skip": False,
        "executeStartedAt": execute_started_at,
        "runGeneratedAt": run_generated_at,
        "rawSql": None,
        "rawCode": None,
        "compiledSql": "select * from my_db.my_schema.my_table where col_a is null",
        "compiledCode": "select * from my_db.my_schema.my_table where col_a is null",
    }


def _ingest_dbt_cloud_test_result(
    test_node: Dict[str, Any], wall_clock: datetime
) -> Tuple[List[AssertionRunEventClass], DBTSourceReport]:
    """Ingest a dbt Cloud job run holding one model and one test on that model."""
    nodes_by_type: Dict[str, List[Dict[str, Any]]] = {
        "models": [_dbt_cloud_model_node()],
        "tests": [test_node],
    }

    def graphql_response(query: str, **kwargs: Any) -> Dict[str, Any]:
        for node_type in dbt_cloud._DBT_FIELDS_BY_TYPE:
            if f"DatahubMetadataQuery_{node_type}(" in query:
                return {"job": {node_type: nodes_by_type.get(node_type, [])}}
        raise AssertionError(f"unexpected dbt Cloud query: {query}")

    class _FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz: Optional[Any] = None) -> datetime:  # type: ignore[override]
            return wall_clock if tz is None else wall_clock.astimezone(tz)

    config = DBTCloudConfig(
        access_url="https://cloud.getdbt.com",
        token="dummy_token",
        account_id=1,
        project_id=2,
        job_id=_DBT_CLOUD_JOB_ID,
        target_platform="snowflake",
        # Lets the run go without a DataHub graph.
        write_semantics="OVERRIDE",
    )
    source = DBTCloudSource(config, PipelineContext(run_id="test-run-id"))
    with (
        mock.patch.object(
            DBTCloudSource, "_send_graphql_query", side_effect=graphql_response
        ) as mock_send,
        mock.patch.object(dbt_cloud, "datetime", _FrozenDatetime),
    ):
        run_events = [
            wu.metadata.aspect
            for wu in source.get_workunits()
            if isinstance(wu.metadata, MetadataChangeProposalWrapper)
            and isinstance(wu.metadata.aspect, AssertionRunEventClass)
        ]

    # The timing fields only reach the source if the tests query selects them.
    (tests_query,) = [
        call.kwargs["query"]
        for call in mock_send.call_args_list
        if "DatahubMetadataQuery_tests(" in call.kwargs["query"]
    ]
    assert "executeStartedAt" in tests_query
    assert "runGeneratedAt" in tests_query
    return run_events, source.report


@pytest.mark.parametrize(
    ("execute_started_at", "run_generated_at", "expected_time"),
    [
        pytest.param(
            "2024-04-30T08:15:00.000Z",
            "2024-04-30T08:20:00.000Z",
            datetime(2024, 4, 30, 8, 15, tzinfo=timezone.utc),
            id="execute-started-at",
        ),
        pytest.param(
            None,
            "2024-04-30T08:20:00.000Z",
            datetime(2024, 4, 30, 8, 20, tzinfo=timezone.utc),
            id="falls-back-to-run-generated-at",
        ),
    ],
)
def test_dbt_cloud_test_result_is_stamped_with_dbt_execution_time(
    execute_started_at: Optional[str],
    run_generated_at: Optional[str],
    expected_time: datetime,
) -> None:
    test_node = _dbt_cloud_test_node(execute_started_at, run_generated_at)

    # The same dbt Cloud run, ingested a day apart.
    first, _ = _ingest_dbt_cloud_test_result(test_node, datetime(2024, 5, 1, 12))
    second, _ = _ingest_dbt_cloud_test_result(test_node, datetime(2024, 5, 2, 12))

    # The run event's timestamp is part of its timeseries document id, so
    # re-ingesting the same run must reproduce it rather than add a new result.
    expected_millis = int(expected_time.timestamp() * 1000)
    assert [event.timestampMillis for event in first] == [expected_millis]
    assert [event.timestampMillis for event in second] == [expected_millis]
    assert first[0].runId == f"job{_DBT_CLOUD_JOB_ID}-run{_DBT_CLOUD_RUN_ID}"


def test_dbt_cloud_test_result_without_execution_time_is_not_emitted() -> None:
    test_node = _dbt_cloud_test_node(execute_started_at=None, run_generated_at=None)

    run_events, report = _ingest_dbt_cloud_test_result(
        test_node, datetime(2024, 5, 1, 12)
    )

    assert run_events == []
    assert report.num_test_results_missing_execution_time == 1
    (warning,) = [
        w
        for w in report.warnings
        if w.title == "dbt Cloud test results without an execution time not emitted"
    ]
    assert list(warning.context) == [test_node["uniqueId"]]


def test_dbt_node_owner_list_gets_the_extraction_pattern_per_owner() -> None:
    # The pattern used to run on the list itself and raise a TypeError.
    config = DBTCoreConfig(
        **{
            **create_base_dbt_config(),
            "owner_extraction_pattern": r"^team:(?P<owner>.+)$",
        }
    )
    source = DBTCoreSource(config, PipelineContext(run_id="test-run-id"))
    node = dataclasses.replace(_make_sql_model_node(), owner=["team:alice", "bob"])

    owners = source._aggregate_owners(node, None)

    assert [o.owner for o in owners] == ["urn:li:corpuser:alice", "urn:li:corpuser:bob"]


def test_node_name_pattern_filters_exposures_and_keeps_their_edges() -> None:
    fixtures = pathlib.Path(__file__).parents[2] / "integration" / "dbt"
    source = DBTCoreSource(
        DBTCoreConfig(
            manifest_path=str(fixtures / "dbt_manifest.json"),
            catalog_path=str(fixtures / "dbt_catalog.json"),
            sources_path=str(fixtures / "dbt_sources.json"),
            target_platform="postgres",
            write_semantics="OVERRIDE",
            node_name_pattern={
                "deny": [
                    r"exposure\.sample_dbt\.payments_ml_model",
                    r"model\.sample_dbt\.customer_details",
                ]
            },
        ),
        PipelineContext(run_id="test-run-id"),
    )
    infos = [
        wu.metadata.aspect
        for wu in source.get_workunits()
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, DashboardInfoClass)
    ]

    assert [info.customProperties["dbt_unique_id"] for info in infos] == [
        "exposure.sample_dbt.customer_dashboard"
    ]
    assert "exposure.sample_dbt.payments_ml_model" in source.report.nodes_filtered
    assert "exposure.sample_dbt.customer_dashboard" not in source.report.nodes_filtered
    assert source.report.num_exposures_emitted == 1
    # Its upstream model is filtered too, but the edge to it stays.
    assert (
        "urn:li:dataset:(urn:li:dataPlatform:dbt,pagila.dbt_postgres.customer_details,PROD)"
        in (infos[0].datasets or [])
    )
