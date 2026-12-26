import hashlib
import json as _json
import os
import pathlib
import re
import subprocess
import sys
import textwrap
import time
import types
import warnings
from pathlib import Path
from typing import Any, Iterable, List, Type, TypeVar
from unittest.mock import MagicMock, PropertyMock, patch

import pytest
from sqlglot import exp

from datahub.configuration.common import ConfigurationWarning
from datahub.emitter.mce_builder import (
    make_assertion_urn,
    make_schema_field_urn,
    make_user_urn,
)
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.sqlmesh import lineage as datahub_sqlmesh_lineage
from datahub.ingestion.source.sqlmesh.compat import (
    _TOBIKO_CONVERT_PATCH_SENTINEL,
    _TOBIKO_SNOWFLAKE_APP_PATCH_SENTINEL,
    _install_enterprise_config_compat_patches,
    _install_tobiko_local_state_fallback_shim,
    _scoped_tobiko_cloud_env,
)
from datahub.ingestion.source.sqlmesh.constants import (
    PROP_GRAIN,
    PROP_PARTITIONED_BY,
    PROP_TIME_COLUMN,
    SQLMESH_PLATFORM,
)
from datahub.ingestion.source.sqlmesh.models import (
    _build_count_query,
    _CapabilityProbes,
    _EffectiveProjectConfig,
)
from datahub.ingestion.source.sqlmesh.sqlmesh_config import (
    SqlmeshSourceConfig,
    _get_tobiko_token_file_cache,
    _read_tobiko_cloud_token_file,
    map_sqlmesh_platform,
)
from datahub.ingestion.source.sqlmesh.sqlmesh_source import (
    SqlmeshSource,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import SchemaMetadata
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionRunEventClass,
    AssertionTypeClass,
    ChangeTypeClass,
    DatasetProfileClass,
    DatasetPropertiesClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    IncidentInfoClass,
    OperationClass,
    SiblingsClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import TagUrn
from tests.test_helpers.sqlmesh_helpers import (
    install_column_dependencies,
    install_dialect_aware_column_dependencies,
)

WAREHOUSE_PLATFORM = "snowflake"

_AspectT = TypeVar("_AspectT")


def _aspects_of_type(
    workunits: Iterable[MetadataWorkUnit], aspect_type: Type[_AspectT]
) -> List[_AspectT]:
    # wu.metadata is a union (MCE/MCP/MCPW); only MCP/MCPW carry `.aspect`.
    # Narrowing by isinstance here keeps call sites both runtime-safe and
    # mypy-clean (a bare wu.metadata.aspect trips union-attr).
    out: List[_AspectT] = []
    for wu in workunits:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, aspect_type):
            out.append(aspect)
    return out


def _make_source(extra_config: dict | None = None) -> SqlmeshSource:
    config_dict = {
        "project_path": "/fake/project",
        "target_platform": WAREHOUSE_PLATFORM,
        "env": "PROD",
        **(extra_config or {}),
    }
    config = SqlmeshSourceConfig.model_validate(config_dict)
    return SqlmeshSource(config, PipelineContext(run_id="test"))


def _make_mock_model(
    name: str = "star.dim_developer",
    columns: dict | None = None,
    depends_on: set | None = None,
    description: str | None = None,
    kind_name: str = "FULL",
    tags: list | None = None,
    owner: str | None = None,
    is_embedded: bool = False,
) -> MagicMock:
    model = MagicMock()
    model.name = name
    model.columns_to_types = (
        {"id": MagicMock(__str__=lambda s: "BIGINT")} if columns is None else columns
    )
    model.depends_on = depends_on or set()
    model.description = description
    model.tags = tags or []
    model.owner = owner
    kind = MagicMock()
    kind.__str__ = lambda s: kind_name  # type: ignore[method-assign, misc, assignment]
    kind.model_kind_name = kind_name
    kind.is_embedded = is_embedded
    model.kind = kind
    # Physical table name attributes (used by _build_physical_name_map)
    model.catalog = "db"
    model.physical_schema = "sqlmesh__star"
    model.schema_name = "star"
    model.view_name = name.split(".")[-1]
    model.data_hash = "4235172200"
    model.column_descriptions = {}
    model.audits = []
    model.cron = None
    model.start = None
    model.time_column = None
    model.partitioned_by = []
    model.grains = []
    return model


def _make_mock_snapshot(
    model_name: str = "star.dim_developer",
    physical_name: str = "db.sqlmesh__star.star__dim_developer__4235172200",
) -> MagicMock:
    snapshot = MagicMock()
    snapshot.name = model_name
    physical_table = MagicMock()
    physical_table.__str__ = lambda s: physical_name  # type: ignore[method-assign, misc, assignment]
    snapshot.table_name = MagicMock(return_value=physical_table)
    return snapshot


def _make_mock_context(
    models: dict,
    snapshots: dict,
    connection_type: str = WAREHOUSE_PLATFORM,
    extra_models: dict | None = None,
) -> MagicMock:
    """Build a mock SqlmeshContext.

    extra_models: additional models returned by get_model() but NOT in ctx.models
                  (simulates declared-external or other separately resolvable models).
    """
    all_resolvable = {**models, **(extra_models or {})}
    mock_ctx = MagicMock()
    mock_ctx.models = models
    mock_ctx.snapshots = snapshots
    mock_ctx.connection_config.type_ = connection_type
    mock_ctx.get_model = lambda name, **kw: all_resolvable.get(name)
    return mock_ctx


def _run_project(
    source: SqlmeshSource,
    models: dict,
    snapshots: dict,
    connection_type: str = WAREHOUSE_PLATFORM,
    extra_models: dict | None = None,
) -> list:
    mock_ctx = _make_mock_context(models, snapshots, connection_type, extra_models)
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=mock_ctx,
    ):
        return list(source._ingest_project())


def _make_multi_gateway_context(
    models: dict,
    *,
    gateway_dialects: dict[str, str],
    selected_gateway: str,
    default_catalog_per_gateway: dict[str, str] | None = None,
    snapshots: dict | None = None,
) -> MagicMock:
    """Build a mock SqlmeshContext with multiple gateways visible.

    gateway_dialects: gateway_name → dialect string (e.g. "snowflake", "bigquery").
                      Drives auto-detection of target_platform per gateway.
    selected_gateway: which gateway is the default (used when model.gateway is None).
    """
    mock_ctx = _make_mock_context(
        models,
        snapshots or {},
        connection_type=gateway_dialects[selected_gateway],
    )
    mock_ctx.selected_gateway = selected_gateway
    mock_ctx.engine_adapters = {
        gw: MagicMock(dialect=dialect) for gw, dialect in gateway_dialects.items()
    }
    mock_ctx.default_catalog_per_gateway = default_catalog_per_gateway or {}
    return mock_ctx


def _run_multi_gateway_project(
    source: SqlmeshSource,
    models: dict,
    *,
    gateway_dialects: dict[str, str],
    selected_gateway: str,
    default_catalog_per_gateway: dict[str, str] | None = None,
) -> list:
    mock_ctx = _make_multi_gateway_context(
        models,
        gateway_dialects=gateway_dialects,
        selected_gateway=selected_gateway,
        default_catalog_per_gateway=default_catalog_per_gateway,
    )
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=mock_ctx,
    ):
        return list(source._ingest_project())


class TestMultiGateway:
    """Multi-gateway: different models targeting different warehouses.

    The connector reads ctx.engine_adapters to discover all gateways and
    builds per-gateway _EffectiveProjectConfig. _effective_for_model(model)
    resolves model.gateway → the right config; URN construction picks up
    the per-gateway platform / instance / catalog.
    """

    def test_single_gateway_project_unchanged(self):
        """Existing single-gateway tests should keep passing — the dict has
        one entry and every model resolves to the default. This is a
        sanity test that _effective_for_model doesn't perturb anything
        when no multi-gateway machinery is set up by the mock."""
        source = _make_source()
        model = _make_mock_model()
        workunits = _run_project(source, {"star.dim_developer": model}, {})

        siblings = next(
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        )
        # Sibling points at the warehouse URN — same as single-gateway today.
        assert WAREHOUSE_PLATFORM in siblings.siblings[0]

    def test_per_model_warehouse_urn_from_gateway(self):
        """Two models on different gateways get sibling URNs on different
        warehouse platforms. The default-gateway model uses the auto-detected
        Snowflake platform; the bigquery-gateway model uses bigquery."""

        source = _make_source({"target_platform": "snowflake"})
        model_snow = _make_mock_model("star.dim_developer")
        model_snow.gateway = None  # uses default
        model_bq = _make_mock_model("star.fct_orders")
        model_bq.gateway = "bigquery_lake"

        workunits = _run_multi_gateway_project(
            source,
            {"star.dim_developer": model_snow, "star.fct_orders": model_bq},
            gateway_dialects={
                "snowflake_prod": "snowflake",
                "bigquery_lake": "bigquery",
            },
            selected_gateway="snowflake_prod",
        )

        siblings_by_sqlmesh_urn = {
            wu.metadata.entityUrn: wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        }
        # Find the sibling for each model — sibling[0] is the warehouse URN
        snow_sibling = next(
            s for urn, s in siblings_by_sqlmesh_urn.items() if "dim_developer" in urn
        )
        bq_sibling = next(
            s for urn, s in siblings_by_sqlmesh_urn.items() if "fct_orders" in urn
        )
        assert "snowflake" in snow_sibling.siblings[0]
        assert "bigquery" in bq_sibling.siblings[0]

    def test_gateway_overrides_apply_platform_instance(self):
        """User-supplied target_platform_instance on a non-default gateway
        flows through to the warehouse URN."""

        source = _make_source(
            {
                "target_platform": "snowflake",
                "gateway_overrides": {
                    "bigquery_lake": {
                        "target_platform": "bigquery",
                        "target_platform_instance": "prod_bigquery",
                    }
                },
            }
        )
        model_bq = _make_mock_model("star.fct_orders")
        model_bq.gateway = "bigquery_lake"

        workunits = _run_multi_gateway_project(
            source,
            {"star.fct_orders": model_bq},
            gateway_dialects={
                "snowflake_prod": "snowflake",
                "bigquery_lake": "bigquery",
            },
            selected_gateway="snowflake_prod",
        )

        bq_sibling = next(
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        )
        assert "prod_bigquery" in bq_sibling.siblings[0]

    def test_default_catalog_per_gateway_used_when_no_override(self):
        """When the user doesn't override default_catalog for a non-default
        gateway, we fall back to ctx.default_catalog_per_gateway."""

        source = _make_source({"target_platform": "snowflake"})
        # Bare two-part name — needs catalog prepending to be 3-part.
        model_bq = _make_mock_model("star.fct_orders")
        model_bq.gateway = "bigquery_lake"

        workunits = _run_multi_gateway_project(
            source,
            {"star.fct_orders": model_bq},
            gateway_dialects={
                "snowflake_prod": "snowflake",
                "bigquery_lake": "bigquery",
            },
            selected_gateway="snowflake_prod",
            default_catalog_per_gateway={"bigquery_lake": "lake-prod"},
        )

        bq_sibling = next(
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        )
        # Warehouse URN prepends the gateway's auto-discovered default_catalog
        assert "lake-prod" in bq_sibling.siblings[0]


class TestSiblingEmission:
    def test_siblings_always_emitted_for_each_model(self):
        """SQLMesh entity gets a SiblingsClass write; warehouse gets a patch."""
        source = _make_source()
        model = _make_mock_model()

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        sibling_aspects = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        ]
        # Only the sqlmesh entity is written as a full SiblingsClass aspect.
        assert len(sibling_aspects) == 1
        assert sibling_aspects[0].primary is True
        assert WAREHOUSE_PLATFORM in sibling_aspects[0].siblings[0]

        # Warehouse sibling is a PATCH workunit (is_primary_source=False), not an overwrite.
        warehouse_patches = [
            wu
            for wu in workunits
            if wu.is_primary_source is False
            and WAREHOUSE_PLATFORM in str(getattr(wu.metadata, "entityUrn", ""))
        ]
        assert warehouse_patches

    def test_sqlmesh_entity_is_primary_by_default(self):
        """SQLMesh entity is primary sibling (owns model definition), same as dbt."""
        source = _make_source()
        model = _make_mock_model()

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        sibling_aspects = [
            (wu.metadata.entityUrn, wu.metadata.aspect)
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        ]

        primary_urn = next(urn for urn, a in sibling_aspects if a.primary)
        assert SQLMESH_PLATFORM in primary_urn
        assert "dim_developer" in primary_urn

    def test_warehouse_entity_is_patched_as_secondary(self):
        """Warehouse view sibling is secondary via DatasetPatchBuilder."""
        source = _make_source()
        model = _make_mock_model()

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        warehouse_patches = [
            wu
            for wu in workunits
            if wu.is_primary_source is False
            and WAREHOUSE_PLATFORM in str(getattr(wu.metadata, "entityUrn", ""))
        ]
        assert warehouse_patches
        warehouse_urn = warehouse_patches[0].metadata.entityUrn
        assert "dim_developer" in warehouse_urn
        assert "sqlmesh__" not in warehouse_urn

    def test_warehouse_can_be_primary(self):
        source = _make_source({"sqlmesh_is_primary_sibling": False})
        model = _make_mock_model()

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        sibling_aspects = [
            (wu.metadata.entityUrn, wu.metadata.aspect)
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        ]

        # SQLMesh entity still gets the full aspect write, but primary=False.
        assert len(sibling_aspects) == 1
        assert sibling_aspects[0][1].primary is False
        assert SQLMESH_PLATFORM in sibling_aspects[0][0]

    def test_physical_table_not_a_sibling(self):
        """Physical fingerprint table never appears as a sibling."""
        source = _make_source()
        model = _make_mock_model()
        snapshot = _make_mock_snapshot()  # has physical name

        workunits = _run_project(source, {"star.dim_developer": model}, {1: snapshot})

        sibling_urns = [
            wu.metadata.entityUrn
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SiblingsClass)
        ]
        # Physical fingerprint table must not appear
        assert not any("sqlmesh__" in u for u in sibling_urns)

    def test_physical_table_in_custom_properties(self):
        """Physical table name stored as custom property, not as an entity."""

        source = _make_source()
        model = _make_mock_model()
        snapshot = _make_mock_snapshot(
            physical_name="db.sqlmesh__star.star__dim_developer__4235172200"
        )

        workunits = _run_project(source, {"star.dim_developer": model}, {1: snapshot})

        props_aspects = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), DatasetPropertiesClass)
        ]
        assert len(props_aspects) == 1
        assert "sqlmesh__" in props_aspects[0].customProperties.get(
            "sqlmesh.physical_table", ""
        )


class TestAssertionTarget:
    """Regression: sqlmesh audit-derived assertions attach to the SQLMesh
    (logical) URN, not the warehouse URN. Audits are properties of the model
    definition; the warehouse counterpart in SQLMesh is a virtual view over
    a rotating fingerprint table, which has no stable physical equivalent to
    dbt's model→table mapping. Siblings bridge logical → physical in the UI.
    """

    def _assertion_target_urn(self, info: AssertionInfoClass) -> str:
        """Return the CUSTOM assertion's entity URN."""
        assert info.customAssertion is not None
        return info.customAssertion.entity

    def test_assertion_dataset_matches_sqlmesh_urn(self):
        source = _make_source()
        model = _make_mock_model()
        model.audits = [("some_custom_audit", {})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        assertion_infos = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
        ]
        assert len(assertion_infos) >= 1
        target = self._assertion_target_urn(assertion_infos[0])
        assert SQLMESH_PLATFORM in target
        assert WAREHOUSE_PLATFORM not in target

    def test_embedded_model_assertion_targets_sqlmesh_urn(self):
        """Embedded models still attach assertions to the SQLMesh URN."""
        source = _make_source()
        model = _make_mock_model(kind_name="EMBEDDED", is_embedded=True)
        model.audits = [("some_custom_audit", {})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        assertion_infos = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
        ]
        assert len(assertion_infos) >= 1
        target = self._assertion_target_urn(assertion_infos[0])
        assert SQLMESH_PLATFORM in target

    def test_unknown_audit_uses_custom_assertion_type(self):
        """Unknown audits land as AssertionTypeClass.CUSTOM with CustomAssertionInfo,
        not DATASET / SQL. SQLMesh executes them; DataHub only records the definition."""
        source = _make_source()
        model = _make_mock_model()
        model.audits = [("custom_drift_check", {"threshold": 0.05})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        assertion_infos = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
            and wu.metadata.aspect.type == AssertionTypeClass.CUSTOM
        ]
        assert len(assertion_infos) >= 1
        info = assertion_infos[0]
        assert info.customAssertion is not None
        assert info.customAssertion.type == "SQLMesh"
        # Provenance stays in customProperties; the audit name and its kwargs are
        # structured on customAssertion (nativeType / nativeParameters).
        assert info.customProperties.get("sqlmesh.audit") == "custom_drift_check"
        assert info.customAssertion.nativeType == "custom_drift_check"
        assert info.customAssertion.nativeParameters == {"threshold": "0.05"}


class TestFreshnessAndVolumeSignals:
    """Connector no longer emits FRESHNESS / VOLUME assertion definitions.
    It still emits OperationAspect (fingerprint rebuild) and DatasetProfile
    (row count) when state / warehouse are reachable — users create monitors
    against those timeseries.
    """

    def _assertion_types(self, workunits):
        return {
            wu.metadata.aspect.type
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
        }

    def test_no_freshness_or_volume_assertions_emitted(self):
        source = _make_source()
        model = _make_mock_model()
        model.interval_unit = MagicMock(value="hour")
        model.audits = [("not_null", {"columns": MagicMock(expressions=[])})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})
        types = self._assertion_types(workunits)
        assert AssertionTypeClass.FRESHNESS not in types
        assert AssertionTypeClass.VOLUME not in types
        assert AssertionTypeClass.DATASET not in types
        assert AssertionTypeClass.SQL not in types

    def test_known_audit_is_custom(self):
        source = _make_source()
        model = _make_mock_model()
        col = MagicMock()
        col.name = "id"
        model.audits = [("not_null", {"columns": MagicMock(expressions=[col])})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})
        infos = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
        ]
        assert len(infos) == 1
        assert infos[0].type == AssertionTypeClass.CUSTOM
        assert infos[0].customAssertion.type == "SQLMesh"
        # Operator/scope/aggregation are structured on customAssertion (dbt
        # parity), not stringified into customProperties.
        assert infos[0].customAssertion.operator == "NOT_NULL"
        field_urn = (
            "urn:li:schemaField:(urn:li:dataset:"
            "(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD),id)"
        )
        assert infos[0].customAssertion.field == field_urn
        assert infos[0].customAssertion.fields == [field_urn]

    def test_audit_field_uses_schema_field_casing(self):
        """Snowflake lowercases field paths by default, so an audit naming PSN
        must point at the psn field the schema emits."""
        source = _make_source()
        model = _make_mock_model(columns={"PSN": MagicMock(__str__=lambda s: "BIGINT")})
        col = MagicMock()
        col.name = "PSN"
        model.audits = [("not_null", {"columns": MagicMock(expressions=[col])})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        [info] = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
        ]
        assert _schema_field_paths(workunits) == ["psn"]
        assert info.customAssertion.field == make_schema_field_urn(
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD)",
            "psn",
        )

    @pytest.mark.parametrize(
        "dialect, extra_config, schema_column, audit_column",
        [
            # SQLMesh upper-cases unquoted Snowflake columns but keeps the audit
            # argument as written; with lowercasing off the field stays PSN.
            pytest.param(
                "snowflake",
                {"convert_column_urns_to_lowercase": False},
                "PSN",
                exp.column("psn"),
                id="snowflake-unquoted",
            ),
            pytest.param(
                "snowflake",
                {"convert_column_urns_to_lowercase": False},
                "Quoted_Col",
                exp.column("Quoted_Col", quoted=True),
                id="snowflake-quoted",
            ),
            # DuckDB lower-cases unquoted columns and nothing lowercases URNs.
            pytest.param(
                "duckdb",
                {"target_platform": "duckdb"},
                "psn",
                exp.column("PSN"),
                id="duckdb-unquoted",
            ),
        ],
    )
    def test_audit_field_matches_dialect_normalized_schema_column(
        self, dialect, extra_config, schema_column, audit_column
    ):
        source = _make_source(extra_config)
        model = _make_mock_model(
            columns={schema_column: MagicMock(__str__=lambda s: "BIGINT")}
        )
        model.dialect = dialect
        model.audits = [
            ("not_null", {"columns": exp.Array(expressions=[audit_column])})
        ]

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        [info] = _aspects_of_type(workunits, AssertionInfoClass)
        assert _schema_field_paths(workunits) == [schema_column]
        assert info.customAssertion is not None
        assert info.customAssertion.field == make_schema_field_urn(
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD)",
            schema_column,
        )

    def test_builtin_audit_carries_std_parameters(self):
        """A built-in with bounds (accepted_range) emits structured
        AssertionStdParameters on customAssertion, not string customProperties."""
        source = _make_source()
        model = _make_mock_model()
        col = MagicMock()
        col.name = "amount"
        model.audits = [
            (
                "accepted_range",
                {
                    "columns": MagicMock(expressions=[col]),
                    "min_v": MagicMock(this="0"),
                    "max_v": MagicMock(this="100"),
                },
            )
        ]

        workunits = _run_project(source, {"star.dim_developer": model}, {})
        infos = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
        ]
        assert len(infos) == 1
        ca = infos[0].customAssertion
        assert ca.operator == "BETWEEN"
        assert ca.parameters is not None
        assert ca.parameters.minValue.value == "0"
        assert ca.parameters.maxValue.value == "100"

    def test_pipeline_operation_emitted_when_state_available(self):
        source = _make_source()
        model = _make_mock_model()
        model.fqn = "star.dim_developer"
        snapshot = _make_mock_snapshot()
        snapshot.updated_ts = 1_700_000_000_000

        # Pin the state capability so the assertion is deterministic rather than
        # dependent on how the MagicMock probe happens to resolve.
        with patch(
            "datahub.ingestion.source.sqlmesh.sqlmesh_source._probe_capabilities",
            return_value=_CapabilityProbes(
                has_state=True, has_warehouse_query=False, has_graph=False
            ),
        ):
            workunits = _run_project(
                source,
                {"star.dim_developer": model},
                {"star.dim_developer": snapshot},
            )

        ops = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), OperationClass)
        ]
        # Exactly one CUSTOM fingerprint-rebuild operation for the one model.
        assert len(ops) == 1
        assert ops[0].operationType == "CUSTOM"
        assert ops[0].customOperationType == "SQLMESH_FINGERPRINT_REBUILD"
        assert ops[0].lastUpdatedTimestamp == 1_700_000_000_000


class TestRowCountProfile:
    """`_emit_row_count_profile` must run its COUNT(*) on the adapter for the
    model's OWN gateway, not the default one. Multi-gateway projects route
    different models to different warehouses; querying the default adapter
    would count rows in the wrong warehouse (the bug fixed by
    `_engine_adapter_for_model`)."""

    def test_row_count_uses_model_gateway_adapter(self):
        source = _make_source()
        source._capabilities = _CapabilityProbes(
            has_state=False, has_warehouse_query=True, has_graph=False
        )
        source._selected_gateway = None

        model = _make_mock_model("star.dim_developer")
        # Model lives on the "bq" gateway, not the project default.
        model.gateway = "bq"

        default_adapter = MagicMock()
        default_adapter.fetchone.return_value = (999,)  # wrong warehouse
        bq_adapter = MagicMock(DIALECT="bigquery")
        bq_adapter.fetchone.return_value = (42,)

        ctx = MagicMock()
        ctx.engine_adapter = default_adapter
        ctx.engine_adapters = {"bq": bq_adapter}

        workunits = list(
            source._emit_row_count_profile(
                model=model,
                sqlmesh_urn="urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD)",
                physical_name="db.sqlmesh__star.star__dim_developer__4235172200",
                sqlmesh_ctx=ctx,
            )
        )

        # The count came from the model's gateway adapter, never the default.
        bq_adapter.fetchone.assert_called_once()
        default_adapter.fetchone.assert_not_called()

        profiles = _aspects_of_type(workunits, DatasetProfileClass)
        assert len(profiles) == 1
        assert profiles[0].rowCount == 42

    def test_no_profile_without_warehouse_access(self):
        source = _make_source()
        source._capabilities = _CapabilityProbes(
            has_state=False, has_warehouse_query=False, has_graph=False
        )
        source._selected_gateway = None

        model = _make_mock_model("star.dim_developer")
        # Single-gateway model: no explicit gateway, so it resolves to the
        # default adapter — the one the has_warehouse_query probe covers.
        model.gateway = None
        ctx = MagicMock()

        workunits = list(
            source._emit_row_count_profile(
                model=model,
                sqlmesh_urn="urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD)",
                physical_name="db.sqlmesh__star.star__dim_developer__4235172200",
                sqlmesh_ctx=ctx,
            )
        )
        assert workunits == []


class TestIncidentOnFailure:
    """When emit_incidents_on_failure is True (default), every 'fail' entry
    in the audit_results_path JSON also produces an Incident pointing at
    the failing dataset, sourced from the corresponding assertion URN.
    """

    def _write_results(self, tmp_path: Path, results: list) -> str:

        f = Path(tmp_path) / "audit_results.json"
        f.write_text(
            _json.dumps(
                {
                    "metadata": {"generated_at": "2026-05-28T00:00:00"},
                    "results": results,
                }
            ),
            encoding="utf-8",
        )
        return str(f)

    def _run_project_then_audit(
        self,
        source: SqlmeshSource,
        model_dict: dict,
        results: list,
        tmp_path: Path,
    ) -> list:
        # _emit_audit_run_events requires _resolved_effective populated, which
        # _ingest_project does as a side effect. Consume the workunits but
        # discard them — we only care about the audit-run-event call after.
        list(_run_project(source, model_dict, {}))
        path = self._write_results(tmp_path, results)
        return list(source._emit_audit_run_events(path))

    def test_incident_emitted_for_failing_audit(self, tmp_path):

        source = _make_source()
        model = _make_mock_model("star.dim_developer")

        workunits = self._run_project_then_audit(
            source,
            {"star.dim_developer": model},
            [
                {
                    "model": "star.dim_developer",
                    "audit": "not_null",
                    "columns": ["id"],
                    "status": "fail",
                    "failing_rows": 7,
                },
            ],
            tmp_path,
        )

        incidents = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), IncidentInfoClass)
        ]
        assert len(incidents) == 1
        info = incidents[0]
        assert info.type == "CUSTOM"
        assert info.customType == "SQLMESH_AUDIT/not_null"
        assert SQLMESH_PLATFORM in info.entities[0]
        # Source links back to the assertion that fired
        assert info.source is not None
        assert info.source.type == "ASSERTION_FAILURE"
        assert info.source.sourceUrn.startswith("urn:li:assertion:")
        # The exact failing-row count is surfaced in both the title and the
        # description, so a regression that drops it is caught (a bare "7 in
        # title" would also pass on an unrelated 7 elsewhere in the string).
        assert "(7 failing rows)" in info.title
        assert "7 failing rows" in info.description

    def test_no_incident_for_passing_audit(self, tmp_path):

        source = _make_source()
        model = _make_mock_model("star.dim_developer")

        workunits = self._run_project_then_audit(
            source,
            {"star.dim_developer": model},
            [
                {
                    "model": "star.dim_developer",
                    "audit": "not_null",
                    "columns": ["id"],
                    "status": "pass",
                    "failing_rows": 0,
                },
            ],
            tmp_path,
        )

        incidents = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), IncidentInfoClass)
        ]
        assert incidents == []

    def test_disable_via_config(self, tmp_path):

        source = _make_source({"emit_incidents_on_failure": False})
        model = _make_mock_model("star.dim_developer")

        workunits = self._run_project_then_audit(
            source,
            {"star.dim_developer": model},
            [
                {
                    "model": "star.dim_developer",
                    "audit": "not_null",
                    "columns": ["id"],
                    "status": "fail",
                    "failing_rows": 3,
                },
            ],
            tmp_path,
        )

        # Assertion run event is still emitted; just no incident
        incidents = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), IncidentInfoClass)
        ]
        assert incidents == []

    def test_incident_urn_is_idempotent(self, tmp_path):
        """Two ingest passes against the same audit-results JSON produce
        the same Incident URN — re-ingest updates the incident in place
        rather than creating duplicates."""
        source = _make_source()
        model = _make_mock_model("star.dim_developer")
        results = [
            {
                "model": "star.dim_developer",
                "audit": "not_null",
                "columns": ["id"],
                "status": "fail",
                "failing_rows": 7,
            }
        ]

        wu1 = self._run_project_then_audit(
            source, {"star.dim_developer": model}, results, tmp_path
        )
        wu2 = self._run_project_then_audit(
            source, {"star.dim_developer": model}, results, tmp_path
        )

        urn1 = next(
            wu.metadata.entityUrn
            for wu in wu1
            if str(wu.metadata.entityUrn).startswith("urn:li:incident:")
        )
        urn2 = next(
            wu.metadata.entityUrn
            for wu in wu2
            if str(wu.metadata.entityUrn).startswith("urn:li:incident:")
        )
        assert urn1 == urn2


class TestAuditRunEventUrnMatching:
    """Run events must land on the exact assertion URN the definition used.

    The suffix is computed by a single shared helper so the definition side
    (_emit_single_audit) and run-event side (_audit_run_events_for_entry) can't
    drift. These tests pin that both hash to the same URN — including the
    unknown/custom-audit case, which previously diverged (definition used ""
    while run events joined the columns).
    """

    def _write_results(self, tmp_path: Path, results: list) -> str:
        f = Path(tmp_path) / "audit_results.json"
        f.write_text(
            _json.dumps(
                {
                    "metadata": {"generated_at": "2026-05-28T00:00:00"},
                    "results": results,
                }
            ),
            encoding="utf-8",
        )
        return str(f)

    def _definition_urn(self, workunits: list, audit_substr: str) -> str:
        for wu in workunits:
            aspect = getattr(wu.metadata, "aspect", None)
            if (
                isinstance(aspect, AssertionInfoClass)
                and aspect.customProperties.get("sqlmesh.audit") == audit_substr
            ):
                return wu.metadata.entityUrn
        raise AssertionError(f"no assertion definition for {audit_substr}")

    def _run_event_urns(
        self, source: SqlmeshSource, tmp_path: Path, results: list
    ) -> List[str]:
        path = self._write_results(tmp_path, results)
        return [
            event.assertionUrn
            for event in _aspects_of_type(
                source._emit_audit_run_events(path), AssertionRunEventClass
            )
        ]

    def test_column_audit_run_event_matches_definition(self, tmp_path):
        source = _make_source()
        col = MagicMock()
        col.name = "id"
        model = _make_mock_model("star.dim_developer")
        model.audits = [("not_null", {"columns": MagicMock(expressions=[col])})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})
        definition_urn = self._definition_urn(workunits, "not_null")

        run_urns = self._run_event_urns(
            source,
            tmp_path,
            [
                {
                    "model": "star.dim_developer",
                    "audit": "not_null",
                    "columns": ["id"],
                    "status": "pass",
                    "failing_rows": 0,
                }
            ],
        )
        assert definition_urn in run_urns

    def test_unknown_audit_with_columns_run_event_matches_definition(self, tmp_path):
        """Regression: an unknown audit's definition uses an empty suffix, so a
        run event whose results list columns must still resolve to that same
        URN — not one built by joining the columns."""
        source = _make_source()
        model = _make_mock_model("star.dim_developer")
        model.audits = [("custom_drift_check", {})]

        workunits = _run_project(source, {"star.dim_developer": model}, {})
        definition_urn = self._definition_urn(workunits, "custom_drift_check")

        run_urns = self._run_event_urns(
            source,
            tmp_path,
            [
                {
                    "model": "star.dim_developer",
                    "audit": "custom_drift_check",
                    "columns": ["a", "b"],
                    "status": "fail",
                    "failing_rows": 4,
                }
            ],
        )
        assert definition_urn in run_urns

    def test_malformed_entry_skipped_and_valid_one_still_emitted(self, tmp_path):
        """One malformed entry must not abort the file: it is skipped with a
        warning while a valid entry still yields its AssertionRunEvent."""
        source = _make_source()
        col = MagicMock()
        col.name = "id"
        model = _make_mock_model("star.dim_developer")
        model.audits = [("not_null", {"columns": MagicMock(expressions=[col])})]
        _run_project(source, {"star.dim_developer": model}, {})

        path = self._write_results(
            tmp_path,
            [
                "totally-not-an-entry",
                {
                    "model": "star.dim_developer",
                    "audit": "not_null",
                    "columns": ["id"],
                    "status": "fail",
                    "failing_rows": 2,
                },
            ],
        )
        before = len(list(source.report.warnings))
        run_events = _aspects_of_type(
            source._emit_audit_run_events(path), AssertionRunEventClass
        )
        assert len(run_events) == 1
        assert len(list(source.report.warnings)) > before


class TestAuditResultUrnResolution:
    """_sqlmesh_urn_for_audit_result: cached hit, cache-miss fallback, and the
    no-model-ingested guard — the gateway-aware cache this rework added, whose
    fallback path had no coverage."""

    def test_cache_hit_returns_ingested_urn(self):
        source = _make_source()
        model = _make_mock_model("star.dim_developer")
        _run_project(source, {"star.dim_developer": model}, {})

        urn = source._sqlmesh_urn_for_audit_result("star.dim_developer")
        assert urn is not None
        assert SQLMESH_PLATFORM in urn
        assert "dim_developer" in urn

    def test_cache_miss_for_un_ingested_model_skips_and_warns(self):
        source = _make_source()
        model = _make_mock_model("star.dim_developer")
        _run_project(source, {"star.dim_developer": model}, {})

        before = len(list(source.report.warnings))
        urn = source._sqlmesh_urn_for_audit_result("star.not_ingested")
        # No assertion definition was emitted for this model, so fabricating a
        # URN would attach orphaned run events/incidents to a non-existent
        # assertion. Skip (return None) and surface a warning instead.
        assert urn is None
        assert len(list(source.report.warnings)) > before

    def test_no_model_ingested_returns_none_and_warns(self):
        source = _make_source()
        # _resolved_effective is None because no project was ingested.
        before = len(list(source.report.warnings))
        urn = source._sqlmesh_urn_for_audit_result("star.dim_developer")
        assert urn is None
        assert len(list(source.report.warnings)) > before


class TestLineageEmission:
    def test_lineage_points_to_sqlmesh_urns(self):
        """Lineage edges for managed deps target sqlmesh URNs, not warehouse URNs."""
        source = _make_source()
        upstream = _make_mock_model("star.base_developer")
        model = _make_mock_model(depends_on={"star.base_developer"})

        # Both models in context → Category 1 (managed) → sqlmesh URN
        workunits = _run_project(
            source,
            {"star.dim_developer": model, "star.base_developer": upstream},
            {},
        )

        lineage_aspects = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage_aspects) == 1
        assert len(lineage_aspects[0].upstreams) == 1
        upstream_urn = lineage_aspects[0].upstreams[0].dataset
        assert SQLMESH_PLATFORM in upstream_urn
        assert "base_developer" in upstream_urn
        assert WAREHOUSE_PLATFORM not in upstream_urn

    def test_no_lineage_when_disabled(self):
        source = _make_source({"include_lineage": False})
        model = _make_mock_model(depends_on={"star.base_developer"})

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        lineage_aspects = [
            wu
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage_aspects) == 0

    def test_denied_deps_excluded_from_lineage(self):
        source = _make_source({"model_name_pattern": {"deny": ["star.raw_.*"]}})
        model = _make_mock_model(depends_on={"star.base_developer", "star.raw_source"})

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        lineage_aspects = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage_aspects) == 1
        upstream_urns = [u.dataset for u in lineage_aspects[0].upstreams]
        assert all("raw_source" not in u for u in upstream_urns)
        assert any("base_developer" in u for u in upstream_urns)


class TestColumnLineage:
    """Tests for column-level lineage. Patches _build_column_lineage directly
    since sqlmesh is not installed in the test venv."""

    def test_column_lineage_emitted_when_enabled(self):
        """FineGrainedLineage from _build_column_lineage appears in output."""

        source = _make_source()
        upstream = _make_mock_model("star.base_developer")
        model = _make_mock_model(
            "star.dim_developer",
            columns={"developer_id": MagicMock(__str__=lambda s: "BIGINT")},
            depends_on={"star.base_developer"},
        )

        fake_cll = [
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                upstreams=[
                    "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.base_developer,PROD),id)"
                ],
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                downstreams=[
                    "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD),developer_id)"
                ],
            )
        ]

        with patch.object(source, "_build_column_lineage", return_value=fake_cll):
            workunits = _run_project(
                source,
                # Only dim_developer in context.models — base_developer accessible via
                # get_model() but not iterated itself to avoid duplicate CLL aspects
                {"star.dim_developer": model},
                {},
                extra_models={"star.base_developer": upstream},
            )

        cll_aspects = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
            and getattr(wu.metadata.aspect, "fineGrainedLineages", None)
        ]
        assert len(cll_aspects) == 1
        fg = cll_aspects[0].fineGrainedLineages[0]
        assert "developer_id" in fg.downstreams[0]
        assert "id" in fg.upstreams[0]

    def test_no_column_lineage_when_disabled(self):
        source = _make_source({"include_column_lineage": False})
        model = _make_mock_model(depends_on={"star.base_developer"})
        upstream = _make_mock_model("star.base_developer")

        with patch.object(source, "_build_column_lineage", return_value=[]) as mock_cll:
            _run_project(
                source,
                {"star.dim_developer": model, "star.base_developer": upstream},
                {},
            )
            mock_cll.assert_not_called()

    def test_no_cll_mcp_when_build_returns_empty(self):
        """When _build_column_lineage returns [] no extra MCP is emitted."""
        source = _make_source()
        model = _make_mock_model(depends_on={"star.base_developer"})
        upstream = _make_mock_model("star.base_developer")

        with patch.object(source, "_build_column_lineage", return_value=[]):
            workunits = _run_project(
                source,
                {"star.dim_developer": model, "star.base_developer": upstream},
                {},
            )

        cll_aspects = [
            wu
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
            and getattr(wu.metadata.aspect, "fineGrainedLineages", None)
        ]
        assert len(cll_aspects) == 0


def _install_fake_column_dependencies(
    monkeypatch: pytest.MonkeyPatch, deps_by_column: dict
) -> None:
    """Fake ``sqlmesh.core.lineage.column_dependencies`` so tests run the real
    (un-mocked) ``_build_column_lineage`` body."""

    def _column_dependencies(ctx: Any, model_name: str, col: str | exp.Column) -> dict:
        deps = deps_by_column.get(col.name if isinstance(col, exp.Column) else col, {})
        if isinstance(deps, BaseException):
            raise deps
        return deps

    install_column_dependencies(monkeypatch, _column_dependencies)


class TestColumnLineageFilter:
    """Regression: _build_column_lineage's model_name_pattern filter must drop
    denied upstreams from column-level edges too, not just table-level ones.
    Runs the real _build_column_lineage (column_dependencies faked in), so the
    filter is actually exercised rather than mocked away."""

    def test_denied_upstream_excluded_from_column_lineage(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_fake_column_dependencies(
            monkeypatch,
            {
                "developer_id": {
                    "star.base_developer": {"id"},
                    "raw.denied_table": {"secret"},
                }
            },
        )
        source = _make_source({"model_name_pattern": {"deny": ["raw\\..*"]}})
        upstream = _make_mock_model("star.base_developer")
        model = _make_mock_model(
            "star.dim_developer",
            columns={"developer_id": MagicMock(__str__=lambda s: "BIGINT")},
            depends_on={"star.base_developer"},
        )

        workunits = _run_project(
            source,
            {"star.dim_developer": model},
            {},
            extra_models={"star.base_developer": upstream},
        )

        cll = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
            and getattr(wu.metadata.aspect, "fineGrainedLineages", None)
        ]
        assert len(cll) == 1
        upstream_field_urns = cll[0].fineGrainedLineages[0].upstreams
        # The allowed upstream is present; the denied one is filtered out of the
        # column-level edge entirely.
        assert any("base_developer" in u for u in upstream_field_urns)
        assert not any("denied_table" in u for u in upstream_field_urns)


class TestColumnLineageFailureReport:
    """A column that can't be resolved is reported once per model, with the
    reason, and the model's other columns keep their lineage."""

    @staticmethod
    def _run(
        monkeypatch: pytest.MonkeyPatch, deps_by_column: dict
    ) -> "tuple[SqlmeshSource, list]":
        _install_fake_column_dependencies(monkeypatch, deps_by_column)
        source = _make_source()
        model = _make_mock_model(
            "star.dim_developer",
            columns={
                name: MagicMock(__str__=lambda s: "BIGINT") for name in deps_by_column
            },
            depends_on={"star.base_developer"},
        )
        workunits = _run_project(
            source,
            {"star.dim_developer": model},
            {},
            extra_models={
                "star.base_developer": _make_mock_model("star.base_developer")
            },
        )
        return source, workunits

    @staticmethod
    def _failure_contexts(source: SqlmeshSource) -> List[str]:
        return [
            context
            for warning in source.report.warnings
            if warning.title == "Column lineage extraction failed"
            for context in warning.context
        ]

    def test_one_warning_per_model_names_columns_and_reasons(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        source, workunits = self._run(
            monkeypatch,
            {
                "developer_id": {"star.base_developer": {"id"}},
                "a": ValueError("Unknown column: X"),
                "b": ValueError("Unknown column: X"),
                "c": KeyError("y"),
            },
        )

        assert len(_column_lineage(workunits)) == 1
        assert source.report.num_column_lineage_parse_failures == 3
        [context] = self._failure_contexts(source)
        assert "Unknown column: X" in context and "KeyError" in context
        # The reason shared by more columns comes first.
        assert context.index("Unknown column: X") < context.index("KeyError")
        assert "developer_id" not in context

    def test_columns_failing_the_same_way_share_one_reason(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # SQLMesh names the column in its error; that mustn't split the group.
        source, _ = self._run(
            monkeypatch,
            {
                name: ValueError(f"Cannot find column '{name.upper()}' in query.")
                for name in ("a", "b", "c")
            },
        )

        [context] = self._failure_contexts(source)
        assert context.count("Cannot find column") == 1
        assert all(name in context for name in ("a", "b", "c"))

    def test_reason_keeps_the_first_line_and_is_bounded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        long_reason = "x" * 500
        source, _ = self._run(
            monkeypatch,
            {"a": RuntimeError(f"{long_reason}\nsecond line of the query")},
        )

        [context] = self._failure_contexts(source)
        assert "second line" not in context
        assert len(context) < 300

    def test_reason_drops_lines_after_the_first(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        source, _ = self._run(
            monkeypatch,
            {"a": RuntimeError("bad column\nSELECT secret_col FROM t")},
        )

        [context] = self._failure_contexts(source)
        assert "bad column" in context
        assert "secret_col" not in context

    def test_warning_caps_the_reasons_it_names(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        shown = datahub_sqlmesh_lineage._MAX_FAILURE_REASONS_SHOWN
        source, _ = self._run(
            monkeypatch,
            {f"c{i}": ValueError(f"reason {i}") for i in range(shown + 2)},
        )

        assert source.report.num_column_lineage_parse_failures == shown + 2
        [context] = self._failure_contexts(source)
        named = set(re.findall(r"\bc\d+\b", context))
        assert len(named) == shown

    def test_python_model_is_reported_as_python_not_as_a_failure(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_fake_column_dependencies(
            monkeypatch, {"developer_id": ValueError("placeholder query")}
        )
        source = _make_source()
        model = _make_mock_model(
            "star.py_model",
            columns={"developer_id": MagicMock(__str__=lambda s: "BIGINT")},
            depends_on={"star.base_developer"},
        )
        model.is_python = True

        _run_project(source, {"star.py_model": model}, {})

        assert source.report.num_column_lineage_parse_failures == 0
        assert not self._failure_contexts(source)
        assert [
            list(i.context) for i in source.report.infos if "Python" in (i.title or "")
        ] == [["star.py_model"]]


def _schema_field_paths(workunits: list) -> List[str]:
    for wu in workunits:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, SchemaMetadata):
            return [field.fieldPath for field in aspect.fields]
    raise AssertionError("no schemaMetadata emitted")


def _column_lineage(workunits: list) -> List[Any]:
    return [
        fgl
        for wu in workunits
        if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        for fgl in (wu.metadata.aspect.fineGrainedLineages or [])
    ]


class TestColumnNameCasing:
    """Schema field paths and column lineage must name a column the same way, or
    column-level lineage has nothing to attach to."""

    @pytest.mark.parametrize(
        "platform, extra_config, expected_field, expected_upstream",
        [
            # Snowflake lowercases URNs by default, columns included
            ("snowflake", {}, "psn", "id"),
            # An explicit setting wins over the platform default, either way
            ("snowflake", {"convert_column_urns_to_lowercase": False}, "PSN", "ID"),
            ("bigquery", {"convert_column_urns_to_lowercase": True}, "psn", "id"),
            # Other platforms keep SQLMesh's casing by default
            ("bigquery", {}, "PSN", "ID"),
        ],
    )
    def test_schema_and_column_lineage_use_the_same_casing(
        self,
        monkeypatch: pytest.MonkeyPatch,
        platform: str,
        extra_config: dict,
        expected_field: str,
        expected_upstream: str,
    ) -> None:
        _install_fake_column_dependencies(
            monkeypatch, {"PSN": {"star.base_developer": {"ID"}}}
        )
        source = _make_source({"target_platform": platform, **extra_config})
        upstream = _make_mock_model("star.base_developer")
        model = _make_mock_model(
            "star.dim_developer",
            columns={"PSN": MagicMock(__str__=lambda s: "BIGINT")},
            depends_on={"star.base_developer"},
        )

        workunits = _run_project(
            source,
            {"star.dim_developer": model},
            {},
            connection_type=platform,
            extra_models={"star.base_developer": upstream},
        )

        assert _schema_field_paths(workunits) == [expected_field]
        [fgl] = _column_lineage(workunits)
        assert [d.rsplit(",", 1)[1] for d in fgl.downstreams] == [f"{expected_field})"]
        assert [u.rsplit(",", 1)[1] for u in fgl.upstreams] == [f"{expected_upstream})"]


class TestQuotedColumnsAcrossDialects:
    """Every column gets column lineage whatever the dialect does with case. The
    columns are what SQLMesh 0.236 puts in columns_to_types for a model declaring
    "OwnerId", "FirstName" (quoted) and plain_col (unquoted)."""

    @pytest.mark.parametrize(
        "dialect, columns",
        [
            # Quoted names keep their case; unquoted ones fold up or down, so an
            # unquoted lookup of "FirstName" misses.
            ("snowflake", ["OwnerId", "FirstName", "PLAIN_COL"]),
            ("oracle", ["OwnerId", "FirstName", "PLAIN_COL"]),
            ("postgres", ["OwnerId", "FirstName", "plain_col"]),
            # SQLMesh lowercases even quoted names here.
            ("bigquery", ["ownerid", "firstname", "plain_col"]),
            # No case folding at all.
            ("mysql", ["OwnerId", "FirstName", "plain_col"]),
        ],
    )
    def test_every_column_gets_column_lineage(
        self, monkeypatch: pytest.MonkeyPatch, dialect: str, columns: List[str]
    ) -> None:
        upstream_name = "petshop.pet_owners"
        install_dialect_aware_column_dependencies(
            monkeypatch,
            dialect,
            {"petshop.pet_owner_names": {c: {upstream_name: {c}} for c in columns}},
        )
        source = _make_source({"convert_column_urns_to_lowercase": False})
        column_types = {c: MagicMock(__str__=lambda s: "VARCHAR") for c in columns}
        upstream = _make_mock_model(upstream_name, columns=column_types)
        model = _make_mock_model(
            "petshop.pet_owner_names",
            columns=column_types,
            depends_on={upstream_name},
        )

        workunits = _run_project(
            source,
            {"petshop.pet_owner_names": model},
            {},
            extra_models={upstream_name: upstream},
        )

        lineage = {
            fgl.downstreams[0].rsplit(",", 1)[1]: [
                u.rsplit(",", 1)[1] for u in fgl.upstreams
            ]
            for fgl in _column_lineage(workunits)
        }
        assert lineage == {f"{c})": [f"{c})"] for c in columns}
        assert source.report.num_column_lineage_parse_failures == 0


class TestLineageCategories:
    """Tests for the 3-category lineage handling."""

    def test_cat1_managed_model_uses_sqlmesh_urn(self):
        """Category 1: managed deps → sqlmesh URN."""
        source = _make_source()
        upstream = _make_mock_model("star.base_developer")
        model = _make_mock_model(depends_on={"star.base_developer"})

        workunits = _run_project(
            source,
            {"star.dim_developer": model, "star.base_developer": upstream},
            {},
        )

        lineage = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage) == 1
        upstream_urn = lineage[0].upstreams[0].dataset
        assert SQLMESH_PLATFORM in upstream_urn

    def test_cat3_undeclared_implicit_uses_warehouse_urn(self):
        """Category 3: dep not in context.models → warehouse URN directly."""
        source = _make_source()
        model = _make_mock_model(depends_on={"raw.source_table"})

        # raw.source_table is NOT in context.models → get_model returns None
        workunits = _run_project(source, {"star.dim_developer": model}, {})

        lineage = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage) == 1
        upstream_urn = lineage[0].upstreams[0].dataset
        assert WAREHOUSE_PLATFORM in upstream_urn
        assert SQLMESH_PLATFORM not in upstream_urn

    def test_cat2_declared_external_uses_sqlmesh_urn_by_default(self):
        """Category 2 default: declared external → sqlmesh Source entity."""
        source = _make_source()
        external_model = _make_mock_model("raw.source_table", kind_name="EXTERNAL")
        model = _make_mock_model(depends_on={"raw.source_table"})

        workunits = _run_project(
            source,
            {"star.dim_developer": model},
            {},
            extra_models={"raw.source_table": external_model},
        )

        lineage = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage) == 1
        upstream_urn = lineage[0].upstreams[0].dataset
        assert SQLMESH_PLATFORM in upstream_urn

    def test_cat2_skip_external_uses_warehouse_urn(self):
        """Category 2 with skip_external_models_in_lineage → warehouse URN."""
        source = _make_source({"skip_external_models_in_lineage": True})
        external_model = _make_mock_model("raw.source_table", kind_name="EXTERNAL")
        model = _make_mock_model(depends_on={"raw.source_table"})

        workunits = _run_project(
            source,
            {"star.dim_developer": model},
            {},
            extra_models={"raw.source_table": external_model},
        )

        lineage = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage) == 1
        upstream_urn = lineage[0].upstreams[0].dataset
        assert WAREHOUSE_PLATFORM in upstream_urn
        assert SQLMESH_PLATFORM not in upstream_urn

    def test_dep_filtered_by_model_kind_uses_warehouse_urn(self):
        """A managed dep excluded by model_kind_filter has no sqlmesh entity, so
        lineage points at its warehouse URN instead of a dangling sqlmesh URN."""
        source = _make_source({"model_kind_filter": ["VIEW"]})
        # Upstream is a FULL model (filtered out); the downstream VIEW is emitted.
        upstream = _make_mock_model("star.base_developer", kind_name="FULL")
        model = _make_mock_model(
            "star.dim_developer",
            depends_on={"star.base_developer"},
            kind_name="VIEW",
        )

        workunits = _run_project(
            source,
            {"star.dim_developer": model, "star.base_developer": upstream},
            {},
        )

        lineage = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage) == 1
        upstream_urn = lineage[0].upstreams[0].dataset
        assert WAREHOUSE_PLATFORM in upstream_urn
        assert SQLMESH_PLATFORM not in upstream_urn

    def test_include_database_name_false_strips_catalog(self):
        """include_database_name=False drops catalog from warehouse sibling URN."""
        source = _make_source(
            {"default_catalog": "analytics", "include_database_name": False}
        )
        model = _make_mock_model("star.dim_developer")

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        sibling_targets = [
            aspect.siblings[0] for aspect in _aspects_of_type(workunits, SiblingsClass)
        ]
        warehouse_urn = next(u for u in sibling_targets if WAREHOUSE_PLATFORM in u)
        # With include_database_name=False, catalog 'analytics' is stripped
        assert "analytics" not in warehouse_urn
        assert "dim_developer" in warehouse_urn


class TestPlatformDetection:
    def test_target_platform_auto_detected_from_connection(self):
        """target_platform detected from gateway connection type when not configured."""
        source = _make_source({"target_platform": None})
        model = _make_mock_model()

        workunits = _run_project(
            source, {"star.dim_developer": model}, {}, connection_type="bigquery"
        )

        sibling_targets = [
            aspect.siblings[0] for aspect in _aspects_of_type(workunits, SiblingsClass)
        ]
        assert any("bigquery" in u for u in sibling_targets)

    def test_explicit_target_platform_overrides_auto_detection(self):
        source = _make_source({"target_platform": "redshift"})
        model = _make_mock_model()

        # connection_type says databricks, but explicit config says redshift
        workunits = _run_project(
            source, {"star.dim_developer": model}, {}, connection_type="databricks"
        )

        sibling_targets = [
            aspect.siblings[0] for aspect in _aspects_of_type(workunits, SiblingsClass)
        ]
        assert any("redshift" in u for u in sibling_targets)
        assert not any("databricks" in u for u in sibling_targets)


def _effective(source: SqlmeshSource) -> _EffectiveProjectConfig:
    """Return the resolved effective config."""

    return _EffectiveProjectConfig(
        project_path=source.config.project_path,
        gateway=source.config.gateway,
        environment=source.config.environment,
        target_platform=source.config.target_platform,
        target_platform_instance=source.config.target_platform_instance,
        sqlmesh_platform_instance=source.config.sqlmesh_platform_instance,
        default_catalog=source.config.default_catalog,
        convert_urns_to_lowercase=source.config.convert_urns_to_lowercase,
    )


class TestNormalization:
    def test_quoted_names_are_normalized(self):
        source = _make_source({"target_platform": "databricks"})
        eff = _effective(source)
        assert (
            source._normalize_name('"STAR"."DIM_DEVELOPER"', eff)
            == "STAR.DIM_DEVELOPER"
        )
        assert (
            source._normalize_name("`star`.`dim_developer`", eff)
            == "star.dim_developer"
        )

    def test_lowercase_applied_when_configured(self):
        source = _make_source({"convert_urns_to_lowercase": True})
        eff = _effective(source)
        assert source._normalize_name("STAR.DIM_DEVELOPER", eff) == "star.dim_developer"

    def test_no_lowercase_for_non_snowflake_platforms(self):
        source = _make_source({"target_platform": "databricks"})
        eff = _effective(source)
        assert source._normalize_name("STAR.DIM_DEVELOPER", eff) == "STAR.DIM_DEVELOPER"

    def test_snowflake_auto_lowercases(self):
        source = _make_source({"target_platform": "snowflake"})
        eff = _effective(source)
        assert source._normalize_name("STAR.DIM_DEVELOPER", eff) == "star.dim_developer"

    def test_qualify_fqn_prepends_catalog_for_two_part_names(self):
        source = _make_source({"default_catalog": "analytics"})
        eff = _effective(source)
        assert (
            source._qualify_fqn("star.dim_developer", eff)
            == "analytics.star.dim_developer"
        )

    def test_qualify_fqn_leaves_three_part_names_unchanged(self):
        source = _make_source({"default_catalog": "analytics"})
        eff = _effective(source)
        assert (
            source._qualify_fqn("mydb.star.dim_developer", eff)
            == "mydb.star.dim_developer"
        )

    def test_qualify_fqn_no_op_when_catalog_not_set(self):
        source = _make_source()
        eff = _effective(source)
        assert source._qualify_fqn("star.dim_developer", eff) == "star.dim_developer"

    def test_qualify_fqn_lowercases_catalog(self):
        source = _make_source(
            {"default_catalog": "Analytics", "convert_urns_to_lowercase": True}
        )
        eff = _effective(source)
        assert (
            source._qualify_fqn("star.dim_developer", eff)
            == "analytics.star.dim_developer"
        )

    def test_target_platform_flows_to_effective_config(self):
        source = _make_source(
            {"target_platform": "bigquery", "default_catalog": "my-gcp-project"}
        )
        eff = _effective(source)
        assert eff.target_platform == "bigquery"
        assert eff.default_catalog == "my-gcp-project"

    def test_default_catalog_flows_to_effective_config(self):
        source = _make_source({"default_catalog": "analytics"})
        eff = _effective(source)
        assert eff.target_platform == WAREHOUSE_PLATFORM
        assert eff.default_catalog == "analytics"

    def test_sqlmesh_platform_instance_flows_to_effective_config(self):
        source = _make_source({"sqlmesh_platform_instance": "project_a"})
        eff = _effective(source)
        assert eff.sqlmesh_platform_instance == "project_a"


class TestBuildCountQuery:
    """Identifier quoting in _build_count_query — SQLGlot has to render the
    three-part name with dialect-correct quoting so hyphens, reserved words,
    and other identifier-significant characters don't break the query.
    """

    def test_three_part_name_hyphenated_catalog_duckdb(self):

        # 'sushi-example' is the canonical pathological case — bare splice
        # gives DuckDB `sushi - example` (a subtraction).
        sql = _build_count_query(
            "sushi-example.sqlmesh__sushimoderate.sushimoderate__top_waiters__abc",
            dialect="duckdb",
        )
        assert '"sushi-example"' in sql
        assert '"sqlmesh__sushimoderate"' in sql
        assert '"sushimoderate__top_waiters__abc"' in sql
        assert sql.startswith("SELECT COUNT(*)")

    def test_three_part_name_snowflake_uppercase(self):

        sql = _build_count_query(
            "ANALYTICS.SQLMESH__STAR.STAR__DIM_DEVELOPER__123",
            dialect="snowflake",
        )
        # Snowflake double-quotes preserve case; identifiers are kept.
        assert '"ANALYTICS"' in sql
        assert '"SQLMESH__STAR"' in sql
        assert '"STAR__DIM_DEVELOPER__123"' in sql

    def test_three_part_name_bigquery_uses_backticks(self):

        sql = _build_count_query(
            "my-gcp-project.sqlmesh__schema.dim_user__abc",
            dialect="bigquery",
        )
        # BigQuery quotes identifiers with backticks.
        assert "`my-gcp-project`" in sql
        assert "`sqlmesh__schema`" in sql
        assert "`dim_user__abc`" in sql

    def test_two_part_name(self):

        sql = _build_count_query("schema.table", dialect="duckdb")
        assert '"schema"' in sql
        assert '"table"' in sql
        assert "FROM " in sql

    def test_one_part_name(self):

        sql = _build_count_query("standalone_table", dialect="duckdb")
        assert '"standalone_table"' in sql

    def test_reserved_word_table_name_quoted(self):
        """SQL reserved words in identifiers must be quoted to be usable."""

        sql = _build_count_query("catalog.schema.order", dialect="duckdb")
        # "order" is a SQL reserved word; quoting prevents parser confusion
        assert '"order"' in sql


class TestSchemaEmission:
    def test_no_schema_when_disabled(self):
        source = _make_source({"include_schema": False})
        model = _make_mock_model()
        workunits = _run_project(source, {"star.dim_developer": model}, {})

        schema_aspects = [
            wu
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SchemaMetadata)
        ]
        assert len(schema_aspects) == 0

    def test_no_schema_when_model_has_no_columns(self):
        source = _make_source()
        model = _make_mock_model(columns={})
        workunits = _run_project(source, {"star.dim_developer": model}, {})

        schema_aspects = [
            wu
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), SchemaMetadata)
        ]
        assert len(schema_aspects) == 0

    def test_snowflake_timestamp_resolves_to_time_not_bytes(self):
        # The shared cross-platform type map is last-writer-wins, so SQL
        # Server's TIMESTAMP -> BytesType shadows Snowflake's TIMESTAMP ->
        # TimeType. For a Snowflake target we must consult Snowflake's own
        # resolver so a sibling of a Snowflake table doesn't render a
        # timestamp column as an opaque bytes blob.
        from datahub.metadata.schema_classes import BytesTypeClass, TimeTypeClass

        source = _make_source()
        resolved = source._resolve_column_type("TIMESTAMP", "snowflake")
        assert isinstance(resolved, TimeTypeClass)

        # A platform without the conflict still flows through resolve_sql_type.
        other = source._resolve_column_type("TIMESTAMP", "sqlserver")
        assert isinstance(other, BytesTypeClass)


class TestErrorHandling:
    def test_failing_model_is_recorded_and_others_continue(self):
        source = _make_source()
        good_model = _make_mock_model("star.good_model")
        bad_model = _make_mock_model("star.bad_model")

        mock_ctx = _make_mock_context(
            {"star.bad_model": bad_model, "star.good_model": good_model}, {}
        )

        with (
            patch(
                "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
                return_value=mock_ctx,
            ),
            patch.object(
                source,
                "_emit_model",
                side_effect=[RuntimeError("boom"), iter([])],
            ),
        ):
            list(source._ingest_project())

        assert source.report.models_scanned == 2
        assert any(m == "star.bad_model" for m in source.report.models_failed)

    def test_context_init_failure_is_fatal_and_yields_nothing(self):
        source = _make_source()
        with patch(
            "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
            side_effect=Exception("connection refused"),
        ):
            workunits = list(source._ingest_project())

        assert workunits == []
        assert len(source.report.failures) > 0


class TestEnvironmentSuffix:
    """Tests for environment suffix auto-detection (REQ-12)."""

    def _make_effective(
        self, env: str, suffix_target: str, catalog_mapping: dict | None = None
    ) -> _EffectiveProjectConfig:

        return _EffectiveProjectConfig(
            project_path="/proj",
            gateway=None,
            environment=env,
            target_platform="snowflake",
            target_platform_instance=None,
            sqlmesh_platform_instance=None,
            default_catalog=None,
            convert_urns_to_lowercase=False,
            env_suffix_target=suffix_target,
            env_catalog_mapping=catalog_mapping or {},
        )

    def test_prod_no_suffix(self):
        source = _make_source()
        eff = self._make_effective("prod", "schema")
        assert (
            source._apply_env_suffix("analytics.star.dim_developer", eff)
            == "analytics.star.dim_developer"
        )

    def test_schema_mode_suffixes_schema(self):
        source = _make_source()
        eff = self._make_effective("dev", "schema")
        result = source._apply_env_suffix("analytics.star.dim_developer", eff)
        assert result == "analytics.star__dev.dim_developer"

    def test_table_mode_suffixes_table(self):
        source = _make_source()
        eff = self._make_effective("dev", "table")
        result = source._apply_env_suffix("analytics.star.dim_developer", eff)
        assert result == "analytics.star.dim_developer__dev"

    def test_catalog_mode_suffixes_catalog(self):
        source = _make_source()
        eff = self._make_effective("dev", "catalog")
        result = source._apply_env_suffix("analytics.star.dim_developer", eff)
        assert result == "analytics__dev.star.dim_developer"

    def test_catalog_mapping_overrides_suffix(self):
        source = _make_source()
        eff = self._make_effective(
            "dev", "schema", catalog_mapping={"dev": "dev_catalog"}
        )
        result = source._apply_env_suffix("analytics.star.dim_developer", eff)
        assert result == "dev_catalog.star.dim_developer"

    def test_suffix_applied_in_warehouse_urn(self):
        """Environment suffix flows through to the warehouse sibling URN."""
        model = _make_mock_model()

        # Mock context with env_suffix_target = "schema"
        mock_ctx = _make_mock_context({"star.dim_developer": model}, {})
        mock_ctx.config.environment_suffix_target = "schema"
        mock_ctx.config.environment_catalog_mapping = {}

        config = SqlmeshSourceConfig.model_validate(
            {
                "project_path": "/proj",
                "environment": "dev",
                "target_platform": "snowflake",
                "env": "DEV",
            }
        )
        source2 = SqlmeshSource(config, PipelineContext(run_id="test"))

        with patch(
            "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
            return_value=mock_ctx,
        ):
            workunits = list(source2._ingest_project())

        sibling_targets = [
            aspect.siblings[0] for aspect in _aspects_of_type(workunits, SiblingsClass)
        ]
        warehouse_urn = next(u for u in sibling_targets if "snowflake" in u)
        # In dev with schema mode: star__dev schema, not star
        assert "star__dev" in warehouse_urn
        assert "dim_developer" in warehouse_urn

    def test_external_model_warehouse_urn_has_no_env_suffix(self):
        """SQLMesh builds per-environment views only for models it manages, so in
        dev an external model still reads raw.customers, not raw__dev.customers."""
        external = _make_mock_model("raw.customers", kind_name="EXTERNAL")
        managed = _make_mock_model("star.dim_developer", depends_on={"raw.customers"})
        mock_ctx = _make_mock_context(
            {"raw.customers": external, "star.dim_developer": managed}, {}
        )
        mock_ctx.config.environment_suffix_target = "schema"
        mock_ctx.config.environment_catalog_mapping = {}
        config = SqlmeshSourceConfig.model_validate(
            {
                "project_path": "/proj",
                "environment": "dev",
                "target_platform": "snowflake",
            }
        )
        source = SqlmeshSource(config, PipelineContext(run_id="test"))

        with patch(
            "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
            return_value=mock_ctx,
        ):
            workunits = list(source._ingest_project())

        warehouse_urns = {
            urn
            for aspect in _aspects_of_type(workunits, SiblingsClass)
            for urn in aspect.siblings
            if "snowflake" in urn
        } | {
            upstream.dataset
            for aspect in _aspects_of_type(workunits, UpstreamLineageClass)
            for upstream in aspect.upstreams
            if "snowflake" in upstream.dataset
        }
        assert any("raw.customers" in u for u in warehouse_urns)
        assert not any("raw__dev" in u for u in warehouse_urns)
        assert any("star__dev.dim_developer" in u for u in warehouse_urns)


class TestModelFiltering:
    def test_denied_model_emits_no_workunits_and_is_not_scanned(self):
        source = _make_source({"model_name_pattern": {"deny": ["star\\.raw_.*"]}})
        raw_model = _make_mock_model("star.raw_source")

        workunits = _run_project(source, {"star.raw_source": raw_model}, {})

        assert workunits == []
        assert source.report.models_scanned == 0

    def test_model_kind_filter_accepts_valid_kinds(self):
        source = _make_source(
            {"model_kind_filter": ["FULL", "INCREMENTAL_BY_TIME_RANGE"]}
        )
        assert source.config.model_kind_filter == [
            "FULL",
            "INCREMENTAL_BY_TIME_RANGE",
        ]

    def test_model_kind_filter_rejects_unknown_kind(self):
        # A typo would otherwise silently ingest nothing; the validator fails fast.
        with pytest.raises(ValueError, match="unknown model kind"):
            SqlmeshSourceConfig.model_validate(
                {
                    "project_path": "/p",
                    "target_platform": "snowflake",
                    "model_kind_filter": ["FULL", "INCREMENTAL"],
                }
            )


class TestTagAndOwnerExtraction:
    def test_tags_get_configured_prefix(self):
        source = _make_source()  # default tag_prefix = "sqlmesh:"
        model = _make_mock_model(tags=["pii", "gold"])
        assert source._get_tags(model) == [
            str(TagUrn("sqlmesh:pii")),
            str(TagUrn("sqlmesh:gold")),
        ]

    def test_empty_tag_prefix_uses_tags_as_is(self):
        source = _make_source({"tag_prefix": ""})
        assert source._get_tags(_make_mock_model(tags=["pii"])) == [str(TagUrn("pii"))]

    def test_no_tags_returns_empty(self):
        source = _make_source()
        assert source._get_tags(_make_mock_model(tags=[])) == []

    def test_owner_none_when_absent(self):
        source = _make_source()
        assert source._get_owner_urn(_make_mock_model(owner=None)) is None

    def test_owner_used_as_is_without_pattern(self):
        source = _make_source()
        assert source._get_owner_urn(_make_mock_model(owner="jdoe")) == make_user_urn(
            "jdoe"
        )

    def test_owner_extraction_pattern_uses_capture_group(self):
        # (.*)@.* strips the email domain, matching the config field's documented example.
        source = _make_source({"owner_extraction_pattern": r"(.*)@.*"})
        assert source._get_owner_urn(
            _make_mock_model(owner="jane@corp.com")
        ) == make_user_urn("jane")


class TestStaleFingerprintDetection:
    def _custom_props(self, source: SqlmeshSource, snapshot: MagicMock) -> dict:
        model = _make_mock_model()
        workunits = _run_project(
            source, {"star.dim_developer": model}, {"star.dim_developer": snapshot}
        )
        props_aspects = [
            wu.metadata.aspect
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), DatasetPropertiesClass)
        ]
        assert len(props_aspects) == 1
        return dict(props_aspects[0].customProperties or {})

    def test_stale_fingerprint_flagged_when_snapshot_old(self):
        snapshot = _make_mock_snapshot()
        snapshot.updated_ts = 1_000  # epoch millis: 1970 — ancient
        source = _make_source({"detect_stale_fingerprints": True})
        props = self._custom_props(source, snapshot)
        assert props.get("sqlmesh.fingerprint_stale") == "true"

    def test_fresh_fingerprint_not_flagged(self):
        snapshot = _make_mock_snapshot()
        snapshot.updated_ts = int(time.time() * 1000)
        source = _make_source({"detect_stale_fingerprints": True})
        props = self._custom_props(source, snapshot)
        assert "sqlmesh.fingerprint_stale" not in props

    def test_stale_fingerprint_not_flagged_when_disabled(self):
        snapshot = _make_mock_snapshot()
        snapshot.updated_ts = 1_000
        source = _make_source({})  # detect_stale_fingerprints defaults to False
        props = self._custom_props(source, snapshot)
        assert "sqlmesh.fingerprint_stale" not in props

    def test_missing_snapshot_timestamp_treated_as_unknown_not_stale(self):
        snapshot = _make_mock_snapshot()
        snapshot.updated_ts = 0
        source = _make_source({"detect_stale_fingerprints": True})
        props = self._custom_props(source, snapshot)
        assert "sqlmesh.fingerprint_stale" not in props


class TestConfigValidation:
    def test_target_platform_sqlmesh_rejected(self):
        # Guards the common misconfiguration of pointing the warehouse platform
        # back at sqlmesh itself, which would break sibling URN stitching.
        with pytest.raises(ValueError, match="cannot be 'sqlmesh'"):
            SqlmeshSourceConfig.model_validate(
                {"project_path": "/p", "target_platform": "sqlmesh"}
            )

    def test_gateway_override_target_platform_sqlmesh_rejected(self):
        # Same guard must apply per-gateway: a gateway override of "sqlmesh"
        # would silently corrupt that gateway's sibling URNs.
        with pytest.raises(ValueError, match="cannot be 'sqlmesh'"):
            SqlmeshSourceConfig.model_validate(
                {
                    "project_path": "/p",
                    "gateway_overrides": {"gw": {"target_platform": "sqlmesh"}},
                }
            )


# ---------------------------------------------------------------------------
# Tobiko Cloud token config + state-store fallback
#
# These tests cover the no-creds path described by enterprise Tobiko Cloud
# patches: an EnterpriseConfig project whose RemoteCloudSchedulerConfig would
# normally crash Context init when there's no Tobiko Cloud token. We can't
# install the real tobikodata package (it's gated behind a cloud account), so
# the shim is exercised against a fake module tree wired into sys.modules.
# ---------------------------------------------------------------------------


def _install_fake_tobikodata(
    monkeypatch: pytest.MonkeyPatch, error_message: str
) -> Any:
    """Insert a tobikodata.sqlmesh_enterprise.config.scheduler stand-in into
    sys.modules whose RemoteCloudSchedulerConfig raises ConfigError on every
    state-sync call. The shim's contract is independent of tobikodata's real
    internals — it only needs the class to exist and to raise."""
    # Skip when sqlmesh's import chain is broken in this venv (e.g. an
    # sqlglot/sqlmesh version mismatch). The shim's contract is the same in
    # CI where the deps line up.
    pytest.importorskip("sqlmesh.utils.errors")
    from sqlmesh.utils.errors import ConfigError

    class RemoteCloudSchedulerConfig:
        def create_state_sync(self, context):
            raise ConfigError(error_message)

        def state_sync_fingerprint(self, context):
            raise ConfigError(error_message)

    scheduler_mod = types.ModuleType("tobikodata.sqlmesh_enterprise.config.scheduler")
    scheduler_mod.RemoteCloudSchedulerConfig = RemoteCloudSchedulerConfig  # type: ignore[attr-defined]
    for name, mod in [
        ("tobikodata", types.ModuleType("tobikodata")),
        (
            "tobikodata.sqlmesh_enterprise",
            types.ModuleType("tobikodata.sqlmesh_enterprise"),
        ),
        (
            "tobikodata.sqlmesh_enterprise.config",
            types.ModuleType("tobikodata.sqlmesh_enterprise.config"),
        ),
        ("tobikodata.sqlmesh_enterprise.config.scheduler", scheduler_mod),
    ]:
        monkeypatch.setitem(sys.modules, name, mod)
    return RemoteCloudSchedulerConfig


class TestTobikoCloudConfig:
    def test_token_and_file_both_set_is_rejected(self, tmp_path):
        token_file = tmp_path / "tok"
        token_file.write_text("x")
        with pytest.raises(ValueError, match="at most one"):
            SqlmeshSourceConfig.model_validate(
                {
                    "project_path": "/p",
                    "gateway": "gw",
                    "tobiko_cloud_token": "v",
                    "tobiko_cloud_token_file": str(token_file),
                }
            )

    def test_token_without_gateway_is_rejected(self):
        with pytest.raises(ValueError, match="gateway is required"):
            SqlmeshSourceConfig.model_validate(
                {"project_path": "/p", "tobiko_cloud_token": "v"}
            )

    def test_resolve_inline_token(self):
        cfg = SqlmeshSourceConfig.model_validate(
            {"project_path": "/p", "gateway": "gw", "tobiko_cloud_token": "value"}
        )
        assert cfg.resolve_tobiko_cloud_token() == "value"

    def test_resolve_no_token_returns_none(self):
        cfg = SqlmeshSourceConfig.model_validate({"project_path": "/p"})
        assert cfg.resolve_tobiko_cloud_token() is None

    def test_resolve_file_token_caches_then_picks_up_rotation(self, tmp_path):
        """Mirrors the k8s projected secret rotation pattern: the file is
        re-read only after the TTL cache is invalidated."""

        cache = _get_tobiko_token_file_cache()
        assert cache is not None  # cachetools is installed in the test env
        cache.clear()
        token_file = tmp_path / "tok"
        token_file.write_text("first\n")

        cfg = SqlmeshSourceConfig.model_validate(
            {
                "project_path": "/p",
                "gateway": "gw",
                "tobiko_cloud_token_file": str(token_file),
            }
        )
        assert cfg.resolve_tobiko_cloud_token() == "first"

        # Simulating a secret rotation: file content changes, cache hasn't expired.
        token_file.write_text("second\n")
        assert cfg.resolve_tobiko_cloud_token() == "first"

        # After TTL expiry (simulated by clearing the cache), the next resolve
        # observes the new content.
        cache = _get_tobiko_token_file_cache()
        assert cache is not None
        cache.clear()
        assert _read_tobiko_cloud_token_file(str(token_file)) == "second"

    def test_read_token_file_without_cachetools_falls_back_uncached(self, tmp_path):
        # When cachetools isn't installed the getter returns None; the read must
        # still work (uncached) rather than raising NameError on cachetools.
        token_file = tmp_path / "tok"
        token_file.write_text("tok-value\n")
        with patch(
            "datahub.ingestion.source.sqlmesh.sqlmesh_config._get_tobiko_token_file_cache",
            return_value=None,
        ):
            assert _read_tobiko_cloud_token_file(str(token_file)) == "tok-value"


class TestTobikoCloudStateFallback:
    """Contract tests for _install_tobiko_local_state_fallback_shim.

    We can't install the real tobikodata package, so we exercise the shim
    against a fake module tree. The shim's contract is precise: catch one
    specific ConfigError message and substitute an in-memory DuckDB state
    sync. Everything else surfaces.
    """

    def test_specific_no_creds_error_falls_back_to_local_state(self, monkeypatch):
        """The user's primary requirement: with no token configured and a
        project folder, an EnterpriseConfig project that would normally fail
        on RemoteCloudSchedulerConfig.create_state_sync can still init.
        """

        scheduler_cls = _install_fake_tobikodata(
            monkeypatch, "Cloud scheduler requires a cloud state connection"
        )
        _install_tobiko_local_state_fallback_shim()

        context = MagicMock()
        context.gateway = "gw"
        context.config.get_state_schema.return_value = "sqlmesh_state"
        context.cache_dir = pathlib.Path("/tmp/state-cache")  # sqlmesh joins via `/`
        context.console = MagicMock()

        result = scheduler_cls().create_state_sync(context)
        assert result is not None

    def test_unrelated_config_errors_propagate(self, monkeypatch):
        """If a token IS configured (or some other failure occurs), we want
        the real error — never silently swallow."""

        scheduler_cls = _install_fake_tobikodata(
            monkeypatch, "Some entirely different problem"
        )
        from sqlmesh.utils.errors import (
            ConfigError,  # safe: helper above skipped if sqlmesh broken
        )

        _install_tobiko_local_state_fallback_shim()

        with pytest.raises(ConfigError, match="entirely different"):
            scheduler_cls().create_state_sync(MagicMock())

    def test_fingerprint_also_falls_back(self, monkeypatch):

        scheduler_cls = _install_fake_tobikodata(
            monkeypatch, "Cloud scheduler requires a cloud state connection"
        )
        _install_tobiko_local_state_fallback_shim()

        # state_sync_fingerprint is called alongside create_state_sync; both
        # need the same fallback or Context init still blows up.
        fingerprint = scheduler_cls().state_sync_fingerprint(MagicMock())
        assert fingerprint

    def test_shim_is_idempotent(self, monkeypatch):

        scheduler_cls = _install_fake_tobikodata(
            monkeypatch, "Cloud scheduler requires a cloud state connection"
        )
        _install_tobiko_local_state_fallback_shim()
        wrapped_once = scheduler_cls.create_state_sync
        _install_tobiko_local_state_fallback_shim()
        assert scheduler_cls.create_state_sync is wrapped_once

    def test_noop_when_tobikodata_not_installed(self, monkeypatch):
        for key in list(sys.modules):
            if key.startswith("tobikodata"):
                monkeypatch.delitem(sys.modules, key, raising=False)

        _install_tobiko_local_state_fallback_shim()  # must not raise


@pytest.fixture
def _enterprise_compat_patches_isolated(monkeypatch):
    """Save/restore the global state mutated by the enterprise compat patches
    so tests don't pollute one another or the rest of the suite."""
    pytest.importorskip("sqlmesh.core.config.loader")
    import sqlmesh.core.config.loader as loader_mod
    from sqlmesh.core.config.connection import SnowflakeConnectionConfig

    # Save current state
    saved_convert = loader_mod.convert_config_type
    saved_app_field = SnowflakeConnectionConfig.model_fields["application"]
    saved_app_annotation = saved_app_field.annotation
    saved_convert_sentinel = getattr(
        loader_mod.convert_config_type, _TOBIKO_CONVERT_PATCH_SENTINEL, False
    )
    saved_snowflake_sentinel = getattr(
        SnowflakeConnectionConfig, _TOBIKO_SNOWFLAKE_APP_PATCH_SENTINEL, False
    )

    yield monkeypatch

    # Restore
    loader_mod.convert_config_type = saved_convert
    saved_app_field.annotation = saved_app_annotation
    SnowflakeConnectionConfig.model_rebuild(force=True)
    if not saved_convert_sentinel and hasattr(
        loader_mod.convert_config_type, _TOBIKO_CONVERT_PATCH_SENTINEL
    ):
        delattr(loader_mod.convert_config_type, _TOBIKO_CONVERT_PATCH_SENTINEL)
    if not saved_snowflake_sentinel and hasattr(
        SnowflakeConnectionConfig, _TOBIKO_SNOWFLAKE_APP_PATCH_SENTINEL
    ):
        delattr(SnowflakeConnectionConfig, _TOBIKO_SNOWFLAKE_APP_PATCH_SENTINEL)


class TestEnterpriseConfigCompatPatches:
    """Contract tests for _install_enterprise_config_compat_patches.

    Patches 1 and 2 from enterprise Tobiko Cloud projects:
    - Patch 1: relax SnowflakeConnectionConfig.application Literal so the
      enterprise value "Tobiko_TobikoCloud" validates.
    - Patch 2: convert_config_type short-circuits on isinstance so an
      EnterpriseConfig subclass isn't re-instantiated as plain Config and
      stripped of its enterprise-only fields.
    """

    @staticmethod
    def _stub_tobikodata(monkeypatch):
        """Both patches gate on `import tobikodata` succeeding. We can't
        install the real package, so stub it into sys.modules."""
        monkeypatch.setitem(sys.modules, "tobikodata", types.ModuleType("tobikodata"))

    def test_patch1_relaxes_snowflake_application_literal(
        self, _enterprise_compat_patches_isolated
    ):
        from sqlmesh.core.config.connection import SnowflakeConnectionConfig

        self._stub_tobikodata(_enterprise_compat_patches_isolated)

        _install_enterprise_config_compat_patches()

        # After the patch, the application field is no longer a strict Literal —
        # the enterprise value "Tobiko_TobikoCloud" would validate alongside
        # the OSS default. We assert on the annotation rather than constructing
        # the model (Snowflake engine library may not be installed in CI).
        field = SnowflakeConnectionConfig.model_fields["application"]
        assert field.annotation is str

    def test_patch2_convert_config_type_returns_subclass_unchanged(
        self, _enterprise_compat_patches_isolated
    ):
        import sqlmesh.core.config.loader as loader_mod
        from sqlmesh.core.config import Config

        self._stub_tobikodata(_enterprise_compat_patches_isolated)

        _install_enterprise_config_compat_patches()

        class FakeEnterpriseConfig(Config):  # subclass, mirrors EnterpriseConfig
            pass

        instance = FakeEnterpriseConfig()
        # The OSS loader's strict check would treat this as needing
        # conversion; the patched function returns the subclass instance as-is.
        assert loader_mod.convert_config_type(instance, Config) is instance

    def test_patches_are_noop_when_tobikodata_absent(
        self, _enterprise_compat_patches_isolated
    ):
        monkeypatch = _enterprise_compat_patches_isolated
        for key in list(sys.modules):
            if key.startswith("tobikodata"):
                monkeypatch.delitem(sys.modules, key, raising=False)

        _install_enterprise_config_compat_patches()  # must not raise

    def test_patches_are_idempotent(self, _enterprise_compat_patches_isolated):
        import sqlmesh.core.config.loader as loader_mod

        self._stub_tobikodata(_enterprise_compat_patches_isolated)

        _install_enterprise_config_compat_patches()
        wrapped_once = loader_mod.convert_config_type
        _install_enterprise_config_compat_patches()
        assert loader_mod.convert_config_type is wrapped_once


@pytest.fixture
def _process_pool_patch_isolated():
    """Save/restore the patch sentinel and the SQLMesh factory attributes the
    patch swaps, so installing it in a test doesn't leak into the rest of the suite."""
    pytest.importorskip("sqlmesh.core.loader")
    import sqlmesh.core.loader as loader_mod
    import sqlmesh.core.model.cache as cache_mod

    import datahub.ingestion.source.sqlmesh.compat as compat_mod

    saved_flag = compat_mod._process_pool_patched
    saved_loader = loader_mod.create_process_pool_executor
    saved_cache = cache_mod.create_process_pool_executor
    compat_mod._process_pool_patched = False
    try:
        yield compat_mod, loader_mod, cache_mod
    finally:
        compat_mod._process_pool_patched = saved_flag
        loader_mod.create_process_pool_executor = saved_loader
        cache_mod.create_process_pool_executor = saved_cache


class TestProcessPoolPatch:
    """Contract tests for _install_process_pool_patch (the fork-deadlock guard)."""

    def test_redirects_loader_and_cache_factories(self, _process_pool_patch_isolated):
        compat_mod, loader_mod, cache_mod = _process_pool_patch_isolated
        from sqlmesh.utils.process import SynchronousPoolExecutor

        compat_mod._install_process_pool_patch()

        assert compat_mod._process_pool_patched is True
        # Both call sites that captured the factory by name now build a synchronous
        # in-process pool instead of forking a worker.
        assert isinstance(
            loader_mod.create_process_pool_executor(), SynchronousPoolExecutor
        )
        assert isinstance(
            cache_mod.create_process_pool_executor(), SynchronousPoolExecutor
        )

    def test_is_idempotent(self, _process_pool_patch_isolated):
        compat_mod, loader_mod, _ = _process_pool_patch_isolated

        compat_mod._install_process_pool_patch()
        first = loader_mod.create_process_pool_executor
        compat_mod._install_process_pool_patch()

        # Second call is a no-op: the same replacement is left in place, not re-wrapped.
        assert loader_mod.create_process_pool_executor is first

    def test_import_error_leaves_unpatched_without_raising(
        self, _process_pool_patch_isolated, monkeypatch
    ):
        compat_mod, _, _ = _process_pool_patch_isolated
        # Simulate the private SynchronousPoolExecutor symbol moving in a future
        # sqlmesh: the install must log and carry on rather than raise, and must
        # not publish the sentinel (so a half-applied state is never claimed done).
        monkeypatch.setitem(
            sys.modules,
            "sqlmesh.utils.process",
            types.ModuleType("sqlmesh.utils.process"),
        )

        compat_mod._install_process_pool_patch()

        assert compat_mod._process_pool_patched is False


class TestScopedTobikoCloudEnv:
    """The credential injection channel is sqlmesh's documented
    SQLMESH__GATEWAYS__<gw>__STATE_CONNECTION__* env-var override (the same
    one tcloud uses in tcloud/installer.py). URL/TYPE are injected whenever a
    cloud URL is configured; TOKEN is injected only for a static token, so
    SSO users (no token) still get pointed at the cloud state store and fall
    back to ~/.tcloud/auth.yaml. Values are saved/restored around the block.
    """

    def test_noop_when_neither_url_nor_token(self):

        before = dict(os.environ)
        with _scoped_tobiko_cloud_env(token=None, gateway="gw", url=None):
            assert dict(os.environ) == before

    def test_noop_when_gateway_missing(self):

        # Without a gateway there is no gateway-scoped env-var prefix to set,
        # so even a configured url/token must be a no-op.
        before = dict(os.environ)
        with _scoped_tobiko_cloud_env(
            token="secret", gateway=None, url="https://example"
        ):
            assert dict(os.environ) == before

    def test_sso_path_injects_url_without_token(self):

        # SSO users configure a url but no static token. TYPE + URL must be
        # set (so tobikodata targets the cloud state store), while TOKEN must
        # be left untouched so tobikodata falls back to tcloud SSO auth.
        snapshot = dict(os.environ)
        token_key = "SQLMESH__GATEWAYS__GW__STATE_CONNECTION__TOKEN"
        assert token_key not in os.environ
        with _scoped_tobiko_cloud_env(token=None, gateway="gw", url="https://example"):
            assert (
                os.environ["SQLMESH__GATEWAYS__GW__STATE_CONNECTION__TYPE"] == "cloud"
            )
            assert (
                os.environ["SQLMESH__GATEWAYS__GW__STATE_CONNECTION__URL"]
                == "https://example"
            )
            assert token_key not in os.environ
            assert os.environ["SQLMESH__DEFAULT_GATEWAY"] == "gw"
        assert dict(os.environ) == snapshot

    def test_sets_and_restores_env_vars(self):

        snapshot = dict(os.environ)
        with _scoped_tobiko_cloud_env(
            token="secret", gateway="gw", url="https://example"
        ):
            assert (
                os.environ["SQLMESH__GATEWAYS__GW__STATE_CONNECTION__TYPE"] == "cloud"
            )
            assert (
                os.environ["SQLMESH__GATEWAYS__GW__STATE_CONNECTION__TOKEN"] == "secret"
            )
            assert (
                os.environ["SQLMESH__GATEWAYS__GW__STATE_CONNECTION__URL"]
                == "https://example"
            )
            assert os.environ["SQLMESH__DEFAULT_GATEWAY"] == "gw"
        assert dict(os.environ) == snapshot

    def test_restores_env_on_exception(self):

        snapshot = dict(os.environ)
        with (
            pytest.raises(RuntimeError, match="boom"),
            _scoped_tobiko_cloud_env(token="t", gateway="gw", url=None),
        ):
            raise RuntimeError("boom")
        assert dict(os.environ) == snapshot

    def test_ambient_token_cleared_during_sso_and_restored(self):

        # A stale TOKEN already in the environment must not silently authenticate
        # an SSO (token=None) run: it is removed inside the block and restored on
        # exit.
        token_key = "SQLMESH__GATEWAYS__GW__STATE_CONNECTION__TOKEN"
        os.environ[token_key] = "stale-ambient-token"
        try:
            with _scoped_tobiko_cloud_env(
                token=None, gateway="gw", url="https://example"
            ):
                assert token_key not in os.environ
            assert os.environ[token_key] == "stale-ambient-token"
        finally:
            os.environ.pop(token_key, None)


class TestBuildCustomProperties:
    """Covers time_column / partitioned_by / grains extraction in
    _build_custom_properties, including the fallback and warning paths."""

    @staticmethod
    def _model(**attrs: object) -> MagicMock:
        # Only the fields _build_custom_properties reads matter; the rest are
        # stable no-ops so the extracted property values are unambiguous.
        model = MagicMock()
        model.name = "myschema.orders"
        model.kind = None
        model.cron = None
        model.start = None
        model.time_column = None
        model.partitioned_by = []
        model.grains = []
        model.audits = []
        for key, value in attrs.items():
            setattr(model, key, value)
        return model

    def test_time_column_with_column_attr(self) -> None:
        source = _make_source()
        eff = _effective(source)

        class _TimeCol:
            column = "event_ts"

        props = source._build_custom_properties(
            "myschema.orders", None, eff, self._model(time_column=_TimeCol())
        )
        assert props[PROP_TIME_COLUMN] == "event_ts"

    def test_time_column_without_column_attr_falls_back_to_str(self) -> None:
        # A shape with no ``.column`` stringifies directly rather than being dropped.
        source = _make_source()
        eff = _effective(source)
        props = source._build_custom_properties(
            "myschema.orders", None, eff, self._model(time_column="ts_raw")
        )
        assert props[PROP_TIME_COLUMN] == "ts_raw"

    def test_partitioned_by_and_grains_named_items(self) -> None:
        source = _make_source()
        eff = _effective(source)

        class _Named:
            def __init__(self, name: str) -> None:
                self.name = name

        props = source._build_custom_properties(
            "myschema.orders",
            None,
            eff,
            self._model(
                partitioned_by=[_Named("ds"), _Named("region")],
                grains=[_Named("order_id")],
            ),
        )
        assert props[PROP_PARTITIONED_BY] == "ds,region"
        assert props[PROP_GRAIN] == "order_id"

    def test_malformed_partitioned_by_hits_warning_path_and_omits_property(
        self,
    ) -> None:
        source = _make_source()
        eff = _effective(source)

        class _RaisingName:
            @property
            def name(self) -> str:
                raise ValueError("unexpected shape")

        # The extraction fails soft: the property is omitted rather than
        # crashing the model's emission.
        props = source._build_custom_properties(
            "myschema.orders", None, eff, self._model(partitioned_by=[_RaisingName()])
        )
        assert PROP_PARTITIONED_BY not in props


class TestBaseDepImportability:
    """The ``[sqlmesh]`` extra (sqlmesh, cachetools, boto3, GitPython) is excluded
    from pyproject, so ``datahub check plugins`` and the CI plugin-import validation
    load the source class with *base* deps only. This guards against a new top-level
    import of an extra-only package silently breaking that (which would flip sqlmesh
    from a cleanly-disabled plugin into a hard CI import failure)."""

    def test_source_module_imports_without_optional_deps(self) -> None:
        code = textwrap.dedent(
            """
            import builtins
            _blocked = {"boto3", "botocore", "cachetools", "sqlmesh", "git", "gitdb"}
            _real_import = builtins.__import__

            def _guard(name, *args, **kwargs):
                if name.split(".")[0] in _blocked:
                    raise ModuleNotFoundError(name.split(".")[0])
                return _real_import(name, *args, **kwargs)

            builtins.__import__ = _guard
            import datahub.ingestion.source.sqlmesh.sqlmesh_source  # noqa: F401
            import datahub.ingestion.source.sqlmesh.project_location  # noqa: F401
            """
        )
        result = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True
        )
        assert result.returncode == 0, result.stderr


def _warehouse_lineage_patches(workunits: list) -> list:
    return [
        wu
        for wu in workunits
        if wu.is_primary_source is False
        and WAREHOUSE_PLATFORM in str(getattr(wu.metadata, "entityUrn", ""))
        and getattr(wu.metadata, "aspectName", None) == "upstreamLineage"
    ]


class TestWarehouseLineageEdges:
    """Siblings are separate nodes in DataHub's lineage graph, so each SQLMesh
    entity is also joined to its warehouse table by a lineage edge, as dbt does."""

    def test_managed_model_patches_edge_onto_warehouse_table(self):
        source = _make_source()
        model = _make_mock_model()

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        patches = _warehouse_lineage_patches(workunits)
        assert len(patches) == 1
        warehouse_urn = str(patches[0].metadata.entityUrn)
        assert "dim_developer" in warehouse_urn
        ops = _json.loads(patches[0].metadata.aspect.value)
        upstream_ops = [op for op in ops if op["path"].startswith("/upstreams/")]
        assert len(upstream_ops) == 1
        assert SQLMESH_PLATFORM in upstream_ops[0]["value"]["dataset"]
        assert upstream_ops[0]["value"]["type"] == "COPY"
        # One column-to-column mapping per model column.
        column_ops = [
            op for op in ops if op["path"].startswith("/fineGrainedLineages/")
        ]
        assert len(column_ops) == len(model.columns_to_types)

    def test_external_model_takes_warehouse_table_as_upstream(self):
        source = _make_source()
        external_model = _make_mock_model("raw.source_table", kind_name="EXTERNAL")

        workunits = _run_project(source, {"raw.source_table": external_model}, {})

        # No edge onto the warehouse table: the external model reads from it.
        assert _warehouse_lineage_patches(workunits) == []
        lineage = [
            (str(wu.metadata.entityUrn), wu.metadata.aspect)
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        ]
        assert len(lineage) == 1
        entity_urn, aspect = lineage[0]
        assert SQLMESH_PLATFORM in entity_urn
        assert [u.dataset for u in aspect.upstreams] == [
            entity_urn.replace(SQLMESH_PLATFORM, WAREHOUSE_PLATFORM)
        ]
        assert aspect.upstreams[0].type == "COPY"

    @pytest.mark.parametrize(
        "extra_config, expected_column",
        [
            # Snowflake lowercases by default, matching its connector's field paths
            ({}, "psn"),
            # Kept as SQLMesh names it, for warehouse recipes with preserve_column_case
            ({"convert_column_urns_to_lowercase": False}, "PSN"),
        ],
    )
    def test_warehouse_column_mappings_use_field_path_casing(
        self, extra_config: dict, expected_column: str
    ) -> None:
        source = _make_source(extra_config)
        model = _make_mock_model(columns={"PSN": MagicMock(__str__=lambda s: "BIGINT")})

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        [patch_wu] = _warehouse_lineage_patches(workunits)
        warehouse_urn = str(patch_wu.metadata.entityUrn)
        sqlmesh_urn = warehouse_urn.replace(WAREHOUSE_PLATFORM, SQLMESH_PLATFORM)
        column_paths = [
            op["path"]
            for op in _json.loads(patch_wu.metadata.aspect.value)
            if op["path"].startswith("/fineGrainedLineages/")
        ]
        # /fineGrainedLineages/<transform>/<downstream>/<query>/<upstream>
        assert column_paths == [
            f"/fineGrainedLineages/NONE/"
            f"{make_schema_field_urn(warehouse_urn, expected_column)}/NONE/"
            f"{make_schema_field_urn(sqlmesh_urn, expected_column)}"
        ]
        assert _schema_field_paths(workunits) == [expected_column]

    def test_external_model_maps_columns_from_warehouse_table(self):
        source = _make_source()
        external_model = _make_mock_model(
            "raw.source_table",
            kind_name="EXTERNAL",
            columns={"PSN": MagicMock(__str__=lambda s: "BIGINT")},
        )

        workunits = _run_project(source, {"raw.source_table": external_model}, {})

        sqlmesh_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,raw.source_table,PROD)"
        )
        warehouse_urn = sqlmesh_urn.replace(SQLMESH_PLATFORM, WAREHOUSE_PLATFORM)
        [fgl] = _column_lineage(workunits)
        assert fgl.upstreams == [make_schema_field_urn(warehouse_urn, "psn")]
        assert fgl.downstreams == [make_schema_field_urn(sqlmesh_urn, "psn")]

    def test_column_mappings_skipped_when_column_lineage_disabled(self):
        source = _make_source({"include_column_lineage": False})
        model = _make_mock_model()

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        [patch_wu] = _warehouse_lineage_patches(workunits)
        ops = _json.loads(patch_wu.metadata.aspect.value)
        assert [
            op for op in ops if op["path"].startswith("/fineGrainedLineages/")
        ] == []

    def test_skipped_when_lineage_disabled(self):
        source = _make_source({"include_lineage": False})
        model = _make_mock_model()

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        assert _warehouse_lineage_patches(workunits) == []

    def test_embedded_model_gets_no_edge(self):
        source = _make_source()
        model = _make_mock_model(is_embedded=True)

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        assert _warehouse_lineage_patches(workunits) == []


class TestUnresolvedTargetPlatform:
    def test_unknown_platform_emits_no_warehouse_links(self):
        """With no target_platform and a connection type that maps to nothing, a
        warehouse URN would name an urn:li:dataPlatform:unknown dataset that no
        connector emits, so no siblings or lineage go to it."""
        config = SqlmeshSourceConfig.model_validate({"project_path": "/proj"})
        source = SqlmeshSource(config, PipelineContext(run_id="test"))
        external = _make_mock_model("raw.customers", kind_name="EXTERNAL")
        managed = _make_mock_model("star.dim_developer", depends_on={"raw.customers"})

        workunits = _run_project(
            source,
            {"raw.customers": external, "star.dim_developer": managed},
            {},
            connection_type=None,  # type: ignore[arg-type]
        )

        assert _aspects_of_type(workunits, SiblingsClass) == []
        assert not any(
            "dataPlatform:unknown" in upstream.dataset
            for aspect in _aspects_of_type(workunits, UpstreamLineageClass)
            for upstream in aspect.upstreams
        )
        assert not any("dataPlatform:unknown" in wu.get_urn() for wu in workunits)
        assert "Could not auto-detect target_platform" in _warning_titles(source)

    def test_unknown_platform_drops_warehouse_upstreams(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Deps that would resolve to a warehouse table (undeclared, kind-filtered,
        or external with skip_external_models_in_lineage) get no unknown-platform
        upstream; a skipped external model falls back to its sqlmesh entity."""
        _install_fake_column_dependencies(
            monkeypatch,
            {
                "id": {
                    "raw.customers": {"id"},
                    "raw.undeclared": {"id"},
                    "seeds.countries": {"id"},
                }
            },
        )
        source = _make_source(
            {
                "target_platform": None,
                "skip_external_models_in_lineage": True,
                "model_kind_filter": ["FULL", "EXTERNAL"],
            }
        )
        external = _make_mock_model("raw.customers", kind_name="EXTERNAL")
        seed = _make_mock_model("seeds.countries", kind_name="SEED")
        managed = _make_mock_model(
            "star.dim_developer",
            depends_on={"raw.customers", "raw.undeclared", "seeds.countries"},
        )

        workunits = _run_project(
            source,
            {
                "raw.customers": external,
                "seeds.countries": seed,
                "star.dim_developer": managed,
            },
            {},
            connection_type=None,  # type: ignore[arg-type]
        )

        lineage = [
            aspect
            for wu in workunits
            if wu.get_urn()
            == "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD)"
            for aspect in [getattr(wu.metadata, "aspect", None)]
            if isinstance(aspect, UpstreamLineageClass)
        ]
        assert len(lineage) == 1
        external_urn = "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,raw.customers,PROD)"
        assert [u.dataset for u in lineage[0].upstreams] == [external_urn]
        assert [
            upstream
            for fgl in lineage[0].fineGrainedLineages or []
            for upstream in fgl.upstreams or []
        ] == [make_schema_field_urn(external_urn, "id")]
        assert not any("dataPlatform:unknown" in str(wu.metadata) for wu in workunits)
        # The skipped external model falls back to its sqlmesh entity, so only the
        # undeclared and kind-filtered deps are dropped, and nothing is counted
        # as routed to a warehouse table.
        assert list(source.report.upstreams_dropped_unresolved_platform) == [
            "star.dim_developer -> raw.undeclared",
            "star.dim_developer -> seeds.countries",
        ]
        assert source.report.num_upstreams_dropped_unresolved_platform == 2
        assert source.report.num_undeclared_upstream_refs == 0


@pytest.mark.parametrize("incremental_lineage", [True, False])
def test_sqlmesh_lineage_is_restated_and_warehouse_edge_patched(
    incremental_lineage: bool,
) -> None:
    """As in dbt, lineage on SQLMesh's own datasets is restated each run, so
    dependencies removed from the project drop out, while the edge onto the
    warehouse table stays a patch. incremental_lineage doesn't change either."""
    source = _make_source({"incremental_lineage": incremental_lineage})
    upstream = _make_mock_model("star.base_developer")
    model = _make_mock_model("star.dim_developer", depends_on={"star.base_developer"})
    mock_ctx = _make_mock_context(
        {"star.base_developer": upstream, "star.dim_developer": model},
        {},
        WAREHOUSE_PLATFORM,
        None,
    )
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=mock_ctx,
    ):
        workunits = list(source.get_workunits())

    change_types: dict[str, set] = {"sqlmesh": set(), WAREHOUSE_PLATFORM: set()}
    for wu in workunits:
        if getattr(wu.metadata, "aspectName", None) != "upstreamLineage":
            continue
        platform = wu.get_urn().split("dataPlatform:")[1].split(",")[0]
        change_types[platform].add(getattr(wu.metadata, "changeType", None))
    assert change_types == {
        "sqlmesh": {ChangeTypeClass.UPSERT},
        WAREHOUSE_PLATFORM: {ChangeTypeClass.PATCH},
    }


@pytest.mark.parametrize(
    "raw, platform",
    [("azuresql", "mssql"), ("tsql", "mssql"), ("snowflake", "snowflake")],
)
def test_map_sqlmesh_platform(raw: str, platform: str) -> None:
    assert map_sqlmesh_platform(raw) == platform


def _warning_titles(source: SqlmeshSource) -> List[str]:
    return [w.title or "" for w in source.report.warnings]


def _upstream_lineage_of(
    workunits: list, entity_urn: str
) -> List[UpstreamLineageClass]:
    return [
        aspect
        for wu in workunits
        if wu.get_urn() == entity_urn
        for aspect in [getattr(wu.metadata, "aspect", None)]
        if isinstance(aspect, UpstreamLineageClass)
    ]


DIM_DEVELOPER_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.dim_developer,PROD)"
)


class TestZeroUpstreams:
    """A model left with no upstreams emits no upstreamLineage, so lineage from an
    earlier run isn't restated away. dbt behaves the same; the docs say so."""

    def test_model_without_deps_emits_no_lineage(self):
        source = _make_source()
        model = _make_mock_model(depends_on=set())

        workunits = _run_project(source, {"star.dim_developer": model}, {})

        assert _upstream_lineage_of(workunits, DIM_DEVELOPER_URN) == []

    def test_model_whose_only_dep_is_dropped_emits_no_lineage(self):
        """The only dep is an undeclared table on an unresolved platform, so it is
        dropped and nothing is emitted that would clear an old unknown-platform edge."""
        source = _make_source({"target_platform": None})
        model = _make_mock_model(depends_on={"raw.undeclared"})

        workunits = _run_project(
            source,
            {"star.dim_developer": model},
            {},
            connection_type=None,  # type: ignore[arg-type]
        )

        assert _upstream_lineage_of(workunits, DIM_DEVELOPER_URN) == []
        assert source.report.num_upstreams_dropped_unresolved_platform == 1
        assert list(source.report.upstreams_dropped_unresolved_platform) == [
            "star.dim_developer -> raw.undeclared"
        ]
        assert source.report.num_undeclared_upstream_refs == 0


class TestMixedGatewayResolution:
    def test_unresolved_gateway_warns_and_dep_casing_follows_dep_gateway(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """One gateway resolves (Snowflake), one doesn't. The unresolved one is
        reported, its model's undeclared upstream is dropped and recorded, and a
        column upstream on the Snowflake gateway is cased by that gateway's rules
        (lowercased), not by the downstream model's BigQuery gateway."""
        _install_fake_column_dependencies(
            monkeypatch, {"PSN": {"star.base_developer": {"ID"}}}
        )
        source = _make_source({"target_platform": None})
        downstream = _make_mock_model(
            "star.dim_developer",
            columns={"PSN": MagicMock(__str__=lambda s: "BIGINT")},
            depends_on={"star.base_developer"},
        )
        downstream.gateway = None  # selected gateway: bigquery
        upstream = _make_mock_model("star.base_developer")
        upstream.gateway = "snow"
        orphan = _make_mock_model("star.orphan", depends_on={"raw.undeclared"})
        orphan.gateway = "mystery"

        workunits = _run_multi_gateway_project(
            source,
            {
                "star.dim_developer": downstream,
                "star.base_developer": upstream,
                "star.orphan": orphan,
            },
            gateway_dialects={"bq": "bigquery", "snow": "snowflake", "mystery": ""},
            selected_gateway="bq",
        )

        unresolved = [
            w
            for w in source.report.warnings
            if w.title == "Unresolved target_platform for a gateway"
        ]
        assert [list(w.context or []) for w in unresolved] == [["mystery"]]
        assert list(source.report.upstreams_dropped_unresolved_platform) == [
            "star.orphan -> raw.undeclared"
        ]
        [lineage] = _upstream_lineage_of(workunits, DIM_DEVELOPER_URN)
        upstream_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,star.base_developer,PROD)"
        )
        assert [u.dataset for u in lineage.upstreams] == [upstream_urn]
        [fgl] = lineage.fineGrainedLineages or []
        assert fgl.upstreams == [make_schema_field_urn(upstream_urn, "id")]
        assert fgl.downstreams == [make_schema_field_urn(DIM_DEVELOPER_URN, "PSN")]


def _run_in_environment(
    models: dict,
    *,
    environment: str,
    catalog_mapping: dict | None = None,
    extra_config: dict | None = None,
) -> list:
    mock_ctx = _make_mock_context(models, {})
    mock_ctx.config.environment_suffix_target = "EnvironmentSuffixTarget.SCHEMA"
    mock_ctx.config.environment_catalog_mapping = catalog_mapping or {}
    config = SqlmeshSourceConfig.model_validate(
        {
            "project_path": "/proj",
            "environment": environment,
            "target_platform": "snowflake",
            **(extra_config or {}),
        }
    )
    source = SqlmeshSource(config, PipelineContext(run_id="test"))
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=mock_ctx,
    ):
        return list(source._ingest_project())


def _warehouse_sibling(workunits: list, sqlmesh_urn: str) -> str:
    [siblings] = [
        aspect.siblings
        for wu in workunits
        if wu.get_urn() == sqlmesh_urn
        for aspect in [getattr(wu.metadata, "aspect", None)]
        if isinstance(aspect, SiblingsClass)
    ]
    return siblings[0]


class TestUndeclaredDepsOutsideProd:
    """SQLMesh makes per-environment views only for the models it builds, so an
    undeclared table keeps its own name outside prod."""

    def test_undeclared_dep_has_no_env_suffix(self):
        model = _make_mock_model(depends_on={"raw.undeclared"})

        workunits = _run_in_environment(
            {"star.dim_developer": model}, environment="dev"
        )

        assert (
            _warehouse_sibling(workunits, DIM_DEVELOPER_URN)
            == "urn:li:dataset:(urn:li:dataPlatform:snowflake,star__dev.dim_developer,PROD)"
        )
        [lineage] = _upstream_lineage_of(workunits, DIM_DEVELOPER_URN)
        assert [u.dataset for u in lineage.upstreams] == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,raw.undeclared,PROD)"
        ]

    def test_catalog_mapping_applies_to_managed_models_only(self):
        model = _make_mock_model(depends_on={"raw.undeclared"})

        workunits = _run_in_environment(
            {"star.dim_developer": model},
            environment="dev",
            catalog_mapping={"^dev$": "dev_catalog"},
            extra_config={"default_catalog": "analytics"},
        )

        sqlmesh_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,"
            "analytics.star.dim_developer,PROD)"
        )
        assert (
            _warehouse_sibling(workunits, sqlmesh_urn)
            == "urn:li:dataset:(urn:li:dataPlatform:snowflake,dev_catalog.star.dim_developer,PROD)"
        )
        [lineage] = _upstream_lineage_of(workunits, sqlmesh_urn)
        assert [u.dataset for u in lineage.upstreams] == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.raw.undeclared,PROD)"
        ]


class TestEnvironmentNamingReadFailure:
    def test_read_failure_is_reported(self):
        model = _make_mock_model()
        mock_ctx = _make_mock_context({"star.dim_developer": model}, {})
        type(mock_ctx.config).environment_suffix_target = PropertyMock(
            side_effect=RuntimeError("boom")
        )
        source = _make_source()

        with patch(
            "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
            return_value=mock_ctx,
        ):
            list(source._ingest_project())

        assert "Could not read SQLMesh environment naming" in _warning_titles(source)


class TestUnknownTargetPlatformName:
    def test_detected_platform_without_known_source_warns_and_keeps_links(self):
        source = _make_source({"target_platform": None})
        model = _make_mock_model()

        workunits = _run_project(
            source, {"star.dim_developer": model}, {}, connection_type="spark"
        )

        [warning] = [
            w
            for w in source.report.warnings
            if w.title == "Auto-detected target_platform has no known DataHub source"
        ]
        assert list(warning.context or []) == ["spark (from spark)"]
        assert (
            _warehouse_sibling(workunits, DIM_DEVELOPER_URN)
            == "urn:li:dataset:(urn:li:dataPlatform:spark,star.dim_developer,PROD)"
        )

    def test_known_platform_does_not_warn(self):
        source = _make_source({"target_platform": None})

        _run_project(source, {"star.dim_developer": _make_mock_model()}, {})

        assert (
            "Auto-detected target_platform has no known DataHub source"
            not in _warning_titles(source)
        )


class TestExternalModelColumnEdgesWhenSkipped:
    def test_skip_external_keeps_table_edge_without_column_edges(self):
        """Like dbt's skip_sources_in_lineage: models read the warehouse table
        directly, so column edges into the external entity would lead nowhere."""
        source = _make_source({"skip_external_models_in_lineage": True})
        external = _make_mock_model("raw.source_table", kind_name="EXTERNAL")

        workunits = _run_project(source, {"raw.source_table": external}, {})

        external_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,raw.source_table,PROD)"
        )
        [lineage] = _upstream_lineage_of(workunits, external_urn)
        assert [u.dataset for u in lineage.upstreams] == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,raw.source_table,PROD)"
        ]
        assert lineage.fineGrainedLineages is None


class TestAuditColumnCasing:
    @staticmethod
    def _assertion(extra_config: dict, dialect: str = "snowflake") -> tuple:
        source = _make_source(extra_config)
        model = _make_mock_model(columns={"PSN": MagicMock(__str__=lambda s: "BIGINT")})
        model.dialect = dialect
        model.audits = [
            ("not_null", {"columns": exp.Array(expressions=[exp.column("psn")])})
        ]
        workunits = _run_project(source, {"star.dim_developer": model}, {})
        [wu] = [
            wu
            for wu in workunits
            if isinstance(getattr(wu.metadata, "aspect", None), AssertionInfoClass)
        ]
        return source, wu.get_urn(), wu.metadata.aspect

    def test_assertion_urn_does_not_move_with_field_casing(self):
        """Audit run events from before an upgrade must still match their
        assertion, so the URN hashes the column as written, whatever the casing
        of the field it points at."""
        _, lower_urn, lower_info = self._assertion({})
        _, kept_urn, kept_info = self._assertion(
            {"convert_column_urns_to_lowercase": False}
        )

        expected = make_assertion_urn(
            hashlib.md5(f"{DIM_DEVELOPER_URN}:not_null:psn".encode()).hexdigest()
        )
        assert lower_urn == kept_urn == expected
        assert lower_info.customAssertion.field == make_schema_field_urn(
            DIM_DEVELOPER_URN, "psn"
        )
        assert kept_info.customAssertion.field == make_schema_field_urn(
            DIM_DEVELOPER_URN, "PSN"
        )

    def test_normalization_failure_is_reported(self):
        source, _, info = self._assertion(
            {"convert_column_urns_to_lowercase": False}, dialect="not_a_dialect"
        )

        [warning] = [
            w
            for w in source.report.warnings
            if w.title == "Couldn't match an audit column to the model's columns"
        ]
        [context] = warning.context or []
        assert context.startswith("psn (dialect=not_a_dialect)")
        # Falls back to the name as written.
        assert info.customAssertion.field == make_schema_field_urn(
            DIM_DEVELOPER_URN, "psn"
        )


@pytest.mark.parametrize("value", [True, False])
def test_incremental_lineage_warns_whenever_set(value: bool) -> None:
    with pytest.warns(ConfigurationWarning, match="incremental_lineage has no effect"):
        _make_source({"incremental_lineage": value})


def test_incremental_lineage_unset_does_not_warn() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", ConfigurationWarning)
        _make_source()


class TestCatalogMapping:
    """Remap SQLMesh catalog aliases to warehouse catalog names for sibling and
    lineage URN stitching while leaving sqlmesh-platform URNs unchanged."""

    def test_remaps_sibling_reverse_patch_and_warehouse_lineage(self) -> None:
        source = _make_source(
            {
                "target_platform": "iceberg",
                "catalog_mapping": {"lake_alias": "iceberg"},
            }
        )
        model = _make_mock_model("lake_alias.sales.orders")

        workunits = _run_project(
            source, {"lake_alias.sales.orders": model}, {}, connection_type="trino"
        )

        expected_sqlmesh_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,lake_alias.sales.orders,PROD)"
        )
        expected_warehouse_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg.sales.orders,PROD)"
        )

        # SQLMesh entity keeps original catalog and points sibling to remapped warehouse URN.
        assert (
            _warehouse_sibling(workunits, expected_sqlmesh_urn)
            == expected_warehouse_urn
        )

        # Both non-authoritative patches (reverse sibling + warehouse COPY lineage)
        # target the remapped warehouse URN, never the raw alias.
        patch_targets = {
            (str(wu.metadata.entityUrn), getattr(wu.metadata, "aspectName", None))
            for wu in workunits
            if wu.is_primary_source is False
        }
        assert (expected_warehouse_urn, "siblings") in patch_targets
        assert (expected_warehouse_urn, "upstreamLineage") in patch_targets
        assert not any("lake_alias" in urn for urn, _ in patch_targets)

    def test_remaps_undeclared_upstream_table_and_column_lineage(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_fake_column_dependencies(
            monkeypatch, {"id": {"lake_alias.raw.events": {"event_id"}}}
        )
        source = _make_source(
            {
                "target_platform": "iceberg",
                "catalog_mapping": {"lake_alias": "iceberg"},
            }
        )
        model = _make_mock_model(
            "lake_alias.sales.orders",
            depends_on={"lake_alias.raw.events"},
        )

        workunits = _run_project(
            source, {"lake_alias.sales.orders": model}, {}, connection_type="trino"
        )

        expected_sqlmesh_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,lake_alias.sales.orders,PROD)"
        )
        expected_upstream_urn = (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg.raw.events,PROD)"
        )

        [lineage] = _upstream_lineage_of(workunits, expected_sqlmesh_urn)
        assert [u.dataset for u in lineage.upstreams] == [expected_upstream_urn]
        assert lineage.fineGrainedLineages is not None
        assert lineage.fineGrainedLineages[0].upstreams == [
            f"urn:li:schemaField:({expected_upstream_urn},event_id)"
        ]

    def test_preview_urns_logs_remapped_warehouse_urn(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        source = _make_source(
            {
                "target_platform": "iceberg",
                "catalog_mapping": {"lake_alias": "iceberg"},
                "preview_urns": True,
            }
        )
        model = _make_mock_model("lake_alias.sales.orders")

        with caplog.at_level("INFO"):
            _run_project(
                source, {"lake_alias.sales.orders": model}, {}, connection_type="trino"
            )

        assert (
            "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,lake_alias.sales.orders,PROD)"
            in caplog.text
        )
        assert (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg.sales.orders,PROD)"
            in caplog.text
        )

    def test_case_folding_respects_convert_urns_to_lowercase(self) -> None:
        lower_source = _make_source(
            {
                "target_platform": "iceberg",
                "convert_urns_to_lowercase": True,
                "catalog_mapping": {"LAKE_ALIAS": "ICEBERG_PROD"},
            }
        )
        lower_eff = lower_source._effective_from_config()
        lower_fqn = lower_source._build_logical_fqn(
            "LAKE_ALIAS.Sales.Orders", lower_eff
        )
        assert lower_source._make_warehouse_urn(lower_fqn, lower_eff, managed=True) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg_prod.sales.orders,PROD)"
        )

        exact_source = _make_source(
            {
                "target_platform": "iceberg",
                "convert_urns_to_lowercase": False,
                "catalog_mapping": {"Lake_Alias": "Iceberg_Prod"},
            }
        )
        exact_eff = exact_source._effective_from_config()
        exact_fqn = exact_source._build_logical_fqn(
            "Lake_Alias.Sales.Orders", exact_eff
        )
        assert exact_source._make_warehouse_urn(exact_fqn, exact_eff, managed=True) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,Iceberg_Prod.Sales.Orders,PROD)"
        )
        # Non-matching case stays untouched when lowercasing is disabled.
        miss_fqn = exact_source._build_logical_fqn("lake_alias.Sales.Orders", exact_eff)
        assert exact_source._make_warehouse_urn(miss_fqn, exact_eff, managed=True) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,lake_alias.Sales.Orders,PROD)"
        )

    def test_unmapped_two_part_default_catalog_and_include_database_name(self) -> None:
        source = _make_source(
            {
                "target_platform": "iceberg",
                "catalog_mapping": {"lake_alias": "iceberg"},
            }
        )
        eff = source._effective_from_config()
        # Unmapped 3-part catalog passes through unchanged.
        assert source._make_warehouse_urn(
            "other_catalog.sales.orders", eff, managed=True
        ) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,other_catalog.sales.orders,PROD)"
        )
        # 2-part names have no catalog segment to remap (schema is never rewritten).
        assert source._make_warehouse_urn("lake_alias.orders", eff, managed=True) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,lake_alias.orders,PROD)"
        )

        # default_catalog qualifies 2-part names first, then catalog_mapping rewrites it.
        qualified_source = _make_source(
            {
                "target_platform": "iceberg",
                "default_catalog": "lake_alias",
                "catalog_mapping": {"lake_alias": "iceberg"},
            }
        )
        q_eff = qualified_source._effective_from_config()
        q_fqn = qualified_source._build_logical_fqn("sales.orders", q_eff)
        assert q_fqn == "lake_alias.sales.orders"
        assert qualified_source._make_warehouse_urn(q_fqn, q_eff, managed=True) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg.sales.orders,PROD)"
        )

        # include_database_name=False still strips the catalog segment.
        no_db_source = _make_source(
            {
                "target_platform": "athena",
                "catalog_mapping": {"lake_alias": "iceberg"},
                "include_database_name": False,
            }
        )
        no_db_eff = no_db_source._effective_from_config()
        assert (
            no_db_source._make_warehouse_urn(
                "lake_alias.sales.orders", no_db_eff, managed=True
            )
            == "urn:li:dataset:(urn:li:dataPlatform:athena,sales.orders,PROD)"
        )

    def test_non_prod_env_suffix_and_env_catalog_mapping_precedence(self) -> None:
        source = _make_source(
            {
                "target_platform": "iceberg",
                "environment": "dev",
                "catalog_mapping": {"lake_alias": "iceberg"},
            }
        )
        # Catalog suffix mode appends __dev to the remapped catalog for managed models,
        # while unmanaged (external/undeclared) tables get remapped with no env suffix.
        eff_cat = _EffectiveProjectConfig(
            project_path="/proj",
            gateway=None,
            environment="dev",
            target_platform="iceberg",
            target_platform_instance=None,
            sqlmesh_platform_instance=None,
            default_catalog=None,
            convert_urns_to_lowercase=False,
            env_suffix_target="catalog",
            catalog_mapping={"lake_alias": "iceberg"},
        )
        assert source._make_warehouse_urn(
            "lake_alias.sales.orders", eff_cat, managed=True
        ) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg__dev.sales.orders,PROD)"
        )
        assert source._make_warehouse_urn(
            "lake_alias.raw.events", eff_cat, managed=False
        ) == ("urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg.raw.events,PROD)")

        # SQLMesh's explicit environment_catalog_mapping still overrides managed models.
        eff_env_map = eff_cat.model_copy(
            update={"env_catalog_mapping": {"^dev$": "dev_catalog"}}
        )
        assert source._make_warehouse_urn(
            "lake_alias.sales.orders", eff_env_map, managed=True
        ) == (
            "urn:li:dataset:(urn:li:dataPlatform:iceberg,dev_catalog.sales.orders,PROD)"
        )

    def test_multi_gateway_scoping_and_overrides(self) -> None:
        default_model = _make_mock_model("lake_alias.sales.orders")
        default_model.gateway = None
        secondary_model = _make_mock_model("bq_alias.analytics.events")
        secondary_model.gateway = "bq_gw"
        unconfigured_model = _make_mock_model("lake_alias.sandbox.metrics")
        unconfigured_model.gateway = "duck_gw"

        source = _make_source(
            {
                "target_platform": "iceberg",
                "catalog_mapping": {"lake_alias": "iceberg"},
                "gateway_overrides": {
                    "bq_gw": {
                        "target_platform": "bigquery",
                        "catalog_mapping": {"bq_alias": "lake-prod"},
                    }
                },
            }
        )

        workunits = _run_multi_gateway_project(
            source,
            {
                "lake_alias.sales.orders": default_model,
                "bq_alias.analytics.events": secondary_model,
                "lake_alias.sandbox.metrics": unconfigured_model,
            },
            gateway_dialects={
                "trino_gw": "trino",
                "bq_gw": "bigquery",
                "duck_gw": "duckdb",
            },
            selected_gateway="trino_gw",
        )

        assert (
            _warehouse_sibling(
                workunits,
                "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,lake_alias.sales.orders,PROD)",
            )
            == "urn:li:dataset:(urn:li:dataPlatform:iceberg,iceberg.sales.orders,PROD)"
        )
        assert (
            _warehouse_sibling(
                workunits,
                "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,bq_alias.analytics.events,PROD)",
            )
            == "urn:li:dataset:(urn:li:dataPlatform:bigquery,lake-prod.analytics.events,PROD)"
        )
        # Non-default gateway without an override does not inherit default gateway's mapping.
        assert (
            _warehouse_sibling(
                workunits,
                "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,lake_alias.sandbox.metrics,PROD)",
            )
            == "urn:li:dataset:(urn:li:dataPlatform:duckdb,lake_alias.sandbox.metrics,PROD)"
        )

    @pytest.mark.parametrize(
        "bad_mapping",
        [
            {"": "iceberg"},
            {"lake_alias": ""},
            {" lake_alias": "iceberg"},
            {"lake_alias": "iceberg "},
            {"a.b": "iceberg"},
            {"lake_alias": "a.b"},
        ],
    )
    def test_invalid_catalog_mapping_rejected(self, bad_mapping: dict) -> None:
        with pytest.raises(ValueError, match="catalog_mapping"):
            SqlmeshSourceConfig.model_validate(
                {"project_path": "/p", "catalog_mapping": bad_mapping}
            )
        with pytest.raises(ValueError, match="catalog_mapping"):
            SqlmeshSourceConfig.model_validate(
                {
                    "project_path": "/p",
                    "gateway_overrides": {"gw": {"catalog_mapping": bad_mapping}},
                }
            )
