"""Unit tests for ``common.m_query.pattern_handler`` Oracle-related helpers.

These tests live under ``tests/unit/`` (not ``tests/integration/``) so they are
picked up by ``./gradlew :metadata-ingestion:testQuick`` and contribute to the
codecov patch-coverage gate. They mock external collaborators rather than
exercising the full ``parser.get_upstream_tables`` pipeline; the corresponding
end-to-end coverage lives in ``tests/integration/powerbi/test_m_parser.py``.
"""

from contextlib import AbstractContextManager
from typing import Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest
import sqlglot.errors

from datahub.configuration.source_common import PlatformDetail
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.common.m_query.data_classes import (
    DataAccessFunctionDetail,
    DataPlatformTable,
    IdentifierAccessor,
    Lineage,
)
from datahub.ingestion.source.common.m_query.pattern_handler import (
    NativeQueryLineage,
    OdbcLineage,
    OracleLineage,
    _get_data_source_tokens,
    _lookup_dsn,
    _remap_column_lineage_to_pbi_fields,
)
from datahub.ingestion.source.powerbi.config import (
    AthenaPlatformOverride,
    Constant,
    DataBricksPlatformDetail,
    DataPlatformPair,
    OraclePlatformDetail,
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
    PowerBIPlatformDetail,
    SupportedDataPlatform,
)
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    AbstractDataPlatformInstanceResolver,
    ResolvePlatformInstanceFromServerToPlatformInstance,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    Column,
    Table,
)
from datahub.metadata.schema_classes import StringTypeClass
from datahub.sql_parsing.sqlglot_lineage import (
    ColumnLineageInfo,
    ColumnRef,
    DownstreamColumnRef,
)


def _build_config(**overrides: object) -> PowerBiDashboardSourceConfig:
    return PowerBiDashboardSourceConfig.model_validate(
        {
            "tenant_id": "fake",
            "client_id": "foo",
            "client_secret": "bar",
            "enable_advance_lineage_sql_construct": False,
            "extract_column_level_lineage": False,
            **overrides,
        }
    )


def _build_oracle_lineage(
    *,
    config: PowerBiDashboardSourceConfig,
    columns: Optional[List[Column]] = None,
) -> OracleLineage:
    """Construct an OracleLineage with a real config + reporter and mocked
    PipelineContext + platform_instance_resolver. Tests that need to control
    the resolver replace ``platform_instance_resolver`` after construction."""
    table = Table(
        columns=columns,
        measures=[],
        expression="",
        name="t",
        full_name="ds.t",
    )
    return OracleLineage(
        ctx=MagicMock(spec=PipelineContext),
        table=table,
        config=config,
        reporter=PowerBiDashboardSourceReport(),
        platform_instance_resolver=MagicMock(spec=AbstractDataPlatformInstanceResolver),
    )


def _build_native_query_lineage(
    *, config: PowerBiDashboardSourceConfig
) -> NativeQueryLineage:
    table = Table(
        columns=None,
        measures=[],
        expression="",
        name="t",
        full_name="ds.t",
    )
    ctx = MagicMock(spec=PipelineContext)
    ctx.graph = None
    return NativeQueryLineage(
        ctx=ctx,
        table=table,
        config=config,
        reporter=PowerBiDashboardSourceReport(),
        platform_instance_resolver=MagicMock(spec=AbstractDataPlatformInstanceResolver),
    )


def _snowflake_native_query_source_node(
    name_value: Optional[dict] = None,
) -> dict:
    """Structurally faithful (tokenRange/position noise stripped) AST fragment
    for ``Snowflake.Databases(SnowflakeURL,SnowflakeWarehouse){[Name=SnowflakeDBLake]}[Data]``.
    ``SnowflakeDBLake`` is an unquoted identifier (a Power Query dataset
    Parameter reference), not a literal string, unless ``name_value`` is given.
    """
    if name_value is None:
        name_value = {
            "kind": "IdentifierExpression",
            "identifier": {
                "kind": "Identifier",
                "literal": "SnowflakeDBLake",
            },
        }
    return {
        "kind": "RecursivePrimaryExpression",
        "head": {
            "kind": "IdentifierExpression",
            "identifier": {"kind": "Identifier", "literal": "Snowflake.Databases"},
        },
        "recursiveExpressions": {
            "kind": "ArrayWrapper",
            "elements": [
                {
                    "kind": "InvokeExpression",
                    "content": {
                        "kind": "ArrayWrapper",
                        "elements": [
                            {
                                "kind": "Csv",
                                "node": {
                                    "kind": "IdentifierExpression",
                                    "identifier": {
                                        "kind": "Identifier",
                                        "literal": "SnowflakeURL",
                                    },
                                },
                            },
                            {
                                "kind": "Csv",
                                "node": {
                                    "kind": "IdentifierExpression",
                                    "identifier": {
                                        "kind": "Identifier",
                                        "literal": "SnowflakeWarehouse",
                                    },
                                },
                            },
                        ],
                    },
                },
                {
                    "kind": "ItemAccessExpression",
                    "content": {
                        "kind": "RecordExpression",
                        "content": {
                            "kind": "ArrayWrapper",
                            "elements": [
                                {
                                    "kind": "Csv",
                                    "node": {
                                        "kind": "GeneralizedIdentifierPairedExpression",
                                        "key": {
                                            "kind": "GeneralizedIdentifier",
                                            "literal": "Name",
                                        },
                                        "value": name_value,
                                    },
                                },
                            ],
                        },
                    },
                },
                {"kind": "FieldSelector"},
            ],
        },
    }


_SNOWFLAKE_NATIVE_QUERY_PARAMETERS = {
    "SnowflakeURL": "myserver.snowflakecomputing.com",
    "SnowflakeWarehouse": "MYWH",
    "SnowflakeDBLake": "DATA_LAKE_DEV",
}


# ---------------------------------------------------------------------------
# OracleLineage._get_server_and_db_name
# ---------------------------------------------------------------------------


def test_oracle_get_server_and_db_name_recognizes_all_forms():
    # EZ-Connect: server case is preserved so existing recipe keys keep matching.
    assert OracleLineage._get_server_and_db_name(
        "localhost:1521/salesdb.domain.com"
    ) == ("localhost:1521", "salesdb")
    assert OracleLineage._get_server_and_db_name(
        "LOCALHOST:1521/SALESDB.DOMAIN.COM"
    ) == ("LOCALHOST:1521", "SALESDB")

    # TNS alias / descriptor: lowercased so recipe keys match regardless of
    # M-query casing (Oracle TNS lookup is case-insensitive in the source).
    assert OracleLineage._get_server_and_db_name("EDWPSFN") == ("edwpsfn", None)
    assert OracleLineage._get_server_and_db_name('"EDWPSFN"') == ("edwpsfn", None)
    assert OracleLineage._get_server_and_db_name("MYDB.WORLD") == ("mydb.world", None)
    assert OracleLineage._get_server_and_db_name(
        "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=h)(PORT=1521))"
        "(CONNECT_DATA=(SERVICE_NAME=mydb.example.com)))"
    ) == ("mydb.example.com", None)

    # Unrecognized forms return (None, None).
    assert OracleLineage._get_server_and_db_name("host:port:SID") == (None, None)
    assert OracleLineage._get_server_and_db_name("") == (None, None)
    assert OracleLineage._get_server_and_db_name("/foo/bar") == (None, None)
    # SID= without SERVICE_NAME= must not be silently treated as a service name.
    assert OracleLineage._get_server_and_db_name(
        "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=h)(PORT=1521))"
        "(CONNECT_DATA=(SID=mydb)))"
    ) == (None, None)


# ---------------------------------------------------------------------------
# AbstractLineage._oracle_sql_has_unqualified_tables
# ---------------------------------------------------------------------------


def test_oracle_sql_has_unqualified_tables_treats_unparseable_as_unqualified():
    """If the inline SQL is unparseable, ``_oracle_sql_has_unqualified_tables`` returns
    True so the user gets a missing-default_schema warning instead of a silent
    failure — locks in the conservative fallback. We patch sqlglot.parse to raise
    so the test does not depend on which inputs sqlglot's permissive Oracle
    dialect happens to reject."""
    instance = _build_oracle_lineage(config=_build_config())
    with patch(
        "datahub.ingestion.source.common.m_query.pattern_handler.sqlglot.parse",
        side_effect=sqlglot.errors.ParseError("boom"),
    ):
        assert instance._oracle_sql_has_unqualified_tables("SELECT 1") is True


def test_oracle_sql_has_unqualified_tables_lets_unexpected_exceptions_propagate():
    """The exception handler is narrowed to (SqlglotError, ValueError,
    AttributeError); a genuinely unexpected error (e.g. RuntimeError) should
    surface, not be silently swallowed under the conservative-True fallback."""
    instance = _build_oracle_lineage(config=_build_config())
    with (
        patch(
            "datahub.ingestion.source.common.m_query.pattern_handler.sqlglot.parse",
            side_effect=RuntimeError("unexpected"),
        ),
        pytest.raises(RuntimeError, match="unexpected"),
    ):
        instance._oracle_sql_has_unqualified_tables("SELECT 1")


def test_sql_has_unqualified_tables_true_for_unqualified_sql():
    instance = _build_oracle_lineage(config=_build_config())
    assert (
        instance._oracle_sql_has_unqualified_tables("SELECT * FROM EMPLOYEES") is True
    )


def test_sql_has_unqualified_tables_false_for_qualified_sql():
    instance = _build_oracle_lineage(config=_build_config())
    assert (
        instance._oracle_sql_has_unqualified_tables(
            "SELECT EMPLOYEE_ID, NAME FROM HR.EMPLOYEES"
        )
        is False
    )


def test_sql_has_unqualified_tables_normalizes_special_chars_and_drop_statements():
    """``#(lf)`` line breaks and leading non-SELECT statements (USE/SET) are
    stripped before parsing. A query with both still detects qualification
    correctly."""
    instance = _build_oracle_lineage(config=_build_config())
    qualified = "USE HR;#(lf)SELECT EMPLOYEE_ID, NAME#(lf)FROM HR.EMPLOYEES"
    assert instance._oracle_sql_has_unqualified_tables(qualified) is False
    unqualified = "USE HR;#(lf)SELECT EMPLOYEE_ID, NAME#(lf)FROM EMPLOYEES"
    assert instance._oracle_sql_has_unqualified_tables(unqualified) is True


# ---------------------------------------------------------------------------
# OracleLineage._create_lineage_from_query
# ---------------------------------------------------------------------------


def test_create_lineage_from_query_returns_empty_when_advance_lineage_disabled():
    """``enable_advance_lineage_sql_construct=False`` disables the inline-Query
    branch entirely — matches MSSql and NativeQueryLineage behavior. The skip
    is surfaced as a structured ``reporter.info`` so the user investigating
    "no Oracle lineage" sees it in the ingestion report."""
    config = _build_config(enable_advance_lineage_sql_construct=False)
    instance = _build_oracle_lineage(config=config)
    # parse_custom_sql must not be touched in this branch.
    instance.parse_custom_sql = MagicMock(  # type: ignore[method-assign]
        side_effect=AssertionError("parse_custom_sql should not be called")
    )

    result = instance._create_lineage_from_query(
        server="EDWPSFN", query="SELECT * FROM EMPLOYEES"
    )
    assert result == Lineage.empty()

    info_titles = [entry.title for entry in instance.reporter.infos]
    assert any(
        "inline native-query lineage skipped" in (t or "") for t in info_titles
    ), (
        f"Expected info entry about skipped inline native-query lineage; got: {info_titles}"
    )


def test_create_lineage_from_query_warns_when_unqualified_sql_and_no_default_schema():
    """Plain ``PlatformDetail`` (no default_schema) + unqualified SQL must emit
    the 'missing default_schema' structured warning."""
    config = _build_config(enable_advance_lineage_sql_construct=True)
    instance = _build_oracle_lineage(config=config)
    instance.platform_instance_resolver = MagicMock(
        spec=AbstractDataPlatformInstanceResolver
    )
    instance.platform_instance_resolver.get_platform_instance.return_value = (
        PlatformDetail()
    )
    instance.parse_custom_sql = MagicMock(  # type: ignore[method-assign]
        return_value=Lineage.empty()
    )

    instance._create_lineage_from_query(
        server="EDWPSFN", query="SELECT * FROM EMPLOYEES"
    )

    warning_titles = [entry.title for entry in instance.reporter.warnings]
    assert any("default_schema" in (t or "") for t in warning_titles), (
        f"Expected default_schema warning; got: {warning_titles}"
    )
    instance.parse_custom_sql.assert_called_once()
    _, kwargs = instance.parse_custom_sql.call_args
    assert kwargs["database"] is None
    assert kwargs["schema"] is None


def test_create_lineage_from_query_skips_warning_when_sql_is_qualified():
    """Fully-qualified SQL must not produce a default_schema warning even when
    no ``default_schema`` is configured."""
    config = _build_config(enable_advance_lineage_sql_construct=True)
    instance = _build_oracle_lineage(config=config)
    instance.platform_instance_resolver = MagicMock(
        spec=AbstractDataPlatformInstanceResolver
    )
    instance.platform_instance_resolver.get_platform_instance.return_value = (
        PlatformDetail()
    )
    instance.parse_custom_sql = MagicMock(  # type: ignore[method-assign]
        return_value=Lineage.empty()
    )

    instance._create_lineage_from_query(
        server="EDWPSFN",
        query="SELECT EMPLOYEE_ID, NAME FROM HR.EMPLOYEES",
    )

    warning_titles = [entry.title for entry in instance.reporter.warnings]
    assert not any("default_schema" in (t or "") for t in warning_titles), (
        f"No default_schema warning expected; got: {warning_titles}"
    )


def test_create_lineage_from_query_threads_oracle_default_schema():
    """When the resolver returns ``OraclePlatformDetail(default_schema='hr')``,
    ``parse_custom_sql`` must be called with ``schema='hr'`` (and the resolved
    detail threaded through), and its result returned unchanged. The downstream
    column remap now lives inside ``parse_custom_sql`` itself, covered by
    ``test_parse_custom_sql_remaps_downstream_columns_to_pbi_field_casing``."""
    config = _build_config(enable_advance_lineage_sql_construct=True)
    pbi_columns = [
        Column(
            name="EMPLOYEE_ID",
            dataType="String",
            isHidden=False,
            datahubDataType=StringTypeClass(),
        )
    ]
    instance = _build_oracle_lineage(config=config, columns=pbi_columns)
    instance.platform_instance_resolver = MagicMock(
        spec=AbstractDataPlatformInstanceResolver
    )
    oracle_detail = OraclePlatformDetail(default_schema="hr")
    instance.platform_instance_resolver.get_platform_instance.return_value = (
        oracle_detail
    )

    parsed_lineage = Lineage(
        upstreams=[
            DataPlatformTable(
                data_platform_pair=instance.get_platform_pair(),
                urn="urn:li:dataset:(urn:li:dataPlatform:oracle,hr.employees,PROD)",
            )
        ],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(
                    table="urn:li:dataset:(urn:li:dataPlatform:powerbi,t,PROD)",
                    column="employee_id",
                    column_type=None,
                    native_column_type="VARCHAR",
                ),
                upstreams=[
                    ColumnRef(
                        table="urn:li:dataset:(urn:li:dataPlatform:oracle,hr.employees,PROD)",
                        column="employee_id",
                    )
                ],
            )
        ],
    )
    instance.parse_custom_sql = MagicMock(  # type: ignore[method-assign]
        return_value=parsed_lineage
    )

    result = instance._create_lineage_from_query(
        server="EDWPSFN",
        query="SELECT EMPLOYEE_ID FROM EMPLOYEES",
    )

    instance.parse_custom_sql.assert_called_once()
    _, kwargs = instance.parse_custom_sql.call_args
    # database=None matches Oracle ingestion's 2-part URN shape.
    assert kwargs["database"] is None
    assert kwargs["schema"] == "hr"
    # The resolved OraclePlatformDetail must be threaded through to
    # parse_custom_sql so the resolver isn't re-run inside it.
    assert kwargs["platform_detail"] is oracle_detail

    # _create_lineage_from_query delegates to parse_custom_sql and returns its
    # result verbatim (the remap happens inside parse_custom_sql, mocked here).
    assert result is parsed_lineage

    # Unqualified-table SQL was parsed, but with default_schema set the
    # missing-default_schema warning must NOT fire.
    warning_titles = [entry.title for entry in instance.reporter.warnings]
    assert not any("default_schema" in (t or "") for t in warning_titles)


def test_parse_custom_sql_remaps_downstream_columns_to_pbi_field_casing():
    """parse_custom_sql (the shared SQL-parsing path used by native-query, ODBC,
    Oracle, and the two/three-step patterns) must remap the parsed downstream
    column from the SQL alias' casing to the PowerBI field's casing, so the
    downstream schemaField URN resolves to a real field."""
    config = _build_config(enable_advance_lineage_sql_construct=True)
    pbi_columns = [
        Column(
            name="EmployeeId",
            dataType="String",
            isHidden=False,
            datahubDataType=StringTypeClass(),
        )
    ]
    instance = _build_oracle_lineage(config=config, columns=pbi_columns)

    upstream_urn = "urn:li:dataset:(urn:li:dataPlatform:oracle,hr.employees,PROD)"
    parsed_result = MagicMock()
    parsed_result.in_tables = [upstream_urn]
    parsed_result.debug_info = None
    parsed_result.column_lineage = [
        ColumnLineageInfo(
            downstream=DownstreamColumnRef(table=None, column="employeeid"),
            upstreams=[ColumnRef(table=upstream_urn, column="employeeid")],
        )
    ]

    with patch(
        "datahub.ingestion.source.common.m_query.pattern_handler."
        "native_sql_parser.parse_custom_sql",
        return_value=parsed_result,
    ):
        result = instance.parse_custom_sql(
            query="SELECT employeeid FROM hr.employees",
            server="server",
            database=None,
            schema="hr",
            platform_detail=PlatformDetail(),
        )

    assert len(result.column_lineage) == 1
    # SQL alias casing ("employeeid") remapped to the PowerBI field ("EmployeeId").
    assert result.column_lineage[0].downstream.column == "EmployeeId"


# ---------------------------------------------------------------------------
# OracleLineage.create_lineage — Oracle.Database routing branches
# ---------------------------------------------------------------------------


def _make_data_access_func_detail(
    *, args: List[Optional[str]], record_fields: Dict[str, str]
) -> DataAccessFunctionDetail:
    """Build a placeholder ``DataAccessFunctionDetail``; routing tests patch
    ``_get_arg_values`` / ``_get_record_args`` to return canned values, so the
    ``arg_list`` and ``node_map`` contents do not need to be realistic."""
    return DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Oracle.Database",
        identifier_accessor=None,
        node_map={},
        parameters={},
    )


def test_data_access_func_detail_repr_excludes_parse_tree():
    """DataAccessFunctionDetail is logged at debug and embedded in warning
    contexts on nearly every table. node_map (the full parse tree) and arg_list
    must stay out of its repr or those log lines balloon to GBs / OOM."""
    node_map = {i: {"id": i, "kind": "IdentifierExpression"} for i in range(500)}
    detail = DataAccessFunctionDetail(
        arg_list={"kind": "InvokeExpression", "sentinel_arg": "ARG_SENTINEL"},
        data_access_function_name="Oracle.Database",
        identifier_accessor=None,
        node_map=node_map,
        parameters={},
    )
    rendered = repr(detail)
    assert "Oracle.Database" in rendered
    assert "IdentifierExpression" not in rendered
    assert "ARG_SENTINEL" not in rendered
    # The heavy fields are still accessible; only their repr is suppressed.
    assert detail.node_map is node_map


def _patch_arg_helpers(
    args: List[Optional[str]], record_fields: Dict[str, str]
) -> AbstractContextManager[None]:
    """Context manager that patches both ``_get_arg_values`` and
    ``_get_record_args`` at the pattern_handler module level."""
    return patch.multiple(
        "datahub.ingestion.source.common.m_query.pattern_handler",
        _get_arg_values=MagicMock(return_value=args),
        _get_record_args=MagicMock(return_value=record_fields),
    )


def test_create_lineage_routes_to_query_branch_when_query_record_present():
    """``Oracle.Database(server, [Query="…"])`` must dispatch to
    ``_create_lineage_from_query``, not the accessor-based path."""
    instance = _build_oracle_lineage(config=_build_config())
    instance._create_lineage_from_query = MagicMock(  # type: ignore[method-assign]
        return_value=Lineage.empty()
    )
    detail = _make_data_access_func_detail(
        args=["EDWPSFN"], record_fields={"Query": "SELECT * FROM HR.EMPLOYEES"}
    )

    with _patch_arg_helpers(
        args=["EDWPSFN"], record_fields={"Query": "SELECT * FROM HR.EMPLOYEES"}
    ):
        instance.create_lineage(detail)

    instance._create_lineage_from_query.assert_called_once_with(
        server="edwpsfn", query="SELECT * FROM HR.EMPLOYEES"
    )


def test_create_lineage_returns_empty_when_no_query_and_no_db_name():
    """Bare TNS alias with no ``Query=`` means we cannot reach the accessor
    path (which needs a db_name); the routing must short-circuit to
    ``Lineage.empty()`` rather than crash dereferencing ``identifier_accessor``."""
    instance = _build_oracle_lineage(config=_build_config())
    detail = _make_data_access_func_detail(args=["EDWPSFN"], record_fields={})

    with _patch_arg_helpers(args=["EDWPSFN"], record_fields={}):
        result = instance.create_lineage(detail)

    assert result == Lineage.empty()


def test_create_lineage_returns_empty_when_args_are_empty_or_first_is_none():
    """``Oracle.Database()`` with no args (or ``args[0] is None``) returns
    ``Lineage.empty()`` and does not emit a connection-string warning — the
    warning is only for *unrecognized* string forms, not absent ones."""
    instance = _build_oracle_lineage(config=_build_config())

    # Empty args.
    with _patch_arg_helpers(args=[], record_fields={}):
        assert (
            instance.create_lineage(
                _make_data_access_func_detail(args=[], record_fields={})
            )
            == Lineage.empty()
        )

    # First arg is None (unresolved parameter reference).
    with _patch_arg_helpers(args=[None], record_fields={}):
        assert (
            instance.create_lineage(
                _make_data_access_func_detail(args=[None], record_fields={})
            )
            == Lineage.empty()
        )

    # No "connection string not recognized" warning for these branches.
    warning_titles = [entry.title for entry in instance.reporter.warnings]
    assert not any(
        "connection string not recognized" in (t or "") for t in warning_titles
    ), (
        "Empty/None args[0] should short-circuit silently; the unrecognized-form "
        f"warning is reserved for actual unparseable strings. Got: {warning_titles}"
    )


def test_create_lineage_warns_when_connection_string_unrecognized():
    """An Oracle.Database call whose first argument is a non-empty but
    unparseable string (e.g. ``"host:port:SID"``) must emit a structured
    ``reporter.warning`` so an operator sees it in the ingestion report."""
    instance = _build_oracle_lineage(config=_build_config())

    with _patch_arg_helpers(args=["host:port:SID"], record_fields={}):
        result = instance.create_lineage(
            _make_data_access_func_detail(args=["host:port:SID"], record_fields={})
        )

    assert result == Lineage.empty()
    warning_titles = [entry.title for entry in instance.reporter.warnings]
    assert any(
        "connection string not recognized" in (t or "") for t in warning_titles
    ), f"Expected unrecognized-form warning; got: {warning_titles}"


# ---------------------------------------------------------------------------
# ResolvePlatformInstanceFromServerToPlatformInstance — case-insensitive lookup
# ---------------------------------------------------------------------------


def test_server_to_platform_instance_lookup_is_case_insensitive():
    """A lowercased TNS-alias server name must still match a mixed-case
    ``server_to_platform_instance`` recipe key — Oracle TNS lookup is
    case-insensitive in the source system."""
    config = _build_config(
        server_to_platform_instance={
            "EDWPSFN": {"platform_instance": "prod_oracle"},
        },
    )
    resolver = ResolvePlatformInstanceFromServerToPlatformInstance(config)
    detail = PowerBIPlatformDetail(
        data_platform_pair=DataPlatformPair(
            powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
        ),
        data_platform_server="edwpsfn",
    )
    resolved = resolver.get_platform_instance(detail)
    assert resolved.platform_instance == "prod_oracle"


def test_server_to_platform_instance_rejects_case_insensitive_duplicate_keys():
    """``server_to_platform_instance`` keys must be unique case-insensitively
    because the resolver falls back to a case-insensitive lookup. A recipe
    with both ``EDWPSFN`` and ``edwpsfn`` would silently pick one by dict
    insertion order — the validator forbids that ambiguity at config-load."""
    with pytest.raises(ValueError, match="case-insensitive duplicate keys"):
        _build_config(
            server_to_platform_instance={
                "EDWPSFN": {"platform_instance": "a"},
                "edwpsfn": {"platform_instance": "b"},
            },
        )


def test_server_to_platform_instance_matches_braced_dsn_key():
    """For a DSN-only ODBC connect string the server is the DSN, which
    extract_dsn returns unbraced. A recipe that keys it as ``{My DSN}`` (as it
    had to when the DSN kept its braces) must still resolve its instance."""
    config = _build_config(
        server_to_platform_instance={
            "{My DSN}": {"platform_instance": "teradata_prod"},
        },
    )
    resolver = ResolvePlatformInstanceFromServerToPlatformInstance(config)
    detail = PowerBIPlatformDetail(
        data_platform_pair=DataPlatformPair(
            powerbi_data_platform_name="Teradata", datahub_data_platform_name="teradata"
        ),
        data_platform_server="My DSN",
    )
    assert resolver.get_platform_instance(detail).platform_instance == "teradata_prod"


def test_server_to_platform_instance_rejects_braced_duplicate_keys():
    """``{My DSN}`` and ``my dsn`` fold to the same key in the resolver, so a
    recipe with both must be rejected rather than resolved by insertion order."""
    with pytest.raises(ValueError, match="case-insensitive duplicate keys"):
        _build_config(
            server_to_platform_instance={
                "{My DSN}": {"platform_instance": "a"},
                "my dsn": {"platform_instance": "b"},
            },
        )


def test_server_to_platform_instance_lookup_returns_default_when_server_missing():
    """A server with no matching key (cased or lowercased) falls back to a
    plain ``PlatformDetail()`` — guards against ``data_platform_server=None``
    and unknown servers both routing through the same default branch."""
    config = _build_config(
        server_to_platform_instance={
            "EDWPSFN": {"platform_instance": "prod_oracle"},
        },
    )
    resolver = ResolvePlatformInstanceFromServerToPlatformInstance(config)
    pair = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    # Empty server: returns default.
    resolved = resolver.get_platform_instance(
        PowerBIPlatformDetail(data_platform_pair=pair, data_platform_server="")
    )
    assert resolved.platform_instance is None

    # Unknown server: returns default.
    resolved = resolver.get_platform_instance(
        PowerBIPlatformDetail(
            data_platform_pair=pair, data_platform_server="other_alias"
        )
    )
    assert resolved.platform_instance is None


# ---------------------------------------------------------------------------
# _remap_column_lineage_to_pbi_fields
# ---------------------------------------------------------------------------


def test_remap_column_lineage_to_pbi_fields_restores_original_case():
    """sqlglot returns downstream column names in the upstream's case (Oracle
    is lowercase). PowerBI fields come back from the API in their original
    case. Without remapping, the downstream schemaField URN is wrong."""
    cll = [
        ColumnLineageInfo(
            downstream=DownstreamColumnRef(
                table="urn:li:dataset:(urn:li:dataPlatform:powerbi,t,PROD)",
                column="vendor_id",
                column_type=None,
                native_column_type="VARCHAR",
            ),
            upstreams=[
                ColumnRef(
                    table="urn:li:dataset:(urn:li:dataPlatform:oracle,edwpsfn.ps_vendor,PROD)",
                    column="vendor_id",
                )
            ],
        )
    ]
    pbi_columns = [
        Column(
            name="VENDOR_ID",
            dataType="String",
            isHidden=False,
            datahubDataType=StringTypeClass(),
        )
    ]

    remapped = _remap_column_lineage_to_pbi_fields(cll, pbi_columns)
    assert remapped[0].downstream.column == "VENDOR_ID"
    # Upstream column case must be preserved (Oracle stores lowercase).
    assert remapped[0].upstreams[0].column == "vendor_id"


def test_remap_column_lineage_empty_inputs():
    """Edge cases: empty column_lineage and None pbi_columns both return input unchanged."""
    pbi_columns = [
        Column(
            name="VENDOR_ID",
            dataType="String",
            isHidden=False,
            datahubDataType=StringTypeClass(),
        )
    ]
    cll = [
        ColumnLineageInfo(
            downstream=DownstreamColumnRef(
                table="urn:li:dataset:(urn:li:dataPlatform:powerbi,t,PROD)",
                column="vendor_id",
                column_type=None,
                native_column_type="VARCHAR",
            ),
            upstreams=[
                ColumnRef(
                    table="urn:li:dataset:(urn:li:dataPlatform:oracle,edwpsfn.ps_vendor,PROD)",
                    column="vendor_id",
                )
            ],
        )
    ]

    assert _remap_column_lineage_to_pbi_fields([], pbi_columns) == []
    assert _remap_column_lineage_to_pbi_fields(cll, None) == cll

    # Already-matching case: downstream column name already matches pbi field name.
    matching_cll = [
        ColumnLineageInfo(
            downstream=DownstreamColumnRef(
                table="urn:li:dataset:(urn:li:dataPlatform:powerbi,t,PROD)",
                column="VENDOR_ID",
                column_type=None,
                native_column_type="VARCHAR",
            ),
            upstreams=[],
        )
    ]
    remapped = _remap_column_lineage_to_pbi_fields(matching_cll, pbi_columns)
    assert remapped == matching_cll


# ---------------------------------------------------------------------------
# OdbcLineage.expression_lineage — two-tier vs three-tier URN arity
# ---------------------------------------------------------------------------


def _build_odbc_lineage(
    *, platform_detail: Optional[PlatformDetail] = None, **config_overrides: object
) -> OdbcLineage:
    """OdbcLineage with a column-less table (so create_table_column_lineage is a
    no-op) and a resolver that returns the given PlatformDetail (a plain, no-instance
    PlatformDetail by default)."""
    table = Table(columns=None, measures=[], expression="", name="t", full_name="ds.t")
    resolver = MagicMock(spec=AbstractDataPlatformInstanceResolver)
    resolver.get_platform_instance.return_value = platform_detail or PlatformDetail()
    return OdbcLineage(
        ctx=MagicMock(spec=PipelineContext),
        table=table,
        config=_build_config(**config_overrides),
        reporter=PowerBiDashboardSourceReport(),
        platform_instance_resolver=resolver,
    )


def _nav_accessor(*levels: tuple) -> IdentifierAccessor:
    """Build a Database->Schema->Table IdentifierAccessor chain from
    (Kind, Name) tuples, returning the head (first level)."""
    head: Optional[IdentifierAccessor] = None
    for kind, name in reversed(levels):
        head = IdentifierAccessor(
            identifier=name, items={"Kind": kind, "Name": name}, next=head
        )
    assert head is not None
    return head


def test_odbc_two_tier_platform_drops_pseudo_catalog():
    """Hive's ODBC navigation exposes a constant "HIVE" pseudo-catalog above the
    real schema. For two-tier platforms it must be dropped so the upstream URN is
    ``schema.table`` — matching HiveSource (a TwoTierSQLAlchemySource)."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "HIVE"),
            ("Schema", "product_analytics"),
            ("Table", "vg_a1_user_profile"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Hive", datahub_data_platform_name="hive"
    )

    result = instance.expression_lineage(
        detail, "hive", pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:hive,product_analytics.vg_a1_user_profile,PROD)"
    ]


def test_odbc_three_tier_platform_keeps_database():
    """A genuine three-tier platform (BigQuery: project.dataset.table) must keep
    all three navigation levels — the two-tier handling must not regress it."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "myproject"),
            ("Schema", "mydataset"),
            ("Table", "mytable"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="GoogleBigQuery",
        datahub_data_platform_name="bigquery",
    )

    result = instance.expression_lineage(
        detail, "bigquery", pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,myproject.mydataset.mytable,PROD)"
    ]


def test_odbc_two_tier_platform_with_no_schema():
    """A two-tier platform navigated as Database (pseudo-catalog) + Table with no
    Schema level, and no dsn_to_database_schema mapping to supply one, must NOT fall
    through to ``database.table`` — that pseudo-catalog (e.g. "HIVE") is not a real
    schema and would yield a dangling URN. The lineage must be skipped with a
    warning instead."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "HIVE"),
            ("Table", "vg_a1_user_profile"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Hive", datahub_data_platform_name="hive"
    )

    result = instance.expression_lineage(
        detail, "hive", pair, server_name="dsn", dsn=""
    )

    assert result.upstreams == []
    assert any(
        w.title == "Cannot build two-tier ODBC table name"
        for w in instance.reporter.warnings
    )


def test_odbc_three_tier_database_table_backfills_schema_from_dsn_mapping():
    """Three-tier nav that supplies Database + Table but omits Schema must backfill
    the missing schema from dsn_to_database_schema (the nav-supplied database wins
    over the mapping's first segment), yielding database.schema.table rather than
    warning and dropping lineage.
    """
    instance = _build_odbc_lineage(
        dsn_to_database_schema={"snow_dsn": "OTHER_DB.PUBLIC"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "ANALYTICS"),
            ("Table", "ORDERS"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Snowflake",
        datahub_data_platform_name="snowflake",
    )

    result = instance.expression_lineage(
        detail, "snowflake", pair, server_name="dsn", dsn="snow_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.public.orders,PROD)"
    ]


def test_odbc_dsn_mapping_matches_dsn_case_insensitively():
    """Windows ODBC DSNs are case-insensitive, so a connect string's DSN=BQ_Prod
    must still pick up a dsn_to_database_schema key written as bq_prod."""
    instance = _build_odbc_lineage(
        dsn_to_database_schema={"bq_prod": "my_project"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "my_dataset"),
            ("Table", "orders"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Google BigQuery",
        datahub_data_platform_name="bigquery",
    )

    result = instance.expression_lineage(
        detail, "bigquery", pair, server_name="dsn", dsn="BQ_Prod"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my_project.my_dataset.orders,PROD)"
    ]


@pytest.mark.parametrize(
    "key, dsn",
    [
        ("Sales_DSN", "SALES_dsn"),
        # casefold() would match "Straße" to "STRASSE"; lower() does not.
        ("STRASSE", "Straße"),
    ],
)
def test_lookup_dsn_folds_like_server_to_platform_instance(key: str, dsn: str) -> None:
    """For a DSN-only connect string the DSN is also the server_to_platform_instance
    key, so both lookups must fold case the same way or one DSN could get its
    dsn_* entries but silently miss its platform_instance."""
    config = _build_config(
        server_to_platform_instance={key: {"platform_instance": "inst"}}
    )
    resolved = ResolvePlatformInstanceFromServerToPlatformInstance(
        config
    ).get_platform_instance(
        PowerBIPlatformDetail(
            data_platform_pair=SupportedDataPlatform.AMAZON_ATHENA.value,
            data_platform_server=dsn,
        )
    )

    assert (_lookup_dsn({key: "athena"}, dsn) is not None) == (
        resolved.platform_instance == "inst"
    )


def test_lookup_dsn_matches_case_insensitively():
    mapping = {"BQ_Prod": "project_b"}

    assert _lookup_dsn(mapping, "bq_prod") == "project_b"
    assert _lookup_dsn(mapping, "other") is None


def test_lookup_dsn_accepts_braced_key():
    """Before extract_dsn stripped braces, dsn={My DSN} was looked up as
    "{My DSN}", so recipes keyed with the braces must keep matching."""
    assert _lookup_dsn({"{My DSN}": "project_b"}, "my dsn") == "project_b"


@pytest.mark.parametrize(
    "catalog, dsn_mapping, expected",
    [
        ("SPARK", {}, None),
        # SPARK is a missing catalog, so the mapping supplies the real one.
        ("SPARK", {"d": "hive_metastore"}, "hive_metastore.default.orders"),
        # A real Unity Catalog catalog named "spark" is lowercase and kept.
        ("spark", {}, "spark.default.orders"),
        ("hive_metastore", {"d": "main"}, "hive_metastore.default.orders"),
    ],
)
def test_odbc_databricks_spark_pseudo_catalog(
    catalog: str, dsn_mapping: Dict[str, str], expected: Optional[str]
) -> None:
    instance = _build_odbc_lineage(dsn_to_database_schema=dsn_mapping)
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", catalog),
            ("Schema", "default"),
            ("Table", "orders"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Databricks",
        datahub_data_platform_name="databricks",
    )

    result = instance.expression_lineage(
        detail, "databricks", pair, server_name="dsn", dsn="d"
    )

    titles = [w.title for w in instance.reporter.warnings]
    if expected is None:
        assert result.upstreams == []
        assert titles == ["Cannot map Spark ODBC catalog to Databricks"]
    else:
        assert [u.urn for u in result.upstreams] == [
            f"urn:li:dataset:(urn:li:dataPlatform:databricks,{expected},PROD)"
        ]
        assert titles == []


def test_odbc_databricks_nav_prepends_metastore() -> None:
    """Like Databricks.Catalogs navigation, a metastore configured for the server
    prefixes the catalog so both paths emit the same URN."""
    instance = _build_odbc_lineage(
        platform_detail=DataBricksPlatformDetail(
            platform_instance="dbx", metastore="my_ms"
        )
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "main"),
            ("Schema", "sales"),
            ("Table", "orders"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Databricks",
        datahub_data_platform_name="databricks",
    )

    result = instance.expression_lineage(
        detail, "databricks", pair, server_name="dsn", dsn="d"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:databricks,dbx.my_ms.main.sales.orders,PROD)"
    ]


# Spelled out rather than derived from ODBC_THREE_TIER_PLATFORMS, so dropping a
# platform from the set fails its case instead of silently removing it.
@pytest.mark.parametrize(
    "platform",
    ["bigquery", "databricks", "db2", "mssql", "postgres", "redshift", "snowflake"],
)
def test_odbc_three_tier_database_table_without_schema_warns_and_skips(
    platform: str,
) -> None:
    """Every three-tier platform must skip Database + Table navigation instead of
    emitting a truncated database.table."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(("Database", "mydb"), ("Table", "orders")),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name=platform, datahub_data_platform_name=platform
    )

    result = instance.expression_lineage(
        detail, platform, pair, server_name="dsn", dsn="d"
    )

    assert result.upstreams == []
    assert [w.title for w in instance.reporter.warnings] == [
        "Can not determine qualified table name"
    ]


@pytest.mark.parametrize(
    "powerbi_platform, platform, expected",
    [
        ("Oracle", "oracle", "sales.orders"),
        ("Hive", "hive", "sales.orders"),
        ("Amazon Athena", "athena", "sales.orders"),
    ],
)
def test_odbc_navigation_schema_wins_over_two_part_dsn_mapping(
    powerbi_platform: str, platform: str, expected: str
) -> None:
    """A navigation Schema must beat the schema segment of a two-part mapping."""
    instance = _build_odbc_lineage(
        dsn_to_database_schema={"d": "other_db.other_schema"}
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(("Schema", "SALES"), ("Table", "ORDERS")),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name=powerbi_platform,
        datahub_data_platform_name=platform,
    )

    result = instance.expression_lineage(
        detail, platform, pair, server_name="dsn", dsn="d"
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:{platform},{expected},PROD)"
    ]


@pytest.mark.parametrize(
    "navigation, expected_urns, expected_titles",
    [
        # An empty Database name is absent, so the Schema is the database.
        (
            [("Database", ""), ("Schema", "sales"), ("Table", "orders")],
            ["urn:li:dataset:(urn:li:dataPlatform:mysql,sales.orders,PROD)"],
            [],
        ),
        # An empty Table name is no table, not a "db." URN.
        (
            [("Database", "sales"), ("Table", "")],
            [],
            ["ODBC navigation has no table"],
        ),
    ],
    ids=["empty-database", "empty-table"],
)
def test_odbc_navigation_treats_empty_names_as_missing(
    navigation: List[Tuple[str, str]],
    expected_urns: List[str],
    expected_titles: List[str],
) -> None:
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(*navigation),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="MySQL", datahub_data_platform_name="mysql"
    )

    result = instance.expression_lineage(
        detail, "mysql", pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == expected_urns
    assert [w.title for w in instance.reporter.warnings] == expected_titles


@pytest.mark.parametrize(
    "navigation, expected_title, expected_context_key",
    [
        # Navigation stops before a Table/View leaf.
        (
            _nav_accessor(("Database", "DB"), ("Schema", "S")),
            "ODBC navigation has no table",
            "navigation=",
        ),
        # Leaf addressed with Item= and no Kind: its level is unknown.
        (
            IdentifierAccessor(
                identifier="db",
                items={"Kind": "Database", "Name": "db"},
                next=IdentifierAccessor(
                    identifier="t", items={"Item": "orders"}, next=None
                ),
            ),
            "ODBC navigation level not recognised",
            "navigation-step=",
        ),
    ],
    ids=["no-leaf", "item-without-kind"],
)
def test_odbc_navigation_without_table_reports_its_own_warning(
    navigation: IdentifierAccessor, expected_title: str, expected_context_key: str
) -> None:
    """dsn_to_database_schema cannot supply a table, so a missing leaf must not
    point users at it; the warning carries the navigation items instead."""
    instance = _build_odbc_lineage(dsn_to_database_schema={"d": "DB.S"})
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=navigation,
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Snowflake",
        datahub_data_platform_name="snowflake",
    )

    result = instance.expression_lineage(
        detail, "snowflake", pair, server_name="dsn", dsn="d"
    )

    assert result.upstreams == []
    titles = [w.title for w in instance.reporter.warnings]
    assert titles == [expected_title]
    assert expected_context_key in str(instance.reporter.warnings[0].context)


@pytest.mark.parametrize(
    "powerbi_platform, platform",
    [("MySQL", "mysql"), ("Teradata", "teradata")],
)
def test_odbc_two_part_platform_allows_database_table_fallback(
    powerbi_platform: str, platform: str
) -> None:
    """Two-part platforms keep database.table. Teradata guards that the two-part
    set covers more than MySQL."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "finance"),
            ("Table", "accounts"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name=powerbi_platform,
        datahub_data_platform_name=platform,
    )

    result = instance.expression_lineage(
        detail, platform, pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:{platform},finance.accounts,PROD)"
    ]


def test_odbc_two_part_mysql_schema_nav_wins_over_dsn_mapping():
    """A two-part platform must never emit database.schema.table, and a
    dsn_to_database_schema value must never override a level navigation supplied.
    MySQL navigation Schema + Table (no Database) means the schema is the
    database, so the mapping is ignored."""
    instance = _build_odbc_lineage(
        dsn_to_database_schema={"mysql_dsn": "employees"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "sales"),
            ("Table", "orders"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="MySQL", datahub_data_platform_name="mysql"
    )

    result = instance.expression_lineage(
        detail, "mysql", pair, server_name="dsn", dsn="mysql_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:mysql,sales.orders,PROD)"
    ]


@pytest.mark.parametrize("dsn_mapping", [None, {"td_dsn": "sales_db"}])
def test_odbc_teradata_schema_nav_is_database_and_wins_over_dsn_mapping(
    dsn_mapping: Optional[Dict[str, str]],
) -> None:
    """Teradata ODBC navigation is Schema -> Table, where the "schema" is the
    database. It must emit schema.table with or without a dsn_to_database_schema
    mapping; the mapping must not replace the navigation-supplied level (a DSN
    serving several databases would otherwise collapse onto one)."""
    instance = _build_odbc_lineage(dsn_to_database_schema=dsn_mapping or {})
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "other_db"),
            ("Table", "orders"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Teradata",
        datahub_data_platform_name="teradata",
    )

    result = instance.expression_lineage(
        detail, "teradata", pair, server_name="dsn", dsn="td_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:teradata,other_db.orders,PROD)"
    ]
    assert [w.title for w in instance.reporter.warnings] == []


@pytest.mark.parametrize("platform", ["mysql", "teradata"])
@pytest.mark.parametrize(
    "schema, expected_urns, expected_warnings",
    [
        # database.table cannot hold a second level, and dropping it would merge
        # finance.s1.accounts and finance.s2.accounts into one upstream.
        ("reporting", [], ["Cannot map ODBC navigation schema level"]),
        # A schema level that repeats the database adds nothing.
        ("FINANCE", ["finance.accounts"], []),
    ],
    ids=["different-schema-skips", "schema-repeats-database"],
)
def test_odbc_database_table_platform_with_database_and_schema(
    platform: str,
    schema: str,
    expected_urns: List[str],
    expected_warnings: List[str],
) -> None:
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "finance"),
            ("Schema", schema),
            ("Table", "accounts"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name=platform, datahub_data_platform_name=platform
    )

    result = instance.expression_lineage(
        detail, platform, pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},PROD)"
        for name in expected_urns
    ]
    assert [w.title for w in instance.reporter.warnings] == expected_warnings


@pytest.mark.parametrize(
    "navigation, dsn_mapping, expected_names, expected_warnings",
    [
        ((("Database", "db"), ("Table", "orders")), {}, ["db.orders"], []),
        # The mapping backfills the database but never splices in its schema.
        ((("Table", "orders"),), {"d": "db.sch"}, ["db.orders"], []),
        (
            (("Table", "orders"),),
            {},
            [],
            ["Can not determine qualified table name"],
        ),
    ],
    ids=["database-table", "mapping-database-only", "no-database-skips"],
)
def test_odbc_unknown_platform_backfills_only_the_database(
    navigation: Tuple[Tuple[str, str], ...],
    dsn_mapping: Dict[str, str],
    expected_names: List[str],
    expected_warnings: List[str],
) -> None:
    instance = _build_odbc_lineage(dsn_to_database_schema=dsn_mapping)
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(*navigation),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="SAP Sybase", datahub_data_platform_name="sybase"
    )

    result = instance.expression_lineage(
        detail, "sybase", pair, server_name="dsn", dsn="d"
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:sybase,{name},PROD)"
        for name in expected_names
    ]
    assert [w.title for w in instance.reporter.warnings] == expected_warnings


def test_odbc_navigation_unresolved_name_skips_with_warning() -> None:
    """A Name built from a parameter or expression is left out of the navigation
    items; that level must not be guessed from the mapping."""
    instance = _build_odbc_lineage(dsn_to_database_schema={"d": "db"})
    table_step = IdentifierAccessor(
        identifier="orders", items={"Kind": "Table", "Name": "orders"}, next=None
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=IdentifierAccessor(
            identifier="db_param", items={"Kind": "Database"}, next=table_step
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="MySQL", datahub_data_platform_name="mysql"
    )

    result = instance.expression_lineage(
        detail, "mysql", pair, server_name="dsn", dsn="d"
    )

    assert result.upstreams == []
    assert [w.title for w in instance.reporter.warnings] == [
        "ODBC navigation name not resolved"
    ]


def test_odbc_unknown_platform_keeps_schema_so_tables_do_not_merge() -> None:
    """A platform with no standalone connector (Sybase) must keep the navigation
    Schema: dropping it would merge db.dbo.orders and db.sales.orders into one
    upstream."""
    pair = DataPlatformPair(
        powerbi_data_platform_name="SAP Sybase", datahub_data_platform_name="sybase"
    )
    urns: List[str] = []
    for schema in ("dbo", "sales"):
        instance = _build_odbc_lineage()
        detail = DataAccessFunctionDetail(
            arg_list={},
            data_access_function_name="Odbc.DataSource",
            identifier_accessor=_nav_accessor(
                ("Database", "db"),
                ("Schema", schema),
                ("Table", "orders"),
            ),
            node_map={},
        )
        result = instance.expression_lineage(
            detail, "sybase", pair, server_name="dsn", dsn=""
        )
        urns.extend(u.urn for u in result.upstreams)
        assert instance.reporter.warnings == []

    assert urns == [
        "urn:li:dataset:(urn:li:dataPlatform:sybase,db.dbo.orders,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:sybase,db.sales.orders,PROD)",
    ]


@pytest.mark.parametrize(
    "navigation, expected_urns, expected_warnings",
    [
        (
            (("Database", "stores"), ("Schema", "informix"), ("Table", "customer")),
            [
                "urn:li:dataset:(urn:li:dataPlatform:informix,stores.informix.customer,PROD)"
            ],
            [],
        ),
        # Without an owner level a database.table URN never matches standalone
        # Informix, so it is skipped rather than emitted.
        (
            (("Database", "stores"), ("Table", "customer")),
            [],
            ["Can not determine qualified table name"],
        ),
    ],
    ids=["full-navigation", "missing-owner-skips"],
)
def test_odbc_informix_is_three_tier(
    navigation: Tuple[Tuple[str, str], ...],
    expected_urns: List[str],
    expected_warnings: List[str],
) -> None:
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(*navigation),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="IBM Informix",
        datahub_data_platform_name="informix",
    )

    result = instance.expression_lineage(
        detail, "informix", pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == expected_urns
    assert [w.title for w in instance.reporter.warnings] == expected_warnings


@pytest.mark.parametrize(
    "platform_detail, expected_name",
    [
        # Without default_database Oracle URNs are schema.table, so the mapping's
        # database is unused.
        (PlatformDetail(), "hr.employees"),
        # Within the default_database opt-in a one-part mapping value is the
        # database and wins over the per-server default.
        (OraclePlatformDetail(default_database="DEFAULTDB"), "orcl.hr.employees"),
    ],
)
def test_odbc_oracle_one_part_dsn_value_with_schema_navigation(
    platform_detail: PlatformDetail, expected_name: str
) -> None:
    instance = _build_odbc_lineage(
        platform_detail=platform_detail,
        dsn_to_database_schema={"oracle_dsn": "ORCL"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "HR"),
            ("Table", "EMPLOYEES"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    result = instance.expression_lineage(
        detail, "oracle", pair, server_name="dsn", dsn="oracle_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:oracle,{expected_name},PROD)"
    ]


def test_odbc_oracle_one_part_dsn_value_is_not_promoted_to_schema():
    """Unlike Hive, a one-part dsn_to_database_schema value (a database) must NOT
    be used as the Oracle schema — Oracle has real schemas and a dedicated
    database-tier knob (default_database). With no navigation schema, Oracle must
    warn and skip rather than emit database-as-schema. Any Kind=Database node is
    likewise not a schema and is dropped."""
    instance = _build_odbc_lineage(
        dsn_to_database_schema={"oracle_dsn": "ORCL"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "ORCLPDB"),
            ("Table", "EMPLOYEES"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    result = instance.expression_lineage(
        detail, "oracle", pair, server_name="dsn", dsn="oracle_dsn"
    )

    assert result.upstreams == []
    assert any(
        w.title == "Cannot build two-tier ODBC table name"
        for w in instance.reporter.warnings
    )


def test_odbc_oracle_nav_database_dropped_for_two_part_urn():
    """Even when Kind=Database is present, default Oracle URNs are schema.table
    (add_database_name_to_urn defaults to false). Drop the database tier."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "ORCL"),
            ("Schema", "HR"),
            ("Table", "EMPLOYEES"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    result = instance.expression_lineage(
        detail, "oracle", pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:oracle,hr.employees,PROD)"
    ]


@pytest.mark.parametrize(
    "platform_detail, expected_name",
    [
        # Without the default_database opt-in Oracle URNs are schema.table, so the
        # mapping's database segment is unused.
        (PlatformDetail(), "hr.employees"),
        # Within the opt-in the per-DSN mapping wins over the per-server default.
        (OraclePlatformDetail(default_database="DEFAULTDB"), "orcl.hr.employees"),
    ],
)
def test_odbc_oracle_two_part_dsn_mapping_table_only_nav(
    platform_detail: PlatformDetail, expected_name: str
) -> None:
    """A '<database>.<schema>' dsn_to_database_schema value with Table-only Oracle
    navigation supplies the schema, and the database too when default_database
    opts into three-part URNs."""
    instance = _build_odbc_lineage(
        platform_detail=platform_detail,
        dsn_to_database_schema={"oracle_dsn": "ORCL.HR"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(("Table", "EMPLOYEES")),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    result = instance.expression_lineage(
        detail, "oracle", pair, server_name="oracle_server", dsn="oracle_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:oracle,{expected_name},PROD)"
    ]


def test_odbc_oracle_nav_database_wins_over_default_database():
    """When a navigation Database, a dsn_to_database_schema database and
    default_database are all present, the navigation-supplied database wins.
    Mirrors OracleLineage's effective_db precedence and the 'navigation always
    wins' contract."""
    instance = _build_odbc_lineage(
        platform_detail=OraclePlatformDetail(default_database="MYDB"),
        dsn_to_database_schema={"d": "OTHERDB.HR"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "ORCLPDB"),
            ("Schema", "HR"),
            ("Table", "EMPLOYEES"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    result = instance.expression_lineage(
        detail, "oracle", pair, server_name="oracle_server", dsn="d"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:oracle,orclpdb.hr.employees,PROD)"
    ]


def test_odbc_hive_ignores_oracle_default_database():
    """The server resolver keys only on the server name, so a Hive server that
    happens to map to an OraclePlatformDetail must NOT gain a database tier —
    Hive stays two-tier schema.table. The default_database opt-in is gated on the
    Oracle platform to guarantee this."""
    instance = _build_odbc_lineage(
        platform_detail=OraclePlatformDetail(default_database="ORCL")
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "analytics"),
            ("Table", "events"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Hive", datahub_data_platform_name="hive"
    )

    result = instance.expression_lineage(
        detail, "hive", pair, server_name="hive_server", dsn=""
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:hive,analytics.events,PROD)"
    ]


def test_odbc_athena_two_part_dsn_mapping_supplies_database():
    """With Table-only Athena navigation, a '<catalog>.<database>' mapping supplies
    the database from its second segment, giving the standalone Athena connector's
    database.table; the catalog segment is never used."""
    instance = _build_odbc_lineage(
        dsn_to_database_schema={"athena_dsn": "awsdatacatalog.mydb"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(("Table", "accounts")),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="athena_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:athena,mydb.accounts,PROD)"
    ]


def test_odbc_athena_nav_catalog_without_schema_warns_and_skips():
    """Athena's Kind=Database node is only the strippable catalog; with no schema
    (Athena's real database) and no dsn_to_database_schema mapping to supply one,
    the connector must not emit catalog.table — that leading catalog would
    masquerade as the database and point at the wrong dataset. Warn and skip."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "awsdatacatalog"),
            ("Table", "accounts"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="athena_dsn"
    )

    assert result.upstreams == []
    assert any(
        w.title == "Can not determine qualified table name"
        for w in instance.reporter.warnings
    )


def test_odbc_athena_nav_catalog_one_part_dsn_backfills_database():
    """When Athena navigation exposes a Kind=Database catalog + Table but no
    schema, a one-part dsn_to_database_schema value supplies the missing database
    (schema slot). The nav catalog is stripped, so the URN is database.table —
    matching the SQL path, which also builds database.table from a one-part DSN."""
    instance = _build_odbc_lineage(
        dsn_to_database_schema={"athena_dsn": "mydb"},
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "awsdatacatalog"),
            ("Table", "accounts"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="athena_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:athena,mydb.accounts,PROD)"
    ]


def test_odbc_athena_nav_schema_table_without_catalog_emits_database_table():
    """Athena navigation exposing Schema + Table but no catalog already carries
    Athena's real database in the schema slot, so a valid database.table URN must
    be emitted rather than dropped."""
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "mydb"),
            ("Table", "accounts"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="athena_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:athena,mydb.accounts,PROD)"
    ]


def test_odbc_athena_nav_applies_table_platform_override():
    """The navigation path must apply athena_table_platform_override end to end:
    resolve the Athena platform_instance, split that prefix off the URN, match the
    override, and re-point to the federated platform without the Athena instance."""
    instance = _build_odbc_lineage(
        platform_detail=PlatformDetail(platform_instance="athena_inst"),
        athena_table_platform_override=[
            AthenaPlatformOverride(
                database="my_schema", table="my_table", platform="mysql"
            )
        ],
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "my_schema"),
            ("Table", "my_table"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="athena_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:mysql,my_schema.my_table,PROD)"
    ]


@pytest.mark.parametrize(
    "override_env, expected_env",
    [
        pytest.param(None, "DEV", id="unset-keeps-athena-env"),
        pytest.param("PROD", "PROD", id="override-env-wins"),
    ],
)
def test_odbc_athena_override_env(
    override_env: Optional[str], expected_env: str
) -> None:
    """The federated source may be ingested under another env than the Athena
    server; the override's env must then replace Athena's in the rewritten URN."""
    instance = _build_odbc_lineage(
        platform_detail=PlatformDetail(platform_instance="athena_inst", env="DEV"),
        athena_table_platform_override=[
            AthenaPlatformOverride(
                database="my_schema",
                table="my_table",
                platform="mysql",
                env=override_env,
            )
        ],
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Schema", "my_schema"),
            ("Table", "my_table"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="athena_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:mysql,my_schema.my_table,{expected_env})"
    ]


@pytest.mark.parametrize(
    "overrides, expected_platform, expected_unmatched",
    [
        # A DSN-scoped entry wins over a global one listed before it.
        (
            [
                {"database": "mydb", "table": "orders", "platform": "hive"},
                {
                    "dsn": "d",
                    "database": "mydb",
                    "table": "orders",
                    "platform": "mysql",
                },
            ],
            "mysql",
            [],
        ),
        # ...and over one listed after it.
        (
            [
                {
                    "dsn": "d",
                    "database": "mydb",
                    "table": "orders",
                    "platform": "mysql",
                },
                {"database": "mydb", "table": "orders", "platform": "hive"},
            ],
            "mysql",
            [],
        ),
        # An entry scoped to another DSN did not match this upstream.
        (
            [
                {
                    "dsn": "other",
                    "database": "mydb",
                    "table": "orders",
                    "platform": "hive",
                },
                {"database": "mydb", "table": "orders", "platform": "mysql"},
            ],
            "mysql",
            [0],
        ),
    ],
    ids=[
        "dsn-scoped-beats-earlier-global",
        "dsn-scoped-beats-later-global",
        "other-dsn-scope-not-matched",
    ],
)
def test_odbc_athena_override_priority(
    overrides: List[Dict[str, str]],
    expected_platform: str,
    expected_unmatched: List[int],
) -> None:
    """Also pins which entries count as matched: a global entry outranked by a
    DSN-scoped one still matched, so it must not get the "never matched" warning."""
    instance = _build_odbc_lineage(
        athena_table_platform_override=[AthenaPlatformOverride(**o) for o in overrides]
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(("Schema", "mydb"), ("Table", "orders")),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="d"
    )

    assert [u.urn for u in result.upstreams] == [
        f"urn:li:dataset:(urn:li:dataPlatform:{expected_platform},mydb.orders,PROD)"
    ]
    configured = instance.config.athena_table_platform_override
    reporter = instance.reporter
    assert isinstance(reporter, PowerBiDashboardSourceReport)
    assert reporter.unmatched_athena_overrides(configured) == [
        configured[index] for index in expected_unmatched
    ]


def test_odbc_athena_post_processing_keeps_unparseable_urn_and_warns() -> None:
    """A malformed upstream URN must not crash the table: both the catalog strip
    and the platform override leave it unchanged and report a warning."""
    instance = _build_odbc_lineage(
        athena_table_platform_override=[
            AthenaPlatformOverride(database="mydb", table="orders", platform="mysql")
        ]
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )
    lineage = Lineage(
        upstreams=[DataPlatformTable(data_platform_pair=pair, urn="not-a-urn")],
        column_lineage=[],
    )

    stripped = instance._strip_athena_catalog_from_lineage(
        lineage, platform_instance=None
    )
    overridden = instance._apply_table_platform_override(
        lineage, dsn="d", platform_instance=None
    )

    assert [u.urn for u in stripped.upstreams] == ["not-a-urn"]
    assert [u.urn for u in overridden.upstreams] == ["not-a-urn"]
    assert len(instance.reporter.warnings) == 2


def test_odbc_databricks_metastore_prefix_keeps_unparseable_urn_and_warns() -> None:
    instance = _build_odbc_lineage()
    pair = DataPlatformPair(
        powerbi_data_platform_name="Databricks",
        datahub_data_platform_name="databricks",
    )
    lineage = Lineage(
        upstreams=[DataPlatformTable(data_platform_pair=pair, urn="not-a-urn")],
        column_lineage=[],
    )

    prefixed = instance._prefix_databricks_metastore(
        lineage, pair, DataBricksPlatformDetail(metastore="my_ms")
    )

    assert [u.urn for u in prefixed.upstreams] == ["not-a-urn"]
    assert len(instance.reporter.warnings) == 1


def test_odbc_athena_nav_override_matches_case_insensitively():
    """make_urn lowercases names by default, while users copy mixed-case names
    from the Power Query navigator into the override; it must still match. The
    override's dsn is compared case-insensitively too (Windows ODBC DSNs are)."""
    instance = _build_odbc_lineage(
        athena_table_platform_override=[
            AthenaPlatformOverride(
                database="SalesDb", table="Orders", platform="mysql", dsn="ATHENA_DSN"
            )
        ],
    )
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "AwsDataCatalog"),
            ("Schema", "SalesDb"),
            ("Table", "Orders"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    result = instance.expression_lineage(
        detail, "athena", pair, server_name="dsn", dsn="athena_dsn"
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:mysql,salesdb.orders,PROD)"
    ]
    reporter = instance.reporter
    assert isinstance(reporter, PowerBiDashboardSourceReport)
    assert (
        reporter.unmatched_athena_overrides(
            instance.config.athena_table_platform_override
        )
        == []
    )
    assert "athena_table_platform_overrides_matched" not in str(reporter.as_obj())


def test_remap_column_lineage_multi_table_shared_column_name():
    """Two upstream tables sharing a column name (e.g. SETID from both
    PS_COR_CNTRCT_PROJ and PS_COR_CNTRCT_PRIM) must each get the PowerBI
    casing applied to their downstream — guards against mis-collapsing."""
    cll = [
        ColumnLineageInfo(
            downstream=DownstreamColumnRef(
                table="urn:li:dataset:(urn:li:dataPlatform:powerbi,t,PROD)",
                column="setid",
                column_type=None,
                native_column_type="VARCHAR",
            ),
            upstreams=[
                ColumnRef(
                    table="urn:li:dataset:(urn:li:dataPlatform:oracle,edwpsfn.ps_cor_cntrct_proj,PROD)",
                    column="setid",
                ),
                ColumnRef(
                    table="urn:li:dataset:(urn:li:dataPlatform:oracle,edwpsfn.ps_cor_cntrct_prim,PROD)",
                    column="setid",
                ),
            ],
        ),
        ColumnLineageInfo(
            downstream=DownstreamColumnRef(
                table="urn:li:dataset:(urn:li:dataPlatform:powerbi,t,PROD)",
                column="vendor_id",
                column_type=None,
                native_column_type="VARCHAR",
            ),
            upstreams=[
                ColumnRef(
                    table="urn:li:dataset:(urn:li:dataPlatform:oracle,edwpsfn.ps_vendor,PROD)",
                    column="vendor_id",
                )
            ],
        ),
    ]
    pbi_columns = [
        Column(
            name="SETID",
            dataType="String",
            isHidden=False,
            datahubDataType=StringTypeClass(),
        ),
        Column(
            name="VENDOR_ID",
            dataType="String",
            isHidden=False,
            datahubDataType=StringTypeClass(),
        ),
    ]

    remapped = _remap_column_lineage_to_pbi_fields(cll, pbi_columns)
    assert [c.downstream.column for c in remapped] == ["SETID", "VENDOR_ID"]
    # Each upstream ColumnRef must keep its original (table, column) — remapping
    # the downstream casing must not collapse, swap, or drop upstream entries.
    setid_upstreams = [(u.table, u.column) for u in remapped[0].upstreams]
    assert setid_upstreams == [
        (
            "urn:li:dataset:(urn:li:dataPlatform:oracle,edwpsfn.ps_cor_cntrct_proj,PROD)",
            "setid",
        ),
        (
            "urn:li:dataset:(urn:li:dataPlatform:oracle,edwpsfn.ps_cor_cntrct_prim,PROD)",
            "setid",
        ),
    ]


# ---------------------------------------------------------------------------
# OdbcLineage — view leaves and dialect-aware SQL detection
# (reuses the _build_odbc_lineage / _nav_accessor helpers defined above)
# ---------------------------------------------------------------------------


def test_odbc_view_leaf_resolves_like_table():
    # A view leaf uses Kind="View"; without handling it the upstream is dropped.
    instance = _build_odbc_lineage()
    detail = DataAccessFunctionDetail(
        arg_list={},
        data_access_function_name="Odbc.DataSource",
        identifier_accessor=_nav_accessor(
            ("Database", "my_project"),
            ("Schema", "my_dataset"),
            ("View", "my_view"),
        ),
        node_map={},
    )
    pair = DataPlatformPair(
        powerbi_data_platform_name="GoogleBigQuery",
        datahub_data_platform_name="bigquery",
    )

    result = instance.expression_lineage(
        detail, "bigquery", pair, server_name="dsn", dsn=""
    )

    assert [u.urn for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my_project.my_dataset.my_view,PROD)"
    ]


def test_is_sql_query_uses_platform_dialect():
    # BigQuery backtick-quoted, hyphenated project ids only parse under the
    # bigquery dialect; the default dialect rejects them.
    query = "SELECT t.* FROM `my-proj-1.my_dataset.my_table` t WHERE col_a IN (1, 2)"
    assert OdbcLineage.is_sql_query(query) is False
    assert OdbcLineage.is_sql_query(query, "bigquery") is True


def test_is_sql_query_handles_other_platforms_without_raising():
    # Plain SQL is recognised regardless of platform, and a platform sqlglot has
    # no dialect for (e.g. db2) must fall back to the default dialect, not raise.
    query = "SELECT a, b FROM my_schema.my_table"
    assert OdbcLineage.is_sql_query(query, "databricks") is True
    assert OdbcLineage.is_sql_query(query, "db2") is True
    assert OdbcLineage.is_sql_query("not a query at all", "db2") is False


# ---------------------------------------------------------------------------
# Snowflake Value.NativeQuery with a parameterized database identifier
# ---------------------------------------------------------------------------


def test_get_data_source_tokens_resolves_snowflake_item_access_with_parameter():
    """``Snowflake.Databases(SnowflakeURL, SnowflakeWarehouse){[Name=SnowflakeDBLake]}[Data]``.
    Positional IdentifierExpression args and the ItemAccess ``Name`` field all
    resolve from dataset parameters, so tokens[1] is the server rather than
    the record key ``Name``.
    """
    source_node = _snowflake_native_query_source_node()

    tokens = _get_data_source_tokens(
        node_map={},
        arg_node=source_node,
        parameters=_SNOWFLAKE_NATIVE_QUERY_PARAMETERS,
    )

    assert tokens[0] == "Snowflake.Databases"
    assert tokens[1] == "myserver.snowflakecomputing.com"
    assert tokens[2] == "MYWH"
    assert "Name" in tokens
    assert tokens[tokens.index("Name") + 1] == "DATA_LAKE_DEV"


def test_get_data_source_tokens_omits_name_when_parameter_unresolved():
    """Sanity check for the other side of the same fix: if the parameter isn't
    supplied at all, the ItemAccessExpression is now visited (the structural
    gap is fixed), but the identifier still can't be resolved to a literal --
    so ``Name`` correctly does not appear, rather than resolving to garbage.
    """
    source_node = _snowflake_native_query_source_node()

    tokens = _get_data_source_tokens(
        node_map={},
        arg_node=source_node,
        parameters=None,
    )

    assert "Name" not in tokens


def test_native_query_lineage_get_db_name_resolves_snowflake_from_name_token():
    """``get_db_name()`` had Databricks and BigQuery branches but fell through
    to ``None`` for every Snowflake token list, regardless of content."""
    instance = _build_native_query_lineage(config=_build_config())

    tokens = [
        "Snowflake.Databases",
        "SnowflakeURL",
        "SnowflakeWarehouse",
        "Name",
        "DATA_LAKE_DEV",
    ]

    assert instance.get_db_name(tokens) == "DATA_LAKE_DEV"


def test_native_query_lineage_get_db_name_returns_none_for_snowflake_without_name():
    """No ``Name`` token (e.g. a bare ``Snowflake.Databases(server, warehouse)``
    with no database navigation step at all) -- still correctly returns None
    rather than crashing or guessing."""
    instance = _build_native_query_lineage(config=_build_config())

    tokens = ["Snowflake.Databases", "SnowflakeURL", "SnowflakeWarehouse"]

    assert instance.get_db_name(tokens) is None


def _native_query_arg_list(sql: str, source_node: Optional[dict] = None) -> dict:
    """InvokeExpression node for ``Value.NativeQuery(<source>, "<sql>", null, [...])``
    -- just the 2 args ``create_lineage`` actually reads (source, sql)."""
    return {
        "kind": "InvokeExpression",
        "content": {
            "kind": "ArrayWrapper",
            "elements": [
                {
                    "kind": "Csv",
                    "node": source_node or _snowflake_native_query_source_node(),
                },
                {
                    "kind": "Csv",
                    "node": {
                        "kind": "LiteralExpression",
                        "literalKind": "Text",
                        "literal": f'"{sql}"',
                    },
                },
            ],
        },
    }


def test_create_lineage_warns_when_snowflake_database_name_unresolved():
    """PR #18030 added a warning for the equivalent unresolved-parameter case
    on the three-step navigation-chain path (no embedded SQL). This is the
    same failure mode on the ``Value.NativeQuery`` + embedded-SQL path:
    silently producing no/wrong lineage when a parameter can't be resolved.
    """
    instance = _build_native_query_lineage(
        config=_build_config(enable_advance_lineage_sql_construct=True)
    )
    detail = DataAccessFunctionDetail(
        arg_list=_native_query_arg_list(
            "select * from unqualified_table",
            source_node=_snowflake_native_query_source_node(),
        ),
        data_access_function_name="Value.NativeQuery",
        identifier_accessor=None,
        node_map={},
        # Server/warehouse resolve; SnowflakeDBLake is deliberately omitted.
        parameters={
            "SnowflakeURL": "myserver.snowflakecomputing.com",
            "SnowflakeWarehouse": "MYWH",
        },
    )

    instance.create_lineage(detail)

    warning_titles = [w.title for w in instance.reporter.warnings]
    assert "Unresolved database name in Value.NativeQuery" in warning_titles


def test_create_lineage_does_not_warn_when_snowflake_database_name_resolved():
    """Sanity check for the other side: when the parameter *is* supplied and
    resolves, no spurious warning is emitted."""
    instance = _build_native_query_lineage(
        config=_build_config(enable_advance_lineage_sql_construct=True)
    )
    detail = DataAccessFunctionDetail(
        arg_list=_native_query_arg_list(
            "select col_a from my_schema.my_table",
            source_node=_snowflake_native_query_source_node(),
        ),
        data_access_function_name="Value.NativeQuery",
        identifier_accessor=None,
        node_map={},
        parameters=_SNOWFLAKE_NATIVE_QUERY_PARAMETERS,
    )

    instance.create_lineage(detail)

    warning_titles = [w.title for w in instance.reporter.warnings]
    assert "Unresolved database name in Value.NativeQuery" not in warning_titles


def test_get_data_source_tokens_resolves_parameters_case_insensitively():
    source_node = _snowflake_native_query_source_node()

    tokens = _get_data_source_tokens(
        node_map={},
        arg_node=source_node,
        parameters={
            "snowflakeurl": "myserver.snowflakecomputing.com",
            "snowflakewarehouse": "MYWH",
            "snowflakedblake": "DATA_LAKE_DEV",
        },
    )

    assert tokens[1] == "myserver.snowflakecomputing.com"
    assert tokens[2] == "MYWH"
    assert tokens[tokens.index("Name") + 1] == "DATA_LAKE_DEV"


def test_create_lineage_skips_when_server_token_is_navigation_record_key():
    """Unresolved positional args + a literal {[Name=...]} used to put ``Name``
    in tokens[1], which create_lineage then treated as the Snowflake host."""
    instance = _build_native_query_lineage(
        config=_build_config(enable_advance_lineage_sql_construct=True)
    )
    detail = DataAccessFunctionDetail(
        arg_list=_native_query_arg_list(
            "select col_a from my_db.my_schema.my_table",
            source_node=_snowflake_native_query_source_node(
                name_value={
                    "kind": "LiteralExpression",
                    "literalKind": "Text",
                    "literal": '"DATA_LAKE_DEV"',
                }
            ),
        ),
        data_access_function_name="Value.NativeQuery",
        identifier_accessor=None,
        node_map={},
        parameters={},
    )

    result = instance.create_lineage(detail)

    assert result.upstreams == []
    assert result.column_lineage == []


def test_create_lineage_does_not_skip_bigquery_billing_project_record_key():
    """GoogleBigQuery.Database([BillingProject=...]) puts the record key
    ``BillingProject`` in tokens[1]. That is the connector's first argument, not
    a leaked Snowflake {[Name=...]} key — lineage must still be attempted.
    """
    instance = _build_native_query_lineage(
        config=_build_config(enable_advance_lineage_sql_construct=True)
    )
    detail = DataAccessFunctionDetail(
        arg_list=_native_query_arg_list("select * from public.my_table"),
        data_access_function_name="Value.NativeQuery",
        identifier_accessor=None,
        node_map={},
        parameters={},
    )
    sentinel = Lineage.empty()

    with (
        patch(
            "datahub.ingestion.source.common.m_query.pattern_handler._get_data_source_tokens",
            return_value=[
                "GoogleBigQuery.Database",
                "BillingProject",
                "my_project",
                "Name",
                "my_project",
            ],
        ),
        patch.object(instance, "parse_custom_sql", return_value=sentinel) as mock_parse,
    ):
        result = instance.create_lineage(detail)

    mock_parse.assert_called_once()
    assert result is sentinel


def test_create_lineage_does_not_warn_when_sql_already_fully_qualified():
    instance = _build_native_query_lineage(
        config=_build_config(enable_advance_lineage_sql_construct=True)
    )
    detail = DataAccessFunctionDetail(
        arg_list=_native_query_arg_list(
            "select * from my_db.my_schema.my_table",
            source_node=_snowflake_native_query_source_node(),
        ),
        data_access_function_name="Value.NativeQuery",
        identifier_accessor=None,
        node_map={},
        parameters={
            "SnowflakeURL": "myserver.snowflakecomputing.com",
            "SnowflakeWarehouse": "MYWH",
        },
    )

    instance.create_lineage(detail)

    warning_titles = [w.title for w in instance.reporter.warnings]
    assert "Unresolved database name in Value.NativeQuery" not in warning_titles


def test_get_tables_using_old_parser_warns_when_sql_exceeds_parser_limits():
    """sqlparse raises SQLParseError once its DoS-protection limits are hit. The
    handler turns that into a structured warning and skips lineage for the query,
    so the caller in parser.py still processes the table's other data-access
    functions instead of abandoning the whole expression."""
    instance = _build_native_query_lineage(config=_build_config())
    oversized = "SELECT * FROM t WHERE (a,b) IN ({})".format(
        ",".join("(1,2)" for _ in range(6000))
    )

    assert instance.get_tables_using_old_parser(oversized) == []
    assert Constant.SQL_PARSING_FAILURE in [
        entry.title for entry in instance.reporter.warnings
    ]


def test_get_tables_using_old_parser_lets_unexpected_exceptions_propagate():
    """The handler catches only SQLParseError; a genuine bug inside get_tables
    must surface rather than be relabelled as a SQL parsing failure."""
    instance = _build_native_query_lineage(config=_build_config())
    with (
        patch(
            "datahub.ingestion.source.common.m_query.pattern_handler"
            ".native_sql_parser.get_tables",
            side_effect=RuntimeError("unexpected"),
        ),
        pytest.raises(RuntimeError, match="unexpected"),
    ):
        instance.get_tables_using_old_parser("SELECT 1")
