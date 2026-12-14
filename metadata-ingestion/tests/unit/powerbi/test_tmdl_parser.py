from typing import List, Union

import pytest

from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    FieldModelProperties,
    RefreshPolicy,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.fabric_resolver import (
    DefinitionPart,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.tmdl_parser import (
    ParsedColumn,
    ParsedMeasure,
    ParsedTable,
    dax_table_references,
    parse_relationships,
    parse_roles,
    parse_semantic_model,
    parse_shared_expressions,
    parse_table,
)

IMPORT_TABLE = """/// One row per policy.
table Policies
\tlineageTag: 0000000f-1111-4222-8333-00000000000f

\t/// Surrogate key.
\tcolumn PolicyId
\t\tdataType: int64
\t\tisHidden
\t\tisKey
\t\tsummarizeBy: none
\t\tsourceColumn: POLICY_ID

\tcolumn EffectiveDate
\t\tdataType: dateTime
\t\tformatString: yyyy-MM-dd
\t\tsourceColumn: EFFECTIVE_DATE

\tcolumn PremiumBand = IF('Policies'[WrittenPremium] >= 5000, "High", "Low")
\t\tdataType: string
\t\ttype: calculated

\tcolumn PolicyState = RELATED('Claims'[State]) // 'Comment'[Ignored]
\t\tdataType: string

\tcolumn LegacyBand
\t\tdataType: string
\t\ttype: calculated

\tmeasure 'Loss Ratio' =
\t\t\tVAR Losses = SUM('Claims'[PaidAmount])
\t\t\tRETURN DIVIDE(Losses, [Total Premium], 0)
\t\tformatString: 0.0%

\tpartition Policies = m
\t\tmode: import
\t\tsource =
\t\t\t\tlet
\t\t\t\t    Source = Snowflake.Databases("my-account.snowflakecomputing.com","WH"),
\t\t\t\t    Tbl = Source{[Name="POLICIES",Kind="Table"]}[Data]
\t\t\t\tin
\t\t\t\t    Tbl

\tannotation PBI_ResultType = Table
"""

CALCULATED_TABLE = """table 'Claims By State'

\tcolumn State
\t\tdataType: string
\t\tisNameInferred
\t\tsourceColumn: [State]

\tpartition 'Claims By State' = calculated
\t\tmode: import
\t\tsource = SELECTCOLUMNS(SUMMARIZE('Policies', 'Policies'[State]), "State", 'Policies'[State], "N", CALCULATE(COUNTROWS('Claims')))
"""

DIRECTLAKE_TABLE = """table claims
\tsourceLineageTag: [dbo].[claims]

\tcolumn claim_id
\t\tdataType: int64
\t\tsourceColumn: claim_id

\tpartition claims = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: claims
\t\t\tschemaName: dbo
\t\t\texpressionSource: DatabaseQuery
"""

QUERY_TABLE = """table Dates

\tcolumn Date
\t\tdataType: dateTime
\t\tsourceColumn: FullDate

\tpartition Dates = query
\t\tdataView: full
\t\tsource
\t\t\tquery =
\t\t\t\tSELECT [Dates].*
\t\t\t\tFROM [Dates]
\t\t\tdataSource: 00000012-1111-4222-8333-000000000012
"""

RELATIONSHIPS = """relationship 00000011-1111-4222-8333-000000000011
\tfromColumn: Claims.PolicyId
\ttoColumn: Policies.PolicyId

relationship 00000016-1111-4222-8333-000000000016
\tisActive: false
\tfromColumn: Policies.EffectiveDate
\ttoColumn: 'Claims By State'.State

relationship broken
\tfromColumn: NoDot
\ttoColumn: Policies.PolicyId
"""

EXPRESSIONS = """expression DatabaseQuery =
\t\tlet
\t\t    database = Sql.Database("my-endpoint.datawarehouse.fabric.microsoft.com", "6F2E7D8C-9B0A-4C1D-8E2F-3A4B5C6D7E8F")
\t\tin
\t\t    database
\tlineageTag: 00000010-1111-4222-8333-000000000010

expression Param = "value" meta [IsParameterQuery=true]
"""


def test_parse_import_table_columns_measures_and_m_partition() -> None:
    table = parse_table(IMPORT_TABLE)
    assert table is not None
    assert table.name == "Policies"
    assert table.description == "One row per policy."

    columns = {c.name: c for c in table.columns}
    assert set(columns) == {
        "PolicyId",
        "EffectiveDate",
        "PremiumBand",
        "PolicyState",
        "LegacyBand",
    }
    assert columns["PolicyId"].data_type == "Int64"
    assert columns["PolicyId"].source_column == "POLICY_ID"
    assert columns["PolicyId"].is_hidden
    assert not columns["PolicyId"].is_calculated
    assert columns["PolicyId"].references == []
    assert columns["PolicyId"].description == "Surrogate key."
    assert columns["EffectiveDate"].data_type == "DateTime"
    assert not columns["EffectiveDate"].is_hidden
    assert columns["PremiumBand"].expression is not None
    assert columns["PremiumBand"].expression.startswith("IF('Policies'[WrittenPremium]")
    assert columns["PremiumBand"].is_calculated
    assert [(r.table, r.field) for r in columns["PremiumBand"].references] == [
        ("Policies", "WrittenPremium")
    ]
    # `column X = <DAX>` is calculated even without `type: calculated`, and a
    # DAX comment contributes no reference.
    assert columns["PolicyState"].is_calculated
    assert [(r.table, r.field) for r in columns["PolicyState"].references] == [
        ("Claims", "State")
    ]
    # `type: calculated` alone marks the column; there is no DAX to read.
    assert columns["LegacyBand"].is_calculated
    assert columns["LegacyBand"].expression is None
    assert columns["LegacyBand"].references == []

    assert len(table.measures) == 1
    measure = table.measures[0]
    assert measure.name == "Loss Ratio"
    assert measure.expression.splitlines() == [
        "VAR Losses = SUM('Claims'[PaidAmount])",
        "RETURN DIVIDE(Losses, [Total Premium], 0)",
    ]
    assert [(r.table, r.field) for r in measure.references] == [
        ("Claims", "PaidAmount"),
        (None, "Total Premium"),
    ]

    assert table.partition is not None
    assert table.partition.kind == "m"
    assert table.partition.mode == "import"
    assert table.partition.source is not None
    assert table.partition.source.startswith("let\n")
    assert 'Snowflake.Databases("my-account.snowflakecomputing.com"' in (
        table.partition.source
    )
    assert table.partition.source.rstrip().endswith("Tbl")


def test_parse_calculated_table_and_dax_table_references() -> None:
    table = parse_table(CALCULATED_TABLE)
    assert table is not None
    assert table.partition is not None
    assert table.partition.kind == "calculated"
    assert table.partition.source is not None
    assert table.partition.source.startswith("SELECTCOLUMNS(")
    assert dax_table_references(table.partition.source) == ["Policies", "Claims"]


def test_parse_directlake_entity_partition() -> None:
    table = parse_table(DIRECTLAKE_TABLE)
    assert table is not None
    partition = table.partition
    assert partition is not None
    assert partition.kind == "entity"
    assert partition.mode == "directLake"
    assert partition.entity_name == "claims"
    assert partition.schema_name == "dbo"
    assert partition.expression_source == "DatabaseQuery"
    assert partition.source is None


def test_parse_directlake_partition_unquotes_quoted_values() -> None:
    quoted = (
        DIRECTLAKE_TABLE.replace("entityName: claims", "entityName: 'claim lines'")
        .replace("schemaName: dbo", 'schemaName: "sales ops"')
        .replace("expressionSource: DatabaseQuery", "expressionSource: 'Lake''s Query'")
    )
    table = parse_table(quoted)
    assert table is not None and table.partition is not None
    assert table.partition.entity_name == "claim lines"
    assert table.partition.schema_name == "sales ops"
    assert table.partition.expression_source == "Lake's Query"


def test_parse_directlake_entity_name_with_spaces_is_unquoted() -> None:
    table = parse_table(
        "table 'Claim Events'\n"
        "\n"
        "\tpartition 'Claim Events' = entity\n"
        "\t\tmode: directLake\n"
        "\t\tsource\n"
        "\t\t\tentityName: 'claim events'\n"
        "\t\t\tschemaName: dbo\n"
        "\t\t\texpressionSource: DatabaseQuery\n"
    )
    assert table is not None
    assert table.partition is not None
    assert table.partition.entity_name == "claim events"
    assert table.partition.schema_name == "dbo"


def test_parse_column_unquotes_source_column() -> None:
    # A composite model mirrors source columns by `sourceColumn`; TMDL quotes
    # a value with spaces, and the match needs the bare source column name.
    table = parse_table(
        "table Policies\n"
        "\n"
        "\tcolumn 'Policy Holder'\n"
        "\t\tdataType: string\n"
        "\t\tsourceColumn: 'Policy Holder'\n"
        "\n"
        "\tcolumn State\n"
        "\t\tdataType: string\n"
        "\t\tsourceColumn: STATE_CODE\n"
    )
    assert table is not None
    assert [c.source_column for c in table.columns] == ["Policy Holder", "STATE_CODE"]


def test_parse_entity_partition_unquotes_expression_source() -> None:
    # A composite model's remote table names a shared expression with spaces,
    # which TMDL quotes; the lookup into shared_expressions needs the bare name.
    table = parse_table(
        "table Policies\n"
        "\n"
        "\tcolumn PolicyId\n"
        "\t\tdataType: int64\n"
        "\n"
        "\tpartition Policies = entity\n"
        "\t\tmode: directQuery\n"
        "\t\tsource\n"
        "\t\t\tentityName: Policies\n"
        "\t\t\texpressionSource: 'DirectQuery to AS - Insurance Model'\n"
    )
    assert table is not None
    assert table.partition is not None
    assert table.partition.mode == "directQuery"
    assert table.partition.entity_name == "Policies"
    assert table.partition.expression_source == "DirectQuery to AS - Insurance Model"


def test_parse_column_unquotes_quoted_source_column() -> None:
    table = parse_table(
        IMPORT_TABLE.replace("sourceColumn: POLICY_ID", "sourceColumn: 'Policy ID'")
    )
    assert table is not None
    columns = {c.name: c for c in table.columns}
    assert columns["PolicyId"].source_column == "Policy ID"


def test_parse_query_partition_keeps_sql_and_following_properties() -> None:
    table = parse_table(QUERY_TABLE)
    assert table is not None
    assert table.partition is not None
    assert table.partition.kind == "query"
    assert table.partition.source == "SELECT [Dates].*\nFROM [Dates]"
    assert [c.name for c in table.columns] == ["Date"]


def test_parse_relationships_including_inactive_and_quoted_tables() -> None:
    relationships = parse_relationships(RELATIONSHIPS)
    assert [
        (r.from_table, r.from_column, r.to_table, r.to_column, r.is_active)
        for r in relationships
    ] == [
        ("Claims", "PolicyId", "Policies", "PolicyId", True),
        ("Policies", "EffectiveDate", "Claims By State", "State", False),
    ]


def test_parse_relationships_unquotes_column_names() -> None:
    # TMDL quotes any identifier with a space; both sides of the reference
    # must come back as the bare schema field name.
    skipped: List[str] = []
    relationships = parse_relationships(
        "relationship r1\n"
        "\tfromColumn: Claims.'Paid Amount'\n"
        "\ttoColumn: 'Claims By State'.'Loss Ratio'\n"
        "\n"
        "relationship broken\n"
        "\tfromColumn: NoDot\n"
        "\ttoColumn: Policies.PolicyId\n",
        skipped,
    )
    assert [(r.from_column, r.to_table, r.to_column) for r in relationships] == [
        ("Paid Amount", "Claims By State", "Loss Ratio")
    ]
    assert skipped == ["broken"]


def test_parse_shared_expressions_extracts_sql_endpoint() -> None:
    expressions = parse_shared_expressions(EXPRESSIONS)
    assert set(expressions) == {"DatabaseQuery", "Param"}
    assert expressions["DatabaseQuery"].sql_endpoint_id == (
        "6F2E7D8C-9B0A-4C1D-8E2F-3A4B5C6D7E8F"
    )
    assert expressions["DatabaseQuery"].sql_endpoint_server == (
        "my-endpoint.datawarehouse.fabric.microsoft.com"
    )
    assert expressions["Param"].sql_endpoint_id is None


def test_parse_semantic_model_isolates_bad_parts() -> None:
    model = parse_semantic_model(
        [
            DefinitionPart("definition.pbism", "{}"),
            DefinitionPart("definition/tables/Policies.tmdl", IMPORT_TABLE),
            DefinitionPart("definition/tables/Empty.tmdl", "annotation Only = 1\n"),
            DefinitionPart("definition/relationships.tmdl", RELATIONSHIPS),
            DefinitionPart("definition/expressions.tmdl", EXPRESSIONS),
        ]
    )
    assert [t.name for t in model.tables] == ["Policies"]
    assert model.failed_parts == ["definition/tables/Empty.tmdl"]
    assert len(model.relationships) == 2
    assert "DatabaseQuery" in model.shared_expressions


def test_unreadable_object_line_marks_the_table_part_incomplete() -> None:
    # An unquoted name with a space is not valid TMDL; the column it opens is
    # lost, so the part is reported. Lines the connector does not read
    # (annotations, changedProperty, extended properties) are not.
    table = (
        IMPORT_TABLE
        + "\tcolumn Broken Name\n\t\tdataType: string\n"
        + "\tchangedProperty = Name\n"
        + "\tannotation PBI_ResultType = Table\n"
        + "\textendedProperty ParserVersion = 1\n"
    )
    model = parse_semantic_model(
        [
            DefinitionPart("definition/tables/Policies.tmdl", table),
            DefinitionPart(
                "definition/tables/Clean.tmdl",
                IMPORT_TABLE.replace("table Policies", "table Clean")
                + "\tchangedProperty = Name\n\tannotation PBI_ResultType = Table\n",
            ),
        ]
    )
    assert [t.name for t in model.tables] == ["Policies", "Clean"]
    assert model.incomplete_parts == ["definition/tables/Policies.tmdl"]


PROPERTIES_TABLE = """table Claims

\tcolumn ClaimId
\t\tdataType: int64
\t\tisHidden
\t\tisKey
\t\tisNullable: false
\t\tsummarizeBy: none
\t\tsourceColumn: CLAIM_ID

\tcolumn State
\t\tdataType: string
\t\tdataCategory: StateOrProvince
\t\tsortByColumn: 'State Order'
\t\tsourceColumn: STATE

\tcolumn PaidAmount
\t\tdataType: double
\t\tformatString: $#,##0.00
\t\tdisplayFolder: 'Claim Financials'
\t\tsummarizeBy: sum
\t\tsourceColumn: PAID_AMOUNT

\tcolumn Notes
\t\tdataType: string
\t\tisNullable
\t\tsourceColumn: NOTES

\tmeasure 'Loss Ratio' =
\t\t\tVAR Losses = [Paid]
\t\t\tRETURN DIVIDE(Losses, [Premium], 0)
\t\tformatString: 0.0%
\t\tdisplayFolder: Ratios

\t\tkpi
\t\t\tstatusGraphic: Traffic Light - Single
\t\t\tstatusExpression =
\t\t\t\t\tIF([Loss Ratio] < 0.6, 1, -1)

\tmeasure Paid = SUM('Claims'[PaidAmount])
\t\tisHidden

\trefreshPolicy
\t\tpolicyType: basic
\t\trollingWindowGranularity: year
\t\trollingWindowPeriods: 3
\t\tincrementalGranularity: month
\t\tincrementalPeriods: 12
\t\tsourceExpression =
\t\t\t\tlet
\t\t\t\t    Source = Sql.Database("server", "db")
\t\t\t\tin
\t\t\t\t    Source

\tpartition Claims-2023 = m
\t\tmode: directQuery
\t\tsource =
\t\t\t\tlet
\t\t\t\t    Source = Sql.Database("server", "db")
\t\t\t\tin
\t\t\t\t    Source

\tpartition Claims-2024 = m
\t\tmode: directQuery
\t\tsource = Sql.Database("server", "db")
"""

ROLE = """role 'Regional Managers'
\tmodelPermission: read

\ttablePermission Policies = 'Policies'[State] = "CA"

\ttablePermission 'Claims By State' =
\t\t\t'Claims By State'[State] IN { "CA", "OR" }

\tmember 'regional-managers@example.com'
\t\tmemberId: 00000000-0000-4000-8000-00000000001b
\t\tidentityProvider: AzureAD
\t\tmemberType: group

\tannotation PBI_Id = 0000001c-1111-4222-8333-00000000001c
"""


def _table(text: str) -> ParsedTable:
    table = parse_table(text)
    assert table is not None
    return table


def _properties(table: ParsedTable, name: str) -> FieldModelProperties:
    fields: List[Union[ParsedColumn, ParsedMeasure]] = [
        *table.columns,
        *table.measures,
    ]
    properties = {f.name: f.model_properties for f in fields}[name]
    assert properties is not None
    return properties


def test_parse_column_and_measure_properties() -> None:
    table = _table(PROPERTIES_TABLE)
    columns = {c.name: c for c in table.columns}
    assert columns["ClaimId"].is_hidden
    claim_id = _properties(table, "ClaimId")
    assert claim_id.is_key
    assert claim_id.is_nullable is False
    assert claim_id.summarize_by == "none"
    assert claim_id.format_string is None
    state = _properties(table, "State")
    assert state.data_category == "StateOrProvince"
    # Fabric quotes text values with spaces; they are stored unquoted.
    assert state.sort_by_column == "State Order"
    assert not state.is_key
    # Absent isNullable stays unknown rather than defaulting either way.
    assert state.is_nullable is None
    paid = _properties(table, "PaidAmount")
    assert paid.format_string == "$#,##0.00"
    assert paid.display_folder == "Claim Financials"
    assert paid.summarize_by == "sum"
    assert _properties(table, "Notes").is_nullable is True

    measures = {m.name: m for m in table.measures}
    loss_ratio = _properties(table, "Loss Ratio")
    assert loss_ratio.format_string == "0.0%"
    assert loss_ratio.display_folder == "Ratios"
    assert loss_ratio.has_kpi
    assert not measures["Loss Ratio"].is_hidden
    # The kpi block does not leak into the measure's expression.
    assert measures["Loss Ratio"].expression.splitlines() == [
        "VAR Losses = [Paid]",
        "RETURN DIVIDE(Losses, [Premium], 0)",
    ]
    assert measures["Paid"].is_hidden
    assert not _properties(table, "Paid").has_kpi
    assert _properties(table, "Paid").format_string is None


@pytest.mark.parametrize(
    "flag_lines",
    [
        pytest.param("\t\tisHidden\n\t\tisKey\n", id="bare"),
        pytest.param("\t\tisHidden: true\n\t\tisKey: true\n", id="explicit_true"),
    ],
)
def test_boolean_flags_accept_bare_and_explicit_forms(flag_lines: str) -> None:
    table = _table(
        "table T\n\n\tcolumn Id\n\t\tdataType: int64\n"
        + flag_lines
        + "\n\tmeasure M = 1\n\t\tisHidden: true\n"
    )
    assert table.columns[0].is_hidden
    assert _properties(table, "Id").is_key
    assert table.measures[0].is_hidden

    explicit_false = _table(
        "table T\n\n\tcolumn Id\n\t\tdataType: int64\n\t\tisHidden: false\n"
    )
    assert not explicit_false.columns[0].is_hidden


def test_parse_refresh_policy_and_partition_count() -> None:
    table = _table(PROPERTIES_TABLE)
    assert table.partition_count == 2
    assert table.partition is not None
    assert table.partition.mode == "directQuery"
    assert table.partition_modes == ["directQuery"]
    assert table.refresh_policy == RefreshPolicy(
        rolling_window_granularity="year",
        rolling_window_periods="3",
        incremental_granularity="month",
        incremental_periods="12",
    )

    plain = _table(IMPORT_TABLE)
    assert plain.refresh_policy is None
    assert plain.partition_count == 1


def test_parse_roles_keeps_filters_and_never_members() -> None:
    roles = parse_roles(ROLE)
    assert len(roles) == 1
    role = roles[0]
    assert role.name == "Regional Managers"
    assert role.table_permissions == {
        "Policies": "'Policies'[State] = \"CA\"",
        "Claims By State": '\'Claims By State\'[State] IN { "CA", "OR" }',
    }
    assert "regional-managers" not in repr(role)
    assert "00000000-0000-4000-8000-00000000001b" not in repr(role)


def test_parse_members_only_role_has_no_filters() -> None:
    roles = parse_roles(
        "role Everyone\n"
        "\tmodelPermission: read\n\n"
        "\tmember 'everyone@example.com'\n"
        "\t\tidentityProvider: AzureAD\n"
    )
    assert [(r.name, r.table_permissions) for r in roles] == [("Everyone", {})]
    assert "everyone@" not in repr(roles)


def test_parse_roles_reads_filter_expression_property_and_flags_malformed() -> None:
    malformed: List[str] = []
    roles = parse_roles(
        "role Sales\n"
        "\tmodelPermission: read\n\n"
        "\ttablePermission Policies\n"
        "\t\tfilterExpression = 'Policies'[State] = \"CA\"\n\n"
        "\ttablePermission Claims\n"
        "\t\tcolumnPermission PaidAmount\n"
        "\t\t\tmetadataPermission: none\n\n"
        "\ttablePermission\n",
        malformed,
    )
    # A permission with only column-level security has no filter to keep.
    assert [(r.name, r.table_permissions) for r in roles] == [
        ("Sales", {"Policies": "'Policies'[State] = \"CA\""})
    ]
    assert malformed == ["Sales"]
    model = parse_semantic_model(
        [
            DefinitionPart(
                "definition/roles/Sales.tmdl", "role Sales\n\ttablePermission\n"
            )
        ]
    )
    # The part is reported, and the roles that did parse are kept.
    assert model.failed_roles == ["definition/roles/Sales.tmdl"]
    assert [r.name for r in model.roles] == ["Sales"]


def test_parse_roles_unquotes_filter_expression_property_value() -> None:
    # Fabric quotes a text property value that holds spaces or quotes, and
    # doubles the quotes inside it.
    roles = parse_roles(
        "role Sales\n"
        "\ttablePermission Policies\n"
        '\t\tfilterExpression: "\'Policies\'[State] = ""CA"""\n'
    )
    assert roles[0].table_permissions == {"Policies": "'Policies'[State] = \"CA\""}


def test_parse_semantic_model_isolates_malformed_role_parts() -> None:
    model = parse_semantic_model(
        [
            DefinitionPart("definition/tables/Policies.tmdl", IMPORT_TABLE),
            DefinitionPart("definition/roles/Regional Managers.tmdl", ROLE),
            DefinitionPart("definition/roles/Broken.tmdl", "annotation Only = 1\n"),
        ]
    )
    assert [t.name for t in model.tables] == ["Policies"]
    assert [r.name for r in model.roles] == ["Regional Managers"]
    assert model.failed_roles == ["definition/roles/Broken.tmdl"]
    # A broken role is not a broken table part.
    assert model.failed_parts == []
