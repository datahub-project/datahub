from typing import List, Optional, Tuple

from datahub.ingestion.source.powerbi.rest_api_wrapper.dax_parser import (
    extract_dax_references,
    strip_comments_and_strings,
)


def _fields(expression: str) -> List[Tuple[Optional[str], str]]:
    return [(r.table, r.field) for r in extract_dax_references(expression).fields]


def _tables(expression: str) -> List[str]:
    return extract_dax_references(expression).tables


def test_qualified_bare_and_measure_references() -> None:
    expression = (
        "DIVIDE(SUM('Claims'[PaidAmount]), Policies[WrittenPremium]) + [Total Premium]"
    )
    assert _fields(expression) == [
        ("Claims", "PaidAmount"),
        ("Policies", "WrittenPremium"),
        (None, "Total Premium"),
    ]
    assert _tables(expression) == ["Claims", "Policies"]


def test_quoted_table_with_spaces_and_escaped_quote() -> None:
    expression = "SUM('Insurance KPIs'[Value]) + COUNTROWS('O''Brien Claims')"
    assert _fields(expression) == [("Insurance KPIs", "Value")]
    assert _tables(expression) == ["Insurance KPIs", "O'Brien Claims"]


def test_references_are_distinct_and_in_order_of_appearance() -> None:
    expression = "'A'[x] + 'B'[y] + 'A'[x] + COUNTROWS('B') + COUNTROWS('C')"
    assert _fields(expression) == [("A", "x"), ("B", "y")]
    assert _tables(expression) == ["A", "B", "C"]


def test_keyword_before_bare_measure_is_not_a_table() -> None:
    expression = "VAR Losses = [Total Paid Losses]\nRETURN [Loss Ratio]"
    assert _fields(expression) == [
        (None, "Total Paid Losses"),
        (None, "Loss Ratio"),
    ]
    assert _tables(expression) == []


def test_row_context_variables_are_not_fields() -> None:
    expression = "ADDCOLUMNS(SUMMARIZE('Policies', 'Policies'[State]), \"@Count\", 1)"
    assert _fields(expression) == [("Policies", "State")]
    assert _tables(expression) == ["Policies"]


def test_table_arguments_of_table_functions() -> None:
    expression = (
        "RELATED(Policies[State]) + COUNTROWS(RELATEDTABLE(Claims)) "
        "+ COUNTROWS(FILTER(Policies, Policies[State] = 1)) "
        "+ LOOKUPVALUE(Rates[Rate], Rates[State], [State]) "
        "+ COUNTROWS(CALCULATETABLE(VALUES(Regions))) + COUNTROWS(ALL(Dates))"
    )
    assert _tables(expression) == [
        "Policies",
        "Claims",
        "Rates",
        "Regions",
        "Dates",
    ]
    assert (None, "State") in _fields(expression)


def test_comments_and_string_literals_are_ignored() -> None:
    expression = """
        // 'Ghost'[Comment] is not a reference
        -- Neither is Other[Field]
        /* nor
           'Multi'[Line] */
        SUM('Claims'[PaidAmount]) + CALCULATE(COUNTROWS('Claims'), 'Claims'[Status] = "Open[Bracket]")
        + IF([Flag] = "it's 'quoted'", 1, 0) + "" & "a""b" & 'Real'[Col]
    """
    assert _fields(expression) == [
        ("Claims", "PaidAmount"),
        ("Claims", "Status"),
        (None, "Flag"),
        ("Real", "Col"),
    ]
    assert _tables(expression) == ["Claims", "Real"]


def test_strip_keeps_code_outside_comments_and_strings() -> None:
    assert strip_comments_and_strings('a // c\n"x""y" + b /* d */ -- e\nf').split() == [
        "a",
        "+",
        "b",
        "f",
    ]


def test_quoted_identifiers_survive_the_stripper() -> None:
    expression = (
        "'My \"Quoted\" Table'[Col] + 'Sales // Returns'[Amount] "
        '+ "a""[x]" + MYFUNC(Policies)'
    )
    assert _fields(expression) == [
        ('My "Quoted" Table', "Col"),
        ("Sales // Returns", "Amount"),
    ]
    # MYFUNC is not a known table function, so its bare argument is not a table.
    assert _tables(expression) == ['My "Quoted" Table', "Sales // Returns"]


def test_apostrophe_in_bracketed_name_does_not_open_a_quoted_table() -> None:
    expression = "CALCULATE([Bob's Total], 'Sales'[x]) + COUNTROWS('Claims')"
    assert _fields(expression) == [(None, "Bob's Total"), ("Sales", "x")]
    assert _tables(expression) == ["Sales", "Claims"]


def test_row_context_iterators_are_flagged() -> None:
    assert not extract_dax_references(
        "[Premium] * 2 + RELATED(Policies[State])"
    ).has_row_context_iterators
    iterated = extract_dax_references("SUMX(RELATEDTABLE(Policies), [Premium])")
    assert iterated.has_row_context_iterators
    assert iterated.tables == ["Policies"]
    assert _fields("SUMX(RELATEDTABLE(Policies), [Premium])") == [(None, "Premium")]
    # A comment or string naming an iterator does not count.
    assert not extract_dax_references(
        '[A] // SUMX(...)\n+ "FILTER("'
    ).has_row_context_iterators


def test_iterator_scope_is_tracked_per_reference() -> None:
    references = extract_dax_references(
        "IF([Status] = 1, SUMX(RELATEDTABLE('Policy (EU)'), [Premium]))"
        " + FILTER(Claims, [Paid] > 0) + [Paid]"
    )
    assert references.has_row_context_iterators
    assert [(r.field, r.in_row_context) for r in references.fields] == [
        ("Status", False),
        ("Premium", True),
        # Also read outside the FILTER, so it is this table's column.
        ("Paid", False),
    ]


def test_aggregation_iterators_open_row_context() -> None:
    for function in ("CONCATENATEX", "MEDIANX", "PERCENTILEX.INC", "STDEVX.P"):
        references = extract_dax_references(f"{function}(Claims, [Paid])")
        assert references.has_row_context_iterators, function
        assert references.tables == ["Claims"], function
        assert [(r.field, r.in_row_context) for r in references.fields] == [
            ("Paid", True)
        ], function


def test_tables_are_in_source_order_and_case_insensitive() -> None:
    # A bare table argument before a field-qualified table keeps its place.
    assert _tables("COUNTROWS(Claims) + SUM('Policies'[Premium])") == [
        "Claims",
        "Policies",
    ]
    # One table spelled two ways is one dependency, under its first spelling.
    assert _tables("COUNTROWS(Claims) + SUM('claims'[Paid])") == ["Claims"]


def test_calculatetable_filter_is_not_row_context() -> None:
    # CALCULATETABLE only changes the filter context: a bare column in its
    # filter is still a column of the table that owns the expression.
    references = extract_dax_references(
        'COUNTROWS(CALCULATETABLE(Claims, [Status] = "Open"))'
    )
    assert not references.has_row_context_iterators
    assert [(r.field, r.in_row_context) for r in references.fields] == [
        ("Status", False)
    ]
    assert references.tables == ["Claims"]


def test_topn_table_is_its_second_argument() -> None:
    assert _tables("TOPN(10, Claims, Claims[PaidAmount])") == ["Claims"]
    assert _tables("COUNTROWS(TOPN(N, Policies)) + COUNTROWS(Claims)") == [
        "Policies",
        "Claims",
    ]


def test_escaped_bracket_in_field_name() -> None:
    expression = "SUM('Claims'[Paid]]Amount]) + [Foo]]Bar]"
    assert _fields(expression) == [("Claims", "Paid]Amount"), (None, "Foo]Bar")]
    assert _tables(expression) == ["Claims"]


def test_set_functions_take_every_bare_table_argument() -> None:
    assert _tables("UNION(Policies, Archive)") == ["Policies", "Archive"]
    assert _tables(
        "CROSSJOIN(Policies, FILTER(Claims, Claims[Paid] > 0), 'Region List')"
    ) == ["Policies", "Claims", "Region List"]
    # A VAR argument is not a model table; the table the VAR holds is.
    assert _tables("VAR Recent = Claims\nRETURN EXCEPT(Recent, Archive)") == [
        "Claims",
        "Archive",
    ]


def test_generate_takes_both_tables() -> None:
    assert _tables("GENERATE(Policies, Claims)") == ["Policies", "Claims"]
    assert _tables("GENERATEALL(Policies, RELATEDTABLE(Claims))") == [
        "Policies",
        "Claims",
    ]
    assert extract_dax_references(
        "GENERATEALL(Policies, Claims)"
    ).has_row_context_iterators


def test_bare_table_name_as_the_whole_value() -> None:
    assert _tables("Policies") == ["Policies"]
    assert _tables("VAR Base = Policies\nRETURN Base") == ["Policies"]
    assert _tables("VAR Base = Policies\nVAR Other = Base\nRETURN Other") == [
        "Policies"
    ]
    assert _tables("VAR n = 10 RETURN Claims") == ["Claims"]
    # Arithmetic on a bare name, a boolean literal and a variable are not tables.
    assert _tables("VAR x = Amount * 2 RETURN x") == []
    assert _tables("VAR f = TRUE RETURN f") == []
    assert _tables("TRUE") == []


def test_variables_are_not_tables() -> None:
    expression = (
        "VAR Open = FILTER('Claims', 'Claims'[Status] = 1)\n"
        "VAR Big = TOPN(10, Open)\n"
        "RETURN COUNTROWS(Big) + COUNTROWS(FILTER(open, TRUE()))"
    )
    assert _tables(expression) == ["Claims"]


def test_empty_expression() -> None:
    assert extract_dax_references(None).fields == []
    assert extract_dax_references("").tables == []
