"""SQLMesh model names that use SQLMesh variables (e.g. an external model named
``my_db.@{schema}.@{table}``): SQLMesh keeps the name as written but records
the rendered table in its dependents' depends_on."""

import json
from pathlib import Path
from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.sqlmesh.name_variables import (
    NameVariableIssue,
    normalize_table_name,
    render_model_key,
    value_references_variable,
)
from datahub.ingestion.source.sqlmesh.sqlmesh_source import SqlmeshSource
from datahub.metadata.schema_classes import UpstreamLineageClass
from tests.unit.sqlmesh.test_sqlmesh_source import (
    _make_mock_context,
    _make_mock_model,
    _make_source,
)

EXTERNAL_URN = "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,main.my_schema.events,PROD)"


def _model(
    name: str, depends_on: Optional[set] = None, kind: str = "FULL"
) -> MagicMock:
    model = _make_mock_model(name, depends_on=depends_on, kind_name=kind)
    model.gateway = None
    model.dialect = "duckdb"
    model.default_catalog = "main"
    model.fqn = name
    return model


def _run(
    models: Dict[str, MagicMock],
    variables: Dict[object, object],
    gateway_variables: Optional[Dict[str, object]] = None,
    config: Optional[dict] = None,
) -> tuple:
    source = _make_source(config)
    ctx = _make_mock_context(models, {})
    ctx.selected_gateway = "local"
    ctx.default_catalog = "main"
    ctx.config.variables = variables
    ctx.config.model_defaults.dialect = "duckdb"
    ctx.config.get_gateway.return_value = MagicMock(variables=gateway_variables or {})
    ctx.configs = {"/repo": ctx.config}
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=ctx,
    ):
        workunits: List[MetadataWorkUnit] = list(source._ingest_project())
    return source, workunits


def _repro(dependency: str = '"main"."my_schema"."events"') -> Dict[str, MagicMock]:
    return {
        '"main"."@{src_schema}"."@{src_table}"': _model(
            "main.@{src_schema}.@{src_table}", kind="EXTERNAL"
        ),
        '"main"."analytics"."orders"': _model(
            "main.analytics.orders", depends_on={dependency}
        ),
    }


def _sqlmesh_urns(workunits: List[MetadataWorkUnit]) -> set:
    return {wu.get_urn() for wu in workunits if "dataPlatform:sqlmesh" in wu.get_urn()}


def _orders_upstreams(workunits: List[MetadataWorkUnit]) -> List[str]:
    return [
        upstream.dataset
        for wu in workunits
        if "analytics.orders" in wu.get_urn()
        and "dataPlatform:sqlmesh" in wu.get_urn()
        and isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        for upstream in wu.metadata.aspect.upstreams  # type: ignore[union-attr]
    ]


_NAME_TITLES = {issue.value for issue in NameVariableIssue}


def _titles(source: SqlmeshSource) -> List[Optional[str]]:
    """Name-variable warnings (others, e.g. column lineage needing the sqlmesh
    package, aren't under test here)."""
    return [w.title for w in source.report.warnings if w.title in _NAME_TITLES]


@pytest.mark.parametrize(
    "dependency",
    [
        pytest.param('"main"."my_schema"."events"', id="as_sqlmesh_records_it"),
        pytest.param("my_schema.EVENTS", id="other_spelling"),
    ],
)
def test_external_model_and_dependent_meet_on_rendered_urn(dependency: str) -> None:
    source, workunits = _run(
        _repro(dependency), {"src_schema": "my_schema", "src_table": "events"}
    )

    assert EXTERNAL_URN in _sqlmesh_urns(workunits)
    assert not any("@" in urn for urn in _sqlmesh_urns(workunits))
    assert _orders_upstreams(workunits) == [EXTERNAL_URN]
    assert _titles(source) == []


def test_gateway_variables_override_root_ones() -> None:
    _, workunits = _run(
        _repro(),
        {"src_schema": "root_schema", "src_table": "events"},
        gateway_variables={"src_schema": "my_schema"},
    )
    assert _orders_upstreams(workunits) == [EXTERNAL_URN]


@pytest.mark.parametrize(
    "name, variables, dialect, expected",
    [
        # Expected keys are what sqlmesh 0.236.1 records in depends_on.
        ("db.@{s}.@T", {"S": "raw", "t": "events"}, "duckdb", '"db"."raw"."events"'),
        ("db.raw.a@@b", {}, "duckdb", '"db"."raw"."a@b"'),
        # A value's '@@' is unescaped too: depends_on holds "x@y".
        ("db.raw.@{t}", {"t": "x@@y"}, "duckdb", '"db"."raw"."x@y"'),
        ("db.@{gateway}.t", {"gateway": "local"}, "duckdb", '"db"."local"."t"'),
        ("raw.@{t}", {"t": 3}, "duckdb", '"main"."raw"."3"'),
        ("db.raw.@{t}", {"t": True}, "duckdb", '"db"."raw"."true"'),
        ("db.raw.@{t}", {"t": "two words"}, "duckdb", '"db"."raw"."two words"'),
        ('db."my.schema".@{t}', {"t": "e"}, "duckdb", '"db"."my.schema"."e"'),
        ("db.raw.@{t}", {"t": "events"}, "snowflake", '"DB"."RAW"."EVENTS"'),
        ("`proj.ds.@{t}`", {"t": "events"}, "bigquery", '"proj"."ds"."events"'),
        ("[my.db].dbo.@{t}", {"t": "events"}, "tsql", '"my.db"."dbo"."events"'),
    ],
)
def test_render_model_key_matches_sqlmesh(
    name: str, variables: Dict[object, object], dialect: str, expected: str
) -> None:
    assert render_model_key(name, variables, "main", dialect) == expected


def test_placeholder_text_in_a_name_stays_literal() -> None:
    assert (
        render_model_key(
            "db.__datahub_sqlmesh_var_0__.@{t}", {"t": "events"}, "main", "duckdb"
        )
        == '"db"."__datahub_sqlmesh_var_0__"."events"'
    )


@pytest.mark.parametrize(
    "variables, title",
    [
        pytest.param({}, "Unresolved SQLMesh variable in a model name", id="undefined"),
        *[
            pytest.param(
                {"src_table": value},
                "SQLMesh variable in a model name has no usable value",
                id=case,
            )
            for case, value in [
                ("empty", ""),
                ("null", None),
                ("list", ["a"]),
                ("mapping", {"a": 1}),
                ("dot", "a.b"),
                ("float", 1.5),
                ("quote", "o'brien"),
                ("edge_whitespace", "events\n"),
            ]
        ],
    ],
)
def test_unresolved_variable_keeps_name_and_warns_once(
    variables: Dict[object, object], title: str
) -> None:
    models = _repro()
    models['"main"."@{src_schema}"."other_@{src_table}"'] = _model(
        "main.@{src_schema}.other_@{src_table}", kind="EXTERNAL"
    )
    source, workunits = _run(models, {"src_schema": "my_schema", **variables})

    assert any("@{src_table}" in urn for urn in _sqlmesh_urns(workunits))
    assert _titles(source) == [title]


def test_unresolved_model_excluded_by_pattern_still_warns() -> None:
    # A pattern written for the rendered name drops the unrendered model; the
    # warning must still say why.
    source, workunits = _run(
        _repro(),
        {"src_schema": "my_schema"},
        config={"model_name_pattern": {"allow": [r"main\.my_schema\..*", r".*orders"]}},
    )

    assert not any("@{src_table}" in urn for urn in _sqlmesh_urns(workunits))
    assert _titles(source) == ["Unresolved SQLMesh variable in a model name"]


def test_render_failure_is_per_model() -> None:
    models = _repro()
    models['"main"."@{src_schema}"."broken"'] = _model(
        "main.@{src_schema}.broken", kind="EXTERNAL"
    )

    def render(name: str, variables: dict, **kwargs: Optional[str]) -> str:
        if "broken" in name:
            raise ValueError("cannot parse")
        return render_model_key(name, variables, **kwargs)

    with patch("datahub.ingestion.source.sqlmesh.base.render_model_key", render):
        source, workunits = _run(
            models, {"src_schema": "my_schema", "src_table": "events"}
        )

    assert _titles(source) == ["Could not render SQLMesh variables in a model name"]
    assert _orders_upstreams(workunits) == [EXTERNAL_URN]


def test_project_without_variables_in_names_is_unchanged() -> None:
    models = {
        '"main"."raw"."events"': _model("main.raw.events", kind="EXTERNAL"),
        '"main"."analytics"."orders"': _model(
            "main.analytics.orders", depends_on={'"main"."raw"."events"'}
        ),
    }
    with (
        patch(
            "datahub.ingestion.source.sqlmesh.base.render_model_key",
            side_effect=AssertionError("rendered"),
        ),
        patch(
            "datahub.ingestion.source.sqlmesh.base.normalize_table_name",
            side_effect=AssertionError("normalized"),
        ),
    ):
        source, workunits = _run(models, {})

    assert _orders_upstreams(workunits) == [
        "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,main.raw.events,PROD)"
    ]
    assert _titles(source) == []


@pytest.mark.parametrize(
    "name, catalog, dialect, expected",
    [
        # sqlmesh.core.dialect.normalize_model_name's output in 0.236.1.
        ("raw.Events", "My_Cat", "postgres", '"my_cat"."raw"."events"'),
        ("raw.Events", "My_Cat", "databricks", '"my_cat"."raw"."events"'),
        ("raw.Events", "My_Cat", "snowflake", '"MY_CAT"."RAW"."EVENTS"'),
        ('"Raw".events', "MyCat", "bigquery", '"MyCat"."Raw"."events"'),
        ("raw.events", '"Quoted Cat"', "duckdb", '"quoted cat"."raw"."events"'),
    ],
)
def test_normalize_table_name_matches_sqlmesh(
    name: str, catalog: str, dialect: str, expected: str
) -> None:
    assert normalize_table_name(name, catalog, dialect) == expected


def test_name_matching_another_models_fqn_is_kept_and_warned() -> None:
    # Distinct SQLMesh keys, but the same DataHub name once lowercased.
    models = _repro()
    models['"main"."my_schema"."EVENTS"'] = _model(
        '"main"."my_schema"."EVENTS"', kind="EXTERNAL"
    )
    source, workunits = _run(
        models,
        {"src_schema": "my_schema", "src_table": "events"},
        config={"convert_urns_to_lowercase": True},
    )

    assert _titles(source) == [NameVariableIssue.COLLISION.value]
    assert EXTERNAL_URN in _sqlmesh_urns(workunits)
    assert any("@{src_table}" in urn for urn in _sqlmesh_urns(workunits))


def test_odd_config_values_do_not_stop_rendering() -> None:
    # A non-string variable key, and a model whose gateway is "" (the
    # selected one, as _effective_for_model treats it).
    models = _repro()
    models['"main"."@{src_schema}"."@{src_table}"'].gateway = ""
    source, workunits = _run(
        models, {1: "one", "src_schema": "my_schema", "src_table": "events"}
    )

    assert _titles(source) == []
    assert _orders_upstreams(workunits) == [EXTERNAL_URN]


# Multi-gateway and multi-repo projects: each model renders with its own
# gateway's variables, catalog and dialect, and its own repo's config.


def _run_gateways(
    models: Dict[str, MagicMock],
    variables_by_gateway: Dict[str, Dict[str, object]],
    config: Optional[dict] = None,
) -> tuple:
    """Selected gateway "ga". Like SQLMesh's Config, gateway names are stored
    lowercased and get_gateway(None) is the default gateway."""
    for key, model in models.items():
        model.fqn = key  # SQLMesh keys ctx.models by each model's fqn
    source = _make_source(config)
    ctx = _make_mock_context(models, {})
    ctx.selected_gateway = "ga"
    ctx.default_catalog = "main"
    ctx.config.variables = {}
    ctx.config.model_defaults.dialect = "duckdb"
    gateways = {name.lower(): value for name, value in variables_by_gateway.items()}

    def get_gateway(name: Optional[str]) -> MagicMock:
        key = (name or "ga").lower()
        if key not in gateways:
            raise ValueError(f"Missing gateway with name '{name}'.")
        return MagicMock(variables=gateways[key])

    ctx.config.get_gateway = get_gateway
    ctx.configs = {"/repo": ctx.config}
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=ctx,
    ):
        workunits: List[MetadataWorkUnit] = list(source._ingest_project())
    return source, workunits


def _on(model: MagicMock, gateway: str, catalog: Optional[str] = None) -> MagicMock:
    model.gateway = gateway
    if catalog is not None:
        model.default_catalog = catalog
    return model


def _upstreams_of(workunits: List[MetadataWorkUnit], table: str) -> List[str]:
    return [
        upstream.dataset
        for wu in workunits
        if table in wu.get_urn().lower()
        and "dataPlatform:sqlmesh" in wu.get_urn()
        and isinstance(getattr(wu.metadata, "aspect", None), UpstreamLineageClass)
        for upstream in wu.metadata.aspect.upstreams  # type: ignore[union-attr]
    ]


def test_each_gateway_renders_with_its_own_variables() -> None:
    models = {
        '"main"."@{s}"."t1"': _on(_model("main.@{s}.t1", kind="EXTERNAL"), "ga"),
        '"main"."@{s}"."t2"': _on(_model("main.@{s}.t2", kind="EXTERNAL"), "gb"),
    }
    source, workunits = _run_gateways(models, {"ga": {"s": "a"}, "gb": {"s": "b"}})

    urns = _sqlmesh_urns(workunits)
    assert any("main.a.t1," in urn for urn in urns)
    assert any("main.b.t2," in urn for urn in urns)
    assert _titles(source) == []


def test_dependent_on_another_gateway_reads_its_own_table() -> None:
    # sqlmesh 0.236.1: a dependent on gb renders the reference with gb's
    # variables, and get_model doesn't match it to the selected gateway's
    # external model either, so its upstream is gb's own warehouse table.
    models = {
        '"main"."@{s}"."events"': _model("main.@{s}.events", kind="EXTERNAL"),
        '"main"."analytics"."events_b"': _on(
            _model(
                "main.analytics.events_b", depends_on={'"main"."schema_b"."events"'}
            ),
            "gb",
        ),
    }
    source, workunits = _run_gateways(
        models, {"ga": {"s": "schema_a"}, "gb": {"s": "schema_b"}}
    )

    assert '"main"."schema_a"."events"' in source._models_by_rendered_name
    upstreams = _upstreams_of(workunits, "events_b")
    assert len(upstreams) == 1
    assert "schema_b.events" in upstreams[0]
    assert "dataPlatform:sqlmesh" not in upstreams[0]


def test_lookup_uses_the_referrers_catalog_only() -> None:
    external = _on(_model("my_schema.@{t}", kind="EXTERNAL"), "gb", "cat_b")
    source, _ = _run_gateways(
        {'"cat_b"."my_schema"."@{t}"': external}, {"ga": {}, "gb": {"t": "events"}}
    )
    on_a = _on(_model("cat_a.analytics.orders"), "ga", "cat_a")

    assert source._rendered_key_for("my_schema.events") is None
    assert source._rendered_key_for("my_schema.events", on_a) is None
    assert (
        source._rendered_key_for("my_schema.events", external)
        == '"cat_b"."my_schema"."events"'
    )


def test_gateway_dialect_and_catalog_are_used_for_its_models() -> None:
    external = _on(_model("raw.@{t}", kind="EXTERNAL"), "gs", "CAT_S")
    external.dialect = "snowflake"
    dependent = _on(
        _model("CAT_S.ANALYTICS.ORDERS", depends_on={'"CAT_S"."RAW"."EVENTS"'}),
        "gs",
        "CAT_S",
    )
    dependent.dialect = "snowflake"
    source, workunits = _run_gateways(
        {'"CAT_S"."RAW"."@{t}"': external, '"CAT_S"."ANALYTICS"."ORDERS"': dependent},
        {"ga": {}, "gs": {"t": "events"}},
    )

    assert '"CAT_S"."RAW"."EVENTS"' in source._models_by_rendered_name
    upstreams = _upstreams_of(workunits, "analytics.orders")
    assert len(upstreams) == 1 and "dataPlatform:sqlmesh" in upstreams[0]


def test_catalog_less_model_keys_two_parts() -> None:
    # A catalog-less engine (e.g. MySQL): default_catalog None and two-part
    # depends_on keys (sqlmesh 0.236.1); the context's catalog isn't added.
    external = _model("my_schema.@{t}", kind="EXTERNAL")
    external.default_catalog = None
    dependent = _model("an.orders", depends_on={'"my_schema"."events"'})
    dependent.default_catalog = None
    _, workunits = _run_gateways(
        {'"my_schema"."@{t}"': external, '"an"."orders"': dependent},
        {"ga": {"t": "events"}},
    )

    upstreams = _upstreams_of(workunits, "an.orders")
    assert len(upstreams) == 1 and "dataPlatform:sqlmesh" in upstreams[0]
    assert "my_schema.events" in upstreams[0]


def test_mixed_case_gateway_name_resolves_variables() -> None:
    external = _on(_model("main.raw.@{t}", kind="EXTERNAL"), "Prod")
    source, _ = _run_gateways(
        {'"main"."raw"."@{t}"': external}, {"ga": {}, "Prod": {"t": "events"}}
    )

    assert '"main"."raw"."events"' in source._models_by_rendered_name
    assert _titles(source) == []


def test_variable_defined_on_one_gateway_only() -> None:
    models = {
        '"main"."@{v}"."t1"': _on(_model("main.@{v}.t1", kind="EXTERNAL"), "ga"),
        '"main"."@{v}"."t2"': _on(_model("main.@{v}.t2", kind="EXTERNAL"), "gb"),
    }
    source, _ = _run_gateways(models, {"ga": {"v": "schema_a"}, "gb": {}})

    assert '"main"."schema_a"."t1"' in source._models_by_rendered_name
    assert _titles(source) == [NameVariableIssue.UNDEFINED.value]


def test_reference_on_another_gateway_never_finds_a_rendered_model() -> None:
    # The same rendered name on gb is gb's own table, not ga's external.
    models = {
        '"main"."@{s}"."events"': _on(
            _model("main.@{s}.events", kind="EXTERNAL"), "ga"
        ),
        '"main"."analytics"."on_b"': _on(
            _model("main.analytics.on_b", depends_on={'"main"."raw"."events"'}), "gb"
        ),
        '"main"."analytics"."on_a"': _on(
            _model("main.analytics.on_a", depends_on={'"main"."raw"."events"'}), "ga"
        ),
    }
    _, workunits = _run_gateways(models, {"ga": {"s": "raw"}, "gb": {"s": "raw"}})

    assert _upstreams_of(workunits, "on_a") == [
        "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,main.raw.events,PROD)"
    ]
    on_b = _upstreams_of(workunits, "on_b")
    assert len(on_b) == 1 and "dataPlatform:sqlmesh" not in on_b[0]


def test_unreadable_gateway_counted_once() -> None:
    models = {
        f'"main"."@{{s}}"."{t}"': _on(
            _model(f"main.@{{s}}.{t}", kind="EXTERNAL"), "gone"
        )
        for t in ("t1", "t2")
    }
    source, workunits = _run_gateways(models, {"ga": {}})
    assert source.report.num_gateway_variable_read_failures == 1
    assert set(_titles(source)) == {
        NameVariableIssue.GATEWAY_VARIABLES_UNREADABLE.value
    }
    # Root variables alone could name another table: the name is kept.
    assert not source._models_by_rendered_name
    assert any("@{s}" in urn for urn in _sqlmesh_urns(workunits))

    # Filtered-out models still warn, so a pattern written for the rendered
    # name can't hide why a model was dropped.
    filtered, _ = _run_gateways(
        models, {"ga": {}}, {"model_name_pattern": {"deny": [".*"]}}
    )
    assert filtered.report.num_gateway_variable_read_failures == 1
    assert set(_titles(filtered)) == {
        NameVariableIssue.GATEWAY_VARIABLES_UNREADABLE.value
    }


def test_issues_reported_only_for_the_model_emitted_under_an_fqn() -> None:
    # Both keys build the FQN main.@{s}.t; the later model replaces the
    # earlier one, whose unreadable-gateway issue isn't reported.
    replaced = _on(_model("main.@{s}.t", kind="EXTERNAL"), "gone")
    kept = _on(_model('"main"."@{s}"."t"', kind="EXTERNAL"), "ga")
    source, _ = _run_gateways(
        {"main.@{s}.t": replaced, '"main"."@{s}"."t"': kept}, {"ga": {}}
    )

    assert _titles(source) == [NameVariableIssue.UNDEFINED.value]


def _shared_external(
    gb_variables: Dict[str, object], config: Optional[dict] = None
) -> tuple:
    """The same external declared on two gateways (catalogs cat_a, cat_b)."""
    models = {
        f'"{catalog}"."my_schema"."@{{t}}"': _on(
            _model("my_schema.@{t}", kind="EXTERNAL"), gateway, catalog
        )
        for gateway, catalog in (("ga", "cat_a"), ("gb", "cat_b"))
    }
    return _run_gateways(models, {"ga": {"t": "events"}, "gb": gb_variables}, config)


def test_same_unrendered_name_on_two_gateways_keeps_both() -> None:
    source, workunits = _shared_external({"t": "events"})

    urns = _sqlmesh_urns(workunits)
    assert any("cat_a.my_schema.events," in urn for urn in urns)
    assert any("cat_b.my_schema.events," in urn for urn in urns)
    assert "my_schema.@{t}" not in source._rendered_names
    assert "my_schema.@{t}" not in source._sqlmesh_urn_by_model_key


def _audit(source: SqlmeshSource, tmp_path: Path, model_name: str) -> list:
    results = tmp_path / "audit_results.json"
    results.write_text(
        json.dumps(
            {
                "metadata": {"generated_at": "2026-05-28T00:00:00"},
                "results": [
                    {
                        "model": model_name,
                        "audit": "not_null",
                        "columns": ["c"],
                        "status": "fail",
                        "failing_rows": 1,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return list(source._emit_audit_run_events(str(results)))


@pytest.mark.parametrize("audit_name", ["my_schema.@{t}", '"my_schema"."@{t}"'])
@pytest.mark.parametrize(
    "gb_variables, config",
    [
        pytest.param({"t": "events"}, None, id="both_rendered"),
        pytest.param({}, None, id="one_not_rendered"),
    ],
)
def test_audit_result_under_a_shared_unrendered_name_is_skipped(
    tmp_path: Path, audit_name: str, gb_variables: dict, config: Optional[dict]
) -> None:
    source, _ = _shared_external(gb_variables, config)

    assert _audit(source, tmp_path, audit_name) == []
    titles = [w.title for w in source.report.warnings]
    assert "Audit result names a model declared on several gateways" in titles


def test_audit_result_under_a_name_shared_with_a_filtered_model_is_emitted(
    tmp_path: Path,
) -> None:
    source, _ = _shared_external(
        {"t": "events"}, {"model_name_pattern": {"deny": [".*cat_b.*"]}}
    )

    assert _audit(source, tmp_path, "my_schema.@{t}")
    titles = [w.title for w in source.report.warnings]
    assert "Audit result names a model declared on several gateways" not in titles


def test_audit_result_resolves_by_unrendered_and_rendered_name(tmp_path: Path) -> None:
    source, _ = _run(_repro(), {"src_schema": "my_schema", "src_table": "events"})

    assert source._sqlmesh_urn_for_audit_result("main.@{src_schema}.@{src_table}") == (
        EXTERNAL_URN
    )
    assert source._sqlmesh_urn_for_audit_result("main.my_schema.events") == EXTERNAL_URN
    shared, _ = _shared_external({"t": "events"})
    assert _audit(shared, tmp_path, '"cat_a"."my_schema"."events"')


def test_unrendered_sharer_resolves_by_its_qualified_name(tmp_path: Path) -> None:
    source, _ = _shared_external({})

    assert _audit(source, tmp_path, "cat_b.my_schema.@{t}")


def test_unrendered_sharer_on_a_catalog_less_gateway_stays_ambiguous(
    tmp_path: Path,
) -> None:
    # Its FQN is just the shared name normalized, so it must not be
    # registered: the audit result can't tell the two gateways apart.
    models = {
        (f'"{catalog}".' if catalog else "") + '"my_schema"."@{t}"': _on(
            _model('"my_schema"."@{t}"', kind="EXTERNAL"), gateway, catalog
        )
        for gateway, catalog in (("ga", "cat_a"), ("gb", ""))
    }
    source, _ = _run_gateways(models, {"ga": {"t": "events"}, "gb": {}})

    assert _audit(source, tmp_path, "my_schema.@{t}") == []
    titles = [w.title for w in source.report.warnings]
    assert "Audit result names a model declared on several gateways" in titles


def test_each_repo_uses_its_own_variables(tmp_path: Path) -> None:
    # Context(paths=[a, b]) applies each repo's config to the models loaded
    # from it (sqlmesh 0.236.1); ctx.config is only the first repo's. A
    # nested repo wins over its parent; a model in no repo keeps its name.
    repo_a, repo_b = tmp_path / "repo_a", tmp_path / "repo_a" / "repo_b"
    models = {}
    for repo, schema in (
        (repo_a, "raw_a"),
        (repo_b, "raw_b"),
        (tmp_path / "elsewhere", "raw_c"),
    ):
        model = _model(f"main.{schema}.@{{t}}", kind="EXTERNAL")
        model._path = repo / "external_models.yaml"
        models[f'"main"."{schema}"."@{{t}}"'] = model
    ctx = _make_mock_context(models, {})
    ctx.selected_gateway = "local"
    ctx.default_catalog = "main"
    config_a = MagicMock(variables={"t": "from_a"})
    config_a.get_gateway.return_value = MagicMock(variables={})
    config_b = MagicMock(variables={"t": "from_b"})
    config_b.get_gateway.return_value = MagicMock(variables={})
    ctx.configs = {repo_a: config_a, repo_b: config_b}
    ctx.config = config_a
    source = _make_source()
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=ctx,
    ):
        workunits = list(source._ingest_project())

    urns = _sqlmesh_urns(workunits)
    assert any("main.raw_a.from_a," in urn for urn in urns)
    assert any("main.raw_b.from_b," in urn for urn in urns)
    assert any("main.raw_c.@{t}," in urn for urn in urns)
    assert _titles(source) == [NameVariableIssue.RENDER_FAILED.value]


def test_model_without_a_path_keeps_its_name_in_a_multi_repo_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A missing path must not resolve to the working directory: run from
    # inside repo_a, the model would otherwise take repo_a's variables.
    repo_a, repo_b = tmp_path / "repo_a", tmp_path / "repo_b"
    repo_a.mkdir()
    monkeypatch.chdir(repo_a)
    model = _model("main.raw.@{t}", kind="EXTERNAL")
    model._path = None
    ctx = _make_mock_context({'"main"."raw"."@{t}"': model}, {})
    ctx.selected_gateway = "local"
    ctx.default_catalog = "main"
    config_a = MagicMock(variables={"t": "from_a"})
    config_a.get_gateway.return_value = MagicMock(variables={})
    ctx.configs = {repo_a: config_a, repo_b: MagicMock(variables={})}
    ctx.config = config_a
    source = _make_source()
    with patch(
        "datahub.ingestion.source.sqlmesh.sqlmesh_source.SqlmeshContext",
        return_value=ctx,
    ):
        workunits = list(source._ingest_project())

    assert any("main.raw.@{t}," in urn for urn in _sqlmesh_urns(workunits))
    assert _titles(source) == [NameVariableIssue.RENDER_FAILED.value]


def test_collision_between_rendered_names_is_stable() -> None:
    for reverse in (False, True):
        items = [
            ('"main"."@{a}"."t"', _model("main.@{a}.t", kind="EXTERNAL")),
            ('"main"."@{b}"."t"', _model("main.@{b}.t", kind="EXTERNAL")),
        ]
        source, _ = _run(
            dict(reversed(items) if reverse else items), {"a": "x", "b": "x"}
        )

        assert list(source._name_variable_issues) == ['"main"."@{b}"."t"']
        assert _titles(source) == [NameVariableIssue.COLLISION.value]


@pytest.mark.parametrize(
    "value, flagged",
    [
        # '@y' / '@{other}' are references SQLMesh's one-pass rendering leaves
        # literal (sqlmesh 0.236.1).
        pytest.param("x@y", True, id="named_reference"),
        pytest.param("@{other}", True, id="braced_reference"),
        pytest.param("x@@y", False, id="escaped_at"),
        pytest.param("x@1", False, id="at_without_name"),
    ],
)
def test_value_with_a_variable_reference_is_flagged(value: str, flagged: bool) -> None:
    variables: Dict[object, object] = {
        "src_schema": value,
        "other": "y",
        "src_table": "events",
    }
    assert value_references_variable("main.@{src_schema}.t", variables) is flagged
    assert value_references_variable("main.@{src_schema}.t", {1: "x", **variables}) is (
        flagged
    )


def test_nested_reference_renders_literally_and_warns() -> None:
    source, workunits = _run(
        _repro('"main"."@{other}"."events"'),
        {"src_schema": "@{other}", "other": "y", "src_table": "events"},
    )

    assert '"main"."@{other}"."events"' in source._models_by_rendered_name
    assert _titles(source) == [NameVariableIssue.NESTED_REFERENCE.value]


@pytest.mark.parametrize(
    "name, dialect, expected",
    [
        # What sqlmesh 0.236.1 records in depends_on for a reader of the same
        # name with t = "events_x".
        ('db.raw."A""b_@{t}"', "duckdb", '"db"."raw"."a""b_events_x"'),
        ('db."My.Schema".@{t}', "snowflake", '"DB"."My.Schema"."EVENTS_X"'),
        ("`proj`.`my-ds`.@{t}", "bigquery", '"proj"."my-ds"."events_x"'),
        ("`proj.ds`.@{t}", "bigquery", '"proj"."ds"."events_x"'),
        ("a.b.c.@{t}", "duckdb", '"a"."b"."c"."events_x"'),
    ],
)
def test_render_model_key_dialect_edge_cases(
    name: str, dialect: str, expected: str
) -> None:
    assert render_model_key(name, {"t": "events_x"}, None, dialect) == expected


def test_lookup_skips_model_keys_and_counts_failures_once() -> None:
    source, _ = _run(_repro(), {"src_schema": "my_schema", "src_table": "events"})

    with patch(
        "datahub.ingestion.source.sqlmesh.base.normalize_table_name",
        side_effect=ValueError("cannot parse"),
    ) as normalize:
        assert source._rendered_key_for('"main"."analytics"."orders"') is None
        normalize.assert_not_called()
        for _ in range(3):
            assert source._rendered_key_for("not.a.model") is None
        assert source._rendered_key_for("main.@{unknown}.t") is None

    assert source.report.num_rendered_name_lookup_failures == 1
    assert source._rendered_key_for('main.my_schema."events"') == (
        '"main"."my_schema"."events"'
    )
