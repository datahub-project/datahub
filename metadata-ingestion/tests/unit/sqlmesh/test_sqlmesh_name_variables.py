"""SQLMesh model names that use SQLMesh variables (e.g. an external model named
``my_db.@{schema}.@{table}``): SQLMesh keeps the name as written but records
the rendered table in its dependents' depends_on."""

from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.sqlmesh.name_variables import (
    NameVariableIssue,
    normalize_table_name,
    render_model_key,
)
from datahub.ingestion.source.sqlmesh.sqlmesh_source import SqlmeshSource
from datahub.metadata.schema_classes import UpstreamLineageClass
from tests.unit.sqlmesh.test_sqlmesh_source import (
    _make_mock_context,
    _make_mock_model,
    _make_source,
)

EXTERNAL_URN = "urn:li:dataset:(urn:li:dataPlatform:sqlmesh,main.my_schema.events,PROD)"
OUT_OF_SCOPE = "SQLMesh variables in a model name were not resolved"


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
    repos: int = 1,
    config: Optional[dict] = None,
) -> tuple:
    source = _make_source(config)
    ctx = _make_mock_context(models, {})
    ctx.selected_gateway = "local"
    ctx.default_catalog = "main"
    ctx.config.variables = variables
    ctx.config.model_defaults.dialect = "duckdb"
    ctx.config.get_gateway.return_value = MagicMock(variables=gateway_variables or {})
    ctx.configs = {f"/repo_{i}": ctx.config for i in range(repos)}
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


@pytest.mark.parametrize(
    "gateway, repos",
    [
        pytest.param("other", 1, id="non_selected_gateway"),
        pytest.param(None, 2, id="multi_repo"),
    ],
)
def test_out_of_scope_model_keeps_name_and_warns(
    gateway: Optional[str], repos: int
) -> None:
    models = _repro()
    models['"main"."@{src_schema}"."@{src_table}"'].gateway = gateway
    source, workunits = _run(
        models, {"src_schema": "my_schema", "src_table": "events"}, repos=repos
    )

    assert _titles(source) == [OUT_OF_SCOPE]
    assert EXTERNAL_URN not in _sqlmesh_urns(workunits)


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

    assert _titles(source) == [NameVariableIssue.RENDER_FAILED.value]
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
