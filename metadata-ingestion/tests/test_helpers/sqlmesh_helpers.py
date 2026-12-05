import inspect
import sys
import types
from collections import defaultdict
from typing import Any, Dict, Set, Tuple

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.lineage import Node, lineage as sqlglot_lineage
from sqlglot.optimizer import Scope, build_scope, qualify
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.schema import MappingSchema


def install_dialect_aware_column_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    dialect: str,
    deps_by_model: Dict[str, Dict[str, Dict[str, Set[str]]]],
) -> None:
    """Stand-in for ``sqlmesh.core.lineage.column_dependencies`` (CI has no sqlmesh:
    it is kept out of ``all``). Like SQLMesh, it lets sqlglot normalize the requested
    column for the dialect before looking it up among the model's columns, so on
    Snowflake an unquoted ``OrderId`` becomes ``ORDERID`` and is not found.

    ``deps_by_model`` maps model name -> column -> {upstream model: {columns}}; a
    column of the model that isn't listed has no upstream columns."""

    def _column_dependencies(
        ctx: Any, model_name: str, column: str | exp.Column
    ) -> Dict[str, Set[str]]:
        col = exp.to_column(column) if isinstance(column, str) else column
        name = normalize_identifiers(col, dialect=dialect).name
        if name not in ctx.get_model(model_name).columns_to_types:
            raise sqlglot.errors.SqlglotError(f"Cannot find column '{name}' in query.")
        return deps_by_model.get(model_name, {}).get(name, {})

    _patch_sqlmesh(
        monkeypatch, "sqlmesh.core.lineage", column_dependencies=_column_dependencies
    )


def _patch_sqlmesh(
    monkeypatch: pytest.MonkeyPatch, module_name: str, **attrs: Any
) -> None:
    """Set ``attrs`` on a sqlmesh module, stubbing the module tree into
    sys.modules when sqlmesh isn't installed (CI keeps it out of ``all``)."""
    try:
        module = __import__(module_name, fromlist=["_"])
    except ImportError:
        module = sys.modules.get(module_name) or types.ModuleType(module_name)
        parts = module_name.split(".")
        for i in range(1, len(parts)):
            parent = ".".join(parts[:i])
            if parent not in sys.modules:
                monkeypatch.setitem(sys.modules, parent, types.ModuleType(parent))
        if module_name not in sys.modules:
            monkeypatch.setitem(sys.modules, module_name, module)
    for attr, value in attrs.items():
        monkeypatch.setattr(module, attr, value, raising=False)


def install_sqlglot_backed_column_dependencies(
    monkeypatch: pytest.MonkeyPatch, normalize_schema: bool = False
) -> None:
    """Stand-ins for the SQLMesh lineage functions, built on real sqlglot the
    way SQLMesh builds them: the model's whole query is qualified against
    ``model.mapping_schema`` before one column is traced, so a source column
    missing from its declared schema raises sqlglot's "Unknown column" for
    every column of the model. Models need ``render_query_or_raise()``,
    ``mapping_schema`` (normalized, unquoted keys) and ``dialect``; upstream
    names come back as ``CATALOG.DB.TABLE`` without quotes. Like SQLMesh, the
    qualified query is cached per model name in ``CACHE`` and reused by the
    model's later calls, whatever their qualify options.

    ``normalize_schema`` normalizes the mapping schema's keys for the dialect,
    as SQLMesh's ``normalize_mapping_schema`` does, so unquoted keys may be
    given in any case."""

    cache: Dict[str, Tuple[int, exp.Expr, Scope]] = {}

    def _normalize_mapping_schema(schema: Dict, dialect: str) -> MappingSchema:
        return MappingSchema(schema, dialect=dialect, normalize=normalize_schema)

    def _normalize_model_name(
        table: exp.Table, default_catalog: Any, dialect: str
    ) -> str:
        return ".".join(part.name for part in table.parts)

    def _lineage(
        column: str | exp.Column, model: Any, trim_selects: bool = True, **kwargs: Any
    ) -> Node:
        cached = cache.get(model.name)
        if cached and cached[0] == id(model):
            _, query, scope = cached
        else:
            options = {
                "validate_qualify_columns": False,
                "infer_schema": True,
                **kwargs,
            }
            # Newer sqlglot (the CI pin) dropped infer_schema from qualify().
            accepted = inspect.signature(qualify.qualify).parameters
            query = qualify.qualify(
                model.render_query_or_raise().copy(),
                dialect=model.dialect,
                schema=_normalize_mapping_schema(model.mapping_schema, model.dialect),
                **{k: v for k, v in options.items() if k in accepted},
            )
            built = build_scope(query)
            assert built is not None
            scope = built
            cache[model.name] = (id(model), query, scope)
        result = sqlglot_lineage(
            column,
            sql=query,
            # Already qualified: like SQLMesh, hand over the scope so sqlglot
            # doesn't qualify again (strictly) against a schema.
            schema={},
            scope=scope,
            trim_selects=trim_selects,
            dialect=model.dialect,
        )
        assert isinstance(result, Node)
        return result

    def _column_dependencies(
        ctx: Any, model_name: str, column: str | exp.Column
    ) -> Dict[str, Set[str]]:
        model = ctx.get_model(model_name)
        parents: Dict[str, Set[str]] = defaultdict(set)
        for node in _lineage(column, model, trim_selects=False).walk():
            if node.downstream:
                continue
            table = node.expression.find(exp.Table)
            if table:
                name = _normalize_model_name(table, None, model.dialect)
                parents[name].add(exp.to_column(node.name).name)
        return dict(parents)

    _patch_sqlmesh(
        monkeypatch,
        "sqlmesh.core.lineage",
        column_dependencies=_column_dependencies,
        lineage=_lineage,
        CACHE=cache,
    )
    _patch_sqlmesh(
        monkeypatch,
        "sqlmesh.core.dialect",
        normalize_mapping_schema=_normalize_mapping_schema,
        normalize_model_name=_normalize_model_name,
    )
