import sys
import types
from typing import Any, Dict, Set

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers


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

    try:
        import sqlmesh.core.lineage as lineage_mod
    except ImportError:
        lineage_mod = types.ModuleType("sqlmesh.core.lineage")
        for name, mod in [
            ("sqlmesh", types.ModuleType("sqlmesh")),
            ("sqlmesh.core", types.ModuleType("sqlmesh.core")),
            ("sqlmesh.core.lineage", lineage_mod),
        ]:
            if name not in sys.modules:
                monkeypatch.setitem(sys.modules, name, mod)
    monkeypatch.setattr(
        lineage_mod, "column_dependencies", _column_dependencies, raising=False
    )
