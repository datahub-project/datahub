from dataclasses import dataclass, field
from typing import Dict, List, Optional

from datahub.ingestion.source.metabase.constants import (
    _CARD_REF_PREFIX,
    _MBQL_REF_AGGREGATION,
    _MBQL_REF_EXPRESSION,
    _MBQL_REF_FIELD,
    _QUERY_TYPE_NATIVE,
    _QUERY_TYPE_QUERY,
)

_MBQL5_NATIVE_STAGE = "mbql.stage/native"


@dataclass
class MBQLFieldRefs:
    # ids: numeric refs resolvable to columns. named: string refs the source
    # cannot resolve to an upstream column, so they are dropped from CLL.
    ids: List[int] = field(default_factory=list)
    named: List[str] = field(default_factory=list)

    def extend(self, other: "MBQLFieldRefs") -> None:
        self.ids.extend(other.ids)
        self.named.extend(other.named)


def extract_mbql_field_refs(clause: object) -> MBQLFieldRefs:
    # MBQL field refs are ["field", 100, null] (id-based) or ["field", "name", {...}]
    # (name-based); recurse into nested clauses to collect both kinds.
    refs = MBQLFieldRefs()
    if not isinstance(clause, list) or not clause:
        return refs
    if clause[0] == _MBQL_REF_FIELD and len(clause) >= 2:
        ref = clause[1]
        if isinstance(ref, int):
            refs.ids.append(ref)
        elif isinstance(ref, str):
            refs.named.append(ref)
    else:
        for item in clause:
            if isinstance(item, list):
                refs.extend(extract_mbql_field_refs(item))
    return refs


def _extract_field_ids_from_mbql(clause: object) -> List[int]:
    """Return only the id-based field refs from an MBQL clause."""
    return extract_mbql_field_refs(clause).ids


def name_based_field_name(field_ref: object) -> Optional[str]:
    # Only a top-level name-based field ref (["field", "col", ...]) names a real
    # source column; aggregation/expression outputs return None so callers don't
    # invent lineage like film.count.
    if (
        isinstance(field_ref, list)
        and len(field_ref) >= 2
        and field_ref[0] == _MBQL_REF_FIELD
        and isinstance(field_ref[1], str)
    ):
        return field_ref[1]
    return None


def _is_mbql5_clause(clause: object) -> bool:
    # MBQL 5 clauses are [tag, {options}, *args]; legacy ones are [tag, *args].
    return (
        isinstance(clause, list)
        and len(clause) >= 2
        and isinstance(clause[0], str)
        and isinstance(clause[1], dict)
    )


def _clause_to_legacy(clause: object, agg_index: Dict[object, int]) -> object:
    if not isinstance(clause, list):
        return clause
    if not _is_mbql5_clause(clause):
        return [_clause_to_legacy(item, agg_index) for item in clause]
    tag, opts = clause[0], clause[1]
    args = [_clause_to_legacy(arg, agg_index) for arg in clause[2:]]
    if tag == _MBQL_REF_FIELD and args:
        legacy_opts = {k: v for k, v in opts.items() if not k.startswith("lib/")}
        return [tag, args[0], legacy_opts or None]
    if tag == _MBQL_REF_AGGREGATION and args and isinstance(args[0], str):
        # MBQL 5 points at an aggregation by uuid, legacy by its position.
        return [tag, agg_index.get(args[0], args[0])]
    if tag == _MBQL_REF_EXPRESSION and args:
        return [tag, args[0]]
    return [tag, *args]


def _and_clauses(clauses: List[object]) -> object:
    return clauses[0] if len(clauses) == 1 else ["and", *clauses]


def _stage_source(stage: Dict[str, object]) -> object:
    if stage.get("source-card") is not None:
        return f"{_CARD_REF_PREFIX}{stage['source-card']}"
    return stage.get("source-table")


def _native_to_legacy(stage: Dict[str, object]) -> Dict[str, object]:
    native: Dict[str, object] = {"query": stage.get("native")}
    tags = stage.get("template-tags")
    if isinstance(tags, list):
        tags = {t["name"]: t for t in tags if isinstance(t, dict) and "name" in t}
    if tags:
        native["template-tags"] = tags
    return native


def _stage_to_legacy(stage: Dict[str, object]) -> Dict[str, object]:
    if stage.get("lib/type") == _MBQL5_NATIVE_STAGE:
        # As a source-query, legacy keeps the SQL directly under "native".
        return {"native": stage.get("native")}

    aggregations = stage.get("aggregation")
    agg_index: Dict[object, int] = {}
    if isinstance(aggregations, list):
        for i, agg in enumerate(aggregations):
            if _is_mbql5_clause(agg):
                agg_index[agg[1].get("lib/uuid")] = i

    query: Dict[str, object] = {}
    source = _stage_source(stage)
    if source is not None:
        query["source-table"] = source
    for key in ("aggregation", "breakout", "fields"):
        clauses = stage.get(key)
        if isinstance(clauses, list) and clauses:
            query[key] = [_clause_to_legacy(c, agg_index) for c in clauses]
    filters = stage.get("filters")
    if isinstance(filters, list) and filters:
        query["filter"] = _and_clauses(
            [_clause_to_legacy(c, agg_index) for c in filters]
        )
    expressions = stage.get("expressions")
    if isinstance(expressions, list) and expressions:
        query["expressions"] = {
            expr[1]["lib/expression-name"]: _clause_to_legacy(expr, agg_index)
            for expr in expressions
            if _is_mbql5_clause(expr) and "lib/expression-name" in expr[1]
        }
    joins = stage.get("joins")
    if isinstance(joins, list) and joins:
        legacy_joins = []
        for join in joins:
            if not isinstance(join, dict):
                continue
            join_stages = join.get("stages")
            first = (
                join_stages[0]
                if isinstance(join_stages, list) and join_stages
                else None
            )
            legacy_join: Dict[str, object] = {"alias": join.get("alias")}
            join_source = _stage_source(first) if isinstance(first, dict) else None
            if join_source is not None:
                legacy_join["source-table"] = join_source
            conditions = join.get("conditions")
            if isinstance(conditions, list) and conditions:
                legacy_join["condition"] = _and_clauses(
                    [_clause_to_legacy(c, agg_index) for c in conditions]
                )
            legacy_joins.append(legacy_join)
        query["joins"] = legacy_joins
    return query


def mbql5_to_legacy_dataset_query(dataset_query: object) -> object:
    """Convert an MBQL 5 dataset_query to the legacy (MBQL 4) shape.

    Metabase 0.57+ stores queries as MBQL 5 ({"lib/type": "mbql/query", "stages":
    [...]}), and newer versions return it from the card API even when
    legacy-mbql=true is requested. Anything already in the legacy shape is
    returned unchanged.
    """
    if not isinstance(dataset_query, dict) or "type" in dataset_query:
        return dataset_query
    stages = dataset_query.get("stages")
    if not isinstance(stages, list) or not stages:
        return dataset_query
    stages = [s for s in stages if isinstance(s, dict)]
    legacy: Dict[str, object] = {"database": dataset_query.get("database")}
    if len(stages) == 1 and stages[0].get("lib/type") == _MBQL5_NATIVE_STAGE:
        legacy["type"] = _QUERY_TYPE_NATIVE
        legacy["native"] = _native_to_legacy(stages[0])
        return legacy
    # Later stages query the result of the previous one: legacy "source-query".
    query: Optional[Dict[str, object]] = None
    for stage in stages:
        inner, query = query, _stage_to_legacy(stage)
        if inner is not None:
            query["source-query"] = inner
    legacy["type"] = _QUERY_TYPE_QUERY
    legacy["query"] = query
    return legacy
