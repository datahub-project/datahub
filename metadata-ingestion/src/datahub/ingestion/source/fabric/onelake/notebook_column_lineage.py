import re
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    _ABFSS_RE,
    _CATALOG_WRITE_RE,
    _ONELAKE_HOST,
    _WRITE_PATH_RE,
    CatalogResolver,
    SparkTableRef,
    _ref_from_path,
    catalog_write_targets,
)

# A formatted-plan node: `(3) Project [codegen id : 1]` and its detail lines,
# up to the next node header.
_NODE_RE = re.compile(
    r"^\((?P<num>\d+)\) (?:Execute )?(?P<node>\w+)[^\n]*\n"
    r"(?P<body>(?:(?!^\(\d+\) )[^\n]*\n?)*)",
    re.M,
)
# Spark names every attribute `name#<exprId>`, with an `L` suffix on longs.
# Expression ids are unique within a Spark session, so one id names one column
# across every SQL execution of a notebook run.
# A column id follows a name or a closing parenthesis (`sum(x#1)#9`); other
# `#digits` in a plan, such as `[id=#45]`, are not column ids.
_ID_RE = re.compile(r"(?<=[^\s=\[(,])#(\d+)L?\b")
# Spark prints a column name unquoted, spaces and punctuation included, so a
# name runs from the list separator (or ` AS `) to its `#id`.
_ALIAS_RE = re.compile(r" AS (?P<name>[^,\[\]()]+?)#(?P<id>\d+)L?$")
_PLAIN_ATTR_RE = re.compile(r"(?P<name>[^,\[\]()]+?)#(?P<id>\d+)L?")
# The logical plan a write node prints after its target: `Project [...]`,
# `Aggregate [...]`, `Relation [...]`. Its list holds the written columns.
# A straight copy prints `Relation spark_catalog.ns.table[...] parquet`.
_WRITE_QUERY_RE = re.compile(r", (?P<node>[A-Z]\w*)(?: [\w.`]+)? ?\[")
# Spark prints at most `spark.sql.debug.maxToStringFields` (default 25) items
# of a list and ends it with `... 155 more fields`.
_HIDDEN_FIELDS_RE = re.compile(r"^\.\.\. (?P<count>\d+) more fields$")
_STACK_RE = re.compile(r"stack\((?P<args>.*)\)")
_CACHED_RELATION_RE = re.compile(r"InMemoryRelation \((?P<num>\d+)\)")
_TREE_CHILD_RE = re.compile(r"\((?P<num>\d+)\)(?:,.*)?$")
# Nodes that only pass rows through keep their input column ids.
_SCAN_NODE_SUFFIX = "Scan"
_UNION_RE = re.compile(r"(?P<marker>[+:]- )?(?:\* )?Union \((?P<num>\d+)\)")
_TREE_MARKERS = (":- ", "+- ")
# How a write prints its query: the list that holds the written columns.
# `Aggregate [keys], [outputs]` lists its outputs second; a Sort or Filter at
# the top prints no column list, so its columns are not guessed.
_WRITE_QUERY_LIST = {
    "Project": 0,
    "Relation": 0,
    "LogicalRDD": 0,
    "Window": 0,
    "Aggregate": 1,
}
_GENERATE_NODE = "Generate"

# Output column -> the (source table, source column) pairs it is computed from.
ColumnLineage = Dict[str, Set[Tuple[SparkTableRef, str]]]


def _split_top_level(text: str) -> List[str]:
    """Split a comma list, ignoring commas inside (), [] and {}."""
    items: List[str] = []
    depth = 0
    start = 0
    for i, ch in enumerate(text):
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and depth == 0:
            items.append(text[start:i].strip())
            start = i + 1
    tail = text[start:].strip()
    if tail:
        items.append(tail)
    return items


def _bracket_body(text: str, open_at: int) -> str:
    """The text inside the `[...]` that opens at ``open_at``."""
    depth = 0
    for i in range(open_at, len(text)):
        if text[i] == "[":
            depth += 1
        elif text[i] == "]":
            depth -= 1
            if depth == 0:
                return text[open_at + 1 : i]
    return text[open_at + 1 :]


def _field(body: str, name: str) -> Optional[str]:
    """A node detail list such as ``Output [3]: [...]`` or ``Arguments: [...]``."""
    m = re.search(rf"^{name}(?: \[\d+\])?: \[", body, re.M)
    return _bracket_body(body, m.end() - 1) if m else None


def _arguments_line(body: str) -> Optional[str]:
    m = re.search(r"^Arguments: (.*)$", body, re.M)
    return m.group(1) if m else None


def _named_column(item: str) -> Optional[Tuple[str, int, Optional[Set[int]]]]:
    """``expr AS name#7`` -> (name, 7, ids in expr); ``name#7`` -> (name, 7, None)."""
    alias = _ALIAS_RE.search(item)
    if alias:
        refs = {int(i) for i in _ID_RE.findall(item[: alias.start()])}
        return alias.group("name"), int(alias.group("id")), refs
    plain = _PLAIN_ATTR_RE.fullmatch(item)
    if plain:
        return plain.group("name"), int(plain.group("id")), None
    return None


def _attributes(listing: str) -> List[Tuple[str, int]]:
    """``a#1, b c#2L`` -> [("a", 1), ("b c", 2)]."""
    found: List[Tuple[str, int]] = []
    for item in _split_top_level(listing):
        attr = _PLAIN_ATTR_RE.fullmatch(item)
        if attr:
            found.append((attr.group("name"), int(attr.group("id"))))
    return found


def _scan_table(header: str, body: str) -> Optional[SparkTableRef]:
    location = re.search(r"^Location: \w+ ?\[(?P<paths>[^\]]+)\]", body, re.M)
    if location is None:
        return None
    abfss = _ABFSS_RE.match(location.group("paths").split(",")[0].strip())
    if abfss is None or abfss.group("host") != _ONELAKE_HOST:
        return None
    return _ref_from_path(abfss.group("workspace"), abfss.group("path"))


class _SessionColumns:
    """Column ids seen across one Spark session's SQL executions."""

    def __init__(self) -> None:
        self.sources: Dict[int, Set[int]] = {}
        self.leaves: Dict[int, Tuple[SparkTableRef, str]] = {}

    def depend(self, column_id: int, on: Iterable[int]) -> None:
        on = {i for i in on if i != column_id}
        if on:
            self.sources.setdefault(column_id, set()).update(on)

    def read_plan(self, plan: str) -> None:
        nodes = {
            int(m.group("num")): (m.group("node"), m.group("body"))
            for m in _NODE_RE.finditer(plan)
        }
        for m in _NODE_RE.finditer(plan):
            node, body = m.group("node"), m.group("body")
            header = plan[m.start() : plan.find("\n", m.start())]
            if node.endswith(_SCAN_NODE_SUFFIX):
                self._read_scan(header, body)
            elif node == _GENERATE_NODE:
                self._read_generate(body)
            else:
                self._read_aliases(body)
                self._read_aggregate(body)
        self._read_cached_relations(plan, nodes)
        self._read_unions(plan, nodes)

    def _read_scan(self, header: str, body: str) -> None:
        table = _scan_table(header, body)
        output = _field(body, "Output")
        if table is None or output is None:
            return
        for name, column_id in _attributes(output):
            self.leaves.setdefault(column_id, (table, name))

    def _read_aliases(self, body: str) -> None:
        for name in ("Arguments", "Output", "Results"):
            listing = _field(body, name)
            if not listing:
                continue
            for item in _split_top_level(listing):
                column = _named_column(item)
                if column and column[2]:
                    self.depend(column[1], column[2])

    def _read_aggregate(self, body: str) -> None:
        # `Functions [2]: [sum(a#1), max(b#2)]` lines up with
        # `Aggregate Attributes [2]: [sum#9, max#10]`.
        functions = _field(body, "Functions")
        attributes = _field(body, "Aggregate Attributes")
        if not functions or not attributes:
            return
        for function, attribute in zip(
            _split_top_level(functions), _split_top_level(attributes), strict=False
        ):
            refs = [int(i) for i in _ID_RE.findall(function)]
            # `sum((a#2 * b#3))#9`: only the last id is the attribute.
            ids = _ID_RE.findall(attribute)
            if ids:
                self.depend(int(ids[-1]), refs)

    def _read_generate(self, body: str) -> None:
        arguments = _arguments_line(body)
        if arguments is None:
            return
        parts = _split_top_level(arguments)
        if len(parts) < 4:
            return
        outputs = [column_id for _, column_id in _attributes(parts[3].strip("[] "))]
        stack = _STACK_RE.fullmatch(parts[0])
        if stack and outputs:
            # stack(n, r1c1, r1c2, r2c1, r2c2, ...): column k takes every
            # len(outputs)-th value, so a constant column has no source.
            values = _split_top_level(stack.group("args"))[1:]
            for k, column_id in enumerate(outputs):
                for value in values[k :: len(outputs)]:
                    self.depend(column_id, (int(i) for i in _ID_RE.findall(value)))
            return
        refs = [int(i) for i in _ID_RE.findall(parts[0])]
        for column_id in outputs:
            self.depend(column_id, refs)

    def _read_cached_relations(
        self, plan: str, nodes: Dict[int, Tuple[str, str]]
    ) -> None:
        # A cached DataFrame's relation renames its child plan's output columns
        # in order, so a write from the cache maps back by position.
        tree = plan.split("\n\n\n", 1)[0].splitlines()
        for line, child_line in zip(tree, tree[1:], strict=False):
            relation = _CACHED_RELATION_RE.search(line)
            child = _TREE_CHILD_RE.search(child_line)
            if relation is None or child is None:
                continue
            relation_node = nodes.get(int(relation.group("num")))
            child_node = nodes.get(int(child.group("num")))
            if relation_node is None or child_node is None:
                continue
            renamed = _field(relation_node[1], "Arguments")
            child_output = _field(child_node[1], "Output") or _field(
                child_node[1], "Arguments"
            )
            if not renamed or not child_output:
                continue
            cached = [column_id for _, column_id in _attributes(renamed)]
            original = [
                column[1]
                for item in _split_top_level(child_output)
                if (column := _named_column(item)) is not None
            ]
            # Spark may cut the relation's list short (`... 40 more fields`)
            # while printing the child's in full; the printed prefix still lines up.
            if len(cached) == len(original) or _HIDDEN_FIELDS_RE.match(
                _split_top_level(renamed)[-1] if renamed else ""
            ):
                for cached_id, original_id in zip(cached, original, strict=False):
                    self.depend(cached_id, [original_id])

    def _read_unions(self, plan: str, nodes: Dict[int, Tuple[str, str]]) -> None:
        # A union's output keeps its first branch's column ids; the other
        # branches feed the same columns by position.
        tree = plan.split("\n\n\n", 1)[0].splitlines()
        for index, line in enumerate(tree):
            union = _UNION_RE.search(line)
            if union is None:
                continue
            column = union.start("num") - len("Union (")
            column -= 2 if line[:column].endswith("* ") else 0
            branches: List[List[int]] = []
            for child_line in tree[index + 1 :]:
                if len(child_line) <= column or child_line[:column].strip():
                    break
                if child_line[column : column + 3] not in _TREE_MARKERS:
                    continue
                child = _TREE_CHILD_RE.search(child_line)
                child_node = nodes.get(int(child.group("num"))) if child else None
                listing = child_node and (
                    _field(child_node[1], "Output")
                    or _field(child_node[1], "Arguments")
                )
                branches.append(
                    [
                        c[1]
                        for item in _split_top_level(listing or "")
                        if (c := _named_column(item)) is not None
                    ]
                )
            if len(branches) < 2:
                continue
            for other in branches[1:]:
                for first_id, other_id in zip(branches[0], other, strict=False):
                    self.depend(first_id, [other_id])

    def resolve(self, column_id: int) -> Set[Tuple[SparkTableRef, str]]:
        found: Set[Tuple[SparkTableRef, str]] = set()
        seen: Set[int] = set()
        pending = [column_id]
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            if current in self.leaves:
                found.add(self.leaves[current])
            # A union's first branch can be a scan: its columns are leaves
            # that also take the other branches' columns as sources.
            pending.extend(self.sources.get(current, ()))
        return found


def _write_nodes(plan: str) -> Iterator[str]:
    for m in _NODE_RE.finditer(plan):
        arguments = _arguments_line(m.group("body"))
        # A datasource write (`df.write.save(path)`) names its sink by `path=`.
        if arguments and (
            _CATALOG_WRITE_RE.fullmatch(m.group("node"))
            or _WRITE_PATH_RE.search(arguments)
        ):
            yield arguments


def _path_targets(arguments: str) -> Set[SparkTableRef]:
    targets: Set[SparkTableRef] = set()
    for m in _WRITE_PATH_RE.finditer(arguments):
        abfss = _ABFSS_RE.match(m.group("path"))
        if abfss is None or abfss.group("host") != _ONELAKE_HOST:
            continue
        ref = _ref_from_path(abfss.group("workspace"), abfss.group("path"))
        if ref is not None:
            targets.add(ref)
    return targets


def _written_columns(arguments: str) -> Tuple[List[Tuple[str, Set[int]]], int]:
    """Each written column with the ids it is computed from, and how many
    columns Spark left out of the printed plan."""
    query = _WRITE_QUERY_RE.search(arguments)
    if query is None or query.group("node") not in _WRITE_QUERY_LIST:
        return [], 0
    listing = _bracket_body(arguments, query.end() - 1)
    for _ in range(_WRITE_QUERY_LIST[query.group("node")]):
        rest = arguments[query.end() + len(listing) + 1 :]
        following = re.match(r"\s*,\s*\[", rest)
        if following is None:
            return [], 0
        start = query.end() + len(listing) + 1 + following.end() - 1
        listing = _bracket_body(arguments, start)
    columns: List[Tuple[str, Set[int]]] = []
    hidden = 0
    for item in _split_top_level(listing):
        more = _HIDDEN_FIELDS_RE.match(item)
        if more:
            hidden += int(more.group("count"))
            continue
        column = _named_column(item)
        if column is not None:
            name, column_id, refs = column
            columns.append((name, refs if refs is not None else {column_id}))
    return columns, hidden


def extract_column_lineage(
    plan_descriptions: Iterable[str],
    resolve_catalog: Optional[CatalogResolver] = None,
) -> Tuple[Dict[SparkTableRef, ColumnLineage], Dict[SparkTableRef, int]]:
    """Map each written OneLake table's columns to the table columns they come from.

    ``plan_descriptions`` are one Spark session's SQL executions. A write's plan
    prints its query with Spark's column ids, but the reads behind those ids
    are usually in earlier executions (a cached or reused DataFrame), so ids
    are collected across the whole session and then followed back to a scan
    of a OneLake table. A column built only from literals, from data that never
    came from a table (``createDataFrame``), or from a part of the query Spark
    does not print has no source and is left out.

    Also returns, per written table, how many of its columns Spark did not
    print (``spark.sql.debug.maxToStringFields``), which therefore have no
    column lineage.
    """
    plans = [plan for plan in plan_descriptions if plan]
    session = _SessionColumns()
    for plan in plans:
        session.read_plan(plan)
    lineage: Dict[SparkTableRef, ColumnLineage] = {}
    hidden_columns: Dict[SparkTableRef, int] = {}
    for plan in plans:
        for arguments in _write_nodes(plan):
            targets = _path_targets(arguments)
            if resolve_catalog is not None:
                targets |= catalog_write_targets(arguments, resolve_catalog)
            if not targets:
                continue
            columns, hidden = _written_columns(arguments)
            if hidden:
                for target in targets:
                    hidden_columns[target] = max(hidden_columns.get(target, 0), hidden)
            for name, refs in columns:
                sources: Set[Tuple[SparkTableRef, str]] = set()
                for ref in refs:
                    sources |= session.resolve(ref)
                if not sources:
                    continue
                for target in targets:
                    lineage.setdefault(target, {}).setdefault(name, set()).update(
                        source for source in sources if source[0] != target
                    )
    return lineage, hidden_columns
