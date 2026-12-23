# A Spark plan credits every table read earlier in the run to the next write,
# so a notebook that loads many tables up front reports sources its output
# does not use. The source text shows which dataframe each write uses; the
# caller keeps a narrowed edge only when the executed plans saw it too.

import ast
import logging
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    SparkTableRef,
)

logger = logging.getLogger(__name__)

_WRITE_METHODS = frozenset({"save", "saveAsTable", "insertInto"})
_DELTA_READS = frozenset({"forName", "forPath"})
# Methods whose arguments are dataframes feeding the result.
_COMBINE_METHODS = frozenset(
    {
        "join",
        "crossJoin",
        "union",
        "unionAll",
        "unionByName",
        "intersect",
        "intersectAll",
        "subtract",
        "exceptAll",
    }
)


@dataclass(frozen=True)
class CodeTable:
    """A table named by the notebook source, before a run resolves its path."""

    table: str
    schema: Optional[str] = None


@dataclass
class ReconciledLineage:
    lineage: Dict[SparkTableRef, Set[SparkTableRef]]
    # Outputs whose sources now come from the code. Every other output in
    # ``lineage`` kept its plan sources because the code did not attribute it.
    attributed: Set[SparkTableRef]


def extract_notebook_code_lineage(
    source: str,
) -> Optional[Dict[CodeTable, Set[CodeTable]]]:
    """Map each table the notebook writes to the tables that write uses.

    Only Python is read. fabricGitSource stores ``%%sql`` and other magic
    cells as ``# MAGIC`` comments, so SQL cells are not parsed and their
    outputs keep the Spark-plan lineage.

    Returns None when ``source`` is not parseable Python, so the caller can
    keep the Spark-plan lineage unchanged. An empty dict means the code parsed
    and contains no writes.
    """
    try:
        tree = ast.parse(source)
    except SyntaxError:
        try:
            tree = ast.parse(_strip_magics(source))
        except SyntaxError:
            logger.debug(
                "Notebook source is not parseable Python; skipping code lineage"
            )
            return None

    return _Extractor().extract(tree.body)


def reconcile_spark_lineage(
    code_lineage: Dict[CodeTable, Set[CodeTable]],
    execution: Dict[SparkTableRef, Set[SparkTableRef]],
    normalize: Callable[[str], str],
) -> ReconciledLineage:
    """Narrow the executed plans' sources for each output the code accounts for.

    Every output the plans recorded is kept. Only an output the code writes
    has its sources replaced, by the code's sources that the plans also saw.
    The parser cannot see every write (``%%sql`` cells, ``spark.sql``, Delta
    merges, names built in loops), so an output it misses keeps the plan's
    sources instead of being dropped. A table name is resolved to the
    ``SparkTableRef`` the plans recorded, which carries the workspace and
    lakehouse the source text never spells out.
    """
    reads: List[SparkTableRef] = []
    writes: List[SparkTableRef] = []
    for output, inputs in execution.items():
        writes.append(output)
        reads.extend(inputs)
    # An intermediate table written by this notebook can be a later job's input.
    run_pool = reads + writes

    narrowed: Dict[SparkTableRef, Set[SparkTableRef]] = {}
    for target, sources in code_lineage.items():
        outputs = _resolve(target, writes, normalize)
        if not outputs:
            continue
        for output in outputs:
            # The source text names a table, not its lakehouse. Look among the
            # tables this output's plans read first: matching `orders` against
            # the whole run would also pick up another lakehouse's `orders`,
            # an edge no plan recorded.
            output_pool = list(execution.get(output, ())) + writes
            resolved: Set[SparkTableRef] = set()
            for source in sources:
                resolved.update(
                    _resolve(source, output_pool, normalize)
                    or _resolve(source, run_pool, normalize)
                )
            resolved.discard(output)
            narrowed.setdefault(output, set()).update(resolved)

    reconciled = {output: set(inputs) for output, inputs in execution.items()}
    attributed: Set[SparkTableRef] = set()
    for output, inputs in narrowed.items():
        # No resolvable sources means the code's dataframe lineage was not
        # visible, not that the write has no inputs. Keep the plan's.
        if inputs:
            reconciled[output] = inputs
            attributed.add(output)
    return ReconciledLineage(lineage=reconciled, attributed=attributed)


def _resolve(
    code: CodeTable,
    pool: Iterable[SparkTableRef],
    normalize: Callable[[str], str],
) -> List[SparkTableRef]:
    def key(name: str) -> str:
        # Spark SQL identifiers are case-insensitive, so `Gold.Dim_User` in the
        # code is the plan's `gold.dim_user` whatever the URN casing setting.
        return normalize(name).lower()

    table_hits = [ref for ref in pool if key(ref.table) == key(code.table)]
    if code.schema is not None:
        schema_hits = [
            ref
            for ref in table_hits
            if ref.schema is not None and key(ref.schema) == key(code.schema)
        ]
        if schema_hits:
            table_hits = schema_hits
    unique: List[SparkTableRef] = []
    seen: Set[SparkTableRef] = set()
    for ref in table_hits:
        if ref not in seen:
            seen.add(ref)
            unique.append(ref)
    return unique


def _strip_magics(source: str) -> str:
    """Blank raw ``%`` and ``!`` lines, such as a ``%pip install`` left
    uncommented, so ``ast.parse`` can read the rest of the source.

    Only used when the source does not parse as is, because it also blanks
    such lines inside triple-quoted strings.
    """
    kept: List[str] = []
    for line in source.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("%") or stripped.startswith("!"):
            kept.append("")
        else:
            kept.append(line)
    return "\n".join(kept)


def _code_table(text: str) -> Optional[CodeTable]:
    parts = [part for part in text.strip().strip("`").split("/") if part]
    if not parts:
        return None
    if "Tables" in parts:
        after = parts[parts.index("Tables") + 1 :]
        if len(after) >= 2:
            return CodeTable(table=after[-1], schema=after[-2])
        if len(after) == 1:
            return CodeTable(table=after[0])
        return None
    if len(parts) == 1 and "/" not in text:
        dotted = [part for part in parts[0].split(".") if part]
        if len(dotted) >= 2:
            return CodeTable(table=dotted[-1], schema=dotted[-2])
        if dotted:
            return CodeTable(table=dotted[0])
    return CodeTable(table=parts[-1])


def _eval_tail(expr: ast.AST, env: Dict[str, str]) -> Optional[str]:
    """Known suffix of a string expression.

    An unknown interpolation resets the suffix. ``f"{runtime}/Tables/silver/orders"``
    therefore still ends in the table name.
    """
    if isinstance(expr, ast.Constant):
        return expr.value if isinstance(expr.value, str) else None
    if isinstance(expr, ast.Name):
        return env.get(expr.id)
    if isinstance(expr, ast.JoinedStr):
        acc = ""
        for part in expr.values:
            if isinstance(part, ast.Constant) and isinstance(part.value, str):
                acc += part.value
            elif isinstance(part, ast.FormattedValue):
                inner = _eval_tail(part.value, env)
                if inner is None:
                    acc = ""
                else:
                    acc += inner
            else:
                acc = ""
        return acc
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
        right = _eval_tail(expr.right, env)
        if right is None:
            return None
        left = _eval_tail(expr.left, env)
        return right if left is None else left + right
    return None


def _code_table_from_expr(expr: ast.expr, env: Dict[str, str]) -> Optional[CodeTable]:
    tail = _eval_tail(expr, env)
    if tail is None or not tail.strip():
        return None
    return _code_table(tail)


def _chain_has(expr: ast.AST, attr: str) -> bool:
    seen: Set[int] = set()
    current: Optional[ast.AST] = expr
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, ast.Attribute):
            if current.attr == attr:
                return True
            current = current.value
        elif isinstance(current, ast.Call):
            current = current.func
        else:
            return False
    return False


def _root_name(expr: Optional[ast.AST]) -> Optional[str]:
    current = expr
    while isinstance(current, (ast.Attribute, ast.Subscript, ast.Call)):
        if isinstance(current, (ast.Attribute, ast.Subscript)):
            current = current.value
        elif isinstance(current.func, ast.Attribute):
            current = current.func.value
        else:
            return None
    if isinstance(current, ast.Name):
        return current.id
    return None


def _chain_base(expr: ast.AST) -> ast.AST:
    """Innermost node of an attribute / call / subscript chain."""
    current = expr
    while True:
        if isinstance(current, (ast.Attribute, ast.Subscript)):
            current = current.value
        elif isinstance(current, ast.Call) and isinstance(current.func, ast.Attribute):
            current = current.func.value
        else:
            return current


def _write_receiver(expr: ast.AST) -> Optional[ast.expr]:
    """Dataframe expression under a ``.write`` attribute."""
    current: ast.AST = expr
    while isinstance(current, (ast.Attribute, ast.Call)):
        if isinstance(current, ast.Attribute):
            if current.attr == "write":
                return current.value
            current = current.value
        else:
            current = current.func
    return None


def _read_table(call: ast.Call, env: Dict[str, str]) -> Optional[CodeTable]:
    func = call.func
    if not isinstance(func, ast.Attribute):
        return None
    if func.attr in _DELTA_READS:
        # DeltaTable.forName(spark, "lh.orders") / DeltaTable.forPath(spark, path)
        if len(call.args) < 2:
            return None
        return _code_table_from_expr(call.args[1], env)
    if func.attr == "table" and isinstance(func.value, ast.Name):
        # spark.table("orders")
        if not call.args:
            return None
        return _code_table_from_expr(call.args[0], env)
    if func.attr not in {
        "load",
        "table",
        "csv",
        "parquet",
        "json",
        "orc",
    }:
        return None
    if not _chain_has(func.value, "read"):
        return None
    if not call.args:
        return None
    return _code_table_from_expr(call.args[0], env)


def _same_table(left: CodeTable, right: CodeTable) -> bool:
    # Case-insensitive, like Spark SQL identifiers.
    if left.table.lower() != right.table.lower():
        return False
    if left.schema is None or right.schema is None:
        return True
    return left.schema.lower() == right.schema.lower()


def _rooted_in_frame(expr: ast.AST, frames: Dict[str, Set[CodeTable]]) -> bool:
    root = _root_name(expr)
    return root is not None and root in frames


class _Extractor:
    def __init__(self) -> None:
        self.lineage: Dict[CodeTable, Set[CodeTable]] = {}
        self._frames: Dict[str, Set[CodeTable]] = {}
        self._produced: Dict[str, Set[CodeTable]] = {}
        # Names whose dataframe lineage is not fully visible (spark.sql, a
        # helper's return value). A write that uses one keeps its plan sources.
        self._opaque: Set[str] = set()
        self._opaque_targets: Set[CodeTable] = set()
        self._strings: Dict[str, str] = {}
        # function name -> (dataframe param, path param, dataframe index, path index)
        self._writers: Dict[str, Tuple[str, str, int, int]] = {}

    def extract(self, stmts: List[ast.stmt]) -> Dict[CodeTable, Set[CodeTable]]:
        self.walk(stmts)
        for target in self._opaque_targets:
            # No sources tells the reconciler to keep the plan's.
            self.lineage[target] = set()
        return self.lineage

    def walk(self, stmts: List[ast.stmt]) -> None:
        for stmt in stmts:
            self._stmt(stmt)

    def _stmt(self, stmt: ast.stmt) -> None:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            writer = _writer_params(stmt)
            if writer is not None:
                self._writers[stmt.name] = writer
            return
        if isinstance(stmt, ast.ClassDef):
            return
        if isinstance(stmt, ast.Assign):
            self._writes_in(stmt.value)
            for target in stmt.targets:
                if isinstance(target, ast.Name):
                    self._bind(target.id, stmt.value)
            return
        if (
            isinstance(stmt, ast.AnnAssign)
            and isinstance(stmt.target, ast.Name)
            and stmt.value is not None
        ):
            self._writes_in(stmt.value)
            self._bind(stmt.target.id, stmt.value)
            return
        if isinstance(stmt, ast.Expr):
            self._writes_in(stmt.value)
            return
        if isinstance(stmt, ast.If):
            self.walk(stmt.body)
            self.walk(stmt.orelse)
            return
        if isinstance(stmt, (ast.For, ast.AsyncFor, ast.While)):
            self.walk(stmt.body)
            self.walk(stmt.orelse)
            return
        if isinstance(stmt, (ast.With, ast.AsyncWith)):
            self.walk(stmt.body)
            return
        if isinstance(stmt, ast.Try):
            self.walk(stmt.body)
            for handler in stmt.handlers:
                self.walk(handler.body)
            self.walk(stmt.orelse)
            self.walk(stmt.finalbody)

    def _bind(self, name: str, value: ast.expr) -> None:
        reads, produced = self._collect(value)
        tail = _eval_tail(value, self._strings)
        if tail is not None:
            self._strings[name] = tail
        else:
            self._strings.pop(name, None)
        if self._is_opaque(value):
            self._opaque.add(name)
        else:
            self._opaque.discard(name)
        if reads or produced or _rooted_in_frame(value, self._frames):
            self._frames[name] = reads
            self._produced[name] = produced
        else:
            self._frames.pop(name, None)
            self._produced.pop(name, None)

    def _writes_in(self, expr: ast.AST) -> None:
        if isinstance(expr, ast.Call):
            self._record_save(expr)
            self._record_writer_call(expr)
        for child in ast.iter_child_nodes(expr):
            self._writes_in(child)

    def _record_save(self, call: ast.Call) -> None:
        func = call.func
        if not isinstance(func, ast.Attribute) or func.attr not in _WRITE_METHODS:
            return
        if not _chain_has(func.value, "write"):
            return
        if not call.args:
            return
        target = _code_table_from_expr(call.args[0], self._strings)
        if target is None:
            return
        df_expr = _write_receiver(func.value)
        if df_expr is None:
            return
        self._add_edge(target, df_expr)

    def _record_writer_call(self, call: ast.Call) -> None:
        if not isinstance(call.func, ast.Name):
            return
        df_expr, path_expr = self._writer_args(call)
        if df_expr is None or path_expr is None:
            return
        target = _code_table_from_expr(path_expr, self._strings)
        if target is None:
            return
        self._add_edge(target, df_expr)

    def _writer_args(
        self, call: ast.Call
    ) -> Tuple[Optional[ast.expr], Optional[ast.expr]]:
        assert isinstance(call.func, ast.Name)
        # Only helpers defined in this notebook that save a parameter count as
        # writes. A call to an unknown function with a dataframe and a Tables
        # path (validate(df, path), log_write(df, target)) is not evidence of a
        # write, and an output the code misses keeps its plan lineage anyway.
        writer = self._writers.get(call.func.id)
        if writer is None:
            return None, None
        df_name, path_name, df_index, path_index = writer
        return (
            _argument(call, df_name, df_index),
            _argument(call, path_name, path_index),
        )

    def _add_edge(self, target: CodeTable, df_expr: ast.expr) -> None:
        reads, produced = self._collect(df_expr)
        sources = {
            source for source in reads | produced if not _same_table(source, target)
        }
        self.lineage.setdefault(target, set()).update(sources)
        if self._is_opaque(df_expr):
            self._opaque_targets.add(target)
        root = _root_name(df_expr)
        if root is not None:
            self._produced.setdefault(root, set()).add(target)

    def _is_opaque(self, expr: ast.AST) -> bool:
        """Whether part of the dataframe behind ``expr`` comes from a source
        the parser cannot see, so its reads would be incomplete."""
        base = _chain_base(expr)
        if isinstance(base, ast.Call) and isinstance(base.func, ast.Name):
            # load_orders().filter(...): a helper's dataframe has unknown reads.
            return True
        for node in ast.walk(expr):
            if isinstance(node, ast.Name) and node.id in self._opaque:
                return True
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if not isinstance(func, ast.Attribute):
                continue
            if func.attr == "sql":
                return True
            if func.attr in _COMBINE_METHODS:
                for arg in node.args:
                    root = _root_name(arg)
                    if isinstance(arg, (ast.Name, ast.Attribute, ast.Call)) and (
                        root is None or root not in self._frames
                    ):
                        if not self._collect(arg)[0]:
                            return True
        return False

    def _collect(self, expr: ast.AST) -> Tuple[Set[CodeTable], Set[CodeTable]]:
        reads: Set[CodeTable] = set()
        produced: Set[CodeTable] = set()
        if isinstance(expr, ast.Name):
            reads.update(self._frames.get(expr.id, ()))
            produced.update(self._produced.get(expr.id, ()))
            return reads, produced
        if isinstance(expr, ast.Call):
            read = _read_table(expr, self._strings)
            if read is not None:
                reads.add(read)
        for child in ast.iter_child_nodes(expr):
            child_reads, child_produced = self._collect(child)
            reads.update(child_reads)
            produced.update(child_produced)
        return reads, produced


def _writer_params(
    fn: ast.FunctionDef | ast.AsyncFunctionDef,
) -> Optional[Tuple[str, str, int, int]]:
    """Return dataframe and path parameters when the function saves one of them."""
    params = [arg.arg for arg in [*fn.args.posonlyargs, *fn.args.args]]
    for node in ast.walk(fn):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        func = node.func
        if not isinstance(func, ast.Attribute) or func.attr not in _WRITE_METHODS:
            continue
        if not _chain_has(func.value, "write"):
            continue
        path = node.args[0]
        df_expr = _write_receiver(func.value)
        root = _root_name(df_expr)
        if not isinstance(path, ast.Name) or path.id not in params:
            continue
        if root is None or root not in params:
            continue
        return root, path.id, params.index(root), params.index(path.id)
    return None


def _argument(call: ast.Call, name: str, index: int) -> Optional[ast.expr]:
    for keyword in call.keywords:
        if keyword.arg == name:
            return keyword.value
    if index < len(call.args):
        return call.args[index]
    return None
