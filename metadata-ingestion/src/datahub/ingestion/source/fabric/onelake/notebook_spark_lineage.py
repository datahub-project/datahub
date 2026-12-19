import base64
import binascii
import logging
import re
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

from datahub.ingestion.source.fabric.common.urn_generator import make_onelake_urn

logger = logging.getLogger(__name__)

# Only OneLake table paths map to datasets this connector ingests. Internal
# Spark scratch paths (shuffle, lakehouse-warmup, app logs) live on the
# capacity's own storage account host and are ignored.
_ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"

# abfss://{workspaceId}@{host}/{itemId}/Tables/{schema}/{table}/...
# The workspace id is the storage container; the lakehouse/warehouse GUID is the
# first path segment. Capturing stops before the per-table structural suffix
# (`/_delta_log`, partition dirs, data files) handled by _table_segments().
_ABFSS_RE = re.compile(
    r"abfss://(?P<workspace>[0-9a-fA-F-]+)@(?P<host>[^/]+)/(?P<path>[^\s,\]\)]+)"
)

# A name-form path (`<lakehouse>.Lakehouse/Tables/...`) would build a URN that no
# ingested table has, so only GUID item ids map to datasets.
_GUID_RE = re.compile(r"^[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")

# A plan node whose Arguments expose the write target via `path=<abfss...>`.
# Delta/Parquet/datasource writes all surface the sink this way; reads surface
# their location through FileScan/Scan nodes without a `path=` key.
_WRITE_PATH_RE = re.compile(r"path=(?P<path>abfss://[^\s,\]\)]+)")

# Spark write nodes that target a catalog table rather than a `path=` sink.
# Physical plans prefix and suffix the logical names (AtomicReplaceTableAsSelect,
# OverwriteByExpressionExecV1), so the match allows both.
_CATALOG_WRITE_RE = re.compile(
    r"\b(?:Atomic)?(InsertIntoHadoopFsRelationCommand"
    r"|CreateDataSourceTableAsSelectCommand"
    r"|CreateTableAsSelect|ReplaceTableAsSelect|AppendData|OverwriteByExpression"
    r"|OverwritePartitionsDynamic|MergeIntoCommand|MergeIntoTable"
    r"|InsertIntoStatement|WriteToDataSourceV2)(?:Exec(?:V\d+)?)?\b"
)

# A plan node header, `(3) AtomicReplaceTableAsSelect` or
# `(1) Execute InsertIntoHadoopFsRelationCommand`, and its arguments line.
_PLAN_NODE_RE = re.compile(r"^\((?P<num>\d+)\) (?:Execute )?(?P<node>\S+)")
_PLAN_ARGUMENTS_PREFIX = "Arguments: "

# Fabric names a catalog table `<namespace>.<table>`, where the namespace is the
# base32hex of `<catalog>%<workspace>%<item>[%<schema>]` (lowercase, unpadded).
_CATALOG_IDENT_RE = re.compile(
    r"(?<![\w.@])`?(?P<namespace>[0-9a-v]{16,})`?\.`?(?P<table>[A-Za-z0-9_]+)`?"
)
_NAMESPACE_SEPARATOR = "%"

# (workspace name, item name) -> (workspace id, item id), or None if unknown.
CatalogResolver = Callable[[str, str], Optional[Tuple[str, str]]]

# Structural suffixes that are not part of the logical table name.
_NON_TABLE_SEGMENT_RE = re.compile(
    r"^(_delta_log$|_temporary$|_change_data$|deletion_vector_|part-|.*=.*"
    r"|.*\.(parquet|json|csv|snappy|bin))"
)


@dataclass(frozen=True)
class SparkTableRef:
    """A OneLake table identity extracted from a resolved abfss path.

    Mirrors the GUID-based dataset naming the connector uses
    (``{workspaceGUID}.{itemGUID}.{schema}.{table}``), so a ref maps straight
    to the dataset URN of an already-ingested table.
    """

    workspace_id: str
    item_id: str
    table: str
    schema: Optional[str]

    def to_urn(
        self,
        env: str,
        platform_instance: Optional[str],
        normalize: Callable[[str], str] = lambda name: name,
    ) -> str:
        # The schema/table names must be normalized the same way the source
        # normalizes ingested table names (see FabricOneLakeSource._norm), or a
        # ref built from a Spark path will not match the registered dataset URN
        # when convert_urns_to_lowercase is on (e.g. a plan's `dim_User` vs the
        # ingested `dim_user`), silently dropping the lineage edge.
        return make_onelake_urn(
            workspace_id=self.workspace_id,
            item_id=self.item_id,
            table_name=normalize(self.table),
            schema_name=normalize(self.schema) if self.schema else None,
            env=env,
            platform_instance=platform_instance,
        )


def _ref_from_path(workspace_id: str, path: str) -> Optional[SparkTableRef]:
    """Parse ``{itemId}/Tables/{schema}/{table}/...`` into a table ref.

    Returns None when the path is not an OneLake ``/Tables/`` path (e.g. a
    ``/Files/`` path, which this connector does not model as a dataset).
    """
    parts = path.strip("/").split("/")
    # Only `<item>/Tables/...`: a folder named Tables under Files is not a table.
    if len(parts) < 3 or parts[1] != "Tables":
        return None
    item_id = parts[0]
    if not _GUID_RE.match(item_id) or not _GUID_RE.match(workspace_id):
        return None
    # Drop the structural suffix (_delta_log, partition dirs, data files).
    logical = []
    for seg in parts[2:]:
        if _NON_TABLE_SEGMENT_RE.match(seg):
            break
        logical.append(seg)
    if not logical:
        return None
    # OneLake tables are at most schema/table deep; a single segment is a
    # schemaless lakehouse table.
    schema = logical[0] if len(logical) >= 2 else None
    table = logical[1] if len(logical) >= 2 else logical[0]
    return SparkTableRef(
        workspace_id=workspace_id,
        item_id=item_id,
        table=table,
        schema=schema,
    )


def _decode_catalog_namespace(namespace: str) -> Optional[List[str]]:
    padded = namespace.upper() + "=" * (-len(namespace) % 8)
    try:
        text = base64.b32hexdecode(padded).decode("utf-8")
    except (binascii.Error, ValueError):
        return None
    parts = text.split(_NAMESPACE_SEPARATOR)
    # catalog, workspace, item and, in a schema-enabled lakehouse, schema.
    return parts if len(parts) in (3, 4) and all(parts) else None


def _write_node_arguments(plan: str) -> Iterable[str]:
    """The ``Arguments:`` line of each catalog write node in a formatted plan."""
    node: Optional[str] = None
    for line in plan.splitlines():
        header = _PLAN_NODE_RE.match(line)
        if header:
            node = header.group("node")
        elif node and line.startswith(_PLAN_ARGUMENTS_PREFIX):
            if _CATALOG_WRITE_RE.fullmatch(node):
                yield line[len(_PLAN_ARGUMENTS_PREFIX) :]
            node = None


def _catalog_outputs(plan: str, resolve: CatalogResolver) -> Set[SparkTableRef]:
    """OneLake tables a catalog write (``saveAsTable``) names in its arguments."""
    outputs: Set[SparkTableRef] = set()
    for arguments in _write_node_arguments(plan):
        outputs |= catalog_write_targets(arguments, resolve)
    return outputs


def catalog_write_targets(
    arguments: str, resolve: CatalogResolver
) -> Set[SparkTableRef]:
    """OneLake tables named in one catalog write node's arguments."""
    outputs: Set[SparkTableRef] = set()
    for m in _CATALOG_IDENT_RE.finditer(arguments):
        parts = _decode_catalog_namespace(m.group("namespace"))
        if parts is None:
            continue
        ids = resolve(parts[1], parts[2])
        if ids is None:
            logger.debug(
                "Spark catalog write to %s.%s does not match a scanned item",
                parts[1],
                parts[2],
            )
            continue
        outputs.add(
            SparkTableRef(
                workspace_id=ids[0],
                item_id=ids[1],
                table=m.group("table"),
                schema=parts[3] if len(parts) == 4 else None,
            )
        )
    return outputs


def _plan_outputs(
    plan: str, resolve_catalog: Optional[CatalogResolver] = None
) -> Set[SparkTableRef]:
    """OneLake tables written by a plan, via a ``path=<abfss...>`` sink or a
    catalog table name."""
    outputs: Set[SparkTableRef] = (
        _catalog_outputs(plan, resolve_catalog) if resolve_catalog else set()
    )
    for m in _WRITE_PATH_RE.finditer(plan):
        abfss = _ABFSS_RE.match(m.group("path"))
        if abfss is None or abfss.group("host") != _ONELAKE_HOST:
            continue
        ref = _ref_from_path(abfss.group("workspace"), abfss.group("path"))
        if ref is not None:
            outputs.add(ref)
    return outputs


def _plan_table_refs(plan: str) -> Set[SparkTableRef]:
    """Every OneLake table a plan references, read or written."""
    refs: Set[SparkTableRef] = set()
    for m in _ABFSS_RE.finditer(plan):
        if m.group("host") != _ONELAKE_HOST:
            continue
        ref = _ref_from_path(m.group("workspace"), m.group("path"))
        if ref is not None:
            refs.add(ref)
    return refs


def extract_spark_lineage(
    plan_descriptions: Iterable[str],
    resolve_catalog: Optional[CatalogResolver] = None,
) -> Dict[SparkTableRef, Set[SparkTableRef]]:
    """Map each written OneLake table to the tables that fed it, within a run.

    ``plan_descriptions`` are one Spark session's SQL executions in chronological
    order. A notebook commonly reads a table in one execution
    (``spark.read.table(A)``) and writes a derived table in a later execution
    whose plan references an in-memory/cached relation rather than ``A``'s path,
    so grouping strictly per execution would drop the ``A -> X`` edge. Instead
    attribution is order-aware: a write is credited with the OneLake tables read
    earlier in the same run plus any scans in its own plan, and the pending-read
    set is reset after each write. This keeps independent, sequential pipelines
    precise (``A -> X`` then ``B -> Y`` do not cross-contaminate) while still
    recovering read-then-write lineage that spans executions.

    A table both read and written by the same write (a delta write reads its own
    transaction log) is treated as an output only, never its own input. Writes
    are identified by the ``path=<abfss...>`` argument that datasource write
    commands emit, or by the table a catalog write (``saveAsTable``) names,
    resolved to workspace and item ids by ``resolve_catalog``. Every other
    OneLake ``/Tables/`` path is a read.
    """
    lineage: Dict[SparkTableRef, Set[SparkTableRef]] = {}
    pending_reads: Set[SparkTableRef] = set()
    for plan in plan_descriptions:
        if not plan:
            continue
        outputs = _plan_outputs(plan, resolve_catalog)
        reads = _plan_table_refs(plan) - outputs
        if not outputs:
            if _CATALOG_WRITE_RE.search(plan):
                # A catalog write (saveAsTable, INSERT INTO, MERGE INTO) names no
                # path sink, so its output is unknown. Its reads belong to it,
                # not to the next path write.
                pending_reads = set()
            else:
                pending_reads |= reads
            continue
        inputs = pending_reads | reads
        for output in outputs:
            lineage.setdefault(output, set()).update(inputs - {output})
        pending_reads = set()
    return lineage
