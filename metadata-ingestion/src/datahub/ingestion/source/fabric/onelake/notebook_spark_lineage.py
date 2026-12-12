"""Derive notebook table lineage from executed Spark physical plans.

Fabric exposes no notebook lineage API, and the notebook source text hides the
tables it touches when paths are supplied as run-time parameters, e.g.
``spark.read.format("delta").load(f"{source}{table}")`` or
``DeltaTable.forPath(spark, target)``. The concrete OneLake paths only exist
once the notebook runs.

The Fabric Spark monitoring API exposes the Spark History Server for each
notebook run. Its SQL execution plans record the *resolved* ``abfss://`` paths
that were actually read and written, which is exactly the lineage the source
text hides. This module turns those plan descriptions into OneLake dataset
URNs.
"""

import logging
import re
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, Optional, Set

from datahub.ingestion.source.fabric.common.urn_generator import (
    make_onelake_file_urn,
    make_onelake_urn,
)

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

# A plan node whose Arguments expose the write target via `path=<abfss...>`.
# Delta/Parquet/datasource writes all surface the sink this way; reads surface
# their location through FileScan/Scan nodes without a `path=` key.
_WRITE_PATH_RE = re.compile(r"path=(?P<path>abfss://[^\s,\]\)]+)")

# A MERGE's target inside a `Delta[...]` argument. Spark truncates the path from
# the left to a fixed width, so the workspace GUID and even the start of the
# OneLake host (`onelake.d`) can be elided (e.g. `... fs.fabric.microsoft.com/<item>/Tables/...`).
_DELTA_TARGET_RE = re.compile(
    r"Delta\[[^\]]*?(?:(?P<ws>[0-9a-fA-F-]+)@)?"
    r"[a-z0-9.-]*fabric\.microsoft\.com/(?P<path>[^\s,\]\)]+)"
)

# Structural suffixes that are not part of the logical table name.
_NON_TABLE_SEGMENT_RE = re.compile(
    r"^(_delta_log$|_temporary$|part-|.*=.*|.*\.(parquet|json|csv|snappy))"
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
    is_file: bool = False

    def to_urn(
        self,
        env: str,
        platform_instance: Optional[str],
        normalize: Callable[[str], str] = lambda name: name,
    ) -> str:
        if self.is_file:
            return make_onelake_file_urn(
                workspace_id=self.workspace_id,
                item_id=self.item_id,
                file_path=normalize(self.table),
                env=env,
                platform_instance=platform_instance,
            )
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


def _ref_from_path(
    workspace_id: str, path: str, *, include_files: bool = False
) -> Optional[SparkTableRef]:
    """Parse ``{itemId}/Tables/{schema}/{table}/...`` into a table ref.

    When ``include_files=True``, also parses ``{itemId}/Files/...`` paths into
    a folder-level file ref, collapsing partition dirs and data part-files.
    """
    parts = path.strip("/").split("/")
    if "Tables" in parts:
        item_id = parts[0]
        tables_idx = parts.index("Tables")
        # Drop the structural suffix (_delta_log, partition dirs, data files).
        logical = []
        for seg in parts[tables_idx + 1 :]:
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

    if include_files and "Files" in parts:
        item_id = parts[0]
        files_idx = parts.index("Files")
        after_files = parts[files_idx + 1 :]
        logical = []
        for seg in after_files:
            if _NON_TABLE_SEGMENT_RE.match(seg):
                break
            logical.append(seg)
        if not logical and after_files:
            first = after_files[0]
            if not first.startswith(("_delta_log", "_temporary", "part-")):
                logical.append(first)
        file_path = "/".join(["Files", *logical])
        return SparkTableRef(
            workspace_id=workspace_id,
            item_id=item_id,
            table=file_path,
            schema=None,
            is_file=True,
        )

    return None


def _merge_target_refs(plan: str, workspace_id: Optional[str]) -> Set[SparkTableRef]:
    """The Delta table a `MergeIntoCommand` writes to.

    A MERGE's sink has no `path=` argument. Its Arguments name the target as
    `Delta[version=N, ... <workspace tail>@onelake.dfs.../<item>/Tables/...]`.
    Spark elides the start of the workspace GUID there, so only the tail is
    present; it is resolved to ``workspace_id`` when that tail matches, and
    skipped otherwise rather than guessed.
    """
    if "MergeIntoCommand" not in plan or workspace_id is None:
        return set()
    refs: Set[SparkTableRef] = set()
    for m in _DELTA_TARGET_RE.finditer(plan):
        tail = m.group("ws")
        if tail and not workspace_id.lower().endswith(tail.lower()):
            continue
        ref = _ref_from_path(workspace_id, m.group("path"))
        if ref is not None:
            refs.add(ref)
    return refs


def _plan_outputs(
    plan: str,
    *,
    include_files: bool = False,
    workspace_id: Optional[str] = None,
) -> Set[SparkTableRef]:
    """OneLake tables (and optionally file paths) written by a plan.

    MERGE targets are only recognized with ``include_files`` on, so the default
    table lineage is unchanged.
    """
    outputs: Set[SparkTableRef] = set()
    for m in _WRITE_PATH_RE.finditer(plan):
        abfss = _ABFSS_RE.match(m.group("path"))
        if abfss is None or abfss.group("host") != _ONELAKE_HOST:
            continue
        ref = _ref_from_path(
            abfss.group("workspace"),
            abfss.group("path"),
            include_files=include_files,
        )
        if ref is not None:
            outputs.add(ref)
    if include_files:
        outputs |= _merge_target_refs(plan, workspace_id)
    return outputs


def extract_landing_files(
    plan_descriptions: Iterable[str],
) -> Dict[SparkTableRef, Set[str]]:
    """Individual files a run read from OneLake `/Files/` folders, keyed by folder.

    File names are relative to their folder (e.g. ``year=2026/part-0.parquet``).
    Spark names a file only when it was given that file's path. A read of a whole
    folder appears in the plan as the folder alone, which contributes no files.
    """
    files: Dict[SparkTableRef, Set[str]] = {}
    for plan in plan_descriptions:
        for m in _ABFSS_RE.finditer(plan):
            if m.group("host") != _ONELAKE_HOST:
                continue
            path = m.group("path").strip("/")
            if "/_delta_log" in path:
                continue
            ref = _ref_from_path(m.group("workspace"), path, include_files=True)
            if ref is None or not ref.is_file:
                continue
            _, _, item_relative = path.partition("/")
            if not item_relative.startswith(ref.table + "/"):
                continue
            relative = item_relative[len(ref.table) + 1 :]
            if "." not in relative.rsplit("/", 1)[-1]:
                continue
            files.setdefault(ref, set()).add(relative)
    return files


def _plan_table_refs(plan: str, *, include_files: bool = False) -> Set[SparkTableRef]:
    """Every OneLake table (and optionally file path) a plan references."""
    refs: Set[SparkTableRef] = set()
    for m in _ABFSS_RE.finditer(plan):
        if m.group("host") != _ONELAKE_HOST:
            continue
        path = m.group("path")
        # Transaction-log-only reads (e.g. delta_table.history(), schema checks)
        # are Delta metadata operations, not table data reads.
        if include_files and "/_delta_log" in path:
            continue
        ref = _ref_from_path(
            m.group("workspace"),
            path,
            include_files=include_files,
        )
        if ref is not None:
            refs.add(ref)
    return refs


# Internal Delta MERGE sub-plans that run right after a parent `MergeIntoCommand`
# to materialize the source view or scan/rewrite target files.
_MERGE_CHILD_PLAN_RE = re.compile(
    r"\b(?:WriteMergeDeletionVectors|mergeMaterializedSource)\b"
)

# Delta metadata-only commands (`delta_table.history()`) that are not data reads.
_DELTA_METADATA_PLAN_RE = re.compile(r"\bDescribeDeltaHistory\b")


def extract_spark_lineage(
    plan_descriptions: Iterable[str],
    *,
    include_files: bool = False,
    workspace_id: Optional[str] = None,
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
    commands emit; every other OneLake ``/Tables/`` path is a read. Writes that
    do not expose their sink via ``path=`` (e.g. catalog-table writes) are
    therefore not detected as outputs.
    """
    lineage: Dict[SparkTableRef, Set[SparkTableRef]] = {}
    pending_reads: Set[SparkTableRef] = set()
    # Active `MergeIntoCommand` waiting for its follow-up child plans (source
    # view materialization / target scan). Using the child plans' reads avoids
    # crediting earlier driver-`.collect()`ed control tables to the MERGE target
    # and stops the child plans from leaking into the next unrelated write.
    active_merge_outputs: Set[SparkTableRef] = set()
    active_merge_fallback: Set[SparkTableRef] = set()
    active_merge_child_reads: Set[SparkTableRef] = set()

    def _flush_active_merge() -> None:
        nonlocal active_merge_outputs, active_merge_fallback, active_merge_child_reads
        if not active_merge_outputs:
            return
        chosen = active_merge_child_reads or active_merge_fallback
        for output in active_merge_outputs:
            lineage.setdefault(output, set()).update(chosen - {output})
        active_merge_outputs = set()
        active_merge_fallback = set()
        active_merge_child_reads = set()

    for plan in plan_descriptions:
        if not plan:
            continue
        if include_files and _DELTA_METADATA_PLAN_RE.search(plan):
            continue
        outputs = _plan_outputs(
            plan, include_files=include_files, workspace_id=workspace_id
        )
        all_refs = _plan_table_refs(plan, include_files=include_files)
        reads = all_refs - outputs
        if not outputs:
            if include_files and active_merge_outputs:
                if not all_refs and not _MERGE_CHILD_PLAN_RE.search(plan):
                    continue
                is_merge_child = (
                    bool(_MERGE_CHILD_PLAN_RE.search(plan))
                    or bool(all_refs & active_merge_outputs)
                    or bool(
                        reads
                        and reads.issubset(active_merge_fallback)
                        and any(ref.is_file for ref in reads)
                    )
                )
                if is_merge_child:
                    active_merge_child_reads |= reads - active_merge_outputs
                    continue
                _flush_active_merge()
            if include_files and _MERGE_CHILD_PLAN_RE.search(plan):
                continue
            pending_reads |= reads
            continue
        _flush_active_merge()
        inputs = pending_reads | reads
        if include_files and "MergeIntoCommand" in plan:
            active_merge_outputs = set(outputs)
            active_merge_fallback = inputs
            active_merge_child_reads = set()
        else:
            for output in outputs:
                lineage.setdefault(output, set()).update(inputs - {output})
        pending_reads = set()

    _flush_active_merge()
    return lineage
