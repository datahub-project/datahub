import logging
import re
from collections import defaultdict
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Set,
)

from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.ingestion.source.sqlmesh.base import SqlmeshSourceBase
from datahub.ingestion.source.sqlmesh.compat import (
    SqlmeshContextType,
    SqlmeshModel,
)
from datahub.ingestion.source.sqlmesh.models import (
    _EffectiveProjectConfig,
)
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    DatasetLineageTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from datahub.metadata.schema_classes import (
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
)

logger = logging.getLogger(__name__)

# Keeps one long parser error (sqlglot can echo the whole query) from swamping
# the report entry that lists a model's failed columns.
_MAX_REASON_LENGTH = 200
# Columns named per reason in the failure warning; the rest are counted. The
# total is report.num_column_lineage_parse_failures, and
# report.column_lineage_failures keeps a sample of the names.
_MAX_FAILED_COLUMNS_SHOWN = 10
# Reasons named in that warning, so a wide model failing for many different
# reasons doesn't make one huge entry.
_MAX_FAILURE_REASONS_SHOWN = 10


def _failure_reason(e: BaseException, column: str) -> str:
    lines = str(e).strip().splitlines()
    reason = lines[0].strip() if lines else ""
    # SQLMesh names the column in its most common error ("Cannot find column
    # 'X' in query."); take it out so columns failing the same way share one
    # reason in the report.
    reason = re.sub(
        rf"(['\"`]){re.escape(column)}\1", "<column>", reason, flags=re.IGNORECASE
    )
    if type(e).__module__ == "builtins":
        # Keeps an AttributeError from a sqlglot API change from reading like
        # a problem with the model's SQL. SQLMesh's and sqlglot's own errors
        # already read as SQL problems.
        reason = f"{type(e).__name__}: {reason}" if reason else type(e).__name__
    if not reason:
        return type(e).__name__
    if len(reason) > _MAX_REASON_LENGTH:
        return reason[: _MAX_REASON_LENGTH - 3] + "..."
    return reason


class LineageMixin(SqlmeshSourceBase):
    def _dep_effective(
        self,
        dep_name: str,
        effective: _EffectiveProjectConfig,
        sqlmesh_ctx: "SqlmeshContextType",
        referrer: Optional["SqlmeshModel"] = None,
    ) -> _EffectiveProjectConfig:
        """Gateway-effective config that owns a dependency.

        Falls back to the caller's config for undeclared deps, where we have no
        better signal. Callers must use this — not their own effective — when
        building a dep's FQN, so the name they filter on is the same name the
        emitted URN is built from.
        """
        dep_model = self._get_model(sqlmesh_ctx, dep_name, referrer)
        return (
            self._effective_for_model(dep_model) if dep_model is not None else effective
        )

    def _resolve_dep_urn(
        self,
        model_name: str,
        dep_name: str,
        effective: _EffectiveProjectConfig,
        sqlmesh_ctx: "SqlmeshContextType",
        record: bool = True,
        referrer: Optional["SqlmeshModel"] = None,
    ) -> Optional[str]:
        """
        Map a dependency name to the correct DataHub URN using 3-category logic.

        Category 1 — managed model: sqlmesh URN
        Category 2 — declared external (EXTERNAL kind): sqlmesh URN by default,
                      warehouse URN when skip_external_models_in_lineage=True
        Category 3 — undeclared implicit (get_model returns None): warehouse URN

        When the dep's warehouse platform can't be resolved, a warehouse URN would
        name a dataset no connector emits: a skipped external model keeps its
        sqlmesh URN instead, and undeclared or kind-filtered deps return None so
        callers drop the edge.

        For multi-gateway projects: the dep's OWN gateway determines its
        warehouse URN, not the caller's gateway. If the dep is in our model
        map we resolve via _effective_for_model(dep_model); otherwise we
        fall back to the caller's effective (the dep is undeclared and we
        have no better signal).

        ``record`` gates the report counters (category-3 refs and drops for an
        unresolved platform). Table lineage visits each dep exactly once, so it
        records; column lineage revisits the same deps once per column and must
        not inflate the numbers.
        """
        dep_model = self._get_model(sqlmesh_ctx, dep_name, referrer)
        dep_effective = self._dep_effective(dep_name, effective, sqlmesh_ctx, referrer)
        dep_fqn = self._build_logical_fqn(dep_name, dep_effective, referrer)
        platform_resolved = self._has_resolved_platform(dep_effective)

        if dep_model is None:
            logger.debug(
                "Dep %r not in SQLMesh context; routing lineage to warehouse URN",
                dep_name,
            )
            if not platform_resolved:
                self._record_unresolved_drop(model_name, dep_name, record)
                return None
            if record:
                self.report.num_undeclared_upstream_refs += 1
            return self._make_warehouse_urn(dep_fqn, dep_effective, managed=False)

        is_external = self._is_external(dep_model)
        if (
            is_external
            and self.config.skip_external_models_in_lineage
            and platform_resolved
        ):
            return self._make_warehouse_urn(dep_fqn, dep_effective, managed=False)
        if self._is_filtered_by_kind(dep_model):
            # Excluded from ingestion by model_kind_filter, so no sqlmesh entity
            # was emitted for it. Point at the warehouse table instead of a
            # sqlmesh URN that would dangle.
            if not platform_resolved:
                self._record_unresolved_drop(model_name, dep_name, record)
                return None
            return self._make_warehouse_urn(
                dep_fqn, dep_effective, managed=not is_external
            )
        return self._make_sqlmesh_urn(dep_fqn, dep_effective)

    def _record_unresolved_drop(
        self, model_name: str, dep_name: str, record: bool
    ) -> None:
        # The platform warning says why; this records which edges it cost.
        if record:
            self.report.num_upstreams_dropped_unresolved_platform += 1
            self.report.upstreams_dropped_unresolved_platform.append(
                f"{model_name} -> {dep_name}"
            )

    def _build_upstreams(
        self,
        model: "SqlmeshModel",
        effective: _EffectiveProjectConfig,
        sqlmesh_ctx: "SqlmeshContextType",
    ) -> Optional[UpstreamLineageClass]:
        # Each dep is routed to its URN by _resolve_dep_urn (managed vs declared
        # external vs undeclared taxonomy lives there); here we only drop deps
        # denied by model_name_pattern and build the UpstreamClass list.
        raw_deps: Set[Any] = getattr(model, "depends_on", None) or set()
        if not raw_deps:
            logger.debug(
                "Model %s has no dependencies; skipping lineage",
                getattr(model, "name", "?"),
            )
            return None

        model_name = str(getattr(model, "name", ""))
        upstreams = []
        # raw_deps is a set; sort so upstream ordering (and the emitted MCP) is
        # stable run-to-run rather than dependent on set iteration order.
        for dep in sorted(raw_deps, key=str):
            dep_name = str(dep)
            dep_effective = self._dep_effective(dep_name, effective, sqlmesh_ctx, model)
            dep_fqn = self._build_logical_fqn(dep_name, dep_effective, model)
            if not self.config.model_name_pattern.allowed(dep_fqn):
                continue
            dep_urn = self._resolve_dep_urn(
                model_name, dep_name, effective, sqlmesh_ctx, referrer=model
            )
            if dep_urn is None:
                continue
            upstreams.append(
                UpstreamClass(dataset=dep_urn, type=DatasetLineageTypeClass.TRANSFORMED)
            )

        return UpstreamLineageClass(upstreams=upstreams) if upstreams else None

    def _build_column_lineage(
        self,
        model: "SqlmeshModel",
        model_sqlmesh_urn: str,
        effective: _EffectiveProjectConfig,
        sqlmesh_ctx: "SqlmeshContextType",
    ) -> List[FineGrainedLineageClass]:
        """
        Build column-level lineage using SQLMesh's column_dependencies API.

        SQLMesh parses all SQL through SQLGlot, so column lineage is available natively
        for SQL models without a separate parsing step. Python DataFrame models may not
        have column-level lineage available.

        The first call per model is CPU-expensive (renders Jinja + qualifies full AST)
        but SQLMesh caches the result per model object identity.
        """
        try:
            # Imported lazily: sqlglot isn't a base dependency (it arrives with sqlmesh).
            from sqlglot import exp
            from sqlmesh.core.lineage import column_dependencies
        except ImportError as e:
            # include_column_lineage defaults on, so a project-wide loss of the
            # feature must be visible — not a per-model debug log. Warn once.
            if not self._warned_column_lineage_unavailable:
                self._warned_column_lineage_unavailable = True
                self.report.warning(
                    title="Column lineage unavailable",
                    message="sqlmesh.core.lineage or sqlglot could not be imported (a private sqlmesh API moved, or sqlglot is broken); column-level lineage is skipped for the entire run.",
                    exc=e,
                )
            return []

        columns_to_types: Dict[str, Any] = (
            getattr(model, "columns_to_types", None) or {}
        )
        if not columns_to_types:
            return []

        model_name = str(getattr(model, "name", ""))

        # A Python model's query is a placeholder (each column CAST(NULL AS
        # type) from a VALUES row), so it has no column lineage to trace; say
        # that once instead of failing every column.
        if getattr(model, "is_python", False) is True:
            self.report.info(
                title="Column lineage not available for Python models",
                message="SQLMesh traces column lineage through SQL only; these Python models have table lineage but no column lineage.",
                context=model_name,
                log=False,
            )
            return []

        failed_columns_by_reason: Dict[str, List[str]] = defaultdict(list)
        fine_grained: List[FineGrainedLineageClass] = []
        for col_name in columns_to_types:
            try:
                # Quoted, or sqlglot re-cases the name ("FirstName" -> FIRSTNAME).
                deps: Dict[str, Set[str]] = column_dependencies(
                    sqlmesh_ctx, model_name, exp.column(col_name, quoted=True)
                )
            except Exception as e:
                reason = _failure_reason(e, col_name)
                if reason not in failed_columns_by_reason:
                    # The report keeps only the reason's first line; the full
                    # text (sqlglot's multi-line diagnostics) goes to the debug
                    # log, once per model and reason rather than per column.
                    logger.debug(
                        "Column lineage failed for %s.%s (and any later columns with the same reason)",
                        model_name,
                        col_name,
                        exc_info=e,
                    )
                failed_columns_by_reason[reason].append(col_name)
                continue

            if not deps:
                continue

            downstream_col = self._normalize_column_name(col_name, effective)
            downstream_field_urn = make_schema_field_urn(
                model_sqlmesh_urn, downstream_col
            )

            upstream_field_urns: List[str] = []
            for upstream_model_name, upstream_cols in deps.items():
                dep_name = str(upstream_model_name)
                # Honour model_name_pattern here too; otherwise a model denied
                # at the table-lineage level reappears as a column-lineage edge.
                dep_effective = self._dep_effective(
                    dep_name, effective, sqlmesh_ctx, model
                )
                if not self.config.model_name_pattern.allowed(
                    self._build_logical_fqn(dep_name, dep_effective, model)
                ):
                    continue
                upstream_dataset_urn = self._resolve_dep_urn(
                    model_name,
                    dep_name,
                    effective,
                    sqlmesh_ctx,
                    # Table lineage already recorded this dep once; recording
                    # again per column would multiply the reported numbers by
                    # the column count.
                    record=False,
                    referrer=model,
                )
                if upstream_dataset_urn is None:
                    continue
                # upstream_cols is a set; sort for deterministic URN ordering.
                for upstream_col in sorted(upstream_cols):
                    up_col = self._normalize_column_name(upstream_col, dep_effective)
                    upstream_field_urns.append(
                        make_schema_field_urn(upstream_dataset_urn, up_col)
                    )

            if upstream_field_urns:
                fine_grained.append(
                    FineGrainedLineageClass(
                        upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                        # Sort so the FIELD_SET is stable regardless of the order
                        # upstream models/columns were iterated.
                        upstreams=sorted(upstream_field_urns),
                        downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                        downstreams=[downstream_field_urn],
                    )
                )

        if failed_columns_by_reason:
            self._report_column_lineage_failures(model_name, failed_columns_by_reason)

        return fine_grained

    def _report_column_lineage_failures(
        self, model_name: str, failed_columns_by_reason: Dict[str, List[str]]
    ) -> None:
        # Column lineage is a headline feature (include_column_lineage defaults
        # on), so failures must be visible in the summary — one entry per
        # model, naming the columns and SQLMesh's reason for each.
        details: List[str] = []
        hidden_reasons = hidden_columns = 0
        # Largest reasons first, so the cap hides the rarest ones.
        for reason, columns in sorted(
            failed_columns_by_reason.items(), key=lambda item: (-len(item[1]), item[0])
        ):
            self.report.num_column_lineage_parse_failures += len(columns)
            for col_name in columns:
                self.report.column_lineage_failures.append(f"{model_name}.{col_name}")
            if len(details) >= _MAX_FAILURE_REASONS_SHOWN:
                hidden_reasons += 1
                hidden_columns += len(columns)
                continue
            shown = ", ".join(columns[:_MAX_FAILED_COLUMNS_SHOWN])
            if len(columns) > _MAX_FAILED_COLUMNS_SHOWN:
                shown += f" +{len(columns) - _MAX_FAILED_COLUMNS_SHOWN} more"
            details.append(f"{shown}: {reason}")
        if hidden_reasons:
            details.append(f"+{hidden_reasons} more reasons ({hidden_columns} columns)")
        self.report.warning(
            title="Column lineage extraction failed",
            message="Could not resolve the upstream columns of some columns; they have no column lineage.",
            context=f"{model_name} ({'; '.join(details)})",
        )
