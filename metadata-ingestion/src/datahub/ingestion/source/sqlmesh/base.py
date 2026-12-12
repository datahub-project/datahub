import logging
import re
from collections import Counter
from pathlib import Path
from typing import (
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

from datahub.emitter.mce_builder import (
    make_dataset_urn_with_platform_instance,
    make_user_urn,
)
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sqlmesh.compat import (
    Snapshot,
    SqlmeshContextType,
    SqlmeshModel,
)
from datahub.ingestion.source.sqlmesh.constants import (
    DEFAULT_GATEWAY,
    DEFAULT_MODEL_SUBTYPE,
    ENV_SUFFIX_TARGET_CATALOG,
    ENV_SUFFIX_TARGET_TABLE,
    MODEL_KIND_EXTERNAL,
    PROD_ENVIRONMENT,
    SNOWFLAKE_PLATFORM,
    SQLMESH_GATEWAY_VARIABLE,
    SQLMESH_PLATFORM,
    UNKNOWN_PLATFORM,
)
from datahub.ingestion.source.sqlmesh.models import (
    _CapabilityProbes,
    _EffectiveProjectConfig,
)
from datahub.ingestion.source.sqlmesh.name_variables import (
    NAME_VARIABLE_ISSUE_MESSAGES,
    ModelVariables,
    NameContext,
    NameVariableIssue,
    NameVariableIssueRecord,
    normalize_table_name,
    render_model_key,
    unresolved_variables,
    value_references_variable,
)
from datahub.ingestion.source.sqlmesh.sqlmesh_config import (
    KNOWN_TARGET_PLATFORMS,
    MODEL_KIND_TO_SUBTYPE,
    SqlmeshSourceConfig,
    SqlmeshSourceReport,
    map_sqlmesh_platform,
)
from datahub.utilities.urns.tag_urn import TagUrn

logger = logging.getLogger(__name__)


class SqlmeshSourceBase:
    """Shared state + URN/naming/gateway-resolution helpers for SqlmeshSource.

    Duty mixins (lineage, assertions, profiling) inherit this so their
    cross-cutting calls to URN/effective-config helpers resolve, while the
    final SqlmeshSource composes them all."""

    config: SqlmeshSourceConfig
    report: SqlmeshSourceReport
    ctx: PipelineContext
    platform: str
    compiled_owner_extraction_pattern: Optional[re.Pattern]
    _platform_registered: bool
    _resolved_effective: Optional[_EffectiveProjectConfig]
    _effective_by_gateway: Dict[str, _EffectiveProjectConfig]
    _selected_gateway: Optional[str]
    _capabilities: _CapabilityProbes
    _sqlmesh_urn_by_model_key: Dict[str, str]
    # Model key and unshared unrendered name -> rendered key, for models whose
    # names use SQLMesh variables; model.fqn -> rendered key; rendered key ->
    # model (get_model only knows the unrendered key); model key -> issues.
    _rendered_names: Dict[str, str]
    _rendered_key_by_model_key: Dict[str, str]
    _models_by_rendered_name: Dict[str, "SqlmeshModel"]
    _name_variable_issues: Dict[str, List[NameVariableIssueRecord]]
    _shared_raw_names: Set[str]
    _reported_unreadable_gateways: Set[str]
    _model_keys: Set[str]
    _name_context: NameContext
    _rendered_key_cache: Dict[Tuple[str, NameContext, str], Optional[str]]
    _warned_column_lineage_unavailable: bool
    _warned_missing_gateways: set

    def _effective_from_config(self) -> _EffectiveProjectConfig:
        """Build the base _EffectiveProjectConfig straight from ``self.config``.

        The pre-Context-load view of the project (before auto-detection and
        per-gateway resolution run). Centralised so the several call sites that
        need this exact ``self.config``-to-model mapping don't drift when a new
        field is added.
        """
        return _EffectiveProjectConfig(
            project_path=self.config.project_path,
            gateway=self.config.gateway,
            environment=self.config.environment,
            target_platform=self.config.target_platform,
            target_platform_instance=self.config.target_platform_instance,
            sqlmesh_platform_instance=self.config.sqlmesh_platform_instance,
            default_catalog=self.config.default_catalog,
            convert_urns_to_lowercase=self.config.convert_urns_to_lowercase,
            catalog_mapping=dict(self.config.catalog_mapping),
        )

    def _detect_target_platform(
        self, sqlmesh_ctx: "SqlmeshContextType", effective: _EffectiveProjectConfig
    ) -> str:
        if effective.target_platform:
            return effective.target_platform

        try:
            connection_type = sqlmesh_ctx.connection_config.type_
            platform = map_sqlmesh_platform(connection_type)
            if not platform:
                # A gateway with no connection type_ gives us nothing to map, so
                # fall through to the report.warning + "unknown" fallback below
                # rather than silently returning None.
                raise ValueError(
                    f"gateway connection has no usable type_: {connection_type!r}"
                )
            logger.info(
                "Auto-detected target_platform=%r from gateway connection type %r",
                platform,
                connection_type,
            )
            self._warn_if_unknown_platform(platform, context=str(connection_type))
            return platform
        except Exception as e:
            # Falling back to "unknown" yields structurally-valid-but-wrong
            # warehouse URNs (urn:li:dataPlatform:unknown,...), so record it on
            # the report — not just a logger.warning that never reaches the summary.
            self.report.warning(
                title="Could not auto-detect target_platform",
                message="Links between SQLMesh models and their warehouse tables (siblings and lineage) are skipped, and so are links to tables the project reads but doesn't declare. Set target_platform explicitly in your recipe config.",
                exc=e,
            )
            return UNKNOWN_PLATFORM

    def _read_selected_gateway(
        self,
        sqlmesh_ctx: "SqlmeshContextType",
        effective: _EffectiveProjectConfig,
    ) -> str:
        """Return the canonical name of the currently-selected gateway.

        SQLMesh normalises gateway names to lowercase. We prefer the value
        SQLMesh resolved (``ctx.selected_gateway``) over the user's config
        because the user can omit the gateway and let the project default
        kick in.
        """
        gw = getattr(sqlmesh_ctx, "selected_gateway", None) or effective.gateway
        if not gw:
            # Final fallback — SQLMesh always has SOME selected gateway, but
            # be defensive about API drift.
            gw = DEFAULT_GATEWAY
        return str(gw).lower()

    def _build_per_gateway_effectives(
        self,
        sqlmesh_ctx: "SqlmeshContextType",
        default_effective: _EffectiveProjectConfig,
    ) -> Dict[str, _EffectiveProjectConfig]:
        """Build one _EffectiveProjectConfig per gateway visible to the Context.

        Single-gateway projects produce a one-entry dict that mirrors
        ``default_effective`` exactly — no behavioral change for those.

        For multi-gateway projects we iterate ``ctx.engine_adapters``, read
        each adapter's dialect to auto-detect ``target_platform``, and layer
        the user's ``gateway_overrides`` on top. The default gateway always
        appears under its own name so ``_effective_for_model`` can fall back
        when ``model.gateway`` is None.
        """
        result: Dict[str, _EffectiveProjectConfig] = {}

        # Always include the default gateway exactly as the caller resolved
        # it — preserves auto-detection / Snowflake-lowercase / etc. that
        # already ran for the default.
        result[
            self._selected_gateway or default_effective.gateway or DEFAULT_GATEWAY
        ] = default_effective

        # Discover additional gateways from ctx.engine_adapters when SQLMesh
        # exposes the multi-gateway map. Older / minimal Context mocks may
        # not, so degrade silently to single-gateway in that case.
        engine_adapters = getattr(sqlmesh_ctx, "engine_adapters", None) or {}
        default_catalogs = (
            getattr(sqlmesh_ctx, "default_catalog_per_gateway", None) or {}
        )

        for gw_name in engine_adapters:
            gw_key = str(gw_name).lower()
            if gw_key in result:
                continue  # already covered by the default-gateway entry

            override = self.config.gateway_overrides.get(
                gw_name
            ) or self.config.gateway_overrides.get(gw_key)

            # Auto-detect target_platform from this gateway's adapter dialect.
            # We can't reuse _detect_target_platform because it reads
            # ctx.connection_config (default-gateway only); for non-default
            # gateways we inspect engine_adapters[gw].dialect directly.
            auto_platform = None
            try:
                dialect = str(engine_adapters[gw_name].dialect).lower()
                auto_platform = map_sqlmesh_platform(dialect)
            except Exception as e:
                self.report.warning(
                    title="Could not auto-detect target_platform for a gateway",
                    message="Reading the gateway's engine-adapter dialect failed, so links to warehouse tables are skipped for models on this gateway. Set target_platform for it under gateway_overrides.",
                    context=gw_key,
                    exc=e,
                )
            if auto_platform and not (override and override.target_platform):
                self._warn_if_unknown_platform(auto_platform, context=gw_key)
            target_platform = (
                (override.target_platform if override else None)
                or auto_platform
                or UNKNOWN_PLATFORM
            )
            if target_platform == UNKNOWN_PLATFORM:
                # Mirrors _detect_target_platform: an "unknown" platform yields
                # structurally-valid-but-wrong warehouse URNs, silently breaking
                # sibling stitching for every model on this gateway. Surface it.
                self.report.warning(
                    title="Unresolved target_platform for a gateway",
                    message="Links between SQLMesh models on this gateway and their warehouse tables (siblings and lineage) are skipped, and so are links to tables the project reads but doesn't declare. Set target_platform for it under gateway_overrides.",
                    context=gw_key,
                )

            # convert_urns_to_lowercase: project-level default, with
            # auto-on for Snowflake matching the default-gateway logic.
            convert_lc = (
                override.convert_urns_to_lowercase
                if override and override.convert_urns_to_lowercase is not None
                else (
                    default_effective.convert_urns_to_lowercase
                    or target_platform == SNOWFLAKE_PLATFORM
                )
            )

            result[gw_key] = _EffectiveProjectConfig(
                project_path=default_effective.project_path,
                gateway=gw_name,
                environment=default_effective.environment,
                target_platform=target_platform,
                target_platform_instance=(
                    override.target_platform_instance if override else None
                ),
                sqlmesh_platform_instance=default_effective.sqlmesh_platform_instance,
                default_catalog=(override.default_catalog if override else None)
                or default_catalogs.get(gw_name),
                convert_urns_to_lowercase=convert_lc,
                env_suffix_target=default_effective.env_suffix_target,
                env_catalog_mapping=dict(default_effective.env_catalog_mapping),
                catalog_mapping=(dict(override.catalog_mapping) if override else {}),
            )

        return result

    def _effective_for_model(
        self, model: Optional["SqlmeshModel"]
    ) -> _EffectiveProjectConfig:
        """Resolve the right _EffectiveProjectConfig for this model's gateway.

        Falls back to the selected/default gateway when the model has no
        explicit ``gateway`` field, when the gateway isn't in our map (e.g.
        SQLMesh added it after Context load — unlikely), or when called
        with a None model (legacy code paths). Always returns a non-None
        value so callers can use it without further guarding.
        """
        if not self._effective_by_gateway:
            # Pre-Context-load paths — return _resolved_effective if set,
            # else a stub so we never raise.
            return self._resolved_effective or self._effective_from_config()

        gw_name = None
        if model is not None:
            gw_name = getattr(model, "gateway", None)
        gw_key = str(gw_name).lower() if gw_name else (self._selected_gateway or "")

        resolved = self._effective_by_gateway.get(gw_key)
        if resolved is not None:
            return resolved

        # The model names a gateway we don't have an effective config for.
        # Falling back to another gateway's config produces
        # structurally-valid-but-wrong warehouse sibling URNs and lineage
        # targets, exactly the failure mode _detect_target_platform /
        # _build_per_gateway_effectives surface — so warn (once per gateway)
        # rather than resolving silently. Only warn for an explicit,
        # unrecognised model gateway; a None gateway legitimately means "use
        # the selected gateway".
        if gw_name and gw_key not in self._warned_missing_gateways:
            self._warned_missing_gateways.add(gw_key)
            self.report.warning(
                title="Model gateway not found; using fallback config",
                message="A model references a gateway with no resolved effective config; its warehouse sibling URN and lineage may target the wrong platform. Ensure the gateway is defined in your SQLMesh project so it appears in ctx.engine_adapters, then set target_platform under gateway_overrides if auto-detection still fails.",
                context=gw_key,
            )

        # Last-resort: the selected gateway's config. Better than raising
        # and stopping ingest because of one quirky model.
        return self._effective_by_gateway.get(
            self._selected_gateway or "",
            self._resolved_effective or next(iter(self._effective_by_gateway.values())),
        )

    def _build_physical_name_map(
        self,
        sqlmesh_ctx: "SqlmeshContextType",
        effective: _EffectiveProjectConfig,
    ) -> Dict[str, str]:
        # Computed from model attributes rather than sqlmesh_ctx.snapshots,
        # which triggers an internal ProcessPoolExecutor(mp_context=fork) that
        # hangs on macOS when the DataHub async sink thread pool is running.
        # Used for a custom property only.
        result: Dict[str, str] = {}
        for model in sqlmesh_ctx.models.values():
            try:
                # Multi-gateway: each model's gateway has its own catalog
                # naming + URN-lowercasing settings. Single-gateway projects
                # see this as a no-op since every model resolves to the same
                # effective.
                model_effective = self._effective_for_model(model)
                catalog = getattr(model, "catalog", None)
                physical_schema = getattr(model, "physical_schema", None)
                schema_name = getattr(model, "schema_name", None)
                view_name = getattr(model, "view_name", None)
                data_hash = getattr(model, "data_hash", None)
                model_name = self._model_name(model)

                if physical_schema and schema_name and view_name and data_hash:
                    parts = [
                        f"{physical_schema}.{schema_name}__{view_name}__{data_hash}"
                    ]
                    if catalog:
                        parts = [catalog] + parts
                    phys = self._normalize_name(".".join(parts), model_effective)
                    logical_fqn = self._build_logical_fqn(
                        model_name, model_effective, model
                    )
                    result[logical_fqn] = phys
            except Exception as e:
                self.report.num_snapshots_without_physical_name += 1
                logger.debug(
                    "Could not resolve physical table name for model %s: %s",
                    getattr(model, "name", "?"),
                    e,
                )
        return result

    def _normalize_column_name(
        self, column: str, effective: _EffectiveProjectConfig
    ) -> str:
        """Column-name counterpart of ``_normalize_name``: lowercase when
        ``convert_column_urns_to_lowercase`` says so, else when the project lowercases
        URNs. Schema field paths and column lineage both go through here, so they
        always name a column the same way."""
        lowercase = (
            self.config.convert_column_urns_to_lowercase
            if self.config.convert_column_urns_to_lowercase is not None
            else effective.convert_urns_to_lowercase
        )
        return column.lower() if lowercase else column

    def _warehouse_edge_columns(
        self, model: "SqlmeshModel", effective: _EffectiveProjectConfig
    ) -> List[str]:
        """Column names for the model <-> warehouse table mapping edge, cased like
        the schema field paths and column lineage. Empty when column lineage is off."""
        if not self.config.include_column_lineage:
            return []
        columns: Dict[str, Any] = getattr(model, "columns_to_types", None) or {}
        return [self._normalize_column_name(str(c), effective) for c in columns]

    def _normalize_name(self, name: str, effective: _EffectiveProjectConfig) -> str:
        parts = []
        for part in name.split("."):
            cleaned = part.strip(" \t\"'`")
            if cleaned:
                parts.append(cleaned)
        joined = ".".join(parts)
        return joined.lower() if effective.convert_urns_to_lowercase else joined

    def _qualify_fqn(self, fqn: str, effective: _EffectiveProjectConfig) -> str:
        """Prepend default_catalog to 2-part names to match warehouse connector URNs."""
        if effective.default_catalog and fqn.count(".") < 2:
            catalog = effective.default_catalog
            if effective.convert_urns_to_lowercase:
                catalog = catalog.lower()
            return f"{catalog}.{fqn}"
        return fqn

    def _build_logical_fqn(
        self,
        raw_name: str,
        effective: _EffectiveProjectConfig,
        referrer: Optional["SqlmeshModel"] = None,
    ) -> str:
        """``referrer`` is the model whose name this is, or whose SQL references
        it; a name is matched to a rendered model in its context."""
        name = self._rendered_names.get(raw_name) or self._rendered_key_for(
            raw_name, referrer
        )
        return self._qualify_fqn(
            self._normalize_name(name or raw_name, effective), effective
        )

    @staticmethod
    def _model_key(model: "SqlmeshModel") -> str:
        """The model's key in the Context (SQLMesh keys ``ctx.models`` by fqn)."""
        fqn = getattr(model, "fqn", None)
        return fqn if isinstance(fqn, str) else str(getattr(model, "name", ""))

    def _model_name(self, model: "SqlmeshModel") -> str:
        """The model's name with SQLMesh variables filled in, if it had any."""
        return self._rendered_key_by_model_key.get(self._model_key(model)) or str(
            getattr(model, "name", "")
        )

    @staticmethod
    def _model_config(sqlmesh_ctx: "SqlmeshContextType", model: "SqlmeshModel") -> Any:
        """The config of the repo the model was loaded from: a Context over
        several repos applies each repo's variables to its own models (checked
        with sqlmesh 0.236.1); ctx.config is only the first repo's. Raises if
        the model's repo can't be told, so its name is kept as written."""
        configs = getattr(sqlmesh_ctx, "configs", None)
        if not (isinstance(configs, dict) and len(configs) > 1):
            return sqlmesh_ctx.config
        raw_path = getattr(model, "_path", None)
        if not raw_path:
            # Path("") would resolve to the working directory, which may be
            # inside one of the repos.
            raise ValueError("Model has no path, so its repo can't be told")
        path = Path(raw_path).resolve()
        # The deepest repo containing the model, so a nested repo wins.
        matches = sorted(
            (
                (len(Path(repo).resolve().parts), config)
                for repo, config in configs.items()
                if path.is_relative_to(Path(repo).resolve())
            ),
            key=lambda match: match[0],
        )
        if not matches or (len(matches) > 1 and matches[-1][0] == matches[-2][0]):
            raise ValueError(f"Could not tell which repo {str(path)!r} belongs to")
        return matches[-1][1]

    def _gateway_variables(
        self, sqlmesh_ctx: "SqlmeshContextType", model: "SqlmeshModel"
    ) -> ModelVariables:
        """The model's variables, with the precedence of
        sqlmesh.core.loader.get_variables: root variables, then the model's
        gateway variables, then the built-in ``gateway`` (the gateway name, ""
        in a project without named gateways). Also returns the gateway name
        and the error, if that gateway's variables couldn't be read."""
        config = self._model_config(sqlmesh_ctx, model)
        root_variables = getattr(config, "variables", None)
        variables: Dict[object, object] = (
            dict(root_variables) if isinstance(root_variables, Mapping) else {}
        )
        gateway = getattr(model, "gateway", None)
        if not (isinstance(gateway, str) and gateway):
            # SQLMesh's own selection ("" without named gateways), not
            # _selected_gateway, which says "default" there.
            selected = getattr(sqlmesh_ctx, "selected_gateway", None)
            gateway = selected if isinstance(selected, str) else ""
        # SQLMesh stores gateway names lowercased.
        gateway = gateway.lower()
        error: Optional[Exception] = None
        try:
            gateway_variables = getattr(
                config.get_gateway(gateway or None), "variables", None
            )
            if isinstance(gateway_variables, Mapping):
                variables.update(gateway_variables)
        except Exception as e:
            error = e
        variables[SQLMESH_GATEWAY_VARIABLE] = gateway
        return ModelVariables(variables=variables, gateway=gateway, error=error)

    def _name_context_for(self, model: Optional["SqlmeshModel"]) -> NameContext:
        """What SQLMesh normalizes a model's names with: the model's own catalog
        (as-is, even None: a catalog-less engine keys names with two parts) and
        dialect; the selected gateway's without a model (e.g. a name from the
        audit results file). Never another gateway's."""
        if model is None:
            return self._name_context
        catalog = getattr(model, "default_catalog", None)
        dialect = getattr(model, "dialect", None)
        return NameContext(
            default_catalog=catalog if isinstance(catalog, str) and catalog else None,
            dialect=dialect
            if isinstance(dialect, str) and dialect
            else self._name_context.dialect,
        )

    def _record_name_variable_issue(
        self,
        model_key: str,
        issue: NameVariableIssue,
        detail: Optional[str] = None,
        exc: Optional[Exception] = None,
    ) -> None:
        self._name_variable_issues.setdefault(model_key, []).append(
            NameVariableIssueRecord(issue, detail=detail, exc=exc)
        )

    def _index_rendered_model_names(self, sqlmesh_ctx: "SqlmeshContextType") -> None:
        """Render SQLMesh variables in model names (see name_variables), each
        with its own gateway's variables, catalog and dialect, and its own
        repo's config. Names that can't be rendered are kept as written, with
        the issue recorded per model key and reported only for emitted models
        (_warn_if_name_variables_unresolved)."""
        self._rendered_names, self._rendered_key_by_model_key = {}, {}
        self._models_by_rendered_name, self._name_variable_issues = {}, {}
        self._rendered_key_cache = {}
        self._shared_raw_names, self._reported_unreadable_gateways = set(), set()
        # Sorted so that, of two models colliding after rendering, the same one
        # wins on every run.
        models = sorted(sqlmesh_ctx.models.items(), key=lambda item: str(item[0]))
        self._model_keys = {str(key) for key, _ in models}
        catalog = getattr(sqlmesh_ctx, "default_catalog", None)
        dialect = getattr(
            getattr(getattr(sqlmesh_ctx, "config", None), "model_defaults", None),
            "dialect",
            None,
        )
        self._name_context = NameContext(
            default_catalog=catalog if isinstance(catalog, str) and catalog else None,
            dialect=dialect if isinstance(dialect, str) and dialect else None,
        )
        raw_names = [str(getattr(model, "name", key)) for key, model in models]
        if not any("@" in name for name in raw_names):
            return
        # An unrendered name several models share (the same external declared
        # per gateway) can't pick one of them.
        self._shared_raw_names = {
            name
            for name, count in Counter(raw_names).items()
            if "@" in name and count > 1
        }
        # Final names of the other models, compared after _normalize_name (e.g.
        # lowercasing), so a rendered name never replaces another model.
        claimed_fqns = {
            self._build_logical_fqn(str(key), self._effective_for_model(model), model)
            for (key, model), name in zip(models, raw_names, strict=True)
            if "@" not in name
        }
        rendered_raw_names: Dict[str, str] = {}
        for (model_key, model), raw_name in zip(models, raw_names, strict=True):
            key = str(model_key)
            if "@" not in raw_name:
                continue
            try:
                resolved = self._gateway_variables(sqlmesh_ctx, model)
                variables = resolved.variables
                if resolved.error is not None:
                    # Rendering without them could name a different real table.
                    self._record_name_variable_issue(
                        key,
                        NameVariableIssue.GATEWAY_VARIABLES_UNREADABLE,
                        detail=resolved.gateway or "(unnamed gateway)",
                        exc=resolved.error,
                    )
                    continue
                unresolved = unresolved_variables(raw_name, variables)
                if unresolved.undefined:
                    self._record_name_variable_issue(
                        key,
                        NameVariableIssue.UNDEFINED,
                        detail=", ".join(unresolved.undefined),
                    )
                if unresolved.unusable:
                    self._record_name_variable_issue(
                        key,
                        NameVariableIssue.UNUSABLE,
                        detail=", ".join(unresolved.unusable),
                    )
                if unresolved.undefined or unresolved.unusable:
                    continue
                context = self._name_context_for(model)
                rendered = render_model_key(
                    raw_name,
                    variables,
                    default_catalog=context.default_catalog,
                    dialect=context.dialect,
                )
                fqn = self._build_logical_fqn(
                    rendered, self._effective_for_model(model), model
                )
                if fqn in claimed_fqns:
                    self._record_name_variable_issue(
                        key, NameVariableIssue.COLLISION, detail=rendered
                    )
                    continue
                if value_references_variable(raw_name, variables):
                    # SQLMesh leaves the inner reference literal in its
                    # dependents' depends_on too (sqlmesh 0.236.1), so the
                    # rendered name still matches them.
                    self._record_name_variable_issue(
                        key, NameVariableIssue.NESTED_REFERENCE
                    )
            except Exception as e:
                logger.debug("Could not render model name %r: %s", raw_name, e)
                self._record_name_variable_issue(
                    key, NameVariableIssue.RENDER_FAILED, exc=e
                )
                continue
            claimed_fqns.add(fqn)
            self._rendered_names[key] = rendered
            self._rendered_key_by_model_key[self._model_key(model)] = rendered
            self._models_by_rendered_name[rendered] = model
            rendered_raw_names[raw_name] = rendered
        # An audit-results file can name a model by its unrendered name.
        for raw_name, rendered in rendered_raw_names.items():
            if raw_name not in self._shared_raw_names:
                self._rendered_names.setdefault(raw_name, rendered)

    def _warn_if_name_variables_unresolved(self, model_key: str) -> None:
        for record in self._name_variable_issues.get(model_key, []):
            if (
                record.issue == NameVariableIssue.GATEWAY_VARIABLES_UNREADABLE
                and record.detail not in self._reported_unreadable_gateways
            ):
                self._reported_unreadable_gateways.add(record.detail or "")
                self.report.num_gateway_variable_read_failures += 1
            self.report.warning(
                title=record.issue.value,
                message=NAME_VARIABLE_ISSUE_MESSAGES[record.issue],
                context=f"{model_key} ({record.detail})"
                if record.detail
                else model_key,
                exc=record.exc,
            )

    def _rendered_key_for(
        self, name: str, referrer: Optional["SqlmeshModel"] = None
    ) -> Optional[str]:
        """The rendered key ``name`` spells, if it names a model whose own name
        used SQLMesh variables: exactly, or once normalized as SQLMesh does for
        ``referrer`` (the selected gateway without one), so quoting, case and a
        missing catalog don't matter. Other gateways' settings are never tried."""
        if not self._models_by_rendered_name:
            return None
        if name in self._models_by_rendered_name:
            return name if self._same_gateway(name, referrer) else None
        if name in self._model_keys:
            # Another model's own key can't name a rendered model.
            return None
        context = self._name_context_for(referrer)
        cache_key = (name, context, self._gateway_of(referrer))
        if cache_key not in self._rendered_key_cache:
            key: Optional[str] = None
            try:
                key = normalize_table_name(
                    name,
                    default_catalog=context.default_catalog,
                    dialect=context.dialect,
                )
            except Exception as e:
                # A name still holding a variable reference isn't expected to
                # parse; anything else is counted, once per name and context.
                if not unresolved_variables(name, {}).undefined:
                    self.report.num_rendered_name_lookup_failures += 1
                logger.debug("Could not normalize %r: %s", name, e)
            self._rendered_key_cache[cache_key] = (
                key
                if key in self._models_by_rendered_name
                and self._same_gateway(key, referrer)
                else None
            )
        return self._rendered_key_cache[cache_key]

    def _gateway_of(self, model: Optional["SqlmeshModel"]) -> str:
        """A model's gateway as SQLMesh resolves it (lowercased; the selected
        one when unset or without a model)."""
        gateway = getattr(model, "gateway", None) if model is not None else None
        return (
            gateway.lower()
            if isinstance(gateway, str) and gateway
            else self._selected_gateway or ""
        )

    def _same_gateway(
        self, rendered_key: str, referrer: Optional["SqlmeshModel"]
    ) -> bool:
        """A rendered model is only found from its own gateway: a reference on
        another gateway names that gateway's table, as in SQLMesh."""
        return self._gateway_of(
            self._models_by_rendered_name[rendered_key]
        ) == self._gateway_of(referrer)

    def _get_model(
        self,
        sqlmesh_ctx: "SqlmeshContextType",
        name: str,
        referrer: Optional["SqlmeshModel"] = None,
    ) -> Optional["SqlmeshModel"]:
        """ctx.get_model, plus models found by their rendered name, which their
        dependents record in depends_on."""
        model = sqlmesh_ctx.get_model(name)
        key = self._rendered_key_for(name, referrer) if model is None else None
        return self._models_by_rendered_name[key] if key else model

    def _make_sqlmesh_urn(self, fqn: str, effective: _EffectiveProjectConfig) -> str:
        return make_dataset_urn_with_platform_instance(
            platform=SQLMESH_PLATFORM,
            name=fqn,
            platform_instance=effective.sqlmesh_platform_instance,
            env=self.config.env,
        )

    def _apply_env_suffix(self, fqn: str, effective: _EffectiveProjectConfig) -> str:
        """
        Apply SQLMesh's environment suffix to a model FQN to get the warehouse view name
        for non-prod environments.

        SQLMesh's environment_suffix_target config controls where the env name is appended:
        - schema (default): catalog.schema__<env>.model
        - table:            catalog.schema.model__<env>
        - catalog:          catalog__<env>.schema.model

        For prod, or when environment_catalog_mapping overrides the env, apply those instead.
        Auto-detected from context.config — no user configuration needed.
        """
        env = effective.environment.lower()
        if env == PROD_ENVIRONMENT:
            return fqn  # no suffix in prod

        parts = fqn.split(".")

        # environment_catalog_mapping takes precedence over suffix modes.
        # It maps env name regex → catalog name for that environment.
        for pattern, catalog_override in effective.env_catalog_mapping.items():
            if re.search(pattern, env):
                # The rest of the FQN was already lowercased by _normalize_name;
                # apply the same normalization to the mapped catalog so a
                # mixed-case mapping value doesn't break sibling stitching when
                # convert_urns_to_lowercase is on.
                if effective.convert_urns_to_lowercase:
                    catalog_override = catalog_override.lower()
                # Replace the catalog component with the mapped catalog
                if len(parts) >= 3:
                    parts[0] = catalog_override
                elif len(parts) == 2:
                    parts = [catalog_override] + parts
                return ".".join(parts)

        # No catalog mapping matched — apply suffix based on mode.
        suffix = f"__{env}"
        mode = effective.env_suffix_target  # "schema", "table", or "catalog"

        if mode == ENV_SUFFIX_TARGET_CATALOG:
            if parts:
                parts[0] = f"{parts[0]}{suffix}"
        elif mode == ENV_SUFFIX_TARGET_TABLE:
            if parts:
                parts[-1] = f"{parts[-1]}{suffix}"
        else:  # "schema" (default)
            if len(parts) >= 2:
                parts[-2] = f"{parts[-2]}{suffix}"
            elif len(parts) == 1:
                parts[0] = f"{parts[0]}{suffix}"

        return ".".join(parts)

    def _apply_catalog_mapping(
        self, fqn: str, effective: _EffectiveProjectConfig
    ) -> str:
        """Remap the leading catalog segment of a 3+-part FQN for warehouse URN stitching."""
        if not effective.catalog_mapping:
            return fqn

        parts = fqn.split(".")
        if len(parts) < 3:
            return fqn

        if effective.convert_urns_to_lowercase:
            mapping = {
                k.lower(): v.lower() for k, v in effective.catalog_mapping.items()
            }
            mapped = mapping.get(parts[0].lower())
        else:
            mapped = effective.catalog_mapping.get(parts[0])

        if mapped is not None:
            parts[0] = mapped
            return ".".join(parts)
        return fqn

    def _make_warehouse_urn(
        self, fqn: str, effective: _EffectiveProjectConfig, *, managed: bool
    ) -> str:
        # Remap query-engine catalog aliases before environment suffixes so
        # non-prod catalog suffixes follow the mapped warehouse catalog while
        # explicit environment_catalog_mapping overrides still win.
        name = self._apply_catalog_mapping(fqn, effective)

        # Only tables SQLMesh builds get a per-environment view, so the environment
        # suffix applies to managed models alone. External models and undeclared
        # tables are read where they are, e.g. raw.customers in every environment.
        if managed:
            name = self._apply_env_suffix(name, effective)

        if not self.config.include_database_name:
            # Drop the catalog prefix for platforms like Athena that omit it.
            parts = name.split(".")
            if len(parts) >= 3:
                name = ".".join(parts[1:])

        return make_dataset_urn_with_platform_instance(
            platform=effective.target_platform or UNKNOWN_PLATFORM,
            name=name,
            platform_instance=effective.target_platform_instance,
            env=self.config.env,
        )

    @staticmethod
    def _has_resolved_platform(effective: _EffectiveProjectConfig) -> bool:
        # With no resolvable platform, a warehouse URN names a dataset no warehouse
        # connector will ever emit, so links to it would only add phantom nodes.
        return bool(effective.target_platform) and (
            effective.target_platform != UNKNOWN_PLATFORM
        )

    def _warn_if_unknown_platform(self, platform: str, context: str) -> None:
        # An engine with no entry in SQLMESH_TO_DATAHUB_PLATFORM is used as the
        # platform name unchanged. That name may still be right, so the links are
        # kept. But if no DataHub source uses it, the warehouse tables the links
        # point at will never be ingested, so warn and suggest target_platform.
        if platform not in KNOWN_TARGET_PLATFORMS:
            self.report.warning(
                title="Auto-detected target_platform has no known DataHub source",
                message="SQLMesh models may not link to their warehouse tables, because DataHub doesn't know this warehouse type. Set target_platform (or target_platform under gateway_overrides) to the platform your warehouse source uses.",
                context=f"{platform} (from {context})",
            )

    def _get_kind_name(self, model: "SqlmeshModel") -> Optional[str]:
        kind = getattr(model, "kind", None)
        if kind is None:
            return None
        kind_name = getattr(kind, "model_kind_name", None)
        return str(kind_name) if kind_name is not None else None

    def _lookup_snapshot(
        self, model: "SqlmeshModel", sqlmesh_ctx: "SqlmeshContextType"
    ) -> Optional["Snapshot"]:
        # SQLMesh state keys snapshots by fqn, but older/renamed models are
        # sometimes only reachable by name — try both. Raises on a state-read
        # failure so each caller picks its own reporting level (hard warning vs
        # soft debug fallback).
        snapshots = sqlmesh_ctx.snapshots
        return snapshots.get(str(getattr(model, "fqn", "") or "")) or snapshots.get(
            str(getattr(model, "name", ""))
        )

    def _snapshot_updated_ts(
        self, model: "SqlmeshModel", sqlmesh_ctx: "SqlmeshContextType"
    ) -> int:
        # updated_ts (epoch millis) from the model's snapshot, or 0 when unknown.
        # Raises on a state-read failure — callers decide how loudly to report.
        snapshot = self._lookup_snapshot(model, sqlmesh_ctx)
        return int(getattr(snapshot, "updated_ts", 0)) if snapshot is not None else 0

    def _is_filtered_by_kind(self, model: "SqlmeshModel") -> bool:
        # True when model_kind_filter is set and this model's kind is excluded,
        # so no sqlmesh entity is emitted for it. A model with no resolvable kind
        # is never filtered (matches the ingestion-side filter in _ingest_project).
        if not self.config.model_kind_filter:
            return False
        kind_name = self._get_kind_name(model)
        return bool(kind_name) and kind_name not in self.config.model_kind_filter

    def _is_external(self, model: "SqlmeshModel") -> bool:
        # An EXTERNAL model stands for a warehouse table SQLMesh reads but
        # doesn't build (dbt's "source").
        return self._get_kind_name(model) == MODEL_KIND_EXTERNAL

    def _is_embedded(self, model: "SqlmeshModel") -> bool:
        kind = getattr(model, "kind", None)
        return bool(getattr(kind, "is_embedded", False)) if kind else False

    def _get_subtype(self, model: "SqlmeshModel") -> Optional[str]:
        kind_name = self._get_kind_name(model)
        return (
            MODEL_KIND_TO_SUBTYPE.get(kind_name, DEFAULT_MODEL_SUBTYPE)
            if kind_name
            else DEFAULT_MODEL_SUBTYPE
        )

    def _get_tags(self, model: "SqlmeshModel") -> List[str]:
        raw = getattr(model, "tags", None)
        raw_tags: List[str] = [t for t in (raw or []) if isinstance(t, str)]
        if not raw_tags:
            return []
        prefix = self.config.tag_prefix
        return [str(TagUrn(f"{prefix}{tag}")) for tag in raw_tags]

    def _get_owner_urn(self, model: "SqlmeshModel") -> Optional[str]:
        owner_raw = getattr(model, "owner", None)
        if not owner_raw or not isinstance(owner_raw, str):
            return None

        if self.compiled_owner_extraction_pattern:
            match = self.compiled_owner_extraction_pattern.search(owner_raw)
            if match and match.lastindex:
                owner_raw = match.group(1)
            elif match:
                owner_raw = match.group(0)

        return make_user_urn(owner_raw)
