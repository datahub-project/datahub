import datetime
import itertools
import logging
import os
import re
from contextlib import contextmanager
from dataclasses import dataclass, field as dataclasses_field
from enum import Enum
from functools import lru_cache
from typing import (
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
    cast,
)
from urllib.parse import unquote, urlsplit

import lkml
from looker_sdk.error import SDKError
from looker_sdk.rtl.serialize import DeserializeError
from looker_sdk.sdk.api40.models import (
    LookmlModelExplore,
    LookmlModelExploreField,
    LookmlModelExploreJoins,
    User,
    WriteQuery,
)
from pydantic import field_validator

import datahub.emitter.mce_builder as builder
from datahub.api.entities.platformresource.platform_resource import (
    PlatformResource,
    PlatformResourceKey,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.api.report import Report
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.looker.looker_config import (
    LookerCommonConfig,
    LookerConnectionDefinition,
    LookerDashboardSourceConfig,
    NamingPatternMapping,
    ViewNamingPatternMapping,
)
from datahub.ingestion.source.looker.looker_constant import (
    GIT_HOST_ALIASES,
    GIT_SCP_REMOTE_PATTERN,
    IMPORTED_PROJECTS_PREFIX,
    LOOKML_LINK_PATH_PATTERN,
)
from datahub.ingestion.source.looker.looker_dataclasses import ProjectInclude
from datahub.ingestion.source.looker.looker_file_loader import LookerViewFileLoader
from datahub.ingestion.source.looker.looker_lib_wrapper import LookerAPI
from datahub.ingestion.source.looker.lookml_config import (
    BASE_PROJECT_NAME,
    LookMLSourceReport,
)
from datahub.ingestion.source.looker.str_functions import remove_suffix
from datahub.ingestion.source.sql.sql_types import (
    POSTGRES_TYPES_MAP,
    SNOWFLAKE_TYPES_MAP,
    resolve_postgres_modified_type,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.metadata.com.linkedin.pegasus2avro.common import AuditStamp
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    DatasetLineageTypeClass,
    FineGrainedLineageDownstreamType,
    FineGrainedLineageUpstreamType,
    UpstreamClass,
    UpstreamLineage,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    ArrayTypeClass,
    BooleanTypeClass,
    DateTypeClass,
    NullTypeClass,
    NumberTypeClass,
    OtherSchema,
    SchemaField,
    SchemaFieldDataType,
    SchemaMetadata,
    StringTypeClass,
    TimeTypeClass,
    UnionTypeClass,
)
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    EmbedClass,
    EnumTypeClass,
    FineGrainedLineageClass,
    GlobalTagsClass,
    SchemaMetadataClass,
    TagAssociationClass,
    TagPropertiesClass,
    ViewPropertiesClass,
)
from datahub.metadata.urns import TagUrn
from datahub.sdk.dataset import Dataset
from datahub.sql_parsing.sqlglot_lineage import ColumnRef
from datahub.utilities.lossy_collections import LossyList, LossySet
from datahub.utilities.url_util import remove_port_from_url

CORPUSER_DATAHUB = "urn:li:corpuser:datahub"
LOOKER = "looker"
logger = logging.getLogger(__name__)


@dataclass
class LookerFolder:
    id: str
    name: str
    parent_id: Optional[str]


class LookMLProjectKey(ContainerKey):
    project_name: str


class LookMLModelKey(ContainerKey):
    model_name: str


class LookerFolderKey(ContainerKey):
    folder_id: str


def deduplicate_fields(fields: List["ViewField"]) -> List["ViewField"]:
    # Remove duplicates filed from self.fields
    # Logic is: If more than a field has same ViewField.name then keep only one filed where ViewField.field_type
    # is DIMENSION_GROUP.
    # Looker Constraint:
    #   - Any field declared as dimension or measure can be redefined as dimension_group.
    #   - Any field declared in dimension can't be redefined in measure and vice-versa.

    dimension_group_field_names: List[str] = [
        field.name
        for field in fields
        if field.field_type == ViewFieldType.DIMENSION_GROUP
    ]

    new_fields: List[ViewField] = []

    for field in fields:
        if (
            field.name in dimension_group_field_names
            and field.field_type != ViewFieldType.DIMENSION_GROUP
        ):
            continue

        new_fields.append(field)

    return new_fields


def find_view_from_resolved_includes(
    connection: Optional[LookerConnectionDefinition],
    resolved_includes: List["ProjectInclude"],
    looker_viewfile_loader: LookerViewFileLoader,
    target_view_name: str,
    reporter: LookMLSourceReport,
) -> Optional[Tuple["ProjectInclude", dict]]:
    # It could live in one of the included files. We do not know which file the base view
    # lives in, so we try them all!
    for include in resolved_includes:
        included_looker_viewfile = looker_viewfile_loader.load_viewfile(
            include.include,
            include.project,
            connection,
            reporter,
        )
        if not included_looker_viewfile:
            continue
        for raw_view in included_looker_viewfile.views:
            raw_view_name = raw_view["name"]
            # Make sure to skip loading view we are currently trying to resolve
            if raw_view_name == target_view_name:
                return include, raw_view

    return None


def extract_project_from_imported_file_path(
    file_path: Optional[str],
) -> Optional[str]:
    """
    Returns the project name embedded in an imported_projects/ file path, or None.

    source_file is a key inside explore.fields pointing at the relative path of an
    included view; it starts with "imported_projects/" when the view comes from
    another project.

    Example: "imported_projects/project-a/views/foo.view.lkml" -> "project-a"
    """
    if file_path is None or not file_path.startswith(IMPORTED_PROJECTS_PREFIX):
        return None
    return file_path.split("/")[1] or None


def lookml_file_path_from_link(lookml_link: Optional[str]) -> Optional[str]:
    """Repo-relative path from a LookML IDE link like "/projects/p/files/views%2Fa.view.lkml?line=3"."""
    if not lookml_link:
        return None
    # Anchored on the link layout, so a project named "files" is not mistaken for the marker.
    match = LOOKML_LINK_PATH_PATTERN.match(urlsplit(lookml_link).path)
    return unquote(match[1]) if match else None


def https_repo_url_from_git_remote(remote: str) -> Optional[str]:
    """https URL of a scheme:// or [user@]host:path Git remote, without credentials or port; None if malformed."""
    try:
        if "://" in remote:
            parts = urlsplit(remote)
            host, path = parts.hostname, parts.path
        else:
            scp_match = GIT_SCP_REMOTE_PATTERN.match(remote)
            if not scp_match:
                return None
            host, path = scp_match[1].lower(), scp_match[2]
    except ValueError:
        return None
    repo_path = path.strip("/").removesuffix(".git")
    if not host or "/" not in repo_path:
        return None
    return f"https://{GIT_HOST_ALIASES.get(host, host)}/{repo_path}"


@dataclass
class LookerViewId:
    project_name: str
    model_name: str
    view_name: str
    file_path: str

    def get_mapping(self, config: LookerCommonConfig) -> ViewNamingPatternMapping:
        return ViewNamingPatternMapping(
            platform=config.platform_name,
            env=config.env.lower(),
            project=self.project_name,
            model=self.model_name,
            name=self.view_name,
            file_path=remove_suffix(self.file_path, ".view.lkml"),
            folder_path=os.path.dirname(self.file_path),
        )

    @field_validator("view_name", mode="after")
    @classmethod
    def remove_quotes(cls, v: str) -> str:
        # Sanitize the name.
        v = v.replace('"', "").replace("`", "")
        return v

    def preprocess_file_path(self, file_path: str) -> str:
        new_file_path: str = str(file_path)

        str_to_remove: List[str] = [
            "\\.view\\.lkml$",  # escape the . using \
        ]

        for pattern in str_to_remove:
            new_file_path = re.sub(pattern, "", new_file_path)

        extracted_project = extract_project_from_imported_file_path(new_file_path)
        if extracted_project is not None:
            project_in_path = extracted_project
        elif new_file_path.startswith(IMPORTED_PROJECTS_PREFIX):
            logger.warning(
                f"Malformed imported_projects path for view '{self.view_name}': {new_file_path}"
            )
            project_in_path = self.project_name
        else:
            project_in_path = self.project_name
        str_to_replace: Dict[str, str] = {
            f"^{IMPORTED_PROJECTS_PREFIX}{re.escape(project_in_path)}/": "",
            "/": ".",  # / is not urn friendly
        }

        for pattern in str_to_replace:
            new_file_path = re.sub(pattern, str_to_replace[pattern], new_file_path)

        logger.debug(f"Original file path {file_path}")
        logger.debug(f"After preprocessing file path {new_file_path}")

        return new_file_path

    def get_urn(self, config: LookerCommonConfig) -> str:
        n_mapping: ViewNamingPatternMapping = self.get_mapping(config)

        n_mapping.file_path = self.preprocess_file_path(n_mapping.file_path)

        dataset_name = config.view_naming_pattern.replace_variables(n_mapping)

        platform_detail = config.view_platform_detail(self.project_name)
        generated_urn = builder.make_dataset_urn_with_platform_instance(
            platform=config.platform_name,
            name=dataset_name,
            platform_instance=platform_detail.platform_instance,
            env=platform_detail.env,
        )

        logger.debug(
            f"LookerViewId.get_urn for view '{self.view_name}': project='{self.project_name}', model='{self.model_name}', file_path='{self.file_path}', dataset_name='{dataset_name}', generated_urn='{generated_urn}'"
        )

        return generated_urn

    def get_view_dataset_name(self, config: LookerCommonConfig) -> str:
        n_mapping: ViewNamingPatternMapping = self.get_mapping(config)
        n_mapping.file_path = self.preprocess_file_path(n_mapping.file_path)
        return config.view_naming_pattern.replace_variables(n_mapping)

    def get_browse_path(self, config: LookerCommonConfig) -> str:
        browse_path = config.view_browse_pattern.replace_variables(
            self.get_mapping(config)
        )
        return browse_path

    def get_browse_path_v2(self, config: LookerCommonConfig) -> BrowsePathsV2Class:
        project_key = gen_project_key(config, self.project_name)
        view_path = (
            remove_suffix(self.file_path, ".view.lkml")
            if "{file_path}" in config.view_browse_pattern.pattern
            else os.path.dirname(self.file_path)
        )
        if view_path:
            path_entries = [
                BrowsePathEntryClass(id=path) for path in view_path.split("/")
            ]
        else:
            path_entries = []
        return BrowsePathsV2Class(
            path=[
                BrowsePathEntryClass(id="Develop"),
                BrowsePathEntryClass(id=project_key.as_urn(), urn=project_key.as_urn()),
                *path_entries,
            ],
        )

    def get_view_dataset_parent_container(
        self, config: LookerCommonConfig
    ) -> List[str]:
        project_key = gen_project_key(config, self.project_name)
        view_path = (
            remove_suffix(self.file_path, ".view.lkml")
            if "{file_path}" in config.view_browse_pattern.pattern
            else os.path.dirname(self.file_path)
        )
        path_entries = view_path.split("/") if view_path else []
        return [
            "Develop",
            project_key.as_urn(),
            *path_entries,
        ]


class ViewFieldType(Enum):
    DIMENSION = "Dimension"
    DIMENSION_GROUP = "Dimension Group"
    MEASURE = "Measure"
    UNKNOWN = "Unknown"


class ViewFieldDimensionGroupType(Enum):
    # Ref: https://cloud.google.com/looker/docs/reference/param-field-dimension-group
    TIME = "time"
    DURATION = "duration"


class ViewFieldValue(Enum):
    NOT_AVAILABLE = "NotAvailable"


@dataclass
class ViewField:
    name: str
    label: Optional[str]
    type: str
    description: str
    field_type: ViewFieldType
    project_name: Optional[str] = None
    source_file: Optional[str] = None
    view_name: Optional[str] = None
    is_primary_key: bool = False
    tags: List[str] = dataclasses_field(default_factory=list)
    group_label: Optional[str] = None
    # Raw LookML `sql:`; only populated when parsed from LookML files.
    sql: Optional[str] = None
    hidden: bool = False
    # LookML text of a measure's `filters:`, kept verbatim for display.
    filters: Optional[str] = None

    # It is the list of ColumnRef for derived view defined using SQL otherwise simple column name
    upstream_fields: Union[List[ColumnRef]] = dataclasses_field(default_factory=list)

    @classmethod
    def view_fields_from_dict(
        cls,
        field_dict: Dict,
        upstream_column_ref: List[ColumnRef],
        type_cls: ViewFieldType,
        populate_sql_logic_in_descriptions: bool,
    ) -> "ViewField":
        is_primary_key = field_dict.get("primary_key", "no") == "yes"

        name = field_dict["name"]

        native_type = field_dict.get("type", "string")

        default_description = (
            f"sql:{field_dict['sql']}"
            if "sql" in field_dict and populate_sql_logic_in_descriptions
            else ""
        )

        description = field_dict.get("description", default_description)

        label = field_dict.get("label", "")
        group_label = field_dict.get("group_label")
        # lkml parses both `filters: [...]` and the legacy block form into filters__all.
        raw_filters = field_dict.get("filters__all")

        return ViewField(
            name=name,
            type=native_type,
            label=label,
            description=description,
            is_primary_key=is_primary_key,
            field_type=type_cls,
            tags=field_dict.get("tags") or [],
            upstream_fields=upstream_column_ref,
            group_label=group_label,
            sql=field_dict.get("sql"),
            hidden=field_dict.get("hidden", "no") == "yes",
            filters=lkml.dump({"filters__all": raw_filters}) if raw_filters else None,
        )


@dataclass
class ExploreUpstreamViewField:
    explore: LookmlModelExplore
    field: LookmlModelExploreField

    def _form_field_name(
        self,
        view_project_map: Dict[str, str],
        explore_project_name: str,
        model_name: str,
        upstream_views_file_path: Dict[str, Optional[str]],
        config: LookerCommonConfig,
        remove_variant: bool = False,
        view_aliases: Optional[Dict[str, str]] = None,
    ) -> Optional[ColumnRef]:
        assert self.field.name is not None

        if len(self.field.name.split(".")) != 2:
            return None  # Inconsistent info received

        view_name: Optional[str] = (
            LookerUtil.extract_view_name_from_lookml_model_explore_field(self.field)
        )
        if view_name is None:
            view_name = self.explore.name
        if view_name is not None and view_aliases:
            view_name = view_aliases.get(view_name, view_name)

        field_name = self.field.name.split(".")[1]

        if remove_variant and self.field.field_group_variant is not None:
            # remove variant at the end. +1 for "_"
            field_name = field_name[
                : -(len(self.field.field_group_variant.lower()) + 1)
            ]

        # Validate that field_name is not empty to prevent invalid schema field URNs
        if not field_name or not field_name.strip():
            logger.warning(
                f"Empty field name detected for field '{self.field.name}' in explore '{self.explore.name}'. "
                f"Skipping field to prevent invalid schema field URN generation."
            )
            return None

        assert view_name  # for lint false positive

        project_include: ProjectInclude = ProjectInclude(
            project=view_project_map.get(view_name, BASE_PROJECT_NAME),
            include=view_name,
        )

        file_path: Optional[str] = (
            upstream_views_file_path.get(view_name)
            if upstream_views_file_path.get(view_name)
            else ViewFieldValue.NOT_AVAILABLE.value
        )

        assert file_path

        view_urn = LookerViewId(
            project_name=(
                project_include.project
                if project_include.project != BASE_PROJECT_NAME
                else explore_project_name
            ),
            model_name=model_name,
            view_name=project_include.include,
            file_path=file_path,
        ).get_urn(config)

        return ColumnRef(
            table=view_urn,
            column=field_name,
        )

    def upstream(
        self,
        view_project_map: Dict[str, str],
        explore_project_name: str,
        model_name: str,
        upstream_views_file_path: Dict[str, Optional[str]],
        config: LookerCommonConfig,
        view_aliases: Optional[Dict[str, str]] = None,
    ) -> Optional[ColumnRef]:
        assert self.field.name is not None

        if self.field.dimension_group is None or self.field.field_group_variant is None:
            return self._form_field_name(
                view_project_map,
                explore_project_name,
                model_name,
                upstream_views_file_path,
                config,
                view_aliases=view_aliases,
            )

        if self.field.type is None or not self.field.type.startswith("date_"):
            return self._form_field_name(
                view_project_map,
                explore_project_name,
                model_name,
                upstream_views_file_path,
                config,
                view_aliases=view_aliases,
            )  # for Dimensional Group the type is always start with date_[time|date]

        if not self.field.name.endswith(f"_{self.field.field_group_variant.lower()}"):
            return self._form_field_name(
                view_project_map,
                explore_project_name,
                model_name,
                upstream_views_file_path,
                config,
                view_aliases=view_aliases,
            )  # if the explore field is generated because of  Dimensional Group in View
            # then the field_name should ends with field_group_variant

        return self._form_field_name(
            view_project_map,
            explore_project_name,
            model_name,
            upstream_views_file_path,
            config,
            remove_variant=True,
            view_aliases=view_aliases,
        )


def _is_imported_source_file(source_file: Optional[str]) -> bool:
    return extract_project_from_imported_file_path(source_file) is not None


def _is_local_source_file(source_file: Optional[str]) -> bool:
    return source_file is not None and not _is_imported_source_file(source_file)


@dataclass
class _ViewFieldSource:
    view_name: str
    source_file: Optional[str]
    can_veto: bool


@dataclass
class _ViewLocation:
    imported_project: Optional[str]
    file_path: Optional[str]


def _resolve_one_view(
    view_name: str,
    sources: List[_ViewFieldSource],
    reporter: SourceReport,
) -> _ViewLocation:
    """
    Classify a view from its field source_files. Three states, not two:

    - imported_projects/X/... is evidence the view lives in project X
    - a local path on a schema field is evidence it lives in the explore project
    - source_file=None is no information and must not veto an imported mapping

    Parameters set can_veto=False: an imported parameter is still evidence, but a
    missing or local parameter path is not proof the view is defined locally.
    Fields remapped from an explore alias use the same rule — an explore-scoped
    local path is not proof the imported view is local.

    Cross-project includes emit the view entity under include.project, so an
    all-imported view must keep that project. Project and file path are taken
    from the same class so they cannot disagree.
    """
    local_paths: List[str] = [
        source.source_file
        for source in sources
        if source.can_veto
        and source.source_file is not None
        and _is_local_source_file(source.source_file)
    ]
    imported_sources: List[_ViewFieldSource] = [
        source
        for source in sources
        if source.source_file is not None
        and _is_imported_source_file(source.source_file)
    ]

    if local_paths:
        first_path = local_paths[0]
        if len(set(local_paths)) > 1:
            reporter.warning(
                title="Conflicting View File Paths",
                message="View has fields with different source_file paths.",
                context=f"View: {view_name}, using: {first_path}",
            )
        return _ViewLocation(imported_project=None, file_path=first_path)

    if imported_sources:
        imported_projects: List[str] = []
        for source in imported_sources:
            project = extract_project_from_imported_file_path(source.source_file)
            assert project is not None
            imported_projects.append(project)
        first_project = imported_projects[0]
        if len(set(imported_projects)) > 1:
            reporter.warning(
                title="Conflicting Imported View Projects",
                message="View has fields from different imported projects.",
                context=f"View: {view_name}, using: {first_project}",
            )
        imported_paths: List[str] = [
            source.source_file
            for source in imported_sources
            if source.source_file is not None
            and extract_project_from_imported_file_path(source.source_file)
            == first_project
        ]
        first_path = imported_paths[0]
        if len(set(imported_paths)) > 1:
            reporter.warning(
                title="Conflicting View File Paths",
                message="View has fields with different source_file paths.",
                context=f"View: {view_name}, using: {first_path}",
            )
        return _ViewLocation(imported_project=first_project, file_path=first_path)

    other_paths: List[str] = [
        source.source_file for source in sources if source.source_file is not None
    ]
    return _ViewLocation(
        imported_project=None,
        file_path=other_paths[0] if other_paths else None,
    )


def resolve_view_locations(
    view_names: Iterable[str],
    schema_fields: Sequence[LookmlModelExploreField],
    parameter_fields: Sequence[LookmlModelExploreField],
    reporter: SourceReport,
    view_aliases: Optional[Dict[str, str]] = None,
) -> Dict[str, _ViewLocation]:
    aliases = view_aliases or {}
    sources_by_view: Dict[str, List[_ViewFieldSource]] = {}

    def _add(
        fields: Sequence[LookmlModelExploreField],
        can_veto: bool,
    ) -> None:
        for field in fields:
            field_view_name = (
                LookerUtil.extract_view_name_from_lookml_model_explore_field(field)
            )
            if field_view_name is None:
                continue
            canonical_view_name = aliases.get(field_view_name, field_view_name)
            remapped = canonical_view_name != field_view_name
            sources_by_view.setdefault(canonical_view_name, []).append(
                _ViewFieldSource(
                    view_name=canonical_view_name,
                    source_file=field.source_file,
                    can_veto=can_veto and not remapped,
                )
            )

    _add(schema_fields, can_veto=True)
    _add(parameter_fields, can_veto=False)

    # Explore/join views stay in the result even with no fields. Field-extracted
    # names — original_view for extends parents — must also be classified:
    # _form_field_name looks them up, and they are often absent from views.
    names_to_resolve: List[str] = []
    seen: Set[str] = set()
    for view_name in list(view_names) + list(sources_by_view.keys()):
        if view_name in seen:
            continue
        seen.add(view_name)
        names_to_resolve.append(view_name)

    return {
        view_name: _resolve_one_view(
            view_name, sources_by_view.get(view_name, []), reporter
        )
        for view_name in names_to_resolve
    }


class LookerUtil:
    field_type_mapping = {
        **POSTGRES_TYPES_MAP,
        **SNOWFLAKE_TYPES_MAP,
        "date": DateTypeClass,
        "date_date": DateTypeClass,
        "date_day_of_month": NumberTypeClass,
        "date_day_of_week": EnumTypeClass,
        "date_day_of_week_index": EnumTypeClass,
        "date_fiscal_month_num": NumberTypeClass,
        "date_fiscal_quarter": DateTypeClass,
        "date_fiscal_quarter_of_year": EnumTypeClass,
        "date_hour": TimeTypeClass,
        "date_hour_of_day": NumberTypeClass,
        "date_month": DateTypeClass,
        "date_month_num": NumberTypeClass,
        "date_month_name": EnumTypeClass,
        "date_quarter": DateTypeClass,
        "date_quarter_of_year": EnumTypeClass,
        "date_time": TimeTypeClass,
        "date_time_of_day": TimeTypeClass,
        "date_microsecond": TimeTypeClass,
        "date_millisecond": TimeTypeClass,
        "date_minute": TimeTypeClass,
        "date_raw": TimeTypeClass,
        "date_second": TimeTypeClass,
        "date_week": TimeTypeClass,
        "date_year": DateTypeClass,
        "date_day_of_year": NumberTypeClass,
        "date_week_of_year": NumberTypeClass,
        "date_fiscal_year": DateTypeClass,
        "duration_day": StringTypeClass,
        "duration_hour": StringTypeClass,
        "duration_minute": StringTypeClass,
        "duration_month": StringTypeClass,
        "duration_quarter": StringTypeClass,
        "duration_second": StringTypeClass,
        "duration_week": StringTypeClass,
        "duration_year": StringTypeClass,
        "distance": NumberTypeClass,
        "duration": NumberTypeClass,
        "location": UnionTypeClass,
        "number": NumberTypeClass,
        "string": StringTypeClass,
        "tier": EnumTypeClass,
        "time": TimeTypeClass,
        "unquoted": StringTypeClass,
        "yesno": BooleanTypeClass,
        "zipcode": EnumTypeClass,
        "int": NumberTypeClass,
        "average": NumberTypeClass,
        "average_distinct": NumberTypeClass,
        "count": NumberTypeClass,
        "count_distinct": NumberTypeClass,
        "list": ArrayTypeClass,
        "max": NumberTypeClass,
        "median": NumberTypeClass,
        "median_distinct": NumberTypeClass,
        "min": NumberTypeClass,
        "percent_of_previous": NumberTypeClass,
        "percent_of_total": NumberTypeClass,
        "percentile": NumberTypeClass,
        "percentile_distinct": NumberTypeClass,
        "running_total": NumberTypeClass,
        "sum": NumberTypeClass,
        "sum_distinct": NumberTypeClass,
        "unknown": NullTypeClass,
    }

    @staticmethod
    def _extract_view_from_field(field: str) -> str:
        assert field.count(".") == 1, (
            f"Error: A field must be prefixed by a view name, field is: {field}"
        )
        return field.split(".")[0]

    @staticmethod
    def extract_view_name_from_lookml_model_explore_field(
        field: LookmlModelExploreField,
    ) -> Optional[str]:
        """
        View name is either present in original_view or view property
        """
        if field.original_view is not None:
            return field.original_view

        return field.view

    @staticmethod
    def get_field_type(native_type: str) -> SchemaFieldDataType:
        type_class = LookerUtil.field_type_mapping.get(native_type)

        if type_class is None:
            # attempt Postgres modified type
            type_class = resolve_postgres_modified_type(native_type)

        # if still not found, log and continue
        if type_class is None:
            logger.debug(
                f"The type '{native_type}' is not recognized for field type, setting as NullTypeClass.",
            )
            type_class = NullTypeClass

        return SchemaFieldDataType(type=type_class())

    @staticmethod
    def _get_schema(
        platform_name: str,
        schema_name: str,
        view_fields: List[ViewField],
        reporter: SourceReport,
        tag_measures_and_dimensions: bool = True,
    ) -> Optional[SchemaMetadataClass]:
        if not view_fields:
            return None
        fields, primary_keys = LookerUtil._get_fields_and_primary_keys(
            view_fields=view_fields,
            reporter=reporter,
            tag_measures_and_dimensions=tag_measures_and_dimensions,
        )
        schema_metadata = SchemaMetadata(
            schemaName=schema_name,
            platform=f"urn:li:dataPlatform:{platform_name}",
            version=0,
            fields=fields,
            primaryKeys=primary_keys,
            hash="",
            platformSchema=OtherSchema(rawSchema=""),
        )
        return schema_metadata

    DIMENSION_TAG_URN = "urn:li:tag:Dimension"
    TEMPORAL_TAG_URN = "urn:li:tag:Temporal"
    MEASURE_TAG_URN = "urn:li:tag:Measure"

    type_to_tag_map: Dict[ViewFieldType, List[str]] = {
        ViewFieldType.DIMENSION: [DIMENSION_TAG_URN],
        ViewFieldType.DIMENSION_GROUP: [
            DIMENSION_TAG_URN,
            TEMPORAL_TAG_URN,
        ],
        ViewFieldType.MEASURE: [MEASURE_TAG_URN],
        ViewFieldType.UNKNOWN: [],
    }

    tag_definitions: Dict[str, TagPropertiesClass] = {
        DIMENSION_TAG_URN: TagPropertiesClass(
            name=DIMENSION_TAG_URN.split(":")[-1],
            description="A tag that is applied to all dimension fields.",
        ),
        TEMPORAL_TAG_URN: TagPropertiesClass(
            name=TEMPORAL_TAG_URN.split(":")[-1],
            description="A tag that is applied to all time-based (temporal) fields such as timestamps or durations.",
        ),
        MEASURE_TAG_URN: TagPropertiesClass(
            name=MEASURE_TAG_URN.split(":")[-1],
            description="A tag that is applied to all measures (metrics). Measures are typically the columns that you aggregate on",
        ),
    }

    # Add a pattern-based regex for checking if a tag is a group_label tag
    GROUP_LABEL_TAG_PATTERN = re.compile(r"^looker\:group_label\:(.+)$")

    @staticmethod
    def _get_tag_properties(tag_urn: str) -> TagPropertiesClass:
        # Check if this is a group_label tag
        tag_name = tag_urn[len("urn:li:tag:") :]
        match = LookerUtil.GROUP_LABEL_TAG_PATTERN.match(tag_name)

        if match:
            # This is a group_label tag, create tag definition on the fly
            group_label_value = match.group(1)
            return TagPropertiesClass(
                name=f"looker:group_label:{group_label_value}",
                description=f"Fields with Looker group label: {group_label_value}",
            )
        elif tag_urn in LookerUtil.tag_definitions:
            # This is a predefined tag
            return LookerUtil.tag_definitions[tag_urn]
        else:
            # Should not happen, but handle gracefully
            logger.warning(f"No tag definition found for tag URN: {tag_urn}")
            return TagPropertiesClass(
                name=tag_name,
                description=f"Tag: {tag_name}",
            )

    @staticmethod
    def _get_tags_from_field_type(
        field: ViewField, reporter: SourceReport
    ) -> Optional[GlobalTagsClass]:
        schema_field_tags: List[TagAssociationClass] = [
            TagAssociationClass(tag=builder.make_tag_urn(tag_name))
            for tag_name in field.tags
        ]

        if field.field_type in LookerUtil.type_to_tag_map:
            schema_field_tags.extend(
                [
                    TagAssociationClass(tag=tag_name)
                    for tag_name in LookerUtil.type_to_tag_map[field.field_type]
                ]
            )
        else:
            reporter.warning(
                title="Failed to Map View Field Type",
                message=f"Failed to map view field type {field.field_type}. Won't emit tags for measure and dimension",
                log=False,
            )

        # Add group_label as tags if present
        if field.group_label:
            schema_field_tags.append(
                TagAssociationClass(
                    tag=builder.make_tag_urn(f"looker:group_label:{field.group_label}")
                )
            )

        if schema_field_tags:
            return GlobalTagsClass(tags=schema_field_tags)

        return None

    @staticmethod
    def gen_tag_workunits() -> Iterable[MetadataWorkUnit]:
        for tag_urn in LookerUtil.tag_definitions:
            yield MetadataChangeProposalWrapper(
                entityUrn=tag_urn, aspect=LookerUtil._get_tag_properties(tag_urn)
            ).as_workunit()

    @staticmethod
    def view_field_to_schema_field(
        field: ViewField,
        reporter: SourceReport,
        tag_measures_and_dimensions: bool = True,
    ) -> SchemaField:
        return SchemaField(
            fieldPath=field.name,
            type=LookerUtil.get_field_type(field.type),
            nativeDataType=field.type,
            label=field.label,
            description=(
                field.description
                if tag_measures_and_dimensions is True
                else f"{field.field_type.value}. {field.description}"
            ),
            globalTags=(
                LookerUtil._get_tags_from_field_type(field, reporter)
                if tag_measures_and_dimensions is True
                else None
            ),
            isPartOfKey=field.is_primary_key,
        )

    @staticmethod
    def _get_fields_and_primary_keys(
        view_fields: List[ViewField],
        reporter: SourceReport,
        tag_measures_and_dimensions: bool = True,
    ) -> Tuple[List[SchemaField], List[str]]:
        primary_keys: List = []
        fields = []
        for field in view_fields:
            schema_field = LookerUtil.view_field_to_schema_field(
                field, reporter, tag_measures_and_dimensions
            )
            fields.append(schema_field)
            if field.is_primary_key:
                primary_keys.append(schema_field.fieldPath)
        return fields, primary_keys

    @staticmethod
    def _display_name(name: str) -> str:
        """Returns a display name that corresponds to the Looker conventions"""
        return name.replace("_", " ").title() if name else name

    @staticmethod
    def create_query_request(q: dict, limit: Optional[str] = None) -> WriteQuery:
        return WriteQuery(
            model=q["model"],
            view=q["view"],
            fields=q.get("fields"),
            filters=q.get("filters"),
            filter_expression=q.get("filter_expressions"),
            sorts=q.get("sorts"),
            limit=q.get("limit") or limit,
            column_limit=q.get("column_limit"),
            vis_config={"type": "looker_column"},
            filter_config=q.get("filter_config"),
            query_timezone="UTC",
        )


@dataclass
class LookerExploreJoin:
    """The structured definition of a single join within a Looker explore.

    Looker's explore joins carry the relationship semantics (which view is
    joined, on what condition, with what cardinality) that are needed to
    reconstruct the explore's semantic model. The ingestion historically only
    derived join membership for lineage and discarded these fields.
    """

    # name of the join (the joined view, or the join alias when `from` is set)
    name: str
    # `from` param: the actual view when the join is aliased
    from_view: Optional[str] = None
    sql_on: Optional[str] = None
    relationship: Optional[str] = None  # e.g. many_to_one, one_to_one
    join_type: Optional[str] = None  # e.g. left_outer, inner
    foreign_key: Optional[str] = None

    @classmethod
    def from_api_join(
        cls, join: LookmlModelExploreJoins
    ) -> Optional["LookerExploreJoin"]:
        if join.name is None:
            return None
        return cls(
            name=join.name,
            from_view=join.from_,
            sql_on=join.sql_on,
            relationship=join.relationship,
            join_type=join.type,
            foreign_key=join.foreign_key,
        )

    @classmethod
    def from_lkml_join(cls, join: Dict[str, Any]) -> Optional["LookerExploreJoin"]:
        name = join.get("name")
        if name is None:
            return None
        return cls(
            name=name,
            from_view=join.get("from"),
            sql_on=join.get("sql_on"),
            relationship=join.get("relationship"),
            join_type=join.get("type"),
            foreign_key=join.get("foreign_key"),
        )

    def to_lookml_dict(self) -> Dict[str, Any]:
        join_dict: Dict[str, Any] = {"name": self.name}
        if self.from_view is not None:
            join_dict["from"] = self.from_view
        if self.join_type is not None:
            join_dict["type"] = self.join_type
        if self.relationship is not None:
            join_dict["relationship"] = self.relationship
        if self.foreign_key is not None:
            join_dict["foreign_key"] = self.foreign_key
        if self.sql_on is not None:
            join_dict["sql_on"] = self.sql_on
        return join_dict


@dataclass
class LookerExplore:
    name: str
    model_name: str
    project_name: Optional[str] = None
    label: Optional[str] = None
    description: Optional[str] = None
    upstream_views: Optional[List[ProjectInclude]] = (
        None  # captures the view name(s) this explore is derived from
    )
    upstream_views_file_path: Dict[str, Optional[str]] = dataclasses_field(
        default_factory=dict
    )  # view_name is key and file_path is value. A single file may contains multiple views
    joins: Optional[List[str]] = None
    # Structured join definitions (relationship semantics), used to reconstruct
    # the explore's semantic model. Distinct from `joins`, which only holds the
    # field names referenced in join conditions (retained for lineage).
    join_definitions: Optional[List[LookerExploreJoin]] = None
    fields: Optional[List[ViewField]] = None  # the fields exposed in this explore
    source_file: Optional[str] = None
    # Repo-relative path of the defining file; the API's source_file is only the file name.
    lookml_file_path: Optional[str] = None
    tags: List[str] = dataclasses_field(default_factory=list)
    hidden: Optional[bool] = None

    @field_validator("name", mode="after")
    @classmethod
    def remove_quotes(cls, v: str) -> str:
        # Sanitize the name.
        v = v.replace('"', "").replace("`", "")
        return v

    @staticmethod
    def _get_fields_from_sql_equality(sql_fragment: str) -> List[str]:
        field_match = re.compile(r"\${([^}]+)}")
        return field_match.findall(sql_fragment)

    @classmethod
    def from_dict(
        cls,
        model_name: str,
        dict: Dict,
        resolved_includes: List[ProjectInclude],
        looker_viewfile_loader: LookerViewFileLoader,
        reporter: LookMLSourceReport,
        model_explores_map: Dict[str, dict],
    ) -> "LookerExplore":
        view_names: Set[str] = set()
        joins = None
        join_definitions: List[LookerExploreJoin] = []
        assert "name" in dict, "Explore doesn't have a name field, this isn't allowed"

        # The view name that the explore refers to is resolved in the following order of priority:
        # 1. view_name: https://cloud.google.com/looker/docs/reference/param-explore-view-name
        # 2. from: https://cloud.google.com/looker/docs/reference/param-explore-from
        # 3. default to the name of the explore
        view_names.add(dict.get("view_name") or dict.get("from") or dict["name"])

        if dict.get("joins", {}) != {}:
            # additionally for join-based explores, pull in the linked views
            assert "joins" in dict
            for join in dict["joins"]:
                join_from = join.get("from")
                view_names.add(join_from or join["name"])
                sql_on = join.get("sql_on", None)
                if sql_on is not None:
                    fields = cls._get_fields_from_sql_equality(sql_on)
                    joins = fields
                join_definition = LookerExploreJoin.from_lkml_join(join)
                if join_definition is not None:
                    join_definitions.append(join_definition)

        upstream_views: List[ProjectInclude] = []
        # create the list of extended explores
        extends = list(
            itertools.chain.from_iterable(
                dict.get("extends", dict.get("extends__all", []))
            )
        )
        if extends:
            for extended_explore in extends:
                if extended_explore in model_explores_map:
                    parsed_explore = LookerExplore.from_dict(
                        model_name,
                        model_explores_map[extended_explore],
                        resolved_includes,
                        looker_viewfile_loader,
                        reporter,
                        model_explores_map,
                    )
                    upstream_views.extend(parsed_explore.upstream_views or [])
                else:
                    logger.warning(
                        f"Could not find extended explore {extended_explore} for explore {dict['name']} in model {model_name}"
                    )
        else:
            # we only fallback to the view_names list if this is not an extended explore
            for view_name in view_names:
                info = find_view_from_resolved_includes(
                    None,
                    resolved_includes,
                    looker_viewfile_loader,
                    view_name,
                    reporter,
                )
                if not info:
                    logger.warning(
                        f"Could not resolve view {view_name} for explore {dict['name']} in model {model_name}"
                    )
                else:
                    logger.debug(
                        f"LookerExplore.from_dict adding upstream view for explore '{dict['name']}' (model='{model_name}'): view_name='{view_name}', info[0].project='{info[0].project}'"
                    )
                    upstream_views.append(
                        ProjectInclude(project=info[0].project, include=view_name)
                    )

        return LookerExplore(
            model_name=model_name,
            name=dict["name"],
            label=dict.get("label"),
            description=dict.get("description"),
            upstream_views=upstream_views,
            joins=joins,
            join_definitions=join_definitions or None,
            # This method is getting called from lookml_source's get_internal_workunits method
            # & upstream_views_file_path is not in use in that code flow
            upstream_views_file_path={},
            tags=cast(List, dict.get("tags")) if dict.get("tags") is not None else [],
        )

    @classmethod
    def from_api(  # noqa: C901
        cls,
        model: str,
        explore_name: str,
        client: LookerAPI,
        reporter: SourceReport,
        source_config: LookerDashboardSourceConfig,
    ) -> Optional["LookerExplore"]:
        try:
            explore = client.lookml_model_explore(model, explore_name)

            views: Set[str] = set()

            if explore.view_name is not None and explore.view_name != explore.name:
                # explore is not named after a view and is instead using a from field, which is modeled as view_name.
                aliased_explore = True
                views.add(explore.view_name)
            else:
                # otherwise, the explore name is a view, so add it to the set.
                aliased_explore = False
                if explore.name is not None:
                    views.add(explore.name)

            join_definitions: List[LookerExploreJoin] = []
            if explore.joins is not None and explore.joins != []:
                join_to_orig_name_map = {}
                potential_views = []
                for e in explore.joins:
                    if e.from_ is not None:
                        potential_views.append(e.from_)
                        join_to_orig_name_map[e.name] = e.from_
                    elif e.name is not None:
                        potential_views.append(e.name)
                    join_definition = LookerExploreJoin.from_api_join(e)
                    if join_definition is not None:
                        join_definitions.append(join_definition)
                for e_join in [
                    e for e in explore.joins if e.dependent_fields is not None
                ]:
                    assert e_join.dependent_fields is not None
                    for field_name in e_join.dependent_fields:
                        try:
                            view_name = LookerUtil._extract_view_from_field(field_name)
                            orig_name = join_to_orig_name_map.get(e_join.name)
                            if orig_name is not None:
                                view_name = orig_name
                            potential_views.append(view_name)
                        except AssertionError:
                            reporter.warning(
                                title="Missing View Name",
                                message="The field was not prefixed by a view name. This can happen when the field references another dynamic field.",
                                context=field_name,
                                log=False,
                            )
                            continue

                for view_name in potential_views:
                    if (view_name == explore.name) and aliased_explore:
                        # if the explore is aliased, then the joins could be referring to views using the aliased name.
                        # this needs to be corrected by switching to the actual view name of the explore
                        assert explore.view_name is not None
                        view_name = explore.view_name
                    views.add(view_name)

            view_fields: List[ViewField] = []
            field_name_vs_raw_explore_field: Dict = {}

            if explore.fields is not None:
                if explore.fields.dimensions is not None:
                    for dim_field in explore.fields.dimensions:
                        if dim_field.name is None:
                            continue
                        else:
                            field_name_vs_raw_explore_field[dim_field.name] = dim_field

                            view_fields.append(
                                ViewField(
                                    name=dim_field.name,
                                    label=dim_field.label_short,
                                    description=(
                                        dim_field.description
                                        if dim_field.description
                                        else ""
                                    ),
                                    type=(
                                        dim_field.type
                                        if dim_field.type is not None
                                        else ""
                                    ),
                                    field_type=(
                                        ViewFieldType.DIMENSION_GROUP
                                        if dim_field.dimension_group is not None
                                        else ViewFieldType.DIMENSION
                                    ),
                                    project_name=extract_project_from_imported_file_path(
                                        dim_field.source_file
                                    ),
                                    source_file=dim_field.source_file,
                                    view_name=LookerUtil.extract_view_name_from_lookml_model_explore_field(
                                        dim_field
                                    ),
                                    is_primary_key=(
                                        dim_field.primary_key
                                        if dim_field.primary_key
                                        else False
                                    ),
                                    upstream_fields=[],
                                    group_label=dim_field.field_group_label,
                                )
                            )
                if explore.fields.measures is not None:
                    for measure_field in explore.fields.measures:
                        if measure_field.name is None:
                            continue
                        else:
                            field_name_vs_raw_explore_field[measure_field.name] = (
                                measure_field
                            )

                            view_fields.append(
                                ViewField(
                                    name=measure_field.name,
                                    label=measure_field.label_short,
                                    description=(
                                        measure_field.description
                                        if measure_field.description
                                        else ""
                                    ),
                                    type=(
                                        measure_field.type
                                        if measure_field.type is not None
                                        else ""
                                    ),
                                    field_type=ViewFieldType.MEASURE,
                                    project_name=extract_project_from_imported_file_path(
                                        measure_field.source_file
                                    ),
                                    source_file=measure_field.source_file,
                                    view_name=LookerUtil.extract_view_name_from_lookml_model_explore_field(
                                        measure_field
                                    ),
                                    is_primary_key=(
                                        measure_field.primary_key
                                        if measure_field.primary_key
                                        else False
                                    ),
                                    upstream_fields=[],
                                    group_label=measure_field.field_group_label,
                                )
                            )

            schema_fields: List[LookmlModelExploreField] = []
            parameter_fields: List[LookmlModelExploreField] = []
            if explore.fields is not None:
                if explore.fields.dimensions is not None:
                    schema_fields.extend(explore.fields.dimensions)
                if explore.fields.measures is not None:
                    schema_fields.extend(explore.fields.measures)
                if explore.fields.parameters is not None:
                    parameter_fields.extend(explore.fields.parameters)

            view_aliases: Dict[str, str] = {}
            if (
                aliased_explore
                and explore.name is not None
                and explore.view_name is not None
            ):
                view_aliases[explore.name] = explore.view_name

            view_locations = resolve_view_locations(
                view_names=views,
                schema_fields=schema_fields,
                parameter_fields=parameter_fields,
                reporter=reporter,
                view_aliases=view_aliases,
            )
            view_project_map: Dict[str, str] = {
                view_name: location.imported_project
                for view_name, location in view_locations.items()
                if location.imported_project is not None
            }
            upstream_views_file_path: Dict[str, Optional[str]] = {
                view_name: location.file_path
                for view_name, location in view_locations.items()
            }
            for alias, canonical in view_aliases.items():
                if canonical in view_project_map:
                    view_project_map[alias] = view_project_map[canonical]
                if canonical in upstream_views_file_path:
                    upstream_views_file_path[alias] = upstream_views_file_path[
                        canonical
                    ]
            if view_project_map:
                logger.debug(f"views and their projects: {view_project_map}")
            if upstream_views_file_path:
                logger.debug(f"views and their file-paths: {upstream_views_file_path}")

            # form upstream of fields as all information is now available
            for view_field in view_fields:
                measure_upstream_field: ExploreUpstreamViewField = (
                    ExploreUpstreamViewField(
                        explore=explore,
                        field=field_name_vs_raw_explore_field[view_field.name],
                    )
                )

                assert explore.project_name is not None

                column_ref: Optional[ColumnRef] = measure_upstream_field.upstream(
                    view_project_map=view_project_map,
                    explore_project_name=explore.project_name,
                    model_name=model,
                    upstream_views_file_path=upstream_views_file_path,
                    config=source_config,
                    view_aliases=view_aliases,
                )
                view_field.upstream_fields = (
                    [column_ref] if column_ref is not None else []
                )

            looker_explore = cls(
                name=explore_name,
                model_name=model,
                project_name=explore.project_name,
                label=explore.label,
                description=explore.description,
                fields=view_fields,
                upstream_views=list(
                    ProjectInclude(
                        project=view_project_map.get(view_name, BASE_PROJECT_NAME),
                        include=view_name,
                    )
                    for view_name in views
                ),
                upstream_views_file_path=upstream_views_file_path,
                source_file=explore.source_file,
                lookml_file_path=lookml_file_path_from_link(explore.lookml_link),
                tags=list(explore.tags) if explore.tags is not None else [],
                hidden=explore.hidden,
                join_definitions=join_definitions or None,
            )
            logger.debug(f"Created LookerExplore from API: {looker_explore}")
            return looker_explore
        except SDKError as e:
            if "<title>Looker Not Found (404)</title>" in str(e):
                logger.info(
                    f"Explore {explore_name} in model {model} is referred to, but missing. Continuing..."
                )
            else:
                logger.warning(
                    f"Failed to extract explore {explore_name} from model {model}: {e}"
                )
        except DeserializeError as e:
            reporter.warning(
                title="Failed to fetch explore from the Looker API",
                message=(
                    "An error occurred while extracting the explore from the model. "
                    "Please check the explore and model configurations."
                ),
                context=f"Explore: {explore_name}, Model: {model}",
                exc=e,
            )
        except AssertionError:
            reporter.warning(
                title="Unable to find Views",
                message="Encountered exception while attempting to find dependent views for this chart",
                context=f"Explore: {explore_name}, Mode: {model}, Views: {views}",
                log=False,
            )
        return None

    def get_mapping(self, config: LookerCommonConfig) -> NamingPatternMapping:
        return NamingPatternMapping(
            platform=config.platform_name,
            project=self.project_name,  # type: ignore
            model=self.model_name,
            name=self.name,
            env=config.env.lower(),
        )

    def get_explore_urn(self, config: LookerCommonConfig) -> str:
        dataset_name = config.explore_naming_pattern.replace_variables(
            self.get_mapping(config)
        )
        logger.debug(
            f"Generated dataset_name={dataset_name} for explore with model_name={self.model_name}, name={self.name}"
        )

        return builder.make_dataset_urn_with_platform_instance(
            platform=config.platform_name,
            name=dataset_name,
            platform_instance=config.platform_instance,
            env=config.env,
        )

    def get_explore_browse_path(self, config: LookerCommonConfig) -> str:
        browse_path = config.explore_browse_pattern.replace_variables(
            self.get_mapping(config)
        )
        return browse_path

    def _get_url(self, base_url):
        base_url = remove_port_from_url(base_url)
        return f"{base_url}/explore/{self.model_name}/{self.name}"

    def _get_embed_url(self, base_url: str) -> str:
        base_url = remove_port_from_url(base_url)
        return f"{base_url}/embed/explore/{self.model_name}/{self.name}"

    def _build_explore_view_logic(self) -> Optional[str]:
        """Reconstruct the explore's LookML join graph as view logic.

        The Looker API/LookML does not expose an explore's source file the way
        it does for views, so the join relationships (sql_on, relationship,
        type) are otherwise lost. Serializing them into a LookML `explore`
        block lets downstream consumers reconstruct the semantic model
        symmetrically with how views store their raw LookML in viewLogic.
        """
        if not self.join_definitions:
            return None

        explore_dict: Dict[str, Any] = {"name": self.name}
        if self.label is not None:
            explore_dict["label"] = self.label
        explore_dict["joins"] = [
            join.to_lookml_dict() for join in self.join_definitions
        ]
        return str(lkml.dump({"explore": explore_dict})).strip()

    def _to_metadata_events(
        self,
        config: LookerCommonConfig,
        reporter: SourceReport,
        base_url: str,
        extract_embed_urls: bool,
    ) -> Dataset:
        """
        Generate a Dataset metadata event for this Looker Explore.

        Only generates datasets for explores that contain FROM clauses and do NOT contain joins.
        Passthrough explores and joins are handled via lineage and do not need additional nodes.
        """
        upstream_lineage = None
        view_name_to_urn_map: Dict[str, str] = {}

        if self.upstream_views is not None:
            assert self.project_name is not None
            upstreams: list[UpstreamClass] = []
            observed_lineage_ts = datetime.datetime.now(tz=datetime.timezone.utc)

            for view_ref in sorted(self.upstream_views):
                # set file_path to ViewFieldType.UNKNOWN if file_path is not available to keep backward compatibility
                # if we raise error on file_path equal to None then existing test-cases will fail as mock data
                # doesn't have required attributes.
                file_path: str = (
                    cast(str, self.upstream_views_file_path[view_ref.include])
                    if self.upstream_views_file_path.get(view_ref.include) is not None
                    else ViewFieldValue.NOT_AVAILABLE.value
                )

                view_urn = LookerViewId(
                    project_name=(
                        view_ref.project
                        if view_ref.project != BASE_PROJECT_NAME
                        else self.project_name
                    ),
                    model_name=self.model_name,
                    view_name=view_ref.include,
                    file_path=file_path,
                ).get_urn(config)

                upstreams.append(
                    UpstreamClass(
                        dataset=view_urn,
                        type=DatasetLineageTypeClass.VIEW,
                        auditStamp=AuditStamp(
                            time=int(observed_lineage_ts.timestamp() * 1000),
                            actor=CORPUSER_DATAHUB,
                        ),
                    )
                )
                view_name_to_urn_map[view_ref.include] = view_urn

            fine_grained_lineages: list[FineGrainedLineageClass] = []
            if config.extract_column_level_lineage:
                for field in self.fields or []:
                    # Skip creating fine-grained lineage for empty field names to prevent invalid schema field URNs
                    if not field.name or not field.name.strip():
                        logger.warning(
                            f"Skipping fine-grained lineage for field with empty name in explore '{self.name}'"
                        )
                        continue

                    for upstream_column_ref in field.upstream_fields:
                        # Skip creating fine-grained lineage for empty column names to prevent invalid schema field URNs
                        if (
                            not upstream_column_ref.column
                            or not upstream_column_ref.column.strip()
                        ):
                            logger.warning(
                                f"Skipping some fine-grained lineage for field '{field.name}' in explore '{self.name}' "
                                f"due to empty upstream column name in table '{upstream_column_ref.table}'"
                            )
                            continue

                        fine_grained_lineages.append(
                            FineGrainedLineageClass(
                                upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                                downstreamType=FineGrainedLineageDownstreamType.FIELD,
                                upstreams=[
                                    builder.make_schema_field_urn(
                                        upstream_column_ref.table,
                                        upstream_column_ref.column,
                                    )
                                ],
                                downstreams=[
                                    builder.make_schema_field_urn(
                                        self.get_explore_urn(config), field.name
                                    )
                                ],
                            )
                        )

            upstream_lineage = UpstreamLineage(
                upstreams=upstreams,
                fineGrainedLineages=fine_grained_lineages or None,
            )

        schema_metadata = None
        if self.fields is not None:
            schema_metadata = LookerUtil._get_schema(
                platform_name=config.platform_name,
                schema_name=self.name,
                view_fields=self.fields,
                reporter=reporter,
                tag_measures_and_dimensions=config.tag_measures_and_dimensions,
            )

        extra_aspects: List[Union[GlobalTagsClass, EmbedClass]] = []

        explore_tag_urns: List[TagUrn] = [TagUrn(tag) for tag in self.tags]
        if extract_embed_urls:
            extra_aspects.append(EmbedClass(renderUrl=self._get_embed_url(base_url)))

        custom_properties: Dict[str, Optional[str]] = {
            "project": self.project_name,
            "model": self.model_name,
            "looker.explore.label": self.label,
            "looker.explore.name": self.name,
            "looker.explore.file": self.source_file,
            "looker.explore.hidden": (
                str(self.hidden).lower() if self.hidden is not None else None
            ),
        }

        explore_view_logic = self._build_explore_view_logic()
        # Explores without joins intentionally emit no viewProperties so that
        # join-less explores remain unchanged. As a result, if an explore that
        # previously had joins later loses all of them, the prior viewLogic is
        # not actively cleared; this is acceptable since the value is a
        # reconstruction aid rather than authoritative lineage.
        # viewLanguage is hardcoded rather than importing
        # lookml_source.VIEW_LANGUAGE_LOOKML to avoid a circular import.
        view_definition = (
            ViewPropertiesClass(
                materialized=False,
                viewLogic=explore_view_logic,
                viewLanguage="lookml",
            )
            if explore_view_logic is not None
            else None
        )

        return Dataset(
            platform=config.platform_name,
            name=config.explore_naming_pattern.replace_variables(
                self.get_mapping(config)
            ),
            display_name=str(self.label)
            if self.label
            else LookerUtil._display_name(self.name),
            description=self.description,
            subtype=DatasetSubTypes.LOOKER_EXPLORE,
            env=config.env,
            platform_instance=config.platform_instance,
            custom_properties={
                k: str(v) for k, v in custom_properties.items() if v is not None
            },
            external_url=self._get_url(base_url),
            upstreams=upstream_lineage,
            schema=schema_metadata,
            view_definition=view_definition,
            parent_container=[
                "Explore",
                gen_model_key(config, self.model_name).as_urn(),
            ],
            tags=explore_tag_urns if explore_tag_urns else None,
            extra_aspects=extra_aspects,
        )


def gen_project_key(config: LookerCommonConfig, project_name: str) -> LookMLProjectKey:
    return LookMLProjectKey(
        platform=config.platform_name,
        instance=config.platform_instance,
        env=config.env,
        project_name=project_name,
    )


def gen_model_key(config: LookerCommonConfig, model_name: str) -> LookMLModelKey:
    return LookMLModelKey(
        platform=config.platform_name,
        instance=config.platform_instance,
        env=config.env,
        model_name=model_name,
    )


class LookerExploreRegistry:
    """A LRU caching registry of Looker Explores"""

    def __init__(
        self,
        looker_api: LookerAPI,
        report: SourceReport,
        source_config: LookerDashboardSourceConfig,
    ):
        self.client = looker_api
        self.report = report
        self.source_config = source_config

    @lru_cache(maxsize=200)
    def get_explore(self, model: str, explore: str) -> Optional[LookerExplore]:
        logger.debug(f"Retrieving explore: model={model}, explore={explore}")
        looker_explore = LookerExplore.from_api(
            model,
            explore,
            self.client,
            self.report,
            self.source_config,
        )
        if looker_explore is not None:
            logger.debug(
                f"Found explore with model_name={looker_explore.model_name}, name={looker_explore.name}"
            )
        else:
            logger.debug(f"No explore found for model={model}, explore={explore}")
        return looker_explore

    def compute_stats(self) -> Dict:
        return {
            "cache_info": self.get_explore.cache_info(),
        }


class StageLatency(Report):
    name: str
    start_time: Optional[datetime.datetime]
    end_time: Optional[datetime.datetime] = None

    def __init__(self, name: str, start_time: datetime.datetime):
        self.name = name
        self.start_time = start_time

    def compute_stats(self) -> None:
        if self.end_time and self.start_time:
            self.latency = self.end_time - self.start_time
            # clear out start and end times to keep logs clean
            self.start_time = None
            self.end_time = None


@dataclass
class LookerDashboardSourceReport(StaleEntityRemovalSourceReport):
    total_dashboards: int = 0
    dashboards_scanned: int = 0
    looks_scanned: int = 0
    filtered_dashboards: LossyList[str] = dataclasses_field(default_factory=LossyList)
    filtered_looks: LossyList[str] = dataclasses_field(default_factory=LossyList)
    dashboards_scanned_for_usage: int = 0
    charts_scanned_for_usage: int = 0
    explores_scanned_for_usage: int = 0
    charts_with_activity: LossySet[str] = dataclasses_field(default_factory=LossySet)
    # Explores that had usage activity, keyed by "<model>::<explore>"
    explores_with_activity: LossySet[str] = dataclasses_field(default_factory=LossySet)
    accessed_dashboards: int = 0
    dashboards_with_activity: LossySet[str] = dataclasses_field(
        default_factory=LossySet
    )

    # Entities that don't seem to exist, so we don't emit usage aspects for them despite having usage data
    dashboards_skipped_for_usage: LossySet[str] = dataclasses_field(
        default_factory=LossySet
    )
    charts_skipped_for_usage: LossySet[str] = dataclasses_field(
        default_factory=LossySet
    )
    explores_skipped_for_usage: LossySet[str] = dataclasses_field(
        default_factory=LossySet
    )

    stage_latency: List[StageLatency] = dataclasses_field(default_factory=list)
    _looker_explore_registry: Optional[LookerExploreRegistry] = None
    total_explores: int = 0
    explores_scanned: int = 0

    resolved_user_ids: int = 0
    email_ids_missing: int = 0  # resolved users with missing email addresses
    looker_user_count: int = 0

    _looker_api: Optional[LookerAPI] = None
    query_latency: Dict[str, datetime.timedelta] = dataclasses_field(
        default_factory=dict
    )
    user_resolution_latency: Dict[str, datetime.timedelta] = dataclasses_field(
        default_factory=dict
    )

    def report_total_dashboards(self, total_dashboards: int) -> None:
        self.total_dashboards = total_dashboards

    def report_dashboards_scanned(self) -> None:
        self.dashboards_scanned += 1

    def report_charts_scanned(self) -> None:
        self.looks_scanned += 1

    def report_dashboards_dropped(self, model: str) -> None:
        self.filtered_dashboards.append(model)

    def report_charts_dropped(self, view: str) -> None:
        self.filtered_looks.append(view)

    def report_dashboards_scanned_for_usage(self, num_dashboards: int) -> None:
        self.dashboards_scanned_for_usage += num_dashboards

    def report_charts_scanned_for_usage(self, num_charts: int) -> None:
        self.charts_scanned_for_usage += num_charts

    def report_explores_scanned_for_usage(self, num_explores: int) -> None:
        self.explores_scanned_for_usage += num_explores

    def report_upstream_latency(
        self, start_time: datetime.datetime, end_time: datetime.datetime
    ) -> None:
        # recording total combined latency is not very useful, keeping this method as a placeholder
        # for future implementation of min / max / percentiles etc.
        pass

    def report_query_latency(
        self, query_type: str, latency: datetime.timedelta
    ) -> None:
        self.query_latency[query_type] = latency

    def report_user_resolution_latency(
        self, generator_type: str, latency: datetime.timedelta
    ) -> None:
        self.user_resolution_latency[generator_type] = latency

    def report_stage_start(self, stage_name: str) -> None:
        self.stage_latency.append(
            StageLatency(name=stage_name, start_time=datetime.datetime.now())
        )

    def report_stage_end(self, stage_name: str) -> None:
        if self.stage_latency[-1].name == stage_name:
            self.stage_latency[-1].end_time = datetime.datetime.now()

    @contextmanager
    def report_stage(self, stage_name: str) -> Iterator[None]:
        try:
            self.report_stage_start(stage_name)
            yield
        finally:
            self.report_stage_end(stage_name)

    def compute_stats(self) -> None:
        if self.total_dashboards:
            self.dashboard_process_percentage_completion = round(
                100 * self.dashboards_scanned / self.total_dashboards, 2
            )
        if self._looker_explore_registry:
            self.explore_registry_stats = self._looker_explore_registry.compute_stats()

        if self.total_explores:
            self.explores_process_percentage_completion = round(
                100 * self.explores_scanned / self.total_explores, 2
            )

        if self._looker_api:
            self.looker_api_stats = self._looker_api.compute_stats()
        return super().compute_stats()


@dataclass
class LookerUser:
    id: str
    email: Optional[str]
    display_name: Optional[str]
    first_name: Optional[str]
    last_name: Optional[str]

    @classmethod
    def create_looker_user(cls, raw_user: User) -> "LookerUser":
        assert raw_user.id is not None
        return LookerUser(
            raw_user.id,
            raw_user.email,
            raw_user.display_name,
            raw_user.first_name,
            raw_user.last_name,
        )

    def get_urn(self, strip_user_ids_from_email: bool) -> Optional[str]:
        user = self.email
        if user and strip_user_ids_from_email:
            user = user.split("@")[0]

        if not user:
            return None
        return builder.make_user_urn(user)


@dataclass
class InputFieldElement:
    name: str
    view_field: Optional[ViewField]
    model: str = ""
    explore: str = ""


@dataclass
class LookerDashboardElement:
    id: str
    title: str
    query_slug: str
    upstream_explores: List[LookerExplore]
    look_id: Optional[str]
    type: Optional[str] = None
    description: Optional[str] = None
    input_fields: Optional[List[InputFieldElement]] = None
    folder_path: Optional[str] = None  # for independent looks.
    folder: Optional[LookerFolder] = None
    owner: Optional[LookerUser] = None

    def url(self, base_url: str) -> str:
        # A dashboard element can use a look or just a raw query against an explore
        base_url = remove_port_from_url(base_url)
        if self.look_id is not None:
            return f"{base_url}/looks/{self.look_id}"
        else:
            return f"{base_url}/x/{self.query_slug}"

    def embed_url(self, base_url: str) -> Optional[str]:
        # A dashboard element can use a look or just a raw query against an explore
        base_url = remove_port_from_url(base_url)
        if self.look_id is not None:
            return f"{base_url}/embed/looks/{self.look_id}"
        else:
            # No embeddable URL
            return None

    def get_urn_element_id(self):
        # A dashboard element can use a look or just a raw query against an explore
        return f"dashboard_elements.{self.id}"

    def get_view_urns(self, config: LookerCommonConfig) -> List[str]:
        return [v.get_explore_urn(config) for v in self.upstream_explores]


# These function will avoid to create LookerDashboard object to get the Looker Dashboard urn id part
def get_urn_looker_dashboard_id(id_: str) -> str:
    return f"dashboards.{id_}"


def get_urn_looker_element_id(id_: str) -> str:
    return f"dashboard_elements.{id_}"


@dataclass
class LookerDashboard:
    id: str
    title: str
    dashboard_elements: List[LookerDashboardElement]
    created_at: Optional[datetime.datetime]
    description: Optional[str] = None
    folder_path: Optional[str] = None
    folder: Optional[LookerFolder] = None
    is_deleted: bool = False
    is_hidden: bool = False
    owner: Optional[LookerUser] = None
    strip_user_ids_from_email: Optional[bool] = True
    last_updated_at: Optional[datetime.datetime] = None
    last_updated_by: Optional[LookerUser] = None
    deleted_at: Optional[datetime.datetime] = None
    deleted_by: Optional[LookerUser] = None
    favorite_count: Optional[int] = None
    view_count: Optional[int] = None
    last_viewed_at: Optional[datetime.datetime] = None

    def url(self, base_url):
        base_url = remove_port_from_url(base_url)
        return f"{base_url}/dashboards/{self.id}"

    def embed_url(self, base_url: str) -> str:
        base_url = remove_port_from_url(base_url)
        return f"{base_url}/embed/dashboards/{self.id}"

    def get_urn_dashboard_id(self):
        return get_urn_looker_dashboard_id(self.id)


class LookerUserRegistry:
    looker_api_wrapper: LookerAPI
    fields: str = ",".join(["id", "email", "display_name", "first_name", "last_name"])

    def __init__(self, looker_api: LookerAPI, report: LookerDashboardSourceReport):
        self.looker_api_wrapper = looker_api
        self.report = report
        # Per-instance: a class-level dict would be shared by every registry in
        # the process, leaking user ids cached by one ingestion run into the next.
        self._user_cache: Dict[str, LookerUser] = {}
        self._initialize_user_cache()

    def _initialize_user_cache(self) -> None:
        raw_users: Sequence[User] = self.looker_api_wrapper.all_users(
            user_fields=self.fields
        )

        for raw_user in raw_users:
            looker_user = LookerUser.create_looker_user(raw_user)
            self._user_cache[str(looker_user.id)] = looker_user

    def get_by_id(self, id_: str) -> Optional[LookerUser]:
        if not id_:
            return None

        logger.debug(f"Will get user {id_}")

        if str(id_) in self._user_cache:
            return self._user_cache.get(str(id_))

        raw_user: Optional[User] = self.looker_api_wrapper.get_user(
            str(id_), user_fields=self.fields
        )
        if raw_user is None:
            return None

        looker_user = LookerUser.create_looker_user(raw_user)
        return looker_user

    def to_platform_resource(
        self, platform_instance: Optional[str]
    ) -> Iterable[MetadataChangeProposalWrapper]:
        try:
            platform_resource_key = PlatformResourceKey(
                platform=LOOKER,
                resource_type="USER_ID_MAPPING",
                platform_instance=platform_instance,
                primary_key="",
            )

            # Extract user email mappings.
            # Sort it to ensure the order is deterministic.
            user_email_cache = {
                user_id: user.email
                for user_id, user in sorted(self._user_cache.items())
                if user.email
            }

            platform_resource = PlatformResource.create(
                key=platform_resource_key,
                value=user_email_cache,
            )

            self.report.looker_user_count = len(user_email_cache)
            yield from platform_resource.to_mcps()

        except Exception as exc:
            self.report.warning(
                message="Failed to generate platform resource for looker id mappings",
                exc=exc,
            )
