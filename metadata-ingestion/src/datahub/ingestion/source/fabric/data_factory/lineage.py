import logging
from typing import Any, Dict, List, Optional

from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance
from datahub.ingestion.source.azure.constants import ADF_LINKED_SERVICE_PLATFORM_MAP
from datahub.ingestion.source.fabric.common.constants import (
    FABRIC_CONNECTION_PLATFORM_MAP,
    FABRIC_DATASET_TYPE_PLATFORM_MAP,
    FABRIC_INTERPOLATION_PATTERN,
    FABRIC_LOWERCASE_BY_DEFAULT_PLATFORMS,
    FABRIC_THREE_PART_NAME_PLATFORMS,
)
from datahub.ingestion.source.fabric.common.models import FabricConnection
from datahub.ingestion.source.fabric.common.urn_generator import (
    FABRIC_ONELAKE_PLATFORM,
    make_activity_job_urn,
    make_onelake_urn,
    make_pipeline_flow_urn,
)
from datahub.ingestion.source.fabric.data_factory.models import (
    InvokePipelineActivityLineage,
    PipelineActivity,
)
from datahub.ingestion.source.fabric.data_factory.report import (
    FabricDataFactorySourceReport,
)

logger = logging.getLogger(__name__)

# datasetSettings.typeProperties keys that name the dataset. Any of them may be
# dynamic content (e.g. @item().TableName in a ForEach), which only Fabric can
# resolve at run time. "database" only names the dataset on three-part platforms.
_DATASET_NAME_KEYS = ("schema", "table", "entityName", "location")
_DATABASE_KEY = "database"


def _literal(value: str) -> str:
    """Unescape a pipeline string: a leading "@@" stands for a literal "@",
    and "@@{" inside a string for a literal "@{"."""
    if value.startswith("@@"):
        value = value[1:]
    return value.replace("@@{", "@{")


def _join_name_parts(parts: List[Any], separator: str) -> Optional[str]:
    """Join the non-empty name parts, unescaped. None when there are none, or
    when a part is not a plain string (e.g. a non-expression value object),
    which would otherwise end up in the URN as its repr."""
    present = [part for part in parts if part]
    if not present or not all(isinstance(part, str) for part in present):
        return None
    return separator.join(_literal(part) for part in present)


def _is_dynamic_expression(value: Any) -> bool:
    """True for Fabric dynamic content: {"value": ..., "type": "Expression"},
    a string starting with "@" ("@@" escapes a literal "@"), or a string with
    an "@{...}" interpolation anywhere in it."""
    if isinstance(value, dict):
        return value.get("type") == "Expression" or any(
            _is_dynamic_expression(v) for v in value.values()
        )
    if isinstance(value, str):
        if value.startswith("@") and not value.startswith("@@"):
            return True
        return FABRIC_INTERPOLATION_PATTERN.search(value) is not None
    return False


class CopyActivityLineageExtractor:
    """Extracts dataset-level lineage from Fabric Data Factory Copy activities.

    Initialized with a connections cache and environment config, then called
    per-activity to produce (input_urns, output_urns).
    """

    def __init__(
        self,
        connections_cache: Dict[str, FabricConnection],
        report: FabricDataFactorySourceReport,
        env: str,
        platform_instance: Optional[str] = None,
        platform_instance_map: Optional[Dict[str, str]] = None,
        convert_urns_to_lowercase: Optional[bool] = None,
    ) -> None:
        self._connections_cache = connections_cache
        self._report = report
        self._env = env
        self._platform_instance = platform_instance
        self._platform_instance_map = platform_instance_map or {}
        self._convert_urns_to_lowercase = convert_urns_to_lowercase

    def extract_lineage(
        self,
        activity: PipelineActivity,
        workspace_id: str,
    ) -> tuple[List[str], List[str]]:
        """Return (input_urns, output_urns) for a Copy activity."""
        type_props = activity.type_properties
        source = type_props.get("source") or {}
        sink = type_props.get("sink") or type_props.get("destination") or {}

        source_ds = source.get("datasetSettings") or {}
        sink_ds = sink.get("datasetSettings") or {}

        input_urn = self._resolve_dataset_urn(source_ds, activity, workspace_id)
        output_urn = self._resolve_dataset_urn(sink_ds, activity, workspace_id)

        inputs = [input_urn] if input_urn else []
        outputs = [output_urn] if output_urn else []
        return inputs, outputs

    def _resolve_dataset_urn(
        self,
        dataset_settings: Dict[str, Any],
        activity: PipelineActivity,
        workspace_id: str,
    ) -> Optional[str]:
        """Resolve a datasetSettings dict to a dataset URN string.

        For Fabric-native types (Lakehouse, Warehouse), produces a URN
        matching the OneLake connector. For external platforms, produces
        a standard DatasetUrn.
        """
        connection_name, connection_type = self._resolve_connection_and_type(
            dataset_settings
        )
        platform = self._resolve_platform(
            connection_type, dataset_type=dataset_settings.get("type")
        )
        if not platform:
            logger.debug(
                "Could not resolve connection or dataset type for activity '%s'. "
                "This may indicate an unsupported connection format.",
                activity.name,
            )
            return None

        if platform == FABRIC_ONELAKE_PLATFORM:
            return self._resolve_onelake_urn(dataset_settings, activity, workspace_id)

        ds_type_properties = dataset_settings.get("typeProperties") or {}
        include_database = platform in FABRIC_THREE_PART_NAME_PLATFORMS
        # The database is only part of the name next to a schema; see
        # _extract_table_name.
        name_keys = (
            (*_DATASET_NAME_KEYS, _DATABASE_KEY)
            if include_database and ds_type_properties.get("schema")
            else _DATASET_NAME_KEYS
        )
        if any(
            _is_dynamic_expression(ds_type_properties.get(key)) for key in name_keys
        ):
            self._report.report_dynamic_dataset_name(activity.name)
            return None

        table_name = self._extract_table_name(
            ds_type_properties, include_database=include_database
        )
        if not table_name:
            self._report.report_unnamed_dataset(activity.name)
            return None

        # Resolve platform instance: prefer per-connection mapping, fall back to global
        platform_instance = self._resolve_platform_instance(
            connection_name, self._connection_id(dataset_settings)
        )

        # File paths stay as they are: storage connectors keep their case.
        is_file_path = not (
            ds_type_properties.get("table") or ds_type_properties.get("entityName")
        )
        lowercase = (
            self._convert_urns_to_lowercase
            if self._convert_urns_to_lowercase is not None
            else platform in FABRIC_LOWERCASE_BY_DEFAULT_PLATFORMS
        )
        if lowercase and not is_file_path:
            table_name = table_name.lower()

        return make_dataset_urn_with_platform_instance(
            platform=platform,
            name=table_name,
            platform_instance=platform_instance,
            env=self._env,
        )

    def _resolve_connection_and_type(
        self,
        dataset_settings: Dict[str, Any],
    ) -> tuple[Optional[str], Optional[str]]:
        """Resolve the connection name and type from a datasetSettings dict.

        Returns (connection_name, connection_type). The name is extracted from
        whichever source resolves the type — FabricConnection.display_name for
        cached connections, connectionSettings.name, or linkedService.name.

        Resolution order:
        1. externalReferences.connection → cache → (display_name, type)
        2a. connectionSettings.properties.externalReferences.connection
            → cache → (display_name, type)
        2b. connectionSettings (name, properties.type)
        3. linkedService (name, properties.type)
        """
        conn_settings = dataset_settings.get("connectionSettings") or {}
        conn_settings_props = conn_settings.get("properties") or {}
        linked_service = dataset_settings.get("linkedService") or {}
        ls_props = linked_service.get("properties") or {}

        # 1. externalReferences.connection → cache
        ds_conn_id = (dataset_settings.get("externalReferences") or {}).get(
            "connection"
        )
        if ds_conn_id:
            conn = self._connections_cache.get(ds_conn_id)
            if conn:
                return conn.display_name, conn.connection_type
            logger.debug(
                "Connection ID '%s' from externalReferences not found in cache "
                "(cache has %d entries)",
                ds_conn_id,
                len(self._connections_cache),
            )

        # 2a. connectionSettings externalReferences → cache
        cs_conn_id = (conn_settings_props.get("externalReferences") or {}).get(
            "connection"
        )
        if cs_conn_id:
            conn = self._connections_cache.get(cs_conn_id)
            if conn:
                return conn.display_name, conn.connection_type
            logger.debug(
                "Connection ID '%s' from connectionSettings.externalReferences "
                "not found in cache",
                cs_conn_id,
            )

        # 2b. connectionSettings.properties.type (inline)
        cs_type: Optional[str] = conn_settings_props.get("type")
        if cs_type:
            cs_name: Optional[str] = conn_settings.get("name")
            return cs_name, cs_type

        # 3. linkedService (name, type)
        ls_type: Optional[str] = ls_props.get("type")
        if ls_type:
            ls_name: Optional[str] = linked_service.get("name")
            return ls_name, ls_type

        return None, None

    @staticmethod
    def _connection_id(dataset_settings: Dict[str, Any]) -> Optional[str]:
        """The Fabric connection ID a dataset references, if any."""
        conn_settings_props = (dataset_settings.get("connectionSettings") or {}).get(
            "properties"
        ) or {}
        return (dataset_settings.get("externalReferences") or {}).get("connection") or (
            conn_settings_props.get("externalReferences") or {}
        ).get("connection")

    def _resolve_platform_instance(
        self, connection_name: Optional[str], connection_id: Optional[str] = None
    ) -> Optional[str]:
        """Resolve the platform instance for a dataset.

        Checks platform_instance_map by connection name, then by connection ID,
        falling back to the global platform_instance. The ID keeps working
        whether or not the service principal can read the connection.
        """
        for key in (connection_name, connection_id):
            if key and key in self._platform_instance_map:
                return self._platform_instance_map[key]
        return self._platform_instance

    def _resolve_platform(
        self,
        connection_type: Optional[str],
        dataset_type: Optional[str] = None,
    ) -> Optional[str]:
        """Map a connection type, then the dataset type, to a DataHub platform.

        Returns None only when neither is known. An unmapped connection type
        with no mapped dataset type falls back to the connection type string.
        """
        if connection_type:
            # The connection type may also be an ADF LinkedService type
            # (e.g. AzureBlobStorage, AzureSqlDatabase).
            platform = FABRIC_CONNECTION_PLATFORM_MAP.get(
                connection_type
            ) or ADF_LINKED_SERVICE_PLATFORM_MAP.get(connection_type)
            if platform:
                return platform

        if dataset_type:
            platform = FABRIC_DATASET_TYPE_PLATFORM_MAP.get(dataset_type)
            if platform:
                return platform

        if connection_type:
            logger.warning(
                "Unmapped connection type '%s', defaulting to connection type as platform",
                connection_type,
            )
            self._report.report_unmapped_connection_type(connection_type)
            return connection_type
        return None

    def _resolve_onelake_urn(
        self,
        dataset_settings: Dict[str, Any],
        activity: PipelineActivity,
        pipeline_workspace_id: str,
    ) -> Optional[str]:
        """Build a URN matching the OneLake connector for Fabric-native items.

        Handles two shapes:
        1. Structured (schema + table) → {workspace}.{item}.{schema}.{table}
        2. File-based (location block) → {workspace}.{item}.Files.{path}
        """
        conn_type_props = (dataset_settings.get("connectionSettings") or {}).get(
            "properties", {}
        ).get("typeProperties") or {}
        ls_type_props = (dataset_settings.get("linkedService") or {}).get(
            "properties", {}
        ).get("typeProperties") or {}
        ds_type_props = dataset_settings.get("typeProperties") or {}

        artifact_id: Optional[str] = (
            conn_type_props.get("artifactId")
            or ls_type_props.get("artifactId")
            or ds_type_props.get("artifactId")
        )
        if not artifact_id:
            logger.debug(
                "No artifactId found in OneLake datasetSettings for activity '%s'",
                activity.name,
            )
            return None

        resolved_workspace_id: str = (
            conn_type_props.get("workspaceId")
            or ls_type_props.get("workspaceId")
            or ds_type_props.get("workspaceId")
            or pipeline_workspace_id
        )

        if any(
            _is_dynamic_expression(value)
            for value in (
                artifact_id,
                resolved_workspace_id,
                ds_type_props.get("schema"),
                ds_type_props.get("table"),
            )
        ):
            self._report.report_dynamic_dataset_name(activity.name)
            return None

        # 1. Structured: schema + table
        table = ds_type_props.get("table")
        if table:
            return make_onelake_urn(
                workspace_id=resolved_workspace_id,
                item_id=artifact_id,
                table_name=table,
                schema_name=ds_type_props.get("schema"),
                env=self._env,
                platform_instance=self._platform_instance,
            )

        # 2. File-based: location block (Lakehouse "Files" section)
        # TODO: once file based datasets are supported in OneLake connector,
        # remove this log and return a URN of file
        logger.debug(
            "OneLake dataset for activity '%s' has artifactId "
            "but no table — file-based datasets not yet supported",
            activity.name,
        )
        return None

    @staticmethod
    def _extract_table_name(
        ds_type_properties: Dict[str, Any],
        include_database: bool = False,
    ) -> Optional[str]:
        """Extract a qualified table, Dataverse entity or file path.

        ``include_database`` prefixes the dataset's ``database`` property, for
        platforms whose connectors name tables database.schema.table.
        """
        table = ds_type_properties.get("table")
        if table:
            schema = ds_type_properties.get("schema")
            parts = [schema, table]
            # Without a schema, database.table matches no connector's name, so
            # the database is only added to a full three-part name.
            if include_database and schema:
                parts.insert(0, ds_type_properties.get("database"))
            return _join_name_parts(parts, ".")

        # Dataverse / Dynamics 365 datasets name a table by its logical name.
        entity_name = ds_type_properties.get("entityName")
        if entity_name:
            return _join_name_parts([entity_name], ".")

        location = ds_type_properties.get("location") or {}
        return CopyActivityLineageExtractor._extract_file_path(location)

    @staticmethod
    def _extract_file_path(location: Dict[str, Any]) -> Optional[str]:
        """Extract a file/folder path from a location block."""
        parts: List[Any] = []
        for key in ("container", "fileSystem", "bucketName"):
            val = location.get(key)
            if val:
                parts.append(val)
                break  # mutually exclusive
        folder = location.get("folderPath")
        if folder:
            parts.append(folder.strip("/") if isinstance(folder, str) else folder)
        file_name = location.get("fileName")
        if file_name:
            parts.append(file_name)
        return _join_name_parts(parts, "/")


class InvokePipelineLineageExtractor:
    """Resolves InvokePipeline activity references to child pipeline URNs.

    Initialized with the pipeline activities cache (populated during the
    first pass of pipeline processing) and environment config. Called
    per-activity to resolve the child pipeline's root activity URN.
    """

    SUPPORTED_OPERATION_TYPE = "InvokeFabricPipeline"

    def __init__(
        self,
        pipeline_activities_cache: dict[tuple[str, str], List[PipelineActivity]],
        report: FabricDataFactorySourceReport,
        platform: str,
        env: str,
        platform_instance: Optional[str] = None,
    ) -> None:
        self._pipeline_activities_cache = pipeline_activities_cache
        self._report = report
        self._platform = platform
        self._env = env
        self._platform_instance = platform_instance

    def extract_lineage(
        self,
        activity: PipelineActivity,
        parent_workspace_id: str,
    ) -> Optional[InvokePipelineActivityLineage]:
        """Resolve an InvokePipeline activity to the child's root activity URN.

        Dispatches to the appropriate handler based on ``operationType``.
        Returns ``None`` if the operation type is unsupported.
        """
        type_props = activity.type_properties or {}
        operation_type = type_props.get("operationType")

        if operation_type == self.SUPPORTED_OPERATION_TYPE:
            return self._resolve_fabric_pipeline(activity, parent_workspace_id)

        self._report.warning(
            title="InvokePipeline Lineage Not Resolved",
            message="Unsupported operationType. "
            "Only InvokeFabricPipeline is supported.",
            context=f"activity={activity.name}, operationType={operation_type}",
            log=False,
        )
        return None

    def _resolve_fabric_pipeline(
        self,
        activity: PipelineActivity,
        parent_workspace_id: str,
    ) -> Optional[InvokePipelineActivityLineage]:
        """Resolve an InvokeFabricPipeline operation type to a child pipeline URN."""
        type_props = activity.type_properties or {}
        child_pipeline_id = type_props.get("pipelineId")
        if not child_pipeline_id:
            logger.debug(
                "InvokePipeline activity '%s' has no pipelineId, "
                "skipping cross-pipeline lineage",
                activity.name,
            )
            return None

        child_workspace_id = type_props.get("workspaceId") or parent_workspace_id

        # Build child pipeline DataFlow URN
        child_flow_urn = make_pipeline_flow_urn(
            workspace_id=child_workspace_id,
            pipeline_id=child_pipeline_id,
            platform=self._platform,
            env=self._env,
            platform_instance=self._platform_instance,
        )

        # Resolve child's root activity from cache
        child_activities = self._pipeline_activities_cache.get(
            (child_workspace_id, child_pipeline_id)
        )
        root_activity_name: Optional[str] = None
        child_datajob_urn: Optional[str] = None

        if child_activities:
            root_activity_name = self._find_root_activity(child_activities)
            if root_activity_name:
                child_datajob_urn = str(
                    make_activity_job_urn(root_activity_name, child_flow_urn)
                )
        else:
            logger.debug(
                "InvokePipeline '%s' references pipeline %s in workspace %s "
                "which is not in the activities cache — skipping edge",
                activity.name,
                child_pipeline_id,
                child_workspace_id,
            )

        # Build custom properties for the InvokePipeline DataJob
        props: dict[str, str] = {
            "calls_pipeline_id": child_pipeline_id,
            "calls_workspace_id": child_workspace_id,
            "child_pipeline_urn": str(child_flow_urn),
            "operation_type": self.SUPPORTED_OPERATION_TYPE,
        }
        if root_activity_name:
            props["child_root_activity"] = root_activity_name

        return InvokePipelineActivityLineage(
            child_datajob_urn=child_datajob_urn,
            custom_properties=props,
        )

    @staticmethod
    def _find_root_activity(
        activities: List[PipelineActivity],
    ) -> Optional[str]:
        """Find the first root activity — one with no upstream dependencies.

        Root activities have an empty ``depends_on`` list, meaning they
        run first when the pipeline is triggered. If multiple roots exist
        (they run in parallel), the first one encountered is returned.

        Falls back to the first activity in the list if all activities
        have dependencies (shouldn't happen in valid pipelines but
        defensive).
        """
        for activity in activities:
            if not activity.depends_on:
                return activity.name
        # Fallback: all activities have dependencies (circular or malformed)
        return activities[0].name if activities else None
