"""Centralized URN generation for Microsoft Fabric entities.

This module provides a single place for all URN generation logic,
making it easy to update the pattern in the future if needed.
"""

from typing import Optional

import datahub.emitter.mce_builder as builder
from datahub.metadata.urns import DataFlowUrn, DataJobUrn

# URN pattern configuration
# Pattern: {workspaceGUID}.{itemGUID}.{schema}.{table}
# This can be easily changed in the future if needed
URN_PATTERN_SEPARATOR = "."

# Platform name for Fabric OneLake (must match OneLake connector)
FABRIC_ONELAKE_PLATFORM = "fabric-onelake"

# Default schema for schemas-disabled Fabric Lakehouses
DEFAULT_SCHEMA_FOR_SCHEMALESS = "dbo"


def make_workspace_name(workspace_id: str) -> str:
    """Generate workspace name for container URN.

    Args:
        workspace_id: Workspace GUID

    Returns:
        Workspace name string
    """
    return workspace_id


def make_lakehouse_name(workspace_id: str, lakehouse_id: str) -> str:
    """Generate lakehouse name for container URN.

    Args:
        workspace_id: Workspace GUID
        lakehouse_id: Lakehouse GUID

    Returns:
        Lakehouse name string: {workspaceGUID}.{lakehouseGUID}
    """
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{lakehouse_id}"


def make_warehouse_name(workspace_id: str, warehouse_id: str) -> str:
    """Generate warehouse name for container URN.

    Args:
        workspace_id: Workspace GUID
        warehouse_id: Warehouse GUID

    Returns:
        Warehouse name string: {workspaceGUID}.{warehouseGUID}
    """
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{warehouse_id}"


def make_schema_name(workspace_id: str, item_id: str, schema_name: str) -> str:
    """Generate schema name for container URN.

    Args:
        workspace_id: Workspace GUID
        item_id: Lakehouse or Warehouse GUID
        schema_name: Schema name

    Returns:
        Schema name string: {workspaceGUID}.{itemGUID}.{schema}
    """
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{item_id}{URN_PATTERN_SEPARATOR}{schema_name}"


def make_table_name(
    workspace_id: str, item_id: str, schema_name: str, table_name: str
) -> str:
    """Generate table name for dataset URN.

    This is the full qualified name used in the dataset URN.

    Args:
        workspace_id: Workspace GUID
        item_id: Lakehouse or Warehouse GUID
        schema_name: Schema name
        table_name: Table name

    Returns:
        Table name string: {workspaceGUID}.{itemGUID}.{schema}.{table}
    """
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{item_id}{URN_PATTERN_SEPARATOR}{schema_name}{URN_PATTERN_SEPARATOR}{table_name}"


def make_notebook_name(workspace_id: str, notebook_id: str) -> str:
    """Generate notebook name for dataset URN.

    Args:
        workspace_id: Workspace GUID
        notebook_id: Notebook item GUID

    Returns:
        Notebook name string: {workspaceGUID}.{notebookGUID}
    """
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{notebook_id}"


def make_notebook_flow_id(workspace_id: str, notebook_id: str) -> str:
    """Generate flow ID for a notebook modelled as its own pipeline (DataFlow).

    Each notebook is its own pipeline; every table it writes becomes a DataJob
    under it (so partial-run lineage accumulates per output table).

    Flow ID format: {workspaceGUID}.{notebookGUID}
    """
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{notebook_id}"


def make_notebook_flow_urn(
    workspace_id: str,
    notebook_id: str,
    platform: str,
    env: str,
    platform_instance: Optional[str] = None,
) -> DataFlowUrn:
    """Generate a DataFlowUrn for a notebook's pipeline DataFlow."""
    return DataFlowUrn.create_from_ids(
        orchestrator=platform,
        flow_id=make_notebook_flow_id(workspace_id, notebook_id),
        env=env,
        platform_instance=platform_instance,
    )


def make_pipeline_flow_id(workspace_id: str, pipeline_id: str) -> str:
    """Generate flow ID for a Fabric Data Pipeline.

    Flow ID format: {workspaceGUID}.{pipelineGUID}
    """
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{pipeline_id}"


def make_pipeline_flow_urn(
    workspace_id: str,
    pipeline_id: str,
    platform: str,
    env: str,
    platform_instance: Optional[str] = None,
) -> DataFlowUrn:
    """Generate a DataFlowUrn for a Fabric Data Pipeline."""
    flow_id = make_pipeline_flow_id(workspace_id, pipeline_id)
    return DataFlowUrn.create_from_ids(
        orchestrator=platform,
        flow_id=flow_id,
        env=env,
        platform_instance=platform_instance,
    )


def make_pipeline_run_id(run_id: str) -> str:
    """Generate DPI ID for a Fabric Data Pipeline run."""
    return run_id


def make_activity_job_id(activity_name: str) -> str:
    """Generate job ID for a pipeline activity DataJob.

    Activity names are unique within a pipeline (enforced by Fabric),
    so the name is used directly as the job ID.
    """
    return activity_name


def make_activity_job_urn(
    activity_name: str,
    flow_urn: DataFlowUrn,
) -> DataJobUrn:
    """Generate a DataJobUrn for a pipeline activity."""
    job_id = make_activity_job_id(activity_name)
    return DataJobUrn.create_from_ids(
        job_id=job_id,
        data_flow_urn=str(flow_urn),
    )


def make_activity_run_id(pipeline_run_id: str, activity_run_id: str) -> str:
    """Generate DPI ID for an activity run within a pipeline run.

    Run ID format: {pipelineRunGUID}.{activityRunGUID}
    Includes the pipeline run ID so the activity run has a direct
    reference to the pipeline run it belongs to.
    """
    return f"{pipeline_run_id}{URN_PATTERN_SEPARATOR}{activity_run_id}"


def make_onelake_urn(
    workspace_id: str,
    item_id: str,
    table_name: str,
    schema_name: Optional[str] = None,
    env: str = "PROD",
    platform_instance: Optional[str] = None,
) -> str:
    """Create a URN for an OneLake table (Lakehouse/Warehouse table in Fabric).

    Args:
        workspace_id: Workspace GUID
        item_id: Lakehouse or Warehouse GUID
        table_name: Table name
        schema_name: Schema name (e.g., "dbo"). Defaults to "dbo" for schemas-disabled lakehouses.
        env: Environment (default: PROD)
        platform_instance: Optional platform instance

    Returns:
        Dataset URN for the OneLake table
    """
    normalized_schema = schema_name if schema_name else DEFAULT_SCHEMA_FOR_SCHEMALESS
    qualified_name = make_table_name(
        workspace_id=workspace_id,
        item_id=item_id,
        schema_name=normalized_schema,
        table_name=table_name,
    )
    return builder.make_dataset_urn_with_platform_instance(
        platform=FABRIC_ONELAKE_PLATFORM,
        name=qualified_name,
        platform_instance=platform_instance,
        env=env,
    )


def make_onelake_file_name(workspace_id: str, item_id: str, file_path: str) -> str:
    """Generate qualified dataset name for an OneLake file-store path.

    Format: {workspaceGUID}.{itemGUID}.{file_path} (e.g. ...Files/raw/src/entity)
    """
    normalized_path = file_path.strip("/")
    return f"{workspace_id}{URN_PATTERN_SEPARATOR}{item_id}{URN_PATTERN_SEPARATOR}{normalized_path}"


def make_onelake_file_urn(
    workspace_id: str,
    item_id: str,
    file_path: str,
    env: str = "PROD",
    platform_instance: Optional[str] = None,
) -> str:
    """Create a dataset URN for an OneLake `/Files/` path."""
    qualified_name = make_onelake_file_name(
        workspace_id=workspace_id,
        item_id=item_id,
        file_path=file_path,
    )
    return builder.make_dataset_urn_with_platform_instance(
        platform=FABRIC_ONELAKE_PLATFORM,
        name=qualified_name,
        platform_instance=platform_instance,
        env=env,
    )
