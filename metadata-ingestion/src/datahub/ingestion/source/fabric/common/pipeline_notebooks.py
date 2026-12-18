from dataclasses import dataclass
from typing import Any, List, Mapping, Optional, Tuple

TRIDENT_NOTEBOOK_ACTIVITY_TYPE = "TridentNotebook"
PIPELINE_CONTENT_PART = "pipeline-content.json"

# Fabric writes an all-zero workspaceId for a notebook in the pipeline's own
# workspace.
_EMPTY_WORKSPACE_ID = "00000000-0000-0000-0000-000000000000"


@dataclass(frozen=True)
class PipelineNotebookStep:
    """A pipeline activity that runs a notebook, with the notebook it runs."""

    pipeline_workspace_id: str
    pipeline_id: str
    activity_name: str
    notebook_workspace_id: str
    notebook_id: str


def _is_literal_id(value: Any) -> bool:
    # A parameterised reference is an expression: an object, or a string
    # starting with "@".
    return (
        isinstance(value, str)
        and bool(value.strip())
        and not value.lstrip().startswith("@")
    )


def resolve_notebook_target(
    type_properties: Optional[Mapping[str, Any]], pipeline_workspace_id: str
) -> Optional[Tuple[str, str]]:
    """Return (workspace id, notebook id) a notebook activity runs, if literal."""
    props = type_properties if isinstance(type_properties, Mapping) else {}
    notebook_id = props.get("notebookId")
    workspace_id = props.get("workspaceId")
    if not isinstance(notebook_id, str) or not _is_literal_id(notebook_id):
        return None
    if workspace_id and not _is_literal_id(workspace_id):
        return None
    if not workspace_id or workspace_id == _EMPTY_WORKSPACE_ID:
        workspace_id = pipeline_workspace_id
    # The REST API returns lowercase GUIDs; a hand-edited definition may not.
    return workspace_id.lower(), notebook_id.lower()


def pipeline_notebook_steps(
    content: Mapping[str, Any], pipeline_workspace_id: str, pipeline_id: str
) -> List[PipelineNotebookStep]:
    """Notebook steps among a pipeline definition's top-level activities.

    Only top-level activities are read, the same ones the Fabric Data Factory
    source emits as DataJobs, so every step maps to a job that source writes.
    """
    properties = content.get("properties")
    activities = properties.get("activities") if isinstance(properties, dict) else None
    steps: List[PipelineNotebookStep] = []
    for activity in activities if isinstance(activities, list) else []:
        if not isinstance(activity, dict):
            continue
        name = activity.get("name")
        if activity.get("type") != TRIDENT_NOTEBOOK_ACTIVITY_TYPE or not (
            isinstance(name, str) and name
        ):
            continue
        type_properties = activity.get("typeProperties")
        target = resolve_notebook_target(
            type_properties if isinstance(type_properties, dict) else None,
            pipeline_workspace_id,
        )
        if target is None:
            continue
        steps.append(
            PipelineNotebookStep(
                pipeline_workspace_id=pipeline_workspace_id,
                pipeline_id=pipeline_id,
                activity_name=name,
                notebook_workspace_id=target[0],
                notebook_id=target[1],
            )
        )
    return steps
