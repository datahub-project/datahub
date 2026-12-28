import json
from typing import Dict, List, Optional, Set

from pydantic import JsonValue

from datahub.ingestion.source.hubspot.constants import (
    ACTION_TYPE_NAMES,
    ACTION_TYPE_SET_PROPERTY,
    DEFAULT_ACTION_NAME,
    EMITTED_ACTION_KEYS,
    EMPTY_STRING,
    ENROLLMENT_BRANCH_KEYS,
    ENROLLMENT_TYPE_PROPERTY,
    FILTER_BRANCH_TYPE_KEY,
    FILTER_CHILD_KEYS,
    FILTER_TYPE_KEY,
    FORM_FILTER_TYPES,
    LIST_FILTER_TYPES,
    NEXT_ACTION_KEYS,
    PROPERTY_VALUE_TYPES,
    SET_PROPERTY_NAME_FIELDS,
    SNAKE_CASE_SEPARATOR,
    WORD_SEPARATOR,
    WORKFLOW_ACTION_JOB_PREFIX,
    WORKFLOW_ACTION_SECRET_KEY_PARTS,
    WORKFLOW_TRIGGER_JOB_ID,
    WORKFLOW_TRIGGER_KIND,
    WORKFLOW_TRIGGER_NAME,
    FilterBranchType,
    FilterType,
    JsonKey,
    WorkflowActionKind,
)
from datahub.ingestion.source.hubspot.models import (
    FilterReferences,
    JsonObject,
    PropertyRef,
    StepRef,
    Workflow,
    WorkflowLineage,
    WorkflowStepLineage,
)
from datahub.ingestion.source.hubspot.utils import (
    as_id,
    as_object,
    static_string,
    walk_json_objects,
)


def collect_filter_references(
    branch: JsonValue,
    object_type_id: Optional[str],
    refs: Optional[FilterReferences] = None,
) -> FilterReferences:
    # Lists, enrollment criteria and workflow branches share one filter model. A
    # property filter applies to the nearest enclosing branch's object type, which an
    # association branch switches to the associated type.
    refs = refs if refs is not None else FilterReferences()
    if isinstance(branch, list):
        for item in branch:
            collect_filter_references(item, object_type_id, refs)
        return refs
    if not isinstance(branch, dict):
        return refs

    branch_type = branch.get(FILTER_BRANCH_TYPE_KEY)
    if branch_type == FilterBranchType.UNIFIED_EVENTS:
        # Property filters here name event properties, not properties of an object.
        return refs
    current_type = object_type_id
    if branch_type == FilterBranchType.ASSOCIATION:
        current_type = as_id(branch.get(JsonKey.OBJECT_TYPE_ID)) or object_type_id

    filter_type = branch.get(FILTER_TYPE_KEY)
    property_name = branch.get(JsonKey.PROPERTY)
    form_id = as_id(branch.get(JsonKey.FORM_ID))
    list_id = as_id(branch.get(JsonKey.LIST_ID))
    if filter_type == FilterType.PROPERTY and isinstance(property_name, str):
        refs.properties.add(
            PropertyRef(object_type_id=current_type, name=property_name)
        )
    elif filter_type in FORM_FILTER_TYPES and form_id:
        refs.form_ids.add(form_id)
    elif filter_type in LIST_FILTER_TYPES and list_id:
        refs.list_ids.add(list_id)

    for key in FILTER_CHILD_KEYS:
        collect_filter_references(branch.get(key), current_type, refs)
    return refs


def _action_name(action: JsonObject, kind: Optional[str]) -> str:
    type_id = action.get(JsonKey.ACTION_TYPE_ID)
    if isinstance(type_id, str) and type_id in ACTION_TYPE_NAMES:
        return ACTION_TYPE_NAMES[type_id]
    return (
        kind.replace(SNAKE_CASE_SEPARATOR, WORD_SEPARATOR).capitalize()
        if kind
        else DEFAULT_ACTION_NAME
    )


def _action_properties(action: JsonObject) -> Dict[str, str]:
    props: Dict[str, str] = {}
    for key in EMITTED_ACTION_KEYS:
        if action.get(key) is not None:
            props[key] = str(action[key])
    fields = as_object(action.get(JsonKey.FIELDS))
    if fields:
        safe = _without_secrets(fields)
        if safe:
            props[JsonKey.FIELDS] = json.dumps(safe, sort_keys=True)
    return props


def _is_secret_key(key: str) -> bool:
    normalised = key.replace(SNAKE_CASE_SEPARATOR, EMPTY_STRING).lower()
    return any(part in normalised for part in WORKFLOW_ACTION_SECRET_KEY_PARTS)


def _without_secrets(value: JsonValue) -> JsonValue:
    if isinstance(value, dict):
        return {
            key: _without_secrets(child)
            for key, child in value.items()
            if not _is_secret_key(key)
        }
    if isinstance(value, list):
        return [_without_secrets(child) for child in value]
    return value


def _collect_step_references(
    step: WorkflowStepLineage, action: JsonObject, object_type_id: Optional[str]
) -> None:
    for node in walk_json_objects(action):
        if FILTER_BRANCH_TYPE_KEY in node:
            collect_filter_references(node, object_type_id, step.reads)
        if node.get(JsonKey.TYPE) in PROPERTY_VALUE_TYPES:
            name = node.get(JsonKey.PROPERTY_NAME) or node.get(
                JsonKey.APPEND_PROPERTY_NAME
            )
            if isinstance(name, str):
                step.reads.properties.add(
                    PropertyRef(object_type_id=object_type_id, name=name)
                )
        for key in NEXT_ACTION_KEYS:
            next_id = as_id(node.get(key))
            if next_id and next_id != step.step_id:
                step.next_step_ids.add(next_id)

    request_options = as_object(action.get(JsonKey.OBJECT_REQUEST_OPTIONS))
    property_names = (
        request_options.get(JsonKey.PROPERTY_NAMES) if request_options else None
    )
    if isinstance(property_names, list):
        for name in property_names:
            if isinstance(name, str):
                step.reads.properties.add(
                    PropertyRef(object_type_id=object_type_id, name=name)
                )


def _parse_action(
    action: JsonObject, object_type_id: Optional[str]
) -> Optional[WorkflowStepLineage]:
    step_id = as_id(action.get(JsonKey.ACTION_ID)) or as_id(action.get(JsonKey.ID))
    if step_id is None:
        # Without an id no other step can point at the action, and its job would
        # collide with every other id-less action.
        return None
    kind_value = action.get(JsonKey.TYPE)
    kind = kind_value if isinstance(kind_value, str) and kind_value else None
    type_id = action.get(JsonKey.ACTION_TYPE_ID)
    step = WorkflowStepLineage(
        job_id=f"{WORKFLOW_ACTION_JOB_PREFIX}{step_id}",
        step_id=step_id,
        name=_action_name(action, kind),
        kind=kind,
        action_type_id=type_id if isinstance(type_id, str) else None,
        properties=_action_properties(action),
    )
    _collect_step_references(step, action, object_type_id)

    if step.action_type_id == ACTION_TYPE_SET_PROPERTY:
        fields = as_object(action.get(JsonKey.FIELDS)) or {}
        for key in SET_PROPERTY_NAME_FIELDS:
            target = static_string(fields.get(key))
            if target:
                step.writes.add(PropertyRef(object_type_id=object_type_id, name=target))
    if kind == WorkflowActionKind.ENROLL_IN_FLOW:
        step.enrolls_workflow_id = as_id(action.get(JsonKey.FLOW_ID))
    return step


def _parse_trigger(
    workflow: Workflow, object_type_id: Optional[str]
) -> WorkflowStepLineage:
    trigger = WorkflowStepLineage(
        job_id=WORKFLOW_TRIGGER_JOB_ID,
        name=WORKFLOW_TRIGGER_NAME,
        kind=WORKFLOW_TRIGGER_KIND,
    )
    criteria = workflow.enrollment_criteria or {}
    enrollment_type = criteria.get(JsonKey.TYPE)
    if enrollment_type:
        trigger.properties[ENROLLMENT_TYPE_PROPERTY] = str(enrollment_type)
    for key in ENROLLMENT_BRANCH_KEYS:
        collect_filter_references(criteria.get(key), object_type_id, trigger.reads)
    if workflow.goal_filter_branch:
        collect_filter_references(
            workflow.goal_filter_branch, object_type_id, trigger.reads
        )
    trigger.reads.list_ids.update(workflow.suppression_list_ids)
    if workflow.start_action_id:
        trigger.next_step_ids.add(workflow.start_action_id)
    return trigger


def parse_workflow(workflow: Workflow) -> WorkflowLineage:
    lineage = WorkflowLineage(trigger=_parse_trigger(workflow, workflow.object_type_id))
    for action in workflow.actions:
        step = _parse_action(action, workflow.object_type_id)
        if step is None:
            lineage.num_actions_without_id += 1
        else:
            lineage.actions.append(step)
    return lineage


def previous_job_ids(lineage: WorkflowLineage) -> Dict[str, Set[str]]:
    previous: Dict[str, Set[str]] = {}
    for step in [lineage.trigger, *lineage.actions]:
        for next_id in step.next_step_ids:
            previous.setdefault(next_id, set()).add(step.job_id)
    return previous


def enrolling_steps(parsed: Dict[str, WorkflowLineage]) -> Dict[str, List[StepRef]]:
    # An "enroll in workflow" action starts another workflow, so that workflow's
    # trigger takes the action as an upstream job.
    enrolling: Dict[str, List[StepRef]] = {}
    for workflow_id, lineage in parsed.items():
        for action in lineage.actions:
            target = action.enrolls_workflow_id
            if target and target in parsed:
                enrolling.setdefault(target, []).append(
                    StepRef(workflow_id=workflow_id, job_id=action.job_id)
                )
    return enrolling
