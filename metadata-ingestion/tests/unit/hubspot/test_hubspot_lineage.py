from typing import Dict

from pydantic import JsonValue

from datahub.ingestion.source.hubspot.lineage import (
    collect_filter_references,
    enrolling_steps,
    parse_workflow,
    previous_job_ids,
)
from datahub.ingestion.source.hubspot.models import PropertyRef, StepRef, Workflow

CONTACTS = "0-1"
COMPANIES = "0-2"


def ref(object_type_id: str, name: str) -> PropertyRef:
    return PropertyRef(object_type_id=object_type_id, name=name)


def test_filter_references_follow_association_branches() -> None:
    branch: Dict[str, JsonValue] = {
        "filterBranchType": "OR",
        "filterBranches": [
            {
                "filterBranchType": "AND",
                "filters": [
                    {"filterType": "PROPERTY", "property": "lifecyclestage"},
                    {"filterType": "FORM_SUBMISSION", "formId": "form-1"},
                    {"filterType": "IN_LIST", "listId": 12},
                ],
                "filterBranches": [
                    {
                        "filterBranchType": "ASSOCIATION",
                        "objectTypeId": COMPANIES,
                        "filters": [{"filterType": "PROPERTY", "property": "industry"}],
                    }
                ],
            }
        ],
    }
    refs = collect_filter_references(branch, CONTACTS)
    assert refs.properties == {
        ref(CONTACTS, "lifecyclestage"),
        ref(COMPANIES, "industry"),
    }
    assert refs.form_ids == {"form-1"}
    assert refs.list_ids == {"12"}


def workflow(actions: list, **extra: JsonValue) -> Workflow:
    return Workflow.model_validate(
        {"id": "1", "objectTypeId": CONTACTS, "actions": actions, **extra}
    )


def test_set_property_action_reads_and_writes_properties() -> None:
    lineage = parse_workflow(
        workflow(
            [
                {
                    "actionId": "1",
                    "type": "SINGLE_CONNECTION",
                    "actionTypeId": "0-5",
                    "fields": {
                        "propertyName": "lifecyclestage",
                        "value": {"type": "OBJECT_PROPERTY", "propertyName": "email"},
                    },
                    "connection": {"nextActionId": "2"},
                }
            ],
            startActionId="1",
        )
    )
    action = lineage.actions[0]
    assert action.writes == {ref(CONTACTS, "lifecyclestage")}
    assert action.reads.properties == {ref(CONTACTS, "email")}
    assert action.next_step_ids == {"2"}
    assert lineage.trigger.next_step_ids == {"1"}


def test_enrollment_trigger_reads_criteria_and_suppression_lists() -> None:
    lineage = parse_workflow(
        workflow(
            [],
            enrollmentCriteria={
                "type": "LIST_BASED",
                "listFilterBranch": {
                    "filterBranchType": "AND",
                    "filters": [{"filterType": "PROPERTY", "property": "country"}],
                },
            },
            suppressionListIds=[7],
        )
    )
    assert lineage.trigger.reads.properties == {ref(CONTACTS, "country")}
    assert lineage.trigger.reads.list_ids == {"7"}
    assert lineage.trigger.properties["enrollmentType"] == "LIST_BASED"


def test_secret_bearing_action_fields_are_not_emitted() -> None:
    lineage = parse_workflow(
        workflow(
            [
                {
                    "actionId": "1",
                    "type": "CUSTOM_CODE",
                    "fields": {
                        "sourceCode": "secret",
                        "webhookUrl": "secret",
                        "authSettings": {"apiKey": "secret"},
                        "runtime": "NODE20X",
                    },
                    "secretNames": ["API_KEY"],
                }
            ]
        )
    )
    properties = lineage.actions[0].properties
    assert "secret" not in str(properties)
    assert "API_KEY" not in str(properties)
    assert "NODE20X" in properties["fields"]


def test_actions_without_an_id_are_counted_not_emitted() -> None:
    lineage = parse_workflow(
        workflow([{"type": "SINGLE_CONNECTION"}, {"actionId": "1", "type": "DELAY"}])
    )
    assert [action.step_id for action in lineage.actions] == ["1"]
    assert lineage.num_actions_without_id == 1


def test_step_order_and_cross_workflow_enrolment() -> None:
    first = parse_workflow(
        workflow(
            [
                {"actionId": "1", "type": "SINGLE_CONNECTION", "nextActionId": "2"},
                {"actionId": "2", "type": "ENROLL_IN_FLOW", "flowId": "302"},
            ],
            startActionId="1",
        )
    )
    second = parse_workflow(workflow([]))

    previous = previous_job_ids(first)
    assert previous["1"] == {"enrollment_trigger"}
    assert previous["2"] == {"action_1"}
    enrolling = enrolling_steps({"301": first, "302": second})
    assert enrolling == {"302": [StepRef(workflow_id="301", job_id="action_2")]}


def test_enroll_in_flow_and_unknown_kinds() -> None:
    lineage = parse_workflow(
        workflow(
            [
                {"actionId": "1", "type": "ENROLL_IN_FLOW", "flowId": 99},
                {"actionId": "2", "type": "NEW_ACTION_KIND"},
            ]
        )
    )
    enroll, unknown = lineage.actions
    assert enroll.enrolls_workflow_id == "99"
    assert enroll.has_lineage_model
    assert not unknown.has_lineage_model


def test_event_branches_are_not_object_properties() -> None:
    refs = collect_filter_references(
        {
            "filterBranchType": "AND",
            "filterBranches": [
                {
                    "filterBranchType": "UNIFIED_EVENTS",
                    "filters": [{"filterType": "PROPERTY", "property": "hs_url"}],
                }
            ],
            "filters": [{"filterType": "PROPERTY", "property": "email"}],
        },
        CONTACTS,
    )
    assert refs.properties == {ref(CONTACTS, "email")}


def test_snake_case_secret_fields_are_not_emitted() -> None:
    lineage = parse_workflow(
        workflow(
            [
                {
                    "actionId": "1",
                    "type": "WEBHOOK",
                    "fields": {"webhook_url": "secret", "method": "POST"},
                }
            ]
        )
    )
    assert "secret" not in str(lineage.actions[0].properties)


def test_nested_and_unlisted_secret_fields_are_not_emitted() -> None:
    lineage = parse_workflow(
        workflow(
            [
                {
                    "actionId": "1",
                    "type": "SINGLE_CONNECTION",
                    "fields": {
                        "apiKey": "secret",
                        "request": {
                            "headers": [{"name": "X", "value": "secret"}],
                            "target_url": "secret",
                            "method": "POST",
                        },
                    },
                }
            ]
        )
    )
    properties = lineage.actions[0].properties
    assert "secret" not in str(properties)
    assert "POST" in properties["fields"]
