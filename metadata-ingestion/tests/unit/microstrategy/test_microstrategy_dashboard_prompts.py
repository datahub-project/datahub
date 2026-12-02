from typing import Dict, List, Optional

import requests

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.microstrategy.client import MicroStrategyAPIError
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
from datahub.ingestion.source.microstrategy.constants import ExecutionOutcome
from datahub.ingestion.source.microstrategy.models import (
    DashboardDefinition,
    MicroStrategyObject,
    PromptElement,
    ReportPrompt,
)
from datahub.ingestion.source.microstrategy.source import (
    MicroStrategySource,
    _PrefetchExecutions,
)

_LOCATION = ReportPrompt.model_validate(
    {
        "key": "P-LOC@0@10",
        "id": "P-LOC",
        "name": "Enter Location",
        "type": "ELEMENTS",
        "required": True,
        "defaultAnswer": [],
    }
)
_DIVISION = ReportPrompt.model_validate(
    {
        "key": "P-DIV@0@10",
        "id": "P-DIV",
        "name": "Enter Division",
        "type": "ELEMENTS",
        "required": False,
        "defaultAnswer": [],
    }
)
_REGION = ReportPrompt.model_validate(
    {
        "key": "P-REG@0@10",
        "id": "P-REG",
        "name": "Choose Region",
        "type": "ELEMENTS",
        "required": False,
        "defaultAnswer": [{"id": "hEast;REG", "name": "East"}],
    }
)
_ELEMENTS = {
    "P-LOC@0@10": [
        PromptElement(id="h1;LOC", name="1"),
        PromptElement(id="h1020;LOC", name="1020"),
        PromptElement(id="h1037;LOC", name="1037"),
    ],
    "P-DIV@0@10": [PromptElement(id="h5;DIV", name="5")],
}


class _PromptedClient:
    """Refuses visualizations with 406 until the prompts are answered."""

    def __init__(
        self,
        prompts: List[ReportPrompt],
        answer_error: Optional[MicroStrategyAPIError] = None,
    ) -> None:
        self.prompts = prompts
        self.answer_error = answer_error
        self.answers: Optional[List[Dict[str, object]]] = None
        self.executed_reads = 0
        self.read_error: Optional[MicroStrategyAPIError] = None

    def create_document_instance(self, project_id: str, document_id: str) -> str:
        return "inst-1"

    def delete_dossier_instance(
        self, project_id: str, dossier_id: str, instance_id: str
    ) -> bool:
        return True

    def get_dossier_visualization(
        self, executes: bool = False, **kwargs: object
    ) -> Dict[str, object]:
        if self.answers is None:
            raise MicroStrategyAPIError("open prompts", status_code=406)
        self.executed_reads += executes
        if self.read_error is not None:
            raise self.read_error
        return {"definition": {"grid": {"rows": [], "columns": []}}}

    def get_document_instance_prompts(
        self, project_id: str, document_id: str, instance_id: str
    ) -> List[ReportPrompt]:
        return self.prompts

    def get_document_prompt_elements(
        self,
        project_id: str,
        document_id: str,
        instance_id: str,
        prompt_key: str,
        offset: int,
        limit: int,
    ) -> List[PromptElement]:
        return _ELEMENTS[prompt_key][offset : offset + limit]

    def answer_document_prompts(
        self,
        project_id: str,
        document_id: str,
        instance_id: str,
        answers: List[Dict[str, object]],
    ) -> None:
        if self.answer_error is not None:
            raise self.answer_error
        self.answers = answers


def _enrich(
    client: _PromptedClient,
    config: Optional[Dict[str, object]] = None,
    prefetch: Optional[_PrefetchExecutions] = None,
) -> tuple:
    source = MicroStrategySource(
        MicroStrategyConfig.model_validate(
            {
                "base_url": "https://mstr.example.com/MicroStrategyLibrary",
                "page_size": 2,
                **(config or {}),
            }
        ),
        PipelineContext(run_id="test"),
    )
    source.client = client  # type: ignore[assignment]
    dashboard = DashboardDefinition.model_validate(
        {
            "id": "dash-1",
            "name": "OFO Summary",
            "visualizations": [
                {"key": "K1", "chapterKey": "C1", "name": "Grid 1"},
                {"key": "K2", "chapterKey": "C1", "name": "Grid 2"},
            ],
        }
    )
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": "dash-1", "name": "OFO Summary", "type": 55, "subtype": 14081}
    )
    source._prefetch_execution_slot.active = prefetch
    complete = source._enrich_visualization_details(
        "project-1", dashboard_object, dashboard
    )
    return source, dashboard, complete


def test_prompt_blocked_dashboard_still_counts_as_read() -> None:
    client = _PromptedClient([_LOCATION])

    source, dashboard, complete = _enrich(client, {"answer_dashboard_prompts": False})

    assert complete
    assert client.answers is None
    assert all(viz.details_unread for viz in dashboard.visualizations)
    assert source.report.visualizations_prompt_blocked == 2


def test_required_element_prompt_is_answered_with_first_element() -> None:
    client = _PromptedClient([_LOCATION, _DIVISION])

    source, dashboard, complete = _enrich(client)

    assert complete
    assert client.answers == [
        {
            "key": "P-LOC@0@10",
            "id": "P-LOC",
            "type": "ELEMENTS",
            "answers": [{"id": "h1;LOC", "name": "1"}],
        },
        {"key": "P-DIV@0@10", "id": "P-DIV", "type": "ELEMENTS", "answers": []},
    ]
    assert not any(viz.details_unread for viz in dashboard.visualizations)
    assert source.report.dashboard_prompts_answered == 1


def test_configured_answer_is_looked_up_across_element_pages() -> None:
    client = _PromptedClient([_LOCATION])

    _enrich(
        client,
        {
            "dashboard_prompt_answers": {"Enter Location": ["1037"]},
        },
    )

    assert client.answers is not None
    assert client.answers[0]["answers"] == [{"id": "h1037;LOC", "name": "1037"}]


def test_unknown_configured_answer_leaves_prompts_unanswered() -> None:
    client = _PromptedClient([_LOCATION])

    source, _, complete = _enrich(
        client,
        {
            "dashboard_prompt_answers": {"P-LOC": ["9999"]},
        },
    )

    assert complete
    assert client.answers is None
    assert source.report.visualizations_prompt_blocked == 2


def test_failed_answer_is_retried_next_run() -> None:
    client = _PromptedClient(
        [_LOCATION],
        answer_error=MicroStrategyAPIError("server error", status_code=500),
    )

    source, dashboard, complete = _enrich(client)

    assert not complete
    assert all(viz.details_unread for viz in dashboard.visualizations)
    assert source.report.visualizations_prompt_blocked == 0

    client.answer_error = None
    _, dashboard, complete = _enrich(client)

    assert complete
    assert not any(viz.details_unread for viz in dashboard.visualizations)


def test_prompt_with_a_default_is_answered_with_it() -> None:
    client = _PromptedClient([_LOCATION, _REGION])

    _enrich(client)

    assert client.answers is not None
    assert client.answers[1] == {
        "useDefault": True,
        "key": "P-REG@0@10",
        "id": "P-REG",
        "type": "ELEMENTS",
    }


def test_empty_configured_answer_falls_back_to_first_element() -> None:
    client = _PromptedClient([_LOCATION])

    _enrich(client, {"dashboard_prompt_answers": {"Enter Location": []}})

    assert client.answers is not None
    assert client.answers[0]["answers"] == [{"id": "h1;LOC", "name": "1"}]


def test_empty_prompt_listing_is_retried_next_run() -> None:
    client = _PromptedClient([])

    source, _, complete = _enrich(client)

    assert not complete
    assert source.report.visualizations_prompt_blocked == 0


def test_answer_timeout_counts_towards_the_execution_limit() -> None:
    timeout = MicroStrategyAPIError("timed out")
    timeout.__cause__ = requests.Timeout()
    client = _PromptedClient([_LOCATION], answer_error=timeout)

    source, _, complete = _enrich(client)

    assert not complete
    assert source.report.execution_timeouts == 1


def test_reads_after_answering_are_bounded_as_executions() -> None:
    client = _PromptedClient([_LOCATION])
    timeout = MicroStrategyAPIError("timed out")
    timeout.__cause__ = requests.Timeout()
    client.read_error = timeout

    source, _, complete = _enrich(client)

    assert not complete
    assert client.executed_reads == 2
    assert source.report.execution_timeouts == 2


def test_prefetch_keeps_every_execution_outcome_of_a_dashboard() -> None:
    client = _PromptedClient([_LOCATION])
    timeout = MicroStrategyAPIError("timed out")
    timeout.__cause__ = requests.Timeout()
    client.read_error = timeout
    executions = _PrefetchExecutions()

    _enrich(client, prefetch=executions)

    assert executions.dashboard_executions == [
        ExecutionOutcome.SUCCEEDED,
        ExecutionOutcome.SUCCEEDED,
        ExecutionOutcome.TIMED_OUT,
        ExecutionOutcome.TIMED_OUT,
    ]


class _OffsetIgnoringClient(_PromptedClient):
    def get_document_prompt_elements(
        self,
        project_id: str,
        document_id: str,
        instance_id: str,
        prompt_key: str,
        offset: int,
        limit: int,
    ) -> List[PromptElement]:
        return _ELEMENTS[prompt_key][:limit]


def test_element_lookup_stops_when_the_server_ignores_the_offset() -> None:
    client = _OffsetIgnoringClient([_LOCATION])

    source, _, complete = _enrich(
        client, {"dashboard_prompt_answers": {"Enter Location": ["1037"]}}
    )

    assert complete
    assert client.answers is None
    assert source.report.visualizations_prompt_blocked == 2
