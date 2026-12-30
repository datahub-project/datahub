from unittest.mock import MagicMock, patch

import pytest

from datahub.metadata.schema_classes import AuditStampClass
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.event.event_registry import EntityChangeEvent
from datahub_actions.pipeline.pipeline_context import PipelineContext
from datahub_actions.plugin.action.teams.teams import TeamsNotificationAction


@pytest.mark.parametrize(
    "category, posted",
    [("STRUCTURED_PROPERTY", True), ("STRUCTURED_PROPERTY_BY_SOURCE", False)],
)
def test_only_posts_events_that_have_a_message(category: str, posted: bool) -> None:
    event = EntityChangeEvent(
        entityType="dataset",
        entityUrn="urn:li:dataset:(urn:li:dataPlatform:kafka,PlatformEvent_v1,PROD)",
        category=category,
        operation="ADD",
        modifier="urn:li:structuredProperty:retention",
        auditStamp=AuditStampClass(time=123, actor="urn:li:corpuser:jdoe"),
        version=0,
    )
    with patch(
        "datahub_actions.plugin.action.teams.teams.pymsteams.connectorcard"
    ) as connectorcard:
        action = TeamsNotificationAction.create(
            {"webhook_url": "http://localhost/webhook"},
            PipelineContext(pipeline_name="teams", graph=None),
        )
        connectorcard.reset_mock()
        connectorcard.return_value = card = MagicMock()

        action.act(EventEnvelope("EntityChangeEvent_v1", event, {}))

    assert card.send.called == posted
