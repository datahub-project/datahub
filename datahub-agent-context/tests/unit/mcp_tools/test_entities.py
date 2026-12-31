"""Tests for entity tools."""

from unittest.mock import Mock

import pytest

from datahub.errors import ItemNotFoundError
from datahub_agent_context.context import DataHubContext
from datahub_agent_context.mcp_tools.entities import get_entities, list_schema_fields
from datahub_agent_context.mcp_tools.helpers import DESCRIPTION_LENGTH_HARD_LIMIT


@pytest.fixture
def mock_client():
    """Create a mock DataHubClient."""
    mock = Mock()
    mock._graph = Mock()
    mock.graph.execute_graphql = Mock()
    mock.graph.exists = Mock()
    return mock


@pytest.fixture
def sample_entity_response():
    """Sample entity response from GraphQL."""
    return {
        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)",
        "type": "DATASET",
        "name": "table",
        "description": "A sample table",
        "properties": {"created": "2024-01-01"},
    }


class TestGetEntitiesSingleURN:
    """Tests for get_entities with a single-element list."""

    def test_single_urn_as_list(self, mock_client, sample_entity_response):
        """Test passing a single URN as a list returns a list with one dict."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.return_value = {
            "entity": sample_entity_response
        }

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert isinstance(result, list)
        assert len(result) == 1
        assert result[0]["urn"] == urn
        assert result[0]["name"] == "table"
        mock_client._graph.exists.assert_called_once_with(urn)

    def test_single_urn_not_found_returns_error(self, mock_client):
        """Test that a not-found URN returns an error entry (not raised)."""
        urn = (
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.nonexistent,PROD)"
        )

        mock_client._graph.exists.return_value = False

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert isinstance(result, list)
        assert len(result) == 1
        assert "error" in result[0]

    def test_single_urn_graphql_error_returns_error(self, mock_client):
        """Test that GraphQL error for a URN returns an error entry (not raised)."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = Exception("GraphQL error")

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert isinstance(result, list)
        assert len(result) == 1
        assert "error" in result[0]


class TestGetEntitiesMultipleURNs:
    """Tests for get_entities with multiple URNs."""

    def test_multiple_urns_as_list(self, mock_client, sample_entity_response):
        """Test passing multiple URNs as list returns array."""
        urns = [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table1,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table2,PROD)",
        ]

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.return_value = {
            "entity": sample_entity_response
        }

        with DataHubContext(mock_client):
            result = get_entities(urns)
        assert isinstance(result, list)
        assert len(result) == 2
        assert all(isinstance(r, dict) for r in result)

    def test_multiple_urns_partial_failure(self, mock_client, sample_entity_response):
        """Test that partial failures return error objects in array."""
        urns = [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table1,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table2,PROD)",
        ]

        # First exists, second doesn't
        mock_client._graph.exists.side_effect = [True, False]
        mock_client._graph.execute_graphql.return_value = {
            "entity": sample_entity_response
        }

        with DataHubContext(mock_client):
            result = get_entities(urns)
        assert isinstance(result, list)
        assert len(result) == 2
        assert "urn" in result[0]
        assert "error" in result[1]


class TestGetEntitiesQueryEntity:
    """Tests for Query entity handling."""

    def test_query_entity_uses_different_gql(self, mock_client):
        """Test that Query entities use query_entity_gql."""
        urn = "urn:li:query:test123"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = [
            {
                "entity": {
                    "urn": urn,
                    "type": "QUERY",
                    "properties": {"statement": {"value": "SELECT * FROM table"}},
                }
            },
            {"entity": {}},
        ]

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert result[0]["urn"] == urn
        # Verify the correct operation name was used
        assert mock_client._graph.execute_graphql.call_count == 2
        call_args_list = mock_client._graph.execute_graphql.call_args_list
        assert call_args_list[0].kwargs.get("operation_name") == "GetQueryEntity"
        assert call_args_list[1].kwargs.get("operation_name") == "getRelatedDocuments"


def _dataset_preview_selection(query: str) -> str:
    """The Dataset part of the entityPreview fragment, as sent to the server."""
    preview = query.split("fragment entityPreview on Entity {", 1)[1]
    return preview.split("... on Dataset {", 1)[1].split("ownership {", 1)[0]


def _dataset_details_selection(query: str) -> str:
    """The Dataset part of the entityDetails fragment, as sent to the server."""
    details = query.split("fragment entityDetails on Entity {", 1)[1]
    return details.split("... on Dataset {", 1)[1].split("... on ", 1)[0]


def _selects_documentation(selection: str) -> bool:
    return any(
        line.strip().startswith("documentation {") for line in selection.splitlines()
    )


class TestGetEntitiesDocumentationAttribution:
    """Documentation entries reach the agent with who stated them and when."""

    DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.accounts,PROD)"
    CONTRACT_URN = "urn:li:dataContract:accounts-contract"

    def _run(self, mock_client, frontend_base_url, text="One row per account."):
        mock_client._graph.frontend_base_url = frontend_base_url
        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = [
            {
                "entity": {
                    "urn": self.DATASET_URN,
                    "type": "DATASET",
                    "documentation": {
                        "documentations": [
                            {
                                "documentation": text,
                                "attribution": {
                                    "time": 1733600000000,
                                    "source": {
                                        "urn": self.CONTRACT_URN,
                                        "type": "DATA_CONTRACT",
                                        "__typename": "DataContract",
                                    },
                                    "sourceDetail": [
                                        {"key": "contractVersion", "value": "1.2.0"}
                                    ],
                                },
                            }
                        ]
                    },
                }
            },
            {"entity": {}},
        ]
        with DataHubContext(mock_client):
            result = get_entities([self.DATASET_URN])
        query = mock_client._graph.execute_graphql.call_args_list[0].kwargs["query"]
        return result, query

    def test_entry_keeps_source_and_time(self, mock_client):
        result, _ = self._run(mock_client, "https://example.acryl.io")

        entry = result[0]["documentation"]["documentations"][0]
        assert entry["documentation"] == "One row per account."
        assert entry["attribution"]["source"] == {
            "urn": self.CONTRACT_URN,
            "type": "DATA_CONTRACT",
        }
        assert entry["attribution"]["time"] == 1733600000000

    def test_entry_text_is_capped_like_a_description(self, mock_client):
        image = "![chart](data:image/png;base64," + "A" * 5000 + ")"
        result, _ = self._run(
            mock_client, "https://example.acryl.io", text=image + " " + "x" * 5000
        )

        text = result[0]["documentation"]["documentations"][0]["documentation"]
        assert "base64" not in text
        assert text.startswith("chart x")
        assert len(text) == DESCRIPTION_LENGTH_HARD_LIMIT
        assert text.endswith("...")

    def test_query_asks_for_source_and_time(self, mock_client):
        _, query = self._run(mock_client, "https://example.acryl.io")

        attribution = query.split("fragment documentationFields on Documentation {", 1)[
            1
        ].split("sourceDetail", 1)[0]
        live = [
            line.strip()
            for line in attribution.splitlines()
            if line.strip() and not line.strip().startswith("#")
        ]
        assert "time" in live
        assert "source {" in live

    def test_dataset_documentation_requested_on_cloud(self, mock_client):
        _, query = self._run(mock_client, "https://example.acryl.io")

        assert _selects_documentation(_dataset_details_selection(query))

    def test_dataset_documentation_not_requested_without_cloud(self, mock_client):
        # Core GMS has no Dataset.documentation field.
        _, query = self._run(mock_client, None)

        assert not _selects_documentation(_dataset_details_selection(query))

    def test_lineage_results_leave_dataset_documentation_out(self, mock_client):
        # GetEntityLineage spreads entityPreview on every result.
        _, query = self._run(mock_client, "https://example.acryl.io")
        lineage = query.split("query GetEntityLineage", 1)[1].split("\nquery ", 1)[0]

        assert "...entityPreview" in lineage
        assert "...entityDetails" not in lineage
        assert not _selects_documentation(_dataset_preview_selection(query))


class TestGetEntitiesRelatedDocuments:
    """Tests for related documents fetching in get_entities."""

    def test_related_documents_included_when_present(self, mock_client):
        """Test that relatedDocuments are added to result when returned by GraphQL."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = [
            {
                "entity": {
                    "urn": urn,
                    "type": "DATASET",
                    "name": "table",
                }
            },
            {
                "entity": {
                    "relatedDocuments": {
                        "total": 1,
                        "searchResults": [
                            {"entity": {"urn": "urn:li:post:doc1", "title": "Doc 1"}}
                        ],
                    }
                }
            },
        ]

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert "relatedDocuments" in result[0]
        assert result[0]["relatedDocuments"]["total"] == 1

    def test_related_documents_absent_when_empty(self, mock_client):
        """Test that relatedDocuments key is not added when response has no relatedDocuments."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = [
            {"entity": {"urn": urn, "type": "DATASET", "name": "table"}},
            {"entity": {}},
        ]

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert "relatedDocuments" not in result[0]

    def test_related_documents_absent_when_entity_missing(self, mock_client):
        """Test that relatedDocuments key is not added when response has no entity."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = [
            {"entity": {"urn": urn, "type": "DATASET", "name": "table"}},
            {},
        ]

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert "relatedDocuments" not in result[0]

    def test_related_documents_failure_does_not_raise(self, mock_client):
        """Test that a failure fetching related documents does not fail the whole call."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = [
            {"entity": {"urn": urn, "type": "DATASET", "name": "table"}},
            Exception("related docs query failed"),
        ]

        with DataHubContext(mock_client):
            result = get_entities([urn])
        assert result[0]["urn"] == urn
        assert "relatedDocuments" not in result[0]

    def test_related_documents_uses_correct_operation_name(self, mock_client):
        """Test that related documents query uses the getRelatedDocuments operation name."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.side_effect = [
            {"entity": {"urn": urn, "type": "DATASET", "name": "table"}},
            {"entity": {}},
        ]

        with DataHubContext(mock_client):
            get_entities([urn])
        assert mock_client._graph.execute_graphql.call_count == 2
        call_args_list = mock_client._graph.execute_graphql.call_args_list
        assert call_args_list[0].kwargs.get("operation_name") == "GetEntity"
        assert call_args_list[1].kwargs.get("operation_name") == "getRelatedDocuments"


class TestListSchemaFields:
    """Tests for list_schema_fields."""

    @pytest.fixture
    def sample_dataset_with_schema(self):
        """Sample dataset with schema fields."""
        return {
            "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)",
            "schemaMetadata": {
                "fields": [
                    {
                        "fieldPath": "user_id",
                        "type": "INTEGER",
                        "description": "User identifier",
                    },
                    {
                        "fieldPath": "email",
                        "type": "STRING",
                        "description": "User email address",
                    },
                    {
                        "fieldPath": "created_at",
                        "type": "TIMESTAMP",
                        "description": "Creation timestamp",
                    },
                ]
            },
        }

    def test_list_all_fields(self, mock_client, sample_dataset_with_schema):
        """Test listing all fields without filtering."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.return_value = {
            "entity": sample_dataset_with_schema
        }

        with DataHubContext(mock_client):
            result = list_schema_fields(urn)
        assert result["urn"] == urn
        assert result["totalFields"] == 3
        assert result["returned"] == 3
        assert len(result["fields"]) == 3
        assert result["matchingCount"] is None

    def test_list_fields_with_keyword_filter(
        self, mock_client, sample_dataset_with_schema
    ):
        """Test filtering fields by keyword."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.return_value = {
            "entity": sample_dataset_with_schema
        }

        with DataHubContext(mock_client):
            result = list_schema_fields(urn, keywords=["user"])
        assert result["urn"] == urn
        assert result["totalFields"] == 3
        assert result["matchingCount"] == 2  # user_id and email (from "User")
        # Fields matching keyword should come first
        assert (
            "user" in result["fields"][0]["fieldPath"].lower()
            or "user" in result["fields"][0].get("description", "").lower()
        )

    def test_list_fields_with_multiple_keywords(
        self, mock_client, sample_dataset_with_schema
    ):
        """Test filtering with multiple keywords (OR logic)."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.return_value = {
            "entity": sample_dataset_with_schema
        }

        with DataHubContext(mock_client):
            result = list_schema_fields(urn, keywords=["email", "timestamp"])
        assert result["urn"] == urn
        assert result["matchingCount"] >= 2  # email and created_at

    def test_list_fields_with_pagination(self, mock_client, sample_dataset_with_schema):
        """Test pagination with limit and offset."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.return_value = {
            "entity": sample_dataset_with_schema
        }

        with DataHubContext(mock_client):
            result = list_schema_fields(urn, limit=2, offset=0)
        assert result["returned"] <= 2
        assert result["offset"] == 0

    def test_list_fields_entity_not_found(self, mock_client):
        """Test that non-existent entity raises error."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.fake,PROD)"

        mock_client._graph.exists.return_value = False

        with pytest.raises(ItemNotFoundError):
            with DataHubContext(mock_client):
                list_schema_fields(urn)

    def test_list_fields_empty_schema(self, mock_client):
        """Test handling of dataset with no schema fields."""
        urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"

        mock_client._graph.exists.return_value = True
        mock_client._graph.execute_graphql.return_value = {
            "entity": {"urn": urn, "schemaMetadata": {"fields": []}}
        }

        with DataHubContext(mock_client):
            result = list_schema_fields(urn)
        assert result["totalFields"] == 0
        assert result["returned"] == 0
        assert result["fields"] == []
