"""MCP tools for interacting with DataHub metadata."""

from datahub_agent_context.mcp_tools.ask_datahub import (
    ask_datahub_chat,
    get_datahub_chat,
)
from datahub_agent_context.mcp_tools.assertions import get_dataset_assertions
from datahub_agent_context.mcp_tools.data_products import (
    add_assets_to_data_product,
    create_data_product,
    remove_assets_from_data_product,
)
from datahub_agent_context.mcp_tools.descriptions import update_description
from datahub_agent_context.mcp_tools.documents import grep_documents, search_documents
from datahub_agent_context.mcp_tools.domains import (
    create_domain,
    move_domain,
    remove_domains,
    set_domains,
)
from datahub_agent_context.mcp_tools.entities import get_entities, list_schema_fields
from datahub_agent_context.mcp_tools.get_me import get_me
from datahub_agent_context.mcp_tools.incidents import (
    list_incidents,
    raise_incident,
    resolve_incident,
)
from datahub_agent_context.mcp_tools.lineage import (
    get_lineage,
    get_lineage_paths_between,
)
from datahub_agent_context.mcp_tools.owners import add_owners, remove_owners
from datahub_agent_context.mcp_tools.queries import get_dataset_queries
from datahub_agent_context.mcp_tools.save_document import save_document
from datahub_agent_context.mcp_tools.search import search
from datahub_agent_context.mcp_tools.structured_properties import (
    add_structured_properties,
    remove_structured_properties,
)
from datahub_agent_context.mcp_tools.tags import add_tags, remove_tags
from datahub_agent_context.mcp_tools.terms import (
    add_glossary_terms,
    remove_glossary_terms,
)

__all__ = [
    "search",
    "get_entities",
    "list_schema_fields",
    "get_lineage",
    "get_lineage_paths_between",
    "get_dataset_queries",
    "get_dataset_assertions",
    "list_incidents",
    "search_documents",
    "grep_documents",
    "add_tags",
    "remove_tags",
    "update_description",
    "set_domains",
    "remove_domains",
    "create_domain",
    "move_domain",
    "create_data_product",
    "add_assets_to_data_product",
    "remove_assets_from_data_product",
    "add_owners",
    "remove_owners",
    "add_glossary_terms",
    "remove_glossary_terms",
    "add_structured_properties",
    "remove_structured_properties",
    "get_me",
    "save_document",
    "raise_incident",
    "resolve_incident",
    # Cloud-only tools
    "ask_datahub_chat",
    "get_datahub_chat",
]
