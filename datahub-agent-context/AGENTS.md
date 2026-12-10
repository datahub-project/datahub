# datahub-agent-context

A client library of agent tools (LangChain, Google ADK, Snowflake and others) that can point at
either DataHub Core or DataHub Cloud. New MCP tools go in `packages/datahub-core-mcp-tools/`, not
here.

- This is the one package in this repo whose GraphQL may select fields that only DataHub Cloud's
  schema has. Mark each such line `#[CLOUD]`: `src/datahub_agent_context/mcp_tools/base.py`
  comments these lines out unless the client points at Cloud.
- CI checks only `list_entity_incidents.gql` against this repo's schema, and nothing checks a
  `#[CLOUD]` line. Validate a changed document against Cloud's schema before merging.
