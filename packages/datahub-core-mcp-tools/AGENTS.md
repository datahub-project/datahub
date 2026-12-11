# datahub-core-mcp-tools

The MCP tools DataHub Core serves at `/mcp` and over stdio (`README.md` has both). New tools for
DataHub Core's MCP server, and changes to them, go here, not in `datahub-agent-context/`. DataHub
Cloud's hosted MCP server is built from other packages, so changes to it don't go here.

- Don't add a selection that only DataHub Cloud's schema has: a `#[since cloud=...]` marker with no
  `oss=` side. `tests/test_schema_snapshots.py` validates every document only against the OSS
  schemas pinned in `tests/graphql_schemas.json`, so nothing ever checks such a selection. The
  Cloud-only markers already in `gql/` predate this rule; don't copy them.
