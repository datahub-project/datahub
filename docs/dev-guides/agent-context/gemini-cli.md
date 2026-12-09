# Google Gemini CLI

Give [Gemini CLI](https://github.com/google-gemini/gemini-cli) access to your enterprise data context in DataHub — find trustworthy data, trace lineage, and look up ownership right from the terminal.

## Prerequisites

- [Gemini CLI](https://github.com/google-gemini/gemini-cli) installed
- A DataHub instance ([Cloud](../../features/feature-guides/mcp.md#managed-mcp-server-usage) v0.3.12+ or [self-hosted](../../features/feature-guides/mcp.md#self-hosted-mcp-server-usage)) and a [personal access token](../../authentication/personal-access-tokens.md) (not needed for DataHub Core with Metadata Service Authentication off)

## DataHub Cloud

Gemini CLI natively supports streamable HTTP with custom headers. Replace `<tenant>` with your DataHub Cloud tenant name. Paste your personal access token when `read -rs` waits for input.

```bash
read -rs DATAHUB_TOKEN
gemini mcp add --scope user --transport http \
  --header 'Authorization: Bearer ${DATAHUB_TOKEN}' \
  datahub-cloud \
  "https://<tenant>.acryl.io/mcp"
export DATAHUB_TOKEN
```

Start Gemini CLI from the same shell. `--scope user` saves the server in `~/.gemini/settings.json`, and the single quotes save the variable reference without expanding it.

You can also add this entry to `~/.gemini/settings.json` or `.gemini/settings.json`. Set `DATAHUB_TOKEN` in the environment before launching Gemini CLI.

```json
{
  "mcpServers": {
    "datahub-cloud": {
      "httpUrl": "https://<tenant>.acryl.io/mcp",
      "headers": {
        "Authorization": "Bearer ${DATAHUB_TOKEN}"
      }
    }
  }
}
```

## DataHub Core

DataHub Core v1.10.0+ enables MCP by default and serves `/mcp` on the same address as the UI when the [AI service and frontend proxy](../../features/feature-guides/mcp.md#set-up-mcp) are configured. Replace `<your-datahub-url>` with that address (for example `http://localhost:9002` on a quickstart):

```bash
read -rs DATAHUB_TOKEN
gemini mcp add --scope user --transport http \
  --header 'Authorization: Bearer ${DATAHUB_TOKEN}' \
  datahub \
  "<your-datahub-url>/mcp"
export DATAHUB_TOKEN
```

Start Gemini CLI from the same shell. When Metadata Service Authentication is off, as on a quickstart, use `gemini mcp add --scope user --transport http datahub "<your-datahub-url>/mcp"`. To run the tools locally over stdio instead, see [Run Locally over stdio](../../features/feature-guides/mcp.md#run-locally-over-stdio).

## Verify

Run `gemini mcp list` or use the `/mcp` command inside a session to confirm the DataHub server is connected.

For general troubleshooting, see the [MCP server guide](../../features/feature-guides/mcp.md#troubleshooting).
