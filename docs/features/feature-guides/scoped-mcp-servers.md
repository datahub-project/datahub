---
description: "Create scoped custom MCP servers on DataHub Cloud with their own tools, instructions, views, and connection URLs."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Scoped MCP Servers

<FeatureAvailability saasOnly />

:::info Context add-on
Scoped MCP servers are part of the DataHub Cloud **Context** add-on.
:::

## Overview

The default DataHub MCP endpoint exposes your full managed tool surface. **Scoped MCP servers** let platform admins create additional custom servers — each with its own dedicated URL — tailored for a use-case-specific AI agent or chat assistant.

For each custom MCP server you can:

- **Show & Hide Tools** — Determine which tools and operations are exposed to agents built on the MCP server.
- **Provide Custom Server Instructions** — Customize base instructions leveraged by agents using the MCP server.
- **Expose AI Plugin Tools** — Offer the tools of your connected [AI plugins](./ask-datahub-plugins/overview.md), such as Snowflake, Databricks, or BigQuery, on the same server, so an agent can find data in DataHub and query it through one connection.
- **Expose Specific Data Assets & Context Documents** — Provide an optional DataHub Search View that restricts search and lookups to specific data assets and context documents to separate signal from noise.

Clients connect the same way as the default server (OAuth or personal access token), but point at the scoped URL instead. See the [MCP Server guide](./mcp.md) for client setup and authentication.

## Prerequisites

- DataHub Cloud with the Context add-on
- **Manage platform settings** privilege (platform admin)

## Create a Scoped MCP Server

:::info Admins only
Only users with permission to manage platform settings can create or edit MCP servers.
:::

1. Go to **Settings → AI → MCP Servers**.
2. Confirm **Enable MCP Servers** is on (master switch at the top of the page).
3. Click **Create**.

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/features/feature-guides/mcp/mcp-servers-management.png" alt="MCP Servers management page in Settings → AI"/>
</p>

_Screenshot: MCP Servers management page (default + scoped servers, master switch, and Create)._

4. Fill in:
   - **Name** — Display name (for example, `Finance MCP Server`)
   - **Slug** — URL-safe id used in the path (for example, `finance`). Cannot be changed after creation.
   - **Description** (optional)
   - **Base instructions** / **Custom instructions** — How the agent should behave for this scope
   - **Tools** — Select tools to expose; leave empty to expose all tools
   - **Plugins** (optional) — Turn on the [AI plugins](#expose-ai-plugin-tools) whose tools this server should offer
   - **Scope to View** (optional) — Restrict search/lookups to a saved View
5. Copy the **Connection URL** shown in the form (for example, `https://<tenant>.acryl.io/mcp/finance`).
6. Save.

Besides the standard tools, a scoped server's **Tools** can include:

- **Evals**: tools to list, run, and report [Context Evals](./context/context-evals.md). These are never exposed on the default server.
- **Agents**: see below.

## Expose a DataHub Agent as a Tool

Scoped MCP servers are how you use a DataHub [agent](./agents.md) from outside DataHub. The default server doesn't expose agents, so create a scoped server and select the agent under **Tools**. It then appears to MCP clients as a single tool named after the agent, like `ask_agent__finance-analyst`. An external agent passes it a question, and the DataHub agent answers using its own instructions, scope, and plugins.

This lets you keep domain logic in DataHub, next to the evals and context that keep it honest, while your users stay in whichever tool they already use. See [Build a Data Agent](../../managed-datahub/build-a-data-agent/connect-to-datahub-agent.md) for when to choose this approach.

## Expose AI Plugin Tools

_Available in DataHub Cloud v2.5.0 and later._

An MCP server can also offer the tools of your [AI plugins](./ask-datahub-plugins/overview.md). Connect a warehouse such as Snowflake, Databricks, or BigQuery to DataHub once, turn it on for a server, and an agent in Claude, ChatGPT, or any other MCP client gets DataHub's tools and the warehouse's tools from a single connection. It can find the right table in DataHub, then query it, without each user configuring a second MCP server and its credentials in their client.

DataHub proxies each plugin call to the plugin's MCP server, so the warehouse credentials stay in DataHub and never reach the client.

To expose a plugin:

1. Have an admin [configure the plugin](./ask-datahub-plugins/overview.md#admin-setup-configuring-plugins) under **Settings → AI → Plugins**, if it isn't already.
2. Go to **Settings → AI → MCP Servers** and edit a server. This works on scoped servers and on the **Default** server.
3. Open the **Plugins** tab and turn on each plugin to expose.
4. Save.

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/features/feature-guides/mcp/mcp-server-plugins.png" alt="Plugins tab of the Edit MCP Server dialog, listing the available plugins"/>
</p>

_Screenshot: the Plugins tab for the Default MCP server._

Plugin tools appear to clients prefixed with the plugin's name, in the form `<plugin>__<tool>`, so they can't collide with DataHub's own tools or with another plugin's.

### Whose credentials are used

Each call uses the credentials configured for the plugin, which depend on its [authentication type](./ask-datahub-plugins/overview.md#authentication-types):

| Plugin authentication     | Credentials used for a call               | Who sees the plugin's tools                         |
| ------------------------- | ----------------------------------------- | --------------------------------------------------- |
| None                      | None                                      | Everyone who connects to the server                 |
| Shared API key            | The key the admin configured              | Everyone who connects to the server                 |
| User API key / User OAuth | The calling user's own key or OAuth token | Only users who have connected the plugin in DataHub |

For a per-user plugin, each user connects it once under **Settings → My AI Settings** in DataHub. Until they do, the plugin's tools are left out of the tool list they see. With User OAuth, queries run as the individual user, so the warehouse's own access controls and audit trail still apply.

:::caution A shared key is shared with everyone on the server
Anyone who can connect to the server can call a shared-key plugin's tools with that key's access. Give the key's service account only the access you want every user of the server to have, or use User OAuth.
:::

## Connect a Client to a Scoped Server

Only the URL differs from the default server. Transport and auth are the same.

:::caution Use your tenant URL, not `mcp.datahub.com`
`https://mcp.datahub.com/mcp` always resolves to your tenant's **default** server; you cannot select a scoped one through it. Use the **Connection URL** from **Settings → AI → MCP Servers** instead, for example `https://<tenant>.acryl.io/mcp/finance`.
:::

Copy that URL rather than assembling it by hand, then follow the steps for your client below.

<details>
  <summary>Claude (web and desktop)</summary>

1. Open **Customize → Connectors**.
2. Click **+**, then **Add custom connector**.
3. **Name**: identify the scope, e.g. `DataHub — Finance`. You may run several side by side.
4. **Remote MCP server URL**: the scoped Connection URL.
5. Leave **Advanced settings** empty. DataHub registers the client via DCR.
6. Click **Add**, then **Connect**, and sign in to DataHub.

The URL identifies the tenant, so Claude won't ask for a DataHub domain.

On **Team and Enterprise**, an owner adds the connector under **Organization settings → Connectors**; members then connect it individually from **Customize → Connectors**.

</details>

<details>
  <summary>Claude Code</summary>

```bash
claude mcp add --transport http datahub-finance https://<tenant>.acryl.io/mcp/finance
```

The first tool call returns `401`. Run `/mcp`, select the server, and choose **Authenticate**. Name each server distinctly (`datahub-finance`, `datahub-sales`) so they can coexist.

</details>

<details>
  <summary>Cursor</summary>

Add an entry to `~/.cursor/mcp.json` (global) or `.cursor/mcp.json` (project):

```json
{
  "mcpServers": {
    "datahub-finance": {
      "url": "https://<tenant>.acryl.io/mcp/finance"
    }
  }
}
```

Save, then finish the OAuth flow in your browser.

</details>

<details>
  <summary>Personal access token (service accounts, unattended agents)</summary>

For clients that can't do OAuth:

```json
{
  "mcpServers": {
    "datahub-finance": {
      "command": "npx",
      "args": [
        "-y",
        "mcp-remote",
        "https://<tenant>.acryl.io/mcp/finance",
        "--header",
        "Authorization: Bearer <token>"
      ]
    }
  }
}
```

See [Service Accounts for Agentic Workflows](./mcp.md#service-accounts-for-agentic-workflows) to provision the token.

</details>

## Scoping Is Not Access Control

A scoped View changes what an agent surfaces by default. It does not revoke anyone's access: the same user can still query outside the scope through the default server, the UI, or the API.

If users must be prevented from reading data outside the scope, use [view policies](../../authorization/policies.md) to restrict what they can see, and treat the scoped server as an ergonomics layer on top.

## Handling Missing Context

**Custom instructions** are where you tell an agent how to behave when the tools return nothing. By default it may fall back on general knowledge; where a wrong answer is worse than no answer, say so explicitly:

> You answer questions only from the finance context available through these tools. If the tools return no relevant assets, documents, or queries for a question, say that you do not have the context to answer it and suggest who to ask. Never answer from prior knowledge or infer values that the tools did not return.

This is guidance, not a guarantee. Test it with questions you expect to fall outside the scope before rolling the server out.

## Edit an MCP Server

1. Go to **Settings → AI → MCP Servers**.
2. Open the server (name link) or use the row menu → **Edit**.
3. Update name, description, instructions, tools, plugins, or View as needed. The **slug** (and thus the connection URL path) stays fixed.
4. Save.

You can also:

- **Enable or disable** a server from the table without deleting it
- **Edit the Default** server (no slug) to change tools, plugins, instructions, or View for the shared `/mcp` endpoint
- **Delete** a scoped server — its connection URL stops working immediately

## Troubleshooting

**My agent can't find a table or document it should see.**
The server's View doesn't include it. Check that the asset is assigned to the domain (or matches the View's other filters), and that the View includes documents. Context documents follow View filters just like tables do.

**The agent tool (such as `ask_agent__finance-analyst`) doesn't appear.**
Check that the agent is selected under the server's **Tools**, that the server is enabled, and that your client uses the server's **Connection URL**. `https://mcp.datahub.com/mcp` always connects to your default server, never a scoped one.

**A plugin's tools don't appear.**
Check that the plugin is turned on in the server's **Plugins** tab and that the plugin itself is enabled under **Settings → AI → Plugins**. If the plugin uses a User API key or User OAuth, connect it under **Settings → My AI Settings** first, then reconnect your client so it reloads the tool list.

**The `datahub-sql-workflow` skill reports that SQL context tools are missing.**
The server's **Tools** list excludes them. Leave **Tools** empty to include everything, or select the SQL context tools. They require the Context add-on.

**The first tool call returns `401`.**
Your client hasn't signed in yet. In Claude Code, run `/mcp`, select the server, and choose **Authenticate**. Other clients prompt you to sign in when you connect.

**A Connection URL stopped working.**
The server was disabled or deleted. Re-enable it, or create a new server. A server's slug, and therefore its URL, can't be changed after creation.

## Next steps

- Client setup and auth: [DataHub MCP Server](./mcp.md)
- Connecting warehouses and other tools: [Ask DataHub Plugins](./ask-datahub-plugins/overview.md)
- Restricting what users can read: [Policies](../../authorization/policies.md)
