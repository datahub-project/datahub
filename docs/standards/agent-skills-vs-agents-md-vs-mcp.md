---
title: Agent Skills vs AGENTS.md vs MCP
description: "Choose project instructions, reusable skills, and MCP tools for your team, with one SQL review example and the MCP skills extension explained."
---

# Agent Skills vs AGENTS.md vs MCP

Use **AGENTS.md** for project rules an agent should read on every task, **Agent Skills** for procedures it loads when relevant, and **Model Context Protocol (MCP)** to connect it to tools and data at runtime. You'll usually use all three together, as the example below shows ([project guidance](https://agents.md/), [skill loading](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#progressive-disclosure), [MCP features](https://modelcontextprotocol.io/specification/2026-07-28/server/index)).

## What differs?

AGENTS.md guidance applies to every task within its directory, and a skill's name and description are visible before its body loads ([instruction scope](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/components/HowToUseSection.tsx), [skill discovery](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#progressive-disclosure)).

| Difference                 | AGENTS.md                                                                                                                                                                                             | Agent Skills                                                                                                                                                                                                                                             | MCP                                                                                                                                                                        |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Purpose                    | Project guidance: build commands, tests, and conventions ([guide](https://agents.md/)).                                                                                                               | A reusable task procedure with supporting files ([spec](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#directory-structure)).                                                           | Discover and call tools, read resources, and retrieve prompts ([features](https://modelcontextprotocol.io/specification/2026-07-28/server/index)).                         |
| What it holds              | Instructions written for the repository or a subdirectory ([scope](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/components/HowToUseSection.tsx)).              | Instructions plus optional scripts, references, and assets ([layout](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#directory-structure)).                                              | Tool definitions, resources, and prompt templates a server offers ([spec](https://modelcontextprotocol.io/specification/2026-07-28)).                                      |
| Format                     | Markdown, with no required fields ([format](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/components/FAQSection.tsx#L13-L20)).                                  | A directory containing `SKILL.md`: YAML frontmatter followed by Markdown; `name` and `description` are required ([fields](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#frontmatter)). | JSON-RPC messages; tool inputs use JSON Schema ([spec](https://modelcontextprotocol.io/specification/2026-07-28)).                                                         |
| Loading                    | Project instructions apply within their directory scope ([guide](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/components/HowToUseSection.tsx)).                | Metadata first, instructions on activation, supporting files as needed ([loading](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#progressive-disclosure)).                              | Clients discover server capabilities and request operations or content ([discovery](https://modelcontextprotocol.io/specification/2026-07-28/server/discover)).            |
| Current version and status | Unversioned Markdown convention; no release date ([format](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/components/FAQSection.tsx#L13-L20)).                   | Unversioned; no release. Current text last edited August 3, 2026 ([history](./agent-skills.md#how-has-the-specification-changed)).                                                                                                                       | **2026-07-28**, dated July 28, 2026; Current, ready for use and still open to compatible updates ([versioning](https://modelcontextprotocol.io/specification/versioning)). |
| Who reads it today         | Coding agents including Codex, Cursor, and Copilot coding agent ([clients](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/components/CompatibilitySection.tsx)). | Skills-capable agents including Claude Code, Codex, and Copilot ([client locations](./agent-skills.md#which-agents-read-skills-and-where-do-i-put-them)).                                                                                                | Host applications including Claude and Visual Studio Code ([ecosystem](https://modelcontextprotocol.io/docs/2026-07-28/getting-started/intro)).                            |

## When should I use which?

Choose by the job you need the agent to do:

| Your job                                                                     | Put it here                                                            |
| ---------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| Apply the same build, test, and review rules throughout a repository         | AGENTS.md. Keep the rules short and link to detailed procedures.       |
| Review SQL joins, investigate lineage, or run a release checklist when asked | A skill. Put the trigger in `description` and the steps in the body.   |
| Look up live table metadata or invoke an external operation                  | An MCP tool or resource, configured in a host that supports it.        |
| Require a catalog check before SQL changes and explain how to perform it     | A project rule pointing to a skill, with MCP supplying catalog access. |

These placements follow the [project guidance convention](https://agents.md/), the skill spec's [description and loading rules](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#description-field), and MCP's [server features](https://modelcontextprotocol.io/specification/2026-07-28/server/index).

## Where do other instruction files fit?

AGENTS.md applies inside a repository; for a chat client or hosted agent outside a repository, use that host's own instructions setting.

Tool-specific instruction files overlap with AGENTS.md. Keep one authoritative set of shared rules and use each client's documented loading mechanism:

- **Claude Code:** reads `AGENTS.md` directly when no `CLAUDE.md` is present (v2.1.277 and later); otherwise import it from `CLAUDE.md` with `@AGENTS.md` ([memory guide](https://code.claude.com/docs/en/memory#agents-md)).
- **`.cursor/rules`:** holds rules that can always apply, match file patterns, be selected by relevance, or be invoked manually ([rules guide](https://docs.grok.com/build/agents-window/rules)).
- **Gemini CLI:** `GEMINI.md` is the default context filename; `context.fileName` can select other names, including AGENTS.md ([configuration](https://geminicli.com/docs/cli/gemini-md/#customize-the-context-file-name)).
- **GitHub Copilot:** `.github/copilot-instructions.md` holds repository-wide guidance; `.github/instructions/*.instructions.md` holds path-specific instructions ([instruction guide](https://docs.github.com/en/copilot/how-tos/copilot-on-github/customize-copilot/add-custom-instructions/add-repository-instructions)).
- **Slash commands:** an explicit invocation mechanism; MCP prompts can appear as commands in the host's UI ([prompt interaction](https://modelcontextprotocol.io/specification/2026-07-28/server/prompts#user-interaction-model)).
- **Subagents:** delegated assistants with their own context and tool access, as in Claude Code ([subagent guide](https://code.claude.com/docs/en/sub-agents)).

## One team convention, three parts

Suppose your team requires: **before writing a SQL join, check both tables' columns and documented keys in the catalog, and report missing keys.** The following example uses a hypothetical catalog tool named `lookup_table`.

### The project rule

At the repository root, write this line in `AGENTS.md`:

```markdown
- Before writing a SQL join, check both tables' columns and documented keys in the catalog; report missing keys. Follow the check-sql-joins skill.
```

This makes the convention standing project guidance. AGENTS.md accepts ordinary Markdown without a frontmatter schema ([format](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/components/FAQSection.tsx#L13-L20)).

### The skill

Save this as `check-sql-joins/SKILL.md` inside your agent's skills directory:

```markdown
---
name: check-sql-joins
description: Check table columns and documented keys before writing SQL joins. Use when creating or reviewing a SQL join.
compatibility: Requires an MCP catalog server exposing lookup_table.
---

# Check SQL joins

1. Identify the two tables and the intended grain of the joined result.
2. Call lookup_table for each table, passing its identifier as table.
3. Compare the proposed join columns with the returned columns and keys.
4. Report missing key metadata and possible row multiplication before proposing SQL.
   If lookup_table is unavailable, report the missing connection and stop the review.
```

The skill adds a procedure to the rule. Its `description` tells the agent when to load it; `compatibility` documents a requirement without configuring a connection ([fields](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#frontmatter)). Use the [installation path your client supports](./agent-skills.md#which-agents-read-skills-and-where-do-i-put-them).

### The MCP tool

The server would advertise a tool with this shape in `tools/list`. This is a tool definition, not a server implementation or a complete protocol response ([Tools → Listing Tools](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/1df64b25288f208a4a5f82558f968197053e2cf2/docs/specification/2026-07-28/server/tools.mdx#listing-tools)):

```json
{
  "name": "lookup_table",
  "description": "Read a table's columns and documented keys from the catalog.",
  "inputSchema": {
    "type": "object",
    "properties": {
      "table": {
        "type": "string",
        "description": "Fully qualified table identifier"
      }
    },
    "required": ["table"]
  }
}
```

`name` identifies the operation; `inputSchema` describes its arguments. The client invokes it through `tools/call`, using `name: "lookup_table"` and `arguments: {"table": "my_db.my_schema.orders"}` ([Tools → Calling Tools](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/1df64b25288f208a4a5f82558f968197053e2cf2/docs/specification/2026-07-28/server/tools.mdx#calling-tools)). The tool supplies metadata; the skill explains how to use it in a review.

## Using them together

Keep the standing rule in project instructions, the review steps in the skill, and the live lookup in the server. For a real host configuration example, the [MCP local-server guide](https://modelcontextprotocol.io/docs/2026-07-28/develop/connect-local-servers) registers a filesystem server in Claude Desktop's `claude_desktop_config.json` (Settings → Developer → Edit Config):

```json
{
  "mcpServers": {
    "filesystem": {
      "command": "npx",
      "args": [
        "-y",
        "@modelcontextprotocol/server-filesystem@2.4.1",
        "/Users/username/Desktop",
        "/Users/username/Downloads"
      ]
    }
  }
}
```

Replace `username` with your computer username; Node.js 24 or later is required. Save the file and restart Claude Desktop. For the SQL workflow, register your catalog server using its own connection details, install the skill where your client discovers it, then try “Review this join for duplicate rows.” Check that the skill loads and calls `lookup_table` for both tables.

There is no shared connection field in these files: a skill's `compatibility` is descriptive text, and experimental `allowed-tools` is a space-separated string of tool names. Neither configures an MCP server; host configuration supplies the connection ([skill fields](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#frontmatter), [MCP host responsibilities](https://modelcontextprotocol.io/specification/2026-07-28/architecture)).

### Can MCP carry prompts and skills too?

Yes: prompt templates are part of [core MCP](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/1df64b25288f208a4a5f82558f968197053e2cf2/docs/specification/2026-07-28/server/prompts.mdx). The official [Skills extension (SEP-2640, Final)](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/1df64b25288f208a4a5f82558f968197053e2cf2/docs/extensions/skills/overview.mdx) serves skills over MCP using the [Agent Skills folder format](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#directory-structure); see the [extension specification](https://github.com/modelcontextprotocol/ext-skills/blob/c040fe23ec084fbb540390f994a50c8c75e72f7b/specification/beta/skills.mdx#protocol-revision). SDK and host support is still being implemented, so install skills as files for now.

## Versions at a glance

Last checked: **December 8, 2026**. Version details: the [AGENTS.md guide](https://agents.md/) and the [MCP version policy](https://modelcontextprotocol.io/specification/versioning).

See also the [Agent Skills history](./agent-skills.md#how-has-the-specification-changed) and the [standards catalog](./overview.md#how-context-reaches-agents).

## Who maintains them

- **AGENTS.md:** AAIF, a Linux Foundation project; a technical steering committee of Core Maintainers and a Lead Core Maintainer. MIT code and CC-BY-4.0 documentation ([charter §§2, 7](https://github.com/agentsmd/agents.md/blob/d001185d792eb6402a58e4cbef1c228b309ec25d/Technical_Charter.pdf)).
- **Agent Skills:** AAIF; Lead and Core Maintainers form its technical steering committee. Apache-2.0 code and specification; CC-BY-4.0 other documentation ([governance](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/GOVERNANCE.md)). A skill author can declare its bundle's own terms in the optional [`license` field](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#license-field).
- **MCP:** [AAIF](https://www.linuxfoundation.org/press/linux-foundation-announces-the-formation-of-the-agentic-ai-foundation); Lead and Core Maintainers and area Maintainers, with Specification Enhancement Proposals for major changes ([governance](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/1df64b25288f208a4a5f82558f968197053e2cf2/docs/community/governance.mdx)). Apache-2.0 code and specification, with legacy MIT contributions during relicensing; CC-BY-4.0 other documentation ([license](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/1df64b25288f208a4a5f82558f968197053e2cf2/LICENSE), [policy](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/1df64b25288f208a4a5f82558f968197053e2cf2/GOVERNANCE.md)).
