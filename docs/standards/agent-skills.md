---
title: What are Agent Skills?
description: "Agent Skills are folders with a SKILL.md file that teach an AI agent a task. Where each agent loads them, the SKILL.md fields, and the specification's history."
---

# What are Agent Skills?

Agent Skills is an open format Anthropic created in October 2025, now maintained by the [Agentic AI Foundation, a Linux Foundation project](https://www.anthropic.com/news/donating-agent-skills-to-the-agentic-ai-foundation). Its specification is published at [agentskills.io](https://agentskills.io/specification). It packages a task's instructions and optional scripts or reference files in a folder with a `SKILL.md` file, and it has no version numbers. The agent sees the name and description first, and loads the full instructions when the task needs them ([loading model](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L216-L224)).

## What does a skill look like?

This skill reviews SQL for joins that multiply rows and aggregates that count the wrong thing. Save these two files in a `review-sql` folder:

<!-- generated:minimal start -->

```text
review-sql/
  SKILL.md
  references/joins.md
```

`SKILL.md`:

```markdown
---
name: review-sql
description: Review SQL queries for duplicate rows and incorrect totals. Use when reviewing a SQL query, debugging a join, or checking an aggregate.
license: Apache-2.0
compatibility: Requires an agent with a file-reading tool.
metadata:
  author: example-org
  version: "1.0"
allowed-tools: Read
---

# Review SQL

1. Read the query and identify what one output row represents.
2. Read [the join checklist](references/joins.md) when the query joins tables.
3. Check which rows each filter excludes and what each aggregate counts.
4. Report each issue with the affected expression and a suggested correction.
   If table keys are unknown, state what must be checked before changing SQL.
```

`references/joins.md`:

```markdown
# Join checklist

- Identify the key on each side of the join.
- Check whether multiple matches can multiply rows before aggregation.
- Check whether a WHERE filter on the right table removes unmatched LEFT JOIN rows.
```

<!-- generated:minimal end -->

The Markdown body supplies the procedure. Reference paths start from the skill folder ([file references](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L226-L237)). You can also bundle executable code in `scripts/` and templates or other resources in `assets/`. Neither directory is required ([optional directories](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L187-L214)).

### SKILL.md frontmatter fields

The specification defines six frontmatter fields, and the example above uses all of them ([fields](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L25-L32)):

| Field           | Required | What it is for                                                                                                           |
| --------------- | -------- | ------------------------------------------------------------------------------------------------------------------------ |
| `name`          | Yes      | The skill's identifier: one to 64 lowercase letters, digits, and single internal hyphens, matching the folder name.      |
| `description`   | Yes      | What the skill does and when to use it, in one to 1,024 characters. The agent reads it to decide when to load the skill. |
| `license`       | No       | The license name, or the name of a bundled license file.                                                                 |
| `compatibility` | No       | Environment requirements, such as the intended product, system packages, or network access, in one to 500 characters.    |
| `metadata`      | No       | Extra properties as a map of string keys to string values, such as `author` or `version`.                                |
| `allowed-tools` | No       | Experimental: a space-separated string of pre-approved tools the skill may use. Support varies by client.                |

`allowed-tools` uses each client's own tool names, so check its docs. `Read` here is Claude Code's file-reading tool ([tool field](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L163-L174)). [Common mistakes](#common-mistakes) lists the rules skills most often break.

## Skills, MCP, project instructions, or slash commands?

Use a skill for a procedure you want the agent to load when relevant. These mechanisms can work together:

| Mechanism                    | What it gives the agent                                                                 |
| ---------------------------- | --------------------------------------------------------------------------------------- |
| Skill                        | A reusable task procedure, with optional files and scripts, loaded on demand.           |
| Model Context Protocol (MCP) | A protocol for connecting to tools and data that a skill can tell the agent how to use. |
| AGENTS.md / CLAUDE.md        | Persistent project guidance for rules that apply throughout work in that project.       |
| Slash command                | A saved prompt or action you invoke explicitly; some clients expose skills as commands. |

MCP servers can also deliver skills through the [Skills Extension, merged September 13, 2026](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2640).

See [Agent Skills vs AGENTS.md vs MCP](./agent-skills-vs-agents-md-vs-mcp.md) for a worked example and the protocol's prompt and skill delivery mechanisms.

## Where agents load skills from: the skills directory for each agent {#which-agents-read-skills-and-where-do-i-put-them}

The following clients document support as of **December 7, 2026**. Put `review-sql/` inside a listed directory. The format defines the folder's contents, but **does not mandate an installation path** ([client guide](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/client-implementation/adding-skills-support.mdx#L45-L63)).

| Agent and source                                                                          | Project locations                                                  | Personal locations                                                                            | Invocation and client-specific additions                                                                                                               |
| ----------------------------------------------------------------------------------------- | ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [Claude Code](https://code.claude.com/docs/en/skills)                                     | `.claude/skills/`                                                  | `~/.claude/skills/`                                                                           | `/review-sql` or automatic; `context`, `model`, and `disable-model-invocation` are Claude Code extensions.                                             |
| [OpenAI Codex](https://learn.chatgpt.com/docs/build-skills)                               | `.agents/skills/` from working directory up to repo root           | `~/.agents/skills/`                                                                           | `$review-sql` or automatic; admin skills in `/etc/codex/skills`; optional `agents/openai.yaml` is OpenAI-specific.                                     |
| [GitHub Copilot](https://docs.github.com/en/copilot/concepts/customizations/agent-skills) | `.github/skills/`, `.agents/skills/`, `.claude/skills/`            | `~/.copilot/skills/`, `~/.agents/skills/`                                                     | Automatic; locations vary by product surface.                                                                                                          |
| [Gemini CLI](https://geminicli.com/docs/cli/skills/)                                      | `.gemini/skills/`, `.agents/skills/`                               | `~/.gemini/skills/`, `~/.agents/skills/`                                                      | `activate_skill` tool with consent; `/skills list` shows discovery. Antigravity CLI replaced it for unpaid-tier and Google One users on June 18, 2026. |
| [OpenCode](https://opencode.ai/docs/skills/)                                              | `.opencode/skills/`, `.agents/skills/`, `.claude/skills/`          | `~/.config/opencode/skills/`, `~/.agents/skills/`, `~/.claude/skills/`                        | Loads through its `skill` tool; uses a folder-based ID.                                                                                                |
| [goose](https://goose-docs.ai/docs/guides/context-engineering/using-skills/)              | `.agents/skills/`, `.goose/skills/`, `.claude/skills/`             | `~/.agents/skills/`, `~/.claude/skills/`                                                      | Loads skills as needed; `.agents/skills/` is recommended.                                                                                              |
| [Amp](https://ampcode.com/docs/customize/skills)                                          | `.agents/skills/`, `.claude/skills/`, including parent directories | `~/.config/agents/skills/`, `~/.agents/skills/`, `~/.config/amp/skills/`, `~/.claude/skills/` | `amp skills list` shows discovery; additional paths are configurable.                                                                                  |
| [Cline](https://docs.cline.bot/customization/skills)                                      | `.cline/skills/`, `.clinerules/skills/`, `.claude/skills/`         | `~/.cline/skills/`                                                                            | `/review-sql` or automatic through the `skills` tool; per-skill toggles on the Skills tab are on by default.                                           |

For Claude Code and Codex together, keep one copy and link or install it into each client's documented location. Keep client-specific settings separate from the shared instructions.

## Why isn't my skill being used?

A skill can be installed correctly and still go unused because the model does not choose it ([activation](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L216-L224)).

- **Check discovery first.** Look for the skill in your client's skill list or command menu. Check its path and whether it is enabled.
- **Describe the task in the reader's words.** The example names SQL review, joins, and aggregates. A description such as `Helps with data` gives the model little reason to select it. Include both what it does and when to use it ([description guidance](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L91-L107)).
- **Try explicit invocation, then a natural request.** Use `/review-sql` in Claude Code or `$review-sql` in Codex, then test “Check this SQL join for duplicate rows.” If only the explicit call works, refine the description and check client settings that disable automatic invocation.

In [Vercel's January 27, 2026 Next.js evaluation](https://vercel.com/blog/agents-md-outperforms-skills-in-our-agent-evals), the agent never invoked the skill in **56%** of cases. Pass rates were 53% with or without the default skill, 79% with explicit instructions to use it, and 100% with an AGENTS.md documentation index. That was one evaluation. Keep your description concrete, and if a skill must always apply, point to it from AGENTS.md with an instruction to use it, as Vercel did.

## Common mistakes

- **Name differs from the folder.** A folder `review-sql/` needs `name: review-sql` ([name rules](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L60-L65)).
- **Uppercase letters or `--` in the name.** Use one to 64 characters, with lowercase `a-z`, digits, and single internal hyphens, with no leading or trailing hyphen ([constraints](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L27-L28), [examples](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L79-L87)).
- **Vague description.** It must be non-empty and at most 1,024 characters. The spec recommends concrete task keywords ([description rules](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L93-L96)).
- **Tool permissions as a YAML list.** Write a space-separated string, such as `allowed-tools: Read Bash(git:*)` ([tool field](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L163-L174)).
- **Nested metadata.** Use flat string pairs, such as `version: "1.0"` under `metadata`. Maps, lists, and booleans are not string values ([metadata rules](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L147-L160)).
- **Client-only keys copied as standard.** Claude Code's `context: fork` and `model` are extensions beyond the six shared fields. They can make claude.ai skill uploads and the Skills API reject a skill ([standard fields](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L25-L32), [upload restrictions](https://code.claude.com/docs/en/skills#frontmatter-reference)).
- **Unquoted colon followed by a space.** Write `description: "Review SQL: joins and totals"` or use a YAML block scalar so the frontmatter parses ([YAML requirement](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L19-L21)).
- **Too much in SKILL.md.** Recommended: fewer than 500 lines and about 5,000 tokens for instructions ([loading budgets](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L220-L224)).
- **Deep reference chains.** Link each needed reference directly from `SKILL.md`, one level deep, so the agent can find it without following a chain ([reference guidance](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx#L226-L237)).

## How do I validate a skill?

Use the spec repository's **skills-ref** library to check frontmatter and naming. There is no JSON Schema. Its [README](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/skills-ref/README.md) labels the library for demonstration rather than production use. With Git and Python 3.11 or newer installed, follow its pip setup:

```bash
git clone https://github.com/agentskills/agentskills.git
cd agentskills/skills-ref
python -m venv .venv
source .venv/bin/activate
pip install -e .
skills-ref validate path/to/skill
```

Replace `path/to/skill` with your skill folder's path. A pass prints `Valid skill: ...` and exits 0. Validation errors print `Validation failed` with a list and exit 1 ([CLI behavior](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/skills-ref/src/skills_ref/cli.py#L26-L55)). Then test the skill in your agent: a format pass does not test activation or the procedure's results.

Use block-style YAML and only the six standard fields. The validator rejects others ([field check](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/skills-ref/src/skills_ref/validator.py#L104-L115), [parser](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/skills-ref/src/skills_ref/parser.py#L52-L62)).

## Are skills safe to install?

Skills can contain code an agent runs, as well as instructions that change its behavior. The specification has no security section. Its [client guide recommends a trust check before loading project skills](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/client-implementation/adding-skills-support.mdx#L89-L91), since a cloned repository can inject instructions. Review a skill's instructions, scripts, and tool permissions before trusting it.

## The Agent Skills specification: versions and changes {#how-has-the-specification-changed}

These milestones track the format's history. [Governance](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/GOVERNANCE.md#5-changes-to-the-specification) promises tagged releases and a changelog in future.

<!-- generated:versions start -->

| Date       | Milestone                 | What changed                                                                                                                                                                         |
| ---------- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 2025-10-16 | Original 1.0 label        | Anthropic launch text; superseded. [Source](https://github.com/anthropics/skills/blob/10e0fbe1a47b1706686db4195eb49ef515c3484b/agent_skills_spec.md).                                |
| 2025-12-18 | Open-standard publication | Added length limits, compatibility, and loading guidance. [Source](https://github.com/agentskills/agentskills/blob/fb08d608bcb81be582770fdb79d7d2f56ab13ec4/docs/specification.mdx). |
| 2026-08-03 | Current text              | Clarified metadata as a string map; no version bump. [Source](https://github.com/agentskills/agentskills/commit/3f3bbec8133ce7fcde5aa9fc42556cd15cab8646).                           |
| 2026-10-22 | AAIF donation             | Moved stewardship to the Linux Foundation project. [Source](https://www.anthropic.com/news/donating-agent-skills-to-the-agentic-ai-foundation).                                      |

<!-- generated:versions end -->

The rules have stayed substantively unchanged since December 2025. Later edits clarified tool-field typing, digits in names, and string metadata. Store your own revision label as a string in `metadata`.

## Using it with DataHub

Use DataHub's [Agent Registry](../api/tutorials/agent-registry.md#register-a-skill) to find which agents use which skills and what tools they need. Register a skill and link it to the agents that use it. The skill's repository remains the source of truth ([registry guide](../features/feature-guides/agent-registry.md)). [DataHub Skills](../dev-guides/agent-context/skills.md) use this format for search, lineage, metadata enrichment, and quality workflows.

<!-- generated:checked start -->

Last checked against the [upstream specification](https://github.com/agentskills/agentskills/blob/83021e2be457a9b6679148719c1f6074f0ad975e/docs/specification.mdx): 2026-12-07.

<!-- generated:checked end -->
