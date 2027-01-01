<p align="center">
  <a href="https://datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=header-logo">
    <img alt="DataHub" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/datahub-logo-color-mark.svg" height="110" />
  </a>
</p>

<h1 align="center">Give your AI agent the context your data stack is missing</h1>

<p align="center">
  DataHub is the open-source context platform for your data. Connect it to <b>Claude Code, Codex, Claude, ChatGPT, or Gemini CLI</b>, and your agent knows what every table means, who relies on it, and what breaks if it changes.
</p>

<p align="center">
  <a href="#connect-your-agent"><b>Connect your agent</b></a> ·
  <a href="#quick-start"><b>Run it locally</b></a> ·
  <a href="https://demo.datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=nav-live-demo"><b>Live demo</b></a> ·
  <a href="https://docs.datahub.com/docs/features/feature-guides/mcp"><b>MCP docs</b></a> ·
  <a href="https://datahub.com/slack/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=nav-slack"><b>Slack</b></a>
</p>

<p align="center">
  <a href="https://github.com/datahub-project/datahub/actions/workflows/build-and-test.yml"><img src="https://github.com/datahub-project/datahub/actions/workflows/build-and-test.yml/badge.svg" alt="Build Status" /></a>
  <a href="https://pypi.org/project/acryl-datahub/"><img src="https://img.shields.io/pypi/dm/acryl-datahub.svg" alt="PyPI Downloads" /></a>
  <a href="https://github.com/datahub-project/datahub/stargazers"><img src="https://img.shields.io/github/stars/datahub-project/datahub.svg?style=social&label=Star" alt="GitHub Stars" /></a>
  <a href="https://github.com/datahub-project/datahub/blob/master/LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg" alt="License" /></a>
</p>

<p align="center">
  Trusted in production by teams at Netflix, Visa, Etsy, Slack, Apple, Miro, and <a href="https://datahub.com/resources/customer-stories/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=intro-adopters">3,000+ organizations worldwide →</a>
</p>

<p align="center">
  <img width="100%" src="docs-website/static/img/readme/agent-terminal.webp" alt="A coding agent is asked to rename order_total in fct_orders, checks DataHub lineage, finds a Looker dashboard and a Snowflake saved query outside the repo, and keeps a deprecated alias instead of breaking them" />
</p>

Your agent can read your repo. It can't see the dashboard reading that column, the definition finance agreed on, or the job that broke upstream last night. DataHub gathers that context from 150+ integrations and serves it to any agent over [MCP](https://docs.datahub.com/docs/features/feature-guides/mcp).

Teams use the same trusted context to find, understand, and govern their data.

## Connect your agent

Pick your AI tool below. **On DataHub Cloud**, use your own address, `https://<tenant>.acryl.io/mcp`, and sign in with your DataHub account. There's nothing to copy. **On DataHub Core**, use `http://localhost:9002/mcp` after the [quickstart](#quick-start).

| AI tool                             | DataHub Cloud                                                                                           | DataHub Core (self-hosted)                                                                                           |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| **Claude Code**                     | `/plugin` → install DataHub Cloud                                                                       | `claude mcp add --transport http datahub http://localhost:9002/mcp`                                                  |
| **Codex**                           | `/plugins` → install DataHub Cloud                                                                      | `codex mcp add datahub --url http://localhost:9002/mcp`                                                              |
| **Claude** (web, desktop)           | Customize → Plugins → [DataHub Cloud](https://claude.com/plugins/datahub-cloud)                         | [Custom connector](https://docs.datahub.com/docs/features/feature-guides/mcp#connect-a-client) on a public HTTPS URL |
| **ChatGPT**                         | Plugins → [DataHub Cloud](https://chatgpt.com/plugins/plugin_asdk_app_6abd46e594a08191a68a2fe9e77a7c88) | Desktop app: Settings → Plugins → Add MCP server                                                                     |
| **Gemini CLI**                      | `gemini mcp add --transport http datahub https://<tenant>.acryl.io/mcp`                                 | `gemini mcp add --transport http datahub http://localhost:9002/mcp`                                                  |
| **Cursor, VS Code, any MCP client** | `https://<tenant>.acryl.io/mcp`                                                                         | `http://localhost:9002/mcp`                                                                                          |

Want ready-made workflows for search, lineage, and data quality? Install [DataHub Skills](https://github.com/datahub-project/datahub-skills): `npx skills add datahub-project/datahub-skills`

## What your coding agent can do with DataHub

For Claude Code, Codex, and Cursor working in a dbt, SQL, or orchestration repo. Ask the way you normally would; the agent checks DataHub before it edits.

<p align="center">
  <img width="100%" src="docs-website/static/img/readme/coding-agent-jobs.png" alt="Three jobs DataHub helps coding agents with: change safely, build right, and fix fast" />
</p>

### Change safely: edit pipelines without breaking what's downstream

| You ask                                                     | What DataHub adds                                                                                                                                                |
| ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| _"Rename `order_total` to `gross_amount` in `fct_orders`."_ | **Column-level lineage** into BI, notebooks, and reverse ETL, with owners. The agent finds readers outside the repo and keeps an alias instead of breaking them. |
| _"Delete `stg_legacy_customers`, nothing references it."_   | **Query history** shows who still reads it, so "no refs in git" isn't mistaken for "unused".                                                                     |
| _"Make revenue net of refunds."_                            | **The agreed definition** and the SQL downstream. The agent flags dashboards whose numbers would shift silently and proposes a new column.                       |
| _"Add channel to `fct_revenue_daily`."_                     | **Real downstream queries** that join or group on the current grain, so a grain change doesn't double-count.                                                     |

### Build right: start new models on the right foundation

| You ask                                         | What DataHub adds                                                                                                                            |
| ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| _"Build a daily active customers model."_       | **Certification, deprecation, freshness, and usage** on every candidate table. The agent builds on the governed one, not `customers_v2_old`. |
| _"Add a customer lifetime value model."_        | **Existing models and their owners**, so the agent reuses the LTV model another team maintains instead of rebuilding it.                     |
| _"Add monthly churn to the retention mart."_    | **Glossary definitions and docs**, so the business rules land in the SQL the first time.                                                     |
| _"Export customers with emails for marketing."_ | **PII tags** on upstream columns, so the agent applies your handling policy before the first commit.                                         |
| _"Document what you just built."_               | **Write-back:** the agent saves the description, owners, glossary terms, and domain to DataHub.                                              |

### Fix fast: trace data that's late, missing, or wrong

| You ask                                                    | What DataHub adds                                                                                             |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| _"Revenue on the dashboard is flat since yesterday. Why?"_ | **Upstream lineage, quality checks, and incidents** point to the first broken asset and the owners to notify. |
| _"Which dashboards does this broken table affect?"_        | **Downstream lineage and owners**, so the agent lists who's affected and drafts the heads-up.                 |
| _"Payments data is stale, fix it."_                        | **The runbook** stored in DataHub, so the agent follows your recovery steps instead of improvising.           |

## What your chat assistant can do with DataHub

For anyone who works with data, not only engineers. Ask in the Claude or ChatGPT app, or any chat assistant that supports MCP, and get answers grounded in your catalog.

<p align="center">
  <img width="100%" src="docs-website/static/img/readme/chat-assistant-churn.png" alt="Example of a chat assistant that checks DataHub and recommends one certified table for monthly churn, with its owner, freshness, and quality checks" />
</p>

| You ask                                                                    | What you get back                                                                                                               |
| -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| _"Which table should I use for monthly churn, and why?"_                   | **One recommended table**, with the reason: certified, documented, most used. Not a list of six lookalikes.                     |
| _"Is `revenue_metrics` up to date? Any known issues?"_                     | **Freshness, check results, and open incidents**, as a clear yes or no.                                                         |
| _"Who owns the Revenue dashboard, and what feeds it?"_                     | **The owner and the upstream tables**, across platforms.                                                                        |
| _"What does `status = 99` mean in orders?"_                                | **The documented meaning**, or how it's computed, read from the transformation SQL.                                             |
| _"Why don't the finance and sales revenue dashboards match?"_              | **A side-by-side of the two definitions**: source, filters, grain, and refresh time.                                            |
| _"Write a query for monthly active users by region."_                      | **SQL built from the real schema** and the joins your analysts already use. Connect your warehouse too, and you get the number. |
| _"Add this description to `customer_id` on every table. Try three first."_ | **Bulk metadata edits**: the agent tries three, shows you the result, then updates the rest.                                    |

## Quick start

Run DataHub on your laptop and connect Claude Code in four commands. You need Docker (8 GB RAM) and Python 3.10+.

Start DataHub. The UI opens at http://localhost:9002 (`datahub` / `datahub`) and MCP at `/mcp`:

```sh
pip install acryl-datahub
datahub docker quickstart
```

Load sample metadata to explore:

```sh
datahub docker ingest-sample-data
```

Connect Claude Code, or [pick another tool](#connect-your-agent):

```sh
claude mcp add --transport http datahub http://localhost:9002/mcp
```

Then ask: _"What's downstream of `fct_users_created`, and who owns it?"_

If `pip` is blocked by your system Python, use `brew install datahub-project/tap/datahub` on macOS or a [virtual environment](https://docs.datahub.com/docs/quickstart).

The quickstart turns authentication off so you can start fast, so keep it on your own machine. For a shared deployment, see [Deploy on Kubernetes](https://docs.datahub.com/docs/deploy/kubernetes).

> [!TIP]
> No Docker? Try the [live demo](https://demo.datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=quickstart-live-demo) or start a [DataHub Cloud trial](https://datahub.com/free-trial/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=quickstart-cloud-trial).

**Next:** [Ingest your own metadata](https://docs.datahub.com/docs/metadata-ingestion/cli-ingestion) · [All MCP clients and options](https://docs.datahub.com/docs/features/feature-guides/mcp) · [DataHub Skills](https://docs.datahub.com/docs/dev-guides/agent-context/skills)

## How it works

<p align="center">
  <img width="100%" src="docs-website/static/img/readme/how-it-works.png" alt="How DataHub works: metadata from 150+ integrations flows into the DataHub context graph, which serves AI agents such as Claude Code, Codex, Claude, ChatGPT, and Gemini CLI over MCP" />
</p>

- **Ingest** metadata from warehouses, dbt, orchestrators, BI tools, and docs with [150+ integrations](https://docs.datahub.com/integrations).
- **Connect** it into one graph: lineage down to the column, usage and real SQL, owners, glossary terms, tags and PII, runbooks, quality checks, and incidents.
- **Serve** it to agents over MCP, so they can read context and write it back, or to your own code through GraphQL, REST, and the Python SDK.

## DataHub Core or DataHub Cloud

|          | DataHub Core                                                                                                    | DataHub Cloud                                                                                                                                  |
| -------- | --------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Run it   | Self-hosted, Apache 2.0                                                                                         | Managed, SLA-backed                                                                                                                            |
| MCP      | Built in at `/mcp` (v1.10+)                                                                                     | Built in, OAuth sign-in, plugins for Claude, ChatGPT, and Codex                                                                                |
| Includes | Lineage, discovery, governance, data profiling, test results from dbt and Great Expectations, 150+ integrations | Everything in Core, plus scheduled data quality checks and anomaly detection, AI-generated context, and scoped MCP servers for domain agents   |
| Start    | [Quickstart](#quick-start)                                                                                      | [Free trial →](https://datahub.com/free-trial/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=core-vs-cloud-trial) |

[Compare in detail →](https://datahub.com/products/cloud-vs-core/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=core-vs-cloud-compare)

## Trusted in production

DataHub started at LinkedIn as a data catalog and metadata platform, was open-sourced in 2020, and is now run in production by thousands of teams.<br />
Read [case studies and talks](docs/links.md), or [add your company to ADOPTERS.md](ADOPTERS.md#add-your-organization).

## Ecosystem

- **[DataHub Skills](https://github.com/datahub-project/datahub-skills)**: agent workflows for search, lineage, enrichment, quality, and building connectors.
- **[Analytics Agent](https://github.com/datahub-project/analytics-agent)**: an open-source agent grounded in your catalog that returns SQL, results, and charts.
- **[DataHub Cloud AI plugins](https://github.com/datahub-project/datahub-cloud-ai-plugins)**: the source for the Claude, ChatGPT, and Codex plugins.

[See the full ecosystem →](docs/ecosystem.md)

## Community

16,000+ community members and 800+ contributors.<br />
Join us on [Slack](https://datahub.com/slack/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=community-slack), watch the [Town Hall](https://datahub.com/community/datahub-town-halls/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=community-town-hall), or [open an issue](https://github.com/datahub-project/datahub/issues).

**Contribute:** read [CONTRIBUTING.md](docs/CONTRIBUTING.md) and the [Developer's Guide](https://docs.datahub.com/docs/developers).<br />
**Security:** report issues privately, see [SECURITY.md](SECURITY.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).

Copyright 2015-2026 LinkedIn Corporation<br />
Copyright 2025-Present DataHub Project Contributors
