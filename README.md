<p align="center">
  <a href="https://datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=header-logo">
    <img alt="DataHub" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/datahub-logo-color-mark.svg" height="150" />
  </a>
</p>

<p align="center">
  <a href="https://github.com/datahub-project/datahub/actions/workflows/build-and-test.yml"><img src="https://github.com/datahub-project/datahub/actions/workflows/build-and-test.yml/badge.svg" alt="Build Status" /></a>
  <a href="https://pypi.org/project/acryl-datahub/"><img src="https://img.shields.io/pypi/v/acryl-datahub.svg" alt="PyPI Version" /></a>
  <a href="https://pypi.org/project/acryl-datahub/"><img src="https://img.shields.io/pypi/dm/acryl-datahub.svg" alt="PyPI Downloads" /></a>
  <a href="https://hub.docker.com/r/acryldata/datahub-gms"><img src="https://img.shields.io/docker/pulls/acryldata/datahub-gms.svg" alt="Docker Pulls" /></a>
  <a href="https://datahub.com/slack/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=header-slack-badge"><img src="https://img.shields.io/badge/slack-join_chat-white.svg?logo=slack&style=social" alt="Join Slack" /></a>
  <a href="https://github.com/datahub-project/datahub/stargazers"><img src="https://img.shields.io/github/stars/datahub-project/datahub.svg?style=social&label=Star" alt="GitHub Stars" /></a>
  <a href="https://github.com/datahub-project/datahub/blob/master/LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg" alt="License" /></a>
</p>

<p align="center">
  <a href="#quick-start"><b>Quickstart</b></a> ·
  <a href="https://demo.datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=nav-live-demo"><b>Live Demo</b></a> ·
  <a href="https://tours.datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=tours-top-links"><b>Product Tours</b></a> ·
  <a href="https://docs.datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=nav-docs"><b>Docs</b></a> ·
  <a href="https://datahub.com/slack/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=nav-slack"><b>Slack Community</b></a>
</p>

<p align="center">
  <i>Built with ❤️ by <a href="https://datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=header-byline">DataHub</a> and <a href="https://engineering.linkedin.com">LinkedIn</a></i> · <a href="https://github.com/datahub-project/datahub">⭐ Star us on GitHub</a>
</p>

# DataHub

**The open-source context platform for AI agents and data teams.**

Your agent can read your repo. It can't see the dashboard reading that column, the definition finance agreed on, or the job that broke upstream last night. DataHub is the data catalog and metadata platform that gathers that context from 150+ integrations and serves it to any agent over [MCP](https://docs.datahub.com/docs/features/feature-guides/mcp).

Teams use the same trusted context to find, understand and govern their data.

<p align="center">
  <a href="https://tours.datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=tours-hero">
    <img width="90%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/demos/datahub-product-tour.webp" alt="DataHub Product Tour" />
  </a>
</p>

<p align="center">
  Trusted in production by teams at Netflix, Visa, Etsy, Slack, Apple, Miro, and <a href="https://datahub.com/resources/customer-stories/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=intro-adopters">3,000+ organizations worldwide →</a> · <a href="ADOPTERS.md">See all adopters</a>
</p>

## Connect your agent

Pick your client. On **DataHub Cloud**, point the client at your own tenant, `https://<tenant>.acryl.io/mcp`, and sign in with your DataHub account (OAuth, no tokens). On **DataHub Core**, point the client at your own server: `http://localhost:9002/mcp` after the [quickstart](#quick-start).

| Client                          | DataHub Cloud                                                                                           | DataHub Core (self-hosted)                                                                                           |
| ------------------------------- | ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Claude Code                     | `/plugin` → install DataHub Cloud                                                                       | `claude mcp add --transport http datahub http://localhost:9002/mcp`                                                  |
| Codex                           | `/plugins` → install DataHub Cloud                                                                      | `codex mcp add datahub --url http://localhost:9002/mcp`                                                              |
| Claude (web, desktop)           | Customize → Plugins → [DataHub Cloud](https://claude.com/plugins/datahub-cloud)                         | [Custom connector](https://docs.datahub.com/docs/features/feature-guides/mcp#connect-a-client) on a public HTTPS URL |
| ChatGPT                         | Plugins → [DataHub Cloud](https://chatgpt.com/plugins/plugin_asdk_app_6abd46e594a08191a68a2fe9e77a7c88) | Desktop app: Settings → Plugins → Add MCP server                                                                     |
| Gemini CLI                      | `gemini mcp add --transport http datahub https://<tenant>.acryl.io/mcp`                                 | `gemini mcp add --transport http datahub http://localhost:9002/mcp`                                                  |
| Cursor, VS Code, any MCP client | `https://<tenant>.acryl.io/mcp`                                                                         | `http://localhost:9002/mcp`                                                                                          |

Prefer guided workflows on top of the tools? Install [DataHub Skills](https://github.com/datahub-project/datahub-skills): `npx skills add datahub-project/datahub-skills`

## What your coding agent can do with DataHub

For Claude Code, Codex and Cursor working in a dbt, SQL or orchestration repo. Ask the way you normally would; the agent checks DataHub before it edits.

### Change a pipeline without breaking what's downstream

| You ask                                                   | What DataHub adds                                                                                                                                           |
| --------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| "Rename `order_total` to `gross_amount` in `fct_orders`." | Column-level lineage into BI, notebooks and reverse ETL, with owners. The agent finds readers outside the repo and keeps an alias instead of breaking them. |
| "Delete `stg_legacy_customers`, nothing references it."   | Query history shows who still reads it, so "no refs in git" isn't mistaken for "unused".                                                                    |
| "Make revenue net of refunds."                            | The agreed definition and the SQL downstream. The agent flags dashboards whose numbers would shift silently and proposes a new column.                      |
| "Add channel to `fct_revenue_daily`."                     | Real downstream queries that join or group on the current grain, so a grain change doesn't double-count.                                                    |

### Build new models on the right foundation

| You ask                                       | What DataHub adds                                                                                                                       |
| --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| "Build a daily active customers model."       | Certification, deprecation, freshness and usage on every candidate table. The agent builds on the governed one, not `customers_v2_old`. |
| "Add a customer lifetime value model."        | Finds the LTV model another team already maintains, so you reuse it instead of rebuilding.                                              |
| "Add monthly churn to the retention mart."    | Glossary definitions and docs, so the business rules land in the SQL the first time.                                                    |
| "Export customers with emails for marketing." | PII tags on upstream columns, so the agent applies your handling policy before the first commit.                                        |
| "Document what you just built."               | Writes the description, owners, glossary terms and domain back to DataHub.                                                              |

### Fix data that's late, missing or wrong

| You ask                                                  | What DataHub adds                                                                                        |
| -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| "Revenue on the dashboard is flat since yesterday. Why?" | Upstream lineage, quality checks and incidents point to the first broken asset and the owners to notify. |
| "Payments data is stale, fix it."                        | The runbook stored in DataHub, so the agent follows your recovery steps instead of improvising.          |

## What your chat assistant can do with DataHub

For Claude, ChatGPT and Gemini, for anyone who works with data, not only engineers.

| You ask                                                                  | What you get back                                                                                                           |
| ------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------- |
| "Which table should I use for churn, and why?"                           | One recommended table with the reason: certified, documented, most used. Not a list of six lookalikes.                      |
| "Is `revenue_metrics` up to date? Any known issues?"                     | Freshness, check results and open incidents, as a clear yes or no.                                                          |
| "Who owns the Revenue dashboard, and what feeds it?"                     | The owner and the upstream tables, across platforms.                                                                        |
| "What does `status = 99` mean in orders?"                                | The documented meaning, or how it's computed, read from the transformation SQL.                                             |
| "Why doesn't the finance dashboard match the board deck?"                | A side-by-side of the two definitions: source, filters, grain and refresh time.                                             |
| "Write a query for monthly active users by region."                      | SQL built from the real schema and the joins your analysts already use. Connect your warehouse too, and you get the number. |
| "Add this description to `customer_id` on every table. Try three first." | Bulk metadata edits, previewed before they're applied.                                                                      |

## Quick start

Run DataHub on your laptop and connect Claude Code in four commands. You need Docker (8 GB RAM) and Python 3.10+.

```sh
pip install acryl-datahub
datahub docker quickstart          # UI at http://localhost:9002 (datahub / datahub), MCP at /mcp
datahub docker ingest-sample-data  # optional: sample metadata to explore
claude mcp add --transport http datahub http://localhost:9002/mcp
```

Then ask Claude Code: "What's downstream of `fct_users_created`, and who owns it?"

The quickstart runs without authentication, so keep it on your own machine. For a shared deployment, see [Deploy on Kubernetes](https://docs.datahub.com/docs/deploy/kubernetes). No Docker? Try the [live demo](https://demo.datahub.com/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=quickstart-live-demo) or start a [DataHub Cloud trial](https://datahub.com/free-trial/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=quickstart-cloud-trial).

**Next:** [Ingest your own metadata](https://docs.datahub.com/docs/metadata-ingestion/cli-ingestion) · [All MCP clients and options](https://docs.datahub.com/docs/features/feature-guides/mcp) · [DataHub Skills](https://docs.datahub.com/docs/dev-guides/agent-context/skills)

## How it works

- **Ingest** metadata from warehouses, dbt, orchestrators, BI tools and docs with [150+ integrations](https://docs.datahub.com/integrations).
- **Connect** it into one graph: lineage down to the column, usage and real SQL, owners, glossary terms, runbooks, quality checks and incidents.
- **Serve** it to agents over MCP, or to your own code through GraphQL, REST and the Python SDK.

## DataHub Core or DataHub Cloud

|        | DataHub Core                                      | DataHub Cloud                                                                                                                                  |
| ------ | ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Run it | Self-hosted, Apache 2.0                           | Managed, SLA-backed                                                                                                                            |
| MCP    | Built in at `/mcp`                                | Built in, OAuth sign-in, plugins for Claude, ChatGPT and Codex                                                                                 |
| Adds   | Lineage, discovery, governance, 150+ integrations | Observability, AI-generated context, scoped MCP servers for domain agents                                                                      |
| Start  | [Quickstart](#quick-start)                        | [Free trial →](https://datahub.com/free-trial/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=core-vs-cloud-trial) |

[Compare in detail →](https://datahub.com/products/cloud-vs-core/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=core-vs-cloud-compare)

## Trusted in production

DataHub was born at LinkedIn and is now run in production by thousands of teams. Read [case studies and talks](docs/links.md), or [add your company to ADOPTERS.md](ADOPTERS.md).

## Ecosystem

- **[DataHub Skills](https://github.com/datahub-project/datahub-skills)**: agent workflows for search, lineage, enrichment, quality and building connectors.
- **[Analytics Agent](https://github.com/datahub-project/analytics-agent)**: an open-source agent grounded in your catalog that returns SQL, results and charts.
- **[DataHub Cloud AI plugins](https://github.com/datahub-project/datahub-cloud-ai-plugins)**: the source for the Claude, ChatGPT and Codex plugins.

[See the full ecosystem →](docs/ecosystem.md)

## Community

16,000+ community members and 750+ contributors. Join us on [Slack](https://datahub.com/slack/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=community-slack), watch the [Town Hall](https://datahub.com/community/datahub-town-halls/?utm_source=github&utm_medium=readme&utm_campaign=github_readme&utm_content=community-town-hall), or [open an issue](https://github.com/datahub-project/datahub/issues). To contribute, read [CONTRIBUTING.md](docs/CONTRIBUTING.md) and the [Developer's Guide](https://docs.datahub.com/docs/developers).

## License

Apache License 2.0. See [LICENSE](LICENSE).

Copyright 2015-2026 LinkedIn Corporation<br />
Copyright 2025-Present DataHub Project Contributors
