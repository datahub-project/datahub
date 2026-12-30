---
description: "Capture organizational tribal knowledge in DataHub with Context Documents — runbooks, FAQs, decision logs, and process guides."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Context Documents

<FeatureAvailability/>

**Context Documents** hold the knowledge your people and AI agents need but can't get from table schemas alone: what a metric means, which tables to trust, how to request access, and what to watch out for.

Agents find them by asking questions in plain language. A good context document reads like a map for answering a specific question: "To calculate net revenue retention, start with these tables, join them like this, and exclude trial accounts." They work just as well for governance and process: "Here's how to get access to customer PII, and who approves it."

Think of them like skills for your data agents: small pieces of know-how that an agent pulls in only when a question needs them.

Context Documents come from two places:

- **People** write them in DataHub, or import them from Notion, Confluence, GitHub, GitLab, or SharePoint.
- **[Context Generation](./context-generation.md)** (DataHub Cloud) writes them from your analytics exhaust: the queries analysts run, plus BI and semantic models. Each one is a map for a business question your team answers again and again.

Once **published**, documents are visible to your team, to [Ask DataHub](../ask-datahub.md), and to any agent connected through the [MCP server](../mcp.md). Assign them to a [domain](../../../domains.md) to limit them to that domain's agents.

<p align="center">
  <img width="90%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-document-profile-1.png"/>
</p>

## Highlights

Context Documents are first-class citizens in DataHub. You can:

- **Classify by type** — Runbook, FAQ, Policy, Decision Log, and more
- **Organize with metadata** — Domains, Tags, Glossary Terms, Owners, and Structured Properties
- **Link related assets** — Connect to the tables, dashboards, charts, metrics, semantic models, domains, data products, and glossary terms they describe. Agents see related documents whenever they look up those assets.
- **Control visibility** — Publish to share with your organization and AI agents, or keep as draft
- **Track version history** — See changes over time and restore previous versions
- **Import from external sources** — Bring in docs from Notion, Confluence, GitHub, GitLab, or SharePoint
- **Generate from real usage** — On DataHub Cloud, [Context Generation](./context-generation.md) writes documents from query history and BI definitions

## Creating a Document

Create documents from the **Documents** section in the left navigation.

1. Click **+ New** to create a new document.
2. Choose a **parent document** (optional) to nest it in your hierarchy.
3. Enter a title and write your content using the rich text editor.
4. Add metadata (Type, Owner, Tags, Domain) as needed.

To add a diagram, write a [Mermaid](https://mermaid.js.org/) code block: a fenced code block whose language is `mermaid`. DataHub draws the diagram when you view the document. While you edit, a preview of the diagram shows under the code block and updates as you type. If the diagram has a syntax error, the document shows the code instead, and the editor fades the last preview until you fix it.

````markdown
```mermaid
graph LR
    orders --> daily_revenue --> revenue_dashboard
```
````

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-document-new.png"/>
</p>

You can also keep documents as Markdown files in a git repository, review each change in a pull request, and publish them to DataHub on merge, with [Context as Code (ctx)](./context-as-code.md). Documents published that way are edited in git: the next deploy replaces changes made to them in DataHub.

## Guardrails for Specific Tables

Some knowledge belongs to one table: "amounts are in cents", "always filter out `is_test`", "this is a daily snapshot, so never sum across days." Put it in a document and relate the document to the table.

- From the document, add the table under **Related Assets**.
- Or, from the table's page, use **Add related link or context**.

Related documents travel with the asset. When an agent looks up the table, it gets the guardrails along with the schema, without having to know to search for them. The same works for dashboards, metrics, semantic models, domains, data products, and glossary terms.

## Importing Documents

From **Documents**, click **Import**, choose a source, and configure the connection. DataHub creates a managed ingestion source you can run once or on a schedule. Managing imports requires the same privilege as other Data Sources.

By default, all sources create **Native** (editable) documents in DataHub. Switch **Document import mode** to **External** in the data source configuration if you want read-only documents that stay linked to the source system.

| Source         | Direction                               | Notes                                                                                    | Guide                                            |
| -------------- | --------------------------------------- | ---------------------------------------------------------------------------------------- | ------------------------------------------------ |
| **Notion**     | One-way (Notion → DataHub)              | Native by default; optionally External (read-only). No sync-back.                        | [Import from Notion](./import-notion.md)         |
| **Confluence** | One-way (Confluence → DataHub)          | Native by default; optionally External (read-only). No sync-back.                        | [Import from Confluence](./import-confluence.md) |
| **GitHub**     | Import; sync-back on DataHub Cloud only | Native by default; optionally External (read-only). Sync-back is **DataHub Cloud only**. | [Import from GitHub](./import-github.md)         |
| **GitLab**     | One-way (GitLab → DataHub)              | Native by default; optionally External (read-only). No sync-back.                        | [Import from GitLab](./import-gitlab.md)         |
| **SharePoint** | One-way (SharePoint → DataHub)          | External (read-only) only. No sync-back.                                                 | [Import from SharePoint](./import-sharepoint.md) |

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-document-import.png"/>
</p>

_Screenshot: Import Documents source picker (Notion, Confluence, GitHub)._

You can also choose **Upload files** to import Markdown, Word, HTML, text, or CSV files directly.

Track runs and schedules on the **Data Sources** / **Ingestion** page.

## Publishing a Document

Documents can be in **Draft** or **Published** states. Draft documents are only visible to you - the owner. Published documents are visible to everyone else.

Toggle **Published** in the document header to publish or unpublish your documents.

<p align="center">
  <img width="50%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-document-publish.png"/>
</p>

:::info Context Documents are created in **Published** state by default.
:::

## Moving a Document

Reorganize your document hierarchy at any time.

1. Open the document or use the context menu in the directory tree.
2. Select **Move**.
3. Choose a new parent (or move to top-level).

## Searching for Documents

Find documents using DataHub's primary search bar alongside your data assets, and within the **Documents** tab accessible from the left navigation bar.

## Document History

Track changes, view previous versions, and restore document contents by visiting the document history timeline.

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-document-history-log.png"/>
</p>

Change types include:

- Document is created
- Document title is changed
- Document contents are changed
- Document is published or unpublished
- Related assets are updated

## Context Documents in Ask DataHub

When you ask a question in [Ask DataHub](../ask-datahub.md), the AI searches your published documents alongside your metadata graph. If relevant context is found, Ask DataHub cites the document in its response. Documents are ranked by how well they match the question, how often they're used, and how recently they were updated, so well-used, up-to-date documents surface first. The same ranking applies when external agents search through the [MCP server](../mcp.md).

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-document-chat.png"/>
</p>

_Note: Ask DataHub is available in DataHub Cloud only._

## Who Can Create, Edit, and Delete Documents

| Role   | Create | Edit and move | Delete                  |
| ------ | ------ | ------------- | ----------------------- |
| Admin  | Yes    | Yes           | Yes                     |
| Editor | Yes    | Yes           | Only documents they own |
| Reader | No     | No            | No                      |

Owners of a document can also edit, move, and delete it, whatever their role.

To change this, edit your [policies](../../../authorization/policies.md#documents).

## Programmatic Access

Context Documents are accessible via:

- **Python SDK**: Create, update, and retrieve documents programmatically. See the [Documents API tutorial](../../../api/tutorials/documents.md).
- **MCP Server**: Expose documents to AI agents and external tools. See the [DataHub MCP Server](../mcp.md).

## Related Guides

- [Build a Data Agent](../../../managed-datahub/build-a-data-agent/overview.md), a guide to using Context Documents with AI agents
- [Notion ingestion source](../../../generated/ingestion/sources/notion.md)
- [Confluence ingestion source](../../../generated/ingestion/sources/confluence.md)
- [GitHub Documents ingestion source](../../../generated/ingestion/sources/github.md)
- [GitLab Documents ingestion source](../../../generated/ingestion/sources/gitlab.md)
- [SharePoint ingestion source](../../../generated/ingestion/sources/sharepoint.md)
