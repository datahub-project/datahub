---
title: Context
description: "Write down what your team knows about its data, check that it is right, and make it available to people and AI agents."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Context

<FeatureAvailability selfHostedPartial />

Context is what people and AI agents need to know to use your data correctly: what a metric means, which of several similar tables to trust, how tables join, and which rows to leave out. This section covers how to write that knowledge down in DataHub, check that it is right, and give it to the agents that answer your team's questions.

## Where to start

- **To build an agent that answers business questions from your data,** follow [Build a Data Agent](../../../managed-datahub/build-a-data-agent/overview.md). It takes you through most of the DataHub Cloud features below, step by step. _DataHub Cloud only._
- **To write down what your team knows,** start with [Context Documents](./context-documents.md).
- **To keep context in git and review changes in pull requests,** follow the [Context as Code quickstart](./context-as-code-quickstart.md). It takes about fifteen minutes once open-source DataHub is running on your laptop.

## Write and collect context

- **[Context Documents](./context-documents.md)** hold what table schemas can't tell you, such as how to calculate a metric, which tables answer a question, or how to request access. Write them in DataHub, or import them from Notion, Confluence, GitHub, or GitLab.
- **[Context as Code (ctx)](./context-as-code.md)** keeps context as Markdown files in a git repository. Changes are checked and reviewed in pull requests, and published to DataHub when they merge. With an eval harness, which DataHub Cloud provides, each change is also tested against your evals. Works with open-source DataHub and DataHub Cloud. _Public Beta._
- **[Context Generation](./context-generation.md)** turns your warehouse query history, BI tools, and semantic models into draft context documents for the questions your team answers again and again. It needs warehouse query history to work from. _DataHub Cloud, Context add-on. Public Beta._
- **[Ontology](../ontology/overview.md)** adds typed relationships to DataHub's metadata graph. Use built-in ones between [Business Glossary](../../../glossary/business-glossary.md) terms, such as _is a_ and _synonym of_, and define your own, such as _governed by_ or _derived from_, between glossary terms and any other entity in DataHub. People and agents can then follow and query how your business concepts and data assets relate. _DataHub Cloud only. Private Beta._

## Check that context is right

- **[Context Evals](./context-evals.md)** pair real business questions with the answers an expert would give. DataHub runs them on a schedule and shows how many an agent answers correctly. Define them before you add context, so you can measure each change. _DataHub Cloud, Context add-on._
- **[Reviewing Context Changes](./context-review.md)** sends each proposed change to the owners of the context involved. They can run your evals against it and approve it before agents use it. _DataHub Cloud, Context add-on. Public Beta._
- **[Certification](./certification.md)** marks the tables, dashboards, and documents your team trusts, so people and agents know which source to rely on. _DataHub Cloud, Context add-on. Public Beta._
- **[Context Feedback](./context-feedback.md)** collects the gaps agents run into, such as a missing definition or two definitions that disagree, so your team can fix each one and add an eval for it. _DataHub Cloud, Context add-on. Public Beta._

## Give context to agents

- **[Custom Agents](../agents.md)** are agents you set up in DataHub with their own instructions, tools, and scope, for example one for each domain. Use them in Ask DataHub, call them from your own agents, or schedule tasks that keep your context up to date. _DataHub Cloud, Context add-on._
- **[Scoped MCP Servers](../scoped-mcp-servers.md)** give an agent its own MCP server URL that exposes only the tools and data assets it needs. Platform admins create them. _DataHub Cloud, Context add-on._

Any agent can reach DataHub's context through the [MCP server](../mcp.md). For setup guides for specific agent platforms, see the [Agent Context Kit](../../../dev-guides/agent-context/agent-context.md).

## Reference

- **[Open Standards](../../../standards/overview.md)** describes open formats for business context, such as knowledge pages, metric definitions, data contracts, glossaries, and agent instructions, and helps you choose between them.

## DataHub Core and DataHub Cloud

Context Documents, Context as Code, and the MCP server work with DataHub Core, the open-source edition. Features marked _Context add-on_ need DataHub Cloud with the **Context** add-on. For details, see [Can we use this with DataHub Core?](../../../managed-datahub/build-a-data-agent/faq.md#can-we-use-this-with-datahub-core) and [What's included in the Context add-on?](../../../managed-datahub/build-a-data-agent/faq.md#whats-included-in-the-context-add-on)
