---
title: Context Evals
description: "Measure whether AI agents can answer your real business questions using DataHub context, and catch regressions before your users do."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Context Evals

<FeatureAvailability saasOnly />

:::info Context add-on
Context Evals are part of the DataHub Cloud **Context** add-on.
:::

Context Evals measure whether an agent can answer your real business questions correctly using the context in DataHub. Each eval pairs a question with the answer an expert would give. DataHub runs your evals on a schedule, and an AI judge scores every response. When an eval fails, it usually points to a gap in your context: fix the gap, and the next run passes.

We recommend defining evals before you add any context, so every change can be measured against them. See [Step 1: Define evals](../../../managed-datahub/build-a-data-agent/define-evals.md) in the Build a Data Agent guide.

## How evals work

1. Each eval has a **question**, such as "What was net revenue retention last quarter?", an **expected answer** (usually SQL), and optional rules, such as tables a correct answer must or must not use.
2. An agent answers the question using your DataHub context, just as it would for a user.
3. An AI judge compares the response with the expected answer. For SQL, it checks whether the queries are equivalent, rather than identical.
4. Results roll up into a pass rate, with the reasoning behind each verdict, so you can see what context was missing.

An eval's agent can also use [AI plugins](#using-plugins-in-evals), such as your data warehouse, so it can run its query and be judged on the answer it produces from real data.

By default, a built-in DataHub agent answers your evals. Evals attached to a [custom agent](../agents.md) run against that agent instead.

<p align="center">
  <img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-evals-list.png"/>
</p>

_Screenshot: tracking eval results in Validation > Evals._

## Creating evals

Evals live under **Validation > Evals**. You can create them in four ways:

- **Write them yourself** from the questions your team actually asks. This is the best way to start, with 20 to 50 questions written or reviewed by a data expert.
- **Generate them** from your published context documents. DataHub drafts questions and expected answers, and an admin reviews each one before it's added.
- **Define them in code,** in YAML, and manage them from CI with the [evals CLI](../../../cli-commands/evals.md).
- **Keep them in git** next to the context they test, with [Context as Code (ctx)](./context-as-code.md). On each pull request that changes context, it runs the evals the change could affect, with and without the change, before the change merges. See [Testing Your Context](./context-as-code-testing.md).

Evals for a custom agent can also be added from that agent's **Evals** tab.

## Using plugins in evals

_Available in DataHub Cloud v2.5.0 and later._

Without plugins, an agent answering an eval can only use DataHub context, so the most it can produce for an analytics question is SQL, and the judge validates that SQL. Give the eval an [AI plugin](../ask-datahub-plugins/overview.md) for your warehouse, such as Snowflake, Databricks, or BigQuery, and the agent can run its query and answer with the result, the same way it would for a user. That lets you write full data evals:

- **Check the answer, not only the query.** Ask "What was net revenue retention last quarter?" and evaluate the figure the agent reports, along with the SQL behind it.
- **Catch errors that SQL comparison misses.** A query can look equivalent to the expected one and still fail to run, or return nothing.
- **Evaluate multi-tool workflows.** Any plugin can take part, so an eval can cover a question that needs dbt Cloud job history or a knowledge base search as well as DataHub context.

### Choose an eval's plugins

When you create or edit an eval, use the **Plugins** field to choose which plugins its agent may use:

- **All agent plugins**: the plugins listed under the field, plus any the agent allows later.
- **Only selected plugins**: just the plugins you pick, such as your warehouse plugin.

<p align="center">
  <img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/context/context-eval-plugins.png" alt="Plugins field on the eval form, with the All agent plugins and Only selected plugins options"/>
</p>

_Screenshot: selecting the plugins an eval can use._

### Which plugins a run can use

Eval runs are unattended: there is no signed-in user to authenticate as. So a scheduled or on-demand run uses only plugins that are:

- **Enabled** under **Settings > AI > Plugins**, and
- Configured with a **Shared API Key**, or with no authentication.

Plugins that rely on a User API Key or User OAuth are skipped. Runs can also call only a plugin's **read-only tools**, so an eval can query a warehouse but never write to it.

**Simulate eval run**, on the eval form, is different: it runs as you. A simulation uses only the plugins that the eval's agent allows and that you have switched on in **Settings > My AI Settings**, including ones you've connected with your own credentials.

:::tip Use a dedicated read-only service account
To run data evals against a warehouse, set up its plugin with a shared key for a service account that can read only the data your evals need. Queries that evals run consume warehouse compute as well as AI Credits.
:::

## Running evals and reviewing results

Run evals on demand, or turn on daily runs so a change that breaks an answer shows up the next morning. You can also run evals against a proposed change before it's published. See [Reviewing Context Changes](./context-review.md).

When an eval fails, open it to compare the agent's answer with the expected one, and read the judge's reasoning. Most failures trace back to missing or unclear context, such as an undocumented metric or two documents that disagree. Occasionally the eval itself is too strict, for example requiring one table when several are valid; in that case, update the eval.

If your agent runs outside DataHub, your own test harness can report its answers to DataHub for grading, so every agent is measured the same way.

## API access

You can also manage evals programmatically with the [DataHub GraphQL API](../../../api/graphql/overview.md), including creating, updating, and running evals and reading their results.

## FAQ

**Do evals use AI Credits?**
Yes. Each run consumes AI Credits, because an agent answers the question and an AI judge grades it. Keep your suite focused on the questions that matter most.

**We already have an evals platform. Why use DataHub evals?**
DataHub evals focus on one question: can an agent find and use the right context in DataHub? They complement end-to-end agent evals in tools such as Langfuse or LangSmith.

**Who can create and run evals?**
Anyone with the **Manage Evals** privilege, which Admins and Editors have by default.

## Related

- [Build a Data Agent: Define evals](../../../managed-datahub/build-a-data-agent/define-evals.md)
- [Evals CLI reference](../../../cli-commands/evals.md)
- [Context Feedback](./context-feedback.md)
- [Ask DataHub Plugins](../ask-datahub-plugins/overview.md)
