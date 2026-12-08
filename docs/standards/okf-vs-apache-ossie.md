---
title: OKF vs Apache Ossie
description: "Use OKF for explanations, sources, and reviews, and Apache Ossie for metric expressions and semantic models. See one metric in both formats and how to link them."
---

# OKF vs Apache Ossie

Open Knowledge Format (OKF) holds knowledge people and agents read: what a metric means, when to use it, caveats, decisions, and runbooks, in Markdown pages with YAML frontmatter ([OKF scope](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#1-motivation)). Use Apache Ossie, a format incubating at the Apache Software Foundation for exchanging semantic models between BI and modeling tools, for the definitions tools compute from; use both when a metric needs a calculation and a reviewed explanation ([Apache incubation](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/DISCLAIMER), [Ossie specification](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md)).

## What differs?

Both can carry descriptions. Their main jobs and file structures differ:

| Question                          | OKF                                                                                                                                                                                                                                   | Apache Ossie                                                                                                                                                                                                                                                         |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Purpose                           | Share knowledge, provenance, reviews, and freshness ([scope](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#1-motivation)).                                     | Exchange semantic model definitions between tools ([scope](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#goals)).                                                                                                  |
| What a file holds                 | One concept's explanation and metadata, with separate index and history files ([structure](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#3-bundle-structure)). | One model containing datasets, fields, relationships, and metrics ([model](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#semantic-model)).                                                                         |
| File format                       | Markdown with YAML frontmatter ([concept documents](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#4-concept-documents)).                                       | YAML or JSON ([document structure](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#semantic-model)).                                                                                                                 |
| Current version, status, and date | **0.3**, final text on **November 18, 2026** ([finalization](https://github.com/open-knowledge-format/open-knowledge-format/commit/f097ae8ef309be3fafbe5cd2db21f135ac2d6bd1)).                                                        | **0.3.0.dev0**, development label since **November 9, 2026**; mutable, with no Apache release yet ([history](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md), [downloads](https://ossie.apache.org/downloads/)). |
| Who reads it today                | People, agents such as `okf-consume`, and bundle-reading tools ([consumer skill](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/skills/okf-consume/SKILL.md)).          | Validators and semantic tooling. dbt 1.12 imports **0.1.0 or 0.1.1**, and Snowflake **0.1.1**, in different shapes ([tool shapes](./apache-ossie.md#which-version-should-i-write)).                                                                                  |

## Who maintains them?

- **OKF:** Open Knowledge Format project contributors; spec proposals start with an issue and submissions require review ([contributing](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/CONTRIBUTING.md)). The spec and code use [Apache 2.0](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/LICENSE.md); a bundle can declare its own [content license](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#81-bundle-metadata).
- **Apache Ossie:** undergoing incubation at the Apache Software Foundation, sponsored by the Incubator PMC ([project status](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/DISCLAIMER)); spec and code use [Apache 2.0](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/LICENSE).

## When should I use which?

- **Do I need both?** Ossie's `description` and `ai_context` may be enough for a short explanation or synonyms. Add an OKF page when you need sources, reviews, or freshness metadata.
- **Exchange a metric calculation or model between tools:** use Ossie, in the version and shape your destination accepts.
- **Explain what “active” means, record a decision, or write a runbook:** use an OKF concept.
- **Give an agent the calculation and the reasons behind it:** use both, with links between the definition and explanation.

These choices follow [OKF's knowledge scope](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#1-motivation) and [Ossie's metric and AI context fields](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#metrics).

## The same metric in both formats

Suppose your product activity table has a `user_id` and an `occurred_at` timestamp already normalized to UTC. Define monthly active users as distinct, non-null users with any recorded product event in a calendar month. The URLs below illustrate a team's publishing convention.

### Ossie: the calculation

Save this as `product.ossie.yaml`. **For dbt 1.12 or Snowflake, write the destination's shape instead:** dbt accepts Ossie documents at **0.1.0 or 0.1.1**, with models wrapped in a `semantic_model` list; Snowflake accepts **0.1.1**, with the model at the root. See the [destination shapes](./apache-ossie.md#which-version-should-i-write).

This example uses the current-spec shape recommended for tools targeting **0.3.0.dev0**, with the [schema revision pinned on the Ossie page](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json).

```yaml
version: "0.3.0.dev0"
name: product
datasets:
  - name: activity
    source: analytics.public.product_activity
    fields:
      - name: user_id
        expression:
          sql: user_id
      - name: activity_month
        expression:
          sql: DATE_TRUNC('month', occurred_at)
        dimension:
          is_time: true
metrics:
  - name: monthly_active_users
    description: Distinct users with a product event, grouped by activity_month.
    expression:
      sql: COUNT(DISTINCT activity.user_id)
    ai_context:
      instructions: >-
        Group by activity.activity_month for calendar-month results.
        Read https://example.org/analytics/knowledge/monthly-active-users.md
        for usage and caveats.
```

`source` selects the table. `activity_month` supplies the grouping dimension, and the metric expression counts distinct users. A consuming query must group by that month to produce monthly results; the metric's name does not impose the grouping. `DATE_TRUNC` and `COUNT(DISTINCT ...)` belong to [the SQL expressions Ossie supports across tools](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/expression_language.md), with query grouping described in its [rules for combining and grouping data](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/relational_semantics.md).

### OKF: the explanation

Create a bundle with these two files. The root index declares **0.3** and lists the concept, following [OKF's index rules](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#8-index-files).

`index.md`:

```markdown
---
okf_version: "0.3"
---

# Metrics

- [Monthly active users](monthly-active-users.md) - Distinct users with a product event in a UTC calendar month.
```

`monthly-active-users.md`:

```markdown
---
type: Metric
description: Distinct users with a product event in a UTC calendar month.
sources:
  - id: metric-definition
    resource: https://example.org/analytics/models/product.ossie.yaml
    title: Product semantic model
generated:
  by: docs-agent/1.0
  at: "2026-12-07T09:00:00Z"
verified:
  - by: "human:analytics-reviewer"
    at: "2026-12-07T11:00:00Z"
stale_after: "2027-01-07T00:00:00Z"
---

# Monthly active users

Use the `monthly_active_users` metric in model `product`, grouped by
`activity.activity_month`. A user is active after any recorded product event.
The model counts each non-null user once per UTC calendar month.[^metric-definition]

Use this for calendar-month adoption reporting. Do not use it for rolling
30-day activity. Missing user IDs contribute nothing; bots count if they
appear in the source. Do not add monthly counts to get a quarterly user count.

[^metric-definition]: Product model, metric monthly_active_users.
```

`type: Metric` classifies the concept; it does not create an executable metric. `sources` records evidence, with the footnote label matching `sources[].id`. `generated`, `verified`, and `stale_after` record authorship, review, and a review deadline ([concept and provenance fields](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#5-provenance-trust-and-lifecycle)). The identities and review events here are sample metadata.

## How do I use them together?

Keep the calculation in Ossie and explain its use in OKF. The two specifications provide general references, without defining a shared OKF-to-Ossie metric binding:

- **OKF → Ossie:** `sources[].resource` points to the model file in this example, while the body names the model and metric. OKF also permits a Markdown link or a `resource` URI identifying the underlying asset ([frontmatter](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#41-frontmatter), [links and paths](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#6-links-and-paths)).
- **Ossie → OKF:** the metric's `ai_context.instructions` contains the explanation's URL. Ossie defines `ai_context` as a string or object and recommends `instructions`, `synonyms`, and `examples`; it does not define an OKF-specific reference field ([AI context structure](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#ai-context-structure)).

**The URL and model/metric name agreement is a convention you maintain.** Neither spec defines automatic resolution of that pair into a metric. Update the explanation and obtain a fresh review when the definition changes; in OKF, a review older than `generated.at` no longer counts toward current trust ([review rules](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#53-trust-tiers)).

Consider reviewing both files in the same pull request and adding a CI check that the metric name in the OKF page exists in the Ossie model.

## Common confusions

- **“OKF's `type: Metric` replaces an Ossie metric.”** OKF's type names are free-form classifications. Ossie's metric has a required `name` and `expression` ([OKF types](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#41-frontmatter), [Ossie metrics](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#metrics)).
- **“Ossie cannot hold explanations.”** It has `description` and `ai_context`; OKF adds a knowledge-document format with source, review, and freshness conventions ([Ossie context](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#ai-context-structure), [OKF metadata](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#5-provenance-trust-and-lifecycle)).
- **“Either format runs the metric for me.”** Ossie exchanges definitions for consuming tools. OKF can record a computation, what runs it, and who or what checks its result, but it does not prescribe a runtime ([Ossie layers](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec_layers.md), [OKF computations](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#10-attested-computations)).

## Using them with DataHub

DataHub's GitHub and GitLab document sources import OKF concepts with `enable_okf: true`; see [OKF with DataHub](./okf.md#using-it-with-datahub). Its semantic model and metric entities can represent Ossie definitions through an SDK mapping; direct Ossie YAML import and export are not implemented. See [Ossie with DataHub](./apache-ossie.md#using-it-with-datahub) and the [compatibility guide](../features/feature-guides/ossie-compatibility.md#map-your-model-to-datahub).

## Versions at a glance

Use **OKF 0.3** for a new bundle. For Ossie, use **0.3.0.dev0** only when targeting the current development spec and pin the schema revision; dbt 1.12 imports **0.1.0 or 0.1.1**, and Snowflake **0.1.1**, in different shapes, so choose the destination's shape. See [OKF version guidance](./okf.md#which-version-should-i-use-and-how-do-i-migrate) and [Ossie version guidance](./apache-ossie.md#which-version-should-i-write) for the histories and migration details.

Last checked against the linked specifications and tool documentation: **December 7, 2026**.
