---
title: Open standards for context
slug: /standards
description: "Choose open formats for business knowledge, metrics, contracts, and agent instructions, and see how they fit together in DataHub."
---

# Open standards for context

This page is a living reference to open standards for capturing an organization's
business and logical context so agents can use it. It shows how to choose and combine them.

## What does context mean here?

Context is the information you need to interpret data and act on it correctly.
**Technical context** describes schemas, lineage, and data quality. It already has
mature standards, including OpenLineage for recording what a pipeline read and wrote.

This section focuses on **business and logical context**: what data means, how a metric
is defined, what a team decided, who reviewed a definition, what a dataset promises,
and how an agent should carry out a task. An agent needs these explanations alongside
the schema to choose the right table, calculation, or procedure.

Organizations are writing this knowledge down for agents, and open formats for it have
arrived quickly. In its July 2026 announcement, the Apache Ossie project described the
problem: “When a human analyst or an AI agent runs a query, they shouldn't have to guess
which definition is correct.” ([Apache Ossie announcement](https://ossie.apache.org/updates/ossie-enters-apache-incubator/))
Open Knowledge Format (OKF) records explanations and reviews. Open Data Contract
Standard (ODCS) includes AI instructions and verified statements in contracts. The catalog
below separates those content formats from the protocols and conventions that help
agents reach them.

## Which standard should I use for my job?

- **Explain a table, record a decision, or preserve a reviewed answer → OKF.** Keep the explanation, its sources, and its review history together.
- **Exchange metric definitions between tools → Apache Ossie.** The current spec is `0.3.0.dev0`, but dbt 1.12 and Snowflake accept `0.1.1` in different shapes.
  Choose the [version and shape your destination accepts](./apache-ossie.md#which-version-should-i-write).
  [dbt 1.12](./apache-ossie.md#how-does-it-differ-from-a-semantic-layer) can read Ossie files as input alongside its own semantic models.
- **State what a dataset promises → [ODCS](./odcs.md).** Describe its schema, quality rules, service expectations, and support.
- **Describe a data product → [Open Data Product Standard (ODPS)](https://github.com/bitol-io/open-data-product-standard).** Its ports describe how
  the product exposes its data and point at the contracts that define them.
- **Define a glossary or taxonomy → [SKOS on RDF](./rdf.md).** Use [OWL](https://www.w3.org/TR/owl2-overview/) for classes and logical rules,
  and [SHACL](https://www.w3.org/TR/shacl/) to validate a graph against explicit constraints.
- **Exchange descriptions between data catalogs → DCAT 3.** Describe the catalog entries other systems publish
  so an agent can find datasets, services, and their publishers.
- **Record pipeline inputs and outputs → OpenLineage.** Lineage tells an agent where data came from and what depends on it.
- **Teach an agent a recurring task → Agent Skills.** Package instructions with scripts and reference material it can load when needed.
- **Give coding agents project rules and starting points → AGENTS.md.** Include build and test commands and links to the relevant context.
- **Let an agent discover tools and retrieve context → Model Context Protocol (MCP).** Expose resources and tools through a server.
- **Help an agent find a site's useful documentation → llms.txt.** Publish a curated index of readable pages.

## Which standards exist?

Versions below identify the spec, rather than a tool or library release.

<!-- generated:catalog start -->

### What context is written in

| Standard                                                                                    | Context                                                             | Steward and stage                                                           | Version and status                                                                                                                                                    | Last checked |
| ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- | --------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| [Agent Skills](agent-skills.md)                                                             | Task instructions, scripts, and resources loaded when needed        | Agentic AI Foundation (AAIF), Linux Foundation                              | [Current text](https://github.com/agentskills/agentskills/commit/3f3bbec8133ce7fcde5aa9fc42556cd15cab8646) (2026-08-03): Unversioned; no release.                     | 2026-12-07   |
| [Apache Ossie](apache-ossie.md)                                                             | Semantic models, fields, joins, and metric definitions              | Apache Software Foundation; incubating                                      | [0.3.0.dev0](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md) (Since 2026-11-09): Development format, no release.  | 2026-12-07   |
| [Data Catalog Vocabulary (DCAT)](https://www.w3.org/TR/vocab-dcat-3/)                       | Catalog entries for datasets, services, data access, and publishers | W3C Dataset Exchange Working Group; Recommendation                          | [3](https://www.w3.org/TR/2024/REC-vocab-dcat-3-20240822/) (2024-08-22): W3C Recommendation.                                                                          | 2026-12-07   |
| [ODCS](odcs.md)                                                                             | Schema, quality, ownership, and service agreements for data         | Bitol, LF AI & Data Foundation; graduated                                   | [v3.2.0](https://github.com/bitol-io/open-data-contract-standard/tree/v3.2.0) (2026-09-08): Released.                                                                 | 2026-12-07   |
| [Open Data Product Standard (ODPS)](https://github.com/bitol-io/open-data-product-standard) | Data products and the ports that expose them                        | Bitol, LF AI & Data Foundation; graduated                                   | [1.1.0](https://github.com/bitol-io/open-data-product-standard/releases/tag/v1.1.0) (2026-09-08): Released.                                                           | 2026-12-08   |
| [Open Knowledge Format (OKF)](okf.md)                                                       | Explanations, decisions, sources, reviews, and freshness            | OKF contributors (Google Cloud origin); no foundation or written governance | [0.3](https://github.com/open-knowledge-format/open-knowledge-format/commit/527e81aff55992be21507e97004286789126f88c) (2026-11-18): Released, untagged.               | 2026-12-07   |
| [OpenLineage](https://openlineage.io/docs/spec/object-model)                                | Pipeline runs, the data they read and write, and its origins        | LF AI & Data Foundation; graduated                                          | [Spec 2-0-2](https://openlineage.io/spec/2-0-2/OpenLineage.json) (2023-07-26): Stable.                                                                                | 2026-12-07   |
| [RDF / SKOS / OWL / SHACL](rdf.md)                                                          | Linked facts, glossaries, logical rules, and checks on graphs       | W3C                                                                         | [RDF 1.1 Concepts](https://www.w3.org/TR/2014/REC-rdf11-concepts-20140225/) (2014-02-25): Recommendation; SKOS and OWL 2 are Recommendations. RDF 1.2 is in progress. | 2026-12-07   |

### How context reaches agents

| Standard                                                                                 | Context                                                                     | Steward and stage        | Version and status                                                                            | Last checked |
| ---------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- | ------------------------ | --------------------------------------------------------------------------------------------- | ------------ |
| [AGENTS.md](https://agents.md/)                                                          | Project guidance for coding agents, including build, test, and review rules | AAIF, Linux Foundation   | [Unversioned](https://agents.md/): Markdown convention.                                       | 2026-12-07   |
| [Model Context Protocol (MCP)](https://modelcontextprotocol.io/specification/2026-07-28) | Finding and calling tools, reading resources, and using prompts             | AAIF, Linux Foundation   | [2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28) (2026-07-28): Current. | 2026-12-07   |
| [llms.txt](https://llmstxt.org/)                                                         | A curated site index linking agents to readable documentation               | Jeremy Howard, Answer.AI | [2.1](https://llmstxt.org/) (2026-11-28): Proposal.                                           | 2026-12-07   |

<!-- generated:catalog end -->

AGENTS.md is a predictable entry point that also holds project instructions.

See [Agent Skills vs AGENTS.md vs MCP](./agent-skills-vs-agents-md-vs-mcp.md) to choose where project rules, reusable procedures, and runtime connections belong.

## How do these fit together?

One context repository can use several formats, with a distinct job for each file.
For example, an analytics team could keep this layout:

```text
analytics-context/
  AGENTS.md
  knowledge/
    index.md
    tables/orders.md
    decisions/revenue-policy.md
  models/sales.ossie.yaml
  contracts/orders.odcs.yaml
  glossary/business.ttl
  skills/review-contract/
    SKILL.md
    scripts/check.sh
```

The OKF root index declares `okf_version: "0.3"`. Its orders page explains what one row
means and links to the Ossie model, the ODCS contract, and the SKOS glossary in the Turtle
file. The decision page records why the team excludes cancelled orders from revenue.
OKF's source and review fields identify the evidence and the people who checked it.

The Ossie model defines the revenue calculation. The ODCS contract defines expectations
for the orders table. The glossary gives “completed order” a shared meaning. The skill
describes how to review a contract change, using the script for repeatable checks.

Publish the content to a catalog and expose search and retrieval through an MCP server.
Use AGENTS.md to point coding agents to the knowledge index, the relevant skill, and the
configured server. This layout is an example of composing standards, not a separate bundle specification.

## How should people and agents work with these standards?

Keep the source readable, make changes reviewable, and check the version your tools accept.

- **Keep context in plain files under version control.** OKF concepts and skills use Markdown; Ossie and ODCS use YAML or JSON; RDF has text formats such as Turtle.
  Review changes alongside the code they explain.
- **Declare the version you write and pin the spec you validate against.** Set OKF's `okf_version`, Ossie's `version`, and ODCS's `apiVersion`.
  Record a schema revision or spec commit in your repository or CI. OKF and Ossie have changed under one version label.
  MCP allows compatible edits to a Current revision. For unversioned formats, record the revision you followed.
- **Record who reviewed the current content and when it needs checking again.** OKF's `generated`, `verified`, and `stale_after` fields support this.
  In OKF, an edit after a review requires another check for that review to count toward trust.
- **Validate before publishing.** Use the [Ossie validator](./apache-ossie.md#tools-for-working-with-ossie-today) and [OKF reference validator](./okf.md#tools-for-working-with-okf-today).
  Check ODCS against its version's JSON Schema and RDF graphs against the relevant SHACL shapes.
  Then test the destination tool. Structural validity does not establish that a definition is correct.
- **Publish to a catalog so agents can find context and assess its sources.** Preserve provenance, review, and freshness metadata alongside the content.
  A searchable description without its review history leaves the agent with less evidence to judge it.
- **Link to definitions instead of copying them** so each calculation or promise has one home.

**For agents:** check a file's declared version and your tool's support before reading or
writing it. Prefer reviewed, fresh content. In OKF, `generated` records who produced the
content and when it last meaningfully changed. Compare review times with `generated.at`
and check `stale_after`. Follow links to the defining format before calculating a metric
or interpreting a contract. If evidence is stale or missing, say so
instead of treating a fluent explanation as a verified definition.

## Where these standards meet: DataHub's open metadata model

These standards have a documented place in DataHub's [metadata model](../modeling/metadata-model.md).

DCAT, AGENTS.md, and llms.txt have no DataHub integration documented here.

| Context      | Where it lands in DataHub                                                                                                                                                                      |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Apache Ossie | [Semantic Model, Semantic Model Dataset, and Metric](../features/feature-guides/ossie-compatibility.md). Load through an SDK mapping; direct Ossie YAML import and export are not implemented. |
| OKF          | [Documents with OKF properties](./okf.md#using-it-with-datahub), imported through the GitHub and GitLab document sources with `enable_okf: true`.                                              |
| ODCS         | [Logical datasets, data contracts, and assertions](https://docs.datahub.com/docs/generated/ingestion/sources/odcs). Quality assertions attach to the logical dataset.                          |
| RDF / SKOS   | [Glossary terms, glossary nodes, and term relationships](https://docs.datahub.com/docs/generated/ingestion/sources/rdf). SKOS concepts become glossary terms.                                  |
| OpenLineage  | [Lineage from job and dataset events](../lineage/openlineage.md), accepted through DataHub's OpenLineage endpoint.                                                                             |
| Agent Skills | [Agent registry skills](../api/tutorials/agent-registry.md#register-a-skill), registered with instructions and a source repository path.                                                       |
| MCP          | [DataHub's MCP server](../features/feature-guides/mcp.md), which exposes catalog search, metadata, documents, and lineage to agents.                                                           |

DataHub connects four kinds of context through its entities, aspects, and relationships:

- **Technical:** schemas describe table fields, and lineage records their sources and dependencies.
- **Logical:** [Semantic Models and Metrics](../features/feature-guides/metrics-and-semantic-models.md)
  capture joins and calculations such as revenue.
- **Business:** glossary terms define concepts such as “completed order”, documents explain decisions, and ownership identifies the responsible team.
- **Operational:** [assertions](../assertions/open-assertions-spec.md) check data expectations,
  [incidents](../incidents/incidents.md) record problems, and
  [usage statistics](../modeling/metadata-model.md#2-timeseries-aspects) show how people use assets.

The [metadata standards guide](../metadata-standards.md) explains other mappings.
A place in the model does not by itself mean a file can be imported unchanged.

DataHub uses the [Apache 2.0 license](https://github.com/datahub-project/datahub/blob/master/LICENSE).
Anyone can propose changes by pull request or through the [RFC process](../rfc.md),
and DataHub's core team reviews and merges them.

## Keeping this page current

The catalog is regenerated from version files and a catalog file, and each row shows
when it was last checked.

To suggest another standard, open a pull request adding an entry as described in the
[standards maintenance guide](https://github.com/datahub-project/datahub/blob/master/docs-website/standards/README.md#adding-a-catalog-entry).
