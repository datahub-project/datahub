---
title: What is OKF (Open Knowledge Format)?
description: "OKF (Open Knowledge Format) is an open format for knowledge about data: Markdown with YAML frontmatter, now at 0.3. An example, review rules, and DataHub import."
---

# What is OKF (Open Knowledge Format)?

Open Knowledge Format (OKF) is an open format for knowledge about data and systems: Markdown files with YAML frontmatter (metadata at the top of each file) that people and agents can both read. The current version is **0.3**, final on **November 18, 2026**. The [Open Knowledge Format project](https://github.com/open-knowledge-format/open-knowledge-format) maintains the [specification](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md) on GitHub, and Google Cloud's Knowledge Catalog team started the format ([origin](https://cloud.google.com/blog/products/data-analytics/how-the-open-knowledge-format-can-improve-data-sharing)).

Use OKF to share explanations, their sources, and review history between people and agents. It is distinct from the [Open Knowledge Foundation](https://okfn.org/).

## What does an OKF bundle look like?

A bundle is a directory of Markdown files. This 0.3 example describes an orders table, with source and review metadata ([concept fields](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L151-L168)).

<!-- generated:minimal start -->

```text
bundle/
  index.md
  orders.md
```

`index.md`:

```markdown
---
okf_version: "0.3"
---

# Concepts

- [Orders](orders.md) - One row per completed order.
```

`orders.md`:

```markdown
---
type: Table
description: One row per completed order.
sources:
  - id: order-contract
    resource: https://example.com/contracts/orders
    title: Orders data contract
generated:
  by: docs-agent/1.0
  at: "2026-12-07T09:00:00Z"
verified:
  - by: "human:jane.doe"
    at: "2026-12-07T11:00:00Z"
stale_after: "2027-01-07T00:00:00Z"
---

# Orders

`order_id` is unique. Cancelled orders are excluded.[^order-contract]

[^order-contract]: Orders data contract.
```

<!-- generated:minimal end -->

- Declare `okf_version` in the root `index.md` and link to the concepts there. The spec recommends `okf_version` (producers SHOULD declare it) rather than requiring it; it tells readers which version's rules apply.
- `orders.md` is a concept because it has `type`. Only `type` is required; the other fields add context.
- `description` explains what each row represents. The body cites `sources` by matching the footnote label to its `id`.
- `generated` records the authoring tool and meaningful edit time; `verified` records the human review. `stale_after` sets the next review deadline.

**`type` is free-form: OKF has no fixed taxonomy.** The spec uses `BigQuery Table`, `BigQuery Dataset`, `API Endpoint`, `Metric`, `Playbook`, `Reference`, and `Attested Computation`; choose a name that helps your tools route and display the concept ([type definitions](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L151-L157)).

## How do trust, review, and freshness work?

A review counts toward trust when its `at` is equal to or later than `generated.at`, or when `generated` is absent. An edit after a review makes that review historical: obtain another check for the new content ([trust rules](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L299-L335)).

Use these actor identities in `generated.by`, `verified[].by`, and `sources[].author`. For `human:<id>`, `<id>` is yours to choose, for example `human:jane.doe` ([actor convention](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L423-L436)):

| Actor                   | Meaning                         | When used in a current verification                                                                                                                                                                                 |
| ----------------------- | ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `human:<id>`            | A person                        | Human-reviewed.                                                                                                                                                                                                     |
| `process:nightly-check` | Automated process               | Machine-confirmed.                                                                                                                                                                                                  |
| `docs-agent/1.0`        | Tool, as `<producer>/<version>` | Machine-confirmed.                                                                                                                                                                                                  |
| `team:analytics`        | Group of people                 | Machine-confirmed: a team name does not identify the person who checked ([actor rules](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L436)). |

Keep `verified` as a list and append each new event, including machine checks:

```yaml
verified:
  - by: "process:nightly-check"
    at: "2026-12-07T12:00:00Z"
```

Without any current review the concept is **unverified**. A self-check, where a producer verifies its own output, is not independent review.

Update `generated.at` for meaningful edits, not formatting or link repairs. `stale_after` means the knowledge needs checking again; omit it when you have no review deadline ([freshness](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L358-L369)).

An [attested computation](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L504-L528) lets a consumer check that a value came from running an approved calculation.

## Is it only for Google Cloud, and what does it replace?

OKF works without a cloud platform, catalog, or serving infrastructure. It packages knowledge for existing tools ([scope and non-goals](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L5-L44)).

For one metric expressed as a calculation and an explanation, see [OKF vs Apache Ossie](./okf-vs-apache-ossie.md).

| Alongside OKF                                                                          | How they fit together                                            |
| -------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| Catalog                                                                                | Discovers assets; OKF carries explanations and reviews.          |
| Retrieval-augmented generation (RAG)                                                   | Retrieves context for a model; a bundle can supply that context. |
| llms.txt                                                                               | Points to site content; OKF organizes the knowledge itself.      |
| AGENTS.md                                                                              | Gives agents instructions; can sit alongside concepts.           |
| [Apache Ossie](./apache-ossie.md)                                                      | Defines semantic models and metrics; concepts can link to them.  |
| [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard) | Defines contracts; concepts can explain and link to them.        |

## Common mistakes

- **Using wiki links or a tag string.** Link concepts with a standard Markdown link to the concept's file, such as `customers.md`, not `[[Customers]]`. Write tags as a YAML list, `tags: [finance, revenue]`, not `tags: finance, revenue` ([links](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L398), [lists](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L678-L679)).
- **Putting concept metadata in reserved files.** Use a separate concept file; `index.md` and `log.md` never become concepts. Other 0.3 Markdown files without `type` remain ordinary documents ([file roles](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L91-L116)).
- **Dropping another tool's metadata.** Preserve unfamiliar fields when updating a concept ([extensions](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L168)).
- **Deleting a replaced concept.** Keep it with `status: deprecated` and `superseded_by` pointing to the replacement, so old links remain useful ([lifecycle](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#L337-L356)).

## Which version should I use, and how do I migrate?

Use 0.3 for new bundles and check what your destination tool accepts. Use full datetimes with offsets, such as `2026-09-23T00:00:00Z`, for compatibility with 0.2 tools; 0.3, and DataHub imports, also accept plain dates ([timestamp history](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#13-changes-from-v02)).

<!-- generated:versions start -->

| Version                                            | Date or period | Status                | Use it?                     |
| -------------------------------------------------- | -------------- | --------------------- | --------------------------- |
| 0.1                                                | 2026-06-11     | Historical draft      | Migrate existing bundles.   |
| 0.2, amended August 2026 to require full datetimes | 2026-07-24     | Historical final text | For tools that require 0.2. |
| 0.3                                                | 2026-11-18     | Current final text    | Use for new bundles.        |

<!-- generated:versions end -->

For **0.1 → 0.2** ([changes](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#appendix-b-changes-from-v01-to-v02)):

- Replace `timestamp` with `generated.at` and add the authoring actor as `generated.by`.
- Move the body Citations list into frontmatter `sources`. Match body footnote labels to each source's `id`.
- Declare `okf_version: "0.2"` in the root index after migrating.

For **0.2 → 0.3**:

- Fix path fields (the fields that point to files: `resource`, `sources[].resource`, `computation`, `executor.resource`, and `attester.resource`) to resolve from their file's directory. In `tables/orders.md`, use `/references/orders.sql` or `../references/orders.sql` for a root `references/orders.sql` file.
- Obtain fresh reviews for definitions edited after their last review.
- Set the root index to `okf_version: "0.3"` after checking paths and reviews.

Version 0.3 also adds bundle metadata (`title`, `description`, and `license` in the root index) and replacement links (`superseded_by`) ([full changes](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md#13-changes-from-v02)).

## Tools for working with OKF today

| Tool                                                                                                                                                                                                                                                                                                                            | Use and supported format                                        |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| [okf-generate](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/skills/okf-generate/SKILL.md) and [validator](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/skills/okf-generate/scripts/validate.py) | Author, migrate, and validate 0.3.                              |
| [okf-consume](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/skills/okf-consume/SKILL.md)                                                                                                                                                                         | Answer from 0.3 bundles with trust and freshness signals.       |
| [Reference agent](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/README.md#how-the-reference-agent-works)                                                                                                                                                         | Produce 0.3 bundles from BigQuery and Gemini.                   |
| [viz.html and samples](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/README.md#samples)                                                                                                                                                                          | Browse graphs; learn from sample bundles.                       |
| [Rust okf](https://github.com/W4G1/okf)                                                                                                                                                                                                                                                                                         | Alternative library and CLI for 0.3 validation and migration.   |
| [Knowledge Catalog kcmd](https://github.com/GoogleCloudPlatform/knowledge-catalog/blob/main/toolbox/mdcode/docs/concept.md#L193-L207)                                                                                                                                                                                           | Catalog-backed bundles; documents 0.2.                          |
| DataHub [GitHub](../generated/ingestion/sources/github.md) / [GitLab](../generated/ingestion/sources/gitlab.md)                                                                                                                                                                                                                 | Import with `enable_okf: true`; recognizes 0.3 (details below). |

OKF publishes no JSON Schema. Its reference Python validator lives at `skills/okf-generate/scripts/validate.py`; with Git and Python 3.9+, run it directly ([setup](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/skills/okf-generate/SKILL.md)):

```bash
git clone https://github.com/open-knowledge-format/open-knowledge-format.git
cd open-knowledge-format
pip install pyyaml
python skills/okf-generate/scripts/validate.py ./bundle
```

A pass exits `0` and prints counts followed by `The bundle is conformant.` Errors exit `1`, print findings as `path:line: error CODE message`, and end with `The bundle is not conformant.` Warnings alone exit `0`; `--strict` makes them exit `1`. Invalid arguments or a missing bundle directory exit `2`. Use `--json` for structured output. Rust `okf` is an alternative validator. Validation checks structure and metadata, not whether claims are true. To install the skills in an agent instead, follow the [plugin instructions](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/README.md#agent-skills); the reference agent has separate [credentials and installation requirements](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/README.md#install).

<details>
<summary>Other OKF tools</summary>

| Tool                                                            | Use and supported format                                                |
| --------------------------------------------------------------- | ----------------------------------------------------------------------- |
| [R okf](https://cran.r-project.org/web/packages/okf/index.html) | Read, validate, and browse 0.1 bundles.                                 |
| [lokf](https://pypi.org/project/lokf/)                          | Linked-data profile of 0.2; its schemas are profile-specific.           |
| [okf-graph](https://github.com/agpalindrome/okf-tools)          | Graph and link checks; target version unstated.                         |
| [KnowledgeX](https://github.com/rahulnyk/KnowledgeX)            | Markdown notebooks via CLI and Model Context Protocol; target unstated. |
| [Outline](https://www.getoutline.com/changelog/okf-export)      | Export collections; target version unstated.                            |
| [OriginTrail dkg okf](https://docs.origintrail.io/use-dkg/okf)  | Graph import, export, and verification; target unstated.                |

</details>

## Using it with DataHub

DataHub imports concepts as **documents**, searchable by OKF type, status, and description. Enable OKF in the [GitHub](../generated/ingestion/sources/github.md) or [GitLab](../generated/ingestion/sources/gitlab.md) source. The import follows the 0.3 rules and still reads 0.2 bundles: a bundle-root index file with frontmatter marks a bundle, with or without `okf_version`, plain dates are accepted, an unreadable `stale_after` counts as stale, and dot-files and dot-folders inside a bundle, such as `.github/`, are skipped ([import behavior](../generated/ingestion/sources/github.md#open-knowledge-format-bundles)).

Frontmatter `owners`, `tags`, and `glossary_terms` map to native DataHub associations: an owner resolves as an email address, a `corpuser` or `corpGroup` URN, or an existing DataHub user; a tag name maps directly to a tag URN without an existence check; a glossary term resolves as a URN or the name of exactly one catalog term. DataHub stores `status`, `stale_after`, `generated`, and `verified` as OKF metadata. These fields do not change DataHub's own document status, owners, or permissions ([import behavior](https://github.com/datahub-project/datahub/blob/fd722073e3ae512581820e495b92d74c0e5ff05d/metadata-ingestion/docs/sources/github/github-documents_post.md#open-knowledge-format-bundles)).

Your DataHub server must support the `okfProperties` aspect. Enabling OKF on a server without it fails the ingestion run ([server compatibility](https://github.com/datahub-project/datahub/blob/fd722073e3ae512581820e495b92d74c0e5ff05d/metadata-ingestion/docs/sources/github/github-documents_post.md#server-compatibility)).

Save this as `recipe.yml` for a bundle under `docs/` in `example-org/analytics`, declare its version in `index.md`, and set `GITHUB_TOKEN` to a token that can read the repository ([GitHub recipe examples](https://github.com/datahub-project/datahub/blob/fd722073e3ae512581820e495b92d74c0e5ff05d/metadata-ingestion/docs/sources/github/github-documents_post.md#capabilities)):

```yaml
source:
  type: github-documents
  config:
    github_token: "${GITHUB_TOKEN}"
    repository: example-org/analytics
    branch: main
    path_prefix: docs
    enable_okf: true
    document_import_mode: NATIVE
    stateful_ingestion:
      enabled: true

sink:
  type: datahub-rest
  config:
    server: "http://localhost:8080"
```

Run it against your DataHub server (the recipe uses a local server):

```bash
datahub ingest -c recipe.yml
```

## Sources

- [Current specification](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md), including its version changes.
- [Reference tools and examples](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/README.md). Older links to Google's repositories point to earlier copies of the spec, including the [deprecated Google repository](https://github.com/GoogleCloudPlatform/open-knowledge-format).

<!-- generated:checked start -->

Last checked against the [upstream specification](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md): 2026-12-07.

<!-- generated:checked end -->
