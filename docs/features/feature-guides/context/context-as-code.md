---
title: Context as Code (ctx)
description: "Keep the context your AI agents answer from as files in git. Check every edit, test every change against real questions, review it in a pull request, and publish it to DataHub on merge."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Context as Code (ctx)

<FeatureAvailability selfHostedPartial stage="public-beta"/>

AI agents answer from the context they are given: how a metric is defined, which table to trust, which join to avoid, why a decision was made. When that context lives in many places (wiki pages, notebooks, chat threads, copies in DataHub), the copies disagree, and agents answer confidently from whichever one they find first.

**Context as Code** manages that context the way you manage code. It lives in one git repository, as plain Markdown files. Every change is checked, tested against the real questions your agents get, reviewed by the people who own that subject, and published to DataHub when it merges. DataHub then serves it to every agent: the DataHub MCP server, your own agents, and on DataHub Cloud, Ask DataHub.

`ctx` is the open-source (Apache 2.0) command-line tool that runs this loop. It is distributed as the `datahub-context` package, publishes to open-source DataHub and to DataHub Cloud, and sets up its reviews and CI on GitHub.

:::tip New to ctx?
Try it in fifteen minutes: [Quickstart](context-as-code-quickstart.md) with open-source DataHub, or [Quickstart on DataHub Cloud](context-as-code-quickstart-cloud.md).
:::

## How it works

Every change takes the same path, whoever starts it: a person, a coding agent such as Claude Code or Cursor, or a DataHub agent.

1. **Write.** A page is a Markdown file with a short frontmatter block that says what it is, which domain it belongs to, who owns it and which tables it covers.
2. **Check.** `ctx check` validates formats and references, and any other rules your repository turns on, offline, in under a second.
3. **Test.** `ctx test` runs the static tests, then the evals: it asks your agent the questions the change could affect, with and without the change, and reports whether any answer got worse. See [Testing Your Context](context-as-code-testing.md).
4. **Review.** A pull request goes to the owners of the domain it touches. With branch protection configured, a code owner reviews it before merge.
5. **Publish.** On merge, `ctx deploy` publishes the pages to DataHub as Context Documents, with their owners, tags, glossary terms, domain and links to the tables they cover. A new repository starts by only previewing each merge, until you turn publishing on (see [Step 4](#step-4-publish-for-the-first-time)). See [Publishing to DataHub](context-as-code-publishing.md).

Git is the record. If a published page is changed directly in DataHub, the next deploy puts the repository's version back, and an hourly check reports any difference in the meantime. The hourly check has nothing to compare while the repository only previews its merges (`deploy: dry_run`).

## What works with open-source DataHub, and what Cloud adds

Everything on this page works with open-source DataHub, except where marked. DataHub Cloud adds a ready-made way to run evals, evals that DataHub runs on a schedule, and certification.

| What                                                                                                    | Works with                                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Writing, checking and static testing: `ctx init`, `new`, `check`, `test --static`, `status`, `explain`  | Nothing else. They run offline.                                                                                                                                                                                                                                                  |
| Publishing: `ctx deploy`, `doctor`, `reconcile`, `import datahub`, the hourly drift check               | Any DataHub, open source or Cloud.                                                                                                                                                                                                                                               |
| The evals in `ctx test`                                                                                 | An **eval harness**: a plugin that puts each eval's question to an AI agent and returns the answer for grading. DataHub Cloud provides one, which asks your DataHub's AI agent. You can also [write your own](https://github.com/datahub-project/ctx/blob/main/docs/plugins.md). |
| Scheduled evals: DataHub runs the evals that `ctx deploy` publishes, and keeps their results            | DataHub Cloud ([Context Evals](context-evals.md)).                                                                                                                                                                                                                               |
| Importing evals from DataHub with `ctx import evals`                                                    | DataHub Cloud.                                                                                                                                                                                                                                                                   |
| Certification: pages a person has verified show as certified, so agents and people can trust them first | DataHub Cloud ([Certification](certification.md)).                                                                                                                                                                                                                               |

## What goes in a context repo

| Page         | What it is for                                                                                                               |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| **Guide**    | How to answer a kind of question correctly: which table, which filters, which mistakes to avoid.                             |
| **Table**    | What one row of a table is, how it joins, and the filters every query needs.                                                 |
| **Policy**   | A rule that applies to data or to answers, such as what may be shared with whom.                                             |
| **Decision** | Why something was decided, so nobody re-litigates it.                                                                        |
| **Runbook**  | How to operate something, step by step.                                                                                      |
| **Routing**  | Where to go for something ("for customer decks, start here").                                                                |
| **Eval**     | A real question and its reference query or reference answer. Evals are how `ctx test` knows whether a change helped or hurt. |

Metrics are written in [Apache Ossie](https://ossie.apache.org/), either inline on the guide that explains them or in a semantic model file, and DataHub publishes them as Metrics in lineage next to the tables they read. Pages follow the open [Open Knowledge Format (OKF)](../../../standards/okf.md), so any tool can read them without `ctx`.

A small example:

```markdown
---
id: guide:monthly-active-users
type: Guide
title: Monthly active users (MAU)
description: How to count monthly active users, and which events count as activity.
domain: domain:engagement
owners: [analytics-lead@example.com]
tags: [engagement]
glossary_terms: [Active user]
covers: [table:analytics.core.user_events, table:analytics.core.users]
---

# Monthly active users (MAU)

Count distinct people with at least one qualifying event in a calendar month.

- Count only `view`, `search`, `share` and `purchase` events. A `login` alone is not activity.
- Join `analytics.core.users` on `user_id` and keep `is_internal = false`.
```

### Metrics

A metric is defined once, in Apache Ossie. Ossie is opt-in: turn it on with `ctx standards add ossie` (or create the repository with `ctx init ... --standard ossie`). Until then, `ctx new metric` refuses and says so.

Most metrics go in their domain's semantic model, a YAML file under `domains/<domain>/semantic/`:

```yaml
version: "0.3.0.dev0"
name: engagement
datasets:
  - name: user_events
    source: analytics.core.user_events
    metrics:
      - name: mau
        description: Distinct people with at least one qualifying event in a calendar month.
        expression:
          sql: COUNT(DISTINCT source.user_id)
        ai_context:
          synonyms: [MAU, monthly active users]
        nonportable_extensions:
          - vendor_name: DATAHUB
            data:
              display_name: Monthly active users (MAU)
              owners: [analytics-lead@example.com]
```

- **`expression`** is the measure: an aggregate over the dataset's rows, naming its table's columns as `source.<column>`. It is not a whole query: put a worked query in the guide that explains the metric, or under `ai_context.examples`. A metric that combines datasets goes under the model's own `metrics:` and reads the fields the datasets declare.
- **`source`** is the table a dataset reads, as `database.schema.table`. Deploy links it to its DataHub dataset through `sync.table_dataset_urn` (see [Step 2](#step-2-create-the-repository)).
- **The `DATAHUB` extension** (under `nonportable_extensions`) holds what DataHub needs and Ossie does not model: `display_name`, `owners`, `glossary_terms` (term URNs) and `upstream_datasets` (dataset URNs, when the datasets are not enough). Other Ossie tools ignore it.

You don't have to start from a blank file:

```bash
ctx new metric mau --domain engagement --title "Monthly active users (MAU)"
```

This adds the metric to the domain's semantic model, and writes `domains/engagement/semantic/engagement.yaml` if the domain has none. Replace the placeholders it leaves: `TODO(expression)`, the dataset's `TODO(database.schema.table)` and its name (`main`), and `TODO(owner)`. `ctx check` reports the expression and the dataset as `NEW001` until you do, and deploy doesn't publish a metric whose expression is still `TODO(expression)`. To start a second model in the same domain, run `ctx new semantic-model <name> --domain <domain> --metric <metric> --covers table:<db.schema.table>`; then pass `--model <name>` to `ctx new metric`.

A metric can instead live on the guide that explains it. `ctx new metric mau --domain engagement --inline --covers table:analytics.core.user_events` writes a guide with the metric in its frontmatter:

```yaml
defines: [metric:engagement.mau]
metric:
  name: mau
  expression:
    sql: COUNT(DISTINCT user_id)
```

On a page, the metric's owners, glossary terms and tables are the page's `owners`, `glossary_terms` and `covers`, and its description is the page body unless the `metric:` block has its own `description`. A metric's id is `metric:<domain>.<name>`, or `metric:<name>` for an organization-wide metric in the top-level `semantic/` folder. `ctx check` reports a second definition of the same id (`DEF002`), and `ctx new` won't write one.

When it publishes, each metric becomes a DataHub **Metric** with its expression, description, owners, glossary terms, AI context, a link to the file that defines it, and lineage to the tables it reads. Each semantic model file becomes a **Semantic Model**; the metrics defined on a domain's pages share one Semantic Model for that domain. A metric written as YAML in a page's body is only text and does not become a Metric.

## Before you start

| You need                                                                                                                  | Why                                                                                                                                        |
| ------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Open-source DataHub (1.10 or later for OKF frontmatter, see [Install ctx](#install-ctx)), or DataHub Cloud 2.4.4 or later | `ctx` publishes to it.                                                                                                                     |
| [uv](https://docs.astral.sh/uv/), or Python 3.11 or later                                                                 | Installs `ctx` as a command-line tool, with its own Python.                                                                                |
| A DataHub [personal access token](../../../authentication/personal-access-tokens.md)                                      | `ctx deploy` and `ctx test` use it, and on DataHub Cloud, so does the install. Optional locally with authentication off. CI needs a token. |
| For CI: a GitHub repository for your context, and the [GitHub CLI](https://cli.github.com/) (`gh`)                        | Pages, reviews and CI live there. `ctx init` can create the repository and configure CI for you.                                           |
| For CI: GitHub Actions runners that can reach your DataHub                                                                | CI checks, tests and publishes against it.                                                                                                 |

Choose one URL. For Cloud, replace the local export with the Cloud export. Uncomment the lines you need and replace the placeholders before running them. `ctx` reads them from these variables, or from `~/.datahubenv` if you use `datahub init`:

```bash
export DATAHUB_GMS_URL=http://localhost:8080             # open-source DataHub: your GMS address
# export DATAHUB_GMS_URL=https://<your-instance>.acryl.io/gms   # DataHub Cloud
# export DATAHUB_GMS_TOKEN=<your token>                    # not needed when authentication is off
```

Your own token is fine for running `ctx` yourself. CI should use a service account's token instead (see [Step 2](#step-2-create-the-repository)).

## Install ctx

### With open-source DataHub

`ctx` is on PyPI as `datahub-context`:

```bash
uv tool install 'datahub-context[deploy]'    # or: pipx install 'datahub-context[deploy]'
ctx --version
```

The `deploy` extra publishes to DataHub. Use `datahub-context[deploy,rdf]` to check ontologies too. The Cloud install below includes the `evals` extra for importing evals. To upgrade, run `uv tool upgrade datahub-context`.

On open-source DataHub before 1.10, pages can't publish their [OKF](../../../standards/okf.md) frontmatter record, their tags or their page type; owners, glossary terms, the domain and table links still publish. When `ctx init` can reach your DataHub (set `DATAHUB_GMS_URL` first) and finds it older, it writes `okf: false` on the `datahub` target in `ctx.yaml` and says so. Otherwise set `okf: false` there yourself.

Without an eval harness, `ctx test` runs its static tests and says the evals were not run (see [What works with open-source DataHub](#what-works-with-open-source-datahub-and-what-cloud-adds)).

### With DataHub Cloud

Your DataHub Cloud instance serves `ctx` together with its DataHub Cloud plugin, which runs evals. Install both with the command in [Step 3 of the Cloud quickstart](context-as-code-quickstart-cloud.md#step-3-install-ctx-and-its-datahub-cloud-plugin). New releases appear on your instance on their own.

After an upgrade, run `ctx upgrade --dry-run` in your context repository to see whether your pages or workflows need moving to the new version. Commit the upgrade in its own pull request.

**Repositories created before the `ctx-check` and `ctx-test` checks.** Earlier versions named the evals check `eval-gate`. `ctx upgrade` moves the workflows to the new names and keeps a temporary `eval-gate` check that passes exactly when `ctx-test` does, so your required checks keep working. Once that pull request has merged, run `ctx upgrade --github` (it needs admin rights on the repository): it renames the required checks in your branch protection and the skip label, and removes the temporary `eval-gate` job from the workflow file; commit that change in a pull request. Without admin rights, it tells you what to change in the repository settings.

## Step 1: Decide your domains

A context repository is organized by **domain**: one folder per domain, such as `domains/finance/`. The domain decides who reviews a change (through `CODEOWNERS`), how page and metric ids are written, and which DataHub Domain each published page belongs to. Folders are cheap to create and expensive to change once pages exist, so settle the list first.

`ctx` links each repository domain to a DataHub Domain. It never creates, renames or moves DataHub Domains: they are governance objects with their own owners. Pick one of two starting points.

**Your DataHub Domains already describe how your organization thinks about its data.** Start from them. `ctx init --from-datahub` creates one folder per top-level DataHub Domain and records each Domain's URN, so every page you publish lands in the Domain where its tables already live.

**They don't, or you have none yet.** Agree on the list of domains first. Ask a DataHub admin to create the matching Domains in DataHub, then name your domains with `--domain` when you create the repository (Step 2). `ctx reconcile --write` links each folder to the DataHub Domain with the same name, ignoring case and punctuation, and records the link in `.ctx/datahub.yaml`. Commit that file: `ctx deploy` reads it from git.

A domain with no DataHub Domain still works: its pages publish, without a Domain, and `ctx deploy` lists it as **not linked** until an admin creates the Domain and you run `ctx reconcile --write` and commit `.ctx/datahub.yaml`. `--from-datahub` reads top-level Domains only.

## Step 2: Create the repository

Before using `--set-secrets`, switch to a service account’s token (see below). Look at the plan first with `--dry-run`, then run it. Pick one:

```bash
# A new repository, one folder per top-level DataHub Domain, created on GitHub with CI configured
ctx init my-context --from-datahub --table-platform snowflake --github <org>/my-context --set-secrets --protect

# A new repository with the domains you named
ctx init my-context --domain finance:Finance --domain growth:Growth --table-platform snowflake --github <org>/my-context --set-secrets

# A context/ folder inside a data repository you already have
cd <your-data-repo>
ctx init . --embedded --table-platform snowflake
```

`ctx init` writes:

- A folder per domain, each with a starter `domain.md` and `gotchas.md`.
- `ctx.yaml` (the repository's settings), `CODEOWNERS` and a `README.md`.
- A `.pre-commit-config.yaml` that runs `ctx check` before each commit. Run `pre-commit install` once in your clone to turn it on.
- Instructions for coding agents such as Claude Code and Cursor: `AGENTS.md`, `CLAUDE.md` and three skills.
- Four GitHub workflows:

| Workflow                    | When                                    | What it does                                                                                                                                                                                                                       |
| --------------------------- | --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **ctx check** (`ctx-check`) | Every pull request                      | Runs `ctx check`.                                                                                                                                                                                                                  |
| **ctx test** (`ctx-test`)   | Every pull request that changes context | With both DataHub secrets, runs `ctx test` and comments its verdict. Without them, skips even the static tests.                                                                                                                    |
| **ctx deploy**              | Every merge to `main`                   | Does what `deploy` in `ctx.yaml` says: `dry_run` (what `ctx init` writes) previews what would be published; `merge` publishes the pages to DataHub. See [Step 4](#step-4-publish-for-the-first-time).                              |
| **ctx drift**               | Every hour                              | Reports pages that differ in DataHub from the repository, in one GitHub issue, and opens another when a newer `ctx` would update the repository's tooling. While `deploy` is `dry_run`, there is nothing to compare and it passes. |

The starter pages are held back from DataHub until you write them; see [What deploy publishes](context-as-code-publishing.md#what-deploy-publishes).

With `--github owner/name`, `ctx init` creates the private repository and pushes it to `main`. It commits and pushes only the files it wrote: anything else in the folder stays uncommitted. When the repository already has commits that aren't init's, it pushes nothing and says what to push or open as a pull request. `--set-secrets` stores `DATAHUB_GMS_URL` and `DATAHUB_GMS_TOKEN` as repository secrets and, on DataHub Cloud, sets the variables that install `ctx` and its plugin from your instance in CI.

**Give CI a service account's token.** `--set-secrets` stores whatever `DATAHUB_GMS_TOKEN` holds in your shell, and CI deploys as that token's user. On DataHub Cloud, deploy certifies a page only when a person has verified it, and that person can't be the deploy token's user. If CI uses your token, your own verifications never count. Create a service account in DataHub (**Settings > Users & Groups > Service Accounts**; see [Service accounts](../service-accounts.md)), generate a token for it, and set `DATAHUB_GMS_TOKEN` to that token before you run `ctx init … --set-secrets`. Give the service account the **Editor** role, plus what an admin grants under **Settings > Permissions > Policies**:

- a platform policy with **Manage Documents** (the Editor role alone can't create documents);
- a metadata policy with **Edit Entity** on data jobs (each deploy records a checkpoint as one);
- on DataHub Cloud, the privileges to publish evals and set their owners.

`ctx init … --set-secrets` and `ctx doctor` list any privilege the token still lacks. If you already stored your own, replace it (`gh` reads the token from the prompt, so it stays out of your shell history):

```bash
gh secret set DATAHUB_GMS_TOKEN --repo <org>/my-context
```

`ctx init … --set-secrets` and `ctx doctor` say which DataHub user the token is, and whether DataHub marks it as a service account (a service account made before DataHub added that mark may not have it).

`--protect` turns on branch protection for `main`: pull requests must pass the `ctx-check` and `ctx-test` checks and get a review from code owners. If `main` already has a rule, `ctx init` only adds those checks and the code-owner review to it, and never removes or lowers anything. GitHub offers branch protection on private repositories only on paid plans (Pro, Team or Enterprise). If GitHub refuses, `ctx init` prints a warning with GitHub's reason, finishes setting up the repository, and lists what to set by hand under the repository's **Settings → Branches**.

To run `ctx init` again on the same repository, for example to add `--set-secrets` later, run the same command. Files that already have ctx's content are left alone. If a file ctx wrote has changed since, the run stops, lists it, and suggests `--force`. A ctx file you deleted stays deleted, and the output says how to restore it. `--force` rewrites only files an earlier `ctx init` committed and nobody has changed since; anything else is kept and listed for you to merge by hand.

**In a repository you already have** (`--embedded`), `ctx init` writes its files but doesn't commit or push them: commit them in a pull request. With `--embedded`, `--force` rewrites nothing, because ctx can't tell its files from yours; to refresh ctx's own files later, run `ctx upgrade --dry-run`, then `ctx upgrade`. Configure CI yourself, in the repository's **Settings**:

- **Secrets** (Secrets and variables → Actions): `DATAHUB_GMS_URL` and `DATAHUB_GMS_TOKEN`, a service account's token (see [Give CI a service account's token](#step-2-create-the-repository)). Without them the whole **ctx test** job skips with an "Evals skipped" notice, static tests included (the **ctx check** workflow still runs `ctx check`), and `ctx deploy` cannot publish: its dry run lists the pages from the repository alone and passes.
- **Variables**, on DataHub Cloud, so CI installs `ctx` and its plugin from your instance. `ctx init --embedded --github <owner>/<name> --set-secrets` sets them, together with the secrets, and pushes nothing.
- **Branch protection** on your default branch: require the `ctx-check` and `ctx-test` checks and a review from code owners.

With the GitHub CLI, from the repository:

```bash
gh secret set DATAHUB_GMS_URL --body "$DATAHUB_GMS_URL"
gh secret set DATAHUB_GMS_TOKEN   # paste the service account's token at the prompt
```

Then run `ctx doctor` to check that the token can publish the repository.

Embedded files live under `context/`, including `context/ctx.yaml`. The generated deploy workflow listens for pushes to `main`. If your default branch differs, update `on.push.branches` in `.github/workflows/ctx-deploy.yml`. Add the domain paths to your repository’s own `CODEOWNERS`. The embedded `ctx.yaml` also starts with `deploy: dry_run`, so merges only preview until you set `deploy: merge` (see [Step 4](#step-4-publish-for-the-first-time)).

**`--table-platform` links pages to your tables.** Pages name tables by id (`table:analytics.core.users`). Set `--table-platform` to the DataHub platform of your warehouse (`snowflake`, `bigquery`, `databricks`, ...), and `ctx init` writes the setting that turns each id into its DataHub dataset:

```yaml
sync:
  table_dataset_urn: urn:li:dataset:(urn:li:dataPlatform:snowflake,{fqn},PROD)
```

This link is how an agent working with a table finds the pages about it, so set it before your first publish. If your datasets use another environment than `PROD`, edit it here. Without `--table-platform`, `ctx init` writes this line commented out; uncomment it and set your platform. Each deploy checks that every linked table exists in DataHub (see [Linking tables](context-as-code-publishing.md#what-deploy-publishes)).

On DataHub Cloud, the deploy token also needs the **Certify** privilege on documents: `ctx init` writes `lifecycle.certification.requires: [human_verified]` in `ctx.yaml`, so deploy certifies the pages a person has verified (see [Draft, verified and certified pages](context-as-code-publishing.md#draft-verified-and-certified-pages)). `ctx doctor` checks each privilege once it matters: Certify once a page has a verified stamp to certify, and the eval privileges when the DataHub Cloud plugin is installed.

:::tip Make ctx test required once you trust it
A `ctx test` run with evals takes several minutes, and early on it can come back inconclusive while your evals settle. You can remove `ctx-test` from the required checks under **Settings → Branches** at first, keep `ctx check` and the code-owner review required, and add it back later.
:::

Edit `CODEOWNERS` so each domain folder names the people who own it. With a new rule from `--protect`, one code-owner approval and both required checks are needed before merge. Existing rules may require more approvals. Approval alone does not merge the pull request.

## Step 3: Bring in what you already have

Most teams already have context somewhere. Bring it in rather than rewriting it; page bodies are copied word for word.

| You have                                       | Run                                                                                          |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------- |
| Markdown guides in a git repository            | `ctx import guides --from <checkout> --source-repo <org>/<repo>` (see below)                 |
| Context Documents already in DataHub           | `ctx reconcile`, then `ctx import datahub --from-map`                                        |
| Evals in DataHub Cloud                         | `ctx import evals`                                                                           |
| Something else (YAML registries, wiki exports) | Ask your coding agent: the repository's `ctx-import` skill converts other formats into pages |
| Metric definitions                             | Turn on Ossie, then write each one with `ctx new metric` (see [Metrics](#metrics))           |

**Importing Markdown guides.** `ctx import guides` reads the `.md` files under `--path` in the checkout. `--path` defaults to `guides`; use `.` for the whole checkout. For example:

```bash
ctx import guides --from ../analytics --source-repo example-org/analytics --path docs/guides
```

- **Domains.** A subfolder becomes a domain, unless it is named for a page type (`runbooks/`, `tables/`, `decisions/`, `policies/`, `routing/`, `guides/`). That folder sets the page type instead.
- **Page type.** `--type` (`table`, `guide`, `routing`, `decision`, `runbook` or `policy`) sets it for every file. Otherwise the type is the file's own `type:`, else the folder it is in, else Guide.
- **What import fills in.** A page keeps the file's own `title` and `description` when it has them. A file without frontmatter takes its title from its first heading. A guide, policy or routing page with no description gets a `TODO(owner)` placeholder description, and a table page gets a `TODO` grain. `covers` lists the tables the text names that already exist in DataHub, so a page about tables not yet ingested starts with `covers: []`. Pages get no real `owners` (a policy gets a `TODO(owner)` placeholder): deploy takes their owners from `CODEOWNERS`. The import output lists what to fill in for each page, such as the description and the tables it covers.
- **Running it again.** A file already imported is skipped. `--force` imports it again over its page, and also overwrites a page this import didn't write.
- **Skipped files.** Every file left out is reported with the reason, such as not Markdown, empty, a README, already imported, or a conflict with another page. `-v` lists every one.
- **Exit codes.** `2` when `--path` is not a folder in the checkout. `1` when it holds no `.md` page, or when a file's page is already taken by a page this import didn't write (a conflict). `3` when DataHub is needed and can't be reached.

If your repository already has its own folder layout, you don't have to move files. A Markdown file is a page when its frontmatter has a `type`; its domain comes from its `domain:` key. Set `layout: custom` in `ctx.yaml` to turn off the layout warnings.

Copies of your pages may already exist in DataHub, from earlier imports or pasted documents. `ctx reconcile` finds them so they can be retired when you publish. See [Publishing to DataHub](context-as-code-publishing.md#retire-copies-of-your-pages).

## Step 4: Publish for the first time

A new repository doesn't publish on merge. `ctx init` sets `deploy: dry_run` on the `datahub` target in `ctx.yaml`, so each merge to `main` only previews what would be published:

```yaml
publish:
  targets:
    - datahub:
        okf: true
        deploy: dry_run # merges to main only dry-run (see the run's summary); set merge to publish
```

Before the first merge, see what a deploy will do:

```bash
ctx reconcile          # which documents in DataHub are copies of your pages, and which domains are linked
ctx deploy --dry-run   # what deploy would write; nothing changes
```

The dry run plans from your last commit, not your working tree, so commit your changes first to see them in the plan. It prints a note when uncommitted changes are left out.

Then turn publishing on:

1. **Merge your first pull request.** The **ctx deploy** workflow runs a dry run and publishes nothing.
2. **Read the job summary** of that workflow run, under **Actions → ctx deploy** in GitHub. It lists each page that would be published, with its owners, then what needs a look: `TODO` owners, pages with no owner, held-back pages, references that link nothing and missing privileges. It ends with "Not published: `deploy` is `dry_run`. When this looks right, set `deploy: merge` in ctx.yaml." Fix what it lists in pull requests; each merge previews again.
3. **Set `deploy: merge`** in `ctx.yaml`, in a pull request.
4. **Merge it.** From then on, each merge to `main` publishes. Open **Documents** in DataHub to see the published pages.

Until the secrets are set, the dry run lists the pages from the repository alone and passes. `ctx doctor` and `ctx status` say when merges only preview.

To publish once without changing the setting, run the **ctx deploy** workflow by hand with its `publish` input checked, or run `ctx deploy` yourself. Both publish regardless of the `deploy` setting. Unchecked, a hand run of the workflow is a dry run. On a merge, the workflow runs `ctx deploy --on-merge`, which follows the setting.

**Repositories created by an earlier `ctx`** have no `deploy` setting. That means `merge`, so they keep publishing. `ctx upgrade` writes `deploy: merge` into `ctx.yaml` to make the setting visible.

:::caution One writer per repository
Only `ctx deploy` may publish a context repository's pages. Don't also import the same repository with a [GitHub import source](import-github.md), or the two will overwrite each other.
:::

## The daily loop

`ctx status` tells you where you are and what to run next.

1. **Write.** `ctx new guide <name> --domain <domain> --covers table:<db.schema.table>` creates a page with valid frontmatter in the right folder. Other kinds: `table`, `policy`, `eval`, `decision`, `runbook`, `routing`, `skill` (an agent skill, which deploy publishes to DataHub too), and `metric` and `semantic-model` (see [Metrics](#metrics)).
2. **Check.** `ctx check` runs the static checks. `ctx check --fix` applies the safe fixes. `ctx explain <RULE>` says why a rule exists and how to fix it.
3. **Test.** `ctx test --dry-run` lists the evals your change affects; `ctx test` runs the static tests and the evals locally, the same way CI does (`ctx test --static` for the static tests only).
4. **Open a pull request.** CI checks and tests it, a code owner reviews it, and on merge it is published (once `deploy: merge` is set).

**Write the eval first.** When you change what agents should say, write the eval that states a good answer, then change the page, and open one pull request with both. `ctx test` grades the change with the default branch's version of every eval that already existed, so editing an eval cannot help a change pass. If an existing eval is wrong, fix it in its own pull request and say why.

### Choosing your rules

Every check `ctx check` and `ctx test` make is a rule with an id, such as `OKF003` or `REF001`. None is mandatory: the repository chooses which run, under `rules:` in `ctx.yaml`.

```yaml
rules:
  extends: recommended-2026.11 # a preset; remove it to start from no rules
  select: [WRD] # add a rule, or every rule with that prefix
  ignore: [LAY001] # drop a rule
  severity: { DPL001: error } # report a rule as error or warning
```

- **`recommended-2026.11`** runs the rules about format and the ones publishing and evals need to work. It leaves out rules about practice and style: wording (`WRD001`, `WRD002`), stages (`STG001`, `STG002`), where a definition lives (`DEF001`, `DEF003`), and edits to an existing eval in the same pull request as the page it grades (`CHG001`; a new eval in the same pull request is fine). It also leaves out rules added after it was released; `ctx explain rules` lists them, and `select:` turns them on.
- **A preset never changes once released.** A newer one gets a new name, so upgrading `ctx` never adds findings you did not choose. `all` runs every rule, including ones later versions add.
- `ctx init` writes the block, and `ctx upgrade` adds it to an older repository. A `ctx.yaml` without it runs `recommended-2026.11`.
- `ctx explain rules` lists every rule, whether the preset includes it, and whether it runs in your repository. To silence a rule for one page, add `ctx_ignore: [WRD001]` to that page's frontmatter and say why in the pull request.

### Working with a coding agent

The commands an agent runs as it works (`ctx status`, `ctx check`, `ctx test`, `ctx new`, `ctx deploy`, `ctx upgrade` and `ctx explain`) take `--json` and say which command to run next. Repositories made by `ctx init` include `AGENTS.md`, `CLAUDE.md` and three skills, so an agent such as Claude Code follows the same loop as a person:

- `ctx-author` writes or changes a page together with the eval that tests it.
- `ctx-import` brings existing context into the repository.
- `ctx-connect` links the repository to DataHub: domains, copies and publishing.

Ask in plain language, for example: "Add a rule to the MAU guide: bots now send events with `platform = 'bot'`; exclude them."

## Telemetry

`ctx` sends anonymous counts of how it's used and how it fails (no names, paths, URLs or content), so its maintainers can find and fix problems. It's on by default, in CI too, and says so the first time it runs. To turn it off, set `CTX_TELEMETRY_ENABLED=false` or `DO_NOT_TRACK=1`. `ctx explain telemetry` lists exactly what is sent.

## Troubleshooting

| You see                                             | What it means                                                                                                                                                                                                                                                                                                       |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `not linked: domain:<d> (no DataHub domain ...)`    | The repository domain is not linked to a DataHub Domain. Create the Domain in DataHub (an admin), then run `ctx reconcile --write` and commit `.ctx/datahub.yaml`.                                                                                                                                                  |
| `table reference(s) not linked to their datasets`   | `ctx.yaml` has no `sync.table_dataset_urn`. Pages publish, but agents looking at a table do not see them. Add it (see Step 2).                                                                                                                                                                                      |
| `linked table(s) are not in DataHub`                | The template names datasets DataHub doesn't have. Compare the URN shown with the dataset's URN in DataHub: platform, environment and case must match.                                                                                                                                                               |
| `this DataHub has no okfProperties aspect`          | Your DataHub is older than 1.10 (open source) or 2.4.4 (DataHub Cloud). Upgrade it, or set `okf: false` on the `datahub` target in `ctx.yaml`.                                                                                                                                                                      |
| `401` from deploy                                   | DataHub did not accept the token. Check `DATAHUB_GMS_TOKEN`.                                                                                                                                                                                                                                                        |
| `403` from deploy                                   | DataHub refused a write; the message names what. Documents need the **Manage Documents** privilege; the deploy's checkpoint needs **Edit Entity** on data jobs.                                                                                                                                                     |
| `ctx test` says the evals were not run              | No eval harness is installed. On DataHub Cloud, install `ctx` with its plugin (see the [Cloud quickstart](context-as-code-quickstart-cloud.md)), and for CI run `ctx init . --github <owner>/<name> --set-secrets` again. On open-source DataHub, install your own harness, or treat the static tests as the check. |
| `the LLM gateway is not enabled on this deployment` | `ctx test` reached your instance, but its AI features are off, so the agent can't answer the evals. The instance needs the **Context** add-on with AI turned on: ask your DataHub admin or your DataHub account team. `ctx check` and `ctx test --dry-run` work offline and still run.                              |

`ctx` exit codes: `0` success, `1` a finding (a check failed, an answer got worse, DataHub differs from the repository), `2` a usage error, `3` an environment problem (credentials, access, the plugin), `4` inconclusive (an eval gave no clear result, which is never a pass).

When something fails, run `ctx status --json` and share its output together with the command you ran.

## Related guides

- [Testing Your Context](context-as-code-testing.md)
- [Publishing to DataHub](context-as-code-publishing.md)
- [Context Documents](context-documents.md)
- [Context Evals](context-evals.md)
- [Certification](certification.md)
