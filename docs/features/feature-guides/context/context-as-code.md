---
title: Context as Code (ctx)
description: "Keep the context your AI agents answer from as files in git. Check every edit, test every change against real questions, review it in a pull request, and publish it to DataHub on merge."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Context as Code (ctx)

<FeatureAvailability selfHostedPartial stage="public-beta"/>

:::tip New to ctx?
Try it first: [Quickstart (open source)](context-as-code-quickstart.md), about fifteen minutes, or [Quickstart (DataHub Cloud)](context-as-code-quickstart-cloud.md), about twenty. This page is for setting up a shared repository for your team.
:::

AI agents answer from the context they are given: how a metric is defined, which table to trust, which join to avoid, why a decision was made. When that context lives in many places (wiki pages, notebooks, chat threads, copies in DataHub), the copies disagree, and agents answer confidently from whichever one they find first.

**Context as Code** manages that context the way you manage code. It lives in one git repository, as plain Markdown files. Every change is checked, tested against the real questions your agents get, reviewed by the people who own that subject, and published to DataHub when it merges. DataHub then serves it to every agent: the DataHub MCP server, your own agents, and on DataHub Cloud, Ask DataHub.

`ctx` is the open-source (Apache 2.0) command-line tool that runs this loop. It is distributed as the `datahub-context` package, publishes to open-source DataHub and to DataHub Cloud, and sets up its reviews and CI on GitHub.

## How it works

Every change takes the same path, whoever starts it: a person, a coding agent such as Claude Code or Cursor, or a DataHub agent.

1. **Write.** A page is a Markdown file with a short frontmatter block that says what it is, which domain it belongs to, who owns it and which tables it covers.
2. **Check.** `ctx check` validates formats and references offline, in under a second.
3. **Test.** `ctx test` asks your agent the questions the change could affect, with and without the change, and reports whether any answer got worse. See [Testing Your Context](context-as-code-testing.md).
4. **Review.** A pull request goes to the owners of the domain it touches.
5. **Publish.** On merge, `ctx deploy` publishes the pages to DataHub as Context Documents, with their owners, tags, glossary terms, domain and links to the tables they cover. See [Publishing to DataHub](context-as-code-publishing.md).

Git is the record: if a published page is changed directly in DataHub, the next deploy puts the repository's version back.

## What works with open-source DataHub, and what Cloud adds

| What                                                                                       | Works with                                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Writing, checking and static testing: `ctx init`, `new`, `check`, `test --static`          | Nothing else. They run offline.                                                                                                                                                                                                                                                  |
| Publishing: `ctx deploy`, `doctor`, `reconcile`, `import datahub`, the hourly drift check  | Any DataHub, open source or Cloud.                                                                                                                                                                                                                                               |
| The evals in `ctx test`                                                                    | An **eval harness**: a plugin that puts each eval's question to an AI agent and returns the answer for grading. DataHub Cloud provides one, which asks your DataHub's AI agent. You can also [write your own](https://github.com/datahub-project/ctx/blob/main/docs/plugins.md). |
| Scheduled evals: DataHub runs the evals that `ctx deploy` publishes, and keeps the results | DataHub Cloud ([Context Evals](context-evals.md)).                                                                                                                                                                                                                               |
| Importing evals from DataHub with `ctx import evals`                                       | DataHub Cloud.                                                                                                                                                                                                                                                                   |
| Certification: pages a person has verified show as certified                               | DataHub Cloud ([Certification](certification.md)).                                                                                                                                                                                                                               |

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

Pages follow the [Open Knowledge Format (OKF)](../../../standards/okf.md), so any tool can read them without `ctx`. Metric definitions are optional; see [Metrics](#metrics). A small example:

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

## Before you start

| You need                                                                                                                                       | Why                                                                                                                    |
| ---------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| Open-source DataHub 1.10 or later, or DataHub Cloud 2.4.4 or later. For evals on DataHub Cloud, the **Context** add-on with AI turned on       | `ctx` publishes to it. Older open-source DataHub works with less; see [Install ctx](#install-ctx).                     |
| [uv](https://docs.astral.sh/uv/), or Python 3.11 or later                                                                                      | Installs `ctx` as a command-line tool, with its own Python.                                                            |
| A DataHub [personal access token](../../../authentication/personal-access-tokens.md)                                                           | For running `ctx` yourself. Not needed locally when authentication is off. CI uses a service account's token (Step 2). |
| A GitHub repository for your context, the [GitHub CLI](https://cli.github.com/) (`gh`), and GitHub Actions runners that can reach your DataHub | Pages, reviews and CI live there. `ctx init` can create the repository and configure CI for you.                       |

`ctx` finds DataHub through these variables, or through `~/.datahubenv` if you use `datahub init`:

```bash
export DATAHUB_GMS_URL=http://localhost:8080   # your GMS address; on DataHub Cloud: https://<your-instance>.acryl.io/gms
export DATAHUB_GMS_TOKEN=<your token>          # leave unset when authentication is off
```

## Install ctx

**With open-source DataHub**, install it from PyPI:

```bash
uv tool install 'datahub-context[deploy]'    # or: pipx install 'datahub-context[deploy]'
ctx --version
```

Upgrade with `uv tool upgrade datahub-context`. On open-source DataHub before 1.10, pages publish without their OKF record, tags and page type; owners, glossary terms, the domain and table links still publish. When `ctx init` can reach your DataHub and finds it older, it sets `okf: false` in `ctx.yaml` for you.

**With DataHub Cloud**, your instance serves `ctx` together with the DataHub Cloud plugin that runs evals. Install both with the command in [Step 3 of the Cloud quickstart](context-as-code-quickstart-cloud.md#step-3-install-ctx-and-its-datahub-cloud-plugin). Your instance serves the newest `ctx` that works with it.

After any upgrade, run `ctx upgrade --dry-run` in your repository: it says whether pages or workflows need moving to the new version, and `ctx upgrade` does it. Commit that in its own pull request.

## Step 1: Decide your domains

A context repository has one folder per **domain**, such as `domains/finance/`. The domain decides who reviews a change (through `CODEOWNERS`) and which DataHub Domain each published page belongs to. Folders are cheap to create and expensive to change once pages exist, so settle the list first.

`ctx` links each folder to a DataHub Domain, but never creates or changes DataHub Domains. Pick one of two starting points:

- **Your DataHub Domains already describe how your organization thinks about its data.** Create the repository with `--from-datahub` (Step 2): one folder per top-level DataHub Domain, already linked.
- **They don't, or you have none yet.** Agree on the list, ask a DataHub admin to create matching Domains, and name your domains with `--domain` in Step 2. Then `ctx reconcile --write` links each folder to the Domain with the same name; commit the `.ctx/datahub.yaml` it writes.

A domain with no DataHub Domain still works: its pages publish without one, and `ctx deploy` lists it as **not linked** until you link it.

## Step 2: Create the repository

### Create a service account for CI

CI publishes as the user whose token it holds, so give it a service account's token, not yours. On DataHub Cloud this also matters for certification: a page counts as verified only when someone other than the deploy token's user verified it.

Create the service account under **Settings > Users & Groups > Service Accounts** (see [Service accounts](../service-accounts.md)) and generate a token for it. Give it:

| Privilege                               | Where an admin grants it                       | Why                                                     |
| --------------------------------------- | ---------------------------------------------- | ------------------------------------------------------- |
| The **Editor** role                     | Settings > Users & Groups                      | The base role; the rows below add what it lacks.        |
| **Manage Documents**                    | A platform policy                              | Create and update documents. Editor alone can't.        |
| **Edit Entity** on data jobs            | A metadata policy                              | Each deploy records a checkpoint as a data job.         |
| DataHub Cloud: **Certify** on documents | A metadata policy                              | Certify the pages a person has verified.                |
| DataHub Cloud: **Manage Evals**         | A platform policy                              | Publish and retire evals.                               |
| DataHub Cloud: **Edit Owners** on evals | A metadata policy, made with `datahub graphql` | Set each eval's owners. `ctx explain deploy` shows how. |

<details>
<summary>Granting Edit Owners on evals</summary>

DataHub's policy screen has no Evals resource type, so an admin grants this once with the DataHub CLI. First find the service account's URN, using its token:

```bash
DATAHUB_GMS_TOKEN=<service account token> datahub graphql -q '{ me { corpUser { urn } } }'
```

Then the admin, with their own token, creates the policy. It shows under **Settings > Permissions > Policies** afterwards:

```bash
datahub graphql \
  -q 'mutation($i: PolicyUpdateInput!) { createPolicy(input: $i) }' \
  -v '{"i": {
    "type": "METADATA", "state": "ACTIVE",
    "name": "ctx-ci: Edit Owners on evals",
    "description": "Lets ctx deploy add owners to the evals it publishes.",
    "privileges": ["EDIT_ENTITY_OWNERS"],
    "resources": {"filter": {"criteria": [
      {"field": "TYPE", "values": ["eval"], "condition": "EQUALS"}]}},
    "actors": {"users": ["<the urn above>"], "resourceOwners": false,
               "allUsers": false, "allGroups": false}}}'
```

A repository with agent skills needs a similar policy for them; `ctx explain deploy` shows it.

</details>

Then put its token in your shell before creating the repository, so `--set-secrets` stores it:

```bash
export DATAHUB_GMS_TOKEN=<the service account's token>
```

`ctx doctor` checks the token and lists any privilege it still lacks, without writing anything.

### Run ctx init

Look at the plan first with `--dry-run`, then run it. Pick one:

```bash
# A new repository, one folder per top-level DataHub Domain, created on GitHub with CI configured
ctx init my-context --from-datahub --table-platform snowflake --github <org>/my-context --set-secrets --protect

# A new repository with the domains you named
ctx init my-context --domain finance:Finance --domain growth:Growth --table-platform snowflake --github <org>/my-context --set-secrets --protect
```

- **`--github`** creates the private repository and pushes what `ctx init` wrote to `main`.
- **`--set-secrets`** stores `DATAHUB_GMS_URL` and `DATAHUB_GMS_TOKEN` as repository secrets and, on DataHub Cloud, the variables CI uses to install `ctx` and its plugin from your instance.
- **`--protect`** turns on branch protection for `main`: pull requests need the `ctx-check` and `ctx-test` checks and a code owner's review. It only adds to an existing rule, never removes. GitHub offers branch protection on private repositories only on paid plans; if GitHub refuses, `ctx init` says what to set by hand.
- **`--table-platform`** is your warehouse's DataHub platform (`snowflake`, `bigquery`, `databricks`, ...). It is how a page's tables (`table:analytics.core.users`) link to their DataHub datasets, and how an agent working with a table finds the pages about it. `ctx init` writes it to `ctx.yaml` as `sync.table_dataset_urn`; edit the environment there if your datasets don't use `PROD`.

`ctx init` writes a folder per domain with starter `domain.md` and `gotchas.md` pages, `ctx.yaml` (the settings), `CODEOWNERS`, a pre-commit hook for `ctx check`, instructions and skills for coding agents, and four GitHub workflows:

| Workflow       | When                                    | What it does                                                                                    |
| -------------- | --------------------------------------- | ----------------------------------------------------------------------------------------------- |
| **ctx check**  | Every pull request                      | Runs `ctx check`.                                                                               |
| **ctx test**   | Every pull request that changes context | Runs `ctx test` and comments its verdict.                                                       |
| **ctx deploy** | Every merge to `main`                   | Previews what would be published, until you turn publishing on (Step 4); then publishes.        |
| **ctx drift**  | Every hour                              | Opens a GitHub issue for pages that were changed in DataHub, and one when a newer `ctx` is out. |

Last, edit `CODEOWNERS` so each domain folder names the team that owns it. Until you do, it names placeholder teams and pages publish without owners.

:::tip Make ctx test required once you trust it
A `ctx test` run with evals takes several minutes, and early on it can come back inconclusive while your evals settle. You can leave `ctx-test` out of the required checks at first and add it later.
:::

<details>
<summary>Running ctx init again, or adding ctx to a repository you already have</summary>

**Running it again**, for example to add `--set-secrets` later: run the same command. Files that still have ctx's content are left alone. If a file ctx wrote has changed since, the run stops and lists it; `--force` rewrites only files nobody has changed.

**In a data repository you already have**, run `ctx init . --embedded --table-platform snowflake` from it. ctx writes its files under `context/` and doesn't commit or push them: commit them in a pull request. Then set up CI yourself:

- Add the secrets with `ctx init . --embedded --github <owner>/<name> --set-secrets`, or with `gh secret set DATAHUB_GMS_URL` and `gh secret set DATAHUB_GMS_TOKEN`. Without them, **ctx test** skips and **ctx deploy** can't publish.
- Require the `ctx-check` and `ctx-test` checks and a code owner's review on your default branch.
- Add the domain paths to your own `CODEOWNERS`.
- If your default branch isn't `main`, change `on.push.branches` in `.github/workflows/ctx-deploy.yml`.

To refresh ctx's own files later, use `ctx upgrade`.

</details>

## Step 3: Bring in what you already have

Most teams already have context somewhere. Bring it in rather than rewriting it; page bodies are copied word for word.

| You have                                       | Run                                                                                                                                                                          |
| ---------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Markdown guides in a git repository            | `ctx import guides --from <checkout> --source-repo <org>/<repo> --path <folder>`                                                                                             |
| Context Documents already in DataHub           | `ctx reconcile`, then `ctx import datahub --from-map`                                                                                                                        |
| Evals in DataHub Cloud                         | `ctx import evals --dry-run --domain <your domain>` to see what you'd take, then without `--dry-run`. With no filter it takes every eval in DataHub, including other teams'. |
| Something else (YAML registries, wiki exports) | Ask your coding agent: the repository's `ctx-import` skill converts other formats into pages                                                                                 |

Each import lists what it brought in, what it skipped and why, and what to fill in, such as owners and descriptions. Imported evals belong to the repository from then on: a deploy puts the repository's version back over edits made in DataHub.

Your repository can keep its own folder layout: a Markdown file is a page when its frontmatter has a `type`. Set `layout: custom` in `ctx.yaml` to turn off the layout warnings.

Copies of your pages may already be in DataHub, from earlier imports or pasted documents. `ctx reconcile` finds them, so the first publish can retire them. See [Retire copies of your pages](context-as-code-publishing.md#retire-copies-of-your-pages).

## Step 4: Publish for the first time

A new repository doesn't publish on merge. `ctx.yaml` starts with `deploy: dry_run`, so each merge to `main` only previews what would be published. To turn publishing on:

1. **Merge your first pull request.** The **ctx deploy** workflow previews and publishes nothing.
2. **Read that run's job summary**, under **Actions → ctx deploy** in GitHub. It lists each page that would be published, then what needs a look: missing owners, held-back starter pages, links to tables that aren't in DataHub, missing privileges. Fix those in pull requests; each merge previews again.
3. **Set `deploy: merge`** in `ctx.yaml`, in a pull request, and merge it. From then on, each merge publishes. Open **Documents** in DataHub to see the pages.

To preview from your own machine, commit your changes and run `ctx deploy --dry-run`. To publish once without changing the setting, run `ctx deploy` yourself, or run the **ctx deploy** workflow by hand with **publish** checked.

:::caution One writer per repository
Only `ctx deploy` may publish a context repository's pages. Don't also import the same repository with a [GitHub import source](import-github.md), or the two will overwrite each other.
:::

## The daily loop

`ctx status` tells you where you are and what to run next.

1. **Write.** `ctx new guide <name> --domain <domain> --covers table:<db.schema.table>` creates a page in the right folder. Other kinds: `table`, `policy`, `eval`, `decision`, `runbook`, `routing`, `skill` and `metric`.
2. **Check.** `ctx check` runs the checks; `ctx check --fix` applies the safe fixes.
3. **Test.** `ctx test --dry-run` lists the evals your change affects; `ctx test` runs them, the same way CI does.
4. **Open a pull request.** CI checks and tests it, a code owner reviews it, and on merge it is published.

**Write the eval first.** When you change what agents should say, write the eval that states a good answer, then change the page, and open one pull request with both. `ctx test` grades a change with the default branch's version of every existing eval, so editing an eval can't help a change pass. If an existing eval is wrong, fix it in its own pull request.

### Choosing your rules

Every check is a rule with an id, such as `REF001`. The repository chooses which run, under `rules:` in `ctx.yaml`; `ctx init` starts it on the `recommended-2026.11` preset, which leaves out style rules and never changes once released. `ctx explain rules` lists every rule and whether it runs, and `ctx explain <rule>` says why it exists and how to fix it.

### Working with a coding agent

Repositories made by `ctx init` include `AGENTS.md`, `CLAUDE.md` and three skills, so a coding agent such as Claude Code follows the same loop as a person: `ctx-author` writes a page together with the eval that tests it, `ctx-import` brings existing context in, and `ctx-connect` links the repository to DataHub. Ask in plain language, for example: "Add a rule to the MAU guide: bots now send events with `platform = 'bot'`; exclude them."

## Metrics

Metric definitions are optional, written in [Apache Ossie](../../../standards/apache-ossie.md). Turn Ossie on with `ctx standards add ossie`, then `ctx new metric <name> --domain <domain>` adds a metric to the domain's semantic model, a YAML file under `domains/<domain>/semantic/`, with placeholders to fill in. On deploy, each metric becomes a DataHub **Metric**, with lineage to the tables it reads. `ctx explain layout` shows where metrics live; the [Ossie page](../../../standards/apache-ossie.md) explains the format.

## Telemetry

`ctx` sends anonymous counts of how it's used and how it fails, so its maintainers can find and fix problems: no names, paths, URLs or content. It's on by default, in CI too, and says so the first time it runs. With the DataHub Cloud plugin installed, events go to DataHub Cloud instead, only when your instance's analytics setting allows, and include your instance. To turn it off, set `CTX_TELEMETRY_ENABLED=false` or `DO_NOT_TRACK=1`. `ctx explain telemetry` lists exactly what is sent.

## Troubleshooting

| You see                                             | What it means                                                                                                                                                                                                                    |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `not linked: domain:<d> (no DataHub domain ...)`    | The folder isn't linked to a DataHub Domain. Have an admin create the Domain, then run `ctx reconcile --write` and commit `.ctx/datahub.yaml`.                                                                                   |
| `table reference(s) not linked to their datasets`   | `ctx.yaml` has no `sync.table_dataset_urn`. Pages publish, but agents looking at a table don't see them. Set `--table-platform` (Step 2).                                                                                        |
| `linked table(s) are not in DataHub`                | Compare the URN shown with the dataset's URN in DataHub: platform, environment and case must match.                                                                                                                              |
| `this DataHub has no okfProperties aspect`          | Your DataHub is older than 1.10 (open source) or 2.4.4 (DataHub Cloud). Upgrade it, or set `okf: false` on the `datahub` target in `ctx.yaml`.                                                                                   |
| `401` from deploy                                   | DataHub didn't accept the token. Check `DATAHUB_GMS_TOKEN`.                                                                                                                                                                      |
| `403` from deploy                                   | DataHub refused a write; the message names what. See the privileges in [Step 2](#create-a-service-account-for-ci).                                                                                                               |
| `ctx test` says the evals were not run              | No eval harness is installed. On DataHub Cloud, install `ctx` with its plugin (see the [Cloud quickstart](context-as-code-quickstart-cloud.md)). On open-source DataHub, write your own, or treat the static tests as the check. |
| `the LLM gateway is not enabled on this deployment` | Your DataHub Cloud instance's AI features are off, so the agent can't answer evals. It needs the **Context** add-on with AI turned on: ask your DataHub admin or account team.                                                   |

Every command takes `--help`, and `ctx explain <topic>` covers each part in depth: `ctx explain` lists the topics. Exit codes: `0` success, `1` a finding, `2` a usage error, `3` an environment problem (credentials, access, the plugin), `4` inconclusive. When something fails, run `ctx status --json` and share its output with the command you ran.

## Related guides

- [Testing Your Context](context-as-code-testing.md)
- [Publishing to DataHub](context-as-code-publishing.md)
- [Context Documents](context-documents.md)
- [Context Evals](context-evals.md)
- [Certification](certification.md)
