---
title: "Quickstart: Context as Code"
description: "Install ctx, create a context repository, write and check a page, and publish it to a local open-source DataHub, in about fifteen minutes."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Quickstart: Context as Code

<FeatureAvailability stage="public-beta"/>

`ctx` is an open-source command-line tool for keeping what your AI agents need to know about your data, such as which table to use and which filter everyone forgets, as files in git. You check and review those files like code, and publish them to DataHub, where agents find them.

In this quickstart you install `ctx`, create a context repository, write a guide, check it, and publish it to a DataHub running on your laptop. It takes about fifteen minutes, and needs no GitHub repository or cloud account.

Using DataHub Cloud? See [Quickstart on DataHub Cloud](context-as-code-quickstart-cloud.md), which also tests the page against DataHub's AI agent. For the full setup with a shared repository, reviews and CI, see [Context as Code (ctx)](context-as-code.md).

## What you need

- [uv](https://docs.astral.sh/uv/), or Python 3.11 or later with pipx.
- Docker, to run DataHub locally.
- git.

## Step 1: Start DataHub

Skip this step if you already have a DataHub to publish to. Otherwise, install the DataHub CLI and start DataHub locally:

```bash
uv tool install acryl-datahub    # the DataHub CLI; pip install acryl-datahub also works
datahub docker quickstart
```

When it's ready, DataHub's UI is at `http://localhost:9002` and its API at `http://localhost:8080`. See the [DataHub quickstart](../../../quickstart.md) for details and troubleshooting.

## Step 2: Install ctx

```bash
uv tool install 'datahub-context[deploy]'    # or: pipx install 'datahub-context[deploy]'
ctx --version
```

The `deploy` extra adds what `ctx` needs to publish to DataHub.

## Step 3: Create a context repository

Point `ctx` at your DataHub first. The local DataHub has authentication turned off, so no token is needed:

```bash
export DATAHUB_GMS_URL=http://localhost:8080
```

For a DataHub with authentication on, also set `DATAHUB_GMS_TOKEN` to a [personal access token](../../../authentication/personal-access-tokens.md), or run `datahub init`.

```bash
ctx init acme-context --domain revenue
cd acme-context
```

`ctx init` asks your DataHub what it supports. DataHub before 1.10 can't store a page's [OKF](../../../standards/okf.md) frontmatter record, so on those versions `ctx init` sets `okf: false` in `ctx.yaml` and prints a warning: the page's tags and type aren't published, while its text, owners, glossary terms and domain are. That's fine for this quickstart.

`ctx init` creates a git repository and commits it. Inside are:

- `domains/revenue/`, the folder for the `revenue` domain, with two starter pages: `domain.md` and `gotchas.md`.
- `ctx.yaml`, the repository's settings.
- `AGENTS.md` and `CLAUDE.md`, which tell coding agents such as Claude Code and Cursor how to work in the repository.
- GitHub workflows, for when you share the repository later.

## Step 4: Write a page

```bash
ctx new guide churn-by-segment --domain revenue --covers table:db.s.accounts
```

`table:db.s.accounts` names the table the page is about, as `database.schema.table`. This quickstart uses a made-up table; with your own DataHub, name a real one.

`ctx new` writes `domains/revenue/guides/churn-by-segment.md`, with frontmatter (the YAML block between the `---` lines) and placeholder sections. Replace the placeholders, so the file reads like this:

```markdown
---
id: guide:churn-by-segment
type: Guide
title: Churn by segment
description: How to answer questions about churn by segment.
domain: domain:revenue
covers:
  - table:db.s.accounts
---

# Churn by segment

Churn is counted per account, monthly. Use `db.s.accounts.churned_at`, and count only real accounts: `WHERE is_test = false` (test accounts have `is_test = true`).
```

The frontmatter says what the page is, which domain it belongs to and which tables it covers. The body is ordinary Markdown, written for an agent to read.

## Step 5: Check it

```bash
ctx check
```

`ctx check` runs offline in under a second. It checks the frontmatter, the references and where the file sits, and prints:

```text
✓ 1 page, 0 evals: 0 errors, 0 warnings
```

Two notes follow. One says the starter pages, `domain.md` and `gotchas.md`, are held back until someone writes them (more on that in Step 6). The other says `CODEOWNERS` still names placeholder teams; that only matters once you share the repository. When `ctx check` finds a problem, it says how to fix it, and `ctx check --fix` applies the safe fixes.

`ctx test` goes further: it asks an AI agent real questions with and without your change, and reports whether any answer got worse. That needs an eval harness, which DataHub Cloud provides (see [Testing Your Context](context-as-code-testing.md)). Without one, `ctx test` skips evals but still runs additional offline checks. For this example, `ctx test --static` reports two `DPL001` warnings about unlinked references.

## Step 6: Publish to DataHub

Commit the page. `ctx deploy` publishes what's committed, not your working files:

```bash
git add -A && git commit -m "Add the churn-by-segment guide"
```

Before publishing, check the connection and preview what will be published. The preview lists the guide, and lists `domain.md` and `gotchas.md` as **held back**: until someone replaces their starter text, they're published as unpublished, so they never show up in search or in answers.

```bash
ctx doctor            # can ctx publish to this DataHub? Writes nothing.
ctx deploy --dry-run  # what would be published. Writes nothing.
```

Then publish:

```bash
ctx deploy
```

`ctx.yaml` says `deploy: dry_run`, which only applies to merges in CI: a `ctx deploy` you run yourself publishes. Your repository isn't on GitHub yet, so `ctx` names the documents after its folder (`local/acme-context`) and says so. Once the repository is on GitHub, `ctx deploy` publishes them under its GitHub name; delete the `local/acme-context` copies from DataHub then.

## Step 7: See it in DataHub

Open `http://localhost:9002` and search for **Churn by segment**. The page is a [Context Document](context-documents.md). Agents that read from DataHub, such as those using the DataHub MCP server, now find it.

The page isn't in a DataHub domain yet: a new DataHub has none, and `ctx` never creates one. To put your pages in one, create a domain named **Revenue** in DataHub, then run `ctx reconcile --write`. It links the `revenue` folder to that domain in `.ctx/datahub.yaml`. Commit that file and run `ctx deploy` again.

The page doesn't link to `db.s.accounts`, because that table isn't in your local DataHub. With real tables, deploy links each page to the tables it covers once `ctx.yaml` names their platform: uncomment `table_dataset_urn` under `sync:` in `ctx.yaml` and set your platform, such as `snowflake`. See [Step 2](context-as-code.md#step-2-create-the-repository) of the full guide.

Edit the page, commit, and run `ctx deploy` again: the document in DataHub follows the file.

## Next steps

- **Share the repository.** First set `DATAHUB_GMS_URL` to an instance reachable from your Actions runners and `DATAHUB_GMS_TOKEN` to a service account’s token. `--set-secrets` requires a token even if your local instance accepts anonymous requests. On a hosted runner, `localhost` points to the runner. Replace the placeholder teams in `CODEOWNERS` and commit the file. Then push to a new private GitHub repository and set up CI:

  ```bash
  gh repo create <owner>/<name> --private --source . --push
  ctx init . --github <owner>/<name> --set-secrets --protect
  ```

  Because the repository is already on GitHub, `ctx init` writes no files: it stores the secrets and turns on branch protection. After that, every pull request is checked, and every merge previews what it would publish until you set `deploy: merge` (see [Step 4](context-as-code.md#step-4-publish-for-the-first-time)). See [Context as Code (ctx)](context-as-code.md#step-2-create-the-repository).

- **Bring in what you have.** `ctx import` brings in Markdown guides and DataHub documents you already have. See [Step 3](context-as-code.md#step-3-bring-in-what-you-already-have).
- **Use open standards.** Every page is an [OKF](../../../standards/okf.md) (Open Knowledge Format) file. `ctx standards add` turns on more: [Apache Ossie](../../../standards/apache-ossie.md) for metric definitions, [ODCS](../../../standards/odcs.md) for data contracts, and [RDF](../../../standards/rdf.md) for ontologies.
- **Ask `ctx`.** `ctx status` says what to run next, and `ctx explain` says how `ctx` works.
