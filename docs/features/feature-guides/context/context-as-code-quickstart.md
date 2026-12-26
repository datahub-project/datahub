---
title: "Quickstart: Context as Code"
description: "Install ctx, create a context repository, write and check a page, and publish it to a local open-source DataHub, in about fifteen minutes."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Quickstart: Context as Code

<FeatureAvailability stage="public-beta"/>

`ctx` is an open-source command-line tool for keeping what your AI agents need to know about your data, such as which table to use and which filter everyone forgets, as files in git. You check and review those files like code, and publish them to DataHub, where agents find them.

In this quickstart you install `ctx`, create a context repository, write a guide, check it, and publish it to a DataHub running on your laptop. It takes about fifteen minutes once DataHub is running (its first download can take longer), and needs no GitHub repository or cloud account.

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

Point `ctx` at DataHub's API address (GMS) first. For the local DataHub from Step 1 it's `http://localhost:8080`, with authentication off, so no token is needed:

```bash
export DATAHUB_GMS_URL=http://localhost:8080
```

For a DataHub with authentication on, also set `DATAHUB_GMS_TOKEN` to a [personal access token](../../../authentication/personal-access-tokens.md), or run `datahub init`.

```bash
ctx init acme-context --domain revenue
cd acme-context
```

On a DataHub older than 1.10, `ctx init` prints a warning and leaves out a few fields when publishing. That's fine here.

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

`ctx new` writes `domains/revenue/guides/churn-by-segment.md`, with frontmatter (the YAML block between the `---` lines) and placeholder sections. Replace the file's contents with this:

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

Two notes follow. One says the starter pages, `domain.md` and `gotchas.md`, are held back until someone writes them (see Step 6). The other says `CODEOWNERS` still names placeholder teams; that only matters once you share the repository. When `ctx check` finds a problem, it says how to fix it, and `ctx check --fix` applies the safe fixes.

`ctx test` goes further: it asks an AI agent real questions with and without your change, and reports whether any answer got worse. That needs an eval harness, which DataHub Cloud provides (see [Testing Your Context](context-as-code-testing.md)). Without one, `ctx test` skips evals but still runs additional offline checks. For this example, `ctx test --static` reports two `DPL001` warnings: references a deploy would leave unlinked, which Step 7 explains.

## Step 6: Publish to DataHub

Commit the page. `ctx deploy` publishes what's committed, not your working files:

```bash
git add -A && git commit -m "Add the churn-by-segment guide"
```

Before publishing, check the connection and preview what will be published. The preview lists the guide, and lists `domain.md` and `gotchas.md` as **held back**: until someone replaces their starter text, they're published but hidden from search and answers ([why](context-as-code-publishing.md#what-deploy-publishes)).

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

<details>
<summary>Why isn't the page in a domain, or linked to its table?</summary>

**Domain:** a new DataHub has no domains, and `ctx` never creates one. Create a domain named **Revenue** in DataHub, run `ctx reconcile --write` to link the `revenue` folder to it, commit `.ctx/datahub.yaml`, and run `ctx deploy` again.

**Table:** `db.s.accounts` isn't in your local DataHub. With real tables, uncomment `table_dataset_urn` under `sync:` in `ctx.yaml` and set your platform, such as `snowflake`. See [Step 2](context-as-code.md#step-2-create-the-repository) of the full guide.

</details>

Edit the page, commit, and run `ctx deploy` again: the document in DataHub follows the file.

## Next steps

- **Share the repository:**

  1. Set `DATAHUB_GMS_URL` to a DataHub your GitHub Actions runners can reach (on a hosted runner, `localhost` is the runner itself), and `DATAHUB_GMS_TOKEN` to a [service account's token](context-as-code.md#create-a-service-account-for-ci). CI needs a token even if your DataHub has authentication off.
  2. Replace the placeholder teams in `CODEOWNERS`, and commit.
  3. Push to a new private GitHub repository, and let `ctx init` store the secrets and turn on branch protection (it writes no files this time):

     ```bash
     gh repo create <owner>/<name> --private --source . --push
     ctx init . --github <owner>/<name> --set-secrets --protect
     ```

  4. Merges now only preview. When the preview looks right, set `deploy: merge` in `ctx.yaml` (see [Step 4](context-as-code.md#step-4-publish-for-the-first-time)).

- **Bring in what you have.** `ctx import` brings in Markdown guides and DataHub documents you already have. See [Step 3](context-as-code.md#step-3-bring-in-what-you-already-have).
- **Use open standards.** Every page is an [OKF](../../../standards/okf.md) (Open Knowledge Format) file. `ctx standards add` turns on more: [Apache Ossie](../../../standards/apache-ossie.md) for metric definitions, [ODCS](../../../standards/odcs.md) for data contracts, and [RDF](../../../standards/rdf.md) for ontologies.
- **Ask `ctx`.** `ctx status` says what to run next, and `ctx explain` says how `ctx` works.
