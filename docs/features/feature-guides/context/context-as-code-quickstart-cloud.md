---
title: "Quickstart: Context as Code on DataHub Cloud"
description: "Find a question DataHub's AI agent gets wrong, write a page that fixes it, prove the fix with an eval, and publish both, in about twenty minutes."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Quickstart: Context as Code on DataHub Cloud

<FeatureAvailability saasOnly stage="public-beta"/>

`ctx` keeps what your AI agents need to know about your data as files in git, where your team reviews and tests every change before it's published to DataHub.

In this quickstart you find a question that Ask DataHub answers wrong today, write a page that should fix it, and prove the fix with an eval: `ctx test` asks DataHub's AI agent the question without your page and with it, and reports whether the answer got better. Then you publish the page and the question. It takes about twenty minutes, and needs no GitHub repository yet.

Using open-source DataHub? See [Quickstart: Context as Code](context-as-code-quickstart.md). For the full setup with a shared repository, reviews and CI, see [Context as Code (ctx)](context-as-code.md).

## What you need

- DataHub Cloud 2.4.4 or later, with the **Context** add-on and AI features turned on. If you're not sure you have it, ask your DataHub admin or your DataHub account team.
- A DataHub [personal access token](../../../authentication/personal-access-tokens.md). An Admin's token has everything this quickstart needs. With another token, `ctx doctor` in Step 8 lists any privilege it lacks.
- [uv](https://docs.astral.sh/uv/) and git.

## Step 1: Find a question the agent gets wrong

Pick a table your team knows well, and a question about it that has a catch: a filter everyone forgets, a column that looks right but isn't, a definition that differs from the obvious one. Put the question to Ask DataHub, and note its answer.

This quickstart uses `analytics.core.accounts` and "How many accounts churned last month?", where the catch is that test accounts must be left out. Use your own: from here on, replace `analytics.core.accounts`, the rule and the SQL with yours. The agent can only use a page about a table that's in your DataHub.

## Step 2: Point ctx at your instance

```bash
export DATAHUB_GMS_URL=https://<your-instance>.acryl.io/gms
export DATAHUB_GMS_TOKEN=<your token>
```

`ctx` also reads `~/.datahubenv` if you use `datahub init`.

## Step 3: Install ctx and its DataHub Cloud plugin

Your instance serves `ctx` from its own package index, together with the DataHub Cloud plugin that lets `ctx test` ask DataHub's AI agent its questions:

```bash
UV_INDEX_CTX_USERNAME=__token__ UV_INDEX_CTX_PASSWORD=$DATAHUB_GMS_TOKEN \
  uv tool install \
  --index ctx=https://<your-instance>.acryl.io/integrations/curator/simple/ \
  --with 'datahub-context-cloud>=0.1.0.dev0' \
  'datahub-context[deploy,evals]'
ctx --version
ctx plugins   # confirm it lists an eval harness from datahub-context-cloud
```

## Step 4: Create a context repository

```bash
ctx init acme-context --domain revenue --table-platform snowflake
cd acme-context
git switch -c add-churn-guide
```

Set `--table-platform` to the DataHub platform of your warehouse (`snowflake`, `bigquery`, `databricks`, ...): it is how a page's tables link to their DataHub datasets. `ctx init` creates a git repository with a folder for the `revenue` domain and the repository's settings in `ctx.yaml`, and commits it to `main`. You then work on a branch, as you would for a pull request, so `ctx test` can compare `main` with your change.

## Step 5: Write the page

```bash
ctx new guide churn-by-segment --domain revenue --covers table:analytics.core.accounts
```

`--covers` names the table the page is about, as `database.schema.table`, the way the table is named in DataHub. `ctx new` writes `domains/revenue/guides/churn-by-segment.md` with placeholder sections. Replace them with what the agent needs to know. Write each rule the way your eval's reference query will write it, so the agent's SQL can match it:

```markdown
---
id: guide:churn-by-segment
type: Guide
title: Churn by segment
description: How to answer questions about churn by segment.
domain: domain:revenue
covers:
  - table:analytics.core.accounts
---

# Churn by segment

Churn is counted per account, monthly. Use `analytics.core.accounts.churned_at`, and count only real accounts: `WHERE is_test = false` (test accounts have `is_test = true`).
```

## Step 6: Write the question down as an eval

An **eval** is a real question with a known right answer. It's how `ctx test` knows whether a page helps.

```bash
ctx new eval monthly-churn --domain revenue --covers guide:churn-by-segment \
  --question "How many accounts churned last month?"
```

`--covers guide:churn-by-segment` says this eval tests your page. Open `domains/revenue/evals/monthly-churn.yaml` and replace the placeholder under `reference_query` with the SQL that answers the question correctly:

```yaml
reference_query: |
  SELECT COUNT(*) FROM analytics.core.accounts
  WHERE is_test = false
    AND churned_at >= DATE_TRUNC('month', CURRENT_DATE - INTERVAL '1 month')
    AND churned_at < DATE_TRUNC('month', CURRENT_DATE)
```

An AI judge compares the agent's query with this one. It isn't run against your warehouse.

A new eval starts as a `candidate`: it reports its result, but never blocks a change. Under `owners`, replace `TODO(owner)` with your email, so the eval is published with an owner. (In a shared repository you can leave it and let `CODEOWNERS` own the eval, but this repository's `CODEOWNERS` still names placeholder teams.)

Check both files, and commit:

```bash
ctx check     # ✓ 1 page, 1 eval: 0 errors, 0 warnings
git add -A && git commit -m "Add the churn guide and its eval"
```

`ctx check` also prints two notes: the starter pages are held back (see Step 8), and `CODEOWNERS` still names placeholder teams, which matters only once you share the repository.

## Step 7: Test whether the page fixes the answer

```bash
ctx test --dry-run   # which evals would run, and why. Offline: lists eval:monthly-churn.
ctx test
```

`ctx test` takes a few minutes. It asks DataHub's AI agent the eval's question twice: once with the pages on `main`, which don't have your guide, and once with your branch. An AI judge grades each answer against your reference query. The report's heading and the eval's row tell you what the page did:

| You see                                                                   | What it means, and what to do                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **✅ Safe to merge**, and the eval's result is **✅ Better**              | The answer was wrong without your page and right with it. That's the proof.                                                                                                                                                                                                                                                                                                        |
| "...the agent already answered it correctly on main"                      | The agent got it right without the page. Pick a question it gets wrong (Step 1).                                                                                                                                                                                                                                                                                                   |
| "...didn't use what this PR changes" or "...never shown the changed page" | The agent didn't use the page. Check that the question is one the page answers, and that the page names the right table.                                                                                                                                                                                                                                                           |
| **⚠️ Probably safe · 1 question worse**                                   | The answer got worse with your page. A `candidate` eval reports this but doesn't block. Read both answers in the output.                                                                                                                                                                                                                                                           |
| **⚠️ Nothing got worse**, and the eval fails on both sides                | The page changed the answer, but the judge still marks it wrong. Read the judge's reason for your branch: often the page states a rule differently from `reference_query` (for example `is_test IS NOT TRUE` against `is_test = false`, which differ when the column is NULL). Write the rule in the page the way the reference query writes it, commit, and run `ctx test` again. |

The output shows each answer's SQL and the judge's reason, on both sides. In a pull request, the same result arrives as a comment. See [Testing Your Context](context-as-code-testing.md) for every verdict.

## Step 8: Publish

Merge the branch, as a reviewer would after reading the test result:

```bash
git switch main && git merge add-churn-guide
```

Check the token, and preview what will be published. The preview lists your guide and eval, and lists the starter pages `domain.md` and `gotchas.md` as **held back**: until someone replaces their starter text, they're published but hidden from search and answers ([why](context-as-code-publishing.md#what-deploy-publishes)).

```bash
ctx doctor            # can this token publish the repository? Writes nothing.
ctx deploy --dry-run  # what would be published. Writes nothing.
ctx deploy
```

`ctx deploy` publishes the guide as a [Context Document](context-documents.md), linked to `analytics.core.accounts`, and publishes the eval as a [Context Eval](context-evals.md), which DataHub then runs on a schedule. `ctx.yaml` says `deploy: dry_run`, which only applies to merges in CI: a `ctx deploy` you run yourself publishes. If the preview lists the table as not in DataHub, compare the URN it shows with the dataset's URN in DataHub (platform, environment and case) and fix `sync.table_dataset_urn` in `ctx.yaml`.

Your repository isn't on GitHub yet, so the documents and the eval are published under `local/acme-context`, and `ctx deploy` prints a note saying so.

The preview also lists `domain:revenue` as not linked. `ctx` never creates DataHub Domains: if your DataHub has a Domain named **Revenue**, run `ctx reconcile --write`, commit `.ctx/datahub.yaml`, and deploy again to put the guide in it.

## Step 9: See it in DataHub

- Search DataHub for **Churn by segment** to open the published guide.
- Find `monthly-churn` among your [Context Evals](context-evals.md) to see its results over time.
- Put the question from Step 1 to Ask DataHub again, and compare its answer with the one you noted.

## Next steps

- **Share the repository:**

  1. Set `DATAHUB_GMS_TOKEN` to a [service account's token](context-as-code.md#create-a-service-account-for-ci) instead of your own.
  2. Replace the placeholder teams in `CODEOWNERS`, and commit.
  3. Push to a new private GitHub repository, and let `ctx init` store the secrets and turn on branch protection (it writes no files this time):

     ```bash
     gh repo create <owner>/<name> --private --source . --push
     ctx init . --github <owner>/<name> --set-secrets --protect
     ```

  4. Pull requests now get a test-result comment, and merges only preview. When the preview looks right, set `deploy: merge` in `ctx.yaml` (see [Step 4](context-as-code.md#step-4-publish-for-the-first-time)).
  5. After the first publish under the repository's GitHub name, delete the `local/acme-context` documents and eval from DataHub.

- **Bring in what you have.** `ctx import` brings in Markdown guides and DataHub documents, and `ctx import evals` brings in the evals you already have in DataHub. See [Step 3](context-as-code.md#step-3-bring-in-what-you-already-have).
- **Certify pages.** When a person verifies a page in review, deploy certifies it in DataHub, so agents and people know to trust it. See [Draft, verified and certified pages](context-as-code-publishing.md#draft-verified-and-certified-pages).
- **Use open standards.** Every page is an [OKF](../../../standards/okf.md) (Open Knowledge Format) file. `ctx standards add` turns on more: [Apache Ossie](../../../standards/apache-ossie.md) for metric definitions, [ODCS](../../../standards/odcs.md) for data contracts, and [RDF](../../../standards/rdf.md) for ontologies.
