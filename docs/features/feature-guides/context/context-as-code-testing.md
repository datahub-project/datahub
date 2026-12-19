---
title: Testing Your Context
description: "How ctx test checks a change to your context: static tests first, then evals that ask your agent the questions the change could affect, with and without the change."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Testing Your Context

<FeatureAvailability selfHostedPartial stage="public-beta"/>

:::info Static tests run anywhere; evals need a harness
The static tests run offline, with any DataHub or none. The evals need an eval harness installed next to `ctx`: DataHub Cloud provides one, or you can write your own. See [What works with open-source DataHub](context-as-code.md#what-works-with-open-source-datahub-and-what-cloud-adds).
:::

`ctx test` runs two kinds of test on a change, in order:

1. **Static tests.** Everything `ctx check` checks: frontmatter against the schemas, references that name nothing, layout, and any other rules your repository turns on. Some rules are off by default, among them the wording checks and the warning for a change that edits an existing eval together with the page it grades (see [Choosing your rules](context-as-code.md#choosing-your-rules)). They are offline and take seconds. If one fails, `ctx test` stops there and no eval runs. Then a few checks only `ctx test` runs, such as which references a deploy would leave unlinked. If one of these fails, the evals still run, and `ctx test` fails at the end. `ctx check` doesn't run them; `ctx test --static` does.
2. **Evals.** A change to a guide can read perfectly well, pass review, and still send your agent the wrong way. You only find out by asking the agent. The evals do that: `ctx test` asks your agent the questions the change could affect, once with the pages at the base revision and once with the change, and reports whether any answer got worse.

`ctx test` runs in CI on every pull request that changes context (the **ctx test** check, `ctx-test`), provided both DataHub secrets are available and the pull request lacks the `ctx:skip-evals` label. CI compares the pull request’s base and head commits. Locally, the default comparison runs from where your branch diverged from the default branch to your working tree, including uncommitted edits. Use `--base` and `--head` to choose specific commits. `ctx test --static` runs only the static tests, offline, with no credentials. `ctx check` runs the first set of checks and can fix some findings (`ctx check --fix`); use it while you edit.

## Evals: the questions it asks

An **eval** is a real question, written the way a person would ask it, with the answer a correct response gives. It lives in the repository as a YAML file, next to the pages it tests. There are two kinds.

A **query eval** checks a question answered with SQL. Its reference is the query that gives the right answer:

```yaml
apiVersion: "1.0"
kind: Eval
id: eval:mau-last-month
question: How many monthly active users did we have last month?
covers:
  - guide:monthly-active-users
owners:
  - analytics-lead@example.com
tier: locked
grading: query
reference_query: >-
  SELECT COUNT(DISTINCT e.user_id) FROM analytics.core.user_events e
  JOIN analytics.core.users u ON u.user_id = e.user_id
  WHERE u.is_internal = false
    AND e.event_type IN ('view', 'search', 'share', 'purchase')
    AND e.event_at >= DATE_TRUNC('month', CURRENT_DATE - INTERVAL '1 month')
    AND e.event_at < DATE_TRUNC('month', CURRENT_DATE)
```

A **metadata eval** checks a question about your data rather than in it: who owns a table, which table holds a fact, what a term means. Its reference is the answer in words:

```yaml
apiVersion: "1.0"
kind: Eval
id: eval:user-events-owner
question: Who owns the user events table?
covers:
  - table:analytics.core.user_events
owners:
  - analytics-lead@example.com
tier: locked
grading: answer
reference_answer: The analytics team (analytics-team@example.com).
snapshot_date: 2026-11-01
```

- **`grading`** says how the answer is graded. `query` compares the agent's SQL with `reference_query` (inline SQL, or the name of a `.sql` file next to the YAML). `answer` compares the agent's answer with `reference_answer`. Use `query` when the right answer is a query, and `answer` for everything else. For an `answer` eval, set `snapshot_date` to the date its answer was true or use `stable_source` for a table that does not change.
- **`covers`** says what the eval tests: pages by id (such as `guide:monthly-active-users`, `policy:pii-retention` or `runbook:restart-loader`), and tables (`table:db.schema.table`).
- **`tier`** says how much it counts. A `candidate` eval is reported on the pull request but never blocks a merge. A `locked` eval runs first and blocks a merge when it gets worse, as long as it has a real owner.
- **`owners`** are the people or groups who answer for the eval. An eval with no real owner never blocks.

Create one with `ctx new eval <name> --domain <domain> --question "..." --covers ...`. It writes a query eval; add `--grading answer` for a metadata eval, which starts with today's `snapshot_date`. The new eval is a `candidate` with the owner `TODO(owner)`, so it reports but never blocks. Write the reference first. When you trust the eval, set `tier: locked` in a pull request of its own, and give it a real owner: replace `TODO(owner)`, or leave it and let its folder's `CODEOWNERS` team own it. On DataHub Cloud, you can also bring in existing evals with `ctx import evals`.

Repositories made by older builds of `ctx` may have query evals whose SQL is under `reference_answer`. They still work. New evals use `reference_query`.

Start with the twenty or so questions your team is actually asked. Add an eval for each rule you add to a page, in the same pull request as the page change, written before the page change so it states what a good answer is. `ctx test` runs a new eval from the pull request's YAML, with and without the page change, so it can show whether the answer improved. An eval that already exists is graded at its base version, so a pull request cannot loosen the eval that grades it. Evals brought in with `ctx import evals` are the exception: by default, `ctx test` grades with the eval's current version in DataHub, including edits made there. To grade every eval from its file in the repository, run `ctx test --evals-from repo`, and add `--evals-from repo` to the `ctx test` step in `.github/workflows/ctx-test.yml`. `ctx upgrade` rewrites that workflow, so add it again after an upgrade.

## What runs

1. **Pick the evals.** A change to any page can pick evals: a table page, guide, policy, decision, runbook, routing, domain or gotchas page. An eval runs when its `covers` names a page your change touches, a table that a changed guide, decision, runbook, domain or gotchas page covers, or something a changed policy applies to; or when the eval belongs to the domain of a changed domain or gotchas page. Locked evals go first, and by default at most six run per pull request: `test.max_evals` in `ctx.yaml` or `--max-evals` changes the limit, and `--all-evals` (the `ctx:all-evals` label in CI) runs every affected eval. When more are affected, the pull request comment says how many ran.
2. **Skip changes an agent can't see.** A change that alters how a page is written but not what it says (reordered frontmatter, reflowed whitespace, a renamed `title` key) is reported and not tested.
3. **Ask both sides.** Each eval is asked against your live DataHub twice, with the same agent and the same grader: once with the pages at the base revision, once with your change. Copies of the changed pages that the repository has retired are hidden on both sides, so the change is the only difference.
4. **Grade.** The harness's grader (on DataHub Cloud, an AI judge) grades each answer against the eval's reference. For a query eval, it compares the agent's query with `reference_query`. For a metadata eval, it compares the agent's answer with `reference_answer`. Queries are graded, not run against your warehouse.
5. **Retry disagreements.** When the two sides disagree, each side is asked twice more, and the majority decides.

`ctx test --dry-run` shows which evals would run, offline, without credentials. Use it before you push.

## The verdict

`ctx test` posts one comment on the pull request, and prints the same report when you run it locally. Its heading starts `ctx test report ·` and a few words for the result, such as `✅ Safe to merge`, `⚠️ Probably safe · 1 question worse` or `❌ Got worse`. Then come a line on what the pull request changes, at most one line explaining the result when the table alone would mislead, and a table of the evals. Under it, a collapsible **Details** block has one part per question, in the table's order (worst first), with the agent's answer on `main` and with your change (the SQL for a query eval, the text for a metadata eval) and the grader's reason for each side. For a query eval the comment shows the answer's main query, the first one that reads a table, which the grader judges, and says so when the answer holds more than one query. Long answers are shortened; in CI, this run's artifact holds all of it (see [Tips](#tips)). When the harness couldn't show a changed page to the agent, for example because the tenant's default view hides it, the comment lists it as a page that couldn't be tested. A run that stops on the static tests lists the errors instead, and says no eval ran.

The heading, and `ctx test`'s exit code:

| Heading                                                                           | Exit code | Meaning                                                                                                                                                                                                                                                                                                    |
| --------------------------------------------------------------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **❌ Static tests failed**                                                        | 1         | A static test found an error, so no eval ran. Run `ctx test --static`, fix what it reports, and push.                                                                                                                                                                                                      |
| **✅ Safe to merge**                                                              | 0         | No eval got worse, and the evals that test the change show it works. Evals that got better are marked **✅ Better** in the table.                                                                                                                                                                          |
| **⚠️ Probably safe**, **⚠️ Nothing got worse**, **⚠️ Nothing that ran got worse** | 0         | No blocking eval got worse, but the run shows less: a `candidate` eval got worse (the heading counts it, such as _· 1 question worse_), or the evals that test the change fail on both sides, didn't use the change, or errored without blocking. The line under the heading says which.                   |
| **⚠️ An eval expects the old guidance**                                           | 0         | An eval's reference still uses the guidance the change replaces. If the change is right, fix that eval in its own pull request.                                                                                                                                                                            |
| **❌ Got worse**                                                                  | 1         | A blocking eval got worse. Read both answers in the comment before you merge.                                                                                                                                                                                                                              |
| **❌ Checks failed**                                                              | 1         | A check that only `ctx test` runs found an error; the evals still ran, or were skipped. The comment lists it; fix what `ctx test --static` reports, and push.                                                                                                                                              |
| **⚠️ Inconclusive**                                                               | 4         | A blocking eval did not run, errored, or gave no clear result, or the run couldn't compare anything (the heading then names the cause). This is never a pass.                                                                                                                                              |
| _(no report)_                                                                     | 3         | The eval harness can't run locally: no DataHub credentials, `CTX_HARNESS` names a harness that isn't installed, or the harness can't run against this DataHub. Nothing is compared. In CI, a run without the DataHub secrets (including a pull request from a fork) skips with a notice instead.           |
| **📋 Baseline**                                                                   | 0, or 4   | The pull request changes evals only. The six-eval limit does not apply. Each new or edited eval runs once on `main`, to record where it starts. A new eval failing on `main` is expected; the following page change should show it as **✅ Better**. A baseline never blocks; it exits 4 when nothing ran. |
| **➖ Not checked**                                                                | 0         | No eval ran: the change doesn't alter what an agent reads, or no eval covers the changed pages. Add an eval in the same pull request to test the change.                                                                                                                                                   |
| **⏭️ Skipped**                                                                    | 0         | The evals did not run: no eval harness is installed (see [Troubleshooting](context-as-code.md#troubleshooting)), or the pull request has the `ctx:skip-evals` label (the heading then reads `ctx test: evals skipped`).                                                                                    |

When the table alone would mislead, the line under the heading says what the run shows about the change: for example, that the questions that test it were already answered correctly on `main`, that they fail on `main` and with the change (_1 of the 2 questions that test this change fails on main and with this PR_), that the agent read the changed page but no answer got better, or that the evals that ran didn't use what the change says. When questions fail on both sides, check that the tables they ask about are in DataHub and that their references are right. `ctx test --json` and the run's `verdicts.json` give the same result as a `helps` value.

### Evals that need attention

The comment lists evals that can't fully judge a change. Candidate evals and evals with no owner never block; the others still block when they get worse.

- **Candidate eval** or **no owner**: the eval reports but can't block. Set `tier: locked` and a real owner when you trust it.
- **No snapshot date**: an eval graded on a value (`grading: answer`, `number`, `both` or `judge_only`) doesn't say when its reference was true, so a right answer can fail once the data changes. Set `snapshot_date: YYYY-MM-DD` to the date the reference was true, or `stable_source` to a table whose data doesn't change. `ctx check` reports the same evals (`EVL002`). A query eval is graded on its query, so it needs neither.
- **Default grading guidelines**: the eval uses the standard grading rubric. To say what a good answer must and must not contain, write your own under `judge.guidelines`.

## Tips

- **Bulk changes.** A pull request that touches many pages at once, such as one from `ctx upgrade` or a large import, can skip the evals: add the `ctx:skip-evals` label (`ctx check` still runs). Removing the label runs it again.
- **Rate limits.** Both sides run at the same time. If your AI gateway rate-limits, `ctx test --sequential` runs them one after the other.
- **A change no eval covers.** `ctx test --dry-run` and `ctx status` list changed pages that no eval tests. Add an eval for them in the same pull request.
- **After the merge.** On DataHub Cloud, once `ctx.yaml` sets `deploy: merge`, `ctx deploy` publishes the evals to DataHub, which runs them on its schedule and keeps their results. See [Evals are published too](context-as-code-publishing.md#evals-are-published-too).
- **Other documents in DataHub count too.** The agent reads everything in DataHub, not only this repository's pages. A document from another source on the same topic, such as another repository's page or an older wiki copy, can change an answer and an eval's result. `ctx reconcile` finds copies of your pages; for documents from other sources on the same topic, decide with their owners which one wins, and retire or rewrite the other.
- **Your data stays out of the repository.** Answers can hold your data, so results go to `~/.cache/ctx/runs/` on the machine that ran `ctx test`, never into the repository. In CI, the **ctx test** workflow attaches them to the run as the `ctx-test-run` artifact, kept 14 days: each try's SQL, the answers and the grader's notes. Anyone who can read the repository can download it, and on a public repository anyone signed in to GitHub can. Pull requests from forks don't upload one.

## Related guides

- [Context as Code (ctx)](context-as-code.md)
- [Publishing to DataHub](context-as-code-publishing.md)
- [Context Evals](context-evals.md)
