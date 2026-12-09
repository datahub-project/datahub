---
title: Testing Your Context
description: "How ctx test checks a change to your context: static tests first, then evals that ask your agent the questions the change could affect, with and without the change."
visible-if:
  showContextHub: true
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Testing Your Context

<FeatureAvailability selfHostedPartial/>

:::info Static tests run anywhere; evals need a harness
The static tests run offline, with any DataHub or none. The evals need an eval harness installed next to `ctx`: DataHub Cloud provides one, or you can write your own. See [What works with open-source DataHub](context-as-code.md#what-works-with-open-source-datahub-and-what-cloud-adds).
:::

`ctx test` runs two kinds of test on a change, in order:

1. **Static tests.** Everything `ctx check` checks: frontmatter against the schemas, references that name nothing, layout, and any other rules your repository turns on. Two rules are off by default: the wording checks, and the rule that a change can't edit an eval together with the page it grades (see [Choosing your rules](context-as-code.md#choosing-your-rules)). They are offline and take seconds. If one fails, `ctx test` stops there and no eval runs. Then a few checks only `ctx test` runs, such as which references a deploy would leave unlinked. If one of these fails, the evals still run, and `ctx test` fails at the end. `ctx check` doesn't run them; `ctx test --static` does.
2. **Evals.** A change to a guide can read perfectly well, pass review, and still send your agent the wrong way. You only find out by asking the agent. The evals do that: `ctx test` asks your agent the questions the change could affect, once with the pages as they are on `main` and once with the change, and reports whether any answer got worse.

`ctx test` runs in CI on every pull request that changes context (the **ctx test** check, `ctx-test`), and you can run the same command locally before you push. `ctx test --static` runs only the static tests, offline, with no credentials. `ctx check` runs the same static checks and can fix some of them (`ctx check --fix`); use it while you edit.

## Evals: the questions it asks

An **eval** is a real question, written the way a person would ask it, with the answer a correct response gives. It lives in the repository as a YAML file, next to the pages it tests. There are two kinds.

A **query eval** checks a question answered with SQL. Its reference is the query that gives the right answer:

```yaml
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
  WHERE u.is_internal = false AND ...
```

A **metadata eval** checks a question about your data rather than in it: who owns a table, which table holds a fact, what a term means. Its reference is the answer in words:

```yaml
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

- **`grading`** says how the answer is graded. `query` compares the agent's SQL with `reference_query` (inline SQL, or the name of a `.sql` file next to the YAML). `answer` compares the agent's answer with `reference_answer`. Use `query` when the right answer is a query, and `answer` for everything else. An `answer` eval also needs `snapshot_date`, the date its answer was true.
- **`covers`** says what the eval tests: pages by id (such as `guide:monthly-active-users`, `policy:pii-retention` or `runbook:restart-loader`), and tables (`table:db.schema.table`).
- **`tier`** says how much it counts. A `candidate` eval is reported on the pull request but never blocks a merge. A `locked` eval runs first and blocks a merge when it gets worse, as long as it has a real owner.
- **`owners`** are the people or groups who answer for the eval. An eval with no real owner never blocks.

Create one with `ctx new eval <name> --domain <domain> --question "..." --covers ...`. It writes a query eval; add `--grading answer` for a metadata eval, which starts with today's `snapshot_date`. The new eval is a `candidate` with the owner `TODO(owner)`, so it reports but never blocks. Write the reference first. When you trust the eval, set `tier: locked` and replace `TODO(owner)` with a real owner, in a pull request of its own. You can also bring in the evals you have in DataHub with `ctx import evals`.

Repositories made by older builds of `ctx` may have query evals whose SQL is under `reference_answer`. They still work. New evals use `reference_query`.

Start with the twenty or so questions your team is actually asked. Add an eval for each rule you add to a page, in the same pull request as the page change, written before the page change so it states what a good answer is. `ctx test` runs a new eval from the pull request's YAML, with and without the page change, so it shows the change as _got better_. An eval that already exists is graded at its default-branch version, so a pull request cannot loosen the eval that grades it. Evals brought in with `ctx import evals` are the exception: by default, `ctx test` grades with the eval's current version in DataHub, including edits made there. To grade every eval from its file in the repository, run `ctx test --evals-from repo`, and add `--evals-from repo` to the `ctx test` step in `.github/workflows/ctx-test.yml`.

## What runs

1. **Pick the evals.** A change to any page can pick evals: a table page, guide, policy, decision, runbook or routing page. An eval runs when its `covers` names a page your change touches, a table that a changed guide, decision or runbook covers, or something a changed policy applies to. Locked evals go first, and at most six run per pull request (`--max-evals` changes it). When more are affected, the pull request comment says how many ran.
2. **Skip changes an agent can't see.** A change that alters how a page is written but not what it says (reordered frontmatter, reflowed whitespace, a renamed `title` key) is reported and not tested.
3. **Ask both sides.** Each eval is asked against your live DataHub twice, with the same agent and the same grader: once with the pages as they are on `main`, once with your change. Copies of the changed pages that the repository has retired are hidden on both sides, so the change is the only difference.
4. **Grade.** An AI judge grades each answer against the eval's reference. For a query eval, it compares the agent's query with `reference_query`. For a metadata eval, it compares the agent's answer with `reference_answer`. Queries are graded, not run against your warehouse.
5. **Retry disagreements.** When the two sides disagree, each side is asked again a few more times, and the majority decides.

`ctx test --dry-run` shows which evals would run, offline, without credentials. Use it before you push.

## The verdict

`ctx test` posts one comment on the pull request. Its heading starts with the verdict, such as `ctx test: Pass · helps`. Then come the static tests' result, with any warnings, and a table of the evals. Under it, each eval that ran has a collapsible block, worst first, with the agent's answer on `main` and with your change (the SQL for a query eval, the text for a metadata eval) and the grader's reason for each side. For a query eval the comment shows the answer's first query that reads a table, the one the grader judges, and says so when the answer holds more than one query. Long answers are shortened; in CI, this run's artifact holds all of it (see [Tips](#tips)). When the harness couldn't show a changed page to the agent, for example because the tenant's default view hides it, the comment lists it as a page that couldn't be tested. A run that stops on the static tests lists the errors instead, and says no eval ran.

| Verdict                 | Exit code | Meaning                                                                                                                                                                                                                                                                |
| ----------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Static tests failed** | 1         | A static test found an error, so no eval ran. Run `ctx test --static`, fix what it reports, and push.                                                                                                                                                                  |
| **Pass**                | 0         | No blocking eval got worse. Evals that got better are listed. A `candidate` eval that got worse is listed too, but doesn't block.                                                                                                                                      |
| **Fail**                | 1         | A blocking eval got worse. Read both answers in the comment before you merge.                                                                                                                                                                                          |
| **Checks failed**       | 1         | The evals ran, but a check that only `ctx test` runs found an error. The comment lists it; fix what `ctx test --static` reports, and push.                                                                                                                             |
| **Inconclusive**        | 4         | A blocking eval did not run, or its result was unclear. This is never a pass.                                                                                                                                                                                          |
| _(no verdict)_          | 3         | The eval harness can't run: no DataHub credentials, or `CTX_HARNESS` names a harness that isn't installed. Nothing is compared.                                                                                                                                        |
| **Baseline**            | 0, or 4   | The pull request changes evals only. Each new or edited eval runs once on `main`, to record where it starts. A new eval failing on `main` is expected; the following page change should show it as _got better_. A baseline never blocks; it exits 4 when nothing ran. |
| **Not checked**         | 0         | No eval ran: the change doesn't alter what an agent reads, or no eval covers the changed pages. Add an eval in the same pull request to test the change.                                                                                                               |
| **Skipped**             | 0         | The evals did not run: no eval harness is installed (see [Troubleshooting](context-as-code.md#troubleshooting)), or the pull request has the `ctx:skip-evals` label (the heading says _evals skipped_).                                                                |

When evals ran, the heading then says whether the change helps:

| After the verdict                      | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **helps**                              | An eval got better with the change.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| **tested**                             | Evals that test the change ran, and at least one passed with it. None got better or worse. An eval that only read the changed page doesn't count.                                                                                                                                                                                                                                                                                                                                                                           |
| **fails with and without this change** | Evals that test the change fail on `main` and with the change, so this run can't show whether it fixes them. When only some do, the heading counts them (_1 of 2 questions fails with and without this change_) and the comment names them. Nothing got worse, but the comment doesn't say _Safe to merge_. Check that the tables the eval asks about are in DataHub, and that its reference is right. If the other evals that test the change already passed on `main`, the comment says this run couldn't show a benefit. |
| **already correct on main**            | The evals that test the change already passed without it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| **changes answers**                    | The agent wrote a different answer with the change. The comment says whether it still passes.                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **read the change**                    | The agent read the changed page, but no answer got better.                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| **eval disagrees with this change**    | An eval's reference still uses the guidance the change replaces. If the change is right, fix that eval in its own pull request.                                                                                                                                                                                                                                                                                                                                                                                             |
| **benefit not measured**               | The evals that ran didn't use what the change says, or the agent was never shown the changed page. Add an eval that does. If an eval that tests the change didn't run, the comment says so and quotes the error.                                                                                                                                                                                                                                                                                                            |

### Evals that need attention

The comment lists evals that can't fully judge a change. They never block it.

- **Candidate eval** or **no owner**: the eval reports but can't block. Set `tier: locked` and a real owner when you trust it.
- **No snapshot date**: an eval graded on a value (`grading: answer`, `number`, `both` or `judge_only`) doesn't say when its reference was true, so a right answer can fail once the data changes. Set `snapshot_date: YYYY-MM-DD` to the date the reference was true, or `stable_source` to a table whose data doesn't change. `ctx check` reports the same evals (`EVL002`). A query eval is graded on its query, so it needs neither.
- **Default grading guidelines**: the eval uses the standard grading rubric. To say what a good answer must and must not contain, write your own under `judge.guidelines`.

## Tips

- **Bulk changes.** A pull request that touches many pages at once, such as one from `ctx upgrade` or a large import, can skip the evals: add the `ctx:skip-evals` label (`ctx check` still runs). Removing the label runs it again.
- **Rate limits.** Both sides run at the same time. If your AI gateway rate-limits, `ctx test --sequential` runs them one after the other.
- **A change no eval covers.** `ctx test --dry-run` and `ctx status` list changed pages that no eval tests. Add an eval for them in the same pull request.
- **After the merge.** `ctx deploy` publishes the evals to DataHub, which runs them on its schedule and keeps their results. See [Evals are published too](context-as-code-publishing.md#evals-are-published-too).
- **Other documents in DataHub count too.** The agent reads everything in DataHub, not only this repository's pages. A document from another source on the same topic, such as another repository's page or an older wiki copy, can change an answer and an eval's result. `ctx reconcile` finds copies of your pages; for documents from other sources on the same topic, decide with their owners which one wins, and retire or rewrite the other.
- **Your data stays out of the repository.** Answers can hold your data, so results go to `~/.cache/ctx/runs/` on the machine that ran `ctx test`, never into the repository. In CI, the **ctx test** workflow attaches them to the run as the `ctx-test-run` artifact, kept 14 days: each try's SQL, the answers and the grader's notes. Anyone who can read the repository can download it, and on a public repository anyone signed in to GitHub can. Pull requests from forks don't upload one.

## Related guides

- [Context as Code (ctx)](context-as-code.md)
- [Publishing to DataHub](context-as-code-publishing.md)
- [Context Evals](context-evals.md)
