---
title: Publishing to DataHub
description: "What ctx deploy publishes to DataHub, pages and evals, how git stays the record, how drift is reported, how copies are retired, and how pages are certified."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Publishing to DataHub

<FeatureAvailability selfHostedPartial stage="public-beta"/>

:::info Publishes to any DataHub
`ctx deploy` publishes pages to open-source DataHub and to DataHub Cloud. Publishing evals for DataHub to run, and certifying pages, need DataHub Cloud. See [What works with open-source DataHub](context-as-code.md#what-works-with-open-source-datahub-and-what-cloud-adds).
:::

Once `ctx.yaml` sets `deploy: merge`, each merge to `main` publishes the repository's pages to DataHub, through the **ctx deploy** workflow. A new repository starts with `deploy: dry_run`, so merges only preview what would be published until you change that (see [Publish for the first time](context-as-code.md#step-4-publish-for-the-first-time)). The DataHub MCP server, your own agents and, on DataHub Cloud, Ask DataHub then read them from DataHub. On DataHub Cloud, the plugin also publishes evals by default. This page explains what a published page looks like, how evals are published, how git stays the record, and how to retire the copies of your pages that already exist in DataHub.

## What deploy publishes

`ctx deploy` runs DataHub's own GitHub documents connector over the repository checkout. No GitHub App or ingestion source is needed on the DataHub side. Each page becomes a [Context Document](context-documents.md):

| From the page                             | In DataHub                                                                                                                                                                                                                                                      |
| ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `title` and the body                      | The document's title and text                                                                                                                                                                                                                                   |
| `type` (Guide, Table, Policy, ...)        | The document's type                                                                                                                                                                                                                                             |
| `owners`                                  | Technical owners: an email, a user id, a `urn:li:corpuser:` or `urn:li:corpGroup:` URN, or a GitHub `@user` or `@org/team`. A page that names none takes its owners from `CODEOWNERS` (see below).                                                              |
| `tags`, `glossary_terms`                  | Tags and glossary terms. A term name is the glossary term DataHub has by that name (with `okf: false`, the name is taken as the term's id).                                                                                                                     |
| `domain`                                  | The DataHub Domain linked to that repository domain                                                                                                                                                                                                             |
| `covers`, `related`                       | Related assets: the datasets of the tables the page names, and the pages it relates to                                                                                                                                                                          |
| Metrics, in a semantic model or on a page | DataHub Metrics and Semantic Models, in lineage next to the tables they read. A metric whose expression is still `TODO(expression)` is not published. See [Metrics](context-as-code.md#metrics).                                                                |
| The frontmatter                           | The document's OKF properties (`okfProperties`): the page's OKF id, type, description, status and verified stamp, and the frontmatter as written. Each key is also a `fm.<key>` custom property, such as `fm.status`, which DataHub search and filters can use. |

With OKF on (`okf: true`), every owner, tag and term a page's frontmatter gives it is attributed to the file it came from, so DataHub can tell the values git manages from values added in DataHub. Owners that come from `CODEOWNERS` are marked as coming from source control instead.

Before publishing, deploy looks up every owner of every page, metric and semantic model in DataHub:

- An email or URN DataHub has no user or group for yet is linked as written, and shows once DataHub has it.
- A bare user id DataHub has no user for, or a value that names no one (such as `Jane Doe`), is not linked: it stays in the document's frontmatter record, and the deploy log, `ctx deploy --dry-run` and the CI job summary list it. Once DataHub has the owner, the next deploy links it, unless the page is kept with `--keep`.
- A GitHub `@user` or `@org/team` is looked up as a DataHub user or group; map names that differ under `owners.map` in `ctx.yaml`. One that matches nothing is listed.
- A placeholder (`TODO(owner)`, or the teams `ctx init` writes in `CODEOWNERS`: `@TODO/<domain>-owners` and `@context-admins`) is skipped quietly.

If DataHub can't be asked (the token can't view users, or the lookup fails), deploy warns and links owners written as an email or URN as they are. An unknown glossary term is kept in the frontmatter record and not linked.

**Folder documents.** Deploy also publishes one document for the repository and one for each folder that holds pages, so DataHub shows your pages in the repository's folder tree. They carry no text of their own.

**Starter pages.** In each domain, `ctx init` writes a `domain.md` (the domain's scope and owners) and a `gotchas.md` (cross-table gotchas), each with one line of starter text. Until you replace that text, deploy publishes the page as unpublished, so starter text never shows up in DataHub search or answers, and the deploy log and `ctx deploy --dry-run` list it as held back. Write the page's text, or delete the file. The body decides: owners or other frontmatter alone don't count, so a `domain.md` with real owners and the starter text is still held back. A starter page certified in DataHub stays published. Pages in the domain publish as usual. If an earlier deploy published the starter pages, the first deploy with this behaviour unpublishes them, once.

**Linking tables.** A page names tables by id, such as `table:analytics.core.users`. Tell `ctx` which DataHub datasets those ids are, once, under the `sync:` key in `ctx.yaml` (`ctx init --table-platform` writes it):

```yaml
sync:
  table_dataset_urn: urn:li:dataset:(urn:li:dataPlatform:snowflake,{fqn},PROD)
```

The link is what puts a page in front of an agent that is working with the table: looking up a dataset in DataHub returns the pages linked to it, and the agent's SQL tools include them as guidance for that table. A page that isn't linked is still published and still found by search, but only when its words match the question. If you add the setting after your pages are already published, the next deploy links them; their files don't need to change.

Each deploy, including `ctx deploy --dry-run`, checks the links before it writes anything:

- With no `sync.table_dataset_urn`, it lists the table references it cannot link.
- It looks up every dataset the template produces and lists those DataHub doesn't have, with the URN it tried. A wrong platform, environment or case is the usual cause. These links are still written, so fix the template and deploy again.
- A link from a page to itself, such as a table page that `covers` its own table, is skipped and named in one line. A link value that isn't a URN DataHub can read is left out and listed with its file.

**Each page keeps its document.** A document's identity is recorded in the repository's identity map, `.ctx/datahub.yaml`. Moving or renaming a page keeps its DataHub document, with its usage and history, when `ctx` makes the move. If a page sits in the wrong type's folder, for example a guide you retyped as a table, `ctx check` names it and says whether it can be moved; `ctx check --fix --move <path>` moves that page into its type's folder and keeps its document. A page that was never published keeps the document identity of the path it was first given, so its DataHub document ID can still show the old path; that's expected. `ctx` moves only the pages you name, and refuses, saying why, to move a page that links other files or is linked to by path, an eval, or a page in a subfolder; move those by hand.

## Evals are published too

:::note DataHub Cloud
Publishing evals needs DataHub Cloud and its `ctx` plugin. Without them, deploy publishes the pages, skips the evals, and says so in one line. It isn't an error.
:::

After the pages, `ctx deploy` publishes the repository's evals to DataHub as [Context Evals](context-evals.md). DataHub then runs them on its schedule and keeps their results, and the repository stays the one place they are defined. Pull requests still test changes with the evals as written in the repository, except evals imported from DataHub, which `ctx test` runs from DataHub's definition unless you pass `--evals-from repo` (see [Testing Your Context](context-as-code-testing.md#evals-the-questions-it-asks)).

- **Imported evals are updated, not copied.** An eval you brought in with `ctx import evals` is updated in place, keeping its history. Any other eval is created on its first deploy and updated after that.
- **Removed evals are retired.** An eval deleted from the repository, or set to `tier: retired`, is soft-deleted in DataHub with its history kept, so it can be restored. Only evals this repository published are retired; evals created in DataHub, or published by another repository, are never touched. The same limit as for copies applies (see [Retire copies of your pages](#retire-copies-of-your-pages)): over it, the deploy writes no eval and fails with exit code 1, after the pages are published.
- **DataHub edits are put back.** Deploy writes only evals that changed, and a field edited in DataHub on a published eval is put back from the repository on the next deploy, like a page.
- **Which agent answers.** An eval runs against DataHub's built-in agent, unless its `target_agent` names a [custom agent](../agents.md).

This is on by default. Set `evals: false` on the `datahub` target in `ctx.yaml` to leave DataHub's evals alone:

```yaml
publish:
  targets:
    - datahub:
        evals: false
```

`ctx import evals` sets `evals: true` when the target doesn't set it, so deploy publishes the evals it imported and puts back edits made to them in DataHub. Set `evals: false` to leave them to DataHub. In a repository whose evals were imported but whose `datahub` target doesn't set `evals`, `ctx upgrade` adds `evals: false`, with a comment, so that upgrading doesn't replace fixes made to them in DataHub.

**Eval owners.** An eval's owners resolve like a page's (see [What deploy publishes](#what-deploy-publishes)): an email or URN, a DataHub user id, or a GitHub `@user` or `@org/team`, and an eval that names no owner takes its owners from `CODEOWNERS`. Deploy leaves out an owner that names no DataHub user or group, with a warning, and adds it on a later deploy once it exists. Owners added in DataHub are kept.

The deploy token needs privileges to publish evals and to set their owners. When one is missing, the deploy says which: it publishes the pages and skips the evals with a warning, or fails with exit code 3.

To check a token before it deploys anything, run `ctx doctor`. It asks DataHub what the token can do for this repository (create and edit its pages, unpublish copies, publish evals) and lists any missing privilege and whom to grant it to. It writes nothing. `ctx init … --set-secrets` runs the same check, and so does every deploy before it writes.

## Git is the record

The rule is simple: **DataHub serves what merged.** A change to a published page belongs in a pull request.

- **Changes made in DataHub are replaced.** If a page's title, text, owners, tags or glossary terms are changed directly in DataHub, the next deploy puts the repository's version back, even if the file did not change. The deploy log names each page and who last edited it in DataHub. The replaced version stays in the page's history in DataHub, so nothing is lost.
- **Values added in DataHub are listed, not removed.** An owner, tag or term someone added in DataHub that the file doesn't have is reported, so you can add it to the file or remove it in DataHub.
- **To keep a change made in DataHub,** copy it into the repository in a pull request. For one deploy, you can also keep it in DataHub: run the **ctx deploy** workflow by hand with `publish` checked and the `keep` input set (page paths separated by spaces, or `all`), or run `ctx deploy --keep <path>`. Without `publish`, a hand run is a dry run and writes nothing.

By default, make edits in git. If your deployment uses `write_back` in proposals mode, deploy can preserve edits while their pull requests are open.

### Drift checks

The **ctx drift** workflow runs every hour. It runs `ctx deploy --check`, which compares every published page with its file and writes nothing. While `ctx.yaml` sets `deploy: dry_run`, there is nothing published to compare, so the check passes and leaves the issue alone. When DataHub differs from the repository, the workflow opens or updates one GitHub issue, **DataHub differs from the repo**. It closes the issue when DataHub matches again. The same workflow keeps a second issue, **ctx tooling is out of date**, open while `ctx upgrade` would update the repository's workflows.

The issue has one collapsible section per page that differs. Each section shows:

- what changed (title or text, owners, tags, glossary terms) and who last edited the text in DataHub, when DataHub records it;
- the text as a diff: lines starting with `-` are the repository's, lines starting with `+` are DataHub's;
- the title in each, when it differs;
- the owners, tags and glossary terms only the repository has, and those only DataHub has.

The next deploy puts the repository's version back. To keep an edit made in DataHub, copy its `+` lines (and any owners, tags or terms you want) into the file and merge the pull request.

The `+` side is DataHub's text, which the repository doesn't have. By default the issue includes the text, titles, owners, tags and terms only when the GitHub repository is private (an enterprise-internal repository is not). In a public or internal repository, or when the workflow can't tell, each section lists only which fields differ and who edited, so text written in DataHub never lands in a public issue or run log. To change this, set `drift_diff` on the `datahub` target in `ctx.yaml`:

```yaml
publish:
  targets:
    - datahub:
        drift_diff: private_only # default: show DataHub's text only in a private repository
        # drift_diff: always       # show it in any repository
        # drift_diff: never        # never show it; run ctx deploy --check --diff locally instead
```

A GitHub issue holds at most 65,536 characters, so a long diff is cut: a page's text after 200 lines or 12,000 characters, owners, tags and terms after 20 per field, and the pages that don't fit. Each cut says how much was left out. Run the check locally to see all of it:

```bash
ctx deploy --check          # exit 0: DataHub matches the repository; exit 1: it differs, and the pages are listed
ctx deploy --check --diff   # the same, plus what differs on each page, uncut (always in full on your own machine)
```

`--diff` works only with `--check`. With `--json`, `edited_in_datahub.diff` holds the same data per page.

Repositories created with an earlier `ctx` get the diff in the issue on the next hourly run, as plain text and following `drift_diff` as if the repository were public. Run `ctx upgrade` to refresh `.github/workflows/ctx-drift.yml` for the collapsible sections.

To turn the hourly check off, delete `.github/workflows/ctx-drift.yml` and set `drift_check: false` on the `datahub` target in `ctx.yaml`.

### Removing a page

Delete the file in a pull request. On merge, deploy soft-deletes its document in DataHub, so it no longer shows in search or answers.

## Retire copies of your pages

Copies of your pages often exist in DataHub already: an earlier import, a pasted wiki page, a document someone wrote before the repository existed. Agents can find a copy as easily as the page, so copies are retired when the page is published.

1. **Find them.** `ctx reconcile` compares every document in DataHub with your pages and sorts each one: a copy of a page, a possible copy for an owner to decide, or not a copy. It writes nothing to DataHub. Its report starts with one line saying what needs action, then two tables, and, when there are any, sections on conflicts and on document kinds `ctx.yaml` doesn't classify. **Needs action** lists copies to retire, possible copies for an owner to decide, and DataHub documents worth importing into the repository; it says "Nothing." when there are none. **For information** counts the pages compared, which already have a DataHub document and which are new, and the documents `ctx` leaves alone: other repositories' documents, kinds your `ctx.yaml` doesn't adopt, and semantic anchors. Those rows need nothing from you.
2. **Decide.** `ctx reconcile --write` records the result in `.ctx/datahub.yaml`. Exact copies go under the page's `supersedes`; possible copies go under `review` for an owner to move to `supersedes` or `keep`. Commit the file in a pull request.
3. **Retire.** The next deploy unpublishes every document listed under `supersedes`. `ctx` unpublishes copies and never deletes them, so this is reversible in DataHub.

A deploy that publishes stops before writing anything if it would unpublish more than 25 copies at once, and `ctx deploy --dry-run` fails the same way. A merge under `deploy: dry_run` only warns, because it unpublishes nothing. For a first deploy or a large cleanup, check the list with `ctx deploy --dry-run --max-retire <n>`. Then raise the limit for one run: run the **ctx deploy** workflow by hand with `publish` checked and the `max_retire` input raised, or run `ctx deploy --max-retire <n>`.

**Moving a whole DataHub instance to git** for the first time, with sources that already publish documents? `ctx cutover plan` prints the steps for an admin: which sources to turn off, how to keep existing document URNs, and the order to publish and retire in. It changes nothing.

## Draft, verified and certified pages

A page can say how far along it is, and `ctx.yaml` decides what that means for publishing and [certification](certification.md):

```yaml
lifecycle:
  default_status: stable # a page with no status
  publish:
    min_status: draft # stable: hold draft pages back
    require_verified: false # true: publish only pages a person verified as they now read
  certification:
    requires: [human_verified] # what a page needs to be certified; no list: ctx certifies nothing
    on_content_change: flag # certified, then the text changed: keep | flag | revoke
```

- **Status.** A page's `status` is `draft`, `stable` or `deprecated`. With `min_status: stable`, only `stable` and `deprecated` pages are published. A page the policy holds back is published as unpublished, and published again once it qualifies.
- **Verified.** To vouch for a page, add `verified: {by: human:<you>, at: 2026-11-13T12:00:00Z}` to its frontmatter (`at` is an ISO 8601 date and time with a UTC offset; a date alone fails `ctx check`) in the pull request that settles its text. `<you>` is your DataHub user id, the `<id>` in `urn:li:corpuser:<id>` (with single sign-on this is often your email); the user's URN, or an email only one DataHub user has, also works. The reviewer approves the stamp along with the content. A later change to the text ends what the stamp covers. A pull request that only adds a stamp still runs the evals, since a verified page can rank differently.
- **Certified.** Certification is off until `requires` lists what a page needs: `human_verified` (a person's stamp covers the current text) and, optionally, `stable` (its status is stable). `ctx init` writes `requires: [human_verified]`. Deploy then certifies in DataHub each page that meets every condition. DataHub records the deploy token's user as the certifier; the certification's note names the person who verified the page. A stamp by the deploy token's own user is never certified, since a token can't vouch for its own user: CI should deploy with a service account's token (see [Step 2](context-as-code.md#step-2-create-the-repository)). The token needs the **Certify** privilege on documents, which `ctx doctor` checks. When a certified page's text changes later, or it stops meeting the conditions, `on_content_change` decides whether the certification is kept, flagged for someone to verify again, or revoked.
- **`from_verified`.** Older repositories may set `certification.from_verified: true`. It still works, as a deprecated way to write `requires: [human_verified]` (`false` means no conditions). `ctx check` warns about it (`LIF001`), and `ctx upgrade` rewrites it.
- **Not certified?** Every page with a stamp that deploy did not certify is listed with the reason, in the deploy log and in `ctx deploy --dry-run`: the stamp predates the last change, the person is not a DataHub user, the stamp names the deploying account's own user, the token lacks Certify, the page is held back, and so on.

A domain can set its own `lifecycle` under `domains.<domain>` in `ctx.yaml`; it overrides only the keys it sets. `ctx explain lifecycle` describes the full policy.

## Related guides

- [Context as Code (ctx)](context-as-code.md)
- [Testing Your Context](context-as-code-testing.md)
- [Context Documents](context-documents.md)
- [Certification](certification.md)
