# bump_schema_versions.py

A pre-commit CLI tool that automatically bumps `schemaVersion` annotations on PDL aspect files whenever their content — or the content of any record/enum/typeref they depend on (via `includes` **or** as a field type) — changes **incompatibly** relative to the base branch. Purely additive, backward-compatible changes (see [Backward-compatible changes](#backward-compatible-changes-are-not-bumped)) are left untouched.

## Why this exists

DataHub's metadata model is defined in PDL files under `metadata-models/src/main/pegasus/`. Each **aspect** file carries a `schemaVersion` field inside its `@Aspect` annotation. This version must be incremented whenever the aspect's schema changes so that downstream consumers (schema registries, compatibility checks, migration tooling) can detect and react to the change. The `schemaVersion` is optional and when
missing, defaults to 1.

Without automation this is easy to forget, especially for **implicit** changes — where a shared record, enum, or typeref is modified and every aspect that depends on it is silently affected. Two flavors of dependency are tracked:

- `record X includes Y` — the historical case (shared base records like `TimeseriesAspectBase`).
- Field-type references — e.g. `record X { schedule: optional Y }`. If `Y` is modified, `X` must be bumped even though no `includes` relationship exists. This catches cases like `DataHubIngestionSourceInfo` referencing `DataHubIngestionSourceSchedule`, where both live in the same namespace and no import is needed.

## Usage

Run from the repository root:

```
python3 scripts/bump_schema_versions.py [OPTIONS]
```

### Options

| Flag                   | Default       | Description                                                                                                       |
| ---------------------- | ------------- | ----------------------------------------------------------------------------------------------------------------- |
| `--base-branch BRANCH` | auto-detected | Branch to compare against. Auto-detected from `origin/HEAD`; falls back to `$MAIN_BRANCH` env var, then `master`. |
| `--dry-run`            | off           | Preview changes without writing any files.                                                                        |
| `--verbose` / `-v`     | off           | Show per-file reasoning (why each file was skipped or bumped).                                                    |
| `-h` / `--help`        | —             | Show help and exit.                                                                                               |

### Environment variables

| Variable      | Default                            | Description                                                                                       |
| ------------- | ---------------------------------- | ------------------------------------------------------------------------------------------------- |
| `PDL_ROOTS`   | `metadata-models/src/main/pegasus` | Colon-separated list of PDL source roots to scan. Useful when PDL files live in multiple modules. |
| `MAIN_BRANCH` | `master`                           | Base branch fallback when `origin/HEAD` is not configured locally.                                |

**Example — multiple PDL roots:**

```bash
PDL_ROOTS="metadata-models/src/main/pegasus:other-module/src/main/pegasus" \
  python3 scripts/bump_schema_versions.py
```

**Pre-commit hook with custom roots:**

```yaml
- repo: local
  hooks:
    - id: bump-schema-versions
      name: Bump PDL schema versions
      entry: python3 scripts/bump_schema_versions.py
      language: python
      types: [file]
      pass_filenames: false
      env:
        PDL_ROOTS: "metadata-models/src/main/pegasus:other-module/src/main/pegasus"
```

### Examples

```bash
# Normal run — bumps all affected aspects in place
python3 scripts/bump_schema_versions.py

# Preview what would be bumped without touching any files
python3 scripts/bump_schema_versions.py --dry-run

# Verbose preview — shows skipped files and reasons
python3 scripts/bump_schema_versions.py --dry-run --verbose

# Compare against a non-default base branch
python3 scripts/bump_schema_versions.py --base-branch master

# Short verbose flag
python3 scripts/bump_schema_versions.py -v
```

## How it works

### Step 1 — Find changed PDL files

```
git diff --name-only --diff-filter=ACM <base-branch> -- *.pdl
```

This captures added, copied, and modified PDL files relative to the base branch, including uncommitted staged and unstaged changes. **Untracked files** (not yet `git add`ed) are not detected.

### Step 2 — Build the dependency graph

All PDL files under `metadata-models/src/main/pegasus/` are scanned once to build a **reverse dependency map**: for every record/enum/typeref, which files depend on it?

Two kinds of edges are recorded:

**1. `includes` clauses.**

```pdl
namespace com.linkedin.dataset
import com.linkedin.timeseries.TimeseriesAspectBase

record DatasetUsageStatistics includes TimeseriesAspectBase { ... }
```

**2. Field-type references** — direct, optional, generic, union members, and types inside inline records.

```pdl
namespace com.linkedin.ingestion

record DataHubIngestionSourceInfo {
  schedule: optional DataHubIngestionSourceSchedule   // same-namespace ref
}
```

Short names are resolved to FQNs via the file's `import` statements, with the file's own `namespace` as fallback (this is how same-namespace refs like the example above are resolved without needing an explicit import). Identifiers inside strings, comments, `@Annotation = {...}` values, and `import` lines are excluded from the scan.

### Step 3 — Transitive propagation (BFS)

Starting from the directly changed files, the tool does a breadth-first search through the reverse dependency graph to find every file that (directly or transitively) depends on any changed record. From that reachable set, only files with an `@Aspect` annotation are eligible for a version bump.

```
TimeseriesAspectBase.pdl  ← changed
  └─ included by DatasetUsageStatistics.pdl  (aspect → bumped)
  └─ included by DatasetProfile.pdl          (aspect → bumped)
  └─ included by ChartUsageStatistics.pdl    (aspect → bumped)
  └─ ...

DataHubIngestionSourceSchedule.pdl  ← changed (non-aspect)
  └─ used as field type in DataHubIngestionSourceInfo.pdl  (aspect → bumped)
```

### Backward-compatible changes are not bumped

`schemaVersion` exists so that migration tooling can detect when data stored at an older version needs transformation before it can be read at the newer version. A change that is purely **additive** leaves every previously-serialized aspect valid and complete, so it requires no migration — and therefore no bump. This matches the Additive vs Breaking taxonomy in [`report_aspect_changes.py`](report_pdl_aspect_changes.md): only breaking changes require a version hop.

Before a changed file is considered for bumping (and before it can cascade a bump into dependents), the tool checks whether its only diff vs the base branch is backward-compatible. If so, the file is ignored exactly like a comment-only change.

A change is treated as backward-compatible when **all** of the following hold (aligned with the report tool's `fields()` / Additive bucket):

- Every field present on the base branch keeps the same name, type, and optional-ness (field **defaults** are ignored, matching the report).
- Every field's `@Searchable`, `@Relationship`, `@SearchableRef`, `@TimeseriesField`, and `@TimeseriesFieldCollection` annotations are unchanged (see [Reindex-relevant annotations](#reindex-relevant-annotations) below). All other field annotations (e.g. `@deprecated`, `@compliance`, `@UrnValidation`) are ignored.
- Every newly added record field is declared `optional`.
- Every enum symbol present on the base branch is still present (new symbols may be added).
- `includes` clauses are unchanged.
- The `@Aspect` annotation is unchanged **except** for `schemaVersion` itself (this is what lets a maintainer intentionally remove a version that was bumped for an additive-only change — e.g. CorpUserInfo / #18278).

Anything else — removing or renaming a field, changing a field's type, flipping optional↔required, adding a non-optional field, removing an enum symbol, changing/adding/removing a reindex-relevant annotation on an existing field, or any construct the conservative parser cannot model (e.g. `typeref`) — is treated as a real change and bumps normally. The detector **fails closed**: any parse ambiguity resolves toward bumping, because a missed bump (and its skipped migration) is far more dangerous than an unnecessary one.

**Bump by hand for a field derived from, or kept in sync with, other fields** (like `domainAssociations` in `Domains`). The tool treats such a field as additive, but after a rollback an older version keeps the stored fields it doesn't define when it writes an aspect at the same `schemaVersion`. It would keep the stale copy while it changes the field's source. A bump makes the older version drop the field instead.

#### Reindex-relevant annotations

`schemaVersion` also has to catch changes that don't alter a field's serialized shape at all but do
change how it's indexed. `@Searchable`, `@Relationship`, and `@SearchableRef` drive Elasticsearch
field/graph-edge mapping; `@TimeseriesField` and `@TimeseriesFieldCollection` drive timeseries field
indexing. Changing one of these on an existing field — e.g. flipping a `@Searchable` `fieldType`
from `KEYWORD` to `TEXT` — requires a reindex, so it is bump-worthy even though the field's PDL type
and optionality never moved. This whitelist (`BUMP_WORTHY_ANNOTATIONS` in the script) is intentionally
narrow: every other field annotation continues to be parsed-and-discarded exactly as before, so it
never enters the bump decision.

### Step 4 — Bump the version

For each affected aspect:

| Situation                                     | Action                                   |
| --------------------------------------------- | ---------------------------------------- |
| File is new (not on base branch)              | Already defaults to `1`; no write needed |
| `schemaVersion` absent on base branch         | Treat base version as `1`; bump to `2`   |
| `schemaVersion` present on base branch        | Bump to `base_version + 1`               |
| Current file already has the expected version | Skip (idempotent)                        |

The annotation is updated in place, preserving existing formatting:

**Before:**

```pdl
@Aspect = {
  "name": "globalTags"
}
```

**After (first change):**

```pdl
@Aspect = {
  "name": "globalTags",
  "schemaVersion": 2
}
```

**After (trailing-comma style, e.g. timeseries aspects):**

```pdl
@Aspect = {
  "name": "datasetUsageStatistics",
  "type": "timeseries",
  "schemaVersion": 2
}
```

## Output

Each processed file prints one line:

```
BUMP  <path>  v<old> → v<new>  [<reason>]
SKIP  <path>  (reason)          ← only with --verbose
```

Reason labels:

- `[direct change]` — the aspect file itself was modified
- `[implicit (depends on changed record)]` — a record/enum/typeref this aspect depends on (via `includes` or as a field type) was modified

### Example output

```
Comparing against branch: master
Found 1 directly changed PDL file(s):
  metadata-models/src/main/pegasus/com/linkedin/timeseries/TimeseriesAspectBase.pdl

BUMP  metadata-models/.../chart/ChartUsageStatistics.pdl         v1 → v2  [implicit (depends on changed record)]
BUMP  metadata-models/.../common/Operation.pdl                    v1 → v2  [implicit (depends on changed record)]
BUMP  metadata-models/.../dashboard/DashboardUsageStatistics.pdl  v1 → v2  [implicit (depends on changed record)]
BUMP  metadata-models/.../dataset/DatasetProfile.pdl              v1 → v2  [implicit (depends on changed record)]
BUMP  metadata-models/.../dataset/DatasetUsageStatistics.pdl      v1 → v2  [implicit (depends on changed record)]
...

Summary: 9 bumped, 0 skipped, 0 errors
```

## Exit codes

| Code | Meaning                                  |
| ---- | ---------------------------------------- |
| `0`  | Success (including "nothing to bump")    |
| `1`  | One or more files could not be processed |

## Pre-commit integration (planned)

Add to `.pre-commit-config.yaml`:

```yaml
- repo: local
  hooks:
    - id: bump-schema-versions
      name: Bump PDL schema versions
      entry: python3 scripts/bump_schema_versions.py
      language: python
      types: [file]
      pass_filenames: false
```

## Scope and limitations

- Only PDL files under PDL_ROOTS (or default `metadata-models/src/main/pegasus/`) are scanned for the include graph.
- Only records with an `@Aspect` annotation get a version bump; plain records and union types are skipped.
- Backward-compatible changes (additive optional fields, added enum symbols, new type definitions) do not bump — see [Backward-compatible changes](#backward-compatible-changes-are-not-bumped). The backward-compatibility check is intentionally conservative and models only records and enums; it fails closed (bumps) on anything it cannot parse, so it never waves through a change it does not fully understand.
- Deleted aspects (files removed in the diff) are not processed.
