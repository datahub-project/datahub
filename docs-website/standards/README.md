# Standards documentation sources

This folder holds version facts, unmodified upstream schemas, and examples for the
pages under `docs/standards/`. `generateDocsDir.ts` excludes `docs-website/`, so this
README and the source files do not become public docs pages.

Run commands below from the repository root. Python 3.11 or newer is supported.

```bash
uv run --with-requirements docs-website/standards/requirements.txt docs-website/standards/generate.py --standard ossie
uv run --with-requirements docs-website/standards/requirements.txt docs-website/standards/generate.py --standard ossie --check
```

Run the focused generator and upstream-verifier regression checks with:

```bash
uv run --with-requirements docs-website/standards/requirements.txt python -m unittest discover -s docs-website/standards -p 'test_*.py'
```

Omit `--standard` to process every `versions/*.yaml` manifest. The generator checks
schema checksums and schema validity, validates each declared example, and writes
the version table, field diffs, current-format reference, example validation matrix,
example blocks, grouped source list, and last-checked line
between named HTML comment markers in the page. `--check` performs the same checks
and fails if any generated block differs, without writing the page. It requires no
upstream checkout or network access once Python dependencies are installed.

## Updating a standard

1. Read the upstream specification, change log, tags, and consumer documentation.
   Update `versions/<standard>.yaml`: label, period, status and reason, defining
   commits, important changes (breaking first, each with its commit), and sources.
   Development labels can change shape without changing their number. Keep earlier
   snapshots when readers may still use them. Do not create a schema for an
   unreleased, planned version.
2. Copy each new schema from a read-only upstream clone using a full commit SHA:

   ```bash
   git -C /path/to/ossie show <full-sha>:core-spec/ossie-schema.json > docs-website/standards/schemas/ossie/<label>@<short-sha>.json
   shasum -a 256 docs-website/standards/schemas/ossie/<label>@<short-sha>.json
   ```

   Record its full `commit`, `upstream_path`, `file`, `id`, `label`, and `sha256` in
   `snapshots`, in chronological order. Preserve the bytes and upstream license
   notices. Do not reformat or edit vendored schemas. Early Ossie snapshots use
   `core-spec/osi-schema.json` instead. The `unversioned` snapshot is the first
   schema, not the earlier specification text, which had no schema.

3. Add or update YAML examples under `examples/<standard>/`. Each manifest entry
   declares its `file` and `schema` snapshot ID. An optional page `marker` embeds
   the example's YAML. All examples appear in the validation matrix. The example itself
   keeps only standard fields. Validation rejects non-JSON values such as YAML
   date objects and non-finite numbers before checking the JSON Schema. This is
   structural validation; it does not run upstream scripts, semantic validators,
   or database queries.
   Set `current_schema` to the snapshot ID for the generated format reference and
   `matrix_schemas` to the ordered snapshot IDs to compare. Include snapshots
   sharing a version label when their validation behavior differs. Every example
   must pass its own declared schema; failures against other matrix pins are
   expected. The matrix shows “Only the version string differs” for version-only
   failures. Otherwise it shows the first structural error and notes a version
   mismatch when present.
4. Update the handwritten migration guidance and compatibility claims. Set
   `last_checked` and `upstream_commit` only after reviewing upstream. Commit dates
   in the generated bibliography come from `commit_metadata`; `last_checked`
   supplies the “Read <date>” suffix. Recheck product docs too.
5. Regenerate, then run `--check` with the commands above. Run the repository's
   Markdown, workflow, and sidebar formatting checks. If formatting changes a
   generated table, fix the generator so regeneration and formatting agree.
6. Verify commit and file links offline with `git cat-file -e <sha>:<path>` against
   the upstream clone. Record every cited commit's date and subject under
   `commit_metadata`, from `git show -s --format='%cs%n%s' <sha>`. Use the commit
   date throughout the history, not the author date. Metadata is stored in the
   manifest so normal generation and CI need no upstream clone. Verify schema
   byte identity, all upstream links, and this metadata with:

   ```bash
   uv run --with-requirements docs-website/standards/requirements.txt docs-website/standards/verify_upstream.py --standard ossie --upstream /path/to/ossie
   ```

   Review the diff before committing.

## Adding another standard

Create `versions/<name>.yaml` following `versions/ossie.yaml`. Set `repository`,
`page` (relative to the repository root), `last_checked`, `upstream_commit`,
`versions`, `snapshots`, and `examples`. Each version records `label`, `period`,
`status`, `reason`, `commits`, `changes`, `sources`, and its `schemas` snapshot IDs.
The page needs exactly one marker pair per generated block:

```markdown
<!-- generated:checked start -->
<!-- generated:checked end -->

<!-- generated:versions start -->
<!-- generated:versions end -->

<!-- generated:fields start -->
<!-- generated:fields end -->

<!-- generated:reference start -->
<!-- generated:reference end -->

<!-- generated:matrix start -->
<!-- generated:matrix end -->

<!-- generated:minimal start -->
<!-- generated:minimal end -->

<!-- generated:sources start -->
<!-- generated:sources end -->
```

Use each embedded example's declared marker name in place of `minimal`. Add the
`reference` and `matrix` blocks when configuring `current_schema` and
`matrix_schemas`. The field diff
compares root properties and JSON Schema `$defs`, including inline properties and
validation constraints. It omits descriptions, titles, examples, comments, schema
IDs, and draft identifiers. It renders rules in plain words. The pinned links on
each comparison provide the exact validation constraints. Unsupported rendering
keywords fail generation so a new schema rule cannot silently disappear.

Breaking rows precede Added rows in every comparison. Removals, new requirements,
and narrowed constraints are breaking. Optional additions and widened rules are
added. Unambiguous removed and added siblings with the same rule appear as one
rename, accounting for renamed definition references. Definitions with the same
properties and unchanged parent rules can pair even when a child rule changes,
provided at least one property rule remains unchanged. A whole-definition row
includes its fields and replaces separate child rows. Ambiguous replacements remain
separate and breaking. This classification cannot infer every semantic rename or
semantic change in prose. A standard without JSON Schemas needs a different
field-diff implementation.

## Ossie schema attribution

The schema files were copied byte-for-byte from `apache/ossie` at the full commits
recorded in `versions/ossie.yaml`. The upstream schema code is Apache-2.0 licensed.
Upstream [LICENSE](schemas/ossie/LICENSE) and [NOTICE](schemas/ossie/NOTICE) accompany
the copies. Specification text and docs had a different license before June 16,
2026; this folder vendors schema files, not those earlier documents.
