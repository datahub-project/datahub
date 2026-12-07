# Standards documentation sources

This folder holds reviewed version facts, unmodified upstream schemas, and
examples for `docs/standards/`. It does not become part of the public docs site.

Run these commands from the repository root with Python 3.11 or newer and the
packages in `requirements.txt`:

```bash
python docs-website/standards/generate.py
python docs-website/standards/generate.py --standard ossie --check
python -m unittest discover -s docs-website/standards -p 'test_*.py'
```

Omit `--standard` to process every `versions/*.yaml` manifest. The generator
checks schema checksums and schema validity, validates examples
against their pins, identifies vendor-documented examples without a matching schema, and writes only the version table,
embedded examples, and last-checked line. `--check` does the same checks without
writing and fails if any generated block differs. No upstream checkout or
network access is needed once the Python dependencies are installed.

## Updating a standard

1. Read the upstream spec, change log, tags, and tool documentation. Update the
   version facts in `versions/<standard>.yaml`, including the reader-facing
   `use` guidance. Preserve reviewed changes, sources, and commit metadata for
   verification even though the page no longer prints a commit list.
2. For a JSON Schema standard, copy each new schema byte-for-byte from a
   read-only upstream clone at a full commit SHA:

   ```bash
   git -C /path/to/ossie show <full-sha>:core-spec/ossie-schema.json > docs-website/standards/schemas/ossie/<label>@<short-sha>.json
   shasum -a 256 docs-website/standards/schemas/ossie/<label>@<short-sha>.json
   ```

   Record its `commit`, `upstream_path`, `file`, `id`, `label`, and `sha256`
   under `snapshots`. Keep older pins when their validation behavior matters.
   Early Ossie schemas use `core-spec/osi-schema.json`. Do not create a schema
   for a planned release or reformat vendored files.

3. Add or update examples under `examples/<standard>/`. Ossie YAML entries
   declare their `schema` snapshot ID. JSON examples set `language: json`.
   A vendor-documented shape with no matching upstream schema declares a
   `documentation` source instead; output labels it `DOCUMENTED`, never `PASS`.
   An optional `marker` embeds the exact file. Validation rejects non-JSON values, including YAML date objects and
   non-finite numbers, before checking the schema. It does not execute SQL or
   run upstream code or semantic validators.
   To embed YAML inside a runnable command, use a `template` containing exactly
   one `{example}` placeholder and set `display_language` for the command fence.
   Validation still checks the original example file before rendering the template.
4. Update handwritten migration guidance, dated tool support, and the short,
   grouped source list. Each version section keeps one `Source` link. Link the
   upstream change log near the version table. Set `last_checked` and
   `upstream_commit` after reviewing upstream and product docs.
5. Regenerate, run both `--check` commands and the unit tests, and format the
   changed Markdown through the repository's Gradle tasks. Run `--check` again
   after formatting. Generated blocks must stay current after Prettier.
6. Verify schema bytes, upstream links, and recorded commit metadata against
   read-only clones with the commands below. `commit_metadata` records the
   committer date and subject, not the author date. Review the diff.

## Generated markers

A page needs exactly one ordered pair for each generated block it uses:

```markdown
<!-- generated:checked start -->
<!-- generated:checked end -->

<!-- generated:versions start -->
<!-- generated:versions end -->

<!-- generated:minimal start -->
<!-- generated:minimal end -->
```

Use each embedded example's declared marker in place of `minimal`. Field diffs,
format references, validation matrices, and bibliographies are not generated.

## Ossie schema attribution and verification

The schemas are byte-for-byte copies from `apache/ossie` at the commits in
`versions/ossie.yaml`. Upstream [LICENSE](schemas/ossie/LICENSE) and
[NOTICE](schemas/ossie/NOTICE) accompany the Apache-2.0 schema code. This folder
does not vendor the specification text, whose earlier license differed.

```bash
python docs-website/standards/verify_upstream.py \
  --standard ossie --upstream /path/to/ossie \
  --related-upstream /path/to/ossie-converters
```
