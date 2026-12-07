# Standards documentation sources

This folder holds reviewed version facts, unmodified upstream schemas, and
examples for `docs/standards/`. It does not become part of the public docs site.

Run these commands from the repository root with Python 3.11 or newer and the
packages in `requirements.txt`:

```bash
python docs-website/standards/generate.py
python docs-website/standards/generate.py --standard ossie --check
python docs-website/standards/generate.py --standard okf --check
python docs-website/standards/generate.py --standard agent-skills --check
python -m unittest discover -s docs-website/standards -p 'test_*.py'
```

Omit `--standard` to process every `versions/*.yaml` manifest. The generator
checks schema checksums and schema validity, validates schema-backed, OKF, and Agent Skills examples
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
5. Regenerate, run all three `--check` commands and the unit tests, and format the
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

## OKF: checking a standard without a JSON Schema

The OKF manifest selects `checker: okf`. Its reviewed field facts and sources
come from prose, rather than a machine-discovered schema. Update them together.
`checks/okf.py` checks frontmatter mappings, concept classification, timestamp
syntax, reserved-file restrictions, log dates, and file-relative paths. It keeps
`0.2-original` separate from the offset-requiring `0.2-offset` text. The July 0.2
text uses dates for `stale_after`, `sources[].last_modified`, and `usage_window`
endpoints, and datetimes with optional offsets for `generated.at` and
`verified[].at`. Version 0.3
accepts RFC 3339 dates or offset datetimes. The loader uses YAML 1.2 core scalar
rules, preserves implicit dates as text, and rejects duplicate keys.

These are focused producer checks. They do not cover every optional-family
constraint or run upstream code, computations, executors, or attesters. They
report malformed timestamps even though 0.3 says unexpected field values do not
invalidate a bundle. Broken targets and unknown keys are accepted. Version 0.3
excludes dot paths and external symlinks. External path targets are never read.

Each example is a directory. Its `rules` entry selects the pin it must pass.
An optional `expected_paths` mapping checks resolved paths. The embedded bundle
comes from those exact files. Regression tests retain checks for differences
between historical rule sets without generating a cross-version matrix.

Every fixture's root index must declare a quoted `okf_version`. This is a docs
policy; OKF makes that declaration optional. A 0.3 Markdown file without `type`
is a non-concept. The root index can have bundle frontmatter; nested indexes
and 0.3 logs cannot.

```bash
python docs-website/standards/verify_upstream.py \
  --standard okf --upstream /path/to/okf \
  --related-upstream /path/to/okf-gcp \
  --related-upstream /path/to/knowledge-catalog
```

Related clones are matched by their origin URL. The verifier checks commit and
file existence, line-anchor bounds, and committer metadata. It uses
`git cat-file` for metadata to avoid requesting unavailable blobs in partial
clones. It never runs upstream code. Normal generation and CI need no clones.

## Agent Skills: checking SKILL.md without a JSON Schema

The Agent Skills manifest selects `checker: agent_skills`. Its `rulesets` entry
pins the unversioned spec text, and `checks` links each mechanical rule to that
text. The `versions` entries reconstruct milestones; they are not spec releases.
The page embeds the example folder's files, the milestones, and the checked date.

`checks/agent_skills.py` checks parsed YAML frontmatter, required strings, name
syntax and folder match, character limits, and optional field types. It uses
PyYAML without scalar coercion. Unlike `skills-ref`, it permits YAML flow maps,
requires uppercase `SKILL.md`, rejects empty `compatibility`, and checks flat
string metadata and string `allowed-tools`. It never runs upstream code or
example scripts, and does not test activation, instruction quality, or security.
The 500-line and reference-depth recommendations are not validity checks.

Two portability policies are explicit: only the six documented top-level keys
are accepted (the spec does not explicitly forbid unknown keys), and names use
the table's `a-z`/`0-9` spelling (the prose also says “unicode”). Neither is a
claim that all clients impose those restrictions.

```bash
python docs-website/standards/verify_upstream.py \
  --standard agent-skills --upstream /path/to/agent-skills \
  --related-upstream /path/to/anthropic-skills
```
