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
python docs-website/standards/generate.py --standard rdf --check
python docs-website/standards/generate.py --standard odcs --check
python docs-website/standards/generate.py --standard overview --check
python -m unittest discover -s docs-website/standards -p 'test_*.py'
```

Omit `--standard` to process every `versions/*.yaml` manifest. The generator
checks schema checksums and schema validity, validates schema-backed, OKF, Agent Skills, and ODCS examples
against their pins, checks RDF parsing and integrity, identifies vendor-documented examples without a matching schema, and writes the version table,
embedded examples, last-checked line, and overview catalog. `--check` does the same checks without
writing and fails if any generated block differs. Every invocation also regenerates
or checks the overview catalog, including when selecting a single standard.
No upstream checkout or
network access is needed once the Python dependencies are installed.

## Adding a catalog entry

Open a pull request adding an entry to `catalog.yaml` for a standard without its own
page. Include `standard` (a unique lowercase key), `name`, `spec_url`, `context`,
`group` (`format` or `delivery`), `steward` (including foundation and stage, when
applicable), `version`, `status`, `version_date`, `sources` (HTTPS primary sources),
and `last_checked` (YYYY-MM-DD). Use strings for version and date fields. For an
unversioned format, state that explicitly and distinguish a text edit date from a
release date. Cite sources for the version, status, and governance; leave unconfirmed
claims out. Keep context and status cells brief. Use an empty `version_date` when
there is no version date or a family lists years in its version label. The first
source links the version in the catalog.

For a standard with its own page, add a `catalog` block to its version manifest:

```yaml
catalog:
  name: Example standard
  current_version: "1.0"
  context: What this format captures
  group: format
  steward: Project or foundation; stage
  status: Released.
```

The generator discovers every `versions/*.yaml` manifest. It selects the `versions`
entry whose `label` matches `catalog.current_version`, then reuses its `label`,
`period`, and `sources`, plus the manifest's `page` and `last_checked`. If the selector
is omitted, the last version entry is used. Set it explicitly when a planned version
follows the current one, as in the Ossie manifest. The last source of that version
links the catalog's version label, so keep sources in historical order. A manifest can
reuse metadata from an existing `catalog.yaml` entry when it has no `catalog` block.
Otherwise it must supply the block; missing metadata fails generation rather than
silently omitting a row. A manifest replaces a catalog-only entry with the same filename stem as its
`standard` key, so a new page needs no overview edit or duplicate row.

Run the generator, all unit tests, and `python docs-website/standards/generate.py --check` after editing. The
overview's two catalog groups live between `generated:catalog` markers. Review
the prose and decision list when adding a standard with a new purpose.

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
5. Regenerate, run `python docs-website/standards/generate.py --check` for every standard and the overview plus the unit tests, and format the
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

## ODCS: reuse the ingestion source's schema

The ODCS manifest selects `checker: odcs`. Its schema snapshot points directly to
the ingestion source's bundled v3.2.0 schema, with its upstream commit and checksum.
Do not add another schema copy here. `checks/odcs.py` uses `Draft202012Validator`,
the same validator class as the source, and checks the complete example plus four
invalid contracts. Each invalid example declares an expected instance path and
validator keyword. Nested error contexts are inspected so a failure elsewhere
does not accidentally satisfy a negative example. These checks validate contract
structure, not warehouse data or SLA compliance.

The example, version history, and checked date are generated. Historical versions
without tags link to the pinned changelog. Release dates follow GitHub releases
where available, with changelog and tag discrepancies explained on the page.

```bash
python docs-website/standards/verify_upstream.py \
  --standard odcs --upstream /path/to/odcs \
  --related-upstream /path/to/bitol-tsc
```

## Agent Skills: checking SKILL.md without a JSON Schema

The Agent Skills manifest selects `checker: agent_skills`. Its `rulesets` entry
pins the unversioned spec text, and `checks` links each mechanical rule to that
text. The `versions` entries reconstruct milestones; they are not spec releases.
The page lists every example file and embeds recognized text files (Markdown,
plain text, scripts, and configuration files) as UTF-8, plus the milestones and
the checked date. Other assets appear only in the file tree.

`checks/agent_skills.py` checks parsed YAML frontmatter, required strings, name
syntax and folder match, character limits, and optional field types. It uses
PyYAML's `BaseLoader` to preserve all YAML scalar values as strings, including
unquoted booleans, numbers, and dates. Mappings and sequences retain their
structure for field type checks. Unlike `skills-ref`, it permits YAML flow maps,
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

## RDF: parsing, SKOS integrity, and SHACL validation

The RDF manifest selects `checker: rdf`. `checks/rdf.py` parses the Turtle and
JSON-LD fixtures with pinned RDFLib 7.6.0 and requires isomorphic graphs. Both
graphs must pass S13 (pairwise-disjoint label properties), S14 (one preferred
label per language tag), and S27 (related disjoint from hierarchical ancestry).
The S27 check follows broader/narrower inverses and transitive ancestry,
including explicit transitive relations and SKOS mapping subproperties. It does
not run a general OWL reasoner or validate every SKOS integrity condition.

Pinned pySHACL 0.40.2 also runs `examples/rdf/glossary-shapes.ttl` against both
graphs in generation and CI. Every concept must have a preferred language-tagged
label, at most one preferred label per language tag (`sh:uniqueLang`), and a
definition. Regression tests check multilingual labels, duplicate preferred
labels, and missing labels or definitions. The shapes are starter checks, not
the complete SKOS integrity rules above.

Requiring language tags on all lexical labels is an explicit authoring policy,
stricter than SKOS. Definitions are not lexical labels. The JSON-LD fixture uses
an inline context so generation needs no remote context. The generator embeds
both exact files, the shapes, and the per-document W3C status tables. Set
`collapsed: true` on secondary version entries to put them in the details table.
Publication facts are
reviewed manually against the linked dated W3C documents, not inferred from
editor commits. The manifest replaces the RDF catalog-only entry.

```bash
python docs-website/standards/verify_upstream.py \
  --standard rdf --upstream /path/to/rdf/rdf-concepts \
  --related-upstream /path/to/rdf/rdf-turtle
```
