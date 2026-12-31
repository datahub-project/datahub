# Entity Documentation — Authoring Guide

This directory (`metadata-models/docs/`) holds inputs to `modelDocGen`. Write entity pages in
`entities/` and short page descriptions in `entity_descriptions.yaml`.

## How it works

The Gradle task `:metadata-ingestion:modelDocGen` (runs `metadata-ingestion/scripts/modeldocgen.py`)
combines these inputs to produce auto-generated entity reference pages:

1. **Entity registry** — `metadata-models/src/main/resources/entity-registry.yml`
2. **Avro schemas** — generated from PDL files during the build
3. **Entity docs** — Markdown files under `entities/`
4. **Page descriptions** — `entity_descriptions.yaml` in the `--extra-docs` directory supplies the
   optional front matter description for each entity

Output lands in `docs/generated/metamodel/entities/` (gitignored).

## Authoring an entity doc

Each file is named `{entityName}.md` (matching the entity name in the registry). The content is
free-form markdown that describes what the entity represents, its key aspects, and how it relates to
other entities. This prose is spliced into the auto-generated reference page.

Existing files to use as reference: `dataset.md`, `dashboard.md`, `chart.md`.

## After editing

Regenerate and preview:

```bash
./gradlew :metadata-ingestion:modelDocGen    # regenerate entity reference pages
scripts/dev/datahub-dev.sh docs --build      # regenerate and preview the docs site
```
