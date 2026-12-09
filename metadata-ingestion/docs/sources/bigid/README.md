## Overview

[BigID](https://bigid.com/) is a data intelligence platform for data discovery, classification, and privacy. It scans connected data sources, classifies columns and documents against a catalog of classifiers and business glossary terms, and correlates personal data to identities (IDSoR). Learn more in the [official BigID documentation](https://docs.bigid.com/).

The DataHub integration for BigID is an **enrichment** connector: it syncs BigID's classification findings, business glossary terms, and tags onto data assets that already exist in DataHub. It maps BigID business glossary items to GlossaryTerms, classification findings to column-level GlossaryTerms with attribution, BigID tags to DataHub Tags, and BigID risk scores to a structured property. It can optionally create Dataset and schema entities for sources not yet present in DataHub, and supports platform instance mapping, domains, ownership on terms, and stateful ingestion for stale entity removal.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| Data source (connection) | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | From the connection type, or `datasource_platform_mapping`; used in dataset URNs. |
| Connection `platform_instance` | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Put in dataset URNs and the `dataPlatformInstance` aspect when set via `platform_instance` or `datasource_platform_mapping` (default none). |
| Catalog object | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Enriched in place; this source writes no SubTypes, so the subtype is set by that platform's own source. Created (`datasetProperties`, `schemaMetadata`) only with `create_datasets` (default `false`). |
| BigID root, `Classifier` and `IDSoR` groups | [Glossary Node](../../metamodel/entities/glossaryNode.md) (subtype: —) | `BigID` root always; `Classifier` and `IDSoR` children require `sync_unlinked_classifiers` / `sync_idsor` (default `true`). |
| Business glossary item | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | Under the `BigID` node; filtered by `item_types` (OOTB Personal Data Items always included). |
| Glossary item owner | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) or [Corp Group](../../metamodel/entities/corpGroup.md) (subtype: —) | `DATAOWNER` on the glossary term; chosen by `owner_type` (default `user`), `none` skips it. |
| Glossary item domain / sub-domain | [Domain](../../metamodel/entities/domain.md) (subtype: —) | Set on the glossary term. Created with `domain_mode: auto_namespaced`, mapped to existing domains with `config_map`; default `none` stores it in custom properties only. |
| Classification finding (column) | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | Patched onto the field in `editableSchemaMetadata` with a `MetadataAttribution` recording confidence and counts; filtered by `minimum_confidence_threshold` (default `0.0`). |
| Unlinked classifier | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | Under the `BigID > Classifier` node. Requires `sync_unlinked_classifiers` (default `true`). |
| IDSoR correlation attribute | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | Under the `BigID > IDSoR` node when not linked to a glossary item. Requires `sync_idsor` (default `true`). |
| Classification finding (unstructured object) | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | Patched onto the dataset's `glossaryTerms`. Opt-in via `sync_unstructured_enrichment` (default `false`). |
| Finding confidence level | [Tag](../../metamodel/entities/tag.md) (subtype: —) | `bigid.confidence:<LEVEL>` on the field; referenced only. Opt-in via `confidence_level_tag` (default `false`). |
| Tag (`OBJECT`-scoped) | [Tag](../../metamodel/entities/tag.md) (subtype: —) | Patched onto the dataset's `globalTags`; hidden tags and types outside `tag_application_types` are skipped. Requires `sync_tags` (default `true`). |
| Risk score tag | [Structured Property](../../metamodel/entities/structuredProperty.md) (subtype: —) | `bigid.riskScore` (`risk_score_structured_property_urn`), a 0–100 number patched onto the dataset. Requires `sync_tags` (default `true`). |
| Column profile | `datasetProfile` | Column count and per-column statistics; for unstructured objects (with `sync_unstructured_enrichment`), PII count as row count and size. |
