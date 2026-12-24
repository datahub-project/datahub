## Overview

DataHub Apply is a DataHub utility or metadata-focused integration. Learn more in the [official DataHub Apply documentation](https://datahub.com/docs/).

The DataHub integration for DataHub Apply covers metadata entities and operational objects relevant to this connector. It applies metadata from YAML/JSON files to existing DataHub entities.

## Concept Mapping

| Source Concept                         | DataHub Concept                                                                                                                    | Notes                                                                                                                 |
| -------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| URN in an `assets` list                | [Container](../../metamodel/entities/container.md) (subtype: —) or [Dataset](../../metamodel/entities/dataset.md) (subtype: —)     | An existing entity; this source writes no SubTypes, so its subtype is whatever the source that ingested it set.       |
| Datasets and containers under an asset | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) or [Container](../../metamodel/entities/container.md) (subtype: —)     | Found by searching DataHub for entities in the asset's container; each gets the same change as the asset.             |
| `domain_apply[].domain_urn`            | [Domain](../../metamodel/entities/domain.md) (subtype: —)                                                                          | Written as the `domains` aspect, replacing any domain already set. Configured via `domain_apply` (default none).      |
| `tag_apply[].tag_urn`                  | [Tag](../../metamodel/entities/tag.md) (subtype: —)                                                                                | Added to `globalTags` as a patch; the tag is referenced, not created. Configured via `tag_apply` (default none).      |
| `term_apply[].term_urn`                | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —)                                                             | Added to `glossaryTerms` as a patch; the term is referenced, not created. Configured via `term_apply` (default none). |
| `owner_apply[].owner_urn`              | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) or [Corp Group](../../metamodel/entities/corpGroup.md) (subtype: —) | Added to `ownership` as a patch with type `TECHNICAL_OWNER`. Configured via `owner_apply` (default none).             |
