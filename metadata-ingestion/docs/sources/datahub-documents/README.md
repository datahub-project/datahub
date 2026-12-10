## Overview

Datahub Documents is a documentation or collaboration platform. Learn more in the [official Datahub Documents documentation](https://datahub.com/docs/).

The DataHub integration for Datahub Documents covers document/workspace entities and hierarchy context for knowledge assets. It also captures stateful deletion detection.

Process Document entities from DataHub and generate semantic embeddings for semantic search.

## Concept Mapping

| Source Concept                                                    | DataHub Concept                                                                 | Notes                                                                                                                                                                                                                                                |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Native or system document in DataHub                              | [Document](../../metamodel/entities/document.md) (subtype: —)                   | Read from DataHub (batch scroll by default, or Kafka MCL events with `event_mode.enabled`, default `false`); the source does not create documents or change their other aspects. `platform_filter` (default: none) narrows which documents are read. |
| External document in DataHub (e.g. from Notion or Confluence)     | [Document](../../metamodel/entities/document.md) (subtype: —)                   | Requires `include_external_documents` (default `true`). Skipped when it already has embeddings for the active model, per `skip_external_if_semantic_content_exists` (default `true`).                                                                |
| Document text (`semanticText` override, else `documentInfo` body) | `semanticContent` aspect (chunks and embeddings)                                | The only aspect written back to each document. Empty, too-short or timed-out documents get a skip marker; unchanged documents are skipped when `incremental.enabled` (default `true`).                                                               |
| Run lock                                                          | [DataHub Step State](../../metamodel/entities/dataHubStepState.md) (subtype: —) | Requires `locking.enabled` (default `true`). A lease record written directly to DataHub, outside the sink, so overlapping runs do not index the same documents.                                                                                      |
