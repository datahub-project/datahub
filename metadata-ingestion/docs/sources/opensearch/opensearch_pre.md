### Overview

The `opensearch` module ingests metadata from OpenSearch, including Amazon OpenSearch Service domains, into DataHub under the `opensearch` data platform.

This plugin extracts the following:

- Metadata for indexes
- Column types associated with each index field

It shares its configuration and behavior with the [`elasticsearch`](/docs/generated/ingestion/sources/elasticsearch.md) source; the only difference is the data platform the metadata is emitted under. Switching an existing recipe from `elasticsearch` to `opensearch` changes the platform in every dataset URN, so the cluster's datasets are created again under `opensearch`. Stateful ingestion tracks each platform separately, so the old `elasticsearch` datasets are not soft-deleted by the `opensearch` recipe; remove them with `datahub delete --platform elasticsearch` (add `--env` or `--query` to scope it, and `--dry-run` to preview).

### Prerequisites

Prerequisites and authentication options (basic authentication, API key, or AWS IAM for Amazon OpenSearch Service) are the same as for the [`elasticsearch`](/docs/generated/ingestion/sources/elasticsearch.md) source.
