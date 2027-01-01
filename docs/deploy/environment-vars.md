---
title: "Deployment Environment Variables"
---

# Environment Variables

The following is a summary of a few important environment variables which expose various levers which control how
DataHub works.

---

# DataHub Java Components

This includes GMS, System Update, MAE/MCE Consumers.

## Authentication & Authorization

Reference Links:

- **Authentication Overview**: [Authentication Overview](../authentication/README.md)
- **Authentication Concepts**: [Authentication Concepts](../authentication/concepts.md)
- **Metadata Service Authentication**: [Introducing Metadata Service Authentication](../authentication/introducing-metadata-service-authentication.md)
- **OIDC Configuration**: [Configure OIDC Authentication](../authentication/guides/sso/configure-oidc-react.md)
- **Adding Users**: [Adding Users Guide](../authentication/guides/add-users.md)
- **Plugin Configuration**: [Plugin Documentation](../plugins.md)

### Authentication Configuration

| Environment Variable                                | Default                              | Description                                                                                                       | Components                                                      |
| --------------------------------------------------- | ------------------------------------ | ----------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| `METADATA_SERVICE_AUTH_ENABLED`                     | `true`                               | Enable if you want all requests to the Metadata Service to be authenticated                                       | GMS, MAE Consumer, MCE Consumer, PE Consumer, Frontend          |
| `DATAHUB_SYSTEM_CLIENT_SECRET`                      |                                      | System client secret used by AuthServiceController                                                                | GMS, MAE Consumer, MCE Consumer, PE Consumer, Actions, Frontend |
| `METADATA_SERVICE_AUTHENTICATOR_EXCEPTIONS_ENABLED` | `false`                              | Normally failures are only warnings, enable this to throw them                                                    | GMS                                                             |
| `DATAHUB_TOKEN_SERVICE_SIGNING_KEY`                 | `Empty`                              | Key used to validate incoming tokens and sign new tokens                                                          | GMS                                                             |
| `DATAHUB_TOKEN_SERVICE_SALT`                        | `Empty`                              | Salt used for token validation and signing                                                                        | GMS                                                             |
| `DATAHUB_TOKEN_SERVICE_SIGNING_ALGORITHM`           | `HS256`                              | Signing algorithm for DataHub tokens                                                                              | GMS                                                             |
| `SESSION_TOKEN_DURATION_MS`                         | `86400000`                           | The max duration of a UI session in milliseconds (defaults to 1 day)                                              | GMS                                                             |
| `ACCESS_TOKEN_ALLOW_NO_EXPIRY`                      | `false`                              | When true, allow creating personal/service access tokens with no expiry (`NO_EXPIRY`)                             | GMS                                                             |
| `ACCESS_TOKEN_ALLOWED_DURATIONS`                    | `PT1H,P1D,P7D,P30D,P90D,P180D,P365D` | Comma-separated ISO-8601 durations allowed when creating access tokens (create-time only; `P1M`=30d, `P1Y`=365d)  | GMS                                                             |
| `AUTH_UNAVAILABLE_RETRY_AFTER_SECONDS`              | `3`                                  | `Retry-After` (seconds) on the 503 returned when a token cannot be checked because the token store is unavailable | GMS                                                             |
| `AUTH_UNAVAILABLE_RETRY_AFTER_JITTER_PERCENT`       | `50`                                 | Random extra delay added to that `Retry-After`, as a percentage of it (0-100)                                     | GMS                                                             |
| `GUEST_AUTHENTICATION_USER`                         | `guest`                              | Guest user for unauthenticated access                                                                             | GMS                                                             |
| `GUEST_AUTHENTICATION_ENABLED`                      | `false`                              | Enable guest authentication                                                                                       | GMS                                                             |

### Authorization Configuration

| Environment Variable                                    | Default                | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Components |
| ------------------------------------------------------- | ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `AUTH_POLICIES_ENABLED`                                 | `true`                 | Enable the default DataHub policies-based authorizer                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | GMS        |
| `POLICY_CACHE_REFRESH_INTERVAL_SECONDS`                 | `120`                  | Cache refresh interval for policies in seconds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |
| `POLICY_CACHE_FETCH_SIZE`                               | `1000`                 | Cache policy fetch size                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | GMS        |
| `REST_API_AUTHORIZATION_ENABLED`                        | `true`                 | Enable authorization of reads, writes, and deletes on REST APIs                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | GMS        |
| `REGISTRY_API_AUTHENTICATED_READ_ENABLED`               | `true`                 | Allow any authenticated actor to read schema metadata from all `/openapi/v1/registry/models` and `/openapi/v1/registry/lineage` routes. Maps to `authorization.registryApi.authenticatedReadEnabled`. Set to `false` to require `MANAGE_SYSTEM_OPERATIONS` as before. No instance data is exposed; authentication is still required. Restart GMS after changing this setting.                                                                                                                                                                                                                                                                                                                                                                                                                                            | GMS        |
| `VIEW_AUTHORIZATION_ENABLED`                            | `false`                | Enable View-Based Access Control (VBAC) — restrict entity visibility based on policies (core; search access-control pushdown is Cloud-only)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `VIEW_AUTHORIZATION_RECOMMENDATIONS_PEER_GROUP_ENABLED` | `true`                 | Enable peer group recommendations for view authorization                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | GMS        |
| `QUERY_ENTITY_AUTHORIZATION_ENABLED`                    | `true`                 | Enable `VIEW_ENTITY_QUERIES`/`VIEW_ALL_QUERIES` enforcement on Query entity reads (GraphQL, REST). Independent of `VIEW_AUTHORIZATION_ENABLED` — disabling that switch does not disable this one. Does not override `VIEW_AUTHORIZATION_ENABLED` if enabled                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `QUERY_ENTITY_AUTHORIZATION_REQUIRE_ALL_SUBJECTS`       | `COMPAT`               | `true`, `false`, or `COMPAT`. `true`: reading a Query requires `VIEW_ENTITY_QUERIES` on every dataset in its `querySubjects` (or `VIEW_ALL_QUERIES`) everywhere, instead of any single one. `false`: any single subject dataset suffices everywhere. `COMPAT` (default): require-all only on the query-read path actually gated by `VIEW_AUTHORIZATION_ENABLED` (the shared entity-VIEW evaluator's Query-entity branch — search-result masking, related-entity visibility — unreachable when that switch is off); any-subject on every other path (direct Query entity reads, `listQueries`, REST/OpenAPI, `topSqlQueries`), which are gated by `QUERY_ENTITY_AUTHORIZATION_ENABLED` instead. A no-op relative to the old any-subject-everywhere default for deployments that never enable `VIEW_AUTHORIZATION_ENABLED` | GMS        |
| `VIEW_UNRESTRICTED_ENTITY_TYPES`                        | see `application.yaml` | Application overlay of view-unrestricted entity types when `VIEW_AUTHORIZATION_ENABLED=true`, appended to the `entity-registry.yml` `viewUnrestricted` baseline. Unset keeps the stock YAML CSV. An explicitly empty value keeps only the registry baseline before `_ADD` / `_REMOVE`. Shared GMS config for Cloud [Search Access Controls](../features/feature-guides/search-access-controls.md) and OSS entity-page VBAC — query-time search pushdown remains Cloud-only                                                                                                                                                                                                                                                                                                                                               | GMS        |
| `VIEW_UNRESTRICTED_ENTITY_TYPES_ADD`                    | _(empty)_              | Comma-separated registry names to append to the effective list (registry + `VIEW_UNRESTRICTED_ENTITY_TYPES`). Mutates rather than replacing those defaults. Do not add `document`, `schemaField`, or `container` unless you intentionally want view bypass                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | GMS        |
| `VIEW_UNRESTRICTED_ENTITY_TYPES_REMOVE`                 | _(empty)_              | Comma-separated registry names to remove from the effective defaults. Keep `document`, `schemaField`, and `container` out of unrestricted overlays unless you intentionally want view bypass                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS        |

## Ingestion Configuration

Reference Links:

- **CLI Configuration**: [CLI Documentation](../cli.md)
- **DataHub Actions**: [Actions Documentation](../actions/README.md)

| Environment Variable                             | Default | Description                                                                                                                                                                         | Components        |
| ------------------------------------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------- |
| `UI_INGESTION_ENABLED`                           | `true`  | Enable UI-based ingestion                                                                                                                                                           | GMS, MAE Consumer |
| `INGESTION_BATCH_REFRESH_COUNT`                  | `100`   | Number of entities to refresh in a single batch when refreshing entities after ingestion                                                                                            | GMS               |
| `INGESTION_SOURCE_REFRESH_INTERVAL_SECONDS`      | `43200` | Interval at which the ingestion source scheduler will check for new or updated ingestion sources                                                                                    | GMS               |
| `UI_INGESTION_DEFAULT_CLI_VERSION`               | (build) | CLI version for UI and scheduled ingestion when neither the source nor the [CLI version matrix](../ingestion-cli-version-matrix.md) picks one                                       | GMS               |
| `INGESTION_VERSION_MATRIX_URL`                   | (empty) | Location of the [CLI version matrix](../ingestion-cli-version-matrix.md) (`s3://`, `gs://`, `file://` or `https://`). Empty turns it off                                            | GMS               |
| `INGESTION_VERSION_MATRIX_REFRESH_SECONDS`       | `600`   | How often GMS reads the CLI version matrix again                                                                                                                                    | GMS               |
| `INGESTION_VERSION_MATRIX_AUTH_TOKEN`            | (empty) | `Authorization` header sent when reading the CLI version matrix over `http(s)`                                                                                                      | GMS               |
| `INGESTION_VERSION_MATRIX_IGNORE_SOURCE_VERSION` | `false` | Ignore the CLI version set on ingestion sources, except `bundled` and system sources, and take it from the CLI version matrix                                                       | GMS               |
| `DATAHUB_EXECUTOR_CUSTOMER_ID`                   | (empty) | Deployment ID matched against cohort `deployments` lists in the CLI version matrix                                                                                                  | GMS               |
| `DATAHUB_KAFKA_AUTO_REGISTER_SCHEMAS`            | `true`  | Whether Python Kafka emitters and sinks register MCE/MCP schemas with the Schema Registry. Set to `false` for a read-only Schema Registry; the schemas must then be pre-registered. | Python Ingestion  |

## Telemetry & Analytics

| Environment Variable          | Default | Description                          | Components |
| ----------------------------- | ------- | ------------------------------------ | ---------- |
| `INGESTION_REPORTING_ENABLED` | `false` | Enable ingestion reporting           | GMS        |
| `ENABLE_THIRD_PARTY_LOGGING`  | `false` | Whether mixpanel tracking is enabled | GMS        |

## DataHub Core Configuration

| Environment Variable                   | Default     | Description                                                                                                               | Components |
| -------------------------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `DATAHUB_SERVER_TYPE`                  | `prod`      | DataHub server type                                                                                                       | GMS        |
| `DATAHUB_GMS_ASYNC_REQUEST_TIMEOUT_MS` | `55000`     | Async request timeout for GMS                                                                                             | GMS        |
| `DATAHUB_GMS_HOST`                     | `localhost` | GMS host                                                                                                                  | Frontend   |
| `DATAHUB_GMS_PORT`                     | `8080`      | GMS port                                                                                                                  | Frontend   |
| `DATAHUB_GMS_USE_SSL`                  | `false`     | Use SSL for GMS connections                                                                                               | Frontend   |
| `DATAHUB_GMS_URI`                      | `null`      | URI instead of separate host/port/ssl parameters (takes priority)                                                         | Frontend   |
| `DATAHUB_GMS_SSL_PROTOCOL`             | `null`      | SSL protocol for GMS                                                                                                      | Frontend   |
| `DATAHUB_READ_ONLY`                    | `false`     | Disable metadata writes on GMS (does not enable read pool; see [Primary storage read pool](primary-storage-read-pool.md)) | GMS        |

### Plugin Configuration

| Environment Variable                                 | Default                          | Description                                            | Components |
| ---------------------------------------------------- | -------------------------------- | ------------------------------------------------------ | ---------- |
| `PLUGIN_SECURITY_MODE`                               | `RESTRICTED`                     | Plugin security mode (RESTRICTED or LENIENT)           | GMS        |
| `ENTITY_REGISTRY_PLUGIN_PATH`                        | `/etc/datahub/plugins/models`    | Path for entity registry plugins                       | GMS        |
| `ENTITY_REGISTRY_PLUGIN_LOAD_DELAY_SECONDS`          | `60`                             | Rate at which plugin runnable executes                 | GMS        |
| `IGNORE_FAILURE_WHEN_LOADING_ENTITY_REGISTRY_PLUGIN` | `true`                           | Whether to ignore failure when loading entity registry | GMS        |
| `RETENTION_PLUGIN_PATH`                              | `/etc/datahub/plugins/retention` | Path for retention plugins                             | GMS        |
| `AUTH_PLUGIN_PATH`                                   | `/etc/datahub/plugins/auth`      | Path for auth plugins                                  | GMS        |

### Metrics Configuration

| Environment Variable                                    | Default                           | Description                                    | Components        |
| ------------------------------------------------------- | --------------------------------- | ---------------------------------------------- | ----------------- |
| `DATAHUB_METRICS_HOOK_LATENCY_PERCENTILES`              | `0.5,0.95,0.99,0.999`             | Hook latency percentiles                       | GMS, MAE Consumer |
| `DATAHUB_METRICS_HOOK_LATENCY_SERVICE_LEVEL_OBJECTIVES` | `300,1800,3000,10800,21600,43200` | Hook latency SLOs in seconds                   | GMS, MAE Consumer |
| `DATAHUB_METRICS_HOOK_LATENCY_MAX_EXPECTED_VALUE`       | `86000`                           | Maximum expected hook latency value in seconds | GMS, MAE Consumer |

## Entity Service Configuration

| Environment Variable                       | Default | Description                   | Components        |
| ------------------------------------------ | ------- | ----------------------------- | ----------------- |
| `ENTITY_SERVICE_IMPL`                      | `ebean` | Entity service implementation | GMS, MCE Consumer |
| `ENTITY_SERVICE_ENABLE_RETENTION`          | `true`  | Enable entity retention       | GMS, MCE Consumer |
| `ENTITY_SERVICE_APPLY_RETENTION_BOOTSTRAP` | `false` | Apply retention on bootstrap  | GMS, MCE Consumer |

### Hard Delete Configuration

Controls how a hard delete handles the graph relationships that point at the entity being deleted.

| Environment Variable                                | Default | Description                                                                                                                                                                                                                                                                          | Components |
| --------------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `DATAHUB_HARD_DELETE_GRAPH_REFERENCE_CLEANUP_LIMIT` | `100`   | Number of graph relationships to an entity above which a hard delete is over the limit.                                                                                                                                                                                              | GMS        |
| `DATAHUB_HARD_DELETE_GRAPH_REFERENCE_OVER_LIMIT`    | `SKIP`  | What a hard delete over the limit does. `SKIP` deletes the entity and leaves the graph relationships to it in place, logging a warning and incrementing `datahub.hard_delete.graph_references_skipped`. `REFUSE` deletes nothing and fails the request with a 400. Case-insensitive. | GMS        |

After a `SKIP`, the entities that pointed at the deleted one keep pointers to it. To repair them, restore the indices of those entities, then run `datahub delete references`. See [Breaking Changes](../how/breaking-changes.md) for the full behavior.

### Aspect Size Validation

Protects against aspects exceeding deserialization limits. **Debugging flags - enable only when troubleshooting service crashes or memory pressure from oversized aspects.**

| Environment Variable                                              | Default  | Description                                                                                                                   | Components |
| ----------------------------------------------------------------- | -------- | ----------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `DATAHUB_VALIDATION_ASPECT_SIZE_PRE_PATCH_ENABLED`                | `false`  | Enable pre-patch validation - checks existing aspects from DB before patch application                                        | GMS        |
| `DATAHUB_VALIDATION_ASPECT_SIZE_PRE_PATCH_WARN_SIZE_BYTES`        | `null`   | Optional warning threshold in bytes. Logs warning when exceeded but allows write. Should be lower than maxSizeBytes.          | GMS        |
| `DATAHUB_VALIDATION_ASPECT_SIZE_PRE_PATCH_MAX_SIZE_BYTES`         | 16000000 | Max size in bytes for pre-patch aspects (16MB, matches `INGESTION_MAX_SERIALIZED_STRING_LENGTH`). Skips write when exceeded.  | GMS        |
| `DATAHUB_VALIDATION_ASPECT_SIZE_PRE_PATCH_OVERSIZED_REMEDIATION`  | `IGNORE` | Remediation for oversized pre-patch aspects: `IGNORE` (skip write), `DELETE` (skip write and delete aspect)                   | GMS        |
| `DATAHUB_VALIDATION_ASPECT_SIZE_POST_PATCH_ENABLED`               | `false`  | Enable post-patch validation - checks aspects after patch application, before DB write                                        | GMS        |
| `DATAHUB_VALIDATION_ASPECT_SIZE_POST_PATCH_WARN_SIZE_BYTES`       | `null`   | Optional warning threshold in bytes. Logs warning when exceeded but allows write. Should be lower than maxSizeBytes.          | GMS        |
| `DATAHUB_VALIDATION_ASPECT_SIZE_POST_PATCH_MAX_SIZE_BYTES`        | 16000000 | Max size in bytes for post-patch aspects (16MB, matches `INGESTION_MAX_SERIALIZED_STRING_LENGTH`). Skips write when exceeded. | GMS        |
| `DATAHUB_VALIDATION_ASPECT_SIZE_POST_PATCH_OVERSIZED_REMEDIATION` | `IGNORE` | Remediation for oversized post-patch aspects: `IGNORE` (skip write), `DELETE` (skip write and delete aspect)                  | GMS        |

**Validation points:**

- **Pre-patch:** Validates existing aspect from database before applying patches. Zero overhead (uses JSON already fetched from DB).
- **Post-patch:** Validates aspect after patch application, before DB write. Zero overhead (uses JSON already created for DB write).

**Remediation strategies:**

- `IGNORE`: Logs warning, skips write, routes MCP to FailedMetadataChangeProposal topic. Pre-patch: existing oversized aspect remains in database.
- `DELETE`: Logs warning, skips write, routes MCP to FailedMetadataChangeProposal topic, and deletes the aspect.

**When to enable:** Use temporarily when investigating GMS crashes, debugging memory pressure, or cleaning up pre-existing oversized data. Prefer fixing the root cause at ingestion time.

See [MCP/MCL Events - Aspect Size Validation](../advanced/mcp-mcl.md#aspect-size-validation) for configuration examples and troubleshooting.

## Graph Service Configuration

| Environment Variable                      | Default         | Description                                                                 | Components        |
| ----------------------------------------- | --------------- | --------------------------------------------------------------------------- | ----------------- |
| `GRAPH_SERVICE_IMPL`                      | `elasticsearch` | Graph service implementation                                                | GMS, MAE Consumer |
| `GRAPH_SERVICE_LIMIT_RESULTS_MAX`         | `10000`         | Maximum allowed result count for queries                                    | GMS               |
| `GRAPH_SERVICE_LIMIT_RESULTS_API_DEFAULT` | `5000`          | Default API result limit                                                    | GMS               |
| `GRAPH_SERVICE_LIMIT_RESULTS_STRICT`      | `false`         | Throw exception if strict is true, otherwise override with default and warn | GMS               |

## Search Service Configuration

| Environment Variable                                           | Default                | Description                                                                                                                                                                                                                                                                                                                                                                                                          | Components |
| -------------------------------------------------------------- | ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `SEARCH_SERVICE_BATCH_SIZE`                                    | `100`                  | Search service batch size                                                                                                                                                                                                                                                                                                                                                                                            | GMS        |
| `SEARCH_SERVICE_ENABLE_CACHE`                                  | `false`                | Enable search service cache                                                                                                                                                                                                                                                                                                                                                                                          | GMS        |
| `SEARCH_SERVICE_ENABLE_CACHE_EVICTION`                         | `false`                | Enable search service cache eviction                                                                                                                                                                                                                                                                                                                                                                                 | GMS        |
| `SEARCH_SERVICE_CACHE_IMPLEMENTATION`                          | `caffeine`             | Search service cache implementation                                                                                                                                                                                                                                                                                                                                                                                  | GMS        |
| `SEARCH_SERVICE_HAZELCAST_SERVICE_NAME`                        | `hazelcast-service`    | Shared Hazelcast cluster DNS name (entity graph, optional search cache, rate limits)                                                                                                                                                                                                                                                                                                                                 | GMS        |
| `SEARCH_SERVICE_HAZELCAST_SINGLE_NODE_LOCAL_ADDRESS`           | `127.0.0.1`            | Hazelcast member address when GMS starts it as a single node (quickstart, CI). Empty lets Hazelcast scan network interfaces. Not used with Kubernetes join.                                                                                                                                                                                                                                                          | GMS        |
| `SEARCH_SERVICE_FILTER_CONTAINER_EXPANSION_ENABLED`            | `true`                 | Enable container expansion in search filters                                                                                                                                                                                                                                                                                                                                                                         | GMS        |
| `SEARCH_SERVICE_FILTER_CONTAINER_EXPANSION_PAGE_SIZE`          | `100`                  | Page size for container expansion                                                                                                                                                                                                                                                                                                                                                                                    | GMS        |
| `SEARCH_SERVICE_FILTER_CONTAINER_EXPANSION_LIMIT`              | `100`                  | Limit for container expansion                                                                                                                                                                                                                                                                                                                                                                                        | GMS        |
| `SEARCH_SERVICE_FILTER_DOMAIN_EXPANSION_ENABLED`               | `true`                 | Enable domain expansion in search filters                                                                                                                                                                                                                                                                                                                                                                            | GMS        |
| `SEARCH_SERVICE_FILTER_DOMAIN_EXPANSION_PAGE_SIZE`             | `100`                  | Page size for domain expansion                                                                                                                                                                                                                                                                                                                                                                                       | GMS        |
| `SEARCH_SERVICE_FILTER_DOMAIN_EXPANSION_LIMIT`                 | `100`                  | Limit for domain expansion                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |
| `SEARCH_SERVICE_FILTER_DOMAIN_EXPANSION_INCLUDE_DATA_PRODUCTS` | `false`                | Explicit domain Within filters also match assets of data products in those domains (and their sub-domains). Only takes effect when domain filter expansion is enabled (`SEARCH_SERVICE_FILTER_DOMAIN_EXPANSION_ENABLED`, default `true`). Sub-domains and data products share `SEARCH_SERVICE_FILTER_DOMAIN_EXPANSION_LIMIT` for each domain filter; past that limit the filter is truncated and GMS logs a warning. | GMS        |
| `SEARCH_SERVICE_LIMIT_RESULTS_MAX`                             | `10000`                | Maximum allowed result count for queries                                                                                                                                                                                                                                                                                                                                                                             | GMS        |
| `SEARCH_SERVICE_LIMIT_RESULTS_API_DEFAULT`                     | `5000`                 | Default API result limit                                                                                                                                                                                                                                                                                                                                                                                             | GMS        |
| `SEARCH_SERVICE_LIMIT_RESULTS_STRICT`                          | `false`                | Throw exception if strict is true, otherwise override with default and warn                                                                                                                                                                                                                                                                                                                                          | GMS        |
| `SEARCH_DEFAULT_ENTITY_TYPES`                                  | see `application.yaml` | Comma-separated default search entity types when callers omit `types`. Unset keeps the YAML default list. An explicitly empty value searches no entity types (does not expand to all indices). Unknown names are soft-dropped with a warn.                                                                                                                                                                           | GMS        |
| `SEARCH_DEFAULT_ENTITY_TYPES_ADD`                              | _(empty)_              | Comma-separated registry names to append to the effective default search list                                                                                                                                                                                                                                                                                                                                        | GMS        |
| `SEARCH_DEFAULT_ENTITY_TYPES_REMOVE`                           | _(empty)_              | Comma-separated registry names to remove from the effective default search list (e.g. `schemaField,document`)                                                                                                                                                                                                                                                                                                        | GMS        |
| `SEARCH_AUTOCOMPLETE_ENTITY_TYPES`                             | see `application.yaml` | Comma-separated default autocomplete entity types when callers omit `types`. Empty resolved list → no autocomplete entity types                                                                                                                                                                                                                                                                                      | GMS        |
| `SEARCH_AUTOCOMPLETE_ENTITY_TYPES_ADD`                         | _(empty)_              | Append to autocomplete entity-type list                                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `SEARCH_AUTOCOMPLETE_ENTITY_TYPES_REMOVE`                      | _(empty)_              | Remove from autocomplete entity-type list                                                                                                                                                                                                                                                                                                                                                                            | GMS        |
| `SEARCH_BROWSE_ENTITY_TYPES`                                   | see `application.yaml` | Comma-separated default browse V2 entity types when callers omit `types`. Empty resolved list → no browse entity types                                                                                                                                                                                                                                                                                               | GMS        |
| `SEARCH_BROWSE_ENTITY_TYPES_ADD`                               | _(empty)_              | Append to browse entity-type list                                                                                                                                                                                                                                                                                                                                                                                    | GMS        |
| `SEARCH_BROWSE_ENTITY_TYPES_REMOVE`                            | _(empty)_              | Remove from browse entity-type list                                                                                                                                                                                                                                                                                                                                                                                  | GMS        |
| `SEARCH_PRIORITIZED_SOURCE_ENTITY_TYPES`                       | see `application.yaml` | Priority order for source-entity quick filters                                                                                                                                                                                                                                                                                                                                                                       | GMS        |
| `SEARCH_PRIORITIZED_SOURCE_ENTITY_TYPES_ADD`                   | _(empty)_              | Append to prioritized source-entity quick-filter list                                                                                                                                                                                                                                                                                                                                                                | GMS        |
| `SEARCH_PRIORITIZED_SOURCE_ENTITY_TYPES_REMOVE`                | _(empty)_              | Remove from prioritized source-entity quick-filter list                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `SEARCH_PRIORITIZED_DATAHUB_ENTITY_TYPES`                      | see `application.yaml` | Priority order for DataHub-entity quick filters                                                                                                                                                                                                                                                                                                                                                                      | GMS        |
| `SEARCH_PRIORITIZED_DATAHUB_ENTITY_TYPES_ADD`                  | _(empty)_              | Append to prioritized DataHub-entity quick-filter list                                                                                                                                                                                                                                                                                                                                                               | GMS        |
| `SEARCH_PRIORITIZED_DATAHUB_ENTITY_TYPES_REMOVE`               | _(empty)_              | Remove from prioritized DataHub-entity quick-filter list                                                                                                                                                                                                                                                                                                                                                             | GMS        |
| `SEARCH_QUICK_FILTERS_PLATFORM_COUNT`                          | `5`                    | Max platform quick filters, ranked by asset count. `0` hides them. Capped by `ELASTICSEARCH_QUERY_MAX_TERM_BUCKET_SIZE`                                                                                                                                                                                                                                                                                              | GMS        |
| `SEARCH_QUICK_FILTERS_SOURCE_ENTITY_COUNT`                     | `3`                    | Max source-entity quick filters, in `SEARCH_PRIORITIZED_SOURCE_ENTITY_TYPES` order. `0` hides them. Capped by that list's length and `ELASTICSEARCH_QUERY_MAX_TERM_BUCKET_SIZE`                                                                                                                                                                                                                                      | GMS        |
| `SEARCH_QUICK_FILTERS_DATAHUB_ENTITY_COUNT`                    | `2`                    | Max DataHub-entity quick filters, in `SEARCH_PRIORITIZED_DATAHUB_ENTITY_TYPES` order, skipping source types. `0` hides them. Capped by that list's length and `ELASTICSEARCH_QUERY_MAX_TERM_BUCKET_SIZE`                                                                                                                                                                                                             | GMS        |

## Timeseries Aspect Service

| Environment Variable                                  | Default | Description                                                                 | Components |
| ----------------------------------------------------- | ------- | --------------------------------------------------------------------------- | ---------- |
| `TIMESERIES_ASPECT_SERVICE_QUERY_CONCURRENCY`         | `10`    | Parallel threads for timeseries queries                                     | GMS        |
| `TIMESERIES_ASPECT_SERVICE_QUERY_QUEUE_SIZE`          | `500`   | Queue size for timeseries queries                                           | GMS        |
| `TIMESERIES_ASPECT_SERVICE_QUERY_THREAD_KEEP_ALIVE`   | `60`    | Thread keep alive time for timeseries queries                               | GMS        |
| `TIMESERIES_ASPECT_SERVICE_LIMIT_RESULTS_MAX`         | `10000` | Maximum allowed result count for queries                                    | GMS        |
| `TIMESERIES_ASPECT_SERVICE_LIMIT_RESULTS_API_DEFAULT` | `5000`  | Default API result limit                                                    | GMS        |
| `TIMESERIES_ASPECT_SERVICE_LIMIT_RESULTS_STRICT`      | `false` | Throw exception if strict is true, otherwise override with default and warn | GMS        |

## System Metadata Service

| Environment Variable                                | Default | Description                                                                                                                                                                                                                                                                                                                                                                              | Components |
| --------------------------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `SYSTEM_METADATA_SERVICE_LIMIT_RESULTS_MAX`         | `10000` | Maximum allowed result count for queries                                                                                                                                                                                                                                                                                                                                                 | GMS        |
| `SYSTEM_METADATA_SERVICE_LIMIT_RESULTS_API_DEFAULT` | `5000`  | Default API result limit                                                                                                                                                                                                                                                                                                                                                                 | GMS        |
| `SYSTEM_METADATA_SERVICE_LIMIT_RESULTS_STRICT`      | `false` | Throw exception if strict is true, otherwise override with default and warn                                                                                                                                                                                                                                                                                                              | GMS        |
| `TRACE_SEARCH_COMMIT_GRACE_MILLIS`                  | `unset` | How long, in milliseconds, search trace status stays pending after the consumer offset passes a write before reporting a failure. When unset, defaults to the system-metadata index refresh interval plus the structured-property mapping put allowance (socket and connection-request timeouts across attempts plus retry backoff, capped at 150000 ms). Set to `0` or less to disable. | GMS        |

## Platform Analytics

| Environment Variable                  | Default                                                                                                                                                                                     | Description                                            | Components                  |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------ | --------------------------- |
| `DATAHUB_ANALYTICS_ENABLED`           | `true`                                                                                                                                                                                      | Enable platform analytics                              | GMS, MAE Consumer, Frontend |
| `DATAHUB_ANALYTICS_TRACING_ENABLED`   | `true`                                                                                                                                                                                      | Enable backend usage tracing                           | GMS                         |
| `ANALYTICS_DATAHUB_USAGE_EVENT_TYPES` | `CreateAccessTokenEvent,CreatePolicyEvent,UpdatePolicyEvent,CreateIngestionSourceEvent,UpdateIngestionSourceEvent,RevokeAccessTokenEvent,CreateUserEvent,UpdateUserEvent,DeletePolicyEvent` | Comma separated list of usage event types to listen to | GMS                         |
| `ANALYTICS_GENERIC_ASPECT_TYPES`      | ``                                                                                                                                                                                          | Filter list for generic aspect events                  | GMS                         |
| `ANALYTICS_USER_FILTERS`              | ``                                                                                                                                                                                          | Filter out specific users' events from being published | GMS                         |

## Visual Configuration

### Queries Tab

| Environment Variable                | Default | Description                            | Components |
| ----------------------------------- | ------- | -------------------------------------- | ---------- |
| `REACT_APP_QUERIES_TAB_RESULT_SIZE` | `5`     | Queries tab result size (experimental) | Frontend   |

### Theme Configuration

| Environment Variable        | Default | Description                                       | Components |
| --------------------------- | ------- | ------------------------------------------------- | ---------- |
| `REACT_APP_CUSTOM_THEME_ID` | ``      | Custom theme ID for rendering specific theme file | Frontend   |

### Assets Configuration

| Environment Variable    | Default                             | Description                     | Components |
| ----------------------- | ----------------------------------- | ------------------------------- | ---------- |
| `REACT_APP_LOGO_URL`    | `/assets/platforms/datahublogo.png` | Logo URL for the application    | Frontend   |
| `REACT_APP_FAVICON_URL` | `/assets/icons/favicon.ico`         | Favicon URL for the application | Frontend   |
| `REACT_APP_TITLE`       | ``                                  | Application title               | Frontend   |

### UI Configuration

| Environment Variable                          | Default | Description                                                                        | Components |
| --------------------------------------------- | ------- | ---------------------------------------------------------------------------------- | ---------- |
| `REACT_APP_HIDE_GLOSSARY`                     | `false` | Hide glossary in the UI                                                            | Frontend   |
| `REACT_APP_SHOW_FULL_TITLE_IN_LINEAGE`        | `false` | Show full title in lineage                                                         | Frontend   |
| `DOMAIN_DEFAULT_TAB`                          | ``      | Default tab for domains (set to DOCUMENTATION_TAB to show documentation tab first) | Frontend   |
| `APPLICATION_SHOW_SIDEBAR_SECTION_WHEN_EMPTY` | `false` | Show sidebar section when empty (deprecated)                                       | Frontend   |
| `SEARCH_RESULT_NAME_HIGHLIGHT_ENABLED`        | `true`  | Enable visual highlighting on search result names/descriptions                     | Frontend   |

## Storage Layer Configuration

### EBean Configuration (MySQL/PostgreSQL)

| Environment Variable                        | Default                               | Description                                                                                                                                                             | Components                       |
| ------------------------------------------- | ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------- |
| `EBEAN_DATASOURCE_USERNAME`                 | `datahub`                             | Database username                                                                                                                                                       | GMS, MCE Consumer, System Update |
| `EBEAN_DATASOURCE_PASSWORD`                 | `datahub`                             | Database password                                                                                                                                                       | GMS, MCE Consumer, System Update |
| `EBEAN_DATASOURCE_URL`                      | `jdbc:mysql://localhost:3306/datahub` | JDBC URL                                                                                                                                                                | GMS, MCE Consumer, System Update |
| `EBEAN_DATASOURCE_DRIVER`                   | `com.mysql.jdbc.Driver`               | JDBC Driver                                                                                                                                                             | GMS, MCE Consumer, System Update |
| `EBEAN_MIN_CONNECTIONS`                     | `2`                                   | Minimum database connections                                                                                                                                            | GMS, MCE Consumer, System Update |
| `EBEAN_MAX_CONNECTIONS`                     | `50`                                  | Maximum database connections                                                                                                                                            | GMS, MCE Consumer, System Update |
| `EBEAN_MAX_INACTIVE_TIME_IN_SECS`           | `120`                                 | Maximum inactive time in seconds                                                                                                                                        | GMS, MCE Consumer, System Update |
| `EBEAN_MAX_AGE_MINUTES`                     | `120`                                 | Maximum age in minutes                                                                                                                                                  | GMS, MCE Consumer, System Update |
| `EBEAN_LEAK_TIME_MINUTES`                   | `15`                                  | Leak time in minutes                                                                                                                                                    | GMS, MCE Consumer, System Update |
| `EBEAN_WAIT_TIMEOUT_MILLIS`                 | `1000`                                | Wait timeout in milliseconds                                                                                                                                            | GMS, MCE Consumer, System Update |
| `EBEAN_CONNECT_TIMEOUT_SECONDS`             | `10`                                  | Seconds to wait for a new database connection. `0` leaves the driver default. A `connectTimeout` in the JDBC URL wins                                                   | GMS, MCE Consumer, System Update |
| `EBEAN_SOCKET_TIMEOUT_SECONDS`              | `0` (upgrade jobs: `3600`)            | Seconds a read from the database may stay silent before the connection fails. `0` waits forever. A `socketTimeout` in the JDBC URL wins. See the note below             | GMS, MCE Consumer, System Update |
| `EBEAN_AUTOCREATE`                          | `false`                               | Auto-create DDL                                                                                                                                                         | GMS, MCE Consumer, System Update |
| `EBEAN_POSTGRES_USE_AWS_IAM_AUTH`           | `false`                               | Use AWS IAM authentication for PostgreSQL                                                                                                                               | GMS, MCE Consumer, System Update |
| `EBEAN_USE_IAM_AUTH`                        | `false`                               | Enable cross-cloud IAM authentication (AWS/GCP)                                                                                                                         | GMS, MCE Consumer, System Update |
| `EBEAN_CLOUD_PROVIDER`                      | `auto`                                | Cloud provider (auto/aws/gcp/traditional)                                                                                                                               | GMS, MCE Consumer, System Update |
| `EBEAN_BATCH_GET_METHOD`                    | `IN`                                  | Batch get method (IN or UNION)                                                                                                                                          | GMS, MCE Consumer, System Update |
| `EBEAN_URL`                                 | _same as EBEAN_DATASOURCE_URL_        | Alternative property for database URL                                                                                                                                   | System Update                    |
| `EBEAN_MAX_TRANSACTION_RETRY`               | `null` (= **3**)                      | Max transaction retries for Ebean (`null` → 3 retries / 4 attempts)                                                                                                     | GMS, MCE Consumer, System Update |
| `EBEAN_RETRY_BACKOFF_SQL_STATES`            | `40001,40P01`                         | SQLStates that get exponential backoff between retries                                                                                                                  | GMS, MCE Consumer, System Update |
| `EBEAN_RETRY_BACKOFF_VENDOR_CODES`          | `1213`                                | Vendor error codes that get exponential backoff between retries                                                                                                         | GMS, MCE Consumer, System Update |
| `EBEAN_RETRY_INITIAL_BACKOFF_MS`            | `50`                                  | Initial backoff delay (ms) for deadlock/serialization retries                                                                                                           | GMS, MCE Consumer, System Update |
| `EBEAN_RETRY_MAX_BACKOFF_MS`                | `1000`                                | Maximum backoff delay (ms) for deadlock/serialization retries                                                                                                           | GMS, MCE Consumer, System Update |
| `EBEAN_RETRY_AFTER_SECONDS`                 | `1`                                   | Retry-After hint (seconds) on exhausted deadlock/serialization conflicts (OpenAPI/Rest.li)                                                                              | GMS, MCE Consumer, System Update |
| `OPTIMISTIC_LOCKING_ENABLED`                | `false`                               | Use CAS on `SystemMetadata.version` instead of `SELECT FOR UPDATE` for aspect writes                                                                                    | GMS, MCE Consumer, System Update |
| `SCOPED_RETRY_ENABLED`                      | `false`                               | Requires optimistic locking; on a CAS conflict, retry only the conflicted URN's branch in-transaction instead of re-running the whole batch                             | GMS, MCE Consumer, System Update |
| `ENTITY_WRITE_LOCK_BACKEND`                 | `none`                                | Per-`(urn, aspect)` write gate to serialize hot-key writers off the DB connection pool: `none` \| `hazelcast`. Requires optimistic locking; independent of scoped retry | GMS, MCE Consumer, System Update |
| `ENTITY_WRITE_LOCK_ACQUIRE_TIMEOUT_SECONDS` | `10`                                  | Max total wait to acquire the Hazelcast write gate before proceeding lockless (CAS still guards). Does not bound the Postgres advisory lock                             | GMS, MCE Consumer, System Update |
| `ENTITY_WRITE_LOCK_LEASE_SECONDS`           | `300`                                 | Maximum gate hold; auto-releases a lock held by a dead/hung holder (also fires for a healthy holder exceeding it). Set above the longest expected gated write           | GMS, MCE Consumer, System Update |
| `EBEAN_ENTITY_WRITE_ADVISORY_LOCK_ENABLED`  | `false`                               | PostgreSQL-only `pg_advisory_xact_lock` for write-vs-hard-delete deadlock ordering (blocks until released; independent of the gate, skipped when the gate is engaged)   | GMS, MCE Consumer, System Update |

`EBEAN_CONNECT_TIMEOUT_SECONDS` and `EBEAN_SOCKET_TIMEOUT_SECONDS` apply to MySQL, MariaDB and
PostgreSQL URLs, including `jdbc:aws-wrapper:` ones. Always give them in seconds: DataHub converts them
to the unit the driver expects. Values in the JDBC URL are passed to the driver as written.

The socket timeout is on only for `datahub-upgrade` jobs, where a dropped connection would otherwise hang
the job forever. It is off on GMS and the MCE consumer, because any statement that runs longer than the
timeout fails, even on a healthy connection. SqlSetup ignores `EBEAN_SOCKET_TIMEOUT_SECONDS`, because
index builds can be silent for hours; only a `socketTimeout` in the JDBC URL applies to it. A socket
timeout closes the connection but does not stop the statement on the database server.

Optimistic locking is configured independently for each process. Legacy rows without a
`SystemMetadata.version` use a plain update until the next write stamps a version. The flag is
ignored when `entityService.impl=cassandra`.

#### EBean read pool (optional)

See [Primary storage read pool](primary-storage-read-pool.md) for architecture, routing rules, and examples.

GMS can route **non-locking** entity-aspect reads (`forUpdate=false`) to a separate connection pool. Writes, transactions, write-intent reads (including optimistic-locking CAS reads), and `FOR UPDATE` reads always use the primary pool. The read pool uses **JDBC read-only** connections (`readOnly=true`).

| Environment Variable                        | Default                           | Description                                                                 | Components |
| ------------------------------------------- | --------------------------------- | --------------------------------------------------------------------------- | ---------- |
| `EBEAN_READ_POOL_ENABLED`                   | `false`                           | Enable a dedicated read pool for aspect DAO reads                           | GMS        |
| `EBEAN_READ_POOL_URL`                       | _same as primary `EBEAN_URL`_     | JDBC URL for the read pool; omit for **split-pool** mode (same DB, 2 pools) | GMS        |
| `EBEAN_READ_REPLICA_URL`                    | _(deprecated alias)_              | Legacy alias for `EBEAN_READ_POOL_URL`                                      | GMS        |
| `EBEAN_READ_POOL_MIN_CONNECTIONS`           | _same as `EBEAN_MIN_CONNECTIONS`_ | Minimum connections for the read pool                                       | GMS        |
| `EBEAN_READ_POOL_MAX_CONNECTIONS`           | _same as `EBEAN_MAX_CONNECTIONS`_ | Maximum connections for the read pool                                       | GMS        |
| `EBEAN_READ_POOL_MAX_INACTIVE_TIME_IN_SECS` | _same as primary_                 | Max inactive time (seconds) for the read pool                               | GMS        |
| `EBEAN_READ_POOL_MAX_AGE_MINUTES`           | _same as primary_                 | Max connection age (minutes) for the read pool                              | GMS        |
| `EBEAN_READ_POOL_LEAK_TIME_MINUTES`         | _same as primary_                 | Leak detection time (minutes) for the read pool                             | GMS        |
| `EBEAN_READ_POOL_WAIT_TIMEOUT_MILLIS`       | _same as primary_                 | Pool wait timeout (ms) for the read pool                                    | GMS        |

**Modes:** If `EBEAN_READ_POOL_URL` matches the primary URL, GMS uses **split-pool** mode (isolated connections, no replica lag benefit). If the URL points at a read replica host, GMS uses **replica** mode and isolates entity-cache keys by read preference.

**Read-only deployments:** When `DATAHUB_READ_ONLY=true`, the read pool is **not** registered even if `EBEAN_READ_POOL_ENABLED=true` (writes remain disabled on DAOs; a second pool would not help).

#### Cross-Cloud IAM Authentication

DataHub supports cross-cloud IAM authentication for both AWS and GCP cloud providers. This enables secure, passwordless database connections using cloud identity services.

**AWS IAM Authentication:**

- **PostgreSQL**: Uses native `wrapperPlugins: "iam"` configuration
- **MySQL**: Automatically swaps to MariaDB driver with `credentialType=AWS-IAM`
- **Detection**: Based on `AWS_REGION`, `AWS_ACCESS_KEY_ID`, or RDS URLs

**GCP IAM Authentication:**

- **MySQL/PostgreSQL**: Uses Cloud SQL Connector with `enableIamAuth=true`
- **Detection**: Based on `GOOGLE_APPLICATION_CREDENTIALS`, `GCP_PROJECT`, or Cloud SQL URLs

**Configuration Examples:**

```bash
# AWS RDS with IAM authentication
export EBEAN_USE_IAM_AUTH=true
export EBEAN_CLOUD_PROVIDER=aws
export EBEAN_DATASOURCE_URL=jdbc:mysql://rds-instance.amazonaws.com:3306/datahub
export AWS_REGION=us-west-2

# GCP Cloud SQL with IAM authentication
export EBEAN_USE_IAM_AUTH=true
export EBEAN_CLOUD_PROVIDER=gcp
export EBEAN_DATASOURCE_URL=jdbc:mysql://cloudsql-instance:3306/datahub
export INSTANCE_CONNECTION_NAME="project:region:instance"
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account.json"

# Auto-detection (recommended)
export EBEAN_USE_IAM_AUTH=true
export EBEAN_CLOUD_PROVIDER=auto
# Cloud provider automatically detected from environment variables
```

**Required Cloud-Specific Environment Variables:**

| Cloud Provider | Required Variables               | Description                                             |
| -------------- | -------------------------------- | ------------------------------------------------------- |
| **AWS**        | `AWS_REGION`                     | AWS region for RDS instances                            |
| **AWS**        | `AWS_ACCESS_KEY_ID`              | AWS access key (or use instance profile)                |
| **AWS**        | `AWS_SECRET_ACCESS_KEY`          | AWS secret key (or use instance profile)                |
| **AWS**        | `AWS_SESSION_TOKEN`              | AWS session token (optional, for temporary credentials) |
| **GCP**        | `INSTANCE_CONNECTION_NAME`       | Cloud SQL instance connection name                      |
| **GCP**        | `GOOGLE_APPLICATION_CREDENTIALS` | Path to service account JSON file                       |
| **GCP**        | `GCP_PROJECT`                    | GCP project ID (optional, for auto-detection)           |

### SQL Setup Configuration

The SQL Setup system provides automated database initialization and user management capabilities. These environment variables control the behavior of the `SqlSetup` upgrade step.

| Environment Variable         | Default       | Description                                                                                                                                        | Components                       |
| ---------------------------- | ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------- |
| `DATAHUB_SQL_SETUP_ENABLED`  | `false`       | Enable SQL setup functionality (alternative to passing SqlSetup upgrade arg)                                                                       | System Update                    |
| `CREATE_TABLES`              | `true`        | Whether to create database tables                                                                                                                  | System Update                    |
| `CREATE_DB`                  | `true`        | Whether to create the database (PostgreSQL only)                                                                                                   | System Update                    |
| `CREATE_SCHEMA`              | `true`        | Whether to run `CREATE SCHEMA` for `DATAHUB_POSTGRES_SCHEMA` (set `false` when the schema is pre-provisioned)                                      | System Update                    |
| `CREATE_USER`                | `false`       | Whether to create a new database user                                                                                                              | System Update                    |
| `CREATE_USER_USERNAME`       | _none_        | Username for the new database user to create (required if CREATE_USER=true)                                                                        | System Update                    |
| `CREATE_USER_PASSWORD`       | _none_        | Password for the new database user to create (required for traditional auth)                                                                       | System Update                    |
| `CDC_MCL_PROCESSING_ENABLED` | `false`       | Whether to create a CDC (Change Data Capture) user                                                                                                 | System Update                    |
| `CDC_USER`                   | `datahub_cdc` | Username for the CDC user                                                                                                                          | System Update                    |
| `CDC_PASSWORD`               | `datahub_cdc` | Password for the CDC user                                                                                                                          | System Update                    |
| `DATAHUB_POSTGRES_SCHEMA`    | `public`      | PostgreSQL schema for metadata tables. SqlSetup DDL and the GMS/MCE Ebean search path both use it. Default `public` does not rewrite the JDBC URL. | GMS, MCE Consumer, System Update |

**Note:** When `CREATE_USER=true`, you must explicitly set `CREATE_USER_USERNAME` environment variable. The system will not fall back to Ebean connection credentials for security reasons.

**PostgreSQL custom schema:** Set `DATAHUB_POSTGRES_SCHEMA` to your schema name (e.g. `dhub`) so SqlSetup creates metadata tables there and GMS / MCE set the Ebean pool search path to that schema (JDBC `currentSchema`). The deploy user needs `CREATE` on the database to create a missing schema, and `USAGE` and `CREATE` on a pre-existing schema to create metadata tables. The runtime role needs `USAGE` on that schema. Set `CREATE_SCHEMA=false` when the schema is pre-provisioned so SqlSetup only sets `search_path` and skips `CREATE SCHEMA`. Leaving the variable at `public` does not rewrite a JDBC URL that omits `currentSchema`. If the URL already sets `currentSchema` and its first entry names a different schema, startup fails — this variable is the schema both SqlSetup and the Ebean pool use. A `currentSchema` search-path list is kept when its first entry is this schema.

### Kubernetes scale-down (system update)

When the system-update job runs in a Kubernetes cluster, it can optionally prepare for blocking upgrades (e.g. reindex) by scaling down selected deployments and updating environment variables on others. Scale-down is conditional: it runs only when a blocking upgrade (such as BuildIndices when reindex is needed) requires it.

- **Scale-to-zero:** Deployments matched by label selectors (e.g. MAE/MCE consumers) are scaled to zero; their KEDA ScaledObjects are removed. Deployments that do not exist are skipped.
- **Deployment env updates:** A JSON array configures which deployments (by label selector) receive which env vars when scaling down (e.g. GMS: disable embedded consumers). Previous env values are stored and restored on failure or when retries are exceeded.
- **Parallel execution:** Rollout and scale-down operations run in parallel across deployments to reduce total wait time.
- **Retries and restore:** State (replica counts and env per deployment) is stored in a ConfigMap. If the step runs again (e.g. job restart), the attempt count increments. When attempts exceed `maxRetries`, the step restores all saved state, deletes the ConfigMap, and fails so the next run is not blocked.

These variables are typically set by the Helm chart for the system-update job; they are only used when the job runs in-cluster.

| Environment Variable                            | Default | Description                                                                                             | Components    |
| ----------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------- | ------------- |
| `DATAHUB_UPGRADE_K8_SCALE_DOWN_ENABLED`         | `true`  | Master switch for K8 scale-down (must be true for scale-down to run)                                    | System Update |
| `DATAHUB_UPGRADE_K8_SCALE_DOWN_JAVA_ENABLED`    | `false` | Use the Java-based scale-down step (opt-in; set true to enable)                                         | System Update |
| `DATAHUB_UPGRADE_K8_SCALE_DOWN_MAX_RETRIES`     | `3`     | Max scale-down attempts across job restarts before restoring state, deleting the ConfigMap, failing     | System Update |
| `DATAHUB_UPGRADE_K8_SCALE_DOWN_LABEL_SELECTORS` | (Helm)  | Comma-separated label selectors for deployments to scale to zero (e.g. MAE, MCE)                        | System Update |
| `DATAHUB_UPGRADE_K8_DEPLOYMENT_ENV_UPDATES`     | (Helm)  | JSON array of `{"labelSelector":"...","env":{...}}` for deployments that get env vars when scaling down | System Update |
| `DATAHUB_UPGRADE_K8_ROLLOUT_MAX_WAIT_SECONDS`   | `1800`  | Max seconds to wait per deployment rollout (scale or env change); default 30 min                        | System Update |
| `DATAHUB_UPGRADE_K8_ROLLOUT_POLL_SECONDS`       | `5`     | Seconds between polls when waiting for rollout                                                          | System Update |
| `NAMESPACE`                                     | (pod)   | Kubernetes namespace (set via downward API in Helm)                                                     | System Update |
| `HELM_RELEASE_NAME`                             | (Helm)  | Helm release name (used for state ConfigMap name)                                                       | System Update |

### Kubernetes Operations API (OpenAPI)

When GMS runs inside a Kubernetes cluster, the OpenAPI service can expose a Kubernetes operations controller that allows listing and modifying cluster resources (deployments, pods, config maps, cron jobs) in the current namespace. This is disabled when not in a K8 environment or when the flag below is false.

| Environment Variable                | Default | Description                                                                                           | Components |
| ----------------------------------- | ------- | ----------------------------------------------------------------------------------------------------- | ---------- |
| `KUBERNETES_OPERATIONS_API_ENABLED` | `true`  | Enable the OpenAPI Kubernetes operations controller. Set to `false` to disable the K8 operations API. | GMS        |

**IAM Authentication:** IAM authentication is automatically detected when `CREATE_USER=true` and `CREATE_USER_PASSWORD` is not set or is empty. The system will create users with IAM authentication for supported cloud databases:

- **AWS RDS MySQL**: Creates user with AWSAuthenticationPlugin
- **AWS RDS PostgreSQL**: Creates user and grants `rds_iam` role
- **GCP Cloud SQL**: IAM authentication is managed through Cloud SQL IAM database users

When using traditional username/password authentication, both `CREATE_USER_USERNAME` and `CREATE_USER_PASSWORD` must be set.

### Cassandra Configuration

| Environment Variable            | Default       | Description           | Components                       |
| ------------------------------- | ------------- | --------------------- | -------------------------------- |
| `CASSANDRA_DATASOURCE_USERNAME` | `cassandra`   | Cassandra username    | GMS, MCE Consumer, System Update |
| `CASSANDRA_DATASOURCE_PASSWORD` | `cassandra`   | Cassandra password    | GMS, MCE Consumer, System Update |
| `CASSANDRA_HOSTS`               | `cassandra`   | Cassandra hosts       | GMS, MCE Consumer, System Update |
| `CASSANDRA_PORT`                | `9042`        | Cassandra port        | GMS, MCE Consumer, System Update |
| `CASSANDRA_DATACENTER`          | `datacenter1` | Cassandra datacenter  | GMS, MCE Consumer, System Update |
| `CASSANDRA_KEYSPACE`            | `datahub`     | Cassandra keyspace    | GMS, MCE Consumer, System Update |
| `CASSANDRA_USE_SSL`             | `false`       | Use SSL for Cassandra | GMS, MCE Consumer, System Update |

#### Cassandra read pool (optional)

See [Primary storage read pool](primary-storage-read-pool.md) for architecture, routing rules, and examples.

When `entityService.impl=cassandra`, GMS can route non-locking aspect reads to a separate Cassandra session. Same routing semantics as the EBean read pool above (see the guide for replica credentials).

| Environment Variable                  | Default                          | Description                                                          | Components |
| ------------------------------------- | -------------------------------- | -------------------------------------------------------------------- | ---------- |
| `CASSANDRA_READ_POOL_ENABLED`         | `false`                          | Enable a dedicated read session for aspect DAO reads                 | GMS        |
| `CASSANDRA_READ_POOL_HOSTS`           | _same as `CASSANDRA_HOSTS`_      | Contact points for the read pool; omit for split-pool (same cluster) | GMS        |
| `CASSANDRA_READ_REPLICA_HOSTS`        | _(deprecated alias)_             | Legacy alias for `CASSANDRA_READ_POOL_HOSTS`                         | GMS        |
| `CASSANDRA_READ_POOL_PORT`            | _same as `CASSANDRA_PORT`_       | Port for the read pool                                               | GMS        |
| `CASSANDRA_READ_POOL_DATACENTER`      | _same as `CASSANDRA_DATACENTER`_ | Datacenter for the read pool                                         | GMS        |
| `CASSANDRA_READ_POOL_MIN_CONNECTIONS` | `2`                              | Minimum connections for the read pool                                | GMS        |
| `CASSANDRA_READ_POOL_MAX_CONNECTIONS` | `8`                              | Maximum connections for the read pool                                | GMS        |

**Read-only deployments:** When `DATAHUB_READ_ONLY=true`, the Cassandra read pool is not registered even if `CASSANDRA_READ_POOL_ENABLED=true`.

### Elasticsearch Configuration

| Environment Variable                       | Default         | Description                                                                                                                                                                                                                                    | Components                                     |
| ------------------------------------------ | --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `ELASTICSEARCH_URI`                        | `null`          | Full endpoint as `scheme://host:port[/pathPrefix]` for the primary cluster. When set it supersedes `ELASTICSEARCH_HOST`, `ELASTICSEARCH_PORT`, `ELASTICSEARCH_USE_SSL` and `ELASTICSEARCH_PATH_PREFIX`, which are then ignored with a warning. | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_HOST`                       | `localhost`     | Elasticsearch host                                                                                                                                                                                                                             | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_PORT`                       | `9200`          | Elasticsearch port                                                                                                                                                                                                                             | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_THREAD_COUNT`               | `2`             | Elasticsearch thread count                                                                                                                                                                                                                     | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CONNECTION_REQUEST_TIMEOUT` | `5000`          | Connection request timeout (in milliseconds)                                                                                                                                                                                                   | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SOCKET_TIMEOUT`             | `30000`         | Socket timeout for established connections (in milliseconds)                                                                                                                                                                                   | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_USERNAME`                   | `null`          | Elasticsearch username                                                                                                                                                                                                                         | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_PASSWORD`                   | `null`          | Elasticsearch password                                                                                                                                                                                                                         | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_PATH_PREFIX`                | `null`          | Elasticsearch path prefix                                                                                                                                                                                                                      | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_USE_SSL`                    | `false`         | Use SSL for Elasticsearch                                                                                                                                                                                                                      | GMS, MAE Consumer, MCE Consumer, System Update |
| `OPENSEARCH_USE_AWS_IAM_AUTH`              | `false`         | Use AWS IAM authentication for OpenSearch                                                                                                                                                                                                      | GMS, MAE Consumer, MCE Consumer, System Update |
| `AWS_REGION`                               | `null`          | AWS region                                                                                                                                                                                                                                     | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_IMPLEMENTATION`             | `elasticsearch` | Implementation (elasticsearch or opensearch)                                                                                                                                                                                                   | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTIC_ID_HASH_ALGO`                     | `MD5`           | ID hash algorithm                                                                                                                                                                                                                              | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_DATA_NODE_COUNT`            | `1`             | Number of Elasticsearch data nodes                                                                                                                                                                                                             | GMS, MAE Consumer, MCE Consumer, System Update |

#### Dedicated read connection pool (optional)

When `ELASTICSEARCH_READ_POOL_ENABLED=true`, each cluster's search client shim opens a separate HTTP connection pool for read operations (`search`, `scroll`, `count`, `explain`, PIT, kNN, metadata lookups) so interactive queries are isolated from bulk indexing and admin writes (`_bulk`, by-query, index mutations, `getDocument` read-before-write during V3 indexing).

| Environment Variable                                 | Default                                               | Description                                                                                | Components                                     |
| ---------------------------------------------------- | ----------------------------------------------------- | ------------------------------------------------------------------------------------------ | ---------------------------------------------- |
| `ELASTICSEARCH_READ_POOL_ENABLED`                    | `false`                                               | Enable a dedicated HTTP connection pool for search read operations                         | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_READ_POOL_THREAD_COUNT`               | _inherits cluster / `ELASTICSEARCH_THREAD_COUNT`_     | I/O reactor thread count for the read pool                                                 | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_READ_POOL_MAX_CONNECTIONS`            | `2 * max(2, read threadCount)` (`4` by default)       | Maximum concurrent HTTP connections for the read pool                                      | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_READ_POOL_CONNECTION_REQUEST_TIMEOUT` | _inherits `ELASTICSEARCH_CONNECTION_REQUEST_TIMEOUT`_ | Connection request timeout (ms) for the read pool (does not inherit MAE timeout increases) | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_READ_POOL_SOCKET_TIMEOUT`             | _inherits `ELASTICSEARCH_SOCKET_TIMEOUT`_             | Socket timeout (ms) for the read pool (does not inherit MAE timeout increases)             | GMS, MAE Consumer, MCE Consumer, System Update |

#### Optional second search cluster

DataHub can connect to more than one search cluster. Clusters are named: `primary` is required and
is what all the variables above configure, and `secondary` is optional. A cluster owns its own
endpoint, credentials, TLS material, engine and sizing — nothing is inherited from another cluster,
so leaving `ELASTICSEARCH_CLUSTERS_SECONDARY_URI` blank simply means there is no second connection.

Index names default to the deployment-wide `INDEX_PREFIX` on every cluster. Set
`ELASTICSEARCH_CLUSTERS_PRIMARY_INDEX_PREFIX` or
`ELASTICSEARCH_CLUSTERS_SECONDARY_INDEX_PREFIX` to override one cluster; a blank value inherits
`INDEX_PREFIX`. A set overlay is the prefix `IndexConvention` uses for every index family on that
cluster (entity, graph, usage, timeseries, system-metadata) for both reads and writes. Families whose
cluster overlay is blank still use `INDEX_PREFIX`, or an extension `IndexPrefixResolver` when one is
registered.

Operational tuning (`ELASTICSEARCH_BULK_*`, `ELASTICSEARCH_BUILD_INDICES_*`, and the non-sizing
index settings) stays deployment-wide and applies to every cluster.

| Environment Variable                                | Default        | Description                                                                                            | Components                                     |
| --------------------------------------------------- | -------------- | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------- |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_URI`              | `null`         | Endpoint of the second cluster as `scheme://host:port[/pathPrefix]`. Blank means unused.               | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_USERNAME`         | `null`         | Username for the second cluster                                                                        | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_PASSWORD`         | `null`         | Password for the second cluster                                                                        | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_DATA_NODE_COUNT`  | `null`         | Data node count for the second cluster; never copied from primary                                      | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_NUM_SHARDS`       | `null`         | Shards per index on the second cluster; defaults to that cluster's data node count                     | System Update                                  |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_NUM_REPLICAS`     | `1`            | Replicas per index on the second cluster                                                               | System Update                                  |
| `ELASTICSEARCH_CLUSTERS_PRIMARY_INDEX_PREFIX`       | `INDEX_PREFIX` | Override index prefix on the primary cluster. Blank inherits `INDEX_PREFIX`.                           | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_INDEX_PREFIX`     | `INDEX_PREFIX` | Override index prefix on the second cluster. Blank inherits `INDEX_PREFIX`.                            | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_SHIM_ENGINE_TYPE` | `AUTO_DETECT`  | Engine of the second cluster. Unset means auto-detect — it never inherits the primary's pinned engine. | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_SHIM_AUTO_DETECT` | `true`         | Detect the engine by connecting. Takes precedence over the configured engine type.                     | GMS, MAE Consumer, MCE Consumer, System Update |

Which cluster serves each subsystem is set separately. Every entry defaults to `primary`, so an
existing deployment behaves exactly as before. Startup fails if an entry names a cluster with no
URI, rather than deferring the error to the first query.

| Environment Variable                              | Default   | Description                                            | Components                                     |
| ------------------------------------------------- | --------- | ------------------------------------------------------ | ---------------------------------------------- |
| `ELASTICSEARCH_COMPONENT_CLUSTER_SEARCH_V2`       | `primary` | Cluster hosting Search V2 entity indices (`*index_v2`) | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_COMPONENT_CLUSTER_SEARCH_V3`       | `primary` | Cluster hosting Search V3 entity indices (`*index_v3`) | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_COMPONENT_CLUSTER_SEMANTIC`        | `primary` | Cluster hosting semantic/kNN indices                   | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_COMPONENT_CLUSTER_GRAPH`           | `primary` | Cluster hosting the graph index                        | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_COMPONENT_CLUSTER_TIMESERIES`      | `primary` | Cluster hosting timeseries aspect indices              | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_COMPONENT_CLUSTER_SYSTEM_METADATA` | `primary` | Cluster hosting the system metadata index              | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_COMPONENT_CLUSTER_USAGE`           | `primary` | Cluster hosting usage event indices                    | GMS, MAE Consumer, MCE Consumer, System Update |

Search V2 and Search V3 route independently, so a dual-write migration can keep both families on
one cluster or split them. Pointing Search V3 at a second cluster does not by itself change which
family is read.

#### Search V3 feature switches

Each Search V3 feature has its own switch. Search V3 write, keyword read, and query templates are
on by default, and the V2 entity index is off. Hybrid read stays off. Semantic search reads the
same index family as keyword search. A change takes effect on restart.

This release flips four defaults: `ELASTICSEARCH_ENTITY_INDEX_V2_ENABLED` is off (it was on),
`ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED` and `ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED`
are on, and `SEARCH_V3_TEMPLATES_ENABLED` is on. A process that starts with a V2 entity index whose
paired V3 index is not marked complete overrides these in memory: it keeps V2 enabled, keeps V3
keyword reads and hybrid reads off, and logs a warning. The override lifts on the next start once
every paired V3 index is complete. An install that already reads V3, with V2 off, sets
`ELASTICSEARCH_ENTITY_INDEX_V3_CUTOVER_ACKNOWLEDGED` for that one start, so startup records the
cutover instead of serving the stale V2 indices. Do not derive the flag from a chart's search mode.
Later starts trust the retired stamp even if the flag stays set. The stamp is written when every
paired V3 index exists, is not marked incomplete, and at least one holds a document of its entity
type. A type whose V2 index has no documents is unused and does not have to. A type whose V2 index
has documents and whose V3 index has none stays on V2.
See [Moving search to V3](../how/upgrading-datahub.md#moving-search-to-v3).

| Environment Variable                                 | Default                              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Components                                     |
| ---------------------------------------------------- | ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `ELASTICSEARCH_ENTITY_INDEX_V2_ENABLED`              | `false`                              | Serve and maintain Search V2 entity indices (`*index_v2`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_ENTITY_INDEX_V3_ENABLED`              | `true`                               | Write entity documents to Search V3 indices (`*index_v3`). Off ignores keyword read and hybrid. Search then serves from V2 only if V2 is on; with both off there is no entity index.                                                                                                                                                                                                                                                                                                                                                                     | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED` | `true`                               | Serve keyword search, browse, scroll, and lineage search from V3. Off, while V2 is still on, keeps those reads on V2. V3 writes can stay on. Semantic search follows this switch.                                                                                                                                                                                                                                                                                                                                                                        | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_ENTITY_INDEX_V3_CUTOVER_ACKNOWLEDGED` | `false`                              | One-start statement that this install already reads V3 with V2 off. Do not derive it from a chart's search mode. Later starts trust the retired stamp even if the flag stays set. Stamps V2 retired when every paired V3 index exists, is not marked incomplete, and at least one holds a document of its entity type. A type whose V2 index has no documents is unused and does not have to. A type whose V2 index has documents and whose V3 index has none stays on V2.                                                                               | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_ENTITY_INDEX_V3_HYBRID_READ_ENABLED`  | `false`                              | Rerank full-text keyword results with V3 document vectors. Off leaves keyword ranking unchanged. On refuses to start unless V3 write is on and semantic search reads V3 (keyword read on, or V2 off), with an embedding provider and the active model's mapping.                                                                                                                                                                                                                                                                                         | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_ENTITY_INDEX_V3_MIN_TOKEN_LENGTH`     | `2`                                  | Shortest word Search V3 indexes and searches. Changing it reindexes the V3 indices.                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SEMANTIC_SEARCH_ENABLED`              | `false`                              | Enable semantic search. See [Semantic Search Configuration](../how-to/semantic-search-configuration.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                 | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SEMANTIC_GENERATION_ENABLED`          | `false`                              | Protect service-generated semantic profiles: client writes cannot remove or change their vectors, only the apply path can. Requires `semanticSearch.profiles.active` in the application config (it has no env var), and GMS fails to start without it. See [Semantic Search Configuration](../how-to/semantic-search-configuration.md).                                                                                                                                                                                                                  | GMS, MAE Consumer, MCE Consumer                |
| `SEARCH_V3_BUSINESS_ATTRIBUTE_EXPANSION_ENABLED`     | `false`                              | While indexing a Search V3 document, copy a referenced business attribute's searchable fields onto that document. Off stores the attribute URN from the event and does not read the attribute. V2 indexing is unchanged.                                                                                                                                                                                                                                                                                                                                 | GMS, MAE Consumer, MCE Consumer, System Update |
| `SEARCH_V3_DEFER_MATCHED_FIELD_SOURCE`               | `false`                              | Read matched-field source for a template search's page rows in one extra request after ranking, instead of for every hit in the widened ranking window. It only has an effect when that window is wider than the batch the DAO fetches: a post-process component that widens the window, or hybrid read with `SEARCH_SERVICE_BATCH_SIZE` below 100. With default settings it changes nothing. Enable it only in that case, and only when keyword latency improves on your data. When the extra request succeeds, matched fields are the same either way. | GMS                                            |
| `SEARCH_V3_TEMPLATES_ENABLED`                        | `true`                               | Rank keyword search with Search V3 query templates. Off keeps the Java query builder even when keyword read is on. On serves templates only when keyword reads use V3. See [Search V3 query templates](../how/search.md#search-v3-query-templates).                                                                                                                                                                                                                                                                                                      | GMS                                            |
| `SEARCH_V3_TEMPLATES_DEFAULT_FULLTEXT`               | `urn:li:searchTemplate:search`       | Template for keyword search when the search surface names none.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | GMS                                            |
| `SEARCH_V3_TEMPLATES_DEFAULT_STRUCTURED`             | `urn:li:searchTemplate:structured`   | Template for searches with full text off, when the search surface names none.                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | GMS                                            |
| `SEARCH_V3_TEMPLATES_DEFAULT_SEARCH_ENTITIES`        | `urn:li:searchTemplate:searchLight`  | Template for keyword search on the `searchEntities` surface.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS                                            |
| `SEARCH_V3_TEMPLATES_DEFAULT_SCROLL_ENTITIES`        | `urn:li:searchTemplate:search`       | Template for keyword search on the `scrollEntities` surface.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS                                            |
| `SEARCH_V3_TEMPLATES_DEFAULT_AGGREGATE_ENTITIES`     | `urn:li:searchTemplate:search`       | Template for keyword search on the `aggregateEntities` surface.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | GMS                                            |
| `SEARCH_V3_TEMPLATES_DEFAULT_SEMANTIC_SEARCH`        | `urn:li:searchTemplate:semantic`     | Template for the `semanticSearch` surface. It must name a vector template.                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | GMS                                            |
| `SEARCH_V3_TEMPLATES_DEFAULT_AUTOCOMPLETE`           | `urn:li:searchTemplate:autocomplete` | Template for autocomplete. GMS does not start when it is blank.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | GMS                                            |
| `MCP_VALIDATION_VIEW_SEARCH_TEMPLATE`                | `true`                               | Check the search template a View names, on every write API: a global View may name a system or global template, and a personal View also a personal template its creator owns. Off, a View may name any search template; with view authorization on, a search through the View still needs read access to it unless it is a shipped system template.                                                                                                                                                                                                     | GMS                                            |

With `ELASTICSEARCH_ENTITY_INDEX_V2_ENABLED` set to `false` and V3 write on, keyword reads use V3
even when `ELASTICSEARCH_ENTITY_INDEX_V3_KEYWORD_READ_ENABLED` is `false`, because no V2 index
remains. Semantic search behavior is in
[Semantic Search Configuration](../how-to/semantic-search-configuration.md#search-v3). Template
ranking is in [Search](../how/search.md#search-v3-query-templates).

#### Moving a non-entity index family to another cluster

Graph, timeseries, system-metadata and usage-event indices can be moved to another named cluster
without downtime and without rebuilding them from primary storage (timeseries aspects and usage
events exist only in the index). Each family is migrated independently: `ELASTICSEARCH_COMPONENT_CLUSTER_<FAMILY>`
keeps meaning "which cluster serves the family", and a migration block says which other cluster also
receives its writes while system-update copies its history there and verifies it. The sequence is one
deploy to migrate, one deploy to flip, and a bake with a reverse mirror so rollback is a flag flip:

| Phase                | `ELASTICSEARCH_COMPONENT_CLUSTER_GRAPH` | `..._CLUSTER_MIGRATION_GRAPH_TARGET_CLUSTER` | `..._COPY_ENABLED` | Effect                                                                                                     |
| -------------------- | --------------------------------------- | -------------------------------------------- | ------------------ | ---------------------------------------------------------------------------------------------------------- |
| today                | `primary`                               | blank                                        | n/a                | unchanged                                                                                                  |
| deploy N (migrate)   | `primary`                               | `secondary`                                  | `true`             | blocking step creates the target indices; GMS and MAE mirror writes; non-blocking step copies and verifies |
| deploy N+1 (flip)    | `secondary`                             | `primary`                                    | `false`            | the target serves; writes are mirrored back so a rollback has no data gap; nothing is copied               |
| rollback (if needed) | `primary`                               | `secondary`                                  | `false`            | the old cluster serves and is current                                                                      |
| done                 | `secondary`                             | blank                                        | n/a                | mirror off; delete the old cluster's indices by hand                                                       |

Watch `ClusterMigrationCopy_<family>` in the non-blocking system-update log. It waits up to
`ELASTICSEARCH_CLUSTER_MIGRATION_LIVE_WRITER_WAIT_MINUTES` for both live writers (GMS and the MAE
consumer) to report their mirror live, which they do within a minute of starting, so the non-blocking
run of the migrating deploy normally carries the family to `VERIFIED` on its own. It also waits, within
the same budget, until every writer of the previous rollout has stopped: each GMS and MAE consumer
reports itself once a minute on `urn:li:dataHubUpgrade:ClusterMigrationWriters` whenever a second
cluster is declared, whether or not it migrates anything, and a pod that started before the
rollout's stamp and is still reporting is serving the old configuration without the mirror. A pod
running a version without this report cannot be seen, so declare the second cluster in a deploy
before the one that migrates. Before it verifies, the documents the target received before the copy
began are reconciled against the source (a delete those pods made without the mirror is repaired
there), and a pass over everything written since the mirror started repeats until a pass writes
nothing on the target. Past the wait, or at `..._COPY_MAX_HOURS`, it returns and resumes on the next
run or on demand with `SystemUpdateNonBlocking -n ClusterMigrationCopy`. The
migration row (`urn:li:dataHubUpgrade:ClusterMigration_<family>_<source>_to_<target>`) carries the plan,
per-partition progress and the verification counts; flip only after its status is `VERIFIED`. The
blocking step refuses to point a family at another cluster only while its current migration's copy is
part way through; a prepared or verified migration, the reverse mirror among them, can be pointed
elsewhere and back, which is what the rollback does. Usage events mirrored to a cluster while it was
not serving join its rollover alias (or data stream) on the first system update after it serves again.

| Environment Variable                                                          | Default     | Description                                                                                                                                                                                                                                                                                                                               | Components                                     |
| ----------------------------------------------------------------------------- | ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_TARGET_CLUSTER`                     | blank       | Cluster that also receives the family's writes. `<FAMILY>` is `GRAPH`, `TIMESERIES`, `SYSTEM_METADATA` or `USAGE`. Blank means no migration.                                                                                                                                                                                              | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_ENABLED`                       | `true`      | Whether system-update copies the family's history to the target and verifies it. `false` mirrors only (the bake after a flip); a `true` left on after the flip is set aside by the blocking job, since nothing is left to copy once the reverse migration has verified.                                                                   | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_MODE`                          | `inProcess` | `inProcess` pages the source and bulk-creates on the target through each cluster's own client; `remoteReindex` has the target's `_reindex` pull from the source; `external` skips the copy because a snapshot was restored by hand.                                                                                                       | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_PARALLELISM`                   | `4`         | Partitions copied at once, bounded by the connection pool of each cluster (its `threadCount`, at least 2).                                                                                                                                                                                                                                | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_BATCH_SIZE`                    | `1000`      | Documents per page or per remote reindex batch.                                                                                                                                                                                                                                                                                           | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_MAX_HOURS`                     | `0`         | Time budget per non-blocking run; `0` is unlimited. The copy resumes on the next run.                                                                                                                                                                                                                                                     | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_TARGET_DOCS_PER_PARTITION`     | `20000000`  | Partitions larger than this are split by the family's time field.                                                                                                                                                                                                                                                                         | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_SKEW_MS`                       | `300000`    | Margin subtracted from the start of the windowed pass and of the delete-log replay. The replay itself needs no margin: every document a logged operation touched is reconciled against the source, deleted where the source lacks it and written again where the source holds it.                                                         | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_EXTERNAL_WATERMARK_EPOCH_MS`   | blank       | `external` mode only: when the restored snapshot was taken.                                                                                                                                                                                                                                                                               | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_REMOTE_HOST`                   | blank       | `remoteReindex` only: the source as the target cluster's nodes reach it (`scheme://host:port`), for example an AWS VPC endpoint connection address; default the serving cluster's uri.                                                                                                                                                    | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_REMOTE_USERNAME` / `_PASSWORD` | blank       | `remoteReindex` only: credentials the target presents to the source; default the serving cluster's basic-auth user.                                                                                                                                                                                                                       | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_<FAMILY>_COPY_REMOTE_EXTERNAL`               | `false`     | `remoteReindex` only: set `true` between two AWS OpenSearch Service VPC domains. Self-managed engines reject the key.                                                                                                                                                                                                                     | System Update                                  |
| `ELASTICSEARCH_CLUSTER_MIGRATION_PROCESS_ROLE`                                | `gms`       | Which process a deployment is (`gms`, `mae`, `upgrade`); the MAE consumer and system-update profiles set theirs. Each process records its role on the family's migration row at startup, and the copy waits for `gms` and `mae`. A GMS that runs the MCL consumer itself (`MAE_CONSUMER_ENABLED` or `MCL_CONSUMER_ENABLED`) records both. | GMS, MAE Consumer, System Update               |
| `ELASTICSEARCH_CLUSTER_MIGRATION_LIVE_WRITER_WAIT_MINUTES`                    | `30`        | How long the non-blocking copy waits for GMS and the MAE consumer to record their mirror markers before it reads the source; `0` returns at once and leaves the copy to a later run.                                                                                                                                                      | System Update                                  |

Mirrored writes ride the target cluster's own bulk processor and inherit its delivery semantics
(ack-after-transfer, retries); a target outage during a migration is a write outage for that family.
`inProcess` works with every connection configuration, IAM included, and needs nothing from either
cluster. `remoteReindex` is server side but the source fetch is made by the target's nodes: on AWS it
needs a VPC endpoint connection (or public endpoints), a source user with `cluster:monitor/main`, and
basic auth unless the pair supports IAM pass-through; self-managed targets need `reindex.remote.allowlist`
(OpenSearch) or `reindex.remote.whitelist` (Elasticsearch) in the node settings. Usage events are
copied per backing index into staging indices (`<prefix>_datahub_usage_migration-*`) that are adopted
into the target's rollover alias (OpenSearch) or data stream (Elasticsearch); the live staging index
receives mirrored events until the flip, and the first non-blocking run after the flip, once the pods
report the reverse mirror live, sweeps the old write index into it. It stays writable, since a
rollback mirrors into it again. The delete log the mirror keeps while the copy runs is removed by the
first system update after the row reaches `VERIFIED`.

#### MAE consumer (`metadata-jobs/mae-consumer-job`)

The MAE consumer runs in **its own** process and shares the same `ESBulkProcessor` / `searchClientShim` wiring as GMS. **By-query** `RequestOptions` use **`ELASTICSEARCH_BULK_BY_QUERY_SLOW_OPERATION_TIMEOUT_SECONDS`** for both GMS and MAE (not separate MAE overrides). **MAE-only** tuning is RestClient-oriented: **`MAE_ELASTICSEARCH_SOCKET_TIMEOUT`**, **`MAE_ELASTICSEARCH_CONNECTION_REQUEST_TIMEOUT`**, etc. **`ELASTICSEARCH_BUILD_INDICES_SLOW_OPERATION_TIMEOUT_SECONDS`** applies only to **system-update / build-indices** (`elasticsearch.buildIndices`). [`env/docker/mae-consumer.env`](../../env/docker/mae-consumer.env) sets longer values than generic quickstart defaults where appropriate.

#### SSL Context Configuration

| Environment Variable                    | Default | Description                      | Components                                     |
| --------------------------------------- | ------- | -------------------------------- | ---------------------------------------------- |
| `ELASTICSEARCH_SSL_PROTOCOL`            | `null`  | SSL protocol                     | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_SECURE_RANDOM_IMPL`  | `null`  | SSL secure random implementation | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_TRUSTSTORE_FILE`     | `null`  | SSL truststore file              | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_TRUSTSTORE_TYPE`     | `null`  | SSL truststore type              | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_TRUSTSTORE_PASSWORD` | `null`  | SSL truststore password          | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_KEYSTORE_FILE`       | `null`  | SSL keystore file                | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_KEYSTORE_TYPE`       | `null`  | SSL keystore type                | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_KEYSTORE_PASSWORD`   | `null`  | SSL keystore password            | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_SSL_KEY_PASSWORD`        | `null`  | SSL key password                 | GMS, MAE Consumer, MCE Consumer, System Update |

#### HTTP proxy (per cluster)

Optional HTTP proxy for RestClient connections to a named search cluster. An explicit `proxy.host` always wins. When host is blank and `useSystemProxyProperties` is true (the default), the client reads **only** JVM proxy properties: `http.proxyHost` / `http.proxyPort`, `https.proxyHost` / `https.proxyPort`, and `http.nonProxyHosts`. It does **not** call Apache `HttpAsyncClientBuilder.useSystemProperties()`, so `http.maxConnections`, `http.keepAlive`, and `javax.net.ssl.trustStore*` are ignored.

To send primary through a JVM proxy but keep secondary direct, set `ELASTICSEARCH_CLUSTERS_SECONDARY_PROXY_USE_SYSTEM_PROXY_PROPERTIES=false`.

| Environment Variable                                                             | Default        | Description                                           | Components                                     |
| -------------------------------------------------------------------------------- | -------------- | ----------------------------------------------------- | ---------------------------------------------- |
| `ELASTICSEARCH_PROXY_HOST` / `ELASTICSEARCH_CLUSTERS_PRIMARY_PROXY_HOST`         | `null`         | Explicit HTTP proxy host for the primary cluster      | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_PROXY_PORT` / `ELASTICSEARCH_CLUSTERS_PRIMARY_PROXY_PORT`         | scheme default | Explicit proxy port                                   | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_PROXY_SCHEME` / `ELASTICSEARCH_CLUSTERS_PRIMARY_PROXY_SCHEME`     | `http`         | Proxy URI scheme (`http` or `https`)                  | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_PROXY_USERNAME` / `ELASTICSEARCH_CLUSTERS_PRIMARY_PROXY_USERNAME` | `null`         | Optional proxy basic-auth user                        | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_PROXY_PASSWORD` / `ELASTICSEARCH_CLUSTERS_PRIMARY_PROXY_PASSWORD` | `null`         | Optional proxy basic-auth password                    | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_PRIMARY_PROXY_USE_SYSTEM_PROXY_PROPERTIES`               | `true`         | When host is blank, honor JVM proxy system properties | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_PROXY_HOST`                                    | `null`         | Explicit HTTP proxy host for the secondary cluster    | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_PROXY_PORT`                                    | scheme default | Explicit proxy port                                   | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_PROXY_SCHEME`                                  | `http`         | Proxy URI scheme                                      | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_PROXY_USERNAME`                                | `null`         | Optional proxy basic-auth user                        | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_PROXY_PASSWORD`                                | `null`         | Optional proxy basic-auth password                    | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_CLUSTERS_SECONDARY_PROXY_USE_SYSTEM_PROXY_PROPERTIES`             | `true`         | When host is blank, honor JVM proxy system properties | GMS, MAE Consumer, MCE Consumer, System Update |

#### Bulk Operations Configuration

| Environment Variable                                         | Default   | Description                                                                                                                                                                                  | Components        |
| ------------------------------------------------------------ | --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------- |
| `ES_BULK_DELETE_BATCH_SIZE`                                  | `5000`    | Bulk delete batch size                                                                                                                                                                       | GMS, MAE Consumer |
| `ES_BULK_DELETE_SLICES`                                      | `auto`    | Bulk delete slices                                                                                                                                                                           | GMS, MAE Consumer |
| `ES_BULK_DELETE_POLL_INTERVAL`                               | `30`      | Bulk delete poll interval                                                                                                                                                                    | GMS, MAE Consumer |
| `ES_BULK_DELETE_POLL_UNIT`                                   | `SECONDS` | Bulk delete poll unit                                                                                                                                                                        | GMS, MAE Consumer |
| `ES_BULK_DELETE_TIMEOUT`                                     | `30`      | Bulk delete timeout                                                                                                                                                                          | GMS, MAE Consumer |
| `ES_BULK_DELETE_TIMEOUT_UNIT`                                | `MINUTES` | Bulk delete timeout unit                                                                                                                                                                     | GMS, MAE Consumer |
| `ES_BULK_DELETE_NUM_RETRIES`                                 | `3`       | Bulk delete number of retries                                                                                                                                                                | GMS, MAE Consumer |
| `ES_BULK_ASYNC`                                              | `true`    | Enable async bulk operations                                                                                                                                                                 | GMS, MAE Consumer |
| `ES_BULK_REQUESTS_LIMIT`                                     | `1000`    | Bulk requests limit                                                                                                                                                                          | GMS, MAE Consumer |
| `ES_BULK_FLUSH_PERIOD`                                       | `1`       | Bulk flush period                                                                                                                                                                            | GMS, MAE Consumer |
| `ES_BULK_NUM_RETRIES`                                        | `3`       | Bulk number of retries                                                                                                                                                                       | GMS, MAE Consumer |
| `ES_BULK_RETRY_INTERVAL`                                     | `1`       | Bulk retry interval                                                                                                                                                                          | GMS, MAE Consumer |
| `ES_BULK_REFRESH_POLICY`                                     | `NONE`    | Bulk refresh policy (`NONE`, `IMMEDIATE`, `WAIT_UNTIL`). Prefer `NONE` for MAE; `WAIT_UNTIL` can stall the consumer under load. Durability is optional ack-after-transfer, not refresh-wait. | GMS, MAE Consumer |
| `ES_BULK_ITEM_REQUEUE_ENABLED`                               | `true`    | Requeue failed bulk items (version conflicts, 429/503, etc.) onto the same processor with a bound                                                                                            | GMS, MAE Consumer |
| `ES_BULK_ITEM_REQUEUE_MAX_ATTEMPTS`                          | `3`       | Max listener requeues per item (in addition to server `retryOnConflict`)                                                                                                                     | GMS, MAE Consumer |
| `ES_BULK_ACK_AFTER_TRANSFER`                                 | `false`   | When true, MAE awaits bulk transfer completion before Kafka/pgQueue offset ack                                                                                                               | GMS, MAE Consumer |
| `ES_BULK_ACK_AFTER_TRANSFER_TIMEOUT_SECONDS`                 | `60`      | Timeout for ack-after-transfer wait; on timeout offsets do not advance                                                                                                                       | GMS, MAE Consumer |
| `ES_BULK_CLOSE_TIMEOUT_SECONDS`                              | `30`      | Shutdown wait for in-flight bulks before the search client closes; keep below the pod termination grace period                                                                               | GMS, MAE Consumer |
| `ES_BULK_ENABLE_BATCH_DELETE`                                | `false`   | Enable batch delete                                                                                                                                                                          | GMS, MAE Consumer |
| `ELASTICSEARCH_BULK_BY_QUERY_SLOW_OPERATION_TIMEOUT_SECONDS` | `180`     | Seconds; shared by-query `RequestOptions` on `ESBulkProcessor` (delete/update-by-query) for **GMS and MAE**; maps to `elasticsearch.bulkProcessor.slowByQueryOperationTimeoutSeconds`        | GMS, MAE Consumer |

#### Index Configuration

| Environment Variable                                       | Default | Description                                                                                                                                                           | Components                                     |
| ---------------------------------------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `INDEX_PREFIX`                                             | ``      | Default index prefix for every search cluster. Per-cluster overrides: `ELASTICSEARCH_CLUSTERS_PRIMARY_INDEX_PREFIX`, `ELASTICSEARCH_CLUSTERS_SECONDARY_INDEX_PREFIX`. | GMS, MAE Consumer, MCE Consumer, System Update |
| `ELASTICSEARCH_INDEX_DOC_IDS_SCHEMA_FIELD_HASH_ID_ENABLED` | `false` | Enable hash ID for schema field doc IDs                                                                                                                               | GMS, MAE Consumer, MCE Consumer, System Update |

#### Build Indices Configuration

| Environment Variable                                            | Default                                                        | Description                                                                                                                                                                                                                                                                                                                                                                                             | Components                                                                                                                                                                                                                                                                                                                                                          |
| --------------------------------------------------------------- | -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| `ELASTICSEARCH_BUILD_INDICES_ALLOW_DOC_COUNT_MISMATCH`          | `false`                                                        | Finish the legacy reindex when the destination reaches the source count sampled at poll start and the task has finished; requires clone indices. A miss fails the upgrade and does not swap the alias                                                                                                                                                                                                   | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_CLONE_INDICES`                     | `true`                                                         | Clone indices                                                                                                                                                                                                                                                                                                                                                                                           | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_RETENTION_UNIT`                    | `DAYS`                                                         | Retention unit for indices                                                                                                                                                                                                                                                                                                                                                                              | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_RETENTION_VALUE`                   | `60`                                                           | Retention value for indices                                                                                                                                                                                                                                                                                                                                                                             | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_REINDEX_OPTIMIZATION_ENABLED`      | `true`                                                         | Enable reindex optimization                                                                                                                                                                                                                                                                                                                                                                             | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_REINDEX_BATCH_SIZE`                | `5000`                                                         | Documents per scroll batch during reindex                                                                                                                                                                                                                                                                                                                                                               | System Update                                                                                                                                                                                                                                                                                                                                                       |
| +                                                               | `ELASTICSEARCH_BUILD_INDICES_REINDEX_BATCH_TARGET_BYTES`       | `67108864`                                                                                                                                                                                                                                                                                                                                                                                              | Target, in bytes, for the estimated size of bulk requests one reindex sends at once, shared across slices. Applies only to indices that can hold embeddings; sizing may exceed the target when `ELASTICSEARCH_BUILD_INDICES_REINDEX_BATCH_MIN_SIZE` is needed. `0` disables. Keep it under the cluster's indexing-pressure limit (10% of data node heap by default) | System Update |
| `ELASTICSEARCH_BUILD_INDICES_REINDEX_BATCH_MIN_SIZE`            | `10`                                                           | Smallest batch the vector-aware sizing and the retry back-off will use                                                                                                                                                                                                                                                                                                                                  | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BATCH_SIZE_OVERRIDES`                      | `null`                                                         | JSON object of logical index name (no tenant prefix) to batch size, e.g. `{"datasetindex_v2": 100}`, for cluster migration copy and reindex. An entry replaces the configured batch size for that index (a ceiling during reindex). Otherwise a built-in cap limits `datajob_datahubingestioncheckpointaspect_v1` to 10. Keys are case-insensitive; malformed values fail startup.                      | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_REINDEX_BATCH_ASSUMED_CHUNKS`      | `100`                                                          | Chunks per document that vector-aware sizing assumes. Most documents have fewer, and a batch that still does not fit is shrunk by the retry back-off. `0` assumes 200                                                                                                                                                                                                                                   | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_REINDEX_MAX_SLICES`                | `256`                                                          | Maximum parallel reindex slices (capped from target shards)                                                                                                                                                                                                                                                                                                                                             | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_REINDEX_NO_PROGRESS_RETRY_MINUTES` | `5`                                                            | Minutes without document-count progress before re-triggering reindex                                                                                                                                                                                                                                                                                                                                    | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_WAIT_FOR_UNRESOLVED_REINDEX_TASK`  | `true`                                                         | Skip stall-retry resubmit while the ES `_reindex` task is still running or status lookup failed                                                                                                                                                                                                                                                                                                         | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_SLOW_OPERATION_TIMEOUT_SECONDS`    | `180`                                                          | Seconds; HTTP socket timeout for slow **build-indices** / system-update operations (`ESIndexBuilder`, reindex, count, tasks—not `ESBulkProcessor` by-query defaults)                                                                                                                                                                                                                                    | GMS, System Update                                                                                                                                                                                                                                                                                                                                                  |
| `ELASTICSEARCH_NUM_SHARDS_PER_INDEX`                            | `${elasticsearch.clusters.primary.dataNodeCount}`              | Number of shards per index on the primary cluster; defaults to that cluster's own data node count                                                                                                                                                                                                                                                                                                       | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_NUM_REPLICAS_PER_INDEX`                          | `1`                                                            | Number of replicas per index                                                                                                                                                                                                                                                                                                                                                                            | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BUILDER_NUM_RETRIES`                       | `3`                                                            | Index builder number of retries                                                                                                                                                                                                                                                                                                                                                                         | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS`          | `3`                                                            | Fallback refresh interval in seconds for entity, graph, and system-metadata indices. Does not apply to timeseries or usage. A higher value delays search visibility of writes. Applied on the next system-update; no reindex.                                                                                                                                                                           | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_ENTITY_SECONDS`           | same as `ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS` | Refresh interval for entity search indices (v2, v3, and semantic)                                                                                                                                                                                                                                                                                                                                       | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_GRAPH_SECONDS`            | same as `ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS` | Refresh interval for the graph index                                                                                                                                                                                                                                                                                                                                                                    | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_SYSTEM_METADATA_SECONDS`  | same as `ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS` | Refresh interval for the system metadata index                                                                                                                                                                                                                                                                                                                                                          | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_TIMESERIES_SECONDS`       | `60`                                                           | Refresh interval for timeseries aspect indices. These are not interactive search, so the default is 60s and they do not follow `ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS`. A deployment that raised that variable keeps the raised value for entity, graph, and system metadata; timeseries moves to 60s on the next system-update unless this variable is set. Quickstart compose sets 3s. | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_USAGE_SECONDS`            | `60`                                                           | Refresh interval for the usage-event data stream. Usage analytics reads can lag by this interval. Does not follow `ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS`. Quickstart compose sets 3s.                                                                                                                                                                                                   | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_ENTITIES`                 | unset                                                          | JSON object of entity name to seconds, applied to that entity's v2, semantic, and v3 indices. Example: `{"dataset": 10}`. Keys are case-insensitive. Beats the entity service interval.                                                                                                                                                                                                                 | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_REFRESH_INTERVAL_ASPECTS`                  | unset                                                          | JSON object of timeseries aspect name to seconds. Example: `{"datasetProfile": 60}` matches `dataset_datasetprofileaspect_v1` and does not match a key of `profile`. An aspect name shared by two entities applies to both. Beats the timeseries interval.                                                                                                                                              | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_BUILD_INDICES_MAX_CONCURRENT_SETTINGS_UPDATES`   | `8`                                                            | How many non-reindex index settings updates, including refresh interval, system-update applies at once                                                                                                                                                                                                                                                                                                  | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `SEARCH_DOCUMENT_MAX_ARRAY_LENGTH`                              | `1000`                                                         | Maximum array length in search documents                                                                                                                                                                                                                                                                                                                                                                | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `SEARCH_DOCUMENT_MAX_COLUMNS`                                   | same as `SEARCH_DOCUMENT_MAX_ARRAY_LENGTH` (`1000`)            | Maximum distinct clean full column paths indexed per `SchemaFieldPath` aspect (`schemaMetadata`, `apiSignature`, `inputFields`) on Search V3 (copied into `qualifiedName_1`). Deduplicated leaf column names are projected separately to `_aspects.<aspect>.<field>__leaf_name` (copied into `name_1`).                                                                                                 | GMS, MAE Consumer, System Update                                                                                                                                                                                                                                                                                                                                    |
| `SEARCH_DOCUMENT_MAX_OBJECT_KEYS`                               | `1000`                                                         | Maximum object keys in search documents                                                                                                                                                                                                                                                                                                                                                                 | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `SEARCH_DOCUMENT_MAX_VALUE_LENGTH`                              | `4096`                                                         | Maximum value length in search documents                                                                                                                                                                                                                                                                                                                                                                | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_MAIN_TOKENIZER`                                  | `null`                                                         | Main tokenizer                                                                                                                                                                                                                                                                                                                                                                                          | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX`                  | `false`                                                        | Enable mappings reindex                                                                                                                                                                                                                                                                                                                                                                                 | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BUILDER_SETTINGS_REINDEX`                  | `false`                                                        | Enable settings reindex                                                                                                                                                                                                                                                                                                                                                                                 | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BUILDER_MAX_REINDEX_HOURS`                 | `0`                                                            | Maximum reindex hours (0 = no timeout)                                                                                                                                                                                                                                                                                                                                                                  | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BUILDER_SETTINGS_OVERRIDES`                | `null`                                                         | Index builder settings overrides, JSON `{"<index>": {"<setting>": <value>}}`. Nested objects (e.g. `analysis`) are deep-merged. A `refresh_interval` key is ignored                                                                                                                                                                                                                                     | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_MIN_SEARCH_FILTER_LENGTH`                        | `3`                                                            | Minimum search filter length (Search V2)                                                                                                                                                                                                                                                                                                                                                                | System Update                                                                                                                                                                                                                                                                                                                                                       |
| `ELASTICSEARCH_INDEX_BUILDER_ENTITY_SETTINGS_OVERRIDES`         | `null`                                                         | Entity settings overrides, JSON `{"<entity>": {"<setting>": <value>}}`, keyed by entity name (e.g. `dataset`). Nested objects are deep-merged                                                                                                                                                                                                                                                           | System Update                                                                                                                                                                                                                                                                                                                                                       |

For entity indices, use `ELASTICSEARCH_INDEX_BUILDER_ENTITY_SETTINGS_OVERRIDES` with
the entity name (for example, `dataset`), not the physical index name
(`datasetindex_v2`). The entity index naming convention adds the configured prefix
and entity index suffix. In contrast, `ELASTICSEARCH_INDEX_BUILDER_SETTINGS_OVERRIDES`
uses index names to which the configured prefix is added.

For example, set `ELASTICSEARCH_INDEX_BUILDER_ENTITY_SETTINGS_OVERRIDES` to the
following JSON to retain two-character tokens, such as Korean words:

```json
{ "dataset": { "analysis": { "filter": { "min_length": { "min": 2 } } } } }
```

This changes only the existing `min_length` filter's `min` value. Both
`word_delimited` and `query_word_delimited` already reference this filter, so their
generated filter chains and the filter's other settings are preserved. Nested
objects are merged recursively, but lists are replaced in full. Prefer overriding
the shared filter definition instead of copying an analyzer's filter list, so
upstream filter-chain changes continue to apply on upgrades.

#### Search Configuration

| Environment Variable                                    | Default              | Description                                                                                                                                                                                               | Components |
| ------------------------------------------------------- | -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `ELASTICSEARCH_QUERY_MAX_TERM_BUCKET_SIZE`              | `60`                 | Maximum term bucket size                                                                                                                                                                                  | GMS        |
| `ELASTICSEARCH_QUERY_DEFAULT_MAX_AGG_VALUES`            | `20`                 | Default number of values returned per search facet (filter dropdown) when the request does not set `maxAggValues`; capped by `ELASTICSEARCH_QUERY_MAX_TERM_BUCKET_SIZE`                                   | GMS        |
| `LINEAGE_COUNT_ONLY_ENABLED`                            | `false`              | Lineage requests that do not select relationships (search cards, sidebars) are answered with one count aggregation; `total` counts distinct entities (an estimate, possibly high, for very large lineage) | GMS        |
| `ELASTICSEARCH_QUERY_EXACT_MATCH_EXCLUSIVE`             | `false`              | Only return exact matches when using quotes                                                                                                                                                               | GMS        |
| `ELASTICSEARCH_QUERY_EXACT_MATCH_WITH_PREFIX`           | `true`               | Include prefix match in exact match results                                                                                                                                                               | GMS        |
| `ELASTICSEARCH_QUERY_EXACT_MATCH_FACTOR`                | `16.0`               | Multiply by this number on true exact match                                                                                                                                                               | GMS        |
| `ELASTICSEARCH_QUERY_EXACT_MATCH_PREFIX_FACTOR`         | `1.1`                | Multiply by this number when prefix match                                                                                                                                                                 | GMS        |
| `ELASTICSEARCH_QUERY_EXACT_MATCH_CASE_FACTOR`           | `0.0`                | Stacked boost multiplier when case mismatch                                                                                                                                                               | GMS        |
| `ELASTICSEARCH_QUERY_EXACT_MATCH_ENABLE_STRUCTURED`     | `true`               | Enable exact match on structured search                                                                                                                                                                   | GMS        |
| `ELASTICSEARCH_QUERY_TWO_GRAM_FACTOR`                   | `1.2`                | Boost multiplier when match on 2-gram tokens                                                                                                                                                              | GMS        |
| `ELASTICSEARCH_QUERY_THREE_GRAM_FACTOR`                 | `1.5`                | Boost multiplier when match on 3-gram tokens                                                                                                                                                              | GMS        |
| `ELASTICSEARCH_QUERY_FOUR_GRAM_FACTOR`                  | `1.8`                | Boost multiplier when match on 4-gram tokens                                                                                                                                                              | GMS        |
| `ELASTICSEARCH_QUERY_PARTIAL_URN_FACTOR`                | `0.5`                | Multiplier on Urn token match                                                                                                                                                                             | GMS        |
| `ELASTICSEARCH_QUERY_PARTIAL_FACTOR`                    | `0.4`                | Multiplier on possible non-Urn token match                                                                                                                                                                | GMS        |
| `ELASTICSEARCH_QUERY_CUSTOM_CONFIG_ENABLED`             | `true`               | Enable search query and ranking customization                                                                                                                                                             | GMS        |
| `ELASTICSEARCH_QUERY_CUSTOM_CONFIG_FILE`                | `search_config.yaml` | Location of search customization configuration                                                                                                                                                            | GMS        |
| `ELASTICSEARCH_QUERY_SEARCH_FIELD_CONFIG_DEFAULT`       | `legacy`             | Default field configuration for search                                                                                                                                                                    | GMS        |
| `ELASTICSEARCH_QUERY_AUTOCOMPLETE_FIELD_CONFIG_DEFAULT` | `legacy`             | Default field configuration for autocomplete                                                                                                                                                              | GMS        |

#### Graph Search Configuration

| Environment Variable                                        | Default                                           | Description                                                                                                                   | Components |
| ----------------------------------------------------------- | ------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `ELASTICSEARCH_SEARCH_GRAPH_TIMEOUT_SECONDS`                | `50`                                              | Graph DAO timeout seconds                                                                                                     | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_BATCH_SIZE`                     | `1000`                                            | Graph DAO batch size                                                                                                          | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_MULTI_PATH_SEARCH`              | `false`                                           | Allow path retraversal for all paths                                                                                          | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_BOOST_VIA_NODES`                | `true`                                            | Boost graph edges with via nodes                                                                                              | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_STATUS_ENABLED`                 | `false`                                           | Enable soft delete tracking of URNs on edges                                                                                  | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_LINEAGE_MAX_HOPS`               | `20`                                              | Maximum hops to traverse lineage graph                                                                                        | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_IMPACT_MAX_HOPS`                | `1000`                                            | Maximum hops to traverse for impact analysis (impact.maxHops)                                                                 | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_IMPACT_MAX_RELATIONS`           | `40000`                                           | Maximum number of relationships for impact analysis (impact.maxRelations)                                                     | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_IMPACT_SLICES`                  | `${elasticsearch.clusters.primary.dataNodeCount}` | Parallel slices per impact analysis hop (impact.slices); 1 turns slicing off. Set it to the graph index's primary shard count | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_IMPACT_KEEP_ALIVE`              | `5m`                                              | Point-in-Time keepAlive duration for impact analysis queries (impact.keepAlive)                                               | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_IMPACT_PARTIAL_RESULTS`         | `false`                                           | If true, return partial results when maxRelations is reached; if false (default), throw an error                              | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_IMPACT_MAX_THREADS`             | `32`                                              | Maximum parallel lineage graph queries                                                                                        | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_QUERY_OPTIMIZATION`             | `true`                                            | Reduce query nesting if possible                                                                                              | GMS        |
| `ELASTICSEARCH_SEARCH_GRAPH_POINT_IN_TIME_CREATION_ENABLED` | `true`                                            | Enable creation of point in time snapshots for graph queries                                                                  | GMS        |

### Neo4j Configuration

| Environment Variable                                  | Default            | Description                            | Components                       |
| ----------------------------------------------------- | ------------------ | -------------------------------------- | -------------------------------- |
| `NEO4J_USERNAME`                                      | `neo4j`            | Neo4j username                         | GMS, MAE Consumer, System Update |
| `NEO4J_PASSWORD`                                      | `datahub`          | Neo4j password                         | GMS, MAE Consumer, System Update |
| `NEO4J_URI`                                           | `bolt://localhost` | Neo4j URI                              | GMS, MAE Consumer, System Update |
| `NEO4J_DATABASE`                                      | `graph.db`         | Neo4j database                         | GMS, MAE Consumer, System Update |
| `NEO4J_MAX_CONNECTION_POOL_SIZE`                      | `100`              | Maximum connection pool size           | GMS, MAE Consumer, System Update |
| `NEO4J_MAX_CONNECTION_ACQUISITION_TIMEOUT_IN_SECONDS` | `60`               | Maximum connection acquisition timeout | GMS, MAE Consumer, System Update |
| `NEO4j_MAX_CONNECTION_LIFETIME_IN_SECONDS`            | `3600`             | Maximum connection lifetime            | GMS, MAE Consumer, System Update |
| `NEO4J_MAX_TRANSACTION_RETRY_TIME_IN_SECONDS`         | `30`               | Maximum transaction retry time         | GMS, MAE Consumer, System Update |
| `NEO4J_CONNECTION_LIVENESS_CHECK_TIMEOUT_IN_SECONDS`  | `-1`               | Connection liveness check timeout      | GMS, MAE Consumer, System Update |

## Kafka Configuration

Reference Links:

- **Kafka Configuration**: [Kafka Configuration Guide](../how/kafka-config.md)
- **Confluent Cloud**: [Confluent Cloud Integration](confluent-cloud.md)
- **DataHub Actions**: [Actions Documentation](../actions/README.md)

### Topic Configuration

| Environment Variable       | Default                | Description                    | Components                                         |
| -------------------------- | ---------------------- | ------------------------------ | -------------------------------------------------- |
| `DATAHUB_USAGE_EVENT_NAME` | `DataHubUsageEvent_v1` | DataHub usage event topic name | GMS, MAE Consumer, MCE Consumer, Actions, Frontend |

### Bootstrap Servers

| Environment Variable     | Default                 | Description             | Components                                                      |
| ------------------------ | ----------------------- | ----------------------- | --------------------------------------------------------------- |
| `KAFKA_BOOTSTRAP_SERVER` | `http://localhost:9092` | Kafka bootstrap servers | GMS, MAE Consumer, MCE Consumer, PE Consumer, Actions, Frontend |

### Producer Configuration

| Environment Variable              | Default   | Description                    | Components                       |
| --------------------------------- | --------- | ------------------------------ | -------------------------------- |
| `KAFKA_PRODUCER_RETRY_COUNT`      | `3`       | Producer retry count           | GMS, MCE Consumer, System Update |
| `KAFKA_PRODUCER_DELIVERY_TIMEOUT` | `30000`   | Producer delivery timeout      | GMS, MCE Consumer, System Update |
| `KAFKA_PRODUCER_REQUEST_TIMEOUT`  | `3000`    | Producer request timeout       | GMS, MCE Consumer, System Update |
| `KAFKA_PRODUCER_BACKOFF_TIMEOUT`  | `500`     | Producer backoff timeout       | GMS, MCE Consumer, System Update |
| `KAFKA_PRODUCER_COMPRESSION_TYPE` | `snappy`  | Producer compression algorithm | GMS, MCE Consumer, System Update |
| `KAFKA_PRODUCER_MAX_REQUEST_SIZE` | `5242880` | Maximum bytes sent by producer | GMS, MCE Consumer, System Update |

### Consumer Configuration

| Environment Variable                              | Default                           | Description                                | Components                                                |
| ------------------------------------------------- | --------------------------------- | ------------------------------------------ | --------------------------------------------------------- |
| `KAFKA_LISTENER_CONCURRENCY`                      | `1`                               | Number of Kafka consumer threads           | GMS, MAE Consumer, MCE Consumer, PE Consumer              |
| `KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES`        | `5242880`                         | Maximum data per partition                 | GMS, MAE Consumer, MCE Consumer, PE Consumer              |
| `KAFKA_CONSUMER_STOP_ON_DESERIALIZATION_ERROR`    | `true`                            | Stop on deserialization error              | GMS, MAE Consumer, MCE Consumer, PE Consumer              |
| `KAFKA_CONSUMER_HEALTH_CHECK_ENABLED`             | `true`                            | Enable health check for consumers          | GMS, MAE Consumer, MCE Consumer, PE Consumer              |
| `KAFKA_CONSUMER_MCP_AUTO_OFFSET_RESET`            | `earliest`                        | MCP consumer auto offset reset             | GMS, MAE Consumer, MCE Consumer, PE Consumer              |
| `KAFKA_CONSUMER_MCL_AUTO_OFFSET_RESET`            | `earliest`                        | MCL consumer auto offset reset             | GMS, MAE Consumer, MCE Consumer, PE Consumer              |
| `KAFKA_CONSUMER_MCL_FINE_GRAINED_LOGGING_ENABLED` | `false`                           | Enable fine-grained logging for MCL        | GMS, MAE Consumer                                         |
| `KAFKA_CONSUMER_MCL_ASPECTS_TO_DROP`              | ``                                | Aspects to drop for MCL                    | GMS, MAE Consumer                                         |
| `KAFKA_CONSUMER_PE_AUTO_OFFSET_RESET`             | `latest`                          | PE consumer auto offset reset              | GMS, PE Consumer                                          |
| `KAFKA_CONSUMER_SERVICE_LEVEL_OBJECTIVES`         | `300,1800,3000,10800,21600,43200` | Consumer SLOs in seconds                   | GMS, MAE Consumer, MCE Consumer, PE Consumer, PE Consumer |
| `KAFKA_CONSUMER_MAX_EXPECTED_VALUE`               | `86000`                           | Maximum expected consumer value in seconds | GMS, MAE Consumer, MCE Consumer, PE Consumer, PE Consumer |

### Consumer Pool Configuration

| Environment Variable                                    | Default | Description                                                 | Components |
| ------------------------------------------------------- | ------- | ----------------------------------------------------------- | ---------- |
| `KAFKA_CONSUMER_POOL_INITIAL_SIZE`                      | `1`     | Consumer pool initial size                                  | GMS        |
| `KAFKA_CONSUMER_POOL_MAX_SIZE`                          | `5`     | Consumer pool maximum size                                  | GMS        |
| `KAFKA_CONSUMER_POOL_VALIDATION_TIMEOUT_SECONDS`        | `5`     | Timeout in seconds for validating consumer health           | GMS        |
| `KAFKA_CONSUMER_POOL_VALIDATION_CACHE_INTERVAL_MINUTES` | `5`     | Interval in minutes for caching consumer validation results | GMS        |

### Schema Registry Configuration

| Environment Variable                 | Default                 | Description                                         | Components                                            |
| ------------------------------------ | ----------------------- | --------------------------------------------------- | ----------------------------------------------------- |
| `SCHEMA_REGISTRY_TYPE`               | `KAFKA`                 | Schema registry type (INTERNAL, KAFKA, or AWS_GLUE) | GMS, MAE Consumer, MCE Consumer, PE Consumer          |
| `KAFKA_SCHEMAREGISTRY_URL`           | `http://localhost:8081` | Schema registry URL                                 | GMS, MAE Consumer, MCE Consumer, PE Consumer          |
| `SCHEMA_REGISTRY_URL`                | `http://localhost:8081` | Schema registry URL (Actions)                       | Actions                                               |
| `AWS_GLUE_SCHEMA_REGISTRY_REGION`    | `us-east-1`             | AWS Glue schema registry region                     | GMS, MAE Consumer, MCE Consumer, PE Consumer          |
| `AWS_GLUE_SCHEMA_REGISTRY_NAME`      | `null`                  | AWS Glue schema registry name                       | GMS, MAE Consumer, MCE Consumer, PE Consumer          |
| `KAFKA_PROPERTIES_SECURITY_PROTOCOL` | `PLAINTEXT`             | Kafka security protocol                             | GMS, MAE Consumer, MCE Consumer, PE Consumer, Actions |

## Spring Configuration

### Kafka Security

| Environment Variable             | Default     | Description             | Components                                   |
| -------------------------------- | ----------- | ----------------------- | -------------------------------------------- |
| `spring.kafka.security.protocol` | `PLAINTEXT` | Kafka security protocol | GMS, MAE Consumer, MCE Consumer, PE Consumer |

## Management & Monitoring

### JMX Configuration

| Environment Variable | Default | Description | Components                                   |
| -------------------- | ------- | ----------- | -------------------------------------------- |
| `spring.jmx.enabled` | `true`  | Enable JMX  | GMS, MAE Consumer, MCE Consumer, PE Consumer |

### Endpoints Configuration

| Environment Variable                        | Default                               | Description           | Components |
| ------------------------------------------- | ------------------------------------- | --------------------- | ---------- |
| `management.endpoints.web.exposure.include` | `prometheus,info,healthcheck,metrics` | Exposed web endpoints | GMS        |
| `management.endpoints.jmx.enabled`          | `true`                                | Enable JMX endpoints  | GMS        |

### Metrics Configuration

| Environment Variable                           | Default | Description                      | Components                                   |
| ---------------------------------------------- | ------- | -------------------------------- | -------------------------------------------- |
| `management.metrics.cache.enabled`             | `false` | Enable cache metrics             | GMS, MAE Consumer, MCE Consumer, PE Consumer |
| `management.metrics.export.jmx.enabled`        | `true`  | Enable JMX metrics export        | GMS, MAE Consumer, MCE Consumer, PE Consumer |
| `management.metrics.export.prometheus.enabled` | `true`  | Enable Prometheus metrics export | GMS, MAE Consumer, MCE Consumer, PE Consumer |

### Server Configuration

| Environment Variable   | Default | Description   | Components |
| ---------------------- | ------- | ------------- | ---------- |
| `server.server-header` | `false` | Server header | GMS        |

## GMS Rate Limiting

**GMS HTTP service rate limits only** — caps incoming API traffic to GMS (GraphQL, OpenAPI, Rest.li, `/auth/*`). Configured under **`datahub.gms.rateLimits`** in `application.yaml`. This is **not** MCP ingestion throttling, MCE/MCL consumer backpressure, or Kafka lag throttle (`MCP_*` / `metadataChangeProposal.throttle`).

Full operations guide: [GMS Rate Limiting](./gms-rate-limiting.md).

Rate limiting is **off by default**. Enable one or both limiter types — there is no single master switch.

| Environment Variable                                   | Default                             | YAML path / effect                                                                                                                                                                                                          | Components |
| ------------------------------------------------------ | ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `RATE_LIMITS_FAIL_OPEN`                                | `true`                              | `rateLimits.failOpen` — allow requests when limiter errors occur                                                                                                                                                            | GMS        |
| `RATE_LIMITS_MIN_RETRY_AFTER`                          | `60`                                | `rateLimits.minRetryAfterSeconds` — minimum `Retry-After` on 429 (capacity uses as-is; endpoint uses as floor)                                                                                                              | GMS        |
| `RATE_LIMITS_RETRY_AFTER_JITTER_PERCENT`               | `10`                                | `rateLimits.retryAfterJitterPercent` — random jitter added to endpoint `Retry-After` (`0` disables)                                                                                                                         | GMS        |
| `RATE_LIMITS_EXCLUDED_PATHS`                           | health, prometheus, rate-limits API | `rateLimits.excludedPaths` — Ant patterns never limited                                                                                                                                                                     | GMS        |
| `RATE_LIMITS_ENABLED`                                  | `true`                              | `rateLimits.enabled` — master kill switch; `false` bypasses every limiter                                                                                                                                                   | GMS        |
| `RATE_LIMITS_TENANT_ID`                                | _(empty)_                           | `rateLimits.tenantId` — namespaces tenant-scoped bucket keys (set to the deployment's `global.id`)                                                                                                                          | GMS        |
| `RATE_LIMITS_CONFIG_FILE`                              | `rate-limit-config.yaml`            | Policy file that **replaces** bundled classpath YAML; `file:/etc/datahub/rate-limits.yaml` or a bare path                                                                                                                   | GMS        |
| `RATE_LIMITS_CONFIG_JSON`                              | _(unset)_                           | JSON overlay merged after the chosen policy file (lists replace; maps merge)                                                                                                                                                | GMS        |
| `RATE_LIMITS_SCOPED_ENABLED`                           | `false`                             | `rateLimits.scoped.enabled` — enable the per-actor → class → global scoped chain. Only GMS builds the rate-limit engine. MAE, MCE, and upgrade profiles default this off; the env var still overrides                       | GMS        |
| `RATE_LIMITS_SCOPED_REFUND_DISABLED`                   | `false`                             | `rateLimits.scoped.refundDisabled` — when `true`, do not refund upstream buckets on a later-stage deny                                                                                                                      | GMS        |
| `RATE_LIMITS_SCOPED_ACTOR_CAPACITY`                    | `2000`                              | `rateLimits.scoped.actor.capacity` — per-actor bucket size                                                                                                                                                                  | GMS        |
| `RATE_LIMITS_SCOPED_BROWSER_CAPACITY`                  | `5000`                              | `rateLimits.scoped.browser.capacity` — browser-class bucket size                                                                                                                                                            | GMS        |
| `RATE_LIMITS_SCOPED_SDK_CAPACITY`                      | `500`                               | `rateLimits.scoped.sdk.capacity` — SDK/non-browser-class bucket size                                                                                                                                                        | GMS        |
| `RATE_LIMITS_SCOPED_GLOBAL_CAPACITY`                   | `20000`                             | `rateLimits.scoped.global.capacity` — fleet-wide (cross-tenant) ceiling                                                                                                                                                     | GMS        |
| `RATE_LIMITS_SCOPED_<BUCKET>_REFILL_TOKENS`            | _(= bucket capacity)_               | `rateLimits.scoped.<bucket>.refillTokens` for `ACTOR`/`BROWSER`/`SDK`/`GLOBAL`; defaults to that bucket's capacity                                                                                                          | GMS        |
| `RATE_LIMITS_SCOPED_<BUCKET>_REFILL_PERIOD_SECONDS`    | `60`                                | `rateLimits.scoped.<bucket>.refillPeriodSeconds` for `ACTOR`/`BROWSER`/`SDK`/`GLOBAL`                                                                                                                                       | GMS        |
| `RATE_LIMITS_CLIENT_CLASS_ENABLED`                     | `false`                             | `rateLimits.clientClassEnabled` — select rules by browser vs non-browser classification                                                                                                                                     | GMS        |
| `RATE_LIMITS_CAPACITY_ENABLED`                         | `false`                             | `rateLimits.capacity.enabled` — Gradient2 in-flight limits                                                                                                                                                                  | GMS        |
| `RATE_LIMITS_CAPACITY_DEFAULT_ENABLED`                 | `true`                              | `rateLimits.capacity.default.enabled` (requires `capacity.enabled=true`)                                                                                                                                                    | GMS        |
| `RATE_LIMITS_CAPACITY_DEFAULT_INITIAL_LIMIT`           | `200`                               | `rateLimits.capacity.default.initialLimit`                                                                                                                                                                                  | GMS        |
| `RATE_LIMITS_CAPACITY_DEFAULT_MIN_LIMIT`               | `20`                                | `rateLimits.capacity.default.minLimit`                                                                                                                                                                                      | GMS        |
| `RATE_LIMITS_CAPACITY_DEFAULT_MAX_LIMIT`               | `5000`                              | `rateLimits.capacity.default.maxLimit`                                                                                                                                                                                      | GMS        |
| `RATE_LIMITS_CAPACITY_GRAPHQL_ENABLED`                 | `true`                              | `rateLimits.capacity.graphql.enabled` (requires `capacity.enabled=true`)                                                                                                                                                    | GMS        |
| `RATE_LIMITS_CAPACITY_GRAPHQL_PATH_PATTERN`            | `/api/graphql`                      | `rateLimits.capacity.graphql.pathPattern`                                                                                                                                                                                   | GMS        |
| `RATE_LIMITS_CAPACITY_GRAPHQL_OPERATION_RULES_ENABLED` | `true`                              | `rateLimits.capacity.graphql.operationRulesEnabled`                                                                                                                                                                         | GMS        |
| `RATE_LIMITS_CAPACITY_GRAPHQL_INITIAL_LIMIT`           | `100`                               | `rateLimits.capacity.graphql.initialLimit`                                                                                                                                                                                  | GMS        |
| `RATE_LIMITS_CAPACITY_GRAPHQL_MIN_LIMIT`               | `20`                                | `rateLimits.capacity.graphql.minLimit`                                                                                                                                                                                      | GMS        |
| `RATE_LIMITS_CAPACITY_GRAPHQL_MAX_LIMIT`               | `2000`                              | `rateLimits.capacity.graphql.maxLimit`                                                                                                                                                                                      | GMS        |
| `RATE_LIMITS_ENDPOINT_ENABLED`                         | `false`                             | `rateLimits.endpoint.enabled` — Bucket4j token buckets (cluster-wide; requires Hazelcast when enabled). Only GMS builds the rate-limit engine. MAE, MCE, and upgrade profiles default this off; the env var still overrides | GMS        |
| `RATE_LIMITS_ENDPOINT_HAZELCAST_MAP`                   | `gmsRateLimitEndpointBuckets`       | `rateLimits.endpoint.hazelcastMapName`                                                                                                                                                                                      | GMS        |
| `RATE_LIMITS_METRICS_DETAILED`                         | `false`                             | Sample detailed rate-limit metrics on hot path                                                                                                                                                                              | GMS        |

### Process profiles

`SPRING_PROFILES_ACTIVE` selects the standalone process configuration. The MAE, MCE, and datahub-upgrade images set it to `mae`, `mce`, and `upgrade`. GMS leaves it unset and uses shared `application.yaml`. Each profile defaults the entity graph cache off and repeats the shared defaults for the search cache (`caffeine`) and endpoint/scoped rate limits (`false`). Setting `SPRING_PROFILES_ACTIVE` in the environment overrides the image default. Property env vars still override keys inside the profile.

| `SPRING_PROFILES_ACTIVE` | Process         |
| ------------------------ | --------------- |
| _(unset)_                | GMS             |
| `mae`                    | Standalone MCL  |
| `mce`                    | Standalone MCP  |
| `upgrade`                | datahub-upgrade |

`USAGE_AGGREGATION_ENABLED` is not pinned by these profiles. It defaults to `false` in shared `application.yaml` and stays overridable on every process. datahub-upgrade does not build the GMS rate-limit engine. Hazelcast still starts when a flag that needs it is on, including the retention buffer and the entity write lock.

### Entity graph cache

**Unified hierarchy snapshots for View-Based Access Control (VBAC), policy expansion, and search filter rewriters** — configured under **`datahub.gms.entityGraphCache`** in `application.yaml`. Graph definitions live in **`entity-graph-cache.yaml`** (bundled on the classpath by default). When `entityGraphCache.enabled=true`, GMS **automatically bootstraps** the shared Hazelcast client for distributed graph snapshots (`entityGraphSnapshots.full` for `FULL`-scope graphs; `entityGraphSnapshots.<graphId>` per `PARTIAL`-scope graph) — independent of `searchService.cacheImplementation` or `SEARCH_SERVICE_ENABLE_CACHE`.

Each graph entry requires **`buildSource`** (`primary`, `graph`, or `search`) — the sole store used to build that graph’s snapshots. When the cache is enabled, GMS requires bundled graphs from **`KnownEntityGraph`**: **`DOMAIN`** → `domain` (`search` + `FULL`), **`GLOSSARY`** → `glossary` (`graph` + `PARTIAL`), **`CONTAINER`** → `container` (`graph` + `PARTIAL`), and **`MEMBERSHIP`** → `membership` (`graph` + `FULL`). Optional YAML **`bindings.*`** remain available for custom operator graphs. See [GMS Entity Graph Cache — Known graphs and bindings](./gms-entity-graph-cache.md#known-graphs-and-bindings).

VBAC restricted entities and **search filter rewriters** are **core** features; the cache accelerates domain hierarchy expansion for policy evaluation and filter rewriting. **Search access-control pushdown** (injecting policy clauses into Elasticsearch queries via Search Access Controls) is **DataHub Cloud only** — see [GMS Entity Graph Cache — Purpose and call sites](./gms-entity-graph-cache.md#purpose-and-call-sites).

Full operations guide: [GMS Entity Graph Cache](./gms-entity-graph-cache.md). Invalidation design and implementer notes: [Invalidation — For implementers](./gms-entity-graph-cache.md#for-implementers).

| Environment Variable                     | Default                   | YAML path / effect                                                                                                                                                                                                                                                | Components |
| ---------------------------------------- | ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `ENTITY_GRAPH_CACHE_ENABLED`             | `true`                    | `entityGraphCache.enabled` — when `true`, `EntityGraphCacheFactory` loads Hazelcast snapshots and config; when `false`, only `EntityGraphCache.NO_OP` is registered. MAE, MCE, and upgrade profiles default this to `false`; this env var overrides that default. | GMS        |
| `ENTITY_GRAPH_CACHE_CONFIG_FILE_ENABLED` | `true`                    | `entityGraphCache.configFile.enabled`                                                                                                                                                                                                                             | GMS        |
| `ENTITY_GRAPH_CACHE_CONFIG_FILE`         | `entity-graph-cache.yaml` | `entityGraphCache.configFile.path` (classpath, then filesystem)                                                                                                                                                                                                   | GMS        |
| `ENTITY_GRAPH_CACHE_CONFIG_JSON`         | —                         | `entityGraphCache.configJson` — JSON overlay merged at startup (also set via env placeholder in `application.yaml`)                                                                                                                                               | GMS        |

Per-graph refresh timing (`population.intervalSeconds`) and graph bounds (`bounds.maxVertices`, `bounds.maxEdges`) are configured in `entity-graph-cache.yaml` or via `ENTITY_GRAPH_CACHE_CONFIG_JSON` — not global env vars. Example overlay to raise domain graph limits (membership bounds use the same JSON overlay pattern — see [membership graph](./gms-entity-graph-cache.md#bundled-membership-graph-membershipgraph)):

```json
{
  "graphs": {
    "domain": { "bounds": { "maxVertices": 10000, "maxEdges": 15000 } }
  }
}
```

The same overlay can disable a bundled graph (`{"graphs":{"domain":{"enabled":false}}}`) or switch FULL known graphs to `buildSource: graph`. See [Known graphs and bindings](./gms-entity-graph-cache.md#known-graphs-and-bindings).

When a FULL build exceeds `maxVertices`, the cache key enters **`OVER_LIMIT`** (no automatic rebuild). Recovery: delete domains to reduce vertex count, or raise bounds and manually drop the graph in Hazelcast. See [Invalidation (sync writes)](./gms-entity-graph-cache.md#invalidation-sync-writes).

`ENTITY_GRAPH_CACHE_ENABLED=true` on GMS requires a reachable Hazelcast cluster (`searchService.cache.hazelcast.serviceName`, default `hazelcast-service`). Set `ENTITY_GRAPH_CACHE_ENABLED=false` when Hazelcast is unavailable. Standalone MCL, MCP, and datahub-upgrade default the cache off via their Spring profiles and still honor this variable (see [Process profiles](#process-profiles) and [GMS Entity Graph Cache](./gms-entity-graph-cache.md)).

**Smoke tests:** `pytest tests/e2e/entity_graph_cache` against a running GMS exercises bundled domain/glossary hierarchy reads and sync invalidation — see [Verification (smoke tests)](./gms-entity-graph-cache.md#verification-smoke-tests).

Pod-level eviction (`entityGraphCache.eviction.local` and `memoryPressure` in `application.yaml`) has **no dedicated environment variables** — edit `application.yaml` or mount a customized GMS config. The Hazelcast snapshot cap is the exception: `ENTITY_GRAPH_CACHE_HAZELCAST_MAX_SIZE_PER_NODE` overrides `maxSizePerNode`. Defaults below match bundled `metadata-service/configuration/src/main/resources/application.yaml`.

| YAML path                                                            | Default           | Effect                                                                                                                                                                                                     | Components |
| -------------------------------------------------------------------- | ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `entityGraphCache.eviction.local.enabled`                            | `true`            | Enable per-pod LRU cache of deserialized graph views                                                                                                                                                       | GMS        |
| `entityGraphCache.eviction.local.maxViews`                           | `16`              | Max cached views per graph id on each GMS pod                                                                                                                                                              | GMS        |
| `entityGraphCache.eviction.local.maxEstimatedBytes`                  | `268435456`       | Estimated heap cap for local views (~256 MiB) per graph id                                                                                                                                                 | GMS        |
| `entityGraphCache.eviction.memoryPressure.enabled`                   | `true`            | Monitor heap usage and evict local views under pressure                                                                                                                                                    | GMS        |
| `entityGraphCache.eviction.memoryPressure.checkIntervalSeconds`      | `30`              | Heap check interval                                                                                                                                                                                        | GMS        |
| `entityGraphCache.eviction.memoryPressure.heapUsageThresholdPercent` | `85`              | Trigger eviction when heap usage reaches this percent                                                                                                                                                      | GMS        |
| `entityGraphCache.eviction.memoryPressure.action`                    | `EVICT_LOCAL_LRU` | `EVICT_LOCAL_LRU` (default) or `EVICT_ALL_LOCAL`                                                                                                                                                           | GMS        |
| `entityGraphCache.eviction.memoryPressure.cooldownSeconds`           | `120`             | Minimum time between pressure-driven evictions                                                                                                                                                             | GMS        |
| `entityGraphCache.eviction.memoryPressure.hysteresisPercent`         | `5`               | Clear pressure when heap falls below threshold minus this percent (85% → 80%)                                                                                                                              | GMS        |
| `entityGraphCache.eviction.hazelcast.evictionPolicy`                 | `MAX_SIZE`        | Hazelcast map eviction policy for snapshot IMaps                                                                                                                                                           | GMS        |
| `entityGraphCache.eviction.hazelcast.maxSizePerNode`                 | `542`             | Max snapshot entries per cluster node (`entityGraphSnapshots.*`). Env: `ENTITY_GRAPH_CACHE_HAZELCAST_MAX_SIZE_PER_NODE`. Above Hazelcast's 271 partitions so a partition can hold more than one component. | GMS        |
| `entityGraphCache.eviction.hazelcast.maxSizePolicy`                  | `PER_NODE`        | Size limit scope for snapshot IMaps                                                                                                                                                                        | GMS        |
| `entityGraphCache.eviction.hazelcast.heapMaxSizePercent`             | `0`               | Heap-percent cap (`0` = disabled; use entry count instead)                                                                                                                                                 | GMS        |
| `entityGraphCache.eviction.hazelcast.ttlSeconds`                     | `0`               | Snapshot TTL (`0` = no TTL eviction)                                                                                                                                                                       | GMS        |
| `entityGraphCache.eviction.hazelcast.backupCount`                    | `1`               | Hazelcast backup replicas for snapshot IMaps                                                                                                                                                               | GMS        |

The `entityGraphStatus` Hazelcast map does **not** use size eviction. Graph cache invalidation requires the **sync gate** (UI source or sync-index header); async Kafka ingestion and non-gated synchronous ingest can leave graphs stale for up to `population.intervalSeconds` — see [Invalidation (sync writes)](./gms-entity-graph-cache.md#invalidation-sync-writes). See [GMS Entity Graph Cache — Configuration reference](./gms-entity-graph-cache.md#configuration-reference).

## Feature Flags

Reference Links:

- **Access Management**: [Access Management Feature](../features/feature-guides/access-roles.md)
- **Asset Summaries**: [Asset Summaries](../features/feature-guides/custom-asset-summaries.md)
- **Data Products**: [Data Products](../dataproducts.md)
- **Structured Properties**: [Structured Properties Overview](../features/feature-guides/properties/overview.md)
- **Lineage Features**: [Data Lineage](../features/feature-guides/lineage.md), [UI Lineage Management](../features/feature-guides/ui-lineage.md)
- **Compliance Forms**: [Compliance Forms Overview](../features/feature-guides/compliance-forms/overview.md)
- **Dataset Usage**: [Dataset Usage & Query History](../features/dataset-usage-and-query-history.md)
- **MCP Server**: [DataHub MCP Server](../features/feature-guides/mcp.md)

| Environment Variable                      | Default | Description                                                                                                     | Components |
| ----------------------------------------- | ------- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `SHOW_SIMPLIFIED_HOMEPAGE_BY_DEFAULT`     | `false` | Show simplified homepage with just datasets, charts and dashboards                                              | GMS        |
| `LINEAGE_SEARCH_CACHE_ENABLED`            | `true`  | Enable in-memory cache for searchAcrossLineage query                                                            | GMS        |
| `GRAPH_SERVICE_DIFF_MODE_ENABLED`         | `true`  | Enable diff mode for graph writes                                                                               | GMS        |
| `POINT_IN_TIME_CREATION_ENABLED`          | `false` | Enable creation of point in time snapshots for scroll API                                                       | GMS        |
| `ALWAYS_EMIT_CHANGE_LOG`                  | `false` | Always emit MCL even when no changes detected                                                                   | GMS        |
| `SEARCH_SERVICE_DIFF_MODE_ENABLED`        | `true`  | Enable diff mode for search document writes                                                                     | GMS        |
| `READ_ONLY_MODE_ENABLED`                  | `false` | Enable read only mode for instance                                                                              | GMS        |
| `ASSET_SUMMARY_PAGE_V1`                   | `false` | Enable Asset Summary pages for Domains, Data Products, Glossary Terms, and Glossary Term Groups                 | GMS        |
| `SHOW_ACCESS_MANAGEMENT`                  | `false` | Show AccessManagement tab in UI                                                                                 | GMS        |
| `SHOW_SEARCH_FILTERS_V2`                  | `true`  | Show search filters V2 experience                                                                               | GMS        |
| `SHOW_BROWSE_V2`                          | `true`  | Show browse v2 sidebar experience                                                                               | GMS        |
| `PLATFORM_BROWSE_V2`                      | `true`  | Enable platform browse experience                                                                               | GMS        |
| `PRE_PROCESS_HOOKS_UI_ENABLED`            | `true`  | Circumvent Kafka for UI-sourced index updates (GraphQL `appSource=ui`). Set the same value on GMS and MAE       | GMS, MAE   |
| `PRE_PROCESS_HOOKS_REPROCESS_ENABLED`     | `false` | Reprocess UI-sourced events in MAE `UpdateIndicesHook`. Falls back to `PRE_PROCESS_HOOKS_UI_ENABLED` when unset | GMS, MAE   |
| `SHOW_ACRYL_INFO`                         | `false` | Show CTAs around moving to DataHub Cloud                                                                        | GMS        |
| `ER_MODEL_RELATIONSHIP_FEATURE_ENABLED`   | `false` | Enable Join Tables Feature                                                                                      | GMS        |
| `NESTED_DOMAINS_ENABLED`                  | `true`  | Enable nested Domains feature                                                                                   | GMS        |
| `SCHEMA_FIELD_ENTITY_FETCH_ENABLED`       | `true`  | Enable fetching schema field entities                                                                           | GMS        |
| `BUSINESS_ATTRIBUTE_ENTITY_ENABLED`       | `false` | Enable business attribute entity                                                                                | GMS        |
| `SHOW_APPLICATIONS_FEATURE_TOGGLE`        | `false` | Show the "Show Applications" toggle on the Appearance settings page                                             | GMS        |
| `DATA_CONTRACTS_ENABLED`                  | `true`  | Enable Data Contracts feature                                                                                   | GMS        |
| `DATASET_SUMMARY_PAGE_V1`                 | `true`  | Enable Asset Summary pages for Datasets                                                                         | GMS        |
| `ALTERNATE_MCP_VALIDATION`                | `false` | Enable alternate MCP validation flow                                                                            | GMS        |
| `THEME_V2_ENABLED`                        | `true`  | Allow theme v2 to be turned on                                                                                  | GMS        |
| `THEME_V2_DEFAULT`                        | `true`  | Set default theme for users                                                                                     | GMS        |
| `THEME_V2_TOGGLEABLE`                     | `false` | Allow theme v2 to be toggled (DataHub Cloud only)                                                               | GMS        |
| `THEME_DARK_MODE_ENABLED`                 | `true`  | Show the light/dark mode toggle and apply the dark color theme                                                  | GMS        |
| `SCHEMA_FIELD_CLL_ENABLED`                | `true`  | Enable schema field-level lineage links                                                                         | GMS        |
| `SCHEMA_FIELD_LINEAGE_IGNORE_STATUS`      | `true`  | Ignore schema field status in lineage                                                                           | GMS        |
| `SHOW_SEPARATE_SIBLINGS`                  | `false` | Separate siblings with no combined view                                                                         | GMS        |
| `EDITABLE_DATASET_NAME_ENABLED`           | `false` | Enable editing dataset name in UI                                                                               | GMS        |
| `SHOW_MANAGE_STRUCTURED_PROPERTIES`       | `true`  | Show manage structured properties button                                                                        | GMS        |
| `HIDE_DBT_SOURCE_IN_LINEAGE`              | `false` | Hide dbt sources in lineage                                                                                     | GMS        |
| `SHOW_NAV_BAR_REDESIGN`                   | `true`  | Show newly designed nav bar                                                                                     | GMS        |
| `SHOW_AUTO_COMPLETE_RESULTS`              | `true`  | Show auto complete results in search bar                                                                        | GMS        |
| `ENTITY_VERSIONING_ENABLED`               | `false` | Enable entity versioning APIs                                                                                   | GMS        |
| `CUSTOM_FABRIC_TYPES_ENABLED`             | `false` | Allow custom environments. Enable once all GMS and consumers run this release; then never roll back or turn off | GMS        |
| `ENTITY_SNAPSHOTTING_ENABLED`             | `false` | Enable version snapshots (the snapshot APIs also need `ENTITY_VERSIONING_ENABLED`)                              | GMS        |
| `SHOW_HAS_SIBLINGS_FILTER`                | `false` | Show "has siblings" filter in search                                                                            | GMS        |
| `SHOW_SEARCH_BAR_AUTOCOMPLETE_REDESIGN`   | `false` | Show redesigned search bar autocomplete                                                                         | GMS        |
| `SHOW_MANAGE_TAGS`                        | `true`  | Allow users to manage tags in UI                                                                                | GMS        |
| `SHOW_INTRODUCE_PAGE`                     | `true`  | Show introduce page in V2 UI                                                                                    | GMS        |
| `SHOW_LINEAGE_EXPAND_MORE`                | `true`  | Show expand more button in lineage graph                                                                        | GMS        |
| `LINEAGE_TOOLBAR_ENABLED`                 | `true`  | Show the lineage graph's controls in a toolbar above the graph instead of the controls panel on it              | GMS        |
| `SHOW_HOME_PAGE_REDESIGN`                 | `true`  | Show re-designed home page                                                                                      | GMS        |
| `SHOW_PRODUCT_UPDATES`                    | `true`  | Show in-product update popover                                                                                  | GMS        |
| `LOGICAL_MODELS_ENABLED`                  | `false` | Enable logical models feature                                                                                   | GMS        |
| `MULTIPLE_DATA_PRODUCTS_PER_ASSET`        | `true`  | Allow assets to belong to multiple Data Products simultaneously                                                 | GMS        |
| `SHOW_HOMEPAGE_USER_ROLE`                 | `false` | Display homepage user role underneath name                                                                      | GMS        |
| `SHOW_GITHUB_STAR_PROMPT`                 | `true`  | Show "Star us on GitHub" asks                                                                                   | GMS        |
| `SHOW_INGESTION_SOURCE_LAST_RUN_CONTROLS` | `true`  | Sort and filter Ingestion Sources by last run. Defaults to `ENABLE_INGESTION_SOURCE_RUN_EVENTS_HOOK`            | GMS        |
| `VIEWS_ENABLED`                           | `true`  | Enable views feature                                                                                            | GMS        |

## System Updates

Reference Links:

- **Updating DataHub**: [Breaking Changes](../how/breaking-changes.md)

### Bootstrap Configuration

| Environment Variable             | Default                        | Description                                   | Components |
| -------------------------------- | ------------------------------ | --------------------------------------------- | ---------- |
| `BOOTSTRAP_POLICIES_FILE`        | `classpath:boot/policies.json` | Bootstrap policies file                       | GMS        |
| `BOOTSTRAP_SERVLETS_WAITTIMEOUT` | `60`                           | Total waiting time for servlets to initialize | GMS        |

### System Update Configuration

| Environment Variable                              | Default               | Description                          | Components    |
| ------------------------------------------------- | --------------------- | ------------------------------------ | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_INITIAL_BACK_OFF_MILLIS` | `5000`                | Initial back off for system updates  | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_MAX_BACK_OFFS`           | `50`                  | Maximum back offs for system updates | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_BACK_OFF_FACTOR`         | `2`                   | Multiplicative factor for back off   | System Update |
| `SYSTEM_UPDATE_BOOTSTRAP_MCP_CONFIG`              | `bootstrap_mcps.yaml` | Bootstrap MCP configuration          | System Update |

### Data Job Node CLL Configuration

| Environment Variable                                   | Default | Description                             | Components    |
| ------------------------------------------------------ | ------- | --------------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_JOB_NODE_CLL_ENABLED`    | `false` | Enable data job node CLL                | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_JOB_NODE_CLL_BATCH_SIZE` | `1000`  | Data job node CLL batch size            | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_JOB_NODE_CLL_DELAY_MS`   | `30000` | Data job node CLL delay in milliseconds | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_JOB_NODE_CLL_LIMIT`      | `0`     | Data job node CLL limit                 | System Update |

### Domain Description Configuration

| Environment Variable                                    | Default | Description                              | Components    |
| ------------------------------------------------------- | ------- | ---------------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_DOMAIN_DESCRIPTION_ENABLED`    | `true`  | Enable domain description updates        | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DOMAIN_DESCRIPTION_BATCH_SIZE` | `1000`  | Domain description batch size            | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DOMAIN_DESCRIPTION_DELAY_MS`   | `30000` | Domain description delay in milliseconds | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DOMAIN_DESCRIPTION_CLL_LIMIT`  | `0`     | Domain description CLL limit             | System Update |

### Dashboard Info Configuration

| Environment Variable                                | Default | Description                          | Components    |
| --------------------------------------------------- | ------- | ------------------------------------ | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_DASHBOARD_INFO_ENABLED`    | `true`  | Enable dashboard info updates        | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DASHBOARD_INFO_BATCH_SIZE` | `1000`  | Dashboard info batch size            | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DASHBOARD_INFO_DELAY_MS`   | `30000` | Dashboard info delay in milliseconds | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DASHBOARD_INFO_CLL_LIMIT`  | `0`     | Dashboard info CLL limit             | System Update |

### Post Info Configuration

| Environment Variable                           | Default | Description                                       | Components    |
| ---------------------------------------------- | ------- | ------------------------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_POST_INFO_ENABLED`    | `true`  | Enable reindexing posts to add the content type   | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_POST_INFO_BATCH_SIZE` | `1000`  | Post info batch size                              | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_POST_INFO_DELAY_MS`   | `1000`  | Post info delay in milliseconds                   | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_POST_INFO_LIMIT`      | `0`     | Maximum number of posts to reindex (0 = no limit) | System Update |

### Browse Paths V2 Configuration

| Environment Variable                                 | Default | Description                       | Components    |
| ---------------------------------------------------- | ------- | --------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_BROWSE_PATHS_V2_ENABLED`    | `true`  | Enable browse paths V2 updates    | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_BROWSE_PATHS_V2_BATCH_SIZE` | `5000`  | Browse paths V2 batch size        | System Update |
| `REPROCESS_DEFAULT_BROWSE_PATHS_V2`                  | `false` | Reprocess default browse paths V2 | System Update |

### Data Product Assets Configuration

| Environment Variable                                     | Default | Description                                                                                                                                | Components    |
| -------------------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------ | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_ENABLED`    | `true`  | Run the one-time sweep that writes asset-side `dataProducts` from stored `dataProductProperties` (skips once the upgrade marker SUCCEEDED) | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_BATCH_SIZE` | `1000`  | Batch size when scanning Data Products and ingesting side-effect patches                                                                   | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_DELAY_MS`   | `1000`  | Delay between scan batches and between patch ingest chunks                                                                                 | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_LIMIT`      | `0`     | Max Data Products to scan (`0` = no limit)                                                                                                 | System Update |
| `REPROCESS_DATA_PRODUCT_ASSETS`                          | `false` | Force a re-run of the sweep even if the upgrade marker already SUCCEEDED                                                                   | System Update |

### Ingestion Indices Configuration

| Environment Variable                                   | Default | Description                             | Components    |
| ------------------------------------------------------ | ------- | --------------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_INGESTION_INDICES_ENABLED`    | `true`  | Enable ingestion indices updates        | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_INGESTION_INDICES_BATCH_SIZE` | `5000`  | Ingestion indices batch size            | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_INGESTION_INDICES_DELAY_MS`   | `1000`  | Ingestion indices delay in milliseconds | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_INGESTION_INDICES_CLL_LIMIT`  | `0`     | Ingestion indices CLL limit             | System Update |

### Policy Fields Configuration

| Environment Variable                               | Default | Description                     | Components    |
| -------------------------------------------------- | ------- | ------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_POLICY_FIELDS_ENABLED`    | `true`  | Enable policy fields updates    | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_POLICY_FIELDS_BATCH_SIZE` | `5000`  | Policy fields batch size        | System Update |
| `REPROCESS_DEFAULT_POLICY_FIELDS`                  | `false` | Reprocess default policy fields | System Update |

### View Entity Queries Privilege Configuration

One-time upgrade step that grants `VIEW_ENTITY_QUERIES` to every existing policy that already grants `VIEW_ENTITY_PAGE` or `VIEW_DATASET_USAGE`, preserving existing query visibility across the upgrade — the `VIEW_DATASET_USAGE` trigger keeps a usage-only policy's pre-upgrade `topSqlQueries` access from being silently lost. See [Query entities](../authorization/policies.md#query-entities).

| Environment Variable                                               | Default | Description                               | Components    |
| ------------------------------------------------------------------ | ------- | ----------------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_VIEW_ENTITY_QUERIES_PRIVILEGE_ENABLED`    | `true`  | Enable the `VIEW_ENTITY_QUERIES` backfill | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_VIEW_ENTITY_QUERIES_PRIVILEGE_BATCH_SIZE` | `5000`  | `VIEW_ENTITY_QUERIES` backfill batch size | System Update |
| `REPROCESS_VIEW_ENTITY_QUERIES_PRIVILEGE`                          | `false` | Re-run the `VIEW_ENTITY_QUERIES` backfill | System Update |

### View All Queries Privilege Configuration

One-time upgrade step that grants `VIEW_ALL_QUERIES` to every existing policy that already grants `VIEW_ENTITY_PAGE`, preserving pre-upgrade behavior where page visibility implied visibility into all of an entity's queries. `VIEW_ALL_QUERIES` is a distinct, platform-level privilege from `VIEW_ENTITY_QUERIES` — it grants unconditional visibility into every query's SQL text, subjects or not, and short-circuits `VIEW_ENTITY_QUERIES`'s per-dataset check entirely. Disabling this backfill leaves upgraded installs unable to view queries with no recorded subject dataset (orphan queries) that they could see pre-upgrade; it has no effect on `VIEW_ENTITY_QUERIES` itself. See [Query entities](../authorization/policies.md#query-entities).

| Environment Variable                                            | Default | Description                            | Components    |
| --------------------------------------------------------------- | ------- | -------------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_VIEW_ALL_QUERIES_PRIVILEGE_ENABLED`    | `true`  | Enable the `VIEW_ALL_QUERIES` backfill | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_VIEW_ALL_QUERIES_PRIVILEGE_BATCH_SIZE` | `5000`  | `VIEW_ALL_QUERIES` backfill batch size | System Update |
| `REPROCESS_VIEW_ALL_QUERIES_PRIVILEGE`                          | `false` | Re-run the `VIEW_ALL_QUERIES` backfill | System Update |

### Ownership Types Configuration

| Environment Variable                                 | Default | Description                    | Components    |
| ---------------------------------------------------- | ------- | ------------------------------ | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_OWNERSHIP_TYPES_ENABLED`    | `true`  | Enable ownership types updates | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_OWNERSHIP_TYPES_BATCH_SIZE` | `1000`  | Ownership types batch size     | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_OWNERSHIP_TYPES_REPROCESS`  | `false` | Reprocess ownership types      | System Update |

### Schema Fields Configuration

| Environment Variable                                          | Default | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | Components    |
| ------------------------------------------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_ENABLED`    | `false` | Enable the non-blocking system-update step that re-ingests dataset `schemaMetadata`/`status` to materialize schemaField key/aliases/status (and optionally backfill mirrored `domains`/`ownership` when those MCP flags are on). Turning a mirror flag off stops further mirroring and does **not** delete leftover field aspects. See [Breaking Changes](../how/breaking-changes.md).                                                                                                                                                                                                  | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_BATCH_SIZE` | `500`   | Schema fields from schema metadata batch size                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_DELAY_MS`   | `1000`  | Schema fields from schema metadata delay                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_LIMIT`      | `0`     | Schema fields from schema metadata limit (`0` = no limit)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_REPROCESS`  | `false` | **Manual reprocess:** force re-run for the **current** MCP domain/ownership fingerprint even if that fingerprint already SUCCEEDED. **Toggling flags in a cycle** (e.g. enable → disable → enable again) returns to a prior fingerprint and does **not** re-run once that fingerprint has SUCCEEDED — either enable this flag (manual reprocess) or clear/modify the `dataHubUpgradeResult` on the corresponding `urn:li:dataHubUpgrade:schema-field-from-schema-metadata-v2-…` entity. A one-way flag change to a fingerprint that has never succeeded still auto-runs without either. | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_ENABLED`                 | `false` | Enable schema fields doc IDs                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_BATCH_SIZE`              | `500`   | Schema fields doc IDs batch size                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_DELAY_MS`                | `5000`  | Schema fields doc IDs delay                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | System Update |
| `SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_LIMIT`                   | `0`     | Schema fields doc IDs limit                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | System Update |

### Process Instance Configuration

| Environment Variable                                        | Default | Description                                 | Components    |
| ----------------------------------------------------------- | ------- | ------------------------------------------- | ------------- |
| `SYSTEM_UPDATE_PROCESS_INSTANCE_HAS_RUN_EVENTS_ENABLED`     | `true`  | Enable process instance has run events      | System Update |
| `SYSTEM_UPDATE_PROCESS_INSTANCE_HAS_RUN_EVENTS_BATCH_SIZE`  | `100`   | Process instance has run events batch size  | System Update |
| `SYSTEM_UPDATE_PROCESS_INSTANCE_HAS_RUN_EVENTS_DELAY_MS`    | `1000`  | Process instance has run events delay       | System Update |
| `SYSTEM_UPDATE_PROCESS_INSTANCE_HAS_RUN_EVENTS_TOTAL_DAYS`  | `90`    | Process instance has run events total days  | System Update |
| `SYSTEM_UPDATE_PROCESS_INSTANCE_HAS_RUN_EVENTS_WINDOW_DAYS` | `1`     | Process instance has run events window days | System Update |
| `SYSTEM_UPDATE_PROCESS_INSTANCE_HAS_RUN_EVENTS_REPROCESS`   | `false` | Reprocess process instance has run events   | System Update |

### Edge Status Configuration

| Environment Variable                             | Default | Description                       | Components    |
| ------------------------------------------------ | ------- | --------------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_EDGE_STATUS_ENABLED`    | `false` | Enable edge status updates        | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_EDGE_STATUS_BATCH_SIZE` | `1000`  | Edge status batch size            | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_EDGE_STATUS_DELAY_MS`   | `5000`  | Edge status delay in milliseconds | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_EDGE_STATUS_LIMIT`      | `0`     | Edge status limit                 | System Update |

### Property Definitions Configuration

| Environment Variable                                      | Default | Description                                | Components    |
| --------------------------------------------------------- | ------- | ------------------------------------------ | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_PROPERTY_DEFINITIONS_ENABLED`    | `true`  | Enable property definitions updates        | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_PROPERTY_DEFINITIONS_BATCH_SIZE` | `500`   | Property definitions batch size            | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_PROPERTY_DEFINITIONS_DELAY_MS`   | `1000`  | Property definitions delay in milliseconds | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_PROPERTY_DEFINITIONS_CLL_LIMIT`  | `0`     | Property definitions CLL limit             | System Update |

### Remove Query Edges Configuration

| Environment Variable                                 | Default | Description                | Components    |
| ---------------------------------------------------- | ------- | -------------------------- | ------------- |
| `BOOTSTRAP_SYSTEM_UPDATE_REMOVE_QUERY_EDGES_ENABLED` | `true`  | Enable remove query edges  | System Update |
| `BOOTSTRAP_SYSTEM_UPDATE_REMOVE_QUERY_EDGES_RETRIES` | `20`    | Remove query edges retries | System Update |

## Additional Environment Variables

The following environment variables are used in the codebase but may not be explicitly defined in the application.yaml file:

### Ingestion and Processing

| Environment Variable                | Default | Description                                                | Components |
| ----------------------------------- | ------- | ---------------------------------------------------------- | ---------- |
| `ASYNC_INGEST_DEFAULT`              | `false` | Asynchronously process ingestProposals by writing to Kafka | GMS        |
| `STRICT_URN_VALIDATION_ENABLED`     | `false` | Enable stricter URN validation logic                       | GMS        |
| `DATAHUB_DATASET_URN_TO_LOWER`      | `null`  | Convert dataset URN names to lowercase                     | GMS        |
| `BUSINESS_ATTRIBUTE_ENTITY_ENABLED` | `false` | Enable business attribute entity feature                   | GMS        |

### REST and Servlet Configuration

| Environment Variable     | Default | Description                        | Components        |
| ------------------------ | ------- | ---------------------------------- | ----------------- |
| `RESTLI_SERVLET_THREADS` | `null`  | Number of threads for REST servlet | GMS, MCE Consumer |
| `RESTLI_TIMEOUT_SECONDS` | `60`    | REST timeout in seconds            | GMS, MCE Consumer |

### System and Version Information

| Environment Variable   | Default | Description               | Components    |
| ---------------------- | ------- | ------------------------- | ------------- |
| `DATAHUB_GMS_PROTOCOL` | `http`  | GMS protocol (http/https) | GMS           |
| `DATAHUB_REVISION`     | `0`     | DataHub revision version  | System Update |

### Upgrade and Migration

| Environment Variable                               | Default | Description                                        | Components    |
| -------------------------------------------------- | ------- | -------------------------------------------------- | ------------- |
| `SKIP_REINDEX_EDGE_STATUS`                         | `false` | Skip reindexing edge status                        | System Update |
| `SKIP_REINDEX_DATA_JOB_INPUT_OUTPUT`               | `false` | Skip reindexing data job input/output              | System Update |
| `SKIP_GENERATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA` | `false` | Skip generating schema fields from schema metadata | System Update |
| `SKIP_MIGRATE_SCHEMA_FIELDS_DOC_ID`                | `false` | Skip migrating schema fields doc IDs               | System Update |
| `SKIP_CREATE_USAGE_EVENT_INDICES_STEP`             | `false` | Skip creating usage event indices/data streams     | System Update |
| `SKIP_LEGACY_USAGE_EVENT_INDEX_MIGRATION`          | `false` | Skip migrating a pre-template usage event index    | System Update |
| `BACKFILL_BROWSE_PATHS_V2`                         | `false` | Enable backfilling browse paths V2                 | System Update |
| `READER_POOL_SIZE`                                 | `null`  | Reader pool size for restore operations            | System Update |
| `WRITER_POOL_SIZE`                                 | `null`  | Writer pool size for restore operations            | System Update |

### OpenTelemetry Configuration

| Environment Variable    | Default | Description                    | Components                                   |
| ----------------------- | ------- | ------------------------------ | -------------------------------------------- |
| `OTEL_METRICS_EXPORTER` | `none`  | OpenTelemetry metrics exporter | GMS, MAE Consumer, MCE Consumer, PE Consumer |
| `OTEL_TRACES_EXPORTER`  | `none`  | OpenTelemetry traces exporter  | GMS, MAE Consumer, MCE Consumer, PE Consumer |
| `OTEL_LOGS_EXPORTER`    | `none`  | OpenTelemetry logs exporter    | GMS, MAE Consumer, MCE Consumer, PE Consumer |
| `OTEL_PROPAGATORS`      | `null`  | OpenTelemetry propagators      | GMS, MAE Consumer, MCE Consumer, PE Consumer |

### Secret Service Configuration

| Environment Variable                  | Default          | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Components |
| ------------------------------------- | ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------- |
| `SECRET_SERVICE_ENCRYPTION_KEY`       | `ENCRYPTION_KEY` | Secret service encryption key                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `SECRET_SERVICE_V1_ALGORITHM_ENABLED` | `true`           | Enable v1 algorithm for secret service                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | GMS        |
| `SECRET_SERVICE_CALLER_GUARD_MODE`    | `ENFORCE`        | **Secure by default.** Controls `SecretService` enforcement when a caller other than a trusted ingestion worker attempts to decrypt a secret. Trusted workers are **datahub-actions** in OSS (system client credentials) and **embedded executors** on DataHub Cloud. `ENFORCE` throws `SecurityException` (default). `AUDIT` logs a warning but allows the call (staged rollout only). `DISABLED` disables enforcement (break-glass; contact administrator). See [Ingestion executor security](../docker/ingestion-executor-security.md) and [Remote Executor secret security](../managed-datahub/operator-guide/setting-up-remote-ingestion-executor.md#secret-security-considerations). | GMS        |

### Health Check Configuration

| Environment Variable                  | Default | Description                 | Components |
| ------------------------------------- | ------- | --------------------------- | ---------- |
| `HEALTH_CHECK_CACHE_DURATION_SECONDS` | `5`     | Health check cache duration | GMS        |

### Metadata Tests Configuration

| Environment Variable     | Default | Description           | Components |
| ------------------------ | ------- | --------------------- | ---------- |
| `METADATA_TESTS_ENABLED` | `false` | Enable metadata tests | GMS        |

### Hooks Configuration

| Environment Variable                                              | Default       | Description                                                                                                                                                                                                                                                                                                                                                                                                                                | Components                       |
| ----------------------------------------------------------------- | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------- |
| `ENABLE_SIBLING_HOOK`                                             | `true`        | Enable automatic sibling associations                                                                                                                                                                                                                                                                                                                                                                                                      | GMS, MAE Consumer                |
| `SIBLINGS_HOOK_CONSUMER_GROUP_SUFFIX`                             | ``            | Siblings hook consumer group suffix                                                                                                                                                                                                                                                                                                                                                                                                        | GMS, MAE Consumer                |
| `SIBLINGS_MAX_GROUP_HOPS`                                         | `5`           | How many sibling links a sibling-group walk (siblingGroups, "Composed of", count-only lineage) follows from its starting dataset. Deeper groups are reported as truncated. Values below 1 use the default.                                                                                                                                                                                                                                 | GMS                              |
| `ENABLE_UPDATE_INDICES_HOOK`                                      | `true`        | Enable update indices hook                                                                                                                                                                                                                                                                                                                                                                                                                 | GMS, MAE Consumer                |
| `UPDATE_INDICES_CONSUMER_GROUP_SUFFIX`                            | ``            | Update indices consumer group suffix                                                                                                                                                                                                                                                                                                                                                                                                       | GMS, MAE Consumer                |
| `ENABLE_INGESTION_SCHEDULER_HOOK`                                 | `true`        | Enable ingestion scheduling                                                                                                                                                                                                                                                                                                                                                                                                                | GMS, MAE Consumer                |
| `INGESTION_SCHEDULER_HOOK_CONSUMER_GROUP_SUFFIX`                  | ``            | Ingestion scheduler hook consumer group suffix                                                                                                                                                                                                                                                                                                                                                                                             | GMS, MAE Consumer                |
| `ENABLE_INCIDENTS_HOOK`                                           | `true`        | Enable incidents hook                                                                                                                                                                                                                                                                                                                                                                                                                      | GMS, MAE Consumer                |
| `MAX_INCIDENT_HISTORY`                                            | `100`         | Maximum incident history                                                                                                                                                                                                                                                                                                                                                                                                                   | GMS, MAE Consumer                |
| `INCIDENTS_HOOK_CONSUMER_GROUP_SUFFIX`                            | ``            | Incidents hook consumer group suffix                                                                                                                                                                                                                                                                                                                                                                                                       | GMS, MAE Consumer                |
| `ENABLE_STRUCTURED_PROPERTIES_HOOK`                               | `true`        | Enable structured properties mappings. While on, system-update builds index mappings from the structured property definitions                                                                                                                                                                                                                                                                                                              | GMS, MAE Consumer, System Update |
| `ENABLE_STRUCTURED_PROPERTIES_WRITE`                              | `true`        | Enable writing structured property values                                                                                                                                                                                                                                                                                                                                                                                                  | GMS, MAE Consumer                |
| `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE`                      | `false`       | Let system-update reindex entity search indices whose structured property mappings differ from the definitions. The reindex also needs `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`; a type mismatch also needs `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX` and a `copy_to` mismatch `ENABLE_STRUCTURED_PROPERTIES_COPY_TO_MISMATCH_REINDEX` (both default `true`). Otherwise the difference waits for an explicit reindex | GMS, MAE Consumer, System Update |
| `ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX`              | `true`        | When `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`, reindex entity search indices whose structured-property Elasticsearch field types disagree with definition-driven targets (e.g. dynamic `float`/`long` vs `double` for NUMBER). All three are required.                                                                                                                    | GMS, System Update               |
| `ENABLE_STRUCTURED_PROPERTIES_COPY_TO_MISMATCH_REINDEX`           | `true`        | When `ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true` and `ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true`, reindex entity search indices whose structured-property `copy_to` targets disagree with definition-driven mappings (e.g. adding `customFullTextSearchFields`). A put-mapping does not backfill existing documents. All three are required; mappings reindex defaults to off.                                               | GMS, System Update               |
| `STRUCTURED_PROPERTIES_DROP_MISSING_PROPERTY_VALUES_WITH_WARNING` | `true`        | On write, drop structured property assignments whose definition is missing; fail if none remain (see [Structured Properties tutorial](../api/tutorials/structured-properties.md#orphaned-assignments-and-write-behavior))                                                                                                                                                                                                                  | GMS                              |
| `STRUCTURED_PROPERTIES_DROP_OVERSIZED_KEYWORD_VALUES_FROM_INDEX`  | `false`       | When `true`, persist string-backed structured property values over `STRUCTURED_PROPERTIES_KEYWORD_MAX_LENGTH` in primary storage and omit them from Elasticsearch / OpenSearch documents. When `false`, those writes are rejected. Reads still return the SQL value. Set on every ingesting process (GMS, and standalone MCE when `ALTERNATE_MCP_VALIDATION` runs proposed validation there).                                              | GMS, MCE, MAE Consumer           |
| `STRUCTURED_PROPERTIES_KEYWORD_MAX_LENGTH`                        | `32766`       | Max UTF-8 bytes for string-backed structured property values; keyword `ignore_above` uses `max/4` chars (Lucene default)                                                                                                                                                                                                                                                                                                                   | GMS, MAE, System Update          |
| `ENABLE_ENTITY_CHANGE_EVENTS_HOOK`                                | `true`        | Enable entity change events hook                                                                                                                                                                                                                                                                                                                                                                                                           | GMS, MAE Consumer                |
| `ECE_CONSUMER_GROUP_SUFFIX`                                       | ``            | Entity change events consumer group suffix                                                                                                                                                                                                                                                                                                                                                                                                 | GMS, MAE Consumer                |
| `ECE_ENTITY_EXCLUSIONS`                                           | `schemaField` | Entities to exclude from ECE hook                                                                                                                                                                                                                                                                                                                                                                                                          | GMS, MAE Consumer                |
| `FORMS_HOOK_ENABLED`                                              | `true`        | Enable forms hook                                                                                                                                                                                                                                                                                                                                                                                                                          | GMS, MAE Consumer                |
| `FORMS_HOOK_CONSUMER_GROUP_SUFFIX`                                | ``            | Forms hook consumer group suffix                                                                                                                                                                                                                                                                                                                                                                                                           | GMS, MAE Consumer                |

### Search and API Configuration

| Environment Variable        | Default                     | Description                    | Components |
| --------------------------- | --------------------------- | ------------------------------ | ---------- |
| `SEARCH_BAR_API_VARIANT`    | `AUTOCOMPLETE_FOR_MULTIPLE` | Search bar API variant         | Frontend   |
| `FIRST_IN_PERSONAL_SIDEBAR` | `YOUR_ASSETS`               | First item in personal sidebar | Frontend   |

### Client Configuration

| Environment Variable                                  | Default | Description                                         | Components                     |
| ----------------------------------------------------- | ------- | --------------------------------------------------- | ------------------------------ |
| `ENTITY_CLIENT_RETRY_INTERVAL`                        | `2`     | Entity client retry interval                        | GMS                            |
| `ENTITY_CLIENT_NUM_RETRIES`                           | `3`     | Entity client number of retries                     | GMS                            |
| `ENTITY_CLIENT_JAVA_GET_BATCH_SIZE`                   | `375`   | Entity client Java get batch size                   | GMS                            |
| `ENTITY_CLIENT_JAVA_INGEST_BATCH_SIZE`                | `375`   | Entity client Java ingest batch size                | GMS                            |
| `ENTITY_CLIENT_RESTLI_GET_BATCH_SIZE`                 | `100`   | Entity client RESTli get batch size                 | GMS, MAE Consumer, PE Consumer |
| `ENTITY_CLIENT_RESTLI_GET_BATCH_CONCURRENCY`          | `2`     | Entity client RESTli get batch concurrency          | GMS, MAE Consumer, PE Consumer |
| `ENTITY_CLIENT_RESTLI_GET_BATCH_QUEUE_SIZE`           | `500`   | Entity client RESTli get batch queue size           | GMS, MAE Consumer, PE Consumer |
| `ENTITY_CLIENT_RESTLI_GET_BATCH_THREAD_KEEP_ALIVE`    | `60`    | Entity client RESTli get batch thread keep alive    | GMS, MAE Consumer, PE Consumer |
| `ENTITY_CLIENT_RESTLI_INGEST_BATCH_SIZE`              | `50`    | Entity client RESTli ingest batch size              | GMS, MAE Consumer, PE Consumer |
| `ENTITY_CLIENT_RESTLI_INGEST_BATCH_CONCURRENCY`       | `2`     | Entity client RESTli ingest batch concurrency       | GMS, MAE Consumer, PE Consumer |
| `ENTITY_CLIENT_RESTLI_INGEST_BATCH_QUEUE_SIZE`        | `500`   | Entity client RESTli ingest batch queue size        | GMS, MAE Consumer, PE Consumer |
| `ENTITY_CLIENT_RESTLI_INGEST_BATCH_THREAD_KEEP_ALIVE` | `60`    | Entity client RESTli ingest batch thread keep alive | GMS, MAE Consumer, PE Consumer |
| `USAGE_CLIENT_RETRY_INTERVAL`                         | `2`     | Usage client retry interval                         | GMS, MAE Consumer, PE Consumer |
| `USAGE_CLIENT_NUM_RETRIES`                            | `0`     | Usage client number of retries                      | GMS, MAE Consumer, PE Consumer |
| `USAGE_CLIENT_TIMEOUT_MS`                             | `3000`  | Usage client timeout in milliseconds                | GMS, MAE Consumer, PE Consumer |

### API usage aggregation (GMS)

These variables configure **`InMemoryUsageAggregationStore`** (API traffic).

| Environment Variable                                   | Default                                             | Description                                                                                                                                                               | Service           |
| ------------------------------------------------------ | --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------- |
| `USAGE_AGGREGATION_ENABLED`                            | `false` (`true` in Docker quickstart/debug compose) | Enable in-memory usage aggregation and Micrometer export                                                                                                                  | GMS, MCE consumer |
| `USAGE_AGGREGATION_MICROMETER_EXPORT_ENABLED`          | `true`                                              | Export aggregation to Micrometer on flush                                                                                                                                 | GMS, MCE consumer |
| `USAGE_AGGREGATION_MAX_WINDOW_SECONDS`                 | `300`                                               | Max in-memory window before flush                                                                                                                                         | GMS, MCE consumer |
| `USAGE_AGGREGATION_MAX_CARDINALITY`                    | `10000`                                             | Cardinality threshold for early flush                                                                                                                                     | GMS, MCE consumer |
| `USAGE_AGGREGATION_FLUSH_INTERVAL_SECONDS`             | `60` (`30` in Docker quickstart/debug compose)      | Scheduled flush interval                                                                                                                                                  | GMS, MCE consumer |
| `USAGE_AGGREGATION_ALIGNMENT_PERIOD_SECONDS`           | `0` (`3600` in Docker quickstart/debug compose)     | UTC calendar grid for splitting flush windows (`3600` = hourly, `900` = 15 min; `0` = off). Alignment only splits at boundaries; window open times stay process-relative. | GMS, MCE consumer |
| `USAGE_AGGREGATION_FLUSH_RETRY_ATTEMPTS`               | `3`                                                 | Publish retry attempts before re-merge on failure                                                                                                                         | GMS, MCE consumer |
| `USAGE_AGGREGATION_FLUSH_RETRY_INITIAL_BACKOFF_MILLIS` | `100`                                               | Initial backoff between flush publish retries (ms)                                                                                                                        | GMS, MCE consumer |

**GMS** records HTTP API traffic (`UsageMetricsSessionEnricher`). **MCE consumer** records direct Kafka/pgQueue
`metadata_ingest` via `UsageQueueIngestRecorder` when enabled (same env var). MAE and upgrade services keep
`datahub.usage.aggregation.enabled=false`. Scrape **both** GMS and MCE Actuator Prometheus endpoints and sum
`metadata_ingest` across services for total ingest volume.

See [Monitoring — API usage aggregation metrics](../advanced/monitoring.md#api-usage-aggregation-metrics) for exported Micrometer series and tags.

### Cache Configuration

| Environment Variable                                | Default     | Description                                                                                | Components                     |
| --------------------------------------------------- | ----------- | ------------------------------------------------------------------------------------------ | ------------------------------ |
| `CACHE_TTL_SECONDS`                                 | `600`       | Default cache time to live                                                                 | GMS                            |
| `CACHE_MAX_SIZE`                                    | `10000`     | Maximum number of items to cache                                                           | GMS                            |
| `CACHE_ENTITY_COUNTS_TTL_SECONDS`                   | `600`       | Homepage entity count time to live                                                         | GMS                            |
| `CACHE_SEARCH_LINEAGE_TTL_SECONDS`                  | `86400`     | Search lineage cache time to live                                                          | GMS                            |
| `CACHE_SEARCH_LINEAGE_LIGHTNING_THRESHOLD`          | `300`       | Lineage graphs exceeding this limit will use local cache                                   | GMS                            |
| `CACHE_SEARCH_LINEAGE_PARTIAL_TTL_SECONDS`          | `300`       | Cache time to live for lineage left partial by timeouts or failures; `0` disables caching. | GMS                            |
| `CACHE_CLIENT_USAGE_CLIENT_ENABLED`                 | `true`      | Enable usage client cache                                                                  | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_USAGE_CLIENT_STATS_ENABLED`           | `true`      | Enable usage client cache stats                                                            | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_USAGE_CLIENT_STATS_INTERVAL_SECONDS`  | `120`       | Usage client cache stats interval                                                          | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_USAGE_CLIENT_TTL_SECONDS`             | `86400`     | Usage client cache TTL                                                                     | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_USAGE_CLIENT_MAX_BYTES`               | `52428800`  | Usage client cache max bytes (50MB)                                                        | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_ENTITY_CLIENT_ENABLED`                | `true`      | Enable entity client cache                                                                 | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_ENTITY_CLIENT_STATS_ENABLED`          | `true`      | Enable entity client cache stats                                                           | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_ENTITY_CLIENT_STATS_INTERVAL_SECONDS` | `120`       | Entity client cache stats interval                                                         | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_ENTITY_CLIENT_TTL_SECONDS`            | `0`         | Entity client cache TTL (0 = no cache)                                                     | GMS, MAE Consumer, PE Consumer |
| `CACHE_CLIENT_ENTITY_CLIENT_MAX_BYTES`              | `104857600` | Entity client cache max bytes (100MB)                                                      | GMS, MAE Consumer, PE Consumer |

### GraphQL Configuration

| Environment Variable                                  | Default                                                    | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Components |
| ----------------------------------------------------- | ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `GRAPHQL_CONCURRENCY_SEPARATE_THREAD_POOL`            | `false`                                                    | Enable separate thread pool for GraphQL                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | GMS        |
| `GRAPHQL_CONCURRENCY_SCALE_WITH_PROCESSORS`           | `false`                                                    | Restore CPU-scaled pool sizes and SynchronousQueue                                                                                                                                                                                                                                                                                                                                                                                                                                                       | GMS        |
| `GRAPHQL_CONCURRENCY_STACK_SIZE`                      | `256000`                                                   | GraphQL thread pool stack size                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |
| `GRAPHQL_CONCURRENCY_CORE_POOL_SIZE`                  | `40`                                                       | GraphQL core pool size (`< 0` = 5 \* cores)                                                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `GRAPHQL_CONCURRENCY_MAX_POOL_SIZE`                   | `800`                                                      | GraphQL max pool size, 8-core cap (`<= 0` = 100 \* cores)                                                                                                                                                                                                                                                                                                                                                                                                                                                | GMS        |
| `GRAPHQL_CONCURRENCY_QUEUE_SIZE`                      | `0`                                                        | `<= 0` SynchronousQueue (blocking fan-out); `> 0` bounded queue                                                                                                                                                                                                                                                                                                                                                                                                                                          | GMS        |
| `GRAPHQL_CONCURRENCY_KEEP_ALIVE`                      | `60`                                                       | GraphQL thread keep alive time                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |
| `GRAPHQL_DOCUMENT_CACHE_ENABLED`                      | `true`                                                     | Enable the cache of parsed/validated GraphQL query documents                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS        |
| `GRAPHQL_DOCUMENT_CACHE_MAX_BYTES`                    | `26214400`                                                 | Maximum GraphQL document cache weight in bytes (25MB, estimated as 5x query text size)                                                                                                                                                                                                                                                                                                                                                                                                                   | GMS        |
| `GRAPHQL_QUERY_COMPLEXITY_LIMIT`                      | `2010`                                                     | GraphQL query complexity limit                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |
| `GRAPHQL_QUERY_DEPTH_LIMIT`                           | `50`                                                       | GraphQL query depth limit                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | GMS        |
| `GRAPHQL_QUERY_DIRECT_CHILD_DEFAULT_COUNT`            | `100`                                                      | Page size for a domain or glossary child listing (`relationships` IsPartOf) when the caller omits `count`. Each returned child costs a view check when view authorization is on                                                                                                                                                                                                                                                                                                                          | GMS        |
| `GRAPHQL_QUERY_DIRECT_CHILD_MAX_COUNT`                | `1000`                                                     | Most children one domain or glossary child listing request may return; larger `count` values are capped to this                                                                                                                                                                                                                                                                                                                                                                                          | GMS        |
| `GRAPHQL_QUERY_INTROSPECTION_ENABLED`                 | `true`                                                     | Enable GraphQL introspection                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS        |
| `GRAPHQL_QUERY_MAX_PARENT_DEPTH`                      | `50`                                                       | Max parent-chain depth traversed (glossary, domains, containers)                                                                                                                                                                                                                                                                                                                                                                                                                                         | GMS        |
| `GRAPHQL_QUERY_MAX_VISITED_URNS`                      | `20000`                                                    | Relationship resolution cap per request (cycle protection)                                                                                                                                                                                                                                                                                                                                                                                                                                               | GMS        |
| `GRAPHQL_QUERY_MAX_SIBLING_GROUP_URNS`                | `0`                                                        | Warning: any value above 0 enables `siblingGroups`. Each requested dataset walks up to 1,000 sibling-group members, and every member is view-checked before paging; deployments with view authorization on pay a policy-field read per member. Leave it at 0 until that cost is acceptable. The search "Show siblings" view sends one urn per dataset result, up to 30; a lower value shows siblings for only the first that many results. Requests are also bounded by `GRAPHQL_QUERY_COMPLEXITY_LIMIT` | GMS        |
| `GRAPHQL_QUERY_SLOW_QUERY_THRESHOLD_MS`               | `1000`                                                     | Duration above which a query is logged as slow                                                                                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |
| `GRAPHQL_QUERY_STREAM_RESPONSE`                       | `false`                                                    | Stream the JSON response instead of buffering it (bounds GMS heap)                                                                                                                                                                                                                                                                                                                                                                                                                                       | GMS        |
| `GRAPHQL_GRAPHIQL_ENABLED`                            | `true`                                                     | Serve the GraphiQL interface at `/api/graphiql`                                                                                                                                                                                                                                                                                                                                                                                                                                                          | GMS        |
| `GRAPHQL_METRICS_ENABLED`                             | `true`                                                     | Enable GraphQL metrics collection                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | GMS        |
| `GRAPHQL_PERCENTILES`                                 | `0.5,0.75,0.95,0.98,0.99,0.999`                            | GraphQL percentiles                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | GMS        |
| `GRAPHQL_METRICS_FIELD_LEVEL_ENABLED`                 | `false`                                                    | Enable field-level GraphQL metrics                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | GMS        |
| `GRAPHQL_METRICS_FIELD_LEVEL_OPERATIONS`              | `getSearchResultsForMultiple,searchAcrossLineageStructure` | GraphQL field-level operations                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |
| `GRAPHQL_METRICS_FIELD_LEVEL_PATH_ENABLED`            | `false`                                                    | Include field path in GraphQL metrics                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | GMS        |
| `GRAPHQL_METRICS_FIELD_LEVEL_PATHS`                   | ``                                                         | GraphQL field-level paths                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | GMS        |
| `GRAPHQL_METRICS_TRIVIAL_DATA_FETCHERS_ENABLED`       | `false`                                                    | Include trivial data fetchers in GraphQL metrics                                                                                                                                                                                                                                                                                                                                                                                                                                                         | GMS        |
| `GRAPHQL_ASPECT_OPTIMIZATION_ENABLED`                 | `true`                                                     | Load only aspects the query selection needs                                                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `GRAPHQL_SHAPE_LOGGING_ENABLED`                       | `false`                                                    | Threshold-based structured logging of request/response shape                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS        |
| `GRAPHQL_SHAPE_LOGGING_FIELD_COUNT_THRESHOLD`         | `100`                                                      | Field-selection count that triggers shape logging                                                                                                                                                                                                                                                                                                                                                                                                                                                        | GMS        |
| `GRAPHQL_SHAPE_LOGGING_DURATION_THRESHOLD_MS`         | `3000`                                                     | Request duration that triggers shape logging                                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS        |
| `GRAPHQL_SHAPE_LOGGING_RESPONSE_SIZE_THRESHOLD_BYTES` | `1048576`                                                  | Recorded on a shape log only after field count, duration, or error count has crossed                                                                                                                                                                                                                                                                                                                                                                                                                     | GMS        |
| `GRAPHQL_SHAPE_LOGGING_ERROR_COUNT_THRESHOLD`         | `1`                                                        | Error count that triggers shape logging                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | GMS        |
| `ENABLE_OTEL_GRAPHQL_TRACES`                          | `false`                                                    | Enable GraphQL OpenTelemetry traces; required for resolver spans                                                                                                                                                                                                                                                                                                                                                                                                                                         | GMS        |
| `GRAPHQL_OTEL_RESOLVER_SPANS_ENABLED`                 | `false`                                                    | Emit filtered resolver-level OTel spans (requires `ENABLE_OTEL_GRAPHQL_TRACES=true`)                                                                                                                                                                                                                                                                                                                                                                                                                     | GMS        |
| `GRAPHQL_OTEL_RESOLVER_SPANS_INCLUDE_TRIVIAL`         | `false`                                                    | Also trace trivial property getters (noisy)                                                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS        |
| `GRAPHQL_OTEL_RESOLVER_SPANS_TOP_LEVEL_ONLY`          | `true`                                                     | Restrict resolver spans to top-level Query/Mutation fields                                                                                                                                                                                                                                                                                                                                                                                                                                               | GMS        |
| `GRAPHQL_OTEL_RESOLVER_SPANS_ALLOWED_PATHS`           | ``                                                         | CSV allow-list of `ParentType.field` for nested resolver spans                                                                                                                                                                                                                                                                                                                                                                                                                                           | GMS        |

### Chrome Extension Configuration

| Environment Variable               | Default | Description                     | Components |
| ---------------------------------- | ------- | ------------------------------- | ---------- |
| `CHROME_EXTENSION_ENABLED`         | `true`  | Enable Chrome extension         | Frontend   |
| `CHROME_EXTENSION_LINEAGE_ENABLED` | `true`  | Enable Chrome extension lineage | Frontend   |

### Business Attribute Configuration

| Environment Variable                                      | Default | Description                                                      | Components |
| --------------------------------------------------------- | ------- | ---------------------------------------------------------------- | ---------- |
| `BUSINESS_ATTRIBUTE_RELATED_ENTITIES_COUNT`               | `20000` | Business attribute related entities count                        | GMS        |
| `BUSINESS_ATTRIBUTE_RELATED_ENTITIES_BATCH_SIZE`          | `1000`  | Business attribute related entities batch size                   | GMS        |
| `BUSINESS_ATTRIBUTE_PROPAGATION_CONCURRENCY_THREAD_COUNT` | `-1`    | Business attribute propagation thread count (default 2 \* cores) | GMS        |
| `BUSINESS_ATTRIBUTE_PROPAGATION_CONCURRENCY_KEEP_ALIVE`   | `60`    | Business attribute propagation keep alive time                   | GMS        |

### Metadata Change Proposal Configuration

Lag-based MCP / Kafka ingest throttling (`MCP_*` throttle flags below) is documented in
[GMS Rate Limiting — MCP / Kafka ingest throttling](./gms-rate-limiting.md#mcp--kafka-ingest-throttling).

| Environment Variable                              | Default    | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Components                       |
| ------------------------------------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------- |
| `MCP_CONSUMER_BATCH_ENABLED`                      | `true`     | Enable MCP consumer batch processing                                                                                                                                                                                                                                                                                                                                                                                                                               | GMS, MCE Consumer                |
| `MCP_CONSUMER_BATCH_SIZE`                         | `15744000` | MCP consumer batch size                                                                                                                                                                                                                                                                                                                                                                                                                                            | GMS, MCE Consumer                |
| `MCP_VALIDATION_IGNORE_UNKNOWN`                   | `true`     | Ignore unknown fields in MCP validation                                                                                                                                                                                                                                                                                                                                                                                                                            | GMS, MCE Consumer                |
| `MCP_VALIDATION_PRIVILEGE_CONSTRAINTS`            | `true`     | Enable privilege constraints in MCP validation                                                                                                                                                                                                                                                                                                                                                                                                                     | GMS, MCE Consumer                |
| `MCP_VALIDATION_EXTENSIONS_ENABLED`               | `false`    | Enable extensions in MCP validation                                                                                                                                                                                                                                                                                                                                                                                                                                | GMS, MCE Consumer                |
| `MCP_SIDE_EFFECTS_SCHEMA_FIELD_ENABLED`           | `false`    | Enable schema field side effects (materialize schemaField key/aliases/status from dataset schemaMetadata/status). Required for the domain/ownership sub-flags below.                                                                                                                                                                                                                                                                                               | GMS, MCE Consumer, System Update |
| `MCP_SIDE_EFFECTS_SCHEMA_FIELD_DOMAIN_ENABLED`    | `false`    | When schema-field side effects are on, mirror dataset `domains` onto each schemaField (upsert and cascade delete). Changing this flag updates the `schemaFieldsFromSchemaMetadata` upgrade fingerprint so the next SystemUpdateNonBlocking run backfills field `domains` when enabled. Disabling stops further mirroring and does **not** delete leftover field aspects. Set `SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_ENABLED=true` for the backfill run. | GMS, MCE Consumer, System Update |
| `MCP_SIDE_EFFECTS_SCHEMA_FIELD_OWNERSHIP_ENABLED` | `false`    | When schema-field side effects are on, mirror dataset `ownership` onto each schemaField (upsert and cascade delete). Same fingerprint / backfill behavior as the domain sub-flag (disabling does not delete leftover field `ownership`).                                                                                                                                                                                                                           | GMS, MCE Consumer, System Update |
| `MCP_SIDE_EFFECTS_DATA_PRODUCT_UNSET_ENABLED`     | `true`     | Enable data product unset side effects                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS, MCE Consumer                |
| `MCP_SIDE_EFFECTS_DATA_PRODUCT_ASSETS_ENABLED`    | `true`     | Enable mirroring of Data Product membership onto member assets' `dataProducts` aspect for search filtering/faceting                                                                                                                                                                                                                                                                                                                                                | GMS, MCE Consumer, System Update |
| `MCP_SIDE_EFFECTS_DATA_PRODUCT_ASSETS_MAX_FANOUT` | `500`      | Batch size for reading existing asset-side `dataProducts` during sync and for search scroll pages during reprocess; unsynced ADD patches are emitted in one side-effect pass (apply is Kafka-batched at 500)                                                                                                                                                                                                                                                       | GMS, MCE Consumer, System Update |
| `MCP_THROTTLE_UPDATE_INTERVAL_MS`                 | `60000`    | MCP throttle update interval                                                                                                                                                                                                                                                                                                                                                                                                                                       | GMS, MCE Consumer                |
| `MCP_MCE_CONSUMER_THROTTLE_ENABLED`               | `false`    | Enable MCE consumer throttling                                                                                                                                                                                                                                                                                                                                                                                                                                     | GMS, MCE Consumer                |
| `MCP_API_REQUESTS_THROTTLE_ENABLED`               | `false`    | Enable API requests throttling                                                                                                                                                                                                                                                                                                                                                                                                                                     | GMS, MCE Consumer                |
| `MCP_VERSIONED_THROTTLE_ENABLED`                  | `false`    | Enable versioned MCL topic throttling                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS, MCE Consumer                |
| `MCP_VERSIONED_THRESHOLD`                         | `4000`     | Versioned throttle threshold                                                                                                                                                                                                                                                                                                                                                                                                                                       | GMS, MCE Consumer                |
| `MCP_VERSIONED_MAX_ATTEMPTS`                      | `1000`     | Versioned max attempts                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS, MCE Consumer                |
| `MCP_VERSIONED_INITIAL_INTERVAL_MS`               | `100`      | Versioned initial interval                                                                                                                                                                                                                                                                                                                                                                                                                                         | GMS, MCE Consumer                |
| `MCP_VERSIONED_MULTIPLIER`                        | `10`       | Versioned multiplier                                                                                                                                                                                                                                                                                                                                                                                                                                               | GMS, MCE Consumer                |
| `MCP_VERSIONED_MAX_INTERVAL_MS`                   | `30000`    | Versioned max interval                                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS, MCE Consumer                |
| `MCP_TIMESERIES_THROTTLE_ENABLED`                 | `false`    | Enable timeseries MCL topic throttling                                                                                                                                                                                                                                                                                                                                                                                                                             | GMS, MCE Consumer                |
| `MCP_TIMESERIES_THRESHOLD`                        | `4000`     | Timeseries throttle threshold                                                                                                                                                                                                                                                                                                                                                                                                                                      | GMS, MCE Consumer                |
| `MCP_TIMESERIES_MAX_ATTEMPTS`                     | `1000`     | Timeseries max attempts                                                                                                                                                                                                                                                                                                                                                                                                                                            | GMS, MCE Consumer                |
| `MCP_TIMESERIES_INITIAL_INTERVAL_MS`              | `100`      | Timeseries initial interval                                                                                                                                                                                                                                                                                                                                                                                                                                        | GMS, MCE Consumer                |
| `MCP_TIMESERIES_MULTIPLIER`                       | `10`       | Timeseries multiplier                                                                                                                                                                                                                                                                                                                                                                                                                                              | GMS, MCE Consumer                |
| `MCP_TIMESERIES_MAX_INTERVAL_MS`                  | `30000`    | Timeseries max interval                                                                                                                                                                                                                                                                                                                                                                                                                                            | GMS, MCE Consumer                |

### MCL Timeseries Write Throttle

Controls how frequently timeseries aspect MCL events update the entity search index and/or
timeseries index in Elasticsearch. When enabled, repeated writes for the same (URN, aspect) pair
are dropped if they arrive within the configured refresh period. This reduces ES write pressure
for high-rate timeseries producers (e.g. usage statistics, dataset profiles) at the cost of
slightly stale search-index values. The in-memory cache TTL is automatically aligned with the
refresh period.

| Environment Variable                               | Default | Description                                                                                                    | Components        |
| -------------------------------------------------- | ------- | -------------------------------------------------------------------------------------------------------------- | ----------------- |
| `MCL_TIMESERIES_THROTTLE_ENTITY_INDEX_ENABLED`     | `false` | Suppress entity search index updates from timeseries aspects                                                   | GMS, MAE Consumer |
| `MCL_TIMESERIES_THROTTLE_TIMESERIES_INDEX_ENABLED` | `false` | Suppress timeseries index writes                                                                               | GMS, MAE Consumer |
| `MCL_TIMESERIES_THROTTLE_OBSERVE_ENABLED`          | `false` | Log-only mode: logs what would be throttled without suppressing writes (shadow mode)                           | GMS, MAE Consumer |
| `MCL_TIMESERIES_THROTTLE_REFRESH_SECONDS`          | `3600`  | Default minimum seconds between writes per (URN, aspect); also the cache TTL                                   | GMS, MAE Consumer |
| `MCL_TIMESERIES_THROTTLE_REFRESH_OVERRIDES`        | `{}`    | JSON per-entity, per-aspect refresh overrides, e.g. `{"dataset": {"operation": 300, "datasetProfile": 86400}}` | GMS, MAE Consumer |
| `MCL_TIMESERIES_THROTTLE_MAX_URNS`                 | `10000` | Maximum URNs tracked in the throttle cache before eviction                                                     | GMS, MAE Consumer |

### Events API Configuration

| Environment Variable | Default | Description       | Components |
| -------------------- | ------- | ----------------- | ---------- |
| `EVENTS_API_ENABLED` | `true`  | Enable events API | GMS        |

### Iceberg Catalog Configuration

| Environment Variable    | Default             | Description                               | Components |
| ----------------------- | ------------------- | ----------------------------------------- | ---------- |
| `ENABLE_PUBLIC_READ`    | `false`             | Enable public read for Iceberg catalog    | GMS        |
| `PUBLICLY_READABLE_TAG` | `PUBLICLY_READABLE` | Publicly readable tag for Iceberg catalog | GMS        |

## Change Data Capture (CDC) Configuration

Reference Links:

- **MCP/MCL Documentation**: [MCP & MCL Events](../advanced/mcp-mcl.md)
- **CDC Configuration Guide**: [Configure CDC Mode](../how/configure-cdc.md)

DataHub supports CDC mode for MetadataChangeLog generation, which guarantees ordered MCL events matching the order of database writes. CDC mode is optional and disabled by default.

### CDC Processing (Common)

| Environment Variable                | Default                          | Description                                                          | Components                       |
| ----------------------------------- | -------------------------------- | -------------------------------------------------------------------- | -------------------------------- |
| `CDC_MCL_PROCESSING_ENABLED`        | `false`                          | Enable CDC mode for MCL generation                                   | GMS, MCE Consumer, System Update |
| `CDC_CONFIGURE_SOURCE`              | `false`                          | Auto-configure Debezium connector (recommended false for production) | System Update                    |
| `CDC_DB_TYPE`                       | `mysql`                          | Database type for CDC (mysql or postgres)                            | System Update                    |
| `DATAHUB_CDC_CONNECTOR_NAME`        | `datahub-cdc-connector`          | Name of the Debezium connector                                       | System Update                    |
| `CDC_KAFKA_CONNECT_URL`             | `http://kafka-connect:8083`      | Kafka Connect REST API URL                                           | System Update                    |
| `CDC_KAFKA_CONNECT_REQUEST_TIMEOUT` | `10000`                          | Request timeout for Kafka Connect API calls in milliseconds          | System Update                    |
| `CDC_USER`                          | `datahub_cdc`                    | Database username for CDC connector                                  | System Update                    |
| `CDC_PASSWORD`                      | `datahub_cdc`                    | Database password for CDC connector                                  | System Update                    |
| `CDC_TOPIC_NAME`                    | `datahub.metadata_aspect_v2`     | Kafka topic name for CDC events                                      | GMS, MCE Consumer, System Update |
| `CDC_URN_KEY_SPEC`                  | `datahub.metadata_aspect_v2:urn` | Partitioning key specification (table:column format)                 | System Update                    |

### CDC MySQL Configuration

| Environment Variable       | Default                                      | Description                              | Components    |
| -------------------------- | -------------------------------------------- | ---------------------------------------- | ------------- |
| `DEBEZIUM_CONNECTOR_CLASS` | `io.debezium.connector.mysql.MySqlConnector` | Debezium connector class for MySQL       | System Update |
| `DEBEZIUM_PLUGIN_NAME`     | `decoderbufs`                                | Logical decoding plugin for MySQL        | System Update |
| `CDC_SERVER_ID`            | `184001`                                     | Unique server ID for MySQL CDC connector | System Update |

### CDC PostgreSQL Configuration

| Environment Variable       | Default                                              | Description                             | Components    |
| -------------------------- | ---------------------------------------------------- | --------------------------------------- | ------------- |
| `DEBEZIUM_CONNECTOR_CLASS` | `io.debezium.connector.postgresql.PostgresConnector` | Debezium connector class for PostgreSQL | System Update |
| `DEBEZIUM_PLUGIN_NAME`     | `pgoutput`                                           | PostgreSQL logical decoding plugin      | System Update |
| `CDC_INCLUDE_TABLE`        | `public.metadata_aspect_v2`                          | Tables to include in CDC capture        | System Update |
| `CDC_INCLUDE_SCHEMA`       | `public`                                             | Schemas to include in CDC capture       | System Update |

## Component Configuration

| Variable               | Default | Description                                                                               | Components        |
| ---------------------- | ------- | ----------------------------------------------------------------------------------------- | ----------------- |
| `MCP_CONSUMER_ENABLED` | `true`  | When running in standalone mode, disabled on `GMS` and enable on separate `MCE Consumer`. | GMS, MCE Consumer |
| `MCL_CONSUMER_ENABLED` | `true`  | When running in standalone mode, disabled on `GMS` and enable on separate `MAE Consumer`. | GMS, MAE Consumer |
| `PE_CONSUMER_ENABLED`  | `true`  | When running in standalone mode, disabled on `GMS` and enable on separate `MAE Consumer`. | GMS, PE Consumer  |

---

# DataHub Frontend

## Play Framework Configuration

### Secret Key Configuration

| Environment Variable | Default | Description                                       | Components |
| -------------------- | ------- | ------------------------------------------------- | ---------- |
| `DATAHUB_SECRET`     | `null`  | Secret key used to secure cryptographic functions | Frontend   |

### HTTP Parser Configuration

| Environment Variable           | Default | Description                                | Components |
| ------------------------------ | ------- | ------------------------------------------ | ---------- |
| `DATAHUB_PLAY_MEM_BUFFER_SIZE` | `10MB`  | Maximum memory buffer size for HTTP parser | Frontend   |

### Server Configuration

| Environment Variable                   | Default | Description                       | Components |
| -------------------------------------- | ------- | --------------------------------- | ---------- |
| `DATAHUB_AKKA_MAX_HEADER_COUNT`        | `64`    | Maximum number of headers allowed | Frontend   |
| `DATAHUB_AKKA_MAX_HEADER_VALUE_LENGTH` | `32k`   | Maximum header value length       | Frontend   |
| `DATAHUB_FRONTEND_PROXY_MAX_IN_FLIGHT` | `1024`  | Max concurrent upstream waits     | Frontend   |

### Session Configuration

| Environment Variable    | Default | Description                                     | Components |
| ----------------------- | ------- | ----------------------------------------------- | ---------- |
| `AUTH_COOKIE_SAME_SITE` | `LAX`   | SameSite attribute for authentication cookies   | Frontend   |
| `AUTH_COOKIE_SECURE`    | `false` | Whether authentication cookies should be secure | Frontend   |

### Security headers (opt-in)

Play's `SecurityHeadersFilter` is enabled in the frontend filter chain. With no env vars set, `X-Frame-Options`, `X-Content-Type-Options`, and `Referrer-Policy` are **not** sent. Set a variable to emit that header. Content-Security-Policy is configured separately via `DATAHUB_CSP_*` (see `play.filters.csp` in `datahub-frontend/conf/application.conf`).

| Environment Variable                            | Default                 | Description                                                          | Components |
| ----------------------------------------------- | ----------------------- | -------------------------------------------------------------------- | ---------- |
| `DATAHUB_SECURITY_HEADERS_FRAME_OPTIONS`        | `null` (header omitted) | Value for `X-Frame-Options` (e.g. `DENY`, `SAMEORIGIN`)              | Frontend   |
| `DATAHUB_SECURITY_HEADERS_CONTENT_TYPE_OPTIONS` | `null` (header omitted) | Value for `X-Content-Type-Options` (e.g. `nosniff`)                  | Frontend   |
| `DATAHUB_SECURITY_HEADERS_REFERRER_POLICY`      | `null` (header omitted) | Value for `Referrer-Policy` (e.g. `strict-origin-when-cross-origin`) | Frontend   |

## Authentication Configuration

### OIDC Configuration

Reference Links:

- **OIDC Setup Guide**: [Configure OIDC Authentication](../authentication/guides/sso/configure-oidc-react.md)
- **OIDC Prerequisites**: [Initialize OIDC](../authentication/guides/sso/initialize-oidc.md)

#### Required OIDC Configuration

| Environment Variable      | Default | Description                                                                             | Components |
| ------------------------- | ------- | --------------------------------------------------------------------------------------- | ---------- |
| `AUTH_OIDC_ENABLED`       | `false` | Enable OIDC authentication                                                              | Frontend   |
| `AUTH_OIDC_CLIENT_ID`     | `null`  | Unique client ID issued by the identity provider                                        | Frontend   |
| `AUTH_OIDC_CLIENT_SECRET` | `null`  | Unique client secret issued by the identity provider. Not needed with `private_key_jwt` | Frontend   |
| `AUTH_OIDC_DISCOVERY_URI` | `null`  | The IdP OIDC discovery URL                                                              | Frontend   |
| `AUTH_OIDC_BASE_URL`      | `null`  | The base URL associated with your DataHub deployment                                    | Frontend   |

#### Optional OIDC Configuration

| Environment Variable                        | Default                | Description                                                                                                                        | Components |
| ------------------------------------------- | ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `AUTH_OIDC_USER_NAME_CLAIM`                 | `email`                | The attribute/claim used to derive the DataHub username                                                                            | Frontend   |
| `AUTH_OIDC_USER_NAME_CLAIM_REGEX`           | `(.*)`                 | The regex used to parse the DataHub username from the user name claim                                                              | Frontend   |
| `AUTH_OIDC_SCOPE`                           | `openid profile email` | String representing the requested scope from the IdP                                                                               | Frontend   |
| `AUTH_OIDC_CLIENT_AUTHENTICATION_METHOD`    | `client_secret_basic`  | How to authenticate to the token endpoint: `client_secret_basic`, `client_secret_post` or `private_key_jwt`                        | Frontend   |
| `AUTH_OIDC_PRIVATE_KEY_PATH`                | `null`                 | Path to the `private_key_jwt` signing key: an unencrypted PKCS#8 PEM or a private JWK, RSA or EC                                   | Frontend   |
| `AUTH_OIDC_PRIVATE_KEY`                     | `null`                 | The `private_key_jwt` signing key itself, instead of a path. Wins if both are set                                                  | Frontend   |
| `AUTH_OIDC_PRIVATE_KEY_ID`                  | `null`                 | The `kid` of the assertion. Defaults to the JWK's `kid`, or else the certificate's SHA-256 thumbprint                              | Frontend   |
| `AUTH_OIDC_PRIVATE_KEY_JWS_ALGORITHM`       | `null`                 | The assertion's signing algorithm. Defaults to the JWK's `alg`, or else `RS256` for RSA keys and the curve's algorithm for EC keys | Frontend   |
| `AUTH_OIDC_PRIVATE_KEY_JWT_AUDIENCE`        | `token_endpoint`       | The assertion's audience: `token_endpoint` or `issuer`                                                                             | Frontend   |
| `AUTH_OIDC_CERTIFICATE_PATH`                | `null`                 | Path to the signing key's X.509 certificate (PEM, leaf first). Adds the `x5t#S256` and `x5c` headers                               | Frontend   |
| `AUTH_OIDC_JIT_PROVISIONING_ENABLED`        | `true`                 | Whether DataHub users should be provisioned on login if they don't exist                                                           | Frontend   |
| `AUTH_OIDC_PRE_PROVISIONING_REQUIRED`       | `false`                | Whether the user should already exist in DataHub on login                                                                          | Frontend   |
| `AUTH_OIDC_EXTRACT_GROUPS_ENABLED`          | `false`                | Whether groups should be extracted from a claim in the OIDC profile                                                                | Frontend   |
| `AUTH_OIDC_REQUIRED_GROUPS`                 | `null`                 | Comma-separated list of required groups, from the OIDC groups claim.                                                               | Frontend   |
| `AUTH_OIDC_ACCESS_DENIED_REDIRECT_URL`      | `null`                 | URL to redirect denied users (required groups or IdP access_denied). Takes precedence over the access-denied message.              | Frontend   |
| `AUTH_OIDC_ACCESS_DENIED_MESSAGE`           | `null`                 | Message shown to users when denied access for missing required groups.                                                             | Frontend   |
| `AUTH_OIDC_GROUPS_CLAIM`                    | `groups`               | The OIDC claim to extract groups information from                                                                                  | Frontend   |
| `AUTH_OIDC_RESPONSE_TYPE`                   | `null`                 | OIDC response type                                                                                                                 | Frontend   |
| `AUTH_OIDC_RESPONSE_MODE`                   | `null`                 | OIDC response mode                                                                                                                 | Frontend   |
| `AUTH_OIDC_USE_NONCE`                       | `null`                 | Whether to use nonce in OIDC flow                                                                                                  | Frontend   |
| `AUTH_OIDC_CUSTOM_PARAM_RESOURCE`           | `null`                 | Custom resource parameter for OIDC                                                                                                 | Frontend   |
| `AUTH_OIDC_READ_TIMEOUT`                    | `5000`                 | OIDC read timeout in milliseconds                                                                                                  | Frontend   |
| `AUTH_OIDC_CONNECT_TIMEOUT`                 | `1000`                 | OIDC connect timeout in milliseconds                                                                                               | Frontend   |
| `AUTH_OIDC_EXTRACT_JWT_ACCESS_TOKEN_CLAIMS` | `false`                | Whether to extract claims from JWT access token                                                                                    | Frontend   |
| `AUTH_OIDC_PREFERRED_JWS_ALGORITHM`         | `null`                 | Which JWS algorithm to use                                                                                                         | Frontend   |
| `AUTH_OIDC_ACR_VALUES`                      | `null`                 | OIDC ACR values                                                                                                                    | Frontend   |
| `AUTH_OIDC_GRANT_TYPE`                      | `null`                 | OIDC grant type                                                                                                                    | Frontend   |

### Authentication Methods Configuration

| Environment Variable           | Default | Description                                                                                                                                                                            | Components |
| ------------------------------ | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `AUTH_JAAS_ENABLED`            | `true`  | Enable JAAS authentication                                                                                                                                                             | Frontend   |
| `AUTH_NATIVE_ENABLED`          | `true`  | Enable native authentication                                                                                                                                                           | Frontend   |
| `AUTH_FALLBACK_ENABLED`        | `false` | Local development only: when OIDC, JAAS and native authentication are all disabled, log every visitor in as the `datahub` admin user. When `false`, visitors get a login error instead | Frontend   |
| `GUEST_AUTHENTICATION_ENABLED` | `false` | Enable guest authentication                                                                                                                                                            | Frontend   |
| `GUEST_AUTHENTICATION_USER`    | `guest` | The name of the guest user ID                                                                                                                                                          | Frontend   |
| `GUEST_AUTHENTICATION_PATH`    | `null`  | The path to bypass login page and get logged in as guest                                                                                                                               | Frontend   |
| `ENFORCE_VALID_EMAIL`          | `true`  | Enforce the usage of a valid email for user sign up                                                                                                                                    | Frontend   |

### Authentication Logging

| Environment Variable   | Default | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Components    |
| ---------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| `AUTH_VERBOSE_LOGGING` | `false` | Binds to frontend `auth.verbose.logging` and GMS `authentication.verboseAuthFailureLogging`. Routine login denials (e.g. wrong password, suspended account) log at **INFO** with masked `userRef` and `loginDenialReason`; **WARN** is used for ambiguous cases (`UNKNOWN`, `SESSION_TOKEN_DENIED`), or when GMS returns 403 without a `loginDenialReason` field. When `true`, also logs a second line at the same level with **raw** `userRef` (sensitive). On the frontend, `true` also enables richer SSO redirect and JAAS debug. | Frontend, GMS |

### Session Configuration

| Environment Variable     | Default | Description                            | Components |
| ------------------------ | ------- | -------------------------------------- | ---------- |
| `AUTH_SESSION_TTL_HOURS` | `24`    | Login session expiration time in hours | Frontend   |
| `MAX_SESSION_TOKEN_AGE`  | `24h`   | Maximum age of session token           | Frontend   |

## Metadata Service Configuration

### Connection Configuration

| Environment Variable  | Default     | Description                                        | Components |
| --------------------- | ----------- | -------------------------------------------------- | ---------- |
| `DATAHUB_GMS_HOST`    | `localhost` | Metadata service host                              | Frontend   |
| `DATAHUB_GMS_PORT`    | `8080`      | Metadata service port                              | Frontend   |
| `DATAHUB_GMS_USE_SSL` | `false`     | Whether to use SSL for metadata service connection | Frontend   |

### Authentication Configuration

| Environment Variable            | Default                | Description                               | Components |
| ------------------------------- | ---------------------- | ----------------------------------------- | ---------- |
| `METADATA_SERVICE_AUTH_ENABLED` | `false`                | Enable metadata service authentication    | Frontend   |
| `DATAHUB_SYSTEM_CLIENT_SECRET`  | `JohnSnowKnowsNothing` | System client secret for metadata service | Frontend   |

## Entity Client Configuration

| Environment Variable                         | Default | Description                                | Components |
| -------------------------------------------- | ------- | ------------------------------------------ | ---------- |
| `ENTITY_CLIENT_RETRY_INTERVAL`               | `2`     | Entity client retry interval               | Frontend   |
| `ENTITY_CLIENT_NUM_RETRIES`                  | `3`     | Entity client number of retries            | Frontend   |
| `ENTITY_CLIENT_RESTLI_GET_BATCH_SIZE`        | `50`    | Entity client RESTli get batch size        | Frontend   |
| `ENTITY_CLIENT_RESTLI_GET_BATCH_CONCURRENCY` | `2`     | Entity client RESTli get batch concurrency | Frontend   |

---

## Notes

- Environment variables follow the pattern of converting YAML property paths to uppercase with underscores
- Default values are shown in the table above
- For Kafka configuration, refer to the official Spring Kafka documentation for additional properties
- Feature flags control experimental or optional functionality
- System update configurations control various background maintenance tasks
- Cache configurations help optimize performance for different use cases
- GraphQL configurations control query complexity and performance monitoring
- OpenTelemetry variables control observability and tracing behavior
- Play Framework properties are converted to environment variables by:
  - Converting dots (`.`) to underscores (`_`)
  - Converting to uppercase
